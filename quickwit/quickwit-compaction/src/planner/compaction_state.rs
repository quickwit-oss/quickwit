// Copyright 2021-Present Datadog, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt::Debug;
use std::time::{Duration, Instant};

use itertools::Itertools;
use quickwit_indexing::merge_policy::MergePolicy;
use quickwit_metastore::SplitMetadata;
use quickwit_metrics::{gauge, label_values};
use quickwit_proto::compaction::{CompactionFailure, CompactionInProgress, CompactionSuccess};
use quickwit_proto::types::{DocMappingUid, IndexUid, NodeId, SourceId, SplitId};
use tracing::{error, info, warn};

use crate::planner::metrics::{SOURCE_UID, SPLITS_NEEDING_COMPACTION, TIMED_OUT_OPERATIONS};
use crate::planner::{PendingMerge, PendingOperations};
use crate::{TaskId, source_uid_metrics_label};

const HEARTBEAT_TIMEOUT: Duration = Duration::from_mins(1);
pub(crate) const MAX_COMPACTION_FAILURES: u32 = 3;
pub(crate) const INITIAL_FAILURE_BACKOFF: Duration = Duration::from_secs(30);
const MAX_QUARANTINED_SPLIT_IDS: usize = 10_000;
const MAX_FAILED_SPLITS: usize = 50_000;
const MAX_TIMED_OUT_TASK_IDS: usize = 10_000;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct CompactionPartitionKey {
    pub index_uid: IndexUid,
    pub source_id: SourceId,
    pub partition_id: u64,
    pub doc_mapping_uid: DocMappingUid,
}

impl CompactionPartitionKey {
    pub fn from_split(split: &SplitMetadata) -> Self {
        CompactionPartitionKey {
            index_uid: split.index_uid.clone(),
            source_id: split.source_id.clone(),
            partition_id: split.partition_id,
            doc_mapping_uid: split.doc_mapping_uid,
        }
    }
}

#[derive(Debug)]
struct InFlightCompaction {
    split_ids: HashSet<SplitId>,
    node_id: NodeId,
    last_heartbeat: Instant,
}

#[derive(Debug)]
struct FailedSplitState {
    attempts: u32,
    retry_after: Option<Instant>,
    seq: u64,
}

/// Tracks all split-level state for the compaction planner:
/// which splits need compaction, which are in-flight, and which
/// operations are pending assignment to workers.
#[derive(Debug, Default)]
pub struct CompactionState {
    needs_compaction: HashMap<CompactionPartitionKey, Vec<SplitMetadata>>,
    needs_compaction_split_ids: HashSet<SplitId>,
    in_flight: HashMap<TaskId, InFlightCompaction>,
    in_flight_split_ids: HashSet<SplitId>,
    assigned_split_counts: HashMap<SplitId, usize>,
    pending_operations: PendingOperations,
    failed_splits: HashMap<SplitId, FailedSplitState>,
    failed_splits_order: VecDeque<(SplitId, u64)>,
    released_failed_splits: VecDeque<(SplitId, u64)>,
    next_failed_seq: u64,
    quarantined_split_ids: HashSet<SplitId>,
    quarantined_order: VecDeque<SplitId>,
    timed_out_task_ids: HashSet<TaskId>,
    timed_out_tasks_order: VecDeque<TaskId>,
}

impl CompactionState {
    /// Returns true if the split is already tracked (awaiting compaction, in-flight,
    /// backing off after failure, or quarantined).
    pub fn is_split_tracked(&self, split_id: &str) -> bool {
        self.needs_compaction_split_ids.contains(split_id)
            || self.in_flight_split_ids.contains(split_id)
            || self.quarantined_split_ids.contains(split_id)
            || self
                .failed_splits
                .get(split_id)
                .and_then(|state| state.retry_after)
                .is_some()
    }

    /// All split IDs the planner is currently excluding from metastore scans.
    /// Used by the metastore scan to exclude already-known, backed-off, and
    /// quarantined splits so each tick returns eligible work.
    pub fn tracked_split_ids(&self, max_size: usize) -> HashSet<SplitId> {
        let backed_off_split_ids = self
            .failed_splits
            .iter()
            .filter_map(|(split_id, state)| state.retry_after.map(|_| split_id));
        let mut out = HashSet::with_capacity(
            (self.needs_compaction_split_ids.len()
                + self.in_flight_split_ids.len()
                + self.quarantined_split_ids.len()
                + self.failed_splits.len())
            .min(max_size),
        );
        out.extend(
            self.needs_compaction_split_ids
                .iter()
                .chain(self.in_flight_split_ids.iter())
                .chain(self.quarantined_split_ids.iter())
                .chain(backed_off_split_ids)
                .take(max_size)
                .cloned(),
        );
        out
    }

    /// Clears expired failure backoffs while preserving attempt counts so repeatedly
    /// failing splits still reach quarantine after `MAX_COMPACTION_FAILURES`.
    pub fn release_expired_backoffs(&mut self) {
        self.release_expired_backoffs_at(Instant::now());
    }

    pub(crate) fn release_expired_backoffs_at(&mut self, now: Instant) {
        for (split_id, state) in &mut self.failed_splits {
            if let Some(retry_after) = state.retry_after
                && now >= retry_after
            {
                state.retry_after = None;
                self.released_failed_splits
                    .push_back((split_id.clone(), state.seq));
            }
        }
        if self.released_failed_splits.len() > MAX_FAILED_SPLITS * 2 {
            self.released_failed_splits.retain(|(id, seq)| {
                matches!(
                    self.failed_splits.get(id),
                    Some(state) if state.seq == *seq && state.retry_after.is_none()
                )
            });
        }
    }

    fn evict_one_failed_split(&mut self) {
        while let Some((evict_id, seq)) = self.released_failed_splits.pop_front() {
            if matches!(
                self.failed_splits.get(&evict_id),
                Some(state) if state.seq == seq && state.retry_after.is_none()
            ) {
                self.failed_splits.remove(&evict_id);
                return;
            }
        }
        while let Some((evict_id, seq)) = self.failed_splits_order.pop_front() {
            if matches!(
                self.failed_splits.get(&evict_id),
                Some(state) if state.seq == seq
            ) {
                self.failed_splits.remove(&evict_id);
                return;
            }
        }
    }

    fn record_split_failure(&mut self, split_id: SplitId, now: Instant) {
        if self.quarantined_split_ids.contains(&split_id) {
            return;
        }
        let attempts = self
            .failed_splits
            .get(&split_id)
            .map(|state| state.attempts + 1)
            .unwrap_or(1);
        if attempts >= MAX_COMPACTION_FAILURES {
            self.failed_splits.remove(&split_id);
            error!(
                %split_id,
                attempts,
                "quarantining split after repeated compaction failures"
            );
            self.quarantine_split(split_id);
            return;
        }
        if !self.failed_splits.contains_key(&split_id) {
            while self.failed_splits.len() >= MAX_FAILED_SPLITS {
                let before = self.failed_splits.len();
                self.evict_one_failed_split();
                if self.failed_splits.len() >= before {
                    break;
                }
            }
        }
        let seq = self.next_failed_seq;
        self.next_failed_seq += 1;
        let backoff = INITIAL_FAILURE_BACKOFF.saturating_mul(2u32.saturating_pow(attempts - 1));
        self.failed_splits.insert(
            split_id.clone(),
            FailedSplitState {
                attempts,
                retry_after: Some(now + backoff),
                seq,
            },
        );
        self.failed_splits_order.push_back((split_id, seq));
        if self.failed_splits_order.len() > MAX_FAILED_SPLITS * 2 {
            self.failed_splits_order.retain(|(id, seq)| {
                matches!(
                    self.failed_splits.get(id),
                    Some(state) if state.seq == *seq
                )
            });
        }
    }

    fn quarantine_split(&mut self, split_id: SplitId) {
        if self.quarantined_split_ids.insert(split_id.clone()) {
            self.quarantined_order.push_back(split_id);
            while self.quarantined_order.len() > MAX_QUARANTINED_SPLIT_IDS {
                if let Some(evicted) = self.quarantined_order.pop_front() {
                    self.quarantined_split_ids.remove(&evicted);
                }
            }
        }
    }

    fn record_timed_out_task(&mut self, task_id: TaskId) -> bool {
        if self.timed_out_task_ids.insert(task_id.clone()) {
            self.timed_out_tasks_order.push_back(task_id);
            while self.timed_out_tasks_order.len() > MAX_TIMED_OUT_TASK_IDS {
                if let Some(evicted) = self.timed_out_tasks_order.pop_front() {
                    self.timed_out_task_ids.remove(&evicted);
                }
            }
            true
        } else {
            false
        }
    }

    /// Adds a split to the needs_compaction set.
    pub fn track_split(&mut self, split: SplitMetadata) {
        let split_id = split.split_id.clone();
        let key = CompactionPartitionKey::from_split(&split);
        self.needs_compaction_split_ids.insert(split_id);
        self.needs_compaction.entry(key).or_default().push(split);
    }

    /// Returns the partition keys for iteration. The caller drives the loop.
    pub fn partition_keys(&self) -> Vec<CompactionPartitionKey> {
        self.needs_compaction.keys().cloned().collect()
    }

    /// Runs a merge policy on a single partition and queues the resulting operations.
    pub fn plan_partition(
        &mut self,
        partition_key: &CompactionPartitionKey,
        merge_policy: &dyn MergePolicy,
    ) {
        let Some(splits) = self.needs_compaction.get_mut(partition_key) else {
            return;
        };
        // `MergePolicy::operations` emits at most one op per level per call, which under a backlog
        // leaves the bulk of `splits` untouched per tick. Loop until no new operations are created.
        loop {
            let operations = merge_policy.operations(splits);
            if operations.is_empty() {
                break;
            }
            for operation in operations {
                for split in &operation.splits {
                    self.needs_compaction_split_ids.remove(split.split_id());
                    self.in_flight_split_ids.insert(split.split_id.clone());
                }
                self.pending_operations.push(PendingMerge::new(operation));
            }
        }
        if splits.is_empty() {
            self.needs_compaction.remove(partition_key);
        }
    }

    fn insert_active_splits(&mut self, split_ids: &HashSet<SplitId>) {
        for split_id in split_ids {
            *self
                .assigned_split_counts
                .entry(split_id.clone())
                .or_insert(0) += 1;
        }
    }

    fn remove_active_splits(&mut self, split_ids: &HashSet<SplitId>) {
        for split_id in split_ids {
            if let Some(count) = self.assigned_split_counts.get_mut(split_id) {
                if *count <= 1 {
                    self.assigned_split_counts.remove(split_id);
                } else {
                    *count -= 1;
                }
            }
        }
    }

    pub fn process_successes(&mut self, successes: &[CompactionSuccess]) {
        for success in successes {
            self.timed_out_task_ids.remove(&success.task_id);
            if let Some(inflight) = self.in_flight.remove(&success.task_id) {
                info!(task_id=%success.task_id, "compaction task completed");
                self.remove_active_splits(&inflight.split_ids);
                for split_id in &inflight.split_ids {
                    if !self.assigned_split_counts.contains_key(split_id.as_str()) {
                        self.in_flight_split_ids.remove(split_id.as_str());
                    }
                    self.failed_splits.remove(split_id.as_str());
                    if self.quarantined_split_ids.remove(split_id.as_str()) {
                        self.quarantined_order
                            .retain(|queued_split_id| queued_split_id != split_id);
                    }
                }
            }
        }
    }

    pub fn process_failures(&mut self, failures: &[CompactionFailure]) {
        let now = Instant::now();
        for failure in failures {
            let already_timed_out = self.timed_out_task_ids.remove(&failure.task_id);
            if let Some(inflight) = self.in_flight.remove(&failure.task_id) {
                warn!(task_id=%failure.task_id, error=%failure.error_message, "compaction task failed");
                self.remove_active_splits(&inflight.split_ids);
                for split_id in inflight.split_ids {
                    if !self.assigned_split_counts.contains_key(split_id.as_str()) {
                        self.in_flight_split_ids.remove(&split_id);
                    }
                    if !already_timed_out {
                        self.record_split_failure(split_id, now);
                    }
                }
            }
        }
    }

    pub fn update_heartbeats(&mut self, node_id: &NodeId, in_progress: &[CompactionInProgress]) {
        let mut newly_adopted_splits = HashSet::new();
        for task in in_progress {
            if let Some(inflight) = self.in_flight.get_mut(&task.task_id) {
                inflight.last_heartbeat = Instant::now();
            } else {
                // Task not tracked — start tracking it. Happens when
                // workers report tasks the planner doesn't know about yet
                // (e.g. after planner start).
                let adopted_splits: HashSet<SplitId> =
                    task.split_ids.iter().cloned().map(SplitId::from).collect();
                for split_id in &adopted_splits {
                    self.in_flight_split_ids.insert(split_id.clone());
                    self.needs_compaction_split_ids.remove(split_id.as_str());
                }
                self.insert_active_splits(&adopted_splits);
                newly_adopted_splits.extend(adopted_splits.iter().cloned());
                self.in_flight.insert(
                    task.task_id.clone(),
                    InFlightCompaction {
                        split_ids: adopted_splits,
                        node_id: node_id.clone(),
                        last_heartbeat: Instant::now(),
                    },
                );
            }
        }
        if !newly_adopted_splits.is_empty() {
            let dropped = self.pending_operations.retain(|merge| {
                !merge
                    .operation
                    .splits
                    .iter()
                    .any(|split| newly_adopted_splits.contains(split.split_id()))
            });
            for merge in dropped {
                self.release_dropped_pending_splits(&merge);
            }
        }
    }

    pub fn check_heartbeat_timeouts(&mut self) {
        let now = Instant::now();
        let timed_out_task_ids: Vec<TaskId> = self
            .in_flight
            .iter()
            .filter(|(_, inflight)| now.duration_since(inflight.last_heartbeat) > HEARTBEAT_TIMEOUT)
            .map(|(task_id, _)| task_id.clone())
            .collect();

        for task_id in timed_out_task_ids {
            if let Some(inflight) = self.in_flight.remove(&task_id) {
                error!(%task_id, remote_node_id=%inflight.node_id, "compaction task timed out");
                TIMED_OUT_OPERATIONS.inc();
                let first_timeout_for_task = self.record_timed_out_task(task_id);
                self.remove_active_splits(&inflight.split_ids);
                for split_id in inflight.split_ids {
                    if !self.assigned_split_counts.contains_key(split_id.as_str()) {
                        self.in_flight_split_ids.remove(&split_id);
                    }
                    if first_timeout_for_task {
                        self.record_split_failure(split_id, now);
                    }
                }
            }
        }
    }

    fn pending_merge_blocked(&self, merge: &PendingMerge) -> bool {
        merge.operation.splits.iter().any(|split| {
            let split_id = split.split_id();
            self.quarantined_split_ids.contains(split_id)
                || self
                    .failed_splits
                    .get(split_id)
                    .and_then(|state| state.retry_after)
                    .is_some()
                || self.assigned_split_counts.contains_key(split_id)
        })
    }

    fn release_dropped_pending_splits(&mut self, merge: &PendingMerge) {
        for split in &merge.operation.splits {
            let split_id = split.split_id();
            if !self.assigned_split_counts.contains_key(split_id) {
                self.in_flight_split_ids.remove(split_id);
            }
        }
    }

    /// Pops up to `count` eligible pending merges for assignment, highest-priority first,
    /// discarding any queued merge whose splits are in backoff, quarantined, or already in-flight.
    pub fn pop_pending(&mut self, count: usize) -> Vec<PendingMerge> {
        let mut pending = Vec::with_capacity(count.min(self.pending_operations.len()));
        while pending.len() < count {
            let Some(merge) = self.pending_operations.pop() else {
                break;
            };
            if self.pending_merge_blocked(&merge) {
                self.release_dropped_pending_splits(&merge);
                continue;
            }
            pending.push(merge);
        }
        pending
    }

    /// Records that an operation has been assigned to a worker.
    pub fn record_assignment(
        &mut self,
        task_id: TaskId,
        split_ids: HashSet<SplitId>,
        node_id: NodeId,
    ) {
        self.insert_active_splits(&split_ids);
        self.in_flight.insert(
            task_id,
            InFlightCompaction {
                split_ids,
                node_id,
                last_heartbeat: Instant::now(),
            },
        );
    }

    pub fn emit_metrics(&self) {
        // total number of splits that need to be merged by compaction partition key
        self.needs_compaction
            .iter()
            .map(|(compaction_partition_key, splits)| {
                (
                    source_uid_metrics_label(
                        &compaction_partition_key.index_uid,
                        &compaction_partition_key.source_id,
                    ),
                    splits.len() as i64,
                )
            })
            .into_grouping_map()
            .sum()
            .iter()
            .for_each(|(partition_key, &total_splits)| {
                let labels = label_values!(SOURCE_UID => partition_key.clone());
                gauge!(parent: SPLITS_NEEDING_COMPACTION, labels: [labels])
                    .set(total_splits as f64);
            });
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use quickwit_common::time::now_unix_timestamp_secs;
    use quickwit_config::IndexingSettings;
    use quickwit_config::merge_policy_config::{
        ConstWriteAmplificationMergePolicyConfig, MergePolicyConfig,
    };
    use quickwit_indexing::merge_policy::merge_policy_from_settings;
    use quickwit_proto::types::IndexUid;

    use super::*;

    fn test_merge_policy() -> Arc<dyn MergePolicy> {
        let settings = IndexingSettings {
            merge_policy: MergePolicyConfig::ConstWriteAmplification(
                ConstWriteAmplificationMergePolicyConfig {
                    merge_factor: 2,
                    max_merge_factor: 2,
                    ..Default::default()
                },
            ),
            ..Default::default()
        };
        merge_policy_from_settings(&settings)
    }

    fn test_split(split_id: &str, index_uid: &IndexUid) -> SplitMetadata {
        SplitMetadata {
            split_id: SplitId::from(split_id),
            index_uid: index_uid.clone(),
            source_id: "test-source".to_string(),
            node_id: "test-node".to_string(),
            num_docs: 1000,
            create_timestamp: now_unix_timestamp_secs(),
            maturity: quickwit_metastore::SplitMaturity::Immature {
                maturation_period: Duration::from_hours(1),
            },
            ..Default::default()
        }
    }

    #[test]
    fn test_track_and_is_known() {
        let index_uid = IndexUid::for_test("test-index", 0);
        let mut state = CompactionState::default();

        assert!(!state.is_split_tracked("s1"));

        state.track_split(test_split("s1", &index_uid));
        assert!(state.is_split_tracked("s1"));
        assert!(!state.is_split_tracked("s2"));
    }

    #[test]
    fn test_track_split_partitions_correctly() {
        let index_uid = IndexUid::for_test("test-index", 0);
        let mut state = CompactionState::default();

        state.track_split(test_split("s1", &index_uid));
        state.track_split(test_split("s2", &index_uid));

        assert_eq!(state.partition_keys().len(), 1);
    }

    #[test]
    fn test_plan_partition_moves_splits_to_in_flight() {
        let index_uid = IndexUid::for_test("test-index", 0);
        let merge_policy = test_merge_policy();
        let mut state = CompactionState::default();

        state.track_split(test_split("s0", &index_uid));
        state.track_split(test_split("s1", &index_uid));

        let keys = state.partition_keys();
        assert_eq!(keys.len(), 1);

        state.plan_partition(&keys[0], &*merge_policy);

        // Splits moved from needs_compaction to in_flight.
        assert!(!state.pending_operations.is_empty());
        for pending in state.pending_operations.iter() {
            for split in &pending.operation.splits {
                assert!(!state.needs_compaction_split_ids.contains(split.split_id()));
                assert!(state.in_flight_split_ids.contains(split.split_id()));
            }
        }
    }

    #[test]
    fn test_process_successes_and_failures_clear_in_flight() {
        let node_id = NodeId::from_str("worker-1");
        let mut state = CompactionState::default();

        let mut split_ids = HashSet::new();
        split_ids.insert(SplitId::from("s1"));
        split_ids.insert(SplitId::from("s2"));
        // Simulate what plan_partition + record_assignment does:
        // split IDs go into in_flight_split_ids, then into InFlightCompaction.
        state.in_flight_split_ids.insert(SplitId::from("s1"));
        state.in_flight_split_ids.insert(SplitId::from("s2"));
        state.record_assignment("task-1".to_string(), split_ids, node_id.clone());

        let mut split_ids_2 = HashSet::new();
        split_ids_2.insert(SplitId::from("s3"));
        state.in_flight_split_ids.insert(SplitId::from("s3"));
        state.record_assignment("task-2".to_string(), split_ids_2, node_id);

        assert!(state.is_split_tracked("s1"));
        assert!(state.is_split_tracked("s3"));

        state.process_successes(&[CompactionSuccess {
            task_id: "task-1".to_string(),
        }]);
        assert!(!state.is_split_tracked("s1"));
        assert!(!state.is_split_tracked("s2"));

        state.process_failures(&[CompactionFailure {
            task_id: "task-2".to_string(),
            error_message: "boom".to_string(),
        }]);
        assert!(!state.in_flight_split_ids.contains("s3"));
        // Backoff keeps the split excluded from immediate scans until retry_after elapses.
        assert!(state.is_split_tracked("s3"));
        state.release_expired_backoffs_at(Instant::now() + INITIAL_FAILURE_BACKOFF);
        assert!(!state.is_split_tracked("s3"));
    }

    #[test]
    fn test_repeated_failures_quarantine_split_after_max_attempts() {
        let node_id = NodeId::from_str("worker-1");
        let mut state = CompactionState::default();

        for attempt in 1..=MAX_COMPACTION_FAILURES {
            let task_id = format!("task-{attempt}");
            state
                .in_flight_split_ids
                .insert(SplitId::from("poison-split"));
            state.record_assignment(
                task_id.clone(),
                HashSet::from([SplitId::from("poison-split")]),
                node_id.clone(),
            );
            state.process_failures(&[CompactionFailure {
                task_id,
                error_message: "boom".to_string(),
            }]);
            assert!(state.is_split_tracked("poison-split"));

            if attempt < MAX_COMPACTION_FAILURES {
                let backoff =
                    INITIAL_FAILURE_BACKOFF.saturating_mul(2u32.saturating_pow(attempt - 1));
                // Before backoff expires, split remains excluded from scans.
                state
                    .release_expired_backoffs_at(Instant::now() + backoff - Duration::from_secs(1));
                assert!(state.is_split_tracked("poison-split"));
                // Once backoff expires, split becomes eligible again.
                state.release_expired_backoffs_at(Instant::now() + backoff);
                assert!(!state.is_split_tracked("poison-split"));
            }
        }

        // After MAX_COMPACTION_FAILURES, split is quarantined even after arbitrary time.
        state.release_expired_backoffs_at(Instant::now() + Duration::from_hours(24));
        assert!(state.is_split_tracked("poison-split"));
        assert!(
            state
                .tracked_split_ids(100)
                .contains(&SplitId::from("poison-split"))
        );
    }

    #[test]
    fn test_heartbeat_timeout_applies_backoff_and_quarantine() {
        let node_id = NodeId::from_str("worker-1");
        let mut state = CompactionState::default();

        for attempt in 1..=MAX_COMPACTION_FAILURES {
            let task_id = format!("timeout-task-{attempt}");
            state
                .in_flight_split_ids
                .insert(SplitId::from("hung-split"));
            state.in_flight.insert(
                task_id,
                InFlightCompaction {
                    split_ids: HashSet::from([SplitId::from("hung-split")]),
                    node_id: node_id.clone(),
                    last_heartbeat: Instant::now() - HEARTBEAT_TIMEOUT - Duration::from_secs(1),
                },
            );
            state.check_heartbeat_timeouts();
            assert!(!state.in_flight_split_ids.contains("hung-split"));
            assert!(state.is_split_tracked("hung-split"));
            if attempt < MAX_COMPACTION_FAILURES {
                let backoff =
                    INITIAL_FAILURE_BACKOFF.saturating_mul(2u32.saturating_pow(attempt - 1));
                state.release_expired_backoffs_at(Instant::now() + backoff);
                assert!(!state.is_split_tracked("hung-split"));
            }
        }

        state.release_expired_backoffs_at(Instant::now() + Duration::from_hours(24));
        assert!(state.is_split_tracked("hung-split"));
    }

    #[test]
    fn test_success_clears_prior_failure_attempts() {
        let node_id = NodeId::from_str("worker-1");
        let mut state = CompactionState::default();

        for attempt in 1..MAX_COMPACTION_FAILURES {
            let task_id = format!("flaky-{attempt}");
            state.in_flight_split_ids.insert(SplitId::from("s1"));
            state.record_assignment(
                task_id.clone(),
                HashSet::from([SplitId::from("s1")]),
                node_id.clone(),
            );
            state.process_failures(&[CompactionFailure {
                task_id,
                error_message: "transient".to_string(),
            }]);
            let backoff = INITIAL_FAILURE_BACKOFF.saturating_mul(2u32.saturating_pow(attempt - 1));
            state.release_expired_backoffs_at(Instant::now() + backoff);
        }

        state.in_flight_split_ids.insert(SplitId::from("s1"));
        state.record_assignment(
            "flaky-ok".to_string(),
            HashSet::from([SplitId::from("s1")]),
            node_id,
        );
        state.process_successes(&[CompactionSuccess {
            task_id: "flaky-ok".to_string(),
        }]);
        assert!(!state.failed_splits.contains_key(&SplitId::from("s1")));
        assert!(!state.is_split_tracked("s1"));
    }

    #[test]
    fn test_update_heartbeats_adopts_unknown_tasks() {
        let node_id = NodeId::from_str("worker-1");
        let mut state = CompactionState::default();

        // Simulate a split that was tracked as needing compaction.
        let index_uid = IndexUid::for_test("test-index", 0);
        state.track_split(test_split("s1", &index_uid));
        assert!(state.needs_compaction_split_ids.contains("s1"));

        // Worker reports an in-progress task the planner doesn't know about.
        state.update_heartbeats(
            &node_id,
            &[CompactionInProgress {
                task_id: "task-1".to_string(),
                index_uid: Some(index_uid),
                source_id: "test-source".to_string(),
                split_ids: vec!["s1".to_string()],
            }],
        );

        // Split moved from needs_compaction to in_flight.
        assert!(state.in_flight_split_ids.contains("s1"));
        assert!(!state.needs_compaction_split_ids.contains("s1"));
    }

    #[test]
    fn test_pop_pending_and_record_assignment() {
        let index_uid = IndexUid::for_test("test-index", 0);
        let merge_policy = test_merge_policy();
        let mut state = CompactionState::default();

        state.track_split(test_split("s0", &index_uid));
        state.track_split(test_split("s1", &index_uid));

        let keys = state.partition_keys();
        state.plan_partition(&keys[0], &*merge_policy);

        let pending = state.pop_pending(1);
        assert_eq!(pending.len(), 1);

        let operation = &pending[0].operation;
        let split_ids: HashSet<SplitId> = operation
            .splits
            .iter()
            .map(|split_metadata| split_metadata.split_id.clone())
            .collect();

        // Splits are already in in_flight_split_ids from plan_partition.
        state.record_assignment(
            "task-1".to_string(),
            split_ids.clone(),
            NodeId::from_str("w1"),
        );

        for split_id in &split_ids {
            assert!(state.is_split_tracked(split_id.as_str()));
        }
    }

    #[test]
    fn test_pop_pending_respects_count() {
        let index_uid = IndexUid::for_test("test-index", 0);
        let merge_policy = test_merge_policy();
        let mut state = CompactionState::default();

        // With merge_factor=2, 4 splits produces 2 operations.
        for i in 0..4 {
            state.track_split(test_split(&format!("s{i}"), &index_uid));
        }

        let keys = state.partition_keys();
        state.plan_partition(&keys[0], &*merge_policy);

        let total_pending = state.pending_operations.len();
        assert!(total_pending >= 2);

        let popped = state.pop_pending(1);
        assert_eq!(popped.len(), 1);
        assert_eq!(state.pending_operations.len(), total_pending - 1);

        // Asking for more than available returns what's there.
        let rest = state.pop_pending(100);
        assert_eq!(rest.len(), total_pending - 1);
        assert!(state.pending_operations.is_empty());
    }

    #[test]
    fn test_failed_splits_evicts_released_before_active_when_at_capacity() {
        let mut state = CompactionState::default();
        let start = Instant::now();

        state.record_split_failure(SplitId::from("released-0"), start);
        state.release_expired_backoffs_at(start + INITIAL_FAILURE_BACKOFF);
        assert!(!state.is_split_tracked("released-0"));

        let later = start + INITIAL_FAILURE_BACKOFF + Duration::from_secs(1);
        for idx in 1..MAX_FAILED_SPLITS {
            state.record_split_failure(SplitId::from(format!("active-{idx}")), later);
        }
        assert_eq!(state.failed_splits.len(), MAX_FAILED_SPLITS);

        state.record_split_failure(SplitId::from("new-failure"), later);
        assert_eq!(state.failed_splits.len(), MAX_FAILED_SPLITS);
        assert!(!state.failed_splits.contains_key("released-0"));
        assert!(state.failed_splits.contains_key("active-1"));
        assert!(state.is_split_tracked("new-failure"));
    }

    #[test]
    fn test_failed_splits_stays_bounded_when_all_entries_active() {
        let mut state = CompactionState::default();
        let now = Instant::now();

        for idx in 0..(MAX_FAILED_SPLITS + 256) {
            state.record_split_failure(SplitId::from(format!("split-{idx}")), now);
        }

        assert_eq!(state.failed_splits.len(), MAX_FAILED_SPLITS);
        assert!(!state.failed_splits.contains_key("split-0"));
        assert!(!state.failed_splits.contains_key("split-255"));
        assert!(state.is_split_tracked(&format!("split-{}", MAX_FAILED_SPLITS + 255)));
    }

    #[test]
    fn test_timeout_followed_by_adopted_failure_counts_once() {
        let node_id = NodeId::from_str("worker-1");
        let mut state = CompactionState::default();

        // First attempt fails normally so split has 1 prior failure.
        state.in_flight_split_ids.insert(SplitId::from("s1"));
        state.record_assignment(
            "task-1".to_string(),
            HashSet::from([SplitId::from("s1")]),
            node_id.clone(),
        );
        state.process_failures(&[CompactionFailure {
            task_id: "task-1".to_string(),
            error_message: "boom".to_string(),
        }]);
        state.release_expired_backoffs_at(Instant::now() + INITIAL_FAILURE_BACKOFF);

        // Second attempt times out, then worker resumes heartbeats and later reports failure.
        state.in_flight_split_ids.insert(SplitId::from("s1"));
        state.in_flight.insert(
            "task-2".to_string(),
            InFlightCompaction {
                split_ids: HashSet::from([SplitId::from("s1")]),
                node_id: node_id.clone(),
                last_heartbeat: Instant::now() - HEARTBEAT_TIMEOUT - Duration::from_secs(1),
            },
        );
        state.check_heartbeat_timeouts();
        assert_eq!(state.failed_splits.get("s1").map(|s| s.attempts), Some(2));
        assert!(!state.quarantined_split_ids.contains("s1"));

        state.update_heartbeats(
            &node_id,
            &[CompactionInProgress {
                task_id: "task-2".to_string(),
                index_uid: Some(IndexUid::for_test("test-index", 0)),
                source_id: "test-source".to_string(),
                split_ids: vec!["s1".to_string()],
            }],
        );
        state.process_failures(&[CompactionFailure {
            task_id: "task-2".to_string(),
            error_message: "late failure".to_string(),
        }]);
        assert_eq!(state.failed_splits.get("s1").map(|s| s.attempts), Some(2));
        assert!(!state.quarantined_split_ids.contains("s1"));
    }

    #[test]
    fn test_process_successes_removes_cleared_split_from_quarantine_order() {
        let node_id = NodeId::from_str("worker-1");
        let mut state = CompactionState::default();

        state.in_flight_split_ids.insert(SplitId::from("s1"));
        state.in_flight.insert(
            "t1".to_string(),
            InFlightCompaction {
                split_ids: HashSet::from([SplitId::from("s1")]),
                node_id: node_id.clone(),
                last_heartbeat: Instant::now() - HEARTBEAT_TIMEOUT - Duration::from_secs(1),
            },
        );
        for attempt in 0..MAX_COMPACTION_FAILURES {
            if attempt == 0 {
                state.check_heartbeat_timeouts();
            } else {
                state.release_expired_backoffs_at(Instant::now() + INITIAL_FAILURE_BACKOFF * 4);
                state.in_flight_split_ids.insert(SplitId::from("s1"));
                state.record_assignment(
                    format!("t-{attempt}"),
                    HashSet::from([SplitId::from("s1")]),
                    node_id.clone(),
                );
                state.process_failures(&[CompactionFailure {
                    task_id: format!("t-{attempt}"),
                    error_message: "boom".to_string(),
                }]);
            }
        }
        assert!(state.quarantined_split_ids.contains("s1"));
        assert_eq!(state.quarantined_order.len(), 1);

        // Timed-out task resumes heartbeats and completes after quarantine.
        state.update_heartbeats(
            &node_id,
            &[CompactionInProgress {
                task_id: "t1".to_string(),
                index_uid: Some(IndexUid::for_test("test-index", 0)),
                source_id: "test-source".to_string(),
                split_ids: vec!["s1".to_string()],
            }],
        );
        state.process_successes(&[CompactionSuccess {
            task_id: "t1".to_string(),
        }]);
        assert!(!state.quarantined_split_ids.contains("s1"));
        assert!(state.quarantined_order.is_empty());
    }

    #[test]
    fn test_adopted_failure_drops_overlapping_queued_merge_and_honors_backoff() {
        let index_uid = IndexUid::for_test("test-index", 0);
        let node_id = NodeId::from_str("worker-1");
        let merge_policy = test_merge_policy();
        let mut state = CompactionState::default();

        // Simulate a restarted planner queuing a merge before the worker reports its in-progress
        // task.
        state.track_split(test_split("s1", &index_uid));
        state.track_split(test_split("s2", &index_uid));
        let partition_key = state.partition_keys().into_iter().next().unwrap();
        state.plan_partition(&partition_key, merge_policy.as_ref());
        assert_eq!(state.pending_operations.len(), 1);

        // Worker reports an in-progress task for the same splits, then fails in a later report.
        state.update_heartbeats(
            &node_id,
            &[CompactionInProgress {
                task_id: "adopted-task".to_string(),
                index_uid: Some(index_uid),
                source_id: "test-source".to_string(),
                split_ids: vec!["s1".to_string(), "s2".to_string()],
            }],
        );
        assert!(
            state.pending_operations.is_empty(),
            "overlapping queued merge should be dropped when worker task is adopted"
        );
        state.process_failures(&[CompactionFailure {
            task_id: "adopted-task".to_string(),
            error_message: "boom".to_string(),
        }]);
        assert!(state.pop_pending(1).is_empty());
        assert!(state.is_split_tracked("s1"));
        assert!(state.is_split_tracked("s2"));

        // Even if an already-queued merge becomes blocked directly (e.g. partial split failure),
        // pop_pending must discard it and release non-failed splits.
        let mut state2 = CompactionState::default();
        let idx = IndexUid::for_test("test-index", 0);
        state2.track_split(test_split("a", &idx));
        state2.track_split(test_split("b", &idx));
        let key = state2.partition_keys().into_iter().next().unwrap();
        state2.plan_partition(&key, merge_policy.as_ref());
        state2.record_split_failure(SplitId::from("a"), Instant::now());
        assert!(state2.pop_pending(1).is_empty());
        assert!(!state2.in_flight_split_ids.contains("b"));

        // A queued merge overlapping an already-assigned split is also skipped by pop_pending
        // via `assigned_split_counts` while releasing the non-overlapping split reservation.
        let mut state3 = CompactionState::default();
        state3.track_split(test_split("c", &idx));
        state3.track_split(test_split("d", &idx));
        let key3 = state3.partition_keys().into_iter().next().unwrap();
        state3.plan_partition(&key3, merge_policy.as_ref());
        state3.record_assignment(
            "existing-task".to_string(),
            HashSet::from([SplitId::from("c")]),
            node_id,
        );
        assert!(state3.pop_pending(1).is_empty());
        assert!(state3.in_flight_split_ids.contains("c"));
        assert!(!state3.in_flight_split_ids.contains("d"));
    }
}
