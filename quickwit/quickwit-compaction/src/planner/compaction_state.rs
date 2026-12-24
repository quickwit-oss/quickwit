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

use std::collections::{HashMap, HashSet};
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
/// A compactor that has not reported within this window is treated
/// as stale so it cannot block assignment to live compactors.
const COMPACTOR_AVAILABILITY_TTL: Duration = Duration::from_secs(5);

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

/// Tracks all split-level state for the compaction planner:
/// which splits need compaction, which are in-flight, and which
/// operations are pending assignment to workers.
#[derive(Debug, Default)]
pub struct CompactionState {
    needs_compaction: HashMap<CompactionPartitionKey, Vec<SplitMetadata>>,
    needs_compaction_split_ids: HashSet<SplitId>,
    in_flight: HashMap<TaskId, InFlightCompaction>,
    in_flight_split_ids: HashSet<SplitId>,
    pending_operations: PendingOperations,
    compactors_with_free_slots: HashMap<NodeId, Instant>,
}

impl CompactionState {
    /// Returns true if the split is already tracked (either awaiting compaction or in-flight).
    pub fn is_split_tracked(&self, split_id: &str) -> bool {
        self.needs_compaction_split_ids.contains(split_id)
            || self.in_flight_split_ids.contains(split_id)
    }

    /// All split IDs the planner is currently tracking. Used by the metastore
    /// scan to exclude already-known splits so each tick returns fresh work.
    pub fn tracked_split_ids(&self, max_size: usize) -> HashSet<SplitId> {
        let mut out = HashSet::with_capacity(
            (self.needs_compaction_split_ids.len() + self.in_flight_split_ids.len()).min(max_size),
        );
        out.extend(
            self.needs_compaction_split_ids
                .iter()
                .chain(self.in_flight_split_ids.iter())
                .take(max_size)
                .cloned(),
        );
        out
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

    pub fn process_successes(&mut self, successes: &[CompactionSuccess]) {
        for success in successes {
            if let Some(inflight) = self.in_flight.remove(&success.task_id) {
                info!(task_id=%success.task_id, "compaction task completed");
                for split_id in &inflight.split_ids {
                    self.in_flight_split_ids.remove(split_id.as_str());
                }
            }
        }
    }

    pub fn process_failures(&mut self, failures: &[CompactionFailure]) {
        for failure in failures {
            if let Some(inflight) = self.in_flight.remove(&failure.task_id) {
                warn!(task_id=%failure.task_id, error=%failure.error_message, "compaction task failed");
                for split_id in &inflight.split_ids {
                    // these splits will be picked up again on the next metastore scan.
                    self.in_flight_split_ids.remove(split_id.as_str());
                }
            }
        }
    }

    pub fn update_heartbeats(&mut self, node_id: &NodeId, in_progress: &[CompactionInProgress]) {
        for task in in_progress {
            if let Some(inflight) = self.in_flight.get_mut(&task.task_id) {
                inflight.last_heartbeat = Instant::now();
            } else {
                // Task not tracked — start tracking it. Happens when
                // workers report tasks the planner doesn't know about yet
                // (e.g. after planner start).
                for split_id in &task.split_ids {
                    self.in_flight_split_ids
                        .insert(SplitId::from(split_id.clone()));
                    self.needs_compaction_split_ids.remove(split_id.as_str());
                }
                self.in_flight.insert(
                    task.task_id.clone(),
                    InFlightCompaction {
                        split_ids: task.split_ids.iter().cloned().map(SplitId::from).collect(),
                        node_id: node_id.clone(),
                        last_heartbeat: Instant::now(),
                    },
                );
            }
        }
    }

    /// Records a compactor with free slots and refreshes its liveness timestamp, or
    /// removes it immediately when it reports or reaches zero available slots.
    pub fn update_compactor_availability(&mut self, node_id: &NodeId, available_slots: u32) {
        if available_slots == 0 {
            self.compactors_with_free_slots.remove(node_id);
            return;
        }
        let now = Instant::now();
        if let Some(last_seen) = self.compactors_with_free_slots.get_mut(node_id) {
            *last_seen = now;
        } else {
            self.compactors_with_free_slots.insert(node_id.clone(), now);
        }
    }

    /// Computes how many tasks may be assigned to `node_id` in this RPC based on the minimum
    /// in-flight task count among other live compactors with free slots.
    pub fn max_tasks_for_compactor(&self, node_id: &NodeId, available_slots: u32) -> usize {
        let now = Instant::now();
        let has_other_available_compactor =
            self.compactors_with_free_slots
                .iter()
                .any(|(other_node_id, last_seen)| {
                    other_node_id != node_id
                        && now.duration_since(*last_seen) <= COMPACTOR_AVAILABILITY_TTL
                });
        if !has_other_available_compactor {
            return available_slots as usize;
        }

        let mut task_counts: HashMap<&NodeId, usize> = HashMap::new();
        for inflight in self.in_flight.values() {
            *task_counts.entry(&inflight.node_id).or_insert(0) += 1;
        }
        let min_other_tasks = self
            .compactors_with_free_slots
            .iter()
            .filter(|(other_node_id, last_seen)| {
                *other_node_id != node_id
                    && now.duration_since(**last_seen) <= COMPACTOR_AVAILABILITY_TTL
            })
            .map(|(other_node_id, _)| task_counts.get(other_node_id).copied().unwrap_or(0))
            .min();
        let node_tasks = task_counts.get(node_id).copied().unwrap_or(0);

        match min_other_tasks {
            Some(min_other) => min_other
                .saturating_add(1)
                .saturating_sub(node_tasks)
                .min(available_slots as usize),
            None => available_slots as usize,
        }
    }

    #[cfg(test)]
    pub fn expire_compactor(&mut self, node_id: &NodeId) {
        if let Some(last_seen) = self.compactors_with_free_slots.get_mut(node_id) {
            *last_seen = Instant::now() - COMPACTOR_AVAILABILITY_TTL - Duration::from_secs(1);
        }
    }

    pub fn check_heartbeat_timeouts(&mut self) {
        let now = Instant::now();
        self.compactors_with_free_slots
            .retain(|_, last_seen| now.duration_since(*last_seen) <= COMPACTOR_AVAILABILITY_TTL);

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
                for split_id in &inflight.split_ids {
                    // these splits will be picked up again on the next metastore scan.
                    self.in_flight_split_ids.remove(split_id);
                }
            }
        }
    }

    pub fn has_pending(&self) -> bool {
        !self.pending_operations.is_empty()
    }

    /// Pops up to `count` pending merges for assignment, highest-priority first.
    pub fn pop_pending(&mut self, count: usize) -> Vec<PendingMerge> {
        let count = count.min(self.pending_operations.len());
        let mut pending = Vec::with_capacity(count);
        for _ in 0..count {
            pending.push(self.pending_operations.pop().unwrap());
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
        assert!(!state.is_split_tracked("s3"));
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
    fn test_check_heartbeat_timeouts_prunes_stale_compactors() {
        let mut state = CompactionState::default();
        let live_compactor = NodeId::from_str("compactor-live");
        let stale_compactor = NodeId::from_str("compactor-stale");

        state.update_compactor_availability(&live_compactor, 2);
        state.update_compactor_availability(&stale_compactor, 2);
        state.expire_compactor(&stale_compactor);

        state.check_heartbeat_timeouts();

        assert!(
            state
                .compactors_with_free_slots
                .contains_key(&live_compactor)
        );
        assert!(
            !state
                .compactors_with_free_slots
                .contains_key(&stale_compactor)
        );
    }
}
