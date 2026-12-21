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

use std::fmt::Debug;
use std::time::Duration;

use anyhow::Result;
use async_trait::async_trait;
use itertools::Itertools;
use quickwit_actors::{Actor, ActorContext, ActorExitStatus, Handler};
use quickwit_cluster::Cluster;
use quickwit_common::pretty::PrettyDisplay;
use quickwit_common::rate_limited_tracing::rate_limited_info;
use quickwit_metastore::{
    ListSplitsQuery, ListSplitsRequestExt, MetastoreServiceStreamSplitsExt, Split, SplitState,
};
use quickwit_metrics::{counter, label_values};
use quickwit_proto::compaction::{
    CompactionResult, MergeTaskAssignment, ReportStatusRequest, ReportStatusResponse,
};
use quickwit_proto::metastore::{ListSplitsRequest, MetastoreService, MetastoreServiceClient};
use quickwit_proto::types::NodeId;
use time::OffsetDateTime;
use tracing::{error, info};
use ulid::Ulid;

use super::PendingMerge;
use super::compaction_state::CompactionState;
use super::index_config_metastore::{IndexConfigMetastore, IndexEntry};
use crate::planner::metrics::{METASTORE_ERRORS, NEW_SPLITS_SCANNED, OPERATION, SOURCE_UID};

/// Cap on splits fetched per tick. Every tick, the planner re-scans the immature published set,
/// sorted by `maturity_timestamp` ASC so the most-urgent splits are processed first when a backlog
/// exists. Splits beyond this cap aren't lost -- they bubble into range as the front of the queue
/// is merged off.
const SCAN_PAGE_SIZE: usize = 5_000;

/// Cap on the size of the `excluded_split_ids` list we send to the metastore.
/// It's a sanity max rather than some invariant.
const MAX_EXCLUDED_SPLIT_IDS: usize = 50_000;

#[derive(Debug)]
pub struct CompactionPlanner {
    state: CompactionState,
    index_config_metastore: IndexConfigMetastore,
    metastore: MetastoreServiceClient,
    cluster: Cluster,
}

const SCAN_AND_PLAN_INTERVAL: Duration = Duration::from_secs(5);
/// On initialization, we want to wait for two intervals to allow any in-progress workers to report
/// their progress, preventing us from frivolously rescheduling work.
const INITIAL_SCAN_AND_PLAN_INTERVAL: Duration = SCAN_AND_PLAN_INTERVAL.saturating_mul(2);

#[derive(Debug)]
struct ScanAndPlan;

#[derive(Debug)]
struct AwaitIndexersMigrated;

#[async_trait]
impl Actor for CompactionPlanner {
    type ObservableState = ();

    fn name(&self) -> String {
        "CompactionPlanner".to_string()
    }

    fn observable_state(&self) -> Self::ObservableState {}

    async fn initialize(&mut self, ctx: &ActorContext<Self>) -> Result<(), ActorExitStatus> {
        info!(
            "initializing compaction planner, waiting for indexers to hand off compaction in {}",
            INITIAL_SCAN_AND_PLAN_INTERVAL.pretty_display()
        );
        ctx.schedule_self_msg(INITIAL_SCAN_AND_PLAN_INTERVAL, AwaitIndexersMigrated);
        Ok(())
    }
}

#[async_trait]
impl Handler<ScanAndPlan> for CompactionPlanner {
    type Reply = ();

    async fn handle(
        &mut self,
        _msg: ScanAndPlan,
        ctx: &ActorContext<Self>,
    ) -> Result<(), ActorExitStatus> {
        if let Err(error) = ctx.protect_future(self.scan_and_plan()).await {
            error!(%error, "failed to scan metastore and/or plan merges");
        }
        self.state.check_heartbeat_timeouts();
        ctx.schedule_self_msg(SCAN_AND_PLAN_INTERVAL, ScanAndPlan);
        Ok(())
    }
}

#[async_trait]
impl Handler<AwaitIndexersMigrated> for CompactionPlanner {
    type Reply = ();

    async fn handle(
        &mut self,
        _msg: AwaitIndexersMigrated,
        ctx: &ActorContext<Self>,
    ) -> Result<(), ActorExitStatus> {
        if self.all_indexers_migrated().await {
            info!(
                "all indexers report standalone compactors enabled, starting compaction scan loop"
            );
            ctx.send_self_message(ScanAndPlan).await?;
        } else {
            rate_limited_info!(
                limit_per_min = 6,
                "waiting for indexers to report standalone compactors enabled before planning \
                 merges"
            );
            ctx.schedule_self_msg(SCAN_AND_PLAN_INTERVAL, AwaitIndexersMigrated);
        }
        Ok(())
    }
}

#[async_trait]
impl Handler<ReportStatusRequest> for CompactionPlanner {
    type Reply = CompactionResult<ReportStatusResponse>;

    async fn handle(
        &mut self,
        msg: ReportStatusRequest,
        _ctx: &ActorContext<Self>,
    ) -> Result<CompactionResult<ReportStatusResponse>, ActorExitStatus> {
        let node_id = NodeId::from_str(msg.node_id.as_str());
        self.state.process_successes(&msg.successes);
        self.state.process_failures(&msg.failures);
        self.state.update_heartbeats(&node_id, &msg.in_progress);
        self.state
            .record_compactor_status(&node_id, msg.available_slots);
        let new_tasks = self.assign_tasks(&node_id, msg.available_slots);
        Ok(Ok(ReportStatusResponse { new_tasks }))
    }
}

impl CompactionPlanner {
    pub fn new(metastore: MetastoreServiceClient, cluster: Cluster) -> Self {
        CompactionPlanner {
            state: CompactionState::default(),
            index_config_metastore: IndexConfigMetastore::new(metastore.clone()),
            metastore,
            cluster,
        }
    }

    async fn all_indexers_migrated(&self) -> bool {
        self.cluster
            .live_nodes()
            .await
            .iter()
            .filter(|node| node.is_indexer())
            .all(|node| node.enable_standalone_compactors())
    }

    async fn ingest_splits(&mut self, splits: Vec<Split>) {
        for split in splits {
            if self
                .state
                .is_split_tracked(split.split_metadata.split_id.as_str())
            {
                continue;
            }
            let Ok(index_entry) = self
                .index_config_metastore
                .get_for_split(&split.split_metadata)
                .await
            else {
                error!(split_id=%split.split_metadata.split_id, "failed to load index config, skipping split");
                continue;
            };
            if index_entry.is_split_mature(&split.split_metadata) {
                continue;
            }
            self.state.track_split(split.split_metadata);
        }
    }

    async fn scan_metastore(&self) -> Result<Vec<Split>> {
        let excluded_split_ids = self.state.tracked_split_ids(MAX_EXCLUDED_SPLIT_IDS);
        let query = ListSplitsQuery::for_all_indexes()
            .with_split_state(SplitState::Published)
            .retain_immature(OffsetDateTime::now_utc())
            .sort_by_maturity_timestamp()
            .with_limit(SCAN_PAGE_SIZE)
            .with_excluded_split_ids(excluded_split_ids);
        let request = ListSplitsRequest::try_from_list_splits_query(&query)?;
        let splits = self
            .metastore
            .list_splits(request)
            .await
            .inspect_err(|error| {
                error!(%error, "failed to list splits from metastore");
                let labels = label_values!(OPERATION => "scan");
                counter!(parent: METASTORE_ERRORS, labels: [labels]).inc();
            })?
            .collect_splits()
            .await
            .inspect_err(|error| {
                error!(%error, "failed to deserialize splits from metastore");
                let labels = label_values!(OPERATION => "collect_splits");
                counter!(parent: METASTORE_ERRORS, labels: [labels]).inc();
            })?;
        emit_metastore_scan_metrics(&splits);
        Ok(splits)
    }

    async fn scan_and_plan(&mut self) -> Result<()> {
        let new_splits = self.scan_metastore().await?;
        self.ingest_splits(new_splits).await;
        self.run_merge_policies();
        self.state.emit_metrics();
        Ok(())
    }

    fn run_merge_policies(&mut self) {
        for partition_key in self.state.partition_keys() {
            if let Some(index_entry) = self.index_config_metastore.get(&partition_key.index_uid) {
                self.state
                    .plan_partition(&partition_key, index_entry.merge_policy());
            }
        }
    }

    fn assign_tasks(&mut self, node_id: &NodeId, available_slots: u32) -> Vec<MergeTaskAssignment> {
        if available_slots == 0 || !self.state.has_pending() {
            return Vec::new();
        }
        let task_counts = self.state.in_flight_task_counts();
        let min_other_tasks = self
            .state
            .min_other_eligible_peer_tasks(node_id, &task_counts);
        let mut node_tasks = task_counts.get(node_id).copied().unwrap_or(0);
        let mut remaining_slots = available_slots;
        let mut assignments = Vec::new();

        // Assign tasks while this compactor has no more in-flight tasks than the lightest live
        // peer with free slots. This spreads scan bursts evenly across compactors without capping
        // lightly loaded or newly scaled-up compactors to a single task per RPC.
        while remaining_slots > 0 && self.state.has_pending() {
            if let Some(min_other) = min_other_tasks
                && node_tasks > min_other
            {
                break;
            }
            let Some(merge_op) = self.state.pop_one_pending() else {
                break;
            };
            let task_id = Ulid::generate().to_string();
            let Some(index_entry) = self.index_config_metastore.get(&merge_op.index_uid) else {
                error!(index_uid=%merge_op.index_uid, "index config not found for pending operation, skipping");
                continue;
            };
            let assignment = build_task_assignment(&task_id, index_entry, &merge_op);

            let split_ids = merge_op
                .operation
                .splits
                .into_iter()
                .map(|split_metadata| split_metadata.split_id)
                .collect();

            self.state
                .record_assignment(task_id, split_ids, node_id.clone());

            node_tasks += 1;
            remaining_slots -= 1;
            assignments.push(assignment);
        }
        self.state
            .update_compactor_available_slots(node_id, remaining_slots);
        assignments
    }
}

fn emit_metastore_scan_metrics(new_splits: &[Split]) {
    info!("scanned {} splits from metastore", new_splits.len());
    let counts = new_splits
        .iter()
        .counts_by(|split| &split.split_metadata.index_uid);
    for (&index_uid, &count) in counts.iter() {
        let index_label = quickwit_common::metrics::index_label(&index_uid.to_string()).to_string();
        let labels = label_values!(SOURCE_UID => index_label);
        counter!(parent: NEW_SPLITS_SCANNED, labels: [labels]).inc_by(count as u64);
    }
}

fn build_task_assignment(
    task_id: &str,
    index_entry: &IndexEntry,
    merge_op: &PendingMerge,
) -> MergeTaskAssignment {
    let splits_metadata_json = merge_op
        .operation
        .splits
        .iter()
        .map(serde_json::to_string)
        .collect::<Result<Vec<String>, _>>()
        .expect("split metadata serialization should not fail");

    MergeTaskAssignment {
        task_id: task_id.to_string(),
        splits_metadata_json,
        doc_mapping_json: index_entry.doc_mapping_json(),
        search_settings_json: index_entry.search_settings_json(),
        indexing_settings_json: index_entry.indexing_settings_json(),
        retention_policy_json: index_entry.retention_policy_json(),
        index_uid: Some(merge_op.index_uid.clone()),
        source_id: merge_op.source_id.clone(),
        index_storage_uri: index_entry.index_storage_uri(),
        merge_level: merge_op.operation.merge_level() as u64,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::ops::Bound;
    use std::time::Duration;

    use quickwit_cluster::{ChitchatTransport, create_cluster_for_test};
    use quickwit_common::ServiceStream;
    use quickwit_common::test_utils::wait_until_predicate;
    use quickwit_common::time::now_unix_timestamp_secs;
    use quickwit_config::IndexingSettings;
    use quickwit_config::merge_policy_config::{
        ConstWriteAmplificationMergePolicyConfig, MergePolicyConfig,
    };
    use quickwit_metastore::{
        IndexMetadata, IndexMetadataResponseExt, ListSplitsRequestExt, ListSplitsResponseExt,
        SortBy, Split, SplitMaturity, SplitMetadata, SplitState,
    };
    use quickwit_proto::compaction::{CompactionInProgress, CompactionSuccess};
    use quickwit_proto::metastore::{
        IndexMetadataResponse, ListSplitsResponse, MetastoreError, MockMetastoreService,
    };
    use quickwit_proto::types::{IndexUid, SplitId};

    use super::*;

    fn test_split(split_id: &str, index_uid: &IndexUid, update_timestamp: i64) -> Split {
        Split {
            split_state: SplitState::Published,
            update_timestamp,
            publish_timestamp: Some(update_timestamp),
            split_metadata: SplitMetadata {
                split_id: SplitId::from(split_id),
                index_uid: index_uid.clone(),
                source_id: "test-source".to_string(),
                node_id: "test-node".to_string(),
                num_docs: 100,
                create_timestamp: now_unix_timestamp_secs(),
                maturity: SplitMaturity::Immature {
                    maturation_period: Duration::from_hours(1),
                },
                ..Default::default()
            },
        }
    }

    fn test_index_metadata() -> IndexMetadata {
        IndexMetadata::for_test("test-index", "ram:///test-index")
    }

    /// Returns an IndexMetadata with merge_factor=2 so two splits trigger a merge.
    fn test_index_metadata_with_merge_factor_2() -> IndexMetadata {
        let mut metadata = test_index_metadata();
        metadata.index_config.indexing_settings = IndexingSettings {
            merge_policy: MergePolicyConfig::ConstWriteAmplification(
                ConstWriteAmplificationMergePolicyConfig {
                    merge_factor: 2,
                    max_merge_factor: 2,
                    ..Default::default()
                },
            ),
            ..Default::default()
        };
        metadata
    }

    fn test_index_metadata_response(index_metadata: &IndexMetadata) -> IndexMetadataResponse {
        IndexMetadataResponse::try_from_index_metadata(index_metadata).unwrap()
    }

    async fn test_cluster() -> Cluster {
        use quickwit_cluster::{ChitchatTransport, create_cluster_for_test};

        let transport = ChitchatTransport::default();
        create_cluster_for_test(Vec::new(), &["janitor"], &transport, true)
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn test_scan_metastore_query_shape_and_passthrough() {
        let index_uid = IndexUid::for_test("test-index", 0);
        let returned_splits = vec![
            test_split("a", &index_uid, 1000),
            test_split("b", &index_uid, 2000),
        ];
        let returned_clone = returned_splits.clone();
        let scan_started_at = now_unix_timestamp_secs();

        let mut mock = MockMetastoreService::new();
        mock.expect_list_splits().returning(move |req| {
            let query = req.deserialize_list_splits_query().unwrap();

            assert_eq!(query.split_states, vec![SplitState::Published]);
            assert_eq!(query.limit, Some(SCAN_PAGE_SIZE));
            assert_eq!(query.sort_by, SortBy::MaturityTimestamp);

            let Bound::Excluded(mature_at) = query.mature else {
                panic!("expected Excluded mature bound, got {:?}", query.mature);
            };
            let now_secs = now_unix_timestamp_secs();
            assert!(mature_at.unix_timestamp() >= scan_started_at);
            assert!(mature_at.unix_timestamp() <= now_secs);

            assert_eq!(query.update_timestamp.start, Bound::Unbounded);
            assert_eq!(query.update_timestamp.end, Bound::Unbounded);

            // No tracked splits → empty exclude list. The non-empty case is
            // covered by `test_scan_metastore_excludes_tracked_splits`.
            assert!(query.excluded_split_ids.is_empty());

            let response = ListSplitsResponse::try_from_splits(returned_clone.clone()).unwrap();
            Ok(ServiceStream::from(vec![Ok(response)]))
        });

        let planner = CompactionPlanner::new(
            MetastoreServiceClient::from_mock(mock),
            test_cluster().await,
        );
        let result = planner.scan_metastore().await.unwrap();

        assert_eq!(result.len(), 2);
        assert_eq!(result[0].split_metadata.split_id, "a");
        assert_eq!(result[1].split_metadata.split_id, "b");
    }

    #[tokio::test]
    async fn test_scan_metastore_excludes_tracked_splits() {
        let index_uid = IndexUid::for_test("test-index", 0);

        let mut mock = MockMetastoreService::new();
        mock.expect_list_splits().returning(move |req| {
            let query = req.deserialize_list_splits_query().unwrap();
            assert_eq!(
                query.excluded_split_ids,
                HashSet::from([SplitId::from("in-flight"), SplitId::from("tracked")])
            );

            let response = ListSplitsResponse::try_from_splits(Vec::new()).unwrap();
            Ok(ServiceStream::from(vec![Ok(response)]))
        });

        let mut planner = CompactionPlanner::new(
            MetastoreServiceClient::from_mock(mock),
            test_cluster().await,
        );
        planner.state.track_split(SplitMetadata {
            split_id: SplitId::from("tracked"),
            index_uid: index_uid.clone(),
            ..Default::default()
        });
        planner.state.update_heartbeats(
            &NodeId::from_str("test-node"),
            &[CompactionInProgress {
                task_id: "t-1".to_string(),
                index_uid: Some(index_uid.clone()),
                source_id: "src".to_string(),
                split_ids: vec!["in-flight".to_string()],
            }],
        );

        planner.scan_metastore().await.unwrap();
    }

    #[tokio::test]
    async fn test_ingest_splits_dedups_and_skips_mature() {
        let index_metadata = test_index_metadata();
        let response = test_index_metadata_response(&index_metadata);
        let index_uid = index_metadata.index_uid.clone();

        let mut mock = MockMetastoreService::new();
        mock.expect_index_metadata()
            .returning(move |_| Ok(response.clone()));

        let mut planner = CompactionPlanner::new(
            MetastoreServiceClient::from_mock(mock),
            test_cluster().await,
        );

        // Pre-populate: "in-flight" is already being compacted.
        planner.state.track_split(SplitMetadata {
            split_id: SplitId::from("in-flight"),
            index_uid: index_uid.clone(),
            ..Default::default()
        });

        let mut mature_split = test_split("mature", &index_uid, 4000);
        mature_split.split_metadata.num_docs = 20_000_000;

        let splits = vec![
            test_split("in-flight", &index_uid, 1000),
            test_split("fresh", &index_uid, 3000),
            mature_split,
        ];

        planner.ingest_splits(splits).await;

        assert!(planner.state.is_split_tracked("fresh"));
        assert!(planner.state.is_split_tracked("in-flight"));
        assert!(!planner.state.is_split_tracked("mature"));
    }

    #[tokio::test]
    async fn test_scan_and_plan_propagates_metastore_error() {
        let mut mock = MockMetastoreService::new();
        mock.expect_list_splits().returning(|_| {
            Err(MetastoreError::Internal {
                message: "test error".to_string(),
                cause: String::new(),
            })
        });

        let mut planner = CompactionPlanner::new(
            MetastoreServiceClient::from_mock(mock),
            test_cluster().await,
        );
        assert!(planner.scan_and_plan().await.is_err());
    }

    #[tokio::test]
    async fn test_ingest_splits_skips_on_config_error() {
        let index_uid = IndexUid::for_test("missing-index", 0);
        let splits = vec![test_split("orphan", &index_uid, 1000)];

        let mut mock = MockMetastoreService::new();
        mock.expect_index_metadata().returning(|_| {
            Err(MetastoreError::Internal {
                message: "test error".to_string(),
                cause: String::new(),
            })
        });

        let mut planner = CompactionPlanner::new(
            MetastoreServiceClient::from_mock(mock),
            test_cluster().await,
        );
        planner.ingest_splits(splits).await;

        assert!(!planner.state.is_split_tracked("orphan"));
    }

    #[tokio::test]
    async fn test_scan_and_plan_happy_path() {
        let index_metadata = test_index_metadata();
        let index_metadata_response = test_index_metadata_response(&index_metadata);
        let index_uid = index_metadata.index_uid.clone();

        let splits = vec![
            test_split("s1", &index_uid, 5000),
            test_split("s2", &index_uid, 6000),
        ];
        let splits_clone = splits.clone();

        let mut mock = MockMetastoreService::new();
        mock.expect_list_splits().returning(move |_| {
            let response = ListSplitsResponse::try_from_splits(splits_clone.clone()).unwrap();
            Ok(ServiceStream::from(vec![Ok(response)]))
        });
        mock.expect_index_metadata()
            .returning(move |_| Ok(index_metadata_response.clone()));

        let mut planner = CompactionPlanner::new(
            MetastoreServiceClient::from_mock(mock),
            test_cluster().await,
        );
        planner.scan_and_plan().await.unwrap();

        assert!(planner.state.is_split_tracked("s1"));
        assert!(planner.state.is_split_tracked("s2"));
    }

    #[tokio::test]
    async fn test_failed_task_is_retracked_on_next_scan() {
        // After a worker reports failure (or times out), planner-local
        // tracking is cleared. Because there is no cursor, the next scan
        // rediscovers the still-Published, still-immature splits and
        // re-tracks them.
        let index_metadata = test_index_metadata_with_merge_factor_2();
        let index_metadata_response = test_index_metadata_response(&index_metadata);
        let index_uid = index_metadata.index_uid.clone();

        let splits = vec![
            test_split("s1", &index_uid, 1000),
            test_split("s2", &index_uid, 2000),
        ];
        let splits_clone = splits.clone();

        let mut mock = MockMetastoreService::new();
        mock.expect_list_splits().returning(move |_| {
            let response = ListSplitsResponse::try_from_splits(splits_clone.clone()).unwrap();
            Ok(ServiceStream::from(vec![Ok(response)]))
        });
        mock.expect_index_metadata()
            .returning(move |_| Ok(index_metadata_response.clone()));

        let mut planner = CompactionPlanner::new(
            MetastoreServiceClient::from_mock(mock),
            test_cluster().await,
        );
        let node_id = NodeId::from_str("worker-1");

        planner.scan_and_plan().await.unwrap();
        let assignments = planner.assign_tasks(&node_id, 10);
        assert_eq!(assignments.len(), 1);
        let task_id = assignments[0].task_id.clone();
        assert!(planner.state.is_split_tracked("s1"));
        assert!(planner.state.is_split_tracked("s2"));

        // Worker reports failure; planner forgets the splits.
        planner
            .state
            .process_failures(&[quickwit_proto::compaction::CompactionFailure {
                task_id,
                error_message: "boom".to_string(),
            }]);
        assert!(!planner.state.is_split_tracked("s1"));
        assert!(!planner.state.is_split_tracked("s2"));

        // Next scan rediscovers them and re-tracks them.
        planner.scan_and_plan().await.unwrap();
        assert!(planner.state.is_split_tracked("s1"));
        assert!(planner.state.is_split_tracked("s2"));
    }

    /// Helper: creates a planner with merge_factor=2, ingests the given splits,
    /// and runs merge policies. Returns the planner ready for `assign_tasks`.
    async fn planner_with_pending_merges(split_ids: &[&str]) -> (CompactionPlanner, IndexUid) {
        let index_metadata = test_index_metadata_with_merge_factor_2();
        let index_uid = index_metadata.index_uid.clone();
        let response = test_index_metadata_response(&index_metadata);

        let mut mock = MockMetastoreService::new();
        mock.expect_index_metadata()
            .returning(move |_| Ok(response.clone()));
        mock.expect_list_splits().returning(|_| {
            Ok(ServiceStream::from(vec![Ok(
                ListSplitsResponse::try_from_splits(Vec::new()).unwrap(),
            )]))
        });

        let mut planner = CompactionPlanner::new(
            MetastoreServiceClient::from_mock(mock),
            test_cluster().await,
        );

        let splits: Vec<Split> = split_ids
            .iter()
            .enumerate()
            .map(|(i, id)| test_split(id, &index_uid, (i + 1) as i64 * 1000))
            .collect();
        planner.ingest_splits(splits).await;
        planner.run_merge_policies();
        (planner, index_uid)
    }

    #[tokio::test]
    async fn test_assign_tasks_returns_assignments_and_drains_queue() {
        let (mut planner, index_uid) = planner_with_pending_merges(&["s1", "s2"]).await;
        let node_id = NodeId::from_str("worker-1");

        // First call: get the assignment.
        let assignments = planner.assign_tasks(&node_id, 10);
        assert_eq!(assignments.len(), 1);

        let assignment = &assignments[0];
        assert!(!assignment.task_id.is_empty());
        assert_eq!(assignment.splits_metadata_json.len(), 2);
        assert_eq!(assignment.index_uid, Some(index_uid));
        assert_eq!(assignment.source_id, "test-source");
        assert!(!assignment.doc_mapping_json.is_empty());
        assert!(!assignment.index_storage_uri.is_empty());

        // Second call: queue is drained, no more assignments.
        let assignments = planner.assign_tasks(&node_id, 10);
        assert!(assignments.is_empty());
    }

    #[tokio::test]
    async fn test_assign_tasks_respects_available_slots() {
        // 4 splits with merge_factor=2 produces 2 merge operations.
        let (mut planner, _) = planner_with_pending_merges(&["s1", "s2", "s3", "s4"]).await;
        let node_id = NodeId::from_str("worker-1");

        // Zero available slots yields no assignments.
        let assignments = planner.assign_tasks(&node_id, 0);
        assert!(assignments.is_empty());

        // Request only 1 slot.
        let assignments = planner.assign_tasks(&node_id, 1);
        assert_eq!(assignments.len(), 1);

        // The remaining operation is still pending.
        let assignments = planner.assign_tasks(&node_id, 10);
        assert_eq!(assignments.len(), 1);
    }

    #[tokio::test]
    async fn test_assign_tasks_spreads_burst_across_idle_workers() {
        // 6 splits with merge_factor=2 produces 3 merge operations.
        let (mut planner, _) =
            planner_with_pending_merges(&["s1", "s2", "s3", "s4", "s5", "s6"]).await;
        let worker_a = NodeId::from_str("worker-a");
        let worker_b = NodeId::from_str("worker-b");
        let worker_c = NodeId::from_str("worker-c");

        // All 3 workers have recently reported free slots.
        planner.state.record_compactor_status(&worker_a, 10);
        planner.state.record_compactor_status(&worker_b, 10);
        planner.state.record_compactor_status(&worker_c, 10);

        // Even when each worker advertises 10 slots, tasks spread 1 per worker because each
        // worker stops once its in-flight task count exceeds the lightest idle peer (0).
        assert_eq!(planner.assign_tasks(&worker_a, 10).len(), 1);
        assert_eq!(planner.assign_tasks(&worker_b, 10).len(), 1);
        assert_eq!(planner.assign_tasks(&worker_c, 10).len(), 1);
        assert!(planner.assign_tasks(&worker_a, 10).is_empty());
    }

    #[tokio::test]
    async fn test_assign_tasks_prefers_least_loaded_worker_and_fills_backlog() {
        // 10 splits with merge_factor=2 produces 5 merge operations.
        let (mut planner, _) = planner_with_pending_merges(&[
            "s1", "s2", "s3", "s4", "s5", "s6", "s7", "s8", "s9", "s10",
        ])
        .await;
        let worker_a = NodeId::from_str("worker-a");
        let worker_b = NodeId::from_str("worker-b");

        // worker-a already has 3 in-flight tasks; worker-b is idle with 4 slots.
        for idx in 1..=3 {
            planner.state.record_assignment(
                format!("a-{idx}"),
                HashSet::from([SplitId::from(format!("existing-a-{idx}"))]),
                worker_a.clone(),
            );
        }
        planner.state.record_compactor_status(&worker_a, 4);
        planner.state.record_compactor_status(&worker_b, 4);

        // worker-a (3 tasks) yields to idle worker-b (0 tasks).
        assert!(planner.assign_tasks(&worker_a, 4).is_empty());

        // worker-b takes all 4 of its available slots in a single RPC (0 -> 4 tasks).
        assert_eq!(planner.assign_tasks(&worker_b, 4).len(), 4);

        // worker-b now has 0 remaining slots (and 4 > 3 tasks), so worker-a picks up the remaining
        // pending task immediately.
        assert_eq!(planner.assign_tasks(&worker_a, 4).len(), 1);
        assert!(planner.assign_tasks(&worker_a, 4).is_empty());
    }

    #[tokio::test]
    async fn test_assign_tasks_ignores_full_and_stale_peers() {
        // 4 splits with merge_factor=2 produces 2 merge operations.
        let (mut planner, _) = planner_with_pending_merges(&["s1", "s2", "s3", "s4"]).await;
        let worker_a = NodeId::from_str("worker-a");
        let worker_full = NodeId::from_str("worker-full");
        let worker_stale = NodeId::from_str("worker-stale");

        planner.state.record_assignment(
            "existing-a".to_string(),
            HashSet::from([SplitId::from("existing-s1")]),
            worker_a.clone(),
        );
        planner.state.record_compactor_status(&worker_a, 4);
        planner.state.record_compactor_status(&worker_full, 0);
        planner.state.record_compactor_status(&worker_stale, 4);
        planner.state.expire_compactor_peer(&worker_stale);

        // Neither worker-full (0 available slots) nor worker-stale (past TTL) blocks worker-a.
        assert_eq!(planner.assign_tasks(&worker_a, 4).len(), 2);
    }

    #[tokio::test]
    async fn test_assign_tasks_tracks_exhausted_slots_after_peer_assignment() {
        // 6 splits with merge_factor=2 produces 3 merge operations.
        let (mut planner, _) =
            planner_with_pending_merges(&["s1", "s2", "s3", "s4", "s5", "s6"]).await;
        let worker_a = NodeId::from_str("worker-a");
        let worker_b = NodeId::from_str("worker-b");

        for idx in 1..=3 {
            planner.state.record_assignment(
                format!("a-{idx}"),
                HashSet::from([SplitId::from(format!("existing-a-{idx}"))]),
                worker_a.clone(),
            );
        }
        planner.state.record_compactor_status(&worker_a, 4);
        planner.state.record_compactor_status(&worker_b, 1);

        // worker-b fills its single free slot; its tracked available_slots drops to 0.
        assert_eq!(planner.assign_tasks(&worker_b, 1).len(), 1);

        // Even though worker-b still has fewer tasks (1 < 3), it has 0 free slots remaining so
        // worker-a immediately picks up the remaining 2 pending tasks.
        assert_eq!(planner.assign_tasks(&worker_a, 4).len(), 2);
    }

    #[tokio::test]
    async fn test_report_status_success_frees_splits_for_future_merges() {
        let (mut planner, index_uid) = planner_with_pending_merges(&["s1", "s2"]).await;
        let node_id = NodeId::from_str("worker-1");

        let assignments = planner.assign_tasks(&node_id, 10);
        assert_eq!(assignments.len(), 1);
        let task_id = assignments[0].task_id.clone();

        // Report success for the task.
        planner
            .state
            .process_successes(&[CompactionSuccess { task_id }]);

        // The original splits are no longer tracked. Re-ingesting them
        // (simulating the merged output being immature) creates new work.
        let new_splits = vec![
            test_split("s5", &index_uid, 5000),
            test_split("s6", &index_uid, 6000),
        ];
        planner.ingest_splits(new_splits).await;
        planner.run_merge_policies();

        let assignments = planner.assign_tasks(&node_id, 10);
        assert_eq!(assignments.len(), 1);
        assert_eq!(assignments[0].splits_metadata_json.len(), 2);
    }

    async fn migrated_indexer(seeds: Vec<String>, transport: &ChitchatTransport) -> Cluster {
        let cluster = create_cluster_for_test(seeds, &["indexer"], transport, true)
            .await
            .unwrap();
        cluster.set_self_enable_standalone_compactors(true).await;
        cluster
    }

    async fn wait_for_indexer_count(cluster: &Cluster, expected: usize) {
        let cluster = cluster.clone();
        wait_until_predicate(
            move || {
                let cluster = cluster.clone();
                async move {
                    cluster
                        .live_nodes()
                        .await
                        .iter()
                        .filter(|node| node.is_indexer())
                        .count()
                        == expected
                }
            },
            Duration::from_secs(10),
            Duration::from_millis(100),
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn test_gate_opens_only_after_indexer_rollout() {
        let transport = ChitchatTransport::default();
        let janitor_cluster = create_cluster_for_test(Vec::new(), &["janitor"], &transport, true)
            .await
            .unwrap();
        let seeds = vec![janitor_cluster.gossip_listen_addr.to_string()];
        let planner = CompactionPlanner::new(
            MetastoreServiceClient::from_mock(MockMetastoreService::new()),
            janitor_cluster.clone(),
        );

        assert!(planner.all_indexers_migrated().await);

        let old_indexer_1 = create_cluster_for_test(seeds.clone(), &["indexer"], &transport, true)
            .await
            .unwrap();
        let old_indexer_2 = create_cluster_for_test(seeds.clone(), &["indexer"], &transport, true)
            .await
            .unwrap();
        wait_for_indexer_count(&janitor_cluster, 2).await;
        assert!(!planner.all_indexers_migrated().await);

        let new_indexer_1 = migrated_indexer(seeds.clone(), &transport).await;
        wait_for_indexer_count(&janitor_cluster, 3).await;
        assert!(!planner.all_indexers_migrated().await);

        let new_indexer_2 = migrated_indexer(seeds.clone(), &transport).await;
        drop(old_indexer_1);
        drop(old_indexer_2);

        wait_for_indexer_count(&janitor_cluster, 2).await;
        assert!(planner.all_indexers_migrated().await);

        drop(new_indexer_1);
        drop(new_indexer_2);
    }
}
