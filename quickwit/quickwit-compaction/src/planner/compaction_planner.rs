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

use std::collections::HashSet;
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
use quickwit_proto::types::{NodeId, SplitId};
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

/// Cap on sequential pages fetched in a single tick when tracked/quarantined splits overflow
/// `MAX_EXCLUDED_SPLIT_IDS` and fill the leading metastore page.
const MAX_SCAN_OVERFLOW_PAGES: usize = 16;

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
struct ScanOverflowPage(OverflowScanState);

#[derive(Debug)]
struct OverflowScanState {
    page_size: usize,
    excluded_split_ids: HashSet<SplitId>,
    now: OffsetDateTime,
    collected: Vec<Split>,
    seen_split_ids: HashSet<SplitId>,
    offset: usize,
    pages_fetched: usize,
}

impl OverflowScanState {
    fn new(page_size: usize, excluded_split_ids: HashSet<SplitId>) -> Self {
        Self {
            page_size,
            excluded_split_ids,
            now: OffsetDateTime::now_utc(),
            collected: Vec::new(),
            seen_split_ids: HashSet::new(),
            offset: 0,
            pages_fetched: 0,
        }
    }
}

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
        // Check timeouts before awaiting metastore I/O so status reports queued during the
        // previous scan have already been handled.
        self.state.check_heartbeat_timeouts();
        self.state.release_expired_backoffs();
        let excluded_split_ids = self.state.tracked_split_ids(MAX_EXCLUDED_SPLIT_IDS);
        let scan = OverflowScanState::new(SCAN_PAGE_SIZE, excluded_split_ids);
        self.advance_scan_or_reschedule(scan, ctx).await?;
        Ok(())
    }
}

#[async_trait]
impl Handler<ScanOverflowPage> for CompactionPlanner {
    type Reply = ();

    async fn handle(
        &mut self,
        msg: ScanOverflowPage,
        ctx: &ActorContext<Self>,
    ) -> Result<(), ActorExitStatus> {
        self.advance_scan_or_reschedule(msg.0, ctx).await?;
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

    #[cfg(test)]
    async fn scan_metastore(&self) -> Result<Vec<Split>> {
        self.scan_metastore_with_limits(SCAN_PAGE_SIZE, MAX_EXCLUDED_SPLIT_IDS)
            .await
    }

    async fn advance_scan_or_reschedule(
        &mut self,
        mut scan: OverflowScanState,
        ctx: &ActorContext<Self>,
    ) -> Result<(), ActorExitStatus> {
        match ctx.protect_future(self.fetch_scan_page(&mut scan)).await {
            Ok(true) => {
                // Enqueue the next overflow page behind any pending `ReportStatusRequest`s
                // so worker heartbeats are processed between metastore pages.
                ctx.send_self_message(ScanOverflowPage(scan)).await?;
            }
            Ok(false) => {
                scan.collected.truncate(scan.page_size);
                emit_metastore_scan_metrics(&scan.collected);
                ctx.protect_future(self.finish_scan(scan.collected)).await;
                ctx.schedule_self_msg(SCAN_AND_PLAN_INTERVAL, ScanAndPlan);
            }
            Err(error) => {
                error!(%error, "failed to scan metastore and/or plan merges");
                ctx.schedule_self_msg(SCAN_AND_PLAN_INTERVAL, ScanAndPlan);
            }
        }
        Ok(())
    }

    async fn finish_scan(&mut self, new_splits: Vec<Split>) {
        self.ingest_splits(new_splits).await;
        self.run_merge_policies();
        self.state.emit_metrics();
    }

    async fn fetch_scan_page(&self, scan: &mut OverflowScanState) -> Result<bool> {
        let mut query = ListSplitsQuery::for_all_indexes()
            .with_split_state(SplitState::Published)
            .retain_immature(scan.now)
            .sort_by_maturity_timestamp()
            .with_limit(scan.page_size)
            .with_excluded_split_ids(scan.excluded_split_ids.clone());
        if scan.offset > 0 {
            query = query.with_offset(scan.offset);
        }
        let request = ListSplitsRequest::try_from_list_splits_query(&query)?;
        let page_result = async {
            self.metastore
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
                })
        }
        .await;
        let page = match page_result {
            Ok(page) => page,
            Err(_) if !scan.collected.is_empty() => return Ok(false),
            Err(error) => return Err(error.into()),
        };
        let page_len = page.len();
        let mut saw_new_split = false;
        for split in page {
            if !scan
                .seen_split_ids
                .insert(split.split_metadata.split_id.clone())
            {
                continue;
            }
            saw_new_split = true;
            if !self
                .state
                .is_split_tracked(split.split_metadata.split_id.as_str())
            {
                scan.collected.push(split);
            }
        }
        scan.offset += page_len;
        scan.pages_fetched += 1;
        Ok(page_len >= scan.page_size
            && scan.collected.len() < scan.page_size
            && saw_new_split
            && scan.pages_fetched < MAX_SCAN_OVERFLOW_PAGES)
    }

    #[cfg(test)]
    async fn scan_metastore_with_limits(
        &self,
        page_size: usize,
        max_excluded_split_ids: usize,
    ) -> Result<Vec<Split>> {
        let excluded_split_ids = self.state.tracked_split_ids(max_excluded_split_ids);
        let mut scan = OverflowScanState::new(page_size, excluded_split_ids);
        while self.fetch_scan_page(&mut scan).await? {}
        scan.collected.truncate(page_size);
        emit_metastore_scan_metrics(&scan.collected);
        Ok(scan.collected)
    }

    #[cfg(test)]
    async fn scan_and_plan(&mut self) -> Result<()> {
        self.state.release_expired_backoffs();
        let new_splits = self.scan_metastore().await?;
        self.finish_scan(new_splits).await;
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
        let pending_merge_ops = self.state.pop_pending(available_slots as usize);
        let mut assignments = Vec::with_capacity(pending_merge_ops.len());

        for merge_op in pending_merge_ops {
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

            assignments.push(assignment);
        }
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
    use std::time::{Duration, Instant};

    use quickwit_cluster::{ChitchatTransport, create_cluster_for_test};
    use quickwit_common::ServiceStream;
    use quickwit_common::test_utils::wait_until_predicate;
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
    use time::OffsetDateTime;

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
                create_timestamp: OffsetDateTime::now_utc().unix_timestamp(),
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
        let scan_started_at = OffsetDateTime::now_utc().unix_timestamp();

        let mut mock = MockMetastoreService::new();
        mock.expect_list_splits().returning(move |req| {
            let query = req.deserialize_list_splits_query().unwrap();

            assert_eq!(query.split_states, vec![SplitState::Published]);
            assert_eq!(query.limit, Some(SCAN_PAGE_SIZE));
            assert_eq!(query.sort_by, SortBy::MaturityTimestamp);

            let Bound::Excluded(mature_at) = query.mature else {
                panic!("expected Excluded mature bound, got {:?}", query.mature);
            };
            let now_secs = OffsetDateTime::now_utc().unix_timestamp();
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
    async fn test_failed_task_is_retracked_after_backoff_and_quarantined() {
        // After a worker reports failure (or times out), the splits enter
        // exponential backoff so they are not re-planned immediately. Once the
        // backoff expires, the next scan rediscovers them until they reach
        // MAX_COMPACTION_FAILURES and are quarantined.
        let index_metadata = test_index_metadata_with_merge_factor_2();
        let index_metadata_response = test_index_metadata_response(&index_metadata);
        let index_uid = index_metadata.index_uid.clone();

        let splits = vec![
            test_split("s1", &index_uid, 1000),
            test_split("s2", &index_uid, 2000),
        ];
        let splits_clone = splits.clone();

        let mut mock = MockMetastoreService::new();
        mock.expect_list_splits().returning(move |req| {
            let query = req.deserialize_list_splits_query().unwrap();
            let remaining: Vec<Split> = splits_clone
                .iter()
                .filter(|s| {
                    !query
                        .excluded_split_ids
                        .contains(&s.split_metadata.split_id)
                })
                .cloned()
                .collect();
            let response = ListSplitsResponse::try_from_splits(remaining).unwrap();
            Ok(ServiceStream::from(vec![Ok(response)]))
        });
        mock.expect_index_metadata()
            .returning(move |_| Ok(index_metadata_response.clone()));

        let mut planner = CompactionPlanner::new(
            MetastoreServiceClient::from_mock(mock),
            test_cluster().await,
        );
        let node_id = NodeId::from_str("worker-1");

        for attempt in 1..=crate::planner::compaction_state::MAX_COMPACTION_FAILURES {
            planner.scan_and_plan().await.unwrap();
            let assignments = planner.assign_tasks(&node_id, 10);
            assert_eq!(assignments.len(), 1);
            let task_id = assignments[0].task_id.clone();

            planner
                .state
                .process_failures(&[quickwit_proto::compaction::CompactionFailure {
                    task_id,
                    error_message: "boom".to_string(),
                }]);
            // Immediately after failure, splits are backed off and excluded from scans.
            planner.scan_and_plan().await.unwrap();
            assert!(planner.assign_tasks(&node_id, 10).is_empty());

            if attempt < crate::planner::compaction_state::MAX_COMPACTION_FAILURES {
                let backoff = crate::planner::compaction_state::INITIAL_FAILURE_BACKOFF
                    .saturating_mul(2u32.saturating_pow(attempt - 1));
                planner
                    .state
                    .release_expired_backoffs_at(Instant::now() + backoff);
            }
        }

        // Even after a long wait, quarantined splits are not re-assigned.
        planner
            .state
            .release_expired_backoffs_at(Instant::now() + Duration::from_hours(24));
        planner.scan_and_plan().await.unwrap();
        assert!(planner.assign_tasks(&node_id, 10).is_empty());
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

        // Request only 1 slot.
        let assignments = planner.assign_tasks(&node_id, 1);
        assert_eq!(assignments.len(), 1);

        // The remaining operation is still pending.
        let assignments = planner.assign_tasks(&node_id, 10);
        assert_eq!(assignments.len(), 1);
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

    #[tokio::test]
    async fn test_scan_metastore_paginates_past_unexcluded_quarantined_splits() {
        let index_metadata = test_index_metadata_with_merge_factor_2();
        let index_uid = index_metadata.index_uid.clone();

        let tracked_1 = test_split("tracked-1", &index_uid, 100);
        let tracked_2 = test_split("tracked-2", &index_uid, 200);
        let quar_1 = test_split("quar-1", &index_uid, 300);
        let quar_2 = test_split("quar-2", &index_uid, 400);
        let fresh_1 = test_split("fresh-1", &index_uid, 500);
        let fresh_2 = test_split("fresh-2", &index_uid, 600);
        let all_splits = [
            tracked_1.clone(),
            tracked_2.clone(),
            quar_1,
            quar_2,
            fresh_1,
            fresh_2,
        ];

        let mut mock = MockMetastoreService::new();
        mock.expect_list_splits().returning(move |req| {
            let query = req.deserialize_list_splits_query().unwrap();
            let offset = query.offset.unwrap_or(0);
            let limit = query.limit.unwrap_or(usize::MAX);
            let page: Vec<Split> = all_splits
                .iter()
                .filter(|s| {
                    !query
                        .excluded_split_ids
                        .contains(&s.split_metadata.split_id)
                })
                .skip(offset)
                .take(limit)
                .cloned()
                .collect();
            let response = ListSplitsResponse::try_from_splits(page).unwrap();
            Ok(ServiceStream::from(vec![Ok(response)]))
        });

        let mut planner = CompactionPlanner::new(
            MetastoreServiceClient::from_mock(mock),
            test_cluster().await,
        );
        planner.state.track_split(tracked_1.split_metadata);
        planner.state.track_split(tracked_2.split_metadata);
        let node_id = NodeId::from_str("worker-1");
        for q in ["quar-1", "quar-2"] {
            for attempt in 1..=crate::planner::compaction_state::MAX_COMPACTION_FAILURES {
                let task_id = format!("{q}-{attempt}");
                planner.state.record_assignment(
                    task_id.clone(),
                    HashSet::from([quickwit_proto::types::SplitId::from(q)]),
                    node_id.clone(),
                );
                planner
                    .state
                    .process_failures(&[quickwit_proto::compaction::CompactionFailure {
                        task_id,
                        error_message: "boom".to_string(),
                    }]);
            }
        }

        // Only 2 excluded IDs fit, leaving quar-1 and quar-2 unexcluded at the front of the scan.
        let scanned = planner.scan_metastore_with_limits(2, 2).await.unwrap();
        let scanned_ids: Vec<&str> = scanned
            .iter()
            .map(|s| s.split_metadata.split_id.as_str())
            .collect();
        assert_eq!(scanned_ids, vec!["fresh-1", "fresh-2"]);
    }

    #[tokio::test]
    async fn test_scan_metastore_preserves_collected_splits_when_overflow_page_fails() {
        let index_uid = IndexUid::for_test("test-index", 0);
        let quar_1 = test_split("quar-1", &index_uid, 100);
        let fresh_1 = test_split("fresh-1", &index_uid, 200);
        let first_page = vec![quar_1, fresh_1];

        let mut mock = MockMetastoreService::new();
        mock.expect_list_splits().times(2).returning(move |req| {
            let query = req.deserialize_list_splits_query().unwrap();
            if query.offset.unwrap_or(0) == 0 {
                let response = ListSplitsResponse::try_from_splits(first_page.clone()).unwrap();
                Ok(ServiceStream::from(vec![Ok(response)]))
            } else {
                Err(MetastoreError::Internal {
                    message: "transient error".to_string(),
                    cause: String::new(),
                })
            }
        });

        let mut planner = CompactionPlanner::new(
            MetastoreServiceClient::from_mock(mock),
            test_cluster().await,
        );
        let node_id = NodeId::from_str("worker-1");
        for attempt in 1..=crate::planner::compaction_state::MAX_COMPACTION_FAILURES {
            let task_id = format!("quar-1-{attempt}");
            planner.state.record_assignment(
                task_id.clone(),
                HashSet::from([quickwit_proto::types::SplitId::from("quar-1")]),
                node_id.clone(),
            );
            planner
                .state
                .process_failures(&[quickwit_proto::compaction::CompactionFailure {
                    task_id,
                    error_message: "boom".to_string(),
                }]);
        }

        let scanned = planner.scan_metastore_with_limits(2, 0).await.unwrap();
        let scanned_ids: Vec<&str> = scanned
            .iter()
            .map(|s| s.split_metadata.split_id.as_str())
            .collect();
        assert_eq!(scanned_ids, vec!["fresh-1"]);
    }

    #[tokio::test]
    async fn test_status_report_is_handled_between_overflow_scan_pages() {
        use std::sync::{Arc, Mutex};

        use quickwit_actors::Universe;
        use tokio::sync::Notify;

        let index_uid = IndexUid::for_test("test-index", 0);
        let tracked = test_split("tracked-0", &index_uid, 100);
        let tracked_for_mock = tracked.clone();

        let page0_entered = Arc::new(Notify::new());
        let release_page0 = Arc::new(Notify::new());
        let page1_done = Arc::new(Notify::new());
        let events: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));

        let page0_entered_c = page0_entered.clone();
        let release_page0_c = release_page0.clone();
        let page1_done_c = page1_done.clone();
        let events_c = events.clone();

        let mut mock = MockMetastoreService::new();
        mock.expect_list_splits().returning(move |req| {
            let query = req.deserialize_list_splits_query().unwrap();
            let offset = query.offset.unwrap_or(0);
            if offset == 0 {
                events_c.lock().unwrap().push("page0");
                let (tx, stream) = ServiceStream::new_bounded(1);
                let release = release_page0_c.clone();
                let response =
                    ListSplitsResponse::try_from_splits(vec![tracked_for_mock.clone()]).unwrap();
                tokio::spawn(async move {
                    release.notified().await;
                    let _ = tx.send(Ok(response)).await;
                });
                page0_entered_c.notify_one();
                Ok(stream)
            } else {
                events_c.lock().unwrap().push("page1");
                page1_done_c.notify_one();
                let response = ListSplitsResponse::try_from_splits(Vec::new()).unwrap();
                Ok(ServiceStream::from(vec![Ok(response)]))
            }
        });

        let mut planner = CompactionPlanner::new(
            MetastoreServiceClient::from_mock(mock),
            test_cluster().await,
        );
        planner.state.track_split(tracked.split_metadata);

        let universe = Universe::new();
        let (mailbox, _handle) = universe.spawn_builder().spawn(planner);

        mailbox
            .send_message(super::ScanOverflowPage(super::OverflowScanState::new(
                1,
                HashSet::new(),
            )))
            .await
            .unwrap();
        page0_entered.notified().await;

        let report_fut = mailbox.ask_for_res(ReportStatusRequest {
            node_id: "worker-1".to_string(),
            available_slots: 0,
            in_progress: Vec::new(),
            successes: Vec::new(),
            failures: Vec::new(),
        });
        release_page0.notify_one();

        let _resp = tokio::time::timeout(Duration::from_secs(5), report_fut)
            .await
            .expect("status report should complete before page 1 runs")
            .unwrap();
        assert_eq!(*events.lock().unwrap(), vec!["page0"]);

        tokio::time::timeout(Duration::from_secs(5), page1_done.notified())
            .await
            .expect("overflow page 1 should run after status report");
        assert_eq!(*events.lock().unwrap(), vec!["page0", "page1"]);

        universe.assert_quit().await;
    }
}
