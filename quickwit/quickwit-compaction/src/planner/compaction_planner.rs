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
use tracing::{error, info, warn};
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

/// Cap on sequential pages fetched in a single tick when skipped splits overflow
/// `MAX_EXCLUDED_SPLIT_IDS` and fill the leading metastore page.
const MAX_SCAN_OVERFLOW_PAGES: usize = 16;

const MAX_UNAVAILABLE_MAPPING_SPLITS: usize = 50_000;
pub(crate) const UNAVAILABLE_MAPPING_RETRY_DELAY: Duration = Duration::from_secs(60);

#[derive(Debug)]
pub struct CompactionPlanner {
    state: CompactionState,
    index_config_metastore: IndexConfigMetastore,
    metastore: MetastoreServiceClient,
    cluster: Cluster,
    unavailable_mapping_splits: HashMap<SplitId, Instant>,
    unavailable_mapping_order: VecDeque<SplitId>,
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
            unavailable_mapping_splits: HashMap::new(),
            unavailable_mapping_order: VecDeque::new(),
        }
    }

    fn record_unavailable_mapping_split(&mut self, split_id: SplitId, now: Instant) {
        let retry_at = now + UNAVAILABLE_MAPPING_RETRY_DELAY;
        if self
            .unavailable_mapping_splits
            .insert(split_id.clone(), retry_at)
            .is_none()
        {
            self.unavailable_mapping_order.push_back(split_id);
            while self.unavailable_mapping_order.len() > MAX_UNAVAILABLE_MAPPING_SPLITS {
                if let Some(evicted) = self.unavailable_mapping_order.pop_front() {
                    self.unavailable_mapping_splits.remove(&evicted);
                }
            }
        }
    }

    pub(crate) fn release_expired_unavailable_mapping_splits_at(&mut self, now: Instant) {
        self.unavailable_mapping_splits
            .retain(|_, retry_at| now < *retry_at);
        if self.unavailable_mapping_order.len() > self.unavailable_mapping_splits.len() * 2 {
            self.unavailable_mapping_order
                .retain(|id| self.unavailable_mapping_splits.contains_key(id));
        }
    }

    fn is_split_excluded_from_scan(&self, split_id: &str) -> bool {
        self.state.is_split_tracked(split_id)
            || self.unavailable_mapping_splits.contains_key(split_id)
    }

    fn scan_excluded_split_ids(&self, max_size: usize) -> HashSet<SplitId> {
        let mut excluded = self.state.tracked_split_ids(max_size);
        if excluded.len() < max_size {
            excluded.extend(
                self.unavailable_mapping_splits
                    .keys()
                    .take(max_size - excluded.len())
                    .cloned(),
            );
        }
        excluded
    }

    async fn all_indexers_migrated(&self) -> bool {
        self.cluster
            .live_nodes()
            .await
            .iter()
            .filter(|node| node.is_indexer())
            .all(|node| node.enable_standalone_compactors())
    }

    #[cfg(test)]
    async fn ingest_splits(&mut self, splits: Vec<Split>) {
        self.ingest_splits_at(splits, Instant::now()).await;
    }

    async fn ingest_splits_at(&mut self, splits: Vec<Split>, now: Instant) {
        for split in splits {
            if self.is_split_excluded_from_scan(split.split_metadata.split_id.as_str()) {
                continue;
            }
            let Ok(index_entry) = self
                .index_config_metastore
                .get_or_fetch_at(
                    &split.split_metadata.index_uid,
                    &split.split_metadata.doc_mapping_uid,
                    now,
                )
                .await
            else {
                error!(split_id=%split.split_metadata.split_id, "failed to load index config, skipping split");
                continue;
            };
            if index_entry.is_split_mature(&split.split_metadata) {
                continue;
            }
            if !index_entry.has_doc_mapping(&split.split_metadata.doc_mapping_uid) {
                warn!(
                    split_id=%split.split_metadata.split_id,
                    index_uid=%split.split_metadata.index_uid,
                    doc_mapping_uid=%split.split_metadata.doc_mapping_uid,
                    "doc mapping version not found for split, skipping compaction scheduling"
                );
                self.record_unavailable_mapping_split(split.split_metadata.split_id, now);
                continue;
            }
            self.state.track_split(split.split_metadata);
        }
    }

    async fn scan_metastore(&self) -> Result<Vec<Split>> {
        self.scan_metastore_with_limits(SCAN_PAGE_SIZE, MAX_EXCLUDED_SPLIT_IDS)
            .await
    }

    async fn scan_metastore_with_limits(
        &self,
        page_size: usize,
        max_excluded_split_ids: usize,
    ) -> Result<Vec<Split>> {
        let excluded_split_ids = self.scan_excluded_split_ids(max_excluded_split_ids);
        let now = OffsetDateTime::now_utc();
        let mut collected = Vec::new();
        let mut seen_split_ids = HashSet::new();
        let mut offset = 0;

        for _ in 0..MAX_SCAN_OVERFLOW_PAGES {
            let mut query = ListSplitsQuery::for_all_indexes()
                .with_split_state(SplitState::Published)
                .retain_immature(now)
                .sort_by_maturity_timestamp()
                .with_limit(page_size)
                .with_excluded_split_ids(excluded_split_ids.clone());
            if offset > 0 {
                query = query.with_offset(offset);
            }
            let request = ListSplitsRequest::try_from_list_splits_query(&query)?;
            let page = self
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
            let page_len = page.len();
            let mut saw_new_split = false;
            for split in page {
                if !seen_split_ids.insert(split.split_metadata.split_id.clone()) {
                    continue;
                }
                saw_new_split = true;
                if !self.is_split_excluded_from_scan(split.split_metadata.split_id.as_str()) {
                    collected.push(split);
                }
            }
            if page_len < page_size || collected.len() >= page_size || !saw_new_split {
                break;
            }
            offset += page_len;
        }
        collected.truncate(page_size);
        emit_metastore_scan_metrics(&collected);
        Ok(collected)
    }

    async fn scan_and_plan(&mut self) -> Result<()> {
        self.scan_and_plan_at(Instant::now()).await
    }

    pub(crate) async fn scan_and_plan_at(&mut self, now: Instant) -> Result<()> {
        self.release_expired_unavailable_mapping_splits_at(now);
        let new_splits = self.scan_metastore().await?;
        self.ingest_splits_at(new_splits, now).await;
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
        let pending_merge_ops = self.state.pop_pending(available_slots as usize);
        let mut assignments = Vec::with_capacity(pending_merge_ops.len());

        for merge_op in pending_merge_ops {
            let task_id = Ulid::generate().to_string();
            let Some(index_entry) = self.index_config_metastore.get(&merge_op.index_uid) else {
                error!(index_uid=%merge_op.index_uid, "index config not found for pending operation, skipping");
                continue;
            };
            let (Some(doc_mapping_json), Some(search_settings_json)) = (
                index_entry.doc_mapping_json_for(&merge_op.doc_mapping_uid),
                index_entry.search_settings_json_for(&merge_op.doc_mapping_uid),
            ) else {
                error!(
                    index_uid=%merge_op.index_uid,
                    doc_mapping_uid=%merge_op.doc_mapping_uid,
                    "doc mapping version not found for pending operation, skipping"
                );
                continue;
            };
            let assignment = build_task_assignment(
                &task_id,
                index_entry,
                doc_mapping_json,
                search_settings_json,
                &merge_op,
            );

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
    doc_mapping_json: String,
    search_settings_json: String,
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
        doc_mapping_json,
        search_settings_json,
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
    async fn test_assign_tasks_uses_partition_doc_mapping_after_schema_update() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        use quickwit_doc_mapper::DocMapping;
        use quickwit_proto::types::DocMappingUid;

        let uid_v1 = DocMappingUid::for_test(1);
        let uid_v2 = DocMappingUid::for_test(2);

        let mut meta_v1 = test_index_metadata_with_merge_factor_2();
        meta_v1.index_config.doc_mapping.doc_mapping_uid = uid_v1;
        let resp_v1 = test_index_metadata_response(&meta_v1);

        let mut meta_v2 = test_index_metadata_with_merge_factor_2();
        meta_v2.index_config.doc_mapping.doc_mapping_uid = uid_v2;
        let resp_v2 = test_index_metadata_response(&meta_v2);

        let index_uid = meta_v1.index_uid.clone();

        let mut s1_v1 = test_split("s1-v1", &index_uid, 1000);
        s1_v1.split_metadata.doc_mapping_uid = uid_v1;
        let mut s2_v1 = test_split("s2-v1", &index_uid, 2000);
        s2_v1.split_metadata.doc_mapping_uid = uid_v1;

        let mut s1_v2 = test_split("s1-v2", &index_uid, 3000);
        s1_v2.split_metadata.doc_mapping_uid = uid_v2;
        let mut s2_v2 = test_split("s2-v2", &index_uid, 4000);
        s2_v2.split_metadata.doc_mapping_uid = uid_v2;

        let tick = Arc::new(AtomicUsize::new(0));
        let tick_lists = tick.clone();
        let tick_meta = tick.clone();

        let mut mock = MockMetastoreService::new();
        mock.expect_list_splits().times(2).returning(move |_| {
            let batch = match tick_lists.fetch_add(1, Ordering::Relaxed) {
                0 => vec![s1_v1.clone(), s2_v1.clone()],
                _ => vec![s1_v2.clone(), s2_v2.clone()],
            };
            let response = ListSplitsResponse::try_from_splits(batch).unwrap();
            Ok(ServiceStream::from(vec![Ok(response)]))
        });
        mock.expect_index_metadata().times(2).returning(move |_| {
            let resp = match tick_meta.load(Ordering::Relaxed) {
                1 => resp_v1.clone(),
                _ => resp_v2.clone(),
            };
            Ok(resp)
        });

        let mut planner = CompactionPlanner::new(
            MetastoreServiceClient::from_mock(mock),
            test_cluster().await,
        );

        planner.scan_and_plan().await.unwrap();
        planner.scan_and_plan().await.unwrap();

        let assignments = planner.assign_tasks(&NodeId::from_str("worker-1"), 10);
        assert_eq!(assignments.len(), 2);

        for assignment in assignments {
            let dm: DocMapping = serde_json::from_str(&assignment.doc_mapping_json).unwrap();
            for split_json in &assignment.splits_metadata_json {
                let split: SplitMetadata = serde_json::from_str(split_json).unwrap();
                assert_eq!(dm.doc_mapping_uid, split.doc_mapping_uid);
            }
        }
    }

    #[tokio::test]
    async fn test_ingest_splits_skips_splits_with_unknown_doc_mapping_uid() {
        use quickwit_proto::types::DocMappingUid;

        let uid_latest = DocMappingUid::for_test(2);
        let uid_missing = DocMappingUid::for_test(99);

        let mut metadata = test_index_metadata_with_merge_factor_2();
        metadata.index_config.doc_mapping.doc_mapping_uid = uid_latest;
        let response = test_index_metadata_response(&metadata);
        let index_uid = metadata.index_uid.clone();

        let mut s1 = test_split("old-1", &index_uid, 1000);
        s1.split_metadata.doc_mapping_uid = uid_missing;
        let mut s2 = test_split("old-2", &index_uid, 2000);
        s2.split_metadata.doc_mapping_uid = uid_missing;
        let splits = vec![s1, s2];

        let mut mock = MockMetastoreService::new();
        mock.expect_list_splits().returning(move |_| {
            let response = ListSplitsResponse::try_from_splits(splits.clone()).unwrap();
            Ok(ServiceStream::from(vec![Ok(response)]))
        });
        mock.expect_index_metadata()
            .times(1)
            .returning(move |_| Ok(response.clone()));

        let mut planner = CompactionPlanner::new(
            MetastoreServiceClient::from_mock(mock),
            test_cluster().await,
        );

        planner.scan_and_plan().await.unwrap();
        assert!(!planner.state.is_split_tracked("old-1"));
        assert!(!planner.state.is_split_tracked("old-2"));
        assert!(
            planner
                .assign_tasks(&NodeId::from_str("worker-1"), 10)
                .is_empty()
        );
    }

    #[tokio::test]
    async fn test_unavailable_mapping_splits_excluded_until_retry_and_discover_other_splits() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        use quickwit_proto::types::DocMappingUid;

        let uid_v2 = DocMappingUid::for_test(2);
        let uid_v1 = DocMappingUid::for_test(1);

        let mut meta_v2 = test_index_metadata_with_merge_factor_2();
        meta_v2.index_config.doc_mapping.doc_mapping_uid = uid_v2;
        let resp_v2 = test_index_metadata_response(&meta_v2);

        let mut meta_v1 = test_index_metadata_with_merge_factor_2();
        meta_v1.index_config.doc_mapping.doc_mapping_uid = uid_v1;
        let resp_v1 = test_index_metadata_response(&meta_v1);
        let index_uid = meta_v2.index_uid.clone();

        let mut old_1 = test_split("old-1", &index_uid, 100);
        old_1.split_metadata.doc_mapping_uid = uid_v1;
        let mut old_2 = test_split("old-2", &index_uid, 200);
        old_2.split_metadata.doc_mapping_uid = uid_v1;
        let mut cur_1 = test_split("cur-1", &index_uid, 300);
        cur_1.split_metadata.doc_mapping_uid = uid_v2;
        let mut cur_2 = test_split("cur-2", &index_uid, 400);
        cur_2.split_metadata.doc_mapping_uid = uid_v2;
        let all_splits = [old_1, old_2, cur_1, cur_2];

        let mut mock = MockMetastoreService::new();
        mock.expect_list_splits().returning(move |req| {
            let query = req.deserialize_list_splits_query().unwrap();
            let filtered: Vec<Split> = all_splits
                .iter()
                .filter(|s| {
                    !query
                        .excluded_split_ids
                        .contains(&s.split_metadata.split_id)
                })
                .take(2)
                .cloned()
                .collect();
            let response = ListSplitsResponse::try_from_splits(filtered).unwrap();
            Ok(ServiceStream::from(vec![Ok(response)]))
        });
        let meta_calls = Arc::new(AtomicUsize::new(0));
        let meta_calls_clone = meta_calls.clone();
        mock.expect_index_metadata().times(2).returning(move |_| {
            match meta_calls_clone.fetch_add(1, Ordering::Relaxed) {
                0 => Ok(resp_v2.clone()),
                _ => Ok(resp_v1.clone()),
            }
        });

        let mut planner = CompactionPlanner::new(
            MetastoreServiceClient::from_mock(mock),
            test_cluster().await,
        );
        let start = Instant::now();

        // Tick 1 sees only [old-1, old-2] (limit 2) and skips them into temporary exclusion.
        planner.scan_and_plan_at(start).await.unwrap();
        assert!(planner.unavailable_mapping_splits.contains_key("old-1"));
        assert!(planner.unavailable_mapping_splits.contains_key("old-2"));

        // Tick 2 excludes old-1/old-2 so cur-1/cur-2 are discovered and scheduled.
        planner
            .scan_and_plan_at(start + Duration::from_secs(5))
            .await
            .unwrap();
        assert_eq!(
            planner
                .assign_tasks(&NodeId::from_str("worker-1"), 10)
                .len(),
            1
        );

        // After retry delay elapses and schema rolls back to uid_v1, old-1/old-2 are revisited.
        planner
            .scan_and_plan_at(start + UNAVAILABLE_MAPPING_RETRY_DELAY)
            .await
            .unwrap();
        assert_eq!(
            planner
                .assign_tasks(&NodeId::from_str("worker-1"), 10)
                .len(),
            1
        );
    }
}
