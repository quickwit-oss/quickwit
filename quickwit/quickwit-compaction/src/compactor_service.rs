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

use std::num::NonZeroUsize;
use std::str::FromStr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Context;
use async_trait::async_trait;
use quickwit_actors::{
    Actor, ActorContext, ActorExitStatus, Handler, Healthz, Mailbox, SpawnContext,
};
use quickwit_common::io::{self, Limiter};
use quickwit_common::pretty::PrettyDisplay;
use quickwit_common::pubsub::EventBroker;
use quickwit_common::temp_dir::TempDirectory;
use quickwit_common::uri::Uri;
use quickwit_config::{
    CompactorConfig, IndexingSettings, RetentionPolicy, SearchSettings, build_doc_mapper,
};
use quickwit_doc_mapper::DocMapping;
use quickwit_indexing::merge_policy::{MergeOperation, merge_policy_from_settings};
use quickwit_indexing::{IndexingSplitCache, IndexingSplitStore};
use quickwit_metastore::SplitMetadata;
use quickwit_metrics::{gauge, label_values};
use quickwit_proto::compaction::{
    CompactionFailure, CompactionInProgress, CompactionPlannerService,
    CompactionPlannerServiceClient, CompactionSuccess, MergeTaskAssignment, ReportStatusRequest,
};
use quickwit_proto::indexing::MergePipelineId;
use quickwit_proto::metastore::MetastoreServiceClient;
use quickwit_proto::types::NodeId;
use quickwit_storage::StorageResolver;
use tokio::sync::{Semaphore, watch};
use tracing::{error, info};

use crate::compaction_pipeline::{CompactionPipeline, PipelineStatus, PipelineStatusUpdate};
use crate::metrics::{
    AVAILABLE_SLOTS, COMPACTIONS_IN_PROGRESS, DECOMMISSION_FAILED, DECOMMISSION_SUCCEEDED,
    SOURCE_UID_MERGE_LEVEL,
};
use crate::source_uid_metrics_label;

const CHECK_PIPELINE_STATUSES_INTERVAL: Duration = Duration::from_secs(1);

const MAX_STATUS_CHECK_STALL: Duration =
    Duration::from_secs(CHECK_PIPELINE_STATUSES_INTERVAL.as_secs() * 5);

#[derive(Debug)]
struct CheckPipelineStatuses;

#[derive(Debug)]
pub struct Decommission;

/// Lifecycle state of a `CompactorService`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompactorStatus {
    /// Normal operation: accepts and spawns new merge tasks.
    Ready,
    /// Draining: rejects new tasks (reports zero available slots) while in-flight merges finish.
    Decommissioning,
    /// All in-flight merges have completed; the compactor service can be torn down.
    Decommissioned,
}

/// Manages a pool of `CompactionPipeline`s, each executing a single merge task.
///
/// Periodically collects pipeline status updates and forwards them to the
/// compaction planner. Pipelines manage their own retry logic internally.
pub struct CompactorService {
    node_id: NodeId,
    planner_client: CompactionPlannerServiceClient,
    status_tx: watch::Sender<CompactorStatus>,
    pipelines: Vec<Option<CompactionPipeline>>,
    // Bounds the number of pipelines running Tantivy merge step concurrently. There are 2x as many
    // pipeline slots as permits, so half the pipelines can be doing IO while the other half hold a
    // permit.
    merge_execution_semaphore: Arc<Semaphore>,
    // Shared resources distributed to pipelines when spawning actor chains.
    io_throughput_limiter: Option<Limiter>,
    metastore: MetastoreServiceClient,
    storage_resolver: StorageResolver,
    split_cache: Arc<IndexingSplitCache>,
    max_concurrent_split_uploads: NonZeroUsize,
    event_broker: EventBroker,
    // Scratch directory root (<data_dir>/compaction/).
    compaction_root_directory: TempDirectory,
    last_status_check_at: Instant,
    pending_failures: Vec<CompactionFailure>,
}

impl CompactorService {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        node_id: NodeId,
        planner_client: CompactionPlannerServiceClient,
        compactor_config: &CompactorConfig,
        metastore: MetastoreServiceClient,
        storage_resolver: StorageResolver,
        split_cache: Arc<IndexingSplitCache>,
        event_broker: EventBroker,
        compaction_root_directory: TempDirectory,
    ) -> Self {
        let &CompactorConfig {
            max_concurrent_merge_executions,
            pipeline_slots_per_merge_execution,
            max_concurrent_split_uploads,
            max_merge_write_throughput,
            ..
        } = compactor_config;
        let num_pipeline_slots =
            max_concurrent_merge_executions.get() * pipeline_slots_per_merge_execution.get();
        let pipelines = (0..num_pipeline_slots).map(|_| None).collect();
        let merge_execution_semaphore =
            Arc::new(Semaphore::new(max_concurrent_merge_executions.get()));
        let io_throughput_limiter = max_merge_write_throughput.map(io::limiter);
        let (status_tx, _status_rx) = watch::channel(CompactorStatus::Ready);
        CompactorService {
            node_id,
            planner_client,
            status_tx,
            pipelines,
            merge_execution_semaphore,
            io_throughput_limiter,
            metastore,
            storage_resolver,
            split_cache,
            max_concurrent_split_uploads,
            event_broker,
            compaction_root_directory,
            last_status_check_at: Instant::now(),
            pending_failures: Vec::new(),
        }
    }

    pub fn status_rx(&self) -> watch::Receiver<CompactorStatus> {
        self.status_tx.subscribe()
    }

    fn status(&self) -> CompactorStatus {
        *self.status_tx.borrow()
    }

    fn set_status(&mut self, status: CompactorStatus) {
        self.status_tx.send_replace(status);
    }

    fn check_decommissioning_status(&mut self) {
        if self.status() != CompactorStatus::Decommissioning {
            return;
        }
        let any_in_progress = self
            .pipelines
            .iter()
            .flatten()
            .any(|pipeline| matches!(pipeline.status(), PipelineStatus::InProgress));
        if !any_in_progress {
            self.set_status(CompactorStatus::Decommissioned);
        }
    }

    async fn report_status_and_maybe_finish(&mut self, ctx: &ActorContext<Self>) {
        let statuses = self.check_pipeline_statuses();
        let request = self.build_report_status_request(&statuses);
        match self.planner_client.report_status(request).await {
            Ok(response) => {
                self.pending_failures.clear();
                self.process_new_tasks(response.new_tasks, ctx.spawn_ctx())
                    .await;
                self.check_decommissioning_status();
            }
            Err(error) => {
                error!(%error, "failed to report status to compaction planner");
            }
        }
    }

    fn check_pipeline_statuses(&mut self) -> Vec<PipelineStatusUpdate> {
        let mut statuses = Vec::new();
        for slot in &mut self.pipelines {
            let Some(pipeline) = slot else {
                continue;
            };
            statuses.push(pipeline.pipeline_status_update());
        }
        statuses
    }

    async fn process_new_tasks(
        &mut self,
        assignments: Vec<MergeTaskAssignment>,
        spawn_ctx: &SpawnContext,
    ) {
        // The planner has acknowledged the statuses we just sent — drop any
        // Completed/Failed pipelines so their scratch directories and actor
        // handles are released.
        for slot in &mut self.pipelines {
            slot.take_if(|p| p.status().is_terminal());
        }
        for assignment in assignments {
            let task_id = assignment.task_id.clone();
            if let Err(error) = self.spawn_task(assignment, spawn_ctx).await {
                error!(%task_id, %error, "failed to spawn compaction task");
                self.pending_failures.push(CompactionFailure {
                    task_id,
                    error_message: error.to_string(),
                });
            }
        }
        let available_slots = self
            .pipelines
            .iter()
            .filter(|pipeline_opt| pipeline_opt.is_none())
            .count();
        AVAILABLE_SLOTS.set(available_slots as f64);
    }

    async fn spawn_task(
        &mut self,
        assignment: MergeTaskAssignment,
        spawn_ctx: &SpawnContext,
    ) -> anyhow::Result<()> {
        if self.status() != CompactorStatus::Ready {
            info!(
                task_id = %assignment.task_id,
                "compactor is decommissioning; dropping assigned merge task, the merge planner will reschedule it"
            );
            return Ok(());
        }
        let source_uid_label = source_uid_metrics_label(
            assignment.index_uid.as_ref().unwrap(),
            &assignment.source_id,
        );
        let merge_level = assignment.merge_level.to_string();
        let labels = label_values!(SOURCE_UID_MERGE_LEVEL => source_uid_label, merge_level);

        let slot_idx = self
            .pipelines
            .iter()
            .position(Option::is_none)
            .ok_or_else(|| anyhow::anyhow!("no free pipeline slot"))?;
        let scratch_directory = self
            .compaction_root_directory
            .named_temp_child(&assignment.task_id)?;
        let mut pipeline = self
            .build_compaction_pipeline(assignment, scratch_directory)
            .await?;
        pipeline.spawn_pipeline(spawn_ctx)?;
        self.pipelines[slot_idx] = Some(pipeline);
        gauge!(parent: COMPACTIONS_IN_PROGRESS, labels: [labels]).inc();
        Ok(())
    }

    async fn build_compaction_pipeline(
        &self,
        assignment: MergeTaskAssignment,
        scratch_directory: TempDirectory,
    ) -> anyhow::Result<CompactionPipeline> {
        let splits: Vec<SplitMetadata> = assignment
            .splits_metadata_json
            .iter()
            .map(|json| serde_json::from_str(json))
            .collect::<Result<Vec<SplitMetadata>, _>>()?;
        let doc_mapping: DocMapping = serde_json::from_str(&assignment.doc_mapping_json)?;
        for split in &splits {
            anyhow::ensure!(
                split.doc_mapping_uid == doc_mapping.doc_mapping_uid,
                "split `{}` has doc_mapping_uid `{}` which does not match task doc_mapping_uid \
                 `{}`",
                split.split_id,
                split.doc_mapping_uid,
                doc_mapping.doc_mapping_uid,
            );
        }
        let mut search_settings: SearchSettings =
            serde_json::from_str(&assignment.search_settings_json)?;
        // Compaction merges splits without using query default fields, so newer search defaults
        // cannot reject historical doc mapping versions.
        search_settings.default_search_fields.clear();
        let indexing_settings: IndexingSettings =
            serde_json::from_str(&assignment.indexing_settings_json)?;
        let retention_policy: Option<RetentionPolicy> =
            if assignment.retention_policy_json.is_empty() {
                None
            } else {
                Some(serde_json::from_str(&assignment.retention_policy_json)?)
            };
        let index_uid = assignment
            .index_uid
            .ok_or_else(|| anyhow::anyhow!("missing index_uid in MergeTaskAssignment"))?;

        let index_storage_uri = Uri::from_str(&assignment.index_storage_uri)?;
        let index_storage = self.storage_resolver.resolve(&index_storage_uri).await?;
        let split_store = IndexingSplitStore::new(index_storage, self.split_cache.clone());

        let doc_mapper = build_doc_mapper(&doc_mapping, &search_settings)?;
        let merge_policy = merge_policy_from_settings(&indexing_settings);
        let merge_operation = MergeOperation::new_merge_operation(splits);
        let pipeline_id = MergePipelineId {
            node_id: self.node_id.clone(),
            index_uid,
            source_id: assignment.source_id,
        };

        Ok(CompactionPipeline::new(
            assignment.task_id,
            scratch_directory,
            merge_operation,
            pipeline_id,
            doc_mapper,
            merge_policy,
            retention_policy,
            self.metastore.clone(),
            split_store,
            self.io_throughput_limiter.clone(),
            self.max_concurrent_split_uploads,
            self.event_broker.clone(),
            self.merge_execution_semaphore.clone(),
        ))
    }

    /// The merge execution semaphore is a proxy for number of CPUs on the machine. We can use this
    /// to create a dumb, greedy load balancing effect.
    /// - First, fill as many pipelines as there are available merge permits.
    /// - Then, fill the remaining pipelines one at a time.
    ///
    /// This creates an opportunity for other compactors to potentially fill their pipelines up to
    /// their permits, after which the remaining load is round-robined around the cluster.
    /// It doesn't create a perfect spread, but it creates a reasonable one.
    fn available_slots(&self, in_progress_count: usize) -> u32 {
        if self.status() != CompactorStatus::Ready {
            return 0;
        }
        let free_slots = self.pipelines.len() - in_progress_count;
        let available_permits = self.merge_execution_semaphore.available_permits();
        free_slots.min(available_permits.max(1)) as u32
    }

    fn build_report_status_request(
        &self,
        statuses: &[PipelineStatusUpdate],
    ) -> ReportStatusRequest {
        let in_progress_count = statuses
            .iter()
            .filter(|s| matches!(s.status, PipelineStatus::InProgress))
            .count();
        let available_slots = self.available_slots(in_progress_count);

        let mut in_progress = Vec::new();
        let mut successes = Vec::new();
        let mut failures = Vec::new();

        for update in statuses {
            match &update.status {
                PipelineStatus::InProgress => {
                    in_progress.push(CompactionInProgress {
                        task_id: update.task_id.clone(),
                        index_uid: Some(update.index_uid.clone()),
                        source_id: update.source_id.clone(),
                        split_ids: update.split_ids.iter().map(|id| id.to_string()).collect(),
                    });
                }
                PipelineStatus::Completed => {
                    successes.push(CompactionSuccess {
                        task_id: update.task_id.clone(),
                    });
                }
                PipelineStatus::Failed { error } => {
                    failures.push(CompactionFailure {
                        task_id: update.task_id.clone(),
                        error_message: error.clone(),
                    });
                }
            }
        }
        failures.extend(self.pending_failures.iter().cloned());

        ReportStatusRequest {
            node_id: self.node_id.to_string(),
            available_slots,
            in_progress,
            successes,
            failures,
        }
    }
}

#[async_trait]
impl Actor for CompactorService {
    type ObservableState = ();

    fn name(&self) -> String {
        "CompactorService".to_string()
    }

    fn observable_state(&self) -> Self::ObservableState {}

    async fn initialize(&mut self, ctx: &ActorContext<Self>) -> Result<(), ActorExitStatus> {
        info!(
            num_pipeline_slots=%self.pipelines.len(),
            "compactor service started"
        );
        ctx.schedule_self_msg(CHECK_PIPELINE_STATUSES_INTERVAL, CheckPipelineStatuses);
        Ok(())
    }
}

#[async_trait]
impl Handler<CheckPipelineStatuses> for CompactorService {
    type Reply = ();

    async fn handle(
        &mut self,
        _msg: CheckPipelineStatuses,
        ctx: &ActorContext<Self>,
    ) -> Result<(), ActorExitStatus> {
        self.last_status_check_at = Instant::now();
        self.report_status_and_maybe_finish(ctx).await;
        if self.status() == CompactorStatus::Decommissioned {
            // We stop the loop; the node is about to be torn down.
            info!("compactor finished draining in-flight merges");
            return Err(ActorExitStatus::Success);
        }
        ctx.schedule_self_msg(CHECK_PIPELINE_STATUSES_INTERVAL, CheckPipelineStatuses);
        Ok(())
    }
}

#[async_trait]
impl Handler<Healthz> for CompactorService {
    type Reply = bool;

    async fn handle(
        &mut self,
        _msg: Healthz,
        _ctx: &ActorContext<Self>,
    ) -> Result<bool, ActorExitStatus> {
        if self.status() == CompactorStatus::Decommissioned {
            return Ok(true);
        }
        let stall = self.last_status_check_at.elapsed();
        if stall > MAX_STATUS_CHECK_STALL {
            error!(
                stall=%stall.pretty_display(),
                "compactor service has not checked pipeline statuses recently"
            );
            return Ok(false);
        }
        Ok(true)
    }
}

#[async_trait]
impl Handler<Decommission> for CompactorService {
    type Reply = watch::Receiver<CompactorStatus>;

    async fn handle(
        &mut self,
        _msg: Decommission,
        _ctx: &ActorContext<Self>,
    ) -> Result<watch::Receiver<CompactorStatus>, ActorExitStatus> {
        if self.status() == CompactorStatus::Ready {
            info!("decommissioning compactor");
            self.set_status(CompactorStatus::Decommissioning);
        }
        Ok(self.status_rx())
    }
}

/// Initiates compactor decommission if one is present, returning a receiver to await it.
pub async fn notify_compactor_decommission(
    compactor_mailbox_opt: Option<&Mailbox<CompactorService>>,
) -> anyhow::Result<Option<watch::Receiver<CompactorStatus>>> {
    let Some(compactor_mailbox) = compactor_mailbox_opt else {
        return Ok(None);
    };
    let status_rx = async {
        compactor_mailbox
            .send_message_with_high_priority(Decommission)
            .context("failed to initiate compactor decommission")?
            .await
            .context("compactor dropped decommission reply")
    }
    .await
    .inspect_err(|_| DECOMMISSION_FAILED.inc())?;
    Ok(Some(status_rx))
}

/// Waits for a compactor to finish draining its in-flight merges, if one is present.
pub async fn wait_for_compactor_decommission(
    status_rx_opt: Option<watch::Receiver<CompactorStatus>>,
    timeout_after: Duration,
) -> anyhow::Result<()> {
    let Some(mut status_rx) = status_rx_opt else {
        return Ok(());
    };
    let now = Instant::now();

    let sleep = tokio::time::sleep(timeout_after);
    tokio::pin!(sleep);

    tokio::select! {
        result = status_rx.wait_for(|status| *status == CompactorStatus::Decommissioned) => {
            match result {
                Ok(_) => {
                    DECOMMISSION_SUCCEEDED.inc();
                    info!(
                        "compactor decommissioned successfully in {}",
                        now.elapsed().pretty_display()
                    );
                    Ok(())
                }
                Err(error) => {
                    DECOMMISSION_FAILED.inc();
                    error!(
                        %error,
                        "failed to decommission compactor after {}",
                        timeout_after.pretty_display()
                    );
                    Err(anyhow::anyhow!(
                        "failed to decommission compactor after {}",
                        timeout_after.pretty_display()
                    ))
                }
            }
        }
        _ = &mut sleep => {
            DECOMMISSION_FAILED.inc();
            error!(
                "timed out after {} while waiting for compactor to finish decommissioning",
                timeout_after.pretty_display()
            );
            Err(anyhow::anyhow!(
                "timed out after {} while waiting for compactor to finish decommissioning",
                timeout_after.pretty_display()
            ))
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::num::NonZeroUsize;

    use quickwit_actors::Universe;
    use quickwit_common::temp_dir::TempDirectory;
    use quickwit_proto::compaction::{
        CompactionPlannerServiceClient, MockCompactionPlannerService,
    };
    use quickwit_proto::metastore::{MetastoreServiceClient, MockMetastoreService};
    use quickwit_proto::types::{NodeId, SplitId};
    use quickwit_storage::StorageResolver;

    use super::*;
    use crate::compaction_pipeline::tests::test_pipeline;

    /// Builds a test compactor service with `max_concurrent_merge_executions` permits
    /// and `2 * max_concurrent_merge_executions` pipeline slots.
    fn test_compactor_service(max_concurrent_merge_executions: usize) -> CompactorService {
        let metastore = MetastoreServiceClient::from_mock(MockMetastoreService::new());
        let compaction_client =
            CompactionPlannerServiceClient::from_mock(MockCompactionPlannerService::new());
        let mut compactor_config = CompactorConfig::for_test();
        compactor_config.max_concurrent_merge_executions =
            NonZeroUsize::new(max_concurrent_merge_executions)
                .expect("max_concurrent_merge_executions must be non-zero");
        CompactorService::new(
            NodeId::from_str("test-node"),
            compaction_client,
            &compactor_config,
            metastore,
            StorageResolver::for_test(),
            Arc::new(IndexingSplitCache::no_caching()),
            EventBroker::default(),
            TempDirectory::for_test(),
        )
    }

    #[test]
    fn test_available_slots_follow_merge_execution_capacity() {
        let mut compactor_service = test_compactor_service(3);
        assert_eq!(compactor_service.available_slots(0), 3);
        assert_eq!(compactor_service.available_slots(3), 3);

        let permit = compactor_service
            .merge_execution_semaphore
            .try_acquire()
            .unwrap();
        assert_eq!(compactor_service.available_slots(3), 2);
        assert_eq!(compactor_service.available_slots(5), 1);

        let remaining_permits = compactor_service
            .merge_execution_semaphore
            .try_acquire_many(2)
            .unwrap();
        assert_eq!(compactor_service.available_slots(3), 1);
        assert_eq!(compactor_service.available_slots(6), 0);

        drop(remaining_permits);
        assert_eq!(compactor_service.available_slots(3), 2);
        drop(permit);
        assert_eq!(compactor_service.available_slots(3), 3);

        compactor_service.set_status(CompactorStatus::Decommissioning);
        assert_eq!(compactor_service.available_slots(0), 0);
    }

    #[test]
    fn test_check_pipeline_statuses_empty_slots() {
        let mut compactor_service = test_compactor_service(4);
        let statuses = compactor_service.check_pipeline_statuses();
        assert!(statuses.is_empty());
    }

    #[tokio::test]
    async fn test_check_pipeline_statuses_with_pipelines() {
        let universe = Universe::new();
        let mut compactor_service = test_compactor_service(4);

        let mut pipeline = test_pipeline("task-1", &["split-a", "split-b"]);
        pipeline.spawn_pipeline(universe.spawn_ctx()).unwrap();
        compactor_service.pipelines[0] = Some(pipeline);

        let mut pipeline = test_pipeline("task-2", &["split-c"]);
        pipeline.spawn_pipeline(universe.spawn_ctx()).unwrap();
        compactor_service.pipelines[2] = Some(pipeline);

        let statuses = compactor_service.check_pipeline_statuses();
        assert_eq!(statuses.len(), 2);
        assert_eq!(statuses[0].task_id, "task-1");
        assert_eq!(
            statuses[0].split_ids,
            HashSet::from([SplitId::from("split-a"), SplitId::from("split-b")])
        );
        assert_eq!(statuses[1].task_id, "task-2");
        assert_eq!(
            statuses[1].split_ids,
            HashSet::from([SplitId::from("split-c")])
        );
        universe.assert_quit().await;
    }

    #[tokio::test]
    async fn test_end_to_end_statuses_to_proto() {
        let universe = Universe::new();
        // 3 merge-executions → 6 pipeline slots
        let mut compactor_service = test_compactor_service(3);

        let mut pipeline = test_pipeline("task-1", &["s1", "s2"]);
        pipeline.spawn_pipeline(universe.spawn_ctx()).unwrap();
        compactor_service.pipelines[0] = Some(pipeline);

        let statuses = compactor_service.check_pipeline_statuses();
        let request = compactor_service.build_report_status_request(&statuses);

        assert_eq!(request.node_id, "test-node");
        assert_eq!(request.available_slots, 3);
        assert_eq!(request.in_progress.len(), 1);
        assert_eq!(request.in_progress[0].task_id, "task-1");
        assert_eq!(
            request.in_progress[0]
                .split_ids
                .iter()
                .cloned()
                .collect::<HashSet<_>>(),
            HashSet::from(["s1".to_string(), "s2".to_string()])
        );
        assert!(request.successes.is_empty());
        assert!(request.failures.is_empty());
        universe.assert_quit().await;
    }

    #[test]
    fn test_build_report_status_request_empty() {
        // 4 merge-executions → 8 pipeline slots
        let compactor_service = test_compactor_service(4);
        let request = compactor_service.build_report_status_request(&[]);
        assert_eq!(request.node_id, "test-node");
        assert_eq!(request.available_slots, 4);
        assert!(request.in_progress.is_empty());
        assert!(request.successes.is_empty());
        assert!(request.failures.is_empty());
    }

    fn test_assignment(task_id: &str, split_ids: &[&str]) -> MergeTaskAssignment {
        let index_metadata =
            quickwit_metastore::IndexMetadata::for_test("test-index", "ram:///test-index");
        let config = &index_metadata.index_config;
        let splits: Vec<SplitMetadata> = split_ids
            .iter()
            .map(|id| SplitMetadata::for_test(SplitId::from(*id)))
            .collect();
        MergeTaskAssignment {
            task_id: task_id.to_string(),
            splits_metadata_json: splits
                .iter()
                .map(|s| serde_json::to_string(s).unwrap())
                .collect(),
            doc_mapping_json: serde_json::to_string(&config.doc_mapping).unwrap(),
            search_settings_json: serde_json::to_string(&config.search_settings).unwrap(),
            indexing_settings_json: serde_json::to_string(&config.indexing_settings).unwrap(),
            retention_policy_json: String::new(),
            index_uid: Some(index_metadata.index_uid.clone()),
            source_id: "test-source".to_string(),
            index_storage_uri: config.index_uri.to_string(),
            merge_level: 1,
        }
    }

    #[tokio::test]
    async fn test_build_compaction_pipeline_deserialization_errors() {
        let compactor_service = test_compactor_service(4);
        let scratch = TempDirectory::for_test;

        // Bad splits JSON.
        let mut assignment = test_assignment("t", &["s1"]);
        assignment.splits_metadata_json = vec!["not json".to_string()];
        assert!(
            compactor_service
                .build_compaction_pipeline(assignment, scratch())
                .await
                .is_err()
        );

        // Bad doc mapping JSON.
        let mut assignment = test_assignment("t", &["s1"]);
        assignment.doc_mapping_json = "not json".to_string();
        assert!(
            compactor_service
                .build_compaction_pipeline(assignment, scratch())
                .await
                .is_err()
        );

        // Bad search settings JSON.
        let mut assignment = test_assignment("t", &["s1"]);
        assignment.search_settings_json = "not json".to_string();
        assert!(
            compactor_service
                .build_compaction_pipeline(assignment, scratch())
                .await
                .is_err()
        );

        // Bad indexing settings JSON.
        let mut assignment = test_assignment("t", &["s1"]);
        assignment.indexing_settings_json = "not json".to_string();
        assert!(
            compactor_service
                .build_compaction_pipeline(assignment, scratch())
                .await
                .is_err()
        );

        // Bad retention policy JSON (non-empty but invalid).
        let mut assignment = test_assignment("t", &["s1"]);
        assignment.retention_policy_json = "not json".to_string();
        assert!(
            compactor_service
                .build_compaction_pipeline(assignment, scratch())
                .await
                .is_err()
        );

        // Missing index_uid.
        let mut assignment = test_assignment("t", &["s1"]);
        assignment.index_uid = None;
        assert!(
            compactor_service
                .build_compaction_pipeline(assignment, scratch())
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn test_spawn_task_fails_when_all_slots_occupied() {
        let universe = Universe::new();
        // 1 merge-execution → 2 pipeline slots
        let mut compactor_service = test_compactor_service(1);

        compactor_service
            .spawn_task(test_assignment("task-1", &["s1"]), universe.spawn_ctx())
            .await
            .unwrap();
        compactor_service
            .spawn_task(test_assignment("task-2", &["s2"]), universe.spawn_ctx())
            .await
            .unwrap();

        // Both slots InProgress — no room.
        assert!(
            compactor_service
                .spawn_task(test_assignment("task-3", &["s3"]), universe.spawn_ctx())
                .await
                .is_err()
        );

        universe.assert_quit().await;
    }

    #[tokio::test]
    async fn test_end_to_end_report_status_and_spawn() {
        let universe = Universe::new();

        // Mock planner that returns one assignment on the first call.
        let assignment = test_assignment("planner-task-1", &["s1", "s2"]);
        let assignments = vec![assignment];
        let assignments_clone = assignments.clone();
        let mut mock = MockCompactionPlannerService::new();
        mock.expect_report_status().times(1).returning(move |_req| {
            Ok(quickwit_proto::compaction::ReportStatusResponse {
                new_tasks: assignments_clone.clone(),
            })
        });

        let metastore = MetastoreServiceClient::from_mock(MockMetastoreService::new());
        let client = CompactionPlannerServiceClient::from_mock(mock);
        // 3 merge-executions → 6 pipeline slots
        let mut compactor_config = CompactorConfig::for_test();
        compactor_config.max_concurrent_merge_executions = NonZeroUsize::new(3).unwrap();
        let mut compactor_service = CompactorService::new(
            NodeId::from_str("test-node"),
            client,
            &compactor_config,
            metastore,
            StorageResolver::for_test(),
            Arc::new(IndexingSplitCache::no_caching()),
            EventBroker::default(),
            TempDirectory::for_test(),
        );

        // Simulate what the handler does: collect statuses, report, process response.
        let statuses = compactor_service.check_pipeline_statuses();
        let request = compactor_service.build_report_status_request(&statuses);
        assert_eq!(request.available_slots, 3);

        let response = compactor_service
            .planner_client
            .report_status(request)
            .await
            .unwrap();
        compactor_service
            .process_new_tasks(response.new_tasks, universe.spawn_ctx())
            .await;

        // Verify the pipeline was spawned.
        let statuses = compactor_service.check_pipeline_statuses();
        let request = compactor_service.build_report_status_request(&statuses);
        assert_eq!(request.in_progress.len(), 1);
        assert_eq!(request.in_progress[0].task_id, "planner-task-1");
        assert_eq!(request.in_progress[0].split_ids.len(), 2);
        assert_eq!(request.available_slots, 3);

        universe.assert_quit().await;
    }

    #[test]
    fn test_build_report_status_request_mixed_statuses() {
        // 4 merge-executions → 8 pipeline slots
        let compactor_service = test_compactor_service(4);
        let statuses = vec![
            PipelineStatusUpdate {
                task_id: "task-1".to_string(),
                index_uid: quickwit_proto::types::IndexUid::for_test("test-index", 0),
                source_id: "src".to_string(),
                split_ids: HashSet::from([SplitId::from("s1"), SplitId::from("s2")]),
                status: PipelineStatus::InProgress,
            },
            PipelineStatusUpdate {
                task_id: "task-2".to_string(),
                index_uid: quickwit_proto::types::IndexUid::for_test("test-index", 0),
                source_id: "src".to_string(),
                split_ids: HashSet::from([SplitId::from("s3")]),
                status: PipelineStatus::Completed,
            },
            PipelineStatusUpdate {
                task_id: "task-3".to_string(),
                index_uid: quickwit_proto::types::IndexUid::for_test("test-index", 0),
                source_id: "src".to_string(),
                split_ids: HashSet::from([SplitId::from("s4")]),
                status: PipelineStatus::Failed {
                    error: "boom".to_string(),
                },
            },
        ];

        let request = compactor_service.build_report_status_request(&statuses);

        assert_eq!(request.available_slots, 4);
        assert_eq!(request.in_progress.len(), 1);
        assert_eq!(request.in_progress[0].task_id, "task-1");
        assert_eq!(
            request.in_progress[0]
                .split_ids
                .iter()
                .cloned()
                .collect::<HashSet<_>>(),
            HashSet::from(["s1".to_string(), "s2".to_string()])
        );
        assert_eq!(request.successes.len(), 1);
        assert_eq!(request.successes[0].task_id, "task-2");
        assert_eq!(request.failures.len(), 1);
        assert_eq!(request.failures[0].task_id, "task-3");
        assert_eq!(request.failures[0].error_message, "boom");
    }

    #[test]
    fn test_check_decommissioning_status_finishes_when_idle() {
        let mut compactor_service = test_compactor_service(2);
        compactor_service.set_status(CompactorStatus::Decommissioning);
        compactor_service.check_decommissioning_status();
        assert_eq!(compactor_service.status(), CompactorStatus::Decommissioned);
    }

    #[test]
    fn test_check_decommissioning_status_noop_when_ready() {
        let mut compactor_service = test_compactor_service(2);
        compactor_service.check_decommissioning_status();
        assert_eq!(compactor_service.status(), CompactorStatus::Ready);
    }

    #[test]
    fn test_decommissioning_reports_zero_available_slots() {
        // 4 merge-executions → 8 free pipeline slots, but decommissioning advertises none.
        let mut compactor_service = test_compactor_service(4);
        compactor_service.set_status(CompactorStatus::Decommissioning);
        let request = compactor_service.build_report_status_request(&[]);
        assert_eq!(request.available_slots, 0);
    }

    #[tokio::test]
    async fn test_decommissioning_waits_for_in_flight_merge() {
        let universe = Universe::new();
        let mut compactor_service = test_compactor_service(4);

        let mut pipeline = test_pipeline("task-1", &["s1"]);
        pipeline.spawn_pipeline(universe.spawn_ctx()).unwrap();
        compactor_service.pipelines[0] = Some(pipeline);

        compactor_service.set_status(CompactorStatus::Decommissioning);
        let statuses = compactor_service.check_pipeline_statuses();
        compactor_service.check_decommissioning_status();

        // The in-flight pipeline keeps the compactor service draining and advertising no capacity.
        assert_eq!(compactor_service.status(), CompactorStatus::Decommissioning);
        let request = compactor_service.build_report_status_request(&statuses);
        assert_eq!(request.available_slots, 0);
        assert_eq!(request.in_progress.len(), 1);

        universe.assert_quit().await;
    }

    #[tokio::test]
    async fn test_spawn_task_dropped_while_decommissioning() {
        let universe = Universe::new();
        let mut compactor_service = test_compactor_service(2);
        compactor_service.set_status(CompactorStatus::Decommissioning);

        compactor_service
            .spawn_task(test_assignment("task-1", &["s1"]), universe.spawn_ctx())
            .await
            .unwrap();

        assert!(
            compactor_service
                .pipelines
                .iter()
                .all(|slot| slot.is_none())
        );
        universe.assert_quit().await;
    }

    #[tokio::test]
    async fn test_wait_for_compactor_decommission_drains_when_idle() {
        let universe = Universe::new();

        let mut mock = MockCompactionPlannerService::new();
        mock.expect_report_status().returning(|_req| {
            Ok(quickwit_proto::compaction::ReportStatusResponse {
                new_tasks: Vec::new(),
            })
        });
        let metastore = MetastoreServiceClient::from_mock(MockMetastoreService::new());
        let client = CompactionPlannerServiceClient::from_mock(mock);
        let mut compactor_config = CompactorConfig::for_test();
        compactor_config.max_concurrent_merge_executions = NonZeroUsize::new(2).unwrap();
        let compactor_service = CompactorService::new(
            NodeId::from_str("test-node"),
            client,
            &compactor_config,
            metastore,
            StorageResolver::for_test(),
            Arc::new(IndexingSplitCache::no_caching()),
            EventBroker::default(),
            TempDirectory::for_test(),
        );
        let status_rx = compactor_service.status_rx();
        let (mailbox, _handle) = universe.spawn_builder().spawn(compactor_service);

        let decommission_rx_opt = notify_compactor_decommission(Some(&mailbox)).await.unwrap();
        wait_for_compactor_decommission(decommission_rx_opt, Duration::from_secs(10))
            .await
            .unwrap();

        assert_eq!(*status_rx.borrow(), CompactorStatus::Decommissioned);
        universe.assert_quit().await;
    }

    #[tokio::test]
    async fn test_supervised_compactor_survives_planner_failures() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        use quickwit_proto::compaction::CompactionError;

        let universe = Universe::new();
        let report_count = Arc::new(AtomicUsize::new(0));
        let report_count_clone = report_count.clone();
        let mut mock = MockCompactionPlannerService::new();
        mock.expect_report_status().returning(move |_req| {
            report_count_clone.fetch_add(1, Ordering::Relaxed);
            Err(CompactionError::Unavailable("planner is down".to_string()))
        });

        let client = CompactionPlannerServiceClient::from_mock(mock);
        let metastore = MetastoreServiceClient::from_mock(MockMetastoreService::new());
        let compactor_config = CompactorConfig::for_test();
        let storage_resolver = StorageResolver::for_test();
        let split_cache = Arc::new(IndexingSplitCache::no_caching());
        let event_broker = EventBroker::default();
        let compaction_root_directory = TempDirectory::for_test();
        let (mailbox, _supervisor_handle) = universe.spawn_builder().supervise_fn(move || {
            CompactorService::new(
                NodeId::from_str("test-node"),
                client.clone(),
                &compactor_config,
                metastore.clone(),
                storage_resolver.clone(),
                split_cache.clone(),
                event_broker.clone(),
                compaction_root_directory.clone(),
            )
        });

        universe.sleep(CHECK_PIPELINE_STATUSES_INTERVAL * 3).await;

        assert!(report_count.load(Ordering::Relaxed) >= 2);
        assert!(mailbox.ask(Healthz).await.unwrap());

        universe.assert_quit().await;
    }

    #[tokio::test]
    async fn test_build_compaction_pipeline_rejects_doc_mapping_uid_mismatch() {
        let compactor_service = test_compactor_service(4);
        let scratch = TempDirectory::for_test;

        let mut assignment = test_assignment("t-mismatch", &["s1"]);
        let mut split = SplitMetadata::for_test(SplitId::from("s1"));
        split.doc_mapping_uid = quickwit_proto::types::DocMappingUid::for_test(42);
        assignment.splits_metadata_json = vec![serde_json::to_string(&split).unwrap()];

        let err = compactor_service
            .build_compaction_pipeline(assignment, scratch())
            .await
            .err()
            .expect("mismatched doc_mapping_uid should fail gracefully");
        assert!(
            err.to_string().contains("doc_mapping_uid"),
            "unexpected error: {err:#}"
        );
    }

    #[tokio::test]
    async fn test_process_new_tasks_reports_failure_on_doc_mapping_mismatch() {
        let universe = Universe::new();
        let mut service = test_compactor_service(4);

        let mut assignment = test_assignment("t-mismatch", &["s1"]);
        let mut split = SplitMetadata::for_test(SplitId::from("s1"));
        split.doc_mapping_uid = quickwit_proto::types::DocMappingUid::for_test(42);
        assignment.splits_metadata_json = vec![serde_json::to_string(&split).unwrap()];

        service
            .process_new_tasks(vec![assignment], universe.spawn_ctx())
            .await;

        let request = service.build_report_status_request(&[]);
        assert_eq!(request.failures.len(), 1);
        assert_eq!(request.failures[0].task_id, "t-mismatch");
        assert!(
            request.failures[0]
                .error_message
                .contains("doc_mapping_uid")
        );
        universe.assert_quit().await;
    }

    #[tokio::test]
    async fn test_build_compaction_pipeline_ignores_newer_default_search_fields() {
        let compactor_service = test_compactor_service(4);
        let scratch = TempDirectory::for_test;

        let mut assignment = test_assignment("t-search-defaults", &["s1"]);
        let mut search_settings: SearchSettings =
            serde_json::from_str(&assignment.search_settings_json).unwrap();
        search_settings.default_search_fields = vec!["new_field_from_v2".to_string()];
        assignment.search_settings_json = serde_json::to_string(&search_settings).unwrap();

        let mut pipeline = compactor_service
            .build_compaction_pipeline(assignment, scratch())
            .await
            .expect("newer default_search_fields should not block historical merges");
        assert_eq!(
            pipeline.pipeline_status_update().task_id,
            "t-search-defaults"
        );
    }
}
