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
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Instant;

use anyhow::Context;
use quickwit_actors::{ActorHandle, HEARTBEAT, Health, SpawnContext, Supervisable};
use quickwit_common::KillSwitch;
use quickwit_common::io::{IoControls, Limiter};
use quickwit_common::pubsub::EventBroker;
use quickwit_common::temp_dir::TempDirectory;
use quickwit_config::RetentionPolicy;
use quickwit_doc_mapper::DocMapper;
use quickwit_indexing::actors::{
    MergeExecutor, MergeSplitDownloader, Packager, Publisher, Uploader, UploaderType,
};
use quickwit_indexing::merge_policy::{MergeOperation, MergeSource};
use quickwit_indexing::models::SharedPublishToken;
use quickwit_indexing::{IndexingSplitStore, SplitsUpdateMailbox};
use quickwit_metrics::{counter, gauge, histogram, label_values};
use quickwit_proto::indexing::MergePipelineId;
use quickwit_proto::metastore::MetastoreServiceClient;
use quickwit_proto::types::{IndexUid, SourceId, SplitId};
use tokio::sync::Semaphore;
use tracing::{error, info};

use crate::metrics::{
    COMPACTION_DURATION, COMPACTIONS_FAILED, COMPACTIONS_IN_PROGRESS, COMPACTIONS_SUCCEEDED,
    SOURCE_UID_MERGE_LEVEL,
};
use crate::{TaskId, source_uid_metrics_label};

#[derive(Clone, Debug, PartialEq)]
pub enum PipelineStatus {
    InProgress,
    Completed,
    Failed { error: String },
}

impl PipelineStatus {
    pub fn is_terminal(&self) -> bool {
        matches!(
            self,
            PipelineStatus::Completed | PipelineStatus::Failed { .. }
        )
    }
}

pub struct PipelineStatusUpdate {
    pub task_id: TaskId,
    pub index_uid: IndexUid,
    pub source_id: SourceId,
    pub split_ids: HashSet<SplitId>,
    pub status: PipelineStatus,
}

struct CompactionPipelineHandles {
    merge_split_downloader: ActorHandle<MergeSplitDownloader>,
    merge_executor: ActorHandle<MergeExecutor>,
    merge_packager: ActorHandle<Packager>,
    merge_uploader: ActorHandle<Uploader>,
    merge_publisher: ActorHandle<Publisher>,
    next_check_for_progress: Instant,
}

impl CompactionPipelineHandles {
    /// Returns true once per HEARTBEAT interval. Between heartbeats we only
    /// check whether actors are alive, not whether they are making progress.
    /// This gives CPU-intensive actors (like the packager) up to 30s to
    /// complete before being declared unhealthy.
    fn should_check_for_progress(&mut self) -> bool {
        let now = Instant::now();
        let check_for_progress = now > self.next_check_for_progress;
        if check_for_progress {
            self.next_check_for_progress = now + *HEARTBEAT;
        }
        check_for_progress
    }
}

/// A single-use compaction pipeline. Processes one merge task and terminates.
///
/// Owned by the `CompactorService`, which periodically calls
/// `check_actor_health()` to collect status updates. The pipeline manages
/// its own retry logic internally.
pub struct CompactionPipeline {
    task_id: TaskId,
    merge_operation: MergeOperation,
    pipeline_id: MergePipelineId,
    status: PipelineStatus,
    kill_switch: KillSwitch,
    scratch_directory: TempDirectory,
    handles: Option<CompactionPipelineHandles>,
    doc_mapper: Arc<DocMapper>,
    merge_policy: Arc<dyn quickwit_indexing::merge_policy::MergePolicy>,
    retention_policy: Option<RetentionPolicy>,
    metastore: MetastoreServiceClient,
    split_store: IndexingSplitStore,
    io_throughput_limiter: Option<Limiter>,
    max_concurrent_split_uploads: NonZeroUsize,
    event_broker: EventBroker,
    merge_execution_semaphore: Arc<Semaphore>,
    pipeline_start: Option<Instant>,
}

impl CompactionPipeline {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        task_id: TaskId,
        scratch_directory: TempDirectory,
        merge_operation: MergeOperation,
        pipeline_id: MergePipelineId,
        doc_mapper: Arc<DocMapper>,
        merge_policy: Arc<dyn quickwit_indexing::merge_policy::MergePolicy>,
        retention_policy: Option<RetentionPolicy>,
        metastore: MetastoreServiceClient,
        split_store: IndexingSplitStore,
        io_throughput_limiter: Option<Limiter>,
        max_concurrent_split_uploads: NonZeroUsize,
        event_broker: EventBroker,
        merge_execution_semaphore: Arc<Semaphore>,
    ) -> Self {
        CompactionPipeline {
            task_id,
            status: PipelineStatus::InProgress,
            kill_switch: KillSwitch::default(),
            scratch_directory,
            handles: None,
            merge_operation,
            pipeline_id,
            doc_mapper,
            merge_policy,
            retention_policy,
            metastore,
            split_store,
            io_throughput_limiter,
            max_concurrent_split_uploads,
            event_broker,
            merge_execution_semaphore,
            pipeline_start: None,
        }
    }

    pub fn status(&self) -> &PipelineStatus {
        &self.status
    }

    fn supervisables(&self) -> Vec<&dyn Supervisable> {
        let Some(handles) = &self.handles else {
            return Vec::new();
        };
        vec![
            &handles.merge_split_downloader,
            &handles.merge_executor,
            &handles.merge_packager,
            &handles.merge_uploader,
            &handles.merge_publisher,
        ]
    }

    /// Returns pipeline status update by checking the health of individual pipeline actors.
    ///
    /// If the pipeline is already completed or failed (terminal status), returns the status
    /// without re-checking actors. The pipeline sits in this "completed" state (finished or failed)
    /// until the compactor service cleans up the spot in favor of a new pipeline. This is done to
    /// ensure that the planner acks the success/failure.
    pub fn pipeline_status_update(&mut self) -> PipelineStatusUpdate {
        self.update_status();
        self.build_status_update()
    }

    fn update_status(&mut self) {
        // Pipeline is finished but yet to be cleaned up.
        if matches!(
            self.status,
            PipelineStatus::Completed | PipelineStatus::Failed { .. }
        ) {
            return;
        }
        let Some(handles) = self.handles.as_mut() else {
            return;
        };

        // We check whether actors are alive on every tick (1s), but only
        // check whether they are making progress once per HEARTBEAT (30s).
        // This gives CPU-intensive actors like the packager time to finish
        // without being falsely declared unhealthy.
        let check_for_progress = handles.should_check_for_progress();

        let mut has_healthy = false;
        let mut failure_actor_names: Vec<String> = Vec::new();

        for supervisable in self.supervisables() {
            match supervisable.check_health(check_for_progress) {
                Health::Healthy => {
                    has_healthy = true;
                }
                Health::FailureOrUnhealthy => {
                    failure_actor_names.push(supervisable.name().to_string());
                }
                Health::Success => {}
            }
        }

        if !failure_actor_names.is_empty() || self.kill_switch.is_dead() {
            self.kill_switch.kill();
            self.record_pipeline_duration();
            let error_msg = match (failure_actor_names.is_empty(), self.kill_switch.fault()) {
                (false, Some(fault)) => {
                    format!("failed actors: {failure_actor_names:?}: {fault:#}")
                }
                (false, None) => format!("failed actors: {failure_actor_names:?}"),
                (true, Some(fault)) => format!("pipeline killed: {fault:#}"),
                (true, None) => "pipeline killed".to_string(),
            };
            error!(task_id=%self.task_id, "{error_msg}");
            self.status = PipelineStatus::Failed { error: error_msg };
            self.record_terminal_metrics(false);
            return;
        }
        if !has_healthy {
            self.record_pipeline_duration();
            info!(task_id=%self.task_id, "all compaction pipeline actors completed");
            self.status = PipelineStatus::Completed;
            self.record_terminal_metrics(true);
        }
    }

    /// Fires once when the pipeline transitions from InProgress to a terminal state.
    /// Pairs with the `COMPACTIONS_IN_PROGRESS.inc()` in `CompactorService::spawn_task`.
    fn record_terminal_metrics(&self, succeeded: bool) {
        let merge_level = self.merge_operation.merge_level().to_string();
        let index_label =
            source_uid_metrics_label(&self.pipeline_id.index_uid, &self.pipeline_id.source_id);
        let labels = label_values!(SOURCE_UID_MERGE_LEVEL => index_label, merge_level);
        gauge!(parent: COMPACTIONS_IN_PROGRESS, labels: [labels.clone()]).dec();
        if succeeded {
            counter!(parent: COMPACTIONS_SUCCEEDED, labels: [labels]).inc();
        } else {
            counter!(parent: COMPACTIONS_FAILED, labels: [labels]).inc();
        }
    }

    fn record_pipeline_duration(&self) {
        if let Some(pipeline_start_time) = self.pipeline_start {
            let elapsed = pipeline_start_time.elapsed().as_secs_f64();
            let merge_level = self.merge_operation.merge_level().to_string();
            let index_label =
                source_uid_metrics_label(&self.pipeline_id.index_uid, &self.pipeline_id.source_id);
            let labels = label_values!(SOURCE_UID_MERGE_LEVEL => index_label, merge_level);
            histogram!(parent: COMPACTION_DURATION, labels: [labels]).observe(elapsed);
        }
    }

    fn build_status_update(&self) -> PipelineStatusUpdate {
        let split_ids = self
            .merge_operation
            .splits
            .iter()
            .map(|split| split.split_id.clone())
            .collect();

        PipelineStatusUpdate {
            task_id: self.task_id.clone(),
            index_uid: self.pipeline_id.index_uid.clone(),
            source_id: self.pipeline_id.source_id.clone(),
            split_ids,
            status: self.status.clone(),
        }
    }

    /// Spawns the 5-actor merge execution chain and sends the `MergeOperation`
    /// to the downloader to kick off execution.
    pub(crate) fn spawn_pipeline(&mut self, spawn_ctx: &SpawnContext) -> anyhow::Result<()> {
        info!(
            task_id=%self.task_id,
            pipeline_id=%self.pipeline_id,
            "spawning compaction pipeline"
        );

        // Publisher (no merge planner feedback, no source)
        let merge_publisher = Publisher::new(
            quickwit_indexing::PublisherType::MergePublisher,
            self.metastore.clone(),
            None,
            None,
            SharedPublishToken::default(),
        );
        let (merge_publisher_mailbox, merge_publisher_handle) = spawn_ctx
            .spawn_builder()
            .set_kill_switch(self.kill_switch.clone())
            .spawn(merge_publisher);

        // Uploader
        let merge_uploader = Uploader::new(
            UploaderType::MergeUploader,
            self.metastore.clone(),
            self.merge_policy.clone(),
            self.retention_policy.clone(),
            self.split_store.clone(),
            SplitsUpdateMailbox::from(merge_publisher_mailbox),
            self.max_concurrent_split_uploads.get(),
            self.event_broker.clone(),
        );
        let (merge_uploader_mailbox, merge_uploader_handle) = spawn_ctx
            .spawn_builder()
            .set_kill_switch(self.kill_switch.clone())
            .spawn(merge_uploader);

        // Packager
        let tag_field_names = self.doc_mapper.tag_field_names();
        let merge_packager =
            Packager::new("MergePackager", tag_field_names, merge_uploader_mailbox);
        let (merge_packager_mailbox, merge_packager_handle) = spawn_ctx
            .spawn_builder()
            .set_kill_switch(self.kill_switch.clone())
            .spawn(merge_packager);

        // MergeExecutor
        let split_downloader_io_controls = IoControls::default()
            .set_throughput_limiter_opt(self.io_throughput_limiter.clone())
            .set_component("split_downloader_merge");
        let merge_executor_io_controls =
            split_downloader_io_controls.clone().set_component("merger");

        let merge_executor = MergeExecutor::new(
            self.pipeline_id.clone(),
            self.metastore.clone(),
            self.doc_mapper.clone(),
            merge_executor_io_controls,
            merge_packager_mailbox,
            Some(self.merge_execution_semaphore.clone()),
        );
        let (merge_executor_mailbox, merge_executor_handle) = spawn_ctx
            .spawn_builder()
            .set_kill_switch(self.kill_switch.clone())
            .spawn(merge_executor);

        // MergeSplitDownloader
        let merge_split_downloader = MergeSplitDownloader {
            scratch_directory: self.scratch_directory.clone(),
            split_store: self.split_store.clone(),
            executor_mailbox: merge_executor_mailbox,
            io_controls: split_downloader_io_controls,
        };
        let (merge_split_downloader_mailbox, merge_split_downloader_handle) = spawn_ctx
            .spawn_builder()
            .set_kill_switch(self.kill_switch.clone())
            .spawn(merge_split_downloader);

        let now = Instant::now();
        self.pipeline_start = Some(now);
        // Kick off the pipeline.
        merge_split_downloader_mailbox
            .try_send_message(MergeSource::Operation(self.merge_operation.clone()))
            .context("failed to send merge operation to downloader")?;

        self.handles = Some(CompactionPipelineHandles {
            merge_split_downloader: merge_split_downloader_handle,
            merge_executor: merge_executor_handle,
            merge_packager: merge_packager_handle,
            merge_uploader: merge_uploader_handle,
            merge_publisher: merge_publisher_handle,
            next_check_for_progress: Instant::now() + *HEARTBEAT,
        });

        Ok(())
    }
}

impl Drop for CompactionPipeline {
    fn drop(&mut self) {
        self.kill_switch.kill();
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::collections::HashSet;
    use std::num::NonZeroUsize;
    use std::sync::Arc;

    use quickwit_actors::Universe;
    use quickwit_common::pubsub::EventBroker;
    use quickwit_common::temp_dir::TempDirectory;
    use quickwit_doc_mapper::default_doc_mapper_for_test;
    use quickwit_indexing::IndexingSplitStore;
    use quickwit_indexing::merge_policy::{MergeOperation, default_merge_policy};
    use quickwit_metastore::SplitMetadata;
    use quickwit_proto::indexing::MergePipelineId;
    use quickwit_proto::metastore::{MetastoreServiceClient, MockMetastoreService};
    use quickwit_proto::types::{IndexUid, NodeId, SplitId};
    use quickwit_storage::RamStorage;
    use tokio::sync::Semaphore;

    use super::{CompactionPipeline, PipelineStatus};

    pub fn test_pipeline(task_id: &str, split_ids: &[&str]) -> CompactionPipeline {
        let storage = Arc::new(RamStorage::default());
        let split_store = IndexingSplitStore::create_without_local_store_for_test(storage);
        let metastore = MetastoreServiceClient::from_mock(MockMetastoreService::new());
        let splits: Vec<SplitMetadata> = split_ids
            .iter()
            .map(|id| SplitMetadata::for_test(SplitId::from(*id)))
            .collect();
        let merge_operation = MergeOperation::new_merge_operation(splits);
        let pipeline_id = MergePipelineId {
            node_id: NodeId::from_str("test-node"),
            index_uid: IndexUid::for_test("test-index", 0),
            source_id: "test-source".to_string(),
        };
        CompactionPipeline::new(
            task_id.to_string(),
            TempDirectory::for_test(),
            merge_operation,
            pipeline_id,
            Arc::new(default_doc_mapper_for_test()),
            default_merge_policy(),
            None,
            metastore,
            split_store,
            None,
            NonZeroUsize::new(2).unwrap(),
            EventBroker::default(),
            Arc::new(Semaphore::new(2)),
        )
    }

    #[tokio::test]
    async fn test_spawn_pipeline_creates_handles() {
        let universe = Universe::new();
        let mut pipeline = test_pipeline("task-1", &["split-1", "split-2"]);
        assert!(pipeline.handles.is_none());
        pipeline.spawn_pipeline(universe.spawn_ctx()).unwrap();
        assert!(pipeline.handles.is_some());
        universe.assert_quit().await;
    }

    #[tokio::test]
    async fn test_status_update_unspawned_pipeline() {
        let mut pipeline = test_pipeline("task-1", &["split-1"]);
        let update = pipeline.pipeline_status_update();
        assert_eq!(update.status, PipelineStatus::InProgress);
        assert_eq!(update.task_id, "task-1");
        assert_eq!(update.split_ids, HashSet::from([SplitId::from("split-1")]));
        assert_eq!(update.source_id, "test-source");
        assert_eq!(update.index_uid, IndexUid::for_test("test-index", 0));
    }

    #[tokio::test]
    async fn test_status_update_healthy_pipeline() {
        let universe = Universe::new();
        let mut pipeline = test_pipeline("task-1", &["split-1"]);
        pipeline.spawn_pipeline(universe.spawn_ctx()).unwrap();
        let update = pipeline.pipeline_status_update();
        assert_eq!(update.status, PipelineStatus::InProgress);
        universe.assert_quit().await;
    }

    #[tokio::test]
    async fn test_killed_pipeline_fails() {
        let universe = Universe::new();
        let mut pipeline = test_pipeline("task-1", &["split-1"]);
        pipeline.spawn_pipeline(universe.spawn_ctx()).unwrap();

        pipeline.kill_switch.kill();
        tokio::task::yield_now().await;
        let update = pipeline.pipeline_status_update();
        assert!(matches!(update.status, PipelineStatus::Failed { .. }));

        // Calling again still returns Failed (sticky).
        let update = pipeline.pipeline_status_update();
        assert!(matches!(update.status, PipelineStatus::Failed { .. }));
        universe.assert_quit().await;
    }

    #[tokio::test]
    async fn test_failed_merge_fails_pipeline_and_kills_siblings() {
        let universe = Universe::new();
        let mut pipeline = test_pipeline("task-fail", &[]);
        pipeline.spawn_pipeline(universe.spawn_ctx()).unwrap();

        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if matches!(
                    pipeline.pipeline_status_update().status,
                    PipelineStatus::Failed { .. }
                ) {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("pipeline should transition to Failed promptly");
        assert!(pipeline.kill_switch.is_dead());
        universe.assert_quit().await;
    }

    #[tokio::test]
    async fn test_failed_pipeline_includes_kill_switch_fault() {
        let universe = Universe::new();
        let mut pipeline = test_pipeline("task-fault", &["split-1"]);
        pipeline.spawn_pipeline(universe.spawn_ctx()).unwrap();

        pipeline
            .kill_switch
            .kill_with_fault(anyhow::anyhow!("download failed: 404"));
        tokio::task::yield_now().await;

        let update = pipeline.pipeline_status_update();
        match update.status {
            PipelineStatus::Failed { error } => {
                assert!(
                    error.contains("download failed: 404"),
                    "expected kill switch fault in error, got: {error}"
                );
            }
            other => panic!("expected Failed status, got {other:?}"),
        }
        universe.assert_quit().await;
    }
}
