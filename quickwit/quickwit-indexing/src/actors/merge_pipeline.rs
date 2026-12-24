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

use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use quickwit_actors::{
    Actor, ActorContext, ActorExitStatus, ActorHandle, HEARTBEAT, Handler, Health, Inbox, Mailbox,
    SpawnContext, Supervisable, TrySendError,
};
use quickwit_common::KillSwitch;
use quickwit_common::io::{IoControls, Limiter};
use quickwit_common::pubsub::EventBroker;
use quickwit_common::temp_dir::TempDirectory;
use quickwit_config::RetentionPolicy;
use quickwit_doc_mapper::DocMapper;
use quickwit_metastore::{
    ListSplitsQuery, ListSplitsRequestExt, MetastoreServiceStreamSplitsExt, SplitMetadata,
    SplitState,
};
use quickwit_metrics::{counter, label_values};
use quickwit_proto::indexing::MergePipelineId;
use quickwit_proto::metastore::{
    ListSplitsRequest, MetastoreError, MetastoreResult, MetastoreService, MetastoreServiceClient,
};
use time::OffsetDateTime;
use tokio::sync::Semaphore;
use tracing::{debug, error, info, instrument, warn};

use super::merge_planner::RunFinalizeMergePolicyAndQuit;
use super::{MergeExecutor, MergePlanner, MergeSplitDownloader, Packager};
use crate::actors::indexing_pipeline::wait_duration_before_retry;
use crate::actors::publisher::DisconnectMergePlanner;
use crate::actors::{MergeSchedulerService, Publisher, Uploader, UploaderType};
use crate::merge_policy::MergePolicy;
use crate::metrics::{ACTOR_NAME, BACKPRESSURE_MICROS, ONGOING_MERGE_OPERATIONS};
use crate::models::{MergeStatistics, SharedPublishToken};
use crate::split_store::IndexingSplitStore;

/// Spawning a merge pipeline puts a lot of pressure on the metastore so
/// we rely on this semaphore to limit the number of merge pipelines that can be spawned
/// concurrently.
static SPAWN_PIPELINE_SEMAPHORE: Semaphore = Semaphore::const_new(10);

/// Instructs the merge pipeline that it should stop itself.
/// Merges that have already been scheduled are not aborted.
///
/// In addition, the finalizer merge policy will be executed to schedule a few
/// additional merges.
///
/// After reception the `FinalizeAndClosePipeline`, the merge pipeline loop will
/// be disconnected. In other words, the connection from the merge publisher to
/// the merge planner will be cut, so that the merge pipeline will terminate naturally.
///
/// Supervisation will still exist. However it will not restart the pipeline
/// in case of failure, it will just kill all of the merge pipeline actors. (for
/// instance, if one of the actor is stuck).
#[derive(Debug, Clone, Copy)]
pub struct FinishPendingMergesAndShutdownPipeline;

pub const SUPERVISE_LOOP_INTERVAL: Duration = Duration::from_secs(1);

struct MergePipelineHandles {
    merge_planner: ActorHandle<MergePlanner>,
    merge_split_downloader: ActorHandle<MergeSplitDownloader>,
    merge_executor: ActorHandle<MergeExecutor>,
    merge_packager: ActorHandle<Packager>,
    merge_uploader: ActorHandle<Uploader>,
    merge_publisher: ActorHandle<Publisher>,
    next_check_for_progress: Instant,
}

impl MergePipelineHandles {
    fn should_check_for_progress(&mut self) -> bool {
        let now = Instant::now();
        let check_for_progress = now > self.next_check_for_progress;
        if check_for_progress {
            self.next_check_for_progress = now + *HEARTBEAT;
        }
        check_for_progress
    }
}

// Messages
#[derive(Debug)]
struct SuperviseLoop;

#[derive(Clone, Copy, Debug, Default)]
struct Spawn {
    retry_count: usize,
}

pub struct MergePipeline {
    params: MergePipelineParams,
    merge_planner_mailbox: Mailbox<MergePlanner>,
    merge_planner_inbox: Inbox<MergePlanner>,
    previous_generations_statistics: MergeStatistics,
    statistics: MergeStatistics,
    handles_opt: Option<MergePipelineHandles>,
    kill_switch: KillSwitch,
    /// Immature splits passed to the merge planner the first time the pipeline is spawned.
    initial_immature_splits_opt: Option<Vec<SplitMetadata>>,
    // After it is set to true, we don't respawn pipeline actors if they fail.
    shutdown_initiated: bool,
    // Set when `RunFinalizeMergePolicyAndQuit` could not fit into `MergePlanner`'s bounded inbox
    // during shutdown and must be retried on subsequent `SuperviseLoop` ticks.
    pending_finalize_merge_planner: bool,
}

#[async_trait]
impl Actor for MergePipeline {
    type ObservableState = MergeStatistics;

    fn observable_state(&self) -> Self::ObservableState {
        self.statistics.clone()
    }

    fn name(&self) -> String {
        "MergePipeline".to_string()
    }

    async fn initialize(&mut self, ctx: &ActorContext<Self>) -> Result<(), ActorExitStatus> {
        self.handle(Spawn::default(), ctx).await?;
        self.handle(SuperviseLoop, ctx).await?;
        Ok(())
    }
}

impl MergePipeline {
    /// Creates a new merge pipeline. `initial_immature_splits_opt` is typically "seeded" by the
    /// indexing service who fetches the immature splits from the metastore for all the merge
    /// pipelines it is about to spawn. By issuing a single metastore query instead of one per merge
    /// pipeline, we reduce the load on the metastore. If the merge pipeline crashes and is
    /// respawned by the supervisor, the immature splits are fetched directly from the metastore.
    pub fn new(
        params: MergePipelineParams,
        initial_immature_splits_opt: Option<Vec<SplitMetadata>>,
        spawn_ctx: &SpawnContext,
    ) -> Self {
        // TODO improve API. Maybe it could take a spawnbuilder as argument, hence removing the need
        // for a public create_mailbox / MessageCount.
        let (merge_planner_mailbox, merge_planner_inbox) = spawn_ctx
            .create_mailbox::<MergePlanner>("MergePlanner", MergePlanner::queue_capacity());
        Self {
            params,
            previous_generations_statistics: Default::default(),
            handles_opt: None,
            kill_switch: KillSwitch::default(),
            statistics: MergeStatistics::default(),
            merge_planner_inbox,
            merge_planner_mailbox,
            initial_immature_splits_opt,
            shutdown_initiated: false,
            pending_finalize_merge_planner: false,
        }
    }

    pub fn merge_planner_mailbox(&self) -> &Mailbox<MergePlanner> {
        &self.merge_planner_mailbox
    }

    fn supervisables(&self) -> Vec<&dyn Supervisable> {
        if let Some(handles) = &self.handles_opt {
            let supervisables: Vec<&dyn Supervisable> = vec![
                &handles.merge_planner,
                &handles.merge_split_downloader,
                &handles.merge_executor,
                &handles.merge_packager,
                &handles.merge_uploader,
                &handles.merge_publisher,
            ];
            supervisables
        } else {
            Vec::new()
        }
    }

    /// Performs healthcheck on all of the actors in the pipeline,
    /// and consolidates the result.
    fn healthcheck(&self, check_for_progress: bool) -> Health {
        let mut healthy_actors: Vec<&str> = Default::default();
        let mut failure_or_unhealthy_actors: Vec<&str> = Default::default();
        let mut success_actors: Vec<&str> = Default::default();

        for supervisable in self.supervisables() {
            match supervisable.check_health(check_for_progress) {
                Health::Healthy => {
                    // At least one other actor is running.
                    healthy_actors.push(supervisable.name());
                }
                Health::FailureOrUnhealthy => {
                    failure_or_unhealthy_actors.push(supervisable.name());
                }
                Health::Success => {
                    success_actors.push(supervisable.name());
                }
            }
        }
        if !failure_or_unhealthy_actors.is_empty() {
            debug!(
                index_uid=%self.params.pipeline_id.index_uid,
                source_id=%self.params.pipeline_id.source_id,
                generation=self.generation(),
                healthy_actors=?healthy_actors,
                failed_or_unhealthy_actors=?failure_or_unhealthy_actors,
                success_actors=?success_actors,
                "merge pipeline failed"
            );
            return Health::FailureOrUnhealthy;
        }
        if healthy_actors.is_empty() {
            // All the actors finished successfully.
            info!(
                index_uid=%self.params.pipeline_id.index_uid,
                source_id=%self.params.pipeline_id.source_id,
                generation=self.generation(),
                "merge pipeline completed successfully"
            );
            return Health::Success;
        }
        // No error at this point and there are still some actors running.
        debug!(
            index_uid=%self.params.pipeline_id.index_uid,
            source_id=%self.params.pipeline_id.source_id,
            generation=self.generation(),
            healthy_actors=?healthy_actors,
            failed_or_unhealthy_actors=?failure_or_unhealthy_actors,
            success_actors=?success_actors,
            "merge pipeline is running and healthy"
        );
        Health::Healthy
    }

    fn generation(&self) -> usize {
        self.statistics.generation
    }

    // TODO: Should return an error saying whether we can retry or not.
    #[instrument(name="spawn_merge_pipeline", level="info", skip_all, fields(index_uid=%self.params.pipeline_id.index_uid, generation=self.generation()))]
    async fn spawn_pipeline(&mut self, ctx: &ActorContext<Self>) -> anyhow::Result<()> {
        let _spawn_pipeline_permit = ctx
            .protect_future(SPAWN_PIPELINE_SEMAPHORE.acquire())
            .await
            .expect("semaphore should not be closed");

        self.statistics.num_spawn_attempts += 1;
        self.kill_switch = ctx.kill_switch().child();

        info!(
            index_uid=%self.params.pipeline_id.index_uid,
            source_id=%self.params.pipeline_id.source_id,
            root_dir=%self.params.indexing_directory.path().display(),
            merge_policy=?self.params.merge_policy,
            "spawning merge pipeline",
        );
        let immature_splits = self.fetch_immature_splits(ctx).await?;

        // Merge publisher
        let merge_publisher = Publisher::new(
            super::PublisherType::MergePublisher,
            self.params.metastore.clone(),
            Some(self.merge_planner_mailbox.clone()),
            None,
            SharedPublishToken::default(),
        );
        let (merge_publisher_mailbox, merge_publisher_handle) = ctx
            .spawn_actor()
            .set_kill_switch(self.kill_switch.clone())
            .set_backpressure_micros_counter(counter!(parent: BACKPRESSURE_MICROS, labels: [label_values!(ACTOR_NAME => "merge_publisher")]))
            .spawn(merge_publisher);

        // Merge uploader
        let merge_uploader = Uploader::new(
            UploaderType::MergeUploader,
            self.params.metastore.clone(),
            self.params.merge_policy.clone(),
            self.params.retention_policy.clone(),
            self.params.split_store.clone(),
            merge_publisher_mailbox.into(),
            self.params.max_concurrent_split_uploads,
            self.params.event_broker.clone(),
        );
        let (merge_uploader_mailbox, merge_uploader_handle) = ctx
            .spawn_actor()
            .set_kill_switch(self.kill_switch.clone())
            .spawn(merge_uploader);

        // Merge Packager
        let tag_field_names = self.params.doc_mapper.tag_field_names();
        let merge_packager =
            Packager::new("MergePackager", tag_field_names, merge_uploader_mailbox);
        let (merge_packager_mailbox, merge_packager_handle) = ctx
            .spawn_actor()
            .set_kill_switch(self.kill_switch.clone())
            .spawn(merge_packager);

        let split_downloader_io_controls = IoControls::default()
            .set_throughput_limiter_opt(self.params.merge_io_throughput_limiter_opt.clone())
            .set_component("split_downloader_merge");

        // The merge and split download share the same throughput limiter.
        // This is how cloning the `IoControls` works.
        let merge_executor_io_controls =
            split_downloader_io_controls.clone().set_component("merger");

        let merge_executor = MergeExecutor::new(
            self.params.pipeline_id.clone(),
            self.params.metastore.clone(),
            self.params.doc_mapper.clone(),
            merge_executor_io_controls,
            merge_packager_mailbox,
            None,
        );
        let (merge_executor_mailbox, merge_executor_handle) = ctx
            .spawn_actor()
            .set_kill_switch(self.kill_switch.clone())
            .set_backpressure_micros_counter(counter!(parent: BACKPRESSURE_MICROS, labels: [label_values!(ACTOR_NAME => "merge_executor")]))
            .spawn(merge_executor);

        let merge_split_downloader = MergeSplitDownloader {
            scratch_directory: self.params.indexing_directory.clone(),
            split_store: self.params.split_store.clone(),
            executor_mailbox: merge_executor_mailbox,
            io_controls: split_downloader_io_controls,
        };
        let (merge_split_downloader_mailbox, merge_split_downloader_handle) = ctx
            .spawn_actor()
            .set_kill_switch(self.kill_switch.clone())
            .set_backpressure_micros_counter(counter!(parent: BACKPRESSURE_MICROS, labels: [label_values!(ACTOR_NAME => "merge_split_downloader")]))
            .spawn(merge_split_downloader);

        // Merge planner
        let merge_planner = MergePlanner::new(
            &self.params.pipeline_id,
            immature_splits,
            self.params.merge_policy.clone(),
            merge_split_downloader_mailbox,
            self.params.merge_scheduler_service.clone(),
        );
        let (_, merge_planner_handle) = ctx
            .spawn_actor()
            .set_kill_switch(self.kill_switch.clone())
            .set_mailboxes(
                self.merge_planner_mailbox.clone(),
                self.merge_planner_inbox.clone(),
            )
            .spawn(merge_planner);

        self.previous_generations_statistics = self.statistics.clone();
        self.statistics.generation += 1;
        self.handles_opt = Some(MergePipelineHandles {
            merge_planner: merge_planner_handle,
            merge_split_downloader: merge_split_downloader_handle,
            merge_executor: merge_executor_handle,
            merge_packager: merge_packager_handle,
            merge_uploader: merge_uploader_handle,
            merge_publisher: merge_publisher_handle,
            next_check_for_progress: Instant::now() + *HEARTBEAT,
        });
        Ok(())
    }

    async fn terminate(&mut self) {
        self.pending_finalize_merge_planner = false;
        self.kill_switch.kill();
        if let Some(handles) = self.handles_opt.take() {
            tokio::join!(
                handles.merge_planner.kill(),
                handles.merge_split_downloader.kill(),
                handles.merge_executor.kill(),
                handles.merge_packager.kill(),
                handles.merge_uploader.kill(),
                handles.merge_publisher.kill(),
            );
        }
    }

    /// Attempts to enqueue `RunFinalizeMergePolicyAndQuit` without awaiting on `MergePlanner`'s
    /// bounded, recycled mailbox.
    ///
    /// Because `MergePipeline` retains `merge_planner_inbox` across generations, the channel never
    /// disconnects when `MergePlanner` exits. Awaiting `send_message` would therefore deadlock if
    /// `MergePlanner` died or stalled with a full queue, preventing `SuperviseLoop` from running
    /// `perform_health_check` and `terminate`.
    fn try_send_finalize_merge_planner(&mut self) {
        let Some(handles) = &self.handles_opt else {
            self.pending_finalize_merge_planner = false;
            return;
        };
        match handles
            .merge_planner
            .mailbox()
            .try_send_message(RunFinalizeMergePolicyAndQuit)
        {
            Ok(_) | Err(TrySendError::Disconnected) => {
                self.pending_finalize_merge_planner = false;
            }
            Err(TrySendError::Full(_)) => {
                self.pending_finalize_merge_planner = true;
            }
        }
    }

    async fn perform_observe(&mut self) {
        let Some(handles) = &self.handles_opt else {
            return;
        };
        handles.merge_planner.refresh_observe();
        handles.merge_uploader.refresh_observe();
        handles.merge_publisher.refresh_observe();
        let num_ongoing_merges = ONGOING_MERGE_OPERATIONS.get();
        self.statistics = self
            .previous_generations_statistics
            .clone()
            .add_actor_counters(
                &handles.merge_uploader.last_observation(),
                &handles.merge_publisher.last_observation(),
            )
            .set_generation(self.statistics.generation)
            .set_num_spawn_attempts(self.statistics.num_spawn_attempts)
            .set_ongoing_merges(num_ongoing_merges.max(0.0) as usize);
    }

    async fn perform_health_check(
        &mut self,
        ctx: &ActorContext<Self>,
    ) -> Result<(), ActorExitStatus> {
        let Some(handles) = self.handles_opt.as_mut() else {
            if self.shutdown_initiated {
                info!(
                    index_uid=%self.params.pipeline_id.index_uid,
                    "merge pipeline has no active actors after shutdown initiated, exiting"
                );
                return Err(ActorExitStatus::Success);
            }
            return Ok(());
        };
        // While we check if the actor has terminated or not, we do not check for progress
        // at every single loop. Instead, we wait for the `HEARTBEAT` duration to have elapsed,
        // since our last check.
        let check_for_progress = handles.should_check_for_progress();
        let health = self.healthcheck(check_for_progress);
        match health {
            Health::Healthy => {}
            Health::FailureOrUnhealthy => {
                self.terminate().await;
                if self.shutdown_initiated {
                    warn!(
                        index_uid=%self.params.pipeline_id.index_uid,
                        "merge pipeline failed after shutdown initiated, exiting without respawning"
                    );
                    return Err(ActorExitStatus::Success);
                }
                ctx.schedule_self_msg(*quickwit_actors::HEARTBEAT, Spawn { retry_count: 0 });
            }
            Health::Success => {
                info!(index_uid=%self.params.pipeline_id.index_uid, "merge pipeline success, shutting down");
                return Err(ActorExitStatus::Success);
            }
        }
        Ok(())
    }

    async fn fetch_immature_splits(
        &mut self,
        ctx: &ActorContext<Self>,
    ) -> MetastoreResult<Vec<quickwit_metastore::SplitMetadata>> {
        // We consume the initial immature splits provided by the indexing service on the first
        // spawn.
        if let Some(immature_splits) = self.initial_immature_splits_opt.take() {
            return Ok(immature_splits);
        }
        // On subsequent spawns, we fetch the immature splits directly from the metastore.
        let index_uid = self.params.pipeline_id.index_uid.clone();
        let node_id = self.params.pipeline_id.node_id.clone();
        let list_splits_query = ListSplitsQuery::for_index(index_uid)
            .with_node_id(node_id)
            .with_split_state(SplitState::Published)
            .retain_immature(OffsetDateTime::now_utc());
        let list_splits_request =
            ListSplitsRequest::try_from_list_splits_query(&list_splits_query)?;
        let immature_splits_stream = ctx
            .protect_future(self.params.metastore.list_splits(list_splits_request))
            .await?;
        let immature_splits = ctx
            .protect_future(immature_splits_stream.collect_splits_metadata())
            .await?;
        info!(
            index_uid=%self.params.pipeline_id.index_uid,
            source_id=%self.params.pipeline_id.source_id,
            "fetched {} splits candidates for merge",
            immature_splits.len()
        );
        Ok(immature_splits)
    }
}

#[async_trait]
impl Handler<SuperviseLoop> for MergePipeline {
    type Reply = ();
    async fn handle(
        &mut self,
        supervise_loop_token: SuperviseLoop,
        ctx: &ActorContext<Self>,
    ) -> Result<(), ActorExitStatus> {
        self.perform_observe().await;
        self.perform_health_check(ctx).await?;
        if self.pending_finalize_merge_planner {
            self.try_send_finalize_merge_planner();
        }
        ctx.schedule_self_msg(SUPERVISE_LOOP_INTERVAL, supervise_loop_token);
        Ok(())
    }
}

#[async_trait]
impl Handler<FinishPendingMergesAndShutdownPipeline> for MergePipeline {
    type Reply = ();
    async fn handle(
        &mut self,
        _: FinishPendingMergesAndShutdownPipeline,
        _ctx: &ActorContext<Self>,
    ) -> Result<(), ActorExitStatus> {
        if self.shutdown_initiated {
            return Ok(());
        }
        info!(index_uid=%self.params.pipeline_id.index_uid, "shutdown merge pipeline initiated");
        // From now on, we will not respawn the pipeline if it fails.
        self.shutdown_initiated = true;
        if let Some(handles) = &self.handles_opt {
            // This disconnects the merge planner from the merge publisher,
            // breaking the merge planner pipeline loop.
            //
            // As a result, the pipeline will naturally terminate
            // once all of the pending / ongoing merge operations are completed.
            // `MergePublisher` uses an unbounded mailbox, so this cannot block.
            let _ = handles
                .merge_publisher
                .mailbox()
                .send_message(DisconnectMergePlanner)
                .await;

            // Initiate the merge planner finalization routine without blocking on its bounded,
            // recycled mailbox; if it is full, `SuperviseLoop` retries after checking health.
            self.try_send_finalize_merge_planner();
        } else {
            // Return `Ok(())` rather than `Err(ActorExitStatus::Success)` so `.ask(...)` callers
            // still receive their reply instead of `AskError::ProcessMessageError`. The next
            // `SuperviseLoop` or pending `Spawn` tick exits cleanly with
            // `ActorExitStatus::Success`.
        }
        Ok(())
    }
}

#[async_trait]
impl Handler<Spawn> for MergePipeline {
    type Reply = ();

    async fn handle(
        &mut self,
        spawn: Spawn,
        ctx: &ActorContext<Self>,
    ) -> Result<(), ActorExitStatus> {
        if self.handles_opt.is_some() {
            return Ok(());
        }
        if self.shutdown_initiated {
            info!(
                index_uid=%self.params.pipeline_id.index_uid,
                "merge pipeline shutdown initiated before respawn, exiting"
            );
            return Err(ActorExitStatus::Success);
        }
        self.previous_generations_statistics.num_spawn_attempts = 1 + spawn.retry_count;
        if let Err(spawn_error) = self.spawn_pipeline(ctx).await {
            if let Some(MetastoreError::NotFound { .. }) =
                spawn_error.downcast_ref::<MetastoreError>()
            {
                info!(error = ?spawn_error, "could not spawn pipeline, index might have been deleted");
                return Err(ActorExitStatus::Success);
            }
            let retry_delay = wait_duration_before_retry(spawn.retry_count);
            error!(error = ?spawn_error, retry_count = spawn.retry_count, retry_delay = ?retry_delay, "error while spawning indexing pipeline, retrying after some time");
            ctx.schedule_self_msg(
                retry_delay,
                Spawn {
                    retry_count: spawn.retry_count + 1,
                },
            );
        }
        Ok(())
    }
}

#[derive(Clone)]
pub struct MergePipelineParams {
    pub pipeline_id: MergePipelineId,
    pub doc_mapper: Arc<DocMapper>,
    pub indexing_directory: TempDirectory,
    pub metastore: MetastoreServiceClient,
    pub merge_scheduler_service: Mailbox<MergeSchedulerService>,
    pub split_store: IndexingSplitStore,
    pub merge_policy: Arc<dyn MergePolicy>,
    pub retention_policy: Option<RetentionPolicy>,
    pub max_concurrent_split_uploads: usize, //< TODO share with the indexing pipeline.
    pub merge_io_throughput_limiter_opt: Option<Limiter>,
    pub event_broker: EventBroker,
}

#[cfg(test)]
mod tests {
    use std::ops::Bound;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use quickwit_actors::{ActorExitStatus, Command, Observe, Universe};
    use quickwit_common::ServiceStream;
    use quickwit_common::temp_dir::TempDirectory;
    use quickwit_doc_mapper::default_doc_mapper_for_test;
    use quickwit_metastore::{ListSplitsRequestExt, SplitMetadata};
    use quickwit_proto::indexing::MergePipelineId;
    use quickwit_proto::metastore::{
        ListSplitsResponse, MetastoreError, MetastoreResult, MetastoreServiceClient,
        MockMetastoreService,
    };
    use quickwit_proto::types::{IndexUid, NodeId, SplitId};
    use quickwit_storage::RamStorage;
    use tokio::sync::{Notify, mpsc};

    use super::{FinishPendingMergesAndShutdownPipeline, MergePipeline, MergePipelineParams};
    use crate::IndexingSplitStore;
    use crate::actors::{
        MergeExecutor, MergePlanner, MergeSplitDownloader, Packager, Publisher, Uploader,
    };
    use crate::merge_policy::{MergeOperation, MergeSource, default_merge_policy};
    use crate::models::NewSplits;

    fn assert_all_pipeline_actors_stopped(universe: &Universe) {
        assert!(universe.get_one::<MergePlanner>().is_none());
        assert!(universe.get_one::<MergeSplitDownloader>().is_none());
        assert!(universe.get_one::<MergeExecutor>().is_none());
        assert!(universe.get_one::<Packager>().is_none());
        assert!(universe.get_one::<Uploader>().is_none());
        assert!(universe.get_one::<Publisher>().is_none());
        assert!(universe.get_one::<MergePipeline>().is_none());
    }

    fn make_test_pipeline_params(
        universe: &Universe,
        index_uid: IndexUid,
        mock_metastore: MockMetastoreService,
    ) -> MergePipelineParams {
        let pipeline_id = MergePipelineId {
            index_uid,
            source_id: "test-source".to_string(),
            node_id: NodeId::from_str("test-node"),
        };
        let storage = Arc::new(RamStorage::default());
        let split_store = IndexingSplitStore::create_without_local_store_for_test(storage);
        MergePipelineParams {
            pipeline_id,
            doc_mapper: Arc::new(default_doc_mapper_for_test()),
            indexing_directory: TempDirectory::for_test(),
            metastore: MetastoreServiceClient::from_mock(mock_metastore),
            merge_scheduler_service: universe.get_or_spawn_one(),
            split_store,
            merge_policy: default_merge_policy(),
            retention_policy: None,
            max_concurrent_split_uploads: 2,
            merge_io_throughput_limiter_opt: None,
            event_broker: Default::default(),
        }
    }

    #[tokio::test]
    async fn test_merge_pipeline_simple() -> anyhow::Result<()> {
        let index_uid = IndexUid::for_test("test-index", 0);
        let expected_index_uid = index_uid.clone();
        let mut mock_metastore = MockMetastoreService::new();
        mock_metastore
            .expect_list_splits()
            .times(1)
            .withf(move |list_splits_request| {
                let list_split_query = list_splits_request.deserialize_list_splits_query().unwrap();
                assert_eq!(
                    list_split_query.index_uids,
                    Some(vec![expected_index_uid.clone()])
                );
                assert_eq!(
                    list_split_query.split_states,
                    vec![quickwit_metastore::SplitState::Published]
                );
                let Bound::Excluded(_) = list_split_query.mature else {
                    panic!("expected `Bound::Excluded`");
                };
                true
            })
            .returning(|_| Ok(ServiceStream::empty()));
        let universe = Universe::with_accelerated_time();
        let pipeline_params = make_test_pipeline_params(&universe, index_uid, mock_metastore);
        let pipeline = MergePipeline::new(pipeline_params, None, universe.spawn_ctx());
        let _merge_planner_mailbox = pipeline.merge_planner_mailbox().clone();
        let (pipeline_mailbox, pipeline_handle) = universe.spawn_builder().spawn(pipeline);
        pipeline_mailbox
            .ask(FinishPendingMergesAndShutdownPipeline)
            .await
            .unwrap();

        let (pipeline_exit_status, pipeline_statistics) = pipeline_handle.join().await;
        assert_eq!(pipeline_statistics.generation, 1);
        assert_eq!(pipeline_statistics.num_spawn_attempts, 1);
        assert_eq!(pipeline_statistics.num_published_splits, 0);
        assert!(matches!(pipeline_exit_status, ActorExitStatus::Success));

        // Checking that the merge pipeline actors have been properly cleaned up.
        assert!(universe.get_one::<MergePlanner>().is_none());
        assert!(universe.get_one::<Publisher>().is_none());
        assert!(universe.get_one::<MergePipeline>().is_none());

        universe.assert_quit().await;
        Ok(())
    }

    #[tokio::test]
    async fn test_merge_pipeline_shutdown_during_initial_spawn_retry() -> anyhow::Result<()> {
        let index_uid = IndexUid::for_test("test-index", 0);
        let mut mock_metastore = MockMetastoreService::new();
        mock_metastore.expect_list_splits().times(1).returning(|_| {
            Err(MetastoreError::Internal {
                message: "transient error".to_string(),
                cause: "injected failure".to_string(),
            })
        });
        let universe = Universe::with_accelerated_time();
        let pipeline_params = make_test_pipeline_params(&universe, index_uid, mock_metastore);
        let pipeline = MergePipeline::new(pipeline_params, None, universe.spawn_ctx());
        let _merge_planner_mailbox = pipeline.merge_planner_mailbox().clone();
        let (pipeline_mailbox, pipeline_handle) = universe.spawn_builder().spawn(pipeline);
        tokio::time::timeout(
            Duration::from_secs(5),
            pipeline_mailbox.ask(FinishPendingMergesAndShutdownPipeline),
        )
        .await
        .expect("shutdown ask should not block")
        .unwrap();

        let (pipeline_exit_status, pipeline_statistics) =
            tokio::time::timeout(Duration::from_secs(5), pipeline_handle.join())
                .await
                .expect("merge pipeline should exit instead of deadlocking during spawn retry");
        assert_eq!(pipeline_statistics.generation, 0);
        assert_eq!(pipeline_statistics.num_spawn_attempts, 1);
        assert!(matches!(pipeline_exit_status, ActorExitStatus::Success));
        assert_all_pipeline_actors_stopped(&universe);

        universe.assert_quit().await;
        Ok(())
    }

    #[tokio::test]
    async fn test_merge_pipeline_shutdown_during_failure_backoff() -> anyhow::Result<()> {
        let index_uid = IndexUid::for_test("test-index", 0);
        let call_count = Arc::new(AtomicUsize::new(0));
        let reached_third_spawn = Arc::new(Notify::new());
        let (stream_tx, stream_rx) = mpsc::channel::<MetastoreResult<ListSplitsResponse>>(1);
        let stream_rx = Arc::new(Mutex::new(Some(stream_rx)));

        let mut mock_metastore = MockMetastoreService::new();
        let call_count_clone = call_count.clone();
        let reached_third_spawn_clone = reached_third_spawn.clone();
        let stream_rx_clone = stream_rx.clone();
        // Fail attempts #1 (`retry_count=0`, 1s backoff) and #2 (`retry_count=1`, 2s backoff),
        // then hold attempt #3 (`retry_count=2`) open until shutdown is enqueued. The active
        // `Spawn` message `Envelope` (and then the queued `FinishPendingMergesAndShutdownPipeline`
        // `Envelope`) holds a `NoAdvanceTimeGuard`, so simulated time cannot advance past shutdown.
        // When attempt #3 then fails, it schedules `Spawn { retry_count: 3 }` in 4s while the 1s
        // `SuperviseLoop` tick fires first and exits via `perform_health_check`.
        mock_metastore
            .expect_list_splits()
            .times(3)
            .returning(move |_| {
                let attempt = call_count_clone.fetch_add(1, Ordering::SeqCst) + 1;
                if attempt < 3 {
                    return Err(MetastoreError::Internal {
                        message: "transient error".to_string(),
                        cause: "injected failure".to_string(),
                    });
                }
                let rx = stream_rx_clone
                    .lock()
                    .expect("stream_rx mutex should not be poisoned")
                    .take()
                    .expect("attempt #3 should only run once");
                reached_third_spawn_clone.notify_one();
                Ok(ServiceStream::from(rx))
            });

        let universe = Universe::with_accelerated_time();
        let pipeline_params = make_test_pipeline_params(&universe, index_uid, mock_metastore);
        let pipeline = MergePipeline::new(pipeline_params, None, universe.spawn_ctx());
        let _merge_planner_mailbox = pipeline.merge_planner_mailbox().clone();
        let (pipeline_mailbox, pipeline_handle) = universe.spawn_builder().spawn(pipeline);

        tokio::time::timeout(Duration::from_secs(5), reached_third_spawn.notified())
            .await
            .expect("merge pipeline should reach third spawn attempt");

        let shutdown_reply = pipeline_mailbox
            .send_message(FinishPendingMergesAndShutdownPipeline)
            .await
            .unwrap();
        stream_tx
            .send(Err(MetastoreError::Internal {
                message: "transient error".to_string(),
                cause: "injected failure".to_string(),
            }))
            .await
            .unwrap();
        drop(stream_tx);

        tokio::time::timeout(Duration::from_secs(5), shutdown_reply)
            .await
            .expect("shutdown ask should not block")
            .unwrap();

        let (pipeline_exit_status, pipeline_statistics) =
            tokio::time::timeout(Duration::from_secs(5), pipeline_handle.join())
                .await
                .expect("merge pipeline should exit instead of deadlocking in failure backoff");
        assert_eq!(pipeline_statistics.generation, 0);
        assert_eq!(pipeline_statistics.num_spawn_attempts, 3);
        assert!(matches!(pipeline_exit_status, ActorExitStatus::Success));
        assert_all_pipeline_actors_stopped(&universe);

        universe.assert_quit().await;
        Ok(())
    }

    #[tokio::test]
    async fn test_merge_pipeline_shutdown_on_actor_failure() -> anyhow::Result<()> {
        let index_uid = IndexUid::for_test("test-index", 0);
        let mut mock_metastore = MockMetastoreService::new();
        mock_metastore.expect_list_splits().times(0);
        let universe = Universe::with_accelerated_time();
        let pipeline_params = make_test_pipeline_params(&universe, index_uid, mock_metastore);
        let pipeline = MergePipeline::new(pipeline_params, Some(Vec::new()), universe.spawn_ctx());
        let merge_planner_mailbox = pipeline.merge_planner_mailbox().clone();
        let (pipeline_mailbox, pipeline_handle) = universe.spawn_builder().spawn(pipeline);
        pipeline_handle.process_pending_and_observe().await;

        // Ensure MergePlanner has drained its initial `PlanMerge` message from its Bounded(1)
        // queue before pausing it.
        merge_planner_mailbox.ask(Observe).await.unwrap();

        // Pause the merge planner so RunFinalizeMergePolicyAndQuit does not exit
        // the pipeline cleanly before the downloader fails.
        merge_planner_mailbox
            .send_message_with_high_priority(Command::Pause)
            .unwrap();
        tokio::time::timeout(
            Duration::from_secs(5),
            pipeline_mailbox.ask(FinishPendingMergesAndShutdownPipeline),
        )
        .await
        .expect("shutdown ask should not block")
        .unwrap();

        let downloader_mailbox = universe
            .get_one::<MergeSplitDownloader>()
            .expect("merge split downloader should be running");
        let missing_split = SplitMetadata {
            split_id: SplitId::new(),
            ..Default::default()
        };
        let failing_merge = MergeOperation::new_merge_operation(vec![missing_split]);
        downloader_mailbox
            .send_message(MergeSource::Operation(failing_merge))
            .await
            .unwrap();

        let (pipeline_exit_status, pipeline_statistics) =
            tokio::time::timeout(Duration::from_secs(5), pipeline_handle.join())
                .await
                .expect("merge pipeline should exit instead of deadlocking after actor failure");
        assert_eq!(pipeline_statistics.generation, 1);
        assert_eq!(pipeline_statistics.num_spawn_attempts, 1);
        assert!(matches!(pipeline_exit_status, ActorExitStatus::Success));
        assert_all_pipeline_actors_stopped(&universe);

        universe.assert_quit().await;
        Ok(())
    }

    #[tokio::test]
    async fn test_merge_pipeline_shutdown_when_actor_failed_with_full_planner_queue()
    -> anyhow::Result<()> {
        let index_uid = IndexUid::for_test("test-index", 0);
        let mut mock_metastore = MockMetastoreService::new();
        mock_metastore.expect_list_splits().times(0);
        let universe = Universe::with_accelerated_time();
        let pipeline_params = make_test_pipeline_params(&universe, index_uid, mock_metastore);
        let pipeline = MergePipeline::new(pipeline_params, Some(Vec::new()), universe.spawn_ctx());
        let merge_planner_mailbox = pipeline.merge_planner_mailbox().clone();
        let (pipeline_mailbox, pipeline_handle) = universe.spawn_builder().spawn(pipeline);
        pipeline_handle.process_pending_and_observe().await;

        merge_planner_mailbox.ask(Observe).await.unwrap();
        merge_planner_mailbox
            .send_message_with_high_priority(Command::Pause)
            .unwrap();
        merge_planner_mailbox
            .try_send_message(NewSplits {
                new_splits: Vec::new(),
            })
            .expect("merge planner bounded(1) queue should have space");

        let downloader_mailbox = universe
            .get_one::<MergeSplitDownloader>()
            .expect("merge split downloader should be running");
        let missing_split = SplitMetadata {
            split_id: SplitId::new(),
            ..Default::default()
        };
        let failing_merge = MergeOperation::new_merge_operation(vec![missing_split]);
        downloader_mailbox
            .send_message(MergeSource::Operation(failing_merge))
            .await
            .unwrap();

        tokio::time::timeout(Duration::from_secs(5), async {
            while universe.get_one::<MergeSplitDownloader>().is_some() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("merge split downloader should fail");

        // The unread `NewSplits` envelope in `merge_planner_inbox` holds a `NoAdvanceTimeGuard`
        // until `MergePipeline` drops the recycled inbox on exit, so `SuperviseLoop` fires after
        // ~1s real time instead of fast-forwarding ahead of shutdown.
        tokio::time::timeout(
            Duration::from_secs(5),
            pipeline_mailbox.ask(FinishPendingMergesAndShutdownPipeline),
        )
        .await
        .expect("shutdown ask should not deadlock on a full dead MergePlanner queue")
        .unwrap();

        let (pipeline_exit_status, pipeline_statistics) =
            tokio::time::timeout(Duration::from_secs(5), pipeline_handle.join())
                .await
                .expect("merge pipeline should exit instead of deadlocking after actor failure");
        assert_eq!(pipeline_statistics.generation, 1);
        assert_eq!(pipeline_statistics.num_spawn_attempts, 1);
        assert!(matches!(pipeline_exit_status, ActorExitStatus::Success));
        assert_all_pipeline_actors_stopped(&universe);

        universe.assert_quit().await;
        Ok(())
    }

    #[tokio::test]
    async fn test_merge_pipeline_shutdown_retries_finalize_when_planner_queue_full()
    -> anyhow::Result<()> {
        let index_uid = IndexUid::for_test("test-index", 0);
        let mut mock_metastore = MockMetastoreService::new();
        mock_metastore.expect_list_splits().times(0);
        let universe = Universe::with_accelerated_time();
        let pipeline_params = make_test_pipeline_params(&universe, index_uid, mock_metastore);
        let pipeline = MergePipeline::new(pipeline_params, Some(Vec::new()), universe.spawn_ctx());
        let merge_planner_mailbox = pipeline.merge_planner_mailbox().clone();
        let (pipeline_mailbox, pipeline_handle) = universe.spawn_builder().spawn(pipeline);
        pipeline_handle.process_pending_and_observe().await;

        merge_planner_mailbox.ask(Observe).await.unwrap();
        merge_planner_mailbox
            .send_message_with_high_priority(Command::Pause)
            .unwrap();
        merge_planner_mailbox
            .try_send_message(NewSplits {
                new_splits: Vec::new(),
            })
            .expect("merge planner bounded(1) queue should have space");

        tokio::time::timeout(
            Duration::from_secs(5),
            pipeline_mailbox.ask(FinishPendingMergesAndShutdownPipeline),
        )
        .await
        .expect("shutdown ask should not block while MergePlanner queue is full")
        .unwrap();

        // Once the healthy MergePlanner resumes and drains its queued message, SuperviseLoop
        // should deliver `RunFinalizeMergePolicyAndQuit` and shut the pipeline down cleanly.
        merge_planner_mailbox
            .send_message_with_high_priority(Command::Resume)
            .unwrap();

        let (pipeline_exit_status, pipeline_statistics) =
            tokio::time::timeout(Duration::from_secs(5), pipeline_handle.join())
                .await
                .expect("merge pipeline should finish finalizing after planner queue drains");
        assert_eq!(pipeline_statistics.generation, 1);
        assert_eq!(pipeline_statistics.num_spawn_attempts, 1);
        assert!(matches!(pipeline_exit_status, ActorExitStatus::Success));
        assert_all_pipeline_actors_stopped(&universe);

        universe.assert_quit().await;
        Ok(())
    }
}
