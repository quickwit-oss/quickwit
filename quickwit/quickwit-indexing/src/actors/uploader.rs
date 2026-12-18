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
use std::iter::FromIterator;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use anyhow::{Context, bail};
use async_trait::async_trait;
use fail::fail_point;
use itertools::Itertools;
use quickwit_actors::{Actor, ActorContext, ActorExitStatus, Handler, Mailbox, QueueCapacity};
use quickwit_common::pubsub::EventBroker;
use quickwit_common::spawn_named_task;
use quickwit_config::RetentionPolicy;
use quickwit_metastore::{SplitMaturity, SplitMetadata, StageSplitsRequestExt};
use quickwit_metrics::{gauge, label_values};
use quickwit_proto::metastore::{
    MetastoreService, MetastoreServiceClient, SplitRecoveryMetadata, StageSplitsRequest,
};
use quickwit_proto::search::{ReportSplit, ReportSplitsRequest};
use quickwit_proto::types::IndexUid;
use quickwit_storage::{SplitPayload, SplitPayloadBuilder};
use serde::Serialize;
use tokio::sync::oneshot::Sender;
use tokio::sync::{Semaphore, SemaphorePermit, oneshot};
use tracing::{Instrument, Span, debug, error, info, instrument, warn};

use crate::actors::Publisher;
use crate::actors::sequencer::{Sequencer, SequencerCommand};
use crate::merge_policy::MergePolicy;
use crate::metrics::{AVAILABLE_CONCURRENT_UPLOAD_PERMITS, COMPONENT};
use crate::models::{
    EmptySplit, PackagedSplit, PackagedSplitBatch, SplitBatchContext, SplitsUpdate,
    create_split_metadata,
};
use crate::split_store::IndexingSplitStore;

/// The following two semaphores ensures that, we have at most `max_concurrent_split_uploads` split
/// uploads can happen at the same time, as configured in the `IndexerConfig`.
///
/// This "budget" is actually split into two semaphores: one for the indexing pipeline and the merge
/// pipeline. The idea is that the merge pipeline is by nature a bit irregular, and we don't want it
/// to stall the indexing pipeline, decreasing its throughput.
static CONCURRENT_UPLOAD_PERMITS_INDEX: OnceLock<Semaphore> = OnceLock::new();
static CONCURRENT_UPLOAD_PERMITS_MERGE: OnceLock<Semaphore> = OnceLock::new();

#[derive(Clone, Copy, Debug)]
pub enum UploaderType {
    IndexUploader,
    MergeUploader,
    DeleteUploader,
}

/// [`SplitsUpdateMailbox`] wraps either a [`Mailbox<Sequencer<Publisher>>`] or
/// [`Mailbox<Publisher>`].
///
/// It makes it possible to send a splits update either to the [`Sequencer`] or directly
/// to the [`Publisher`]. It is used in combination with `SplitsUpdateSender` that
/// will do the send.
///
/// This is useful as we have different requirements between the indexing pipeline and
/// the merge/delete task pipelines.
/// 1. In the indexing pipeline, we want to publish splits in the same order as they are produced by
///    the indexer/packager to ensure we are publishing splits without "holes" in checkpoints. We
///    thus send the update to the [`Sequencer`] to keep the right ordering.
/// 2. In the merge pipeline and the delete task pipeline, we are merging splits and in this case,
///    publishing order does not matter. In this case, we can just send the update directly to the
///    publisher.
#[derive(Clone, Debug)]
pub enum SplitsUpdateMailbox {
    Sequencer(Mailbox<Sequencer<Publisher>>),
    Publisher(Mailbox<Publisher>),
}

impl From<Mailbox<Publisher>> for SplitsUpdateMailbox {
    fn from(publisher_mailbox: Mailbox<Publisher>) -> Self {
        SplitsUpdateMailbox::Publisher(publisher_mailbox)
    }
}

impl From<Mailbox<Sequencer<Publisher>>> for SplitsUpdateMailbox {
    fn from(sequencer_mailbox: Mailbox<Sequencer<Publisher>>) -> Self {
        SplitsUpdateMailbox::Sequencer(sequencer_mailbox)
    }
}

impl SplitsUpdateMailbox {
    async fn get_split_update_sender(
        &self,
        ctx: &ActorContext<Uploader>,
    ) -> anyhow::Result<SplitsUpdateSender> {
        match self {
            SplitsUpdateMailbox::Sequencer(sequencer_mailbox) => {
                // We send the future to the sequencer right away.
                // The sequencer will then resolve the future in their arrival order and ensure that
                // the publisher publishes splits in order.
                let (split_uploaded_tx, split_uploaded_rx) =
                    oneshot::channel::<SequencerCommand<SplitsUpdate>>();
                ctx.send_message(sequencer_mailbox, split_uploaded_rx)
                    .await?;
                Ok(SplitsUpdateSender::Sequencer(split_uploaded_tx))
            }
            SplitsUpdateMailbox::Publisher(publisher_mailbox) => {
                Ok(SplitsUpdateSender::Publisher(publisher_mailbox.clone()))
            }
        }
    }
}

enum SplitsUpdateSender {
    Sequencer(Sender<SequencerCommand<SplitsUpdate>>),
    Publisher(Mailbox<Publisher>),
}

impl SplitsUpdateSender {
    fn discard(self) -> anyhow::Result<()> {
        if let SplitsUpdateSender::Sequencer(split_uploader_tx) = self
            && split_uploader_tx.send(SequencerCommand::Discard).is_err()
        {
            bail!("failed to send cancel command to sequencer: it is probably dead");
        }
        Ok(())
    }

    async fn send(
        self,
        split_update: SplitsUpdate,
        ctx: &ActorContext<Uploader>,
    ) -> anyhow::Result<()> {
        match self {
            SplitsUpdateSender::Sequencer(split_uploaded_tx) => {
                if let Err(publisher_message) =
                    split_uploaded_tx.send(SequencerCommand::Proceed(split_update))
                {
                    bail!(
                        "failed to send upload split `{:?}`. the publisher is probably dead",
                        publisher_message
                    );
                }
            }
            SplitsUpdateSender::Publisher(publisher_mailbox) => {
                ctx.send_message(&publisher_mailbox, split_update).await?;
            }
        }
        Ok(())
    }
}

/// Bounds each split upload duration (including retries) so a stalled storage
/// request faults the pipeline and releases its global upload permit.
const DEFAULT_UPLOAD_TIMEOUT: Duration = Duration::from_secs(20 * 60);

#[derive(Clone)]
pub struct Uploader {
    uploader_type: UploaderType,
    metastore: MetastoreServiceClient,
    merge_policy: Arc<dyn MergePolicy>,
    retention_policy: Option<RetentionPolicy>,
    split_store: IndexingSplitStore,
    split_update_mailbox: SplitsUpdateMailbox,
    max_concurrent_split_uploads: usize,
    upload_timeout: Duration,
    in_flight_uploads: Arc<std::sync::Mutex<Vec<tokio::task::JoinHandle<()>>>>,
    #[cfg(test)]
    upload_semaphore_opt: Option<Arc<Semaphore>>,
    counters: UploaderCounters,
    event_broker: EventBroker,
}

#[allow(dead_code)]
enum UploadPermit {
    Static(SemaphorePermit<'static>),
    #[cfg(test)]
    Owned(tokio::sync::OwnedSemaphorePermit),
}

impl Uploader {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        uploader_type: UploaderType,
        metastore: MetastoreServiceClient,
        merge_policy: Arc<dyn MergePolicy>,
        retention_policy: Option<RetentionPolicy>,
        split_store: IndexingSplitStore,
        split_update_mailbox: SplitsUpdateMailbox,
        max_concurrent_split_uploads: usize,
        event_broker: EventBroker,
    ) -> Uploader {
        Uploader {
            uploader_type,
            metastore,
            merge_policy,
            retention_policy,
            split_store,
            split_update_mailbox,
            max_concurrent_split_uploads,
            upload_timeout: DEFAULT_UPLOAD_TIMEOUT,
            in_flight_uploads: Arc::new(std::sync::Mutex::new(Vec::new())),
            #[cfg(test)]
            upload_semaphore_opt: None,
            counters: Default::default(),
            event_broker,
        }
    }

    #[cfg(test)]
    pub(crate) fn with_upload_timeout(mut self, upload_timeout: Duration) -> Self {
        self.upload_timeout = upload_timeout;
        self
    }

    #[cfg(test)]
    pub(crate) fn with_upload_semaphore(mut self, upload_semaphore: Arc<Semaphore>) -> Self {
        self.upload_semaphore_opt = Some(upload_semaphore);
        self
    }

    async fn acquire_semaphore(
        &self,
        ctx: &ActorContext<Self>,
    ) -> Result<UploadPermit, ActorExitStatus> {
        let _guard = ctx.protect_zone();
        let kill_switch = ctx.kill_switch();
        #[cfg(test)]
        if let Some(semaphore) = &self.upload_semaphore_opt {
            return tokio::select! {
                biased;
                _ = kill_switch.wait_until_dead() => Err(ActorExitStatus::Killed),
                permit = Arc::clone(semaphore).acquire_owned() => {
                    permit
                        .map(UploadPermit::Owned)
                        .context("the uploader semaphore is closed. (this should never happen)")
                        .map_err(ActorExitStatus::from)
                }
            };
        }
        let (concurrent_upload_permits_once_cell, concurrent_upload_permits_gauge) = match self
            .uploader_type
        {
            UploaderType::IndexUploader => (
                &CONCURRENT_UPLOAD_PERMITS_INDEX,
                gauge!(parent: AVAILABLE_CONCURRENT_UPLOAD_PERMITS, labels: [label_values!(COMPONENT => "indexer")]),
            ),
            UploaderType::MergeUploader => (
                &CONCURRENT_UPLOAD_PERMITS_MERGE,
                gauge!(parent: AVAILABLE_CONCURRENT_UPLOAD_PERMITS, labels: [label_values!(COMPONENT => "merger")]),
            ),
            UploaderType::DeleteUploader => (
                &CONCURRENT_UPLOAD_PERMITS_MERGE,
                gauge!(parent: AVAILABLE_CONCURRENT_UPLOAD_PERMITS, labels: [label_values!(COMPONENT => "merger")]),
            ),
        };
        let concurrent_upload_permits = concurrent_upload_permits_once_cell
            .get_or_init(|| Semaphore::const_new(self.max_concurrent_split_uploads));
        concurrent_upload_permits_gauge.set(concurrent_upload_permits.available_permits() as f64);
        tokio::select! {
            biased;
            _ = kill_switch.wait_until_dead() => Err(ActorExitStatus::Killed),
            permit = concurrent_upload_permits.acquire() => {
                permit
                    .map(UploadPermit::Static)
                    .context("the uploader semaphore is closed. (this should never happen)")
                    .map_err(ActorExitStatus::from)
            }
        }
    }
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct UploaderCounters {
    pub num_staged_splits: Arc<AtomicU64>,
    pub num_uploaded_splits: Arc<AtomicU64>,
}

#[async_trait]
impl Actor for Uploader {
    type ObservableState = UploaderCounters;

    #[allow(clippy::unused_unit)]
    fn observable_state(&self) -> Self::ObservableState {
        self.counters.clone()
    }

    fn queue_capacity(&self) -> QueueCapacity {
        // We do not need a large capacity here...
        // The uploader just spawns tasks that are uploading,
        // so that in a sense, the CONCURRENT_UPLOAD_PERMITS semaphore also acts as
        // a queue capacity.
        //
        // Having a large queue is costly too, because each message is a handle over
        // a split directory. We DO need aggressive backpressure here.
        QueueCapacity::Bounded(0)
    }

    fn name(&self) -> String {
        format!("{:?}", self.uploader_type)
    }

    fn task_metrics_label(&self) -> &'static str {
        match self.uploader_type {
            UploaderType::IndexUploader => "index_uploader",
            UploaderType::MergeUploader => "merge_uploader",
            UploaderType::DeleteUploader => "delete_uploader",
        }
    }

    async fn before_exit_success(
        &mut self,
        ctx: &ActorContext<Self>,
    ) -> Result<(), ActorExitStatus> {
        let handles = {
            let mut lock = self.in_flight_uploads.lock().unwrap();
            std::mem::take(&mut *lock)
        };
        if handles.is_empty() {
            return Ok(());
        }
        let _guard = ctx.protect_zone();
        let kill_switch = ctx.kill_switch().clone();
        let mut drain_guard = InFlightUploadDrainGuard {
            in_flight_uploads: &self.in_flight_uploads,
            remaining: handles,
            current: None,
        };
        while let Some(handle) = drain_guard.remaining.pop() {
            drain_guard.current = Some(handle);
            let current_handle = drain_guard.current.as_mut().unwrap();
            tokio::select! {
                biased;
                _ = kill_switch.wait_until_dead() => {
                    return Err(kill_switch_exit_status(&kill_switch));
                }
                _ = current_handle => {}
            }
            drain_guard.current = None;
            if kill_switch.is_dead() {
                return Err(kill_switch_exit_status(&kill_switch));
            }
        }
        Ok(())
    }
}

struct InFlightUploadDrainGuard<'a> {
    in_flight_uploads: &'a std::sync::Mutex<Vec<tokio::task::JoinHandle<()>>>,
    remaining: Vec<tokio::task::JoinHandle<()>>,
    current: Option<tokio::task::JoinHandle<()>>,
}

impl Drop for InFlightUploadDrainGuard<'_> {
    fn drop(&mut self) {
        if self.current.is_none() && self.remaining.is_empty() {
            return;
        }
        let mut lock = self.in_flight_uploads.lock().unwrap();
        if let Some(handle) = self.current.take()
            && !handle.is_finished()
        {
            lock.push(handle);
        }
        lock.extend(
            self.remaining
                .drain(..)
                .filter(|handle| !handle.is_finished()),
        );
    }
}

fn kill_switch_exit_status(kill_switch: &quickwit_common::KillSwitch) -> ActorExitStatus {
    match kill_switch.fault() {
        Some(fault) => ActorExitStatus::Failure(fault),
        None => ActorExitStatus::Killed,
    }
}

#[async_trait]
impl Handler<PackagedSplitBatch> for Uploader {
    type Reply = ();

    #[instrument(name = "uploader",
        parent=batch.context.batch_parent_span.id(),
        skip_all)]
    async fn handle(
        &mut self,
        batch: PackagedSplitBatch,
        ctx: &ActorContext<Self>,
    ) -> Result<(), ActorExitStatus> {
        fail_point!("uploader:before");
        let split_update_sender = self
            .split_update_mailbox
            .get_split_update_sender(ctx)
            .await?;

        // The permit will be added back manually to the semaphore the task after it is finished.
        // This is not a valid usage of protected zone here.
        //
        // Protected zone are supposed to be used when the cause for blocking is
        // outside of the responsibility of the current actor.
        // For instance, when sending a message on a downstream actor with a saturated
        // mailbox.
        // This is meant to be fixed with ParallelActors.
        let permit_guard = self.acquire_semaphore(ctx).await?;
        let kill_switch = ctx.kill_switch().clone();
        let split_ids = batch.split_ids();
        if kill_switch.is_dead() {
            warn!(split_ids=?split_ids,"kill switch was activated, cancelling upload");
            return Err(ActorExitStatus::Killed);
        }
        let metastore = self.metastore.clone();
        let split_store = self.split_store.clone();
        let counters = self.counters.clone();
        let index_uid = batch.index_uid();
        let ctx_clone = ctx.clone();
        let merge_policy = self.merge_policy.clone();
        let retention_policy = self.retention_policy.clone();
        debug!(split_ids=?split_ids, "start-stage-and-store-splits");
        let event_broker = self.event_broker.clone();
        let upload_timeout = self.upload_timeout;
        let handle = spawn_named_task(
            async move {
                fail_point!("uploader:intask:before");
                let _permit_guard = permit_guard;
                let upload_kill_switch = kill_switch.clone();
                let mut split_metadata_list = Vec::with_capacity(batch.splits.len());
                let mut split_payloads = Vec::with_capacity(batch.splits.len());
                let mut report_splits: Vec<ReportSplit> = Vec::with_capacity(batch.splits.len());

                for packaged_split in batch.splits.iter() {
                    if batch.context.publish_lock.is_dead() {
                        // TODO: Remove the junk right away?
                        info!("splits' publish lock is dead");

                        if let Err(error) = split_update_sender.discard() {
                            error!(?error, "failed to discard split");
                        }
                        return;
                    }

                    let (split_metadata, split_payload) = match prepare_split_for_upload(
                        packaged_split,
                        &merge_policy,
                        retention_policy.as_ref(),
                    ) {
                        Ok(prepared_split) => prepared_split,
                        Err(error) => {
                            error!(
                                ?error,
                                split_id = packaged_split.split_id(),
                                "failed to prepare split for upload"
                            );
                            return;
                        }
                    };

                    report_splits.push(ReportSplit {
                        storage_uri: split_store.remote_uri().to_string(),
                        split_id: packaged_split.split_id().to_string(),
                    });

                    split_metadata_list.push(split_metadata);
                    split_payloads.push(split_payload);
                }

                let stage_splits_request = match StageSplitsRequest::try_from_splits_metadata(
                    index_uid.clone(),
                    split_metadata_list.clone(),
                ) {
                    Ok(stage_splits_request) => stage_splits_request,
                    Err(error) => {
                        error!(?error, "failed to create stage splits request");
                        return;
                    }
                };
                // Cancel staging immediately if the kill switch fires or `upload_timeout` elapses
                // before acquiring the metastore lock; `FileBackedMetastore::mutate` protects an
                // already-started storage write and cache update in its own detached task.
                let stage_res = tokio::select! {
                    biased;
                    _ = kill_switch.wait_until_dead() => {
                        warn!(split_ids=?split_ids, "kill switch was activated, cancelling upload");
                        return;
                    }
                    res = tokio::time::timeout(
                        upload_timeout,
                        metastore.stage_splits(stage_splits_request),
                    ) => res,
                };
                match stage_res {
                    Ok(Ok(_)) => {}
                    Ok(Err(error)) => {
                        error!(?error, "failed to stage splits");
                        return;
                    }
                    Err(_elapsed) => {
                        upload_kill_switch.kill_with_fault(anyhow::anyhow!(
                            "timed out staging splits `{split_ids:?}` after {upload_timeout:?}"
                        ));
                        return;
                    }
                }

                counters
                    .num_staged_splits
                    .fetch_add(split_metadata_list.len() as u64, Ordering::Relaxed);

                if kill_switch.is_dead() {
                    warn!(split_ids=?split_ids, "kill switch was activated, cancelling upload");
                    return;
                }

                let mut packaged_splits_and_metadata = Vec::with_capacity(batch.splits.len());

                event_broker.publish(ReportSplitsRequest { report_splits });

                let upload_fut = async move {
                    for ((packaged_split, metadata), split_payload) in batch
                        .splits
                        .into_iter()
                        .zip(split_metadata_list)
                        .zip(split_payloads)
                    {
                        let upload_result = match tokio::time::timeout(
                            upload_timeout,
                            upload_split(
                                &packaged_split,
                                &metadata,
                                split_payload,
                                &split_store,
                                counters.clone(),
                            ),
                        )
                        .await
                        {
                            Ok(upload_result) => upload_result,
                            Err(_elapsed) => {
                                // Record the timeout fault before returning and dropping
                                // `split_update_sender`, so Sequencer does not kill the shared
                                // switch with a misleading channel error first.
                                upload_kill_switch.kill_with_fault(anyhow::anyhow!(
                                    "timed out uploading split `{}` after {upload_timeout:?}",
                                    packaged_split.split_id()
                                ));
                                return;
                            }
                        };

                        if let Err(error) = upload_result {
                            upload_kill_switch.kill_with_fault(error.context(format!(
                                "failed to upload split `{}`",
                                packaged_split.split_id()
                            )));
                            return;
                        }
                        packaged_split
                            .split_stats
                            .log(&metadata, &packaged_split.split_attrs.replaced_split_ids);
                        packaged_splits_and_metadata.push((packaged_split, metadata));
                    }

                    let splits_update = make_publish_operation(
                        index_uid,
                        packaged_splits_and_metadata,
                        batch.context,
                    );

                    let target = match &split_update_sender {
                        SplitsUpdateSender::Sequencer(_) => "sequencer",
                        SplitsUpdateSender::Publisher(_) => "publisher",
                    };
                    if let Err(error) = split_update_sender.send(splits_update, &ctx_clone).await {
                        error!(?error, "failed to send splits update to {target}");
                    }
                };
                tokio::select! {
                    biased;
                    _ = kill_switch.wait_until_dead() => {
                        warn!(split_ids=?split_ids, "kill switch was activated, cancelling upload");
                    }
                    _ = upload_fut => {}
                }
            }
            .instrument(Span::current()),
            "upload_single_task",
        );
        {
            let mut lock = self.in_flight_uploads.lock().unwrap();
            lock.retain(|existing| !existing.is_finished());
            lock.push(handle);
        }
        fail_point!("uploader:intask:after");
        Ok(())
    }
}

fn create_split_recovery_metadata(
    split_metadata: &SplitMetadata,
    parent_split_ids: &[quickwit_proto::types::SplitId],
) -> SplitRecoveryMetadata {
    let time_range = split_metadata.time_range.as_ref();
    let time_range_start_inclusive = time_range.map(|range| *range.start());
    let time_range_end_inclusive = time_range.map(|range| *range.end());

    let parent_split_ids = parent_split_ids
        .iter()
        .map(|split_id| split_id.to_string())
        .collect();

    let maturation_period_millis = match split_metadata.maturity {
        SplitMaturity::Mature => None,
        SplitMaturity::Immature { maturation_period } => Some(
            maturation_period
                .as_millis()
                .try_into()
                .expect("maturation period should fit in u64 milliseconds"),
        ),
    };
    SplitRecoveryMetadata {
        split_id: split_metadata.split_id.to_string(),
        index_uid: Some(split_metadata.index_uid.clone()),
        source_id: split_metadata.source_id.clone(),
        node_id: split_metadata.node_id.clone(),
        doc_mapping_uid: Some(split_metadata.doc_mapping_uid),
        partition_id: split_metadata.partition_id,
        num_docs: split_metadata.num_docs as u64,
        uncompressed_docs_size_bytes: split_metadata.uncompressed_docs_size_in_bytes,
        time_range_start_inclusive,
        time_range_end_inclusive,
        create_timestamp: split_metadata.create_timestamp,
        tags: split_metadata.tags.iter().cloned().collect(),
        delete_opstamp: split_metadata.delete_opstamp,
        num_merge_ops: split_metadata.num_merge_ops as u64,
        parent_split_ids,
        maturation_period_millis,
    }
}

fn prepare_split_for_upload(
    packaged_split: &PackagedSplit,
    merge_policy: &Arc<dyn MergePolicy>,
    retention_policy: Option<&RetentionPolicy>,
) -> anyhow::Result<(SplitMetadata, SplitPayload)> {
    // Footer offsets are unknown at this point, so we use default values.
    let footer_offsets = Default::default();

    let split_metadata = create_split_metadata(
        merge_policy,
        retention_policy,
        &packaged_split.split_attrs,
        packaged_split.tags.clone(),
        footer_offsets,
    );
    let recovery_metadata = create_split_recovery_metadata(
        &split_metadata,
        &packaged_split.split_attrs.replaced_split_ids,
    );
    let serialized_recovery_metadata = recovery_metadata.serialize();
    let split_payload = SplitPayloadBuilder::get_split_payload(
        &packaged_split.split_files,
        &packaged_split.serialized_split_fields,
        Some(&serialized_recovery_metadata),
        &packaged_split.hotcache_bytes,
    )?;
    let split_metadata = SplitMetadata {
        footer_offsets: split_payload.footer_range.clone(),
        ..split_metadata
    };
    Ok((split_metadata, split_payload))
}

#[async_trait]
impl Handler<EmptySplit> for Uploader {
    type Reply = ();

    #[instrument(
        name="upload_empty_split",
        parent=empty_split.batch_parent_span.id(),
        skip_all,
    )]
    async fn handle(
        &mut self,
        empty_split: EmptySplit,
        ctx: &ActorContext<Self>,
    ) -> Result<(), ActorExitStatus> {
        let split_update_sender = self
            .split_update_mailbox
            .get_split_update_sender(ctx)
            .await?;
        let splits_update = SplitsUpdate {
            index_uid: empty_split.index_uid,
            new_splits: Vec::new(),
            replaced_split_ids: Vec::new(),
            context: SplitBatchContext {
                checkpoint_delta_opt: Some(empty_split.checkpoint_delta),
                min_arrival_timestamp_millis_opt: None,
                publish_lock: empty_split.publish_lock,
                merge_task_opt: None,
                batch_parent_span: empty_split.batch_parent_span,
            },
        };

        split_update_sender.send(splits_update, ctx).await?;
        Ok(())
    }
}

fn make_publish_operation(
    index_uid: IndexUid,
    packaged_splits_and_metadatas: Vec<(PackagedSplit, SplitMetadata)>,
    context: SplitBatchContext,
) -> SplitsUpdate {
    assert!(!packaged_splits_and_metadatas.is_empty());
    let replaced_split_ids = packaged_splits_and_metadatas
        .iter()
        .flat_map(|(split, _)| split.split_attrs.replaced_split_ids.clone())
        .collect::<HashSet<_>>();
    SplitsUpdate {
        index_uid,
        new_splits: packaged_splits_and_metadatas
            .into_iter()
            .map(|split_and_meta| split_and_meta.1)
            .collect_vec(),
        replaced_split_ids: Vec::from_iter(replaced_split_ids),
        context,
    }
}

#[instrument(
    level = "info"
    name = "upload",
    fields(split = %packaged_split.split_attrs.split_id),
    skip_all
)]
async fn upload_split(
    packaged_split: &PackagedSplit,
    split_metadata: &SplitMetadata,
    split_payload: SplitPayload,
    split_store: &IndexingSplitStore,
    counters: UploaderCounters,
) -> anyhow::Result<()> {
    split_store
        .store_split(
            split_metadata,
            packaged_split.split_scratch_directory.path(),
            Box::new(split_payload),
        )
        .await?;
    counters.num_uploaded_splits.fetch_add(1, Ordering::SeqCst);
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use quickwit_actors::{ObservationType, Universe};
    use quickwit_common::pubsub::EventSubscriber;
    use quickwit_common::temp_dir::TempDirectory;
    use quickwit_metastore::checkpoint::{IndexCheckpointDelta, SourceCheckpointDelta};
    use quickwit_proto::metastore::{EmptyResponse, MockMetastoreService};
    use quickwit_proto::types::{DocMappingUid, NodeId, SplitId};
    use quickwit_storage::RamStorage;
    use tantivy::DateTime;
    use tokio::sync::oneshot;

    use super::*;
    use crate::merge_policy::{NopMergePolicy, default_merge_policy};
    use crate::models::{PublishLock, SplitAttrs, SplitsUpdate};

    #[test]
    fn test_split_recovery_metadata_preserves_maturity() {
        let split_metadata = SplitMetadata {
            maturity: SplitMaturity::Immature {
                maturation_period: Duration::from_millis(1_500),
            },
            ..Default::default()
        };

        let recovery_metadata = create_split_recovery_metadata(&split_metadata, &[]);
        assert_eq!(recovery_metadata.maturation_period_millis, Some(1_500));

        let (recovered_metadata, _parent_split_ids) =
            SplitMetadata::try_from_recovery_metadata(recovery_metadata, 1..2).unwrap();
        assert_eq!(recovered_metadata.maturity, split_metadata.maturity);

        let mature_split_metadata = SplitMetadata::default();
        let mature_recovery_metadata = create_split_recovery_metadata(&mature_split_metadata, &[]);
        assert_eq!(mature_recovery_metadata.maturation_period_millis, None);
        let (recovered_mature_metadata, _parent_split_ids) =
            SplitMetadata::try_from_recovery_metadata(mature_recovery_metadata, 1..2).unwrap();
        assert_eq!(recovered_mature_metadata.maturity, SplitMaturity::Mature);
    }

    #[tokio::test]
    async fn test_uploader_with_sequencer() -> anyhow::Result<()> {
        quickwit_common::setup_logging_for_tests();

        let node_id = NodeId::from_str("test-node");
        let index_uid = IndexUid::new_with_random_ulid("test-index");
        let source_id = "test-source".to_string();

        let event_broker = EventBroker::default();
        let universe = Universe::new();
        let (sequencer_mailbox, sequencer_inbox) =
            universe.create_test_mailbox::<Sequencer<Publisher>>();
        let mut mock_metastore = MockMetastoreService::new();
        mock_metastore
            .expect_stage_splits()
            .withf(move |stage_splits_request| -> bool {
                let splits_metadata = stage_splits_request.deserialize_splits_metadata().unwrap();
                let split_metadata = &splits_metadata[0];
                let index_uid: IndexUid = stage_splits_request.index_uid().clone();
                index_uid.index_id == "test-index"
                    && split_metadata.split_id() == "test-split"
                    && split_metadata.time_range == Some(1628203589..=1628203640)
            })
            .times(1)
            .returning(|_| Ok(EmptyResponse {}));
        let ram_storage = RamStorage::default();
        let split_store =
            IndexingSplitStore::create_without_local_store_for_test(Arc::new(ram_storage.clone()));
        let merge_policy = Arc::new(NopMergePolicy);
        let uploader = Uploader::new(
            UploaderType::IndexUploader,
            MetastoreServiceClient::from_mock(mock_metastore),
            merge_policy,
            None,
            split_store,
            SplitsUpdateMailbox::Sequencer(sequencer_mailbox),
            4,
            event_broker,
        );
        let (uploader_mailbox, uploader_handle) = universe.spawn_builder().spawn(uploader);
        let split_scratch_directory = TempDirectory::for_test();
        let checkpoint_delta_opt: Option<IndexCheckpointDelta> = Some(IndexCheckpointDelta {
            source_id: "test-source".to_string(),
            source_delta: SourceCheckpointDelta::from_range(3..15),
        });
        uploader_mailbox
            .send_message(PackagedSplitBatch::new(
                vec![PackagedSplit {
                    split_attrs: SplitAttrs {
                        node_id,
                        index_uid,
                        source_id,
                        doc_mapping_uid: DocMappingUid::default(),
                        partition_id: 3u64,
                        time_range: Some(
                            DateTime::from_timestamp_secs(1_628_203_589)
                                ..=DateTime::from_timestamp_secs(1_628_203_640),
                        ),
                        uncompressed_docs_size_in_bytes: 1_000,
                        num_docs: 10,
                        replaced_split_ids: Vec::new(),
                        split_id: "test-split".into(),
                        delete_opstamp: 10,
                        num_merge_ops: 0,
                    },
                    serialized_split_fields: Vec::new(),
                    split_scratch_directory,
                    tags: Default::default(),
                    hotcache_bytes: Vec::new(),
                    split_files: Vec::new(),
                    split_stats: Default::default(),
                }],
                SplitBatchContext {
                    checkpoint_delta_opt,
                    ..Default::default()
                },
            ))
            .await?;
        assert_eq!(
            uploader_handle.process_pending_and_observe().await.obs_type,
            ObservationType::Alive
        );
        let mut publish_futures: Vec<oneshot::Receiver<SequencerCommand<SplitsUpdate>>> =
            sequencer_inbox.drain_for_test_typed();
        assert_eq!(publish_futures.len(), 1);

        let publisher_message = match publish_futures.pop().unwrap().await? {
            SequencerCommand::Discard => panic!(
                "expected `SequencerCommand::Proceed(SplitUpdate)`, got \
                 `SequencerCommand::Discard`"
            ),
            SequencerCommand::Proceed(publisher_message) => publisher_message,
        };
        let SplitsUpdate {
            index_uid,
            new_splits,
            context,
            replaced_split_ids,
            ..
        } = publisher_message;

        assert_eq!(index_uid.index_id, "test-index");
        assert_eq!(new_splits.len(), 1);
        assert_eq!(new_splits[0].split_id(), "test-split");
        let checkpoint_delta = context.checkpoint_delta_opt.unwrap();
        assert_eq!(checkpoint_delta.source_id, "test-source");
        assert_eq!(
            checkpoint_delta.source_delta,
            SourceCheckpointDelta::from_range(3..15)
        );
        assert!(replaced_split_ids.is_empty());
        let mut files = ram_storage.list_files().await;
        files.sort();
        assert_eq!(&files, &[PathBuf::from("test-split.split")]);
        universe.assert_quit().await;
        Ok(())
    }

    #[tokio::test]
    async fn test_uploader_with_sequencer_emits_replace() -> anyhow::Result<()> {
        let node_id = NodeId::from_str("test-node");
        let index_uid = IndexUid::new_with_random_ulid("test-index");
        let source_id = "test-source".to_string();

        let universe = Universe::new();
        let (sequencer_mailbox, sequencer_inbox) =
            universe.create_test_mailbox::<Sequencer<Publisher>>();
        let mut mock_metastore = MockMetastoreService::new();
        mock_metastore
            .expect_stage_splits()
            .withf(move |stage_splits_request| -> bool {
                let splits_metadata = stage_splits_request.deserialize_splits_metadata().unwrap();
                let is_metadata_valid = splits_metadata.iter().all(|metadata| {
                    ["test-split-1", "test-split-2"].contains(&metadata.split_id().as_str())
                        && metadata.time_range == Some(1628203589..=1628203640)
                });
                let index_uid: IndexUid = stage_splits_request.index_uid().clone();
                index_uid.index_id == "test-index" && is_metadata_valid
            })
            .times(1)
            .returning(|_| Ok(EmptyResponse {}));
        let ram_storage = RamStorage::default();
        let split_store =
            IndexingSplitStore::create_without_local_store_for_test(Arc::new(ram_storage.clone()));
        let merge_policy = Arc::new(NopMergePolicy);
        let uploader = Uploader::new(
            UploaderType::IndexUploader,
            MetastoreServiceClient::from_mock(mock_metastore),
            merge_policy,
            None,
            split_store,
            SplitsUpdateMailbox::Sequencer(sequencer_mailbox),
            4,
            EventBroker::default(),
        );
        let (uploader_mailbox, uploader_handle) = universe.spawn_builder().spawn(uploader);
        let split_scratch_directory_1 = TempDirectory::for_test();
        let split_scratch_directory_2 = TempDirectory::for_test();
        let packaged_split_1 = PackagedSplit {
            split_attrs: SplitAttrs {
                node_id: node_id.clone(),
                index_uid: index_uid.clone(),
                source_id: source_id.clone(),
                doc_mapping_uid: DocMappingUid::default(),
                split_id: "test-split-1".into(),
                partition_id: 3u64,
                num_docs: 10,
                uncompressed_docs_size_in_bytes: 1_000,
                time_range: Some(
                    DateTime::from_timestamp_secs(1_628_203_589)
                        ..=DateTime::from_timestamp_secs(1_628_203_640),
                ),
                replaced_split_ids: vec![
                    SplitId::from("replaced-split-1"),
                    SplitId::from("replaced-split-2"),
                ],
                delete_opstamp: 0,
                num_merge_ops: 0,
            },
            serialized_split_fields: Vec::new(),
            split_scratch_directory: split_scratch_directory_1,
            tags: Default::default(),
            split_files: Vec::new(),
            hotcache_bytes: Vec::new(),
            split_stats: Default::default(),
        };
        let package_split_2 = PackagedSplit {
            split_attrs: SplitAttrs {
                node_id,
                index_uid,
                source_id,
                doc_mapping_uid: DocMappingUid::default(),
                split_id: "test-split-2".into(),
                partition_id: 3u64,
                num_docs: 10,
                uncompressed_docs_size_in_bytes: 1_000,
                time_range: Some(
                    DateTime::from_timestamp_secs(1_628_203_589)
                        ..=DateTime::from_timestamp_secs(1_628_203_640),
                ),
                replaced_split_ids: vec![
                    SplitId::from("replaced-split-1"),
                    SplitId::from("replaced-split-2"),
                ],
                delete_opstamp: 0,
                num_merge_ops: 0,
            },
            serialized_split_fields: Vec::new(),
            split_scratch_directory: split_scratch_directory_2,
            tags: Default::default(),
            split_files: Vec::new(),
            hotcache_bytes: Vec::new(),
            split_stats: Default::default(),
        };
        uploader_mailbox
            .send_message(PackagedSplitBatch::new(
                vec![packaged_split_1, package_split_2],
                SplitBatchContext::default(),
            ))
            .await?;
        assert_eq!(
            uploader_handle.process_pending_and_observe().await.obs_type,
            ObservationType::Alive
        );
        let mut publish_futures: Vec<oneshot::Receiver<SequencerCommand<SplitsUpdate>>> =
            sequencer_inbox.drain_for_test_typed();
        assert_eq!(publish_futures.len(), 1);

        let publisher_message = match publish_futures.pop().unwrap().await? {
            SequencerCommand::Discard => panic!(
                "Expected `SequencerCommand::Proceed(SplitsUpdate)`, got \
                 `SequencerCommand::Discard`."
            ),
            SequencerCommand::Proceed(publisher_message) => publisher_message,
        };
        let SplitsUpdate {
            index_uid,
            new_splits,
            mut replaced_split_ids,
            context,
            ..
        } = publisher_message;
        assert_eq!(index_uid.index_id, "test-index");
        // Sort first to avoid test failing.
        replaced_split_ids.sort();
        assert_eq!(new_splits.len(), 2);
        assert_eq!(new_splits[0].split_id(), "test-split-1");
        assert_eq!(new_splits[1].split_id(), "test-split-2");
        assert_eq!(
            &replaced_split_ids,
            &[
                SplitId::from("replaced-split-1"),
                SplitId::from("replaced-split-2"),
            ]
        );
        assert!(context.checkpoint_delta_opt.is_none());

        let mut files = ram_storage.list_files().await;
        files.sort();
        assert_eq!(
            &files,
            &[
                PathBuf::from("test-split-1.split"),
                PathBuf::from("test-split-2.split")
            ]
        );
        universe.assert_quit().await;
        Ok(())
    }

    #[tokio::test]
    async fn test_uploader_without_sequencer() -> anyhow::Result<()> {
        let node_id = NodeId::from_str("test-node");
        let index_uid = IndexUid::for_test("test-index", 0);
        let index_uid_clone = index_uid.clone();
        let source_id = "test-source".to_string();

        let universe = Universe::new();
        let (publisher_mailbox, publisher_inbox) = universe.create_test_mailbox::<Publisher>();
        let mut mock_metastore = MockMetastoreService::new();
        mock_metastore
            .expect_stage_splits()
            .withf(move |stage_splits_request| -> bool {
                stage_splits_request.index_uid() == &index_uid_clone
            })
            .times(1)
            .returning(|_| Ok(EmptyResponse {}));
        let ram_storage = RamStorage::default();
        let split_store =
            IndexingSplitStore::create_without_local_store_for_test(Arc::new(ram_storage.clone()));
        let merge_policy = Arc::new(NopMergePolicy);
        let uploader = Uploader::new(
            UploaderType::IndexUploader,
            MetastoreServiceClient::from_mock(mock_metastore),
            merge_policy,
            None,
            split_store,
            SplitsUpdateMailbox::Publisher(publisher_mailbox),
            4,
            EventBroker::default(),
        );
        let (uploader_mailbox, uploader_handle) = universe.spawn_builder().spawn(uploader);
        let split_scratch_directory = TempDirectory::for_test();
        let checkpoint_delta_opt: Option<IndexCheckpointDelta> = Some(IndexCheckpointDelta {
            source_id: "test-source".to_string(),
            source_delta: SourceCheckpointDelta::from_range(3..15),
        });
        uploader_mailbox
            .send_message(PackagedSplitBatch::new(
                vec![PackagedSplit {
                    split_attrs: SplitAttrs {
                        node_id,
                        index_uid,
                        source_id,
                        doc_mapping_uid: DocMappingUid::default(),
                        split_id: "test-split".into(),
                        partition_id: 3u64,
                        time_range: None,
                        uncompressed_docs_size_in_bytes: 1_000,
                        num_docs: 10,
                        replaced_split_ids: Vec::new(),
                        delete_opstamp: 10,
                        num_merge_ops: 0,
                    },
                    serialized_split_fields: Vec::new(),
                    split_scratch_directory,
                    tags: Default::default(),
                    hotcache_bytes: Vec::new(),
                    split_files: Vec::new(),
                    split_stats: Default::default(),
                }],
                SplitBatchContext {
                    checkpoint_delta_opt,
                    ..Default::default()
                },
            ))
            .await?;
        assert_eq!(
            uploader_handle.process_pending_and_observe().await.obs_type,
            ObservationType::Alive
        );
        let SplitsUpdate {
            index_uid,
            new_splits,
            replaced_split_ids,
            ..
        } = publisher_inbox.recv_typed_message().await.unwrap();

        assert_eq!(index_uid.index_id, "test-index");
        assert_eq!(new_splits.len(), 1);
        assert!(replaced_split_ids.is_empty());
        universe.assert_quit().await;
        Ok(())
    }

    #[tokio::test]
    async fn test_uploader_with_empty_splits() -> anyhow::Result<()> {
        let universe = Universe::new();
        let (sequencer_mailbox, sequencer_inbox) =
            universe.create_test_mailbox::<Sequencer<Publisher>>();
        let mut mock_metastore = MockMetastoreService::new();
        mock_metastore.expect_stage_splits().never();
        let ram_storage = RamStorage::default();
        let split_store =
            IndexingSplitStore::create_without_local_store_for_test(Arc::new(ram_storage.clone()));
        let uploader = Uploader::new(
            UploaderType::IndexUploader,
            MetastoreServiceClient::from_mock(mock_metastore),
            default_merge_policy(),
            None,
            split_store,
            SplitsUpdateMailbox::Sequencer(sequencer_mailbox),
            4,
            EventBroker::default(),
        );
        let (uploader_mailbox, uploader_handle) = universe.spawn_builder().spawn(uploader);
        let checkpoint_delta = IndexCheckpointDelta {
            source_id: "test-source".to_string(),
            source_delta: SourceCheckpointDelta::from_range(3..15),
        };
        uploader_mailbox
            .send_message(EmptySplit {
                index_uid: IndexUid::new_with_random_ulid("test-index"),
                checkpoint_delta,
                publish_lock: PublishLock::default(),
                batch_parent_span: Span::none(),
            })
            .await?;
        assert_eq!(
            uploader_handle.process_pending_and_observe().await.obs_type,
            ObservationType::Alive
        );
        let mut publish_futures: Vec<oneshot::Receiver<SequencerCommand<SplitsUpdate>>> =
            sequencer_inbox.drain_for_test_typed();
        assert_eq!(publish_futures.len(), 1);

        let publisher_message = match publish_futures.pop().unwrap().await? {
            SequencerCommand::Discard => panic!(
                "Expected `SequencerCommand::Proceed(SplitUpdate)`, got \
                 `SequencerCommand::Discard`."
            ),
            SequencerCommand::Proceed(publisher_message) => publisher_message,
        };
        let SplitsUpdate {
            index_uid,
            new_splits,
            context,
            replaced_split_ids,
            ..
        } = publisher_message;

        assert_eq!(index_uid.index_id, "test-index");
        assert_eq!(new_splits.len(), 0);
        let checkpoint_delta = context.checkpoint_delta_opt.unwrap();
        assert_eq!(checkpoint_delta.source_id, "test-source");
        assert_eq!(
            checkpoint_delta.source_delta,
            SourceCheckpointDelta::from_range(3..15)
        );
        assert!(replaced_split_ids.is_empty());
        let files = ram_storage.list_files().await;
        assert!(files.is_empty());
        universe.assert_quit().await;
        Ok(())
    }

    struct ReportSplitListener {
        report_splits_tx: flume::Sender<ReportSplitsRequest>,
    }

    impl std::fmt::Debug for ReportSplitListener {
        fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            f.debug_struct("ReportSplitListener").finish()
        }
    }

    #[async_trait]
    impl EventSubscriber<ReportSplitsRequest> for ReportSplitListener {
        async fn handle_event(&mut self, event: ReportSplitsRequest) {
            self.report_splits_tx.send(event).unwrap();
        }
    }

    #[tokio::test]
    async fn test_uploader_notifies_event_broker() -> anyhow::Result<()> {
        quickwit_common::setup_logging_for_tests();
        const SPLIT_ULID_STR: &str = "01HAV29D4XY3D462FS3D8K5Q2H";
        let event_broker = EventBroker::default();
        let (report_splits_tx, report_splits_rx) = flume::unbounded();
        let report_splits_listener = ReportSplitListener { report_splits_tx };

        // we need to keep the handle alive.
        let _subscribe_handle = event_broker.subscribe(report_splits_listener);

        let node_id = NodeId::from_str("test-node");
        let index_uid = IndexUid::new_with_random_ulid("test-index");
        let source_id = "test-source".to_string();

        let universe = Universe::new();
        let mut mock_metastore = MockMetastoreService::new();
        mock_metastore
            .expect_stage_splits()
            .times(1)
            .returning(|_| Ok(EmptyResponse {}));
        let ram_storage = RamStorage::default();
        let split_store =
            IndexingSplitStore::create_without_local_store_for_test(Arc::new(ram_storage.clone()));
        let merge_policy = Arc::new(NopMergePolicy);
        let (publisher_mailbox, _publisher_inbox) = universe.create_test_mailbox();
        let uploader = Uploader::new(
            UploaderType::IndexUploader,
            MetastoreServiceClient::from_mock(mock_metastore),
            merge_policy,
            None,
            split_store,
            SplitsUpdateMailbox::Publisher(publisher_mailbox),
            4,
            event_broker,
        );
        let (uploader_mailbox, uploader_handle) = universe.spawn_builder().spawn(uploader);
        let split_scratch_directory = TempDirectory::for_test();
        let checkpoint_delta_opt: Option<IndexCheckpointDelta> = Some(IndexCheckpointDelta {
            source_id: "test-source".to_string(),
            source_delta: SourceCheckpointDelta::from_range(3..15),
        });
        uploader_mailbox
            .send_message(PackagedSplitBatch::new(
                vec![PackagedSplit {
                    split_attrs: SplitAttrs {
                        node_id,
                        index_uid,
                        source_id,
                        doc_mapping_uid: DocMappingUid::default(),
                        partition_id: 3u64,
                        time_range: Some(
                            DateTime::from_timestamp_secs(1_628_203_589)
                                ..=DateTime::from_timestamp_secs(1_628_203_640),
                        ),
                        uncompressed_docs_size_in_bytes: 1_000,
                        num_docs: 10,
                        replaced_split_ids: Vec::new(),
                        split_id: SPLIT_ULID_STR.into(),
                        delete_opstamp: 10,
                        num_merge_ops: 0,
                    },
                    serialized_split_fields: Vec::new(),
                    split_scratch_directory,
                    tags: Default::default(),
                    hotcache_bytes: Vec::new(),
                    split_files: Vec::new(),
                    split_stats: Default::default(),
                }],
                SplitBatchContext {
                    checkpoint_delta_opt,
                    ..Default::default()
                },
            ))
            .await?;
        assert_eq!(
            uploader_handle.process_pending_and_observe().await.obs_type,
            ObservationType::Alive
        );
        std::mem::drop(uploader_mailbox);
        let report_splits: ReportSplitsRequest = report_splits_rx
            .recv_timeout(Duration::from_secs(1))
            .unwrap();
        assert_eq!(report_splits.report_splits.len(), 1);
        let split = &report_splits.report_splits[0];
        assert_eq!(split.storage_uri, "ram:///");
        assert_eq!(split.split_id, SPLIT_ULID_STR);
        universe.assert_quit().await;
        Ok(())
    }

    #[derive(Debug)]
    struct HangingPutStorage {
        uri: quickwit_common::uri::Uri,
        put_started: Arc<tokio::sync::Notify>,
        put_cancelled: Arc<tokio::sync::Notify>,
        put_delay: Option<Duration>,
    }

    #[async_trait]
    impl quickwit_storage::Storage for HangingPutStorage {
        async fn check_connectivity(&self) -> anyhow::Result<()> {
            Ok(())
        }

        async fn put(
            &self,
            _path: &std::path::Path,
            _payload: Box<dyn quickwit_storage::PutPayload>,
        ) -> quickwit_storage::StorageResult<()> {
            struct CancelGuard(Option<Arc<tokio::sync::Notify>>);
            impl Drop for CancelGuard {
                fn drop(&mut self) {
                    if let Some(notify) = self.0.take() {
                        notify.notify_one();
                    }
                }
            }
            let mut guard = CancelGuard(Some(Arc::clone(&self.put_cancelled)));
            self.put_started.notify_one();
            if let Some(delay) = self.put_delay {
                tokio::time::sleep(delay).await;
                guard.0 = None;
                return Ok(());
            }
            std::future::pending().await
        }

        fn copy_to<'life0, 'life1, 'life2, 'async_trait>(
            &'life0 self,
            _path: &'life1 std::path::Path,
            _output: &'life2 mut dyn quickwit_storage::SendableAsync,
        ) -> std::pin::Pin<
            Box<
                dyn std::future::Future<Output = quickwit_storage::StorageResult<()>>
                    + Send
                    + 'async_trait,
            >,
        >
        where
            'life0: 'async_trait,
            'life1: 'async_trait,
            'life2: 'async_trait,
            Self: 'async_trait,
        {
            unimplemented!()
        }

        async fn get_slice(
            &self,
            _path: &std::path::Path,
            _range: std::ops::Range<usize>,
        ) -> quickwit_storage::StorageResult<quickwit_storage::OwnedBytes> {
            unimplemented!()
        }

        async fn get_slice_into(
            &self,
            _path: &std::path::Path,
            _range: std::ops::Range<usize>,
            _buffer: &mut [u8],
        ) -> quickwit_storage::StorageResult<()> {
            unimplemented!()
        }

        async fn get_slice_stream(
            &self,
            _path: &std::path::Path,
            _range: std::ops::Range<usize>,
        ) -> quickwit_storage::StorageResult<Box<dyn tokio::io::AsyncRead + Send + Unpin>> {
            unimplemented!()
        }

        async fn get_all(
            &self,
            _path: &std::path::Path,
        ) -> quickwit_storage::StorageResult<quickwit_storage::OwnedBytes> {
            unimplemented!()
        }

        async fn delete(&self, _path: &std::path::Path) -> quickwit_storage::StorageResult<()> {
            unimplemented!()
        }

        async fn bulk_delete<'a>(
            &self,
            _paths: &[&'a std::path::Path],
        ) -> Result<(), quickwit_storage::BulkDeleteError> {
            unimplemented!()
        }

        async fn exists(&self, _path: &std::path::Path) -> quickwit_storage::StorageResult<bool> {
            unimplemented!()
        }

        async fn file_num_bytes(
            &self,
            _path: &std::path::Path,
        ) -> quickwit_storage::StorageResult<u64> {
            unimplemented!()
        }

        fn uri(&self) -> &quickwit_common::uri::Uri {
            &self.uri
        }
    }

    fn make_test_split_batch(split_ids: &[&str]) -> PackagedSplitBatch {
        let index_uid = IndexUid::new_with_random_ulid("test-index");
        let splits = split_ids
            .iter()
            .enumerate()
            .map(|(partition_idx, split_id)| PackagedSplit {
                split_attrs: SplitAttrs {
                    node_id: NodeId::from_str("test-node"),
                    index_uid: index_uid.clone(),
                    source_id: "test-source".to_string(),
                    doc_mapping_uid: DocMappingUid::default(),
                    partition_id: partition_idx as u64,
                    time_range: None,
                    uncompressed_docs_size_in_bytes: 1_000,
                    num_docs: 10,
                    replaced_split_ids: Vec::new(),
                    split_id: (*split_id).into(),
                    delete_opstamp: 0,
                    num_merge_ops: 0,
                },
                serialized_split_fields: Vec::new(),
                split_scratch_directory: TempDirectory::for_test(),
                tags: Default::default(),
                hotcache_bytes: Vec::new(),
                split_files: Vec::new(),
                split_stats: Default::default(),
            })
            .collect();
        PackagedSplitBatch::new(splits, SplitBatchContext::default())
    }

    #[tokio::test]
    async fn test_stalled_upload_in_killed_pipeline_does_not_starve_healthy_pipeline()
    -> anyhow::Result<()> {
        let upload_semaphore = Arc::new(Semaphore::new(1));
        let universe_a = Universe::new();
        let (sequencer_a_mailbox, sequencer_a_inbox) =
            universe_a.create_test_mailbox::<Sequencer<Publisher>>();
        let put_started = Arc::new(tokio::sync::Notify::new());
        let put_cancelled = Arc::new(tokio::sync::Notify::new());
        let hanging_storage = Arc::new(HangingPutStorage {
            uri: quickwit_common::uri::Uri::for_test("ram:///hung"),
            put_started: Arc::clone(&put_started),
            put_cancelled: Arc::clone(&put_cancelled),
            put_delay: None,
        });
        let mut metastore_a = MockMetastoreService::new();
        metastore_a
            .expect_stage_splits()
            .returning(|_| Ok(EmptyResponse {}));
        let uploader_a = Uploader::new(
            UploaderType::IndexUploader,
            MetastoreServiceClient::from_mock(metastore_a),
            Arc::new(NopMergePolicy),
            None,
            IndexingSplitStore::create_without_local_store_for_test(hanging_storage),
            SplitsUpdateMailbox::Sequencer(sequencer_a_mailbox),
            1,
            EventBroker::default(),
        )
        .with_upload_semaphore(Arc::clone(&upload_semaphore));
        let (uploader_a_mailbox, uploader_a_handle) = universe_a.spawn_builder().spawn(uploader_a);
        uploader_a_mailbox
            .send_message(make_test_split_batch(&["stalled-split"]))
            .await?;

        tokio::time::timeout(Duration::from_secs(2), put_started.notified())
            .await
            .expect("stalled upload should have started");

        let mut publish_futures: Vec<oneshot::Receiver<SequencerCommand<SplitsUpdate>>> =
            sequencer_a_inbox.drain_for_test_typed();
        assert_eq!(publish_futures.len(), 1);
        let sequencer_rx = publish_futures.pop().unwrap();

        universe_a.kill();

        tokio::time::timeout(Duration::from_secs(1), put_cancelled.notified())
            .await
            .expect("stalled upload task should be cancelled when kill_switch fires");
        let sequencer_res = tokio::time::timeout(Duration::from_secs(1), sequencer_rx)
            .await
            .expect("sequencer oneshot sender should be dropped immediately on cancel");
        assert!(sequencer_res.is_err());

        let (exit_status, _) = uploader_a_handle.kill().await;
        assert!(matches!(exit_status, ActorExitStatus::Killed));

        let universe_b = Universe::new();
        let (publisher_b_mailbox, publisher_b_inbox) =
            universe_b.create_test_mailbox::<Publisher>();
        let mut metastore_b = MockMetastoreService::new();
        metastore_b
            .expect_stage_splits()
            .returning(|_| Ok(EmptyResponse {}));
        let uploader_b = Uploader::new(
            UploaderType::IndexUploader,
            MetastoreServiceClient::from_mock(metastore_b),
            Arc::new(NopMergePolicy),
            None,
            IndexingSplitStore::create_without_local_store_for_test(
                Arc::new(RamStorage::default()),
            ),
            SplitsUpdateMailbox::Publisher(publisher_b_mailbox),
            1,
            EventBroker::default(),
        )
        .with_upload_semaphore(Arc::clone(&upload_semaphore));
        let (uploader_b_mailbox, _uploader_b_handle) = universe_b.spawn_builder().spawn(uploader_b);
        uploader_b_mailbox
            .send_message(make_test_split_batch(&["healthy-split"]))
            .await?;

        let healthy_uploaded = tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                if !publisher_b_inbox.drain_for_test().is_empty() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        assert!(
            healthy_uploaded.is_ok(),
            "healthy pipeline B was starved of upload permits by killed pipeline A's detached task"
        );

        universe_b.assert_quit().await;
        Ok(())
    }

    #[tokio::test]
    async fn test_stalled_upload_times_out_and_releases_permit_and_faults_kill_switch()
    -> anyhow::Result<()> {
        let upload_semaphore = Arc::new(Semaphore::new(1));
        let universe_a = Universe::new();
        let (sequencer_a_mailbox, sequencer_a_inbox) =
            universe_a.create_test_mailbox::<Sequencer<Publisher>>();
        let put_started = Arc::new(tokio::sync::Notify::new());
        let put_cancelled = Arc::new(tokio::sync::Notify::new());
        let hanging_storage = Arc::new(HangingPutStorage {
            uri: quickwit_common::uri::Uri::for_test("ram:///hung-timeout"),
            put_started: Arc::clone(&put_started),
            put_cancelled: Arc::clone(&put_cancelled),
            put_delay: None,
        });
        let mut metastore_a = MockMetastoreService::new();
        metastore_a
            .expect_stage_splits()
            .returning(|_| Ok(EmptyResponse {}));
        let kill_switch = quickwit_common::KillSwitch::default();
        let uploader_a = Uploader::new(
            UploaderType::IndexUploader,
            MetastoreServiceClient::from_mock(metastore_a),
            Arc::new(NopMergePolicy),
            None,
            IndexingSplitStore::create_without_local_store_for_test(hanging_storage),
            SplitsUpdateMailbox::Sequencer(sequencer_a_mailbox),
            1,
            EventBroker::default(),
        )
        .with_upload_timeout(Duration::from_millis(50))
        .with_upload_semaphore(Arc::clone(&upload_semaphore));
        let (uploader_a_mailbox, uploader_a_handle) = universe_a
            .spawn_builder()
            .set_kill_switch(kill_switch.clone())
            .spawn(uploader_a);
        uploader_a_mailbox
            .send_message(make_test_split_batch(&["stalled-timeout-split"]))
            .await?;

        tokio::time::timeout(Duration::from_secs(2), put_started.notified())
            .await
            .expect("stalled upload should have started");

        let mut publish_futures: Vec<oneshot::Receiver<SequencerCommand<SplitsUpdate>>> =
            sequencer_a_inbox.drain_for_test_typed();
        assert_eq!(publish_futures.len(), 1);
        let sequencer_rx = publish_futures.pop().unwrap();

        tokio::time::timeout(Duration::from_secs(1), put_cancelled.notified())
            .await
            .expect("stalled upload should be cancelled when upload_timeout elapses");

        let sequencer_res = tokio::time::timeout(Duration::from_secs(1), sequencer_rx)
            .await
            .expect("sequencer oneshot sender should drop on upload timeout");
        assert!(sequencer_res.is_err());

        assert!(kill_switch.is_dead());
        let fault = kill_switch
            .fault()
            .expect("upload timeout should record a fault on kill_switch");
        assert!(
            fault
                .to_string()
                .contains("timed out uploading split `stalled-timeout-split`"),
            "unexpected fault: {fault}"
        );

        let _permit = tokio::time::timeout(
            Duration::from_secs(1),
            Arc::clone(&upload_semaphore).acquire_owned(),
        )
        .await
        .expect("semaphore permit should be released after upload timeout")?;

        let (exit_status, _) = uploader_a_handle.kill().await;
        assert!(matches!(exit_status, ActorExitStatus::Killed));

        Ok(())
    }

    #[tokio::test]
    async fn test_multi_split_batch_succeeds_when_each_split_within_timeout() -> anyhow::Result<()>
    {
        let upload_semaphore = Arc::new(Semaphore::new(1));
        let universe = Universe::new();
        let (publisher_mailbox, publisher_inbox) = universe.create_test_mailbox::<Publisher>();
        let put_started = Arc::new(tokio::sync::Notify::new());
        let put_cancelled = Arc::new(tokio::sync::Notify::new());
        let slow_storage = Arc::new(HangingPutStorage {
            uri: quickwit_common::uri::Uri::for_test("ram:///slow-batch"),
            put_started: Arc::clone(&put_started),
            put_cancelled: Arc::clone(&put_cancelled),
            put_delay: Some(Duration::from_millis(30)),
        });
        let mut metastore = MockMetastoreService::new();
        metastore
            .expect_stage_splits()
            .returning(|_| Ok(EmptyResponse {}));
        let kill_switch = quickwit_common::KillSwitch::default();
        let uploader = Uploader::new(
            UploaderType::IndexUploader,
            MetastoreServiceClient::from_mock(metastore),
            Arc::new(NopMergePolicy),
            None,
            IndexingSplitStore::create_without_local_store_for_test(slow_storage),
            SplitsUpdateMailbox::Publisher(publisher_mailbox),
            1,
            EventBroker::default(),
        )
        .with_upload_timeout(Duration::from_millis(80))
        .with_upload_semaphore(Arc::clone(&upload_semaphore));
        let (uploader_mailbox, _uploader_handle) = universe
            .spawn_builder()
            .set_kill_switch(kill_switch.clone())
            .spawn(uploader);
        // 4 splits * 30ms = 120ms total (> 80ms per-split timeout), each split < 80ms.
        uploader_mailbox
            .send_message(make_test_split_batch(&[
                "split-1", "split-2", "split-3", "split-4",
            ]))
            .await?;

        let published = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if !publisher_inbox.drain_for_test().is_empty() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        assert!(
            published.is_ok(),
            "batch making steady per-split progress should not time out"
        );
        assert!(!kill_switch.is_dead());
        universe.assert_quit().await;
        Ok(())
    }

    #[tokio::test]
    async fn test_kill_switch_cancels_waiting_acquire_semaphore() -> anyhow::Result<()> {
        let upload_semaphore = Arc::new(Semaphore::new(1));
        let held_permit = Arc::clone(&upload_semaphore).acquire_owned().await?;

        let universe = Universe::new();
        let (publisher_mailbox, _publisher_inbox) = universe.create_test_mailbox::<Publisher>();
        let mut mock_metastore = MockMetastoreService::new();
        mock_metastore.expect_stage_splits().never();
        let uploader = Uploader::new(
            UploaderType::MergeUploader,
            MetastoreServiceClient::from_mock(mock_metastore),
            Arc::new(NopMergePolicy),
            None,
            IndexingSplitStore::create_without_local_store_for_test(
                Arc::new(RamStorage::default()),
            ),
            SplitsUpdateMailbox::Publisher(publisher_mailbox),
            1,
            EventBroker::default(),
        )
        .with_upload_semaphore(Arc::clone(&upload_semaphore));
        let (uploader_mailbox, uploader_handle) = universe.spawn_builder().spawn(uploader);
        uploader_mailbox
            .send_message(make_test_split_batch(&["waiting-split"]))
            .await?;
        tokio::time::sleep(Duration::from_millis(20)).await;

        universe.kill();
        let (exit_status, _) = tokio::time::timeout(Duration::from_secs(1), uploader_handle.join())
            .await
            .expect("uploader waiting on semaphore should exit immediately when killed");
        assert!(matches!(exit_status, ActorExitStatus::Killed));
        std::mem::drop(held_permit);
        Ok(())
    }

    #[derive(Debug)]
    struct BlockingPutStorage {
        inner: Arc<RamStorage>,
        arm_block: std::sync::atomic::AtomicBool,
        put_started: Arc<tokio::sync::Notify>,
        release_rx: tokio::sync::watch::Receiver<bool>,
    }

    #[async_trait::async_trait]
    impl quickwit_storage::Storage for BlockingPutStorage {
        async fn check_connectivity(&self) -> anyhow::Result<()> {
            self.inner.check_connectivity().await
        }

        async fn put(
            &self,
            path: &std::path::Path,
            payload: Box<dyn quickwit_storage::PutPayload>,
        ) -> quickwit_storage::StorageResult<()> {
            if self.arm_block.load(std::sync::atomic::Ordering::Acquire) {
                self.put_started.notify_one();
                let mut rx = self.release_rx.clone();
                let _ = rx.wait_for(|&released| released).await;
            }
            self.inner.put(path, payload).await
        }

        async fn copy_to(
            &self,
            path: &std::path::Path,
            output: &mut dyn quickwit_storage::SendableAsync,
        ) -> quickwit_storage::StorageResult<()> {
            self.inner.copy_to(path, output).await
        }

        async fn get_slice(
            &self,
            path: &std::path::Path,
            range: std::ops::Range<usize>,
        ) -> quickwit_storage::StorageResult<quickwit_storage::OwnedBytes> {
            self.inner.get_slice(path, range).await
        }

        async fn get_slice_into(
            &self,
            path: &std::path::Path,
            range: std::ops::Range<usize>,
            buffer: &mut [u8],
        ) -> quickwit_storage::StorageResult<()> {
            self.inner.get_slice_into(path, range, buffer).await
        }

        async fn get_slice_stream(
            &self,
            path: &std::path::Path,
            range: std::ops::Range<usize>,
        ) -> quickwit_storage::StorageResult<Box<dyn tokio::io::AsyncRead + Send + Unpin>> {
            self.inner.get_slice_stream(path, range).await
        }

        async fn get_all(
            &self,
            path: &std::path::Path,
        ) -> quickwit_storage::StorageResult<quickwit_storage::OwnedBytes> {
            self.inner.get_all(path).await
        }

        async fn delete(&self, path: &std::path::Path) -> quickwit_storage::StorageResult<()> {
            self.inner.delete(path).await
        }

        async fn bulk_delete<'a>(
            &self,
            paths: &[&'a std::path::Path],
        ) -> Result<(), quickwit_storage::BulkDeleteError> {
            self.inner.bulk_delete(paths).await
        }

        async fn exists(&self, path: &std::path::Path) -> quickwit_storage::StorageResult<bool> {
            self.inner.exists(path).await
        }

        async fn file_num_bytes(
            &self,
            path: &std::path::Path,
        ) -> quickwit_storage::StorageResult<u64> {
            self.inner.file_num_bytes(path).await
        }

        fn list(&self, prefix: &std::path::Path) -> quickwit_storage::ListObjectsStream {
            self.inner.list(prefix)
        }

        fn uri(&self) -> &quickwit_common::uri::Uri {
            self.inner.uri()
        }
    }

    #[tokio::test]
    async fn test_kill_switch_does_not_cancel_in_flight_stage_splits() -> anyhow::Result<()> {
        use quickwit_metastore::{
            CreateIndexRequestExt, FileBackedMetastore, ListSplitsRequestExt,
            MetastoreServiceStreamSplitsExt, SplitState,
        };
        use quickwit_proto::metastore::{CreateIndexRequest, ListSplitsRequest};

        let put_started = Arc::new(tokio::sync::Notify::new());
        let (release_tx, release_rx) = tokio::sync::watch::channel(false);
        let blocking_storage = Arc::new(BlockingPutStorage {
            inner: Arc::new(RamStorage::default()),
            arm_block: std::sync::atomic::AtomicBool::new(false),
            put_started: Arc::clone(&put_started),
            release_rx,
        });
        let metastore = FileBackedMetastore::try_new(blocking_storage.clone(), None).await?;
        let index_config =
            quickwit_config::IndexConfig::for_test("test-index", "ram:///stage-guard-metastore");
        let index_uid = metastore
            .create_index(CreateIndexRequest::try_from_index_config(&index_config)?)
            .await?
            .index_uid()
            .clone();
        blocking_storage
            .arm_block
            .store(true, std::sync::atomic::Ordering::Release);

        let mut batch = make_test_split_batch(&["staged-split"]);
        batch.splits[0].split_attrs.index_uid = index_uid.clone();

        let universe = Universe::new();
        let (publisher_mailbox, _publisher_inbox) = universe.create_test_mailbox::<Publisher>();
        let put_split_started = Arc::new(tokio::sync::Notify::new());
        let put_split_cancelled = Arc::new(tokio::sync::Notify::new());
        let hanging_storage = Arc::new(HangingPutStorage {
            uri: quickwit_common::uri::Uri::for_test("ram:///stage-guard"),
            put_started: Arc::clone(&put_split_started),
            put_cancelled: put_split_cancelled,
            put_delay: None,
        });

        let uploader = Uploader::new(
            UploaderType::IndexUploader,
            MetastoreServiceClient::new(metastore.clone()),
            Arc::new(NopMergePolicy),
            None,
            IndexingSplitStore::create_without_local_store_for_test(hanging_storage),
            SplitsUpdateMailbox::Publisher(publisher_mailbox),
            1,
            EventBroker::default(),
        );
        let (uploader_mailbox, uploader_handle) = universe.spawn_builder().spawn(uploader);
        uploader_mailbox.send_message(batch).await?;

        tokio::time::timeout(Duration::from_secs(2), put_started.notified())
            .await
            .expect("stage_splits should start writing to metastore storage");

        // Killing the universe while `put_index` is in flight must let it finish cleanly.
        universe.kill();
        let (exit_status, _) = tokio::time::timeout(Duration::from_secs(2), uploader_handle.join())
            .await
            .expect("uploader should exit promptly when killed during stage_splits");
        assert!(matches!(exit_status, ActorExitStatus::Killed));

        let _ = release_tx.send(true);
        let splits = tokio::time::timeout(
            Duration::from_secs(2),
            metastore
                .list_splits(ListSplitsRequest::try_from_index_uid(index_uid)?)
                .await?
                .collect_splits(),
        )
        .await
        .expect("list_splits should complete once in-flight stage_splits releases the lock")?;
        assert_eq!(splits.len(), 1);
        assert_eq!(splits[0].split_id(), "staged-split");
        assert_eq!(splits[0].split_state, SplitState::Staged);

        let upload_started =
            tokio::time::timeout(Duration::from_millis(20), put_split_started.notified())
                .await
                .is_ok();
        assert!(
            !upload_started,
            "upload_split should not run when kill_switch fired during stage_splits"
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_publisher_uploader_reports_timeout_failure_after_mailbox_closes()
    -> anyhow::Result<()> {
        let universe = Universe::new();
        let (publisher_mailbox, publisher_inbox) = universe.create_test_mailbox::<Publisher>();
        let put_started = Arc::new(tokio::sync::Notify::new());
        let put_cancelled = Arc::new(tokio::sync::Notify::new());
        let hanging_storage = Arc::new(HangingPutStorage {
            uri: quickwit_common::uri::Uri::for_test("ram:///compaction-timeout"),
            put_started: Arc::clone(&put_started),
            put_cancelled: Arc::clone(&put_cancelled),
            put_delay: None,
        });

        let mut mock_metastore = MockMetastoreService::new();
        mock_metastore
            .expect_stage_splits()
            .times(1)
            .returning(|_| Ok(EmptyResponse {}));

        let uploader = Uploader::new(
            UploaderType::MergeUploader,
            MetastoreServiceClient::from_mock(mock_metastore),
            Arc::new(NopMergePolicy),
            None,
            IndexingSplitStore::create_without_local_store_for_test(hanging_storage),
            SplitsUpdateMailbox::Publisher(publisher_mailbox),
            1,
            EventBroker::default(),
        )
        .with_upload_timeout(Duration::from_millis(50));
        let (uploader_mailbox, uploader_handle) = universe.spawn_builder().spawn(uploader);
        uploader_mailbox
            .send_message(make_test_split_batch(&["timed-out-compaction-split"]))
            .await?;

        // Close the external uploader mailbox immediately (as MergePackager does on exit).
        std::mem::drop(uploader_mailbox);

        tokio::time::timeout(Duration::from_secs(2), put_started.notified())
            .await
            .expect("upload should start");
        tokio::time::timeout(Duration::from_secs(2), put_cancelled.notified())
            .await
            .expect("upload should time out and cancel");

        let (exit_status, _) = tokio::time::timeout(Duration::from_secs(2), uploader_handle.join())
            .await
            .expect("uploader should exit after upload timeout");
        assert!(
            matches!(exit_status, ActorExitStatus::Failure(_)),
            "expected Failure exit status on upload timeout after mailbox close, got \
             {exit_status:?}"
        );
        assert!(publisher_inbox.drain_for_test().is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn test_uploader_quit_exits_promptly_while_draining_stalled_upload() -> anyhow::Result<()>
    {
        let universe = Universe::new();
        let (publisher_mailbox, _publisher_inbox) = universe.create_test_mailbox::<Publisher>();
        let put_started = Arc::new(tokio::sync::Notify::new());
        let put_cancelled = Arc::new(tokio::sync::Notify::new());
        let hanging_storage = Arc::new(HangingPutStorage {
            uri: quickwit_common::uri::Uri::for_test("ram:///quit-while-draining"),
            put_started: Arc::clone(&put_started),
            put_cancelled,
            put_delay: None,
        });

        let mut mock_metastore = MockMetastoreService::new();
        mock_metastore
            .expect_stage_splits()
            .times(1)
            .returning(|_| Ok(EmptyResponse {}));

        let uploader = Uploader::new(
            UploaderType::MergeUploader,
            MetastoreServiceClient::from_mock(mock_metastore),
            Arc::new(NopMergePolicy),
            None,
            IndexingSplitStore::create_without_local_store_for_test(hanging_storage),
            SplitsUpdateMailbox::Publisher(publisher_mailbox),
            1,
            EventBroker::default(),
        )
        .with_upload_timeout(Duration::from_secs(600));
        let (uploader_mailbox, uploader_handle) = universe.spawn_builder().spawn(uploader);
        uploader_mailbox
            .send_message(make_test_split_batch(&["stalled-quit-split"]))
            .await?;

        // Close external mailbox so uploader enters `before_exit_success` drain.
        std::mem::drop(uploader_mailbox);
        tokio::time::timeout(Duration::from_secs(2), put_started.notified())
            .await
            .expect("upload should start");

        // `quit()` must interrupt draining immediately instead of waiting 600s.
        let (exit_status, _) = tokio::time::timeout(Duration::from_secs(2), uploader_handle.quit())
            .await
            .expect("uploader should exit promptly on Quit while draining");
        assert!(matches!(exit_status, ActorExitStatus::Quit));
        Ok(())
    }

    #[tokio::test]
    async fn test_uploader_stage_splits_timeout_faults_kill_switch_after_mailbox_closes()
    -> anyhow::Result<()> {
        let universe = Universe::new();
        let (publisher_mailbox, publisher_inbox) = universe.create_test_mailbox::<Publisher>();
        let mut mock_metastore = MockMetastoreService::new();
        mock_metastore
            .expect_stage_splits()
            .times(0..=1)
            .returning(|_| Ok(EmptyResponse {}));
        let metastore_client = MetastoreServiceClient::tower()
            .stack_stage_splits_layer(quickwit_common::tower::DelayLayer::new(
                Duration::from_secs(5),
            ))
            .build_from_mock(mock_metastore);

        let uploader = Uploader::new(
            UploaderType::MergeUploader,
            metastore_client,
            Arc::new(NopMergePolicy),
            None,
            IndexingSplitStore::create_without_local_store_for_test(
                Arc::new(RamStorage::default()),
            ),
            SplitsUpdateMailbox::Publisher(publisher_mailbox),
            1,
            EventBroker::default(),
        )
        .with_upload_timeout(Duration::from_millis(50));
        let (uploader_mailbox, uploader_handle) = universe.spawn_builder().spawn(uploader);
        uploader_mailbox
            .send_message(make_test_split_batch(&["stalled-stage-split"]))
            .await?;
        std::mem::drop(uploader_mailbox);

        let (exit_status, _) = tokio::time::timeout(Duration::from_secs(2), uploader_handle.join())
            .await
            .expect("uploader should fail promptly when stage_splits times out");
        assert!(
            matches!(exit_status, ActorExitStatus::Failure(_)),
            "expected Failure exit status on stage_splits timeout, got {exit_status:?}"
        );
        assert!(publisher_inbox.drain_for_test().is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn test_uploader_stage_splits_timeout_lets_in_flight_mutation_finish()
    -> anyhow::Result<()> {
        use quickwit_metastore::{
            CreateIndexRequestExt, FileBackedMetastore, ListSplitsRequestExt,
            MetastoreServiceStreamSplitsExt, SplitState,
        };
        use quickwit_proto::metastore::{CreateIndexRequest, ListSplitsRequest};

        let put_started = Arc::new(tokio::sync::Notify::new());
        let (release_tx, release_rx) = tokio::sync::watch::channel(false);
        let blocking_storage = Arc::new(BlockingPutStorage {
            inner: Arc::new(RamStorage::default()),
            arm_block: std::sync::atomic::AtomicBool::new(false),
            put_started: Arc::clone(&put_started),
            release_rx,
        });
        let metastore = FileBackedMetastore::try_new(blocking_storage.clone(), None).await?;
        let index_config =
            quickwit_config::IndexConfig::for_test("test-index", "ram:///detached-stage");
        let index_uid = metastore
            .create_index(CreateIndexRequest::try_from_index_config(&index_config)?)
            .await?
            .index_uid()
            .clone();
        blocking_storage
            .arm_block
            .store(true, std::sync::atomic::Ordering::Release);

        let mut batch = make_test_split_batch(&["detached-stage-split"]);
        batch.splits[0].split_attrs.index_uid = index_uid.clone();

        let universe = Universe::new();
        let (publisher_mailbox, _publisher_inbox) = universe.create_test_mailbox::<Publisher>();
        let uploader = Uploader::new(
            UploaderType::MergeUploader,
            MetastoreServiceClient::new(metastore.clone()),
            Arc::new(NopMergePolicy),
            None,
            IndexingSplitStore::create_without_local_store_for_test(
                Arc::new(RamStorage::default()),
            ),
            SplitsUpdateMailbox::Publisher(publisher_mailbox),
            1,
            EventBroker::default(),
        )
        .with_upload_timeout(Duration::from_millis(50));
        let (uploader_mailbox, uploader_handle) = universe.spawn_builder().spawn(uploader);
        uploader_mailbox.send_message(batch).await?;
        std::mem::drop(uploader_mailbox);

        tokio::time::timeout(Duration::from_secs(2), put_started.notified())
            .await
            .expect("stage_splits should start writing to metastore storage");

        let (exit_status, _) = tokio::time::timeout(Duration::from_secs(2), uploader_handle.join())
            .await
            .expect("uploader should time out and fail promptly");
        assert!(matches!(exit_status, ActorExitStatus::Failure(_)));

        // Unblock the detached `put_index` task and confirm it finished under its lock and
        // updated the cached index state cleanly.
        let _ = release_tx.send(true);
        let splits = tokio::time::timeout(
            Duration::from_secs(2),
            metastore
                .list_splits(ListSplitsRequest::try_from_index_uid(index_uid)?)
                .await?
                .collect_splits(),
        )
        .await
        .expect("list_splits should complete once in-flight stage_splits releases the lock")?;
        assert_eq!(splits.len(), 1);
        assert_eq!(splits[0].split_id(), "detached-stage-split");
        assert_eq!(splits[0].split_state, SplitState::Staged);
        Ok(())
    }

    #[tokio::test]
    async fn test_uploader_stage_splits_timeout_cancels_before_acquiring_index_lock()
    -> anyhow::Result<()> {
        use quickwit_metastore::{
            CreateIndexRequestExt, FileBackedMetastore, ListSplitsRequestExt,
            MetastoreServiceStreamSplitsExt, StageSplitsRequestExt,
        };
        use quickwit_proto::metastore::{
            CreateIndexRequest, ListSplitsRequest, StageSplitsRequest,
        };

        let put_started = Arc::new(tokio::sync::Notify::new());
        let (release_tx, release_rx) = tokio::sync::watch::channel(false);
        let blocking_storage = Arc::new(BlockingPutStorage {
            inner: Arc::new(RamStorage::default()),
            arm_block: std::sync::atomic::AtomicBool::new(false),
            put_started: Arc::clone(&put_started),
            release_rx,
        });
        let metastore = FileBackedMetastore::try_new(blocking_storage.clone(), None).await?;
        let index_config =
            quickwit_config::IndexConfig::for_test("test-index", "ram:///locked-stage");
        let index_uid = metastore
            .create_index(CreateIndexRequest::try_from_index_config(&index_config)?)
            .await?
            .index_uid()
            .clone();
        blocking_storage
            .arm_block
            .store(true, std::sync::atomic::Ordering::Release);

        // Hold the per-index metastore lock with an unrelated in-flight mutation.
        let holder_metastore = metastore.clone();
        let holder_request = StageSplitsRequest::try_from_splits_metadata(
            index_uid.clone(),
            vec![SplitMetadata {
                split_id: "holder-split".into(),
                index_uid: index_uid.clone(),
                ..Default::default()
            }],
        )?;
        let holder_task =
            tokio::spawn(async move { holder_metastore.stage_splits(holder_request).await });

        tokio::time::timeout(Duration::from_secs(2), put_started.notified())
            .await
            .expect("holder mutation should acquire the per-index lock");

        let mut batch = make_test_split_batch(&["expired-split"]);
        batch.splits[0].split_attrs.index_uid = index_uid.clone();

        let universe = Universe::new();
        let (publisher_mailbox, _publisher_inbox) = universe.create_test_mailbox::<Publisher>();
        let uploader = Uploader::new(
            UploaderType::MergeUploader,
            MetastoreServiceClient::new(metastore.clone()),
            Arc::new(NopMergePolicy),
            None,
            IndexingSplitStore::create_without_local_store_for_test(
                Arc::new(RamStorage::default()),
            ),
            SplitsUpdateMailbox::Publisher(publisher_mailbox),
            1,
            EventBroker::default(),
        )
        .with_upload_timeout(Duration::from_millis(50));
        let (uploader_mailbox, uploader_handle) = universe.spawn_builder().spawn(uploader);
        uploader_mailbox.send_message(batch).await?;
        std::mem::drop(uploader_mailbox);

        let (exit_status, _) = tokio::time::timeout(Duration::from_secs(2), uploader_handle.join())
            .await
            .expect("uploader should fail promptly while stage_splits waits for lock");
        assert!(matches!(exit_status, ActorExitStatus::Failure(_)));

        // Release the lock and verify the expired request never staged `expired-split`.
        let _ = release_tx.send(true);
        holder_task.await??;
        let splits = metastore
            .list_splits(ListSplitsRequest::try_from_index_uid(index_uid)?)
            .await?
            .collect_splits()
            .await?;
        assert_eq!(splits.len(), 1);
        assert_eq!(splits[0].split_id(), "holder-split");
        Ok(())
    }
}
