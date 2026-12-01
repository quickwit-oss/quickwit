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

//! Fault-injecting decorator around [`MetastoreService`] and [`MetastoreFactory`].

use std::sync::Arc;

use async_trait::async_trait;
use quickwit_common::uri::Uri;
use quickwit_config::{MetastoreBackend, MetastoreConfig};
use quickwit_metastore::{MetastoreFactory, MetastoreFactoryOptions, MetastoreResolverError};
use quickwit_proto::metastore::{
    AcquireShardsRequest, AcquireShardsResponse, AddSourceRequest, CreateIndexRequest,
    CreateIndexResponse, CreateIndexTemplateRequest, DeleteIndexRequest,
    DeleteIndexTemplatesRequest, DeleteQuery, DeleteShardsRequest, DeleteShardsResponse,
    DeleteSourceRequest, DeleteSplitsRequest, DeleteTask, EmptyResponse,
    FindIndexTemplateMatchesRequest, FindIndexTemplateMatchesResponse, GetClusterIdentityRequest,
    GetClusterIdentityResponse, GetIndexTemplateRequest, GetIndexTemplateResponse,
    IndexMetadataRequest, IndexMetadataResponse, IndexesMetadataRequest, IndexesMetadataResponse,
    LastDeleteOpstampRequest, LastDeleteOpstampResponse, ListDeleteTasksRequest,
    ListDeleteTasksResponse, ListIndexStatsRequest, ListIndexStatsResponse,
    ListIndexTemplatesRequest, ListIndexTemplatesResponse, ListIndexesMetadataRequest,
    ListIndexesMetadataResponse, ListShardsRequest, ListShardsResponse, ListSplitsRequest,
    ListSplitsResponse, ListStaleSplitsRequest, MarkSplitsForDeletionRequest, MetastoreError,
    MetastoreResult, MetastoreService, MetastoreServiceClient, MetastoreServiceStream,
    OpenShardsRequest, OpenShardsResponse, PruneShardsRequest, PublishSplitsRequest,
    ResetSourceCheckpointRequest, StageSplitsRequest, ToggleSourceRequest, UpdateIndexRequest,
    UpdateSourceRequest, UpdateSplitsDeleteOpstampRequest, UpdateSplitsDeleteOpstampResponse,
};

use crate::env::SimClock;
use crate::faults::{FaultController, FaultDecision};

/// Fault-injecting decorator around a [`MetastoreServiceClient`].
#[derive(Clone, Debug)]
pub struct FaultyMetastore {
    inner: MetastoreServiceClient,
    controller: FaultController,
    clock: Arc<dyn SimClock>,
}

impl FaultyMetastore {
    /// Wraps `inner` with fault injection driven by `controller` and `clock`.
    pub fn new(
        inner: MetastoreServiceClient,
        controller: FaultController,
        clock: Arc<dyn SimClock>,
    ) -> Self {
        Self {
            inner,
            controller,
            clock,
        }
    }

    /// Returns the unwrapped [`MetastoreServiceClient`] (for oracle ground-truth reads).
    pub fn inner(&self) -> &MetastoreServiceClient {
        &self.inner
    }

    /// Returns the [`FaultController`] governing this metastore wrapper.
    pub fn controller(&self) -> &FaultController {
        &self.controller
    }

    /// Returns the [`SimClock`] used for latency injection.
    pub fn clock(&self) -> &Arc<dyn SimClock> {
        &self.clock
    }

    async fn apply_fault(&self, operation: &'static str) -> MetastoreResult<()> {
        match self.controller.decide() {
            FaultDecision::Proceed { latency } => {
                if !latency.is_zero() {
                    self.clock.sleep(latency).await;
                }
                Ok(())
            }
            FaultDecision::InjectTransientError { latency } => {
                if !latency.is_zero() {
                    self.clock.sleep(latency).await;
                }
                Err(MetastoreError::Unavailable(format!(
                    "simulated metastore outage on `{operation}`"
                )))
            }
            FaultDecision::InjectTimeout { latency } => {
                if !latency.is_zero() {
                    self.clock.sleep(latency).await;
                }
                Err(MetastoreError::Timeout(format!(
                    "simulated metastore timeout on `{operation}`"
                )))
            }
        }
    }
}

#[async_trait]
impl MetastoreService for FaultyMetastore {
    fn endpoints(&self) -> Vec<Uri> {
        self.inner.endpoints()
    }

    async fn check_connectivity(&self) -> anyhow::Result<()> {
        self.apply_fault("check_connectivity").await?;
        self.inner.check_connectivity().await
    }

    async fn create_index(
        &self,
        request: CreateIndexRequest,
    ) -> MetastoreResult<CreateIndexResponse> {
        self.apply_fault("create_index").await?;
        self.inner.create_index(request).await
    }

    async fn update_index(
        &self,
        request: UpdateIndexRequest,
    ) -> MetastoreResult<IndexMetadataResponse> {
        self.apply_fault("update_index").await?;
        self.inner.update_index(request).await
    }

    async fn delete_index(&self, request: DeleteIndexRequest) -> MetastoreResult<EmptyResponse> {
        self.apply_fault("delete_index").await?;
        self.inner.delete_index(request).await
    }

    async fn add_source(&self, request: AddSourceRequest) -> MetastoreResult<EmptyResponse> {
        self.apply_fault("add_source").await?;
        self.inner.add_source(request).await
    }

    async fn update_source(&self, request: UpdateSourceRequest) -> MetastoreResult<EmptyResponse> {
        self.apply_fault("update_source").await?;
        self.inner.update_source(request).await
    }

    async fn toggle_source(&self, request: ToggleSourceRequest) -> MetastoreResult<EmptyResponse> {
        self.apply_fault("toggle_source").await?;
        self.inner.toggle_source(request).await
    }

    async fn delete_source(&self, request: DeleteSourceRequest) -> MetastoreResult<EmptyResponse> {
        self.apply_fault("delete_source").await?;
        self.inner.delete_source(request).await
    }

    async fn prune_shards(&self, request: PruneShardsRequest) -> MetastoreResult<EmptyResponse> {
        self.apply_fault("prune_shards").await?;
        self.inner.prune_shards(request).await
    }

    async fn index_metadata(
        &self,
        request: IndexMetadataRequest,
    ) -> MetastoreResult<IndexMetadataResponse> {
        self.apply_fault("index_metadata").await?;
        self.inner.index_metadata(request).await
    }

    async fn indexes_metadata(
        &self,
        request: IndexesMetadataRequest,
    ) -> MetastoreResult<IndexesMetadataResponse> {
        self.apply_fault("indexes_metadata").await?;
        self.inner.indexes_metadata(request).await
    }

    async fn list_indexes_metadata(
        &self,
        request: ListIndexesMetadataRequest,
    ) -> MetastoreResult<ListIndexesMetadataResponse> {
        self.apply_fault("list_indexes_metadata").await?;
        self.inner.list_indexes_metadata(request).await
    }

    async fn stage_splits(&self, request: StageSplitsRequest) -> MetastoreResult<EmptyResponse> {
        self.apply_fault("stage_splits").await?;
        self.inner.stage_splits(request).await
    }

    async fn publish_splits(
        &self,
        request: PublishSplitsRequest,
    ) -> MetastoreResult<EmptyResponse> {
        self.apply_fault("publish_splits").await?;
        self.inner.publish_splits(request).await
    }

    async fn list_splits(
        &self,
        request: ListSplitsRequest,
    ) -> MetastoreResult<MetastoreServiceStream<ListSplitsResponse>> {
        self.apply_fault("list_splits").await?;
        self.inner.list_splits(request).await
    }

    async fn list_index_stats(
        &self,
        request: ListIndexStatsRequest,
    ) -> MetastoreResult<ListIndexStatsResponse> {
        self.apply_fault("list_index_stats").await?;
        self.inner.list_index_stats(request).await
    }

    async fn list_stale_splits(
        &self,
        request: ListStaleSplitsRequest,
    ) -> MetastoreResult<ListSplitsResponse> {
        self.apply_fault("list_stale_splits").await?;
        self.inner.list_stale_splits(request).await
    }

    async fn mark_splits_for_deletion(
        &self,
        request: MarkSplitsForDeletionRequest,
    ) -> MetastoreResult<EmptyResponse> {
        self.apply_fault("mark_splits_for_deletion").await?;
        self.inner.mark_splits_for_deletion(request).await
    }

    async fn delete_splits(&self, request: DeleteSplitsRequest) -> MetastoreResult<EmptyResponse> {
        self.apply_fault("delete_splits").await?;
        self.inner.delete_splits(request).await
    }

    async fn reset_source_checkpoint(
        &self,
        request: ResetSourceCheckpointRequest,
    ) -> MetastoreResult<EmptyResponse> {
        self.apply_fault("reset_source_checkpoint").await?;
        self.inner.reset_source_checkpoint(request).await
    }

    async fn create_delete_task(&self, request: DeleteQuery) -> MetastoreResult<DeleteTask> {
        self.apply_fault("create_delete_task").await?;
        self.inner.create_delete_task(request).await
    }

    async fn last_delete_opstamp(
        &self,
        request: LastDeleteOpstampRequest,
    ) -> MetastoreResult<LastDeleteOpstampResponse> {
        self.apply_fault("last_delete_opstamp").await?;
        self.inner.last_delete_opstamp(request).await
    }

    async fn update_splits_delete_opstamp(
        &self,
        request: UpdateSplitsDeleteOpstampRequest,
    ) -> MetastoreResult<UpdateSplitsDeleteOpstampResponse> {
        self.apply_fault("update_splits_delete_opstamp").await?;
        self.inner.update_splits_delete_opstamp(request).await
    }

    async fn list_delete_tasks(
        &self,
        request: ListDeleteTasksRequest,
    ) -> MetastoreResult<ListDeleteTasksResponse> {
        self.apply_fault("list_delete_tasks").await?;
        self.inner.list_delete_tasks(request).await
    }

    async fn open_shards(&self, request: OpenShardsRequest) -> MetastoreResult<OpenShardsResponse> {
        self.apply_fault("open_shards").await?;
        self.inner.open_shards(request).await
    }

    async fn acquire_shards(
        &self,
        request: AcquireShardsRequest,
    ) -> MetastoreResult<AcquireShardsResponse> {
        self.apply_fault("acquire_shards").await?;
        self.inner.acquire_shards(request).await
    }

    async fn list_shards(&self, request: ListShardsRequest) -> MetastoreResult<ListShardsResponse> {
        self.apply_fault("list_shards").await?;
        self.inner.list_shards(request).await
    }

    async fn delete_shards(
        &self,
        request: DeleteShardsRequest,
    ) -> MetastoreResult<DeleteShardsResponse> {
        self.apply_fault("delete_shards").await?;
        self.inner.delete_shards(request).await
    }

    async fn create_index_template(
        &self,
        request: CreateIndexTemplateRequest,
    ) -> MetastoreResult<EmptyResponse> {
        self.apply_fault("create_index_template").await?;
        self.inner.create_index_template(request).await
    }

    async fn get_index_template(
        &self,
        request: GetIndexTemplateRequest,
    ) -> MetastoreResult<GetIndexTemplateResponse> {
        self.apply_fault("get_index_template").await?;
        self.inner.get_index_template(request).await
    }

    async fn find_index_template_matches(
        &self,
        request: FindIndexTemplateMatchesRequest,
    ) -> MetastoreResult<FindIndexTemplateMatchesResponse> {
        self.apply_fault("find_index_template_matches").await?;
        self.inner.find_index_template_matches(request).await
    }

    async fn list_index_templates(
        &self,
        request: ListIndexTemplatesRequest,
    ) -> MetastoreResult<ListIndexTemplatesResponse> {
        self.apply_fault("list_index_templates").await?;
        self.inner.list_index_templates(request).await
    }

    async fn delete_index_templates(
        &self,
        request: DeleteIndexTemplatesRequest,
    ) -> MetastoreResult<EmptyResponse> {
        self.apply_fault("delete_index_templates").await?;
        self.inner.delete_index_templates(request).await
    }

    async fn get_cluster_identity(
        &self,
        request: GetClusterIdentityRequest,
    ) -> MetastoreResult<GetClusterIdentityResponse> {
        self.apply_fault("get_cluster_identity").await?;
        self.inner.get_cluster_identity(request).await
    }
}

/// [`MetastoreFactory`] adapter that registers [`FaultyMetastore`] into
/// `MetastoreResolver::builder()`.
pub struct FaultyMetastoreFactory {
    inner: Box<dyn MetastoreFactory>,
    controller: FaultController,
    clock: Arc<dyn SimClock>,
}

impl FaultyMetastoreFactory {
    /// Wraps an existing [`MetastoreFactory`] (for example `FileBackedMetastoreFactory`).
    pub fn new(
        inner: Box<dyn MetastoreFactory>,
        controller: FaultController,
        clock: Arc<dyn SimClock>,
    ) -> Self {
        Self {
            inner,
            controller,
            clock,
        }
    }
}

#[async_trait]
impl MetastoreFactory for FaultyMetastoreFactory {
    fn backend(&self) -> MetastoreBackend {
        self.inner.backend()
    }

    async fn resolve(
        &self,
        metastore_config: &MetastoreConfig,
        uri: &Uri,
        options: MetastoreFactoryOptions,
    ) -> Result<MetastoreServiceClient, MetastoreResolverError> {
        let client = self.inner.resolve(metastore_config, uri, options).await?;
        let wrapped =
            FaultyMetastore::new(client, self.controller.clone(), Arc::clone(&self.clock));
        Ok(MetastoreServiceClient::new(wrapped))
    }
}
