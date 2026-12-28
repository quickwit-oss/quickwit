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

use std::str::FromStr;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use quickwit_common::uri::Uri;
use quickwit_config::{SearcherConfig, StorageCacheConfig};
use quickwit_doc_mapper::DocMapper;
use quickwit_proto::metastore::MetastoreServiceClient;
use quickwit_proto::search::{
    FetchDocsRequest, FetchDocsResponse, GetKvRequest, Hit, LeafListFieldsRequest,
    LeafListTermsRequest, LeafListTermsResponse, LeafSearchRequest, LeafSearchResponse,
    ListFieldsRequest, ListFieldsResponse, ListTermsRequest, ListTermsResponse, PutKvRequest,
    ReportSplitsRequest, ReportSplitsResponse, RootResourceStats, ScrollRequest,
    SearchPlanResponse, SearchRequest, SearchResponse, SnippetRequest,
};
use quickwit_storage::{
    SearchSplitCache, SplitStorageReader, Storage, StorageResolver, StreamDebouncer,
    attach_storage_cache_access_trace, open_storage_cache,
};
use tantivy::aggregation::AggregationLimitsGuard;

use crate::invoker::LambdaLeafSearchInvoker;
use crate::leaf::multi_index_leaf_search;
use crate::leaf_cache::{LeafSearchCache, PredicateCacheImpl};
use crate::list_fields::{ListFieldsCache, leaf_list_fields, root_list_fields};
use crate::list_terms::{leaf_list_terms, root_list_terms};
use crate::metrics_trackers::LeafSearchMetricsFuture;
use crate::root::fetch_docs_phase;
use crate::scroll_context::{MiniKV, ScrollContext, ScrollKeyAndStartOffset};
use crate::search_permit_provider::SearchPermitProvider;
use crate::{ClusterClient, SearchError, fetch_docs, root_search, search_plan};

#[derive(Clone)]
/// The search service implementation.
pub struct SearchServiceImpl {
    metastore: MetastoreServiceClient,
    storage_resolver: StorageResolver,
    cluster_client: ClusterClient,
    searcher_context: Arc<SearcherContext>,
    local_kv_store: MiniKV,
}

/// Trait representing a search service.
///
/// It mirrors the gRPC service `SearchService`, but with a more concrete
/// error type that can be converted into an API Error.
/// The REST API relies directly on the `SearchService`.
/// Also, it is mockable.
#[mockall::automock]
#[async_trait]
pub trait SearchService: 'static + Send + Sync {
    /// Root search API.
    /// This RPC identifies the set of splits on which the query should run on,
    /// and dispatches the multiple calls to `LeafSearch`.
    ///
    /// It is also in charge of merging back the responses.
    async fn root_search(&self, request: SearchRequest) -> crate::Result<SearchResponse>;

    /// Performs a leaf search on a given set of splits.
    ///
    /// It is like a regular search except that:
    /// - the node should perform the search locally instead of dispatching
    /// it to other nodes.
    /// - it should be applied on the given subset of splits
    /// - hit content is not fetched, and we instead return a so-called `PartialHit`.
    async fn leaf_search(&self, request: LeafSearchRequest) -> crate::Result<LeafSearchResponse>;

    /// Fetches the documents contents from the document store.
    /// This methods takes `PartialHit`s and returns `Hit`s.
    async fn fetch_docs(&self, request: FetchDocsRequest) -> crate::Result<FetchDocsResponse>;

    /// Root search API.
    /// This RPC identifies the set of splits on which the query should run on,
    /// and dispatches the multiple calls to `LeafSearch`.
    ///
    /// It is also in charge of merging back the responses.
    async fn root_list_terms(&self, request: ListTermsRequest) -> crate::Result<ListTermsResponse>;

    /// Performs a leaf search on a given set of splits.
    ///
    /// It is like a regular search except that:
    /// - the node should perform the search locally instead of dispatching
    /// it to other nodes.
    /// - it should be applied on the given subset of splits
    /// - hit content is not fetched, and we instead return a so-called `PartialHit`.
    async fn leaf_list_terms(
        &self,
        request: LeafListTermsRequest,
    ) -> crate::Result<LeafListTermsResponse>;

    /// Performs a scroll request.
    async fn scroll(&self, scroll_request: ScrollRequest) -> crate::Result<SearchResponse>;

    /// Stores a Key value in the local cache.
    /// This operation is not distributed. The distribution logic lives in
    /// the `ClusterClient`.
    async fn put_kv(&self, put_kv: PutKvRequest);

    /// Gets the payload associated to a key in the local cache.
    /// See also `put_kv(..)`.
    async fn get_kv(&self, get_kv: GetKvRequest) -> Option<Vec<u8>>;

    /// Indexers call report_splits to inform searchers node about the presence of a split, which
    /// would then be considered as a candidate for the searcher split cache.
    async fn report_splits(&self, report_splits: ReportSplitsRequest) -> ReportSplitsResponse;

    /// Return the list of fields for a given or multiple indices.
    async fn root_list_fields(
        &self,
        list_fields: ListFieldsRequest,
    ) -> crate::Result<ListFieldsResponse>;

    /// Return the list of fields for one index.
    async fn leaf_list_fields(
        &self,
        list_fields: LeafListFieldsRequest,
    ) -> crate::Result<ListFieldsResponse>;

    /// Describe how a search would be processed.
    async fn search_plan(&self, request: SearchRequest) -> crate::Result<SearchPlanResponse>;

    /// Returns the current load of this searcher node, expressed as the sum of job costs
    /// across all queued and active tasks in the SearchPermitProvider.
    async fn get_load(&self) -> usize;
}

impl SearchServiceImpl {
    /// Creates a new search service.
    pub fn new(
        metastore: MetastoreServiceClient,
        storage_resolver: StorageResolver,
        cluster_client: ClusterClient,
        searcher_context: Arc<SearcherContext>,
    ) -> Self {
        SearchServiceImpl {
            metastore,
            storage_resolver,
            cluster_client,
            searcher_context,
            local_kv_store: MiniKV::default(),
        }
    }
}

/// Deserializes a JSON-encoded doc mapper string into an `Arc<DocMapper>`.
pub(crate) fn deserialize_doc_mapper(doc_mapper_str: &str) -> crate::Result<Arc<DocMapper>> {
    let doc_mapper = serde_json::from_str::<Arc<DocMapper>>(doc_mapper_str).map_err(|err| {
        SearchError::Internal(format!("failed to deserialize doc mapper: `{err}`"))
    })?;
    Ok(doc_mapper)
}

#[async_trait]
impl SearchService for SearchServiceImpl {
    async fn root_search(&self, search_request: SearchRequest) -> crate::Result<SearchResponse> {
        let search_result = root_search(
            &self.searcher_context,
            search_request,
            &self.metastore,
            &self.cluster_client,
        )
        .await?;
        Ok(search_result)
    }

    async fn leaf_search(
        &self,
        leaf_search_request: LeafSearchRequest,
    ) -> crate::Result<LeafSearchResponse> {
        // Check leaf_search_request existence before tracing with `instrument` call.
        if leaf_search_request.search_request.is_none() {
            return Err(SearchError::Internal("no search request".to_string()));
        }
        let num_splits = leaf_search_request
            .leaf_requests
            .iter()
            .map(|req| req.split_offsets.len())
            .sum::<usize>();

        let tracked_future = LeafSearchMetricsFuture {
            tracked: multi_index_leaf_search(
                self.searcher_context.clone(),
                leaf_search_request,
                self.storage_resolver.clone(),
            ),
            start: Instant::now(),
            targeted_splits: num_splits,
            status: None,
        };
        let timeout = self.searcher_context.searcher_config.leaf_request_timeout();
        tokio::time::timeout(timeout, tracked_future).await?
    }

    async fn fetch_docs(
        &self,
        fetch_docs_request: FetchDocsRequest,
    ) -> crate::Result<FetchDocsResponse> {
        let index_uri = Uri::from_str(&fetch_docs_request.index_uri)?;
        let storage = self.storage_resolver.resolve(&index_uri).await?;
        let snippet_request_opt: Option<&SnippetRequest> =
            fetch_docs_request.snippet_request.as_ref();
        let doc_mapper = deserialize_doc_mapper(&fetch_docs_request.doc_mapper)?;
        let fetch_docs_response = fetch_docs(
            self.searcher_context.clone(),
            fetch_docs_request.partial_hits,
            storage,
            &fetch_docs_request.split_offsets,
            doc_mapper,
            snippet_request_opt,
        )
        .await?;

        Ok(fetch_docs_response)
    }

    async fn root_list_terms(
        &self,
        list_terms_request: ListTermsRequest,
    ) -> crate::Result<ListTermsResponse> {
        let search_result =
            root_list_terms(&list_terms_request, &self.metastore, &self.cluster_client).await?;

        Ok(search_result)
    }

    async fn leaf_list_terms(
        &self,
        leaf_search_request: LeafListTermsRequest,
    ) -> crate::Result<LeafListTermsResponse> {
        let search_request = leaf_search_request
            .list_terms_request
            .ok_or_else(|| SearchError::Internal("no search request".to_string()))?;
        let index_uri = Uri::from_str(&leaf_search_request.index_uri)?;
        let storage = self.storage_resolver.resolve(&index_uri).await?;
        let split_ids = leaf_search_request.split_offsets;

        let leaf_search_response = leaf_list_terms(
            self.searcher_context.clone(),
            &search_request,
            storage,
            &split_ids[..],
        )
        .await?;

        Ok(leaf_search_response)
    }

    async fn scroll(&self, scroll_request: ScrollRequest) -> crate::Result<SearchResponse> {
        scroll(scroll_request, &self.cluster_client, &self.searcher_context).await
    }

    async fn put_kv(&self, put_request: PutKvRequest) {
        let ttl = Duration::from_secs(put_request.ttl_secs as u64);
        self.local_kv_store
            .put(put_request.key, put_request.payload, ttl)
            .await;
    }

    async fn get_kv(&self, get_request: GetKvRequest) -> Option<Vec<u8>> {
        let payload: Vec<u8> = self.local_kv_store.get(&get_request.key).await?;
        Some(payload)
    }

    async fn report_splits(&self, report_splits: ReportSplitsRequest) -> ReportSplitsResponse {
        if let Some(split_cache) = self.searcher_context.split_cache_opt.as_ref() {
            split_cache.report_splits(report_splits.report_splits);
        }
        ReportSplitsResponse {}
    }

    async fn root_list_fields(
        &self,
        list_fields_req: ListFieldsRequest,
    ) -> crate::Result<ListFieldsResponse> {
        root_list_fields(list_fields_req, &self.cluster_client, &self.metastore).await
    }

    async fn leaf_list_fields(
        &self,
        list_fields_req: LeafListFieldsRequest,
    ) -> crate::Result<ListFieldsResponse> {
        let index_uri = Uri::from_str(&list_fields_req.index_uri)?;
        let storage = self.storage_resolver.resolve(&index_uri).await?;
        let index_id = list_fields_req.index_id;
        let split_ids = list_fields_req.split_offsets;
        leaf_list_fields(
            index_id,
            &list_fields_req.field_patterns,
            split_ids,
            list_fields_req.limit,
            self.searcher_context.clone(),
            storage,
        )
        .await
    }

    async fn search_plan(
        &self,
        search_request: SearchRequest,
    ) -> crate::Result<SearchPlanResponse> {
        let search_plan = search_plan(search_request, &self.metastore).await?;
        Ok(search_plan)
    }

    async fn get_load(&self) -> usize {
        self.searcher_context.search_permit_provider.get_load()
    }
}

pub(crate) async fn scroll(
    scroll_request: ScrollRequest,
    cluster_client: &ClusterClient,
    searcher_context: &SearcherContext,
) -> crate::Result<SearchResponse> {
    let start = Instant::now();
    let current_scroll = ScrollKeyAndStartOffset::from_str(&scroll_request.scroll_id)
        .map_err(|msg| SearchError::InvalidArgument(msg.to_string()))?;
    let start_doc = current_scroll.start_offset;
    let scroll_key: [u8; 16] = current_scroll.scroll_key();
    let payload = cluster_client.get_kv(&scroll_key[..]).await;
    let payload =
        payload.ok_or_else(|| SearchError::Internal("scroll key not found".to_string()))?;

    let mut scroll_context = ScrollContext::load(&payload)
        .map_err(|_| SearchError::Internal("corrupted Scroll context".to_string()))?;

    let end_doc: u64 = start_doc + scroll_context.max_hits_per_page;

    let mut partial_hits = Vec::new();
    let mut scroll_context_modified = false;
    let mut resource_stats: Option<RootResourceStats> = None;

    let cached_results = scroll_context.get_cached_partial_hits(start_doc..end_doc);
    partial_hits.extend_from_slice(cached_results);
    if (partial_hits.len() as u64) < current_scroll.max_hits_per_page as u64 {
        let search_after = partial_hits
            .last()
            .cloned()
            .unwrap_or_else(|| current_scroll.search_after.clone());
        let cursor = start_doc + partial_hits.len() as u64;
        resource_stats = scroll_context
            .load_batch_starting_at(cursor, search_after, cluster_client, searcher_context)
            .await?;
        partial_hits.extend_from_slice(scroll_context.get_cached_partial_hits(cursor..end_doc));
        scroll_context_modified = true;
    }

    // Fetch the actual documents.
    let hits: Vec<Hit> = fetch_docs_phase(
        &scroll_context.indexes_metas_for_leaf_search,
        &partial_hits[..],
        &scroll_context.split_metadatas[..],
        &scroll_context.search_request,
        cluster_client,
    )
    .await?;

    let next_scroll_id = current_scroll.next_page(
        hits.len() as u64,
        partial_hits.last().cloned().unwrap_or_default(),
    );

    if let Some(scroll_ttl_secs) = scroll_request.scroll_ttl_secs
        && scroll_context_modified
    {
        scroll_context.clear_cache_if_unneeded();
        let payload = scroll_context.serialize();
        let scroll_ttl = Duration::from_secs(scroll_ttl_secs as u64);
        cluster_client
            .put_kv(&scroll_key, &payload, scroll_ttl)
            .await;
    }

    Ok(SearchResponse {
        hits,
        num_hits: scroll_context.total_num_hits,
        elapsed_time_micros: start.elapsed().as_micros() as u64,
        scroll_id: Some(next_scroll_id.to_string()),
        errors: Vec::new(),
        aggregation_postcard: None,
        failed_splits: scroll_context.failed_splits,
        num_successful_splits: scroll_context.num_successful_splits,
        // Populated only when this scroll page triggered an inner
        // `search_partial_hits_phase`. Pure cache hits (served entirely from
        // the scroll context) carry `None` because no leaf search ran.
        resource_stats,
    })
}
/// [`SearcherContext`] provides a common set of variables
/// shared by a searcher instance (which instantiates a
/// [`SearchServiceImpl`]).
pub struct SearcherContext {
    /// Searcher config.
    pub searcher_config: SearcherConfig,
    /// Counting semaphore to limit concurrent leaf search split requests.
    pub search_permit_provider: SearchPermitProvider,
    /// Per-split and per-query cache.
    pub leaf_search_cache: LeafSearchCache,
    /// Per-split and per-predicate cache.
    pub predicate_cache: Arc<PredicateCacheImpl>,
    /// Search split cache. `None` if no split cache is configured.
    pub split_cache_opt: Option<Arc<SearchSplitCache>>,
    /// Cache for split byte ranges, with optional disk storage. Zero capacity disables caching
    /// while preserving concurrent-miss deduplication.
    pub storage_cache: feuer::Cache,
    /// Node-global debouncer deduplicating concurrent stream reads across splits.
    pub stream_debouncer: Arc<StreamDebouncer>,
    /// List fields cache. Caches the raw fields-metadata blob for a given split.
    pub list_fields_cache: ListFieldsCache,
    /// The aggregation limits are passed to limit the memory usage.
    /// This object is shared across all request.
    pub aggregation_limit: AggregationLimitsGuard,
    /// Optional Lambda invoker for offloading leaf search to serverless functions.
    pub lambda_invoker: Option<Arc<dyn LambdaLeafSearchInvoker>>,
    /// Maximum number of storage read requests (GET requests) a single split search can emit.
    /// Past this limit, the split search fails with `SearchError::TooManyStorageRequests`.
    ///
    /// Reads served by a cache do not count. See [`split_search_max_num_storage_requests`].
    pub split_search_max_num_storage_requests: u64,
}

/// Default of [`SearcherContext::split_search_max_num_storage_requests`].
///
/// A regular split search emits from a few to a few dozen read requests. On a cold split, queries
/// with many phrase clauses can emit a few hundred, so this limit is only reached by pathological
/// queries.
const DEFAULT_SPLIT_SEARCH_MAX_NUM_STORAGE_REQUESTS: u64 = 2000;

/// Reads the per-split limit of storage read requests from the
/// `QW_SPLIT_SEARCH_MAX_NUM_STORAGE_REQUESTS` environment variable.
///
/// The environment variable is only read and parsed once. Later changes to it are ignored.
fn split_search_max_num_storage_requests() -> u64 {
    static SPLIT_SEARCH_MAX_NUM_STORAGE_REQUESTS: OnceLock<u64> = OnceLock::new();
    *SPLIT_SEARCH_MAX_NUM_STORAGE_REQUESTS.get_or_init(|| {
        quickwit_common::get_from_env(
            "QW_SPLIT_SEARCH_MAX_NUM_STORAGE_REQUESTS",
            DEFAULT_SPLIT_SEARCH_MAX_NUM_STORAGE_REQUESTS,
            false,
        )
    })
}

impl std::fmt::Debug for SearcherContext {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.debug_struct("SearcherContext")
            .field("searcher_config", &self.searcher_config)
            .finish()
    }
}

impl SearcherContext {
    /// Create a default SearcherContext
    #[cfg(test)]
    pub fn for_test() -> SearcherContext {
        let searcher_config = SearcherConfig::default();
        SearcherContext::new_without_invoker(searcher_config, None)
    }

    /// Creates a new searcher context without a lambda invoker.
    pub fn new_without_invoker(
        searcher_config: SearcherConfig,
        split_cache_opt: Option<Arc<SearchSplitCache>>,
    ) -> Self {
        Self::new(
            searcher_config,
            split_cache_opt,
            None::<Box<dyn LambdaLeafSearchInvoker>>,
        )
    }

    /// Creates a new searcher context, given a searcher config, and an optional `SplitCache`.
    pub fn new(
        searcher_config: SearcherConfig,
        split_cache_opt: Option<Arc<SearchSplitCache>>,
        lambda_invoker: Option<impl LambdaLeafSearchInvoker + 'static>,
    ) -> Self {
        let leaf_search_split_semaphore = SearchPermitProvider::with_split_max_allocation(
            searcher_config.max_num_concurrent_split_searches,
            searcher_config.warmup_memory_budget,
            searcher_config.effective_warmup_single_split_max_allocation(),
        );
        let storage_cache_config = searcher_config
            .resolved_storage_cache()
            .expect("invalid storage_cache config")
            .filter(|config| config.disk_capacity.as_u64() == 0)
            .unwrap_or_else(disabled_storage_cache_config);
        // Standalone and Lambda searchers do not run storage-cache initialization.
        let storage_cache = open_storage_cache(
            &storage_cache_config,
            &quickwit_storage::FeuerIoQueues::default(),
        )
        .expect("failed to initialize memory-only storage_cache");
        let leaf_search_cache = LeafSearchCache::new(&searcher_config.partial_request_cache);
        let predicate_cache = PredicateCacheImpl::new(&searcher_config.predicate_cache);
        let list_fields_cache = ListFieldsCache::new(&searcher_config.partial_request_cache);
        let aggregation_limit = AggregationLimitsGuard::new(
            Some(searcher_config.aggregation_memory_limit.as_u64()),
            Some(searcher_config.aggregation_bucket_limit),
        );

        let lambda_invoker =
            lambda_invoker.map(|invoker| Arc::new(invoker) as Arc<dyn LambdaLeafSearchInvoker>);

        Self {
            searcher_config,
            predicate_cache: predicate_cache.into(),
            search_permit_provider: leaf_search_split_semaphore,
            leaf_search_cache,
            list_fields_cache,
            split_cache_opt,
            storage_cache,
            stream_debouncer: Arc::new(StreamDebouncer::default()),
            aggregation_limit,
            lambda_invoker,
            split_search_max_num_storage_requests: split_search_max_num_storage_requests(),
        }
    }

    /// Constructs a [`SplitStorageReader`] wired with this searcher's storage cache, optional
    /// whole-split cache, global stream debouncer, and timeout policy.
    ///
    /// Callers that enforce a per-split read request cap (such as `leaf_search_single_split`)
    /// attach [`SplitStorageReader::with_max_num_read_requests`] explicitly.
    pub fn split_storage_reader(&self, backend: Arc<dyn Storage>) -> SplitStorageReader {
        let mut reader = SplitStorageReader::new(
            backend,
            self.storage_cache.clone(),
            self.stream_debouncer.clone(),
        );
        if let Some(split_cache) = &self.split_cache_opt {
            reader = reader.with_split_cache(split_cache.clone());
        }
        if let Some(timeout_policy) = &self.searcher_config.storage_timeout_policy {
            reader = reader.with_timeout_policy(timeout_policy.clone());
        }
        reader
    }

    /// Open separate storage, partial-response, and predicate caches with shared disk I/O
    /// queues. Must complete before publishing this context to search tasks. Disk initialization
    /// failures fall back to memory only. Configuration and access-trace errors remain fatal.
    pub async fn initialize_storage_caches(
        &mut self,
        resolver: &StorageResolver,
    ) -> anyhow::Result<()> {
        let config = &self.searcher_config;
        let directory = config.storage_cache_directory.as_deref();
        let storage_cache_config = config
            .resolved_storage_cache()?
            .unwrap_or_else(disabled_storage_cache_config);
        let partial_request_cache_config = config.partial_request_cache.storage_cache(directory)?;
        let predicate_cache_config = config.predicate_cache.storage_cache(directory)?;
        // Keep synchronous disk initialization off the async executor.
        let ((storage_cache, storage_cache_config), partial_request_cache, predicate_cache) =
            tokio::task::spawn_blocking(move || {
                let queues = quickwit_storage::FeuerIoQueues::default();
                let storage_cache = (
                    open_storage_cache(&storage_cache_config, &queues)?,
                    storage_cache_config,
                );
                let partial_request_cache = match partial_request_cache_config {
                    Some(config) => Some(quickwit_storage::FeuerCache::open(
                        &config,
                        &queues,
                        "partial_response_cache",
                        "partial_request",
                        None,
                        1,
                        2 * 1024,
                    )?),
                    None => None,
                };
                let predicate_cache = match predicate_cache_config {
                    Some(config) => Some(PredicateCacheImpl::open(&config, &queues)?),
                    None => None,
                };
                anyhow::Ok((storage_cache, partial_request_cache, predicate_cache))
            })
            .await??;
        self.storage_cache =
            attach_storage_cache_access_trace(storage_cache, &storage_cache_config, resolver)
                .await?;
        if let Some(cache) = partial_request_cache {
            self.leaf_search_cache = LeafSearchCache::with_feuer_cache(cache);
        }
        if let Some(cache) = predicate_cache {
            self.predicate_cache = Arc::new(cache);
        }
        Ok(())
    }

    /// Returns the shared instance to track the aggregation memory usage.
    pub fn get_aggregation_limits(&self) -> AggregationLimitsGuard {
        self.aggregation_limit.clone()
    }
}

fn disabled_storage_cache_config() -> StorageCacheConfig {
    StorageCacheConfig {
        directory: None,
        disk_capacity: bytesize::ByteSize::b(0),
        memory_capacity: bytesize::ByteSize::b(0),
    }
}

#[cfg(test)]
mod tests {
    use quickwit_config::SearcherConfig;
    use quickwit_storage::StorageResolver;

    use super::SearcherContext;

    #[tokio::test]
    async fn test_memory_caches_need_no_directory() {
        let explicit: SearcherConfig = serde_json::from_value(serde_json::json!({
            "storage_cache": {"disk_capacity": 0, "memory_capacity": "1MiB"},
            "partial_request_cache": {"disk_capacity": 0, "memory_capacity": "1MiB"},
            "predicate_cache": {"disk_capacity": 0, "memory_capacity": "1MiB"},
        }))
        .unwrap();
        let disabled: SearcherConfig = serde_json::from_value(serde_json::json!({
            "storage_cache": {"disk_capacity": 0, "memory_capacity": 0},
            "partial_request_cache": {"disk_capacity": 0, "memory_capacity": 0},
            "predicate_cache": {"disk_capacity": 0, "memory_capacity": 0},
        }))
        .unwrap();
        for (config, enabled) in [
            (SearcherConfig::default(), true),
            (explicit, true),
            (disabled, false),
        ] {
            let mut context = SearcherContext::new_without_invoker(config, None);
            assert_eq!(
                context.storage_cache.config().memory_capacity() > 0,
                enabled
            );
            context
                .initialize_storage_caches(&StorageResolver::unconfigured())
                .await
                .unwrap();
            assert_eq!(
                context.storage_cache.config().memory_capacity() > 0,
                enabled
            );
            assert_eq!(context.predicate_cache.is_enabled(), enabled);
        }
    }

    #[tokio::test]
    async fn test_disk_cache_failures_allow_searcher_startup() {
        let directory = tempfile::tempdir().unwrap();
        let blocked = directory.path().join("file");
        std::fs::write(&blocked, b"not a directory").unwrap();
        let config: SearcherConfig = serde_json::from_value(serde_json::json!({
            "storage_cache_directory": blocked,
            "storage_cache": {"disk_capacity": "8MiB", "memory_capacity": "1MiB"},
            "partial_request_cache": {"disk_capacity": "8MiB", "memory_capacity": "2MiB"},
            "predicate_cache": {"disk_capacity": "8MiB", "memory_capacity": "3MiB"},
        }))
        .unwrap();
        let mut context = SearcherContext::new_without_invoker(config, None);
        context
            .initialize_storage_caches(&StorageResolver::unconfigured())
            .await
            .unwrap();
        assert_eq!(context.storage_cache.config().disk_capacity(), 0);
        assert_eq!(
            context.storage_cache.config().memory_capacity(),
            1024 * 1024
        );
        assert!(context.predicate_cache.is_enabled());
    }

    #[tokio::test]
    async fn test_disk_predicate_cache_requires_a_directory() {
        let mut config = SearcherConfig::default();
        config.predicate_cache = serde_json::from_value(serde_json::json!({
            "memory_capacity": "1MiB",
            "disk_capacity": "8MiB",
        }))
        .unwrap();
        let mut context = SearcherContext::new_without_invoker(config, None);
        let error = context
            .initialize_storage_caches(&StorageResolver::unconfigured())
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("storage_cache_directory must be set")
        );
    }

    #[tokio::test]
    async fn test_split_storage_reader_does_not_apply_leaf_search_request_limit() {
        let mut context = SearcherContext::new_without_invoker(SearcherConfig::default(), None);
        context.split_search_max_num_storage_requests = 0;
        let storage = std::sync::Arc::new(
            quickwit_storage::RamStorageBuilder::default()
                .put("split", b"hello")
                .build(),
        );
        let reader = context.split_storage_reader(storage);
        let bytes = reader
            .get_slice(std::path::Path::new("split"), 0..5)
            .await
            .unwrap();
        assert_eq!(bytes.as_slice(), b"hello");
    }
}
