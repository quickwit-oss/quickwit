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

use std::cmp::Reverse;
use std::collections::binary_heap::PeekMut;
use std::collections::{BinaryHeap, HashMap, HashSet};
use std::ffi::OsStr;
use std::num::NonZeroUsize;
use std::ops::Bound;
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex, RwLock};
use std::time::{Duration, Instant};

use anyhow::Context;
use bytesize::ByteSize;
use futures::StreamExt;
use futures::future::{ready, try_join_all};
use futures::stream::{self, FuturesUnordered};
use quickwit_common::pretty::PrettySample;
use quickwit_common::thread_pool::with_priority::Priority;
use quickwit_common::uri::Uri;
use quickwit_directories::{CachingDirectory, HotDirectory, MemoryReserver, StorageDirectory};
use quickwit_doc_mapper::{Automaton, DocMapper, FastFieldWarmupInfo, TermRange, WarmupInfo};
use quickwit_metrics::HistogramTimer;
use quickwit_proto::search::lambda_single_split_result::Outcome;
use quickwit_proto::search::{
    CountHits, LeafResourceStats, LeafSearchRequest, LeafSearchResponse, PartialHit, SearchRequest,
    SortOrder, SortValue, SplitIdAndFooterOffsets, SplitResourceStats, SplitSearchError,
};
use quickwit_proto::types::SplitId;
use quickwit_query::query_ast::{
    BoolQuery, CacheNode, CacheState, HitSet, MarkAutomatonCacheMisses, PredicateCache,
    PredicateCacheInjector, QueryAst, QueryAstTransformer, QueryAstVisitorMut, RangeQuery,
    TermQuery, get_or_compile_cached_fst_regex, wrap_automaton_predicates,
};
use quickwit_query::tokenizers::TokenizerManager;
use quickwit_storage::{
    BundleStorage, ByteRangeCache, CountingStorage, OwnedBytes, SearchSplitCache, Storage,
    StorageResolver, TimeoutAndRetryStorage, wrap_storage_with_storage_cache,
};
use tantivy::aggregation::AggContextParams;
use tantivy::aggregation::agg_req::{AggregationVariants, Aggregations};
use tantivy::collector::Collector;
use tantivy::directory::FileSlice;
use tantivy::fastfield::FastFieldReaders;
use tantivy::index::SegmentId;
use tantivy::schema::Field;
use tantivy::{DateTime, Index, ReloadPolicy, Searcher, TantivyError, Term};
use tokio::task::{JoinError, JoinSet};
use tokio_util::sync::CancellationToken;
use tracing::*;

use crate::collector::{IncrementalCollector, make_collector_for_split, make_merge_collector};
use crate::cost::{compute_query_cost, compute_split_query_cost};
use crate::leaf_cache::LeafSearchCache;
use crate::metrics::{
    LEAF_SEARCH_SINGLE_SPLIT_WARMUP_NUM_BYTES, LEAF_SEARCH_SPLIT_DURATION_SECS,
    SPLIT_SEARCH_OUTCOME_TOTAL, SplitSearchOutcomeCounters,
};
use crate::root::is_metadata_count_request_with_ast;
use crate::search_permit_provider::{
    SearchPermit, SearchPermitFuture, compute_initial_memory_allocation,
};
use crate::service::{SearcherContext, deserialize_doc_mapper};
use crate::split_warmup_memory::SplitWarmupMemory;
use crate::{QuickwitAggregations, SearchError};

/// Distributes items across batches using a greedy LPT (Longest Processing Time)
/// algorithm to balance total weight across batches.
///
/// Items are sorted by weight descending, then each item is assigned to the
/// batch with the smallest current total weight. This produces a good
/// approximation of balanced batches.
fn greedy_batch_split<T>(
    items: Vec<T>,
    weight_fn: impl Fn(&T) -> u64,
    max_items_per_batch: NonZeroUsize,
) -> Vec<Vec<T>> {
    if items.is_empty() {
        return Vec::new();
    }

    let num_items = items.len();
    let max_items_per_batch: usize = max_items_per_batch.get();
    let num_batches = num_items.div_ceil(max_items_per_batch);

    // Compute weights, then sort descending by weight
    let mut weighted_items: Vec<(u64, T)> = Vec::with_capacity(num_items);
    for item in items {
        let weight = weight_fn(&item);
        weighted_items.push((weight, item));
    }
    weighted_items.sort_unstable_by_key(|(weight, _)| std::cmp::Reverse(*weight));

    let mut batches: Vec<Vec<T>> = std::iter::repeat_with(Vec::new).take(num_batches).collect();

    // Min-heap of (weight, item_count, batch_index).
    // Reverse turns BinaryHeap into a min-heap.
    // Ties break naturally: lighter weight → fewer items → lower index.
    let mut heap: BinaryHeap<Reverse<(u64, usize, usize)>> = BinaryHeap::with_capacity(num_batches);
    for batch_idx in 0..num_batches {
        heap.push(Reverse((0, 0, batch_idx)));
    }

    // Greedily assign each item to the lightest batch.
    // Full batches are removed via PeekMut::pop().
    for (weight, item) in weighted_items {
        let mut top = heap.peek_mut().unwrap();
        let Reverse((ref mut batch_weight, ref mut batch_count, batch_idx)) = *top;
        batches[batch_idx].push(item);
        *batch_weight += weight;
        *batch_count += 1;
        if *batch_count >= max_items_per_batch {
            PeekMut::pop(top);
        }
    }

    batches
}

/// Returns the hotcache bytes and storage for the files inside the split.
pub(crate) async fn open_split_bundle(
    searcher_context: &SearcherContext,
    index_storage: Arc<dyn Storage>,
    split_and_footer_offsets: &SplitIdAndFooterOffsets,
) -> anyhow::Result<(OwnedBytes, BundleStorage)> {
    let split_file = PathBuf::from(format!("{}.split", split_and_footer_offsets.split_id));
    let index_storage = match &searcher_context.split_cache_opt {
        Some(split_cache) => SearchSplitCache::wrap_storage(split_cache.clone(), index_storage),
        None => index_storage,
    };
    let cached_storage: Arc<dyn Storage> = match &searcher_context.storage_cache_opt {
        Some(cache) => wrap_storage_with_storage_cache(cache.clone(), index_storage),
        None => index_storage,
    };
    let footer_data = cached_storage
        .get_slice(
            &split_file,
            split_and_footer_offsets.split_footer_start as usize
                ..split_and_footer_offsets.split_footer_end as usize,
        )
        .await
        .with_context(|| {
            format!(
                "failed to fetch hotcache and footer from {} for split `{}`",
                cached_storage.uri(),
                split_and_footer_offsets.split_id
            )
        })?;

    let (bundle_storage, hotcache_bytes) =
        BundleStorage::open_from_split_bytes(cached_storage, split_file, footer_data)?;

    Ok((hotcache_bytes, bundle_storage))
}

/// Returns the process-wide expression compilation cache.
///
/// Its capacity can be overridden via the `QW_EXPR_COMPILATION_CACHE_CAPACITY`
/// environment variable. Compilation is cheap. The main point of this cache is to
/// avoid recompiling expression across splits within a same leaf search request.
fn set_expr_compilation_cache(index: &mut Index) {
    use tantivy::jitexpr::compile::ExprCompilationCache;
    static GLOBAL_EXPR_COMPILATION_CACHE: LazyLock<ExprCompilationCache> = LazyLock::new(|| {
        const DEFAULT_EXPR_COMPILATION_CACHE_CAPACITY: usize = 256;
        let capacity: usize = quickwit_common::get_from_env(
            "QW_EXPR_COMPILATION_CACHE_CAPACITY",
            DEFAULT_EXPR_COMPILATION_CACHE_CAPACITY,
            false,
        );
        ExprCompilationCache::with_capacity(capacity)
    });
    index.set_expr_compilation_cache(GLOBAL_EXPR_COMPILATION_CACHE.clone());
}

/// Add a storage proxy to retry `get_slice` requests if they are taking too long,
/// if configured in the searcher config.
///
/// The goal here is too ensure a low latency.
fn configure_storage_retries(
    searcher_context: &SearcherContext,
    index_storage: Arc<dyn Storage>,
) -> Arc<dyn Storage> {
    if let Some(storage_timeout_policy) = &searcher_context.searcher_config.storage_timeout_policy {
        Arc::new(TimeoutAndRetryStorage::new(
            index_storage,
            storage_timeout_policy.clone(),
        ))
    } else {
        index_storage
    }
}

/// Opens a `tantivy::Index` for the given split with several cache layers:
/// - The `storage_cache` given by `SearcherContext.storage_cache_opt`, including footer bytes.
/// - An ephemeral unbounded cache directory (whose lifetime is tied to the returned `Index` if no
///   `ByteRangeCache` is provided).
///
/// If `warmup_memory` is provided, every buffered read that misses the hotcache and the ephemeral
/// cache first reserves memory in it, and fails if the warmup memory limit would be exceeded.
/// Streaming reads bypass the ephemeral cache and its reservations.
///
/// With an ephemeral cache, the small split files selected by [`whole_file_lengths`] are fetched
/// whole on their first cache miss.
pub(crate) async fn open_index_with_caches(
    searcher_context: &SearcherContext,
    index_storage: Arc<dyn Storage>,
    split_and_footer_offsets: &SplitIdAndFooterOffsets,
    tokenizer_manager: Option<&TokenizerManager>,
    ephemeral_unbounded_cache: Option<ByteRangeCache>,
    warmup_memory: Option<Arc<SplitWarmupMemory>>,
) -> crate::Result<(Index, HotDirectory)> {
    let index_storage_with_retry_on_timeout =
        configure_storage_retries(searcher_context, index_storage);

    let (hotcache_bytes, bundle_storage) = open_split_bundle(
        searcher_context,
        index_storage_with_retry_on_timeout,
        split_and_footer_offsets,
    )
    .await?;
    let whole_file_lengths = whole_file_lengths(searcher_context, &bundle_storage).await?;

    let directory = StorageDirectory::new(Arc::new(bundle_storage));

    let hot_directory = if let Some(cache) = ephemeral_unbounded_cache {
        let mut caching_directory = CachingDirectory::new(Arc::new(directory), cache);
        // Storage cache hits are also kept in the ephemeral cache, so they count too.
        if let Some(warmup_memory) = warmup_memory {
            caching_directory = caching_directory.with_memory_reserver(warmup_memory);
        }
        if !whole_file_lengths.is_empty() {
            caching_directory = caching_directory.with_whole_file_reads(whole_file_lengths);
        }
        HotDirectory::open(caching_directory, hotcache_bytes)?
    } else {
        HotDirectory::open(directory, hotcache_bytes)?
    };

    let mut index = Index::open(hot_directory.clone())?;
    if let Some(tokenizer_manager) = tokenizer_manager {
        index.set_tokenizers(tokenizer_manager.tantivy_manager().clone());
    }
    index.set_fast_field_tokenizers(
        quickwit_query::get_quickwit_fastfield_normalizer_manager()
            .tantivy_manager()
            .clone(),
    );
    set_expr_compilation_cache(&mut index);
    Ok((index, hot_directory))
}

/// Returns the lengths of the split files to fetch whole on their first cache miss: the ones of at
/// most `whole_file_fetch_max_size` with an extension in `whole_file_fetch_extensions`.
///
/// Empty without the storage cache: every request would then fetch the whole files again.
async fn whole_file_lengths(
    searcher_context: &SearcherContext,
    bundle_storage: &BundleStorage,
) -> anyhow::Result<HashMap<PathBuf, usize>> {
    let searcher_config = &searcher_context.searcher_config;
    let max_num_bytes = searcher_config
        .effective_whole_file_fetch_max_size()
        .as_u64();
    let mut file_lengths = HashMap::new();
    if searcher_context.storage_cache_opt.is_none() || max_num_bytes == 0 {
        return Ok(file_lengths);
    }
    for path in bundle_storage.iter_files() {
        let Some(extension) = path.extension().and_then(OsStr::to_str) else {
            continue;
        };
        if !searcher_config
            .whole_file_fetch_extensions
            .iter()
            .any(|eligible_extension| eligible_extension == extension)
        {
            continue;
        }
        let file_num_bytes = bundle_storage.file_num_bytes(path).await?;
        if file_num_bytes <= max_num_bytes {
            file_lengths.insert(path.clone(), usize::try_from(file_num_bytes)?);
        }
    }
    Ok(file_lengths)
}

/// Runs `fut`, racing it against `cancel`. If cancellation fires first, the
/// (possibly in-flight) future is dropped — aborting its downloads — and
/// `Ok(())` is returned. With no token, `fut` simply runs to completion.
async fn run_cancellable(
    cancel: Option<&CancellationToken>,
    fut: impl std::future::Future<Output = crate::Result<()>>,
) -> crate::Result<()> {
    let Some(cancel) = cancel else {
        return fut.await;
    };
    tokio::select! {
        biased;
        _ = cancel.cancelled() => Ok(()),
        result = fut => result,
    }
}

/// Whether a split can skip search or is ready to execute its query.
pub(crate) enum WarmupOutcome {
    /// A required term is absent from the split, so the query has no matches.
    /// Remaining warmup work may have been cancelled. Search can be skipped.
    NoMatches,
    /// Warmup completed and the query must be executed to determine its matches.
    /// Carries prepared predicate hitsets to install in the query, independently of
    /// shared-cache admission. The map is empty when no hitsets were prepared.
    Ready(WarmedHits),
}

/// Tantivy search does not make it possible to fetch data asynchronously during
/// search.
///
/// It is required to download all required information in advance.
/// This is the role of the `warmup` function.
///
/// The downloaded data depends on the query (which term's posting list is required,
/// are position required too), and the collector.
///
/// * `query` - query is used to extract the terms and their fields which will be loaded from the
///   inverted_index.
///
/// * `term_dict_field_names` - A list of fields, where the whole dictionary needs to be loaded.
///   This is e.g. required for term aggregation, since we don't know in advance which terms are
///   going to be hit.
///
/// `on_absent` is invoked once for every required term found to have an empty posting list,
/// with the segment it was missing from. Such a term proves the query empty in this split,
/// so the remaining warmup downloads are then cancelled; the callback lets the caller record
/// the (immutable, query-independent) absence — see [`term_absence_cache_key`]. It only ever
/// fires for a single-segment split, where "absent in the split" is sound.
///
/// `priority` schedules the CPU-intensive part of warmup. Warmup is mostly IO-bound, but
/// resolving automatons walks the term dictionary on the search thread pool, so the originating
/// request's priority has to be forwarded for that work to be scheduled against the rest of the
/// queue. Callers without a request priority to forward pass [`Priority::default`].
/// Automaton compilation, postings decoding, and hitset compression also use this priority.
///
/// The warmup plan determines whether to build complete individual regex/wildcard hitsets
/// (storing them in `predicate_cache` under `split_id` when enabled), so execution can avoid
/// another term enumeration. Scored queries request postings-only warmup.
///
/// Returns [`WarmupOutcome::NoMatches`] when a required term proves the split empty,
/// or [`WarmupOutcome::Ready`] with any prepared hitsets to retain in the executable query.
pub(crate) async fn warmup(
    searcher: &Searcher,
    warmup_info: &WarmupInfo,
    priority: Priority,
    on_absent: &(dyn Fn(&Term, SegmentId) + Sync),
    predicate_cache: Arc<dyn PredicateCache>,
    split_id: &str,
    warmup_memory: Option<&SplitWarmupMemory>,
) -> crate::Result<WarmupOutcome> {
    debug!(warmup_info=?warmup_info);

    // Early-abort optimization: the split's downloads can be cancelled as soon as
    // a *required* term is found to have an empty posting list, which proves the
    // query matches nothing here. This conclusion is only sound for the whole
    // split when there is a single segment (the common case in Quickwit), so we
    // only arm the token then. `warm_up_terms` fires the token; every other
    // warmup task observes it through `run_cancellable` and bails.
    let abort_token: Option<CancellationToken> =
        if searcher.segment_readers().len() == 1 && !warmup_info.required_terms.is_empty() {
            Some(CancellationToken::new())
        } else {
            None
        };

    let warm_up_terms_future = warm_up_terms(
        searcher,
        &warmup_info.terms_grouped_by_field,
        &warmup_info.required_terms,
        abort_token.as_ref(),
        on_absent,
    )
    .instrument(debug_span!("warm_up_terms"));
    let warm_up_term_ranges_future = run_cancellable(
        abort_token.as_ref(),
        warm_up_term_ranges(searcher, &warmup_info.term_ranges_grouped_by_field),
    )
    .instrument(debug_span!("warm_up_term_ranges"));
    let warm_up_full_term_dictionaries_future = run_cancellable(
        abort_token.as_ref(),
        warm_up_full_term_dictionaries(searcher, &warmup_info.term_dict_fields),
    )
    .instrument(debug_span!("warm_up_full_term_dictionaries"));
    let warm_up_fastfields_future = run_cancellable(
        abort_token.as_ref(),
        warm_up_fastfields(searcher, &warmup_info.fast_fields),
    )
    .instrument(debug_span!("warm_up_fastfields"));
    let warm_up_fieldnorms_future = run_cancellable(
        abort_token.as_ref(),
        warm_up_fieldnorms(searcher, warmup_info.field_norms),
    )
    .instrument(debug_span!("warm_up_fieldnorms"));
    // TODO merge warm_up_all_postings into warm_up_full_term_dictionaries
    let warm_up_all_postings_future = run_cancellable(
        abort_token.as_ref(),
        warm_up_all_postings(searcher, &warmup_info.term_dict_fields),
    )
    .instrument(debug_span!("warm_up_all_postings"));
    let mut warmed_hits = WarmedHits::default();
    let warm_up_automatons_future = run_cancellable(abort_token.as_ref(), async {
        warmed_hits = warm_up_automatons(
            searcher,
            warmup_info,
            predicate_cache,
            split_id,
            priority,
            warmup_memory,
        )
        .await?;
        Ok::<(), SearchError>(())
    })
    .instrument(debug_span!("warm_up_automatons"));

    tokio::try_join!(
        warm_up_terms_future,
        warm_up_term_ranges_future,
        warm_up_fastfields_future,
        warm_up_full_term_dictionaries_future,
        warm_up_fieldnorms_future,
        warm_up_all_postings_future,
        warm_up_automatons_future,
    )?;

    if let Some(token) = &abort_token
        && token.is_cancelled()
    {
        return Ok(WarmupOutcome::NoMatches);
    }
    Ok(WarmupOutcome::Ready(warmed_hits))
}

/// Warm up the full term dictionary for each supplied field in every segment.
async fn warm_up_full_term_dictionaries(
    searcher: &Searcher,
    term_dict_fields: &HashSet<Field>,
) -> crate::Result<()> {
    let mut warm_up_futures = Vec::new();
    for field in term_dict_fields {
        for segment_reader in searcher.segment_readers() {
            let inverted_index = segment_reader.inverted_index(*field)?.clone();
            warm_up_futures.push(async move {
                let dict = inverted_index.terms();
                dict.warm_up_dictionary().await
            });
        }
    }
    try_join_all(warm_up_futures).await?;
    Ok(())
}

/// Warm up all postings, without positions, for each supplied field in every segment.
async fn warm_up_all_postings(searcher: &Searcher, fields: &HashSet<Field>) -> crate::Result<()> {
    let mut warm_up_futures = Vec::new();
    for field in fields {
        for segment_reader in searcher.segment_readers() {
            let inverted_index = segment_reader.inverted_index(*field)?.clone();
            warm_up_futures.push(async move { inverted_index.warm_postings_full(false).await });
        }
    }
    try_join_all(warm_up_futures).await?;
    Ok(())
}

async fn warm_up_fastfield(
    fast_field_reader: &FastFieldReaders,
    fast_field: &FastFieldWarmupInfo,
) -> crate::Result<()> {
    let mut columns = fast_field_reader
        .list_dynamic_column_handles(&fast_field.name)
        .await?;
    if fast_field.with_subfields {
        let subpath_columns = fast_field_reader
            .list_subpath_dynamic_column_handles(&fast_field.name)
            .await?;
        columns.extend(subpath_columns);
    }
    let column_slices: Vec<FileSlice> = columns
        .iter()
        .map(|column| column.file_slice().clone())
        .collect();
    // The columns of a field, and of its subpaths, are contiguous in the fast field file (column
    // data is written in column key order). We read their covering slice with a single request,
    // instead of one request per column.
    //
    // Later reads of each column are served by the ephemeral `ByteRangeCache`, which serves
    // sub-ranges of a cached range.
    //
    // `covering_slice` returns `None` if there is no column, or if the slices do not come from
    // the same file. All of the columns come from the fast field file of the segment, so only
    // the former can happen.
    let Some(covering_slice) = FileSlice::covering_slice(&column_slices) else {
        assert!(
            column_slices.is_empty(),
            "fast field columns of `{}` do not share the same file",
            fast_field.name
        );
        return Ok(());
    };
    covering_slice.read_bytes_async().await?;
    Ok(())
}

/// Populates the short-lived cache with the data for
/// all of the fast fields passed as argument.
async fn warm_up_fastfields(
    searcher: &Searcher,
    fast_fields: &HashSet<FastFieldWarmupInfo>,
) -> crate::Result<()> {
    let mut warm_up_futures = Vec::new();
    for segment_reader in searcher.segment_readers() {
        let fast_field_reader = segment_reader.fast_fields();
        for fast_field in fast_fields {
            let warm_up_fut = warm_up_fastfield(fast_field_reader, fast_field);
            warm_up_futures.push(Box::pin(warm_up_fut));
        }
    }
    futures::future::try_join_all(warm_up_futures).await?;
    Ok(())
}

async fn warm_up_terms(
    searcher: &Searcher,
    terms_grouped_by_field: &HashMap<Field, HashMap<Term, bool>>,
    required_terms: &HashSet<Term>,
    abort_token: Option<&CancellationToken>,
    on_absent: &(dyn Fn(&Term, SegmentId) + Sync),
) -> crate::Result<()> {
    let mut warm_up_futures = Vec::new();
    for (field, terms) in terms_grouped_by_field {
        for segment_reader in searcher.segment_readers() {
            let inv_idx = segment_reader.inverted_index(*field)?;
            let segment_id = segment_reader.segment_id();
            for (term, position_needed) in terms.iter() {
                let inv_idx_clone = inv_idx.clone();
                // Only a required term can prove the query empty. When such a
                // term turns out to have an empty posting list, fire the token so
                // the rest of the warmup is cancelled.
                let cancel_on_empty = match abort_token {
                    Some(abort_token) if required_terms.contains(term) => Some(abort_token),
                    _ => None,
                };
                warm_up_futures.push(async move {
                    let found = inv_idx_clone.warm_postings(term, *position_needed).await?;
                    if !found && let Some(abort_token) = cancel_on_empty {
                        // Report the absence and fire the abort token. Both are synchronous, so
                        // they run before any cancellation can drop us.
                        on_absent(term, segment_id);
                        abort_token.cancel();
                    }
                    Ok::<(), SearchError>(())
                });
            }
        }
    }
    // Race against the token so we also stop loading the *other* terms' postings
    // once a required term has proven the query empty.
    run_cancellable(abort_token, async move {
        try_join_all(warm_up_futures).await?;
        Ok::<(), SearchError>(())
    })
    .await
}

async fn warm_up_term_ranges(
    searcher: &Searcher,
    terms_grouped_by_field: &HashMap<Field, HashMap<TermRange, bool>>,
) -> crate::Result<()> {
    let mut warm_up_futures = Vec::new();
    for (field, terms) in terms_grouped_by_field {
        for segment_reader in searcher.segment_readers() {
            let inv_idx = segment_reader.inverted_index(*field)?;
            for (term_range, position_needed) in terms.iter() {
                let inv_idx_clone = inv_idx.clone();
                let range = (term_range.start.as_ref(), term_range.end.as_ref());
                warm_up_futures.push(async move {
                    inv_idx_clone
                        .warm_postings_range(range, term_range.limit, *position_needed)
                        .await
                });
            }
        }
    }
    try_join_all(warm_up_futures).await?;
    Ok(())
}

/// Prepared predicate results owned by this split-search until installed in its query.
type WarmedHits = HashMap<String, (SegmentId, HitSet)>;

struct WarmedHitsInjector(WarmedHits);

impl QueryAstTransformer for WarmedHitsInjector {
    type Err = serde_json::Error;

    fn transform_cache_node(&mut self, mut node: CacheNode) -> Result<Option<QueryAst>, Self::Err> {
        let key = serde_json::to_string(&node.inner)?;
        if let Some((segment_id, hits)) = self.0.get(&key) {
            node.set_hits(*segment_id, hits.clone());
        } else {
            node.inner = Box::new(
                self.transform(*node.inner)?
                    .expect("injector preserves nodes"),
            );
        }
        Ok(Some(node.into()))
    }
}

async fn warm_up_automatons(
    searcher: &Searcher,
    warmup_info: &WarmupInfo,
    predicate_cache: Arc<dyn PredicateCache>,
    split_id: &str,
    priority: Priority,
    warmup_memory: Option<&SplitWarmupMemory>,
) -> crate::Result<WarmedHits> {
    let predicate_cache = &predicate_cache;
    let mut warm_up_futures = Vec::new();
    let cpu_intensive_executor = |task| async move {
        crate::search_thread_pool()
            .run_cpu_intensive_with_priority(priority, task)
            .await
            .map_err(|_| std::io::Error::other("task panicked"))?
    };
    for (field, automatons) in &warmup_info.automatons_grouped_by_field {
        for segment_reader in searcher.segment_readers() {
            let inv_idx = segment_reader.inverted_index(*field)?;
            for (automaton, warmup) in automatons {
                let inv_idx = inv_idx.clone();
                let automaton = automaton.clone();
                warm_up_futures.push(async move {
                    let automaton = crate::search_thread_pool()
                        .run_cpu_intensive_with_priority(priority, move || {
                            let Automaton::Regex(path, regex) = automaton;
                            let automaton =
                                get_or_compile_cached_fst_regex(&regex).ok_or_else(|| {
                                    SearchError::InvalidArgument(format!(
                                        "failed to parse regex `{regex}` during warmup"
                                    ))
                                })?;
                            Ok::<_, SearchError>(quickwit_query::query_ast::JsonPathPrefix {
                                automaton,
                                prefix: path.unwrap_or_default(),
                            })
                        })
                        .await
                        .map_err(|_| {
                            SearchError::Internal("automaton compilation task panicked".to_string())
                        })??;
                    if warmup.warm_postings {
                        // The callback API preserves request priority, unlike Tantivy's concrete
                        // executor.
                        inv_idx
                            .warm_postings_automaton(automaton.clone(), cpu_intensive_executor)
                            .await
                            .map_err(|error| {
                                SearchError::from(error).with_context("failed to load automaton")
                            })?;
                    }
                    if warmup.cache_keys.is_empty() {
                        return Ok::<_, SearchError>(WarmedHits::default());
                    }
                    if searcher.segment_readers().len() != 1 {
                        return Err(SearchError::Internal(
                            "predicate hitsets require a single-segment split".to_string(),
                        ));
                    }
                    // Sum only CPU batch execution time (excluding streamed downloads and
                    // executor queue wait) to estimate the work saved by caching.
                    let cpu_nanos = Arc::new(AtomicU64::new(0));
                    let timed_executor = |task: Box<dyn FnOnce() -> std::io::Result<()> + Send>| {
                        let cpu_nanos = cpu_nanos.clone();
                        cpu_intensive_executor(Box::new(move || {
                            let start = Instant::now();
                            let result = task();
                            cpu_nanos.fetch_add(
                                start.elapsed().as_nanos().min(u64::MAX as u128) as u64,
                                Ordering::Relaxed,
                            );
                            result
                        }))
                    };
                    let bitset = inv_idx
                        .create_bitset_for_automaton(
                            automaton,
                            segment_reader.max_doc(),
                            timed_executor,
                        )
                        .await
                        .map_err(|error| {
                            SearchError::from(error)
                                .with_context("failed to build automaton hitset")
                        })?;
                    let (hits, cpu_time) = crate::search_thread_pool()
                        .run_cpu_intensive_with_priority(priority, move || {
                            let start = Instant::now();
                            let hits = HitSet::from_bitset(bitset);
                            let cpu_time = Duration::from_nanos(cpu_nanos.load(Ordering::Relaxed))
                                + start.elapsed();
                            (hits, cpu_time)
                        })
                        .await
                        .map_err(|_| {
                            SearchError::Internal("automaton cache fill task panicked".to_string())
                        })?;
                    if let Some(warmup_memory) = warmup_memory {
                        let hitset_num_bytes = hits.num_bytes() as u64;
                        warmup_memory
                            .reserve_memory(hitset_num_bytes)
                            .await?
                            .keep(hitset_num_bytes);
                    }
                    let segment_id = segment_reader.segment_id();
                    let mut warmed_hits = WarmedHits::default();
                    for key in &warmup.cache_keys {
                        if predicate_cache.is_enabled() {
                            predicate_cache.put(
                                split_id.to_string(),
                                key.clone(),
                                segment_id,
                                hits.clone(),
                                cpu_time,
                            );
                        }
                        warmed_hits.insert(key.clone(), (segment_id, hits.clone()));
                    }
                    Ok::<_, SearchError>(warmed_hits)
                });
            }
        }
    }
    Ok(try_join_all(warm_up_futures)
        .await?
        .into_iter()
        .flatten()
        .collect())
}

fn is_fast_field_covered(
    candidate: &FastFieldWarmupInfo,
    warmed: &HashSet<FastFieldWarmupInfo>,
) -> bool {
    warmed.iter().any(|existing| {
        if existing.name == candidate.name {
            existing.with_subfields || !candidate.with_subfields
        } else {
            existing.with_subfields
                && candidate.name.len() > existing.name.len()
                && candidate.name.starts_with(&existing.name)
                && candidate.name.as_bytes()[existing.name.len()] == b'.'
        }
    })
}

fn query_always_matches(ast: &QueryAst) -> bool {
    match ast {
        QueryAst::MatchAll => true,
        QueryAst::Cache(cache_node) => match &cache_node.state {
            CacheState::CacheHit(entry) => entry.has_hits(),
            _ => query_always_matches(&cache_node.inner),
        },
        QueryAst::Boost { underlying, .. } => query_always_matches(underlying),
        QueryAst::Bool(bool_query) => {
            bool_query.must_not.is_empty()
                && bool_query.should.is_empty()
                && bool_query.filter.is_empty()
                && !bool_query.must.is_empty()
                && bool_query.must.iter().all(query_always_matches)
        }
        _ => false,
    }
}

fn query_has_any_match(
    searcher: &Searcher,
    query: &dyn tantivy::query::Query,
) -> tantivy::Result<bool> {
    let weight = query.weight(tantivy::query::EnableScoring::disabled_from_schema(
        searcher.schema(),
    ))?;
    for segment_reader in searcher.segment_readers() {
        let mut scorer = weight.scorer(segment_reader, 1.0)?;
        if let Some(alive_bitset) = segment_reader.alive_bitset() {
            while scorer.doc() != tantivy::TERMINATED {
                if alive_bitset.is_alive(scorer.doc()) {
                    return Ok(true);
                }
                scorer.advance();
            }
        } else if scorer.doc() != tantivy::TERMINATED {
            return Ok(true);
        }
    }
    Ok(false)
}

async fn warm_up_fieldnorms(searcher: &Searcher, requires_scoring: bool) -> crate::Result<()> {
    if !requires_scoring {
        return Ok(());
    }
    let mut warm_up_futures = Vec::new();
    for field in searcher.schema().fields() {
        for segment_reader in searcher.segment_readers() {
            let fieldnorm_readers = segment_reader.fieldnorms_readers();
            let file_handle_opt = fieldnorm_readers.get_inner_file().open_read(field.0);
            if let Some(file_handle) = file_handle_opt {
                warm_up_futures.push(async move { file_handle.read_bytes_async().await })
            }
        }
    }
    try_join_all(warm_up_futures).await?;
    Ok(())
}

fn get_leaf_resp_from_count(count: u64) -> LeafSearchResponse {
    LeafSearchResponse {
        num_hits: count,
        partial_hits: Vec::new(),
        failed_splits: Vec::new(),
        num_attempted_splits: 1,
        num_successful_splits: 1,
        intermediate_aggregation_result: None,
        resource_stats: None,
    }
}

/// Wraps a single split's [`SplitResourceStats`] into a [`LeafResourceStats`],
/// attributing it to either local execution or lambda offload.
///
/// Lambda-executed splits do not contribute to `split_resources_sum` /
/// `split_resources_worst` — those aggregates are reserved for locally-executed
/// splits. The `lambda_num_*` totals (success + failure) are injected once by the
/// caller in `run_offloaded_search_tasks`, so only the success counters are set
/// here.
fn leaf_resource_stats_for_split(split_stats: SplitResourceStats) -> LeafResourceStats {
    if quickwit_common::is_running_in_lambda() {
        LeafResourceStats {
            lambda_success_num_splits: 1,
            lambda_success_num_docs: split_stats.split_num_docs,
            ..Default::default()
        }
    } else {
        LeafResourceStats {
            localexec_num_splits: 1,
            localexec_num_docs: split_stats.split_num_docs,
            split_resources_sum: Some(split_stats),
            split_resources_worst: Some(split_stats),
            min_wait_for_search_permit_microsecs: Some(
                split_stats.wait_for_search_permit_microsecs,
            ),
            min_wait_for_cpu_pool_microsecs: Some(split_stats.wait_for_cpu_pool_microsecs),
            ..Default::default()
        }
    }
}

/// Cache key under which "this term has no posting list in this split" is recorded in
/// the shared predicate cache.
///
/// Absence is a property of the term and the split alone: it is independent of the rest
/// of the query and of any time window, and — because splits are immutable — it never
/// changes once observed. So a single entry per `(split, term)` lets *every* query that
/// carries this term short-circuit before warmup, no matter what other filters or time
/// range ride along, and adding more required terms can only make a query emptier.
///
/// The key is the field id followed by the hex of the term's serialized value bytes
/// (which for a JSON field already encode the path and type) — together a unique
/// identifier of the term. It never collides with the whole-query keys the [`CacheNode`]
/// positive cache stores in the same instance: those are serialized query ASTs that
/// start with `{`, never a hex field id.
pub(crate) fn term_absence_cache_key(term: &Term) -> String {
    use std::fmt::Write;

    let value_bytes = term.serialized_value_bytes();
    let mut key = String::with_capacity(9 + value_bytes.len() * 2);
    let _ = write!(key, "{:08x}:", term.field().field_id());
    for byte in value_bytes {
        // Hex-encode so the binary value bytes form a valid (printable) String key.
        let _ = write!(key, "{byte:02x}");
    }
    key
}

/// Apply a leaf search on a single split.
async fn leaf_search_single_split(
    mut search_request: SearchRequest,
    ctx: Arc<LeafSearchContext>,
    storage: Arc<dyn Storage>,
    split: SplitIdAndFooterOffsets,
    search_permit: &mut SearchPermit,
) -> crate::Result<Option<LeafSearchResponse>> {
    let mut leaf_search_state_guard =
        SplitSearchStateGuard::new(ctx.split_outcome_counters.clone());

    // We already checked if the result was already in the partial result cache,
    // but it's not a bad idea to check again.
    if let Some(cached_answer) = ctx
        .searcher_context
        .leaf_search_cache
        .get_async(split.clone(), search_request.clone())
        .await
    {
        leaf_search_state_guard.set_state(SplitSearchState::CacheHit);
        return Ok(Some(cached_answer));
    }

    let query_ast: QueryAst = serde_json::from_str(search_request.query_ast.as_str())
        .map_err(|err| SearchError::InvalidQuery(err.to_string()))?;

    // CanSplitDoBetter or rewrite_request may have changed the request to be a count only request
    // This may be the case for AllQuery with a sort by date and time filter, where the current
    // split can't have better results.
    if is_metadata_count_request_with_ast(&query_ast, &search_request) {
        leaf_search_state_guard.set_state(SplitSearchState::PrunedBeforeWarmup);
        return Ok(Some(get_leaf_resp_from_count(split.num_docs)));
    }

    let split_id = split.split_id.to_string();
    let byte_range_cache = ByteRangeCache::with_infinite_capacity();
    // Wrap storage at request scope so we observe per-split download volume.
    // Cache layers (`storage_cache`, `split_cache`, hotcache, short-lived cache) live
    // ABOVE this wrapper, so reads served from cache do not contribute to the
    // counters — that is the desired "downloaded from object storage" semantics.
    // The wrapper also fails the split search if it emits too many read requests.
    let (storage, download_counters) = CountingStorage::instrument_storage_with_request_limit(
        storage,
        ctx.searcher_context.split_search_max_num_storage_requests,
    );
    let (index, hot_directory) = open_index_with_caches(
        &ctx.searcher_context,
        storage,
        &split,
        Some(ctx.doc_mapper.tokenizer_manager()),
        Some(byte_range_cache.clone()),
        Some(search_permit.warmup_memory()),
    )
    .await
    .inspect_err(|_| {
        leaf_search_state_guard
            .set_state(SplitSearchState::Error(SplitSearchErrorKind::CreateReader))
    })?;

    // The warmup cannot download more than the index, so we do not need to reserve more.
    let index_size = ByteSize(hot_directory.num_bytes_without_doc_store());
    search_permit.shrink_memory_allocation(index_size);

    let searcher = index
        .reader_builder()
        .reload_policy(ReloadPolicy::Manual)
        .try_into()
        .inspect_err(|_| {
            leaf_search_state_guard
                .set_state(SplitSearchState::Error(SplitSearchErrorKind::CreateReader))
        })?
        .searcher();

    let agg_context_params = AggContextParams::new(
        ctx.searcher_context.get_aggregation_limits(),
        ctx.doc_mapper.tokenizer_manager().tantivy_manager().clone(),
    );
    let mut collector = make_collector_for_split(
        SplitId::from(split_id.as_str()),
        &search_request,
        agg_context_params,
    )?;

    let priority = Priority::Normal {
        priority: search_request.priority,
        job_cost: search_permit.job_cost(),
    };
    let mut query_ast_for_build = query_ast.clone();
    if !collector.requires_scoring() {
        query_ast_for_build = wrap_automaton_predicates(query_ast_for_build)?;
        if ctx.searcher_context.predicate_cache.is_enabled() {
            PredicateCacheInjector {
                cache: ctx.searcher_context.predicate_cache.clone(),
                split_id: split.split_id.clone(),
            }
            .populate_cache_nodes(&mut query_ast_for_build)
            .await;
        } else {
            // Set automatons to CacheMiss so that the warmup path evaluates them through the
            // automaton bitset path and stores them in an ephemeral HitSet.
            //
            // We want to avoid the normal warmup path for regex because we will need to keep
            // potentially the full term dictionary and postings cached between warmup and query
            // execution. The bitset path streams the dictionary and postings into a HitSet.
            MarkAutomatonCacheMisses {
                cache: ctx.searcher_context.predicate_cache.clone(),
                split_id: &split.split_id,
            }
            .visit(&mut query_ast_for_build)
            .expect("MarkAutomatonCacheMisses is infallible");
        }
    }
    let doc_mapper = ctx.doc_mapper.clone();
    let schema = index.schema();
    let (mut query, mut warmup_info, resolved_query_ast) = crate::search_thread_pool()
        .run_cpu_intensive_with_priority(priority, move || {
            doc_mapper.query_and_ast(schema, query_ast_for_build, false)
        })
        .await
        .map_err(|_| SearchError::Internal("query compilation task panicked".to_string()))??;

    let collector_warmup_info = collector.warmup_info();
    let defer_collector_warmup = !collector.requires_scoring()
        && !collector.has_zero_min_doc_count_terms_agg()
        && !query_always_matches(&resolved_query_ast);
    let mut deferred_fast_fields: HashSet<FastFieldWarmupInfo> = if defer_collector_warmup {
        collector_warmup_info
            .fast_fields
            .into_iter()
            .filter(|fast_field| !is_fast_field_covered(fast_field, &warmup_info.fast_fields))
            .collect()
    } else {
        warmup_info.merge(collector_warmup_info);
        HashSet::new()
    };
    warmup_info.simplify();

    let warmup_start = Instant::now();
    // Baseline the counters so the span attributes cover warmup only. This matters for
    // `download_counters`: opening the index fetches the footer and hotcache through the same
    // counted storage when `storage_cache` is cold. The short-lived cache is usually
    // still empty at this point, since index-open reads are served by the hotcache above it.
    let cache_bytes_before_warmup = byte_range_cache.get_num_bytes();
    let downloaded_bytes_before_warmup = download_counters.snapshot().0;
    leaf_search_state_guard.set_state(SplitSearchState::WarmUp);
    // Negative cache: a split is provably empty for this query if any required term has
    // previously been proven absent here. Absence is an immutable, query- and
    // time-window-independent property of the split (see `term_absence_cache_key`), so the
    // split short-circuits before warmup no matter which earlier query first proved the
    // term absent, nor what other filters or time range this query carries — extra
    // required terms can only make it emptier. An empty result is segment- and
    // scoring-agnostic, so this holds even for scored queries (which the `CacheNode`
    // machinery itself does not support).
    let cached_known_empty = warmup_info
        .required_terms
        .iter()
        .map(|term| {
            ctx.searcher_context
                .predicate_cache
                .get(split_id.clone(), term_absence_cache_key(term))
        })
        .collect::<FuturesUnordered<_>>()
        .any(|entry| ready(matches!(entry, Some((_segment_id, hits)) if hits.is_empty())))
        .await;
    const BYTES_PER_MB: f64 = 1_000_000.0;
    let (warmup_outcome, mut warmup_span) = if cached_known_empty {
        (WarmupOutcome::NoMatches, None)
    } else {
        // Record every required term proven absent during warmup, so any future query
        // carrying one of them prunes before warmup. Absence is per `(split, term)`,
        // immutable, and independent of the rest of the query.
        let record_absence = |term: &Term, segment_id: SegmentId| {
            ctx.searcher_context.predicate_cache.put(
                split_id.clone(),
                term_absence_cache_key(term),
                segment_id,
                HitSet::empty(),
                // CPU-equivalent retention cost for avoiding future warmup and search.
                Duration::from_millis(10),
            );
        };
        // `downloaded_mb` is what warmup actually fetched from blob storage; `total_mb` adds the
        // bytes served by `storage_cache` or `split_cache`, since the short-lived cache
        // sits above both and records every miss it has to resolve below. Both are deltas since
        // `warmup_start`, so index-open reads are not attributed here, and are recorded
        // after warmup, before the search adds to either.
        let warmup_span = info_span!(
            "warmup",
            downloaded_mb = tracing::field::Empty,
            total_mb = tracing::field::Empty
        );
        let warmup_memory = search_permit.warmup_memory();
        let warmup_outcome = warmup(
            &searcher,
            &warmup_info,
            priority,
            &record_absence,
            ctx.searcher_context.predicate_cache.clone(),
            &split_id,
            Some(warmup_memory.as_ref()),
        )
        .instrument(warmup_span.clone())
        .await
        .inspect_err(|_| {
            leaf_search_state_guard.set_state(SplitSearchState::Error(SplitSearchErrorKind::Warmup))
        })?;
        (warmup_outcome, Some(warmup_span))
    };
    let mut skip_search = matches!(warmup_outcome, WarmupOutcome::NoMatches);
    if let WarmupOutcome::Ready(warmed_hits) = warmup_outcome
        && !warmed_hits.is_empty()
    {
        let doc_mapper = ctx.doc_mapper.clone();
        let schema = index.schema();
        query = crate::search_thread_pool()
            .run_cpu_intensive_with_priority(priority, move || {
                let query_ast = WarmedHitsInjector(warmed_hits)
                    .transform(resolved_query_ast)?
                    .expect("injector preserves nodes");
                // Preserve initial cache hits as well as warmed hits. Looking up the shared
                // cache again could lose results evicted since the first query build.
                let (query, _) = doc_mapper.query(schema, query_ast, false)?;
                anyhow::Ok(query)
            })
            .await
            .map_err(|_| SearchError::Internal("query compilation task panicked".to_string()))??;
    }
    let mut precheck_wait = Duration::ZERO;
    let mut precheck_cpu = Duration::ZERO;
    if !skip_search && !deferred_fast_fields.is_empty() {
        let Some(simplified) = simplify_search_request(search_request, &split, &ctx.split_filter)
        else {
            search_permit.release_unused_memory();
            search_permit.free_warmup_slot();
            leaf_search_state_guard.set_state(SplitSearchState::PrunedAfterWarmup);
            return Ok(None);
        };
        search_request = simplified;
        collector.update_search_param(&search_request);
        deferred_fast_fields = collector
            .warmup_info()
            .fast_fields
            .into_iter()
            .filter(|fast_field| !is_fast_field_covered(fast_field, &warmup_info.fast_fields))
            .collect();
    }
    if !skip_search && !deferred_fast_fields.is_empty() {
        let precheck_wait_start = Instant::now();
        let searcher_clone = searcher.clone();
        let (checked_query, has_match, wait_duration, cpu_duration) = crate::search_thread_pool()
            .run_cpu_intensive_with_priority(priority, move || {
                let cpu_start = Instant::now();
                let wait_duration = cpu_start.duration_since(precheck_wait_start);
                let _span = debug_span!("match_precheck").entered();
                let has_match = query_has_any_match(&searcher_clone, query.as_ref())?;
                Result::<_, TantivyError>::Ok((
                    query,
                    has_match,
                    wait_duration,
                    cpu_start.elapsed(),
                ))
            })
            .await
            .map_err(|_| SearchError::Internal("match precheck task panicked".to_string()))
            .and_then(|res| res.map_err(SearchError::from))
            .inspect_err(|_| {
                leaf_search_state_guard
                    .set_state(SplitSearchState::Error(SplitSearchErrorKind::TantivySearch))
            })?;
        query = checked_query;
        precheck_wait = wait_duration;
        precheck_cpu = cpu_duration;
        if has_match {
            warm_up_fastfields(&searcher, &deferred_fast_fields)
                .instrument(debug_span!("warm_up_fastfields"))
                .instrument(warmup_span.clone().unwrap_or_else(Span::none))
                .await
                .inspect_err(|_| {
                    leaf_search_state_guard
                        .set_state(SplitSearchState::Error(SplitSearchErrorKind::Warmup))
                })?;
        } else {
            skip_search = true;
        }
    }
    if let Some(warmup_span) = warmup_span.take() {
        warmup_span.record(
            "downloaded_mb",
            download_counters
                .snapshot()
                .0
                .saturating_sub(downloaded_bytes_before_warmup) as f64
                / BYTES_PER_MB,
        );
        warmup_span.record(
            "total_mb",
            byte_range_cache
                .get_num_bytes()
                .saturating_sub(cache_bytes_before_warmup) as f64
                / BYTES_PER_MB,
        );
    }
    let warmup_end = Instant::now();
    let warmup_duration: Duration = warmup_end
        .duration_since(warmup_start)
        .saturating_sub(precheck_wait + precheck_cpu);
    let warmup_size = ByteSize(byte_range_cache.get_num_bytes());
    LEAF_SEARCH_SINGLE_SPLIT_WARMUP_NUM_BYTES.observe(warmup_size.as_u64() as f64);
    // The memory for the warmup data was reserved while it was downloaded. We give back what the
    // reservation holds in excess.
    search_permit.release_unused_memory();
    search_permit.free_warmup_slot();

    if skip_search {
        // The absences discovered this run were already recorded per-term above (or the
        // short-circuit came from a prior run's per-term entry), so there is nothing to
        // write here.
        //
        // A required term's posting list was empty, so the query matches no
        // document in this split. The remaining warmup downloads were aborted;
        // skip the search and report an empty (but counted) result. This is the
        // identity for hit and aggregation merging.
        //
        // We still report the bytes pulled during the (aborted) warmup and the
        // time spent queued for the search permit, so resource stats stay
        // accurate; only the CPU-queue and CPU phases never happened.
        let (download_num_bytes, download_num_requests) = download_counters.snapshot();
        let split_stats = SplitResourceStats {
            split_num_docs: split.num_docs,
            matched_num_docs: 0,
            input_memory_bytes: warmup_size.as_u64(),
            download_num_bytes,
            download_num_requests,
            wait_for_search_permit_microsecs: search_permit.wait_for_acquisition().as_micros()
                as u64,
            warmup_microsecs: warmup_duration.as_micros() as u64,
            wait_for_cpu_pool_microsecs: precheck_wait.as_micros() as u64,
            cpu_search_microsecs: precheck_cpu.as_micros() as u64,
        };
        let mut leaf_search_response = get_leaf_resp_from_count(0);
        leaf_search_response.resource_stats = Some(leaf_resource_stats_for_split(split_stats));
        // Cache the empty result so repeated identical queries hit the partial
        // result cache instead of re-opening the split and re-probing the term
        // every time (matching what the normal search path does).
        ctx.searcher_context.leaf_search_cache.put(
            split.clone(),
            search_request.clone(),
            leaf_search_response.clone(),
        );
        leaf_search_state_guard.set_state(if cached_known_empty {
            SplitSearchState::PrunedBeforeWarmup
        } else {
            SplitSearchState::PrunedDuringWarmup
        });
        return Ok(Some(leaf_search_response));
    }

    let split_num_docs = split.num_docs;
    // Spans the CPU-pool queue wait: created here (right after warmup) and closed when the
    // closure starts executing on a pool thread. `tantivy_search` is created inside the
    // closure so it covers only the CPU execution, not this wait.
    let cpu_wait_span = info_span!("wait_for_thread_pool");

    let split_clone = split.clone();

    let ctx_clone = ctx.clone();
    let download_counters_clone = download_counters.clone();
    leaf_search_state_guard.set_state(SplitSearchState::CpuQueue);
    let wait_for_search_permit: Duration = search_permit.wait_for_acquisition();
    let cpu_priority = Priority::Normal {
        priority: search_request.priority,
        job_cost: search_permit.job_cost(),
    };
    let search_request_and_result: Option<(SearchRequest, LeafSearchResponse)> =
        crate::search_thread_pool()
            .run_cpu_intensive_with_priority(cpu_priority, move || {
                // The CPU-pool queue wait ends as this closure starts executing.
                drop(cpu_wait_span);
                leaf_search_state_guard.set_state(SplitSearchState::Cpu);
                let cpu_start = Instant::now();
                let cpu_thread_pool_wait_microsecs = cpu_start.duration_since(warmup_end);
                let span = info_span!("tantivy_search");
                let _span_guard = span.enter();
                // Our search execution has been scheduled, let's check if we can improve the
                // request based on the results of the preceding searches
                let Some(simplified_search_request) =
                    simplify_search_request(search_request, &split_clone, &ctx_clone.split_filter)
                else {
                    leaf_search_state_guard.set_state(SplitSearchState::PrunedAfterWarmup);
                    return Ok(None);
                };
                collector.update_search_param(&simplified_search_request);
                let mut leaf_search_response: LeafSearchResponse =
                    if is_metadata_count_request_with_ast(&query_ast, &simplified_search_request) {
                        get_leaf_resp_from_count(searcher.num_docs())
                    } else if collector.is_count_only() {
                        let count = query.count(&searcher).inspect_err(|_| {
                            leaf_search_state_guard.set_state(SplitSearchState::Error(
                                SplitSearchErrorKind::TantivySearch,
                            ))
                        })? as u64;
                        get_leaf_resp_from_count(count)
                    } else {
                        searcher.search(&query, &collector).inspect_err(|_| {
                            leaf_search_state_guard.set_state(SplitSearchState::Error(
                                SplitSearchErrorKind::TantivySearch,
                            ))
                        })?
                    };
                let (download_num_bytes, download_num_requests) =
                    download_counters_clone.snapshot();
                let split_stats = SplitResourceStats {
                    split_num_docs,
                    matched_num_docs: leaf_search_response.num_hits,
                    input_memory_bytes: warmup_size.as_u64(),
                    download_num_bytes,
                    download_num_requests,
                    wait_for_search_permit_microsecs: wait_for_search_permit.as_micros() as u64,
                    warmup_microsecs: warmup_duration.as_micros() as u64,
                    wait_for_cpu_pool_microsecs: (precheck_wait + cpu_thread_pool_wait_microsecs)
                        .as_micros() as u64,
                    cpu_search_microsecs: (precheck_cpu + cpu_start.elapsed()).as_micros() as u64,
                };
                leaf_search_response.resource_stats =
                    Some(leaf_resource_stats_for_split(split_stats));
                leaf_search_state_guard.set_state(SplitSearchState::Success);
                Result::<_, TantivyError>::Ok(Some((
                    simplified_search_request,
                    leaf_search_response,
                )))
            })
            .await
            .map_err(|_| {
                crate::SearchError::Internal(format!("leaf search panicked. split={split_id}"))
            })??;

    // Let's cache this result in the partial result cache.
    let Some((leaf_search_req, leaf_search_resp)) = search_request_and_result else {
        return Ok(None);
    };
    // We save our result in the cache.
    ctx.searcher_context
        .leaf_search_cache
        .put(split, leaf_search_req, leaf_search_resp.clone());
    Ok(Some(leaf_search_resp))
}

/// Rewrite a request removing parts which incur additional download or computation with no
/// effect.
///
/// This include things such as sorting result by a field or _score when no document is requested,
/// or applying date range when the range covers the entire split.
pub(crate) fn rewrite_request(
    search_request: &mut SearchRequest,
    split: &SplitIdAndFooterOffsets,
    timestamp_field: Option<&str>,
) {
    if search_request.max_hits == 0 {
        search_request.sort_fields = Vec::new();
    }
    if let Some(timestamp_field) = timestamp_field {
        normalize_timestamp_range(search_request, split, timestamp_field);
    }
    rewrite_aggregation(search_request);
    // we add a top level cache node when search_after is set, this won't help for this query (which
    // is the 2nd in its series), but should speedup every other request that comes after
    if search_request.search_after.is_some() {
        add_top_cache_node(search_request)
    }
}

fn add_top_cache_node(search_request: &mut SearchRequest) {
    let Ok(query_ast) = serde_json::from_str(search_request.query_ast.as_str()) else {
        // an error will get raised a bit after anyway
        return;
    };
    let new_ast: QueryAst = CacheNode::new(query_ast).into();
    search_request.query_ast = serde_json::to_string(&new_ast).unwrap();
}

/// Rewrite aggregation to make them easier to cache
///
/// This is only valid for options which are handled while merging results, which is
/// mostly `extended_bounds`.
fn rewrite_aggregation(search_request: &mut SearchRequest) {
    if let Some(aggregation) = &search_request.aggregation_request {
        let Ok(QuickwitAggregations::TantivyAggregations(mut aggregations)) =
            serde_json::from_str(aggregation)
        else {
            return;
        };
        let modified_something = visit_aggregation_mut(&mut aggregations, &|aggregation_variant| {
            match aggregation_variant {
                // we take() away the extended bounds, and record we did something
                AggregationVariants::Histogram(histogram) => {
                    histogram.extended_bounds.take().is_some()
                }
                AggregationVariants::DateHistogram(histogram) => {
                    histogram.extended_bounds.take().is_some()
                }
                _ => false,
            }
        });
        if modified_something {
            // it's fine to put a (Tantivy)Aggregations and not a QuickwitAggregations because
            // the former is an serde-untagged variant of the later
            search_request.aggregation_request =
                Some(serde_json::to_string(&aggregations).expect("serializing should never fail"));
        }
    }
}

// this is a rather limited visitor, but enough to do the job
fn visit_aggregation_mut(
    aggregations: &mut Aggregations,
    callback: &impl Fn(&mut AggregationVariants) -> bool,
) -> bool {
    let mut modified_something = false;
    for aggregation in aggregations.values_mut() {
        modified_something |= callback(&mut aggregation.agg);
        modified_something |= visit_aggregation_mut(&mut aggregation.sub_aggregation, callback);
    }
    modified_something
}

// returns the max of left and right, that isn't unbounded. Useful for making
// the intersection of lower bound of ranges
fn max_bound<T: Ord + Copy>(left: Bound<T>, right: Bound<T>) -> Bound<T> {
    use Bound::*;
    match (left, right) {
        (Unbounded, right) => right,
        (left, Unbounded) => left,
        (Included(left), Included(right)) => Included(left.max(right)),
        (Excluded(left), Excluded(right)) => Excluded(left.max(right)),
        (excluded_total @ Excluded(excluded), included_total @ Included(included)) => {
            if included > excluded {
                included_total
            } else {
                excluded_total
            }
        }
        (included_total @ Included(included), excluded_total @ Excluded(excluded)) => {
            if included > excluded {
                included_total
            } else {
                excluded_total
            }
        }
    }
}

// returns the min of left and right, that isn't unbounded. Useful for making
// the intersection of upper bound of ranges
fn min_bound<T: Ord + Copy>(left: Bound<T>, right: Bound<T>) -> Bound<T> {
    use Bound::*;
    match (left, right) {
        (Unbounded, right) => right,
        (left, Unbounded) => left,
        (Included(left), Included(right)) => Included(left.min(right)),
        (Excluded(left), Excluded(right)) => Excluded(left.min(right)),
        (excluded_total @ Excluded(excluded), included_total @ Included(included)) => {
            if included < excluded {
                included_total
            } else {
                excluded_total
            }
        }
        (included_total @ Included(included), excluded_total @ Excluded(excluded)) => {
            if included < excluded {
                included_total
            } else {
                excluded_total
            }
        }
    }
}

/// Returns whether the timestamp range covers the entire split.
fn normalize_timestamp_range(
    search_request: &mut SearchRequest,
    split: &SplitIdAndFooterOffsets,
    timestamp_field: &str,
) -> bool {
    let Ok(query_ast) = serde_json::from_str(search_request.query_ast.as_str()) else {
        // an error will get raised a bit after anyway
        return false;
    };

    let start_timestamp = search_request
        .start_timestamp
        .map(DateTime::from_timestamp_secs)
        .map(Bound::Included)
        .unwrap_or(Bound::Unbounded);
    let end_timestamp = search_request
        .end_timestamp
        .map(DateTime::from_timestamp_secs)
        .map(Bound::Excluded)
        .unwrap_or(Bound::Unbounded);

    let mut visitor = RemoveTimestampRange {
        timestamp_field,
        start_timestamp,
        end_timestamp,
    };
    let mut new_ast = visitor
        .transform(query_ast)
        .expect("can't fail unwrapping Infallible")
        .unwrap_or(QueryAst::MatchAll);
    let is_time_bounded =
        visitor.start_timestamp != Bound::Unbounded || visitor.end_timestamp != Bound::Unbounded;

    // Overflowing split bounds cannot prove a timestamp filter redundant.
    let final_start_timestamp = match (
        visitor.start_timestamp,
        split
            .timestamp_start
            .and_then(|timestamp| timestamp.checked_mul(1_000_000_000))
            .map(DateTime::from_timestamp_nanos),
    ) {
        (Bound::Included(query_ts), Some(split_ts)) => {
            if query_ts > split_ts {
                Bound::Included(query_ts)
            } else {
                Bound::Unbounded
            }
        }
        (Bound::Excluded(query_ts), Some(split_ts)) => {
            if query_ts >= split_ts {
                Bound::Excluded(query_ts)
            } else {
                Bound::Unbounded
            }
        }
        (Bound::Unbounded, Some(_)) => Bound::Unbounded,
        (query_bound, None) => query_bound,
    };
    // Add one second to turn the inclusive metadata end into an exclusive bound.
    let split_end_exclusive = split
        .timestamp_end
        .and_then(|timestamp| timestamp.checked_add(1))
        .and_then(|timestamp| timestamp.checked_mul(1_000_000_000))
        .map(DateTime::from_timestamp_nanos);
    let final_end_timestamp = match (visitor.end_timestamp, split_end_exclusive) {
        (
            query_bound @ (Bound::Included(query_ts) | Bound::Excluded(query_ts)),
            Some(split_end_exclusive),
        ) => {
            if query_ts < split_end_exclusive {
                query_bound
            } else {
                Bound::Unbounded
            }
        }
        (Bound::Unbounded, Some(_)) => Bound::Unbounded,
        (query_bound, None) => query_bound,
    };
    if is_time_bounded && !matches!(&new_ast, QueryAst::MatchAll | QueryAst::MatchNone) {
        new_ast = BoolQuery {
            must: vec![QueryAst::from(CacheNode::new(new_ast))],
            ..Default::default()
        }
        .into();
    }

    if final_start_timestamp != Bound::Unbounded || final_end_timestamp != Bound::Unbounded {
        let time_range = QueryAst::from(RangeQuery {
            field: timestamp_field.to_string(),
            lower_bound: final_start_timestamp.map(|bound| bound.into_timestamp_nanos().into()),
            upper_bound: final_end_timestamp.map(|bound| bound.into_timestamp_nanos().into()),
        });
        new_ast = if let QueryAst::Bool(mut bool_query) = new_ast {
            if bool_query.must.is_empty()
                && bool_query.filter.is_empty()
                && !bool_query.should.is_empty()
            {
                // we can't simply add a filter if we have some should but no must/filter. We must
                // add a new layer of bool query
                BoolQuery {
                    must: vec![bool_query.into()],
                    filter: vec![time_range],
                    ..Default::default()
                }
                .into()
            } else {
                bool_query.filter.push(time_range);
                QueryAst::Bool(bool_query)
            }
        } else {
            BoolQuery {
                must: vec![new_ast],
                filter: vec![time_range],
                ..Default::default()
            }
            .into()
        };
    }

    search_request.query_ast = serde_json::to_string(&new_ast).unwrap();
    search_request.start_timestamp = None;
    search_request.end_timestamp = None;
    final_start_timestamp == Bound::Unbounded && final_end_timestamp == Bound::Unbounded
}

/// Remove all `must` and `filter timestamp ranges, and summarize them
#[derive(Debug, Clone)]
struct RemoveTimestampRange<'a> {
    timestamp_field: &'a str,
    start_timestamp: Bound<DateTime>,
    end_timestamp: Bound<DateTime>,
}

impl RemoveTimestampRange<'_> {
    fn update_start_timestamp(
        &mut self,
        lower_bound: &quickwit_query::JsonLiteral,
        included: bool,
    ) {
        use quickwit_query::InterpretUserInput;
        let Some(lower_bound) = DateTime::interpret_json(lower_bound) else {
            // we shouldn't be able to get here, we would have errored much earlier in root search
            warn!("unparsable time bound in leaf search: {lower_bound:?}");
            return;
        };
        let bound = if included {
            Bound::Included(lower_bound)
        } else {
            Bound::Excluded(lower_bound)
        };

        self.start_timestamp = max_bound(self.start_timestamp, bound);
    }

    fn update_end_timestamp(&mut self, upper_bound: &quickwit_query::JsonLiteral, included: bool) {
        use quickwit_query::InterpretUserInput;
        let Some(upper_bound) = DateTime::interpret_json(upper_bound) else {
            // we shouldn't be able to get here, we would have errored much earlier in root search
            warn!("unparsable time bound in leaf search: {upper_bound:?}");
            return;
        };
        let bound = if included {
            Bound::Included(upper_bound)
        } else {
            Bound::Excluded(upper_bound)
        };

        self.end_timestamp = min_bound(self.end_timestamp, bound);
    }
}

impl QueryAstTransformer for RemoveTimestampRange<'_> {
    type Err = std::convert::Infallible;

    fn transform_bool(&mut self, mut bool_query: BoolQuery) -> Result<Option<QueryAst>, Self::Err> {
        // we only want to visit sub-queries which are strict (positive) requirements
        bool_query.must = bool_query
            .must
            .into_iter()
            .filter_map(|query_ast| self.transform(query_ast).transpose())
            .collect::<Result<Vec<_>, _>>()?;
        bool_query.filter = bool_query
            .filter
            .into_iter()
            .filter_map(|query_ast| self.transform(query_ast).transpose())
            .collect::<Result<Vec<_>, _>>()?;

        if bool_query
            .must
            .iter()
            .chain(&bool_query.filter)
            .any(|query_ast| matches!(query_ast, QueryAst::MatchNone))
        {
            return Ok(Some(QueryAst::MatchNone));
        }
        let only_matches_all = bool_query
            .must
            .iter()
            .chain(&bool_query.filter)
            .all(|query_ast| matches!(query_ast, QueryAst::MatchAll));
        if only_matches_all
            && bool_query.should.is_empty()
            && bool_query.must_not.is_empty()
            && bool_query.minimum_should_match.unwrap_or(0) == 0
        {
            return Ok(Some(QueryAst::MatchAll));
        }

        Ok(Some(QueryAst::Bool(bool_query)))
    }

    fn transform_range(&mut self, range_query: RangeQuery) -> Result<Option<QueryAst>, Self::Err> {
        if range_query.field == self.timestamp_field {
            match range_query.lower_bound {
                Bound::Included(lower_bound) => {
                    self.update_start_timestamp(&lower_bound, true);
                }
                Bound::Excluded(lower_bound) => {
                    self.update_start_timestamp(&lower_bound, false);
                }
                Bound::Unbounded => (),
            };

            match range_query.upper_bound {
                Bound::Included(upper_bound) => {
                    self.update_end_timestamp(&upper_bound, true);
                }
                Bound::Excluded(upper_bound) => {
                    self.update_end_timestamp(&upper_bound, false);
                }
                Bound::Unbounded => (),
            };

            Ok(Some(QueryAst::MatchAll))
        } else {
            Ok(Some(range_query.into()))
        }
    }

    fn transform_term(&mut self, term_query: TermQuery) -> Result<Option<QueryAst>, Self::Err> {
        // TODO we could remove query bounds, this point query surely is more precise, and it
        // doesn't require loading a fastfield
        Ok(Some(QueryAst::Term(term_query)))
    }
}

/// Checks if request is a simple all query.
/// Simple in this case would still including sorting
fn is_simple_all_query(search_request: &SearchRequest) -> bool {
    if search_request.aggregation_request.is_some() {
        return false;
    }

    if search_request.search_after.is_some() {
        return false;
    }

    // TODO: Update the logic to handle start_timestamp end_timestamp ranges
    if search_request.start_timestamp.is_some() || search_request.end_timestamp.is_some() {
        return false;
    }

    let Ok(query_ast) = serde_json::from_str(&search_request.query_ast) else {
        return false;
    };

    matches!(query_ast, QueryAst::MatchAll)
}

#[derive(Debug, Clone)]
enum CanSplitDoBetter {
    Uninformative,
    SplitIdHigher(Option<String>),
    SplitTimestampHigher {
        timestamp: Option<i64>,
        // Keep hits from one mature split even when newer splits fill the top-k.
        split_id_excluded_from_pruning: Option<String>,
    },
    SplitTimestampLower(Option<i64>),
    FindTraceIdsAggregation(Option<i64>),
}

impl CanSplitDoBetter {
    /// Create a CanSplitDoBetter from a SearchRequest
    fn from_request(request: &SearchRequest, timestamp_field_name: Option<&str>) -> Self {
        if request.max_hits == 0
            && let Some(aggregation) = &request.aggregation_request
            && let Ok(crate::QuickwitAggregations::FindTraceIdsAggregation(find_trace_aggregation)) =
                serde_json::from_str(aggregation)
            && Some(find_trace_aggregation.span_timestamp_field_name.as_str())
                == timestamp_field_name
        {
            return CanSplitDoBetter::FindTraceIdsAggregation(None);
        }

        if request.sort_fields.is_empty() {
            CanSplitDoBetter::SplitIdHigher(None)
        } else if let Some((sort_by, timestamp_field)) =
            request.sort_fields.first().zip(timestamp_field_name)
        {
            if sort_by.field_name == timestamp_field {
                if sort_by.sort_order() == SortOrder::Desc {
                    CanSplitDoBetter::SplitTimestampHigher {
                        timestamp: None,
                        split_id_excluded_from_pruning: None,
                    }
                } else {
                    CanSplitDoBetter::SplitTimestampLower(None)
                }
            } else {
                CanSplitDoBetter::Uninformative
            }
        } else {
            CanSplitDoBetter::Uninformative
        }
    }

    /// Optimize the order in which splits will get processed based on how it can skip the most
    /// splits.
    ///
    /// The leaf search code contains some logic that makes it possible to skip entire splits
    /// when we are confident they won't make it into top K.
    /// To make this optimization as potent as possible, we sort the splits so that the first splits
    /// are the most likely to fill our Top K.
    /// In the future, as split get more metadata per column, we may be able to do this more than
    /// just for timestamp and "unsorted" request.
    fn optimize_split_order(&self, splits: &mut [SplitIdAndFooterOffsets]) {
        match self {
            CanSplitDoBetter::SplitIdHigher(_) => {
                splits.sort_unstable_by(|a, b| b.split_id.cmp(&a.split_id))
            }
            CanSplitDoBetter::SplitTimestampHigher { .. }
            | CanSplitDoBetter::FindTraceIdsAggregation(_) => {
                splits.sort_unstable_by_key(|split| std::cmp::Reverse(split.timestamp_end()))
            }
            CanSplitDoBetter::SplitTimestampLower(_) => {
                splits.sort_unstable_by_key(|split| split.timestamp_start())
            }
            CanSplitDoBetter::Uninformative => (),
        }
    }

    /// This function tries to detect upfront which splits contain the top n hits and convert other
    /// split searches to count only searches. It also optimizes split order.
    ///
    /// Returns the search_requests with their split.
    fn optimize(
        &self,
        request: &SearchRequest,
        mut splits: Vec<SplitIdAndFooterOffsets>,
    ) -> Result<Vec<(SplitIdAndFooterOffsets, SearchRequest)>, SearchError> {
        self.optimize_split_order(&mut splits);

        if !is_simple_all_query(request) {
            // no optimization opportunity here.
            return Ok(splits
                .into_iter()
                .map(|split| (split, (*request).clone()))
                .collect::<Vec<_>>());
        }

        let num_requested_docs = request.start_offset + request.max_hits;

        // Calculate the number of splits which are guaranteed to deliver enough documents.
        let min_required_splits = splits
            .iter()
            .map(|split| split.num_docs)
            // computing the partial sum
            .scan(0u64, |partial_sum: &mut u64, num_docs_in_split: u64| {
                *partial_sum += num_docs_in_split;
                Some(*partial_sum)
            })
            .take_while(|partial_sum| *partial_sum < num_requested_docs)
            .count()
            + 1;

        // TODO: we maybe want here some deduplication + Cow logic
        let mut split_with_req = splits
            .into_iter()
            .map(|split| (split, (*request).clone()))
            .collect::<Vec<_>>();

        // reuse the detected sort order in split_filter
        // we want to detect cases where we can convert some split queries to count only queries
        match self {
            CanSplitDoBetter::SplitIdHigher(_) => {
                // In this case there is no sort order, we order by split id.
                // If the first split has enough documents, we can convert the other queries to
                // count only queries
                for (_split, request) in split_with_req.iter_mut().skip(min_required_splits) {
                    disable_search_request_hits(request);
                }
            }
            CanSplitDoBetter::Uninformative => {}
            CanSplitDoBetter::SplitTimestampLower(_) => {
                // We order by timestamp asc. split_with_req is sorted by timestamp_start.
                //
                // If we know that some splits will deliver enough documents, we can convert the
                // others to count only queries.
                // Since we only have start and end ranges and don't know the distribution we make
                // sure the splits dont' overlap, since the distribution of two
                // splits could be like this (dot is a timestamp doc on a x axis), for top 2
                // queries.
                // ```
                // [.          .] Split1 has enough docs, but last doc is not in top 2
                //           [..         .] Split2 first doc is in top2
                // ```
                // Let's get the biggest timestamp_end of the first num_splits splits
                let biggest_end_timestamp = split_with_req
                    .iter()
                    .take(min_required_splits)
                    .map(|(split, _)| split.timestamp_end())
                    .max()
                    // if min_required_splits is 0, we choose a value that disables all splits
                    .unwrap_or(i64::MIN);
                for (split, request) in split_with_req.iter_mut().skip(min_required_splits) {
                    if split.timestamp_start() > biggest_end_timestamp {
                        disable_search_request_hits(request);
                    }
                }
            }
            CanSplitDoBetter::SplitTimestampHigher { .. } => {
                // We order by timestamp desc. split_with_req is sorted by timestamp_end desc.
                //
                // We have the number of splits we need to search to get enough docs, now we need to
                // find the splits that don't overlap.
                //
                // Let's get the smallest timestamp_start of the first num_splits splits
                let smallest_start_timestamp = split_with_req
                    .iter()
                    .take(min_required_splits)
                    .map(|(split, _)| split.timestamp_start())
                    .min()
                    // if min_required_splits is 0, we choose a value that disables all splits
                    .unwrap_or(i64::MAX);
                for (split, request) in split_with_req.iter_mut().skip(min_required_splits) {
                    if split.timestamp_end() < smallest_start_timestamp {
                        disable_search_request_hits(request);
                    }
                }
            }
            CanSplitDoBetter::FindTraceIdsAggregation(_) => {}
        }

        Ok(split_with_req)
    }

    /// Returns whether to collect hits from this split to improve the current results or cache
    /// them for later queries.
    fn should_collect_hits(&self, split: &SplitIdAndFooterOffsets) -> bool {
        match self {
            CanSplitDoBetter::SplitIdHigher(Some(split_id)) => split.split_id >= *split_id,
            CanSplitDoBetter::SplitTimestampHigher {
                timestamp: Some(timestamp),
                split_id_excluded_from_pruning,
            } => {
                split_id_excluded_from_pruning.as_ref() == Some(&split.split_id)
                    || split.timestamp_end() >= *timestamp
            }
            CanSplitDoBetter::FindTraceIdsAggregation(Some(timestamp)) => {
                split.timestamp_end() >= *timestamp
            }
            CanSplitDoBetter::SplitTimestampLower(Some(timestamp)) => {
                split.timestamp_start() <= *timestamp
            }
            _ => true,
        }
    }

    /// Record the new worst-of-the-top document, that is, the document which would first be
    /// evicted from the list of best documents, if a better document was found. Only call this
    /// function if you have at least max_hits documents already.
    fn record_new_worst_hit(&mut self, hit: &PartialHit) {
        match self {
            CanSplitDoBetter::Uninformative => (),
            CanSplitDoBetter::SplitIdHigher(split_id) => *split_id = Some(hit.split_id.clone()),
            CanSplitDoBetter::SplitTimestampHigher { timestamp, .. }
            | CanSplitDoBetter::FindTraceIdsAggregation(timestamp) => {
                if let Some(SortValue::I64(timestamp_ns)) = hit.sort_value() {
                    // if we get a timestamp of, says 1.5s, we need to check up to 2s to make
                    // sure we don't throw away something like 1.2s, so we should round up while
                    // dividing.
                    *timestamp = Some(quickwit_common::div_ceil(timestamp_ns, 1_000_000_000));
                }
            }
            CanSplitDoBetter::SplitTimestampLower(timestamp) => {
                if let Some(SortValue::I64(timestamp_ns)) = hit.sort_value() {
                    // if we get a timestamp of, says 1.5s, we need to check down to 1s to make
                    // sure we don't throw away something like 1.7s, so we should truncate,
                    // which is the default behavior of division
                    let timestamp_s = timestamp_ns / 1_000_000_000;
                    *timestamp = Some(timestamp_s);
                }
            }
        }
    }
}

/// Searches multiple splits, potentially in multiple indexes, sitting on different storages and
/// having different doc mappings.
#[instrument(skip_all, fields(index = ?leaf_search_request.search_request.as_ref().unwrap().index_id_patterns))]
pub async fn multi_index_leaf_search(
    searcher_context: Arc<SearcherContext>,
    leaf_search_request: LeafSearchRequest,
    storage_resolver: StorageResolver,
) -> Result<LeafSearchResponse, SearchError> {
    let leaf_start = Instant::now();
    let search_request: Arc<SearchRequest> = leaf_search_request
        .search_request
        .ok_or_else(|| SearchError::Internal("no search request".to_string()))?
        .into();

    let doc_mappers: Vec<Arc<DocMapper>> = leaf_search_request
        .doc_mappers
        .iter()
        .map(|doc_mapper| deserialize_doc_mapper(doc_mapper))
        .collect::<crate::Result<_>>()?;

    // TODO: to avoid lockstep, we should pull up the future creation over the list of split ids
    // and have the semaphore on this level.
    // This will lower resource consumption due to less in-flight futures and avoid contention.
    // It also allows passing early exit conditions between indices.
    //
    // It is a little bit tricky how to handle which is now the incremental_merge_collector, one
    // per index, e.g. when to merge results and how to avoid lock contention.
    let mut leaf_request_futures = JoinSet::new();
    for leaf_search_request_ref in leaf_search_request.leaf_requests.into_iter() {
        let index_uri = quickwit_common::uri::Uri::from_str(
            leaf_search_request
                .index_uris
                .get(leaf_search_request_ref.index_uri_ord as usize)
                .ok_or_else(|| {
                    SearchError::Internal(format!(
                        "Received incorrect request, index_uri_ord out of bounds: {}",
                        leaf_search_request_ref.index_uri_ord
                    ))
                })?,
        )?;
        let doc_mapper = doc_mappers
            .get(leaf_search_request_ref.doc_mapper_ord as usize)
            .ok_or_else(|| {
                SearchError::Internal(format!(
                    "Received incorrect request, doc_mapper_ord out of bounds: {}",
                    leaf_search_request_ref.doc_mapper_ord
                ))
            })?
            .clone();

        let storage_resolver = storage_resolver.clone();
        let searcher_context = searcher_context.clone();
        let search_request = search_request.clone();

        leaf_request_futures.spawn(
            async move {
                let storage = storage_resolver.resolve(&index_uri).await?;
                single_doc_mapping_leaf_search(
                    searcher_context,
                    search_request,
                    storage,
                    leaf_search_request_ref.split_offsets,
                    doc_mapper,
                )
                .await
            }
            .instrument(Span::current()),
        );
    }

    // Creates a collector which merges responses into one
    let merge_collector =
        make_merge_collector(&search_request, searcher_context.get_aggregation_limits())?;
    let mut incremental_merge_collector = IncrementalCollector::new(merge_collector);

    while let Some(leaf_response_join_result) = leaf_request_futures.join_next().await {
        // abort the search on join errors
        let leaf_response_result = leaf_response_join_result?;
        match leaf_response_result {
            Ok(leaf_response) => {
                incremental_merge_collector.add_result(leaf_response)?;
            }
            Err(err) => {
                incremental_merge_collector.add_failed_split(SplitSearchError {
                    split_id: "unknown".to_string(),
                    error: format!("{err}"),
                    retryable_error: true,
                });
            }
        }
    }

    let mut leaf_search_response: LeafSearchResponse = crate::search_thread_pool()
        .run_cpu_intensive_with_priority(Priority::High, || {
            incremental_merge_collector
                .finalize()
                .map_err(SearchError::from)
        })
        .instrument(info_span!("incremental_merge_finalize"))
        .await
        .context("failed to merge split search responses")??;
    let wall_time_microsecs = leaf_start.elapsed().as_micros() as u64;
    let search_pool_cpu_threads = crate::search_thread_pool().num_threads() as u64;
    let resource_stats = leaf_search_response
        .resource_stats
        .get_or_insert_with(LeafResourceStats::default);
    resource_stats.wall_time_microsecs = wall_time_microsecs;
    resource_stats.search_pool_cpu_threads = search_pool_cpu_threads;
    Ok(leaf_search_response)
}

/// Optimizes the search_request based on CanSplitDoBetter
/// Returns None if the search request does nothing can be skipped.
#[must_use]
fn simplify_search_request(
    mut search_request: SearchRequest,
    split: &SplitIdAndFooterOffsets,
    split_filter_lock: &Arc<RwLock<CanSplitDoBetter>>,
) -> Option<SearchRequest> {
    let should_collect_hits: bool;
    let is_trace_req: bool;
    {
        let split_filter_guard = split_filter_lock.read().unwrap();
        should_collect_hits = split_filter_guard.should_collect_hits(split);
        // The info is originally from the search_request.aggregation as a string (yes we need to
        // clean this eventually). We don't want to parse it again, so we use the
        // split_filter variant to get that info.
        is_trace_req = matches!(
            &*split_filter_guard,
            &CanSplitDoBetter::FindTraceIdsAggregation(_)
        );
    }
    if !should_collect_hits {
        disable_search_request_hits(&mut search_request);
    }
    if is_trace_req {
        return Some(search_request);
    }
    if search_request.max_hits > 0 {
        return Some(search_request);
    }
    if search_request.aggregation_request.is_some() {
        return Some(search_request);
    }
    if search_request.count_hits() == CountHits::CountAll {
        return Some(search_request);
    }
    None
}

/// Alter the search request so it does not return any docs.
///
/// This is usually done since it cannot provide better hits results than existing fetched results.
fn disable_search_request_hits(search_request: &mut SearchRequest) {
    search_request.max_hits = 0;
    search_request.start_offset = 0;
    search_request.sort_fields.clear();
    search_request.search_after = None;
}

/// Searches multiple splits for a specific index and a single doc mapping
/// Offloads splits to Lambda invocations, distributing them across batches
/// balanced by document count. Each batch is invoked independently; a failure
/// in one batch does not affect others.
async fn run_offloaded_search_tasks(
    searcher_context: &SearcherContext,
    search_request: &SearchRequest,
    doc_mapper: &DocMapper,
    index_uri: Uri,
    splits_with_requests: Vec<(SplitIdAndFooterOffsets, SearchRequest)>,
    incremental_merge_collector: &Mutex<IncrementalCollector>,
) -> Result<(), SearchError> {
    if splits_with_requests.is_empty() {
        return Ok(());
    }

    info!(
        num_offloaded_splits = splits_with_requests.len(),
        "offloading to lambda"
    );

    let lambda_invoker = searcher_context.lambda_invoker.as_ref().expect(
        "did not receive enough permit futures despite not having any lambda invoker to offload to",
    );
    let lambda_config = searcher_context.searcher_config.lambda.as_ref().unwrap();

    let doc_mapper_str = serde_json::to_string(doc_mapper)
        .map_err(|err| SearchError::Internal(format!("failed to serialize doc mapper: {err}")))?;

    // Build a lookup so we can match lambda results (tagged by split_id) back to the
    // split metadata and per-split SearchRequest needed for caching.
    let mut split_lookup: HashMap<String, (SplitIdAndFooterOffsets, SearchRequest)> =
        HashMap::with_capacity(splits_with_requests.len());
    let splits: Vec<SplitIdAndFooterOffsets> = splits_with_requests
        .into_iter()
        .map(|(split, search_req)| {
            split_lookup.insert(split.split_id.clone(), (split.clone(), search_req));
            split
        })
        .collect();

    // Totals across every split dispatched to lambda (success + failure).
    // These land authoritatively in the merged `LeafResourceStats` via a
    // single synthetic injection at the end of this function. Per-split
    // success contributions are added inline through each lambda response's
    // own `resource_stats`.
    let lambda_num_splits: u64 = splits.len() as u64;
    let lambda_num_docs: u64 = splits.iter().map(|split| split.num_docs).sum();

    let batches: Vec<Vec<SplitIdAndFooterOffsets>> = greedy_batch_split(
        splits,
        |split| split.num_docs,
        lambda_config.max_splits_per_invocation,
    );

    let mut lambda_tasks_joinset = JoinSet::new();
    for batch in batches {
        let batch_split_ids: Vec<String> =
            batch.iter().map(|split| split.split_id.clone()).collect();
        let leaf_request = LeafSearchRequest {
            // Note this is not the split-specific rewritten request, we ship the main request,
            // and the leaf will apply the split specific rewrite on its own.
            search_request: Some(search_request.clone()),
            doc_mappers: vec![doc_mapper_str.clone()],
            index_uris: vec![index_uri.as_str().to_string()], //< careful here. Calling to_string() directly would return a redacted uri.
            leaf_requests: vec![quickwit_proto::search::LeafRequestRef {
                index_uri_ord: 0,
                doc_mapper_ord: 0,
                split_offsets: batch,
            }],
        };
        let invoker = lambda_invoker.clone();
        lambda_tasks_joinset.spawn(
            async move {
                (
                    batch_split_ids,
                    invoker.invoke_leaf_search(leaf_request).await,
                )
            }
            .in_current_span(),
        );
    }

    while let Some(join_res) = lambda_tasks_joinset.join_next().await {
        let Ok((batch_split_ids, result)) = join_res else {
            error!("lambda join error");
            return Err(SearchError::Internal("lambda join error".to_string()));
        };
        match result {
            Ok(split_results) => {
                let mut locked = incremental_merge_collector.lock().unwrap();
                for split_result in split_results {
                    match split_result.outcome {
                        Some(Outcome::Response(response)) => {
                            let response = *response;
                            if let Some((split_info, single_split_search_req)) =
                                split_lookup.remove(&split_result.split_id)
                            {
                                // We use the single_split_search_req to perform the search
                                searcher_context.leaf_search_cache.put(
                                    split_info,
                                    single_split_search_req,
                                    response.clone(),
                                );
                            }
                            if let Err(err) = locked.add_result(response) {
                                error!(error = %err, "failed to add lambda result to collector");
                            }
                        }
                        Some(Outcome::Error(error_msg)) => {
                            locked.add_failed_split(SplitSearchError {
                                split_id: split_result.split_id,
                                error: format!("lambda split error: {error_msg}"),
                                retryable_error: true,
                            });
                        }
                        None => {
                            locked.add_failed_split(SplitSearchError {
                                split_id: split_result.split_id,
                                error: "lambda returned empty outcome".to_string(),
                                retryable_error: true,
                            });
                        }
                    }
                }
            }
            Err(err) => {
                // Transport-level failure: the Lambda invocation itself failed.
                // Mark all splits in this batch as failed.
                error!(
                    error = %err,
                    num_splits = batch_split_ids.len(),
                    "lambda invocation failed for batch"
                );
                let mut locked = incremental_merge_collector.lock().unwrap();
                for split_id in batch_split_ids {
                    locked.add_failed_split(SplitSearchError {
                        split_id,
                        error: format!("lambda invocation error: {err}"),
                        retryable_error: true,
                    });
                }
            }
        }
    }

    // Record the dispatch totals (every split offloaded, regardless of
    // outcome). The per-split lambda responses only contribute to
    // `lambda_success_*`; this call is the authoritative source for
    // `lambda_num_*`.
    incremental_merge_collector
        .lock()
        .unwrap()
        .add_lambda_totals(lambda_num_splits, lambda_num_docs);

    Ok(())
}

struct LocalSearchTask {
    split: SplitIdAndFooterOffsets,
    search_request: SearchRequest,
    search_permit_future: SearchPermitFuture,
}

struct ScheduleSearchTaskResult {
    // The search permit futures associated to each local_search_task are
    // guaranteed to resolve in order.
    local_search_tasks: Vec<LocalSearchTask>,
    // The per-split SearchRequest (already rewritten by `rewrite_request()`) is preserved
    // so that lambda results can be cached with the correct cache key in `leaf_search_cache`.
    offloaded_search_tasks: Vec<(SplitIdAndFooterOffsets, SearchRequest)>,
}

/// Schedule search tasks, either:
/// - locally
/// - remotely on lambdas, if lambda are configured, and the number of tasks scheduled exceed the
///   offload threshold.
///
/// Query factors are computed once from the original request, before per-split rewrites.
async fn schedule_search_tasks(
    mut splits: Vec<(SplitIdAndFooterOffsets, SearchRequest)>,
    searcher_context: &SearcherContext,
    query_complexity_factor: f32,
    warmup_memory_factor: u64,
) -> ScheduleSearchTaskResult {
    let priority = splits
        .first()
        .map(|(_, search_request)| search_request.priority)
        .unwrap_or_default();
    let split_metadatas = splits
        .iter()
        .map(|(split, _)| {
            let memory_allocation = compute_initial_memory_allocation(
                split,
                searcher_context
                    .searcher_config
                    .warmup_single_split_initial_allocation,
            );
            // A split search can never reserve more than the per-split limit, which is also lower
            // or equal to the total budget (a reservation above it could never acquire a permit).
            let memory_allocation = ByteSize(memory_allocation.as_u64() * warmup_memory_factor)
                .min(
                    searcher_context
                        .searcher_config
                        .effective_warmup_single_split_max_allocation(),
                );
            let job_cost = compute_split_query_cost(split.num_docs, query_complexity_factor);
            crate::search_permit_provider::SplitSearchTaskMetadata {
                memory_allocation,
                job_cost,
            }
        })
        .collect();
    let task_metadata = crate::search_permit_provider::LeafSearchTaskMetadata {
        priority,
        splits: split_metadatas,
    };

    let offload_threshold: usize = if searcher_context.lambda_invoker.is_some()
        && let Some(lambda_config) = &searcher_context.searcher_config.lambda
    {
        lambda_config.offload_threshold
    } else {
        usize::MAX
    };

    let search_permit_futures = searcher_context
        .search_permit_provider
        .get_permits_with_offload(task_metadata, offload_threshold)
        .await;

    let splits_to_run_on_lambda: Vec<(SplitIdAndFooterOffsets, SearchRequest)> =
        splits.drain(search_permit_futures.len()..).collect();

    let splits_to_run_locally: Vec<LocalSearchTask> = splits
        .into_iter()
        .zip(search_permit_futures)
        .map(
            |((split, search_request), search_permit_future)| LocalSearchTask {
                split,
                search_request,
                search_permit_future,
            },
        )
        .collect();

    ScheduleSearchTaskResult {
        local_search_tasks: splits_to_run_locally,
        offloaded_search_tasks: splits_to_run_on_lambda,
    }
}

/// The leaf search collects all kind of information, and returns a set of
/// [PartialHit] candidates. The root will be in
/// charge to consolidate, identify the actual final top hits to display, and
/// fetch the actual documents to convert the partial hits into actual Hits.
pub async fn single_doc_mapping_leaf_search(
    searcher_context: Arc<SearcherContext>,
    request: Arc<SearchRequest>,
    index_storage: Arc<dyn Storage>,
    splits: Vec<SplitIdAndFooterOffsets>,
    doc_mapper: Arc<DocMapper>,
) -> Result<LeafSearchResponse, SearchError> {
    let num_docs: u64 = splits.iter().map(|split| split.num_docs).sum();
    let num_splits = splits.len();
    debug!(num_docs, num_splits, split_offsets = ?PrettySample::new(&splits, 5));

    // We simplify the request as much as possible.
    let mut split_filter: CanSplitDoBetter =
        CanSplitDoBetter::from_request(&request, doc_mapper.timestamp_field_name());
    let mut split_with_req: Vec<(SplitIdAndFooterOffsets, SearchRequest)> =
        split_filter.optimize(&request, splits)?;
    let keep_hits_from_one_mature_split =
        request.max_hits > 0 && searcher_context.leaf_search_cache.is_enabled();
    for (split, single_split_search_request) in &mut split_with_req {
        if keep_hits_from_one_mature_split
            && split.is_mature
            && let CanSplitDoBetter::SplitTimestampHigher {
                split_id_excluded_from_pruning,
                ..
            } = &mut split_filter
            && split_id_excluded_from_pruning.is_none()
        {
            let mut full_request = (*request).clone();
            let timestamp_field = doc_mapper.timestamp_field_name().expect("timestamp sort");
            if normalize_timestamp_range(&mut full_request, split, timestamp_field) {
                // Splits are newest first. Preserve one mature hit list whose cache key
                // survives a moving time window, including upfront match-all pruning.
                *split_id_excluded_from_pruning = Some(split.split_id.clone());
                *single_split_search_request = full_request;
            }
        }
        rewrite_request(
            single_split_search_request,
            split,
            doc_mapper.timestamp_field_name(),
        );
    }
    let split_filter_arc: Arc<RwLock<CanSplitDoBetter>> = Arc::new(RwLock::new(split_filter));

    let merge_collector =
        make_merge_collector(&request, searcher_context.get_aggregation_limits())?;
    let mut incremental_merge_collector = IncrementalCollector::new(merge_collector);

    let split_outcome_counters = Arc::new(SplitSearchOutcomeCounters::default());

    // Sort out the splits that are already in the partial result cache.
    let uncached_splits: Vec<(SplitIdAndFooterOffsets, SearchRequest)> =
        process_partial_result_cache(
            &searcher_context.leaf_search_cache,
            split_with_req,
            split_outcome_counters.clone(),
            &mut incremental_merge_collector,
        )
        .await?;
    // Cached hits can already rule out uncached splits before they start warming up.
    if let Some(last_hit) = incremental_merge_collector.peek_worst_hit() {
        split_filter_arc
            .write()
            .unwrap()
            .record_new_worst_hit(last_hit.as_ref());
    }
    let incremental_merge_collector_arc: Arc<Mutex<IncrementalCollector>> =
        Arc::new(Mutex::new(incremental_merge_collector));

    // Use the original request to compute query factors once.
    let query_cost = compute_query_cost(&request)?;

    // Determine which uncached splits to process locally vs offload.
    let ScheduleSearchTaskResult {
        local_search_tasks,
        offloaded_search_tasks,
    } = schedule_search_tasks(
        uncached_splits,
        &searcher_context,
        query_cost.complexity_factor,
        query_cost.warmup_memory_factor,
    )
    .await;

    let has_offloaded_tasks = !offloaded_search_tasks.is_empty();

    // Offload splits to Lambda.
    let run_offloaded_search_tasks_fut = run_offloaded_search_tasks(
        &searcher_context,
        &request,
        &doc_mapper,
        index_storage.uri().clone(),
        offloaded_search_tasks,
        &incremental_merge_collector_arc,
    );

    // Spawn local split search tasks.
    let leaf_search_context = Arc::new(LeafSearchContext {
        searcher_context: searcher_context.clone(),
        split_outcome_counters,
        incremental_merge_collector: incremental_merge_collector_arc.clone(),
        doc_mapper: doc_mapper.clone(),
        split_filter: split_filter_arc.clone(),
    });
    let run_local_search_tasks_fut = run_local_search_tasks(
        local_search_tasks,
        index_storage,
        split_filter_arc,
        leaf_search_context,
    );

    // Each path stores its own outcome on completion (offloaded → true,
    // local → false). The load after `tokio::join!` therefore observes the
    // value written by whichever future finished last: lambda was the
    // bottleneck iff the offloaded path is the last one to write.
    let offloaded_is_bottleneck = AtomicBool::new(false);
    let timed_local_fut = async {
        run_local_search_tasks_fut.await;
        offloaded_is_bottleneck.store(false, Ordering::Relaxed);
    };
    let timed_offloaded_fut = async {
        let result = run_offloaded_search_tasks_fut.await;
        offloaded_is_bottleneck.store(true, Ordering::Relaxed);
        result
    };
    let (offloaded_res, ()) = tokio::join!(timed_offloaded_fut, timed_local_fut);
    offloaded_res?;

    // We defensively ensure that lambda bottleneck is set to 0 if there were no lambdas.
    let lambda_bottleneck: u64 = if has_offloaded_tasks {
        u64::from(offloaded_is_bottleneck.load(Ordering::Relaxed))
    } else {
        0u64
    };

    // we can't use unwrap_or_clone because mutexes aren't Clone
    let incremental_merge_collector = match Arc::try_unwrap(incremental_merge_collector_arc) {
        Ok(filter_merger) => filter_merger.into_inner().unwrap(),
        Err(filter_merger) => filter_merger.lock().unwrap().clone(),
    };

    let leaf_search_response_result: tantivy::Result<LeafSearchResponse> =
        crate::search_thread_pool()
            .run_cpu_intensive_with_priority(Priority::High, || {
                incremental_merge_collector.finalize()
            })
            .instrument(info_span!("incremental_merge_intermediate"))
            .await
            .context("failed to merge split search responses: thread panicked")?;

    let mut leaf_search_response = leaf_search_response_result?;
    leaf_search_response
        .resource_stats
        .get_or_insert_default()
        .lambda_bottleneck = lambda_bottleneck;
    Ok(leaf_search_response)
}

async fn run_local_search_tasks(
    local_search_tasks: Vec<LocalSearchTask>,
    index_storage: Arc<dyn Storage + 'static>,
    split_filter_arc: Arc<RwLock<CanSplitDoBetter>>,
    leaf_search_context: Arc<LeafSearchContext>,
) {
    let mut split_search_joinset = JoinSet::new();
    let mut task_id_to_split_id_map = HashMap::with_capacity(local_search_tasks.len());

    for LocalSearchTask {
        split,
        search_request,
        search_permit_future,
    } in local_search_tasks
    {
        // Per-split span covering both the permit wait and the search, so each split is a
        // single subtree (wait + warmup + tantivy) rather than flat siblings.
        let split_span = info_span!(
            "leaf_search_single_split",
            split_id = split.split_id,
            num_docs = split.num_docs
        );
        let wait_span = info_span!(parent: &split_span, "acquire_leaf_search_single_split_permit");
        let leaf_split_search_permit = search_permit_future.instrument(wait_span).await;

        // We run simplify search request again: as we push split into the merge collector,
        // we may have discovered that we won't find any better candidates for top hits in this
        // split, in which case we can remove top hits collection.
        let Some(simplified_search_request) =
            simplify_search_request(search_request, &split, &split_filter_arc)
        else {
            let mut leaf_search_state_guard =
                SplitSearchStateGuard::new(leaf_search_context.split_outcome_counters.clone());
            leaf_search_state_guard.set_state(SplitSearchState::PrunedBeforeWarmup);
            continue;
        };
        let split_id = split.split_id.clone();
        let handle = split_search_joinset.spawn(
            leaf_search_single_split_wrapper(
                simplified_search_request,
                leaf_search_context.clone(),
                index_storage.clone(),
                split.clone(),
                leaf_split_search_permit,
            )
            .instrument(split_span),
        );
        task_id_to_split_id_map.insert(handle.id(), split_id);
    }

    // Await all local tasks.
    let mut split_search_join_errors: Vec<(String, JoinError)> = Vec::new();

    while let Some(leaf_search_join_result) = split_search_joinset.join_next().await {
        if let Err(join_error) = leaf_search_join_result {
            if join_error.is_cancelled() {
                continue;
            }
            let split_id = task_id_to_split_id_map.get(&join_error.id()).unwrap();
            if join_error.is_panic() {
                error!(split=%split_id, "leaf search task panicked");
            } else {
                error!(split=%split_id, "please report: leaf search was not cancelled, and could not extract panic. this should never happen");
            }
            split_search_join_errors.push((split_id.clone(), join_error));
        }
    }

    let mut incremental_merge_collector_lock = leaf_search_context
        .incremental_merge_collector
        .lock()
        .unwrap();
    for (split_id, split_search_join_error) in split_search_join_errors {
        incremental_merge_collector_lock.add_failed_split(SplitSearchError {
            split_id,
            error: SearchError::from(split_search_join_error).to_string(),
            retryable_error: true,
        });
    }

    debug!(split_outcome_counters=%leaf_search_context.split_outcome_counters, "leaf split search finished");
}

/// We identify the splits that are in the cache and append them to the incremental merge collector.
/// The (split, request) that are yet to be processed are returned.
async fn process_partial_result_cache(
    leaf_search_cache: &LeafSearchCache,
    split_with_req: Vec<(SplitIdAndFooterOffsets, SearchRequest)>,
    split_outcome_counters: Arc<SplitSearchOutcomeCounters>,
    incremental_merge_collector: &mut IncrementalCollector,
) -> Result<Vec<(SplitIdAndFooterOffsets, SearchRequest)>, SearchError> {
    let mut uncached_splits: Vec<(SplitIdAndFooterOffsets, SearchRequest)> =
        Vec::with_capacity(split_with_req.len());
    let mut cached_responses = stream::iter(split_with_req)
        .map(|(split, search_request)| async move {
            let cached_response = leaf_search_cache
                .get_async(split.clone(), search_request.clone())
                .await;
            ((split, search_request), cached_response)
        })
        .buffer_unordered(128);
    while let Some(((split, search_request), cached_response)) = cached_responses.next().await {
        if let Some(cached_response) = cached_response {
            let mut split_search_guard = SplitSearchStateGuard::new(split_outcome_counters.clone());
            split_search_guard.set_state(SplitSearchState::CacheHit);
            incremental_merge_collector.add_result(cached_response)?;
        } else {
            uncached_splits.push((split, search_request));
        }
    }
    Ok(uncached_splits)
}

#[derive(Copy, Clone)]
enum SplitSearchErrorKind {
    CreateReader,
    Warmup,
    TantivySearch,
    Panic,
}

#[derive(Copy, Clone)]
enum SplitSearchState {
    Start,
    CacheHit,
    PrunedBeforeWarmup,
    WarmUp,
    PrunedDuringWarmup,
    PrunedAfterWarmup,
    CpuQueue,
    Cpu,
    // Reserved for infrastructure and search-execution failures, not invalid user requests.
    Error(SplitSearchErrorKind),
    Success,
}

impl SplitSearchState {
    fn increment(self, counters: &SplitSearchOutcomeCounters) {
        match self {
            SplitSearchState::Start => counters.cancel_before_warmup.inc(),
            SplitSearchState::CacheHit => counters.cache_hit.inc(),
            SplitSearchState::PrunedBeforeWarmup => counters.pruned_before_warmup.inc(),
            SplitSearchState::WarmUp => counters.cancel_warmup.inc(),
            SplitSearchState::PrunedDuringWarmup => counters.pruned_during_warmup.inc(),
            SplitSearchState::PrunedAfterWarmup => counters.pruned_after_warmup.inc(),
            SplitSearchState::CpuQueue => counters.cancel_cpu_queue.inc(),
            SplitSearchState::Cpu => counters.cancel_cpu.inc(),
            SplitSearchState::Error(SplitSearchErrorKind::CreateReader) => {
                counters.error_create_reader.inc()
            }
            SplitSearchState::Error(SplitSearchErrorKind::Warmup) => counters.error_warmup.inc(),
            SplitSearchState::Error(SplitSearchErrorKind::TantivySearch) => {
                counters.error_tantivy_search.inc()
            }
            SplitSearchState::Error(SplitSearchErrorKind::Panic) => counters.error_panic.inc(),
            SplitSearchState::Success => counters.success.inc(),
        }
    }
}

impl Drop for SplitSearchStateGuard {
    fn drop(&mut self) {
        let state = if std::thread::panicking() {
            SplitSearchState::Error(SplitSearchErrorKind::Panic)
        } else {
            self.state
        };
        state.increment(&SPLIT_SEARCH_OUTCOME_TOTAL);
        state.increment(&self.local_split_search_outcome_counters);
    }
}

struct SplitSearchStateGuard {
    state: SplitSearchState,
    local_split_search_outcome_counters: Arc<SplitSearchOutcomeCounters>,
}

impl SplitSearchStateGuard {
    pub fn new(local_split_search_outcome_counters: Arc<SplitSearchOutcomeCounters>) -> Self {
        SplitSearchStateGuard {
            state: SplitSearchState::Start,
            local_split_search_outcome_counters,
        }
    }

    pub fn set_state(&mut self, state: SplitSearchState) {
        self.state = state;
    }
}

struct LeafSearchContext {
    searcher_context: Arc<SearcherContext>,
    split_outcome_counters: Arc<SplitSearchOutcomeCounters>,
    incremental_merge_collector: Arc<Mutex<IncrementalCollector>>,
    doc_mapper: Arc<DocMapper>,
    split_filter: Arc<RwLock<CanSplitDoBetter>>,
}

async fn leaf_search_single_split_wrapper(
    request: SearchRequest,
    ctx: Arc<LeafSearchContext>,
    index_storage: Arc<dyn Storage>,
    split: SplitIdAndFooterOffsets,
    mut search_permit: SearchPermit,
) {
    let timer = HistogramTimer::new(&LEAF_SEARCH_SPLIT_DURATION_SECS);
    let leaf_search_single_split_opt_res: crate::Result<Option<LeafSearchResponse>> =
        leaf_search_single_split(
            request,
            ctx.clone(),
            index_storage,
            split.clone(),
            &mut search_permit,
        )
        .await;
    // Explicitly drop the permit for readability.
    // This should always happen after the ephemeral search cache is dropped. The split's
    // `CachingDirectory` holds the other reference to the warmup memory, together with the
    // ephemeral search cache, so the warmup memory is freed here.
    std::mem::drop(search_permit);

    if leaf_search_single_split_opt_res.is_ok() {
        timer.observe_duration();
    }

    let mut locked_incremental_merge_collector = ctx.incremental_merge_collector.lock().unwrap();
    match leaf_search_single_split_opt_res {
        Ok(Some(split_search_res)) => {
            if let Err(err) = locked_incremental_merge_collector.add_result(split_search_res) {
                locked_incremental_merge_collector.add_failed_split(SplitSearchError {
                    split_id: split.split_id.clone(),
                    error: format!("Error parsing aggregation result: {err}"),
                    retryable_error: true,
                });
            }
        }
        Ok(None) => {}
        Err(err) => locked_incremental_merge_collector.add_failed_split(SplitSearchError {
            split_id: split.split_id.clone(),
            error: format!("{err}"),
            retryable_error: err.is_retryable_on_another_searcher(),
        }),
    }
    if let Some(last_hit) = locked_incremental_merge_collector.peek_worst_hit() {
        // TODO: we could use the RWLock instead and read the value instead of updating it
        // unconditionally.
        ctx.split_filter
            .write()
            .unwrap()
            .record_new_worst_hit(last_hit.as_ref());
    }
}

#[cfg(test)]
mod tests {
    use std::ops::Bound;

    use async_trait::async_trait;
    use quickwit_config::{LambdaConfig, SearcherConfig};
    use quickwit_directories::DebugProxyDirectory;
    use quickwit_proto::search::LambdaSingleSplitResult;
    use quickwit_query::query_ast::RegexQuery;
    use quickwit_storage::{RamStorageBuilder, StorageError, StorageErrorKind};
    use tantivy::TantivyDocument;
    use tantivy::directory::RamDirectory;
    use tantivy::schema::Schema;

    use super::*;
    use crate::LambdaLeafSearchInvoker;

    #[tokio::test]
    async fn test_open_split_bundle_preserves_footer_fetch_error() {
        let storage: Arc<dyn Storage> = Arc::new(RamStorageBuilder::default().build());
        let offsets = SplitIdAndFooterOffsets {
            split_id: "missing".to_string(),
            split_footer_start: 10,
            split_footer_end: 20,
            ..Default::default()
        };
        let error = open_split_bundle(&SearcherContext::for_test(), storage.clone(), &offsets)
            .await
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            format!(
                "failed to fetch hotcache and footer from {} for split `missing`",
                storage.uri()
            )
        );
        assert_eq!(
            error.downcast_ref::<StorageError>().unwrap().kind(),
            StorageErrorKind::NotFound
        );
    }

    #[test]
    fn test_split_search_state_guard_records_errors_by_kind() {
        let counters = Arc::new(SplitSearchOutcomeCounters::default());
        for error_kind in [
            SplitSearchErrorKind::CreateReader,
            SplitSearchErrorKind::Warmup,
            SplitSearchErrorKind::TantivySearch,
            SplitSearchErrorKind::Panic,
        ] {
            let mut leaf_guard = SplitSearchStateGuard::new(counters.clone());
            leaf_guard.set_state(SplitSearchState::Error(error_kind));
            drop(leaf_guard);
        }

        assert_eq!(counters.error_create_reader.get(), 1);
        assert_eq!(counters.error_warmup.get(), 1);
        assert_eq!(counters.error_tantivy_search.get(), 1);
        assert_eq!(counters.error_panic.get(), 1);
        assert_eq!(counters.cancel_warmup.get(), 0);
    }

    #[test]
    fn test_split_search_state_guard_preserves_cancellation_state() {
        let counters = Arc::new(SplitSearchOutcomeCounters::default());
        let mut leaf_guard = SplitSearchStateGuard::new(counters.clone());
        leaf_guard.set_state(SplitSearchState::WarmUp);

        drop(leaf_guard);

        assert_eq!(counters.error_create_reader.get(), 0);
        assert_eq!(counters.error_warmup.get(), 0);
        assert_eq!(counters.error_tantivy_search.get(), 0);
        assert_eq!(counters.error_panic.get(), 0);
        assert_eq!(counters.cancel_warmup.get(), 1);
    }

    #[track_caller]
    fn assert_normalized_timestamp_range(
        mut request: SearchRequest,
        split: &SplitIdAndFooterOffsets,
        expected_range: Option<RangeQuery>,
    ) {
        normalize_timestamp_range(&mut request, split, "timestamp");
        let actual_ast: QueryAst = serde_json::from_str(&request.query_ast).unwrap();
        let expected_ast = expected_range
            .map(|range_query| {
                QueryAst::from(BoolQuery {
                    must: vec![QueryAst::MatchAll],
                    filter: vec![range_query.into()],
                    ..Default::default()
                })
            })
            .unwrap_or(QueryAst::MatchAll);
        assert_eq!(actual_ast, expected_ast);
        assert!(request.start_timestamp.is_none());
        assert!(request.end_timestamp.is_none());
    }

    fn timestamp_range(lower_bound: Bound<i64>, upper_bound: Bound<i64>) -> QueryAst {
        RangeQuery {
            field: "timestamp".to_string(),
            lower_bound: lower_bound.map(Into::into),
            upper_bound: upper_bound.map(Into::into),
        }
        .into()
    }

    #[test]
    fn test_normalize_timestamp_range_preserves_filters_on_split_bound_overflow() {
        for (start, end) in [
            (-9_223_372_037, 1_800_000_000),
            (0, 9_223_372_037),
            (0, 9_223_372_036), // The exclusive end overflows after adding one second.
            (i64::MIN, 1_800_000_000),
            (0, i64::MAX),
        ] {
            let split = SplitIdAndFooterOffsets {
                timestamp_start: Some(start),
                timestamp_end: Some(end),
                ..Default::default()
            };
            for (query_ast, start_timestamp, end_timestamp) in [
                (QueryAst::MatchAll, None, None),
                (QueryAst::MatchAll, Some(1_700_000_000), Some(1_700_001_000)),
                (
                    timestamp_range(
                        Bound::Included(1_700_000_000),
                        Bound::Excluded(1_700_001_000),
                    ),
                    None,
                    None,
                ),
            ] {
                let expected_range = if query_ast == QueryAst::MatchAll && start_timestamp.is_none()
                {
                    None
                } else {
                    Some(RangeQuery {
                        field: "timestamp".to_string(),
                        lower_bound: Bound::Included(1_700_000_000_000_000_000i64.into()),
                        upper_bound: Bound::Excluded(1_700_001_000_000_000_000i64.into()),
                    })
                };
                assert_normalized_timestamp_range(
                    SearchRequest {
                        query_ast: serde_json::to_string(&query_ast).unwrap(),
                        start_timestamp,
                        end_timestamp,
                        ..Default::default()
                    },
                    &split,
                    expected_range,
                );
            }
        }
    }

    #[test]
    fn test_normalize_timestamp_range_clips_to_split_and_preserves_bound_types() {
        const S_TO_NS: i64 = 1_000_000_000;
        let time1 = 1_700_001_000;
        let time2 = 1_700_002_000;
        let time3 = 1_700_003_000;
        let time4 = 1_700_004_000;
        let split = SplitIdAndFooterOffsets {
            timestamp_start: Some(time2),
            timestamp_end: Some(time3),
            ..Default::default()
        };

        // A query covering the split is removed. The millisecond upper bound also exercises
        // timestamp unit detection.
        assert_normalized_timestamp_range(
            SearchRequest {
                query_ast: serde_json::to_string(&timestamp_range(
                    Bound::Included(time1),
                    Bound::Included(time4 * 1_000),
                ))
                .unwrap(),
                ..Default::default()
            },
            &split,
            None,
        );
        assert_normalized_timestamp_range(
            SearchRequest {
                query_ast: serde_json::to_string(&QueryAst::MatchAll).unwrap(),
                start_timestamp: Some(time1),
                end_timestamp: Some(time4),
                ..Default::default()
            },
            &split,
            None,
        );

        for (query_ast, expected_range) in [
            (
                timestamp_range(Bound::Included(time1), Bound::Included(time3)),
                RangeQuery {
                    field: "timestamp".to_string(),
                    lower_bound: Bound::Unbounded,
                    upper_bound: Bound::Included((time3 * S_TO_NS).into()),
                },
            ),
            (
                timestamp_range(Bound::Included(time1), Bound::Excluded(time3)),
                RangeQuery {
                    field: "timestamp".to_string(),
                    lower_bound: Bound::Unbounded,
                    upper_bound: Bound::Excluded((time3 * S_TO_NS).into()),
                },
            ),
            (
                timestamp_range(Bound::Excluded(time2), Bound::Included(time3)),
                RangeQuery {
                    field: "timestamp".to_string(),
                    lower_bound: Bound::Excluded((time2 * S_TO_NS).into()),
                    upper_bound: Bound::Included((time3 * S_TO_NS).into()),
                },
            ),
        ] {
            assert_normalized_timestamp_range(
                SearchRequest {
                    query_ast: serde_json::to_string(&query_ast).unwrap(),
                    ..Default::default()
                },
                &split,
                Some(expected_range),
            );
        }

        // Request end timestamps are exclusive.
        assert_normalized_timestamp_range(
            SearchRequest {
                query_ast: serde_json::to_string(&QueryAst::MatchAll).unwrap(),
                start_timestamp: Some(time1),
                end_timestamp: Some(time3),
                ..Default::default()
            },
            &split,
            Some(RangeQuery {
                field: "timestamp".to_string(),
                lower_bound: Bound::Unbounded,
                upper_bound: Bound::Excluded((time3 * S_TO_NS).into()),
            }),
        );
    }

    #[test]
    fn test_normalize_timestamp_range_intersects_request_and_ast_bounds() {
        const S_TO_NS: i64 = 1_000_000_000;
        let time1 = 1_700_001_000;
        let time2 = 1_700_002_000;
        let time3 = 1_700_003_000;
        let time4 = 1_700_004_000;
        let split = SplitIdAndFooterOffsets {
            timestamp_start: Some(time1),
            timestamp_end: Some(time4),
            ..Default::default()
        };

        let test_cases = [
            (
                timestamp_range(Bound::Included(time1), Bound::Included(time3)),
                Some(time1),
                Some(time2),
                RangeQuery {
                    field: "timestamp".to_string(),
                    lower_bound: Bound::Unbounded,
                    upper_bound: Bound::Excluded((time2 * S_TO_NS).into()),
                },
            ),
            (
                timestamp_range(Bound::Included(time1), Bound::Included(time2)),
                Some(time1),
                Some(time3),
                RangeQuery {
                    field: "timestamp".to_string(),
                    lower_bound: Bound::Unbounded,
                    upper_bound: Bound::Included((time2 * S_TO_NS).into()),
                },
            ),
            (
                timestamp_range(Bound::Included(time2), Bound::Included(time4)),
                Some(time3),
                Some(time4 + 1),
                RangeQuery {
                    field: "timestamp".to_string(),
                    lower_bound: Bound::Included((time3 * S_TO_NS).into()),
                    upper_bound: Bound::Included((time4 * S_TO_NS).into()),
                },
            ),
            (
                timestamp_range(Bound::Included(time3), Bound::Included(time4)),
                Some(time2),
                Some(time4 + 1),
                RangeQuery {
                    field: "timestamp".to_string(),
                    lower_bound: Bound::Included((time3 * S_TO_NS).into()),
                    upper_bound: Bound::Included((time4 * S_TO_NS).into()),
                },
            ),
        ];
        for (query_ast, start_timestamp, end_timestamp, expected_range) in test_cases {
            assert_normalized_timestamp_range(
                SearchRequest {
                    query_ast: serde_json::to_string(&query_ast).unwrap(),
                    start_timestamp,
                    end_timestamp,
                    ..Default::default()
                },
                &split,
                Some(expected_range),
            );
        }

        let inner_split = SplitIdAndFooterOffsets {
            timestamp_start: Some(time2),
            timestamp_end: Some(time3),
            ..Default::default()
        };
        assert_normalized_timestamp_range(
            SearchRequest {
                query_ast: serde_json::to_string(&QueryAst::MatchAll).unwrap(),
                start_timestamp: Some(time1),
                end_timestamp: Some(time4),
                ..Default::default()
            },
            &inner_split,
            None,
        );
    }

    // Regression test for #4935: adding the timestamp filter must not turn `should` into an
    // optional clause by putting it alongside the filter in the same bool query.
    #[test]
    fn test_normalize_timestamp_range_keeps_should_semantics() {
        let original_ast = QueryAst::from(BoolQuery {
            should: vec![QueryAst::MatchAll],
            ..Default::default()
        });
        let mut request = SearchRequest {
            query_ast: serde_json::to_string(&original_ast).unwrap(),
            start_timestamp: Some(1_700_002_000),
            ..Default::default()
        };
        let split = SplitIdAndFooterOffsets {
            timestamp_start: Some(1_700_001_000),
            timestamp_end: Some(1_700_003_000),
            ..Default::default()
        };

        normalize_timestamp_range(&mut request, &split, "timestamp");

        let actual_ast: QueryAst = serde_json::from_str(&request.query_ast).unwrap();
        assert_eq!(
            actual_ast,
            QueryAst::from(BoolQuery {
                must: vec![QueryAst::from(CacheNode::new(original_ast))],
                filter: vec![timestamp_range(
                    Bound::Included(1_700_002_000_000_000_000),
                    Bound::Unbounded,
                )],
                ..Default::default()
            })
        );
    }

    #[test]
    fn test_remove_extended_bounds_from_histogram() {
        let histo_at_root = r#"
{
  "date_histo": {
    "date_histogram": {
      "extended_bounds": {
        "max": 1425254400000,
        "min": 1420070400000
      },
      "field": "date",
      "fixed_interval": "30d",
      "offset": "-4d"
    }
  }
}
"#;

        let histo_at_root_no_bounds = r#"
{
  "date_histo": {
    "date_histogram": {
      "field": "date",
      "fixed_interval": "30d",
      "offset": "-4d"
    }
  }
}
"#;

        let histo_at_root_with_sibling = r#"
{
  "metrics": {
    "aggs": {
      "response": {
        "percentiles": {
          "field": "response",
          "keyed": false,
          "percents": [
            85
          ]
        }
      }
    },
    "date_histogram": {
      "extended_bounds": {
        "max": 1425254400000,
        "min": 1420070400000
      },
      "field": "date",
      "fixed_interval": "30d",
      "offset": "-4d"
    }
  }
}
"#;

        let histo_at_root_with_sibling_no_bounds = r#"
{
  "metrics": {
    "aggs": {
      "response": {
        "percentiles": {
          "field": "response",
          "keyed": false,
          "percents": [
            85
          ]
        }
      }
    },
    "date_histogram": {
      "field": "date",
      "fixed_interval": "30d",
      "offset": "-4d"
    }
  }
}
"#;
        let histo_at_leaf = r#"
{
  "metrics": {
    "aggs": {
      "response": {
        "date_histogram": {
          "extended_bounds": {
            "max": 1425254400000,
            "min": 1420070400000
          },
          "field": "date",
          "fixed_interval": "30d",
          "offset": "-4d"
        }
      }
    },
    "percentiles": {
      "field": "response",
      "keyed": false,
      "percents": [
        85
      ]
    }
  }
}
"#;

        let histo_at_leaf_no_bounds = r#"
{
  "metrics": {
    "aggs": {
      "response": {
        "date_histogram": {
          "field": "date",
          "fixed_interval": "30d",
          "offset": "-4d"
        }
      }
    },
    "percentiles": {
      "field": "response",
      "keyed": false,
      "percents": [
        85
      ]
    }
  }
}
"#;
        for (bounds, no_bounds) in [
            (histo_at_root, histo_at_root_no_bounds),
            (
                histo_at_root_with_sibling,
                histo_at_root_with_sibling_no_bounds,
            ),
            (histo_at_leaf, histo_at_leaf_no_bounds),
        ] {
            // first assert we do nothing when there are no bounds
            let request_no_bounds = SearchRequest {
                aggregation_request: Some(no_bounds.to_string()),
                ..SearchRequest::default()
            };
            let mut request_no_bounds_clone = request_no_bounds.clone();
            rewrite_aggregation(&mut request_no_bounds_clone);
            assert_eq!(request_no_bounds, request_no_bounds_clone);

            let mut request_bounds = SearchRequest {
                aggregation_request: Some(bounds.to_string()),
                ..SearchRequest::default()
            };
            rewrite_aggregation(&mut request_bounds);
            // we can't just compare bounds and no_bounds, they must be structuraly equal, but not
            // necessarily identical (field order, null vs absent...). So we parse both and verify
            // the results are equal instead
            let no_bounds_agg: QuickwitAggregations =
                serde_json::from_str(&request_no_bounds.aggregation_request.unwrap()).unwrap();
            let rewrote_bounds_agg: QuickwitAggregations =
                serde_json::from_str(&request_bounds.aggregation_request.unwrap()).unwrap();
            assert_eq!(rewrote_bounds_agg, no_bounds_agg);
        }
    }

    /// Builds a single-segment in-RAM searcher with one text field, one document
    /// per provided value.
    fn ram_searcher_with_text(field_name: &str, docs: &[&str]) -> (Searcher, Field) {
        let mut schema_builder = Schema::builder();
        let field = schema_builder.add_text_field(field_name, tantivy::schema::TEXT);
        let schema = schema_builder.build();
        let index = Index::create_in_ram(schema);
        let mut index_writer = index.writer(15_000_000).unwrap();
        for doc_text in docs {
            let mut doc = TantivyDocument::default();
            doc.add_text(field, doc_text);
            index_writer.add_document(doc).unwrap();
        }
        index_writer.commit().unwrap();
        let searcher = index
            .reader_builder()
            .reload_policy(ReloadPolicy::Manual)
            .try_into()
            .unwrap()
            .searcher();
        (searcher, field)
    }

    /// Builds a `WarmupInfo` warming `terms`, with `required` as the set of required
    /// terms (each must be present for the query to match).
    fn warmup_info_with_required(terms: &[&Term], required: &[&Term]) -> WarmupInfo {
        let mut terms_grouped_by_field: HashMap<Field, HashMap<Term, bool>> = HashMap::new();
        for term in terms {
            terms_grouped_by_field
                .entry(term.field())
                .or_default()
                .insert((*term).clone(), false);
        }
        WarmupInfo {
            terms_grouped_by_field,
            required_terms: required.iter().map(|term| (*term).clone()).collect(),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn test_warmup_reports_absent_required_terms() {
        let (searcher, body) = ram_searcher_with_text("body", &["hello world"]);
        // Single segment: the early-abort optimization is armed, so absence is recorded.
        assert_eq!(searcher.segment_readers().len(), 1);

        let present = Term::from_field_text(body, "hello");
        let missing = Term::from_field_text(body, "missing");

        // Runs warmup, returning its outcome and the terms that `on_absent` was invoked with.
        async fn run(searcher: &Searcher, warmup_info: &WarmupInfo) -> (WarmupOutcome, Vec<Term>) {
            let reported = std::sync::Mutex::new(Vec::new());
            let outcome = warmup(
                searcher,
                warmup_info,
                Priority::default(),
                &|term: &Term, _segment_id| {
                    reported.lock().unwrap().push(term.clone());
                },
                SearcherContext::for_test().predicate_cache.clone(),
                "split",
                None,
            )
            .await
            .unwrap();
            (outcome, reported.into_inner().unwrap())
        }

        // An absent required term is reported (so the caller can cache it) and proves the
        // split empty; the present required term is not reported.
        let warmup_info = warmup_info_with_required(&[&present, &missing], &[&present, &missing]);
        let (outcome, reported) = run(&searcher, &warmup_info).await;
        assert!(matches!(outcome, WarmupOutcome::NoMatches));
        assert_eq!(reported, vec![missing.clone()]);

        // All required terms present: nothing reported, so the split must be searched.
        let warmup_info = warmup_info_with_required(&[&present], &[&present]);
        let (outcome, reported) = run(&searcher, &warmup_info).await;
        assert!(matches!(outcome, WarmupOutcome::Ready(hits) if hits.is_empty()));
        assert!(reported.is_empty());

        // A missing term that is not required is never reported (recording would be unsound
        // without a required-term proof), so the split must be searched.
        let warmup_info = warmup_info_with_required(&[&present, &missing], &[]);
        let (outcome, reported) = run(&searcher, &warmup_info).await;
        assert!(matches!(outcome, WarmupOutcome::Ready(hits) if hits.is_empty()));
        assert!(reported.is_empty());
    }

    #[tokio::test]
    async fn test_warmup_retains_automaton_hitsets() {
        use std::sync::atomic::AtomicUsize;

        struct TestCache {
            shared: Arc<dyn PredicateCache>,
            enabled: bool,
            admit: bool,
            writes: AtomicUsize,
        }
        #[async_trait]
        impl PredicateCache for TestCache {
            fn is_enabled(&self) -> bool {
                self.enabled
            }

            async fn get(&self, split: String, query: String) -> Option<(SegmentId, HitSet)> {
                self.shared.get(split, query).await
            }

            fn put(
                &self,
                split: String,
                query: String,
                segment: SegmentId,
                hits: HitSet,
                cpu_time: Duration,
            ) {
                self.writes.fetch_add(1, Ordering::Relaxed);
                if self.admit {
                    self.shared.put(split, query, segment, hits, cpu_time);
                }
            }
        }

        let (searcher, _) =
            ram_searcher_with_text("body", &["apple apricot", "banana", "apricot", "carrot"]);
        let builder: quickwit_doc_mapper::DocMapperBuilder = serde_json::from_str("{}").unwrap();
        let doc_mapper = builder.try_build().unwrap();
        for (pattern, wildcard, expected_docs) in [
            ("a.*", "a*", vec![0, 2]),
            ("z.*", "z*", vec![]),
            (".*", "*", vec![0, 1, 2, 3]),
        ] {
            for (enabled, admit) in [(false, false), (true, false), (true, true)] {
                let cache = Arc::new(TestCache {
                    shared: SearcherContext::for_test().predicate_cache.clone(),
                    enabled,
                    admit,
                    writes: AtomicUsize::new(0),
                });
                let ast: QueryAst = serde_json::from_value(serde_json::json!({
                    "type": "bool",
                    "must": [
                        {"type": "regex", "field": "body", "regex": pattern},
                        {"type": "wildcard", "field": "body", "value": wildcard,
                         "lenient": false, "case_insensitive": false}
                    ]
                }))
                .unwrap();
                let mut ast = wrap_automaton_predicates(ast).unwrap();
                if cache.is_enabled() {
                    PredicateCacheInjector {
                        cache: cache.clone(),
                        split_id: "split".into(),
                    }
                    .populate_cache_nodes(&mut ast)
                    .await;
                } else {
                    MarkAutomatonCacheMisses {
                        cache: cache.clone(),
                        split_id: "split",
                    }
                    .visit(&mut ast)
                    .expect("MarkAutomatonCacheMisses is infallible");
                }
                let (_, warmup_info, ast) = doc_mapper
                    .query_and_ast(searcher.schema().clone(), ast, false)
                    .unwrap();
                let WarmupOutcome::Ready(hits) = warmup(
                    &searcher,
                    &warmup_info,
                    Priority::default(),
                    &|_, _| {},
                    cache.clone(),
                    "split",
                    None,
                )
                .await
                .unwrap() else {
                    panic!("automaton warmup should prepare hits for search");
                };
                assert_eq!(hits.len(), 2);
                for (key, (segment, hits)) in &hits {
                    assert_eq!(*segment, searcher.segment_reader(0).segment_id());
                    assert_eq!(
                        cache
                            .get("split".into(), key.clone())
                            .await
                            .map(|(_, hits)| hits.into_buffer()),
                        admit.then(|| hits.clone().into_buffer())
                    );
                }
                let expected_writes = if enabled { 2 } else { 0 };
                assert_eq!(cache.writes.load(Ordering::Relaxed), expected_writes);
                let ast = WarmedHitsInjector(hits).transform(ast).unwrap().unwrap();
                let (query, warmup_info) = doc_mapper
                    .query(searcher.schema().clone(), ast, false)
                    .unwrap();
                assert!(warmup_info.automatons_grouped_by_field.is_empty());
                assert_eq!(
                    searcher
                        .search(&query, &tantivy::collector::DocSetCollector)
                        .unwrap(),
                    expected_docs
                        .iter()
                        .map(|&doc| tantivy::DocAddress::new(0, doc))
                        .collect()
                );
                // Rebuilding through CacheFillerWeight would attempt another write.
                assert_eq!(cache.writes.load(Ordering::Relaxed), expected_writes);
            }
        }
    }

    #[tokio::test]
    async fn test_postings_only_warmup_skips_hitsets() {
        let (searcher, body) = ram_searcher_with_text("body", &["apple", "banana", "apricot"]);
        let predicate_cache = SearcherContext::for_test().predicate_cache.clone();
        let doc_mapper_builder: quickwit_doc_mapper::DocMapperBuilder =
            serde_json::from_str("{}").unwrap();
        let doc_mapper = doc_mapper_builder.try_build().unwrap();
        let split_id = "split";
        let query: QueryAst = RegexQuery {
            field: "body".to_string(),
            regex: "a.*".to_string(),
        }
        .into();
        let key = serde_json::to_string(&query).unwrap();
        let (_, warmup_info) = doc_mapper
            .query(searcher.schema().clone(), query, false)
            .unwrap();
        // Regex resolution adds case-insensitivity for the lowercasing text tokenizer.
        assert_eq!(
            warmup_info.automatons_grouped_by_field[&body]
                [&Automaton::Regex(None, "(?i)a.*".to_string())],
            quickwit_doc_mapper::AutomatonWarmup::postings_only()
        );
        let hits = warm_up_automatons(
            &searcher,
            &warmup_info,
            predicate_cache.clone(),
            split_id,
            Priority::default(),
            None,
        )
        .await
        .unwrap();
        assert!(hits.is_empty());
        assert!(
            predicate_cache
                .get(split_id.to_string(), key)
                .await
                .is_none()
        );
    }

    #[tokio::test]
    async fn test_hitset_only_warmup_bypasses_directory_cache() {
        let mut schema_builder = Schema::builder();
        let body = schema_builder.add_text_field("body", tantivy::schema::TEXT);
        let ram_dir = tantivy::directory::RamDirectory::create();
        let index =
            Index::create(ram_dir.clone(), schema_builder.build(), Default::default()).unwrap();
        let mut writer = index.writer(15_000_000).unwrap();
        for text in ["apple", "banana", "apricot"] {
            let mut doc = TantivyDocument::default();
            doc.add_text(body, text);
            writer.add_document(doc).unwrap();
        }
        writer.commit().unwrap();

        let byte_cache = ByteRangeCache::with_infinite_capacity();
        let caching_dir = CachingDirectory::new(Arc::new(ram_dir), byte_cache.clone());
        let searcher = Index::open(caching_dir)
            .unwrap()
            .reader_builder()
            .reload_policy(ReloadPolicy::Manual)
            .try_into()
            .unwrap()
            .searcher();
        // Opening the inverted index caches its metadata (termdict footer/index).
        let _ = searcher.segment_reader(0).inverted_index(body).unwrap();
        let initial_cached_bytes = byte_cache.get_num_bytes();
        let predicate_cache = SearcherContext::for_test().predicate_cache.clone();
        let automaton = Automaton::Regex(None, "(?i)a.*".to_string());

        let hitset_only_warmup = WarmupInfo {
            automatons_grouped_by_field: HashMap::from([(
                body,
                HashMap::from([(
                    automaton.clone(),
                    quickwit_doc_mapper::AutomatonWarmup::cache_hits(HashSet::from([
                        "hitset-key".to_string()
                    ])),
                )]),
            )]),
            ..Default::default()
        };
        let hits = warm_up_automatons(
            &searcher,
            &hitset_only_warmup,
            predicate_cache.clone(),
            "split",
            Priority::default(),
            None,
        )
        .await
        .unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(byte_cache.get_num_bytes(), initial_cached_bytes);

        let combined_warmup = WarmupInfo {
            automatons_grouped_by_field: HashMap::from([(
                body,
                HashMap::from([(
                    automaton,
                    quickwit_doc_mapper::AutomatonWarmup {
                        warm_postings: true,
                        cache_keys: HashSet::from(["combined-key".to_string()]),
                    },
                )]),
            )]),
            ..Default::default()
        };
        let hits = warm_up_automatons(
            &searcher,
            &combined_warmup,
            predicate_cache,
            "split",
            Priority::default(),
            None,
        )
        .await
        .unwrap();
        assert_eq!(hits.len(), 1);
        assert!(byte_cache.get_num_bytes() > initial_cached_bytes);
    }

    /// Counts the read operations on fast field files recorded by `debug_directory`, and
    /// drains them.
    fn drain_fast_field_reads(debug_directory: &DebugProxyDirectory<RamDirectory>) -> usize {
        debug_directory
            .drain_read_operations()
            .filter(|read_operation| {
                read_operation.path.extension() == Some(std::ffi::OsStr::new("fast"))
            })
            .count()
    }

    #[tokio::test]
    async fn test_warmup_fast_field_with_subfields_single_read() {
        const NUM_SUBFIELDS: usize = 50;
        let mut schema_builder = Schema::builder();
        schema_builder.add_json_field("attributes", tantivy::schema::FAST);
        let schema = schema_builder.build();
        let ram_directory = RamDirectory::create();
        let index = Index::create(ram_directory.clone(), schema, Default::default()).unwrap();
        let mut index_writer = index.writer_with_num_threads(1, 15_000_000).unwrap();
        let mut foo_object = serde_json::Map::with_capacity(NUM_SUBFIELDS);
        for i in 0..NUM_SUBFIELDS {
            foo_object.insert(format!("key{i}"), serde_json::Value::from(i));
        }
        let json_doc = serde_json::json!({"foo": foo_object, "foo2": "sibling"});
        let doc = TantivyDocument::parse_json(
            &index.schema(),
            &serde_json::json!({"attributes": json_doc}).to_string(),
        )
        .unwrap();
        index_writer.add_document(doc).unwrap();
        index_writer.commit().unwrap();

        // Reads that miss the `CachingDirectory` reach the `DebugProxyDirectory`, which records
        // them. This mimics the storage requests issued during warmup.
        let debug_directory = DebugProxyDirectory::wrap(ram_directory);
        let caching_directory = CachingDirectory::new(
            Arc::new(debug_directory.clone()),
            ByteRangeCache::with_infinite_capacity(),
        );
        let index = Index::open(caching_directory).unwrap();
        let searcher = index
            .reader_builder()
            .reload_policy(ReloadPolicy::Manual)
            .try_into()
            .unwrap()
            .searcher();
        assert_eq!(searcher.segment_readers().len(), 1);
        drain_fast_field_reads(&debug_directory);

        let warmup_info = WarmupInfo {
            fast_fields: HashSet::from([FastFieldWarmupInfo {
                name: "attributes.foo".to_string(),
                with_subfields: true,
            }]),
            ..Default::default()
        };
        let outcome = warmup(
            &searcher,
            &warmup_info,
            Priority::default(),
            &|_, _| {},
            SearcherContext::for_test().predicate_cache.clone(),
            "split",
            None,
        )
        .await
        .unwrap();
        assert!(matches!(outcome, WarmupOutcome::Ready(_)));
        // At most two reads for the column dictionary (the column itself and its subpaths) and
        // one for the column data, whatever the number of subfields.
        let num_warmup_reads = drain_fast_field_reads(&debug_directory);
        assert!(
            num_warmup_reads <= 3,
            "{num_warmup_reads} fast field reads during warmup"
        );

        // The search is served from the warmup cache.
        let exists_query = tantivy::query::ExistsQuery::new("attributes.foo".to_string(), true);
        let count = searcher
            .search(&exists_query, &tantivy::collector::Count)
            .unwrap();
        assert_eq!(count, 1);
        assert_eq!(drain_fast_field_reads(&debug_directory), 0);
    }

    fn nz(n: usize) -> std::num::NonZeroUsize {
        std::num::NonZeroUsize::new(n).unwrap()
    }

    #[test]
    fn test_greedy_batch_split_empty() {
        let items: Vec<u64> = vec![];
        let batches = super::greedy_batch_split(items, |&x| x, nz(5));
        assert!(batches.is_empty());
    }

    #[test]
    fn test_greedy_batch_split_single_batch() {
        let items = vec![10u64, 20, 30];
        let batches = super::greedy_batch_split(items, |&x| x, nz(10));
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].len(), 3);
    }

    #[test]
    fn test_greedy_batch_split_balances_weights() {
        // 7 items with weights, max 3 per batch -> 3 batches
        let items = vec![100u64, 80, 60, 50, 40, 30, 20];
        let batches = super::greedy_batch_split(items, |&x| x, nz(3));

        assert_eq!(batches.len(), 3);

        // All items should be present
        let mut all_items: Vec<u64> = batches.iter().flatten().copied().collect();
        all_items.sort_unstable();
        assert_eq!(all_items, vec![20, 30, 40, 50, 60, 80, 100]);

        // Check weights are reasonably balanced
        let weights: Vec<u64> = batches.iter().map(|b| b.iter().sum()).collect();
        let max_weight = *weights.iter().max().unwrap();
        let min_weight = *weights.iter().min().unwrap();
        // With greedy LPT, the imbalance should be bounded
        assert!(
            max_weight <= min_weight * 2,
            "weights should be reasonably balanced: {:?}",
            weights
        );
    }

    #[test]
    fn test_greedy_batch_split_count_balance() {
        // 10 items, max 3 per batch -> 4 batches
        // counts should be either 2 or 3 per batch
        let items: Vec<u64> = (0..10).collect();
        let batches = super::greedy_batch_split(items, |&x| x, nz(3));

        assert_eq!(batches.len(), 4);
        let counts: Vec<usize> = batches.iter().map(|b| b.len()).collect();
        for count in &counts {
            assert!(
                *count >= 2 && *count <= 3,
                "count should be 2 or 3, got {}",
                count
            );
        }
        assert_eq!(counts.iter().sum::<usize>(), 10);
    }

    fn make_splits_with_requests(
        num_splits: usize,
    ) -> Vec<(SplitIdAndFooterOffsets, SearchRequest)> {
        (0..num_splits)
            .map(|idx| {
                let split = SplitIdAndFooterOffsets {
                    split_id: format!("split_{idx}"),
                    num_docs: 100,
                    ..Default::default()
                };
                (split, SearchRequest::default())
            })
            .collect()
    }

    #[tokio::test]
    async fn test_schedule_search_tasks_no_lambda_all_local() {
        let searcher_context = SearcherContext::for_test();
        let splits = make_splits_with_requests(5);
        let result = super::schedule_search_tasks(splits, &searcher_context, 1.0, 1).await;
        assert_eq!(result.local_search_tasks.len(), 5);
        assert!(result.offloaded_search_tasks.is_empty());
        for (idx, task) in result.local_search_tasks.iter().enumerate() {
            assert_eq!(task.split.split_id, format!("split_{idx}"));
        }
    }

    #[tokio::test]
    async fn test_schedule_search_tasks_warmup_memory_factor() {
        let mut config = SearcherConfig::default();
        config.warmup_memory_budget = ByteSize::mb(500);
        let searcher_context = SearcherContext::new(config, None, None::<DummyInvoker>);
        for (value, factor) in [("error*", 1), ("*error", 1)] {
            for num_docs in [100, 1_000_000, 10_000_000] {
                let split = SplitIdAndFooterOffsets {
                    num_docs,
                    split_footer_start: 1_000_000_000,
                    ..Default::default()
                };
                let request = SearchRequest {
                    query_ast: serde_json::json!({
                        "type": "wildcard", "field": "message", "value": value,
                        "lenient": false, "case_insensitive": false
                    })
                    .to_string(),
                    ..Default::default()
                };
                let cost = compute_query_cost(&request).unwrap();
                let expected = compute_initial_memory_allocation(
                    &split,
                    searcher_context
                        .searcher_config
                        .warmup_single_split_initial_allocation,
                )
                .as_u64()
                    * factor;
                let result = super::schedule_search_tasks(
                    vec![(split, request)],
                    &searcher_context,
                    cost.complexity_factor,
                    cost.warmup_memory_factor,
                )
                .await;
                let task = result.local_search_tasks.into_iter().next().unwrap();
                let permit = task.search_permit_future.await;
                assert_eq!(
                    permit.memory_allocation().as_u64(),
                    expected.min(
                        searcher_context
                            .searcher_config
                            .effective_warmup_single_split_max_allocation()
                            .as_u64()
                    )
                );
            }
        }
    }

    #[tokio::test]
    async fn test_schedule_search_tasks_clamps_to_split_max_allocation() {
        let mut config = SearcherConfig::default();
        config.warmup_single_split_initial_allocation = ByteSize::mb(1);
        config.warmup_single_split_max_allocation = Some(ByteSize::mb(5));
        config.validate().unwrap();
        let searcher_context = SearcherContext::new(config, None, None::<DummyInvoker>);
        // The initial allocation is at least 10MB, which is above the 5MB per-split limit.
        let split = SplitIdAndFooterOffsets {
            num_docs: 10_000_000,
            split_footer_start: 1_000_000_000,
            ..Default::default()
        };
        let request = SearchRequest {
            query_ast: serde_json::json!({
                "type": "wildcard", "field": "message", "value": "*error",
                "lenient": false, "case_insensitive": false
            })
            .to_string(),
            ..Default::default()
        };
        let cost = compute_query_cost(&request).unwrap();
        let result = super::schedule_search_tasks(
            vec![(split, request)],
            &searcher_context,
            cost.complexity_factor,
            cost.warmup_memory_factor,
        )
        .await;
        let task = result.local_search_tasks.into_iter().next().unwrap();
        let permit = task.search_permit_future.await;
        assert_eq!(permit.memory_allocation(), ByteSize::mb(5));
    }

    struct DummyInvoker;
    #[async_trait]
    impl LambdaLeafSearchInvoker for DummyInvoker {
        async fn invoke_leaf_search(
            &self,
            _req: LeafSearchRequest,
        ) -> Result<Vec<LambdaSingleSplitResult>, SearchError> {
            todo!()
        }
    }

    #[tokio::test]
    async fn test_schedule_search_tasks_lambda_offloads_excess() {
        let mut config = SearcherConfig::default();
        config.lambda = Some(LambdaConfig {
            offload_threshold: 3,
            ..LambdaConfig::for_test()
        });
        let searcher_context = SearcherContext::new(config, None, Some(Arc::new(DummyInvoker)));
        let splits = make_splits_with_requests(7);
        let result = super::schedule_search_tasks(splits, &searcher_context, 1.0, 1).await;
        assert_eq!(result.local_search_tasks.len(), 3);
        assert_eq!(result.offloaded_search_tasks.len(), 4);
        for (idx, task) in result.local_search_tasks.iter().enumerate() {
            assert_eq!(task.split.split_id, format!("split_{idx}"));
        }
        for (idx, (split, _req)) in result.offloaded_search_tasks.iter().enumerate() {
            assert_eq!(split.split_id, format!("split_{}", idx + 3));
        }
    }

    #[tokio::test]
    async fn test_schedule_search_tasks_lambda_threshold_zero_offloads_all() {
        let mut config = SearcherConfig::default();
        config.lambda = Some(LambdaConfig {
            offload_threshold: 0,
            ..LambdaConfig::for_test()
        });
        let searcher_context = SearcherContext::new(config, None, Some(Arc::new(DummyInvoker)));
        let splits = make_splits_with_requests(5);
        let result = super::schedule_search_tasks(splits, &searcher_context, 1.0, 1).await;
        assert!(result.local_search_tasks.is_empty());
        assert_eq!(result.offloaded_search_tasks.len(), 5);
    }

    #[tokio::test]
    async fn test_schedule_search_tasks_lambda_threshold_above_split_count() {
        let mut config = SearcherConfig::default();
        config.lambda = Some(LambdaConfig {
            offload_threshold: 100,
            ..LambdaConfig::for_test()
        });
        let searcher_context = SearcherContext::new(config, None, Some(Arc::new(DummyInvoker)));
        let splits = make_splits_with_requests(5);
        let result = super::schedule_search_tasks(splits, &searcher_context, 1.0, 1).await;
        assert_eq!(result.local_search_tasks.len(), 5);
        assert!(result.offloaded_search_tasks.is_empty());
    }

    #[tokio::test]
    async fn test_schedule_search_tasks_empty() {
        let searcher_context = SearcherContext::for_test();
        let result = super::schedule_search_tasks(Vec::new(), &searcher_context, 1.0, 1).await;
        assert!(result.local_search_tasks.is_empty());
        assert!(result.offloaded_search_tasks.is_empty());
    }

    #[test]
    fn test_can_split_do_better_with_outward_rounded_metadata() {
        use quickwit_indexing::merge_policy::{MergePolicy, NopMergePolicy};
        use quickwit_indexing::models::{SplitAttrs, create_split_metadata};
        use quickwit_proto::types::{DocMappingUid, IndexUid, NodeId, SplitId};

        let merge_policy: Arc<dyn MergePolicy> = Arc::new(NopMergePolicy);
        for (start_ns, end_ns, worst_ns) in [
            (1_601_100_000_000, 1_601_900_000_000, 1_601_758_000_000),
            (-1_900_000_000, -1_100_000_000, -1_500_000_000),
            (-600_000_000, -100_000_000, -500_000_000),
        ] {
            let split_attrs = SplitAttrs {
                node_id: NodeId::from_str("test-node"),
                index_uid: IndexUid::new_with_random_ulid("test-index"),
                source_id: "test-source".to_string(),
                doc_mapping_uid: DocMappingUid::default(),
                split_id: SplitId::new(),
                partition_id: 0,
                num_docs: 2,
                uncompressed_docs_size_in_bytes: 0,
                time_range: Some(
                    DateTime::from_timestamp_nanos(start_ns)
                        ..=DateTime::from_timestamp_nanos(end_ns),
                ),
                replaced_split_ids: Vec::new(),
                delete_opstamp: 0,
                num_merge_ops: 0,
            };
            let metadata =
                create_split_metadata(&merge_policy, None, &split_attrs, Default::default(), 0..0);
            let split = crate::extract_split_and_footer_offsets(&metadata);
            let hit = |timestamp_ns| PartialHit {
                sort_value: Some(quickwit_proto::search::SortByValue {
                    sort_value: Some(SortValue::I64(timestamp_ns)),
                }),
                ..Default::default()
            };

            // A split with a better document in the same second must not be pruned.
            for mut pruning in [
                CanSplitDoBetter::SplitTimestampHigher {
                    timestamp: None,
                    split_id_excluded_from_pruning: None,
                },
                CanSplitDoBetter::FindTraceIdsAggregation(None),
            ] {
                pruning.record_new_worst_hit(&hit(worst_ns));
                assert!(pruning.should_collect_hits(&split));
                pruning.record_new_worst_hit(&hit(end_ns + 2_000_000_000));
                assert!(!pruning.should_collect_hits(&split));
            }
            let mut ascending = CanSplitDoBetter::SplitTimestampLower(None);
            ascending.record_new_worst_hit(&hit(worst_ns));
            assert!(ascending.should_collect_hits(&split));
            ascending.record_new_worst_hit(&hit(start_ns - 2_000_000_000));
            assert!(!ascending.should_collect_hits(&split));
        }
    }

    mod proptest_greedy_batch {
        use std::num::NonZeroUsize;

        use proptest::prelude::*;

        proptest! {
            #[test]
            fn all_items_preserved(
                items in prop::collection::vec(0u64..1000, 0..100),
                max_per_batch in 1usize..20
            ) {
                let original: Vec<u64> = items.clone();
                let max_per_batch = NonZeroUsize::new(max_per_batch).unwrap();
                let batches = super::super::greedy_batch_split(items, |&x| x, max_per_batch);

                // All items should be present exactly once
                let mut result: Vec<u64> = batches.into_iter().flatten().collect();
                result.sort_unstable();
                let mut expected = original;
                expected.sort_unstable();
                prop_assert_eq!(result, expected);
            }

            #[test]
            fn batch_count_correct(
                items in prop::collection::vec(0u64..1000, 1..100),
                max_per_batch in 1usize..20
            ) {
                let n = items.len();
                let max_per_batch_nz = NonZeroUsize::new(max_per_batch).unwrap();
                let batches = super::super::greedy_batch_split(items, |&x| x, max_per_batch_nz);

                let expected_batches = n.div_ceil(max_per_batch);
                prop_assert_eq!(batches.len(), expected_batches);
            }

            #[test]
            fn total_items_matches(
                items in prop::collection::vec(0u64..1000, 1..100),
                max_per_batch in 1usize..20
            ) {
                let n = items.len();
                let max_per_batch = NonZeroUsize::new(max_per_batch).unwrap();
                let batches = super::super::greedy_batch_split(items, |&x| x, max_per_batch);

                // Total items across all batches equals input
                let total: usize = batches.iter().map(|b| b.len()).sum();
                prop_assert_eq!(total, n);
            }

            #[test]
            fn greedy_balances_by_weight_not_count(
                // Use items with significant weights to test weight balancing
                items in prop::collection::vec(100u64..1000, 4..30),
                max_per_batch in 2usize..10
            ) {
                let max_per_batch = NonZeroUsize::new(max_per_batch).unwrap();
                let batches = super::super::greedy_batch_split(items, |&x| x, max_per_batch);

                if batches.len() >= 2 {
                    let weights: Vec<u64> = batches.iter().map(|b| b.iter().sum()).collect();
                    let total_weight: u64 = weights.iter().sum();
                    let avg_weight = total_weight / batches.len() as u64;

                    // LPT guarantees max makespan <= (4/3) * optimal
                    // With balanced input, max should be close to average
                    let max_weight = *weights.iter().max().unwrap();

                    // Max weight should be at most 2x average (generous bound)
                    prop_assert!(
                        max_weight <= avg_weight * 2 + 1000, // +1000 for rounding slack
                        "max weight {} too far from average {}",
                        max_weight,
                        avg_weight
                    );
                }
            }
        }
    }
}
