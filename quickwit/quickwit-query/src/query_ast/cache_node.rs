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

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Context;
use cpu_time::ThreadTime;
use serde::{Deserialize, Serialize};

use super::{BuildTantivyAst, BuildTantivyAstContext, TantivyQueryAst};
use crate::InvalidQuery;
use crate::query_ast::{
    QueryAst, QueryAstTransformer, QueryAstVisitorMut, RegexQuery, WildcardQuery,
};

/// A node caching the result of an inner query.
///
/// This can be used when it's known that some sub-ast might appear in many queries,
/// or that the same query might be run, with various aggregations.
///
/// /!\ Sprinkling this everywhere can lead to performance degradations: the whole posting
/// list of the underlying query will need to be evaluated to build the cache, whereas it could
/// have been largely skipped if some other part of the query is very selective.
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct CacheNode {
    pub inner: Box<QueryAst>,
    #[serde(skip)]
    pub state: CacheState,
}

#[derive(Default, Clone)]
pub enum CacheState {
    // This is the state a CacheNode should be before
    #[default]
    Uninitialized,
    CacheHit(Box<CacheEntry>),
    CacheMiss(CacheFiller),
}

impl std::fmt::Debug for CacheState {
    fn fmt(&self, fmt: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CacheState::Uninitialized => fmt.debug_tuple("Uninitialized").finish(),
            CacheState::CacheHit(_) => fmt.debug_tuple("CacheHit").finish_non_exhaustive(),
            CacheState::CacheMiss(_) => fmt.debug_tuple("CacheMiss").finish_non_exhaustive(),
        }
    }
}

// cache state shouldn't impact a CacheNode equality
impl PartialEq for CacheNode {
    fn eq(&self, other: &Self) -> bool {
        self.inner == other.inner
    }
}

impl From<CacheNode> for QueryAst {
    fn from(cache_node: CacheNode) -> Self {
        QueryAst::Cache(cache_node)
    }
}

impl CacheNode {
    pub fn new(ast: QueryAst) -> Self {
        CacheNode {
            inner: Box::new(ast),
            state: CacheState::Uninitialized,
        }
    }

    /// Retains prepared matches in the query, independently of shared-cache admission.
    pub fn set_hits(&mut self, segment_id: SegmentId, hits: HitSet) {
        self.state = CacheState::CacheHit(Box::new(CacheEntry { segment_id, hits }));
    }
}

impl BuildTantivyAst for CacheNode {
    fn build_tantivy_ast_impl(
        &self,
        context: &BuildTantivyAstContext,
    ) -> Result<TantivyQueryAst, InvalidQuery> {
        match &self.state {
            CacheState::Uninitialized => self.inner.build_tantivy_ast_call(context),
            CacheState::CacheHit(cache_entry) => Ok(CacheHitQuery {
                cache_entry: cache_entry.as_ref().clone(),
            }
            .into()),
            CacheState::CacheMiss(cache_filler) => {
                let tantivy_query_ast = self.inner.build_tantivy_ast_call(context)?.simplify();
                let mut required_terms = HashSet::new();
                super::required_terms::collect_required_terms(
                    &tantivy_query_ast,
                    context.schema,
                    &mut required_terms,
                );
                let tantivy_query: Box<dyn Query> = tantivy_query_ast.into();
                Ok(CacheFillerQuery {
                    inner_query: Box::new(tantivy_query),
                    cache_filler: cache_filler.clone(),
                    required_terms,
                }
                .into())
            }
        }
    }
}

use tantivy::index::SegmentId;
use tantivy::query::{EnableScoring, Explanation, Query, Scorer, Weight};
use tantivy::{DocId, DocSet, Score, SegmentReader, TantivyError, Term};

mod hit_set;
pub use hit_set::HitSet;
use hit_set::HitSetBuilder;

#[derive(Clone, Debug)]
pub struct CacheHitQuery {
    cache_entry: CacheEntry,
}

impl Query for CacheHitQuery {
    fn weight(&self, enable_scoring: EnableScoring<'_>) -> tantivy::Result<Box<dyn Weight>> {
        if enable_scoring.is_scoring_enabled() {
            Err(tantivy::TantivyError::InternalError(
                "Predicate cache doesn't support scoring yet".to_string(),
            ))
        } else {
            Ok(Box::new(CacheHitWeight {
                cache_entry: self.cache_entry.clone(),
            }))
        }
    }
}

/// Weight associated with the `AllQuery` query.
pub struct CacheHitWeight {
    cache_entry: CacheEntry,
}

impl Weight for CacheHitWeight {
    fn scorer(&self, reader: &SegmentReader, boost: Score) -> tantivy::Result<Box<dyn Scorer>> {
        // we could try to run the query if for some reason we don't actually find an entry in
        // cache, but that would have required loading stuff during warmup which we skipped.
        // An error is the best we can do
        let mut hit_set = self
            .cache_entry
            .for_segment(reader.segment_id())
            .ok_or_else(|| TantivyError::InternalError("Segment not found in cache".to_string()))?;
        hit_set.boost = boost;
        Ok(Box::new(hit_set))
    }

    fn explain(&self, reader: &SegmentReader, doc: DocId) -> tantivy::Result<Explanation> {
        let mut scorer = self.scorer(reader, 1.0)?;
        if scorer.seek(doc) == doc {
            Ok(Explanation::new("HitSet", 1.0))
        } else {
            Err(TantivyError::InvalidArgument(
                "Document does not exist".to_string(),
            ))
        }
    }
}

#[derive(Clone)]
pub struct CacheEntry {
    segment_id: SegmentId,
    hits: HitSet,
}

impl std::fmt::Debug for CacheEntry {
    fn fmt(&self, fmt: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        fmt.debug_struct("CacheEntry")
            .field("segment_id", &self.segment_id)
            .finish_non_exhaustive()
    }
}

impl CacheEntry {
    pub fn has_hits(&self) -> bool {
        !self.hits.is_empty()
    }

    fn for_segment(&self, segment_id: SegmentId) -> Option<HitSet> {
        if segment_id == self.segment_id {
            Some(self.hits.clone())
        } else {
            None
        }
    }
}

#[derive(Clone)]
pub struct CacheFiller {
    cache: Arc<dyn PredicateCache>,
    split_id: String,
    query: String,
    local_hits: Arc<Mutex<HashMap<SegmentId, HitSet>>>,
}

impl std::fmt::Debug for CacheFiller {
    fn fmt(&self, fmt: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        fmt.debug_struct("CacheFiller")
            .field("split_id", &self.split_id)
            .finish_non_exhaustive()
    }
}

impl CacheFiller {
    fn new(cache: Arc<dyn PredicateCache>, split_id: String, query: String) -> Self {
        Self {
            cache,
            split_id,
            query,
            local_hits: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    fn get_local(&self, segment_id: SegmentId) -> Option<HitSet> {
        self.local_hits.lock().unwrap().get(&segment_id).cloned()
    }

    fn fill_segment(&self, segment_id: SegmentId, value: HitSet, cpu_time: Duration) {
        self.local_hits
            .lock()
            .unwrap()
            .insert(segment_id, value.clone());
        self.cache.put(
            self.split_id.clone(),
            self.query.clone(),
            segment_id,
            value,
            cpu_time,
        );
    }
}

#[derive(Debug)]
pub struct CacheFillerQuery {
    inner_query: Box<dyn Query>,
    cache_filler: CacheFiller,
    required_terms: HashSet<Term>,
}

impl Clone for CacheFillerQuery {
    fn clone(&self) -> Self {
        Self {
            inner_query: self.inner_query.box_clone(),
            cache_filler: self.cache_filler.clone(),
            required_terms: self.required_terms.clone(),
        }
    }
}

impl CacheFillerQuery {
    pub(crate) fn required_terms(&self) -> &HashSet<Term> {
        &self.required_terms
    }
}

impl Query for CacheFillerQuery {
    fn weight(&self, enable_scoring: EnableScoring<'_>) -> tantivy::Result<Box<dyn Weight>> {
        if enable_scoring.is_scoring_enabled() {
            Err(tantivy::TantivyError::InternalError(
                "Predicate cache doesn't support scoring yet".to_string(),
            ))
        } else {
            Ok(Box::new(CacheFillerWeight {
                inner_weight: self.inner_query.weight(enable_scoring)?,
                cache_filler: self.cache_filler.clone(),
            }))
        }
    }
    fn query_terms<'a>(&'a self, visitor: &mut dyn FnMut(&'a tantivy::Term, bool)) {
        self.inner_query.query_terms(visitor)
    }
}

/// Weight associated with the `AllQuery` query.
pub struct CacheFillerWeight {
    inner_weight: Box<dyn Weight>,
    cache_filler: CacheFiller,
}

impl Weight for CacheFillerWeight {
    fn scorer(&self, reader: &SegmentReader, boost: Score) -> tantivy::Result<Box<dyn Scorer>> {
        let segment_id = reader.segment_id();
        if let Some(mut hit_set) = self.cache_filler.get_local(segment_id) {
            hit_set.boost = boost;
            return Ok(Box::new(hit_set));
        }
        // Nested cache fills are intentionally included in this predicate's CPU time.
        let start = ThreadTime::now();
        let mut hit_set_builder = HitSetBuilder::new();
        let mut scorer = self.inner_weight.scorer(reader, 1.0)?;
        let mut doc_id = scorer.doc();
        while doc_id < tantivy::TERMINATED {
            hit_set_builder.insert(doc_id);
            doc_id = scorer.advance();
        }
        let mut hit_set = hit_set_builder.build();
        // Preserve a positive cost even below the timer's resolution.
        let cpu_time = start.elapsed().max(Duration::from_nanos(1));
        self.cache_filler
            .fill_segment(segment_id, hit_set.clone(), cpu_time);
        hit_set.boost = boost;
        Ok(Box::new(hit_set))
    }

    fn explain(&self, reader: &SegmentReader, doc: DocId) -> tantivy::Result<Explanation> {
        self.inner_weight.explain(reader, doc)
    }
}

#[derive(Default)]
struct CollectOutermostCacheNodes<'a> {
    cache_nodes: Vec<&'a mut CacheNode>,
}

impl<'a> QueryAstVisitorMut<'a> for CollectOutermostCacheNodes<'a> {
    type Err = std::convert::Infallible;

    fn visit_cache_node(&mut self, cache_node: &'a mut CacheNode) -> Result<(), Self::Err> {
        self.cache_nodes.push(cache_node);
        Ok(())
    }
}

enum CacheLookupResult<'a> {
    Hit,
    Miss(&'a mut QueryAst),
}

/// Looks up cached hitsets for a split and writes hits and misses into a `QueryAst`'s
/// `CacheNode`s.
pub struct PredicateCacheInjector {
    pub cache: Arc<dyn PredicateCache>,
    pub split_id: String,
}

impl PredicateCacheInjector {
    /// Populates `CacheNode`s in `query_ast` with `CacheHit` or `CacheMiss` from the predicate
    /// cache.
    ///
    /// Cache lookups are asynchronous:
    /// - A `CacheHit` attaches a `DocSet` to the node.
    /// - A `CacheMiss` attaches a `CacheFiller`, which will be evaluated during warmup.
    ///
    /// Outer-first waves skip descending on cache hits, so we skip evaluating inner queries.
    /// When the cache is disabled, lookups are skipped and all `CacheNode`s remain
    /// `Uninitialized`.
    pub async fn populate_cache_nodes(&self, query_ast: &mut QueryAst) {
        if !self.cache.is_enabled() {
            return;
        }

        let mut subtrees_to_visit: Vec<&mut QueryAst> = vec![query_ast];
        while !subtrees_to_visit.is_empty() {
            let mut collector = CollectOutermostCacheNodes::default();
            for subtree in subtrees_to_visit {
                collector
                    .visit(subtree)
                    .expect("CollectOutermostCacheNodes is infallible");
            }
            if collector.cache_nodes.is_empty() {
                break;
            }

            // Look up these `CacheNode`s concurrently. Misses return their inner subtree to visit
            // next.
            subtrees_to_visit = futures::future::join_all(
                collector
                    .cache_nodes
                    .into_iter()
                    .map(|cache_node| self.populate_cache_node(cache_node)),
            )
            .await
            .into_iter()
            .filter_map(|result| match result {
                CacheLookupResult::Hit => None,
                CacheLookupResult::Miss(inner) => Some(inner),
            })
            .collect();
        }
    }

    /// Looks up `cache_node`'s inner query in the predicate cache and sets `cache_node` to
    /// `CacheHit` or `CacheMiss`.
    ///
    /// Returns `CacheLookupResult::Hit` on a hit so nested `CacheNode`s are skipped, or
    /// `CacheLookupResult::Miss` with `cache_node.inner` so the caller descends into nested
    /// `CacheNode`s.
    async fn populate_cache_node<'a>(
        &self,
        cache_node: &'a mut CacheNode,
    ) -> CacheLookupResult<'a> {
        let query_ast_json =
            serde_json::to_string(&cache_node.inner).expect("QueryAst should be JSON serializable");
        if let Some((segment_id, hits)) = self
            .cache
            .get(self.split_id.clone(), query_ast_json.clone())
            .await
        {
            cache_node.state = CacheState::CacheHit(Box::new(CacheEntry { segment_id, hits }));
            return CacheLookupResult::Hit;
        }
        cache_node.state = CacheState::CacheMiss(CacheFiller::new(
            self.cache.clone(),
            self.split_id.clone(),
            query_ast_json,
        ));
        CacheLookupResult::Miss(cache_node.inner.as_mut())
    }
}

/// Set automatons to CacheMiss so that the warmup
/// path evaluates them through the automaton bitset path and stores them in an ephemeral
/// HitSet.
///
/// We want to avoid the normal warmup path for regex because we will need to keep
/// potentially the full term dictionary and postings cached between warmup and query
/// execution. The bitset path streams the dictionary and postings into a HitSet.
pub struct MarkAutomatonCacheMisses<'a> {
    pub cache: Arc<dyn PredicateCache>,
    pub split_id: &'a str,
}

impl<'a> QueryAstVisitorMut<'a> for MarkAutomatonCacheMisses<'_> {
    type Err = std::convert::Infallible;

    fn visit_cache_node(&mut self, cache_node: &'a mut CacheNode) -> Result<(), Self::Err> {
        if is_automaton_predicate(&cache_node.inner) {
            let query_ast_json = serde_json::to_string(&cache_node.inner)
                .expect("QueryAst should be JSON serializable");
            cache_node.state = CacheState::CacheMiss(CacheFiller::new(
                self.cache.clone(),
                self.split_id.to_string(),
                query_ast_json,
            ));
            return Ok(());
        }
        self.visit(&mut cache_node.inner)
    }
}

/// Wraps bare regex and wildcard predicates in `CacheNode`s so warmup evaluates them through the
/// automaton bitset path.
pub fn wrap_automaton_predicates(query_ast: QueryAst) -> anyhow::Result<QueryAst> {
    WrapAutomatonPredicates
        .transform(query_ast)
        .expect("WrapAutomatonPredicates is infallible")
        .context("WrapAutomatonPredicates unexpectedly removed root node")
}

struct WrapAutomatonPredicates;

impl QueryAstTransformer for WrapAutomatonPredicates {
    type Err = std::convert::Infallible;

    fn transform_cache_node(
        &mut self,
        mut cache_node: CacheNode,
    ) -> Result<Option<QueryAst>, Self::Err> {
        // Avoid double-wrapping an automaton predicate already inside a `CacheNode`.
        if is_automaton_predicate(&cache_node.inner) {
            return Ok(Some(cache_node.into()));
        }
        let Some(inner) = self.transform(*cache_node.inner)? else {
            return Ok(None);
        };
        cache_node.inner = Box::new(inner);
        Ok(Some(cache_node.into()))
    }

    fn transform_regex(&mut self, regex_query: RegexQuery) -> Result<Option<QueryAst>, Self::Err> {
        Ok(Some(CacheNode::new(QueryAst::Regex(regex_query)).into()))
    }

    fn transform_wildcard(
        &mut self,
        wildcard_query: WildcardQuery,
    ) -> Result<Option<QueryAst>, Self::Err> {
        Ok(Some(
            CacheNode::new(QueryAst::Wildcard(wildcard_query)).into(),
        ))
    }
}

fn is_automaton_predicate(query_ast: &QueryAst) -> bool {
    matches!(query_ast, QueryAst::Regex(_) | QueryAst::Wildcard(_))
}

// we use a trait to dodge circular dependancies with quickwit-storage
#[async_trait::async_trait]
pub trait PredicateCache: Send + Sync + 'static {
    fn is_enabled(&self) -> bool {
        true
    }

    async fn get(&self, split_id: String, query_ast_json: String) -> Option<(SegmentId, HitSet)>;

    /// Called during synchronous query execution on a CPU thread.
    /// `cpu_time` measures predicate evaluation and hit set construction, including nested fills.
    /// Callers without a measurement can supply an estimated CPU-equivalent cost.
    fn put(
        &self,
        split_id: String,
        query_ast_json: String,
        segment: SegmentId,
        results: HitSet,
        cpu_time: Duration,
    );
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Mutex;

    use tantivy::DocSet;
    use tantivy::query::Query as TantivyQuery;
    use tantivy::schema::{Schema, TEXT};

    use super::*;
    use crate::query_ast::{
        BoolQuery, BuildTantivyAstContext, QueryAstTransformer, QueryAstVisitor, TermQuery,
    };

    #[async_trait::async_trait]
    impl PredicateCache for Mutex<HashMap<(String, String), (SegmentId, HitSet, Duration)>> {
        async fn get(
            &self,
            split_id: String,
            query_ast_json: String,
        ) -> Option<(SegmentId, HitSet)> {
            // Exercise preparation with a lookup that yields before returning.
            tokio::task::yield_now().await;
            self.lock()
                .unwrap()
                .get(&(split_id, query_ast_json))
                .map(|(segment, hits, _)| (*segment, hits.clone()))
        }

        fn put(
            &self,
            split_id: String,
            query_ast_json: String,
            segment: SegmentId,
            results: HitSet,
            cpu_time: Duration,
        ) {
            self.lock()
                .unwrap()
                .insert((split_id, query_ast_json), (segment, results, cpu_time));
        }
    }

    #[test]
    fn test_built_tantivy_ast() {
        let mut schema_builder = Schema::builder();
        schema_builder.add_text_field("body", TEXT);
        let schema = schema_builder.build();
        let term_query: QueryAst = TermQuery {
            field: "body".to_string(),
            value: "val".to_string(),
        }
        .into();
        let tantivy_term_query: Box<dyn TantivyQuery> = term_query
            .build_tantivy_ast_impl(&BuildTantivyAstContext::for_test(&schema))
            .unwrap()
            .into();

        {
            let ast = CacheNode {
                inner: Box::new(term_query.clone()),
                state: CacheState::Uninitialized,
            };
            let uninit_cache_query: Box<dyn TantivyQuery> = ast
                .build_tantivy_ast_impl(&BuildTantivyAstContext::for_test(&schema))
                .unwrap()
                .into();
            assert_eq!(
                format!("{uninit_cache_query:?}"),
                format!("{tantivy_term_query:?}")
            );
        }

        {
            let cache_entry = CacheEntry {
                segment_id: SegmentId::from_uuid_string("1686a000d4f7a91939d0e71df1646d7a")
                    .unwrap(),
                hits: HitSet::empty(),
            };
            let ast = CacheNode {
                inner: Box::new(term_query.clone()),
                state: CacheState::CacheHit(Box::new(cache_entry)),
            };
            let cache_hit_query: Box<dyn TantivyQuery> = ast
                .build_tantivy_ast_impl(&BuildTantivyAstContext::for_test(&schema))
                .unwrap()
                .into();

            let debug_query = format!("{cache_hit_query:?}");
            assert!(debug_query.contains("CacheHitQuery"));
            assert!(!debug_query.contains("TermQuery"));
        }
        {
            let cache_filler = CacheFiller::new(
                Arc::new(Mutex::new(HashMap::new())),
                "split_id".to_string(),
                "{}".to_string(),
            );
            let ast = CacheNode {
                inner: Box::new(term_query.clone()),
                state: CacheState::CacheMiss(cache_filler),
            };
            let cache_miss_query: Box<dyn TantivyQuery> = ast
                .build_tantivy_ast_impl(&BuildTantivyAstContext::for_test(&schema))
                .unwrap()
                .into();

            let debug_query = format!("{cache_miss_query:?}");
            assert!(debug_query.contains("CacheFillerQuery"));
            assert!(debug_query.contains(&format!("{tantivy_term_query:?}")));
        }
    }

    struct FoundATermVisitor(bool);
    impl QueryAstVisitor<'_> for FoundATermVisitor {
        type Err = std::convert::Infallible;
        fn visit_term(&mut self, _term: &TermQuery) -> Result<(), Self::Err> {
            self.0 = true;
            Ok(())
        }
    }

    impl QueryAstTransformer for FoundATermVisitor {
        type Err = std::convert::Infallible;
        fn transform_term(&mut self, term: TermQuery) -> Result<Option<QueryAst>, Self::Err> {
            self.0 = true;
            Ok(Some(term.into()))
        }
    }

    #[test]
    fn test_default_visitor_ignore_cached_node() {
        let term_query: QueryAst = TermQuery {
            field: "body".to_string(),
            value: "val".to_string(),
        }
        .into();
        {
            let ast = CacheNode {
                inner: Box::new(term_query.clone()),
                state: CacheState::Uninitialized,
            }
            .into();

            let mut visitor = FoundATermVisitor(false);
            visitor.visit(&ast).unwrap();
            assert!(visitor.0);
            let mut visitor = FoundATermVisitor(false);
            visitor.transform(ast).unwrap();
            assert!(visitor.0);
        }
        {
            let cache_entry = CacheEntry {
                segment_id: SegmentId::from_uuid_string("1686a000d4f7a91939d0e71df1646d7a")
                    .unwrap(),
                hits: HitSet::empty(),
            };
            let ast = CacheNode {
                inner: Box::new(term_query.clone()),
                state: CacheState::CacheHit(Box::new(cache_entry)),
            }
            .into();

            let mut visitor = FoundATermVisitor(false);
            visitor.visit(&ast).unwrap();
            assert!(!visitor.0);
            let mut visitor = FoundATermVisitor(false);
            visitor.transform(ast).unwrap();
            assert!(!visitor.0);
        }
        {
            let cache_filler = CacheFiller::new(
                Arc::new(Mutex::new(HashMap::new())),
                "split_id".to_string(),
                "{}".to_string(),
            );
            let ast = CacheNode {
                inner: Box::new(term_query.clone()),
                state: CacheState::CacheMiss(cache_filler),
            }
            .into();

            let mut visitor = FoundATermVisitor(false);
            visitor.visit(&ast).unwrap();
            assert!(visitor.0);
            let mut visitor = FoundATermVisitor(false);
            visitor.transform(ast).unwrap();
            assert!(visitor.0);
        }
    }

    #[tokio::test]
    async fn test_cache_filler_preserves_required_terms() {
        let mut schema_builder = Schema::builder();
        let body_field = schema_builder.add_text_field("body", TEXT);
        let schema = schema_builder.build();
        let context = BuildTantivyAstContext::for_test(&schema);
        let term_query: QueryAst = TermQuery {
            field: "body".to_string(),
            value: "val".to_string(),
        }
        .into();
        let cache_node = CacheNode::new(term_query);
        let query_json = serde_json::to_string(&cache_node.inner).unwrap();
        let ast: QueryAst = cache_node.into();
        let cache = Arc::new(Mutex::new(HashMap::new()));

        let mut cache_miss_ast = ast.clone();
        PredicateCacheInjector {
            cache: cache.clone(),
            split_id: "split".to_string(),
        }
        .populate_cache_nodes(&mut cache_miss_ast)
        .await;
        let (_query, required_terms) = cache_miss_ast
            .build_tantivy_query_and_required_terms(&context)
            .unwrap();
        assert_eq!(
            required_terms,
            HashSet::from([Term::from_field_text(body_field, "val")])
        );

        cache.put(
            "split".to_string(),
            query_json,
            SegmentId::from_uuid_string("1686a000d4f7a91939d0e71df1646d7a").unwrap(),
            HitSet::empty(),
            Duration::ZERO,
        );
        let mut cache_hit_ast = ast;
        PredicateCacheInjector {
            cache,
            split_id: "split".to_string(),
        }
        .populate_cache_nodes(&mut cache_hit_ast)
        .await;
        let (_query, required_terms) = cache_hit_ast
            .build_tantivy_query_and_required_terms(&context)
            .unwrap();
        assert!(required_terms.is_empty());
    }

    #[tokio::test]
    async fn test_cache_injector_populates_hits_and_misses() {
        let term_query: QueryAst = TermQuery {
            field: "body".to_string(),
            value: "val".to_string(),
        }
        .into();
        let cache_node = CacheNode {
            inner: Box::new(term_query.clone()),
            state: CacheState::Uninitialized,
        };
        let query_json = serde_json::to_string(&cache_node.inner).unwrap();
        let ast: QueryAst = cache_node.into();
        let cache = Arc::new(Mutex::new(HashMap::new()));
        cache.put(
            "split_2".to_string(),
            query_json,
            SegmentId::from_uuid_string("1686a000d4f7a91939d0e71df1646d7a").unwrap(),
            HitSet::empty(),
            Duration::ZERO,
        );

        {
            let mut filled = ast.clone();
            PredicateCacheInjector {
                cache: cache.clone(),
                split_id: "split_1".to_string(),
            }
            .populate_cache_nodes(&mut filled)
            .await;
            assert!(matches!(
                filled,
                QueryAst::Cache(CacheNode {
                    state: CacheState::CacheMiss(_),
                    ..
                })
            ));
        }

        {
            let mut filled = ast.clone();
            PredicateCacheInjector {
                cache: cache.clone(),
                split_id: "split_2".to_string(),
            }
            .populate_cache_nodes(&mut filled)
            .await;
            assert!(matches!(
                filled,
                QueryAst::Cache(CacheNode {
                    state: CacheState::CacheHit(_),
                    ..
                })
            ));
        }
    }

    #[async_trait::async_trait]
    impl PredicateCache for tokio::sync::Barrier {
        async fn get(&self, _: String, _: String) -> Option<(SegmentId, HitSet)> {
            self.wait().await;
            None
        }

        fn put(&self, _: String, _: String, _: SegmentId, _: HitSet, _: Duration) {
            unreachable!("preparation only reads the cache");
        }
    }

    #[tokio::test]
    async fn test_cache_injector_populates_concurrently() {
        let cached_all = QueryAst::from(CacheNode::new(QueryAst::MatchAll));
        let mut ast = QueryAst::from(BoolQuery {
            must: vec![cached_all.clone(), cached_all],
            ..Default::default()
        });
        let injector = PredicateCacheInjector {
            cache: Arc::new(tokio::sync::Barrier::new(2)),
            split_id: "split".to_string(),
        };
        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            injector.populate_cache_nodes(&mut ast),
        )
        .await
        .expect("sibling lookups must run concurrently");
    }

    #[tokio::test]
    async fn test_cache_injector_wraps_automatons_once() {
        let cache = Arc::new(Mutex::new(HashMap::new()));
        let injector = PredicateCacheInjector {
            cache,
            split_id: "split".to_string(),
        };
        for predicate in [
            serde_json::json!({"type": "regex", "field": "body", "regex": "a.*"}),
            serde_json::json!({"type": "wildcard", "field": "body", "value": "a*",
                "lenient": false, "case_insensitive": false}),
        ] {
            let predicate: QueryAst = serde_json::from_value(predicate).unwrap();
            for mut ast in [predicate.clone(), CacheNode::new(predicate.clone()).into()] {
                // Repeated passes preserve a single wrapper and its cache key.
                for _ in 0..2 {
                    ast = wrap_automaton_predicates(ast).unwrap();
                    injector.populate_cache_nodes(&mut ast).await;
                    let QueryAst::Cache(node) = &ast else {
                        panic!("automaton predicate must be wrapped");
                    };
                    assert_eq!(*node.inner, predicate);
                    let CacheState::CacheMiss(filler) = &node.state else {
                        panic!("empty cache must produce a miss");
                    };
                    assert_eq!(filler.query, serde_json::to_string(&predicate).unwrap());
                }
            }
        }
    }

    #[tokio::test]
    async fn test_cache_injector_populates_nested_nodes() {
        let cached_all = QueryAst::from(CacheNode::new(QueryAst::MatchAll));
        let mut ast = QueryAst::from(BoolQuery {
            must: vec![CacheNode::new(cached_all.clone()).into()],
            should: vec![cached_all.clone().boost(Some(2.0f32.try_into().unwrap()))],
            must_not: vec![cached_all.clone()],
            filter: vec![cached_all.clone()],
            ..Default::default()
        });
        let query_json = serde_json::to_string(&ast).unwrap();
        let cache = Arc::new(Mutex::new(HashMap::new()));
        let seg = SegmentId::from_uuid_string("1686a000d4f7a91939d0e71df1646d7a").unwrap();
        cache.put(
            "split".to_string(),
            serde_json::to_string(&QueryAst::MatchAll).unwrap(),
            seg,
            HitSet::empty(),
            Duration::ZERO,
        );
        let injector = PredicateCacheInjector {
            cache: cache.clone(),
            split_id: "split".to_string(),
        };
        injector.populate_cache_nodes(&mut ast).await;
        assert_eq!(serde_json::to_string(&ast).unwrap(), query_json);

        #[derive(Default)]
        struct CacheStates {
            hits: usize,
            misses: usize,
        }
        impl<'a> QueryAstVisitor<'a> for CacheStates {
            type Err = std::convert::Infallible;

            fn visit_cache_node(&mut self, node: &'a CacheNode) -> Result<(), Self::Err> {
                match node.state {
                    CacheState::CacheHit(_) => self.hits += 1,
                    CacheState::CacheMiss(_) => self.misses += 1,
                    CacheState::Uninitialized => panic!("cache node was not populated"),
                }
                self.visit(&node.inner)
            }
        }
        let mut states = CacheStates::default();
        states.visit(&ast).unwrap();
        assert_eq!(states.hits, 4);
        assert_eq!(states.misses, 1);

        // An outer cache hit skips descending into nested nodes.
        let key = serde_json::to_string(&cached_all).unwrap();
        cache.put("split".into(), key, seg, HitSet::empty(), Duration::ZERO);
        let mut outer_hit = QueryAst::from(CacheNode::new(cached_all));
        injector.populate_cache_nodes(&mut outer_hit).await;
        assert!(matches!(
            outer_hit,
            QueryAst::Cache(CacheNode { state: CacheState::CacheHit(_), inner, .. })
                if matches!(*inner, QueryAst::Cache(CacheNode { state: CacheState::Uninitialized, .. }))
        ));
    }

    #[tokio::test]
    async fn test_cache_injector_disabled_cache_marks_only_automatons() {
        struct DisabledCache;
        #[async_trait::async_trait]
        impl PredicateCache for DisabledCache {
            fn is_enabled(&self) -> bool {
                false
            }

            async fn get(&self, _: String, _: String) -> Option<(SegmentId, HitSet)> {
                panic!("disabled cache must not be queried");
            }

            fn put(&self, _: String, _: String, _: SegmentId, _: HitSet, _: Duration) {
                panic!("disabled cache must not be written");
            }
        }

        let regex: QueryAst = serde_json::from_value(
            serde_json::json!({"type": "regex", "field": "body", "regex": "a.*"}),
        )
        .unwrap();
        let ast: QueryAst = CacheNode::new(
            BoolQuery {
                must: vec![QueryAst::MatchAll, regex.clone()],
                ..Default::default()
            }
            .into(),
        )
        .into();

        let mut ast = wrap_automaton_predicates(ast).unwrap();
        let disabled_cache = Arc::new(DisabledCache);
        PredicateCacheInjector {
            cache: disabled_cache.clone(),
            split_id: "split".to_string(),
        }
        .populate_cache_nodes(&mut ast)
        .await;
        MarkAutomatonCacheMisses {
            cache: disabled_cache,
            split_id: "split",
        }
        .visit(&mut ast)
        .expect("MarkAutomatonCacheMisses is infallible");

        let QueryAst::Cache(outer) = &ast else {
            panic!("outer cache node must remain");
        };
        assert!(matches!(outer.state, CacheState::Uninitialized));
        let QueryAst::Bool(bool_query) = outer.inner.as_ref() else {
            panic!("inner bool query must remain");
        };
        let QueryAst::Cache(regex_node) = &bool_query.must[1] else {
            panic!("nested regex must be wrapped");
        };
        assert_eq!(*regex_node.inner, regex);
        assert!(matches!(regex_node.state, CacheState::CacheMiss(_)));
    }

    #[test]
    fn test_cache_hit_returns_correct_docs() {
        let mut schema_builder = Schema::builder();
        let host_field = schema_builder.add_text_field("host", TEXT);
        let schema = schema_builder.build();
        let index = tantivy::IndexBuilder::new()
            .schema(schema.clone())
            .create_in_ram()
            .unwrap();
        let mut index_writer = index.writer_with_num_threads(1, 20_000_000).unwrap();
        for count in 1..13 {
            let mut doc = tantivy::TantivyDocument::default();
            doc.add_text(host_field, format!("host_{count}"));
            for _ in 0..count {
                index_writer.add_document(doc.clone()).unwrap();
            }
        }
        index_writer.commit().unwrap();
        let searcher = index.reader().unwrap().searcher();
        let segment_id = searcher.segment_readers()[0].segment_id();

        let generator =
            std::iter::successors(Some(0u32), |x| Some(x + x.trailing_ones() + 1)).take(500);
        let mut hitset_builder = HitSetBuilder::new();
        for i in generator {
            hitset_builder.insert(i);
        }
        let hitset = hitset_builder.build();

        // this query isn't even valid for that split, but that's not relevant as it won't get run
        let term_query: QueryAst = TermQuery {
            field: "body".to_string(),
            value: "val".to_string(),
        }
        .into();
        let cache_entry = CacheEntry {
            segment_id,
            hits: hitset,
        };
        let ast = CacheNode {
            inner: Box::new(term_query.clone()),
            state: CacheState::CacheHit(Box::new(cache_entry)),
        };
        let cache_hit_query: Box<dyn TantivyQuery> = ast
            .build_tantivy_ast_impl(&BuildTantivyAstContext::for_test(&schema))
            .unwrap()
            .into();

        assert_eq!(cache_hit_query.count(&searcher).unwrap(), 500);
    }

    #[tokio::test]
    async fn test_cache_miss_returns_correct_docs_and_fill_cache() {
        let mut schema_builder = Schema::builder();
        let host_field = schema_builder.add_text_field("host", TEXT);
        let schema = schema_builder.build();
        let index = tantivy::IndexBuilder::new()
            .schema(schema.clone())
            .create_in_ram()
            .unwrap();
        let mut index_writer = index.writer_with_num_threads(1, 20_000_000).unwrap();
        for count in 1..13 {
            let mut doc = tantivy::TantivyDocument::default();
            doc.add_text(host_field, format!("host_{count}"));
            for _ in 0..count {
                index_writer.add_document(doc.clone()).unwrap();
            }
        }
        index_writer.commit().unwrap();
        let searcher = index.reader().unwrap().searcher();
        let segment_id = searcher.segment_readers()[0].segment_id();

        let term_query: QueryAst = TermQuery {
            field: "host".to_string(),
            value: "11".to_string(),
        }
        .into();
        let cache = Arc::new(Mutex::new(HashMap::new()));
        let cache_filler = CacheFiller::new(
            cache.clone(),
            "split_id".to_string(),
            "{some_query}".to_string(),
        );
        let ast = CacheNode {
            inner: Box::new(term_query.clone()),
            state: CacheState::CacheMiss(cache_filler),
        };
        let cache_hit_query: Box<dyn TantivyQuery> = ast
            .build_tantivy_ast_impl(&BuildTantivyAstContext::for_test(&schema))
            .unwrap()
            .into();

        assert_eq!(cache_hit_query.count(&searcher).unwrap(), 11);
        assert_eq!(cache_hit_query.count(&searcher).unwrap(), 11);
        assert_eq!(cache.lock().unwrap().len(), 1);
        let mut cache_entry = cache
            .get("split_id".to_string(), "{some_query}".to_string())
            .await
            .unwrap();
        assert_eq!(cache_entry.0, segment_id);
        let expected = (10 * 11 / 2)..(11 * 12 / 2);
        for doc_id in expected {
            assert_eq!(cache_entry.1.doc(), doc_id);
            cache_entry.1.advance();
        }

        // Each fill reports its own CPU cost, including scorer construction.
        struct CpuWeight(Duration);
        impl Weight for CpuWeight {
            fn scorer(&self, _: &SegmentReader, _: Score) -> tantivy::Result<Box<dyn Scorer>> {
                let start = ThreadTime::now();
                while start.elapsed() < self.0 {
                    std::hint::spin_loop();
                }
                let mut builder = HitSetBuilder::new();
                builder.insert(0);
                Ok(Box::new(builder.build()))
            }

            fn explain(&self, _: &SegmentReader, _: DocId) -> tantivy::Result<Explanation> {
                unreachable!()
            }
        }
        let reader = &searcher.segment_readers()[0];
        for (query, cpu_time) in [
            ("first", Duration::from_millis(20)),
            ("second", Duration::from_millis(2)),
        ] {
            let weight = CacheFillerWeight {
                inner_weight: Box::new(CpuWeight(cpu_time)),
                cache_filler: CacheFiller::new(
                    cache.clone(),
                    "split".to_string(),
                    query.to_string(),
                ),
            };
            let start = ThreadTime::now();
            assert_eq!(weight.scorer(reader, 1.0).unwrap().doc(), 0);
            let elapsed = start.elapsed();
            let entries = cache.lock().unwrap();
            let (segment, hits, measured) = &entries[&("split".to_string(), query.to_string())];
            assert_eq!(*segment, reader.segment_id());
            assert_eq!(hits.size_hint(), 1);
            assert!(*measured >= cpu_time);
            assert!(*measured <= elapsed);
        }
        assert_eq!(cache.lock().unwrap().len(), 3);
    }
}
