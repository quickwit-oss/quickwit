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

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::convert::Infallible;

use serde::{Deserialize, Serialize};
use tantivy::Term;
use tantivy::query::{BooleanQuery, ConstScoreQuery};
use tantivy::schema::{FieldType, IndexRecordOption, Schema};

use super::regex_query::json_str_term_prefix;
use super::{
    CacheNode, CacheState, QueryAstTransformer, RegexQuery, get_or_compile_cached_fst_regex,
};
use crate::InvalidQuery;
use crate::query_ast::{
    BoolQuery, BuildTantivyAst, BuildTantivyAstContext, QueryAst, TantivyQueryAst, TermQuery,
};
use crate::tokenizers::TokenizerManager;

/// TermSetQuery matches the same document set as if it was a union of
/// the equivalent set of TermQueries.
///
/// The text will be used as is, untokenized.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct TermSetQuery {
    pub terms_per_field: BTreeMap<String, BTreeSet<String>>,
}

/// Rewrites eligible string [`TermSetQuery`] nodes into [`RegexQuery`] nodes.
///
/// Run before [`super::PredicateCacheInjector::resolve`] so rewritten predicates share cache keys
/// and automaton hitset warmup; already-resolved cache nodes are left intact.
pub struct TermSetToRegexTransformer<'a> {
    pub schema: &'a Schema,
    pub tokenizer_manager: &'a TokenizerManager,
}

impl QueryAstTransformer for TermSetToRegexTransformer<'_> {
    type Err = Infallible;

    fn transform_term_set(
        &mut self,
        term_set_query: TermSetQuery,
    ) -> Result<Option<QueryAst>, Self::Err> {
        let context = BuildTantivyAstContext {
            schema: self.schema,
            tokenizer_manager: self.tokenizer_manager,
            search_fields: &[],
            with_validation: false,
        };
        if let Some(regex_query) = term_set_query.try_to_regex_query(&context) {
            return Ok(Some(regex_query.into()));
        }
        Ok(Some(term_set_query.into()))
    }

    fn transform_cache_node(
        &mut self,
        cache_node: CacheNode,
    ) -> Result<Option<QueryAst>, Self::Err> {
        // Leave already-resolved cache nodes intact so we never diverge from their cache key.
        if !matches!(cache_node.state, CacheState::Uninitialized) {
            return Ok(Some(cache_node.into()));
        }
        Ok(self
            .transform(*cache_node.inner)?
            .map(|inner| CacheNode::new(inner).into()))
    }
}

impl TermSetQuery {
    /// Rewrites a single-field indexed string (or string-only JSON) term set of >=2 terms into an
    /// equivalent [`RegexQuery`]. Returns `None` for multi-field, non-indexed, non-string or
    /// mixed-type JSON, or <2-term sets (0 terms must match nothing; 1 term keeps direct lookup
    /// and `required_terms` pruning), or when FST DFA compilation fails (e.g., state limit).
    fn try_to_regex_query(&self, context: &BuildTantivyAstContext) -> Option<RegexQuery> {
        if self.terms_per_field.len() != 1 {
            return None;
        }
        let (full_path, values) = self.terms_per_field.iter().next()?;
        if values.len() < 2 {
            return None;
        }
        let (field, entry, path) =
            super::utils::find_field_or_hit_dynamic(full_path, context.schema)?;
        let (tokenizer_name, json_path) = match entry.field_type() {
            FieldType::Str(opts) => (opts.get_indexing_options()?.tokenizer(), None),
            FieldType::JsonObject(opts) => (
                opts.get_text_indexing_options()?.tokenizer(),
                Some(json_str_term_prefix(field, path, opts)),
            ),
            _ => return None,
        };
        let terms = self.make_term_iterator(context).ok()?;
        let prefix = json_path.as_deref().unwrap_or_default();
        let mut literals = Vec::with_capacity(terms.len());
        for term in &terms {
            // Mixed string/numeric JSON sets fail `strip_prefix` and keep the exact plan.
            let bytes = term.serialized_value_bytes().strip_prefix(prefix)?;
            literals.push(std::str::from_utf8(bytes).ok()?);
        }
        if literals.len() < 2 {
            return None;
        }
        literals.sort_unstable();
        let does_lowercasing = context
            .tokenizer_manager
            .tokenizer_does_lowercasing(tokenizer_name)
            .unwrap_or(false);
        let mut pattern = String::new();
        if does_lowercasing {
            // Preserve exact case-sensitive matching; `RegexQuery::to_resolved` otherwise adds
            // `(?i)`.
            pattern.push_str("(?-i)(");
        }
        for (i, literal) in literals.iter().enumerate() {
            if i != 0 {
                pattern.push('|');
            }
            regex_syntax::escape_into(literal, &mut pattern);
        }
        if does_lowercasing {
            pattern.push(')');
        }
        get_or_compile_cached_fst_regex(&pattern)?;
        Some(RegexQuery {
            field: full_path.clone(),
            regex: pattern,
        })
    }

    fn has_fast_only_field(&self, context: &BuildTantivyAstContext) -> bool {
        for full_path in self.terms_per_field.keys() {
            if let Some((_, field_entry, _)) =
                super::utils::find_field_or_hit_dynamic(full_path, context.schema)
                && field_entry.is_fast()
                && !field_entry.is_indexed()
            {
                return true;
            }
        }
        false
    }

    fn build_bool_query(
        &self,
        context: &BuildTantivyAstContext,
    ) -> Result<TantivyQueryAst, InvalidQuery> {
        let should_clauses = self
            .terms_per_field
            .iter()
            .flat_map(|(full_path, values)| {
                values.iter().map(|value| {
                    QueryAst::Term(TermQuery {
                        field: full_path.to_string(),
                        value: value.to_string(),
                    })
                })
            })
            .collect();

        let bool_query = BoolQuery {
            should: should_clauses,
            ..Default::default()
        };

        bool_query.build_tantivy_ast_impl(context)
    }

    // Build a union of normalized terms, using exact dictionary lookups rather than an automaton.
    fn build_term_disjunction(
        &self,
        context: &BuildTantivyAstContext,
    ) -> Result<TantivyQueryAst, InvalidQuery> {
        let terms = self.make_term_iterator(context)?;
        let term_queries = terms
            .into_iter()
            .map(|term| {
                Box::new(tantivy::query::TermQuery::new(
                    term,
                    IndexRecordOption::Basic,
                )) as Box<dyn crate::TantivyQuery>
            })
            .collect();
        // Score the union, not each term: matching several terms still contributes only 1.0.
        // Basic postings and query_terms also ensure warmup never requests positions.
        let disjunction = BooleanQuery::union(term_queries);
        Ok(ConstScoreQuery::new(Box::new(disjunction), 1.0).into())
    }

    fn make_term_iterator(
        &self,
        context: &BuildTantivyAstContext,
    ) -> Result<HashSet<Term>, InvalidQuery> {
        let mut terms: HashSet<Term> = HashSet::default();

        for (full_path, values) in &self.terms_per_field {
            for value in values {
                // Mapping a text (field, value) is non-trivial:
                // It depends on the schema of course, and can actually result in a disjunction of
                // multiple terms if the query targets a dynamic field (due to the
                // different types).
                //
                // Here, we ensure the logic is the same as for a TermQuery, by creating the term
                // query and extracting the terms from the resulting `TermQuery`.
                let term_query = TermQuery {
                    field: full_path.to_string(),
                    value: value.to_string(),
                };
                let ast = term_query.build_tantivy_ast_call(context)?;
                let tantivy_query: Box<dyn crate::TantivyQuery> = ast.simplify().into();
                tantivy_query.query_terms(&mut |term, _| {
                    terms.insert(term.clone());
                });
            }
        }
        Ok(terms)
    }
}

impl BuildTantivyAst for TermSetQuery {
    fn build_tantivy_ast_impl(
        &self,
        context: &BuildTantivyAstContext,
    ) -> Result<TantivyQueryAst, InvalidQuery> {
        if self.has_fast_only_field(context) {
            self.build_bool_query(context)
        } else {
            self.build_term_disjunction(context)
        }
    }
}

impl From<TermSetQuery> for QueryAst {
    fn from(term_set_query: TermSetQuery) -> Self {
        QueryAst::TermSet(term_set_query)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use tantivy::schema::{FAST, INDEXED, Schema};

    use super::TermSetQuery;
    use crate::query_ast::{BuildTantivyAst, BuildTantivyAstContext};

    #[test]
    fn test_term_set_query_with_fast_only_field_returns_bool_query() {
        let mut schema_builder = Schema::builder();
        schema_builder.add_u64_field("fast_field", FAST);
        let schema = schema_builder.build();

        let terms_per_field = BTreeMap::from([(
            "fast_field".to_string(),
            BTreeSet::from(["1".to_string(), "2".to_string()]),
        )]);
        let term_set_query = TermSetQuery { terms_per_field };

        let tantivy_query_ast = term_set_query
            .build_tantivy_ast_call(&BuildTantivyAstContext::for_test(&schema))
            .unwrap();

        let bool_query = tantivy_query_ast
            .as_bool_query()
            .expect("Expected BoolQuery for fast-only field, but got a different query type");
        assert_eq!(bool_query.should.len(), 2);
        assert_eq!(bool_query.must.len(), 0);
        assert_eq!(bool_query.must_not.len(), 0);
        assert_eq!(bool_query.filter.len(), 0);
    }

    #[test]
    fn test_term_set_query_with_indexed_field_uses_disjunction() {
        let mut schema_builder = Schema::builder();
        schema_builder.add_u64_field("indexed_field", FAST | INDEXED);
        let schema = schema_builder.build();

        let terms_per_field = BTreeMap::from([(
            "indexed_field".to_string(),
            BTreeSet::from(["1".to_string(), "2".to_string()]),
        )]);
        let term_set_query = TermSetQuery { terms_per_field };

        let tantivy_query_ast = term_set_query
            .build_tantivy_ast_call(&BuildTantivyAstContext::for_test(&schema))
            .unwrap();

        let leaf = tantivy_query_ast.as_leaf().unwrap();
        let debug_str = format!("{leaf:?}");
        assert!(debug_str.starts_with("Const(score=1, query=BooleanQuery"));
        assert!(!debug_str.contains("TermSetQuery"));
        let mut terms = BTreeSet::new();
        leaf.query_terms(&mut |term, needs_positions| {
            assert!(!needs_positions);
            terms.insert(term.clone());
        });
        assert_eq!(terms.len(), 2);
    }

    #[test]
    fn test_term_set_to_regex_transformer_ineligible_and_cache_nodes() {
        use tantivy::schema::STRING;

        use super::TermSetToRegexTransformer;
        use crate::create_default_quickwit_tokenizer_manager;
        use crate::query_ast::{CacheNode, HitSet, QueryAst, QueryAstTransformer, RegexQuery};

        let mut schema_builder = Schema::builder();
        schema_builder.add_text_field("service", STRING);
        schema_builder.add_text_field("fast_text", FAST);
        schema_builder.add_u64_field("status_code", INDEXED);
        schema_builder.add_json_field("attrs", STRING);
        let schema = schema_builder.build();
        let tokenizer_manager = create_default_quickwit_tokenizer_manager();
        let mut transformer = TermSetToRegexTransformer {
            schema: &schema,
            tokenizer_manager: &tokenizer_manager,
        };

        let term_set = |entries: &[(&str, &[&str])]| -> QueryAst {
            TermSetQuery {
                terms_per_field: entries
                    .iter()
                    .map(|(f, vs)| {
                        (
                            (*f).to_string(),
                            vs.iter().map(|v| (*v).to_string()).collect(),
                        )
                    })
                    .collect(),
            }
            .into()
        };

        // Exceeds tantivy-fst's 1_000-state DFA budget, exercising compile-failure fallback.
        let oversized: Vec<String> = (0..200).map(|i| format!("svc-{i:03}-prod")).collect();
        let oversized_refs: Vec<&str> = oversized.iter().map(String::as_str).collect();

        // Ineligible cases must stay untouched as `TermSetQuery`.
        for ast in [
            term_set(&[("service", &[])]),
            term_set(&[("service", &["api"])]),
            term_set(&[("service", &["a", "b"]), ("attrs.env", &["prod"])]),
            term_set(&[("fast_text", &["a", "b"])]),
            term_set(&[("status_code", &["200", "500"])]),
            term_set(&[("missing_field", &["a", "b"])]),
            term_set(&[("attrs.level", &["42", "WARN"])]),
            term_set(&[("service", &oversized_refs)]),
        ] {
            let Ok(out) = transformer.transform(ast.clone());
            assert_eq!(out, Some(ast));
        }

        // Uninitialized CacheNode rewrites inner TermSet; resolved CacheNode stays intact.
        let eligible = term_set(&[("service", &["b", "a"])]);
        let expected_regex = QueryAst::Regex(RegexQuery {
            field: "service".to_string(),
            regex: "a|b".to_string(),
        });
        let Ok(uninit_out) = transformer.transform(CacheNode::new(eligible.clone()).into());
        assert_eq!(uninit_out, Some(CacheNode::new(expected_regex).into()));

        let mut resolved_node = CacheNode::new(eligible);
        resolved_node.set_hits(
            tantivy::index::SegmentId::generate_random(),
            HitSet::empty(),
        );
        let resolved: QueryAst = resolved_node.into();
        let Ok(resolved_out) = transformer.transform(resolved.clone());
        assert_eq!(resolved_out, Some(resolved));
    }
}
