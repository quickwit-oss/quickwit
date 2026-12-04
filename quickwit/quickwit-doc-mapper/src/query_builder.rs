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
use std::convert::Infallible;
use std::ops::Bound;

use quickwit_query::query_ast::{
    BuildTantivyAstContext, CacheNode, CacheState, CalcFieldQuery, FieldPresenceQuery,
    FullTextQuery, PhrasePrefixQuery, QueryAst, QueryAstTransformer, QueryAstVisitor, RangeQuery,
    RegexQuery, TermSetQuery, TermSetToRegexTransformer, WildcardQuery,
};
use quickwit_query::tokenizers::TokenizerManager;
use quickwit_query::{InvalidQuery, find_field_or_hit_dynamic};
use tantivy::Term;
use tantivy::query::Query;
use tantivy::schema::{Field, Schema};
use tracing::error;

use crate::doc_mapper::FastFieldWarmupInfo;
use crate::{Automaton, AutomatonWarmup, QueryParserError, TermRange, WarmupInfo};

/// Collects fast fields needed to evaluate the query, including optional and negated clauses.
/// Unlike `WarmupInfo::required_terms`, these are not logically required matches.
struct GetRequiredFastFieldsVisitor<'a> {
    schema: &'a Schema,
    fields: HashSet<FastFieldWarmupInfo>,
}

impl GetRequiredFastFieldsVisitor<'_> {
    /// Term queries read columns only when the field is fast but not indexed.
    fn add_field_if_not_indexed(&mut self, field_name: &str) {
        let Some((_field, field_entry, path)) = find_field_or_hit_dynamic(field_name, self.schema)
        else {
            return;
        };
        if !field_entry.is_fast() || field_entry.is_indexed() {
            return;
        }
        self.fields.insert(FastFieldWarmupInfo {
            name: if path.is_empty() {
                field_entry.name().to_string()
            } else {
                format!("{}.{}", field_entry.name(), path)
            },
            with_subfields: false,
        });
    }
}

impl<'a> QueryAstVisitor<'a> for GetRequiredFastFieldsVisitor<'_> {
    type Err = Infallible;

    fn visit_range(&mut self, range_query: &'a RangeQuery) -> Result<(), Infallible> {
        self.fields.insert(FastFieldWarmupInfo {
            name: range_query.field.to_string(),
            with_subfields: false,
        });
        Ok(())
    }

    fn visit_term_set(&mut self, term_set_query: &'a TermSetQuery) -> Result<(), Infallible> {
        for field in term_set_query.terms_per_field.keys() {
            self.add_field_if_not_indexed(field);
        }
        Ok(())
    }

    fn visit_term(
        &mut self,
        term_query: &'a quickwit_query::query_ast::TermQuery,
    ) -> Result<(), Infallible> {
        self.add_field_if_not_indexed(&term_query.field);
        Ok(())
    }

    fn visit_full_text(&mut self, full_text_query: &'a FullTextQuery) -> Result<(), Infallible> {
        // Only a raw or unspecified tokenizer permits a full-text query to use columns.
        if !matches!(
            full_text_query.params.tokenizer.as_deref(),
            None | Some("raw")
        ) {
            return Ok(());
        }
        self.add_field_if_not_indexed(&full_text_query.field);
        Ok(())
    }

    fn visit_exists(&mut self, exists_query: &'a FieldPresenceQuery) -> Result<(), Infallible> {
        let fields = exists_query.find_field_and_subfields(self.schema);
        for (_, field_entry, path) in fields {
            if !field_entry.is_fast() {
                continue;
            }
            if field_entry.field_type().is_json() {
                let full_path = format!("{}.{}", field_entry.name(), path);
                self.fields.insert(FastFieldWarmupInfo {
                    name: full_path,
                    with_subfields: true,
                });
            } else if path.is_empty() {
                self.fields.insert(FastFieldWarmupInfo {
                    name: field_entry.name().to_string(),
                    with_subfields: false,
                });
            } else {
                error!(
                    field_entry = field_entry.name(),
                    path, "only JSON type supports subfields"
                );
            }
        }
        Ok(())
    }

    fn visit_calc_field(&mut self, query: &'a CalcFieldQuery) -> Result<(), Infallible> {
        let Ok(inferred_types) = tantivy::jitexpr::ast::infer_types(&query.expression) else {
            // Query construction handles invalid expressions after warmup collection.
            return Ok(());
        };
        for (field_name, _inferred_type_set) in inferred_types {
            self.fields.insert(FastFieldWarmupInfo {
                name: field_name.to_string(),
                with_subfields: false,
            });
        }
        Ok(())
    }
}

/// Build a query and retain its cache-resolved AST for installing warmup results.
pub(crate) fn build_query(
    query_ast: QueryAst,
    context: &BuildTantivyAstContext,
) -> Result<(Box<dyn Query>, WarmupInfo, QueryAst), QueryParserError> {
    let Ok(query_ast) = (TermSetToRegexTransformer {
        schema: context.schema,
        tokenizer_manager: context.tokenizer_manager,
    })
    .transform(query_ast);
    let query_ast = query_ast.unwrap_or(QueryAst::MatchAll);
    // Visit after cache injection: cache hits do not evaluate the underlying predicate,
    // while uninitialized cache nodes and cache misses still need their input columns.
    let mut fast_fields_visitor = GetRequiredFastFieldsVisitor {
        schema: context.schema,
        fields: HashSet::new(),
    };
    // This cannot fail. The error type is Infallible.
    let Ok(_) = fast_fields_visitor.visit(&query_ast);

    let (query, required_terms) = query_ast.build_tantivy_query_and_required_terms(context)?;

    let (term_ranges_grouped_by_field, automatons_grouped_by_field) =
        extract_prefix_term_ranges_and_automaton(
            &query_ast,
            context.schema,
            context.tokenizer_manager,
            false,
        )?;

    let mut terms_grouped_by_field: HashMap<Field, HashMap<_, bool>> = Default::default();
    query.query_terms(&mut |term, need_position| {
        let field = term.field();
        if !context.schema.get_field_entry(field).is_indexed() {
            return;
        }
        *terms_grouped_by_field
            .entry(field)
            .or_default()
            .entry(term.clone())
            .or_default() |= need_position;
    });

    let warmup_info = WarmupInfo {
        terms_grouped_by_field,
        term_ranges_grouped_by_field,
        fast_fields: fast_fields_visitor.fields,
        automatons_grouped_by_field,
        required_terms,
        ..WarmupInfo::default()
    };

    Ok((query, warmup_info, query_ast))
}

/// Converts a `prefix` term into the equivalent term range.
///
/// The resulting range is `[prefix, next_prefix)`, that is:
/// - start bound: `Included(prefix)`
/// - end bound: `Excluded(next lexicographic term after the prefix)`
///
/// "abc"    -> start: "abc", end: "abd" (excluded)
/// "ab\xFF" -> start: "ab\xFF", end: "ac" (excluded)
/// "\xFF\xFF" -> start: "\xFF\xFF", end: Unbounded
fn prefix_term_to_range(prefix: Term) -> (Bound<Term>, Bound<Term>) {
    // Start from the given prefix and try to find the successor
    let mut end_bound = prefix.clone();
    let mut end_bound_value_bytes = prefix.serialized_value_bytes().to_vec();
    while !end_bound_value_bytes.is_empty() {
        let last_byte = end_bound_value_bytes.last_mut().unwrap();
        if *last_byte != u8::MAX {
            *last_byte += 1;
            // The last non-`u8::MAX` byte incremented
            // gives us the exclusive upper bound.
            end_bound.set_bytes(&end_bound_value_bytes);
            return (Bound::Included(prefix), Bound::Excluded(end_bound));
        }
        // pop u8::MAX byte and try next
        end_bound_value_bytes.pop();
    }
    // All bytes were `u8::MAX`: there is no successor, so the upper bound is unbounded.
    (Bound::Included(prefix), Bound::Unbounded)
}

type PositionNeeded = bool;

struct ExtractPrefixTermRangesAndAutomatons<'a> {
    schema: &'a Schema,
    tokenizer_manager: &'a TokenizerManager,
    cache_predicates: bool,
    term_ranges_to_warm_up: HashMap<Field, HashMap<TermRange, PositionNeeded>>,
    automatons_to_warm_up: AutomatonWarmupInfo,
}

impl<'a> ExtractPrefixTermRangesAndAutomatons<'a> {
    fn with_schema(
        schema: &'a Schema,
        tokenizer_manager: &'a TokenizerManager,
        cache_predicates: bool,
    ) -> Self {
        ExtractPrefixTermRangesAndAutomatons {
            schema,
            tokenizer_manager,
            cache_predicates,
            term_ranges_to_warm_up: HashMap::new(),
            automatons_to_warm_up: HashMap::new(),
        }
    }

    fn add_prefix_term(
        &mut self,
        term: Term,
        max_expansions: u32,
        position_needed: PositionNeeded,
    ) {
        let field = term.field();
        let (start, end) = prefix_term_to_range(term);
        let term_range = TermRange {
            start,
            end,
            limit: Some(max_expansions as u64),
        };
        *self
            .term_ranges_to_warm_up
            .entry(field)
            .or_default()
            .entry(term_range)
            .or_default() |= position_needed;
    }

    fn predicate_warmup(&self, query_ast: &QueryAst) -> Result<AutomatonWarmup, InvalidQuery> {
        if !self.cache_predicates {
            return Ok(AutomatonWarmup::postings_only());
        }

        let cache_key = serde_json::to_string(query_ast)?;
        Ok(AutomatonWarmup::cache_hits(HashSet::from([cache_key])))
    }

    fn add_automaton_warmup(
        &mut self,
        field: Field,
        automaton: Automaton,
        warmup: AutomatonWarmup,
    ) {
        self.automatons_to_warm_up
            .entry(field)
            .or_default()
            .entry(automaton)
            .or_default()
            .merge(warmup);
    }
}

impl<'a, 'b: 'a> QueryAstVisitor<'a> for ExtractPrefixTermRangesAndAutomatons<'b> {
    type Err = InvalidQuery;

    fn visit_cache_node(&mut self, node: &'a CacheNode) -> Result<(), Self::Err> {
        if matches!(node.state, CacheState::CacheHit(_)) {
            return Ok(());
        }
        // Only resolved misses can retain prepared hitsets. Scored queries leave nodes
        // uninitialized and need postings for their ordinary query execution.
        let previous = self.cache_predicates;
        self.cache_predicates = matches!(node.state, CacheState::CacheMiss(_));
        let result = self.visit(&node.inner);
        self.cache_predicates = previous;
        result
    }

    fn visit_full_text(&mut self, full_text_query: &'a FullTextQuery) -> Result<(), Self::Err> {
        if let Some(prefix_term) =
            full_text_query.get_prefix_term(self.schema, self.tokenizer_manager)
        {
            // the max_expansion expansion of a bool prefix query is used for the fuzzy part of the
            // query, not for the expension to a range request.
            // see https://github.com/elastic/elasticsearch/blob/6ad48306d029e6e527c0481e2e9880bd2f06b239/docs/reference/query-dsl/match-bool-prefix-query.asciidoc#parameters
            self.add_prefix_term(prefix_term, u32::MAX, false);
        }
        Ok(())
    }

    fn visit_phrase_prefix(
        &mut self,
        phrase_prefix: &'a PhrasePrefixQuery,
    ) -> Result<(), Self::Err> {
        let phrase_prefix_terms = match phrase_prefix.get_terms(self.schema, self.tokenizer_manager)
        {
            Ok(terms) => terms,
            Err(InvalidQuery::SchemaError(_)) | Err(InvalidQuery::FieldDoesNotExist { .. }) => {
                return Ok(());
            } /* the query will be nullified when casting to a tantivy ast */
            Err(e) => return Err(e),
        };
        if let Some((_, term)) = phrase_prefix_terms.term_positions.last() {
            self.add_prefix_term(
                term.clone(),
                phrase_prefix_terms.max_expansions,
                phrase_prefix_terms.term_positions.len() > 1,
            );
        }
        Ok(())
    }

    fn visit_wildcard(&mut self, wildcard_query: &'a WildcardQuery) -> Result<(), Self::Err> {
        let (field, path, regex) =
            match wildcard_query.to_regex(self.schema, self.tokenizer_manager) {
                Ok(res) => res,
                /* the query will be nullified when casting to a tantivy ast */
                Err(InvalidQuery::FieldDoesNotExist { .. }) => return Ok(()),
                Err(e) => return Err(e),
            };

        let warmup = self.predicate_warmup(&QueryAst::Wildcard(wildcard_query.clone()))?;
        self.add_automaton_warmup(field, Automaton::Regex(path, regex), warmup);
        Ok(())
    }

    fn visit_regex(&mut self, regex_query: &'a RegexQuery) -> Result<(), Self::Err> {
        let resolved = match regex_query.to_resolved(self.schema, Some(self.tokenizer_manager)) {
            Ok(res) => res,
            /* the query will be nullified when casting to a tantivy ast */
            Err(InvalidQuery::FieldDoesNotExist { .. }) => return Ok(()),
            Err(e) => return Err(e),
        };
        let warmup = self.predicate_warmup(&QueryAst::Regex(regex_query.clone()))?;
        self.add_automaton_warmup(
            resolved.field,
            Automaton::Regex(resolved.json_path, resolved.regex),
            warmup,
        );
        Ok(())
    }

    fn visit_calc_field(&mut self, calc_field_query: &'a CalcFieldQuery) -> Result<(), Self::Err> {
        let Some(regex_query) = calc_field_query.try_prefilter_regex_query(self.schema) else {
            return Ok(());
        };
        let resolved = regex_query.to_resolved(self.schema, Some(self.tokenizer_manager))?;
        self.add_automaton_warmup(
            resolved.field,
            Automaton::Regex(resolved.json_path, resolved.regex),
            AutomatonWarmup::postings_only(),
        );
        Ok(())
    }
}

type TermRangeWarmupInfo = HashMap<Field, HashMap<TermRange, PositionNeeded>>;
type AutomatonWarmupInfo = HashMap<Field, HashMap<Automaton, AutomatonWarmup>>;

fn extract_prefix_term_ranges_and_automaton(
    query_ast: &QueryAst,
    schema: &Schema,
    tokenizer_manager: &TokenizerManager,
    cache_predicates: bool,
) -> anyhow::Result<(TermRangeWarmupInfo, AutomatonWarmupInfo)> {
    let mut visitor = ExtractPrefixTermRangesAndAutomatons::with_schema(
        schema,
        tokenizer_manager,
        cache_predicates,
    );
    visitor.visit(query_ast)?;
    Ok((
        visitor.term_ranges_to_warm_up,
        visitor.automatons_to_warm_up,
    ))
}

#[cfg(test)]
mod test {
    use std::collections::{HashMap, HashSet};
    use std::ops::Bound;

    use quickwit_common::shared_consts::FIELD_PRESENCE_FIELD_NAME;
    use quickwit_query::query_ast::{
        BoolQuery, BuildTantivyAstContext, CacheNode, CalcFieldQuery, FullTextMode, FullTextParams,
        PhrasePrefixQuery, QueryAst, QueryAstVisitor, RegexQuery, UserInputQuery, WildcardQuery,
        query_ast_from_user_text,
    };
    use quickwit_query::{
        BooleanOperand, MatchAllOrNone, create_default_quickwit_tokenizer_manager,
    };
    use tantivy::Term;
    use tantivy::jitexpr::ast::deserialize;
    use tantivy::schema::{
        DateOptions, DateTimePrecision, FAST, INDEXED, STORED, STRING, Schema, TEXT,
    };

    use super::{
        AutomatonWarmupInfo, ExtractPrefixTermRangesAndAutomatons, build_query,
        extract_prefix_term_ranges_and_automaton,
    };
    use crate::{
        Automaton, AutomatonWarmup, DYNAMIC_FIELD_NAME, FastFieldWarmupInfo, SOURCE_FIELD_NAME,
        TermRange, WarmupInfo,
    };

    fn calc_field(expression: &str) -> QueryAst {
        CalcFieldQuery {
            expression: deserialize(expression).unwrap(),
        }
        .into()
    }

    fn terms(field: &str, values: &[&str]) -> QueryAst {
        quickwit_query::query_ast::TermSetQuery {
            terms_per_field: [(
                field.to_string(),
                values.iter().map(|value| value.to_string()).collect(),
            )]
            .into(),
        }
        .into()
    }

    #[test]
    fn test_term_set_regex_hits_scores_and_fallback() -> anyhow::Result<()> {
        use tantivy::collector::TopDocs;
        use tantivy::{Index, doc};

        let mut builder = Schema::builder();
        let field = builder.add_text_field("service", STRING);
        let schema = builder.build();
        let index = Index::create_in_ram(schema.clone());
        let mut writer = index.writer_with_num_threads(1, 20_000_000)?;
        // Each term is below the raw tokenizer's length limit; together they exceed the
        // regex compiler's state budget. The fallback must retain even the last term.
        let services: Vec<_> = (0..128).map(|n| format!("svc-{n:03}-production")).collect();
        let large: Vec<_> = std::iter::once("x|y")
            .chain(services.iter().map(String::as_str))
            .collect();
        for document in [
            doc!(field => "a.b"),
            doc!(field => "x|y"),
            doc!(field => "a.b", field => "x|y"),
            doc!(field => "axb"),
            doc!(field => "A.B"),
            doc!(field => "x"),
            doc!(field => "a.b-extra"),
            doc!(field => services.last().unwrap().as_str()),
            doc!(field => "svc.000"),
            doc!(field => "svc.255"),
            doc!(field => "svc.256"),
        ] {
            writer.add_document(document)?;
        }
        writer.commit()?;
        let searcher = index.reader()?.searcher();
        let ctx = BuildTantivyAstContext::for_test(&schema).without_validation();
        let wide: Vec<_> = (0..256).map(|n| format!("svc.{n:03}")).collect();
        for (values, regex_plan, expected) in [
            (vec!["a.b", "x|y", "missing"], true, vec![0, 1, 2]),
            (wide.iter().map(String::as_str).collect(), true, vec![8, 9]),
            (large, false, vec![1, 2, 7]),
            (vec![], false, vec![]),
        ] {
            let (query, warmup, _) = build_query(terms("service", &values), &ctx)?;
            assert_eq!(
                warmup.automatons_grouped_by_field.contains_key(&field),
                regex_plan
            );
            assert_eq!(
                warmup.terms_grouped_by_field.contains_key(&field),
                !regex_plan && !values.is_empty()
            );
            let hits = searcher.search(&*query, &TopDocs::with_limit(10).order_by_score())?;
            let hits: Vec<_> = hits
                .into_iter()
                .map(|(score, addr)| {
                    assert_eq!(score, 1.0);
                    addr.doc_id
                })
                .collect();
            assert_eq!(hits, expected);
        }
        Ok(())
    }

    #[test]
    fn test_term_set_regex_json_path_and_mixed_types() {
        let mut builder = Schema::builder();
        let dynamic = builder.add_json_field(DYNAMIC_FIELD_NAME, STRING);
        let schema = builder.build();
        let ctx = BuildTantivyAstContext::for_test(&schema);
        let mut path = Term::from_field_json_path(dynamic, "custom.level", false);
        path.append_type_and_str("");
        let (_, warmup, _) = build_query(terms("custom.level", &["ERROR", "WARN"]), &ctx).unwrap();
        assert_eq!(
            warmup.automatons_grouped_by_field[&dynamic],
            HashMap::from([(
                Automaton::Regex(
                    Some(path.serialized_value_bytes().to_vec()),
                    "ERROR|WARN".into()
                ),
                AutomatonWarmup::postings_only(),
            )])
        );
        let (_, warmup, _) = build_query(terms("custom.level", &["42", "WARN"]), &ctx).unwrap();
        assert!(warmup.automatons_grouped_by_field.is_empty());
        assert!(warmup.terms_grouped_by_field[&dynamic].len() >= 2);

        // Lowercasing text fields must stay case-sensitive (not rewritten to `(?i)`).
        let mut text_builder = Schema::builder();
        let text_field = text_builder.add_text_field("event_type", TEXT);
        let text_schema = text_builder.build();
        let text_ctx = BuildTantivyAstContext::for_test(&text_schema);
        let (_, warmup, _) = build_query(
            terms("event_type", &["PushEvent", "CreateEvent"]),
            &text_ctx,
        )
        .unwrap();
        assert_eq!(
            warmup.automatons_grouped_by_field[&text_field],
            HashMap::from([(
                Automaton::Regex(None, "(?-i)(CreateEvent|PushEvent)".into()),
                AutomatonWarmup::postings_only(),
            )])
        );
    }

    fn expected_fast_fields(names: &[&str]) -> HashSet<FastFieldWarmupInfo> {
        let mut fields = HashSet::with_capacity(names.len());
        for name in names {
            fields.insert(FastFieldWarmupInfo {
                name: (*name).to_string(),
                with_subfields: false,
            });
        }
        fields
    }

    fn warmup_info(query: QueryAst) -> WarmupInfo {
        // Input names are resolved per segment by Tantivy, not filtered by the builder's schema.
        let schema = Schema::builder().build();
        let context = BuildTantivyAstContext::for_test(&schema);
        build_query(query, &context).unwrap().1
    }

    #[test]
    fn test_calc_field_warmup_collects_nested_inputs_and_deduplicates() {
        let query = calc_field(
            "(AND (GT (ADD duration duration) #computed) (EQ (LOWER custom.label) \
             \"ignored.field\"))",
        );
        assert_eq!(
            warmup_info(query),
            WarmupInfo {
                fast_fields: expected_fast_fields(&["duration", "#computed", "custom.label"]),
                ..Default::default()
            }
        );
    }

    #[test]
    fn test_calc_field_warmup_constants_need_no_fields() {
        for expression in ["true", "false", "(EQ 1i64 1i64)"] {
            assert_eq!(warmup_info(calc_field(expression)), WarmupInfo::default());
        }
    }

    #[test]
    fn test_calc_field_warmup_visits_boolean_boost_and_uninitialized_cache_nodes() {
        let query: QueryAst = BoolQuery {
            must: vec![calc_field("must_field")],
            must_not: vec![calc_field("must_not_field")],
            should: vec![calc_field("should_field").boost(Some(2.0f32.try_into().unwrap()))],
            filter: vec![CacheNode::new(calc_field("filter_field")).into()],
            ..Default::default()
        }
        .into();
        assert_eq!(
            warmup_info(query).fast_fields,
            expected_fast_fields(&[
                "must_field",
                "must_not_field",
                "should_field",
                "filter_field"
            ])
        );
    }

    #[test]
    fn test_calc_field_regex_extract_eq_warmup() {
        let mut schema_builder = Schema::builder();
        let service = schema_builder.add_text_field("service", STRING | FAST);
        schema_builder.add_text_field("tokenized", TEXT | FAST);
        schema_builder.add_text_field("fast_only", FAST);
        let schema = schema_builder.build();
        let context = BuildTantivyAstContext::for_test(&schema);

        // The predicate always reads the fast field. It may also read postings of terms accepted
        // by the prefilter when the field uses the raw tokenizer for both indexing and fast fields.
        for (expression, fast_field, expected_prefilter) in [
            (
                r#"(EQ (REGEXP_EXTRACT service "^svc-([a-z]+)-prod$" 1u64) "api")"#,
                "service",
                Some("svc-api-prod"),
            ),
            (
                r#"(EQ (REGEXP_EXTRACT service "svc-([a-z]+)-prod" 1u64) "api")"#,
                "service",
                Some("(?s:.*)svc-api-prod(?s:.*)"),
            ),
            (
                r#"(EQ (REGEXP_EXTRACT tokenized "^svc-([a-z]+)-prod$" 1u64) "api")"#,
                "tokenized",
                None,
            ),
            (
                r#"(EQ (REGEXP_EXTRACT fast_only "^svc-([a-z]+)-prod$" 1u64) "api")"#,
                "fast_only",
                None,
            ),
            (
                r#"(EQ (REGEXP_EXTRACT service "(?m)^svc-([a-z]+)" 1u64) "api")"#,
                "service",
                None,
            ),
        ] {
            let (_, warmup, _) = build_query(calc_field(expression), &context).unwrap();
            assert_eq!(
                warmup.fast_fields,
                expected_fast_fields(&[fast_field]),
                "{expression}"
            );
            let expected_automatons: AutomatonWarmupInfo = expected_prefilter
                .map(|regex| {
                    let automaton = Automaton::Regex(None, regex.to_string());
                    (
                        service,
                        HashMap::from([(automaton, AutomatonWarmup::postings_only())]),
                    )
                })
                .into_iter()
                .collect();
            assert_eq!(
                warmup.automatons_grouped_by_field, expected_automatons,
                "{expression}"
            );
        }
    }

    #[test]
    fn test_automaton_warmup_deduplicates_predicates_and_preserves_cache_keys() {
        let mut schema_builder = Schema::builder();
        let service = schema_builder.add_text_field("service", STRING | FAST);
        let schema = schema_builder.build();
        let context = BuildTantivyAstContext::for_test(&schema);
        let regex: QueryAst = RegexQuery {
            field: "service".to_string(),
            regex: "api".to_string(),
        }
        .into();
        let wildcard: QueryAst = WildcardQuery {
            field: "service".to_string(),
            value: "api".to_string(),
            lenient: false,
            case_insensitive: false,
        }
        .into();
        let prefilter = calc_field(r#"(EQ (REGEXP_EXTRACT service "^([a-z]+)$" 1u64) "api")"#);
        let cache_keys = HashSet::from([
            serde_json::to_string(&regex).unwrap(),
            serde_json::to_string(&wildcard).unwrap(),
        ]);
        // A warmup-only prefilter sharing the automaton must not erase or add cache keys.
        for filter in [
            vec![
                prefilter.clone(),
                regex.clone(),
                wildcard.clone(),
                regex.clone(),
            ],
            vec![regex, wildcard, prefilter],
        ] {
            let query: QueryAst = BoolQuery {
                filter,
                ..Default::default()
            }
            .into();
            let (_, automatons) = extract_prefix_term_ranges_and_automaton(
                &query,
                context.schema,
                context.tokenizer_manager,
                true,
            )
            .unwrap();
            assert_eq!(
                automatons,
                HashMap::from([(
                    service,
                    HashMap::from([(
                        Automaton::Regex(None, "api".to_string()),
                        AutomatonWarmup {
                            warm_postings: true,
                            cache_keys: cache_keys.clone(),
                        }
                    )]),
                )])
            );
            // Without query caching, the plan must only warm postings.
            let (_, warmup, _) = build_query(query, &context).unwrap();
            assert_eq!(
                warmup.automatons_grouped_by_field,
                HashMap::from([(
                    service,
                    HashMap::from([(
                        Automaton::Regex(None, "api".to_string()),
                        AutomatonWarmup::postings_only(),
                    )]),
                )])
            );
        }
    }

    #[test]
    fn test_calc_field_regex_extract_eq_warmup_on_dynamic_field() {
        let mut schema_builder = Schema::builder();
        let dynamic = schema_builder.add_json_field(DYNAMIC_FIELD_NAME, STRING | FAST);
        let schema = schema_builder.build();
        let context = BuildTantivyAstContext::for_test(&schema);

        // The predicate reads the subfield's fast column, and the postings of the terms accepted
        // by the prefilter under the subfield's path in the dynamic field.
        let expression = r#"(EQ (REGEXP_EXTRACT custom.programName "^/([a-z]+)/(v[0-9]+)/([a-z]+)$" 3u64) "sports")"#;
        let (_, warmup, _) = build_query(calc_field(expression), &context).unwrap();
        assert_eq!(
            warmup.fast_fields,
            expected_fast_fields(&["custom.programName"])
        );
        let mut term_for_path = Term::from_field_json_path(dynamic, "custom.programName", false);
        term_for_path.append_type_and_str("");
        let path_prefix = term_for_path.value().as_serialized()[1..].to_vec();
        let automaton = Automaton::Regex(
            Some(path_prefix),
            "/(?:[a-z]+)/(?:v[0-9]+)/sports".to_string(),
        );
        assert_eq!(
            warmup.automatons_grouped_by_field,
            HashMap::from([(
                dynamic,
                HashMap::from([(automaton, AutomatonWarmup::postings_only())])
            )])
        );
    }

    fn full_text_query_for_warmup(field: &str, tokenizer: Option<&str>) -> QueryAst {
        quickwit_query::query_ast::FullTextQuery {
            field: field.to_string(),
            text: "keep".to_string(),
            params: FullTextParams {
                tokenizer: tokenizer.map(str::to_string),
                mode: FullTextMode::Bool {
                    operator: BooleanOperand::And,
                },
                zero_terms_query: MatchAllOrNone::MatchNone,
            },
            lenient: false,
        }
        .into()
    }

    #[test]
    fn test_required_fast_fields_mixed_query() {
        use std::collections::{BTreeMap, BTreeSet};

        use quickwit_query::query_ast::{FieldPresenceQuery, RangeQuery, TermQuery, TermSetQuery};

        let mut schema_builder = Schema::builder();
        schema_builder.add_i64_field(FIELD_PRESENCE_FIELD_NAME, INDEXED);
        schema_builder.add_i64_field("value", FAST);
        schema_builder.add_i64_field("set_value", FAST);
        schema_builder.add_json_field("payload", FAST);
        schema_builder.add_text_field("columnar_text", FAST);
        schema_builder.add_text_field("default_text", FAST);
        schema_builder.add_text_field("indexed", TEXT | FAST);
        schema_builder.add_bool_field("present", FAST);
        let schema = schema_builder.build();
        let context = BuildTantivyAstContext::for_test(&schema);
        let query: QueryAst = BoolQuery {
            must: vec![
                RangeQuery {
                    field: "value".to_string(),
                    lower_bound: Bound::Unbounded,
                    upper_bound: Bound::Unbounded,
                }
                .into(),
                TermQuery {
                    field: "value".to_string(),
                    value: "1".to_string(),
                }
                .into(),
            ],
            should: vec![
                full_text_query_for_warmup("columnar_text", Some("raw")),
                full_text_query_for_warmup("default_text", None),
            ],
            must_not: vec![
                FieldPresenceQuery {
                    field: "payload.nested".to_string(),
                }
                .into(),
                FieldPresenceQuery {
                    field: "present".to_string(),
                }
                .into(),
            ],
            filter: vec![
                TermSetQuery {
                    terms_per_field: BTreeMap::from([
                        ("set_value".to_string(), BTreeSet::from(["1".to_string()])),
                        ("indexed".to_string(), BTreeSet::from(["keep".to_string()])),
                    ]),
                }
                .into(),
                QueryAst::from(CacheNode::new(calc_field("(GT value 0i64)")))
                    .boost(Some(2.0f32.try_into().unwrap())),
            ],
            ..Default::default()
        }
        .into();
        let (_, warmup, _) = build_query(query, &context).unwrap();
        let mut expected = expected_fast_fields(&[
            "value",
            "set_value",
            "columnar_text",
            "default_text",
            "present",
        ]);
        expected.insert(FastFieldWarmupInfo {
            name: "payload.nested".to_string(),
            with_subfields: true,
        });
        assert_eq!(warmup.fast_fields, expected);
    }

    #[test]
    fn test_required_fast_fields_skips_ineligible_queries_and_preserves_existing_fields() {
        use quickwit_query::query_ast::{FieldPresenceQuery, TermQuery};

        use super::GetRequiredFastFieldsVisitor;

        let mut schema_builder = Schema::builder();
        schema_builder.add_text_field("columnar_text", FAST);
        schema_builder.add_text_field("indexed", TEXT | FAST);
        schema_builder.add_text_field("stored", STORED);
        let schema = schema_builder.build();
        let query: QueryAst = BoolQuery {
            must: vec![
                full_text_query_for_warmup("columnar_text", Some("default")),
                TermQuery {
                    field: "indexed".to_string(),
                    value: "keep".to_string(),
                }
                .into(),
                TermQuery {
                    field: "stored".to_string(),
                    value: "keep".to_string(),
                }
                .into(),
                TermQuery {
                    field: "missing".to_string(),
                    value: "keep".to_string(),
                }
                .into(),
                FieldPresenceQuery {
                    field: "stored".to_string(),
                }
                .into(),
            ],
            ..Default::default()
        }
        .into();
        let mut visitor = GetRequiredFastFieldsVisitor {
            schema: &schema,
            fields: expected_fast_fields(&["already_collected"]),
        };
        visitor.visit(&query).unwrap();
        assert_eq!(visitor.fields, expected_fast_fields(&["already_collected"]));
    }

    enum TestExpectation<'a> {
        Err(&'a str),
        Ok(&'a str),
    }

    fn make_schema(dynamic_mode: bool) -> Schema {
        let mut schema_builder = Schema::builder();
        schema_builder.add_i64_field(FIELD_PRESENCE_FIELD_NAME, INDEXED);
        schema_builder.add_text_field("title", TEXT);
        schema_builder.add_text_field("desc", TEXT | STORED);
        schema_builder.add_text_field("server.name", TEXT | STORED);
        schema_builder.add_text_field("server.mem", TEXT);
        schema_builder.add_bool_field("server.running", FAST | STORED | INDEXED);
        schema_builder.add_text_field(SOURCE_FIELD_NAME, TEXT);
        schema_builder.add_ip_addr_field("ip", FAST | STORED);
        schema_builder.add_ip_addr_field("ips", FAST);
        schema_builder.add_ip_addr_field("ip_notff", STORED);
        let date_options = DateOptions::default()
            .set_fast()
            .set_precision(DateTimePrecision::Milliseconds);
        schema_builder.add_date_field("dt", date_options);
        schema_builder.add_u64_field("u64_fast", FAST | STORED);
        schema_builder.add_i64_field("i64_fast", FAST | STORED);
        schema_builder.add_f64_field("f64_fast", FAST | STORED);
        schema_builder.add_json_field("json_fast", FAST);
        schema_builder.add_json_field("json_text", TEXT);
        if dynamic_mode {
            schema_builder.add_json_field(DYNAMIC_FIELD_NAME, TEXT);
        }
        schema_builder.build()
    }

    #[track_caller]
    fn check_build_query_dynamic_mode(
        user_query: &str,
        search_fields: Vec<String>,
        expected: TestExpectation,
    ) {
        check_build_query(user_query, search_fields, expected, true, false);
    }

    #[track_caller]
    fn check_build_query_static_mode(
        user_query: &str,
        search_fields: Vec<String>,
        expected: TestExpectation,
    ) {
        check_build_query(user_query, search_fields, expected, false, false);
    }

    #[track_caller]
    fn check_build_query_static_lenient_mode(
        user_query: &str,
        search_fields: Vec<String>,
        expected: TestExpectation,
    ) {
        check_build_query(user_query, search_fields, expected, false, true);
    }

    fn test_build_query(
        user_query: &str,
        search_fields: Vec<String>,
        dynamic_mode: bool,
        lenient: bool,
    ) -> Result<String, String> {
        let user_input_query = UserInputQuery {
            user_text: user_query.to_string(),
            default_fields: Some(search_fields),
            default_operator: BooleanOperand::And,
            lenient,
        };
        let query_ast = user_input_query
            .parse_user_query(&[])
            .map_err(|err| err.to_string())?;
        let schema = make_schema(dynamic_mode);
        let query_result = build_query(query_ast, &BuildTantivyAstContext::for_test(&schema));
        query_result
            .map(|(query, warmup, _)| format!("{:?}", (query, warmup)))
            .map_err(|err| err.to_string())
    }

    #[track_caller]
    fn check_build_query(
        user_query: &str,
        search_fields: Vec<String>,
        expected: TestExpectation,
        dynamic_mode: bool,
        lenient: bool,
    ) {
        let query_result = test_build_query(user_query, search_fields, dynamic_mode, lenient);
        match (query_result, expected) {
            (Err(query_err_msg), TestExpectation::Err(sub_str)) => {
                assert!(
                    query_err_msg.contains(sub_str),
                    "query error received is {query_err_msg}. it should contain {sub_str}"
                );
            }
            (Ok(query_str), TestExpectation::Ok(sub_str)) => {
                assert!(
                    query_str.contains(sub_str),
                    "error query parsing {query_str} should contain {sub_str}"
                );
            }
            (Err(error_msg), TestExpectation::Ok(expectation)) => {
                panic!("Expected `{expectation}` but got an error `{error_msg}`.");
            }
            (Ok(query_str), TestExpectation::Err(expected_error)) => {
                panic!("Expected the error `{expected_error}`, but got a success `{query_str}`");
            }
        }
    }

    #[test]
    fn test_build_query_dynamic_field() {
        check_build_query_dynamic_mode("*", Vec::new(), TestExpectation::Ok("All"));
        check_build_query_dynamic_mode(
            "foo:bar",
            Vec::new(),
            TestExpectation::Ok(
                r#"TermQuery(Term(field=16, type=Json, path=foo, type=Str, "bar"))"#,
            ),
        );
        check_build_query_dynamic_mode(
            "server.type:hpc server.mem:4GB",
            Vec::new(),
            TestExpectation::Ok("server.type"),
        );
        check_build_query_dynamic_mode(
            "title:[a TO b]",
            Vec::new(),
            TestExpectation::Err(
                "range queries are only supported for fast fields. (`title` is not a fast field)",
            ),
        );
        check_build_query_dynamic_mode(
            "title:{a TO b} desc:foo",
            Vec::new(),
            TestExpectation::Err(
                "range queries are only supported for fast fields. (`title` is not a fast field)",
            ),
        );
    }

    #[test]
    fn test_build_query_not_dynamic_mode() {
        check_build_query_static_mode("*", Vec::new(), TestExpectation::Ok("All"));
        check_build_query_static_mode(
            "foo:bar",
            Vec::new(),
            TestExpectation::Err("invalid query: field does not exist: `foo`"),
        );
        check_build_query_static_lenient_mode(
            "foo:bar",
            Vec::new(),
            TestExpectation::Ok("EmptyQuery"),
        );
        check_build_query_static_mode(
            "title:bar",
            Vec::new(),
            TestExpectation::Ok(r#"TermQuery(Term(field=1, type=Str, "bar"))"#),
        );
        check_build_query_static_mode(
            "bar",
            vec!["fieldnotinschema".to_string()],
            TestExpectation::Err("invalid query: field does not exist: `fieldnotinschema`"),
        );
        check_build_query_static_lenient_mode(
            "bar",
            vec!["fieldnotinschema".to_string()],
            TestExpectation::Ok("EmptyQuery"),
        );
        check_build_query_static_mode(
            "title:[a TO b]",
            Vec::new(),
            TestExpectation::Err(
                "range queries are only supported for fast fields. (`title` is not a fast field)",
            ),
        );
        check_build_query_static_mode(
            "title:{a TO b} desc:foo",
            Vec::new(),
            TestExpectation::Err(
                "range queries are only supported for fast fields. (`title` is not a fast field)",
            ),
        );
        check_build_query_static_mode(
            "title:>foo",
            Vec::new(),
            TestExpectation::Err(
                "range queries are only supported for fast fields. (`title` is not a fast field)",
            ),
        );
        check_build_query_static_mode(
            "title:foo desc:bar _source:baz",
            Vec::new(),
            TestExpectation::Ok("TermQuery"),
        );
        check_build_query_static_mode(
            "server.name:\".bar:\" server.mem:4GB",
            vec!["server.name".to_string()],
            TestExpectation::Ok("TermQuery"),
        );
        check_build_query_static_mode(
            "server.name:\"for.bar:b\" server.mem:4GB",
            Vec::new(),
            TestExpectation::Ok("TermQuery"),
        );
        check_build_query_static_mode(
            "foo",
            Vec::new(),
            TestExpectation::Err("query requires a default search field and none was supplied"),
        );
        check_build_query_static_mode(
            "bar",
            Vec::new(),
            TestExpectation::Err("query requires a default search field and none was supplied"),
        );
        check_build_query_static_mode(
            "title:hello AND (Jane OR desc:world)",
            Vec::new(),
            TestExpectation::Err("query requires a default search field and none was supplied"),
        );
        check_build_query_static_mode(
            "server.running:true",
            Vec::new(),
            TestExpectation::Ok("TermQuery"),
        );
        check_build_query_static_mode(
            "title: IN [hello]",
            Vec::new(),
            TestExpectation::Ok("Const(score=1, query=BooleanQuery"),
        );
        check_build_query_static_mode(
            "IN [hello]",
            Vec::new(),
            TestExpectation::Err("set query need to target a specific field"),
        );
    }

    #[test]
    fn test_wildcard_query() {
        check_build_query_static_mode("title:hello*", Vec::new(), TestExpectation::Ok("Regex"));
        check_build_query_static_mode(
            "title:\"hello world\"*",
            Vec::new(),
            TestExpectation::Ok("PhrasePrefixQuery"),
        );
        // the tokenizer removes '*' chars, making it a simple PhraseQuery (not RegexPhraseQuery)
        check_build_query_static_mode(
            "title:\"hello* world*\"",
            Vec::new(),
            TestExpectation::Ok("PhraseQuery"),
        );
        check_build_query_static_mode(
            "foo:bar*",
            Vec::new(),
            TestExpectation::Err("invalid query: field does not exist: `foo`"),
        );
        check_build_query_static_mode("title:hello*yo", Vec::new(), TestExpectation::Ok("Regex"));
    }

    #[test]
    fn test_existence_query() {
        check_build_query_static_mode(
            "title:*",
            Vec::new(),
            TestExpectation::Ok("TermQuery(Term(field=0, type=U64"),
        );

        check_build_query_static_mode(
            "ip:*",
            Vec::new(),
            TestExpectation::Ok("ExistsQuery { field_name: \"ip\", json_subpaths: true }"),
        );
        check_build_query_static_mode(
            "json_text:*",
            Vec::new(),
            TestExpectation::Ok("TermSetQuery"),
        );
        check_build_query_static_mode(
            "json_fast:*",
            Vec::new(),
            TestExpectation::Ok("ExistsQuery { field_name: \"json_fast\", json_subpaths: true }"),
        );
        check_build_query_static_mode(
            "foo:*",
            Vec::new(),
            TestExpectation::Err("invalid query: field does not exist: `foo`"),
        );
        check_build_query_static_mode(
            "server:*",
            Vec::new(),
            TestExpectation::Ok("BooleanQuery { subqueries: [(Should, TermQuery(Term"),
        );
    }

    #[test]
    fn test_datetime_range_query() {
        {
            // Check range on datetime in millisecond, precision has no impact as it is in
            // milliseconds.
            let start_date_time_str = "2023-01-10T08:38:51.150Z";
            let end_date_time_str = "2023-01-10T08:38:51.160Z";
            check_build_query_static_mode(
                &format!("dt:[{start_date_time_str} TO {end_date_time_str}]"),
                Vec::new(),
                TestExpectation::Ok("2023-01-10T08:38:51.15Z"),
            );
            check_build_query_static_mode(
                &format!("dt:[{start_date_time_str} TO {end_date_time_str}]"),
                Vec::new(),
                TestExpectation::Ok("RangeQuery"),
            );
            check_build_query_static_mode(
                &format!("dt:<{end_date_time_str}"),
                Vec::new(),
                TestExpectation::Ok("lower_bound: Unbounded"),
            );
            check_build_query_static_mode(
                &format!("dt:<{end_date_time_str}"),
                Vec::new(),
                TestExpectation::Ok("upper_bound: Excluded"),
            );
            check_build_query_static_mode(
                &format!("dt:<{end_date_time_str}"),
                Vec::new(),
                TestExpectation::Ok("2023-01-10T08:38:51.16Z"),
            );
        }

        // Check range on datetime in microseconds and truncation to milliseconds.
        {
            let start_date_time_str = "2023-01-10T08:38:51.000150Z";
            let end_date_time_str = "2023-01-10T08:38:51.000151Z";
            check_build_query_static_mode(
                &format!("dt:[{start_date_time_str} TO {end_date_time_str}]"),
                Vec::new(),
                TestExpectation::Ok("2023-01-10T08:38:51Z"),
            );
        }
    }

    #[test]
    fn test_ip_range_query() {
        check_build_query_static_mode(
            "ip:[127.0.0.1 TO 127.1.1.1]",
            Vec::new(),
            TestExpectation::Ok(
                "RangeQuery { bounds: BoundsRange { lower_bound: Included(Term(field=7, \
                 type=IpAddr, ::ffff:127.0.0.1)), upper_bound: Included(Term(field=7, \
                 type=IpAddr, ::ffff:127.1.1.1)) } }",
            ),
        );
        check_build_query_static_mode(
            "ip:>127.0.0.1",
            Vec::new(),
            TestExpectation::Ok(
                "RangeQuery { bounds: BoundsRange { lower_bound: Excluded(Term(field=7, \
                 type=IpAddr, ::ffff:127.0.0.1)), upper_bound: Unbounded } }",
            ),
        );
    }

    #[test]
    fn test_f64_range_query() {
        check_build_query_static_mode(
            "f64_fast:[7.7 TO 77.7]",
            Vec::new(),
            TestExpectation::Ok(
                r#"RangeQuery { bounds: BoundsRange { lower_bound: Included(Term(field=13, type=F64, 7.7)), upper_bound: Included(Term(field=13, type=F64, 77.7)) } }"#,
            ),
        );
        check_build_query_static_mode(
            "f64_fast:>7",
            Vec::new(),
            TestExpectation::Ok(
                r#"RangeQuery { bounds: BoundsRange { lower_bound: Excluded(Term(field=13, type=F64, 7.0)), upper_bound: Unbounded } }"#,
            ),
        );
    }

    #[test]
    fn test_i64_range_query() {
        check_build_query_static_mode(
            "i64_fast:[-7 TO 77]",
            Vec::new(),
            TestExpectation::Ok(r#"field=12"#),
        );
        check_build_query_static_mode(
            "i64_fast:>7",
            Vec::new(),
            TestExpectation::Ok(r#"field=12"#),
        );
    }

    #[test]
    fn test_u64_range_query() {
        check_build_query_static_mode(
            "u64_fast:[7 TO 77]",
            Vec::new(),
            TestExpectation::Ok(r#"field=11,"#),
        );
        check_build_query_static_mode(
            "u64_fast:>7",
            Vec::new(),
            TestExpectation::Ok(r#"field=11,"#),
        );
    }

    #[test]
    fn test_range_query_ip_fields_multivalued() {
        check_build_query_static_mode(
            "ips:[127.0.0.1 TO 127.1.1.1]",
            Vec::new(),
            TestExpectation::Ok(
                "RangeQuery { bounds: BoundsRange { lower_bound: Included(Term(field=8, \
                 type=IpAddr, ::ffff:127.0.0.1)), upper_bound: Included(Term(field=8, \
                 type=IpAddr, ::ffff:127.1.1.1)) } }",
            ),
        );
    }

    #[test]
    fn test_range_query_no_fast_field() {
        check_build_query_static_mode(
            "ip_notff:[127.0.0.1 TO 127.1.1.1]",
            Vec::new(),
            TestExpectation::Err("`ip_notff` is not a fast field"),
        );
    }

    #[test]
    fn test_build_query_not_bool_should_fail() {
        check_build_query_static_mode(
            "server.running:notabool",
            Vec::new(),
            TestExpectation::Err("expected a `bool` search value for field `server.running`"),
        );
    }

    #[test]
    fn test_build_query_warmup_info() {
        let query_with_set = query_ast_from_user_text("desc: IN [hello]", None)
            .parse_user_query(&[])
            .unwrap();
        let query_without_set = query_ast_from_user_text("desc:hello", None)
            .parse_user_query(&[])
            .unwrap();

        let schema = make_schema(true);
        let context = BuildTantivyAstContext::for_test(&schema);

        let (_, warmup_info, _) = build_query(query_with_set, &context).unwrap();
        assert!(warmup_info.term_dict_fields.is_empty());
        let desc = schema.get_field("desc").unwrap();
        assert_eq!(
            warmup_info.terms_grouped_by_field,
            HashMap::from([(
                desc,
                HashMap::from([(Term::from_field_text(desc, "hello"), false)])
            )])
        );

        let (_, warmup_info, _) = build_query(query_without_set, &context).unwrap();
        assert!(warmup_info.term_dict_fields.is_empty());
    }

    #[test]
    fn test_extract_phrase_prefix_position_required() {
        let schema = make_schema(false);
        let tokenizer_manager = create_default_quickwit_tokenizer_manager();

        let params = FullTextParams {
            tokenizer: None,
            mode: FullTextMode::Phrase { slop: 0 },
            zero_terms_query: MatchAllOrNone::MatchNone,
        };
        let short = PhrasePrefixQuery {
            field: "title".to_string(),
            phrase: "short".to_string(),
            max_expansions: 50,
            params: params.clone(),
            lenient: false,
        };
        let long = PhrasePrefixQuery {
            field: "title".to_string(),
            phrase: "not so short".to_string(),
            max_expansions: 50,
            params: params.clone(),
            lenient: false,
        };
        let mut extractor1 =
            ExtractPrefixTermRangesAndAutomatons::with_schema(&schema, &tokenizer_manager, false);
        extractor1.visit_phrase_prefix(&short).unwrap();
        extractor1.visit_phrase_prefix(&long).unwrap();

        let mut extractor2 =
            ExtractPrefixTermRangesAndAutomatons::with_schema(&schema, &tokenizer_manager, false);
        extractor2.visit_phrase_prefix(&long).unwrap();
        extractor2.visit_phrase_prefix(&short).unwrap();

        assert_eq!(
            extractor1.term_ranges_to_warm_up,
            extractor2.term_ranges_to_warm_up
        );

        let field = tantivy::schema::Field::from_field_id(1);
        let mut expected_inner = std::collections::HashMap::new();
        // The single-token phrase prefix ("short") is executed as an uncapped prefix
        // range query, so its whole term range must be warmed up (limit u32::MAX) and it
        // needs no positions.
        expected_inner.insert(
            TermRange {
                start: Bound::Included(Term::from_field_text(field, "short")),
                end: Bound::Excluded(Term::from_field_text(field, "shoru")),
                limit: Some(u32::MAX as u64),
            },
            false,
        );
        // The multi-token phrase prefix ("not so short") still runs as a capped phrase
        // prefix query on its last token, so it warms up at most `max_expansions` terms
        // and needs positions.
        expected_inner.insert(
            TermRange {
                start: Bound::Included(Term::from_field_text(field, "short")),
                end: Bound::Excluded(Term::from_field_text(field, "shoru")),
                limit: Some(50),
            },
            true,
        );
        let mut expected = std::collections::HashMap::new();
        expected.insert(field, expected_inner);
        assert_eq!(extractor1.term_ranges_to_warm_up, expected);
    }
}
