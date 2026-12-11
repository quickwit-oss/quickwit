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

//! Fields computed from fast fields using jitexpr expressions.
//!
//! They are defined in [`quickwit_proto::search::SearchRequest::calculated_fields`] and can be
//! referenced by name in aggregation requests. A calculated field shadows a fast field with the
//! same name; expression variables always refer to fast fields, never to other calculated fields.

use std::collections::HashSet;
use std::sync::Arc;

use quickwit_proto::search::CalculatedField;
use tantivy::aggregation::{JitExprValueSourceProvider, ValueSourceRegistry};
use tantivy::jitexpr::ast::UntypedExpr;

use crate::SearchError;

/// Parses and type-checks `calculated_fields` into a Tantivy [`ValueSourceRegistry`].
pub(crate) fn parse_calculated_fields(
    calculated_fields: &[CalculatedField],
) -> crate::Result<ValueSourceRegistry> {
    let mut registry = ValueSourceRegistry::default();
    for calculated_field in calculated_fields {
        if calculated_field.name.is_empty() {
            return Err(SearchError::InvalidArgument(
                "calculated field name must not be empty".to_string(),
            ));
        }
        if registry.contains(&calculated_field.name) {
            return Err(SearchError::InvalidArgument(format!(
                "calculated field `{}` is defined multiple times",
                calculated_field.name
            )));
        }
        let provider = parse_calculated_field(calculated_field)?;
        registry.register(&calculated_field.name, Arc::new(provider));
    }
    Ok(registry)
}

fn parse_calculated_field(
    calculated_field: &CalculatedField,
) -> crate::Result<JitExprValueSourceProvider> {
    let invalid_expression_error = |error: &dyn std::fmt::Display| {
        SearchError::InvalidArgument(format!(
            "invalid expression for calculated field `{}`: {error}",
            calculated_field.name
        ))
    };
    let expression: UntypedExpr = tantivy::jitexpr::ast::deserialize(&calculated_field.expression)
        .map_err(|deserialize_error| invalid_expression_error(&deserialize_error))?;
    JitExprValueSourceProvider::new(expression)
        .map_err(|type_error| invalid_expression_error(&type_error))
}

/// Replaces calculated field names in `field_names` with the fast fields their expressions read.
///
/// Assumes every provider in `value_sources` shadows any physical fast field of the same name
/// (as guaranteed by [`JitExprValueSourceProvider`]).
pub(crate) fn resolve_fast_field_names(
    value_sources: &ValueSourceRegistry,
    field_names: HashSet<String>,
) -> HashSet<String> {
    if value_sources.is_empty() {
        return field_names;
    }
    let mut fast_field_names: HashSet<String> = HashSet::with_capacity(field_names.len());
    for field_name in field_names {
        let Some(provider) = value_sources.get(&field_name) else {
            fast_field_names.insert(field_name);
            continue;
        };
        fast_field_names.extend(provider.fast_field_names().iter().cloned());
    }
    fast_field_names
}

#[cfg(test)]
mod tests {
    use quickwit_proto::search::SearchRequest;

    use super::*;

    fn calculated_field(name: &str, expression: &str) -> CalculatedField {
        CalculatedField {
            name: name.to_string(),
            expression: expression.to_string(),
        }
    }

    #[test]
    fn test_parse_calculated_fields() {
        let registry = parse_calculated_fields(&[
            calculated_field("doubled", "(MULTIPLY latency 2i64)"),
            calculated_field("upper", "(UPPER service)"),
        ])
        .unwrap();
        assert!(registry.contains("doubled"));
        assert!(registry.contains("upper"));
        assert!(!registry.contains("latency"));
        assert!(parse_calculated_fields(&[]).unwrap().is_empty());
    }

    #[test]
    fn test_parse_calculated_fields_errors() {
        for (calculated_fields, expected_message) in [
            (
                vec![calculated_field("", "(UPPER service)")],
                "must not be empty",
            ),
            (
                vec![calculated_field("bad", "(UPPER service")],
                "invalid expression for calculated field `bad`",
            ),
            (
                vec![calculated_field("bad", "(UPPER 1i64)")],
                "invalid expression for calculated field `bad`",
            ),
            (
                vec![
                    calculated_field("twice", "(UPPER service)"),
                    calculated_field("twice", "(LOWER service)"),
                ],
                "defined multiple times",
            ),
        ] {
            let Err(error) = parse_calculated_fields(&calculated_fields) else {
                panic!("expected an error for {calculated_fields:?}");
            };
            assert!(
                error.to_string().contains(expected_message),
                "{calculated_fields:?}: {error}"
            );
        }
    }

    #[test]
    fn test_resolve_fast_field_names() {
        let registry =
            parse_calculated_fields(&[calculated_field("ratio", "(DIVIDE latency duration)")])
                .unwrap();
        let field_names: HashSet<String> = ["ratio".to_string(), "service".to_string()].into();
        let fast_field_names = resolve_fast_field_names(&registry, field_names);
        let expected: HashSet<String> = [
            "latency".to_string(),
            "duration".to_string(),
            "service".to_string(),
        ]
        .into();
        assert_eq!(fast_field_names, expected);
    }

    #[test]
    fn test_resolve_fast_field_names_constant_expression() {
        let registry =
            parse_calculated_fields(&[calculated_field("const_num", "(ADD 1i64 2i64)")]).unwrap();
        let field_names: HashSet<String> = ["const_num".to_string()].into();
        assert!(resolve_fast_field_names(&registry, field_names).is_empty());
    }

    #[test]
    fn test_search_request_deserializes_without_calculated_fields() {
        // Older JSON payloads without `calculated_fields` must still deserialize.
        let mut value = serde_json::to_value(SearchRequest::default()).unwrap();
        value.as_object_mut().unwrap().remove("calculated_fields");
        let deserialized: SearchRequest = serde_json::from_value(value).unwrap();
        assert!(deserialized.calculated_fields.is_empty());
    }
}
