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

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use quickwit_proto::search::CalculatedField;
use tantivy::aggregation::{JitExprValueSourceProvider, ValueSourceProvider, ValueSourceRegistry};
use tantivy::jitexpr::ast::{UntypedExpr, infer_types};

use crate::SearchError;

type CalculatedFieldName = String;
pub(crate) type FastFieldName = String;

struct ParsedCalculatedField {
    provider: Arc<dyn ValueSourceProvider>,
    /// Fast fields read by the expression.
    input_fields: Vec<FastFieldName>,
}

/// The calculated fields of a search request, parsed and type-checked.
pub(crate) struct CalculatedFields {
    fields: HashMap<CalculatedFieldName, ParsedCalculatedField>,
}

impl CalculatedFields {
    pub fn new() -> CalculatedFields {
        CalculatedFields {
            fields: HashMap::new(),
        }
    }

    /// Parses and type-checks `calculated_fields`.
    pub fn parse(calculated_fields: &[CalculatedField]) -> crate::Result<CalculatedFields> {
        let mut fields: HashMap<CalculatedFieldName, ParsedCalculatedField> =
            HashMap::with_capacity(calculated_fields.len());
        for calculated_field in calculated_fields {
            if calculated_field.name.is_empty() {
                return Err(SearchError::InvalidArgument(
                    "calculated field name must not be empty".to_string(),
                ));
            }
            if fields.contains_key(&calculated_field.name) {
                return Err(SearchError::InvalidArgument(format!(
                    "calculated field `{}` is defined multiple times",
                    calculated_field.name
                )));
            }
            let parsed_field = parse_calculated_field(calculated_field)?;
            fields.insert(calculated_field.name.clone(), parsed_field);
        }
        Ok(CalculatedFields { fields })
    }

    /// Builds the registry through which tantivy aggregations resolve calculated fields.
    /// Returns `None` when no calculated fields are defined.
    pub fn value_source_registry(&self) -> Option<Arc<ValueSourceRegistry>> {
        if self.fields.is_empty() {
            return None;
        }
        let mut registry = ValueSourceRegistry::default();
        for (name, field) in &self.fields {
            registry.register(name, Arc::clone(&field.provider));
        }
        Some(Arc::new(registry))
    }

    /// Replaces calculated field names in `field_names` with the fast fields their expressions
    /// read.
    pub fn resolve_fast_field_names(&self, field_names: HashSet<String>) -> HashSet<FastFieldName> {
        if self.fields.is_empty() {
            return field_names;
        }
        let mut fast_field_names: HashSet<FastFieldName> =
            HashSet::with_capacity(field_names.len());
        for field_name in field_names {
            let Some(field) = self.fields.get(&field_name) else {
                fast_field_names.insert(field_name);
                continue;
            };
            fast_field_names.extend(field.input_fields.iter().cloned());
        }
        fast_field_names
    }
}

fn parse_calculated_field(
    calculated_field: &CalculatedField,
) -> crate::Result<ParsedCalculatedField> {
    let invalid_expression_error = |error: &dyn std::fmt::Display| {
        SearchError::InvalidArgument(format!(
            "invalid expression for calculated field `{}`: {error}",
            calculated_field.name
        ))
    };
    let expression: UntypedExpr = tantivy::jitexpr::ast::deserialize(&calculated_field.expression)
        .map_err(|deserialize_error| invalid_expression_error(&deserialize_error))?;
    // `JitExprValueSourceProvider` does not expose the referenced variables, so extract them
    // via `infer_types` before moving `expression` into the provider.
    let inferred_types =
        infer_types(&expression).map_err(|type_error| invalid_expression_error(&type_error))?;
    let input_fields: Vec<FastFieldName> = inferred_types
        .into_keys()
        .map(|variable_name| variable_name.to_string())
        .collect();
    let provider: Arc<dyn ValueSourceProvider> = Arc::new(
        JitExprValueSourceProvider::new(expression)
            .map_err(|type_error| invalid_expression_error(&type_error))?,
    );
    Ok(ParsedCalculatedField {
        provider,
        input_fields,
    })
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
        let calculated_fields = CalculatedFields::parse(&[
            calculated_field("doubled", "(MULTIPLY latency 2i64)"),
            calculated_field("upper", "(UPPER service)"),
        ])
        .unwrap();
        assert!(calculated_fields.fields.contains_key("doubled"));
        assert!(calculated_fields.fields.contains_key("upper"));
        assert!(!calculated_fields.fields.contains_key("latency"));
        assert!(calculated_fields.value_source_registry().is_some());
        assert!(CalculatedFields::new().value_source_registry().is_none());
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
            let Err(error) = CalculatedFields::parse(&calculated_fields) else {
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
        let calculated_fields =
            CalculatedFields::parse(&[calculated_field("ratio", "(DIVIDE latency duration)")])
                .unwrap();
        let field_names: HashSet<String> = ["ratio".to_string(), "service".to_string()].into();
        let fast_field_names = calculated_fields.resolve_fast_field_names(field_names);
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
        let calculated_fields =
            CalculatedFields::parse(&[calculated_field("const_num", "(ADD 1i64 2i64)")]).unwrap();
        let field_names: HashSet<String> = ["const_num".to_string()].into();
        assert!(
            calculated_fields
                .resolve_fast_field_names(field_names)
                .is_empty()
        );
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
