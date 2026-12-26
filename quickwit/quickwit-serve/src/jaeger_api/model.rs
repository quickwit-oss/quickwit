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

use std::collections::HashMap;

use base64::prelude::{BASE64_STANDARD, Engine};
use itertools::Itertools;
use prost_types::{Duration, Timestamp};
use quickwit_proto::jaeger::api_v2::{KeyValue, Log, Process, Span, SpanRef, ValueType};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use serde_with::serde_as;
use warp::hyper::StatusCode;

pub(super) const DEFAULT_NUMBER_OF_TRACES: i32 = 20;

pub(super) fn build_jaeger_traces(spans: Vec<JaegerSpan>) -> anyhow::Result<Vec<JaegerTrace>> {
    let jaeger_traces: Vec<JaegerTrace> = spans
        .into_iter()
        .chunk_by(|span| span.trace_id.clone())
        .into_iter()
        .map(|(span_id, group)| JaegerTrace::new(span_id, group.collect()))
        .collect();
    Ok(jaeger_traces)
}

#[derive(Debug, Default, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct JaegerResponseBody<T> {
    pub data: T,
}

#[serde_with::skip_serializing_none]
#[derive(Clone, Default, Debug, Serialize, Deserialize, utoipa::IntoParams)]
#[serde(rename_all = "camelCase")]
#[serde(deny_unknown_fields)]
pub struct TracesSearchQueryParams {
    #[serde(default)]
    pub service: Option<String>,
    #[serde(default)]
    pub operation: Option<String>,
    // these are microsecond precision
    pub start: Option<i64>,
    pub end: Option<i64>,
    pub tags: Option<String>,
    // these are unit-suffixed numbers. in practice we only support precision up to the ms
    pub min_duration: Option<String>,
    pub max_duration: Option<String>,
    pub lookback: Option<String>,
    pub limit: Option<i32>,
}

// Jaeger Model for UI
// Source: https://github.com/jaegertracing/jaeger/blob/main/model/json/model.go#L82

#[derive(Clone, Default, Debug, PartialEq, Serialize, utoipa::IntoParams)]
#[serde(rename_all = "camelCase")]
pub struct JaegerTrace {
    #[serde(rename = "traceID")]
    #[serde(serialize_with = "serialize_bytes_to_hex")]
    trace_id: Vec<u8>,
    spans: Vec<JaegerSpan>,
    processes: HashMap<String, JaegerProcess>,
    warnings: Vec<String>,
}

impl JaegerTrace {
    pub fn new(trace_id: Vec<u8>, mut spans: Vec<JaegerSpan>) -> Self {
        let processes = Self::build_process_map(&mut spans);
        JaegerTrace {
            trace_id,
            spans,
            processes,
            warnings: Vec::new(),
        }
    }

    /// Assigns a `process_id` to each span and returns the map of unique processes, keyed by
    /// process ID. Two spans share a process ID if and only if their processes have the same
    /// service name and the same set of tags, regardless of the order of the tags.
    /// The logic has been replicated from
    /// <https://github.com/jaegertracing/jaeger/blob/995231c42cadd70bce2bbbf02579e33f6e6329c8/model/converter/json/process_hashtable.go#L37>
    fn build_process_map(spans: &mut [JaegerSpan]) -> HashMap<String, JaegerProcess> {
        let mut process_identity_to_process_id: HashMap<ProcessIdentity, String> = HashMap::new();
        let mut process_map: HashMap<String, JaegerProcess> = HashMap::new();
        for span in spans.iter_mut() {
            let Some(current_process) = span.process.as_mut() else {
                continue;
            };
            let process_identity = current_process.identity();
            if let Some(process_id) = process_identity_to_process_id.get(&process_identity) {
                span.process_id = Some(process_id.clone());
            } else {
                current_process.key = format!("p{}", process_map.len() + 1);
                span.process_id = Some(current_process.key.clone());
                process_map.insert(current_process.key.clone(), current_process.clone());
                process_identity_to_process_id
                    .insert(process_identity, current_process.key.clone());
            }
        }
        process_map
    }
}

#[serde_as]
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct JaegerSpan {
    #[serde(rename = "traceID")]
    #[serde(serialize_with = "serialize_bytes_to_hex")]
    pub trace_id: Vec<u8>,
    #[serde(rename = "spanID")]
    #[serde(serialize_with = "serialize_bytes_to_hex")]
    span_id: Vec<u8>,
    operation_name: String,
    references: Vec<JaegerSpanRef>,
    #[serde(default)]
    flags: u32,
    start_time: i64, // start_time since Unix epoch
    duration: i64,   // microseconds
    tags: Vec<JaegerKeyValue>,
    logs: Vec<JaegerLog>,
    #[serde(default)]
    #[serde(skip_serializing)]
    process: Option<JaegerProcess>,
    #[serde(rename = "processID")]
    pub process_id: Option<String>,
    pub warnings: Vec<String>,
}

impl TryFrom<Span> for JaegerSpan {
    type Error = anyhow::Error;
    fn try_from(span: Span) -> Result<Self, Self::Error> {
        let references: Vec<JaegerSpanRef> =
            span.references.iter().map(JaegerSpanRef::from).collect();
        let tags: Vec<JaegerKeyValue> = span.tags.iter().map(JaegerKeyValue::from).collect();
        let logs: Vec<JaegerLog> = span.logs.iter().map(JaegerLog::from).collect();
        Ok(Self {
            trace_id: span.trace_id,
            span_id: span.span_id,
            operation_name: span.operation_name.clone(),
            references,
            flags: span.flags,
            start_time: span
                .start_time
                .as_ref()
                .map(convert_timestamp_to_microsecs)
                .unwrap_or(0),
            duration: span
                .duration
                .map(convert_duration_to_microsecs)
                .unwrap_or(0),
            tags,
            logs,
            process: span.process.map(JaegerProcess::from),
            process_id: None,
            warnings: span.warnings.iter().map(|s| s.to_string()).collect(),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct JaegerSpanRef {
    #[serde(rename = "traceID")]
    #[serde(serialize_with = "serialize_bytes_to_hex")]
    trace_id: Vec<u8>,
    #[serde(rename = "spanID")]
    #[serde(serialize_with = "serialize_bytes_to_hex")]
    span_id: Vec<u8>,
    ref_type: String,
}

impl From<&SpanRef> for JaegerSpanRef {
    fn from(sr: &SpanRef) -> Self {
        Self {
            trace_id: sr.trace_id.clone(),
            span_id: sr.span_id.clone(),
            ref_type: if sr.ref_type == 0 {
                "CHILD_OF".to_string()
            } else {
                "FOLLOWS_FROM".to_string()
            },
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JaegerKeyValue {
    key: String,
    #[serde(rename = "type")]
    value_type: String,
    value: Value,
}

impl From<&KeyValue> for JaegerKeyValue {
    fn from(kv: &KeyValue) -> Self {
        match kv.v_type {
            // String = 0,
            0 => Self {
                key: kv.key.to_string(),
                value_type: ValueType::String.as_str_name().to_lowercase(),
                value: json!(kv.v_str.to_string()),
            },
            // Bool = 1,
            1 => Self {
                key: kv.key.to_string(),
                value_type: ValueType::Bool.as_str_name().to_lowercase(),
                value: json!(kv.v_bool),
            },
            // Int64 = 2,
            2 => {
                if kv.v_int64 > 9007199254740991 {
                    Self {
                        key: kv.key.to_string(),
                        value_type: ValueType::Int64.as_str_name().to_lowercase(),
                        value: json!(kv.v_int64.to_string()),
                    }
                } else {
                    Self {
                        key: kv.key.to_string(),
                        value_type: ValueType::Int64.as_str_name().to_lowercase(),
                        value: json!(kv.v_int64),
                    }
                }
            }
            // Float64 = 3,
            3 => Self {
                key: kv.key.to_string(),
                value_type: ValueType::Float64.as_str_name().to_lowercase(),
                value: json!(kv.v_float64),
            },
            // Binary = 4,
            4 => Self {
                key: kv.key.to_string(),
                value_type: ValueType::Binary.as_str_name().to_lowercase(),
                value: serde_json::Value::String(BASE64_STANDARD.encode(kv.v_binary.as_slice())),
            },
            _ => Self {
                key: "no_value".to_string(),
                value_type: "unsupported_type".to_string(),
                value: Default::default(),
            },
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JaegerLog {
    timestamp: i64, // microseconds since Unix epoch
    fields: Vec<JaegerKeyValue>,
}

impl From<&Log> for JaegerLog {
    fn from(log: &Log) -> Self {
        Self {
            timestamp: log
                .timestamp
                .as_ref()
                .map(convert_timestamp_to_microsecs)
                .unwrap_or(0),
            fields: log.fields.iter().map(JaegerKeyValue::from).collect(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct JaegerProcess {
    service_name: String,
    key: String,
    tags: Vec<JaegerKeyValue>,
}

/// Service name and tags of a process, with the tags sorted so that the identity does not depend
/// on their order. Tag values are represented by their JSON serialization.
type ProcessIdentity = (String, Vec<(String, String, String)>);

impl JaegerProcess {
    fn identity(&self) -> ProcessIdentity {
        let mut tags: Vec<(String, String, String)> = self
            .tags
            .iter()
            .map(|tag| {
                (
                    tag.key.clone(),
                    tag.value_type.clone(),
                    tag.value.to_string(),
                )
            })
            .collect();
        tags.sort_unstable();
        (self.service_name.clone(), tags)
    }
}

impl Default for JaegerProcess {
    fn default() -> Self {
        Self {
            service_name: "none".to_string(),
            key: "".to_string(),
            tags: Vec::new(),
        }
    }
}

impl From<Process> for JaegerProcess {
    fn from(process: Process) -> Self {
        Self {
            service_name: process.service_name.to_string(),
            key: "".to_string(),
            tags: process.tags.iter().map(JaegerKeyValue::from).collect(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JaegerError {
    #[serde(with = "http_serde::status_code")]
    pub status: StatusCode,
    pub message: String,
}

impl From<anyhow::Error> for JaegerError {
    fn from(error: anyhow::Error) -> Self {
        Self {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            message: error.to_string(),
        }
    }
}

fn serialize_bytes_to_hex<S>(bytes: &Vec<u8>, s: S) -> Result<S::Ok, S::Error>
where S: serde::Serializer {
    s.serialize_str(&format!("{:0>16}", hex::encode(bytes)))
}

fn convert_timestamp_to_microsecs(timestamp: &Timestamp) -> i64 {
    timestamp.seconds * 1_000_000 + i64::from(timestamp.nanos / 1000)
}

fn convert_duration_to_microsecs(duration: Duration) -> i64 {
    duration.seconds * 1_000_000 + i64::from(duration.nanos / 1000)
}

#[cfg(test)]
mod tests {
    use quickwit_proto::jaeger::api_v2::Log;

    use crate::jaeger_api::model::{JaegerSpan, JaegerTrace, build_jaeger_traces};

    #[test]
    fn test_convert_grpc_jaeger_spans_into_jaeger_ui_model() {
        let file_content = std::fs::read_to_string(get_jaeger_ui_trace_filepath()).unwrap();
        let expected_jaeger_trace: serde_json::Value = serde_json::from_str(&file_content).unwrap();
        let grpc_spans = create_grpc_spans();
        let jaeger_spans: Vec<JaegerSpan> = grpc_spans
            .iter()
            .map(|span| super::JaegerSpan::try_from(span.clone()).unwrap())
            .collect();
        let traces = build_jaeger_traces(jaeger_spans).unwrap();
        let trace_json: serde_json::Value = serde_json::to_value(traces[0].clone()).unwrap();
        assert_json_diff::assert_json_eq!(expected_jaeger_trace, trace_json);
    }

    #[test]
    fn test_build_process_map_uses_service_name_and_tags() {
        let tag = |key: &str, value: &str| quickwit_proto::jaeger::api_v2::KeyValue {
            key: key.to_string(),
            v_type: 0,
            v_str: value.to_string(),
            ..Default::default()
        };
        let process_tag = |value: &str| tag("hostname", value);
        let span = |span_id: u8, service_name: &str, tags| {
            let grpc_span = quickwit_proto::jaeger::api_v2::Span {
                trace_id: vec![1],
                span_id: vec![span_id],
                process: Some(quickwit_proto::jaeger::api_v2::Process {
                    service_name: service_name.to_string(),
                    tags,
                }),
                ..Default::default()
            };
            JaegerSpan::try_from(grpc_span).unwrap()
        };
        let mut spans = vec![
            span(1, "service-x", vec![process_tag("host-a")]),
            span(2, "service-x", vec![process_tag("host-b")]),
            span(3, "service-x", vec![process_tag("host-a")]),
            span(4, "service-y", vec![process_tag("host-a")]),
            span(5, "service-x", Vec::new()),
            span(6, "service-x", Vec::new()),
            span(
                7,
                "service-x",
                vec![tag("hostname", "host-a"), tag("region", "eu")],
            ),
            span(
                8,
                "service-x",
                vec![tag("region", "eu"), tag("hostname", "host-a")],
            ),
        ];
        let processes = JaegerTrace::build_process_map(&mut spans);
        let process_ids: Vec<&str> = spans
            .iter()
            .map(|span| span.process_id.as_deref().unwrap())
            .collect();
        assert_eq!(
            process_ids,
            ["p1", "p2", "p1", "p3", "p4", "p4", "p5", "p5"]
        );
        assert_eq!(processes.len(), 5);
        for (process_id, span_idx) in [("p1", 0), ("p2", 1), ("p3", 3), ("p4", 4), ("p5", 6)] {
            let process = &processes[process_id];
            let span_process = spans[span_idx].process.as_ref().unwrap();
            assert_eq!(process.key, process_id);
            assert_eq!(process.service_name, span_process.service_name);
            assert_eq!(process.tags, span_process.tags);
        }
    }

    fn get_jaeger_ui_trace_filepath() -> String {
        format!(
            "{}/resources/tests/jaeger_ui_trace.json",
            env!("CARGO_MANIFEST_DIR"),
        )
    }

    fn create_grpc_spans() -> Vec<quickwit_proto::jaeger::api_v2::Span> {
        let span_0 = quickwit_proto::jaeger::api_v2::Span {
            trace_id: vec![1],
            span_id: vec![1],
            operation_name: "test-general-conversion".to_string(),
            start_time: Some(prost_types::Timestamp {
                seconds: 1485467191,
                nanos: 639875000,
            }),
            duration: Some(prost_types::Duration {
                seconds: 0,
                nanos: 5000,
            }),
            process: Some(quickwit_proto::jaeger::api_v2::Process {
                service_name: "service-x".to_string(),
                tags: Vec::new(),
            }),
            logs: vec![
                Log {
                    timestamp: Some(prost_types::Timestamp {
                        seconds: 1485467191,
                        nanos: 639875000,
                    }),
                    fields: vec![quickwit_proto::jaeger::api_v2::KeyValue {
                        key: "event".to_string(),
                        v_type: 0,
                        v_str: "some-event".to_string(),
                        ..Default::default()
                    }],
                },
                Log {
                    timestamp: Some(prost_types::Timestamp {
                        seconds: 1485467191,
                        nanos: 639875000,
                    }),
                    fields: vec![quickwit_proto::jaeger::api_v2::KeyValue {
                        key: "x".to_string(),
                        v_type: 0,
                        v_str: "y".to_string(),
                        ..Default::default()
                    }],
                },
            ],
            ..Default::default()
        };
        let span_1 = quickwit_proto::jaeger::api_v2::Span {
            operation_name: "some-operation".to_string(),
            trace_id: vec![1],
            span_id: vec![2],
            start_time: Some(prost_types::Timestamp {
                seconds: 1485467191,
                nanos: 639875000,
            }),
            duration: Some(prost_types::Duration {
                seconds: 0,
                nanos: 5000,
            }),
            process: Some(quickwit_proto::jaeger::api_v2::Process {
                service_name: "service-x".to_string(),
                tags: Vec::new(),
            }),
            process_id: "".to_string(),
            tags: vec![
                quickwit_proto::jaeger::api_v2::KeyValue {
                    key: "peer.service".to_string(),
                    v_type: 0,
                    v_str: "service-y".to_string(),
                    ..Default::default()
                },
                quickwit_proto::jaeger::api_v2::KeyValue {
                    key: "peer.ipv4".to_string(),
                    v_type: 2,
                    v_int64: 23456,
                    ..Default::default()
                },
                quickwit_proto::jaeger::api_v2::KeyValue {
                    key: "error".to_string(),
                    v_type: 1,
                    v_bool: true,
                    ..Default::default()
                },
                quickwit_proto::jaeger::api_v2::KeyValue {
                    key: "temperature".to_string(),
                    v_type: 3,
                    v_float64: 72.5,
                    ..Default::default()
                },
                quickwit_proto::jaeger::api_v2::KeyValue {
                    key: "javascript_limit".to_string(),
                    v_type: 2,
                    v_int64: 9223372036854775222,
                    ..Default::default()
                },
                quickwit_proto::jaeger::api_v2::KeyValue {
                    key: "blob".to_string(),
                    v_type: 4,
                    v_binary: vec![0b0, 0b0, 0b00110000, 0b00111001],
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let span_2 = quickwit_proto::jaeger::api_v2::Span {
            operation_name: "some-operation".to_string(),
            trace_id: vec![1],
            span_id: vec![3],
            references: vec![quickwit_proto::jaeger::api_v2::SpanRef {
                trace_id: vec![1],
                span_id: vec![2],
                ref_type: 0,
            }],
            start_time: Some(prost_types::Timestamp {
                seconds: 1485467191,
                nanos: 639875000,
            }),
            duration: Some(prost_types::Duration {
                seconds: 0,
                nanos: 5000,
            }),
            process: Some(quickwit_proto::jaeger::api_v2::Process {
                service_name: "service-y".to_string(),
                tags: Vec::new(),
            }),
            process_id: "".to_string(),
            ..Default::default()
        };
        let span_3 = quickwit_proto::jaeger::api_v2::Span {
            operation_name: "reference-test".to_string(),
            trace_id: vec![1],
            span_id: vec![4],
            references: vec![
                quickwit_proto::jaeger::api_v2::SpanRef {
                    trace_id: vec![255],
                    span_id: vec![255],
                    ref_type: 0,
                },
                quickwit_proto::jaeger::api_v2::SpanRef {
                    trace_id: vec![1],
                    span_id: vec![2],
                    ref_type: 0,
                },
                quickwit_proto::jaeger::api_v2::SpanRef {
                    trace_id: vec![1],
                    span_id: vec![2],
                    ref_type: 1,
                },
            ],
            start_time: Some(prost_types::Timestamp {
                seconds: 1485467191,
                nanos: 639875000,
            }),
            duration: Some(prost_types::Duration {
                seconds: 0,
                nanos: 5000,
            }),
            process: Some(quickwit_proto::jaeger::api_v2::Process {
                service_name: "service-y".to_string(),
                tags: Vec::new(),
            }),
            process_id: "".to_string(),
            warnings: vec!["some span warning".to_string()],
            ..Default::default()
        };
        let span_4 = quickwit_proto::jaeger::api_v2::Span {
            operation_name: "preserveParentID-test".to_string(),
            trace_id: vec![1],
            span_id: vec![5],
            references: vec![quickwit_proto::jaeger::api_v2::SpanRef {
                trace_id: vec![1],
                span_id: vec![4],
                ref_type: 0,
            }],
            start_time: Some(prost_types::Timestamp {
                seconds: 1485467191,
                nanos: 639875000,
            }),
            duration: Some(prost_types::Duration {
                seconds: 0,
                nanos: 4000,
            }),
            process: Some(quickwit_proto::jaeger::api_v2::Process {
                service_name: "service-y".to_string(),
                tags: Vec::new(),
            }),
            process_id: "".to_string(),
            warnings: vec!["some span warning".to_string()],
            ..Default::default()
        };
        vec![span_0, span_1, span_2, span_3, span_4]
    }
}
