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

use metrics::with_local_recorder;
use metrics_util::debugging::{DebugValue, DebuggingRecorder};
use quickwit_metrics::{HistogramTimer, SYSTEM, histogram, label_names, label_values, labels};

use super::common::with_recorder;

#[test]
fn base_records_value() {
    let entries = with_recorder(|| {
        let h = histogram!(
            name: "h_base",
            description: "test histogram",
            subsystem: "test",
            buckets: vec![1.0, 5.0, 10.0]
        );
        h.observe(3.5);
    });

    assert_eq!(entries.len(), 1);
    let (name, labels, value) = &entries[0];
    assert_eq!(name, "quickwit_test_h_base");
    assert!(labels.is_empty());
    match value {
        DebugValue::Histogram(vals) => {
            assert_eq!(vals.len(), 1);
            assert_eq!(vals[0].into_inner(), 3.5);
        }
        other => panic!("expected Histogram, got {other:?}"),
    }
}

#[test]
fn base_with_static_labels() {
    let entries = with_recorder(|| {
        let h = histogram!(
            name: "h_labels",
            description: "labeled histogram",
            subsystem: "test",
            buckets: vec![1.0],
            "env" => "prod",
            "region" => "us",
        );
        h.observe(0.5);
    });

    assert_eq!(entries.len(), 1);
    let (name, labels, _) = &entries[0];
    assert_eq!(name, "quickwit_test_h_labels");
    assert_eq!(
        labels,
        &[
            ("env".to_string(), "prod".to_string()),
            ("region".to_string(), "us".to_string()),
        ]
    );
}

#[test]
fn parent_extends_labels() {
    let entries = with_recorder(|| {
        let parent = histogram!(
            name: "h_parent",
            description: "parent histogram",
            subsystem: "test",
            buckets: vec![1.0],
            "env" => "prod",
        );
        let child = histogram!(parent: parent, "region" => "eu");
        child.observe(0.1);
    });

    let child_entry = entries.iter().find(|(_, labels, _)| labels.len() == 2);
    assert!(child_entry.is_some(), "child metric not found");
    let (name, labels, _) = child_entry.unwrap();
    assert_eq!(name, "quickwit_test_h_parent");
    assert_eq!(
        labels,
        &[
            ("env".to_string(), "prod".to_string()),
            ("region".to_string(), "eu".to_string()),
        ]
    );
}

#[test]
fn lazy_chained_parents_not_registered() {
    let entries = with_recorder(|| {
        static ROOT: quickwit_metrics::LazyHistogram = quickwit_metrics::lazy_histogram!(
            name: "h_lazy_chained_root",
            description: "chained root histogram",
            subsystem: "test",
            buckets: vec![1.0],
        );
        static MID: quickwit_metrics::LazyHistogram =
            quickwit_metrics::lazy_histogram!(parent: ROOT, "tier" => "mid");
        histogram!(parent: MID, "leaf" => "a").observe(0.5);
    });

    assert_eq!(entries.len(), 1);
    let (name, labels, _) = &entries[0];
    assert_eq!(name, "quickwit_test_h_lazy_chained_root");
    assert_eq!(
        labels,
        &[
            ("tier".to_string(), "mid".to_string()),
            ("leaf".to_string(), "a".to_string()),
        ]
    );
}

#[test]
fn timer_outliving_local_recorder_scope_records_to_local_recorder() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let timer = with_local_recorder(&recorder, || {
        static BASE: quickwit_metrics::LazyHistogram = quickwit_metrics::lazy_histogram!(
            name: "h_timer_scoped",
            description: "scoped timer histogram",
            subsystem: "test",
            buckets: vec![1.0],
        );
        let h = histogram!(parent: BASE, "op" => "read");
        HistogramTimer::new(&h)
    });
    // Drop outside `with_local_recorder`: observation must still land in `recorder`.
    drop(timer);

    let snap = snapshotter.snapshot().into_vec();
    assert_eq!(snap.len(), 1);
    let (_, key) = snap[0].0.clone().into_parts();
    assert_eq!(key.name(), "quickwit_test_h_timer_scoped");
    match &snap[0].3 {
        DebugValue::Histogram(vals) => assert_eq!(vals.len(), 1),
        other => panic!("expected Histogram, got {other:?}"),
    }
}

#[test]
fn label_composition_two_labels() {
    let entries = with_recorder(|| {
        let parent = histogram!(
            name: "h_compose_two",
            description: "two-label composition",
            subsystem: "test",
            buckets: vec![1.0, 5.0],
            "env" => "prod",
        );
        const REGION: quickwit_metrics::LabelNames<1> = label_names!("region");
        const STATUS: quickwit_metrics::LabelNames<1> = label_names!("status");
        let child = histogram!(parent: parent, labels: [
            label_values!(REGION => "us-east"),
            label_values!(STATUS => "ok"),
        ]);
        child.observe(2.5);
    });

    let child_entry = entries.iter().find(|(_, labels, _)| labels.len() == 3);
    assert!(child_entry.is_some(), "composed child not found");
    let (name, labels, value) = child_entry.unwrap();
    assert_eq!(name, "quickwit_test_h_compose_two");
    assert_eq!(
        labels,
        &[
            ("env".to_string(), "prod".to_string()),
            ("region".to_string(), "us-east".to_string()),
            ("status".to_string(), "ok".to_string()),
        ]
    );
    match value {
        DebugValue::Histogram(vals) => {
            assert_eq!(vals.len(), 1);
            assert_eq!(vals[0].into_inner(), 2.5);
        }
        other => panic!("expected Histogram, got {other:?}"),
    }
}

#[test]
fn label_composition_three_labels() {
    let entries = with_recorder(|| {
        let parent = histogram!(
            name: "h_compose_three",
            description: "three-label composition",
            subsystem: "test",
            buckets: vec![1.0],
        );
        let child = histogram!(parent: parent, labels: [
            labels!("env" => "staging"),
            labels!("region" => "eu"),
            labels!("az" => "eu-1a"),
        ]);
        child.observe(0.1);
    });

    let child_entry = entries.iter().find(|(_, labels, _)| labels.len() == 3);
    assert!(child_entry.is_some(), "composed child not found");
    let (name, labels, _) = child_entry.unwrap();
    assert_eq!(name, "quickwit_test_h_compose_three");
    assert_eq!(
        labels,
        &[
            ("env".to_string(), "staging".to_string()),
            ("region".to_string(), "eu".to_string()),
            ("az".to_string(), "eu-1a".to_string()),
        ]
    );
}

#[test]
fn config_stored() {
    let recorder = DebuggingRecorder::new();
    let h = with_local_recorder(&recorder, || {
        histogram!(
            name: "h_cfg",
            description: "config test",
            subsystem: "sub",
            buckets: vec![1.0, 2.0]
        )
    });

    let config = h.__info();
    assert_eq!(config.info.key_name, "quickwit_sub_h_cfg");
    assert_eq!(config.info.description, "config test");
    assert_eq!(config.info.metadata.target(), "sub");
    assert_eq!((config.buckets_fn)(), vec![1.0, 2.0]);
}

#[test]
fn timer_records_value_on_drop() {
    let entries = with_recorder(|| {
        let h = histogram!(
            name: "h_timer_drop",
            description: "timer histogram",
            subsystem: "test",
            buckets: vec![1.0, 5.0, 10.0]
        );
        let _timer = HistogramTimer::new(&h);
    });

    let (name, labels, value) = &entries[0];
    assert_eq!(name, "quickwit_test_h_timer_drop");
    assert!(labels.is_empty());
    match value {
        DebugValue::Histogram(vals) => {
            assert_eq!(vals.len(), 1);
            assert!(vals[0].into_inner() >= 0.0);
        }
        other => panic!("expected Histogram, got {other:?}"),
    }
}

#[test]
fn timer_observe_duration_records_once() {
    let entries = with_recorder(|| {
        let h = histogram!(
            name: "h_timer_observe_duration",
            description: "timer histogram",
            subsystem: "test",
            buckets: vec![1.0, 5.0, 10.0]
        );
        HistogramTimer::new(&h).observe_duration();
    });

    let (name, labels, value) = &entries[0];
    assert_eq!(name, "quickwit_test_h_timer_observe_duration");
    assert!(labels.is_empty());
    match value {
        DebugValue::Histogram(vals) => {
            assert_eq!(vals.len(), 1);
            assert!(vals[0].into_inner() >= 0.0);
        }
        other => panic!("expected Histogram, got {other:?}"),
    }
}

#[test]
fn custom_system_key_name() {
    let entries = with_recorder(|| {
        let h = histogram!(
            name: "duration_seconds",
            description: "request duration",
            system: "myapp",
            subsystem: "http",
            buckets: vec![0.01, 0.1, 1.0]
        );
        h.observe(0.05);
    });

    assert_eq!(entries.len(), 1);
    let (name, _, value) = &entries[0];
    assert_eq!(name, "myapp_http_duration_seconds");
    assert_eq!(value, &DebugValue::Histogram(vec![0.05.into()]));
}

#[test]
fn default_system_key_name() {
    let entries = with_recorder(|| {
        let h = histogram!(
            name: "duration_seconds",
            description: "request duration",
            subsystem: "http",
            buckets: vec![0.01, 0.1, 1.0]
        );
        h.observe(0.05);
    });

    assert_eq!(entries.len(), 1);
    let (name, _, value) = &entries[0];
    assert_eq!(name, &format!("{SYSTEM}_http_duration_seconds"));
    assert_eq!(value, &DebugValue::Histogram(vec![0.05.into()]));
}

#[test]
fn empty_system_key_name() {
    let entries = with_recorder(|| {
        let h = histogram!(
            name: "duration_seconds",
            description: "request duration",
            system: "",
            subsystem: "http",
            buckets: vec![0.01, 0.1, 1.0]
        );
        h.observe(0.05);
    });

    assert_eq!(entries.len(), 1);
    let (name, _, value) = &entries[0];
    assert_eq!(name, "http_duration_seconds");
    assert_eq!(value, &DebugValue::Histogram(vec![0.05.into()]));
}

#[test]
fn empty_subsystem_key_name() {
    let entries = with_recorder(|| {
        let h = histogram!(
            name: "duration_seconds",
            description: "request duration",
            system: "myapp",
            subsystem: "",
            buckets: vec![0.01, 0.1, 1.0]
        );
        h.observe(0.05);
    });

    assert_eq!(entries.len(), 1);
    let (name, _, value) = &entries[0];
    assert_eq!(name, "myapp_duration_seconds");
    assert_eq!(value, &DebugValue::Histogram(vec![0.05.into()]));
}

#[test]
fn empty_system_and_subsystem_key_name() {
    let entries = with_recorder(|| {
        let h = histogram!(
            name: "duration_seconds",
            description: "request duration",
            system: "",
            subsystem: "",
            buckets: vec![0.01, 0.1, 1.0]
        );
        h.observe(0.05);
    });

    assert_eq!(entries.len(), 1);
    let (name, _, value) = &entries[0];
    assert_eq!(name, "duration_seconds");
    assert_eq!(value, &DebugValue::Histogram(vec![0.05.into()]));
}

#[test]
fn const_system_key_name() {
    const MY_SYSTEM: &str = "custom";
    let entries = with_recorder(|| {
        let h = histogram!(
            name: "latency_ms",
            description: "latency",
            system: MY_SYSTEM,
            subsystem: "rpc",
            buckets: vec![1.0, 10.0, 100.0]
        );
        h.observe(5.0);
    });

    assert_eq!(entries.len(), 1);
    let (name, _, value) = &entries[0];
    assert_eq!(name, "custom_rpc_latency_ms");
    assert_eq!(value, &DebugValue::Histogram(vec![5.0.into()]));
}

#[test]
fn custom_separator_key_name() {
    let entries = with_recorder(|| {
        let h = histogram!(
            name: "duration_seconds",
            description: "request duration",
            system: "myapp",
            subsystem: "http",
            separator: ".",
            buckets: vec![0.01, 0.1, 1.0]
        );
        h.observe(0.05);
    });

    assert_eq!(entries.len(), 1);
    let (name, _, value) = &entries[0];
    assert_eq!(name, "myapp.http.duration_seconds");
    assert_eq!(value, &DebugValue::Histogram(vec![0.05.into()]));
}

#[test]
fn default_system_custom_separator_key_name() {
    let entries = with_recorder(|| {
        let h = histogram!(
            name: "duration_seconds",
            description: "request duration",
            subsystem: "http",
            separator: ".",
            buckets: vec![0.01, 0.1, 1.0]
        );
        h.observe(0.05);
    });

    assert_eq!(entries.len(), 1);
    let (name, _, value) = &entries[0];
    assert_eq!(name, "quickwit.http.duration_seconds");
    assert_eq!(value, &DebugValue::Histogram(vec![0.05.into()]));
}
