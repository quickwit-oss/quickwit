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
use quickwit_metrics::{Counter, SYSTEM, counter, label_names, label_values, labels};

use super::common::with_recorder;

#[test]
fn base_increments() {
    let entries = with_recorder(|| {
        let c = counter!(
            name: "c_base",
            description: "test counter",
            subsystem: "test",
        );
        c.inc_by(5);
    });

    assert_eq!(entries.len(), 1);
    let (name, labels, value) = &entries[0];
    assert_eq!(name, "quickwit_test_c_base");
    assert!(labels.is_empty());
    assert_eq!(*value, DebugValue::Counter(5));
}

#[test]
fn base_with_static_labels() {
    let entries = with_recorder(|| {
        let c = counter!(
            name: "c_labels",
            description: "labeled counter",
            subsystem: "test",
            "env" => "staging",
        );
        c.inc();
    });

    assert_eq!(entries.len(), 1);
    let (_, labels, _) = &entries[0];
    assert_eq!(labels, &[("env".to_string(), "staging".to_string())]);
}

#[test]
fn parent_extends_labels() {
    let entries = with_recorder(|| {
        let parent = counter!(
            name: "c_parent",
            description: "parent counter",
            subsystem: "test",
            "env" => "prod",
        );
        let child = counter!(parent: parent, "region" => "us-east");
        child.inc_by(10);
    });

    let child_entry = entries.iter().find(|(_, labels, _)| labels.len() == 2);
    assert!(child_entry.is_some(), "child metric not found");
    let (name, labels, value) = child_entry.unwrap();
    assert_eq!(name, "quickwit_test_c_parent");
    assert_eq!(
        labels,
        &[
            ("env".to_string(), "prod".to_string()),
            ("region".to_string(), "us-east".to_string()),
        ]
    );
    assert_eq!(*value, DebugValue::Counter(10));
}

#[test]
fn lazy_chained_parents_not_registered() {
    let entries = with_recorder(|| {
        static ROOT: quickwit_metrics::LazyCounter = quickwit_metrics::lazy_counter!(
            name: "c_lazy_chained_root",
            description: "chained root counter",
            subsystem: "test",
        );
        static MID: quickwit_metrics::LazyCounter =
            quickwit_metrics::lazy_counter!(parent: ROOT, "tier" => "mid");
        let leaf = counter!(parent: MID, "leaf" => "a");
        leaf.inc();
    });

    assert_eq!(entries.len(), 1);
    let (name, labels, value) = &entries[0];
    assert_eq!(name, "quickwit_test_c_lazy_chained_root");
    assert_eq!(
        labels,
        &[
            ("tier".to_string(), "mid".to_string()),
            ("leaf".to_string(), "a".to_string()),
        ]
    );
    assert_eq!(*value, DebugValue::Counter(1));
}

#[test]
fn labels_arm_preserves_auto_deref() {
    let entries = with_recorder(|| {
        static BASE: quickwit_metrics::LazyCounter = quickwit_metrics::lazy_counter!(
            name: "c_labels_autoderef",
            description: "labels autoderef counter",
            subsystem: "test",
        );
        let arc_labels = std::sync::Arc::new(labels!("a" => "1"));
        let mut owned_labels = labels!("b" => "2");
        let mut_ref = &mut owned_labels;
        let boxed_slice: Box<[metrics::Label]> = vec![metrics::Label::new("c", "3")].into();
        let slice_ref: &[metrics::Label] = &boxed_slice;
        counter!(parent: BASE, labels: [arc_labels, mut_ref, slice_ref]).inc();
    });

    assert_eq!(entries.len(), 1);
    let (_, labels, value) = &entries[0];
    assert_eq!(
        labels,
        &[
            ("a".to_string(), "1".to_string()),
            ("b".to_string(), "2".to_string()),
            ("c".to_string(), "3".to_string()),
        ]
    );
    assert_eq!(*value, DebugValue::Counter(1));
}

#[test]
fn absolute_sets_value() {
    let entries = with_recorder(|| {
        let c = counter!(
            name: "c_abs",
            description: "absolute counter",
            subsystem: "test",
        );
        c.absolute(42);
    });

    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].2, DebugValue::Counter(42));
}

#[test]
fn parent_with_dynamic_label_value() {
    let entries = with_recorder(|| {
        let parent = counter!(
            name: "c_dyn",
            description: "dynamic label parent",
            subsystem: "test",
        );
        let region = String::from("ap-south");
        let child = counter!(parent: parent, "region" => region);
        child.inc_by(7);
    });

    let child_entry = entries.iter().find(|(_, labels, _)| labels.len() == 1);
    assert!(child_entry.is_some());
    let (_, labels, value) = child_entry.unwrap();
    assert_eq!(labels, &[("region".to_string(), "ap-south".to_string())]);
    assert_eq!(*value, DebugValue::Counter(7));
}

#[test]
fn nested_parent_extension() {
    let entries = with_recorder(|| {
        let base = counter!(
            name: "c_nested",
            description: "nested parent",
            subsystem: "test",
            "env" => "prod",
        );
        let child = counter!(parent: base, "region" => "eu");
        let grandchild = counter!(parent: child, "az" => "eu-1a");
        grandchild.inc();
    });

    let gc = entries.iter().find(|(_, labels, _)| labels.len() == 3);
    assert!(gc.is_some(), "grandchild metric not found");
    let (name, labels, value) = gc.unwrap();
    assert_eq!(name, "quickwit_test_c_nested");
    assert_eq!(
        labels,
        &[
            ("env".to_string(), "prod".to_string()),
            ("region".to_string(), "eu".to_string()),
            ("az".to_string(), "eu-1a".to_string()),
        ]
    );
    assert_eq!(*value, DebugValue::Counter(1));
}

// ── Observable counter ──

#[test]
fn observable_get_matches_recorder() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let c = with_local_recorder(&recorder, || {
        let c = counter!(
            name: "oc_get",
            description: "observable counter",
            subsystem: "test",
        );
        c.inc_by(3);
        c.inc_by(7);
        c
    });

    assert_eq!(c.get(), 10);
    let snap = snapshotter.snapshot().into_vec();
    assert_eq!(snap[0].3, DebugValue::Counter(10));
}

#[test]
fn observable_absolute_matches_recorder() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let c = with_local_recorder(&recorder, || {
        let c = counter!(
            name: "oc_abs",
            description: "observable absolute counter",
            subsystem: "test",
        );
        c.absolute(42);
        c
    });

    assert_eq!(c.get(), 42);
    let snap = snapshotter.snapshot().into_vec();
    assert_eq!(snap[0].3, DebugValue::Counter(42));
}

#[test]
fn observable_parent_children_share_shadow() {
    with_recorder(|| {
        let parent = counter!(
            name: "oc_shared",
            description: "shared shadow counter",
            subsystem: "test",
        );
        let child_a = counter!(parent: parent, "region" => "us-east");
        let child_b = counter!(parent: parent, "region" => "us-east");

        child_a.inc_by(3);
        child_b.inc_by(7);

        assert_eq!(child_a.get(), 10);
        assert_eq!(child_b.get(), 10);
    });
}

#[test]
fn label_composition_two_labels() {
    let entries = with_recorder(|| {
        let parent = counter!(
            name: "c_compose_two",
            description: "two-label composition",
            subsystem: "test",
            "env" => "prod",
        );
        const REGION: quickwit_metrics::LabelNames<1> = label_names!("region");
        const STATUS: quickwit_metrics::LabelNames<1> = label_names!("status");
        let child = counter!(parent: parent, labels: [
            label_values!(REGION => "us-east"), label_values!(STATUS => "ok"),
        ]);
        child.inc_by(3);
    });

    let child_entry = entries.iter().find(|(_, labels, _)| labels.len() == 3);
    assert!(child_entry.is_some(), "composed child not found");
    let (name, labels, value) = child_entry.unwrap();
    assert_eq!(name, "quickwit_test_c_compose_two");
    assert_eq!(
        labels,
        &[
            ("env".to_string(), "prod".to_string()),
            ("region".to_string(), "us-east".to_string()),
            ("status".to_string(), "ok".to_string()),
        ]
    );
    assert_eq!(*value, DebugValue::Counter(3));
}

#[test]
fn label_composition_three_labels() {
    let entries = with_recorder(|| {
        let parent = counter!(
            name: "c_compose_three",
            description: "three-label composition",
            subsystem: "test",
        );
        let child = counter!(parent: parent, labels: [
            labels!("env" => "staging"), labels!("region" => "eu"), labels!("az" => "eu-1a"),
        ]);
        child.inc_by(7);
    });

    let child_entry = entries.iter().find(|(_, labels, _)| labels.len() == 3);
    assert!(child_entry.is_some(), "composed child not found");
    let (name, labels, value) = child_entry.unwrap();
    assert_eq!(name, "quickwit_test_c_compose_three");
    assert_eq!(
        labels,
        &[
            ("env".to_string(), "staging".to_string()),
            ("region".to_string(), "eu".to_string()),
            ("az".to_string(), "eu-1a".to_string()),
        ]
    );
    assert_eq!(*value, DebugValue::Counter(7));
}

#[test]
fn label_composition_same_hash_as_single() {
    with_recorder(|| {
        let parent = counter!(
            name: "c_compose_hash",
            description: "hash equivalence",
            subsystem: "test",
        );
        const REGION: quickwit_metrics::LabelNames<1> = label_names!("region");
        const STATUS: quickwit_metrics::LabelNames<1> = label_names!("status");

        let via_compose = counter!(parent: parent, labels: [
            label_values!(REGION => "us"),
            label_values!(STATUS => "ok"),
        ]);
        let via_single = counter!(
            parent: parent,
            labels: [labels!("region" => "us", "status" => "ok")],
        );
        via_compose.inc();
        via_single.inc_by(2);

        assert_eq!(via_compose.get(), 3);
        assert_eq!(via_single.get(), 3);
    });
}

#[test]
fn observable_parent_distinct_labels_separate_shadow() {
    with_recorder(|| {
        let parent = counter!(
            name: "oc_distinct",
            description: "distinct shadow counter",
            subsystem: "test",
        );
        let child_a = counter!(parent: parent, "region" => "us-east");
        let child_b = counter!(parent: parent, "region" => "eu-west");

        child_a.inc_by(3);
        child_b.inc_by(7);

        assert_eq!(child_a.get(), 3);
        assert_eq!(child_b.get(), 7);
    });
}

#[test]
fn local_increments_shadow_only() {
    let c = Counter::local();
    assert_eq!(c.get(), 0);
    c.inc_by(10);
    c.inc_by(3);
    assert_eq!(c.get(), 13);
}

#[test]
fn local_counters_are_independent() {
    let a = Counter::local();
    let b = Counter::local();
    a.inc_by(5);
    b.inc_by(9);
    assert_eq!(a.get(), 5);
    assert_eq!(b.get(), 9);
}

#[test]
fn local_counters_are_never_equal() {
    let a = Counter::local();
    let b = Counter::local();
    assert_ne!(a, b);
}

#[test]
fn local_counter_clone_is_equal() {
    let a = Counter::local();
    let b = a.clone();
    assert_eq!(a, b);
    a.inc();
    assert_eq!(b.get(), 1);
}

#[test]
fn custom_system_key_name() {
    let entries = with_recorder(|| {
        let c = counter!(
            name: "requests_total",
            description: "total requests",
            system: "myapp",
            subsystem: "http",
        );
        c.inc();
    });

    assert_eq!(entries.len(), 1);
    let (name, _, value) = &entries[0];
    assert_eq!(name, "myapp_http_requests_total");
    assert_eq!(*value, DebugValue::Counter(1));
}

#[test]
fn default_system_key_name() {
    let entries = with_recorder(|| {
        let c = counter!(
            name: "requests_total",
            description: "total requests",
            subsystem: "http",
        );
        c.inc();
    });

    assert_eq!(entries.len(), 1);
    let (name, _, value) = &entries[0];
    assert_eq!(name, &format!("{SYSTEM}_http_requests_total"));
    assert_eq!(*value, DebugValue::Counter(1));
}

#[test]
fn empty_system_key_name() {
    let entries = with_recorder(|| {
        let c = counter!(
            name: "requests_total",
            description: "total requests",
            system: "",
            subsystem: "http",
        );
        c.inc();
    });

    assert_eq!(entries.len(), 1);
    let (name, _, value) = &entries[0];
    assert_eq!(name, "http_requests_total");
    assert_eq!(*value, DebugValue::Counter(1));
}

#[test]
fn empty_subsystem_key_name() {
    let entries = with_recorder(|| {
        let c = counter!(
            name: "requests_total",
            description: "total requests",
            system: "myapp",
            subsystem: "",
        );
        c.inc();
    });

    assert_eq!(entries.len(), 1);
    let (name, _, value) = &entries[0];
    assert_eq!(name, "myapp_requests_total");
    assert_eq!(*value, DebugValue::Counter(1));
}

#[test]
fn empty_system_and_subsystem_key_name() {
    let entries = with_recorder(|| {
        let c = counter!(
            name: "requests_total",
            description: "total requests",
            system: "",
            subsystem: "",
        );
        c.inc();
    });

    assert_eq!(entries.len(), 1);
    let (name, _, value) = &entries[0];
    assert_eq!(name, "requests_total");
    assert_eq!(*value, DebugValue::Counter(1));
}

#[test]
fn const_system_key_name() {
    const MY_SYSTEM: &str = "custom";
    let entries = with_recorder(|| {
        let c = counter!(
            name: "ops_total",
            description: "total ops",
            system: MY_SYSTEM,
            subsystem: "db",
        );
        c.inc();
    });

    assert_eq!(entries.len(), 1);
    let (name, _, value) = &entries[0];
    assert_eq!(name, "custom_db_ops_total");
    assert_eq!(*value, DebugValue::Counter(1));
}

#[test]
fn custom_separator_key_name() {
    let entries = with_recorder(|| {
        let c = counter!(
            name: "requests_total",
            description: "total requests",
            system: "myapp",
            subsystem: "http",
            separator: ".",
        );
        c.inc();
    });

    assert_eq!(entries.len(), 1);
    let (name, _, value) = &entries[0];
    assert_eq!(name, "myapp.http.requests_total");
    assert_eq!(*value, DebugValue::Counter(1));
}

#[test]
fn default_system_custom_separator_key_name() {
    let entries = with_recorder(|| {
        let c = counter!(
            name: "requests_total",
            description: "total requests",
            subsystem: "http",
            separator: ".",
        );
        c.inc();
    });

    assert_eq!(entries.len(), 1);
    let (name, _, value) = &entries[0];
    assert_eq!(name, "quickwit.http.requests_total");
    assert_eq!(*value, DebugValue::Counter(1));
}
