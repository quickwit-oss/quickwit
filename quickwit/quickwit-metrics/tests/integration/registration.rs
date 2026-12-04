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

//! When a metric registers with the recorder. Statics are declared inside each test so that
//! no handle is shared with another test's recorder when tests run in the same process.

use metrics::with_local_recorder;
use metrics_exporter_prometheus::PrometheusBuilder;
use metrics_util::debugging::DebugValue;
use quickwit_metrics::{
    LazyCounter, LazyGauge, LazyHistogram, counter, gauge, histogram, labels, lazy_counter,
    lazy_gauge, lazy_histogram,
};

use super::common::{MetricEntry, with_recorder};

fn entry(name: &str, labels: &[(&str, &str)], value: DebugValue) -> MetricEntry {
    let labels: Vec<(String, String)> = labels
        .iter()
        .map(|(label_name, label_value)| (label_name.to_string(), label_value.to_string()))
        .collect();
    (name.to_string(), labels, value)
}

fn sorted(mut entries: Vec<MetricEntry>) -> Vec<MetricEntry> {
    entries.sort_by(|left, right| left.1.cmp(&right.1));
    entries
}

// ── Counter ──

#[test]
fn counter_children_do_not_register_parent() {
    static PARENT: LazyCounter = lazy_counter!(
        name: "registration_counter_children",
        description: "parent counter",
        subsystem: "test",
        "env" => "prod",
    );
    static LAZY_CHILD: LazyCounter = lazy_counter!(parent: PARENT, "reason" => "lazy");

    let entries = with_recorder(|| {
        counter!(parent: PARENT, labels: [labels!("reason" => "runtime")]).inc();
        LAZY_CHILD.inc_by(2);
        assert_eq!(*LAZY_CHILD, counter!(parent: PARENT, "reason" => "lazy"));
    });

    let name = "quickwit_test_registration_counter_children";
    assert_eq!(
        sorted(entries),
        [
            entry(
                name,
                &[("env", "prod"), ("reason", "lazy")],
                DebugValue::Counter(2)
            ),
            entry(
                name,
                &[("env", "prod"), ("reason", "runtime")],
                DebugValue::Counter(1)
            ),
        ]
    );
}

#[test]
fn counter_lazy_child_used_as_parent_is_not_registered() {
    static BASE: LazyCounter = lazy_counter!(
        name: "registration_counter_nested",
        description: "base counter",
        subsystem: "test",
    );
    static SERVER: LazyCounter = lazy_counter!(parent: BASE, "kind" => "server");

    let entries = with_recorder(|| {
        counter!(parent: SERVER, "rpc" => "search").inc();
    });

    assert_eq!(
        entries,
        [entry(
            "quickwit_test_registration_counter_nested",
            &[("kind", "server"), ("rpc", "search")],
            DebugValue::Counter(1)
        )]
    );
}

#[test]
fn counter_parent_written_directly_is_registered() {
    static PARENT: LazyCounter = lazy_counter!(
        name: "registration_counter_direct",
        description: "parent counter",
        subsystem: "test",
    );

    let entries = with_recorder(|| {
        PARENT.inc();
        counter!(parent: PARENT, "reason" => "runtime").inc_by(3);
    });

    let name = "quickwit_test_registration_counter_direct";
    assert_eq!(
        sorted(entries),
        [
            entry(name, &[], DebugValue::Counter(1)),
            entry(name, &[("reason", "runtime")], DebugValue::Counter(3)),
        ]
    );
}

#[test]
fn counter_runtime_child_registers_on_creation_lazy_child_on_first_write() {
    static PARENT: LazyCounter = lazy_counter!(
        name: "registration_counter_timing",
        description: "parent counter",
        subsystem: "test",
    );
    static LAZY_CHILD: LazyCounter = lazy_counter!(parent: PARENT, "reason" => "lazy");

    let entries = with_recorder(|| {
        let _runtime_child = counter!(parent: PARENT, "reason" => "runtime");
        assert_eq!(LAZY_CHILD.get(), 0);
    });

    assert_eq!(
        entries,
        [entry(
            "quickwit_test_registration_counter_timing",
            &[("reason", "runtime")],
            DebugValue::Counter(0)
        )]
    );
}

// ── Gauge ──

#[test]
fn gauge_children_do_not_register_parent() {
    static PARENT: LazyGauge = lazy_gauge!(
        name: "registration_gauge_children",
        description: "parent gauge",
        subsystem: "test",
    );
    static LAZY_CHILD: LazyGauge = lazy_gauge!(parent: PARENT, "state" => "open");

    let entries = with_recorder(|| {
        gauge!(parent: PARENT, labels: [labels!("state" => "closed")]).set(2.0);
        LAZY_CHILD.set(5.0);
        assert_eq!(*LAZY_CHILD, gauge!(parent: PARENT, "state" => "open"));
    });

    let name = "quickwit_test_registration_gauge_children";
    assert_eq!(
        sorted(entries),
        [
            entry(name, &[("state", "closed")], DebugValue::Gauge(2.0.into())),
            entry(name, &[("state", "open")], DebugValue::Gauge(5.0.into())),
        ]
    );
}

#[test]
fn gauge_lazy_child_used_as_parent_is_not_registered() {
    static BASE: LazyGauge = lazy_gauge!(
        name: "registration_gauge_nested",
        description: "base gauge",
        subsystem: "test",
    );
    static OPEN: LazyGauge = lazy_gauge!(parent: BASE, "state" => "open");

    let entries = with_recorder(|| {
        gauge!(parent: OPEN, "index" => "logs").set(3.0);
    });

    assert_eq!(
        entries,
        [entry(
            "quickwit_test_registration_gauge_nested",
            &[("state", "open"), ("index", "logs")],
            DebugValue::Gauge(3.0.into())
        )]
    );
}

#[test]
fn gauge_parent_written_directly_is_registered() {
    static PARENT: LazyGauge = lazy_gauge!(
        name: "registration_gauge_direct",
        description: "parent gauge",
        subsystem: "test",
        "env" => "prod",
    );

    let entries = with_recorder(|| {
        PARENT.set(7.0);
    });

    assert_eq!(
        entries,
        [entry(
            "quickwit_test_registration_gauge_direct",
            &[("env", "prod")],
            DebugValue::Gauge(7.0.into())
        )]
    );
}

// ── Histogram ──

#[test]
fn histogram_children_do_not_register_parent() {
    static PARENT: LazyHistogram = lazy_histogram!(
        name: "registration_histogram_children",
        description: "parent histogram",
        subsystem: "test",
        buckets: vec![1.0, 10.0],
    );
    static LAZY_CHILD: LazyHistogram = lazy_histogram!(parent: PARENT, "kind" => "lazy");

    let entries = with_recorder(|| {
        let runtime_child = histogram!(parent: PARENT, labels: [labels!("kind" => "runtime")]);
        runtime_child.observe(0.5);
        LAZY_CHILD.observe(2.5);
        assert!(std::ptr::eq(runtime_child.__info(), PARENT.__info()));
        assert_eq!(*LAZY_CHILD, histogram!(parent: PARENT, "kind" => "lazy"));
    });

    let name = "quickwit_test_registration_histogram_children";
    assert_eq!(
        sorted(entries),
        [
            entry(
                name,
                &[("kind", "lazy")],
                DebugValue::Histogram(vec![2.5.into()])
            ),
            entry(
                name,
                &[("kind", "runtime")],
                DebugValue::Histogram(vec![0.5.into()])
            ),
        ]
    );
}

#[test]
fn histogram_lazy_child_used_as_parent_is_not_registered() {
    static BASE: LazyHistogram = lazy_histogram!(
        name: "registration_histogram_nested",
        description: "base histogram",
        subsystem: "test",
        buckets: vec![1.0],
    );
    static SERVER: LazyHistogram = lazy_histogram!(parent: BASE, "kind" => "server");

    let entries = with_recorder(|| {
        histogram!(parent: SERVER, "rpc" => "search").observe(0.25);
    });

    assert_eq!(
        entries,
        [entry(
            "quickwit_test_registration_histogram_nested",
            &[("kind", "server"), ("rpc", "search")],
            DebugValue::Histogram(vec![0.25.into()])
        )]
    );
}

#[test]
fn histogram_parent_observed_directly_is_registered() {
    static PARENT: LazyHistogram = lazy_histogram!(
        name: "registration_histogram_direct",
        description: "parent histogram",
        subsystem: "test",
        buckets: vec![1.0],
    );

    let entries = with_recorder(|| {
        PARENT.observe(0.75);
    });

    assert_eq!(
        entries,
        [entry(
            "quickwit_test_registration_histogram_direct",
            &[],
            DebugValue::Histogram(vec![0.75.into()])
        )]
    );
}

// ── Prometheus ──

#[test]
fn prometheus_does_not_export_unlabeled_parents() {
    static TIME_TO_SEARCH: LazyHistogram = lazy_histogram!(
        name: "registration_time_to_search_seconds",
        description: "time to search",
        subsystem: "test",
        buckets: vec![1.0, 10.0],
    );
    static PUBLISHED_SPLITS: LazyCounter = lazy_counter!(
        name: "registration_published_splits_total",
        description: "published splits",
        subsystem: "test",
    );

    let recorder = PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    with_local_recorder(&recorder, || {
        let labels = labels!("index" => "test-index", "source" => "test-source");
        histogram!(parent: TIME_TO_SEARCH, labels: [labels]).observe(2.0);
        counter!(parent: PUBLISHED_SPLITS, labels: [labels]).inc();
    });

    let payload = handle.render();
    let series: Vec<&str> = payload
        .lines()
        .filter(|line| line.starts_with("quickwit_test_registration_"))
        .collect();
    assert!(
        series
            .iter()
            .any(|line| line.starts_with("quickwit_test_registration_time_to_search_seconds_count"))
    );
    assert!(
        series
            .iter()
            .any(|line| line.starts_with("quickwit_test_registration_published_splits_total"))
    );
    for line in series {
        assert!(
            line.contains(r#"index="test-index""#),
            "series should carry child labels: {line}"
        );
    }
}
