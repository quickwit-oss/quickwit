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
use std::panic::{AssertUnwindSafe, catch_unwind};

use metrics_util::debugging::{DebugValue, DebuggingRecorder, Snapshotter};

use super::declarations::DECLARATIONS;
use super::*;

#[test]
fn test_complete_inventory_and_buckets() {
    // Inventory is available before any lazy parent or native cache is initialized.
    let inventory: Vec<_> = quickwit_metrics::metrics_info()
        .filter(|info| info.key_name.starts_with("quickwit_feuer_"))
        .collect();
    assert!(
        !quickwit_metrics::metrics_info().any(|info| info.key_name.starts_with("feuer_")),
        "unprefixed Feuer metrics must not be registered"
    );
    assert_eq!(inventory.len(), DECLARATIONS.len());
    let inventory: HashMap<_, _> = inventory
        .into_iter()
        .map(|info| (info.key_name, info))
        .collect();
    assert_eq!(
        inventory.len(),
        DECLARATIONS.len(),
        "duplicate inventory entries"
    );
    let buckets: HashMap<_, _> = quickwit_metrics::histogram_buckets()
        .filter(|(name, _)| name.starts_with("quickwit_feuer_"))
        .collect();
    let mut counts = [0; 3];
    for declaration in DECLARATIONS {
        let info = inventory[declaration.quickwit_name];
        assert_eq!(info.kind, declaration.kind);
        assert_eq!(info.description, declaration.description);
        assert!(info.static_labels.is_empty());
        match declaration.kind {
            MetricKind::Counter => counts[0] += 1,
            MetricKind::Gauge => counts[1] += 1,
            MetricKind::Histogram => counts[2] += 1,
        }
        if let Some(expected) = declaration.buckets {
            assert_eq!(buckets[declaration.quickwit_name], expected());
        } else {
            assert!(!buckets.contains_key(declaration.quickwit_name));
        }
    }
    assert_eq!(counts, [13, 11, 7]);
    assert_eq!(buckets.len(), counts[2]);
}

// Unused parent handles are never registered; every observed series must belong to one of `caches`.
fn cache_metrics(
    snapshotter: &Snapshotter,
    caches: &[&str],
) -> HashMap<::metrics::Key, DebugValue> {
    let mut cache_metrics = HashMap::new();
    for (key, _, _, value) in snapshotter.snapshot().into_vec() {
        let key = key.key();
        if key.name() == "quickwit_storage_disk_cache_startup_fallback" {
            // Quickwit's startup metric is separate from Feuer's native schema.
            // These tests require successful initialization of the requested tier.
            assert_eq!(value, DebugValue::Gauge(0.0.into()));
            assert!(key.labels().len() <= 1);
            assert!(
                key.labels()
                    .all(|label| { label.key() == "cache" && caches.contains(&label.value()) })
            );
            continue;
        }
        let declaration = Declaration::lookup_quickwit(key.name());
        let labels: HashMap<_, _> = key
            .labels()
            .map(|label| (label.key(), label.value()))
            .collect();
        let cache = labels
            .get("cache")
            .unwrap_or_else(|| panic!("unexpected parent metric without cache label: {key:?}"));
        assert!(caches.contains(cache), "unexpected cache label: {key:?}");
        let actual: HashSet<_> = labels.keys().copied().collect();
        let expected: HashSet<_> = declaration
            .label_names
            .iter()
            .copied()
            .chain(["cache"])
            .collect();
        assert_eq!(actual, expected, "incorrect child labels: {key:?}");
        assert_eq!(key.labels().len(), expected.len(), "duplicate labels");
        cache_metrics.insert(key.clone(), value);
    }
    cache_metrics
}

#[test]
fn test_all_typed_metrics_preserve_values_and_cache_isolation() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let caches = [
        "metrics_values_split",
        "metrics_values_partial",
        "metrics_values_predicate",
    ];
    ::metrics::with_local_recorder(&recorder, || {
        quickwit_metrics::describe_metrics();
        for (index, cache_name) in caches.iter().copied().enumerate() {
            let registry = QuickwitMetricsRegistry { cache_name };
            let value = index as u64 + 1;
            for declaration in DECLARATIONS {
                let label_values: Vec<_> = declaration
                    .label_names
                    .iter()
                    .map(|_| "native_value".into())
                    .collect();
                let name = declaration.feuer_name.into();
                let desc = declaration.description.into();
                match declaration.kind {
                    MetricKind::Counter => {
                        registry
                            .register_counter_vec(name, desc, declaration.label_names)
                            .counter(&label_values)
                            .increase(value);
                    }
                    MetricKind::Gauge => {
                        let gauge = registry
                            .register_gauge_vec(name, desc, declaration.label_names)
                            .gauge(&label_values);
                        gauge.absolute(value);
                        gauge.increase(3);
                        gauge.decrease(2);
                    }
                    MetricKind::Histogram => {
                        registry
                            .register_histogram_vec_with_buckets(
                                name,
                                desc,
                                declaration.label_names,
                                declaration.buckets.unwrap()(),
                            )
                            .histogram(&label_values)
                            .record(value as f64);
                    }
                }
            }
        }
    });
    let values = cache_metrics(&snapshotter, &caches);
    assert_eq!(values.len(), DECLARATIONS.len() * caches.len());
    for (index, cache) in caches.into_iter().enumerate() {
        let value = index as u64 + 1;
        for declaration in DECLARATIONS {
            let labels: Vec<_> = declaration
                .label_names
                .iter()
                .map(|name| ::metrics::Label::new(*name, "native_value"))
                .chain([::metrics::Label::new("cache", cache)])
                .collect();
            let expected = match declaration.kind {
                MetricKind::Counter => DebugValue::Counter(value),
                MetricKind::Gauge => DebugValue::Gauge(((value + 1) as f64).into()),
                MetricKind::Histogram => DebugValue::Histogram(vec![(value as f64).into()]),
            };
            assert_eq!(
                values[&::metrics::Key::from_parts(declaration.quickwit_name, labels)],
                expected
            );
        }
    }
}

#[test]
fn test_rejects_native_schema_changes() {
    let registry = QuickwitMetricsRegistry {
        cache_name: "metrics_rejection",
    };
    assert!(
        catch_unwind(|| registry.register_counter_vec("feuer_unknown".into(), "".into(), &[]))
            .is_err()
    );
    for declaration in DECLARATIONS {
        let wrong_kind = match declaration.kind {
            MetricKind::Counter => MetricKind::Gauge,
            _ => MetricKind::Counter,
        };
        for (kind, description, labels) in [
            (wrong_kind, declaration.description, declaration.label_names),
            (
                declaration.kind,
                "changed description",
                declaration.label_names,
            ),
            (
                declaration.kind,
                declaration.description,
                &["unexpected"][..],
            ),
        ] {
            assert!(
                catch_unwind(|| registry.register(
                    declaration.feuer_name,
                    description,
                    labels,
                    kind
                ))
                .is_err()
            );
        }
        if declaration.label_names.len() > 1 {
            let mut reversed = declaration.label_names.to_vec();
            reversed.reverse();
            assert!(
                catch_unwind(|| declaration.validate(
                    declaration.kind,
                    declaration.description,
                    &reversed
                ))
                .is_err()
            );
        }
        let vector = registry.register(
            declaration.feuer_name,
            declaration.description,
            declaration.label_names,
            declaration.kind,
        );
        for count in [declaration.label_names.len() + 1, 0] {
            if count == declaration.label_names.len() {
                continue;
            }
            let invalid_values = vec![Cow::Borrowed("invalid"); count];
            assert!(
                catch_unwind(AssertUnwindSafe(|| match declaration.kind {
                    MetricKind::Counter => {
                        vector.counter(&invalid_values);
                    }
                    MetricKind::Gauge => {
                        vector.gauge(&invalid_values);
                    }
                    MetricKind::Histogram => {
                        vector.histogram(&invalid_values);
                    }
                }))
                .is_err()
            );
        }
        if let Some(buckets) = declaration.buckets {
            assert!(
                catch_unwind(|| registry.register_histogram_vec(
                    declaration.feuer_name.into(),
                    declaration.description.into(),
                    declaration.label_names,
                ))
                .is_err()
            );
            let mut changed = buckets();
            changed[0] *= 2.0;
            assert!(
                catch_unwind(|| registry.register_histogram_vec_with_buckets(
                    declaration.feuer_name.into(),
                    declaration.description.into(),
                    declaration.label_names,
                    changed,
                ))
                .is_err()
            );
        }
    }
}

#[test]
fn test_global_labels_are_inherited() {
    const CHILD: &str = "QW_FEUER_METRICS_LABEL_TEST";
    if std::env::var_os(CHILD).is_none() {
        // Global labels and typed handles initialize once per process. Exercise startup in a
        // separate process so this test neither mutates nor depends on other tests' globals.
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "storage_cache::metrics::tests::test_global_labels_are_inherited",
            ])
            .env(CHILD, "1")
            .env(
                "QW_METRICS_LABELS",
                "environment=feuer_test,region=test_region",
            )
            .status()
            .unwrap();
        assert!(status.success());
        return;
    }
    quickwit_metrics::init_metrics_labels_env_var().unwrap();
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    ::metrics::with_local_recorder(&recorder, || {
        let declaration = Declaration::lookup("feuer_lookup_total");
        QuickwitMetricsRegistry {
            cache_name: "metrics_global_labels",
        }
        .register_counter_vec(
            declaration.feuer_name.into(),
            declaration.description.into(),
            declaration.label_names,
        )
        .counter(&["memory_hit".into()])
        .increase(7);
    });
    let series = snapshotter.snapshot().into_vec();
    assert_eq!(
        series.len(),
        1,
        "only the cache-labeled child should be registered"
    );
    let (key, _, _, value) = &series[0];
    assert_eq!(key.key().name(), "quickwit_feuer_lookup_total");
    let labels: HashMap<_, _> = key
        .key()
        .labels()
        .map(|label| (label.key(), label.value()))
        .collect();
    assert_eq!(labels["environment"], "feuer_test");
    assert_eq!(labels["region"], "test_region");
    assert_eq!(labels["cache"], "metrics_global_labels");
    assert_eq!(labels["outcome"], "memory_hit");
    assert_eq!(labels.len(), 4);
    assert_eq!(*value, DebugValue::Counter(7));
}

#[test]
fn test_native_memory_registration_and_values_without_runtime() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = ::metrics::set_default_local_recorder(&recorder);
    let cache_name = "metrics_native_memory";
    // Feuer registration validates names, descriptions, types, ordered labels and buckets.
    let cache = crate::FeuerCache::memory(1 << 20, cache_name, 1024).unwrap();
    futures::executor::block_on(async {
        cache.put("key", crate::OwnedBytes::new(&b"value"[..]));
        assert_eq!(cache.get("key").await.unwrap().as_slice(), b"value");
    });
    let values = cache_metrics(&snapshotter, &[cache_name]);
    let names: HashSet<_> = values.keys().map(|key| key.name()).collect();
    let expected: HashSet<_> = [
        "quickwit_feuer_memory_capacity_bytes",
        "quickwit_feuer_memory_entries",
        "quickwit_feuer_memory_used_bytes",
        "quickwit_feuer_memory_operations_total",
        "quickwit_feuer_memory_eviction_triggering_insertions_total",
        "quickwit_feuer_lookup_total",
        "quickwit_feuer_lookup_bytes_total",
        "quickwit_feuer_insert_size_bytes",
        "quickwit_feuer_admission_filter_total",
    ]
    .into_iter()
    .chain(
        cfg!(target_os = "linux")
            .then_some("quickwit_feuer_disk_write_queue_total")
            .into_iter(),
    )
    .collect();
    assert_eq!(names, expected);
    let hit = ::metrics::Key::from_parts(
        "quickwit_feuer_lookup_total",
        vec![
            ::metrics::Label::new("cache", cache_name),
            ::metrics::Label::new("outcome", "memory_hit"),
        ],
    );
    assert_eq!(values[&hit], DebugValue::Counter(1));
    let capacity = ::metrics::Key::from_parts(
        "quickwit_feuer_memory_capacity_bytes",
        vec![::metrics::Label::new("cache", cache_name)],
    );
    assert_eq!(
        values[&capacity],
        DebugValue::Gauge(((1 << 20) as f64).into())
    );
}

#[cfg(target_os = "linux")]
#[derive(Debug)]
struct RecordingRegistry {
    inner: QuickwitMetricsRegistry,
    registered: std::sync::Arc<std::sync::Mutex<HashSet<String>>>,
}

#[cfg(target_os = "linux")]
impl RegistryOps for RecordingRegistry {
    fn register_counter_vec(
        &self,
        name: Cow<'static, str>,
        desc: Cow<'static, str>,
        label_names: &'static [&'static str],
    ) -> BoxedCounterVec {
        self.registered
            .lock()
            .unwrap()
            .insert(Declaration::lookup(&name).quickwit_name.to_string());
        self.inner.register_counter_vec(name, desc, label_names)
    }

    fn register_gauge_vec(
        &self,
        name: Cow<'static, str>,
        desc: Cow<'static, str>,
        label_names: &'static [&'static str],
    ) -> BoxedGaugeVec {
        self.registered
            .lock()
            .unwrap()
            .insert(Declaration::lookup(&name).quickwit_name.to_string());
        self.inner.register_gauge_vec(name, desc, label_names)
    }

    fn register_histogram_vec(
        &self,
        name: Cow<'static, str>,
        desc: Cow<'static, str>,
        label_names: &'static [&'static str],
    ) -> BoxedHistogramVec {
        self.inner.register_histogram_vec(name, desc, label_names)
    }

    fn register_histogram_vec_with_buckets(
        &self,
        name: Cow<'static, str>,
        desc: Cow<'static, str>,
        label_names: &'static [&'static str],
        buckets: Vec<f64>,
    ) -> BoxedHistogramVec {
        self.registered
            .lock()
            .unwrap()
            .insert(Declaration::lookup(&name).quickwit_name.to_string());
        self.inner
            .register_histogram_vec_with_buckets(name, desc, label_names, buckets)
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn test_native_disk_registration_matches_complete_inventory() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = ::metrics::set_default_local_recorder(&recorder);
    let directory = tempfile::tempdir().unwrap();
    let cache_name = "metrics_native_disk";
    let registered = std::sync::Arc::new(std::sync::Mutex::new(HashSet::new()));
    let registry: mixtrics::metrics::BoxedRegistry = Box::new(RecordingRegistry {
        inner: QuickwitMetricsRegistry { cache_name },
        registered: registered.clone(),
    });
    let queues = feuer::IoQueues::with_config(feuer::IoQueuesConfig {
        fallthrough_waiters: 256,
    })
    .unwrap();
    let _cache = feuer::Cache::builder()
        .directory(directory.path())
        .disk_capacity(2 * 1024 * 1024)
        .memory_capacity(1024 * 1024)
        .file_name("metrics_cache")
        .with_metrics(&registry)
        .with_io_queues(queues)
        .open()
        .unwrap();
    // Ensure all emitted series belong to `cache_name` and no untagged parents were emitted.
    let _ = cache_metrics(&snapshotter, &[cache_name]);
    let actual: HashSet<String> = registered.lock().unwrap().clone();
    let expected: HashSet<String> = DECLARATIONS
        .iter()
        .map(|declaration| declaration.quickwit_name.to_string())
        .collect();
    assert_eq!(actual, expected);
}
