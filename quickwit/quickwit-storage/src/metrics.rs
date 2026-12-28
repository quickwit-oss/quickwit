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

//! Storage and cache metrics following
//! [Prometheus naming conventions](https://prometheus.io/docs/practices/naming/).

use std::sync::LazyLock;

use quickwit_metrics::{
    Counter, Gauge, GaugeGuard, LabelNames, Labels, LazyCounter, LazyGauge, LazyHistogram, counter,
    gauge, label_names, label_values, labels, lazy_counter, lazy_gauge, lazy_histogram,
};

const ACTION_DELETE_OBJECT: Labels<1> = labels!("action" => "delete_object");
const ACTION_DELETE_OBJECTS: Labels<1> = labels!("action" => "delete_objects");
const ACTION_GET_OBJECT: Labels<1> = labels!("action" => "get_object");
const ACTION_PUT_OBJECT: Labels<1> = labels!("action" => "put_object");
const ACTION_UPLOAD_PART: Labels<1> = labels!("action" => "upload_part");
const OUTCOME_NAME: LabelNames<1> = label_names!("outcome");
const COMPONENT_NAME: LabelNames<1> = label_names!("component_name");
pub(crate) const ERROR_CLASS: LabelNames<1> = label_names!("class");

static GET_SLICE_TIMEOUT_OUTCOME_TOTAL: LazyCounter = lazy_counter!(
        name: "get_slice_timeout_outcome",
        description: "Outcome of get_slice operations. success_after_1_timeout means the operation succeeded after a retry caused by a timeout.",
        subsystem: "storage",
);

pub(crate) static GET_SLICE_TIMEOUT_SUCCESS_AFTER_0_TIMEOUT: LazyCounter = lazy_counter!(
    parent: GET_SLICE_TIMEOUT_OUTCOME_TOTAL,
    labels: [label_values!(OUTCOME_NAME => "success_after_0_timeout")]
);

pub(crate) static GET_SLICE_TIMEOUT_SUCCESS_AFTER_1_TIMEOUT: LazyCounter = lazy_counter!(
    parent: GET_SLICE_TIMEOUT_OUTCOME_TOTAL,
    labels: [label_values!(OUTCOME_NAME => "success_after_1_timeout")]
);

pub(crate) static GET_SLICE_TIMEOUT_SUCCESS_AFTER_2_PLUS_TIMEOUT: LazyCounter = lazy_counter!(
    parent: GET_SLICE_TIMEOUT_OUTCOME_TOTAL,
    labels: [label_values!(OUTCOME_NAME => "success_after_2+_timeout")]
);

pub(crate) static GET_SLICE_TIMEOUT_ALL_TIMEOUTS: LazyCounter = lazy_counter!(
    parent: GET_SLICE_TIMEOUT_OUTCOME_TOTAL,
    labels: [label_values!(OUTCOME_NAME => "all_timeouts")]
);

static OBJECT_STORAGE_REQUESTS_TOTAL: LazyCounter = lazy_counter!(
        name: "object_storage_requests_total",
        description: "Total number of object storage requests performed.",
        subsystem: "storage",
);

static OBJECT_STORAGE_REQUEST_DURATION: LazyHistogram = lazy_histogram!(
        name: "object_storage_request_duration_seconds",
        description: "Duration of object storage requests in seconds.",
        subsystem: "storage",
        buckets: vec![0.1, 0.5, 1.0, 5.0, 10.0, 30.0, 60.0],
);

pub(crate) static OBJECT_STORAGE_DELETE_REQUESTS_TOTAL: LazyCounter =
    lazy_counter!(parent: OBJECT_STORAGE_REQUESTS_TOTAL, labels: [ACTION_DELETE_OBJECT]);

pub(crate) static OBJECT_STORAGE_BULK_DELETE_REQUESTS_TOTAL: LazyCounter =
    lazy_counter!(parent: OBJECT_STORAGE_REQUESTS_TOTAL, labels: [ACTION_DELETE_OBJECTS]);

pub(crate) static OBJECT_STORAGE_DELETE_REQUEST_DURATION: LazyHistogram =
    lazy_histogram!(parent: OBJECT_STORAGE_REQUEST_DURATION, labels: [ACTION_DELETE_OBJECT]);

pub(crate) static OBJECT_STORAGE_BULK_DELETE_REQUEST_DURATION: LazyHistogram =
    lazy_histogram!(parent: OBJECT_STORAGE_REQUEST_DURATION, labels: [ACTION_DELETE_OBJECTS]);

pub(crate) static OBJECT_STORAGE_GET_OBJECT_DURATION: LazyHistogram =
    lazy_histogram!(parent: OBJECT_STORAGE_REQUEST_DURATION, labels: [ACTION_GET_OBJECT]);

pub(crate) static OBJECT_STORAGE_PUT_OBJECT_DURATION: LazyHistogram =
    lazy_histogram!(parent: OBJECT_STORAGE_REQUEST_DURATION, labels: [ACTION_PUT_OBJECT]);

pub(crate) static OBJECT_STORAGE_UPLOAD_PART_DURATION: LazyHistogram =
    lazy_histogram!(parent: OBJECT_STORAGE_REQUEST_DURATION, labels: [ACTION_UPLOAD_PART]);

pub(crate) static OBJECT_STORAGE_GET_TOTAL: LazyCounter = lazy_counter!(
        name: "object_storage_gets_total",
        description: "Number of objects fetched. Might be higher than get_slice_timeout_outcome if timed-out reads are retried.",
        subsystem: "storage",
);

pub(crate) static OBJECT_STORAGE_GET_ERRORS_TOTAL: LazyCounter = lazy_counter!(
        name: "object_storage_get_errors_total",
        description: "Number of GetObject errors.",
        subsystem: "storage",
);

pub(crate) static OBJECT_STORAGE_GET_ATTEMPT_ERRORS_TOTAL: LazyCounter = lazy_counter!(
        name: "object_storage_get_attempt_errors_total",
        description: "Number of failed GetObject attempts, counted per attempt (retried attempts included), labeled by error class (throttling, transient, timeout, io, response, other). Use class=\"throttling\" to measure S3 rate limiting.",
        subsystem: "storage",
);

pub(crate) static OBJECT_STORAGE_GET_SLICE_IN_FLIGHT_COUNT: LazyGauge = lazy_gauge!(
        name: "object_storage_get_slice_in_flight_count",
        description: "Number of GetObject for which the memory was allocated but the download is still in progress.",
        subsystem: "storage",
);

pub(crate) static OBJECT_STORAGE_GET_SLICE_IN_FLIGHT_NUM_BYTES: LazyGauge = lazy_gauge!(
    name: "object_storage_get_slice_in_flight_num_bytes",
    description: "Memory allocated for GetObject requests that are still in progress.",
    subsystem: "storage",
);

pub(crate) static OBJECT_STORAGE_PUT_TOTAL: LazyCounter = lazy_counter!(
        name: "object_storage_puts_total",
        description: "Number of objects uploaded. May differ from object_storage_requests_parts due to multipart upload.",
        subsystem: "storage",
);

pub(crate) static OBJECT_STORAGE_PUT_ERRORS_TOTAL: LazyCounter = lazy_counter!(
    name: "object_storage_put_errors_total",
        description: "Number of S3 object uploads that failed after retries were exhausted.",
    subsystem: "storage",
);

pub(crate) static OBJECT_STORAGE_PUT_ATTEMPT_ERRORS_TOTAL: LazyCounter = lazy_counter!(
    name: "object_storage_put_attempt_errors_total",
        description: "Number of failed S3 PutObject and UploadPart attempts, counted per attempt (retried attempts included), labeled by error class. Use class=\"throttling\" to measure S3 rate limiting.",
    subsystem: "storage",
);

pub(crate) static OBJECT_STORAGE_PUT_PARTS: LazyCounter = lazy_counter!(
        name: "object_storage_puts_parts",
        description: "Number of object parts uploaded.",
        subsystem: "",
);

pub(crate) static OBJECT_STORAGE_DOWNLOAD_NUM_BYTES: LazyCounter = lazy_counter!(
        name: "object_storage_download_num_bytes",
        description: "Amount of data downloaded from an object storage.",
        subsystem: "storage",
);

pub(crate) static OBJECT_STORAGE_UPLOAD_NUM_BYTES: LazyCounter = lazy_counter!(
        name: "object_storage_upload_num_bytes",
        description: "Amount of data uploaded to an object storage.",
        subsystem: "storage",
);

/// Metrics for a named cache component (e.g. "partial_request", "predicate").
///
/// Each `CacheMetrics` instance holds a set of counters and gauges scoped to a
/// `component_name` label.
#[derive(Clone)]
pub struct CacheMetrics {
    /// Current number of items stored in the cache.
    pub(crate) in_cache_count: Gauge,
    /// Current number of bytes stored in the cache.
    pub(crate) in_cache_num_bytes: Gauge,
    /// Total number of cache hits (items).
    pub(crate) hits_num_items: Counter,
    /// Total number of cache hit bytes.
    pub(crate) hits_num_bytes: Counter,
    /// Total number of cache misses (items).
    pub(crate) misses_num_items: Counter,
    /// Total number of evicted items.
    pub(crate) evict_num_items: Counter,
    /// Total number of evicted bytes.
    pub(crate) evict_num_bytes: Counter,
}

impl CacheMetrics {
    /// Creates a new `CacheMetrics` for the given component name.
    pub fn for_component(component_name: &str) -> Self {
        let labels = label_values!(COMPONENT_NAME => component_name.to_string());
        let evict_num_items = counter!(parent: CACHE_EVICT_TOTAL, labels: [labels]);
        let evict_num_bytes = counter!(parent: CACHE_EVICT_BYTES, labels: [labels]);
        evict_num_items.inc_by(0);
        evict_num_bytes.inc_by(0);
        CacheMetrics {
            in_cache_count: gauge!(parent: CACHE_IN_CACHE_COUNT, labels: [labels]),
            in_cache_num_bytes: gauge!(parent: CACHE_IN_CACHE_NUM_BYTES, labels: [labels]),
            hits_num_items: counter!(parent: CACHE_HITS_TOTAL, labels: [labels]),
            hits_num_bytes: counter!(parent: CACHE_HITS_BYTES, labels: [labels]),
            misses_num_items: counter!(parent: CACHE_MISSES_TOTAL, labels: [labels]),
            evict_num_items,
            evict_num_bytes,
        }
    }

    /// Record a lookup, supplying the payload length for a hit.
    pub fn record_get(&self, num_bytes: Option<usize>) {
        match num_bytes {
            Some(num_bytes) => {
                self.hits_num_items.inc();
                self.hits_num_bytes.inc_by(num_bytes as u64);
            }
            None => self.misses_num_items.inc(),
        }
    }
}

static CACHE_IN_CACHE_COUNT: LazyGauge = lazy_gauge!(
        name: "in_cache_count",
        description: "Count of in cache by component",
        subsystem: "cache",
);

static CACHE_IN_CACHE_NUM_BYTES: LazyGauge = lazy_gauge!(
        name: "in_cache_num_bytes",
        description: "Number of bytes in cache by component",
        subsystem: "cache",
);

static CACHE_HITS_TOTAL: LazyCounter = lazy_counter!(
        name: "cache_hits_total",
        description: "Number of cache hits by component",
        subsystem: "cache",
);

static CACHE_HITS_BYTES: LazyCounter = lazy_counter!(
        name: "cache_hits_bytes",
        description: "Number of cache hits in bytes by component",
        subsystem: "cache",
);

static CACHE_MISSES_TOTAL: LazyCounter = lazy_counter!(
        name: "cache_misses_total",
        description: "Number of cache misses by component",
        subsystem: "cache",
);

static CACHE_EVICT_TOTAL: LazyCounter = lazy_counter!(
        name: "cache_evict_total",
        description: "Number of cache entry evicted by component",
        subsystem: "cache",
);

static CACHE_EVICT_BYTES: LazyCounter = lazy_counter!(
        name: "cache_evict_bytes",
        description: "Number of cache entry evicted in bytes by component",
        subsystem: "cache",
);

pub(crate) static FD_CACHE_METRICS: LazyLock<CacheMetrics> =
    LazyLock::new(|| CacheMetrics::for_component("fd"));

/// Cache metrics for partial-request byte ranges (used by leaf search caches).
pub static PARTIAL_REQUEST_CACHE: LazyLock<CacheMetrics> =
    LazyLock::new(|| CacheMetrics::for_component("partial_request"));

/// Cache metrics for predicate-evaluated content (used by leaf search caches).
pub static PREDICATE_CACHE: LazyLock<CacheMetrics> =
    LazyLock::new(|| CacheMetrics::for_component("predicate"));

pub(crate) static SEARCHER_SPLIT_CACHE: LazyLock<CacheMetrics> =
    LazyLock::new(|| CacheMetrics::for_component("searcher_split"));

pub(crate) fn object_storage_get_slice_in_flight_guards(
    get_request_size: usize,
) -> (GaugeGuard, GaugeGuard) {
    let bytes_guard = GaugeGuard::new(
        &OBJECT_STORAGE_GET_SLICE_IN_FLIGHT_NUM_BYTES,
        get_request_size as f64,
    );
    let count_guard = GaugeGuard::new(&OBJECT_STORAGE_GET_SLICE_IN_FLIGHT_COUNT, 1.0);
    (bytes_guard, count_guard)
}
