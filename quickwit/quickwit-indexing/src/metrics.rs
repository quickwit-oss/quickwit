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

use quickwit_common::metrics::exponential_buckets;
use quickwit_common::rate_limited_tracing::rate_limited_warn;
use quickwit_common::time::now_unix_timestamp_millis;
use quickwit_metastore::SplitMetadata;
use quickwit_metrics::{
    LabelNames, LazyCounter, LazyGauge, LazyHistogram, counter, histogram, label_names,
    label_values, lazy_counter, lazy_gauge, lazy_histogram,
};

use crate::models::SplitStats;

pub(crate) const ACTOR_NAME: LabelNames<1> = label_names!("actor_name");
pub(crate) const COMPONENT: LabelNames<1> = label_names!("component");
pub(crate) const DOCS_CLUSTER_BUCKET: LabelNames<3> =
    label_names!("index", "source", "size_bucket");
pub(crate) const DOCS_CLUSTER_LEVEL: LabelNames<3> = label_names!("index", "source", "level");
pub(crate) const INDEX_SOURCE: LabelNames<2> = label_names!("index", "source");
pub(crate) const PUBLISHED_SPLIT: LabelNames<3> = label_names!("index", "source", "merge_ops");
pub(crate) const PUBLISHED_SPLIT_COMPONENT: LabelNames<4> =
    label_names!("index", "source", "merge_ops", "component");

pub(crate) static PROCESSED_DOCS_TOTAL: LazyCounter = lazy_counter!(
        name: "processed_docs_total",
        description: "Number of processed docs by index, source and processed status in [valid, schema_error, parse_error, transform_error]",
        subsystem: "indexing",
);

pub(crate) static PROCESSED_BYTES: LazyCounter = lazy_counter!(
        name: "processed_bytes",
        description: "Number of bytes of processed documents by index, source and processed status in [valid, schema_error, parse_error, transform_error]",
        subsystem: "indexing",
);

pub(crate) static DOCS_CLUSTER_GROUP_SIZE: LazyHistogram = lazy_histogram!(
        name: "docs_cluster_group_size",
        description: "Document cluster group size when finalizing an indexed split.",
        subsystem: "indexing",
        buckets: exponential_buckets(1.0, 2.0, 18).unwrap(),
);

pub(crate) static DOCS_CLUSTER_DOCS_TOTAL: LazyCounter = lazy_counter!(
    name: "docs_cluster_docs_total",
    description: "Documents finalized in indexed splits by cluster size bucket.",
    subsystem: "indexing",
);

pub(crate) static DOCS_CLUSTER_BYTES_TOTAL: LazyCounter = lazy_counter!(
    name: "docs_cluster_bytes_total",
    description: "Uncompressed document bytes finalized in indexed splits by cluster size bucket.",
    subsystem: "indexing",
);

pub(crate) static DOCS_CLUSTER_LEVEL_GROUPS_TOTAL: LazyCounter = lazy_counter!(
    name: "docs_cluster_level_groups_total",
    description: "Number of distinct document cluster groups created per fingerprint policy level.",
    subsystem: "indexing",
);

pub(crate) static DOCS_CLUSTER_POLICY_ABSENT_DOCS_TOTAL: LazyCounter = lazy_counter!(
    name: "docs_cluster_policy_absent_docs_total",
    description: "Documents where all configured fields at a clustering policy level were absent.",
    subsystem: "indexing",
);

pub(crate) fn record_docs_clustering_disabled(
    index: &str,
    source: &str,
    num_docs: u64,
    uncompressed_bytes: u64,
) {
    if num_docs == 0 {
        return;
    }
    let labels = label_values!(
        DOCS_CLUSTER_BUCKET =>
        index.to_string(),
        source.to_string(),
        "disabled".to_string()
    );
    counter!(parent: DOCS_CLUSTER_DOCS_TOTAL, labels: [labels.clone()]).inc_by(num_docs);
    counter!(parent: DOCS_CLUSTER_BYTES_TOTAL, labels: [labels]).inc_by(uncompressed_bytes);
}

pub(crate) static PUBLISHED_SPLIT_BYTES_TOTAL: LazyCounter = lazy_counter!(
    name: "published_split_bytes_total",
    description: "Compressed bytes in successfully published splits.",
    subsystem: "indexing",
);

pub(crate) static PUBLISHED_SPLIT_COMPONENT_BYTES_TOTAL: LazyCounter = lazy_counter!(
    name: "published_split_component_bytes_total",
    description: "Compressed bytes in successfully published splits by split component.",
    subsystem: "indexing",
);

pub(crate) static PUBLISHED_SPLIT_DOCS_TOTAL: LazyCounter = lazy_counter!(
    name: "published_split_docs_total",
    description: "Documents in successfully published splits.",
    subsystem: "indexing",
);

pub(crate) static PUBLISHED_SPLITS_TOTAL: LazyCounter = lazy_counter!(
    name: "published_splits_total",
    description: "Number of successfully published splits.",
    subsystem: "indexing",
);

pub(crate) static PUBLISHED_SPLIT_UNCOMPRESSED_BYTES_TOTAL: LazyCounter = lazy_counter!(
    name: "published_split_uncompressed_bytes_total",
    description: "Uncompressed document bytes in successfully published splits.",
    subsystem: "indexing",
);

pub(crate) static PUBLISHED_SPLIT_SIZE_BYTES: LazyHistogram = lazy_histogram!(
    name: "published_split_size_bytes",
    description: "Compressed size in bytes of successfully published splits.",
    subsystem: "indexing",
    buckets: exponential_buckets(1_000_000.0, 2.0, 14).unwrap(),
);

pub(crate) static TIME_TO_SEARCH_SECONDS: LazyHistogram = lazy_histogram!(
    name: "time_to_search_seconds",
    description: "Time elapsed between the reception of documents by the ingest API and the publication of the split containing them, when they become searchable. Recorded once per publish for the earliest newly published document. Ingest v2 only.",
    subsystem: "indexing",
    // Dense around typical commit timeouts (5s, 30s, 60s), sparse in the tail.
    buckets: vec![
        1.0, 2.5, 5.0, 7.5, 10.0, 15.0, 20.0, 25.0, 30.0, 35.0, 40.0, 50.0, 60.0, 75.0, 90.0,
        120.0, 180.0, 300.0, 600.0, 1800.0, 3600.0,
    ],
);

/// Records the time to search of the earliest newly published document.
pub(crate) fn record_time_to_search(
    index_id: &str,
    source_id: &str,
    arrival_timestamp_millis: i64,
) {
    let now_millis = now_unix_timestamp_millis();
    let time_to_search_millis = now_millis.saturating_sub(arrival_timestamp_millis);

    if time_to_search_millis < 0 {
        rate_limited_warn!(
            limit_per_min = 1,
            index_id,
            source_id,
            "arrival timestamp is {}ms in the future, clocks are likely skewed",
            -time_to_search_millis
        );
        return;
    }
    let index = quickwit_common::metrics::index_label(index_id);
    let labels = label_values!(INDEX_SOURCE => index.to_string(), source_id.to_string());
    histogram!(parent: TIME_TO_SEARCH_SECONDS, labels: [labels])
        .observe(time_to_search_millis as f64 / 1_000.0);
}

/// Records one split after the metastore has successfully published it.
///
/// All metrics deliberately use the same labels so ratios computed over a time
/// window describe the same set of splits.
pub(crate) fn record_published_split(
    index_id: &str,
    split: &SplitMetadata,
    stats_opt: Option<&SplitStats>,
) {
    let index = quickwit_common::metrics::index_label(index_id);
    let merge_ops = split.num_merge_ops.to_string();
    let labels = label_values!(
        PUBLISHED_SPLIT =>
        index.to_string(),
        split.source_id.to_string(),
        merge_ops.clone()
    );
    let split_size_bytes = split.footer_offsets.end;

    counter!(parent: PUBLISHED_SPLIT_BYTES_TOTAL, labels: [labels.clone()])
        .inc_by(split_size_bytes);
    counter!(parent: PUBLISHED_SPLIT_DOCS_TOTAL, labels: [labels.clone()])
        .inc_by(split.num_docs as u64);
    counter!(parent: PUBLISHED_SPLITS_TOTAL, labels: [labels.clone()]).inc();
    counter!(parent: PUBLISHED_SPLIT_UNCOMPRESSED_BYTES_TOTAL, labels: [labels.clone()])
        .inc_by(split.uncompressed_docs_size_in_bytes);
    histogram!(parent: PUBLISHED_SPLIT_SIZE_BYTES, labels: [labels])
        .observe(split_size_bytes as f64);

    if let Some(stats) = stats_opt {
        let footer_bytes = split
            .footer_offsets
            .end
            .saturating_sub(split.footer_offsets.start);
        let other_bytes = stats.fieldnorm_bytes
            + stats.meta_bytes
            + stats.other_files_bytes
            + stats.split_fields_bytes
            + stats.hotcache_bytes
            + footer_bytes;
        let components = [
            ("store", stats.store_bytes),
            ("fast", stats.fast_bytes),
            ("term", stats.term_bytes),
            ("postings", stats.postings_bytes),
            ("positions", stats.positions_bytes),
            ("other", other_bytes),
        ];
        for (component, bytes) in components {
            if bytes > 0 {
                let comp_labels = label_values!(
                    PUBLISHED_SPLIT_COMPONENT =>
                    index.to_string(),
                    split.source_id.to_string(),
                    merge_ops.clone(),
                    component.to_string()
                );
                counter!(parent: PUBLISHED_SPLIT_COMPONENT_BYTES_TOTAL, labels: [comp_labels])
                    .inc_by(bytes);
            }
        }
    }
}

pub(crate) static INDEXING_PIPELINES: LazyGauge = lazy_gauge!(
        name: "indexing_pipelines",
        description: "Number of running indexing pipelines",
        subsystem: "indexing",
);

pub(crate) static BACKPRESSURE_MICROS: LazyCounter = lazy_counter!(
        name: "backpressure_micros",
        description: "Amount of time spent in backpressure (in micros). This time only includes the amount of time spent waiting for a place in the queue of another actor.",
        subsystem: "indexing",
);

pub(crate) static AVAILABLE_CONCURRENT_UPLOAD_PERMITS: LazyGauge = lazy_gauge!(
        name: "concurrent_upload_available_permits_num",
        description: "Number of available concurrent upload permits by component in [merger, indexer]",
        subsystem: "indexing",
);

pub(crate) static SPLIT_BUILDERS: LazyGauge = lazy_gauge!(
        name: "split_builders",
        description: "Number of existing index writer instances.",
        subsystem: "indexing",
);

pub(crate) static ONGOING_MERGE_OPERATIONS: LazyGauge = lazy_gauge!(
        name: "ongoing_merge_operations",
        description: "Number of ongoing merge operations",
        subsystem: "indexing",
);

pub(crate) static PENDING_MERGE_OPERATIONS: LazyGauge = lazy_gauge!(
        name: "pending_merge_operations",
        description: "Number of pending merge operations",
        subsystem: "indexing",
);

pub(crate) static PENDING_MERGE_BYTES: LazyGauge = lazy_gauge!(
        name: "pending_merge_bytes",
        description: "Number of pending merge bytes",
        subsystem: "indexing",
);

// We use a lazy counter, as most users do not use Kafka.
#[cfg_attr(not(feature = "kafka"), allow(dead_code))]
pub(crate) static KAFKA_REBALANCE_TOTAL: LazyCounter = lazy_counter!(
        name: "kafka_rebalance_total",
        description: "Number of kafka rebalances",
        subsystem: "indexing",
);

#[cfg(test)]
mod tests {
    use quickwit_metastore::SplitMetadata;
    use quickwit_metrics::{counter, label_values};

    use super::{
        DOCS_CLUSTER_BUCKET, DOCS_CLUSTER_BYTES_TOTAL, DOCS_CLUSTER_DOCS_TOTAL,
        PUBLISHED_SPLIT_COMPONENT, PUBLISHED_SPLIT_COMPONENT_BYTES_TOTAL,
        record_docs_clustering_disabled, record_published_split,
    };
    use crate::models::SplitStats;

    #[test]
    fn record_published_split_emits_component_bytes() {
        let mut split = SplitMetadata::for_test("split-comp-metrics".into());
        split.source_id = "test-comp-source".to_string();
        split.num_merge_ops = 2;
        split.num_docs = 500;
        split.uncompressed_docs_size_in_bytes = 50_000;
        split.footer_offsets = 1_000..1_250;

        let stats = SplitStats {
            store_bytes: 1_000,
            fast_bytes: 2_000,
            term_bytes: 3_000,
            postings_bytes: 4_000,
            positions_bytes: 5_000,
            fieldnorm_bytes: 100,
            meta_bytes: 50,
            other_files_bytes: 25,
            split_fields_bytes: 15,
            hotcache_bytes: 10,
            ..Default::default()
        };

        let index = "test-comp-index";
        let get_comp = |component: &str| {
            let labels = label_values!(
                PUBLISHED_SPLIT_COMPONENT =>
                index.to_string(),
                split.source_id.clone(),
                "2".to_string(),
                component.to_string()
            );
            counter!(parent: PUBLISHED_SPLIT_COMPONENT_BYTES_TOTAL, labels: [labels]).get()
        };

        let before_store = get_comp("store");
        let before_other = get_comp("other");

        record_published_split(index, &split, Some(&stats));

        assert_eq!(get_comp("store") - before_store, 1_000);
        assert_eq!(get_comp("fast"), 2_000);
        assert_eq!(get_comp("term"), 3_000);
        assert_eq!(get_comp("postings"), 4_000);
        assert_eq!(get_comp("positions"), 5_000);
        // other = fieldnorm(100) + meta(50) + other_files(25) + split_fields(15) + hotcache(10) +
        // footer(250)
        assert_eq!(get_comp("other") - before_other, 450);
    }

    #[test]
    fn record_docs_clustering_disabled_records_disabled_bucket() {
        let labels = label_values!(
            DOCS_CLUSTER_BUCKET =>
            "test-disabled-index".to_string(),
            "test-disabled-source".to_string(),
            "disabled".to_string()
        );
        let before_docs = counter!(parent: DOCS_CLUSTER_DOCS_TOTAL, labels: [labels.clone()]).get();
        let before_bytes =
            counter!(parent: DOCS_CLUSTER_BYTES_TOTAL, labels: [labels.clone()]).get();

        record_docs_clustering_disabled("test-disabled-index", "test-disabled-source", 42, 8_192);

        assert_eq!(
            counter!(parent: DOCS_CLUSTER_DOCS_TOTAL, labels: [labels.clone()]).get() - before_docs,
            42
        );
        assert_eq!(
            counter!(parent: DOCS_CLUSTER_BYTES_TOTAL, labels: [labels]).get() - before_bytes,
            8_192
        );
    }
}
