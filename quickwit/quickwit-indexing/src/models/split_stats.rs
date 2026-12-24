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

use std::path::PathBuf;

use quickwit_metastore::SplitMetadata;
use quickwit_proto::types::SplitId;
use tantivy::SegmentReader;
use tantivy::index::FieldMetadata;
use tantivy::schema::Type;
use time::OffsetDateTime;
use tracing::info;

/// Threshold (in bytes) below which a fast-field column is counted as "tiny"
/// (a zero-cost proxy for singleton / ultra-sparse dynamic columns).
const TINY_FAST_FIELD_MAX_BYTES: u64 = 64;

/// Structural and byte-size statistics collected for a packaged split.
///
/// All fields are pure counts, sizes, and structural aggregates (no customer
/// field names or values) so this telemetry is safe to emit on every split.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SplitStats {
    // Component file sizes (bytes)
    pub store_bytes: u64,
    pub store_data_bytes: u64,
    pub store_offsets_bytes: u64,
    pub fast_bytes: u64,
    pub term_bytes: u64,
    pub postings_bytes: u64,
    pub positions_bytes: u64,
    pub fieldnorm_bytes: u64,
    pub meta_bytes: u64,
    pub other_files_bytes: u64,
    pub split_fields_bytes: u64,
    pub hotcache_bytes: u64,

    // Field & JSON tree shape stats (from `fields_metadata`)
    pub num_fields: u64,
    pub num_fast_fields: u64,
    pub num_indexed_fields: u64,
    pub num_json_subfields: u64,
    /// Number of fast fields whose columnar size is `<= 64` bytes (proxy for sparse/singleton
    /// keys).
    pub num_tiny_fast_fields: u64,
    pub max_field_depth: u64,
    /// Maximum number of fast-field descendants under a depth-1 root field (e.g. `custom`).
    pub max_root_fast_fanout: u64,
    /// Maximum number of fast-field descendants under any depth >= 2 prefix (e.g.
    /// `custom.entries`).
    pub max_nested_prefix_fast_fanout: u64,
    pub num_prefixes_gt_100_fast_fields: u64,
    pub num_prefixes_gt_1000_fast_fields: u64,
    pub max_field_fast_bytes: u64,
    pub max_field_postings_bytes: u64,
    pub num_str_fields: u64,
    pub num_i64_fields: u64,
    pub num_u64_fields: u64,
    pub num_f64_fields: u64,
    pub num_bool_fields: u64,
    pub num_date_fields: u64,
    pub num_bytes_fields: u64,
    pub num_ip_fields: u64,
    pub num_other_fields: u64,

    // Inverted-index term dictionary stats
    pub total_num_terms: u64,
}

impl SplitStats {
    /// Computes structural and component-size statistics for a single-segment split.
    ///
    /// `fields_metadata` must be sorted by `field_name` (as returned by
    /// `tantivy::Index::fields_metadata`).
    pub fn compute(
        segment_reader: &SegmentReader,
        fields_metadata: &[FieldMetadata],
        split_files: &[PathBuf],
        split_fields_bytes: u64,
        hotcache_bytes: u64,
    ) -> anyhow::Result<Self> {
        let mut stats = SplitStats {
            split_fields_bytes,
            hotcache_bytes,
            ..Default::default()
        };

        stats.collect_file_sizes(split_files)?;
        stats.collect_store_usage(segment_reader)?;
        stats.collect_fields_metadata_stats(fields_metadata);
        stats.collect_term_stats(segment_reader)?;

        Ok(stats)
    }

    fn collect_file_sizes(&mut self, split_files: &[PathBuf]) -> std::io::Result<()> {
        for filepath in split_files {
            let file_len = std::fs::metadata(filepath)?.len();
            let file_name = filepath
                .file_name()
                .and_then(|name| name.to_str())
                .unwrap_or_default();
            if file_name == "meta.json" {
                self.meta_bytes += file_len;
                continue;
            }
            match filepath.extension().and_then(|ext| ext.to_str()) {
                Some("store") => self.store_bytes += file_len,
                Some("fast") => self.fast_bytes += file_len,
                Some("term") => self.term_bytes += file_len,
                Some("idx") => self.postings_bytes += file_len,
                Some("pos") => self.positions_bytes += file_len,
                Some("fieldnorm") => self.fieldnorm_bytes += file_len,
                _ => self.other_files_bytes += file_len,
            }
        }
        Ok(())
    }

    fn collect_store_usage(&mut self, segment_reader: &SegmentReader) -> std::io::Result<()> {
        let store_reader = segment_reader.get_store_reader(0)?;
        let store_usage = store_reader.space_usage();
        self.store_data_bytes = store_usage.data_usage().get_bytes();
        self.store_offsets_bytes = store_usage.offsets_usage().get_bytes();
        Ok(())
    }

    fn collect_fields_metadata_stats(&mut self, fields_metadata: &[FieldMetadata]) {
        debug_assert!(
            fields_metadata
                .windows(2)
                .all(|pair| pair[0].field_name <= pair[1].field_name),
            "fields_metadata must be sorted by field_name"
        );
        self.num_fields = fields_metadata.len() as u64;

        // In byte-sorted order, all descendants of any prefix `P.` form a contiguous range,
        // so a stack of active `(prefix_with_dot, descendant_count)` computes exact fanout
        // in O(depth) memory with no HashMap.
        //
        // Note: Tantivy's `fields_metadata()` only escapes literal dots for indexed JSON fields.
        // For fast-only JSON fields with `expand_dots: false`, literal dots remain unescaped, so
        // depth/fanout stats are approximate in that case (we intentionally avoid a second pass
        // over the `.fast` SSTable).
        let mut prefix_stack: Vec<(&str, u64)> = Vec::with_capacity(8);

        for field_meta in fields_metadata {
            let is_fast = field_meta.is_fast();
            if is_fast {
                self.num_fast_fields += 1;
            }
            if field_meta.is_indexed() {
                self.num_indexed_fields += 1;
            }
            if let Some(fast_size) = field_meta.fast_size {
                let fast_bytes = fast_size.get_bytes();
                self.max_field_fast_bytes = self.max_field_fast_bytes.max(fast_bytes);
                if fast_bytes <= TINY_FAST_FIELD_MAX_BYTES {
                    self.num_tiny_fast_fields += 1;
                }
            }
            if let Some(postings_size) = field_meta.postings_size {
                self.max_field_postings_bytes =
                    self.max_field_postings_bytes.max(postings_size.get_bytes());
            }
            match field_meta.typ {
                Type::Str => self.num_str_fields += 1,
                Type::I64 => self.num_i64_fields += 1,
                Type::U64 => self.num_u64_fields += 1,
                Type::F64 => self.num_f64_fields += 1,
                Type::Bool => self.num_bool_fields += 1,
                Type::Date => self.num_date_fields += 1,
                Type::Bytes => self.num_bytes_fields += 1,
                Type::IpAddr => self.num_ip_fields += 1,
                Type::Facet | Type::Json | Type::Custom => self.num_other_fields += 1,
            }

            let field_name = field_meta.field_name.as_str();
            if is_fast {
                while let Some(&(prefix, _)) = prefix_stack.last() {
                    if field_name.starts_with(prefix) {
                        break;
                    }
                    let depth = prefix_stack.len();
                    let (_, count) = prefix_stack.pop().unwrap();
                    self.record_prefix_fanout(depth, count);
                }
                let matched_len = prefix_stack
                    .last()
                    .map(|(prefix, _)| prefix.len())
                    .unwrap_or(0);
                for dot_pos in unescaped_dot_positions(&field_name[matched_len..]) {
                    prefix_stack.push((&field_name[..=matched_len + dot_pos], 0));
                }
                let depth = prefix_stack.len() as u64;
                if depth > 0 {
                    self.num_json_subfields += 1;
                    self.max_field_depth = self.max_field_depth.max(depth);
                    for (_, count) in &mut prefix_stack {
                        *count += 1;
                    }
                }
            } else {
                let depth = unescaped_dot_positions(field_name).count() as u64;
                if depth > 0 {
                    self.num_json_subfields += 1;
                    self.max_field_depth = self.max_field_depth.max(depth);
                }
            }
        }

        while let Some((_, count)) = prefix_stack.pop() {
            let depth = prefix_stack.len() + 1;
            self.record_prefix_fanout(depth, count);
        }
    }

    fn record_prefix_fanout(&mut self, depth: usize, count: u64) {
        if depth == 1 {
            self.max_root_fast_fanout = self.max_root_fast_fanout.max(count);
        } else {
            self.max_nested_prefix_fast_fanout = self.max_nested_prefix_fast_fanout.max(count);
            if count > 100 {
                self.num_prefixes_gt_100_fast_fields += 1;
            }
            if count > 1_000 {
                self.num_prefixes_gt_1000_fast_fields += 1;
            }
        }
    }

    fn collect_term_stats(&mut self, segment_reader: &SegmentReader) -> tantivy::Result<()> {
        for (field, field_entry) in segment_reader.schema().fields() {
            if field_entry.is_indexed() {
                let inv_index = segment_reader.inverted_index(field)?;
                self.total_num_terms += inv_index.terms().num_terms() as u64;
            }
        }
        Ok(())
    }

    /// Emits a structured `split_stats` log entry for this split.
    pub fn log(&self, metadata: &SplitMetadata, replaced_split_ids: &[SplitId]) {
        let total_split_bytes = metadata.footer_offsets.end;
        let footer_bytes = metadata
            .footer_offsets
            .end
            .saturating_sub(metadata.footer_offsets.start);
        let is_mature_at_upload = metadata.is_mature(OffsetDateTime::now_utc());
        let time_range_start_ts = metadata.time_range.as_ref().map(|range| *range.start());
        let time_range_end_ts = metadata.time_range.as_ref().map(|range| *range.end());
        info!(
            index_uid = %metadata.index_uid,
            source_id = %metadata.source_id,
            split_id = %metadata.split_id,
            partition_id = metadata.partition_id,
            num_docs = metadata.num_docs,
            uncompressed_docs_size_bytes = metadata.uncompressed_docs_size_in_bytes,
            num_merge_ops = metadata.num_merge_ops,
            is_mature_at_upload,
            num_replaced_splits = replaced_split_ids.len(),
            replaced_split_ids = ?replaced_split_ids,
            time_range.start_ts = time_range_start_ts,
            time_range.end_ts = time_range_end_ts,
            bytes.total_split = total_split_bytes,
            bytes.footer = footer_bytes,
            bytes.store = self.store_bytes,
            bytes.store_data = self.store_data_bytes,
            bytes.store_offsets = self.store_offsets_bytes,
            bytes.fast = self.fast_bytes,
            bytes.term = self.term_bytes,
            bytes.postings = self.postings_bytes,
            bytes.positions = self.positions_bytes,
            bytes.fieldnorm = self.fieldnorm_bytes,
            bytes.meta = self.meta_bytes,
            bytes.other_files = self.other_files_bytes,
            bytes.split_fields = self.split_fields_bytes,
            bytes.hotcache = self.hotcache_bytes,
            fields.num_total = self.num_fields,
            fields.num_fast = self.num_fast_fields,
            fields.num_indexed = self.num_indexed_fields,
            fields.num_json_subfields = self.num_json_subfields,
            fields.num_tiny_fast = self.num_tiny_fast_fields,
            fields.max_depth = self.max_field_depth,
            fields.max_root_fast_fanout = self.max_root_fast_fanout,
            fields.max_nested_prefix_fast_fanout = self.max_nested_prefix_fast_fanout,
            fields.num_prefixes_gt_100_fast = self.num_prefixes_gt_100_fast_fields,
            fields.num_prefixes_gt_1000_fast = self.num_prefixes_gt_1000_fast_fields,
            fields.max_fast_bytes = self.max_field_fast_bytes,
            fields.max_postings_bytes = self.max_field_postings_bytes,
            fields.num_str = self.num_str_fields,
            fields.num_i64 = self.num_i64_fields,
            fields.num_u64 = self.num_u64_fields,
            fields.num_f64 = self.num_f64_fields,
            fields.num_bool = self.num_bool_fields,
            fields.num_date = self.num_date_fields,
            fields.num_bytes = self.num_bytes_fields,
            fields.num_ip = self.num_ip_fields,
            fields.num_other = self.num_other_fields,
            terms.total_num_terms = self.total_num_terms,
            "split_stats"
        );
    }
}

/// Returns byte offsets of unescaped `.` separators in a canonical Tantivy field name.
fn unescaped_dot_positions(field_name: &str) -> impl Iterator<Item = usize> + '_ {
    let bytes = field_name.as_bytes();
    let mut escaped = false;
    bytes.iter().enumerate().filter_map(move |(idx, &byte)| {
        if escaped {
            escaped = false;
            return None;
        }
        if byte == b'\\' {
            escaped = true;
            return None;
        }
        if byte == b'.' { Some(idx) } else { None }
    })
}

#[cfg(test)]
mod tests {
    use tantivy::schema::{JsonObjectOptions, STORED, Schema, TEXT, TextFieldIndexing};
    use tantivy::{IndexBuilder, TantivyDocument};

    use super::*;

    #[test]
    fn test_unescaped_dot_positions() {
        let positions: Vec<usize> = unescaped_dot_positions("custom.entries.a\\.b.wait").collect();
        assert_eq!(positions, vec![6, 14, 19]);
        let flat: Vec<usize> = unescaped_dot_positions("message").collect();
        assert!(flat.is_empty());
    }

    #[test]
    fn test_split_stats_high_fanout_json() {
        let mut schema_builder = Schema::builder();
        let _message_field = schema_builder.add_text_field("message", TEXT | STORED);
        let json_options = JsonObjectOptions::default()
            .set_indexing_options(TextFieldIndexing::default())
            .set_fast("raw")
            .set_stored();
        let _custom_field = schema_builder.add_json_field("custom", json_options);
        let schema = schema_builder.build();

        let temp_dir = tempfile::tempdir().unwrap();
        let index = IndexBuilder::new()
            .schema(schema.clone())
            .create_in_dir(temp_dir.path())
            .unwrap();
        let mut writer = index.writer_with_num_threads(1, 50_000_000).unwrap();

        // Simulate 150 docs with a shared field plus unique dynamic keys under `custom.entries`.
        for doc_idx in 0..150u64 {
            let unique_key = format!("key_{doc_idx}");
            let payload = serde_json::json!({
                "message": format!("log line {doc_idx}"),
                "custom": {
                    "service": "sports",
                    "entries": {
                        unique_key: { "tt": doc_idx }
                    }
                }
            });
            let doc = TantivyDocument::parse_json(&schema, &payload.to_string()).unwrap();
            writer.add_document(doc).unwrap();
        }
        writer.commit().unwrap();

        let reader = index.reader().unwrap();
        let searcher = reader.searcher();
        assert_eq!(searcher.segment_readers().len(), 1);
        let segment_reader = &searcher.segment_readers()[0];
        let fields_metadata = index.fields_metadata().unwrap();

        let mut split_files = vec![temp_dir.path().join("meta.json")];
        for rel_path in index.load_metas().unwrap().list_segment_files() {
            let full_path = temp_dir.path().join(rel_path);
            if full_path.try_exists().unwrap() {
                split_files.push(full_path);
            }
        }

        let stats =
            SplitStats::compute(segment_reader, &fields_metadata, &split_files, 123, 456).unwrap();

        assert!(stats.store_bytes > 0);
        assert!(stats.store_data_bytes > 0);
        assert!(stats.fast_bytes > 0);
        assert!(stats.term_bytes > 0);
        assert!(stats.postings_bytes > 0);
        assert!(stats.meta_bytes > 0);
        assert_eq!(stats.split_fields_bytes, 123);
        assert_eq!(stats.hotcache_bytes, 456);

        // 150 unique `custom.entries.key_<i>.tt` + `custom.service` + `message`.
        assert_eq!(stats.num_fast_fields, 151);
        assert_eq!(stats.num_json_subfields, 151);
        assert!(stats.num_tiny_fast_fields >= 150);
        assert_eq!(stats.max_field_depth, 3);
        assert_eq!(stats.max_root_fast_fanout, 151);
        assert_eq!(stats.max_nested_prefix_fast_fanout, 150);
        assert_eq!(stats.num_prefixes_gt_100_fast_fields, 1);
        assert_eq!(stats.num_prefixes_gt_1000_fast_fields, 0);
        assert!(stats.total_num_terms > 0);
    }
}
