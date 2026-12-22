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

use std::collections::BTreeSet;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, bail};
use async_trait::async_trait;
use fail::fail_point;
use itertools::Itertools;
use quickwit_actors::{Actor, ActorContext, ActorExitStatus, Handler, Mailbox, QueueCapacity};
use quickwit_common::runtimes::RuntimeType;
use quickwit_common::temp_dir::TempDirectory;
use quickwit_directories::write_hotcache;
use quickwit_doc_mapper::tag_pruning::append_to_tag_set;
use quickwit_doc_mapper::{NamedField, validate_tag};
use quickwit_proto::search::{ListFieldsEntry, ListFieldsMetadata, ListFieldsType};
use tantivy::index::FieldMetadata;
use tantivy::schema::{FieldType, Type};
use tantivy::{IndexMeta, InvertedIndexReader, ReloadPolicy};
use tokio::runtime::Handle;
use tracing::{debug, info, instrument, warn};

/// Maximum distinct values allowed for a tag field within a split.
const MAX_VALUES_PER_TAG_FIELD: usize = if cfg!(any(test, feature = "testsuite")) {
    6
} else {
    1000
};

use crate::actors::Uploader;
use crate::models::{
    EmptySplit, IndexedSplit, IndexedSplitBatch, PackagedSplit, PackagedSplitBatch, SplitStats,
};

/// The role of the packager is to get an index writer and
/// produce a split file.
///
/// This includes the following steps:
/// - commit: this step is CPU heavy
/// - identifying the list of tags for the splits, and labelling it accordingly
/// - creating a bundle file
/// - computing the hotcache
/// - appending it to the split file.
///
/// The split format is described in `internals/split-format.md`
#[derive(Clone)]
pub struct Packager {
    actor_name: &'static str,
    uploader_mailbox: Mailbox<Uploader>,
    /// Names of tag fields defined in the index config.
    ///
    /// Tag fields are kept by name and resolved/validated against each split's own schema:
    /// during compaction, merges, and deletes, the doc mapper may be newer than the one
    /// used to write the split, so pre-resolved `Field` IDs or field types cannot be reused.
    tag_field_names: BTreeSet<String>,
}

impl Packager {
    pub fn new(
        actor_name: &'static str,
        tag_field_names: BTreeSet<String>,
        uploader_mailbox: Mailbox<Uploader>,
    ) -> Packager {
        Packager {
            actor_name,
            uploader_mailbox,
            tag_field_names,
        }
    }

    pub fn process_indexed_split(
        &self,
        split: IndexedSplit,
        ctx: &ActorContext<Self>,
    ) -> anyhow::Result<PackagedSplit> {
        let index_meta = split.index.load_metas()?;
        assert_eq!(index_meta.segments.len(), 1);
        let packaged_split = create_packaged_split(&index_meta, split, &self.tag_field_names, ctx)?;
        Ok(packaged_split)
    }
}

#[async_trait]
impl Actor for Packager {
    type ObservableState = ();

    #[allow(clippy::unused_unit)]
    fn observable_state(&self) -> Self::ObservableState {
        ()
    }

    fn queue_capacity(&self) -> QueueCapacity {
        QueueCapacity::Bounded(1)
    }

    fn name(&self) -> String {
        self.actor_name.to_string()
    }

    fn task_metrics_label(&self) -> &'static str {
        quickwit_actors::to_task_metrics_label(self.actor_name)
    }

    fn runtime_handle(&self) -> Handle {
        RuntimeType::Blocking.get_runtime_handle()
    }
}

#[async_trait]
impl Handler<IndexedSplitBatch> for Packager {
    type Reply = ();

    #[instrument(
        level = "info",
        name = "packager",
        parent=batch.context.batch_parent_span.id(),
        skip_all
    )]
    async fn handle(
        &mut self,
        batch: IndexedSplitBatch,
        ctx: &ActorContext<Self>,
    ) -> Result<(), ActorExitStatus> {
        let split_ids: Vec<String> = batch
            .splits
            .iter()
            .map(|split| split.split_id().to_string())
            .collect_vec();
        debug!(
            split_ids=?split_ids,
            "start-packaging-splits"
        );
        fail_point!("packager:before");
        let mut packaged_splits = Vec::with_capacity(batch.splits.len());
        for split in batch.splits {
            if batch.context.publish_lock.is_dead() {
                // TODO: Remove the junk right away?
                info!(
                    split_ids=?split_ids,
                    "Splits' publish lock is dead."
                );
                return Ok(());
            }
            let packaged_split = self.process_indexed_split(split, ctx)?;
            packaged_splits.push(packaged_split);
        }
        ctx.send_message(
            &self.uploader_mailbox,
            PackagedSplitBatch::new(packaged_splits, batch.context),
        )
        .await?;
        fail_point!("packager:after");
        Ok(())
    }
}

#[async_trait]
impl Handler<EmptySplit> for Packager {
    type Reply = ();

    #[instrument(
        name="package_empty_batch"
        parent=empty_split.batch_parent_span.id(),
        skip_all,
    )]
    async fn handle(
        &mut self,
        empty_split: EmptySplit,
        ctx: &ActorContext<Self>,
    ) -> Result<(), ActorExitStatus> {
        ctx.send_message(&self.uploader_mailbox, empty_split)
            .await?;
        Ok(())
    }
}

fn list_split_files(
    index_meta: &IndexMeta,
    scratch_directory: &TempDirectory,
) -> io::Result<Vec<PathBuf>> {
    let mut split_files = vec![scratch_directory.path().join("meta.json")];

    for relative_path in index_meta.list_segment_files() {
        let filepath = scratch_directory.path().join(relative_path);
        // Tantivy lists candidate component paths, including optional files
        // that may not exist.
        if filepath.try_exists()? {
            split_files.push(filepath);
        }
    }
    split_files.sort();
    Ok(split_files)
}

fn build_hotcache<W: io::Write>(split_path: &Path, out: &mut W) -> anyhow::Result<()> {
    let mmap_directory = tantivy::directory::MmapDirectory::open(split_path)?;
    write_hotcache(mmap_directory, out)?;
    Ok(())
}

/// Attempts to exhaustively extract the list of terms in a
/// field term dictionary.
///
/// returns None if:
/// - the number of terms exceed MAX_VALUES_PER_TAG_FIELD
/// - some of the terms are not value utf8.
/// - an error occurs.
///
/// Returns None may hurt split pruning and affects performance,
/// but it does not affect Quickwit's result validity.
fn try_extract_terms(
    named_field: &NamedField,
    inv_indexes: &[Arc<InvertedIndexReader>],
    max_terms: usize,
) -> anyhow::Result<Vec<String>> {
    let num_terms = inv_indexes
        .iter()
        .map(|inv_index| inv_index.terms().num_terms())
        .sum::<usize>();
    if num_terms > max_terms {
        bail!(
            "number of unique terms for tag field {} > {}",
            named_field.name,
            max_terms
        );
    }
    let mut terms = Vec::with_capacity(num_terms);
    for inv_index in inv_indexes {
        let mut terms_streamer = inv_index.terms().stream()?;
        while let Some((term_data, _)) = terms_streamer.next() {
            let term = match named_field.field_type {
                FieldType::U64(_) => u64_from_term_data(term_data)?.to_string(),
                FieldType::I64(_) => {
                    tantivy::u64_to_i64(u64_from_term_data(term_data)?).to_string()
                }
                FieldType::F64(_) => {
                    tantivy::u64_to_f64(u64_from_term_data(term_data)?).to_string()
                }
                FieldType::Bool(_) => match u64_from_term_data(term_data)? {
                    0 => false,
                    1 => true,
                    _ => bail!("invalid boolean value"),
                }
                .to_string(),
                FieldType::Bytes(_) => {
                    bail!("tags collection is not allowed on `bytes` fields")
                }
                _ => std::str::from_utf8(term_data)?.to_string(),
            };
            terms.push(term);
        }
    }
    Ok(terms)
}

fn create_packaged_split(
    index_meta: &IndexMeta,
    split: IndexedSplit,
    tag_field_names: &BTreeSet<String>,
    ctx: &ActorContext<Packager>,
) -> anyhow::Result<PackagedSplit> {
    debug!(split_id = %split.split_id(), "create-packaged-split");
    let split_files = list_split_files(index_meta, &split.split_scratch_directory)?;

    // Extracts tag values from inverted indexes only when a field cardinality is less
    // than `MAX_VALUES_PER_TAG_FIELD`.
    debug!(split_id = %split.split_id(), tag_field_names = ?tag_field_names, "extract-tags-values");
    let index_reader = split
        .index
        .reader_builder()
        .reload_policy(ReloadPolicy::Manual)
        .try_into()?;

    let fields_metadata = split.index.fields_metadata()?;
    let schema = split.index.schema();
    let searcher = index_reader.searcher();

    let mut tags = BTreeSet::default();
    for tag_field_name in tag_field_names {
        let named_field = match validate_tag(tag_field_name, &schema) {
            Ok(named_field) => named_field,
            Err(validation_err) => {
                // Skip fields that are absent or not tag-eligible in this split's own schema
                // (e.g. splits written with an older doc mapping before the field was added,
                // indexed, switched to the `raw` tokenizer, or changed type). Emitting no
                // `<field>!` marker ensures split pruning never drops this split on that field.
                debug!(
                    split_id = %split.split_id(),
                    tag_field = %tag_field_name,
                    reason = %validation_err,
                    "skipping tag extraction for split"
                );
                continue;
            }
        };
        let inverted_indexes = searcher
            .segment_readers()
            .iter()
            .map(|segment| segment.inverted_index(named_field.field))
            .collect::<Result<Vec<_>, _>>()?;

        match try_extract_terms(&named_field, &inverted_indexes, MAX_VALUES_PER_TAG_FIELD) {
            Ok(terms) => {
                append_to_tag_set(&named_field.name, &terms, &mut tags);
            }
            Err(tag_extraction_error) => {
                warn!(err=?tag_extraction_error,  "no field values will be registered in the split metadata");
            }
        }
    }

    ctx.record_progress();

    debug!(split_id = %split.split_id(), "build-hotcache");
    let mut hotcache_bytes = Vec::new();
    build_hotcache(split.split_scratch_directory.path(), &mut hotcache_bytes)?;
    ctx.record_progress();

    let serialized_split_fields = serialize_fields_metadata(&fields_metadata);

    let split_stats = match searcher.segment_readers().first() {
        Some(segment_reader) => SplitStats::compute(
            segment_reader,
            &fields_metadata,
            &split_files,
            serialized_split_fields.len() as u64,
            hotcache_bytes.len() as u64,
        )?,
        None => SplitStats::default(),
    };

    let packaged_split = PackagedSplit {
        serialized_split_fields,
        split_attrs: split.split_attrs,
        split_scratch_directory: split.split_scratch_directory,
        tags,
        split_files,
        hotcache_bytes,
        split_stats,
    };
    Ok(packaged_split)
}

/// Serializes the fields metadata from a split sorted by (name, type).
fn serialize_fields_metadata(fields_metadata: &[FieldMetadata]) -> Vec<u8> {
    let entries = fields_metadata
        .iter()
        .map(field_metadata_to_list_fields_entry)
        .sorted_unstable_by(|left, right| left.cmp_by_name_and_type(right))
        .collect::<Vec<_>>();

    ListFieldsMetadata { entries }.serialize()
}

fn field_metadata_to_list_fields_entry(field_metadata: &FieldMetadata) -> ListFieldsEntry {
    ListFieldsEntry {
        field_name: field_metadata.field_name.to_string(),
        field_type: tantivy_type_to_list_field_type(field_metadata.typ) as i32,
        searchable: field_metadata.is_indexed(),
        aggregatable: field_metadata.is_fast(),
        index_ids: Vec::new(),
        non_searchable_index_ids: Vec::new(),
        non_aggregatable_index_ids: Vec::new(),
        // Split counts are populated by the search leaf when it reads this metadata.
        num_splits: 0,
    }
}

fn tantivy_type_to_list_field_type(typ: Type) -> ListFieldsType {
    match typ {
        Type::Bool => ListFieldsType::Bool,
        Type::Bytes => ListFieldsType::Bytes,
        Type::Date => ListFieldsType::Date,
        Type::F64 => ListFieldsType::F64,
        Type::Facet => ListFieldsType::Facet,
        Type::I64 => ListFieldsType::I64,
        Type::IpAddr => ListFieldsType::IpAddr,
        Type::Json => ListFieldsType::Json,
        Type::Str => ListFieldsType::Str,
        Type::U64 => ListFieldsType::U64,
        // Packaged fields originate from Quickwit mappings, which cannot define custom types.
        Type::Custom => unimplemented!("custom fields are not supported in Quickwit"),
    }
}

/// Reads u64 from stored term data.
fn u64_from_term_data(data: &[u8]) -> anyhow::Result<u64> {
    let u64_bytes: [u8; 8] = data
        .try_into()
        .context("could not interpret term bytes as u64")?;
    Ok(u64::from_be_bytes(u64_bytes))
}

#[cfg(test)]
mod tests {
    use std::ops::RangeInclusive;

    use quickwit_actors::{ObservationType, Universe};
    use quickwit_common::io::IoControls;
    use quickwit_metastore::checkpoint::IndexCheckpointDelta;
    use quickwit_proto::search::{ListFieldsEntry, ListFieldsMetadata};
    use quickwit_proto::types::{DocMappingUid, IndexUid, NodeId};
    use tantivy::directory::MmapDirectory;
    use tantivy::schema::{FAST, NumericOptions, STRING, Schema, TEXT, Type};
    use tantivy::{DateTime, IndexBuilder, IndexSettings, doc};

    use super::*;
    use crate::controlled_directory::ControlledDirectory;
    use crate::models::{SplitAttrs, SplitBatchContext};

    #[test]
    fn serialize_field_metadata_test() {
        let fields_metadata = vec![
            FieldMetadata {
                field_name: "test".to_string(),
                typ: Type::Str,
                stored: true,
                fast_size: Some(10u64.into()),
                term_dictionary_size: Some(10u64.into()),
                postings_size: Some(10u64.into()),
                positions_size: Some(10u64.into()),
            },
            FieldMetadata {
                field_name: "test2".to_string(),
                typ: Type::Str,
                stored: false,
                fast_size: None,
                term_dictionary_size: Some(10u64.into()),
                postings_size: Some(10u64.into()),
                positions_size: Some(10u64.into()),
            },
            FieldMetadata {
                field_name: "test3".to_string(),
                typ: Type::U64,
                stored: false,
                fast_size: Some(10u64.into()),
                term_dictionary_size: Some(10u64.into()),
                postings_size: Some(10u64.into()),
                positions_size: Some(10u64.into()),
            },
        ];

        let out = serialize_fields_metadata(&fields_metadata);

        let deserialized: Vec<ListFieldsEntry> =
            ListFieldsMetadata::deserialize(&out[..]).unwrap().entries;

        assert_eq!(fields_metadata.len(), deserialized.len());
        assert_eq!(deserialized[0].field_name, "test");
        assert_eq!(deserialized[0].field_type, ListFieldsType::Str as i32);
        assert!(deserialized[0].searchable);
        assert!(deserialized[0].aggregatable);

        assert_eq!(deserialized[1].field_name, "test2");
        assert_eq!(deserialized[1].field_type, ListFieldsType::Str as i32);
        assert!(deserialized[1].searchable);
        assert!(!deserialized[1].aggregatable);

        assert_eq!(deserialized[2].field_name, "test3");
        assert_eq!(deserialized[2].field_type, ListFieldsType::U64 as i32);
        assert!(deserialized[2].searchable);
        assert!(deserialized[2].aggregatable);
    }

    fn make_indexed_split_for_test(
        segment_timestamps: &[DateTime],
    ) -> anyhow::Result<IndexedSplit> {
        let split_scratch_directory = TempDirectory::for_test();
        let mut schema_builder = Schema::builder();
        let text_field = schema_builder.add_text_field("text", TEXT);
        let timestamp_field = schema_builder.add_u64_field("timestamp", FAST);
        let tag_str = schema_builder.add_text_field("tag_str", STRING);
        let tag_many = schema_builder.add_text_field("tag_many", STRING);
        let tag_u64 =
            schema_builder.add_u64_field("tag_u64", NumericOptions::default().set_indexed());
        let tag_i64 =
            schema_builder.add_i64_field("tag_i64", NumericOptions::default().set_indexed());
        let tag_f64 =
            schema_builder.add_f64_field("tag_f64", NumericOptions::default().set_indexed());
        let tag_bool =
            schema_builder.add_bool_field("tag_bool", NumericOptions::default().set_indexed());
        let schema = schema_builder.build();
        let index_builder = IndexBuilder::new()
            .settings(IndexSettings::default())
            .schema(schema)
            .tokenizers(
                quickwit_query::create_default_quickwit_tokenizer_manager()
                    .tantivy_manager()
                    .clone(),
            )
            .fast_field_tokenizers(
                quickwit_query::get_quickwit_fastfield_normalizer_manager()
                    .tantivy_manager()
                    .clone(),
            );
        let index_directory = MmapDirectory::open(split_scratch_directory.path())?;
        let controlled_directory =
            ControlledDirectory::new(Box::new(index_directory), IoControls::default());
        let mut index_writer =
            index_builder.single_segment_index_writer(controlled_directory.clone(), 100_000_000)?;
        let mut timerange_opt: Option<RangeInclusive<DateTime>> = None;
        let mut num_docs = 0;
        for &timestamp in segment_timestamps {
            for num in 1..10 {
                let doc = doc!(
                    text_field => format!("timestamp is {timestamp:?}"),
                    timestamp_field => timestamp,
                    tag_str => "value",
                    tag_many => format!("many-{num}"),
                    tag_u64 => 42u64,
                    tag_i64 => -42i64,
                    tag_f64 => -42.02f64,
                    tag_bool => true,
                );
                index_writer.add_document(doc)?;
                num_docs += 1;
                timerange_opt = Some(
                    timerange_opt
                        .map(|timestamp_range| {
                            let start = timestamp.min(*timestamp_range.start());
                            let end = timestamp.max(*timestamp_range.end());
                            RangeInclusive::new(start, end)
                        })
                        .unwrap_or_else(|| RangeInclusive::new(timestamp, timestamp)),
                )
            }
        }
        let index = index_writer.finalize()?;

        let node_id = NodeId::from_str("test-node");
        let index_uid = IndexUid::new_with_random_ulid("test-index");
        let source_id = "test-source".to_string();

        // TODO: In the future we would like that kind of segment flush to emit a new split,
        // but this will require work on tantivy.
        let indexed_split = IndexedSplit {
            split_attrs: SplitAttrs {
                node_id,
                index_uid,
                source_id,
                doc_mapping_uid: DocMappingUid::default(),
                split_id: "test-split".into(),
                partition_id: 17u64,
                num_docs,
                uncompressed_docs_size_in_bytes: num_docs * 15,
                time_range: timerange_opt,
                replaced_split_ids: Vec::new(),
                delete_opstamp: 0,
                num_merge_ops: 0,
            },
            index,
            split_scratch_directory,
            controlled_directory,
        };
        Ok(indexed_split)
    }

    fn get_tag_field_names(field_names: &[&str]) -> BTreeSet<String> {
        field_names
            .iter()
            .map(|field_name| (*field_name).to_string())
            .collect()
    }

    #[tokio::test]
    async fn test_packager_simple() -> anyhow::Result<()> {
        quickwit_common::setup_logging_for_test();
        let universe = Universe::with_accelerated_time();
        let (mailbox, inbox) = universe.create_test_mailbox();
        let indexed_split = make_indexed_split_for_test(&[
            DateTime::from_timestamp_secs(1628203589),
            DateTime::from_timestamp_secs(1628203640),
        ])?;
        let tag_field_names = get_tag_field_names(&[
            "tag_str", "tag_many", "tag_u64", "tag_i64", "tag_f64", "tag_bool",
        ]);
        let packager = Packager::new("TestPackager", tag_field_names, mailbox);
        let (packager_mailbox, packager_handle) = universe.spawn_builder().spawn(packager);
        packager_mailbox
            .send_message(IndexedSplitBatch {
                splits: vec![indexed_split],
                context: SplitBatchContext {
                    checkpoint_delta_opt: IndexCheckpointDelta::for_test("source_id", 10..20)
                        .into(),
                    ..Default::default()
                },
            })
            .await?;
        assert_eq!(
            packager_handle.process_pending_and_observe().await.obs_type,
            ObservationType::Alive
        );
        let packaged_splits = inbox.drain_for_test();
        assert_eq!(packaged_splits.len(), 1);
        let packaged_split = packaged_splits[0]
            .downcast_ref::<PackagedSplitBatch>()
            .unwrap();
        let split = &packaged_split.splits[0];
        let emitted_tags: Vec<&str> = split.tags.iter().map(String::as_str).collect();
        assert_eq!(
            emitted_tags,
            vec![
                "tag_i64!",
                "tag_i64:-42",
                "tag_str!",
                "tag_str:value",
                "tag_u64!",
                "tag_u64:42",
            ],
            "only indexed raw-text, u64, and i64 fields within cardinality limit should emit tags"
        );
        assert_eq!(
            split.split_attrs.time_range,
            Some(
                DateTime::from_timestamp_secs(1628203589)
                    ..=DateTime::from_timestamp_secs(1628203640)
            )
        );
        universe.assert_quit().await;
        Ok(())
    }

    #[tokio::test]
    async fn test_packager_skips_missing_and_ineligible_tag_fields_on_split_schema()
    -> anyhow::Result<()> {
        quickwit_common::setup_logging_for_test();
        let split_scratch_directory = TempDirectory::for_test();
        let mut schema_builder = Schema::builder();
        let priority_field =
            schema_builder.add_u64_field("priority", NumericOptions::default().set_indexed());
        let region_field =
            schema_builder.add_u64_field("region_id", NumericOptions::default().set_indexed());
        let unindexed_field = schema_builder.add_u64_field("unindexed_id", FAST);
        let default_text_field = schema_builder.add_text_field("env", TEXT);
        let float_field =
            schema_builder.add_f64_field("score", NumericOptions::default().set_indexed());
        let bool_field =
            schema_builder.add_bool_field("active", NumericOptions::default().set_indexed());
        let schema = schema_builder.build();

        let index_builder = IndexBuilder::new()
            .settings(IndexSettings::default())
            .schema(schema)
            .tokenizers(
                quickwit_query::create_default_quickwit_tokenizer_manager()
                    .tantivy_manager()
                    .clone(),
            )
            .fast_field_tokenizers(
                quickwit_query::get_quickwit_fastfield_normalizer_manager()
                    .tantivy_manager()
                    .clone(),
            );
        let index_directory = MmapDirectory::open(split_scratch_directory.path())?;
        let controlled_directory =
            ControlledDirectory::new(Box::new(index_directory), IoControls::default());
        let mut index_writer =
            index_builder.single_segment_index_writer(controlled_directory.clone(), 100_000_000)?;
        index_writer.add_document(doc!(
            priority_field => 3u64,
            region_field => 41u64,
            unindexed_field => 99u64,
            default_text_field => "US-EAST-1",
            float_field => 0.1f64,
            bool_field => true,
        ))?;
        let index = index_writer.finalize()?;

        let indexed_split = IndexedSplit {
            split_attrs: SplitAttrs {
                node_id: NodeId::from_str("test-node"),
                index_uid: IndexUid::new_with_random_ulid("test-index"),
                source_id: "test-source".to_string(),
                doc_mapping_uid: DocMappingUid::default(),
                split_id: "test-split".into(),
                partition_id: 0u64,
                num_docs: 1,
                uncompressed_docs_size_in_bytes: 32,
                time_range: None,
                replaced_split_ids: Vec::new(),
                delete_opstamp: 0,
                num_merge_ops: 0,
            },
            index,
            split_scratch_directory,
            controlled_directory,
        };

        let universe = Universe::with_accelerated_time();
        let (uploader_mailbox, uploader_inbox) = universe.create_test_mailbox();
        let tag_field_names = get_tag_field_names(&[
            "region_id",
            "missing_tag",
            "unindexed_id",
            "env",
            "score",
            "active",
        ]);
        let packager = Packager::new("TestPackager", tag_field_names, uploader_mailbox);
        let (packager_mailbox, packager_handle) = universe.spawn_builder().spawn(packager);
        packager_mailbox
            .send_message(IndexedSplitBatch {
                splits: vec![indexed_split],
                context: SplitBatchContext::default(),
            })
            .await?;
        assert_eq!(
            packager_handle.process_pending_and_observe().await.obs_type,
            ObservationType::Alive
        );

        let packaged_batches = uploader_inbox.drain_for_test();
        assert_eq!(
            packaged_batches.len(),
            1,
            "packager should emit one packaged split batch"
        );
        let packaged_batch = packaged_batches[0]
            .downcast_ref::<PackagedSplitBatch>()
            .unwrap();
        let emitted_tags: Vec<&str> = packaged_batch.splits[0]
            .tags
            .iter()
            .map(String::as_str)
            .collect();
        assert_eq!(
            emitted_tags,
            vec!["region_id!", "region_id:41"],
            "only tag-eligible fields present in the split schema should emit tags or `!` markers"
        );

        universe.assert_quit().await;
        Ok(())
    }

    #[test]
    fn test_u64_from_term_data() {
        let valid_bytes = 42u64.to_be_bytes();
        assert_eq!(
            u64_from_term_data(&valid_bytes).unwrap(),
            42u64,
            "8-byte big-endian slice should decode to its u64 value"
        );
        assert!(
            u64_from_term_data(&[]).is_err(),
            "empty slice should return an error instead of panicking"
        );
        assert!(
            u64_from_term_data(b"short").is_err(),
            "slice shorter than 8 bytes should return an error instead of panicking"
        );
        assert!(
            u64_from_term_data(&[0u8; 9]).is_err(),
            "slice longer than 8 bytes should return an error instead of truncating"
        );
    }
}
