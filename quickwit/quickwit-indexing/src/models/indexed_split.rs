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

use std::fmt;
use std::path::Path;

use quickwit_common::io::IoControls;
use quickwit_common::metrics::index_label;
use quickwit_common::temp_dir::TempDirectory;
use quickwit_metastore::checkpoint::IndexCheckpointDelta;
use quickwit_metrics::{GaugeGuard, label_values};
use quickwit_proto::indexing::IndexingPipelineId;
use quickwit_proto::types::{DocMappingUid, IndexUid, SplitId};
use tantivy::IndexBuilder;
use tantivy::directory::{Advice, RamDirectory};
use tracing::{Span, error, instrument};

use crate::controlled_directory::ControlledDirectory;
use crate::docs_clustering::DocIdClusterer;
use crate::merge_policy::MergeTask;
use crate::metrics::INDEX_SOURCE;
use crate::models::{PublishLock, SplitAttrs};
use crate::no_fsync_mmap_directory::open_split_scratch_directory;

pub struct IndexedSplitBuilder {
    pub split_attrs: SplitAttrs,
    pub index_writer: tantivy::SingleSegmentIndexWriter,
    pub split_scratch_directory: TempDirectory,
    pub controlled_directory: ControlledDirectory,
    pub doc_id_clusterer_opt: Option<DocIdClusterer>,
    ram_directory_opt: Option<RamDirectory>,
}

pub struct IndexedSplit {
    pub split_attrs: SplitAttrs,
    pub index: tantivy::Index,
    pub split_scratch_directory: TempDirectory,
    pub controlled_directory: ControlledDirectory,
}

impl IndexedSplit {
    pub fn split_id(&self) -> &SplitId {
        &self.split_attrs.split_id
    }
}

impl fmt::Debug for IndexedSplit {
    fn fmt(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter
            .debug_struct("IndexedSplit")
            .field("split_id", &self.split_attrs.split_id)
            .field("dir", &self.split_scratch_directory.path())
            .field("num_docs", &self.split_attrs.num_docs)
            .finish()
    }
}

impl fmt::Debug for IndexedSplitBuilder {
    fn fmt(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter
            .debug_struct("IndexedSplitBuilder")
            .field("split_id", &self.split_attrs.split_id)
            .field("dir", &self.split_scratch_directory.path())
            .field("num_docs", &self.split_attrs.num_docs)
            .field("doc_id_clusterer_opt", &self.doc_id_clusterer_opt.is_some())
            .finish()
    }
}

impl IndexedSplitBuilder {
    #[allow(clippy::too_many_arguments)]
    pub fn new_in_dir(
        pipeline_id: IndexingPipelineId,
        partition_id: u64,
        last_delete_opstamp: u64,
        doc_mapping_uid: DocMappingUid,
        scratch_directory: TempDirectory,
        index_builder: IndexBuilder,
        io_controls: IoControls,
        doc_id_clusterer_opt: Option<DocIdClusterer>,
    ) -> anyhow::Result<Self> {
        // We avoid intermediary merge, and instead merge all segments in the packager.
        // The benefit is that we don't have to wait for potentially existing merges,
        // and avoid possible race conditions.
        let split_id = SplitId::new();
        let split_scratch_directory_prefix = format!("split-{split_id}-");
        let split_scratch_directory =
            scratch_directory.named_temp_child(&split_scratch_directory_prefix)?;
        let use_ram_directory =
            quickwit_common::get_bool_from_env_cached!("QW_ENABLE_IN_MEMORY_INDEXING", false);
        let ram_directory_opt = use_ram_directory.then(RamDirectory::default);
        let split_scratch_mmap_directory =
            open_split_scratch_directory(split_scratch_directory.path(), Advice::Normal)?;
        let controlled_directory =
            ControlledDirectory::new(split_scratch_mmap_directory, io_controls);
        let indexing_directory: Box<dyn tantivy::Directory> =
            if let Some(ram_directory) = &ram_directory_opt {
                Box::new(ram_directory.clone())
            } else {
                Box::new(controlled_directory.clone())
            };

        let index_writer =
            index_builder.single_segment_index_writer(indexing_directory, 15_000_000)?;
        Ok(Self {
            split_attrs: SplitAttrs {
                node_id: pipeline_id.node_id,
                index_uid: pipeline_id.index_uid,
                source_id: pipeline_id.source_id,
                doc_mapping_uid,
                partition_id,
                split_id,
                num_docs: 0,
                replaced_split_ids: Vec::new(),
                uncompressed_docs_size_in_bytes: 0,
                time_range: None,
                delete_opstamp: last_delete_opstamp,
                num_merge_ops: 0,
            },
            index_writer,
            doc_id_clusterer_opt,
            split_scratch_directory,
            controlled_directory,
            ram_directory_opt,
        })
    }

    #[instrument(name="serialize_split",
        skip_all,
        fields(
            node_id=%self.split_attrs.node_id,
            index_uid=%self.split_attrs.index_uid,
            source_id=%self.split_attrs.source_id,
            split_id=%self.split_attrs.split_id,
            partition_id=%self.split_attrs.partition_id,
            num_docs=%self.split_attrs.num_docs,
            uncompressed_docs_size_in_bytes=%self.split_attrs.uncompressed_docs_size_in_bytes,
            delete_opstamp=%self.split_attrs.delete_opstamp,
            num_merge_ops=%self.split_attrs.num_merge_ops,
        )
    )]
    pub fn finalize(self) -> anyhow::Result<IndexedSplit> {
        let split_attrs = self.split_attrs;
        let index = if let Some(doc_id_clusterer) = self.doc_id_clusterer_opt {
            // Update metrics for document clustering.
            let index_label = index_label(&split_attrs.index_uid.index_id);
            let labels = label_values!(
                INDEX_SOURCE => index_label.to_string(),
                split_attrs.source_id.to_string()
            );
            doc_id_clusterer.observe_cluster_group_sizes(labels);

            // Finalize the index with the doc id mapping.
            let doc_id_mapping = doc_id_clusterer
                .into_doc_id_mapping()
                .inspect_err(|error| {
                    error!(?error, "failed to create doc id mapping");
                })?;
            self.index_writer
                .finalize_with_doc_id_mapping(&doc_id_mapping)?
        } else {
            self.index_writer.finalize()?
        };
        let index = if let Some(ram_directory) = self.ram_directory_opt {
            ram_directory.persist(&self.controlled_directory)?;
            // Persist copies files but leaves RAM intact. Return a disk-backed index so packaging
            // does not retain the RAM files. The builder's RAM handle drops at this block's end;
            // the original RAM-backed `index` (shadowed by this binding) drops when
            // finalize returns.
            tantivy::Index::open(self.controlled_directory.clone())?
        } else {
            index
        };
        Ok(IndexedSplit {
            split_attrs,
            index,
            split_scratch_directory: self.split_scratch_directory,
            controlled_directory: self.controlled_directory,
        })
    }

    pub fn path(&self) -> &Path {
        self.split_scratch_directory.path()
    }

    pub fn mem_usage(&self) -> usize {
        self.index_writer.mem_usage()
            + self
                .ram_directory_opt
                .as_ref()
                .map(RamDirectory::total_mem_usage)
                .unwrap_or(0)
    }

    pub fn split_id(&self) -> &SplitId {
        &self.split_attrs.split_id
    }
}

#[derive(Debug)]
pub struct IndexedSplitBatch {
    pub splits: Vec<IndexedSplit>,
    pub checkpoint_delta_opt: Option<IndexCheckpointDelta>,
    /// Earliest router arrival timestamp of the indexed docs, in milliseconds since the Unix
    /// epoch.
    pub min_arrival_timestamp_millis_opt: Option<i64>,
    pub publish_lock: PublishLock,
    /// A [`MergeTask`] tracked by either the `MergePlanner` or the `DeleteTaskPlanner`
    /// in the `MergePipeline` or `DeleteTaskPipeline`.
    /// See planners docs to understand the usage.
    /// If `None`, the split batch was built in the `IndexingPipeline`.
    pub merge_task_opt: Option<MergeTask>,
    pub batch_parent_span: Span,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CommitTrigger {
    Drained,
    ForceCommit,
    MemoryLimit,
    NoMoreDocs,
    NumDocsLimit,
    Timeout,
}

#[derive(Debug)]
pub struct IndexedSplitBatchBuilder {
    pub splits: Vec<IndexedSplitBuilder>,
    pub checkpoint_delta_opt: Option<IndexCheckpointDelta>,
    pub min_arrival_timestamp_millis_opt: Option<i64>,
    pub publish_lock: PublishLock,
    pub commit_trigger: CommitTrigger,
    pub batch_parent_span: Span,
    pub memory_usage: GaugeGuard,
    pub _split_builders_guard: GaugeGuard,
}

/// Sends notifications to the Publisher that the last batch of splits was empty.
#[derive(Debug)]
pub struct EmptySplit {
    pub index_uid: IndexUid,
    pub checkpoint_delta: IndexCheckpointDelta,
    pub publish_lock: PublishLock,
    pub batch_parent_span: Span,
}

#[cfg(test)]
mod tests {
    use quickwit_proto::types::NodeId;
    use tantivy::schema::{STORED, Schema};
    use tantivy::{Directory, DocAddress, TantivyDocument, doc};

    use super::*;

    #[test]
    fn test_finalize_ram_split_uses_disk() -> anyhow::Result<()> {
        let mut schema = Schema::builder();
        let id = schema.add_u64_field("id", STORED);
        let ram_directory = RamDirectory::default();
        let mut index_writer = IndexBuilder::new()
            .schema(schema.build())
            .single_segment_index_writer(ram_directory.clone(), 15_000_000)?;
        index_writer.add_document(doc!(id => 42u64))?;
        let split_scratch_directory = TempDirectory::for_test();
        let controlled_directory = ControlledDirectory::new(
            open_split_scratch_directory(split_scratch_directory.path(), Advice::Normal)?,
            IoControls::default(),
        );
        // Select RAM directly: the production environment flag is cached process-wide.
        let builder = IndexedSplitBuilder {
            split_attrs: SplitAttrs {
                node_id: NodeId::from_str("test-node"),
                index_uid: IndexUid::new_with_random_ulid("test-index"),
                source_id: "test-source".to_string(),
                doc_mapping_uid: DocMappingUid::default(),
                split_id: SplitId::new(),
                partition_id: 0,
                num_docs: 1,
                uncompressed_docs_size_in_bytes: 0,
                time_range: None,
                replaced_split_ids: Vec::new(),
                delete_opstamp: 0,
                num_merge_ops: 0,
            },
            index_writer,
            split_scratch_directory,
            controlled_directory,
            doc_id_clusterer_opt: None,
            ram_directory_opt: Some(ram_directory.clone()),
        };
        let split = builder.finalize()?;
        // A file added only after persistence must not be visible through the returned index.
        let marker = Path::new("ram-only");
        ram_directory.atomic_write(marker, b"not persisted")?;
        assert!(!split.index.directory().exists(marker)?);
        drop(ram_directory);

        let reader = split.index.reader()?;
        let searcher = reader.searcher();
        assert_eq!(searcher.num_docs(), 1);
        let id = split.index.schema().get_field("id")?;
        let document: TantivyDocument = searcher.doc(DocAddress::new(0, 0))?;
        assert_eq!(document, doc!(id => 42u64));
        Ok(())
    }
}
