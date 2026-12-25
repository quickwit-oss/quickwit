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
use std::ops::{Bound, RangeInclusive};
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use anyhow::{Context, anyhow};
use async_trait::async_trait;
use fail::fail_point;
use itertools::Itertools;
use quickwit_actors::{Actor, ActorContext, ActorExitStatus, Handler, Mailbox, QueueCapacity};
use quickwit_common::io::IoControls;
use quickwit_common::runtimes::RuntimeType;
use quickwit_common::temp_dir::TempDirectory;
use quickwit_directories::UnionDirectory;
use quickwit_doc_mapper::DocMapper;
use quickwit_metastore::SplitMetadata;
use quickwit_proto::indexing::MergePipelineId;
use quickwit_proto::metastore::{
    DeleteTask, ListDeleteTasksRequest, MarkSplitsForDeletionRequest, MetastoreService,
    MetastoreServiceClient,
};
use quickwit_proto::types::{NodeId, SplitId};
use quickwit_query::query_ast::{BoolQuery, QueryAst, RangeQuery};
use quickwit_query::{JsonLiteral, get_quickwit_fastfield_normalizer_manager};
use tantivy::directory::{Advice, DirectoryClone, RamDirectory};
use tantivy::index::SegmentId;
use tantivy::tokenizer::TokenizerManager;
use tantivy::{DateTime, Directory, Index, IndexMeta, IndexWriter, SegmentReader};
use time::format_description::well_known::Rfc3339;
use tokio::runtime::Handle;
use tokio::sync::Semaphore;
use tracing::{debug, error, info, instrument, warn};

use crate::actors::Packager;
use crate::controlled_directory::ControlledDirectory;
use crate::merge_policy::{MergeOperationType, MergeSource};
use crate::models::{
    IndexedSplit, IndexedSplitBatch, MergeScratch, PublishLock, SplitAttrs, SplitBatchContext,
};
use crate::no_fsync_mmap_directory::open_split_scratch_directory;

#[derive(Clone)]
pub struct MergeExecutor {
    pipeline_id: MergePipelineId,
    metastore: MetastoreServiceClient,
    doc_mapper: Arc<DocMapper>,
    io_controls: IoControls,
    merge_packager_mailbox: Mailbox<Packager>,
    /// Bounds concurrent Tantivy merges across pipelines on this node.
    /// `None` in the legacy indexing-side merge pipeline.
    merge_execution_semaphore: Option<Arc<Semaphore>>,
}

#[async_trait]
impl Actor for MergeExecutor {
    type ObservableState = ();

    fn runtime_handle(&self) -> Handle {
        RuntimeType::Blocking.get_runtime_handle()
    }

    fn observable_state(&self) -> Self::ObservableState {}

    fn queue_capacity(&self) -> QueueCapacity {
        QueueCapacity::Bounded(1)
    }

    fn name(&self) -> String {
        "MergeExecutor".to_string()
    }
}

#[async_trait]
impl Handler<MergeScratch> for MergeExecutor {
    type Reply = ();

    #[instrument(level = "info", name = "merge_executor", parent = merge_scratch.merge_source.as_operation().merge_parent_span.id(), skip_all)]
    async fn handle(
        &mut self,
        merge_scratch: MergeScratch,
        ctx: &ActorContext<Self>,
    ) -> Result<(), ActorExitStatus> {
        let start = Instant::now();
        let MergeScratch {
            merge_source,
            tantivy_dirs,
            merge_scratch_directory,
            ..
        } = merge_scratch;
        let merge_operation = merge_source.as_operation();
        // On nodes running the split compaction architecture, merge pipelines are ephemeral, and we
        // need to make sure there aren't too many CPU-bound operations occurring concurrently.
        let _cpu_permit = match &self.merge_execution_semaphore {
            Some(semaphore) => Some(
                ctx.protect_future(semaphore.clone().acquire_owned())
                    .await
                    .expect("merge execution semaphore should never be closed"),
            ),
            None => None,
        };
        let indexed_split_opt: Option<IndexedSplit> = match merge_operation.operation_type {
            MergeOperationType::Merge => {
                let merge_res = self
                    .process_merge(
                        merge_operation.merge_split_id.clone(),
                        merge_operation.splits.clone(),
                        tantivy_dirs,
                        merge_scratch_directory,
                        ctx,
                    )
                    .await;
                match merge_res {
                    Ok(indexed_split) => Some(indexed_split),
                    Err(err) => {
                        // A failure in a merge is a bit special.
                        //
                        // Instead of failing the pipeline, we just log it.
                        // The idea is to limit the risk associated with a potential split of death.
                        //
                        // Such a split is now not tracked by the merge planner and won't undergo a
                        // merge until the merge pipeline is restarted.
                        //
                        // With a merge policy that marks splits as mature after a day or so, this
                        // limits the noise associated to those failed
                        // merges.
                        error!(task=?merge_operation, err=?err, "failed to merge splits");
                        return Ok(());
                    }
                }
            }
            MergeOperationType::DeleteAndMerge => {
                assert_eq!(
                    merge_operation.splits.len(),
                    1,
                    "Delete tasks can be applied only on one split."
                );
                assert_eq!(tantivy_dirs.len(), 1);
                let split_with_docs_to_delete = merge_operation.splits[0].clone();
                self.process_delete_and_merge(
                    merge_operation.merge_split_id.clone(),
                    split_with_docs_to_delete,
                    tantivy_dirs,
                    merge_scratch_directory,
                    ctx,
                )
                .await?
            }
        };
        if let Some(indexed_split) = indexed_split_opt {
            info!(
                merged_num_docs = %indexed_split.split_attrs.num_docs,
                elapsed_secs = %start.elapsed().as_secs_f32(),
                operation_type = %merge_operation.operation_type,
                "merge-operation-success"
            );
            let batch_parent_span = merge_operation.merge_parent_span.clone();
            let merge_task_opt = match merge_source {
                MergeSource::Task(task) => Some(task),
                MergeSource::Operation(_) => None,
            };
            ctx.send_message(
                &self.merge_packager_mailbox,
                IndexedSplitBatch {
                    splits: vec![indexed_split],
                    context: SplitBatchContext {
                        checkpoint_delta_opt: None,
                        min_arrival_timestamp_millis_opt: None,
                        publish_lock: PublishLock::default(),
                        merge_task_opt,
                        batch_parent_span,
                    },
                },
            )
            .await?;
        } else {
            info!("no-splits-merged");
        }
        Ok(())
    }
}

fn combine_index_meta(mut index_metas: Vec<IndexMeta>) -> anyhow::Result<IndexMeta> {
    let mut union_index_meta = index_metas.pop().with_context(|| "only one IndexMeta")?;
    for index_meta in index_metas {
        union_index_meta.segments.extend(index_meta.segments);
    }
    Ok(union_index_meta)
}

fn open_split_directories(
    // Directories containing the splits to merge
    tantivy_dirs: &[Box<dyn Directory>],
    tokenizer_manager: &TokenizerManager,
) -> anyhow::Result<(IndexMeta, Vec<Box<dyn Directory>>)> {
    let mut directories: Vec<Box<dyn Directory>> = Vec::new();
    let mut index_metas = Vec::new();
    for tantivy_dir in tantivy_dirs {
        directories.push(tantivy_dir.clone());

        let index_meta = open_index(tantivy_dir.clone(), tokenizer_manager)?.load_metas()?;
        index_metas.push(index_meta);
    }
    let union_index_meta = combine_index_meta(index_metas)?;
    Ok((union_index_meta, directories))
}

/// Creates a directory with a single `meta.json` file describe in `index_meta`
fn create_shadowing_meta_json_directory(index_meta: IndexMeta) -> anyhow::Result<RamDirectory> {
    let union_index_meta_json = serde_json::to_string_pretty(&index_meta)?;
    let ram_directory = RamDirectory::default();
    ram_directory.atomic_write(Path::new("meta.json"), union_index_meta_json.as_bytes())?;
    Ok(ram_directory)
}

fn merge_time_range(splits: &[SplitMetadata]) -> Option<RangeInclusive<DateTime>> {
    splits
        .iter()
        .flat_map(|split| split.time_range.clone())
        .flat_map(|time_range| vec![*time_range.start(), *time_range.end()].into_iter())
        .minmax()
        .into_option()
        .map(|(min_timestamp, max_timestamp)| {
            // Clamping rounded bounds still covers every representable document timestamp.
            DateTime::from_timestamp_nanos(min_timestamp.saturating_mul(1_000_000_000))
                ..=DateTime::from_timestamp_nanos(max_timestamp.saturating_mul(1_000_000_000))
        })
}

fn sum_doc_sizes_in_bytes(splits: &[SplitMetadata]) -> u64 {
    splits
        .iter()
        .map(|split| split.uncompressed_docs_size_in_bytes)
        .sum::<u64>()
}

fn sum_num_docs(splits: &[SplitMetadata]) -> u64 {
    splits.iter().map(|split| split.num_docs as u64).sum()
}

/// Following Boost's hash_combine.
fn combine_two_hashes(lhs: u64, rhs: u64) -> u64 {
    let update_to_xor = rhs
        .wrapping_add(0x9e3779b9)
        .wrapping_add(lhs << 6)
        .wrapping_add(lhs >> 2);
    lhs ^ update_to_xor
}

fn combine_partition_ids_aux(partition_ids: impl IntoIterator<Item = u64>) -> u64 {
    let sorted_unique_partition_ids: BTreeSet<u64> = partition_ids.into_iter().collect();
    let mut sorted_unique_partition_ids_it = sorted_unique_partition_ids.into_iter();
    if let Some(partition_id) = sorted_unique_partition_ids_it.next() {
        sorted_unique_partition_ids_it.fold(partition_id, |acc, partition_id| {
            combine_two_hashes(acc, partition_id)
        })
    } else {
        // This is not forbidden but this should never happen.
        0u64
    }
}

pub fn combine_partition_ids(splits: &[SplitMetadata]) -> u64 {
    combine_partition_ids_aux(splits.iter().map(|split| split.partition_id))
}

pub fn merge_split_attrs(
    pipeline_id: MergePipelineId,
    merge_split_id: SplitId,
    splits: &[SplitMetadata],
) -> anyhow::Result<SplitAttrs> {
    let partition_id = combine_partition_ids_aux(splits.iter().map(|split| split.partition_id));
    let time_range: Option<RangeInclusive<DateTime>> = merge_time_range(splits);
    let uncompressed_docs_size_in_bytes = sum_doc_sizes_in_bytes(splits);
    let num_docs = sum_num_docs(splits);
    let replaced_split_ids: Vec<SplitId> = splits
        .iter()
        .map(|split| split.split_id().clone())
        .collect();
    let delete_opstamp = splits
        .iter()
        .map(|split| split.delete_opstamp)
        .min()
        .unwrap_or(0);
    let doc_mapping_uid = splits
        .first()
        .ok_or_else(|| anyhow::anyhow!("attempted to merge zero splits"))?
        .doc_mapping_uid;
    if splits
        .iter()
        .any(|split| split.doc_mapping_uid != doc_mapping_uid)
    {
        anyhow::bail!("attempted to merge splits with different doc mapping uid");
    }
    Ok(SplitAttrs {
        node_id: pipeline_id.node_id.clone(),
        index_uid: pipeline_id.index_uid.clone(),
        source_id: pipeline_id.source_id.clone(),
        doc_mapping_uid,
        split_id: merge_split_id,
        partition_id,
        replaced_split_ids,
        time_range,
        num_docs,
        uncompressed_docs_size_in_bytes,
        delete_opstamp,
        num_merge_ops: max_merge_ops(splits) + 1,
    })
}

fn max_merge_ops(splits: &[SplitMetadata]) -> usize {
    splits
        .iter()
        .map(|split| split.num_merge_ops)
        .max()
        .unwrap_or(0)
}

impl MergeExecutor {
    pub fn new(
        pipeline_id: MergePipelineId,
        metastore: MetastoreServiceClient,
        doc_mapper: Arc<DocMapper>,
        io_controls: IoControls,
        merge_packager_mailbox: Mailbox<Packager>,
        merge_execution_semaphore: Option<Arc<Semaphore>>,
    ) -> Self {
        MergeExecutor {
            pipeline_id,
            metastore,
            doc_mapper,
            io_controls,
            merge_packager_mailbox,
            merge_execution_semaphore,
        }
    }

    async fn process_merge(
        &mut self,
        merge_split_id: SplitId,
        splits: Vec<SplitMetadata>,
        tantivy_dirs: Vec<Box<dyn Directory>>,
        merge_scratch_directory: TempDirectory,
        ctx: &ActorContext<Self>,
    ) -> anyhow::Result<IndexedSplit> {
        let (union_index_meta, split_directories) = open_split_directories(
            &tantivy_dirs,
            self.doc_mapper.tokenizer_manager().tantivy_manager(),
        )?;
        // TODO it would be nice if tantivy could let us run the merge in the current thread.
        fail_point!("before-merge-split");
        let controlled_directory = self
            .merge_split_directories(
                union_index_meta,
                split_directories,
                Vec::new(),
                None,
                merge_scratch_directory.path(),
                ctx,
            )
            .await?;
        fail_point!("after-merge-split");

        // This will have the side effect of deleting the directory containing the downloaded
        // splits.
        let merged_index = open_index(
            controlled_directory.clone(),
            self.doc_mapper.tokenizer_manager().tantivy_manager(),
        )?;
        ctx.record_progress();

        let split_attrs = merge_split_attrs(self.pipeline_id.clone(), merge_split_id, &splits)?;
        Ok(IndexedSplit {
            split_attrs,
            index: merged_index,
            split_scratch_directory: merge_scratch_directory,
            controlled_directory,
        })
    }

    async fn process_delete_and_merge(
        &mut self,
        merge_split_id: SplitId,
        split: SplitMetadata,
        tantivy_dirs: Vec<Box<dyn Directory>>,
        merge_scratch_directory: TempDirectory,
        ctx: &ActorContext<Self>,
    ) -> anyhow::Result<Option<IndexedSplit>> {
        let list_delete_tasks_request =
            ListDeleteTasksRequest::new(split.index_uid.clone(), split.delete_opstamp);
        let delete_tasks = ctx
            .protect_future(self.metastore.list_delete_tasks(list_delete_tasks_request))
            .await?
            .delete_tasks;
        if delete_tasks.is_empty() {
            warn!(
                "No delete task found for split `{}` with `delete_optamp` = `{}`.",
                split.split_id(),
                split.delete_opstamp
            );
            return Ok(None);
        }

        let last_delete_opstamp = delete_tasks
            .iter()
            .map(|delete_task| delete_task.opstamp)
            .max()
            .expect("There is at least one delete task.");
        info!(
            delete_opstamp_start = split.delete_opstamp,
            num_delete_tasks = delete_tasks.len()
        );

        let (union_index_meta, split_directories) = open_split_directories(
            &tantivy_dirs,
            self.doc_mapper.tokenizer_manager().tantivy_manager(),
        )?;
        let controlled_directory = self
            .merge_split_directories(
                union_index_meta,
                split_directories,
                delete_tasks,
                Some(self.doc_mapper.clone()),
                merge_scratch_directory.path(),
                ctx,
            )
            .await?;

        // This will have the side effect of deleting the directory containing the downloaded split.
        let mut merged_index = Index::open(controlled_directory.clone())?;
        ctx.record_progress();
        merged_index.set_tokenizers(
            self.doc_mapper
                .tokenizer_manager()
                .tantivy_manager()
                .clone(),
        );
        merged_index.set_fast_field_tokenizers(
            get_quickwit_fastfield_normalizer_manager()
                .tantivy_manager()
                .clone(),
        );

        ctx.record_progress();

        // Compute merged split attributes.
        let merged_segment =
            if let Some(segment) = merged_index.searchable_segments()?.into_iter().next() {
                segment
            } else {
                info!(
                    "All documents from split `{}` were deleted.",
                    split.split_id()
                );
                let mark_splits_for_deletion_request = MarkSplitsForDeletionRequest::new(
                    split.index_uid.clone(),
                    [split.split_id.clone()],
                );
                self.metastore
                    .mark_splits_for_deletion(mark_splits_for_deletion_request)
                    .await?;
                return Ok(None);
            };

        let merged_segment_reader = SegmentReader::open(&merged_segment)?;
        let num_docs = merged_segment_reader.num_docs() as u64;
        let uncompressed_docs_size_in_bytes = (num_docs as f32
            * split.uncompressed_docs_size_in_bytes as f32
            / split.num_docs as f32) as u64;
        let time_range = if let Some(timestamp_field_name) = self.doc_mapper.timestamp_field_name()
        {
            let reader = merged_segment_reader
                .fast_fields()
                .date(timestamp_field_name)?;
            Some(reader.min_value()..=reader.max_value())
        } else {
            None
        };
        let indexed_split = IndexedSplit {
            split_attrs: SplitAttrs {
                node_id: NodeId::from_str(&split.node_id),
                index_uid: split.index_uid,
                source_id: split.source_id,
                doc_mapping_uid: split.doc_mapping_uid,
                split_id: merge_split_id,
                partition_id: split.partition_id,
                replaced_split_ids: vec![split.split_id.clone()],
                time_range,
                num_docs,
                uncompressed_docs_size_in_bytes,
                delete_opstamp: last_delete_opstamp,
                num_merge_ops: split.num_merge_ops,
            },
            index: merged_index,
            split_scratch_directory: merge_scratch_directory,
            controlled_directory,
        };
        Ok(Some(indexed_split))
    }

    async fn merge_split_directories(
        &self,
        union_index_meta: IndexMeta,
        split_directories: Vec<Box<dyn Directory>>,
        delete_tasks: Vec<DeleteTask>,
        doc_mapper_opt: Option<Arc<DocMapper>>,
        output_path: &Path,
        ctx: &ActorContext<MergeExecutor>,
    ) -> anyhow::Result<ControlledDirectory> {
        let shadowing_meta_json_directory = create_shadowing_meta_json_directory(union_index_meta)?;

        // This directory is here to receive the merged split, as well as the final meta.json file.
        let output_directory = ControlledDirectory::new(
            open_split_scratch_directory(output_path, Advice::Sequential)?,
            self.io_controls
                .clone()
                .set_kill_switch(ctx.kill_switch().clone())
                .set_progress(ctx.progress().clone()),
        );
        let mut directory_stack: Vec<Box<dyn Directory>> = vec![
            output_directory.box_clone(),
            Box::new(shadowing_meta_json_directory),
        ];
        directory_stack.extend(split_directories);
        let union_directory = UnionDirectory::union_of(directory_stack);
        let union_index = open_index(
            union_directory,
            self.doc_mapper.tokenizer_manager().tantivy_manager(),
        )?;

        ctx.record_progress();
        let _protect_guard = ctx.protect_zone();

        let mut index_writer: IndexWriter = union_index.writer_with_num_threads(1, 15_000_000)?;
        let num_delete_tasks = delete_tasks.len();
        if num_delete_tasks > 0 {
            let doc_mapper = doc_mapper_opt
                .ok_or_else(|| anyhow!("doc mapper must be present if there are delete tasks"))?;
            for delete_task in delete_tasks {
                let delete_query = delete_task
                    .delete_query
                    .expect("A delete task must have a delete query.");
                let query_ast: QueryAst = serde_json::from_str(&delete_query.query_ast)
                    .context("invalid query_ast json")?;
                // We ignore the docmapper default fields when we consider delete query.
                // We reparse the query here defensively, but actually, it should already have been
                // done in the delete task rest handler.
                let parsed_query_ast = query_ast.parse_user_query(&[]).context("invalid query")?;
                debug!(
                    "Delete all documents matched by query `{:?}`",
                    parsed_query_ast
                );
                let time_bounded_query_ast = restrict_to_time_range(
                    parsed_query_ast,
                    doc_mapper.timestamp_field_name(),
                    delete_query.start_timestamp,
                    delete_query.end_timestamp,
                )?;
                let (query, _) =
                    doc_mapper.query(union_index.schema(), time_bounded_query_ast, false)?;
                index_writer.delete_query(query)?;
            }
            debug!("commit-delete-operations");
            index_writer.commit()?;
        }

        let segment_ids: Vec<SegmentId> = union_index
            .searchable_segment_metas()?
            .into_iter()
            .map(|segment_meta| segment_meta.id())
            .collect();

        // A merge is useless if there is no delete and only one segment.
        if num_delete_tasks == 0 && segment_ids.len() <= 1 {
            return Ok(output_directory);
        }

        // If after deletion there is no longer any document, don't try to merge.
        if num_delete_tasks != 0 && segment_ids.is_empty() {
            return Ok(output_directory);
        }

        debug!(segment_ids=?segment_ids,"merging-segments");
        // TODO it would be nice if tantivy could let us run the merge in the current thread.
        index_writer.merge(&segment_ids).await?;

        Ok(output_directory)
    }
}

/// Restricts `query_ast` to the documents with a timestamp in `[start_timestamp, end_timestamp)`.
///
/// Timestamps are in seconds. Like for a leaf search, they are ignored if the index has no
/// timestamp field.
fn restrict_to_time_range(
    query_ast: QueryAst,
    timestamp_field_opt: Option<&str>,
    start_timestamp_opt: Option<i64>,
    end_timestamp_opt: Option<i64>,
) -> anyhow::Result<QueryAst> {
    let Some(timestamp_field) = timestamp_field_opt else {
        return Ok(query_ast);
    };
    // No document can have a timestamp past the last second of `DateTime`: a later end does not
    // exclude anything, and a later start matches nothing.
    const MAX_TIMESTAMP_SECS: i64 = i64::MAX / 1_000_000_000;
    let end_timestamp_opt =
        end_timestamp_opt.filter(|end_timestamp| *end_timestamp <= MAX_TIMESTAMP_SECS);
    if start_timestamp_opt.is_none() && end_timestamp_opt.is_none() {
        return Ok(query_ast);
    }
    let lower_bound = match start_timestamp_opt {
        Some(start_timestamp) if start_timestamp > MAX_TIMESTAMP_SECS => {
            return Ok(QueryAst::MatchNone);
        }
        Some(start_timestamp) => Bound::Included(timestamp_to_json_literal(start_timestamp)?),
        None => Bound::Unbounded,
    };
    let upper_bound = match end_timestamp_opt {
        Some(end_timestamp) => Bound::Excluded(timestamp_to_json_literal(end_timestamp)?),
        None => Bound::Unbounded,
    };
    let time_range_query = RangeQuery {
        field: timestamp_field.to_string(),
        lower_bound,
        upper_bound,
    };
    Ok(BoolQuery {
        must: vec![query_ast],
        filter: vec![time_range_query.into()],
        ..Default::default()
    }
    .into())
}

/// Formats a timestamp in seconds as an RFC 3339 date, clamped to the dates that a `DateTime` can
/// represent.
///
/// A number would not do: its unit is guessed from its magnitude when the query is built, and
/// timestamps before April 1972 are rejected.
fn timestamp_to_json_literal(timestamp_secs: i64) -> anyhow::Result<JsonLiteral> {
    let date_time = DateTime::from_timestamp_nanos(timestamp_secs.saturating_mul(1_000_000_000));
    let date_time_rfc3339 = date_time.into_utc().format(&Rfc3339)?;
    Ok(JsonLiteral::String(date_time_rfc3339))
}

fn open_index<T: Into<Box<dyn Directory>>>(
    directory: T,
    tokenizer_manager: &TokenizerManager,
) -> tantivy::Result<Index> {
    let mut index = Index::open(directory)?;
    index.set_tokenizers(tokenizer_manager.clone());
    index.set_fast_field_tokenizers(
        get_quickwit_fastfield_normalizer_manager()
            .tantivy_manager()
            .clone(),
    );
    Ok(index)
}

#[cfg(test)]
mod tests {
    use quickwit_actors::Universe;
    use quickwit_common::split_file;
    use quickwit_metastore::{
        ListSplitsRequestExt, MetastoreServiceStreamSplitsExt, SplitMetadata, StageSplitsRequestExt,
    };
    use quickwit_proto::metastore::{
        DeleteQuery, ListSplitsRequest, PublishSplitsRequest, StageSplitsRequest,
    };
    use serde_json::Value as JsonValue;
    use tantivy::{Document, ReloadPolicy, TantivyDocument};

    use super::*;
    use crate::merge_policy::{MergeOperation, MergeSource, MergeTask};
    use crate::{TestSandbox, get_tantivy_directory_from_split_bundle};

    #[test]
    fn test_merge_time_range_clamps_rounded_bounds() {
        let mut split = SplitMetadata::for_test("split".into());
        split.time_range = Some(-9_223_372_037..=9_223_372_037);
        let range = merge_time_range(&[split]).unwrap();
        assert_eq!(range.start().into_timestamp_nanos(), i64::MIN);
        assert_eq!(range.end().into_timestamp_nanos(), i64::MAX);
    }

    #[tokio::test]
    async fn test_merge_executor() -> anyhow::Result<()> {
        let doc_mapping_yaml = r#"
            field_mappings:
              - name: body
                type: text
              - name: ts
                type: datetime
                input_formats:
                - unix_timestamp
                fast: true
            timestamp_field: ts
        "#;
        let test_sandbox =
            TestSandbox::create("test-index", doc_mapping_yaml, "", &["body"]).await?;
        for split_id in 0..4 {
            let single_doc = std::iter::once(
                serde_json::json!({"body ": format!("split{split_id}"), "ts": 1631072713u64 + split_id }),
            );
            test_sandbox.add_documents(single_doc).await?;
        }
        let metastore = test_sandbox.metastore();
        let index_uid = test_sandbox.index_uid();
        let list_splits_request = ListSplitsRequest::try_from_index_uid(index_uid.clone()).unwrap();
        let split_metas: Vec<SplitMetadata> = metastore
            .list_splits(list_splits_request)
            .await
            .unwrap()
            .collect_splits_metadata()
            .await
            .unwrap();
        assert_eq!(split_metas.len(), 4);
        let merge_scratch_directory = TempDirectory::for_test();
        let downloaded_splits_directory =
            merge_scratch_directory.named_temp_child("downloaded-splits-")?;
        let mut tantivy_dirs: Vec<Box<dyn Directory>> = Vec::new();
        for split_meta in &split_metas {
            let split_filename = split_file(split_meta.split_id());
            let dest_filepath = downloaded_splits_directory.path().join(&split_filename);
            test_sandbox
                .storage()
                .copy_to_file(Path::new(&split_filename), &dest_filepath)
                .await?;
            tantivy_dirs.push(get_tantivy_directory_from_split_bundle(&dest_filepath).unwrap())
        }
        let merge_operation = MergeOperation::new_merge_operation(split_metas);
        let merge_task = MergeTask::from_merge_operation_for_test(merge_operation);
        let merge_scratch = MergeScratch {
            merge_source: MergeSource::Task(merge_task),
            tantivy_dirs,
            merge_scratch_directory,
            downloaded_splits_directory,
        };
        let pipeline_id = MergePipelineId {
            node_id: test_sandbox.node_id(),
            index_uid,
            source_id: test_sandbox.source_id(),
        };
        let (merge_packager_mailbox, merge_packager_inbox) =
            test_sandbox.universe().create_test_mailbox();
        let merge_executor = MergeExecutor::new(
            pipeline_id,
            test_sandbox.metastore(),
            test_sandbox.doc_mapper(),
            IoControls::default(),
            merge_packager_mailbox,
            None,
        );
        let (merge_executor_mailbox, merge_executor_handle) = test_sandbox
            .universe()
            .spawn_builder()
            .spawn(merge_executor);
        merge_executor_mailbox.send_message(merge_scratch).await?;
        merge_executor_handle.process_pending_and_observe().await;
        let packager_msgs: Vec<IndexedSplitBatch> = merge_packager_inbox.drain_for_test_typed();
        assert_eq!(packager_msgs.len(), 1);
        let split_attrs_after_merge = &packager_msgs[0].splits[0].split_attrs;
        assert_eq!(split_attrs_after_merge.num_docs, 4);
        assert_eq!(split_attrs_after_merge.uncompressed_docs_size_in_bytes, 136);
        assert_eq!(split_attrs_after_merge.num_merge_ops, 1);
        let reader = packager_msgs[0].splits[0]
            .index
            .reader_builder()
            .reload_policy(ReloadPolicy::Manual)
            .try_into()?;
        let searcher = reader.searcher();
        assert_eq!(searcher.segment_readers().len(), 1);
        test_sandbox.assert_quit().await;
        Ok(())
    }

    /// Regression test for quickwit-oss/quickwit#7080: splits written under doc mapping A are
    /// merged and packaged with a newer doc mapping B that adds a new tag field, reorders existing
    /// fields, and marks previously ineligible fields (unindexed, non-raw text, f64) as tags.
    #[tokio::test]
    async fn test_merge_with_doc_mapper_mismatch_tag_fields() -> anyhow::Result<()> {
        use quickwit_actors::ActorExitStatus;
        use quickwit_config::{ConfigFormat, SearchSettings, build_doc_mapper};
        use quickwit_doc_mapper::DocMapping;

        use crate::actors::Packager;
        use crate::models::PackagedSplitBatch;

        let doc_mapping_a_yaml = r#"
            field_mappings:
              - name: ts
                type: datetime
                input_formats:
                  - unix_timestamp
                fast: true
              - name: priority
                type: u64
                indexed: true
              - name: region_id
                type: u64
                indexed: true
              - name: unindexed_id
                type: u64
                fast: true
                indexed: false
              - name: env
                type: text
                tokenizer: default
              - name: score
                type: f64
                indexed: true
            timestamp_field: ts
        "#;
        let doc_mapping_b_yaml = r#"
            field_mappings:
              - name: ts
                type: datetime
                input_formats:
                  - unix_timestamp
                fast: true
              - name: region_id
                type: u64
                indexed: true
              - name: priority
                type: u64
                indexed: true
              - name: unindexed_id
                type: u64
                fast: true
                indexed: true
              - name: env
                type: text
                tokenizer: raw
              - name: score
                type: text
                tokenizer: raw
              - name: tenant
                type: text
                tokenizer: raw
            timestamp_field: ts
            tag_fields:
              - region_id
              - unindexed_id
              - env
              - score
              - tenant
        "#;
        let test_sandbox =
            TestSandbox::create("test-index-7080", doc_mapping_a_yaml, "", &["env"]).await?;
        for split_idx in 0..4u64 {
            let single_doc = std::iter::once(serde_json::json!({
                "ts": 1631072713u64 + split_idx,
                "priority": 3u64,
                "region_id": 41u64,
                "unindexed_id": 99u64,
                "env": "US-EAST-1",
                "score": 0.1f64,
            }));
            test_sandbox.add_documents(single_doc).await?;
        }
        let doc_mapping_b: DocMapping = ConfigFormat::Yaml.parse(doc_mapping_b_yaml.as_bytes())?;
        let doc_mapper_b = build_doc_mapper(&doc_mapping_b, &SearchSettings::default())?;

        let metastore = test_sandbox.metastore();
        let index_uid = test_sandbox.index_uid();
        let list_splits_request = ListSplitsRequest::try_from_index_uid(index_uid.clone()).unwrap();
        let split_metas: Vec<SplitMetadata> = metastore
            .list_splits(list_splits_request)
            .await
            .unwrap()
            .collect_splits_metadata()
            .await
            .unwrap();
        assert_eq!(
            split_metas.len(),
            4,
            "four splits should be published before merging"
        );

        let merge_scratch_directory = TempDirectory::for_test();
        let downloaded_splits_directory =
            merge_scratch_directory.named_temp_child("downloaded-splits-")?;
        let mut tantivy_dirs: Vec<Box<dyn Directory>> = Vec::new();
        for split_meta in &split_metas {
            let split_filename = split_file(split_meta.split_id());
            let dest_filepath = downloaded_splits_directory.path().join(&split_filename);
            test_sandbox
                .storage()
                .copy_to_file(Path::new(&split_filename), &dest_filepath)
                .await?;
            tantivy_dirs.push(get_tantivy_directory_from_split_bundle(&dest_filepath).unwrap());
        }
        let merge_operation = MergeOperation::new_merge_operation(split_metas);
        let merge_task = MergeTask::from_merge_operation_for_test(merge_operation);
        let merge_scratch = MergeScratch {
            merge_source: MergeSource::Task(merge_task),
            tantivy_dirs,
            merge_scratch_directory,
            downloaded_splits_directory,
        };
        let pipeline_id = MergePipelineId {
            node_id: test_sandbox.node_id(),
            index_uid,
            source_id: test_sandbox.source_id(),
        };

        let universe = test_sandbox.universe();
        let (uploader_mailbox, uploader_inbox) = universe.create_test_mailbox();
        let packager = Packager::new(
            "MergePackager",
            doc_mapper_b.tag_field_names(),
            uploader_mailbox,
        );
        let (packager_mailbox, packager_handle) = universe.spawn_builder().spawn(packager);
        let merge_executor = MergeExecutor::new(
            pipeline_id,
            metastore,
            doc_mapper_b,
            IoControls::default(),
            packager_mailbox,
            None,
        );
        let (merge_executor_mailbox, merge_executor_handle) =
            universe.spawn_builder().spawn(merge_executor);
        merge_executor_mailbox.send_message(merge_scratch).await?;
        merge_executor_handle.process_pending_and_observe().await;
        packager_handle.process_pending_and_observe().await;

        let uploader_msgs = uploader_inbox.drain_for_test();
        assert_eq!(
            uploader_msgs.len(),
            1,
            "packager should forward one merged split batch to uploader"
        );
        let packaged_split_batch = uploader_msgs[0]
            .downcast_ref::<PackagedSplitBatch>()
            .unwrap();
        assert_eq!(
            packaged_split_batch.splits.len(),
            1,
            "merged batch should contain one packaged split"
        );
        let merged_split = &packaged_split_batch.splits[0];
        assert_eq!(
            merged_split.split_attrs.num_docs, 4,
            "merged split should retain all four documents"
        );
        let emitted_tags: Vec<&str> = merged_split.tags.iter().map(String::as_str).collect();
        assert_eq!(
            emitted_tags,
            vec!["region_id!", "region_id:41"],
            "reordered region_id should extract its own values while missing and ineligible \
             fields emit no tags or `!` markers"
        );

        let (packager_exit_status, _) = packager_handle.quit().await;
        assert!(
            !matches!(packager_exit_status, ActorExitStatus::Panicked),
            "packager should exit cleanly without panicking"
        );
        test_sandbox.assert_quit().await;
        Ok(())
    }

    #[test]
    fn test_combine_partition_ids_singleton_unchanged() {
        assert_eq!(combine_partition_ids_aux([17]), 17);
    }

    #[test]
    fn test_combine_partition_ids_zero_has_an_impact() {
        assert_ne!(
            combine_partition_ids_aux([12u64, 0u64]),
            combine_partition_ids_aux([12u64])
        );
    }

    #[test]
    fn test_combine_partition_ids_depends_on_partition_id_set() {
        assert_eq!(
            combine_partition_ids_aux([12, 16, 12, 13]),
            combine_partition_ids_aux([12, 16, 13])
        );
    }

    #[test]
    fn test_combine_partition_ids_order_does_not_matter() {
        assert_eq!(
            combine_partition_ids_aux([7, 12, 13]),
            combine_partition_ids_aux([12, 13, 7])
        );
    }

    async fn aux_test_delete_and_merge_executor(
        index_id: &str,
        docs: Vec<JsonValue>,
        delete_query: &str,
        (start_timestamp, end_timestamp): (Option<i64>, Option<i64>),
        result_docs: Vec<JsonValue>,
    ) -> anyhow::Result<()> {
        quickwit_common::setup_logging_for_test();
        let doc_mapping_yaml = r#"
            field_mappings:
              - name: body
                type: text
              - name: ts
                type: datetime
                input_formats:
                - unix_timestamp
                - rfc3339
                fast: true
            timestamp_field: ts
        "#;
        let test_sandbox = TestSandbox::create(index_id, doc_mapping_yaml, "", &["body"]).await?;
        test_sandbox.add_documents(docs).await?;
        let metastore = test_sandbox.metastore();
        let index_uid = test_sandbox.index_uid();
        metastore
            .create_delete_task(DeleteQuery {
                index_uid: Some(index_uid.clone()),
                start_timestamp,
                end_timestamp,
                query_ast: quickwit_query::query_ast::qast_json_helper(delete_query, &["body"]),
            })
            .await?;
        let splits = metastore
            .list_splits(ListSplitsRequest::try_from_index_uid(index_uid.clone()).unwrap())
            .await
            .unwrap()
            .collect_splits()
            .await
            .unwrap();

        // We want to test a delete on a split with num_merge_ops > 0.
        let mut new_split_metadata = splits[0].split_metadata.clone();
        new_split_metadata.split_id = SplitId::new();
        new_split_metadata.num_merge_ops = 1;
        let stage_splits_request =
            StageSplitsRequest::try_from_split_metadata(index_uid.clone(), &new_split_metadata)
                .unwrap();
        metastore.stage_splits(stage_splits_request).await.unwrap();
        let publish_splits_request = PublishSplitsRequest {
            index_uid: Some(index_uid.clone()),
            staged_split_ids: vec![new_split_metadata.split_id.to_string()],
            replaced_split_ids: vec![splits[0].split_metadata.split_id.to_string()],
            index_checkpoint_delta_json_opt: None,
            publish_token_opt: None,
        };
        metastore
            .publish_splits(publish_splits_request)
            .await
            .unwrap();
        let expected_uncompressed_docs_size_in_bytes =
            (new_split_metadata.uncompressed_docs_size_in_bytes as f32 / 2_f32) as u64;
        let merge_scratch_directory = TempDirectory::for_test();
        let downloaded_splits_directory =
            merge_scratch_directory.named_temp_child("downloaded-splits-")?;
        let split_filename = split_file(splits[0].split_metadata.split_id());
        let new_split_filename = split_file(new_split_metadata.split_id());
        let dest_filepath = downloaded_splits_directory.path().join(&new_split_filename);
        test_sandbox
            .storage()
            .copy_to_file(Path::new(&split_filename), &dest_filepath)
            .await?;
        let tantivy_dir = get_tantivy_directory_from_split_bundle(&dest_filepath).unwrap();
        let merge_operation = MergeOperation::new_delete_and_merge_operation(new_split_metadata);
        let merge_task = MergeTask::from_merge_operation_for_test(merge_operation);
        let merge_scratch = MergeScratch {
            merge_source: MergeSource::Task(merge_task),
            tantivy_dirs: vec![tantivy_dir],
            merge_scratch_directory,
            downloaded_splits_directory,
        };
        let pipeline_id = MergePipelineId {
            node_id: test_sandbox.node_id(),
            index_uid: test_sandbox.index_uid(),
            source_id: test_sandbox.source_id(),
        };
        let universe = Universe::with_accelerated_time();
        let (merge_packager_mailbox, merge_packager_inbox) = universe.create_test_mailbox();
        let delete_task_executor = MergeExecutor::new(
            pipeline_id,
            metastore,
            test_sandbox.doc_mapper(),
            IoControls::default(),
            merge_packager_mailbox,
            None,
        );
        let (delete_task_executor_mailbox, delete_task_executor_handle) =
            universe.spawn_builder().spawn(delete_task_executor);
        delete_task_executor_mailbox
            .send_message(merge_scratch)
            .await?;
        delete_task_executor_handle
            .process_pending_and_observe()
            .await;

        let packager_msgs: Vec<IndexedSplitBatch> = merge_packager_inbox.drain_for_test_typed();
        if !result_docs.is_empty() {
            assert_eq!(packager_msgs.len(), 1);
            let split = &packager_msgs[0].splits[0];
            assert_eq!(split.split_attrs.num_docs, result_docs.len() as u64);
            assert_eq!(split.split_attrs.delete_opstamp, 1);
            // Delete operations do not update the num_merge_ops value.
            assert_eq!(split.split_attrs.num_merge_ops, 1);
            assert_eq!(
                split.split_attrs.uncompressed_docs_size_in_bytes,
                expected_uncompressed_docs_size_in_bytes,
            );
            let reader = split
                .index
                .reader_builder()
                .reload_policy(ReloadPolicy::Manual)
                .try_into()?;
            let searcher = reader.searcher();
            assert_eq!(searcher.segment_readers().len(), 1);

            let documents_left = searcher
                .search(
                    &tantivy::query::AllQuery,
                    &tantivy::collector::TopDocs::with_limit(result_docs.len() + 1)
                        .order_by_score(),
                )?
                .into_iter()
                .map(|(_, doc_address)| {
                    let doc: TantivyDocument = searcher.doc(doc_address).unwrap();
                    let doc_json = doc.to_json(searcher.schema());
                    serde_json::from_str(&doc_json).unwrap()
                })
                .collect::<Vec<JsonValue>>();

            assert_eq!(documents_left.len(), result_docs.len());
            for doc in &documents_left {
                assert!(result_docs.contains(doc));
            }
            for doc in &result_docs {
                assert!(documents_left.contains(doc));
            }
        } else {
            assert!(packager_msgs.is_empty());
            let metastore = test_sandbox.metastore();
            let index_uid = test_sandbox.index_uid();
            let splits = metastore
                .list_splits(ListSplitsRequest::try_from_index_uid(index_uid).unwrap())
                .await
                .unwrap()
                .collect_splits()
                .await
                .unwrap();
            assert!(splits.iter().all(
                |split| split.split_state == quickwit_metastore::SplitState::MarkedForDeletion
            ));
        }
        test_sandbox.assert_quit().await;
        universe.assert_quit().await;
        Ok(())
    }

    #[tokio::test]
    async fn test_delete_and_merge_executor() -> anyhow::Result<()> {
        aux_test_delete_and_merge_executor(
            "test-delete-and-merge-index",
            vec![
                serde_json::json!({"body": "info", "ts": 1624928208 }),
                serde_json::json!({"body": "delete", "ts": 1634928208 }),
            ],
            "body:delete",
            (None, None),
            vec![serde_json::json!({"body": ["info"], "ts": ["2021-06-29T00:56:48Z"] })],
        )
        .await
    }

    #[tokio::test]
    async fn test_delete_termset_and_merge_executor() -> anyhow::Result<()> {
        aux_test_delete_and_merge_executor(
            "test-delete-termset-and-merge-executor",
            vec![
                serde_json::json!({"body": "info", "ts": 1624928208 }),
                serde_json::json!({"body": "info", "ts": 1624928209 }),
                serde_json::json!({"body": "delete", "ts": 1634928208 }),
                serde_json::json!({"body": "delete", "ts": 1634928209 }),
            ],
            "body: IN [delete]",
            (None, None),
            vec![
                serde_json::json!({"body": ["info"], "ts": ["2021-06-29T00:56:48Z"] }),
                serde_json::json!({"body": ["info"], "ts": ["2021-06-29T00:56:49Z"] }),
            ],
        )
        .await
    }

    #[tokio::test]
    async fn test_delete_all() -> anyhow::Result<()> {
        aux_test_delete_and_merge_executor(
            "test-delete-all",
            vec![
                serde_json::json!({"body": "delete", "ts": 1634928208 }),
                serde_json::json!({"body": "delete", "ts": 1634928209 }),
            ],
            "body:delete",
            (None, None),
            Vec::new(),
        )
        .await
    }

    // https://github.com/quickwit-oss/quickwit/issues/7201
    #[tokio::test]
    async fn test_delete_only_applies_to_time_range() -> anyhow::Result<()> {
        aux_test_delete_and_merge_executor(
            "test-delete-time-range",
            vec![
                serde_json::json!({"body": "delete", "ts": 1634928207 }),
                serde_json::json!({"body": "delete", "ts": 1634928208 }),
                serde_json::json!({"body": "delete", "ts": 1634928209 }),
                serde_json::json!({"body": "delete", "ts": 1634928210 }),
            ],
            "body:delete",
            (Some(1634928208), Some(1634928210)),
            vec![
                serde_json::json!({"body": ["delete"], "ts": ["2021-10-22T18:43:27Z"] }),
                serde_json::json!({"body": ["delete"], "ts": ["2021-10-22T18:43:30Z"] }),
            ],
        )
        .await?;
        aux_test_delete_and_merge_executor(
            "test-delete-start-timestamp",
            vec![
                serde_json::json!({"body": "delete", "ts": 1634928207 }),
                serde_json::json!({"body": "delete", "ts": 1634928208 }),
            ],
            "body:delete",
            (Some(1634928208), None),
            vec![serde_json::json!({"body": ["delete"], "ts": ["2021-10-22T18:43:27Z"] })],
        )
        .await?;
        aux_test_delete_and_merge_executor(
            "test-delete-end-timestamp",
            vec![
                serde_json::json!({"body": "delete", "ts": 1634928207 }),
                serde_json::json!({"body": "delete", "ts": 1634928208 }),
            ],
            "body:delete",
            (None, Some(1634928208)),
            vec![serde_json::json!({"body": ["delete"], "ts": ["2021-10-22T18:43:28Z"] })],
        )
        .await
    }

    #[tokio::test]
    async fn test_delete_with_extreme_time_range() -> anyhow::Result<()> {
        aux_test_delete_and_merge_executor(
            "test-delete-extreme-time-range",
            vec![
                serde_json::json!({"body": "info", "ts": 1624928208 }),
                serde_json::json!({"body": "info", "ts": 1624928209 }),
                serde_json::json!({"body": "delete", "ts": 1634928208 }),
                serde_json::json!({"body": "delete", "ts": "2262-04-11T23:47:16Z" }),
            ],
            "body:delete",
            (Some(0), Some(i64::MAX)),
            vec![
                serde_json::json!({"body": ["info"], "ts": ["2021-06-29T00:56:48Z"] }),
                serde_json::json!({"body": ["info"], "ts": ["2021-06-29T00:56:49Z"] }),
            ],
        )
        .await
    }

    #[test]
    fn test_restrict_to_time_range_with_start_past_max_date_time() {
        let max_timestamp = DateTime::MAX.into_timestamp_secs();
        for end_timestamp_opt in [None, Some(i64::MAX)] {
            let query_ast = restrict_to_time_range(
                QueryAst::MatchAll,
                Some("ts"),
                Some(max_timestamp + 1),
                end_timestamp_opt,
            )
            .unwrap();
            assert_eq!(query_ast, QueryAst::MatchNone);
        }
        // The last second is still in the range.
        let query_ast =
            restrict_to_time_range(QueryAst::MatchAll, Some("ts"), Some(max_timestamp), None)
                .unwrap();
        assert_ne!(query_ast, QueryAst::MatchNone);
    }

    #[test]
    fn test_restrict_to_time_range_without_timestamp_field() {
        let query_ast =
            restrict_to_time_range(QueryAst::MatchAll, None, Some(1634928208), None).unwrap();
        assert_eq!(query_ast, QueryAst::MatchAll);
    }
}
