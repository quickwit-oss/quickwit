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

use std::collections::{BTreeMap, HashMap};
use std::ops::Range;
use std::sync::Arc;

use anyhow::{Context, Ok};
use futures::{StreamExt, TryFutureExt, TryStreamExt};
use itertools::Itertools;
use quickwit_doc_mapper::DocMapper;
use quickwit_proto::search::{
    FetchDocsResponse, PartialHit, SnippetRequest, SplitIdAndFooterOffsets,
};
use quickwit_storage::Storage;
use tantivy::query::Query;
use tantivy::schema::document::CompactDocValue;
use tantivy::schema::{Document as DocumentTrait, Field, Schema, TantivyDocument, Value};
use tantivy::snippet::SnippetGenerator;
use tantivy::store::StoreReader;
use tantivy::{DocId, ReloadPolicy, Score, Searcher, Term};
use tokio::sync::Semaphore;
use tracing::{Instrument, error, instrument};

use crate::leaf::open_index_with_caches;
use crate::service::SearcherContext;
use crate::{GlobalDocAddress, convert_document_to_json_string};

const SNIPPET_MAX_NUM_CHARS: usize = 150;

/// Given a list of global doc address, fetches all the documents and
/// returns them as a hashmap.
async fn fetch_docs_to_map(
    searcher_context: Arc<SearcherContext>,
    mut global_doc_addrs: Vec<GlobalDocAddress>,
    index_storage: Arc<dyn Storage>,
    splits: &[SplitIdAndFooterOffsets],
    doc_mapper: Arc<DocMapper>,
    snippet_request_opt: Option<&SnippetRequest>,
) -> anyhow::Result<HashMap<GlobalDocAddress, Document>> {
    // Shared by all the splits of the request.
    let block_read_permits = Semaphore::new(MAX_CONCURRENT_BLOCK_READS);
    let mut split_fetch_docs_futures = Vec::new();

    let split_offsets_map: HashMap<&str, &SplitIdAndFooterOffsets> = splits
        .iter()
        .map(|split| (split.split_id.as_str(), split))
        .collect();

    // We sort global hit addrs in order to allow for the grouby.
    global_doc_addrs.sort_by(|a, b| a.split.cmp(&b.split));
    for (split_id, global_doc_addrs) in global_doc_addrs
        .iter()
        .chunk_by(|global_doc_addr| global_doc_addr.split.as_str())
        .into_iter()
    {
        let global_doc_addrs: Vec<GlobalDocAddress> =
            global_doc_addrs.into_iter().cloned().collect();
        let split_and_offset = split_offsets_map
            .get(split_id)
            .ok_or_else(|| anyhow::anyhow!("failed to find offset for split {}", split_id))?;
        let split_id = split_id.to_string();
        split_fetch_docs_futures.push(
            fetch_docs_in_split(
                searcher_context.clone(),
                global_doc_addrs,
                index_storage.clone(),
                split_and_offset,
                doc_mapper.clone(),
                snippet_request_opt,
                &block_read_permits,
            )
            .map_err(move |e| e.context(format!("split_id={split_id}"))),
        );
    }

    let split_fetch_docs: Vec<Vec<(GlobalDocAddress, Document)>> =
        futures::future::try_join_all(split_fetch_docs_futures)
            .await
            .map_err(|error| {
                error!(error = ?error, "error when fetching docs in a split");
                error
            })?;

    let global_doc_addr_to_doc_json: HashMap<GlobalDocAddress, Document> = split_fetch_docs
        .into_iter()
        .flat_map(|docs| docs.into_iter())
        .collect();

    Ok(global_doc_addr_to_doc_json)
}

/// `fetch_docs` step of search.
///
/// This function takes a list of partial hits (possibly from different splits)
/// and the storage associated to an index, fetches the document from
/// the split document stores, and returns the full hits.
pub async fn fetch_docs(
    searcher_context: Arc<SearcherContext>,
    partial_hits: Vec<PartialHit>,
    index_storage: Arc<dyn Storage>,
    splits: &[SplitIdAndFooterOffsets],
    doc_mapper: Arc<DocMapper>,
    snippet_request_opt: Option<&SnippetRequest>,
) -> anyhow::Result<FetchDocsResponse> {
    let global_doc_addrs: Vec<GlobalDocAddress> = partial_hits
        .iter()
        .map(GlobalDocAddress::from_partial_hit)
        .collect();

    let mut global_doc_addr_to_doc_json = fetch_docs_to_map(
        searcher_context,
        global_doc_addrs,
        index_storage,
        splits,
        doc_mapper,
        snippet_request_opt,
    )
    .await?;

    let hits: Vec<quickwit_proto::search::LeafHit> = partial_hits
        .into_iter()
        .flat_map(|partial_hit| {
            let global_doc_addr = GlobalDocAddress::from_partial_hit(&partial_hit);
            if let Some((_, document)) = global_doc_addr_to_doc_json.remove_entry(&global_doc_addr)
            {
                Some(quickwit_proto::search::LeafHit {
                    leaf_json: document.content_json,
                    partial_hit: Some(partial_hit),
                    leaf_snippet_json: document.snippet_json,
                })
            } else {
                None
            }
        })
        .collect();
    Ok(FetchDocsResponse { hits })
}

/// Maximum number of doc store blocks read at the same time by a fetch docs request, across all
/// its splits.
const MAX_CONCURRENT_BLOCK_READS: usize = 64;

/// A struct for holding a fetched document's content and snippet.
#[derive(Debug)]
struct Document {
    content_json: String,
    snippet_json: Option<String>,
}

/// Fetching docs from a specific split.
///
/// The documents are fetched block by block: each doc store block holding requested documents is
/// read and decompressed once, and at most `MAX_CONCURRENT_BLOCK_READS` blocks are read at the
/// same time across the whole request (`block_read_permits`).
#[instrument(skip_all, fields(split_id = split.split_id, num_docs = global_doc_addrs.len()))]
async fn fetch_docs_in_split(
    searcher_context: Arc<SearcherContext>,
    mut global_doc_addrs: Vec<GlobalDocAddress>,
    index_storage: Arc<dyn Storage>,
    split: &SplitIdAndFooterOffsets,
    doc_mapper: Arc<DocMapper>,
    snippet_request_opt: Option<&SnippetRequest>,
    block_read_permits: &Semaphore,
) -> anyhow::Result<Vec<(GlobalDocAddress, Document)>> {
    // Sorted by doc address, the documents of a doc store block are next to each other.
    global_doc_addrs.sort_by_key(|doc| doc.doc_addr);
    // Opens the index without the ephemeral unbounded cache, this cache is indeed not useful
    // when fetching docs as we will fetch them only once.
    let (index, _) = open_index_with_caches(
        &searcher_context,
        index_storage,
        split,
        Some(doc_mapper.tokenizer_manager()),
        None,
        None,
    )
    .await
    .context("open-index-for-split")?;
    let tantivy_executor: tantivy::Executor =
        quickwit_common::thread_pool::get_underlying_rayon_thread_pool().into();
    let index_reader = index
        .reader_builder()
        .reload_policy(ReloadPolicy::Manual)
        .try_into()?;
    let searcher = index_reader.searcher();
    let fields_snippet_generator_opt = if let Some(snippet_request) = snippet_request_opt {
        Some(create_fields_snippet_generator(&searcher, doc_mapper.clone(), snippet_request).await?)
    } else {
        None
    };
    // Each block is read once, so the store readers have no block cache.
    let store_readers: Vec<StoreReader> = searcher
        .segment_readers()
        .iter()
        .map(|segment_reader| segment_reader.get_store_reader(0))
        .collect::<std::io::Result<_>>()
        .context("open-doc-store")?;
    let blocks = group_docs_by_block(&store_readers, &global_doc_addrs)?;
    let doc_ids: Vec<DocId> = global_doc_addrs
        .iter()
        .map(|global_doc_addr| global_doc_addr.doc_addr.doc_id)
        .collect();

    let block_futures = blocks.into_iter().map(|block| {
        let block_global_doc_addrs = &global_doc_addrs[block.clone()];
        let block_doc_ids = &doc_ids[block];
        let segment_ord = block_global_doc_addrs[0].doc_addr.segment_ord;
        let store_reader = &store_readers[segment_ord as usize];
        let tantivy_executor = &tantivy_executor;
        let searcher = &searcher;
        let doc_mapper = &doc_mapper;
        let fields_snippet_generator_opt = fields_snippet_generator_opt.as_ref();
        async move {
            let docs: Vec<(DocId, TantivyDocument)> = {
                let _block_read_permit = block_read_permits
                    .acquire()
                    .await
                    .expect("the block read semaphore should never be closed");
                store_reader
                    .get_docs_in_block_async(block_doc_ids, tantivy_executor)
                    .await
                    .context("get-docs-in-block")?
            };
            block_global_doc_addrs
                .iter()
                .zip(docs)
                .map(|(global_doc_addr, (_doc_id, doc))| {
                    let document = build_document(
                        &doc,
                        searcher.schema(),
                        doc_mapper,
                        fields_snippet_generator_opt,
                    )?;
                    Ok((global_doc_addr.clone(), document))
                })
                .collect::<anyhow::Result<Vec<_>>>()
        }
        .in_current_span()
    });

    let docs_per_block: Vec<Vec<(GlobalDocAddress, Document)>> =
        futures::stream::iter(block_futures)
            .buffer_unordered(MAX_CONCURRENT_BLOCK_READS)
            .try_collect()
            .await?;
    Ok(docs_per_block.into_iter().flatten().collect())
}

/// Groups documents, sorted by doc address, by the doc store block that holds them.
///
/// Returns, for each block, the range of its documents in `sorted_global_doc_addrs`.
fn group_docs_by_block(
    store_readers: &[StoreReader],
    sorted_global_doc_addrs: &[GlobalDocAddress],
) -> anyhow::Result<Vec<Range<usize>>> {
    let mut blocks: Vec<Range<usize>> = Vec::new();
    let mut block_start = 0;
    while let Some(first_global_doc_addr) = sorted_global_doc_addrs.get(block_start) {
        let first_doc_addr = first_global_doc_addr.doc_addr;
        let store_reader = store_readers
            .get(first_doc_addr.segment_ord as usize)
            .with_context(|| {
                format!(
                    "segment ordinal {} out of range",
                    first_doc_addr.segment_ord
                )
            })?;
        let block_doc_range = store_reader
            .block_doc_range(first_doc_addr.doc_id)
            .context("block-doc-range")?;
        // At least 1: the block of the first document contains it.
        let num_docs_in_block =
            sorted_global_doc_addrs[block_start..].partition_point(|global_doc_addr| {
                global_doc_addr.doc_addr.segment_ord == first_doc_addr.segment_ord
                    && global_doc_addr.doc_addr.doc_id < block_doc_range.end
            });
        let block_end = block_start + num_docs_in_block;
        blocks.push(block_start..block_end);
        block_start = block_end;
    }
    Ok(blocks)
}

/// Converts a fetched document to JSON, with its snippets if requested.
fn build_document(
    doc: &TantivyDocument,
    schema: &Schema,
    doc_mapper: &DocMapper,
    fields_snippet_generator_opt: Option<&FieldsSnippetGenerator>,
) -> anyhow::Result<Document> {
    let named_field_doc = doc.to_named_doc(schema);
    let content_json = convert_document_to_json_string(named_field_doc, doc_mapper)?;
    let Some(fields_snippet_generator) = fields_snippet_generator_opt
        .filter(|fields_snippet_generator| !fields_snippet_generator.is_empty())
    else {
        return Ok(Document {
            content_json,
            snippet_json: None,
        });
    };
    let mut snippets = HashMap::new();
    for (field, field_values) in doc.get_sorted_field_values() {
        let field_name = schema.get_field_name(field);
        if let Some(values) =
            fields_snippet_generator.snippets_from_field_values(field_name, field_values)
        {
            snippets.insert(field_name, values);
        }
    }
    let snippet_json = serde_json::to_string(&snippets)?;
    Ok(Document {
        content_json,
        snippet_json: Some(snippet_json),
    })
}

// A struct to hold the snippet generators associated to
// the snippet fields from a search request.
#[derive(Clone)]
struct FieldsSnippetGenerator {
    field_generators: Arc<HashMap<String, SnippetGenerator>>,
}

impl FieldsSnippetGenerator {
    // Returns the  snippets from fields values.
    fn snippets_from_field_values(
        &self,
        field_name: &str,
        field_values: Vec<CompactDocValue<'_>>,
    ) -> Option<Vec<String>> {
        if let Some(snippet_generator) = self.field_generators.get(field_name) {
            let values = field_values
                .into_iter()
                .filter_map(|value| {
                    value.as_str().and_then(|text| {
                        let snippet = snippet_generator.snippet(text);
                        match snippet.is_empty() {
                            false => Some(snippet.to_html()),
                            _ => None,
                        }
                    })
                })
                .collect();
            Some(values)
        } else {
            None
        }
    }

    fn is_empty(&self) -> bool {
        self.field_generators.is_empty()
    }
}

// Creates FieldsSnippetGenerator.
async fn create_fields_snippet_generator(
    searcher: &Searcher,
    doc_mapper: Arc<DocMapper>,
    snippet_request: &SnippetRequest,
) -> anyhow::Result<FieldsSnippetGenerator> {
    let schema = searcher.schema();
    let query_ast_resolved = serde_json::from_str(&snippet_request.query_ast_resolved)
        .context("failed to deserialize QueryAst")?;
    let (query, _) = doc_mapper.query(schema.clone(), query_ast_resolved, false)?;
    let mut snippet_generators = HashMap::new();
    for field_name in &snippet_request.snippet_fields {
        let field = schema.get_field(field_name)?;
        let snippet_generator = create_snippet_generator(searcher, &query, field).await?;
        snippet_generators.insert(field_name.clone(), snippet_generator);
    }

    Ok(FieldsSnippetGenerator {
        field_generators: Arc::new(snippet_generators),
    })
}

// Creates a snippet generator associated to a field.
async fn create_snippet_generator(
    searcher: &Searcher,
    query: &dyn Query,
    field: Field,
) -> anyhow::Result<SnippetGenerator> {
    let mut terms: Vec<&Term> = Vec::new();
    // TODO ok with termset?
    query.query_terms(&mut |term, _need_position| {
        if term.field() == field {
            terms.push(term);
        }
    });
    let mut terms_text: BTreeMap<String, f32> = BTreeMap::default();
    for term in terms {
        let value = term.value();
        let Some(term_str) = value.as_str() else {
            continue;
        };
        let doc_freq = searcher.doc_freq_async(term).await?;
        if doc_freq > 0 {
            let score = 1.0 / (1.0 + doc_freq as Score);
            terms_text.insert(term_str.to_string(), score);
        }
    }
    let tokenizer = searcher.index().tokenizer_for_field(field)?;
    Ok(SnippetGenerator::new(
        terms_text,
        tokenizer,
        field,
        SNIPPET_MAX_NUM_CHARS,
    ))
}

#[cfg(test)]
mod tests {
    use tantivy::schema::{STORED, Schema, TEXT};
    use tantivy::{DocAddress, Index, IndexSettings, IndexWriter, doc};

    use super::*;

    #[test]
    fn test_group_docs_by_block() -> anyhow::Result<()> {
        let mut schema_builder = Schema::builder();
        let text_field = schema_builder.add_text_field("text", TEXT | STORED);
        let index = Index::builder()
            .schema(schema_builder.build())
            .settings(IndexSettings {
                // Small blocks, so that the documents span many of them.
                docstore_blocksize: 1_000,
                ..Default::default()
            })
            .create_in_ram()?;
        let mut index_writer: IndexWriter = index.writer_with_num_threads(1, 15_000_000)?;
        for doc_id in 0..1_000 {
            index_writer.add_document(doc!(text_field => format!("document number {doc_id}")))?;
        }
        index_writer.commit()?;
        let searcher = index.reader()?.searcher();
        assert_eq!(searcher.segment_readers().len(), 1);
        let store_readers = vec![searcher.segment_reader(0).get_store_reader(0)?];
        let store_reader = &store_readers[0];

        // Every other document of the first 200, and one far away.
        let doc_ids: Vec<DocId> = (0..200).step_by(2).chain([999]).collect();
        let global_doc_addrs: Vec<GlobalDocAddress> = doc_ids
            .iter()
            .map(|&doc_id| GlobalDocAddress {
                split: "split".to_string(),
                doc_addr: DocAddress::new(0, doc_id),
            })
            .collect();
        let blocks = group_docs_by_block(&store_readers, &global_doc_addrs)?;

        // The groups cover every document, in order, without overlapping.
        assert_eq!(blocks.first().unwrap().start, 0);
        assert_eq!(blocks.last().unwrap().end, doc_ids.len());
        for (block, next_block) in blocks.iter().zip(blocks.iter().skip(1)) {
            assert_eq!(block.end, next_block.start);
        }
        // Each group is exactly the requested documents of one block.
        let mut expected_num_blocks = 0;
        let mut previous_block_doc_range: Option<Range<DocId>> = None;
        for &doc_id in &doc_ids {
            let block_doc_range = store_reader.block_doc_range(doc_id)?;
            if previous_block_doc_range.as_ref() != Some(&block_doc_range) {
                expected_num_blocks += 1;
                previous_block_doc_range = Some(block_doc_range);
            }
        }
        assert!(expected_num_blocks > 2);
        assert_eq!(blocks.len(), expected_num_blocks);
        for block in &blocks {
            let block_doc_range = store_reader.block_doc_range(doc_ids[block.start])?;
            assert!(
                doc_ids[block.clone()]
                    .iter()
                    .all(|doc_id| block_doc_range.contains(doc_id))
            );
        }

        assert!(group_docs_by_block(&store_readers, &[]).unwrap().is_empty());
        let unknown_segment = [GlobalDocAddress {
            split: "split".to_string(),
            doc_addr: DocAddress::new(1, 0),
        }];
        assert!(group_docs_by_block(&store_readers, &unknown_segment).is_err());
        Ok(())
    }
}
