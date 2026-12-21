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

use std::sync::Arc;

use quickwit_config::SearcherConfig;
use quickwit_indexing::TestSandbox;
use quickwit_metastore::{ListSplitsRequestExt, MetastoreServiceStreamSplitsExt};
use quickwit_proto::metastore::{ListSplitsRequest, MetastoreService};
use quickwit_proto::search::{SearchRequest, SplitIdAndFooterOffsets};
use quickwit_query::query_ast::qast_json_helper;
use quickwit_storage::CountingStorage;
use serde_json::json;

use crate::extract_split_and_footer_offsets;
use crate::leaf::single_doc_mapping_leaf_search;
use crate::service::SearcherContext;

/// Queries reading different ranges of the split files, with their expected number of hits.
const QUERIES: [(&str, u64); 3] = [
    ("title:snoopy", 1),
    ("body:beagle", 3),
    ("body:hound AND title:beagle", 1),
];

/// Runs each query of [`QUERIES`] on a single split, and returns the number of storage requests
/// each one issued.
async fn num_storage_requests_per_query(
    index_id: &str,
    searcher_config: SearcherConfig,
) -> Vec<u64> {
    let doc_mapping_yaml = r#"
            field_mappings:
              - name: title
                type: text
              - name: body
                type: text
        "#;
    let test_sandbox = TestSandbox::create(index_id, doc_mapping_yaml, "{}", &[])
        .await
        .unwrap();
    let docs = vec![
        json!({"title": "snoopy", "body": "Snoopy is an anthropomorphic beagle in the comic strip."}),
        json!({"title": "beagle", "body": "The beagle is a breed of small scent hound."}),
        json!({"title": "foxhound", "body": "The foxhound is larger than a beagle."}),
    ];
    test_sandbox.add_documents(docs).await.unwrap();
    let splits_offsets: Vec<SplitIdAndFooterOffsets> = test_sandbox
        .metastore()
        .list_splits(ListSplitsRequest::try_from_index_uid(test_sandbox.index_uid()).unwrap())
        .await
        .unwrap()
        .collect_splits()
        .await
        .unwrap()
        .iter()
        .map(|split| extract_split_and_footer_offsets(&split.split_metadata))
        .collect();
    assert_eq!(splits_offsets.len(), 1);

    let (storage, download_counters) = CountingStorage::instrument_storage(test_sandbox.storage());
    let searcher_context = Arc::new(SearcherContext::new_without_invoker(searcher_config, None));
    let mut num_requests_per_query = Vec::with_capacity(QUERIES.len());
    for (query, expected_num_hits) in QUERIES {
        let (_, num_requests_before) = download_counters.snapshot();
        let request = Arc::new(SearchRequest {
            index_id_patterns: vec![index_id.to_string()],
            query_ast: qast_json_helper(query, &[]),
            max_hits: 10,
            ..Default::default()
        });
        let leaf_response = single_doc_mapping_leaf_search(
            searcher_context.clone(),
            request,
            storage.clone(),
            splits_offsets.clone(),
            test_sandbox.doc_mapper(),
        )
        .await
        .unwrap();
        assert!(leaf_response.failed_splits.is_empty());
        assert_eq!(leaf_response.num_hits, expected_num_hits, "query `{query}`");
        let (_, num_requests_after) = download_counters.snapshot();
        num_requests_per_query.push(num_requests_after - num_requests_before);
    }
    test_sandbox.assert_quit().await;
    num_requests_per_query
}

#[tokio::test]
async fn test_whole_file_fetch_serves_later_queries_from_storage_cache() {
    // The default searcher config has a memory storage cache.
    let num_requests_per_query =
        num_storage_requests_per_query("whole-file-fetch-enabled", SearcherConfig::default()).await;
    // The first query fetches each file it reads whole: the other ones are served by the storage
    // cache.
    assert!(num_requests_per_query[0] > 0);
    assert_eq!(&num_requests_per_query[1..], &[0, 0]);
}

#[tokio::test]
async fn test_whole_file_fetch_disabled_without_eligible_extensions() {
    let mut searcher_config = SearcherConfig::default();
    searcher_config.whole_file_fetch_extensions.clear();
    let num_requests_per_query =
        num_storage_requests_per_query("whole-file-fetch-disabled", searcher_config).await;
    // The other queries read other ranges, missing the storage cache.
    assert!(
        num_requests_per_query
            .iter()
            .all(|num_requests| *num_requests > 0),
        "{num_requests_per_query:?}"
    );
}
