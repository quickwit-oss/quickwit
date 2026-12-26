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

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;

use assert_json_diff::{assert_json_eq, assert_json_include};
use bytesize::ByteSize;
use quickwit_common::time::now_unix_timestamp_secs;
use quickwit_config::SearcherConfig;
use quickwit_doc_mapper::DocMapper;
use quickwit_doc_mapper::tag_pruning::extract_tags_from_query;
use quickwit_indexing::TestSandbox;
use quickwit_proto::search::{
    CalculatedField, CountHits, LeafListTermsResponse, LeafSearchResponse, ListTermsRequest,
    SearchRequest, SortByValue, SortField, SortOrder, SortValue, TraceId,
};
use quickwit_query::query_ast::{
    BoolQuery, HitSet, PredicateCache, QueryAst, RangeQuery, qast_helper, qast_json_helper,
    query_ast_from_user_text,
};
use serde_json::{Value as JsonValue, json};
use tantivy::schema::OwnedValue as TantivyValue;
use tantivy::{DocSet, Term};

use self::leaf::single_doc_mapping_leaf_search;
use super::*;
use crate::find_trace_ids_collector::Span;
use crate::list_terms::leaf_list_terms;
use crate::service::SearcherContext;
use crate::single_node_search;

#[tokio::test]
async fn test_single_node_simple() -> anyhow::Result<()> {
    let index_id = "single-node-simple-1";
    let doc_mapping_yaml = r#"
            field_mappings:
              - name: title
                type: text
              - name: body
                type: text
              - name: url
                type: text
              - name: binary
                type: bytes
        "#;
    let test_sandbox = TestSandbox::create(index_id, doc_mapping_yaml, "{}", &["body"]).await?;
    let docs = vec![
        json!({"title": "snoopy", "body": "Snoopy is an anthropomorphic beagle[5] in the comic strip...", "url": "http://snoopy", "binary": "dGhpcyBpcyBhIHRlc3Qu"}),
        json!({"title": "beagle", "body": "The beagle is a breed of small scent hound, similar in appearance to the much larger foxhound.", "url": "http://beagle", "binary": "bWFkZSB5b3UgbG9vay4="}),
    ];
    test_sandbox.add_documents(docs.clone()).await?;
    let search_request = SearchRequest {
        index_id_patterns: vec![index_id.to_string()],
        query_ast: qast_json_helper("anthropomorphic", &["body"]),
        max_hits: 2,
        ..Default::default()
    };
    let single_node_result = single_node_search(
        search_request,
        test_sandbox.metastore(),
        test_sandbox.storage_resolver(),
    )
    .await?;
    assert_eq!(single_node_result.num_hits, 1);
    assert_eq!(single_node_result.hits.len(), 1);
    let hit_json: JsonValue = serde_json::from_str(&single_node_result.hits[0].json)?;
    let expected_json: JsonValue = json!({"title": "snoopy", "body": "Snoopy is an anthropomorphic beagle[5] in the comic strip...", "url": "http://snoopy", "binary": "dGhpcyBpcyBhIHRlc3Qu"});
    assert_json_include!(actual: hit_json, expected: expected_json);
    assert!(single_node_result.elapsed_time_micros > 10);
    assert!(single_node_result.elapsed_time_micros < 1_000_000);
    test_sandbox.assert_quit().await;
    Ok(())
}

#[tokio::test]
async fn test_single_node_termset() -> anyhow::Result<()> {
    let index_id = "single-node-termset-1";
    let doc_mapping_yaml = r#"
            field_mappings:
              - name: title
                type: text
              - name: body
                type: text
              - name: url
                type: text
              - name: binary
                type: bytes
        "#;
    let test_sandbox = TestSandbox::create(index_id, doc_mapping_yaml, "{}", &["body"]).await?;
    let docs = vec![
        json!({"title": "snoopy", "body": "Snoopy is an anthropomorphic beagle[5] in the comic strip...", "url": "http://snoopy", "binary": "dGhpcyBpcyBhIHRlc3Qu"}),
        json!({"title": "beagle", "body": "The beagle is a breed of small scent hound, similar in appearance to the much larger foxhound.", "url": "http://beagle", "binary": "bWFkZSB5b3UgbG9vay4="}),
    ];
    test_sandbox.add_documents(docs.clone()).await?;
    let search_request = SearchRequest {
        index_id_patterns: vec![index_id.to_string()],
        query_ast: qast_json_helper("title: IN [beagle]", &[]),
        start_timestamp: None,
        end_timestamp: None,
        max_hits: 2,
        start_offset: 0,
        ..Default::default()
    };
    let single_node_result = single_node_search(
        search_request,
        test_sandbox.metastore(),
        test_sandbox.storage_resolver(),
    )
    .await?;
    assert_eq!(single_node_result.num_hits, 1);
    assert_eq!(single_node_result.hits.len(), 1);
    let hit_json: JsonValue = serde_json::from_str(&single_node_result.hits[0].json)?;
    let expected_json: JsonValue = json!({"title": "beagle", "body": "The beagle is a breed of small scent hound, similar in appearance to the much larger foxhound.", "url": "http://beagle", "binary": "bWFkZSB5b3UgbG9vay4="});
    assert_json_include!(actual: hit_json, expected: expected_json);
    assert!(single_node_result.elapsed_time_micros > 10);
    assert!(single_node_result.elapsed_time_micros < 1_000_000);
    test_sandbox.assert_quit().await;
    Ok(())
}

#[tokio::test]
async fn test_single_search_with_snippet() -> anyhow::Result<()> {
    let index_id = "single-node-with-snippet";
    let doc_mapping_yaml = r#"
            field_mappings:
              - name: title
                type: text
              - name: body
                type: text
        "#;
    let test_sandbox = TestSandbox::create(index_id, doc_mapping_yaml, "{}", &["body"]).await?;
    let docs = vec![
        json!({"title": "snoopy", "body": "Snoopy is an anthropomorphic beagle in the comic strip."}),
        json!({"title": "beagle", "body": "The beagle is a breed of small scent hound."}),
        json!({"title": "lisa", "body": "Lisa is a character in `The Simpsons` animated tv series."}),
    ];
    test_sandbox.add_documents(docs.clone()).await?;
    let search_request = SearchRequest {
        index_id_patterns: vec![index_id.to_string()],
        query_ast: qast_json_helper("beagle", &["title", "body"]),
        snippet_fields: vec!["title".to_string(), "body".to_string()],
        max_hits: 2,
        ..Default::default()
    };
    let single_node_result = single_node_search(
        search_request,
        test_sandbox.metastore(),
        test_sandbox.storage_resolver(),
    )
    .await?;
    assert_eq!(single_node_result.num_hits, 2);
    assert_eq!(single_node_result.hits.len(), 2);

    let highlight_json: JsonValue =
        serde_json::from_str(single_node_result.hits[0].snippet.as_ref().unwrap())?;
    let expected_json: JsonValue = json!({
        "title": ["<b>beagle</b>"],
        "body": ["The <b>beagle</b> is a breed of small scent hound"]
    });

    assert_json_eq!(highlight_json, expected_json);
    let highlight_json: JsonValue =
        serde_json::from_str(single_node_result.hits[1].snippet.as_ref().unwrap())?;
    let expected_json: JsonValue = json!({"title": [], "body": ["Snoopy is an anthropomorphic <b>beagle</b> in the comic strip"]});
    assert_json_eq!(highlight_json, expected_json);

    test_sandbox.assert_quit().await;
    Ok(())
}

async fn slop_search_and_check(
    test_sandbox: &TestSandbox,
    index_id: &str,
    query: &str,
    expected_num_match: u64,
) -> anyhow::Result<()> {
    let query_ast = qast_json_helper(query, &["body"]);
    let search_request = SearchRequest {
        index_id_patterns: vec![index_id.to_string()],
        query_ast,
        max_hits: 5,
        ..Default::default()
    };
    let single_node_result = single_node_search(
        search_request,
        test_sandbox.metastore(),
        test_sandbox.storage_resolver(),
    )
    .await?;
    assert_eq!(
        single_node_result.num_hits, expected_num_match,
        "query: {query}"
    );
    assert_eq!(
        single_node_result.hits.len(),
        expected_num_match as usize,
        "query: {query}"
    );
    Ok(())
}

#[tokio::test]
async fn test_slop_queries() {
    let index_id = "slop-query";
    let doc_mapping_yaml = r#"
            field_mappings:
              - name: title
                type: text
              - name: body
                type: text
                record: position
        "#;

    let test_sandbox = TestSandbox::create(index_id, doc_mapping_yaml, "{}", &["body"])
        .await
        .unwrap();
    let docs = vec![
        json!({"title": "one", "body": "a red bike"}),
        json!({"title": "two", "body": "a small blue bike"}),
        json!({"title": "three", "body": "a small, rusty, and yellow bike"}),
        json!({"title": "four", "body": "fred's small bike"}),
        json!({"title": "five", "body": "a tiny shelter"}),
    ];
    test_sandbox.add_documents(docs.clone()).await.unwrap();

    slop_search_and_check(&test_sandbox, index_id, "\"small bird\"~2", 0)
        .await
        .unwrap();
    slop_search_and_check(&test_sandbox, index_id, "\"red bike\"~2", 1)
        .await
        .unwrap();
    slop_search_and_check(&test_sandbox, index_id, "\"small blue bike\"~3", 1)
        .await
        .unwrap();
    slop_search_and_check(&test_sandbox, index_id, "\"small bike\"", 1)
        .await
        .unwrap();
    slop_search_and_check(&test_sandbox, index_id, "\"small bike\"~1", 2)
        .await
        .unwrap();
    slop_search_and_check(&test_sandbox, index_id, "\"small bike\"~2", 2)
        .await
        .unwrap();
    slop_search_and_check(&test_sandbox, index_id, "\"small bike\"~3", 3)
        .await
        .unwrap();
    slop_search_and_check(&test_sandbox, index_id, "\"tiny shelter\"~3", 1)
        .await
        .unwrap();
    test_sandbox.assert_quit().await;
}

#[tokio::test]
async fn test_single_node_several_splits() -> anyhow::Result<()> {
    let index_id = "single-node-several-splits";
    let doc_mapping_yaml = r#"
            tag_fields:
              - "owner"
            field_mappings:
              - name: title
                type: text
              - name: body
                type: text
              - name: url
                type: text
              - name: owner
                type: text
                tokenizer: 'raw'
        "#;
    let test_sandbox = TestSandbox::create(index_id, doc_mapping_yaml, "{}", &["body"]).await?;
    for _ in 0..10u32 {
        test_sandbox.add_documents(vec![
                json!({"title": "snoopy", "body": "Snoopy is an anthropomorphic beagle[5] in the comic strip...", "url": "http://snoopy"}),
                json!({"title": "beagle", "body": "The beagle is a breed of small scent hound, similar in appearance to the much larger foxhound.", "url": "http://beagle"}),
            ]).await?;
    }
    let query_ast = query_ast_from_user_text("beagle", None);
    let query_ast_json = serde_json::to_string(&query_ast).unwrap();
    let search_request = SearchRequest {
        index_id_patterns: vec![index_id.to_string()],
        query_ast: query_ast_json,
        max_hits: 6,
        ..Default::default()
    };
    let single_node_result = single_node_search(
        search_request,
        test_sandbox.metastore(),
        test_sandbox.storage_resolver(),
    )
    .await?;
    assert_eq!(single_node_result.num_hits, 20);
    assert_eq!(single_node_result.hits.len(), 6);
    assert!(&single_node_result.hits[0].json.contains("breed"));
    assert!(&single_node_result.hits[1].json.contains("Snoopy"));
    let hit_keys = single_node_result.hits.iter().flat_map(|hit| {
        hit.partial_hit
            .as_ref()
            .map(|partial_hit| (partial_hit.split_id.as_str(), partial_hit.doc_id as i32))
    });
    assert!(hit_keys.is_sorted_by(|left, right| left.cmp(right) == Ordering::Greater));
    assert!(single_node_result.elapsed_time_micros > 10);
    assert!(single_node_result.elapsed_time_micros < 1_000_000);
    test_sandbox.assert_quit().await;
    Ok(())
}

#[tokio::test]
async fn test_single_node_filtering() -> anyhow::Result<()> {
    let index_id = "single-node-filtering";
    let doc_mapping_yaml = r#"
            tag_fields:
              - owner
            field_mappings:
              - name: body
                type: text
              - name: ts
                type: datetime
                input_formats:
                    - "rfc3339"
                    - "unix_timestamp"
                fast: true
              - name: owner
                type: text
                tokenizer: raw
            timestamp_field: ts
            mode: lenient
        "#;
    let indexing_settings_json = r#"{}"#;
    let test_sandbox = TestSandbox::create(
        index_id,
        doc_mapping_yaml,
        indexing_settings_json,
        &["body"],
    )
    .await?;

    let mut docs = Vec::new();
    let start_timestamp = now_unix_timestamp_secs();
    for i in 0..30 {
        let body = format!("info @ t:{}", i + 1);
        docs.push(json!({"body": body, "ts": start_timestamp + i + 1}));
    }
    test_sandbox.add_documents(docs).await?;

    let search_request = SearchRequest {
        index_id_patterns: vec![index_id.to_string()],
        query_ast: qast_json_helper("info", &["body"]),
        start_timestamp: Some(start_timestamp + 10),
        end_timestamp: Some(start_timestamp + 20),
        max_hits: 15,
        sort_fields: vec![SortField {
            field_name: "ts".to_string(),
            sort_order: SortOrder::Desc as i32,
            sort_datetime_format: None,
        }],
        ..Default::default()
    };
    let single_node_response = single_node_search(
        search_request,
        test_sandbox.metastore(),
        test_sandbox.storage_resolver(),
    )
    .await?;
    assert_eq!(single_node_response.num_hits, 10);
    assert_eq!(single_node_response.hits.len(), 10);
    assert!(&single_node_response.hits[0].json.contains("t:19"));
    assert!(&single_node_response.hits[9].json.contains("t:10"));

    // filter on time range [i64::MIN 20[ should only hit first 19 docs because of filtering
    let search_request = SearchRequest {
        index_id_patterns: vec![index_id.to_string()],
        query_ast: qast_json_helper("info", &["body"]),
        end_timestamp: Some(start_timestamp + 20),
        max_hits: 25,
        sort_fields: vec![SortField {
            field_name: "ts".to_string(),
            sort_order: SortOrder::Desc as i32,
            sort_datetime_format: None,
        }],
        ..Default::default()
    };
    let single_node_response = single_node_search(
        search_request,
        test_sandbox.metastore(),
        test_sandbox.storage_resolver(),
    )
    .await?;
    assert_eq!(single_node_response.num_hits, 19);
    assert_eq!(single_node_response.hits.len(), 19);
    assert!(&single_node_response.hits[0].json.contains("t:19"));
    assert!(&single_node_response.hits[18].json.contains("t:1"));

    // filter on tag, should return an error since no split is tagged
    let search_request = SearchRequest {
        index_id_patterns: vec![index_id.to_string()],
        query_ast: qast_json_helper("tag:foo AND info", &["body"]),
        max_hits: 25,
        sort_fields: vec![SortField {
            field_name: "ts".to_string(),
            sort_order: SortOrder::Desc as i32,
            sort_datetime_format: None,
        }],
        ..Default::default()
    };
    let single_node_response = single_node_search(
        search_request,
        test_sandbox.metastore(),
        test_sandbox.storage_resolver(),
    )
    .await;
    assert!(single_node_response.is_err());
    assert_eq!(
        single_node_response.err().map(|err| err.to_string()),
        Some("invalid query: field does not exist: `tag`".to_string())
    );
    test_sandbox.assert_quit().await;
    Ok(())
}

#[tokio::test]
async fn test_single_node_without_timestamp_with_query_start_timestamp_enabled()
-> anyhow::Result<()> {
    let index_id = "single-node-no-timestamp";
    let doc_mapping_yaml = r#"
            tag_fields:
              - owner
            field_mappings:
              - name: body
                type: text
              - name: owner
                type: text
                tokenizer: raw
        "#;
    let indexing_settings_json = r#"{}"#;
    let test_sandbox = TestSandbox::create(
        index_id,
        doc_mapping_yaml,
        indexing_settings_json,
        &["body"],
    )
    .await?;

    let mut docs = Vec::new();
    let start_timestamp = now_unix_timestamp_secs();
    for i in 0..30 {
        let body = format!("info @ t:{}", i + 1);
        docs.push(json!({ "body": body }));
    }
    test_sandbox.add_documents(docs).await?;

    let search_request = SearchRequest {
        index_id_patterns: vec![index_id.to_string()],
        query_ast: qast_json_helper("info", &["body"]),
        start_timestamp: Some(start_timestamp + 10),
        end_timestamp: Some(start_timestamp + 20),
        max_hits: 15,
        ..Default::default()
    };
    let single_node_response = single_node_search(
        search_request,
        test_sandbox.metastore(),
        test_sandbox.storage_resolver(),
    )
    .await;

    assert!(single_node_response.is_err());
    assert_eq!(
        single_node_response.err().map(|err| err.to_string()),
        Some(
            "the timestamp field is not set in index: [\"single-node-no-timestamp\"] definition \
             but start-timestamp or end-timestamp are set in the query"
                .to_string()
        )
    );
    test_sandbox.assert_quit().await;
    Ok(())
}

async fn single_node_search_sort_by_field(
    sort_by_field: &str,
    fieldnorms_enabled: bool,
) -> anyhow::Result<()> {
    let index_id = "single-node-sorting-sort-by-".to_string()
        + sort_by_field
        + "fieldnorms-"
        + &fieldnorms_enabled.to_string();

    let doc_mapping_with_fieldnorms = r#"
            field_mappings:
              - name: description
                type: text
                fieldnorms: true
              - name: ts
                type: datetime
                fast: true
              - name: temperature
                type: i64
                fast: true
            timestamp_field: ts
            "#;

    let doc_mapping_without_fieldnorms = r#"
            field_mappings:
              - name: description
                type: text
              - name: ts
                type: datetime
                fast: true
              - name: temperature
                type: i64
                fast: true
            timestamp_field: ts
            "#;

    let doc_mapping_yaml = if fieldnorms_enabled {
        doc_mapping_with_fieldnorms
    } else {
        doc_mapping_without_fieldnorms
    };

    let indexing_settings_json = r#"{}"#;
    let test_sandbox = TestSandbox::create(
        &index_id,
        doc_mapping_yaml,
        indexing_settings_json,
        &["description"],
    )
    .await?;

    let mut docs = Vec::new();
    let start_timestamp = 72057595;
    for i in 0..30 {
        let timestamp = start_timestamp + (i + 1) as i64;
        let description = format!("city info-{timestamp}");
        docs.push(json!({"description": description, "ts": timestamp, "temperature": i+32}));
    }
    test_sandbox.add_documents(docs).await?;

    let search_request = SearchRequest {
        index_id_patterns: vec![index_id.to_string()],
        query_ast: qast_json_helper("city", &["description"]),
        max_hits: 15,
        sort_fields: vec![SortField {
            field_name: sort_by_field.to_string(),
            sort_order: SortOrder::Desc as i32,
            sort_datetime_format: None,
        }],
        ..Default::default()
    };

    match single_node_search(
        search_request,
        test_sandbox.metastore(),
        test_sandbox.storage_resolver(),
    )
    .await
    {
        Ok(single_node_response) => {
            assert_eq!(single_node_response.num_hits, 30);
            assert_eq!(single_node_response.hits.len(), 15);
            assert!(
                single_node_response.hits.windows(2).all(|hits| hits[0]
                    .partial_hit
                    .as_ref()
                    .unwrap()
                    .sort_value
                    >= hits[1].partial_hit.as_ref().unwrap().sort_value)
            );
            test_sandbox.assert_quit().await;
            Ok(())
        }
        Err(err) => {
            test_sandbox.assert_quit().await;
            Err(anyhow::Error::from(err))
        }
    }
}

#[tokio::test]
async fn test_single_node_sorting_with_query_fieldnorms_enabled() -> anyhow::Result<()> {
    single_node_search_sort_by_field("_score", true).await
}

#[tokio::test]
async fn test_single_node_sorting_with_query_fieldnorms_disabled() -> anyhow::Result<()> {
    single_node_search_sort_by_field("temperature", false).await
}

#[tokio::test]
async fn test_sort_bm25() {
    let index_id = "sort_by_bm25".to_string();
    let doc_mapping_yaml = r#"
            field_mappings:
              - name: title
                type: text
                record: freq
                fieldnorms: true
              - name: body
                type: text
                record: freq
                fieldnorms: true
              - name: nofreq
                type: text
                record: basic
                fieldnorms: true
              - name: nofreq_nofieldnorms
                type: text
                fieldnorms: false
            "#;
    let default_search_fields = &["title", "body", "nofreq", "nofreq_nofieldnorms"];
    let test_sandbox = TestSandbox::create(
        &index_id,
        doc_mapping_yaml,
        "{}",
        &default_search_fields[..],
    )
    .await
    .unwrap();
    let docs = vec![
        json!({"title": "one pad", "nofreq": "two pad"}), // 0
        json!({"title": "one", "nofreq": "two"}),         // 1
        json!({"title": "one one", "nofreq": "two two"}), // 2
    ];
    test_sandbox.add_documents(docs).await.unwrap();
    let search_hits = |query: &str| {
        let query_ast_json = serde_json::to_string(&query_ast_from_user_text(query, None)).unwrap();
        let search_request = SearchRequest {
            index_id_patterns: vec![index_id.to_string()],
            query_ast: query_ast_json,
            max_hits: 1_000,
            sort_fields: vec![SortField {
                field_name: "_score".to_string(),
                sort_order: SortOrder::Desc as i32,
                sort_datetime_format: None,
            }],
            ..Default::default()
        };
        let metastore = test_sandbox.metastore();
        let storage_resolver = test_sandbox.storage_resolver();
        async move {
            single_node_search(search_request, metastore, storage_resolver)
                .await
                .unwrap()
                .hits
                .into_iter()
                .map(|hit| {
                    let partial_hit = hit.partial_hit.unwrap();
                    let Some(SortByValue {
                        sort_value: Some(SortValue::F64(score)),
                    }) = partial_hit.sort_value
                    else {
                        panic!()
                    };
                    (score as f32, partial_hit.doc_id)
                })
                .collect()
        }
    };
    {
        let hits: Vec<(f32, u32)> = search_hits("title:one").await;
        assert_eq!(
            &hits[..],
            &[(0.1738279, 2), (0.15965714, 1), (0.12343242, 0)]
        );
    }
    {
        let hits: Vec<(f32, u32)> = search_hits("nofreq:two").await;
        assert_eq!(
            &hits[..],
            &[(0.15965714, 1), (0.12343242, 2), (0.12343242, 0)]
        );
    }
    {
        let hits: Vec<(f32, u32)> = search_hits("title:one nofreq:two").await;
        assert_eq!(
            &hits[..],
            &[(0.31931427, 1), (0.2972603, 2), (0.24686484, 0)]
        );
    }
    test_sandbox.assert_quit().await;
}

#[tokio::test]
async fn test_sort_by_static_and_dynamic_field() {
    let index_id = "sort_by_dynamic_field".to_string();
    // In this test, we will try sorting docs by several fields.
    // - static_i64
    // - static_u64
    // - dynamic_i64
    // - dynamic_u64
    let doc_mapping_yaml = r#"
            mode: dynamic
            field_mappings:
              - name: static_u64
                type: u64
                fast: true
              - name: static_i64
                type: i64
                fast: true
            dynamic_mapping:
                fast: true
                stored: true
            "#;
    let test_sandbox = TestSandbox::create(&index_id, doc_mapping_yaml, "{}", &[])
        .await
        .unwrap();
    let docs = vec![
        // 0
        json!({"static_u64": 3u64, "dynamic_u64": 3u64, "static_i64": 0i64, "dynamic_i64": 0i64}),
        // 1
        json!({"static_u64": 2u64, "dynamic_u64": 2u64, "static_i64": -1i64, "dynamic_i64": -1i64}),
        // 2
        json!({}),
        // 3
        json!({"static_u64": 4u64, "dynamic_u64": (i64::MAX as u64) + 1, "static_i64": 1i64, "dynamic_i64": 1i64}),
    ];
    test_sandbox.add_documents(docs).await.unwrap();
    let search_hits = |sort_field: &str, order: SortOrder| {
        let query_ast_json = serde_json::to_string(&QueryAst::MatchAll).unwrap();
        let search_request = SearchRequest {
            index_id_patterns: vec![index_id.to_string()],
            query_ast: query_ast_json,
            max_hits: 1_000,
            sort_fields: vec![SortField {
                field_name: sort_field.to_string(),
                sort_order: order as i32,
                sort_datetime_format: None,
            }],
            ..Default::default()
        };
        let metastore = test_sandbox.metastore();
        let storage_resolver = test_sandbox.storage_resolver();
        async move {
            let search_resp = single_node_search(search_request, metastore, storage_resolver)
                .await
                .unwrap();
            assert_eq!(search_resp.num_hits, 4);
            search_resp
                .hits
                .into_iter()
                .map(|hit| {
                    let partial_hit = hit.partial_hit.unwrap();
                    partial_hit.doc_id
                })
                .collect::<Vec<u32>>()
        }
    };
    {
        let ordered_docs: Vec<u32> = search_hits("static_u64", SortOrder::Desc).await;
        assert_eq!(&ordered_docs[..], &[3, 0, 1, 2]);
    }
    {
        let ordered_docs: Vec<u32> = search_hits("static_u64", SortOrder::Asc).await;
        assert_eq!(&ordered_docs[..], &[1, 0, 3, 2]);
    }
    {
        let ordered_docs: Vec<u32> = search_hits("static_i64", SortOrder::Desc).await;
        assert_eq!(&ordered_docs[..], &[3, 0, 1, 2]);
    }
    {
        let ordered_docs: Vec<u32> = search_hits("static_i64", SortOrder::Asc).await;
        assert_eq!(&ordered_docs[..], &[1, 0, 3, 2]);
    }
    {
        let ordered_docs: Vec<u32> = search_hits("dynamic_u64", SortOrder::Desc).await;
        assert_eq!(&ordered_docs[..], &[3, 0, 1, 2]);
    }
    {
        let ordered_docs: Vec<u32> = search_hits("dynamic_u64", SortOrder::Asc).await;
        assert_eq!(&ordered_docs[..], &[1, 0, 3, 2]);
    }
    {
        let ordered_docs: Vec<u32> = search_hits("dynamic_i64", SortOrder::Desc).await;
        assert_eq!(&ordered_docs[..], &[3, 0, 1, 2]);
    }
    {
        let ordered_docs: Vec<u32> = search_hits("dynamic_i64", SortOrder::Asc).await;
        assert_eq!(&ordered_docs[..], &[1, 0, 3, 2]);
    }
    test_sandbox.assert_quit().await;
}

#[tokio::test]
async fn test_sort_by_tie_breaker() {
    let index_id = "sort_by_tie_breaker".to_string();
    let doc_mapping_yaml = r#"
            field_mappings:
              - name: body
                type: text
              - name: tie_breaker
                type: tie_breaker
            "#;
    let test_sandbox = TestSandbox::create(&index_id, doc_mapping_yaml, "{}", &["body"])
        .await
        .unwrap();
    // Each call creates a separate split. The value supplied for `tie_breaker` is ignored.
    test_sandbox
        .add_documents(vec![
            json!({"body": "a", "tie_breaker": 0i64}),
            json!({"body": "b"}),
            json!({"body": "c"}),
        ])
        .await
        .unwrap();
    test_sandbox
        .add_documents(vec![json!({"body": "d"}), json!({"body": "e"})])
        .await
        .unwrap();

    let search_hits = |order: SortOrder| {
        let search_request = SearchRequest {
            index_id_patterns: vec![index_id.to_string()],
            query_ast: serde_json::to_string(&QueryAst::MatchAll).unwrap(),
            max_hits: 1_000,
            sort_fields: vec![SortField {
                field_name: "tie_breaker".to_string(),
                sort_order: order as i32,
                sort_datetime_format: None,
            }],
            ..Default::default()
        };
        let metastore = test_sandbox.metastore();
        let storage_resolver = test_sandbox.storage_resolver();
        async move {
            let search_resp = single_node_search(search_request, metastore, storage_resolver)
                .await
                .unwrap();
            assert_eq!(search_resp.num_hits, 5);
            search_resp
                .hits
                .into_iter()
                .map(|hit| {
                    let partial_hit = hit.partial_hit.unwrap();
                    let Some(SortByValue {
                        sort_value: Some(SortValue::I64(tie_breaker)),
                    }) = partial_hit.sort_value
                    else {
                        panic!("expected an i64 tie_breaker sort value");
                    };
                    (partial_hit.split_id, partial_hit.doc_id, tie_breaker)
                })
                .collect::<Vec<(String, u32, i64)>>()
        }
    };

    let ascending_hits = search_hits(SortOrder::Asc).await;
    assert!(ascending_hits.is_sorted_by_key(|(_, _, tie_breaker)| *tie_breaker));
    let mut tie_breakers_per_split: BTreeMap<String, Vec<(u32, i64)>> = BTreeMap::new();
    for (split_id, doc_id, tie_breaker) in &ascending_hits {
        tie_breakers_per_split
            .entry(split_id.clone())
            .or_default()
            .push((*doc_id, *tie_breaker));
    }
    assert_eq!(tie_breakers_per_split.len(), 2);
    // Within a split, values are consecutive in doc id order.
    for tie_breakers in tie_breakers_per_split.values_mut() {
        tie_breakers.sort();
        for (doc_offset, (doc_id, tie_breaker)) in tie_breakers.iter().enumerate() {
            assert_eq!(*doc_id as usize, doc_offset);
            assert_eq!(*tie_breaker, tie_breakers[0].1 + doc_offset as i64);
        }
    }

    let descending_hits = search_hits(SortOrder::Desc).await;
    let mut expected_descending_hits = ascending_hits.clone();
    expected_descending_hits.reverse();
    assert_eq!(descending_hits, expected_descending_hits);

    // Term queries on the fast-only tie-breaker field run as exact range queries.
    let (split_id, doc_id, tie_breaker) = &ascending_hits[0];
    let search_request = SearchRequest {
        index_id_patterns: vec![index_id.to_string()],
        query_ast: qast_json_helper(&format!("tie_breaker:{tie_breaker}"), &[]),
        max_hits: 10,
        ..Default::default()
    };
    let search_resp = single_node_search(
        search_request,
        test_sandbox.metastore(),
        test_sandbox.storage_resolver(),
    )
    .await
    .unwrap();
    assert!(search_resp.hits.iter().any(|hit| {
        let partial_hit = hit.partial_hit.as_ref().unwrap();
        partial_hit.split_id == *split_id && partial_hit.doc_id == *doc_id
    }));

    test_sandbox.assert_quit().await;
}

#[tokio::test]
async fn test_search_after_with_tie_breaker() {
    let index_id = "search_after_with_tie_breaker";
    let doc_mapping_yaml = r#"
            field_mappings:
              - name: timestamp
                type: datetime
                fast: true
              - name: tie_breaker
                type: tie_breaker
            "#;
    let test_sandbox = TestSandbox::create(index_id, doc_mapping_yaml, "{}", &[])
        .await
        .unwrap();
    // All documents share the primary sort value. Each call creates a separate split.
    for num_docs in [3, 2] {
        test_sandbox
            .add_documents(vec![json!({"timestamp": "2025-04-01T00:00:00Z"}); num_docs])
            .await
            .unwrap();
    }

    for order in [SortOrder::Asc, SortOrder::Desc] {
        let mut request = SearchRequest {
            index_id_patterns: vec![index_id.to_string()],
            query_ast: serde_json::to_string(&QueryAst::MatchAll).unwrap(),
            max_hits: 10,
            sort_fields: ["timestamp", "tie_breaker"]
                .into_iter()
                .map(|field_name| SortField {
                    field_name: field_name.to_string(),
                    sort_order: order as i32,
                    sort_datetime_format: None,
                })
                .collect(),
            ..Default::default()
        };
        let response = single_node_search(
            request.clone(),
            test_sandbox.metastore(),
            test_sandbox.storage_resolver(),
        )
        .await
        .unwrap();
        assert_eq!(response.num_hits, 5);
        assert_eq!(response.hits.len(), 5);

        request.max_hits = 1;
        for hit in response.hits {
            let expected_hit = hit.partial_hit.unwrap();
            assert!(matches!(
                expected_hit.sort_value2,
                Some(SortByValue {
                    sort_value: Some(SortValue::I64(_)),
                })
            ));
            let page = single_node_search(
                request.clone(),
                test_sandbox.metastore(),
                test_sandbox.storage_resolver(),
            )
            .await
            .unwrap();
            assert_eq!(page.hits.len(), 1);
            assert_eq!(page.hits[0].partial_hit.as_ref(), Some(&expected_hit));
            request.search_after = Some(expected_hit);
        }
        let page = single_node_search(
            request,
            test_sandbox.metastore(),
            test_sandbox.storage_resolver(),
        )
        .await
        .unwrap();
        assert!(page.hits.is_empty());
    }

    test_sandbox.assert_quit().await;
}

#[tokio::test]
async fn test_sort_by_2_field() {
    let index_id = "sort_by_dynamic_field".to_string();
    // In this test, we will try sorting docs by several fields.
    // - static_u64
    // - dynamic_u64
    let doc_mapping_yaml = r#"
            mode: dynamic
            field_mappings:
              - name: static_u64
                type: u64
                fast: true
            dynamic_mapping:
                fast: true
                stored: true
            "#;
    let test_sandbox = TestSandbox::create(&index_id, doc_mapping_yaml, "{}", &[])
        .await
        .unwrap();
    let docs = vec![
        // 0
        json!({"static_u64": 3u64, "dynamic_u64": 3u64}),
        // 1
        json!({"static_u64": 3u64, "dynamic_u64": 2u64}),
        // 2
        json!({}),
        // 3
        json!({"dynamic_u64": 2u64}),
        // 4
        json!({"static_u64": 4u64, "dynamic_u64": (i64::MAX as u64) + 1}),
    ];
    test_sandbox.add_documents(docs).await.unwrap();
    let search_hits =
        |sort_field1: &str, order1: SortOrder, sort_field2: &str, order2: SortOrder| {
            let query_ast_json = serde_json::to_string(&QueryAst::MatchAll).unwrap();
            let search_request = SearchRequest {
                index_id_patterns: vec![index_id.to_string()],
                query_ast: query_ast_json,
                max_hits: 1_000,
                sort_fields: vec![
                    SortField {
                        field_name: sort_field1.to_string(),
                        sort_order: order1 as i32,
                        sort_datetime_format: None,
                    },
                    SortField {
                        field_name: sort_field2.to_string(),
                        sort_order: order2 as i32,
                        sort_datetime_format: None,
                    },
                ],
                ..Default::default()
            };
            let metastore = test_sandbox.metastore();
            let storage_resolver = test_sandbox.storage_resolver();
            async move {
                let search_resp = single_node_search(search_request, metastore, storage_resolver)
                    .await
                    .unwrap();
                assert_eq!(search_resp.num_hits, 5);
                search_resp
                    .hits
                    .into_iter()
                    .map(|hit| {
                        let partial_hit = hit.partial_hit.unwrap();
                        partial_hit.doc_id
                    })
                    .collect::<Vec<u32>>()
            }
        };
    {
        let ordered_docs: Vec<u32> = search_hits(
            "static_u64",
            SortOrder::Desc,
            "dynamic_u64",
            SortOrder::Desc,
        )
        .await;
        assert_eq!(&ordered_docs[..], &[4, 0, 1, 3, 2]);
    }
    {
        let ordered_docs: Vec<u32> =
            search_hits("static_u64", SortOrder::Desc, "dynamic_u64", SortOrder::Asc).await;
        assert_eq!(&ordered_docs[..], &[4, 1, 0, 3, 2]);
    }
    {
        let ordered_docs: Vec<u32> =
            search_hits("static_u64", SortOrder::Asc, "dynamic_u64", SortOrder::Desc).await;
        assert_eq!(&ordered_docs[..], &[0, 1, 4, 3, 2]);
    }
    {
        let ordered_docs: Vec<u32> =
            search_hits("static_u64", SortOrder::Asc, "dynamic_u64", SortOrder::Asc).await;
        assert_eq!(&ordered_docs[..], &[1, 0, 4, 3, 2]);
    }
    test_sandbox.assert_quit().await;
}

#[tokio::test]
async fn test_single_node_invalid_sorting_with_query() {
    let index_id = "single-node-invalid-sorting";
    let doc_mapping_yaml = r#"
            field_mappings:
              - name: description
                type: text
                fast: true
              - name: temperature
                type: i64
        "#;
    let test_sandbox = TestSandbox::create(index_id, doc_mapping_yaml, "{}", &["description"])
        .await
        .unwrap();

    let mut docs = Vec::new();
    for i in 0..30 {
        let description = format!("city info-{}", i + 1);
        docs.push(json!({"description": description, "ts": i+1, "temperature": i+32}));
    }
    test_sandbox.add_documents(docs).await.unwrap();

    let search_request = SearchRequest {
        index_id_patterns: vec![index_id.to_string()],
        query_ast: qast_json_helper("city", &["description"]),
        max_hits: 15,
        sort_fields: vec![SortField {
            field_name: "description".to_string(),
            sort_order: SortOrder::Desc as i32,
            sort_datetime_format: None,
        }],
        ..Default::default()
    };
    let single_node_response = single_node_search(
        search_request,
        test_sandbox.metastore(),
        test_sandbox.storage_resolver(),
    )
    .await;
    assert!(single_node_response.is_err());
    let error_msg = single_node_response.unwrap_err().to_string();
    assert_eq!(
        error_msg,
        "Invalid argument: sort by field on type text is currently not supported `description`"
    );
    test_sandbox.assert_quit().await;
}

#[tokio::test]
async fn test_single_node_split_pruning_by_tags() -> anyhow::Result<()> {
    let doc_mapping_yaml = r#"
            tag_fields:
              - owner
            field_mappings:
              - name: owner
                type: text
                tokenizer: raw
        "#;
    let index_id = "single-node-pruning-by-tags";
    let test_sandbox = TestSandbox::create(index_id, doc_mapping_yaml, "{}", &[]).await?;
    let index_uid = test_sandbox.index_uid();

    let owners = ["paul", "adrien"];
    for owner in owners {
        let mut docs = Vec::new();
        for i in 0..10 {
            docs.push(json!({"body": format!("content num #{}", i + 1), "owner": owner}));
        }
        test_sandbox.add_documents(docs).await?;
    }

    let query_ast: QueryAst = qast_helper("owner:francois", &[]);

    let selected_splits = list_relevant_splits(
        vec![index_uid.clone()],
        None,
        None,
        extract_tags_from_query(query_ast),
        &test_sandbox.metastore(),
    )
    .await?;
    assert!(selected_splits.is_empty());

    let query_ast: QueryAst = qast_helper("", &[]);

    let selected_splits = list_relevant_splits(
        vec![index_uid.clone()],
        None,
        None,
        extract_tags_from_query(query_ast),
        &test_sandbox.metastore(),
    )
    .await?;
    assert_eq!(selected_splits.len(), 2);

    let query_ast: QueryAst = qast_helper("owner:francois OR owner:paul OR owner:adrien", &[]);

    let selected_splits = list_relevant_splits(
        vec![index_uid.clone()],
        None,
        None,
        extract_tags_from_query(query_ast),
        &test_sandbox.metastore(),
    )
    .await?;
    assert_eq!(selected_splits.len(), 2);
    let split_tags: BTreeSet<String> = selected_splits
        .iter()
        .flat_map(|split| split.tags.clone())
        .collect();
    assert_eq!(
        split_tags
            .iter()
            .map(|tag| tag.as_str())
            .collect::<Vec<&str>>(),
        vec!["owner!", "owner:adrien", "owner:paul"]
    );
    test_sandbox.assert_quit().await;
    Ok(())
}

async fn test_search_util(test_sandbox: &TestSandbox, query: &str) -> Vec<u32> {
    let splits = test_sandbox
        .metastore()
        .list_splits(ListSplitsRequest::try_from_index_uid(test_sandbox.index_uid()).unwrap())
        .await
        .unwrap()
        .collect_splits()
        .await
        .unwrap();
    let splits_offsets: Vec<_> = splits
        .into_iter()
        .map(|split| extract_split_and_footer_offsets(&split.split_metadata))
        .collect();
    let request = Arc::new(SearchRequest {
        index_id_patterns: vec![test_sandbox.index_uid().index_id.to_string()],
        query_ast: qast_json_helper(query, &[]),
        max_hits: 100,
        ..Default::default()
    });
    let searcher_context: Arc<SearcherContext> = Arc::new(SearcherContext::new_without_invoker(
        SearcherConfig::default(),
        None,
    ));

    let search_response = single_doc_mapping_leaf_search(
        searcher_context,
        request,
        test_sandbox.storage(),
        splits_offsets,
        test_sandbox.doc_mapper(),
    )
    .await
    .unwrap();

    search_response
        .partial_hits
        .into_iter()
        .map(|partial_hit| partial_hit.doc_id)
        .collect::<Vec<u32>>()
}

/// Indexes 1,000 documents in a single split, and runs a phrase query leaf search on it with
/// `searcher_config`.
async fn phrase_query_leaf_search_with_config(
    index_id: &str,
    searcher_config: SearcherConfig,
) -> LeafSearchResponse {
    let searcher_context = SearcherContext::new_without_invoker(searcher_config, None);
    phrase_query_leaf_search_with_context(index_id, searcher_context).await
}

/// Indexes 1,000 documents in a single split, and runs a phrase query leaf search on it with
/// `searcher_context`.
async fn phrase_query_leaf_search_with_context(
    index_id: &str,
    searcher_context: SearcherContext,
) -> LeafSearchResponse {
    let doc_mapping_yaml = r#"
            field_mappings:
              - name: body
                type: text
                record: position
        "#;
    let test_sandbox = TestSandbox::create(index_id, doc_mapping_yaml, "{}", &["body"])
        .await
        .unwrap();
    let docs: Vec<serde_json::Value> = (0..1_000)
        .map(|doc_id| json!({"body": format!("hello happy tax payer {doc_id}")}))
        .collect();
    test_sandbox.add_documents(docs).await.unwrap();
    let splits = test_sandbox
        .metastore()
        .list_splits(ListSplitsRequest::try_from_index_uid(test_sandbox.index_uid()).unwrap())
        .await
        .unwrap()
        .collect_splits()
        .await
        .unwrap();
    let splits_offsets: Vec<_> = splits
        .into_iter()
        .map(|split| extract_split_and_footer_offsets(&split.split_metadata))
        .collect();
    let request = Arc::new(SearchRequest {
        index_id_patterns: vec![test_sandbox.index_uid().index_id.to_string()],
        query_ast: qast_json_helper("\"happy tax\"", &["body"]),
        max_hits: 10,
        ..Default::default()
    });
    let leaf_search_response = single_doc_mapping_leaf_search(
        Arc::new(searcher_context),
        request,
        test_sandbox.storage(),
        splits_offsets,
        test_sandbox.doc_mapper(),
    )
    .await
    .unwrap();
    test_sandbox.assert_quit().await;
    leaf_search_response
}

#[tokio::test]
async fn test_leaf_search_fails_when_warmup_exceeds_split_max_allocation() {
    // The searcher has plenty of warmup memory (100GB by default), but a single split search can
    // only reserve 1 byte.
    let mut searcher_config = SearcherConfig::default();
    searcher_config.warmup_single_split_initial_allocation = ByteSize(10);
    searcher_config.warmup_single_split_max_allocation = Some(ByteSize(10));
    searcher_config.validate().unwrap();
    let leaf_search_response = phrase_query_leaf_search_with_config(
        "leaf_search_warmup_split_max_allocation",
        searcher_config,
    )
    .await;

    assert_eq!(leaf_search_response.failed_splits.len(), 1);
    let split_error = &leaf_search_response.failed_splits[0].error;
    assert!(
        split_error.contains("out of warmup memory"),
        "unexpected split error: {split_error}"
    );
    // Running out of warmup memory is not retried on another searcher.
    assert!(!leaf_search_response.failed_splits[0].retryable_error);
}

#[tokio::test]
async fn test_leaf_search_fails_when_split_exceeds_max_num_storage_requests() {
    let mut searcher_context =
        SearcherContext::new_without_invoker(SearcherConfig::default(), None);
    // Opening the split fetches the footer and the hotcache in 1 request. The warmup needs more.
    searcher_context.split_search_max_num_storage_requests = 1;
    let leaf_search_response = phrase_query_leaf_search_with_context(
        "leaf_search_split_max_num_storage_requests",
        searcher_context,
    )
    .await;

    assert_eq!(leaf_search_response.failed_splits.len(), 1);
    let split_error = &leaf_search_response.failed_splits[0].error;
    assert!(
        split_error.contains("too many storage read requests"),
        "unexpected split error: {split_error}"
    );
    // Going over the storage request limit is not retried on another searcher.
    assert!(!leaf_search_response.failed_splits[0].retryable_error);
}

#[tokio::test]
async fn test_leaf_search_succeeds_within_split_max_allocation() {
    // With the default per-split limit (100GB / 4), the same search succeeds.
    let leaf_search_response = phrase_query_leaf_search_with_config(
        "leaf_search_warmup_split_max_allocation_default",
        SearcherConfig::default(),
    )
    .await;
    assert!(leaf_search_response.failed_splits.is_empty());
    assert_eq!(leaf_search_response.num_hits, 1_000);
}

#[tokio::test]
async fn test_search_dynamic_mode() -> anyhow::Result<()> {
    let doc_mapping_yaml = r#"
            field_mappings:
              - name: body
                type: text
                tokenizer: default
                indexed: true
            mode: dynamic
            dynamic_mapping:
                tokenizer: raw
        "#;
    let test_sandbox = TestSandbox::create("search_dynamic_mode", doc_mapping_yaml, "{}", &[])
        .await
        .unwrap();
    let docs = vec![
        json!({"body": "hello happy tax payer"}),
        json!({"body": "hello"}),
        json!({"body_dynamic": "hello happy tax payer"}),
        json!({"body_dynamic": "hello"}),
    ];
    test_sandbox.add_documents(docs).await.unwrap();
    {
        let docs = test_search_util(&test_sandbox, "body:hello").await;
        assert_eq!(&docs[..], &[1u32, 0u32]);
    }
    {
        let docs = test_search_util(&test_sandbox, "body_dynamic:hello").await;
        assert_eq!(&docs[..], &[3u32]); // 1 is not matched due to the raw tokenizer
    }
    test_sandbox.assert_quit().await;
    Ok(())
}

#[tokio::test]
async fn test_search_dynamic_mode_expand_dots() -> anyhow::Result<()> {
    let doc_mapping_yaml = r#"
            field_mappings: []
            mode: dynamic
            #dynamic_mapping:
            #  expand_dots: true -- that's the default value.
        "#;
    let test_sandbox = TestSandbox::create(
        "search_dynamic_mode_expand_dots",
        doc_mapping_yaml,
        "{}",
        &[],
    )
    .await
    .unwrap();
    let docs = vec![json!({"k8s.component.name": "quickwit"})];
    test_sandbox.add_documents(docs).await.unwrap();
    {
        let docs = test_search_util(&test_sandbox, "k8s.component.name:quickwit").await;
        assert_eq!(&docs[..], &[0u32]);
    }
    {
        let docs = test_search_util(&test_sandbox, r"k8s\.component\.name:quickwit").await;
        assert_eq!(&docs[..], &[0u32]);
    }
    test_sandbox.assert_quit().await;
    Ok(())
}

#[tokio::test]
async fn test_search_dynamic_mode_do_not_expand_dots() -> anyhow::Result<()> {
    let doc_mapping_yaml = r#"
            field_mappings: []
            mode: dynamic
            dynamic_mapping:
                expand_dots: false
        "#;
    let test_sandbox = TestSandbox::create(
        "search_dynamic_mode_not_expand_dots",
        doc_mapping_yaml,
        "{}",
        &[],
    )
    .await
    .unwrap();
    let docs = vec![json!({"k8s.component.name": "quickwit"})];
    test_sandbox.add_documents(docs).await.unwrap();
    {
        let docs = test_search_util(&test_sandbox, r"k8s\.component\.name:quickwit").await;
        assert_eq!(&docs[..], &[0u32]);
    }
    {
        let docs = test_search_util(&test_sandbox, r#"k8s.component.name:quickwit"#).await;
        assert!(docs.is_empty());
    }
    test_sandbox.assert_quit().await;
    Ok(())
}

fn json_to_named_field_doc(doc_json: JsonValue) -> NamedFieldDocument {
    assert!(doc_json.is_object());
    let mut doc_map: BTreeMap<String, Vec<TantivyValue>> = BTreeMap::new();
    for (key, value) in doc_json.as_object().unwrap().clone() {
        doc_map.insert(key, json_value_to_tantivy_value(value));
    }
    NamedFieldDocument(doc_map)
}

fn json_value_to_tantivy_value(value: JsonValue) -> Vec<TantivyValue> {
    match value {
        JsonValue::Bool(val) => vec![TantivyValue::Bool(val)],
        JsonValue::String(val) => vec![TantivyValue::Str(val)],
        JsonValue::Array(values) => values
            .into_iter()
            .flat_map(json_value_to_tantivy_value)
            .collect(),
        JsonValue::Object(object) => {
            vec![TantivyValue::Object(
                object
                    .into_iter()
                    .map(|(key, val)| (key, TantivyValue::from(val)))
                    .collect(),
            )]
        }
        JsonValue::Null => Vec::new(),
        value => vec![value.into()],
    }
}

#[track_caller]
fn test_convert_leaf_hit_aux(
    default_doc_mapper_json: JsonValue,
    document_json: JsonValue,
    expected_hit_json: JsonValue,
) {
    let default_doc_mapper: DocMapper = serde_json::from_value(default_doc_mapper_json).unwrap();
    let named_field_doc = json_to_named_field_doc(document_json);
    let hit_json_str =
        convert_document_to_json_string(named_field_doc, &default_doc_mapper).unwrap();
    let hit_json: JsonValue = serde_json::from_str(&hit_json_str).unwrap();
    assert_eq!(hit_json, expected_hit_json);
}

#[test]
fn test_convert_leaf_hit_multiple_cardinality() {
    test_convert_leaf_hit_aux(
        json!({
            "field_mappings": [
                { "name": "body", "type": "array<text>" }
            ],
            "mode": "lenient"
        }),
        json!({ "body": ["hello", "happy"] }),
        json!({ "body": ["hello", "happy"] }),
    );
}

#[test]
fn test_convert_leaf_hit_simple_cardinality() {
    test_convert_leaf_hit_aux(
        json!({
            "field_mappings": [
                { "name": "body", "type": "text" }
            ],
            "mode": "lenient"
        }),
        json!({ "body": ["hello", "happy"] }),
        json!({ "body": "hello" }),
    );
}

#[test]
fn test_convert_dynamic() {
    test_convert_leaf_hit_aux(
        json!({
            "field_mappings": [
                { "name": "body", "type": "text" }
            ],
            "mode": "dynamic"
        }),
        json!({ "body": ["hello", "happy"], "_dynamic": [{"title": "hello"}] }),
        json!({ "body": "hello", "title": "hello" }),
    );
}

#[test]
fn test_convert_leaf_object() {
    test_convert_leaf_hit_aux(
        json!({
            "field_mappings": [
                {
                    "name": "user",
                    "type": "object",
                    "field_mappings": [
                        {"name": "username", "type": "text"},
                        {"name": "email", "type": "text"}
                    ]
                }
            ],
            "mode": "lenient"
        }),
        json!({ "user.username": ["fulmicoton"], "user.email": ["werwe33@quickwit.io"]}),
        json!({ "user": {"username": "fulmicoton", "email": "werwe33@quickwit.io"}}),
    );
}

#[test]
fn test_convert_leaf_object_used_to_be_dynamic() {
    test_convert_leaf_hit_aux(
        json!({
            "field_mappings": [
                {
                    "name": "user",
                    "type": "object",
                    "field_mappings": [
                        {"name": "username", "type": "text"},
                    ]
                }
            ],
            "mode": "dynamic"
        }),
        json!({ "_dynamic": [{ "user": {"username": "fulmicoton", "email": "werwe33@quickwit.io"}}]}),
        json!({ "user": {"username": "fulmicoton", "email": "werwe33@quickwit.io"}}),
    );
    test_convert_leaf_hit_aux(
        json!({
            "field_mappings": [
                {
                    "name": "user",
                    "type": "object",
                    "field_mappings": [
                        {"name": "username", "type": "text"},
                    ]
                }
            ],
            "mode": "dynamic"
        }),
        json!({ "_dynamic": [{ "user": {"email": "werwe33@quickwit.io"}}], "user.username": ["fulmicoton"] }),
        json!({ "user": {"username": "fulmicoton", "email": "werwe33@quickwit.io"}}),
    );
}

// This spec might change in the future. The mode has no impact on the
// output of convert_document_to_json_string. In particular, it does not ignore
// the previously gathered dynamic field.
#[test]
fn test_convert_leaf_object_arguable_mode_does_not_affect_format() {
    test_convert_leaf_hit_aux(
        json!({ "mode": "strict" }),
        json!({ "_dynamic": [{ "user": {"username": "fulmicoton", "email": "werwe33@quickwit.io"}}]}),
        json!({ "user": {"username": "fulmicoton", "email": "werwe33@quickwit.io"}}),
    );
}

#[test]
fn test_convert_leaf_hit_with_source() {
    test_convert_leaf_hit_aux(
        json!({
            "field_mappings": [ {"name": "username", "type": "text"} ],
            "mode": "strict"
        }),
        json!({ "_source": [{"username": "fulmicoton"}], "username": ["fulmicoton"] }),
        json!({ "username": "fulmicoton", "_source": {"username": "fulmicoton"}}),
    );
}

#[tokio::test]
async fn test_single_node_aggregation() -> anyhow::Result<()> {
    let index_id = "single-node-agg-1";
    let doc_mapping_yaml = r#"
            field_mappings:
              - name: color
                type: text
                fast: true
              - name: price
                type: f64
                fast: true
        "#;
    let test_sandbox = TestSandbox::create(index_id, doc_mapping_yaml, "{}", &["color"]).await?;
    let docs = vec![
        json!({"color": "blue", "price": 10.0}),
        json!({"color": "blue", "price": 15.0}),
        json!({"color": "green", "price": 10.0}),
        json!({"color": "white", "price": 100.0}),
        json!({"color": "white", "price": 1.0}),
    ];
    let agg_req = r#"
 {
   "expensive_colors": {
     "terms": {
       "field": "color",
       "order": {
            "price_stats.max": "desc"
       }
     },
     "aggs": {
       "price_stats" : {
          "stats": {
              "field": "price"
          }
       }
     }
   }
 }"#;

    test_sandbox.add_documents(docs.clone()).await?;
    let search_request = SearchRequest {
        index_id_patterns: vec![index_id.to_string()],
        query_ast: qast_json_helper("*", &[]),
        max_hits: 2,
        aggregation_request: Some(agg_req.to_string()),
        ..Default::default()
    };
    let single_node_result = single_node_search(
        search_request,
        test_sandbox.metastore(),
        test_sandbox.storage_resolver(),
    )
    .await?;
    let agg_res_struct =
        AggregationResults::from_postcard(&single_node_result.aggregation_postcard.unwrap())?;
    let agg_res_json = serde_json::to_string(&agg_res_struct)?;
    let agg_res_parsed_json: JsonValue = serde_json::from_str(&agg_res_json)?;
    assert_eq!(
        agg_res_parsed_json["expensive_colors"]["buckets"][0]["key"],
        "white"
    );
    assert_eq!(
        agg_res_parsed_json["expensive_colors"]["buckets"][1]["key"],
        "blue"
    );
    assert_eq!(
        agg_res_parsed_json["expensive_colors"]["buckets"][2]["key"],
        "green"
    );
    assert!(single_node_result.elapsed_time_micros > 10);
    assert!(single_node_result.elapsed_time_micros < 1_000_000);
    test_sandbox.assert_quit().await;
    Ok(())
}

#[tokio::test]
async fn test_single_node_aggregation_on_calculated_fields() {
    let index_id = "single-node-agg-calculated-fields";
    let doc_mapping_yaml = r#"
            field_mappings:
              - name: color
                type: text
                tokenizer: raw
                fast: true
              - name: price
                type: f64
                fast: true
              - name: quantity
                type: u64
                fast: true
        "#;
    let test_sandbox = TestSandbox::create(index_id, doc_mapping_yaml, "{}", &["color"])
        .await
        .unwrap();
    let docs = vec![
        json!({"color": "blue", "price": 10.0, "quantity": 2}),
        json!({"color": "Blue", "price": 15.0, "quantity": 1}),
        json!({"color": "green", "price": 10.0, "quantity": 3}),
        // No quantity: the calculated `#total` has no value for this document.
        json!({"color": "green", "price": 100.0}),
    ];
    test_sandbox.add_documents(docs).await.unwrap();
    let agg_req = r##"
 {
   "colors": {
     "terms": { "field": "#upper_color", "order": { "_count": "desc" } },
     "aggs": {
       "total": { "sum": { "field": "#total" } }
     }
   }
 }"##;
    let search_request = SearchRequest {
        index_id_patterns: vec![index_id.to_string()],
        query_ast: qast_json_helper("*", &[]),
        max_hits: 0,
        aggregation_request: Some(agg_req.to_string()),
        calculated_fields: vec![
            CalculatedField {
                name: "#upper_color".to_string(),
                expression: "(UPPER color)".to_string(),
            },
            CalculatedField {
                name: "#total".to_string(),
                expression: "(MULTIPLY price quantity)".to_string(),
            },
        ],
        ..Default::default()
    };
    let single_node_result = single_node_search(
        search_request,
        test_sandbox.metastore(),
        test_sandbox.storage_resolver(),
    )
    .await
    .unwrap();
    let agg_res_struct =
        AggregationResults::from_postcard(&single_node_result.aggregation_postcard.unwrap())
            .unwrap();
    let agg_res_json: JsonValue = serde_json::to_value(&agg_res_struct).unwrap();
    let mut buckets: Vec<(String, u64, f64)> = agg_res_json["colors"]["buckets"]
        .as_array()
        .unwrap()
        .iter()
        .map(|bucket| {
            (
                bucket["key"].as_str().unwrap().to_string(),
                bucket["doc_count"].as_u64().unwrap(),
                bucket["total"]["value"].as_f64().unwrap(),
            )
        })
        .collect();
    buckets.sort_by(|left, right| left.0.cmp(&right.0));
    assert_eq!(
        buckets,
        vec![
            ("BLUE".to_string(), 2, 35.0),
            ("GREEN".to_string(), 2, 30.0),
        ]
    );
    test_sandbox.assert_quit().await;
}

/// Calculated fields over a text field using the plain fast field codec, in aggregations and in
/// queries. The split is searched from storage, so the columns read by the calculated fields must
/// be warmed up.
#[tokio::test]
async fn test_single_node_calculated_fields_on_plain_codec_field() {
    let index_id = "single-node-calculated-fields-plain-codec";
    let doc_mapping_yaml = r#"
            field_mappings:
              - name: message
                type: text
                tokenizer: default
                record: position
                fast:
                  codec: plain
        "#;
    let test_sandbox = TestSandbox::create(index_id, doc_mapping_yaml, "{}", &["message"])
        .await
        .unwrap();
    // Longer than the 255 bytes limit of the `raw` fast field normalizer: without normalizer, the
    // plain codec records values as is.
    let long_message = format!("user=carol action=login {}", "x".repeat(1_000));
    let docs = vec![
        json!({"message": "user=alice action=login"}),
        json!({"message": "user=bob action=logout"}),
        json!({"message": "user=alice action=logout"}),
        json!({"message": long_message}),
        json!({"message": "no user here"}),
        json!({}),
    ];
    test_sandbox.add_documents(docs).await.unwrap();

    let user_calculated_field = CalculatedField {
        name: "#user".to_string(),
        expression: r#"(REGEXP_EXTRACT message "user=([a-z]+)" 1u64)"#.to_string(),
    };
    let agg_request = r##"{ "users": { "terms": { "field": "#user" } } }"##;
    let agg_search_request = SearchRequest {
        index_id_patterns: vec![index_id.to_string()],
        query_ast: qast_json_helper("*", &[]),
        max_hits: 0,
        aggregation_request: Some(agg_request.to_string()),
        calculated_fields: vec![user_calculated_field],
        ..Default::default()
    };
    let agg_search_response = single_node_search(
        agg_search_request,
        test_sandbox.metastore(),
        test_sandbox.storage_resolver(),
    )
    .await
    .unwrap();
    let agg_results =
        AggregationResults::from_postcard(&agg_search_response.aggregation_postcard.unwrap())
            .unwrap();
    let agg_results_json: JsonValue = serde_json::to_value(&agg_results).unwrap();
    let mut buckets: Vec<(String, u64)> = agg_results_json["users"]["buckets"]
        .as_array()
        .unwrap()
        .iter()
        .map(|bucket| {
            (
                bucket["key"].as_str().unwrap().to_string(),
                bucket["doc_count"].as_u64().unwrap(),
            )
        })
        .collect();
    buckets.sort();
    assert_eq!(
        buckets,
        vec![
            ("alice".to_string(), 2),
            ("bob".to_string(), 1),
            ("carol".to_string(), 1),
        ]
    );

    let calc_field_query = QueryAst::CalcField(quickwit_query::query_ast::CalcFieldQuery {
        expression: tantivy::jitexpr::ast::deserialize(
            r#"(EQ (REGEXP_EXTRACT message "action=([a-z]+)" 1u64) "login")"#,
        )
        .unwrap(),
    });
    // The calculated field filter is combined with a full-text query on the same field.
    let query_ast: QueryAst = BoolQuery {
        must: vec![calc_field_query],
        filter: vec![qast_helper("user", &["message"])],
        ..Default::default()
    }
    .into();
    let query_search_request = SearchRequest {
        index_id_patterns: vec![index_id.to_string()],
        query_ast: serde_json::to_string(&query_ast).unwrap(),
        max_hits: 10,
        ..Default::default()
    };
    let query_search_response = single_node_search(
        query_search_request,
        test_sandbox.metastore(),
        test_sandbox.storage_resolver(),
    )
    .await
    .unwrap();
    assert_eq!(query_search_response.num_hits, 2);
    let mut messages: Vec<String> = query_search_response
        .hits
        .iter()
        .map(|hit| {
            let hit_json: JsonValue = serde_json::from_str(&hit.json).unwrap();
            hit_json["message"].as_str().unwrap().to_string()
        })
        .collect();
    messages.sort();
    assert_eq!(
        messages,
        vec!["user=alice action=login".to_string(), long_message]
    );
    test_sandbox.assert_quit().await;
}

#[tokio::test]
async fn test_single_node_aggregation_calculated_field_shadows_fast_field() {
    let index_id = "single-node-agg-calculated-field-shadows";
    let doc_mapping_yaml = r#"
            field_mappings:
              - name: price
                type: f64
                fast: true
        "#;
    let test_sandbox = TestSandbox::create(index_id, doc_mapping_yaml, "{}", &[])
        .await
        .unwrap();
    let docs = vec![
        json!({"price": 10.0}),
        json!({"price": 15.0}),
        json!({"price": 100.0}),
    ];
    test_sandbox.add_documents(docs).await.unwrap();
    // The aggregation reads the calculated `price`, whose expression reads the fast field
    // `price`: inputs are always fast fields, never calculated fields.
    let search_request = SearchRequest {
        index_id_patterns: vec![index_id.to_string()],
        query_ast: qast_json_helper("*", &[]),
        max_hits: 0,
        aggregation_request: Some(r#"{"total": {"sum": {"field": "price"}}}"#.to_string()),
        calculated_fields: vec![CalculatedField {
            name: "price".to_string(),
            expression: "(MULTIPLY price 2f64)".to_string(),
        }],
        ..Default::default()
    };
    let single_node_result = single_node_search(
        search_request,
        test_sandbox.metastore(),
        test_sandbox.storage_resolver(),
    )
    .await
    .unwrap();
    let agg_res_struct =
        AggregationResults::from_postcard(&single_node_result.aggregation_postcard.unwrap())
            .unwrap();
    let agg_res_json: JsonValue = serde_json::to_value(&agg_res_struct).unwrap();
    assert_eq!(agg_res_json["total"]["value"].as_f64().unwrap(), 250.0);
    test_sandbox.assert_quit().await;
}

#[tokio::test]
async fn test_single_node_aggregation_calculated_field_requires_fast_inputs() {
    let index_id = "single-node-agg-calculated-fields-not-fast";
    let doc_mapping_yaml = r#"
            field_mappings:
              - name: color
                type: text
        "#;
    let test_sandbox = TestSandbox::create(index_id, doc_mapping_yaml, "{}", &["color"])
        .await
        .unwrap();
    test_sandbox
        .add_documents(vec![json!({"color": "blue"})])
        .await
        .unwrap();
    let search_request = SearchRequest {
        index_id_patterns: vec![index_id.to_string()],
        query_ast: qast_json_helper("*", &[]),
        aggregation_request: Some(
            r##"{ "colors": { "terms": { "field": "#upper_color" } } }"##.to_string(),
        ),
        calculated_fields: vec![CalculatedField {
            name: "#upper_color".to_string(),
            expression: "(UPPER color)".to_string(),
        }],
        ..Default::default()
    };
    let single_node_error = single_node_search(
        search_request,
        test_sandbox.metastore(),
        test_sandbox.storage_resolver(),
    )
    .await
    .unwrap_err();
    assert!(
        single_node_error
            .to_string()
            .contains("Field \"color\" is not configured as a fast field"),
        "{single_node_error}"
    );
    test_sandbox.assert_quit().await;
}

#[tokio::test]
async fn test_single_node_aggregation_missing_fast_field() {
    let index_id = "single-node-agg-2";
    let doc_mapping_yaml = r#"
            field_mappings:
              - name: color
                type: text
              - name: price
                type: f64
                fast: true
        "#;
    let test_sandbox = TestSandbox::create(index_id, doc_mapping_yaml, "{}", &["color"])
        .await
        .unwrap();
    let docs = vec![
        json!({"color": "blue", "price": 10.0}),
        json!({"color": "blue", "price": 15.0}),
        json!({"color": "green", "price": 10.0}),
        json!({"color": "white", "price": 100.0}),
        json!({"color": "white", "price": 1.0}),
    ];
    let agg_req = r#"
 {
   "expensive_colors": {
     "terms": {
       "field": "color",
       "order": {
            "price_stats.max": "desc"
       }
     },
     "aggs": {
       "price_stats" : {
          "stats": {
              "field": "price"
          }
       }
     }
   }
 }"#;

    test_sandbox.add_documents(docs.clone()).await.unwrap();
    let search_request = SearchRequest {
        index_id_patterns: vec![index_id.to_string()],
        query_ast: qast_json_helper("*", &[]),
        max_hits: 2,
        aggregation_request: Some(agg_req.to_string()),
        ..Default::default()
    };
    let single_node_error = single_node_search(
        search_request,
        test_sandbox.metastore(),
        test_sandbox.storage_resolver(),
    )
    .await
    .unwrap_err();
    let SearchError::InvalidArgument(error_msg) = single_node_error else {
        panic!();
    };
    assert!(error_msg.contains("Field \"color\" is not configured as a fast field"));
    test_sandbox.assert_quit().await;
}

#[tokio::test]
async fn test_single_node_with_ip_field() -> anyhow::Result<()> {
    let index_id = "single-node-with-ip-field";
    let doc_mapping_yaml = r#"
            field_mappings:
              - name: log
                type: text
              - name: host
                type: ip
        "#;
    let test_sandbox = TestSandbox::create(index_id, doc_mapping_yaml, "{}", &["log"]).await?;
    let docs = vec![
        json!({"log": "User not found", "host": "192.168.0.1"}),
        json!({"log": "Request failed", "host": "10.10.12.123"}),
        json!({"log": "Request successful", "host": "10.10.11.125"}),
        json!({"log": "Auth service error", "host": "2001:db8::1:0:0:1"}),
        json!({"log": "Settings saved", "host": "::afff:4567:890a"}),
        json!({"log": "Request failed", "host": "10.10.12.123"}),
    ];
    test_sandbox.add_documents(docs.clone()).await?;
    {
        let search_request = SearchRequest {
            index_id_patterns: vec![index_id.to_string()],
            query_ast: qast_json_helper("*", &[]),
            max_hits: 10,
            ..Default::default()
        };
        let single_node_result = single_node_search(
            search_request,
            test_sandbox.metastore(),
            test_sandbox.storage_resolver(),
        )
        .await?;
        assert_eq!(single_node_result.num_hits, 6);
        assert_eq!(single_node_result.hits.len(), 6);
    }
    {
        let search_request = SearchRequest {
            index_id_patterns: vec![index_id.to_string()],
            query_ast: qast_json_helper("10.10.11.125", &["host"]),
            max_hits: 10,
            ..Default::default()
        };
        let single_node_result = single_node_search(
            search_request,
            test_sandbox.metastore(),
            test_sandbox.storage_resolver(),
        )
        .await?;
        assert_eq!(single_node_result.num_hits, 1);
        assert_eq!(single_node_result.hits.len(), 1);
        let hit_json: JsonValue = serde_json::from_str(&single_node_result.hits[0].json)?;
        let expected_json: JsonValue = json!({"log": "Request successful", "host": "10.10.11.125"});
        assert_json_include!(actual: hit_json, expected: expected_json);
    }
    test_sandbox.assert_quit().await;
    Ok(())
}

#[tokio::test]
async fn test_single_node_range_queries() -> anyhow::Result<()> {
    let index_id = "single-node-range-queries";
    let doc_mapping_yaml = r#"
            field_mappings:
              - name: datetime
                type: datetime
                fast: true
              - name: log
                type: text
              - name: status_code
                type: u64
                fast: true
              - name: host
                type: ip
                fast: true
              - name: latency
                type: f64
                fast: true
              - name: error_code
                type: i64
                fast: true
        "#;
    let docs = vec![
        json!({"datetime": "2023-01-10T15:13:35Z", "log": "User not found", "status_code": 404, "host": "192.168.0.1", "latency": 12.34, "error_code": 4}),
        json!({"datetime": "2023-01-10T15:13:36Z", "log": "Request failed", "status_code": 400, "host": "10.10.12.123", "latency": 56.78, "error_code": 1}),
        json!({"datetime": "2023-01-10T15:13:37Z", "log": "Request successful", "status_code": 200, "host": "10.10.11.125", "latency": 91.10, "error_code": -1}),
        json!({"datetime": "2023-01-10T15:13:38Z", "log": "Auth service error", "status_code": 401, "host": "2001:db8::1:0:0:1", "latency": 111.12, "error_code": 2}),
        json!({"datetime": "2023-01-10T15:13:39Z", "log": "Settings saved", "status_code": 200, "host": "::afff:4567:890a", "latency": 112.13, "error_code": -1}),
        json!({"datetime": "2023-01-10T15:13:40Z", "log": "Request failed", "status_code": 400, "host": "10.10.12.123", "latency": 114.15, "error_code": 1}),
    ];
    let test_sandbox = TestSandbox::create(index_id, doc_mapping_yaml, "{}", &["log"]).await?;
    test_sandbox.add_documents(docs).await?;
    {
        let search_request = SearchRequest {
            index_id_patterns: vec![index_id.to_string()],
            query_ast: qast_json_helper(
                "datetime:[2023-01-10T15:13:36Z TO 2023-01-10T15:13:38Z}",
                &[],
            ),
            max_hits: 10,
            ..Default::default()
        };
        let single_node_result = single_node_search(
            search_request,
            test_sandbox.metastore(),
            test_sandbox.storage_resolver(),
        )
        .await?;
        assert_eq!(single_node_result.num_hits, 2);
        assert_eq!(single_node_result.hits.len(), 2);
    }
    {
        let search_request = SearchRequest {
            index_id_patterns: vec![index_id.to_string()],
            query_ast: qast_json_helper("status_code:[400 TO 401]", &[]),
            max_hits: 10,
            ..Default::default()
        };
        let single_node_result = single_node_search(
            search_request,
            test_sandbox.metastore(),
            test_sandbox.storage_resolver(),
        )
        .await?;
        assert_eq!(single_node_result.num_hits, 3);
        assert_eq!(single_node_result.hits.len(), 3);
    }
    {
        let search_request = SearchRequest {
            index_id_patterns: vec![index_id.to_string()],
            query_ast: qast_json_helper("host:[10.0.0.0 TO 10.255.255.255]", &[]),
            max_hits: 10,
            ..Default::default()
        };
        let single_node_result = single_node_search(
            search_request,
            test_sandbox.metastore(),
            test_sandbox.storage_resolver(),
        )
        .await?;
        assert_eq!(single_node_result.num_hits, 3);
        assert_eq!(single_node_result.hits.len(), 3);
    }
    {
        let search_request = SearchRequest {
            index_id_patterns: vec![index_id.to_string()],
            query_ast: qast_json_helper("latency:[100 TO *]", &[]),
            max_hits: 10,
            ..Default::default()
        };
        let single_node_result = single_node_search(
            search_request,
            test_sandbox.metastore(),
            test_sandbox.storage_resolver(),
        )
        .await?;
        assert_eq!(single_node_result.num_hits, 3);
        assert_eq!(single_node_result.hits.len(), 3);
    }
    {
        let search_request = SearchRequest {
            index_id_patterns: vec![index_id.to_string()],
            query_ast: qast_json_helper("error_code:[-1 TO 1]", &[]),
            max_hits: 10,
            ..Default::default()
        };
        let single_node_result = single_node_search(
            search_request,
            test_sandbox.metastore(),
            test_sandbox.storage_resolver(),
        )
        .await?;
        assert_eq!(single_node_result.num_hits, 4);
        assert_eq!(single_node_result.hits.len(), 4);
    }
    test_sandbox.assert_quit().await;
    Ok(())
}

#[allow(deprecated)]
fn collect_str_terms(response: LeafListTermsResponse) -> Vec<String> {
    response
        .terms
        .into_iter()
        .map(|term| Term::wrap(&term).value().as_str().unwrap().to_string())
        .collect()
}

#[tokio::test]
async fn test_single_node_list_terms() -> anyhow::Result<()> {
    let doc_mapping_yaml = r#"
            field_mappings:
              - name: title
                type: text
              - name: body
                type: text
              - name: url
                type: text
              - name: binary
                type: bytes
        "#;
    let test_sandbox =
        TestSandbox::create("single-node-list-terms", doc_mapping_yaml, "{}", &["body"]).await?;
    let docs = vec![
        json!({"title": "snoopy", "body": "Snoopy is an anthropomorphic beagle[5] in the comic strip...", "url": "http://snoopy", "binary": "dGhpcyBpcyBhIHRlc3Qu"}),
        json!({"title": "beagle", "body": "The beagle is a breed of small scent hound, similar in appearance to the much larger foxhound.", "url": "http://beagle", "binary": "bWFkZSB5b3UgbG9vay4="}),
    ];
    test_sandbox.add_documents(docs).await.unwrap();

    let splits = test_sandbox
        .metastore()
        .list_splits(ListSplitsRequest::try_from_index_uid(test_sandbox.index_uid()).unwrap())
        .await?
        .collect_splits()
        .await
        .unwrap();
    let splits_offsets: Vec<_> = splits
        .into_iter()
        .map(|split| extract_split_and_footer_offsets(&split.split_metadata))
        .collect();
    let searcher_context = Arc::new(SearcherContext::new_without_invoker(
        SearcherConfig::default(),
        None,
    ));

    {
        let request = ListTermsRequest {
            index_id_patterns: vec![test_sandbox.index_uid().index_id.to_string()],
            field: "title".to_string(),
            start_key: None,
            end_key: None,
            start_timestamp: None,
            end_timestamp: None,
            max_hits: Some(100),
        };
        let search_response = leaf_list_terms(
            searcher_context.clone(),
            &request,
            test_sandbox.storage(),
            &splits_offsets,
        )
        .await
        .unwrap();
        let terms = collect_str_terms(search_response);
        assert_eq!(terms, &["beagle", "snoopy",]);
    }
    {
        let request = ListTermsRequest {
            index_id_patterns: vec![test_sandbox.index_uid().index_id.to_string()],
            field: "title".to_string(),
            start_key: None,
            end_key: None,
            start_timestamp: None,
            end_timestamp: None,
            max_hits: Some(1),
        };
        let search_response = leaf_list_terms(
            searcher_context.clone(),
            &request,
            test_sandbox.storage(),
            &splits_offsets,
        )
        .await
        .unwrap();
        let terms = collect_str_terms(search_response);
        assert_eq!(terms, &["beagle"]);
    }
    {
        let request = ListTermsRequest {
            index_id_patterns: vec![test_sandbox.index_uid().index_id.to_string()],
            field: "title".to_string(),
            start_key: Some("casper".as_bytes().to_vec()),
            end_key: None,
            start_timestamp: None,
            end_timestamp: None,
            max_hits: Some(100),
        };
        let search_response = leaf_list_terms(
            searcher_context.clone(),
            &request,
            test_sandbox.storage(),
            &splits_offsets,
        )
        .await
        .unwrap();
        let terms = collect_str_terms(search_response);
        assert_eq!(terms, &["snoopy"]);
    }
    {
        let request = ListTermsRequest {
            index_id_patterns: vec![test_sandbox.index_uid().index_id.to_string()],
            field: "title".to_string(),
            start_key: None,
            end_key: Some("casper".as_bytes().to_vec()),
            start_timestamp: None,
            end_timestamp: None,
            max_hits: Some(100),
        };
        let search_response = leaf_list_terms(
            searcher_context.clone(),
            &request,
            test_sandbox.storage(),
            &splits_offsets,
        )
        .await
        .unwrap();
        let terms = collect_str_terms(search_response);
        assert_eq!(terms, &["beagle"]);
    }
    test_sandbox.assert_quit().await;
    Ok(())
}

#[tokio::test]
async fn test_single_node_find_trace_ids_collector() {
    let index_id = "single-node-find-trace-ids-collector";
    let doc_mapping_yaml = r#"
            field_mappings:
              - name: trace_id
                type: bytes
                fast: true
                input_format: hex
                output_format: hex
              - name: span_timestamp_secs
                type: datetime
                fast: true
                fast_precision: seconds
        "#;
    let foo_trace_id = TraceId::new([1u8; 16]);
    let bar_trace_id = TraceId::new([2u8; 16]);
    let qux_trace_id = TraceId::new([3u8; 16]);
    let baz_trace_id = TraceId::new([4u8; 16]);

    let docs = vec![
        json!({"trace_id": foo_trace_id, "span_timestamp_secs": "2023-01-10T15:13:35Z"}),
        json!({"trace_id": foo_trace_id, "span_timestamp_secs": "2023-01-10T15:13:36Z"}),
        json!({"trace_id": foo_trace_id, "span_timestamp_secs": "2023-01-10T15:13:37Z"}),
        json!({"trace_id": foo_trace_id, "span_timestamp_secs": "2023-01-10T15:13:38Z"}),
        json!({"trace_id": foo_trace_id, "span_timestamp_secs": "2023-01-10T15:13:39Z"}),
        json!({"trace_id": foo_trace_id, "span_timestamp_secs": "2023-01-10T15:13:40Z"}),
        json!({"trace_id": bar_trace_id, "span_timestamp_secs": "2024-01-10T15:13:35Z"}),
        json!({"trace_id": bar_trace_id, "span_timestamp_secs": "2024-01-10T15:13:40Z"}),
        json!({"trace_id": qux_trace_id, "span_timestamp_secs": "2025-01-10T15:13:40Z"}),
        json!({"trace_id": qux_trace_id, "span_timestamp_secs": "2025-01-10T15:13:35Z"}),
        json!({"trace_id": baz_trace_id, "span_timestamp_secs": "2022-01-10T15:13:35Z"}),
    ];
    let test_sandbox = TestSandbox::create(index_id, doc_mapping_yaml, "{}", &[])
        .await
        .unwrap();
    test_sandbox.add_documents(docs).await.unwrap();
    {
        let aggregations = r#"{
            "num_traces": 3,
            "trace_id_field_name": "trace_id",
            "span_timestamp_field_name": "span_timestamp_secs"
        }"#
        .to_string();

        let search_request = SearchRequest {
            index_id_patterns: vec![index_id.to_string()],
            query_ast: qast_json_helper("*", &[]),
            aggregation_request: Some(aggregations),
            ..Default::default()
        };
        let single_node_result = single_node_search(
            search_request,
            test_sandbox.metastore(),
            test_sandbox.storage_resolver(),
        )
        .await
        .unwrap();
        let aggregation_postcard = single_node_result.aggregation_postcard.unwrap();
        let trace_ids: Vec<Span> = postcard::from_bytes(&aggregation_postcard).unwrap();
        assert_eq!(trace_ids.len(), 3);

        assert_eq!(trace_ids[0].trace_id, qux_trace_id);
        assert_eq!(
            trace_ids[0].span_timestamp.into_timestamp_secs(),
            1736522020
        );
        assert_eq!(trace_ids[1].trace_id, bar_trace_id);
        assert_eq!(
            trace_ids[1].span_timestamp.into_timestamp_secs(),
            1704899620
        );
        assert_eq!(trace_ids[2].trace_id, foo_trace_id);
        assert_eq!(
            trace_ids[2].span_timestamp.into_timestamp_secs(),
            1673363620
        );
    }
    test_sandbox.assert_quit().await;
}

#[tokio::test]
async fn test_search_in_text_field_with_custom_tokenizer() -> anyhow::Result<()> {
    let doc_mapping_yaml = r#"
            tokenizers:
              - name: custom_tokenizer
                type: ngram
                min_gram: 3
                max_gram: 5
                prefix_only: true
            field_mappings:
              - name: body
                type: text
                tokenizer: custom_tokenizer
                indexed: true
        "#;
    let test_sandbox = TestSandbox::create("search_custom_tokenizer", doc_mapping_yaml, "{}", &[])
        .await
        .unwrap();
    let docs = vec![json!({"body": "hellohappy"})];
    test_sandbox.add_documents(docs).await.unwrap();
    {
        let docs = test_search_util(&test_sandbox, "body:happy").await;
        assert!(&docs.is_empty());
    }
    {
        let docs = test_search_util(&test_sandbox, "body:hel").await;
        assert_eq!(&docs[..], &[0u32]);
    }
    test_sandbox.assert_quit().await;
    Ok(())
}

#[tokio::test]
async fn test_cached_hits_prune_uncached_splits_before_warmup() {
    let doc_mapping_yaml = r#"
        field_mappings:
          - name: body
            type: text
          - name: ts
            type: datetime
            fast: true
        timestamp_field: ts
    "#;
    let test_sandbox = TestSandbox::create("cached-hit-pruning", doc_mapping_yaml, "{}", &["body"])
        .await
        .unwrap();
    for timestamp in [1_700_000_000i64, 1_700_000_100] {
        test_sandbox
            .add_documents(vec![json!({"body": "hello", "ts": timestamp})])
            .await
            .unwrap();
    }
    let splits_metadata =
        list_all_splits(vec![test_sandbox.index_uid()], &test_sandbox.metastore())
            .await
            .unwrap();
    let mut splits: Vec<SplitIdAndFooterOffsets> = splits_metadata
        .iter()
        .map(extract_split_and_footer_offsets)
        .collect();
    assert_eq!(splits.len(), 2);

    for sort_order in [SortOrder::Asc, SortOrder::Desc] {
        splits.sort_by_key(|split| split.timestamp_start());
        if sort_order == SortOrder::Desc {
            splits.reverse();
        }
        for max_hits in [1, 2] {
            for count_hits in [CountHits::Underestimate, CountHits::CountAll] {
                let searcher_context = Arc::new(SearcherContext::for_test());
                // A term query avoids the upfront match-all optimization.
                let request = SearchRequest {
                    query_ast: qast_json_helper("hello", &["body"]),
                    max_hits,
                    count_hits: count_hits.into(),
                    sort_fields: vec![SortField {
                        field_name: "ts".to_string(),
                        sort_order: sort_order.into(),
                        ..Default::default()
                    }],
                    ..Default::default()
                };
                let cached_response = single_doc_mapping_leaf_search(
                    searcher_context.clone(),
                    Arc::new(request.clone()),
                    test_sandbox.storage(),
                    vec![splits[0].clone()],
                    test_sandbox.doc_mapper(),
                )
                .await
                .unwrap();
                assert!(cached_response.failed_splits.is_empty());
                assert_eq!(cached_response.partial_hits.len(), 1);

                let response = single_doc_mapping_leaf_search(
                    searcher_context.clone(),
                    Arc::new(request.clone()),
                    test_sandbox.storage(),
                    splits.clone(),
                    test_sandbox.doc_mapper(),
                )
                .await
                .unwrap();
                assert!(response.failed_splits.is_empty());
                assert_eq!(response.partial_hits.len(), max_hits as usize);
                assert_eq!(response.partial_hits[0], cached_response.partial_hits[0]);
                let must_search = max_hits == 2 || count_hits == CountHits::CountAll;
                assert_eq!(response.num_hits, 1 + u64::from(must_search));
                let stats = response.resource_stats.unwrap();
                assert_eq!(stats.partial_result_cache_num_splits, 1);
                assert_eq!(stats.localexec_num_splits, u64::from(must_search));

                if max_hits == 1 && count_hits == CountHits::CountAll {
                    // The remaining split still counts matches, but no longer collects hits.
                    let count_request = SearchRequest {
                        max_hits: 0,
                        sort_fields: Vec::new(),
                        ..request
                    };
                    let count_response = searcher_context
                        .leaf_search_cache
                        .get_async(splits[1].clone(), count_request)
                        .await
                        .expect("the uncached split should have executed a count-only request");
                    assert_eq!(count_response.num_hits, 1);
                    assert!(count_response.partial_hits.is_empty());
                }
            }
        }
    }
    test_sandbox.assert_quit().await;
}

/// Indexes a single split holding one `body: "hello world"` document and returns
/// the pieces needed to drive `single_doc_mapping_leaf_search` directly, so the
/// test owns the `SearcherContext` (and therefore its predicate cache).
async fn negative_cache_test_setup() -> (
    TestSandbox,
    std::sync::Arc<SearcherContext>,
    std::sync::Arc<dyn quickwit_storage::Storage>,
    Vec<SplitIdAndFooterOffsets>,
    std::sync::Arc<DocMapper>,
) {
    let index_id = "negative-cache-index";
    let doc_mapping_yaml = r#"
            field_mappings:
              - name: body
                type: text
        "#;
    // A plain text field; queries on it build single-token terms whose absence the
    // per-term negative cache keys on.
    let test_sandbox = TestSandbox::create(index_id, doc_mapping_yaml, "{}", &["body"])
        .await
        .unwrap();
    test_sandbox
        .add_documents(vec![json!({"body": "hello world"})])
        .await
        .unwrap();
    let metastore = test_sandbox.metastore();
    let splits_metadata = list_all_splits(vec![test_sandbox.index_uid()], &metastore)
        .await
        .unwrap();
    let splits: Vec<SplitIdAndFooterOffsets> = splits_metadata
        .iter()
        .map(extract_split_and_footer_offsets)
        .collect();
    assert_eq!(splits.len(), 1, "test expects a single split");
    let searcher_context = std::sync::Arc::new(SearcherContext::for_test());
    let storage = test_sandbox.storage();
    let doc_mapper = test_sandbox.doc_mapper();
    (test_sandbox, searcher_context, storage, splits, doc_mapper)
}

/// The per-term absence cache key the leaf search uses for `field:value` on a text field
/// with the default tokenizer (a single-token value builds exactly this term).
fn term_absence_key_for(doc_mapper: &DocMapper, field_name: &str, value: &str) -> String {
    let field = doc_mapper.schema().get_field(field_name).unwrap();
    let term = tantivy::Term::from_field_text(field, value);
    leaf::term_absence_cache_key(&term)
}

#[tokio::test]
async fn test_negative_cache_records_term_absence() {
    let (test_sandbox, searcher_context, storage, splits, doc_mapper) =
        negative_cache_test_setup().await;
    let split_id = splits[0].split_id.clone();

    let request = SearchRequest {
        index_id_patterns: vec!["negative-cache-index".to_string()],
        query_ast: qast_json_helper("missingtoken", &["body"]),
        max_hits: 10,
        ..Default::default()
    };
    let key = term_absence_key_for(&doc_mapper, "body", "missingtoken");
    // Nothing cached yet.
    assert!(
        searcher_context
            .predicate_cache
            .get(split_id.clone(), key.clone())
            .await
            .is_none()
    );

    let response = single_doc_mapping_leaf_search(
        searcher_context.clone(),
        std::sync::Arc::new(request),
        storage,
        splits,
        doc_mapper,
    )
    .await
    .unwrap();
    assert_eq!(response.num_hits, 0);

    // The absent term was recorded per-term, so any later query carrying it — with any
    // other filters or time window — can short-circuit before warmup.
    let entry = searcher_context.predicate_cache.get(split_id, key).await;
    let (_segment_id, hits) = entry.expect("absent term should be recorded");
    assert!(hits.is_empty());

    test_sandbox.assert_quit().await;
}

#[tokio::test]
async fn test_negative_cache_short_circuits_query_with_extra_terms() {
    let (test_sandbox, searcher_context, storage, splits, doc_mapper) =
        negative_cache_test_setup().await;
    let split_id = splits[0].split_id.clone();

    // `hello` and `world` both genuinely match the indexed document. Control: with no
    // cached absence, their conjunction returns the hit.
    let control_request = SearchRequest {
        index_id_patterns: vec!["negative-cache-index".to_string()],
        query_ast: qast_json_helper("hello world", &["body"]),
        max_hits: 10,
        ..Default::default()
    };
    let response = single_doc_mapping_leaf_search(
        searcher_context.clone(),
        std::sync::Arc::new(control_request),
        storage.clone(),
        splits.clone(),
        doc_mapper.clone(),
    )
    .await
    .unwrap();
    assert_eq!(response.num_hits, 1);

    // Seed a per-term absence for `hello` alone, as if an *earlier, different* query had
    // proven it absent (the segment id is irrelevant for an empty result).
    let key = term_absence_key_for(&doc_mapper, "body", "hello");
    let segment_id =
        tantivy::index::SegmentId::from_uuid_string("1686a000d4f7a91939d0e71df1646d7a").unwrap();
    searcher_context.predicate_cache.put(
        split_id,
        key,
        segment_id,
        HitSet::empty(),
        std::time::Duration::ZERO,
    );

    // A *larger* query that merely contains `hello` as a required term: despite `hello`
    // (and `world`) being present, the cached absence of `hello` proves the whole
    // conjunction empty, so it short-circuits to no hits. This is the cross-query reuse
    // the per-term cache provides — adding required terms can only keep it empty. The
    // different `max_hits` dodges the request-keyed partial-result cache so this really
    // exercises the predicate cache.
    let extra_terms_request = SearchRequest {
        index_id_patterns: vec!["negative-cache-index".to_string()],
        query_ast: qast_json_helper("hello world", &["body"]),
        max_hits: 5,
        ..Default::default()
    };
    let response = single_doc_mapping_leaf_search(
        searcher_context.clone(),
        std::sync::Arc::new(extra_terms_request),
        storage,
        splits,
        doc_mapper,
    )
    .await
    .unwrap();
    assert_eq!(response.num_hits, 0);

    test_sandbox.assert_quit().await;
}

/// End-to-end version of the above with no manual seeding: a first real query proves a term
/// absent (the warmup path records it), then a second query that *adds* a present term still
/// prunes — exactly "first `body:nonexistent`, then `body:nonexistent body:hello`".
#[tokio::test]
async fn test_negative_cache_records_then_prunes_query_with_added_term() {
    let (test_sandbox, searcher_context, storage, splits, doc_mapper) =
        negative_cache_test_setup().await;
    let split_id = splits[0].split_id.clone();

    // Query 1: a term absent from the only document. The real warmup proves it absent and
    // records it per-term — no seeding.
    let absent_request = SearchRequest {
        index_id_patterns: vec!["negative-cache-index".to_string()],
        query_ast: qast_json_helper("nonexistent", &["body"]),
        max_hits: 10,
        ..Default::default()
    };
    let response = single_doc_mapping_leaf_search(
        searcher_context.clone(),
        std::sync::Arc::new(absent_request),
        storage.clone(),
        splits.clone(),
        doc_mapper.clone(),
    )
    .await
    .unwrap();
    assert_eq!(response.num_hits, 0);

    // The first query recorded the absence through the real leaf-search path.
    let key = term_absence_key_for(&doc_mapper, "body", "nonexistent");
    let (_segment_id, hits) = searcher_context
        .predicate_cache
        .get(split_id, key)
        .await
        .expect("the first query should have recorded the absent term");
    assert!(hits.is_empty());

    // Query 2 adds a present term: `nonexistent hello` parses (default AND) to
    // `nonexistent AND hello`. `hello` matches the document, but the cached absence of
    // `nonexistent` proves the conjunction empty, so it prunes before warmup. A different
    // `max_hits` dodges the request-keyed partial-result cache so this exercises the
    // predicate cache.
    let added_term_request = SearchRequest {
        index_id_patterns: vec!["negative-cache-index".to_string()],
        query_ast: qast_json_helper("nonexistent hello", &["body"]),
        max_hits: 5,
        ..Default::default()
    };
    let response = single_doc_mapping_leaf_search(
        searcher_context.clone(),
        std::sync::Arc::new(added_term_request),
        storage,
        splits,
        doc_mapper,
    )
    .await
    .unwrap();
    assert_eq!(response.num_hits, 0);

    test_sandbox.assert_quit().await;
}

/// Like [`negative_cache_test_setup`], but the index has a `ts` timestamp field, so a
/// request's time range is folded into the query AST by `rewrite_request` — letting us
/// check that a per-term absence still short-circuits regardless of the window. Returns
/// the first indexed timestamp as well.
async fn negative_cache_ts_test_setup() -> (
    TestSandbox,
    std::sync::Arc<SearcherContext>,
    std::sync::Arc<dyn quickwit_storage::Storage>,
    Vec<SplitIdAndFooterOffsets>,
    std::sync::Arc<DocMapper>,
    i64,
) {
    let index_id = "negative-cache-ts-index";
    let doc_mapping_yaml = r#"
            field_mappings:
              - name: body
                type: text
              - name: ts
                type: datetime
                fast: true
            timestamp_field: ts
        "#;
    let test_sandbox = TestSandbox::create(index_id, doc_mapping_yaml, "{}", &["body"])
        .await
        .unwrap();
    let start_timestamp = 1_700_000_000i64;
    let mut docs = Vec::with_capacity(10);
    for i in 0..10 {
        docs.push(json!({"body": format!("info {i}"), "ts": start_timestamp + i}));
    }
    test_sandbox.add_documents(docs).await.unwrap();
    let metastore = test_sandbox.metastore();
    let splits_metadata = list_all_splits(vec![test_sandbox.index_uid()], &metastore)
        .await
        .unwrap();
    let splits: Vec<SplitIdAndFooterOffsets> = splits_metadata
        .iter()
        .map(extract_split_and_footer_offsets)
        .collect();
    assert_eq!(splits.len(), 1, "test expects a single split");
    let searcher_context = std::sync::Arc::new(SearcherContext::for_test());
    let storage = test_sandbox.storage();
    let doc_mapper = test_sandbox.doc_mapper();
    (
        test_sandbox,
        searcher_context,
        storage,
        splits,
        doc_mapper,
        start_timestamp,
    )
}

// Inspects the normalized AST shape for cache-placement assertions only.
fn time_bounded_cached_predicate(query_ast: &QueryAst, timestamp_field: &str) -> Option<QueryAst> {
    match query_ast {
        QueryAst::Cache(cache_node) => {
            time_bounded_cached_predicate(&cache_node.inner, timestamp_field)
        }
        QueryAst::Bool(bool_query)
            if bool_query.must.len() == 1
                && bool_query.filter.len() <= 1
                && bool_query.must_not.is_empty()
                && bool_query.should.is_empty() =>
        {
            let QueryAst::Cache(cache_node) = &bool_query.must[0] else {
                return None;
            };
            if let Some(time_filter) = bool_query.filter.first() {
                let QueryAst::Range(time_range) = time_filter else {
                    return None;
                };
                if time_range.field != timestamp_field {
                    return None;
                }
            }
            Some((*cache_node.inner).clone())
        }
        _ => None,
    }
}

#[test]
fn test_time_bounded_predicate_cache_eligibility_after_split_normalization() {
    let split = SplitIdAndFooterOffsets {
        timestamp_start: Some(100),
        timestamp_end: Some(199),
        ..Default::default()
    };
    let predicate_ast = qast_helper("info", &["body"]);

    let mut partial_request = SearchRequest {
        query_ast: serde_json::to_string(&predicate_ast).unwrap(),
        start_timestamp: Some(120),
        end_timestamp: Some(180),
        ..Default::default()
    };
    leaf::rewrite_request(&mut partial_request, &split, Some("ts"));
    let partial_ast: QueryAst = serde_json::from_str(&partial_request.query_ast).unwrap();
    let QueryAst::Bool(partial_bool_query) = &partial_ast else {
        panic!("expected a bool combining the cached predicate and timestamp range");
    };
    assert_eq!(
        partial_bool_query.filter,
        vec![QueryAst::from(RangeQuery {
            field: "ts".to_string(),
            lower_bound: Bound::Included(120_000_000_000i64.into()),
            upper_bound: Bound::Excluded(180_000_000_000i64.into()),
        })]
    );
    let partial_predicate = time_bounded_cached_predicate(&partial_ast, "ts")
        .expect("a partial range should install a cached predicate");

    let mut full_split_request = SearchRequest {
        query_ast: serde_json::to_string(&predicate_ast).unwrap(),
        start_timestamp: Some(50),
        end_timestamp: Some(250),
        ..Default::default()
    };
    leaf::rewrite_request(&mut full_split_request, &split, Some("ts"));
    let full_split_ast: QueryAst = serde_json::from_str(&full_split_request.query_ast).unwrap();
    let full_split_predicate = time_bounded_cached_predicate(&full_split_ast, "ts")
        .expect("a full-split range should install a cached predicate");
    assert_eq!(full_split_predicate, partial_predicate);

    let mut full_split_search_after_request = SearchRequest {
        query_ast: serde_json::to_string(&predicate_ast).unwrap(),
        start_timestamp: Some(50),
        end_timestamp: Some(250),
        search_after: Some(Default::default()),
        ..Default::default()
    };
    leaf::rewrite_request(&mut full_split_search_after_request, &split, Some("ts"));
    let full_split_search_after_ast: QueryAst =
        serde_json::from_str(&full_split_search_after_request.query_ast).unwrap();
    assert_eq!(
        time_bounded_cached_predicate(&full_split_search_after_ast, "ts"),
        Some(partial_predicate.clone())
    );

    let mut timeless_search_after_request = SearchRequest {
        query_ast: serde_json::to_string(&predicate_ast).unwrap(),
        search_after: Some(Default::default()),
        ..Default::default()
    };
    leaf::rewrite_request(&mut timeless_search_after_request, &split, Some("ts"));
    let timeless_search_after_ast: QueryAst =
        serde_json::from_str(&timeless_search_after_request.query_ast).unwrap();
    assert!(
        time_bounded_cached_predicate(&timeless_search_after_ast, "ts").is_none(),
        "the search-after cache node should not be treated as a predicate cache node"
    );

    for trivial_predicate in [QueryAst::MatchAll, QueryAst::MatchNone] {
        let mut time_only_request = SearchRequest {
            query_ast: serde_json::to_string(&trivial_predicate).unwrap(),
            start_timestamp: Some(120),
            end_timestamp: Some(180),
            ..Default::default()
        };
        leaf::rewrite_request(&mut time_only_request, &split, Some("ts"));
        let time_only_ast: QueryAst = serde_json::from_str(&time_only_request.query_ast).unwrap();
        assert!(time_bounded_cached_predicate(&time_only_ast, "ts").is_none());
    }

    let bool_wrapped_time_range = QueryAst::from(BoolQuery {
        filter: vec![QueryAst::from(RangeQuery {
            field: "ts".to_string(),
            lower_bound: Bound::Included(120i64.into()),
            upper_bound: Bound::Excluded(180i64.into()),
        })],
        ..Default::default()
    });
    let mut bool_wrapped_time_only_request = SearchRequest {
        query_ast: serde_json::to_string(&bool_wrapped_time_range).unwrap(),
        ..Default::default()
    };
    leaf::rewrite_request(&mut bool_wrapped_time_only_request, &split, Some("ts"));
    let bool_wrapped_time_only_ast: QueryAst =
        serde_json::from_str(&bool_wrapped_time_only_request.query_ast).unwrap();
    assert!(time_bounded_cached_predicate(&bool_wrapped_time_only_ast, "ts").is_none());

    let mut bool_wrapped_match_none_request = SearchRequest {
        query_ast: serde_json::to_string(&QueryAst::from(BoolQuery {
            must: vec![QueryAst::MatchNone],
            ..Default::default()
        }))
        .unwrap(),
        start_timestamp: Some(120),
        end_timestamp: Some(180),
        ..Default::default()
    };
    leaf::rewrite_request(&mut bool_wrapped_match_none_request, &split, Some("ts"));
    let bool_wrapped_match_none_ast: QueryAst =
        serde_json::from_str(&bool_wrapped_match_none_request.query_ast).unwrap();
    assert!(time_bounded_cached_predicate(&bool_wrapped_match_none_ast, "ts").is_none());

    let user_semantic_time_range = QueryAst::from(RangeQuery {
        field: "ts".to_string(),
        lower_bound: Bound::Included(130i64.into()),
        upper_bound: Bound::Unbounded,
    });
    let nested_semantic_ast = QueryAst::from(BoolQuery {
        must: vec![predicate_ast],
        should: vec![user_semantic_time_range.clone()],
        ..Default::default()
    });
    let mut nested_semantic_request = SearchRequest {
        query_ast: serde_json::to_string(&nested_semantic_ast).unwrap(),
        start_timestamp: Some(120),
        end_timestamp: Some(180),
        ..Default::default()
    };
    leaf::rewrite_request(&mut nested_semantic_request, &split, Some("ts"));
    let nested_rewritten_ast: QueryAst =
        serde_json::from_str(&nested_semantic_request.query_ast).unwrap();
    let cached_predicate = time_bounded_cached_predicate(&nested_rewritten_ast, "ts")
        .expect("the non-time predicate should be cached");
    let QueryAst::Bool(cached_bool) = cached_predicate else {
        panic!("expected normalized bool predicate");
    };
    assert_eq!(cached_bool.should, vec![user_semantic_time_range]);
}

#[tokio::test]
async fn test_time_bounded_query_populates_and_reuses_complete_predicate_cache() {
    let (test_sandbox, searcher_context, storage, splits, doc_mapper, start_timestamp) =
        negative_cache_ts_test_setup().await;
    let split_id = splits[0].split_id.clone();

    let first_window_request = SearchRequest {
        index_id_patterns: vec!["negative-cache-ts-index".to_string()],
        query_ast: qast_json_helper("info", &["body"]),
        start_timestamp: Some(start_timestamp),
        end_timestamp: Some(start_timestamp + 3),
        max_hits: 10,
        ..Default::default()
    };
    let mut rewritten_request = first_window_request.clone();
    leaf::rewrite_request(
        &mut rewritten_request,
        &splits[0],
        doc_mapper.timestamp_field_name(),
    );
    let rewritten_ast: QueryAst = serde_json::from_str(&rewritten_request.query_ast).unwrap();
    let predicate_ast = time_bounded_cached_predicate(&rewritten_ast, "ts")
        .expect("a partial time range should install a cached predicate");
    let predicate_key = serde_json::to_string(&predicate_ast).unwrap();

    let first_response = single_doc_mapping_leaf_search(
        searcher_context.clone(),
        std::sync::Arc::new(first_window_request),
        storage.clone(),
        splits.clone(),
        doc_mapper.clone(),
    )
    .await
    .unwrap();
    assert_eq!(first_response.num_hits, 3);
    let first_input_memory_bytes = first_response
        .resource_stats
        .as_ref()
        .and_then(|stats| stats.split_resources_sum)
        .expect("the split should report resource stats")
        .input_memory_bytes;

    let (_segment_id, complete_hits) = searcher_context
        .predicate_cache
        .get(split_id.clone(), predicate_key)
        .await
        .expect("the first window should populate the predicate cache");
    assert_eq!(complete_hits.size_hint(), 10);

    let full_split_window_request = SearchRequest {
        index_id_patterns: vec!["negative-cache-ts-index".to_string()],
        query_ast: qast_json_helper("info", &["body"]),
        start_timestamp: Some(start_timestamp - 10),
        end_timestamp: Some(start_timestamp + 20),
        max_hits: 10,
        ..Default::default()
    };
    let full_split_response = single_doc_mapping_leaf_search(
        searcher_context.clone(),
        std::sync::Arc::new(full_split_window_request),
        storage.clone(),
        splits.clone(),
        doc_mapper.clone(),
    )
    .await
    .unwrap();
    assert_eq!(full_split_response.num_hits, 10);
    let full_split_input_memory_bytes = full_split_response
        .resource_stats
        .as_ref()
        .and_then(|stats| stats.split_resources_sum)
        .expect("the split should report resource stats")
        .input_memory_bytes;
    assert!(
        full_split_input_memory_bytes < first_input_memory_bytes,
        "a full-split predicate-cache hit should not warm the predicate posting lists"
    );

    let different_predicate_request = SearchRequest {
        index_id_patterns: vec!["negative-cache-ts-index".to_string()],
        query_ast: qast_json_helper("0", &["body"]),
        start_timestamp: Some(start_timestamp - 10),
        end_timestamp: Some(start_timestamp + 20),
        max_hits: 10,
        ..Default::default()
    };
    let mut different_rewritten_request = different_predicate_request.clone();
    leaf::rewrite_request(
        &mut different_rewritten_request,
        &splits[0],
        doc_mapper.timestamp_field_name(),
    );
    let different_rewritten_ast: QueryAst =
        serde_json::from_str(&different_rewritten_request.query_ast).unwrap();
    let different_predicate_ast = time_bounded_cached_predicate(&different_rewritten_ast, "ts")
        .expect("a full-split time range should install a cached predicate");
    let different_predicate_key = serde_json::to_string(&different_predicate_ast).unwrap();

    let different_predicate_response = single_doc_mapping_leaf_search(
        searcher_context.clone(),
        std::sync::Arc::new(different_predicate_request),
        test_sandbox.storage(),
        splits.clone(),
        doc_mapper.clone(),
    )
    .await
    .unwrap();
    assert_eq!(different_predicate_response.num_hits, 1);
    let (_segment_id, different_hits) = searcher_context
        .predicate_cache
        .get(split_id, different_predicate_key)
        .await
        .expect("a different predicate should populate a separate entry");
    assert_eq!(different_hits.size_hint(), 1);

    let different_partial_request = SearchRequest {
        index_id_patterns: vec!["negative-cache-ts-index".to_string()],
        query_ast: qast_json_helper("0", &["body"]),
        start_timestamp: Some(start_timestamp),
        end_timestamp: Some(start_timestamp + 2),
        max_hits: 10,
        ..Default::default()
    };
    let different_partial_response = single_doc_mapping_leaf_search(
        searcher_context,
        std::sync::Arc::new(different_partial_request),
        storage,
        splits,
        doc_mapper,
    )
    .await
    .unwrap();
    assert_eq!(different_partial_response.num_hits, 1);

    test_sandbox.assert_quit().await;
}

#[tokio::test]
async fn test_negative_cache_short_circuits_across_time_windows() {
    // A per-term absence does not depend on the time window: the required term
    // `body:info` is unaffected by the timestamp range folded into the query AST, so an
    // absence proven for any window short-circuits the same term over every other window.
    let (test_sandbox, searcher_context, storage, splits, doc_mapper, start_timestamp) =
        negative_cache_ts_test_setup().await;
    let split_id = splits[0].split_id.clone();

    // `info` genuinely matches every indexed document. Seed its absence as if proven for
    // some other window (the segment id is irrelevant for an empty result).
    let key = term_absence_key_for(&doc_mapper, "body", "info");
    let segment_id =
        tantivy::index::SegmentId::from_uuid_string("1686a000d4f7a91939d0e71df1646d7a").unwrap();
    searcher_context.predicate_cache.put(
        split_id,
        key,
        segment_id,
        HitSet::empty(),
        std::time::Duration::ZERO,
    );

    // Query a specific, different window: despite `info` matching, the seeded absence
    // short-circuits the search.
    let query_window = SearchRequest {
        index_id_patterns: vec!["negative-cache-ts-index".to_string()],
        query_ast: qast_json_helper("info", &["body"]),
        start_timestamp: Some(start_timestamp + 4),
        end_timestamp: Some(start_timestamp + 9),
        max_hits: 10,
        ..Default::default()
    };
    let response = single_doc_mapping_leaf_search(
        searcher_context.clone(),
        std::sync::Arc::new(query_window),
        storage,
        splits,
        doc_mapper,
    )
    .await
    .unwrap();
    assert_eq!(response.num_hits, 0);

    test_sandbox.assert_quit().await;
}

#[tokio::test]
async fn test_deferred_collector_fast_field_warmup() {
    let (test_sandbox, _, storage, splits, doc_mapper, start_timestamp) =
        negative_cache_ts_test_setup().await;
    let histogram_agg = serde_json::json!({
        "ts_hist": {
            "date_histogram": {
                "field": "ts",
                "fixed_interval": "1s"
            }
        }
    })
    .to_string();
    let sort_by_ts = vec![SortField {
        field_name: "ts".to_string(),
        sort_order: SortOrder::Desc as i32,
        sort_datetime_format: None,
    }];

    let time_bounds = [
        (Some(start_timestamp - 10), Some(start_timestamp + 20)),
        (None, None),
    ];

    for (start_ts, end_ts) in time_bounds {
        let mut baselines = std::collections::HashMap::new();
        for query_str in ["0 AND 1", "info AND 0"] {
            let baseline_req = SearchRequest {
                index_id_patterns: vec!["negative-cache-ts-index".to_string()],
                query_ast: qast_json_helper(query_str, &["body"]),
                start_timestamp: start_ts,
                end_timestamp: end_ts,
                max_hits: 0,
                ..Default::default()
            };
            let baseline_resp = single_doc_mapping_leaf_search(
                std::sync::Arc::new(SearcherContext::for_test()),
                std::sync::Arc::new(baseline_req),
                storage.clone(),
                splits.clone(),
                doc_mapper.clone(),
            )
            .await
            .unwrap();
            let baseline_mem = baseline_resp
                .resource_stats
                .as_ref()
                .and_then(|stats| stats.split_resources_sum)
                .unwrap()
                .input_memory_bytes;
            baselines.insert(query_str, baseline_mem);
        }

        let cases = [
            (
                "0 AND 1",
                0u64,
                Some(histogram_agg.clone()),
                vec![],
                0u64,
                false,
            ),
            (
                "info AND 0",
                0u64,
                Some(histogram_agg.clone()),
                vec![],
                1u64,
                true,
            ),
            ("0 AND 1", 5u64, None, sort_by_ts.clone(), 0u64, false),
            ("info AND 0", 5u64, None, sort_by_ts.clone(), 1u64, true),
        ];

        for (
            query_str,
            max_hits,
            aggregation_request,
            sort_fields,
            expected_hits,
            expect_more_mem,
        ) in cases
        {
            let has_agg = aggregation_request.is_some();
            let req = SearchRequest {
                index_id_patterns: vec!["negative-cache-ts-index".to_string()],
                query_ast: qast_json_helper(query_str, &["body"]),
                start_timestamp: start_ts,
                end_timestamp: end_ts,
                max_hits,
                aggregation_request,
                sort_fields,
                ..Default::default()
            };
            let resp = single_doc_mapping_leaf_search(
                std::sync::Arc::new(SearcherContext::for_test()),
                std::sync::Arc::new(req),
                storage.clone(),
                splits.clone(),
                doc_mapper.clone(),
            )
            .await
            .unwrap();
            assert_eq!(resp.num_hits, expected_hits, "query={query_str}");
            assert_eq!(
                resp.partial_hits.len() as u64,
                if max_hits > 0 { expected_hits } else { 0 },
                "query={query_str}"
            );
            if has_agg {
                let agg_bytes = resp
                    .intermediate_aggregation_result
                    .as_ref()
                    .expect("aggregation response should be present");
                let empty_agg_bytes = postcard::to_stdvec(
                    &tantivy::aggregation::intermediate_agg_result::IntermediateAggregationResults::default(),
                )
                .unwrap();
                assert_eq!(
                    agg_bytes == &empty_agg_bytes,
                    expected_hits == 0,
                    "query={query_str}"
                );
            }
            let baseline_mem = baselines[query_str];
            let mem = resp
                .resource_stats
                .as_ref()
                .and_then(|stats| stats.split_resources_sum)
                .unwrap()
                .input_memory_bytes;
            if expect_more_mem {
                assert!(
                    mem > baseline_mem,
                    "query={query_str} mem={mem} baseline={baseline_mem}"
                );
            } else {
                assert_eq!(mem, baseline_mem, "query={query_str}");
            }
        }
    }

    test_sandbox.assert_quit().await;
}

#[tokio::test]
async fn test_deferred_warmup_preserves_terms_min_doc_count_zero() {
    let doc_mapping_yaml = r#"
        field_mappings:
          - name: body
            type: text
          - name: color
            type: text
            tokenizer: raw
            fast: true
    "#;
    let test_sandbox = TestSandbox::create(
        "terms-zero-min-doc-count",
        doc_mapping_yaml,
        "{}",
        &["body"],
    )
    .await
    .unwrap();
    test_sandbox
        .add_documents(vec![
            json!({"body": "alpha x", "color": "blue"}),
            json!({"body": "beta y", "color": "green"}),
        ])
        .await
        .unwrap();
    let metastore = test_sandbox.metastore();
    let splits: Vec<SplitIdAndFooterOffsets> =
        list_all_splits(vec![test_sandbox.index_uid()], &metastore)
            .await
            .unwrap()
            .iter()
            .map(extract_split_and_footer_offsets)
            .collect();
    let terms_agg = serde_json::json!({
        "colors": {
            "terms": {
                "field": "color",
                "min_doc_count": 0
            }
        }
    })
    .to_string();
    let req = SearchRequest {
        index_id_patterns: vec!["terms-zero-min-doc-count".to_string()],
        query_ast: qast_json_helper("alpha AND beta", &["body"]),
        max_hits: 0,
        aggregation_request: Some(terms_agg.clone()),
        ..Default::default()
    };
    let resp = single_doc_mapping_leaf_search(
        std::sync::Arc::new(SearcherContext::for_test()),
        std::sync::Arc::new(req),
        test_sandbox.storage(),
        splits,
        test_sandbox.doc_mapper(),
    )
    .await
    .unwrap();
    assert_eq!(resp.num_hits, 0);
    let agg_bytes = resp
        .intermediate_aggregation_result
        .as_ref()
        .expect("aggregation response should be present");
    let intermediate: tantivy::aggregation::intermediate_agg_result::IntermediateAggregationResults =
        postcard::from_bytes(agg_bytes).unwrap();
    let agg_req: tantivy::aggregation::agg_req::Aggregations =
        serde_json::from_str(&terms_agg).unwrap();
    let final_res = intermediate
        .into_final_result(agg_req, Default::default())
        .unwrap();
    let final_json = serde_json::to_value(final_res).unwrap();
    let buckets = final_json["colors"]["buckets"].as_array().unwrap();
    let mut keys: Vec<(&str, u64)> = buckets
        .iter()
        .map(|bucket| {
            (
                bucket["key"].as_str().unwrap(),
                bucket["doc_count"].as_u64().unwrap(),
            )
        })
        .collect();
    keys.sort_unstable();
    assert_eq!(keys, vec![("blue", 0), ("green", 0)]);

    test_sandbox.assert_quit().await;
}

#[test]
fn test_global_doc_address_ser_deser() {
    let doc_address = GlobalDocAddress {
        split: "split_id".to_string(),
        doc_addr: DocAddress {
            segment_ord: 0,
            doc_id: 123456,
        },
    };
    let doc_address_string = doc_address.to_string();
    let doc_address_deser: GlobalDocAddress = doc_address_string.parse().unwrap();
    assert_eq!(doc_address_deser, doc_address);
}
