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

use std::collections::HashMap;
use std::str::from_utf8;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use elasticsearch_dsl::search::Hit as ElasticHit;
use elasticsearch_dsl::{HitsMetadata, ShardStatistics, Source, TotalHits, TotalHitsRelation};
use futures_util::StreamExt;
use itertools::Itertools;
use quickwit_cluster::Cluster;
use quickwit_common::truncate_str;
use quickwit_config::{NodeConfig, validate_index_id_pattern};
use quickwit_index_management::IndexService;
use quickwit_metastore::*;
use quickwit_proto::metastore::{IndexMetadataRequest, MetastoreService, MetastoreServiceClient};
use quickwit_proto::search::{
    CountHits, ListFieldsResponse, PartialHit, ScrollRequest, SearchResponse, SortByValue,
    SortDatetimeFormat,
};
use quickwit_proto::types::IndexUid;
use quickwit_query::BooleanOperand;
use quickwit_query::query_ast::{BoolQuery, QueryAst, UserInputQuery};
use quickwit_search::{
    AggregationResults, SearchError, SearchService, list_all_splits, resolve_index_patterns,
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use warp::hyper::StatusCode;
use warp::reply::with_status;
use warp::{Filter, Rejection};

use super::filter::{
    elastic_aliases_filter, elastic_cat_indices_filter, elastic_cluster_health_filter,
    elastic_cluster_info_filter, elastic_delete_index_filter, elastic_delete_scroll_filter,
    elastic_field_capabilities_filter, elastic_index_cat_indices_filter,
    elastic_index_count_filter, elastic_index_field_capabilities_filter,
    elastic_index_mapping_filter, elastic_index_search_filter, elastic_index_stats_filter,
    elastic_multi_search_filter, elastic_nodes_filter, elastic_resolve_index_filter,
    elastic_scroll_filter, elastic_search_shards_filter, elastic_stats_filter,
    elasticsearch_filter,
};
use super::model::{
    CatIndexQueryParams, DeleteQueryParams, ElasticsearchCatIndexResponse, ElasticsearchError,
    ElasticsearchResolveIndexEntryResponse, ElasticsearchResolveIndexResponse,
    ElasticsearchResponse, ElasticsearchStatsResponse, FieldCapabilityQueryParams,
    FieldCapabilityRequestBody, FieldCapabilityResponse, IndexMappingQueryParams,
    MultiSearchHeader, MultiSearchQueryParams, MultiSearchResponse, MultiSearchSingleResponse,
    ScrollQueryParams, SearchBody, SearchQueryParams, SearchQueryParamsCount, StatsResponseEntry,
    build_list_field_request_for_es_api, convert_to_es_field_capabilities_response,
};
use super::{TrackTotalHits, make_elastic_api_response};
use crate::elasticsearch_api::model::ElasticsearchMappingsResponse;
use crate::format::BodyFormat;
use crate::rest::recover_fn;
use crate::rest_api_response::{RestApiError, RestApiResponse};
use crate::{BuildInfo, with_arg};

pub(crate) fn es_compat_cluster_info(
    config: Arc<NodeConfig>,
    build_info: &'static BuildInfo,
) -> Value {
    json!({
        "name" : config.node_id,
        "cluster_name" : config.cluster_id,
        "cluster_uuid" : config.cluster_id,
        "tagline" : "You Know, for Search",
        "version" : {
            "distribution" : "quickwit",
            "number" : "7.17.0",
            "build_hash" : build_info.commit_hash,
            "build_date" : build_info.build_date,
            "build_snapshot" : false,
            "lucene_version" : "8.11.1",
            "minimum_wire_compatibility_version" : "6.8.0",
            "minimum_index_compatibility_version" : "6.0.0-beta1",
        }
    })
}

/// Elastic compatible cluster info handler.
pub fn es_compat_cluster_info_handler(
    node_config: Arc<NodeConfig>,
    build_info: &'static BuildInfo,
) -> impl Filter<Extract = (impl warp::Reply,), Error = Rejection> + Clone {
    elastic_cluster_info_filter()
        .and(with_arg(node_config.clone()))
        .and(with_arg(build_info))
        .then(
            |config: Arc<NodeConfig>, build_info: &'static BuildInfo| async move {
                warp::reply::json(&es_compat_cluster_info(config, build_info))
            },
        )
        .boxed()
}

pub(crate) fn es_compat_nodes_info(config: Arc<NodeConfig>) -> Value {
    let advertise_addr = std::net::SocketAddr::new(
        config.grpc_advertise_addr.ip(),
        config.rest_config.listen_addr.port(),
    );
    json!({
        "nodes": {
            config.node_id.as_str(): {
                "roles": ["data", "ingest"],
                "http": {
                    "publish_address": advertise_addr.to_string()
                }
            }
        }
    })
}

/// GET _elastic/_nodes/http
pub fn es_compat_nodes_handler(
    node_config: Arc<NodeConfig>,
) -> impl Filter<Extract = (impl warp::Reply,), Error = Rejection> + Clone {
    elastic_nodes_filter()
        .and(with_arg(node_config))
        .then(|config: Arc<NodeConfig>| async move {
            warp::reply::json(&es_compat_nodes_info(config))
        })
        .boxed()
}

pub(crate) fn es_compat_search_shards(index_id: String, config: Arc<NodeConfig>) -> Value {
    json!({
        "shards": [[{
            "index": index_id,
            "shard": 0,
            "primary": true,
            "node": config.node_id.as_str()
        }]]
    })
}

/// GET _elastic/{index}/_search_shards
pub fn es_compat_search_shards_handler(
    node_config: Arc<NodeConfig>,
) -> impl Filter<Extract = (impl warp::Reply,), Error = Rejection> + Clone {
    elastic_search_shards_filter()
        .and(with_arg(node_config))
        .then(|index_id: String, config: Arc<NodeConfig>| async move {
            warp::reply::json(&es_compat_search_shards(index_id, config))
        })
        .boxed()
}

pub(crate) fn es_compat_aliases() -> Value {
    Value::Object(Map::new())
}

/// GET _elastic/_aliases
pub fn es_compat_aliases_handler()
-> impl Filter<Extract = (impl warp::Reply,), Error = Rejection> + Clone {
    elastic_aliases_filter()
        .then(|| async { Ok(es_compat_aliases()) })
        .map(|result| make_elastic_api_response(result, BodyFormat::default()))
        .recover(recover_fn)
        .boxed()
}

/// GET _elastic/{index}/_mapping or _elastic/{index}/_mappings
pub fn es_compat_index_mapping_handler(
    metastore: MetastoreServiceClient,
    search_service: Arc<dyn SearchService>,
) -> impl Filter<Extract = (impl warp::Reply,), Error = Rejection> + Clone {
    elastic_index_mapping_filter()
        .and(with_arg(metastore))
        .and(with_arg(search_service))
        .then(es_compat_index_mapping)
        .map(|result| make_elastic_api_response(result, BodyFormat::default()))
        .recover(recover_fn)
}

async fn get_index_metadata(
    index_id: String,
    metastore: MetastoreServiceClient,
) -> Result<IndexMetadata, SearchError> {
    let index_metadata_request = IndexMetadataRequest::for_index_id(index_id);
    let index_metadata = MetastoreService::index_metadata(&metastore, index_metadata_request)
        .await?
        .deserialize_index_metadata()?;
    Ok(index_metadata)
}

/// `_mapping(s)` handler. Pushes `field_patterns`, `start_timestamp`, and
/// `end_timestamp` down to `root_list_fields` so splits can be pruned and
/// dynamic fields filtered at the leaves.
pub(crate) async fn es_compat_index_mapping(
    index_id: String,
    params: IndexMappingQueryParams,
    metastore: MetastoreServiceClient,
    search_service: Arc<dyn SearchService>,
) -> Result<ElasticsearchMappingsResponse, ElasticsearchError> {
    let indexes_metadata = if index_id.contains('*') || index_id.contains(',') {
        let patterns: Vec<String> = index_id.split(',').map(|s| s.trim().to_string()).collect();
        resolve_index_patterns(&patterns, &metastore).await?
    } else {
        vec![get_index_metadata(index_id.clone(), metastore).await?]
    };
    let index_id_patterns: Vec<String> = indexes_metadata
        .iter()
        .map(|m| m.index_id().to_string())
        .collect();

    let list_fields_request = quickwit_proto::search::ListFieldsRequest {
        index_id_patterns,
        field_patterns: params.field_patterns(),
        start_timestamp: params.start_timestamp,
        end_timestamp: params.end_timestamp,
        query_ast: None,
        limit: None,
    };
    let list_fields_response = match search_service.root_list_fields(list_fields_request).await {
        Ok(response) => Some(response),
        // Bad field pattern supplied by the caller — surface as 400.
        Err(err @ SearchError::InvalidArgument(_)) => {
            return Err(ElasticsearchError::from(err));
        }
        // Infrastructure / timeout failures degrade gracefully.
        Err(_) => None,
    };
    let response = ElasticsearchMappingsResponse::from_doc_mapping(
        indexes_metadata,
        list_fields_response.as_ref(),
    );
    Ok(response)
}

/// GET or POST _elastic/_search
pub fn es_compat_search_handler(
    _search_service: Arc<dyn SearchService>,
) -> impl Filter<Extract = (impl warp::Reply,), Error = Rejection> + Clone {
    elasticsearch_filter()
        .then(|_params: SearchQueryParams| async move {
            // TODO
            let api_error = RestApiError {
                status_code: StatusCode::NOT_IMPLEMENTED,
                message: "_elastic/_search is not supported yet. Please try the index search \
                          endpoint (_elastic/{index}/search)"
                    .to_string(),
            };
            RestApiResponse::new::<(), _>(
                &Err(api_error),
                StatusCode::NOT_IMPLEMENTED,
                BodyFormat::default(),
            )
        })
        .recover(recover_fn)
}

/// GET or POST _elastic/{index}/_field_caps
pub fn es_compat_index_field_capabilities_handler(
    search_service: Arc<dyn SearchService>,
) -> impl Filter<Extract = (impl warp::Reply,), Error = Rejection> + Clone {
    elastic_index_field_capabilities_filter()
        .or(elastic_field_capabilities_filter())
        .unify()
        .and(with_arg(search_service))
        .then(es_compat_index_field_capabilities)
        .map(|result| make_elastic_api_response(result, BodyFormat::default()))
        .recover(recover_fn)
}

/// DELETE _elastic/{index}
pub fn es_compat_delete_index_handler(
    index_service: IndexService,
) -> impl Filter<Extract = (impl warp::Reply,), Error = Rejection> + Clone {
    elastic_delete_index_filter()
        .and(with_arg(index_service))
        .then(es_compat_delete_index)
        .map(|result| make_elastic_api_response(result, BodyFormat::default()))
        .boxed()
}

/// GET _elastic/_stats
pub fn es_compat_stats_handler(
    metastore_service: MetastoreServiceClient,
) -> impl Filter<Extract = (impl warp::Reply,), Error = Rejection> + Clone {
    elastic_stats_filter()
        .and(with_arg(metastore_service))
        .then(es_compat_stats)
        .map(|result| make_elastic_api_response(result, BodyFormat::default()))
        .recover(recover_fn)
        .boxed()
}

/// Check if the parameter is a known query parameter to reject
fn is_unsupported_qp(param: &str) -> bool {
    ["wait_for_status", "timeout", "level"].contains(&param)
}

/// GET _elastic/_cluster/health
pub fn es_compat_cluster_health_handler(
    cluster: Cluster,
) -> impl Filter<Extract = (impl warp::Reply,), Error = Rejection> + Clone {
    elastic_cluster_health_filter()
        .and(warp::query::<HashMap<String, String>>())
        .and(with_arg(cluster))
        .then(es_compat_cluster_health)
        .recover(recover_fn)
}

#[utoipa::path(
    get,
    tag = "Node Health",
    path = "/_elastic/_cluster/health",
    responses(
        (status = 200, description = "The cluster is healthy.", body = bool),
        (status = 503, description = "The cluster is unhealthy.", body = bool),
    ),
)]
pub(crate) async fn es_compat_cluster_health_check(cluster: &Cluster) -> (Value, StatusCode) {
    let is_ready = cluster.is_self_node_ready().await;
    if is_ready {
        (json!({"status": "green"}), StatusCode::OK)
    } else {
        (json!({"status": "red"}), StatusCode::SERVICE_UNAVAILABLE)
    }
}

/// Get Node Liveliness
async fn es_compat_cluster_health(
    query_params: HashMap<String, String>,
    cluster: Cluster,
) -> impl warp::Reply {
    if let Some(invalid_param) = query_params.keys().find(|key| is_unsupported_qp(key)) {
        let error_body = warp::reply::json(&json!({
            "error": "Unsupported parameter.",
            "param": invalid_param
        }));
        return with_status(error_body, StatusCode::BAD_REQUEST);
    }
    let (body, status) = es_compat_cluster_health_check(&cluster).await;
    with_status(warp::reply::json(&body), status)
}

/// GET _elastic/{index}/_stats
pub fn es_compat_index_stats_handler(
    metastore_service: MetastoreServiceClient,
) -> impl Filter<Extract = (impl warp::Reply,), Error = Rejection> + Clone {
    elastic_index_stats_filter()
        .and(with_arg(metastore_service))
        .then(es_compat_index_stats)
        .map(|result| make_elastic_api_response(result, BodyFormat::default()))
        .recover(recover_fn)
        .boxed()
}

/// GET _elastic/_cat/indices
pub fn es_compat_cat_indices_handler(
    metastore_service: MetastoreServiceClient,
) -> impl Filter<Extract = (impl warp::Reply,), Error = Rejection> + Clone {
    elastic_cat_indices_filter()
        .and(with_arg(metastore_service))
        .then(es_compat_cat_indices)
        .map(|result| make_elastic_api_response(result, BodyFormat::default()))
        .recover(recover_fn)
        .boxed()
}

/// GET _elastic/_cat/indices/{index}
pub fn es_compat_index_cat_indices_handler(
    metastore_service: MetastoreServiceClient,
) -> impl Filter<Extract = (impl warp::Reply,), Error = Rejection> + Clone {
    elastic_index_cat_indices_filter()
        .and(with_arg(metastore_service))
        .then(es_compat_index_cat_indices)
        .map(|result| make_elastic_api_response(result, BodyFormat::default()))
        .recover(recover_fn)
        .boxed()
}

/// GET  _elastic/_resolve/index/{index}
pub fn es_compat_resolve_index_handler(
    metastore_service: MetastoreServiceClient,
) -> impl Filter<Extract = (impl warp::Reply,), Error = Rejection> + Clone {
    elastic_resolve_index_filter()
        .and(with_arg(metastore_service))
        .then(es_compat_resolve_index)
        .map(|result| make_elastic_api_response(result, BodyFormat::default()))
        .boxed()
}

/// GET or POST _elastic/{index}/_search
pub fn es_compat_index_search_handler(
    search_service: Arc<dyn SearchService>,
) -> impl Filter<Extract = (impl warp::Reply,), Error = Rejection> + Clone {
    elastic_index_search_filter()
        .and(with_arg(search_service))
        .then(es_compat_index_search_with_source)
        .map(|result| make_elastic_api_response(result, BodyFormat::default()))
        .recover(recover_fn)
        .boxed()
}

/// GET or POST _elastic/{index}/_count
pub fn es_compat_index_count_handler(
    search_service: Arc<dyn SearchService>,
) -> impl Filter<Extract = (impl warp::Reply,), Error = Rejection> + Clone {
    elastic_index_count_filter()
        .and(with_arg(search_service))
        .then(es_compat_index_count)
        .map(|result| make_elastic_api_response(result, BodyFormat::default()))
        .recover(recover_fn)
        .boxed()
}

/// POST _elastic/_msearch
pub fn es_compat_index_multi_search_handler(
    search_service: Arc<dyn SearchService>,
) -> impl Filter<Extract = (impl warp::Reply,), Error = Rejection> + Clone {
    elastic_multi_search_filter()
        .and(with_arg(search_service))
        .then(es_compat_index_multi_search_with_source)
        .map(|result: Result<MultiSearchResponse, ElasticsearchError>| {
            let status_code = match &result {
                Ok(_) => StatusCode::OK,
                Err(err) => err.status,
            };
            RestApiResponse::new(&result, status_code, BodyFormat::default())
        })
        .recover(recover_fn)
        .boxed()
}

/// GET or POST _elastic/_search/scroll
pub fn es_compat_scroll_handler(
    search_service: Arc<dyn SearchService>,
) -> impl Filter<Extract = (impl warp::Reply,), Error = Rejection> + Clone {
    elastic_scroll_filter()
        .and(with_arg(search_service))
        .then(es_scroll)
        .map(|result| make_elastic_api_response(result, BodyFormat::default()))
        .recover(recover_fn)
        .boxed()
}

pub(crate) fn es_compat_delete_scroll() -> Value {
    json!({
        "succeeded": true,
        "num_freed": 0
    })
}

/// DELETE _elastic/_search/scroll
///
/// Clears a scroll context. Quickwit manages scroll lifetime via TTL,
/// so this is a no-op that returns success.
pub fn es_compat_delete_scroll_handler()
-> impl Filter<Extract = (impl warp::Reply,), Error = Rejection> + Clone {
    elastic_delete_scroll_filter()
        .then(|| async { Ok::<_, ElasticsearchError>(es_compat_delete_scroll()) })
        .map(|result| make_elastic_api_response(result, BodyFormat::default()))
        .recover(recover_fn)
        .boxed()
}

fn build_request_for_es_api(
    index_id_patterns: Vec<String>,
    search_params: SearchQueryParams,
    search_body: SearchBody,
    query_source: Option<String>,
) -> Result<(quickwit_proto::search::SearchRequest, bool), ElasticsearchError> {
    let default_operator = search_params.default_operator.unwrap_or(BooleanOperand::Or);
    // The query string, if present, takes priority over what can be in the request
    // body.
    let mut query_ast = if let Some(q) = &search_params.q {
        let user_text_query = UserInputQuery {
            user_text: q.to_string(),
            default_fields: None,
            default_operator,
            lenient: false,
        };
        user_text_query.into()
    } else if let Some(query_dsl) = search_body.query {
        query_dsl
            .try_into()
            .map_err(|err: anyhow::Error| SearchError::InvalidQuery(err.to_string()))?
    } else {
        QueryAst::MatchAll
    };

    if let Some(extra_filters) = &search_params.extra_filters {
        let queries: Vec<QueryAst> = extra_filters
            .iter()
            .map(|query| {
                let user_text_query = UserInputQuery {
                    user_text: query.to_string(),
                    default_fields: None,
                    default_operator,
                    lenient: false,
                };
                QueryAst::UserInput(user_text_query)
            })
            .collect();

        query_ast = QueryAst::Bool(BoolQuery {
            must: vec![query_ast],
            must_not: Vec::new(),
            should: Vec::new(),
            filter: queries,
            minimum_should_match: None,
        });
    }

    let aggregation_request: Option<String> = if search_body.aggs.is_empty() {
        None
    } else {
        serde_json::to_string(&search_body.aggs).ok()
    };

    let max_hits = search_params.size.or(search_body.size).unwrap_or(10);
    let start_offset = search_params.from.or(search_body.from).unwrap_or(0);
    let ignore_missing_indexes = search_params.ignore_unavailable.unwrap_or(false);
    let count_hits = match search_params
        .track_total_hits
        .or(search_body.track_total_hits)
    {
        None => CountHits::Underestimate,
        Some(TrackTotalHits::Track(false)) => CountHits::Underestimate,
        Some(TrackTotalHits::Count(count)) if count <= max_hits as i64 => CountHits::Underestimate,
        Some(TrackTotalHits::Track(true) | TrackTotalHits::Count(_)) => CountHits::CountAll,
    }
    .into();

    let sort_fields: Vec<quickwit_proto::search::SortField> = search_params
        .sort_fields()?
        .or_else(|| search_body.sort.clone())
        .unwrap_or_default()
        .iter()
        .map(|sort_field| quickwit_proto::search::SortField {
            field_name: sort_field.field.to_string(),
            sort_order: sort_field.order as i32,
            sort_datetime_format: sort_field
                .date_format
                .clone()
                .map(|date_format| SortDatetimeFormat::from(date_format) as i32),
        })
        .take_while_inclusive(|sort_field| !is_doc_field(sort_field))
        .collect();
    if sort_fields.len() >= 3 {
        return Err(ElasticsearchError::from(SearchError::InvalidArgument(
            format!("only up to two sort fields supported at the moment. got {sort_fields:?}"),
        )));
    }

    let scroll_duration: Option<Duration> = search_params.parse_scroll_ttl()?;
    let scroll_ttl_secs: Option<u32> = scroll_duration.map(|duration| duration.as_secs() as u32);

    let has_doc_id_field = sort_fields.iter().any(is_doc_field);
    let search_after = partial_hit_from_search_after_param(search_body.search_after, &sort_fields)?;

    Ok((
        quickwit_proto::search::SearchRequest {
            index_id_patterns,
            query_ast: serde_json::to_string(&query_ast).expect("Failed to serialize QueryAst"),
            max_hits,
            start_offset,
            aggregation_request,
            sort_fields,
            start_timestamp: None,
            end_timestamp: None,
            snippet_fields: Vec::new(),
            scroll_ttl_secs,
            search_after,
            count_hits,
            ignore_missing_indexes,
            skip_aggregation_finalization: false,
            query_source: query_source.unwrap_or_default(),
            ..Default::default()
        },
        has_doc_id_field,
    ))
}

fn is_doc_field(field: &quickwit_proto::search::SortField) -> bool {
    field.field_name == "_shard_doc" || field.field_name == "_doc"
}

fn partial_hit_from_search_after_param(
    search_after: Vec<serde_json::Value>,
    sort_order: &[quickwit_proto::search::SortField],
) -> Result<Option<PartialHit>, ElasticsearchError> {
    if search_after.is_empty() {
        return Ok(None);
    }
    if search_after.len() != sort_order.len() {
        return Err(ElasticsearchError::new(
            StatusCode::BAD_REQUEST,
            "sort and search_after are of different length".to_string(),
            None,
        ));
    }
    let mut parsed_search_after = PartialHit::default();
    for (value, field) in search_after.into_iter().zip(sort_order) {
        if is_doc_field(field) {
            if let Some(value_str) = value.as_str() {
                let address: quickwit_search::GlobalDocAddress =
                    value_str.parse().map_err(|_| {
                        ElasticsearchError::new(
                            StatusCode::BAD_REQUEST,
                            "invalid search_after doc id, must be of form \
                             `{split_id}:{segment_id: u32}:{doc_id: u32}`"
                                .to_string(),
                            None,
                        )
                    })?;
                parsed_search_after.split_id = address.split;
                parsed_search_after.segment_ord = address.doc_addr.segment_ord;
                parsed_search_after.doc_id = address.doc_addr.doc_id;
                return Ok(Some(parsed_search_after));
            } else {
                return Err(ElasticsearchError::new(
                    StatusCode::BAD_REQUEST,
                    "search_after doc id must be of string type".to_string(),
                    None,
                ));
            }
        } else {
            let value = SortByValue::try_from_json(value).ok_or_else(|| {
                ElasticsearchError::new(
                    StatusCode::BAD_REQUEST,
                    "invalid search_after field value, expect bool, number or string".to_string(),
                    None,
                )
            })?;
            // TODO make cleaner once we support Vec
            if parsed_search_after.sort_value.is_none() {
                parsed_search_after.sort_value = Some(value);
            } else {
                parsed_search_after.sort_value2 = Some(value);
            }
        }
    }
    Ok(Some(parsed_search_after))
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct ElasticsearchCountResponse {
    pub(crate) count: u64,
}

pub(crate) async fn es_compat_index_count(
    index_id_patterns: Vec<String>,
    search_params: SearchQueryParamsCount,
    search_body: SearchBody,
    search_service: Arc<dyn SearchService>,
) -> Result<ElasticsearchCountResponse, ElasticsearchError> {
    let mut search_params: SearchQueryParams = search_params.into();
    search_params.track_total_hits = Some(TrackTotalHits::Track(true));
    let (search_request, _append_shard_doc) =
        build_request_for_es_api(index_id_patterns, search_params, search_body, None)?;
    let search_response: SearchResponse = search_service.root_search(search_request).await?;
    let search_response_rest: ElasticsearchCountResponse = ElasticsearchCountResponse {
        count: search_response.num_hits,
    };
    Ok(search_response_rest)
}

#[allow(dead_code)]
pub(crate) async fn es_compat_index_search(
    index_id_patterns: Vec<String>,
    search_params: SearchQueryParams,
    search_body: SearchBody,
    search_service: Arc<dyn SearchService>,
) -> Result<ElasticsearchResponse, ElasticsearchError> {
    es_compat_index_search_with_source(
        index_id_patterns,
        search_params,
        search_body,
        None,
        search_service,
    )
    .await
}

async fn es_compat_index_search_with_source(
    index_id_patterns: Vec<String>,
    search_params: SearchQueryParams,
    search_body: SearchBody,
    query_source: Option<String>,
    search_service: Arc<dyn SearchService>,
) -> Result<ElasticsearchResponse, ElasticsearchError> {
    if search_params.scroll.is_some() && !search_params.allow_partial_search_results() {
        return Err(ElasticsearchError::from(SearchError::InvalidArgument(
            "Quickwit only supports scroll API with allow_partial_search_results set to true"
                .to_string(),
        )));
    }
    let _source_excludes = search_params._source_excludes.clone();
    let _source_includes = search_params._source_includes.clone();
    let start_instant = Instant::now();
    let allow_partial_search_results = search_params.allow_partial_search_results();
    let (search_request, append_shard_doc) =
        build_request_for_es_api(index_id_patterns, search_params, search_body, query_source)?;
    let search_response: SearchResponse = search_service.root_search(search_request).await?;
    let elapsed = start_instant.elapsed();
    let mut search_response_rest: ElasticsearchResponse = convert_to_es_search_response(
        search_response,
        append_shard_doc,
        _source_excludes,
        _source_includes,
        allow_partial_search_results,
    )?;
    search_response_rest.took = elapsed.as_millis() as u32;
    Ok(search_response_rest)
}

/// Returns JSON in the format:
///
/// {
///   "acknowledged": true
/// }
#[derive(Clone, Serialize, Deserialize, Debug)]
pub struct ElasticsearchDeleteResponse {
    pub acknowledged: bool,
}

async fn es_compat_delete_index(
    index_id_patterns: Vec<String>,
    query_params: DeleteQueryParams,
    index_service: IndexService,
) -> Result<ElasticsearchDeleteResponse, ElasticsearchError> {
    index_service
        .delete_indexes(
            index_id_patterns,
            query_params.ignore_unavailable.unwrap_or_default(),
            false,
        )
        .await?;
    Ok(ElasticsearchDeleteResponse { acknowledged: true })
}

async fn es_compat_stats(
    metastore: MetastoreServiceClient,
) -> Result<ElasticsearchStatsResponse, ElasticsearchError> {
    es_compat_index_stats(vec!["*".to_string()], metastore).await
}

pub(crate) async fn es_compat_index_stats(
    index_id_patterns: Vec<String>,
    metastore: MetastoreServiceClient,
) -> Result<ElasticsearchStatsResponse, ElasticsearchError> {
    let indexes_metadata = resolve_index_patterns(&index_id_patterns, &metastore).await?;

    // Index uid to index id mapping
    let index_uid_to_index_id: HashMap<IndexUid, String> = indexes_metadata
        .iter()
        .map(|metadata| (metadata.index_uid.clone(), metadata.index_id().to_owned()))
        .collect();

    let index_uids = indexes_metadata
        .into_iter()
        .map(|index_metadata| index_metadata.index_uid)
        .collect_vec();
    // calling into the search module is not necessary, but reuses established patterns
    let splits_metadata = list_all_splits(index_uids, &metastore).await?;

    let search_response_rest: ElasticsearchStatsResponse =
        convert_to_es_stats_response(index_uid_to_index_id, splits_metadata);

    Ok(search_response_rest)
}

pub(crate) async fn es_compat_cat_indices(
    query_params: CatIndexQueryParams,
    metastore: MetastoreServiceClient,
) -> Result<Vec<serde_json::Value>, ElasticsearchError> {
    es_compat_index_cat_indices(vec!["*".to_string()], query_params, metastore).await
}

pub(crate) async fn es_compat_index_cat_indices(
    index_id_patterns: Vec<String>,
    query_params: CatIndexQueryParams,
    metastore: MetastoreServiceClient,
) -> Result<Vec<serde_json::Value>, ElasticsearchError> {
    query_params.validate()?;
    let indexes_metadata = resolve_index_patterns(&index_id_patterns, &metastore).await?;
    let mut index_id_to_resp: HashMap<IndexUid, ElasticsearchCatIndexResponse> = indexes_metadata
        .iter()
        .map(|metadata| (metadata.index_uid.to_owned(), metadata.clone().into()))
        .collect();

    let splits_metadata = {
        let index_uids = indexes_metadata
            .into_iter()
            .map(|index_metadata| index_metadata.index_uid)
            .collect_vec();

        // calling into the search module is not necessary, but reuses established patterns
        list_all_splits(index_uids, &metastore).await?
    };

    let search_response_rest: Vec<ElasticsearchCatIndexResponse> =
        convert_to_es_cat_indices_response(&mut index_id_to_resp, splits_metadata);

    let search_response_rest = search_response_rest
        .into_iter()
        .filter(|resp| {
            if let Some(health) = query_params.health {
                resp.health == health
            } else {
                true
            }
        })
        .map(|cat_index| cat_index.serialize_filtered(&query_params.h))
        .collect::<Result<Vec<serde_json::Value>, serde_json::Error>>()
        .map_err(|serde_error| {
            ElasticsearchError::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("Failed to serialize cat indices response: {serde_error}"),
                None,
            )
        })?;

    Ok(search_response_rest)
}

pub(crate) async fn es_compat_resolve_index(
    index_id_patterns: Vec<String>,
    metastore: MetastoreServiceClient,
) -> Result<ElasticsearchResolveIndexResponse, ElasticsearchError> {
    let indexes_metadata = resolve_index_patterns(&index_id_patterns, &metastore).await?;
    let mut indices: Vec<ElasticsearchResolveIndexEntryResponse> = indexes_metadata
        .into_iter()
        .map(|metadata| metadata.into())
        .collect();

    indices.sort_by(|left, right| left.name.cmp(&right.name));

    Ok(ElasticsearchResolveIndexResponse {
        indices,
        ..Default::default()
    })
}

pub(crate) async fn es_compat_index_field_capabilities(
    index_id_patterns: Vec<String>,
    search_params: FieldCapabilityQueryParams,
    search_body: FieldCapabilityRequestBody,
    search_service: Arc<dyn SearchService>,
) -> Result<FieldCapabilityResponse, ElasticsearchError> {
    let search_request =
        build_list_field_request_for_es_api(index_id_patterns, search_params, search_body)?;
    let search_response: ListFieldsResponse =
        search_service.root_list_fields(search_request).await?;
    let search_response_rest: FieldCapabilityResponse =
        convert_to_es_field_capabilities_response(search_response);
    Ok(search_response_rest)
}

fn filter_source(
    value: &mut serde_json::Value,
    _source_excludes: &Option<Vec<String>>,
    _source_includes: &Option<Vec<String>>,
) {
    fn remove_path(value: &mut serde_json::Value, path: &str) {
        for (prefix, suffix) in generate_path_variants_with_suffix(path) {
            match value {
                serde_json::Value::Object(map) => {
                    if let Some(suffix) = suffix {
                        if let Some(sub_value) = map.get_mut(prefix) {
                            remove_path(sub_value, suffix);
                            return;
                        }
                    } else {
                        map.remove(prefix);
                    }
                }
                _ => continue,
            }
        }
    }
    fn retain_includes(
        value: &mut serde_json::Value,
        current_path: &str,
        include_paths: &Vec<String>,
    ) {
        if let Some(ref mut map) = value.as_object_mut() {
            map.retain(|key, sub_value| {
                let path = if current_path.is_empty() {
                    key.to_string()
                } else {
                    format!("{current_path}.{key}")
                };

                if include_paths.contains(&path) {
                    // Exact match keep whole node
                    return true;
                }
                // Check if the path is sub path of any allowed path
                for allowed_path in include_paths {
                    if allowed_path.starts_with(path.as_str()) {
                        retain_includes(sub_value, &path, include_paths);
                        return true;
                    }
                }
                false
            });
        }
    }

    // Remove fields that are not included
    if let Some(includes) = _source_includes {
        retain_includes(value, "", includes);
    }

    // Remove fields that are excluded
    if let Some(excludes) = _source_excludes {
        for exclude in excludes {
            remove_path(value, exclude);
        }
    }
}

/// "app.id.name" -> [("app", Some("id.name")), ("app.id", Some("name")), ("app.id.name", None)]
fn generate_path_variants_with_suffix(input: &str) -> Vec<(&str, Option<&str>)> {
    let mut variants = Vec::new();

    // Iterate over each character in the input.
    for (idx, ch) in input.char_indices() {
        if ch == '.' {
            // If a dot is found, create a variant using the current slice and the remainder of the
            // string.
            let prefix = &input[0..idx];
            let suffix = if idx + 1 < input.len() {
                Some(&input[idx + 1..])
            } else {
                None
            };
            variants.push((prefix, suffix));
        }
    }

    variants.push((&input[0..], None));

    variants
}

fn convert_hit(
    hit: quickwit_proto::search::Hit,
    append_shard_doc: bool,
    _source_excludes: &Option<Vec<String>>,
    _source_includes: &Option<Vec<String>>,
) -> ElasticHit {
    let mut json: serde_json::Value = serde_json::from_str(&hit.json).unwrap_or(json!({}));
    filter_source(&mut json, _source_excludes, _source_includes);
    let source =
        Source::from_string(serde_json::to_string(&json).unwrap_or_else(|_| "{}".to_string()))
            .unwrap_or_else(|_| Source::from_string("{}".to_string()).unwrap());

    let mut sort = Vec::new();
    if let Some(partial_hit) = hit.partial_hit {
        if let Some(sort_value) = partial_hit.sort_value {
            sort.push(sort_value.into_json());
        }
        if let Some(sort_value2) = partial_hit.sort_value2 {
            sort.push(sort_value2.into_json());
        }
        if append_shard_doc {
            sort.push(serde_json::Value::String(
                quickwit_search::GlobalDocAddress::from_partial_hit(&partial_hit).to_string(),
            ));
        }
    }

    ElasticHit {
        fields: Default::default(),
        explanation: None,
        index: hit.index_id,
        id: "".to_string(),
        score: None,
        nested: None,
        source,
        highlight: Default::default(),
        inner_hits: Default::default(),
        matched_queries: Vec::default(),
        sort,
    }
}

#[allow(dead_code)]
pub(crate) async fn es_compat_index_multi_search(
    payload: Bytes,
    multi_search_params: MultiSearchQueryParams,
    search_service: Arc<dyn SearchService>,
) -> Result<MultiSearchResponse, ElasticsearchError> {
    es_compat_index_multi_search_with_source(payload, multi_search_params, None, search_service)
        .await
}

async fn es_compat_index_multi_search_with_source(
    payload: Bytes,
    multi_search_params: MultiSearchQueryParams,
    query_source: Option<String>,
    search_service: Arc<dyn SearchService>,
) -> Result<MultiSearchResponse, ElasticsearchError> {
    let mut search_requests = Vec::new();
    let str_payload = from_utf8(&payload)
        .map_err(|err| SearchError::InvalidQuery(format!("invalid UTF-8: {err}")))?;
    let mut payload_lines = str_lines(str_payload);

    while let Some(line) = payload_lines.next() {
        let mut request_header =
            serde_json::from_str::<MultiSearchHeader>(line).map_err(|err| {
                SearchError::InvalidArgument(format!(
                    "failed to parse request header `{}...`: {}",
                    truncate_str(line, 20),
                    err
                ))
            })?;
        request_header.apply_query_param_defaults(&multi_search_params);
        if request_header.indexes.is_empty() {
            return Err(ElasticsearchError::from(SearchError::InvalidArgument(
                "`_msearch` request header must define at least one index".to_string(),
            )));
        }
        for index in &request_header.indexes {
            validate_index_id_pattern(index, true).map_err(|err| {
                SearchError::InvalidArgument(format!(
                    "request header contains an invalid index: {err}"
                ))
            })?;
        }
        let index_ids_patterns = request_header.indexes.clone();
        let search_body = payload_lines
            .next()
            .ok_or_else(|| {
                SearchError::InvalidArgument("expect request body after request header".to_string())
            })
            .and_then(|line| {
                serde_json::from_str::<SearchBody>(line).map_err(|err| {
                    SearchError::InvalidArgument(format!(
                        "failed to parse request body `{}...`: {}",
                        truncate_str(line, 20),
                        err
                    ))
                })
            })?;
        let mut search_query_params = SearchQueryParams::from(request_header);
        if let Some(_source_excludes) = &multi_search_params._source_excludes {
            search_query_params._source_excludes = Some(_source_excludes.to_vec());
        }
        if let Some(_source_includes) = &multi_search_params._source_includes {
            search_query_params._source_includes = Some(_source_includes.to_vec());
        }
        if let Some(extra_filters) = &multi_search_params.extra_filters {
            search_query_params.extra_filters = Some(extra_filters.to_vec());
        }
        let es_request = build_request_for_es_api(
            index_ids_patterns,
            search_query_params,
            search_body,
            query_source.clone(),
        )?;
        search_requests.push(es_request);
    }

    // TODO: forced to do weird referencing to work around https://github.com/rust-lang/rust/issues/100905
    // otherwise append_shard_doc is captured by ref, and we get lifetime issues
    let futures = search_requests
        .into_iter()
        .map(|(search_request, append_shard_doc)| {
            let search_service = &search_service;
            let _source_excludes = multi_search_params._source_excludes.clone();
            let _source_includes = multi_search_params._source_includes.clone();
            async move {
                let start_instant = Instant::now();
                let search_response: SearchResponse =
                    search_service.clone().root_search(search_request).await?;
                let elapsed = start_instant.elapsed();
                let mut search_response_rest: ElasticsearchResponse =
                    convert_to_es_search_response(
                        search_response,
                        append_shard_doc,
                        _source_excludes,
                        _source_includes,
                        true, //< allow_partial_results. Set to true to match ES's behavior.
                    )?;
                search_response_rest.took = elapsed.as_millis() as u32;
                Ok::<_, ElasticsearchError>(search_response_rest)
            }
        });
    let max_concurrent_searches =
        multi_search_params.max_concurrent_searches.unwrap_or(10) as usize;
    let search_responses = futures::stream::iter(futures)
        .buffered(max_concurrent_searches)
        .collect::<Vec<_>>()
        .await;
    let responses = search_responses
        .into_iter()
        .map(|search_response| match search_response {
            Ok(search_response) => MultiSearchSingleResponse::from(search_response),
            Err(error) => MultiSearchSingleResponse::from(error),
        })
        .collect_vec();
    let multi_search_response = MultiSearchResponse { responses };
    Ok(multi_search_response)
}

pub(crate) async fn es_scroll(
    scroll_query_params: ScrollQueryParams,
    search_service: Arc<dyn SearchService>,
) -> Result<ElasticsearchResponse, ElasticsearchError> {
    let start_instant = Instant::now();
    let Some(scroll_id) = scroll_query_params.scroll_id.clone() else {
        return Err(SearchError::InvalidArgument("missing scroll_id".to_string()).into());
    };
    let scroll_ttl_secs: Option<u32> = if let Some(scroll_ttl) = scroll_query_params.scroll {
        let scroll_ttl_duration = humantime::parse_duration(&scroll_ttl)
            .map_err(|_| SearchError::InvalidArgument(format!("Scroll invalid: {scroll_ttl}")))?;
        Some(scroll_ttl_duration.as_secs() as u32)
    } else {
        None
    };
    let scroll_request = ScrollRequest {
        scroll_id,
        scroll_ttl_secs,
    };
    let search_response: SearchResponse = search_service.scroll(scroll_request).await?;
    // TODO append_shard_doc depends on the initial request, but we don't have access to it

    // Ideally, we would have wanted to reuse the setting from the initial search request.
    // However, passing that parameter is cumbersome, so we cut some corner and forbid the
    // use of scroll requests in combination with allow_partial_results set to false.
    let allow_failed_splits = true;
    let mut search_response_rest: ElasticsearchResponse =
        convert_to_es_search_response(search_response, false, None, None, allow_failed_splits)?;
    search_response_rest.took = start_instant.elapsed().as_millis() as u32;
    Ok(search_response_rest)
}

fn convert_to_es_cat_indices_response(
    index_id_to_resp: &mut HashMap<IndexUid, ElasticsearchCatIndexResponse>,
    splits: Vec<SplitMetadata>,
) -> Vec<ElasticsearchCatIndexResponse> {
    for split_metadata in splits {
        let resp_entry = index_id_to_resp
            .get_mut(&split_metadata.index_uid)
            .unwrap_or_else(|| {
                panic!(
                    "index_id {} not found in index_id_to_resp",
                    split_metadata.index_uid
                )
            });
        let cat_index_entry: ElasticsearchCatIndexResponse = split_metadata.into();
        *resp_entry += cat_index_entry.clone();
    }
    let mut indices: Vec<ElasticsearchCatIndexResponse> =
        index_id_to_resp.values().cloned().collect();
    indices.sort_by(|a, b| a.index.cmp(&b.index));

    indices
}

fn convert_to_es_stats_response(
    index_uid_to_index_id: HashMap<IndexUid, String>,
    splits: Vec<SplitMetadata>,
) -> ElasticsearchStatsResponse {
    let mut indices: HashMap<String, StatsResponseEntry> = index_uid_to_index_id
        .values()
        .map(|index_id| (index_id.to_owned(), StatsResponseEntry::default()))
        .collect();
    let mut _all = StatsResponseEntry::default();

    for split_metadata in splits {
        let index_id = index_uid_to_index_id
            .get(&split_metadata.index_uid)
            .unwrap_or_else(|| {
                panic!(
                    "index_uid {} not found in index_uid_to_index_id",
                    split_metadata.index_uid
                )
            });
        let resp_entry = indices.get_mut(index_id).unwrap_or_else(|| {
            panic!(
                "index_id {} not found in index_id_to_resp",
                split_metadata.index_uid
            )
        });
        let stats_entry: StatsResponseEntry = split_metadata.into();
        *resp_entry += stats_entry.clone();
        _all += stats_entry.clone();
    }
    ElasticsearchStatsResponse { _all, indices }
}

fn convert_to_es_search_response(
    resp: SearchResponse,
    append_shard_doc: bool,
    _source_excludes: Option<Vec<String>>,
    _source_includes: Option<Vec<String>>,
    allow_partial_results: bool,
) -> Result<ElasticsearchResponse, ElasticsearchError> {
    if (!allow_partial_results || resp.num_successful_splits == 0)
        && let Some(search_error) = SearchError::from_split_errors(&resp.failed_splits)
    {
        return Err(ElasticsearchError::from(search_error));
    }
    let hits: Vec<ElasticHit> = resp
        .hits
        .into_iter()
        .map(|hit| convert_hit(hit, append_shard_doc, &_source_excludes, &_source_includes))
        .collect();
    let aggregations: Option<AggregationResults> =
        if let Some(aggregation_postcard) = resp.aggregation_postcard {
            let aggregations =
                AggregationResults::from_postcard(&aggregation_postcard).map_err(|_| {
                    ElasticsearchError::new(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "Failed to parse aggregation results".to_string(),
                        None,
                    )
                })?;
            Some(aggregations)
        } else {
            None
        };
    let num_failed_splits = resp.failed_splits.len() as u32;
    let num_successful_splits = resp.num_successful_splits as u32;
    let num_total_splits = num_successful_splits + num_failed_splits;
    Ok(ElasticsearchResponse {
        timed_out: false,
        hits: HitsMetadata {
            total: Some(TotalHits {
                value: resp.num_hits,
                relation: TotalHitsRelation::Equal,
            }),
            max_score: None,
            hits,
        },
        aggregations,
        scroll_id: resp.scroll_id,
        // There is no concept of shards here, but use this to convey split search failures.
        shards: ShardStatistics {
            total: num_total_splits,
            successful: num_successful_splits,
            skipped: 0u32,
            failed: num_failed_splits,
            failures: Vec::new(),
        },
        ..Default::default()
    })
}

pub(crate) fn str_lines(body: &str) -> impl Iterator<Item = &str> {
    body.lines()
        .map(|line| line.trim())
        .filter(|line| !line.is_empty())
}

#[cfg(test)]
mod tests {
    use quickwit_proto::search::SplitSearchError;
    use warp::hyper::StatusCode;

    use super::{partial_hit_from_search_after_param, *};

    #[test]
    fn test_partial_hit_from_search_after_param_invalid_length() {
        let search_after = vec![serde_json::json!([1])];
        let sort_order = &[];
        let error = partial_hit_from_search_after_param(search_after, sort_order).unwrap_err();
        assert_eq!(error.status, StatusCode::BAD_REQUEST);
        assert_eq!(
            error.error.reason,
            "sort and search_after are of different length"
        );
    }

    #[test]
    fn test_partial_hit_from_search_after_param_invalid_search_after_value() {
        let search_after = vec![serde_json::json!([1])];
        let sort_order = &[quickwit_proto::search::SortField {
            field_name: "field1".to_string(),
            sort_order: 1,
            sort_datetime_format: None,
        }];
        let error = partial_hit_from_search_after_param(search_after, sort_order).unwrap_err();
        assert_eq!(error.status, StatusCode::BAD_REQUEST);
        assert_eq!(
            error.error.reason,
            "invalid search_after field value, expect bool, number or string"
        );
    }

    #[test]
    fn test_partial_hit_from_search_after_param_invalid_search_after_doc_id() {
        let search_after = vec![serde_json::json!("split_id:1112")];
        let sort_order = &[quickwit_proto::search::SortField {
            field_name: "_doc".to_string(),
            sort_order: 1,
            sort_datetime_format: None,
        }];
        let error = partial_hit_from_search_after_param(search_after, sort_order).unwrap_err();
        assert_eq!(error.status, StatusCode::BAD_REQUEST);
        assert_eq!(
            error.error.reason,
            "invalid search_after doc id, must be of form `{split_id}:{segment_id: u32}:{doc_id: \
             u32}`"
        );
    }

    #[test]
    fn test_single_element() {
        let input = "app";
        let expected = vec![("app", None)];
        assert_eq!(generate_path_variants_with_suffix(input), expected);
    }

    #[test]
    fn test_two_elements() {
        let input = "app.id";
        let expected = vec![("app", Some("id")), ("app.id", None)];
        assert_eq!(generate_path_variants_with_suffix(input), expected);
    }

    #[test]
    fn test_multiple_elements() {
        let input = "app.id.name";
        let expected = vec![
            ("app", Some("id.name")),
            ("app.id", Some("name")),
            ("app.id.name", None),
        ];
        assert_eq!(generate_path_variants_with_suffix(input), expected);
    }

    #[test]
    fn test_include_fields1() {
        let mut fields = json!({
            "app": { "id": 123, "name": "Blub" },
            "user": { "id": 456, "name": "Fred" }
        });

        let includes = Some(vec!["app.id".to_string()]);
        filter_source(&mut fields, &None, &includes);

        let expected = json!({
            "app": { "id": 123 }
        });

        assert_eq!(fields, expected);
    }
    #[test]
    fn test_include_fields2() {
        let mut fields = json!({
            "app": { "id": 123, "name": "Blub" },
            "app.id": { "id": 123, "name": "Blub" },
            "user": { "id": 456, "name": "Fred" }
        });

        let includes = Some(vec!["app".to_string(), "app.id".to_string()]);
        filter_source(&mut fields, &None, &includes);

        let expected = json!({
            "app": { "id": 123, "name": "Blub" },
            "app.id": { "id": 123, "name": "Blub" },
        });

        assert_eq!(fields, expected);
    }

    #[test]
    fn test_exclude_fields() {
        let mut fields = json!({
            "app": {
                "id": 123,
                "name": "Blub"
            },
            "user": {
                "id": 456,
                "name": "Fred"
            }
        });

        let excludes = Some(vec!["app.name".to_string(), "user.id".to_string()]);
        filter_source(&mut fields, &excludes, &None);

        let expected = json!({
            "app": {
                "id": 123
            },
            "user": {
                "name": "Fred"
            }
        });

        assert_eq!(fields, expected);
    }

    #[test]
    fn test_include_and_exclude_fields() {
        let mut fields = json!({
            "app": { "id": 123, "name": "Blub", "version": "1.0" },
            "user": { "id": 456, "name": "Fred", "email": "john@example.com" }
        });

        let includes = Some(vec![
            "app".to_string(),
            "user.name".to_string(),
            "user.email".to_string(),
        ]);
        let excludes = Some(vec!["app.version".to_string(), "user.email".to_string()]);
        filter_source(&mut fields, &excludes, &includes);

        let expected = json!({
            "app": { "id": 123, "name": "Blub" },
            "user": { "name": "Fred" }
        });

        assert_eq!(fields, expected);
    }

    #[test]
    fn test_no_includes_or_excludes() {
        let mut fields = json!({
            "app": {
                "id": 123,
                "name": "Blub"
            }
        });

        filter_source(&mut fields, &None, &None);

        let expected = json!({
            "app": {
                "id": 123,
                "name": "Blub"
            }
        });

        assert_eq!(fields, expected);
    }

    // We test that the behavior of allow partial search results.
    #[test]
    fn test_convert_to_es_search_response_allow_partial() {
        let split_error = SplitSearchError {
            error: "some-error".to_string(),
            split_id: "some-split-id".to_string(),
            retryable_error: true,
        };
        {
            let search_response = SearchResponse {
                num_successful_splits: 1,
                failed_splits: vec![split_error.clone()],
                ..Default::default()
            };
            convert_to_es_search_response(search_response, false, None, None, false).unwrap_err();
        }
        {
            let search_response = SearchResponse {
                num_successful_splits: 1,
                failed_splits: vec![split_error.clone()],
                ..Default::default()
            };
            // if we allow partial search results, this should not fail, but we report the presence
            // of failed splits in the fail shard response.
            let es_search_resp =
                convert_to_es_search_response(search_response, false, None, None, true).unwrap();
            assert_eq!(es_search_resp.shards.failed, 1);
        }
        {
            let search_response = SearchResponse {
                failed_splits: vec![split_error.clone()],
                ..Default::default()
            };
            // Event if we allow partial search results, with a fail and no success, we have a
            // failure.
            convert_to_es_search_response(search_response, false, None, None, true).unwrap_err();
        }
        {
            // Not having any splits (no failure + no success) is not considered a failure.
            for allow_partial in [true, false] {
                let search_response = SearchResponse::default();
                let es_search_resp = convert_to_es_search_response(
                    search_response,
                    false,
                    None,
                    None,
                    allow_partial,
                )
                .unwrap();
                assert_eq!(es_search_resp.shards.failed, 0);
            }
        }
    }

    #[tokio::test]
    async fn test_es_search_query_source_header() {
        use quickwit_search::MockSearchService;

        let mut mock_search = MockSearchService::new();
        mock_search
            .expect_root_search()
            .withf(|req| req.query_source == "measure:queries/cardinality_host")
            .times(1)
            .returning(|_| Ok(SearchResponse::default()));

        let handler = es_compat_index_search_handler(Arc::new(mock_search));
        let resp = warp::test::request()
            .method("POST")
            .path("/_elastic/datadog/_search")
            .header("x-query-source", "measure:queries/cardinality_host")
            .body(r#"{"query":{"match_all":{}}}"#)
            .reply(&handler)
            .await;
        assert_eq!(resp.status(), StatusCode::OK);

        let mut mock_search_empty = MockSearchService::new();
        mock_search_empty
            .expect_root_search()
            .withf(|req| req.query_source.is_empty())
            .times(1)
            .returning(|_| Ok(SearchResponse::default()));

        let handler_empty = es_compat_index_search_handler(Arc::new(mock_search_empty));
        let resp_empty = warp::test::request()
            .method("POST")
            .path("/_elastic/datadog/_search")
            .body(r#"{"query":{"match_all":{}}}"#)
            .reply(&handler_empty)
            .await;
        assert_eq!(resp_empty.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn test_es_multi_search_query_source_header() {
        use quickwit_search::MockSearchService;

        let mut mock_search = MockSearchService::new();
        mock_search
            .expect_root_search()
            .withf(|req| req.query_source == "measure:queries/msearch_test")
            .times(1)
            .returning(|_| Ok(SearchResponse::default()));

        let handler = es_compat_index_multi_search_handler(Arc::new(mock_search));
        let resp = warp::test::request()
            .method("POST")
            .path("/_elastic/_msearch")
            .header("x-query-source", "measure:queries/msearch_test")
            .body("{\"index\":\"datadog\"}\n{\"query\":{\"match_all\":{}}}\n")
            .reply(&handler)
            .await;
        assert_eq!(resp.status(), StatusCode::OK);
    }
}
