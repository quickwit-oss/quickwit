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

use bytes::Bytes;
use bytesize::ByteSize;
use serde::de::DeserializeOwned;
use warp::filters::BoxedFilter;
use warp::reject::LengthRequired;
use warp::{Filter, Rejection};

use super::model::{
    CatIndexQueryParams, DeleteQueryParams, FieldCapabilityQueryParams, FieldCapabilityRequestBody,
    IndexMappingQueryParams, MultiSearchQueryParams, SearchQueryParamsCount,
};
use crate::Body;
use crate::decompression::get_body_bytes;
use crate::elasticsearch_api::model::{
    ElasticBulkOptions, ElasticRefresh, ScrollQueryParams, SearchBody, SearchQueryParams,
};
use crate::search_api::{extract_index_id_patterns, extract_index_id_patterns_default};

const BODY_LENGTH_LIMIT: ByteSize = ByteSize::mib(1);

/// OpenAPI description of the Elasticsearch-compatible API, served under `/api/v1`.
///
/// Every route built in this module must be listed in `paths`. The request and response models
/// of these endpoints do not implement `utoipa::ToSchema`, so their bodies are documented as
/// free-form JSON objects.
#[derive(utoipa::OpenApi)]
#[openapi(
    paths(
        elastic_cluster_info_filter,
        elastic_cluster_health_filter,
        elastic_nodes_filter,
        elastic_stats_filter,
        elastic_index_stats_filter,
        elastic_cat_indices_filter,
        elastic_index_cat_indices_filter,
        elastic_resolve_index_filter,
        elastic_aliases_filter,
        elastic_index_mapping_filter,
        elastic_field_capabilities_filter,
        elastic_index_field_capabilities_filter,
        elasticsearch_filter,
        elastic_index_search_filter,
        elastic_index_count_filter,
        elastic_multi_search_filter,
        elastic_scroll_filter,
        elastic_delete_scroll_filter,
        elastic_search_shards_filter,
        elastic_bulk_filter,
        elastic_index_bulk_filter,
        elastic_delete_index_filter,
    ),
    components(schemas(ElasticRefresh))
)]
pub struct ElasticCompatibleApi;

#[utoipa::path(
    get,
    tag = "Elasticsearch Compatible API",
    path = "/_elastic",
    responses(
        (status = 200, description = "Cluster information, including the Elasticsearch version Quickwit reports for compatibility.", body = Object),
    ),
)]
/// Returns information about the cluster. Also accepts HEAD.
pub(crate) fn elastic_cluster_info_filter() -> impl Filter<Extract = (), Error = Rejection> + Clone
{
    warp::path!("_elastic")
        .and(warp::get().or(warp::head()).unify())
        .and(warp::path::end())
}

#[utoipa::path(
    get,
    tag = "Elasticsearch Compatible API",
    path = "/_elastic/_search",
    responses(
        (status = 501, description = "Searching without an index is not implemented. Use `/_elastic/{index}/_search` instead.", body = Object),
    ),
)]
/// Searching without an index is not implemented. Also accepts POST.
pub(crate) fn elasticsearch_filter()
-> impl Filter<Extract = (SearchQueryParams,), Error = Rejection> + Clone {
    warp::path!("_elastic" / "_search")
        .and(warp::get().or(warp::post()).unify())
        .and(warp::query())
}

#[utoipa::path(
    post,
    tag = "Elasticsearch Compatible API",
    path = "/_elastic/_bulk",
    request_body(content = String, description = "Elasticsearch bulk request body, in NDJSON.", content_type = "application/x-ndjson"),
    responses(
        (status = 200, description = "Elasticsearch bulk response, with one item per action.", body = Object),
    ),
    params(
        ("refresh" = Option<ElasticRefresh>, Query, description = "Force or wait for commit at the end of the indexing operation."),
    )
)]
/// Ingests documents in bulk. Also accepts PUT.
pub(crate) fn elastic_bulk_filter(
    max_body_size: ByteSize,
    max_decompressed_body_size: ByteSize,
) -> BoxedFilter<(Body, ElasticBulkOptions)> {
    warp::path!("_elastic" / "_bulk")
        .and(warp::post().or(warp::put()).unify().boxed())
        .and(get_body_bytes(
            max_body_size,
            max_decompressed_body_size,
            "elasticsearch_bulk",
        ))
        .and(warp::query())
        .boxed()
}

#[utoipa::path(
    post,
    tag = "Elasticsearch Compatible API",
    path = "/_elastic/{index}/_bulk",
    request_body(content = String, description = "Elasticsearch bulk request body, in NDJSON.", content_type = "application/x-ndjson"),
    responses(
        (status = 200, description = "Elasticsearch bulk response, with one item per action.", body = Object),
    ),
    params(
        ("index" = String, Path, description = "The index used by the actions that do not name one."),
        ("refresh" = Option<ElasticRefresh>, Query, description = "Force or wait for commit at the end of the indexing operation."),
    )
)]
/// Ingests documents in bulk into a default index. Also accepts PUT.
pub(crate) fn elastic_index_bulk_filter(
    max_body_size: ByteSize,
    max_decompressed_body_size: ByteSize,
) -> BoxedFilter<(String, Body, ElasticBulkOptions)> {
    warp::path!("_elastic" / String / "_bulk")
        .and(warp::post().or(warp::put()).unify().boxed())
        .and(get_body_bytes(
            max_body_size,
            max_decompressed_body_size,
            "elasticsearch_bulk",
        ))
        .and(warp::query::<ElasticBulkOptions>())
        .boxed()
}

fn get_or_post() -> BoxedFilter<()> {
    warp::get().or(warp::post()).unify().boxed()
}

/// Like the warp json filter, but accepts an empty body and interprets it as `T::default`.
fn json_or_empty<T: DeserializeOwned + Send + Default + 'static>() -> BoxedFilter<(T,)> {
    warp::body::content_length_limit(BODY_LENGTH_LIMIT.as_u64())
        .and(warp::body::bytes().and_then(|buf: Bytes| async move {
            if buf.is_empty() {
                return Ok(T::default());
            }
            serde_json::from_slice(&buf)
                .map_err(|err| warp::reject::custom(crate::rest::InvalidJsonRequest(err)))
        }))
        .recover(|rejection: Rejection| async {
            // Not having a header with content length is not an error as long as
            // there are no body.
            if rejection.find::<LengthRequired>().is_some() {
                Ok(T::default())
            } else {
                Err(rejection)
            }
        })
        .unify()
        .boxed()
}

#[utoipa::path(
    get,
    tag = "Elasticsearch Compatible API",
    path = "/_elastic/{index}/_field_caps",
    responses(
        (status = 200, description = "Elasticsearch field capabilities response.", body = Object),
    ),
    params(
        ("index" = String, Path, description = "Index ID or comma-separated list of index ID patterns."),
    ),
)]
/// Returns the capabilities of the fields of the indexes. Also accepts POST.
pub(crate) fn elastic_index_field_capabilities_filter() -> BoxedFilter<(
    Vec<String>,
    FieldCapabilityQueryParams,
    FieldCapabilityRequestBody,
)> {
    warp::path!("_elastic" / String / "_field_caps")
        .and_then(extract_index_id_patterns)
        .and(get_or_post())
        .and(warp::query())
        .and(json_or_empty())
        .boxed()
}

#[utoipa::path(
    get,
    tag = "Elasticsearch Compatible API",
    path = "/_elastic/_field_caps",
    responses(
        (status = 200, description = "Elasticsearch field capabilities response.", body = Object),
    ),
)]
/// Returns the capabilities of the fields of all indexes. Also accepts POST.
pub(crate) fn elastic_field_capabilities_filter() -> BoxedFilter<(
    Vec<String>,
    FieldCapabilityQueryParams,
    FieldCapabilityRequestBody,
)> {
    warp::path!("_elastic" / "_field_caps")
        .and_then(extract_index_id_patterns_default)
        .and(get_or_post())
        .and(warp::query())
        .and(json_or_empty())
        .boxed()
}

#[utoipa::path(
    get,
    tag = "Elasticsearch Compatible API",
    path = "/_elastic/_resolve/index/{index}",
    responses(
        (status = 200, description = "Elasticsearch resolve index response.", body = Object),
    ),
    params(
        ("index" = String, Path, description = "Index ID or comma-separated list of index ID patterns."),
    ),
)]
/// Resolves index names and patterns into the matching indexes.
pub(crate) fn elastic_resolve_index_filter()
-> impl Filter<Extract = (Vec<String>,), Error = Rejection> + Clone {
    warp::path!("_elastic" / "_resolve" / "index" / String)
        .and_then(extract_index_id_patterns)
        .and(warp::get())
}

#[utoipa::path(
    post,
    tag = "Elasticsearch Compatible API",
    path = "/_elastic/{index}/_count",
    request_body(content = Option<Object>, description = "Elasticsearch query DSL request body.", content_type = "application/json"),
    responses(
        (status = 200, description = "Elasticsearch count response.", body = Object),
    ),
    params(
        ("index" = String, Path, description = "Index ID or comma-separated list of index ID patterns."),
    ),
)]
/// Counts the documents matching a query. Also accepts GET.
pub(crate) fn elastic_index_count_filter()
-> BoxedFilter<(Vec<String>, SearchQueryParamsCount, SearchBody)> {
    warp::path!("_elastic" / String / "_count")
        .and_then(extract_index_id_patterns)
        .and(get_or_post())
        .and(warp::query())
        .and(json_or_empty())
        .boxed()
}

#[utoipa::path(
    delete,
    tag = "Elasticsearch Compatible API",
    path = "/_elastic/{index}",
    responses(
        (status = 200, description = "The indexes were deleted.", body = Object),
    ),
    params(
        ("index" = String, Path, description = "Index ID or comma-separated list of index ID patterns."),
    ),
)]
/// Deletes indexes.
pub(crate) fn elastic_delete_index_filter() -> BoxedFilter<(Vec<String>, DeleteQueryParams)> {
    warp::path!("_elastic" / String)
        .and(warp::delete())
        .and_then(extract_index_id_patterns)
        .and(warp::query())
        .boxed()
}

// No support for any query parameters for now.
#[utoipa::path(
    get,
    tag = "Elasticsearch Compatible API",
    path = "/_elastic/{index}/_stats",
    responses(
        (status = 200, description = "Elasticsearch index stats response.", body = Object),
    ),
    params(
        ("index" = String, Path, description = "Index ID or comma-separated list of index ID patterns."),
    ),
)]
/// Returns statistics about the indexes.
pub(crate) fn elastic_index_stats_filter()
-> impl Filter<Extract = (Vec<String>,), Error = Rejection> + Clone {
    warp::path!("_elastic" / String / "_stats")
        .and_then(extract_index_id_patterns)
        .and(warp::get())
}

#[utoipa::path(
    get,
    tag = "Elasticsearch Compatible API",
    path = "/_elastic/_stats",
    responses(
        (status = 200, description = "Elasticsearch index stats response.", body = Object),
    ),
)]
/// Returns statistics about all indexes.
pub(crate) fn elastic_stats_filter() -> impl Filter<Extract = (), Error = Rejection> + Clone {
    warp::path!("_elastic" / "_stats").and(warp::get())
}

#[utoipa::path(
    get,
    tag = "Elasticsearch Compatible API",
    path = "/_elastic/_cluster/health",
    responses(
        (status = 200, description = "The node is ready: the status is `green`.", body = Object),
        (status = 400, description = "The request has a query parameter that is not supported.", body = Object),
        (status = 503, description = "The node is not ready: the status is `red`.", body = Object),
    ),
)]
/// Returns the health of the cluster.
pub(crate) fn elastic_cluster_health_filter() -> impl Filter<Extract = (), Error = Rejection> + Clone
{
    warp::path!("_elastic" / "_cluster" / "health").and(warp::get())
}

#[utoipa::path(
    get,
    tag = "Elasticsearch Compatible API",
    path = "/_elastic/_cat/indices/{index}",
    responses(
        (status = 200, description = "One entry per index, in the `_cat` format.", body = [Object]),
        (status = 400, description = "`format` is missing or is not `json`, or a parameter is not supported.", body = Object),
    ),
    params(
        ("index" = String, Path, description = "Index ID or comma-separated list of index ID patterns."),
        ("format" = String, Query, description = "Output format. Only `json` is supported.", example = "json"),
    ),
)]
/// Lists the indexes matching the patterns, in the `_cat` format.
pub(crate) fn elastic_index_cat_indices_filter() -> BoxedFilter<(Vec<String>, CatIndexQueryParams)>
{
    warp::path!("_elastic" / "_cat" / "indices" / String)
        .and_then(extract_index_id_patterns)
        .and(warp::get())
        .and(warp::query())
        .boxed()
}

#[utoipa::path(
    get,
    tag = "Elasticsearch Compatible API",
    path = "/_elastic/_cat/indices",
    responses(
        (status = 200, description = "One entry per index, in the `_cat` format.", body = [Object]),
        (status = 400, description = "`format` is missing or is not `json`, or a parameter is not supported.", body = Object),
    ),
    params(
        ("format" = String, Query, description = "Output format. Only `json` is supported.", example = "json"),
    ),
)]
/// Lists all indexes, in the `_cat` format.
pub(crate) fn elastic_cat_indices_filter() -> BoxedFilter<(CatIndexQueryParams,)> {
    warp::path!("_elastic" / "_cat" / "indices")
        .and(warp::get())
        .and(warp::query())
        .boxed()
}

#[utoipa::path(
    post,
    tag = "Elasticsearch Compatible API",
    path = "/_elastic/{index}/_search",
    request_body(content = Option<Object>, description = "Elasticsearch query DSL request body.", content_type = "application/json"),
    responses(
        (status = 200, description = "Elasticsearch search response.", body = Object),
    ),
    params(
        ("index" = String, Path, description = "Index ID or comma-separated list of index ID patterns."),
    ),
)]
/// Searches the indexes. Also accepts GET.
pub(crate) fn elastic_index_search_filter()
-> BoxedFilter<(Vec<String>, SearchQueryParams, SearchBody)> {
    warp::path!("_elastic" / String / "_search")
        .and_then(extract_index_id_patterns)
        .and(get_or_post())
        .and(warp::query())
        .and(json_or_empty())
        .boxed()
}

#[utoipa::path(
    post,
    tag = "Elasticsearch Compatible API",
    path = "/_elastic/_msearch",
    request_body(content = String, description = "Pairs of header and search body lines, in NDJSON.", content_type = "application/x-ndjson"),
    responses(
        (status = 200, description = "Elasticsearch multi search response, with one response per search.", body = Object),
    ),
)]
/// Runs several searches in one request.
pub(crate) fn elastic_multi_search_filter() -> BoxedFilter<(Bytes, MultiSearchQueryParams)> {
    warp::path!("_elastic" / "_msearch")
        .and(warp::body::content_length_limit(BODY_LENGTH_LIMIT.as_u64()))
        .and(warp::body::bytes())
        .and(warp::post())
        .and(warp::query())
        .boxed()
}

fn merge_scroll_body_params(
    from_query_string: ScrollQueryParams,
    from_body: ScrollQueryParams,
) -> ScrollQueryParams {
    ScrollQueryParams {
        scroll: from_query_string.scroll.or(from_body.scroll),
        scroll_id: from_query_string.scroll_id.or(from_body.scroll_id),
    }
}

#[utoipa::path(
    get,
    tag = "Elasticsearch Compatible API",
    path = "/_elastic/_nodes/http",
    responses(
        (status = 200, description = "Elasticsearch nodes info response.", body = Object),
    ),
)]
/// Returns the HTTP address of this node, for clients that discover the nodes of the cluster.
pub(crate) fn elastic_nodes_filter() -> impl Filter<Extract = (), Error = Rejection> + Clone {
    warp::path!("_elastic" / "_nodes" / "http").and(warp::get())
}

#[utoipa::path(
    get,
    tag = "Elasticsearch Compatible API",
    path = "/_elastic/{index}/_search_shards",
    responses(
        (status = 200, description = "Elasticsearch search shards response.", body = Object),
    ),
    params(
        ("index" = String, Path, description = "Index ID."),
    ),
)]
/// Returns a single shard on this node for the index, for clients that read the shard routing.
pub(crate) fn elastic_search_shards_filter()
-> impl Filter<Extract = (String,), Error = Rejection> + Clone {
    warp::path!("_elastic" / String / "_search_shards").and(warp::get())
}

#[utoipa::path(
    post,
    tag = "Elasticsearch Compatible API",
    path = "/_elastic/_search/scroll",
    request_body(content = Option<Object>, description = "`scroll_id` and `scroll`, as an alternative to the query parameters.", content_type = "application/json"),
    responses(
        (status = 200, description = "Elasticsearch search response.", body = Object),
    ),
    params(
        ("scroll_id" = Option<String>, Query, description = "The scroll ID returned by the previous response. Required, here or in the request body."),
        ("scroll" = Option<String>, Query, description = "How long to keep the scroll context, for example `1m`."),
    ),
)]
/// Returns the next page of a scroll search. Also accepts GET.
pub(crate) fn elastic_scroll_filter() -> BoxedFilter<(ScrollQueryParams,)> {
    warp::path!("_elastic" / "_search" / "scroll")
        .and(warp::body::content_length_limit(BODY_LENGTH_LIMIT.as_u64()))
        .and(get_or_post())
        .and(warp::query())
        .and(json_or_empty())
        .map(
            |scroll_query_params: ScrollQueryParams, scroll_body: ScrollQueryParams| {
                merge_scroll_body_params(scroll_query_params, scroll_body)
            },
        )
        .boxed()
}

#[utoipa::path(
    delete,
    tag = "Elasticsearch Compatible API",
    path = "/_elastic/_search/scroll",
    responses(
        (status = 200, description = "Elasticsearch clear scroll response.", body = Object),
    ),
)]
/// Clears a scroll context. Scroll contexts expire on their own, so this always succeeds.
pub(crate) fn elastic_delete_scroll_filter() -> impl Filter<Extract = (), Error = Rejection> + Clone
{
    warp::path!("_elastic" / "_search" / "scroll").and(warp::delete())
}

#[utoipa::path(
    get,
    tag = "Elasticsearch Compatible API",
    path = "/_elastic/_aliases",
    responses(
        (status = 200, description = "An empty object.", body = Object),
    ),
)]
/// Returns the index aliases. Quickwit has none, so the response is always empty.
pub(crate) fn elastic_aliases_filter() -> impl Filter<Extract = (), Error = Rejection> + Clone {
    warp::path!("_elastic" / "_aliases").and(warp::get())
}

#[utoipa::path(
    get,
    tag = "Elasticsearch Compatible API",
    path = "/_elastic/{index}/_mapping",
    responses(
        (status = 200, description = "Elasticsearch mappings response.", body = Object),
    ),
    params(
        ("index" = String, Path, description = "Index ID or comma-separated list of index ID patterns."),
    ),
)]
/// Returns the mappings of the indexes. Also served at `/_elastic/{index}/_mappings`.
pub(crate) fn elastic_index_mapping_filter() -> BoxedFilter<(String, IndexMappingQueryParams)> {
    warp::path!("_elastic" / String / "_mapping")
        .or(warp::path!("_elastic" / String / "_mappings"))
        .unify()
        .and(warp::get())
        .and(warp::query())
        .boxed()
}
