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

mod serialize;

use std::collections::{HashMap, HashSet};
use std::env;
use std::net::SocketAddr;
use std::num::{NonZeroU32, NonZeroU64, NonZeroUsize};
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, bail, ensure};
use bytesize::ByteSize;
use http::HeaderMap;
use quickwit_common::net::HostAddr;
use quickwit_common::shared_consts::{
    DEFAULT_SHARD_BURST_LIMIT, DEFAULT_SHARD_SCALE_DOWN_BURST, DEFAULT_SHARD_SCALE_DOWN_RATIO,
    DEFAULT_SHARD_SCALE_DOWN_STEP, DEFAULT_SHARD_SCALE_UP_BURST, DEFAULT_SHARD_SCALE_UP_FACTOR,
    DEFAULT_SHARD_SCALE_UP_LONG_TERM_RATIO, DEFAULT_SHARD_SCALE_UP_SHORT_TERM_RATIO,
    DEFAULT_SHARD_THROUGHPUT_LIMIT,
};
use quickwit_common::uri::Uri;
use quickwit_proto::indexing::CpuCapacity;
use quickwit_proto::tonic::codec::CompressionEncoding;
use quickwit_proto::types::{AvailabilityZone, NodeId};
use serde::{Deserialize, Deserializer, Serialize};
use tracing::{info, warn};

use crate::docs_clustering::DocsClusteringConfig;
use crate::node_config::serialize::load_node_config_with_env;
use crate::serde_utils::HumanDuration;
use crate::service::QuickwitService;
use crate::storage_config::StorageConfigs;
use crate::{ConfigFormat, MetastoreConfigs};

pub const DEFAULT_QW_CONFIG_PATH: &str = "config/quickwit.yaml";

/// Highest Chitchat protocol version accepted by Quickwit configuration.
pub const MAX_GOSSIP_PROTOCOL_VERSION: u8 = 1;

/// Upper bound of the default `warmup_single_split_max_allocation`, for large warmup memory
/// budgets.
const DEFAULT_WARMUP_SINGLE_SPLIT_MAX_ALLOCATION_CAP: ByteSize = ByteSize::gb(4);

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RestConfig {
    pub listen_addr: SocketAddr,
    pub cors_allow_origins: Vec<String>,
    #[serde(with = "http_serde::header_map")]
    pub extra_headers: HeaderMap,
    #[serde(default, rename = "tls")]
    pub tls_config: Option<TlsConfig>,
    // See `GrpcConfig::max_connection_age`. Closes long-lived keep-alive connections so an updated
    // TLS certificate is eventually presented.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_connection_age: Option<HumanDuration>,
    // See `GrpcConfig::max_connection_age_grace`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_connection_age_grace: Option<HumanDuration>,
}

/// Configuration for the optional plaintext health-check HTTP server.
///
/// This server exposes only the `/health/livez` and `/health/startupz` endpoints over plain HTTP
/// (no TLS), plus `/health/readyz`, a deprecated alias for `startupz`. It lets liveness and startup
/// probes reach the node even when the main REST API is put behind mTLS. It is disabled unless
/// `health.listen_port` (or the `QW_HEALTH_LISTEN_PORT` environment variable) is set.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HealthConfig {
    pub listen_addr: SocketAddr,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GrpcConfig {
    #[serde(default = "GrpcConfig::default_max_message_size")]
    pub max_message_size: ByteSize,
    #[serde(default, rename = "tls")]
    pub tls_config: Option<TlsConfig>,
    // If set, keeps idle connection alive by periodically perform a
    // keep alive ping request.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub keep_alive: Option<KeepAliveConfig>,
    // Maximum lifetime of an inbound connection before the server sends an HTTP/2 GOAWAY and the
    // peer reconnects. Disabled when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_connection_age: Option<HumanDuration>,
    // Grace period after the GOAWAY before a still-draining connection is forcefully closed.
    // Requires `max_connection_age` to be set. Waits indefinitely when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_connection_age_grace: Option<HumanDuration>,
}

fn default_http2_keep_alive_interval() -> HumanDuration {
    HumanDuration::try_from("10s".to_string()).unwrap()
}

fn default_keep_alive_timeout() -> HumanDuration {
    HumanDuration::try_from("5s".to_string()).unwrap()
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct KeepAliveConfig {
    // Set the HTTP/2 KEEP_ALIVE_INTERVAL. This is the time the connection
    // should be idle before sending a keepalive ping.
    #[serde(default = "default_http2_keep_alive_interval")]
    pub interval: HumanDuration,

    // Set the HTTP/2 KEEP_ALIVE_TIMEOUT. This is the time to wait for an ACK
    // after sending a keepalive ping. If the server doesn't respond within
    // this time, the connection might be considered dead.
    // Tonic uses hyper's default (20 seconds) if not set.
    #[serde(default = "default_keep_alive_timeout")]
    pub timeout: HumanDuration,
}

impl GrpcConfig {
    fn default_max_message_size() -> ByteSize {
        ByteSize::mib(20)
    }

    pub fn validate(&self) -> anyhow::Result<()> {
        ensure!(
            self.max_message_size >= ByteSize::mb(1),
            "max gRPC message size (`grpc.max_message_size`) must be at least 1MB, got `{}`",
            self.max_message_size
        );
        if let Some(tls_config) = &self.tls_config {
            tls_config.validate()?;
        }
        ensure!(
            !(self.max_connection_age_grace.is_some() && self.max_connection_age.is_none()),
            "`grpc.max_connection_age_grace` requires `grpc.max_connection_age` to be set"
        );
        Ok(())
    }
}

impl Default for GrpcConfig {
    fn default() -> Self {
        Self {
            max_message_size: Self::default_max_message_size(),
            tls_config: None,
            keep_alive: None,
            max_connection_age: None,
            max_connection_age_grace: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TlsConfig {
    pub cert_path: String,
    pub key_path: String,
    // Path to a PEM file holding the trusted CA certificate(s). Multiple CA certificates may be
    // concatenated in the same file: all of them are trusted.
    #[serde(default)]
    pub ca_path: String,
    #[serde(default)]
    pub expected_name: Option<String>,
    #[serde(default, alias = "validate_client")]
    pub verify_client_cert: bool,
    // How often the certificate and key files are polled for changes and hot-reloaded (e.g.
    // `"5m"`). An immediate reload can also be triggered out-of-band with `SIGHUP`.
    #[serde(alias = "cert_reload_interval", default = "default_cert_poll_interval")]
    pub cert_poll_interval: HumanDuration,
}

impl TlsConfig {
    pub fn validate(&self) -> anyhow::Result<()> {
        ensure!(
            !self.cert_poll_interval.as_duration().is_zero(),
            "`tls.cert_poll_interval` must be greater than zero, got `{}`",
            self.cert_poll_interval
        );
        Ok(())
    }
}

fn default_cert_poll_interval() -> HumanDuration {
    HumanDuration::try_from("5m".to_string()).expect("`5m`should be a valid human duration")
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IndexerConfig {
    #[serde(default = "IndexerConfig::default_split_store_max_num_bytes")]
    pub split_store_max_num_bytes: ByteSize,
    #[serde(default = "IndexerConfig::default_split_store_max_num_splits")]
    pub split_store_max_num_splits: usize,
    #[serde(default = "IndexerConfig::default_max_concurrent_split_uploads")]
    pub max_concurrent_split_uploads: usize,
    /// Limits the IO throughput of the `SplitDownloader` and the `MergeExecutor`.
    /// On hardware where IO is constrained, it makes sure that Merges (a batch operation)
    /// does not starve indexing itself (as it is a latency sensitive operation).
    #[serde(default)]
    pub max_merge_write_throughput: Option<ByteSize>,
    /// Maximum number of merge or delete operation that can be executed concurrently.
    /// (defaults to num_cpu / 2).
    #[serde(default = "IndexerConfig::default_merge_concurrency")]
    pub merge_concurrency: NonZeroUsize,
    /// Enables the OpenTelemetry exporter endpoint to ingest logs and traces via the OpenTelemetry
    /// Protocol (OTLP).
    #[serde(default = "IndexerConfig::default_enable_otlp_endpoint")]
    pub enable_otlp_endpoint: bool,
    #[serde(default = "IndexerConfig::default_enable_cooperative_indexing")]
    pub enable_cooperative_indexing: bool,
    #[serde(default = "IndexerConfig::default_cpu_capacity")]
    pub cpu_capacity: CpuCapacity,
    #[serde(default = "IndexerConfig::default_shutdown_drain_timeout")]
    pub shutdown_drain_timeout: HumanDuration,
}

impl IndexerConfig {
    /// Returns the shutdown drain timeout, as defined in the environment variable or in
    /// the configuration, in that order (the environment variable overrides the configuration).
    pub fn shutdown_drain_timeout(&self) -> Duration {
        quickwit_common::get_duration_from_env(
            "QW_INDEXER_SHUTDOWN_DRAIN_TIMEOUT",
            Duration::from(self.shutdown_drain_timeout.clone()),
        )
    }

    fn default_shutdown_drain_timeout() -> HumanDuration {
        HumanDuration::try_from("300s".to_string())
            .expect("`300s` should be a valid human duration")
    }

    fn default_enable_cooperative_indexing() -> bool {
        false
    }

    fn default_enable_otlp_endpoint() -> bool {
        #[cfg(any(test, feature = "testsuite"))]
        {
            false
        }
        #[cfg(not(any(test, feature = "testsuite")))]
        {
            quickwit_common::get_bool_from_env_cached!("QW_ENABLE_OTLP_ENDPOINT", true)
        }
    }

    fn default_max_concurrent_split_uploads() -> usize {
        12
    }

    pub fn default_split_store_max_num_bytes() -> ByteSize {
        ByteSize::gib(100)
    }

    pub fn default_split_store_max_num_splits() -> usize {
        1_000
    }

    pub fn default_merge_concurrency() -> NonZeroUsize {
        NonZeroUsize::new(quickwit_common::num_cpus() * 2 / 3).unwrap_or(NonZeroUsize::MIN)
    }

    fn default_cpu_capacity() -> CpuCapacity {
        CpuCapacity::one_cpu_thread() * (quickwit_common::num_cpus() as u32)
    }

    #[cfg(any(test, feature = "testsuite"))]
    pub fn for_test() -> anyhow::Result<Self> {
        use quickwit_proto::indexing::PIPELINE_FULL_CAPACITY;
        let indexer_config = IndexerConfig {
            enable_cooperative_indexing: false,
            enable_otlp_endpoint: true,
            split_store_max_num_bytes: ByteSize::mb(1),
            split_store_max_num_splits: 3,
            max_concurrent_split_uploads: 4,
            cpu_capacity: PIPELINE_FULL_CAPACITY * 4u32,
            max_merge_write_throughput: None,
            merge_concurrency: NonZeroUsize::new(3).unwrap(),
            shutdown_drain_timeout: Self::default_shutdown_drain_timeout(),
        };
        Ok(indexer_config)
    }
}

impl Default for IndexerConfig {
    fn default() -> Self {
        Self {
            enable_cooperative_indexing: Self::default_enable_cooperative_indexing(),
            enable_otlp_endpoint: Self::default_enable_otlp_endpoint(),
            split_store_max_num_bytes: Self::default_split_store_max_num_bytes(),
            split_store_max_num_splits: Self::default_split_store_max_num_splits(),
            max_concurrent_split_uploads: Self::default_max_concurrent_split_uploads(),
            cpu_capacity: Self::default_cpu_capacity(),
            merge_concurrency: Self::default_merge_concurrency(),
            max_merge_write_throughput: None,
            shutdown_drain_timeout: Self::default_shutdown_drain_timeout(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompactorConfig {
    /// Maximum number of concurrent merges, which hold the CPU for
    /// a long time. Defaults to `num_cpus - 1`.
    #[serde(default = "CompactorConfig::default_max_concurrent_merge_executions")]
    pub max_concurrent_merge_executions: NonZeroUsize,
    /// Number of pipelines to run per merge executions. Scalar. Since merges perform a lot
    /// of IO, multiple concurrent merges can be interleaved.
    #[serde(default = "CompactorConfig::default_pipeline_slots_per_merge_execution")]
    pub pipeline_slots_per_merge_execution: NonZeroUsize,
    /// Maximum number of concurrent split uploads across all pipelines.
    #[serde(default = "CompactorConfig::default_max_concurrent_split_uploads")]
    pub max_concurrent_split_uploads: NonZeroUsize,
    /// Limits the IO throughput of the split downloader and the merge executor.
    #[serde(default)]
    pub max_merge_write_throughput: Option<ByteSize>,
    /// Maximum amount of time to wait for the compactor to finish decommissioning gracefully
    /// on shutdown before giving up. Can be overridden with the
    /// `QW_COMPACTOR_DECOMMISSION_TIMEOUT` environment variable.
    #[serde(default = "CompactorConfig::default_decommission_timeout")]
    decommission_timeout: HumanDuration,
}

impl CompactorConfig {
    fn default_max_concurrent_merge_executions() -> NonZeroUsize {
        let cpus = quickwit_common::num_cpus().saturating_sub(1);
        NonZeroUsize::new(cpus).unwrap_or(NonZeroUsize::MIN)
    }

    fn default_pipeline_slots_per_merge_execution() -> NonZeroUsize {
        NonZeroUsize::new(2).unwrap()
    }

    fn default_max_concurrent_split_uploads() -> NonZeroUsize {
        NonZeroUsize::new(12).unwrap()
    }

    fn default_decommission_timeout() -> HumanDuration {
        HumanDuration::try_from("300s".to_string())
            .expect("`300s` should be a valid human duration")
    }

    /// Returns the compactor decommission timeout, as defined in the environment variable or in
    /// the configuration, in that order (the environment variable overrides the configuration).
    pub fn decommission_timeout(&self) -> Duration {
        quickwit_common::get_duration_from_env(
            "QW_COMPACTOR_DECOMMISSION_TIMEOUT",
            self.decommission_timeout.as_duration(),
        )
    }

    #[cfg(any(test, feature = "testsuite"))]
    pub fn for_test() -> Self {
        CompactorConfig {
            max_concurrent_merge_executions: NonZeroUsize::new(2).unwrap(),
            pipeline_slots_per_merge_execution: Self::default_pipeline_slots_per_merge_execution(),
            max_concurrent_split_uploads: NonZeroUsize::new(4).unwrap(),
            max_merge_write_throughput: None,
            decommission_timeout: Self::default_decommission_timeout(),
        }
    }
}

impl Default for CompactorConfig {
    fn default() -> Self {
        Self {
            max_concurrent_merge_executions: Self::default_max_concurrent_merge_executions(),
            pipeline_slots_per_merge_execution: Self::default_pipeline_slots_per_merge_execution(),
            max_concurrent_split_uploads: Self::default_max_concurrent_split_uploads(),
            max_merge_write_throughput: None,
            decommission_timeout: Self::default_decommission_timeout(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SplitCacheLimits {
    pub max_num_bytes: ByteSize,
    #[serde(default = "SplitCacheLimits::default_max_num_splits")]
    pub max_num_splits: NonZeroU32,
    #[serde(default = "SplitCacheLimits::default_num_concurrent_downloads")]
    pub num_concurrent_downloads: NonZeroU32,
    #[serde(default = "SplitCacheLimits::default_max_file_descriptors")]
    pub max_file_descriptors: NonZeroU32,
}

impl SplitCacheLimits {
    fn default_max_num_splits() -> NonZeroU32 {
        NonZeroU32::new(10_000).unwrap()
    }

    fn default_num_concurrent_downloads() -> NonZeroU32 {
        NonZeroU32::new(1).unwrap()
    }

    fn default_max_file_descriptors() -> NonZeroU32 {
        NonZeroU32::new(100).unwrap()
    }
}

/// Feuer cache settings for memory and optional disk storage.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StorageCacheConfig {
    /// Populated from `SearcherConfig::storage_cache_directory` during resolution.
    /// This is runtime state, not a per-cache configuration setting.
    #[serde(skip)]
    pub directory: Option<PathBuf>,
    /// Set to zero to disable the disk tier and cache only in memory.
    #[serde(with = "crate::serde_utils::bytesize_serde")]
    pub disk_capacity: ByteSize,
    /// Memory capacity.
    #[serde(with = "crate::serde_utils::bytesize_serde")]
    pub memory_capacity: ByteSize,
}

impl StorageCacheConfig {
    /// Return the directory after resolving the shared searcher setting.
    pub fn directory(&self) -> anyhow::Result<&Path> {
        let directory = self.directory.as_deref().context(
            "storage_cache_directory must be set when disk_capacity is greater than zero",
        )?;
        ensure!(
            !directory.as_os_str().is_empty(),
            "storage_cache_directory must not be empty"
        );
        Ok(directory)
    }

    fn validate(&self) -> anyhow::Result<()> {
        if self.disk_capacity.as_u64() > 0 || self.directory.is_some() {
            self.directory()?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct SearcherConfig {
    pub aggregation_memory_limit: ByteSize,
    pub aggregation_bucket_limit: u32,

    /// Legacy fast-field memory budget, combined with the footer budget by
    /// [`Self::resolved_storage_cache`] when `storage_cache` is omitted.
    #[serde(rename = "fast_field_cache", alias = "fast_field_cache_capacity")]
    #[serde(
        default,
        deserialize_with = "deserialize_legacy_cache::<_, {ByteSize::gb(1).as_u64()}>"
    )]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub legacy_fast_field_cache: Option<CacheConfig>,
    /// Legacy footer memory budget, defaulting to 500 MB when omitted.
    #[serde(rename = "split_footer_cache", alias = "split_footer_cache_capacity")]
    #[serde(
        default,
        deserialize_with = "deserialize_legacy_cache::<_, {ByteSize::mb(500).as_u64()}>"
    )]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub legacy_split_footer_cache: Option<CacheConfig>,
    #[serde(alias = "partial_request_cache_capacity")]
    #[serde(deserialize_with = "CacheConfig::deserialize_with_default::<_, \
                                {ByteSize::mb(64).as_u64()}>")]
    pub partial_request_cache: CacheConfig,
    #[serde(alias = "predicate_cache_capacity")]
    #[serde(deserialize_with = "CacheConfig::deserialize_with_default::<_, \
                                {ByteSize::mb(256).as_u64()}>")]
    pub predicate_cache: CacheConfig,

    pub max_num_concurrent_split_searches: usize,
    pub max_splits_per_search: Option<usize>,
    // Deprecated: stream search requests are no longer supported.
    #[serde(alias = "max_num_concurrent_split_streams", default, skip_serializing)]
    pub _max_num_concurrent_split_streams: Option<serde::de::IgnoredAny>,
    // Strangely, if None, this will also have the effect of not forwarding
    // to searcher.
    // TODO document and fix if necessary.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub split_cache: Option<SplitCacheLimits>,
    /// Feuer cache for split footer and body ranges.
    /// Omitted or `null` combines the legacy memory budgets (1 GB + 500 MB by default).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub storage_cache: Option<StorageCacheConfig>,
    /// Shared directory for storage, partial-request, and predicate cache files.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub storage_cache_directory: Option<PathBuf>,
    /// Split files of at most this size, with an extension in `whole_file_fetch_extensions`, are
    /// fetched whole on their first cache miss, so that the `storage_cache` serves later reads of
    /// the file from a single entry. Only active with the `storage_cache`. `0` disables it.
    /// Capped by [`SearcherConfig::effective_whole_file_fetch_max_size`].
    pub whole_file_fetch_max_size: ByteSize,
    /// Extensions (without the dot) of the split files eligible to whole-file fetches.
    pub whole_file_fetch_extensions: Vec<String>,
    #[serde(default = "SearcherConfig::default_request_timeout_secs")]
    request_timeout_secs: NonZeroU64,
    #[serde(default = "SearcherConfig::default_request_timeout_secs")]
    leaf_request_timeout_secs: NonZeroU64,
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub storage_timeout_policy: Option<StorageTimeoutPolicy>,
    /// Routes read-only metastore requests from searchers to
    /// nodes running the `metastore_read_replica` service.
    #[serde(default)]
    pub use_metastore_read_replica: bool,
    pub warmup_memory_budget: ByteSize,
    pub warmup_single_split_initial_allocation: ByteSize,
    /// Maximum warmup memory a single split search can reserve. A split search that would need
    /// more fails, even if the searcher has warmup memory left.
    ///
    /// Defaults to `max(warmup_single_split_initial_allocation, min(4GB, warmup_memory_budget /
    /// 4))`: use [`SearcherConfig::effective_warmup_single_split_max_allocation`] to read it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub warmup_single_split_max_allocation: Option<ByteSize>,
    /// Lambda configuration for serverless leaf search execution.
    /// If set, enables Lambda execution for leaf search.
    ///
    /// If set, and Quickwit cannot access the Lambda (after a deploy attempt if
    /// auto deploy is set up), Quickwit will log an error and
    /// fail on startup.
    #[serde(default)]
    pub lambda: Option<LambdaConfig>,
}

/// Configuration for AWS Lambda leaf search execution.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LambdaConfig {
    /// AWS Lambda function name.
    #[serde(default = "LambdaConfig::default_function_name")]
    pub function_name: String,
    /// Maximum number of splits per Lambda invocation.
    #[serde(default = "LambdaConfig::default_max_splits_per_invocation")]
    pub max_splits_per_invocation: NonZeroUsize,
    /// Maximum number of splits to process locally before offloading to Lambda.
    /// When the number of pending split searches exceeds this threshold,
    /// new splits are offloaded to Lambda instead of being queued locally.
    /// A value of 0 offloads everything to Lambda.
    #[serde(default = "LambdaConfig::default_offload_threshold")]
    pub offload_threshold: usize,
    /// Auto-deploy configuration. If set, Quickwit will automatically deploy
    /// the Lambda function at startup.
    /// If deploying a lambda fails, Quickwit will log an error and fail.
    #[serde(default)]
    pub auto_deploy: Option<LambdaDeployConfig>,
}

impl LambdaConfig {
    #[cfg(feature = "testsuite")]
    pub fn for_test() -> Self {
        Self {
            function_name: Self::default_function_name(),
            max_splits_per_invocation: Self::default_max_splits_per_invocation(),
            offload_threshold: Self::default_offload_threshold(),
            auto_deploy: None,
        }
    }

    fn default_function_name() -> String {
        "quickwit-lambda-search".to_string()
    }
    fn default_max_splits_per_invocation() -> NonZeroUsize {
        NonZeroUsize::new(10).unwrap()
    }
    fn default_offload_threshold() -> usize {
        100
    }
}

/// Configuration for automatic Lambda function deployment.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LambdaDeployConfig {
    /// IAM execution role ARN for the Lambda function.
    /// The role only requires GetObject permission to the targeted S3 bucket.
    pub execution_role_arn: String,
    /// Memory size for the Lambda function.
    /// It will be rounded up to the nearest multiple of 1MiB.
    #[serde(default = "LambdaDeployConfig::default_memory_size")]
    pub memory_size: ByteSize,
    /// Timeout for Lambda invocations in seconds.
    #[serde(default = "LambdaDeployConfig::default_invocation_timeout_secs")]
    pub invocation_timeout_secs: u64,
}

impl LambdaDeployConfig {
    fn default_memory_size() -> ByteSize {
        // Empirically this implies between 4 and 6 vCPUs.
        ByteSize::gib(5)
    }
    fn default_invocation_timeout_secs() -> u64 {
        15
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CacheConfig {
    #[serde(
        default,
        alias = "capacity",
        serialize_with = "crate::serde_utils::bytesize_serde::serialize_optional"
    )]
    memory_capacity: Option<ByteSize>,
    /// Accepted for compatibility. Searcher caches manage their own eviction policy.
    #[serde(default)]
    policy: Option<CachePolicy>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        serialize_with = "crate::serde_utils::bytesize_serde::serialize_optional"
    )]
    disk_capacity: Option<ByteSize>,

    // Accepted for compatibility. Searcher caches ignore virtual-cache simulations.
    #[serde(default)]
    pub virtual_caches: Vec<CacheConfig>,
}

impl CacheConfig {
    pub fn no_cache() -> Self {
        CacheConfig {
            memory_capacity: None,
            policy: None,
            disk_capacity: None,
            virtual_caches: Vec::new(),
        }
    }

    pub fn default_with_memory_capacity(memory_capacity: ByteSize) -> Self {
        CacheConfig {
            memory_capacity: Some(memory_capacity),
            policy: None,
            disk_capacity: None,
            virtual_caches: Vec::new(),
        }
    }

    /// Validate result-cache settings and resolve optional disk configuration.
    /// Without disk settings, returns `None` so callers use the memory capacity directly.
    pub fn storage_cache(
        &self,
        directory: Option<&Path>,
    ) -> anyhow::Result<Option<StorageCacheConfig>> {
        let Some(disk_capacity) = self.disk_capacity else {
            return Ok(None);
        };
        let config = StorageCacheConfig {
            directory: directory.map(Path::to_path_buf),
            disk_capacity,
            memory_capacity: self.memory_capacity(),
        };
        config.validate()?;
        Ok((disk_capacity.as_u64() > 0 || config.memory_capacity.as_u64() > 0).then_some(config))
    }

    pub fn memory_capacity(&self) -> ByteSize {
        // this should always be there
        self.memory_capacity.unwrap_or_default()
    }

    pub fn memory_capacity_for_virtual_cache(
        &mut self,
        real_memory_capacity: ByteSize,
    ) -> ByteSize {
        let memory_capacity = self.memory_capacity.unwrap_or(real_memory_capacity);
        self.memory_capacity = Some(memory_capacity);
        memory_capacity
    }

    pub fn policy(&self) -> CachePolicy {
        self.policy.unwrap_or_default()
    }

    pub fn policy_for_virtual_cache(&mut self, real_policy: CachePolicy) -> CachePolicy {
        let policy = self.policy.unwrap_or(real_policy);
        self.policy = Some(policy);
        policy
    }

    fn deserialize_with_default<'de, D, const DEFAULT_MEMORY_CAPACITY: u64>(
        deserializer: D,
    ) -> Result<CacheConfig, D::Error>
    where D: Deserializer<'de> {
        use serde_with::{DeserializeAs, FromInto, PickFirst, Same};

        let mut cache_config: CacheConfig =
            PickFirst::<(Same, FromInto<ByteSize>)>::deserialize_as(deserializer)?;
        if cache_config.memory_capacity.is_none() {
            cache_config.memory_capacity = Some(ByteSize::b(DEFAULT_MEMORY_CAPACITY));
        }
        Ok(cache_config)
    }
}

fn deserialize_legacy_cache<'de, D, const DEFAULT_MEMORY_CAPACITY: u64>(
    deserializer: D,
) -> Result<Option<CacheConfig>, D::Error>
where D: Deserializer<'de> {
    let config = CacheConfig::deserialize_with_default::<D, DEFAULT_MEMORY_CAPACITY>(deserializer)?;
    if config.disk_capacity.is_some() {
        return Err(serde::de::Error::custom(
            "disk_capacity is not supported by legacy cache settings",
        ));
    }
    Ok(Some(config))
}

impl From<ByteSize> for CacheConfig {
    fn from(memory_capacity: ByteSize) -> Self {
        CacheConfig::default_with_memory_capacity(memory_capacity)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "kebab-case")]
pub enum CachePolicy {
    #[default]
    Lru,
    S3Fifo,
    TinyLfu,
}

impl std::fmt::Display for CachePolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match self {
            CachePolicy::Lru => f.write_str("lru"),
            CachePolicy::S3Fifo => f.write_str("s3-fifo"),
            CachePolicy::TinyLfu => f.write_str("tiny-lfu"),
        }
    }
}

/// Configuration controlling how fast a searcher should timeout a `get_slice`
/// request to retry it.
///
/// [Amazon's best practise](https://docs.aws.amazon.com/whitepapers/latest/s3-optimizing-performance-best-practices/timeouts-and-retries-for-latency-sensitive-applications.html)
/// suggests that to ensure low latency, it is best to:
/// - retry small GET request after 2s
/// - retry large GET request when the throughput is below some percentile.
///
/// This policy is inspired by this guidance. It does not track instanteneous throughput, but
/// computes an overall timeout using the following formula:
/// `timeout_offset + num_bytes_get_request / min_throughtput`
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct StorageTimeoutPolicy {
    pub min_throughtput_bytes_per_secs: u64,
    pub timeout_millis: u64,
    // Disclaimer: this is a number of retry, so the overall max number of
    // attempts is `max_num_retries + 1``.
    pub max_num_retries: usize,
}

impl StorageTimeoutPolicy {
    pub fn compute_timeout(&self, num_bytes: usize) -> impl Iterator<Item = Duration> {
        let min_download_time_secs: f64 = if self.min_throughtput_bytes_per_secs == 0 {
            0.0f64
        } else {
            num_bytes as f64 / self.min_throughtput_bytes_per_secs as f64
        };
        let timeout = Duration::from_millis(self.timeout_millis)
            + Duration::from_secs_f64(min_download_time_secs);
        std::iter::repeat_n(timeout, self.max_num_retries + 1)
    }
}

impl Default for SearcherConfig {
    fn default() -> Self {
        SearcherConfig {
            legacy_fast_field_cache: None,
            legacy_split_footer_cache: None,
            partial_request_cache: CacheConfig::default_with_memory_capacity(ByteSize::mb(64)),
            predicate_cache: CacheConfig::default_with_memory_capacity(ByteSize::mb(256)),
            max_num_concurrent_split_searches: 100,
            max_splits_per_search: None,
            _max_num_concurrent_split_streams: None,
            aggregation_memory_limit: ByteSize::mb(500),
            aggregation_bucket_limit: 65000,
            split_cache: None,
            storage_cache: None,
            storage_cache_directory: None,
            whole_file_fetch_max_size: ByteSize::mib(32),
            // Doc store files are excluded: only the top hits are read from them.
            whole_file_fetch_extensions: ["term", "idx", "pos", "fast", "fieldnorm"]
                .map(String::from)
                .to_vec(),
            request_timeout_secs: Self::default_request_timeout_secs(),
            leaf_request_timeout_secs: Self::default_request_timeout_secs(),
            storage_timeout_policy: None,
            use_metastore_read_replica: false,
            warmup_memory_budget: ByteSize::gb(100),
            warmup_single_split_initial_allocation: ByteSize::mb(300),
            warmup_single_split_max_allocation: None,
            lambda: None,
        }
    }
}

impl SearcherConfig {
    /// The timeout applied at the gRPC layer for search requests
    pub fn request_timeout(&self) -> Duration {
        Duration::from_secs(self.request_timeout_secs.get())
    }
    /// The timeout applied at the leaf search layer
    pub fn leaf_request_timeout(&self) -> Duration {
        Duration::from_secs(self.leaf_request_timeout_secs.get())
    }
    fn default_request_timeout_secs() -> NonZeroU64 {
        NonZeroU64::new(30).unwrap()
    }
    /// Maximum warmup memory a single split search can reserve:
    /// `warmup_single_split_max_allocation` if set, otherwise
    /// `max(warmup_single_split_initial_allocation, min(4GB, warmup_memory_budget / 4))`.
    ///
    /// Never above `warmup_memory_budget` for a config that was validated.
    pub fn effective_warmup_single_split_max_allocation(&self) -> ByteSize {
        if let Some(warmup_single_split_max_allocation) = self.warmup_single_split_max_allocation {
            warmup_single_split_max_allocation
        } else {
            let quarter_budget = ByteSize(self.warmup_memory_budget.as_u64() / 4);
            self.warmup_single_split_initial_allocation
                .max(quarter_budget.min(DEFAULT_WARMUP_SINGLE_SPLIT_MAX_ALLOCATION_CAP))
        }
    }
    /// `whole_file_fetch_max_size`, capped to half of the per-split warmup memory, which is the
    /// most whole-file fetches can reserve (see `SplitWarmupMemory::try_reserve_optional_memory`).
    pub fn effective_whole_file_fetch_max_size(&self) -> ByteSize {
        let half_split_max_allocation =
            ByteSize(self.effective_warmup_single_split_max_allocation().as_u64() / 2);
        self.whole_file_fetch_max_size
            .min(half_split_max_allocation)
    }

    fn validate_warmup_memory(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.warmup_single_split_initial_allocation <= self.warmup_memory_budget,
            "warmup_single_split_initial_allocation ({}) must be lower or equal to \
             warmup_memory_budget ({})",
            self.warmup_single_split_initial_allocation,
            self.warmup_memory_budget
        );
        if let Some(warmup_single_split_max_allocation) = self.warmup_single_split_max_allocation {
            anyhow::ensure!(
                warmup_single_split_max_allocation <= self.warmup_memory_budget,
                "warmup_single_split_max_allocation ({}) must be lower or equal to \
                 warmup_memory_budget ({})",
                warmup_single_split_max_allocation,
                self.warmup_memory_budget
            );
            // Otherwise, the initial allocation would be silently capped to the max.
            anyhow::ensure!(
                self.warmup_single_split_initial_allocation <= warmup_single_split_max_allocation,
                "warmup_single_split_initial_allocation ({}) must be lower or equal to \
                 warmup_single_split_max_allocation ({})",
                self.warmup_single_split_initial_allocation,
                warmup_single_split_max_allocation
            );
        }
        Ok(())
    }

    /// Resolve `storage_cache`. Explicit settings take precedence over legacy memory budgets.
    /// Otherwise, the legacy budgets sum to a memory-only cache. A zero sum disables it.
    pub fn resolved_storage_cache(&self) -> anyhow::Result<Option<StorageCacheConfig>> {
        if let Some(config) = &self.storage_cache {
            let mut config = config.clone();
            config.directory = self.storage_cache_directory.clone();
            config.validate().context("invalid storage_cache")?;
            return Ok(
                (config.disk_capacity.as_u64() > 0 || config.memory_capacity.as_u64() > 0)
                    .then_some(config),
            );
        }
        let fast_field_capacity = self
            .legacy_fast_field_cache
            .as_ref()
            .map(CacheConfig::memory_capacity)
            .unwrap_or(ByteSize::gb(1));
        let footer_capacity = self
            .legacy_split_footer_cache
            .as_ref()
            .map(CacheConfig::memory_capacity)
            .unwrap_or(ByteSize::mb(500));
        let memory_capacity = fast_field_capacity
            .as_u64()
            .checked_add(footer_capacity.as_u64())
            .context("combined fast_field_cache and split_footer_cache capacities overflow u64")?;
        if memory_capacity == 0 {
            return Ok(None);
        }
        Ok(Some(StorageCacheConfig {
            directory: None,
            disk_capacity: ByteSize::b(0),
            memory_capacity: ByteSize::b(memory_capacity),
        }))
    }

    pub fn validate(&self) -> anyhow::Result<()> {
        self.validate_warmup_memory()?;
        for extension in &self.whole_file_fetch_extensions {
            ensure!(
                !extension.is_empty() && !extension.starts_with('.'),
                "whole_file_fetch_extensions must not be empty or start with a dot, got \
                 `{extension}`"
            );
        }
        if let Some(directory) = &self.storage_cache_directory {
            ensure!(
                !directory.as_os_str().is_empty(),
                "storage_cache_directory must not be empty"
            );
        }
        self.resolved_storage_cache()?;
        let directory = self.storage_cache_directory.as_deref();
        self.partial_request_cache
            .storage_cache(directory)
            .context("invalid partial_request_cache")?;
        self.predicate_cache
            .storage_cache(directory)
            .context("invalid predicate_cache")?;
        if let Some(split_cache_limits) = self.split_cache {
            anyhow::ensure!(
                self.max_num_concurrent_split_searches
                    <= split_cache_limits.max_file_descriptors.get() as usize,
                "max_num_concurrent_split_searches ({}) must be lower or equal to \
                 split_cache.max_file_descriptors ({})",
                self.max_num_concurrent_split_searches,
                split_cache_limits.max_file_descriptors
            );
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CompressionAlgorithm {
    Gzip,
    Zstd,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct IngestApiConfig {
    /// Maximum memory space taken by the ingest WAL
    pub max_queue_memory_usage: ByteSize,
    /// Maximum disk space taken by the ingest WAL
    pub max_queue_disk_usage: ByteSize,
    /// Deprecated: ingest replication is no longer supported.
    #[serde(default, rename = "replication_factor", skip_serializing)]
    _replication_factor: Option<serde::de::IgnoredAny>,
    /// Maximum size of a request body on the wire, i.e. before decompression.
    #[serde(alias = "content_length_limit")]
    pub max_body_size: ByteSize,
    /// Maximum size of a request body after decompression.
    pub max_decompressed_body_size: ByteSize,
    /// (hidden) Targeted throughput for each shard
    #[doc(hidden)]
    pub shard_throughput_limit: ByteSize,
    /// (hidden) Maximum accumulated throughput capacity for underutilized
    /// shards, allowing the throughput limit to be temporarily exceeded
    #[doc(hidden)]
    pub shard_burst_limit: ByteSize,
    /// (hidden) new_shard_count = ceil(old_shard_count * shard_scale_up_factor)
    ///
    /// Setting this too high will be cancelled out by the arbiter that prevents
    /// creating too many shards at once.
    #[doc(hidden)]
    pub shard_scale_up_factor: f32,
    /// (hidden) Scale up when the average short-term ingestion rate per shard reaches this
    /// fraction of `shard_throughput_limit`
    #[doc(hidden)]
    pub shard_scale_up_short_term_ratio: f32,
    /// (hidden) Scale up only while the average long-term ingestion rate per shard stays at or
    /// above this fraction of `shard_throughput_limit`
    #[doc(hidden)]
    pub shard_scale_up_long_term_ratio: f32,
    /// (hidden) Scale down when the average long-term ingestion rate per shard falls to this
    /// fraction of `shard_throughput_limit`
    #[doc(hidden)]
    pub shard_scale_down_ratio: f32,
    /// (hidden) Minimum time between two scale up operations of a source, once its burst of
    /// `shard_scale_up_burst` operations is used up
    #[doc(hidden)]
    pub shard_scale_up_interval: HumanDuration,
    /// (hidden) Maximum number of scale up operations a source can perform back to back
    #[doc(hidden)]
    pub shard_scale_up_burst: NonZeroU64,
    /// (hidden) Minimum time between two scale down operations of a source, once its burst of
    /// `shard_scale_down_burst` operations is used up
    #[doc(hidden)]
    pub shard_scale_down_interval: HumanDuration,
    /// (hidden) Maximum number of scale down operations a source can perform back to back
    #[doc(hidden)]
    pub shard_scale_down_burst: NonZeroU64,
    /// (hidden) Maximum number of shards closed by a single scale down operation
    #[doc(hidden)]
    pub shard_scale_down_step: NonZeroUsize,
    #[serde(default)]
    pub grpc_compression_algorithm: Option<CompressionAlgorithm>,
    /// Maximum amount of time to wait for the ingester to finish decommissioning gracefully
    /// on shutdown before giving up. Can be overridden with the
    /// `QW_INGEST_DECOMMISSION_TIMEOUT` environment variable.
    decommission_timeout: HumanDuration,
}

impl Default for IngestApiConfig {
    fn default() -> Self {
        Self {
            max_queue_memory_usage: ByteSize::gib(2),
            max_queue_disk_usage: ByteSize::gib(4),
            _replication_factor: None,
            max_body_size: ByteSize::mib(10),
            max_decompressed_body_size: ByteSize::mib(256),
            shard_throughput_limit: DEFAULT_SHARD_THROUGHPUT_LIMIT,
            shard_burst_limit: DEFAULT_SHARD_BURST_LIMIT,
            shard_scale_up_factor: DEFAULT_SHARD_SCALE_UP_FACTOR,
            shard_scale_up_short_term_ratio: DEFAULT_SHARD_SCALE_UP_SHORT_TERM_RATIO,
            shard_scale_up_long_term_ratio: DEFAULT_SHARD_SCALE_UP_LONG_TERM_RATIO,
            shard_scale_down_ratio: DEFAULT_SHARD_SCALE_DOWN_RATIO,
            shard_scale_up_interval: HumanDuration::try_from("12s".to_string())
                .expect("`12s` should be a valid human duration"),
            shard_scale_up_burst: DEFAULT_SHARD_SCALE_UP_BURST,
            shard_scale_down_interval: HumanDuration::try_from("60s".to_string())
                .expect("`60s` should be a valid human duration"),
            shard_scale_down_burst: DEFAULT_SHARD_SCALE_DOWN_BURST,
            shard_scale_down_step: DEFAULT_SHARD_SCALE_DOWN_STEP,
            grpc_compression_algorithm: None,
            decommission_timeout: HumanDuration::try_from("300s".to_string())
                .expect("`300s` should be a valid human duration"),
        }
    }
}

impl IngestApiConfig {
    fn warn_if_replication_factor_is_set(&self) {
        if env::var_os("QW_INGEST_REPLICATION_FACTOR").is_some() {
            warn!(
                "ignoring environment variable `QW_INGEST_REPLICATION_FACTOR`: ingest replication \
                 is no longer supported"
            );
        } else if self._replication_factor.is_some() {
            warn!(
                "ignoring ingest config parameter `ingest_api.replication_factor`: ingest \
                 replication is no longer supported"
            );
        }
    }

    /// Returns the ingester decommission timeout, as defined in the environment variable or in
    /// the configuration, in that order (the environment variable overrides the configuration).
    pub fn decommission_timeout(&self) -> Duration {
        quickwit_common::get_duration_from_env(
            "QW_INGEST_DECOMMISSION_TIMEOUT",
            self.decommission_timeout.as_duration(),
        )
    }

    pub fn grpc_compression_encoding(&self) -> Option<CompressionEncoding> {
        self.grpc_compression_algorithm
            .as_ref()
            .map(|algorithm| match algorithm {
                CompressionAlgorithm::Gzip => CompressionEncoding::Gzip,
                CompressionAlgorithm::Zstd => CompressionEncoding::Zstd,
            })
    }

    fn validate(&self) -> anyhow::Result<()> {
        self.warn_if_replication_factor_is_set();
        ensure!(
            self.max_queue_disk_usage > ByteSize::mib(256),
            "max_queue_disk_usage must be at least 256 MiB, got `{}`",
            self.max_queue_disk_usage.display().si()
        );
        ensure!(
            self.max_queue_disk_usage >= self.max_queue_memory_usage,
            "max_queue_disk_usage ({}) must be at least max_queue_memory_usage ({})",
            self.max_queue_disk_usage.display().si(),
            self.max_queue_memory_usage.display().si()
        );
        info!(
            "ingestion shard throughput limit: {}",
            self.shard_throughput_limit.display().iec()
        );
        ensure!(
            self.shard_throughput_limit >= ByteSize::mib(1)
                && self.shard_throughput_limit <= ByteSize::mib(100),
            "shard_throughput_limit ({}) must be within 1MiB and 100MiB",
            self.shard_throughput_limit.display().iec()
        );
        ensure!(
            self.max_decompressed_body_size <= ByteSize::gib(4),
            "max_decompressed_body_size ({}) must be at most 4GiB",
            self.max_decompressed_body_size.display().iec()
        );
        ensure!(
            self.max_decompressed_body_size >= self.max_body_size,
            "max_decompressed_body_size ({}) must be at least max_body_size ({})",
            self.max_decompressed_body_size.display().iec(),
            self.max_body_size.display().iec()
        );
        // The newline delimited format is persisted as something a bit larger
        // (lines prefixed with their length)
        let estimated_persist_size = ByteSize::b(3 * self.max_body_size.as_u64() / 2);
        ensure!(
            self.shard_burst_limit >= estimated_persist_size,
            "shard_burst_limit ({}) must be at least 1.5*max_body_size ({})",
            self.shard_burst_limit,
            estimated_persist_size,
        );
        ensure!(
            self.shard_scale_up_factor > 1.0,
            "shard_scale_up_factor ({}) must be greater than 1",
            self.shard_scale_up_factor,
        );
        ensure!(
            self.shard_scale_down_ratio > 0.0
                && self.shard_scale_down_ratio < self.shard_scale_up_long_term_ratio,
            "shard_scale_down_ratio ({}) must be greater than 0 and less than \
             shard_scale_up_long_term_ratio ({})",
            self.shard_scale_down_ratio,
            self.shard_scale_up_long_term_ratio,
        );
        ensure!(
            self.shard_scale_up_long_term_ratio <= self.shard_scale_up_short_term_ratio
                && self.shard_scale_up_short_term_ratio <= 1.0,
            "shard_scale_up_long_term_ratio ({}) must be at most shard_scale_up_short_term_ratio \
             ({}), which must be at most 1",
            self.shard_scale_up_long_term_ratio,
            self.shard_scale_up_short_term_ratio,
        );
        ensure!(
            !self.shard_scale_up_interval.as_duration().is_zero(),
            "shard_scale_up_interval must be greater than 0"
        );
        ensure!(
            !self.shard_scale_down_interval.as_duration().is_zero(),
            "shard_scale_down_interval must be greater than 0"
        );
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JaegerConfig {
    /// Enables the gRPC endpoint that allows the Jaeger Query Service to connect and retrieve
    /// traces.
    #[serde(default = "JaegerConfig::default_enable_endpoint")]
    pub enable_endpoint: bool,
    /// How far back in time we look for spans when queries at not time-bound (`get_services`,
    /// `get_operations`, `get_trace` operations).
    #[serde(default = "JaegerConfig::default_lookback_period_hours")]
    lookback_period_hours: NonZeroU64,
    /// The assumed maximum duration of a trace in seconds.
    ///
    /// Finding a trace happens in two phases: the first phase identifies at least one span that
    /// matches the query, while the second phase retrieves the spans that belong to the trace.
    /// The `max_trace_duration_secs` parameter is used during the second phase to restrict the
    /// search time interval to [span.end_timestamp - max_trace_duration, span.start_timestamp
    /// + max_trace_duration].
    #[serde(default = "JaegerConfig::default_max_trace_duration_secs")]
    max_trace_duration_secs: NonZeroU64,
    /// The maximum number of spans that can be retrieved in a single request.
    #[serde(default = "JaegerConfig::default_max_fetch_spans")]
    pub max_fetch_spans: NonZeroU64,
}

impl JaegerConfig {
    pub fn lookback_period(&self) -> Duration {
        Duration::from_hours(self.lookback_period_hours.get())
    }

    pub fn max_trace_duration(&self) -> Duration {
        Duration::from_secs(self.max_trace_duration_secs.get())
    }

    fn default_enable_endpoint() -> bool {
        #[cfg(any(test, feature = "testsuite"))]
        {
            false
        }
        #[cfg(not(any(test, feature = "testsuite")))]
        {
            quickwit_common::get_bool_from_env_cached!("QW_ENABLE_JAEGER_ENDPOINT", true)
        }
    }

    fn default_lookback_period_hours() -> NonZeroU64 {
        NonZeroU64::new(72).unwrap() // 3 days
    }

    fn default_max_trace_duration_secs() -> NonZeroU64 {
        NonZeroU64::new(3600).unwrap() // 1 hour
    }

    fn default_max_fetch_spans() -> NonZeroU64 {
        NonZeroU64::new(10_000).unwrap() // 10k spans
    }
}

impl Default for JaegerConfig {
    fn default() -> Self {
        Self {
            enable_endpoint: Self::default_enable_endpoint(),
            lookback_period_hours: Self::default_lookback_period_hours(),
            max_trace_duration_secs: Self::default_max_trace_duration_secs(),
            max_fetch_spans: Self::default_max_fetch_spans(),
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct NodeConfig {
    pub cluster_id: String,
    /// Additional cluster IDs accepted during a rolling cluster rename.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub extra_cluster_ids: Vec<String>,
    pub node_id: NodeId,
    pub availability_zone: Option<AvailabilityZone>,
    pub enabled_services: HashSet<QuickwitService>,
    pub gossip_listen_addr: SocketAddr,
    pub grpc_listen_addr: SocketAddr,
    pub gossip_advertise_addr: SocketAddr,
    pub grpc_advertise_addr: SocketAddr,
    pub gossip_interval: Duration,
    pub gossip_protocol_version: u8,
    pub peer_seeds: Vec<String>,
    pub data_dir_path: PathBuf,
    pub metastore_uri: Uri,
    /// Optional PostgreSQL read replica URI. It is used as the connection URI by nodes running the
    /// [`QuickwitService::MetastoreReadReplica`] role.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metastore_read_replica_uri: Option<Uri>,
    pub default_index_root_uri: Uri,
    pub rest_config: RestConfig,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub health_config: Option<HealthConfig>,
    pub grpc_config: GrpcConfig,
    pub storage_configs: StorageConfigs,
    pub metastore_configs: MetastoreConfigs,
    pub indexer_config: IndexerConfig,
    pub searcher_config: SearcherConfig,
    pub ingest_api_config: IngestApiConfig,
    pub jaeger_config: JaegerConfig,
    pub compactor_config: CompactorConfig,
    #[serde(skip_serializing)]
    pub enable_standalone_compactors: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub docs_clustering_config: Option<DocsClusteringConfig>,
}

impl NodeConfig {
    pub fn is_service_enabled(&self, service: QuickwitService) -> bool {
        self.enabled_services.contains(&service)
    }

    /// Parses and validates a [`NodeConfig`] from a given URI and config content.
    pub async fn load(config_format: ConfigFormat, config_content: &[u8]) -> anyhow::Result<Self> {
        Self::load_with_enabled_services(config_format, config_content, None).await
    }

    /// Parses and validates a [`NodeConfig`] after overriding its enabled services.
    ///
    /// The override takes precedence over both the config file and `QW_ENABLED_SERVICES` and is
    /// applied before service-dependent validation.
    pub async fn load_with_enabled_services(
        config_format: ConfigFormat,
        config_content: &[u8],
        enabled_services: Option<&HashSet<QuickwitService>>,
    ) -> anyhow::Result<Self> {
        let env_vars = env::vars().collect::<HashMap<_, _>>();
        let config =
            load_node_config_with_env(config_format, config_content, &env_vars, enabled_services)
                .await?;
        if !config.data_dir_path.try_exists()? {
            bail!(
                "data dir `{}` does not exist",
                config.data_dir_path.display()
            );
        }
        Ok(config)
    }

    /// Returns the list of peer seed addresses. The addresses MUST NOT be resolved. Otherwise, the
    /// DNS-based discovery mechanism implemented in Chitchat will not work correctly.
    pub async fn peer_seed_addrs(&self) -> anyhow::Result<Vec<String>> {
        let mut peer_seed_addrs = Vec::new();
        let default_gossip_port = self.gossip_listen_addr.port();

        // We want to pass non-resolved addresses to Chitchat but still want to resolve them for
        // validation purposes. Additionally, we need to append a default port if necessary and
        // finally return the addresses as strings, which is tricky for IPv6. We let the logic baked
        // in `HostAddr` handle this complexity.
        let mut found_something = false;
        for peer_seed in &self.peer_seeds {
            let peer_seed_addr = HostAddr::parse_with_default_port(peer_seed, default_gossip_port)?;
            if let Err(error) = peer_seed_addr.resolve().await {
                warn!(peer_seed = %peer_seed_addr, error = ?error, "failed to resolve peer seed address");
            } else {
                found_something = true;
            }
            peer_seed_addrs.push(peer_seed_addr.to_string())
        }
        if !self.peer_seeds.is_empty() && !found_something {
            warn!("failed to resolve all the peer seed addresses")
        }
        Ok(peer_seed_addrs)
    }

    pub fn redact(&mut self) {
        self.metastore_configs.redact();
        self.metastore_uri.redact();
        if let Some(metastore_read_replica_uri) = &mut self.metastore_read_replica_uri {
            metastore_read_replica_uri.redact();
        }
        self.storage_configs.redact();
    }

    /// Creates a config with defaults suitable for testing.
    ///
    /// Uses the default ports without ensuring that they are available.
    #[cfg(any(test, feature = "testsuite"))]
    pub fn for_test() -> Self {
        serialize::node_config_for_test_from_ports(7280, 7281)
    }

    #[cfg(any(test, feature = "testsuite"))]
    pub fn for_test_from_ports(rest_listen_port: u16, grpc_listen_port: u16) -> Self {
        serialize::node_config_for_test_from_ports(rest_listen_port, grpc_listen_port)
    }

    /// Test config with `enable_standalone_compactors = true`.
    #[cfg(any(test, feature = "testsuite"))]
    pub fn for_test_with_standalone_compactors() -> Self {
        let mut node_config = Self::for_test();
        node_config.enable_standalone_compactors = true;
        node_config
    }
}

#[cfg(test)]
mod tests {
    use quickwit_proto::indexing::CpuCapacity;

    use super::*;
    use crate::IndexerConfig;

    #[test]
    fn test_cache_defaults_and_capacity_aliases() {
        let defaults = SearcherConfig::default();
        assert_eq!(
            defaults.resolved_storage_cache().unwrap().unwrap(),
            StorageCacheConfig {
                directory: None,
                disk_capacity: ByteSize::b(0),
                memory_capacity: ByteSize::mb(1500),
            }
        );
        for yaml in [
            "{}",
            "storage_cache: null",
            "fast_field_cache: {}\nsplit_footer_cache: {virtual_caches: []}",
            "partial_request_cache_capacity: 64M\npredicate_cache_capacity: 256M",
            "partial_request_cache: {memory_capacity: 64M}\npredicate_cache: {capacity: 256M, \
             virtual_caches: []}",
        ] {
            let config: SearcherConfig = serde_yaml::from_str(yaml).unwrap();
            config.validate().unwrap();
            assert_eq!(
                config.resolved_storage_cache().unwrap(),
                defaults.resolved_storage_cache().unwrap()
            );
            assert_eq!(
                config.partial_request_cache.memory_capacity(),
                ByteSize::mb(64)
            );
            assert_eq!(config.predicate_cache.memory_capacity(), ByteSize::mb(256));
            for cache in [&config.partial_request_cache, &config.predicate_cache] {
                assert!(
                    cache
                        .storage_cache(config.storage_cache_directory.as_deref())
                        .unwrap()
                        .is_none()
                );
            }
        }
        for (yaml, memory_capacity) in [
            ("fast_field_cache_capacity: 32M", ByteSize::mb(532)),
            ("fast_field_cache: {capacity: 32M}", ByteSize::mb(532)),
            ("split_footer_cache_capacity: 32M", ByteSize::mb(1032)),
            (
                "split_footer_cache: {memory_capacity: 32M}",
                ByteSize::mb(1032),
            ),
            ("fast_field_cache: 0", ByteSize::mb(500)),
            ("split_footer_cache: 0", ByteSize::gb(1)),
            (
                "fast_field_cache: 32M\nsplit_footer_cache: 64M",
                ByteSize::mb(96),
            ),
            (
                "fast_field_cache: 18446744073709551615\nsplit_footer_cache: 0",
                ByteSize::b(u64::MAX),
            ),
        ] {
            let config: SearcherConfig = serde_yaml::from_str(yaml).unwrap();
            config.validate().unwrap();
            assert_eq!(
                config
                    .resolved_storage_cache()
                    .unwrap()
                    .unwrap()
                    .memory_capacity,
                memory_capacity,
                "{yaml}"
            );
        }
        for yaml in [
            "partial_request_cache_capacity: 0\npredicate_cache: {memory_capacity: \
             0}\nfast_field_cache_capacity: 0\nsplit_footer_cache_capacity: 0",
            "storage_cache: {memory_capacity: 0, disk_capacity: 0}\npartial_request_cache: \
             {memory_capacity: 0, disk_capacity: 0}\npredicate_cache: {memory_capacity: 0, \
             disk_capacity: 0}",
        ] {
            let config: SearcherConfig = serde_yaml::from_str(yaml).unwrap();
            config.validate().unwrap();
            for cache in [&config.partial_request_cache, &config.predicate_cache] {
                assert_eq!(cache.memory_capacity(), ByteSize::b(0));
                assert!(cache.storage_cache(None).unwrap().is_none());
            }
            assert!(config.resolved_storage_cache().unwrap().is_none());
        }
    }

    #[test]
    fn test_storage_caches_share_directory() {
        let config: SearcherConfig = serde_yaml::from_str(
            "storage_cache_directory: /tmp/feuer\nstorage_cache: {disk_capacity: 300GiB, \
             memory_capacity: 1GiB}\npartial_request_cache: {disk_capacity: \
             20GiB}\npredicate_cache: {disk_capacity: 0}",
        )
        .unwrap();
        config.validate().unwrap();
        let directory = config.storage_cache_directory.as_deref();
        for cache in [
            config.resolved_storage_cache().unwrap(),
            config
                .partial_request_cache
                .storage_cache(directory)
                .unwrap(),
            config.predicate_cache.storage_cache(directory).unwrap(),
        ] {
            assert_eq!(cache.unwrap().directory().unwrap(), Path::new("/tmp/feuer"));
        }
        // Resolution leaves the user-specified configuration unchanged.
        let serialized = serde_json::to_value(&config).unwrap();
        assert!(serialized["storage_cache"].get("path").is_none());
        assert_eq!(
            serialized["storage_cache"]["disk_capacity"],
            ByteSize::gib(300).as_u64()
        );
        assert_eq!(serialized["storage_cache_directory"], "/tmp/feuer");
        assert!(serialized.get("fast_field_cache").is_none());
        let roundtrip: SearcherConfig = serde_json::from_value(serialized).unwrap();
        assert_eq!(roundtrip.storage_cache, config.storage_cache);
        assert_eq!(
            roundtrip.storage_cache_directory,
            config.storage_cache_directory
        );

        // Resolved directories are runtime state and never become per-cache settings.
        let resolved = config.resolved_storage_cache().unwrap().unwrap();
        let serialized = serde_json::to_value(resolved).unwrap();
        assert!(serialized.get("directory").is_none());
        assert!(serialized.get("path").is_none());
    }

    #[test]
    fn test_cache_rejects_per_cache_directories() {
        for name in [
            "storage_cache",
            "partial_request_cache",
            "predicate_cache",
            "fast_field_cache",
            "split_footer_cache",
        ] {
            for field in ["path", "directory"] {
                let yaml = format!(
                    "storage_cache_directory: /tmp/cache\n{name}: {{{field}: /tmp/other, \
                     disk_capacity: 1G, memory_capacity: 1M}}"
                );
                assert!(
                    serde_yaml::from_str::<SearcherConfig>(&yaml).is_err(),
                    "{yaml}"
                );
            }
        }
    }

    #[test]
    fn test_storage_cache_overrides_legacy_budgets() {
        for legacy in [
            "fast_field_cache: 0\nsplit_footer_cache: 0",
            // Overridden budgets are validated but never summed.
            "fast_field_cache: 18446744073709551615\nsplit_footer_cache: 1",
        ] {
            for settings in [
                "disk_capacity: 0, memory_capacity: 128M",
                "disk_capacity: 1G, memory_capacity: 128M",
            ] {
                let config: SearcherConfig = serde_yaml::from_str(&format!(
                    "{legacy}\nstorage_cache_directory: /tmp/cache\nstorage_cache: {{{settings}}}"
                ))
                .unwrap();
                config.validate().unwrap();
                let resolved = config.resolved_storage_cache().unwrap().unwrap();
                let explicit = config.storage_cache.unwrap();
                assert_eq!(resolved.memory_capacity, explicit.memory_capacity);
                assert_eq!(resolved.disk_capacity, explicit.disk_capacity);
                assert_eq!(resolved.directory().unwrap(), Path::new("/tmp/cache"));
            }
        }
    }

    #[test]
    fn test_storage_cache_memory_only() {
        let config: SearcherConfig = serde_yaml::from_str(
            "storage_cache: {disk_capacity: 0, memory_capacity: 32M}\npartial_request_cache: \
             {disk_capacity: 0, memory_capacity: 32M}\npredicate_cache: {disk_capacity: 0, \
             memory_capacity: 32M}",
        )
        .unwrap();
        config.validate().unwrap();
        for cache in [
            config.resolved_storage_cache().unwrap(),
            config.partial_request_cache.storage_cache(None).unwrap(),
            config.predicate_cache.storage_cache(None).unwrap(),
        ] {
            let cache = cache.unwrap();
            assert!(cache.directory.is_none());
            assert_eq!(cache.disk_capacity, ByteSize::b(0));
            assert_eq!(cache.memory_capacity, ByteSize::mb(32));
        }
    }

    #[test]
    fn test_cache_capacities_round_trip_exactly() {
        let cache: CacheConfig =
            serde_yaml::from_str("{capacity: 64000001, disk_capacity: 1000000001}").unwrap();
        let serialized = serde_json::to_value(&cache).unwrap();
        assert_eq!(serialized["memory_capacity"], 64000001u64);
        assert_eq!(serialized["disk_capacity"], 1000000001u64);
        assert!(serialized.get("capacity").is_none());
        assert_eq!(
            serde_json::from_value::<CacheConfig>(serialized).unwrap(),
            cache
        );
        assert!(
            serde_yaml::from_str::<CacheConfig>("{capacity: 64MiB, memory_capacity: 128MiB}")
                .is_err()
        );

        let config: SearcherConfig = serde_yaml::from_str(
            "fast_field_cache_capacity: 32M\nsplit_footer_cache_capacity: 64M",
        )
        .unwrap();
        let serialized = serde_json::to_value(&config).unwrap();
        assert_eq!(
            serialized["fast_field_cache"]["memory_capacity"],
            32_000_000u64
        );
        assert_eq!(
            serialized["split_footer_cache"]["memory_capacity"],
            64_000_000u64
        );
        let round_trip: SearcherConfig = serde_json::from_value(serialized).unwrap();
        assert_eq!(
            round_trip.legacy_fast_field_cache,
            config.legacy_fast_field_cache
        );
        assert_eq!(
            round_trip.legacy_split_footer_cache,
            config.legacy_split_footer_cache
        );
    }

    #[test]
    fn test_cache_rejects_invalid_settings() {
        for (yaml, message) in [
            (
                "storage_cache_directory: ''",
                "storage_cache_directory must not be empty",
            ),
            (
                "storage_cache: {disk_capacity: 1G, memory_capacity: 1M}",
                "storage_cache_directory must be set when disk_capacity is greater than zero",
            ),
            (
                "predicate_cache: {disk_capacity: 1G}",
                "storage_cache_directory must be set when disk_capacity is greater than zero",
            ),
            (
                "fast_field_cache: 18446744073709551615\nsplit_footer_cache: 1",
                "capacities overflow",
            ),
        ] {
            let config: SearcherConfig = serde_yaml::from_str(yaml).unwrap();
            let error = format!("{:#}", config.validate().unwrap_err());
            assert!(error.contains(message), "{yaml}: {error}");
        }
    }

    #[test]
    fn test_searcher_caches_ignore_policy_and_virtual_caches() {
        for name in [
            "fast_field_cache",
            "split_footer_cache",
            "fast_field_cache_capacity",
            "split_footer_cache_capacity",
            "partial_request_cache",
            "partial_request_cache_capacity",
            "predicate_cache",
            "predicate_cache_capacity",
        ] {
            for policy in ["lru", "s3-fifo", "tiny-lfu"] {
                for capacity in ["0", "32M"] {
                    for extra in [
                        "",
                        "storage_cache: {disk_capacity: 0, memory_capacity: 128M}",
                        "storage_cache_directory: /tmp/cache",
                    ] {
                        let disk = if extra.starts_with("storage_cache_directory")
                            && (name.starts_with("partial_request")
                                || name.starts_with("predicate"))
                            && capacity != "0"
                        {
                            ", disk_capacity: 1G"
                        } else {
                            ""
                        };
                        let baseline: SearcherConfig = serde_yaml::from_str(&format!(
                            "{name}: {{capacity: {capacity}{disk}}}\n{extra}"
                        ))
                        .unwrap();
                        let config: SearcherConfig = serde_yaml::from_str(&format!(
                            "{name}: {{capacity: {capacity}{disk}, policy: {policy}, \
                             virtual_caches: [{{capacity: 2G, policy: tiny-lfu}}]}}\n{extra}"
                        ))
                        .unwrap();
                        config.validate().unwrap();
                        assert_eq!(
                            config.resolved_storage_cache().unwrap(),
                            baseline.resolved_storage_cache().unwrap()
                        );
                        for (cache, expected) in [
                            (
                                &config.partial_request_cache,
                                &baseline.partial_request_cache,
                            ),
                            (&config.predicate_cache, &baseline.predicate_cache),
                        ] {
                            assert_eq!(cache.memory_capacity(), expected.memory_capacity());
                            assert_eq!(
                                cache
                                    .storage_cache(config.storage_cache_directory.as_deref())
                                    .unwrap(),
                                expected
                                    .storage_cache(baseline.storage_cache_directory.as_deref())
                                    .unwrap()
                            );
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn test_legacy_cache_settings_are_validated_even_when_overridden() {
        for name in [
            "fast_field_cache",
            "split_footer_cache",
            "fast_field_cache_capacity",
            "split_footer_cache_capacity",
        ] {
            for (settings, message) in [
                ("disk_capacity: 0", "disk_capacity is not supported"),
                ("disk_capacity: 1G", "disk_capacity is not supported"),
            ] {
                for explicit in [
                    "",
                    "storage_cache: {disk_capacity: 0, memory_capacity: 128M}",
                ] {
                    let error = serde_yaml::from_str::<SearcherConfig>(&format!(
                        "{name}: {{capacity: 0, {settings}}}\n{explicit}"
                    ))
                    .unwrap_err()
                    .to_string();
                    assert!(error.contains(message), "{name}: {error}");
                }
            }
        }
    }

    #[test]
    fn test_node_config_redact_metastore_uris() {
        let mut config = NodeConfig::for_test();
        config.metastore_uri = Uri::for_test("postgresql://username:password@host:5432/db");
        config.metastore_read_replica_uri = Some(Uri::for_test(
            "postgresql://replica-user:replica-password@replica-host:5432/db",
        ));

        config.redact();

        assert_eq!(
            config.metastore_uri,
            "postgresql://username:***redacted***@host:5432/db"
        );
        assert_eq!(
            config.metastore_read_replica_uri.unwrap(),
            "postgresql://replica-user:***redacted***@replica-host:5432/db"
        );
    }

    #[test]
    fn test_indexer_config_serialization() {
        {
            let indexer_config: IndexerConfig = serde_json::from_str(r#"{}"#).unwrap();
            assert_eq!(&indexer_config, &IndexerConfig::default());
            assert!(indexer_config.cpu_capacity.cpu_millis() > 0);
            assert_eq!(indexer_config.cpu_capacity.cpu_millis() % 1_000, 0);
        }
        {
            let indexer_config: IndexerConfig =
                serde_yaml::from_str(r#"cpu_capacity: 1.5"#).unwrap();
            assert_eq!(
                indexer_config.cpu_capacity,
                CpuCapacity::from_cpu_millis(1500)
            );
            let indexer_config_json = serde_json::to_value(&indexer_config).unwrap();
            assert_eq!(
                indexer_config_json
                    .get("cpu_capacity")
                    .unwrap()
                    .as_str()
                    .unwrap(),
                "1500m"
            );
        }
        {
            let indexer_config: IndexerConfig =
                serde_yaml::from_str(r#"cpu_capacity: 1500m"#).unwrap();
            assert_eq!(
                indexer_config.cpu_capacity,
                CpuCapacity::from_cpu_millis(1500)
            );
            let indexer_config_json = serde_json::to_value(&indexer_config).unwrap();
            assert_eq!(
                indexer_config_json
                    .get("cpu_capacity")
                    .unwrap()
                    .as_str()
                    .unwrap(),
                "1500m"
            );
        }
    }

    #[test]
    fn test_searcher_config_warmup_single_split_max_allocation_default() {
        let searcher_config = SearcherConfig {
            warmup_memory_budget: ByteSize::gb(8),
            ..Default::default()
        };
        assert_eq!(searcher_config.warmup_single_split_max_allocation, None);
        assert_eq!(
            searcher_config.effective_warmup_single_split_max_allocation(),
            ByteSize::gb(2)
        );
        searcher_config.validate().unwrap();
    }

    #[test]
    fn test_searcher_config_warmup_single_split_max_allocation_default_large_budget() {
        // A quarter of the budget (25GB) is above the 4GB cap.
        let searcher_config = SearcherConfig {
            warmup_memory_budget: ByteSize::gb(100),
            ..Default::default()
        };
        assert_eq!(
            searcher_config.effective_warmup_single_split_max_allocation(),
            ByteSize::gb(4)
        );
        searcher_config.validate().unwrap();
    }

    #[test]
    fn test_searcher_config_warmup_single_split_max_allocation_default_small_budget() {
        // A quarter of the budget (250MB) is below the initial allocation (300MB): the default
        // max is the initial allocation, so the initial allocation is never capped.
        let searcher_config = SearcherConfig {
            warmup_memory_budget: ByteSize::gb(1),
            ..Default::default()
        };
        assert_eq!(
            searcher_config.warmup_single_split_initial_allocation,
            ByteSize::mb(300)
        );
        assert_eq!(
            searcher_config.effective_warmup_single_split_max_allocation(),
            ByteSize::mb(300)
        );
        searcher_config.validate().unwrap();
    }

    #[test]
    fn test_searcher_config_warmup_single_split_max_allocation_explicit() {
        let searcher_config: SearcherConfig = serde_json::from_str(
            r#"{"warmup_memory_budget": "8GB", "warmup_single_split_max_allocation": "1GB"}"#,
        )
        .unwrap();
        assert_eq!(
            searcher_config.warmup_single_split_max_allocation,
            Some(ByteSize::gb(1))
        );
        assert_eq!(
            searcher_config.effective_warmup_single_split_max_allocation(),
            ByteSize::gb(1)
        );
        searcher_config.validate().unwrap();
    }

    #[test]
    fn test_searcher_config_warmup_single_split_max_allocation_validation() {
        let above_budget_config = SearcherConfig {
            warmup_memory_budget: ByteSize::gb(8),
            warmup_single_split_max_allocation: Some(ByteSize::gb(9)),
            ..Default::default()
        };
        assert_eq!(
            above_budget_config.validate().unwrap_err().to_string(),
            format!(
                "warmup_single_split_max_allocation ({}) must be lower or equal to \
                 warmup_memory_budget ({})",
                ByteSize::gb(9),
                ByteSize::gb(8)
            )
        );

        // Checked even without a split cache.
        let initial_above_budget_config = SearcherConfig {
            warmup_memory_budget: ByteSize::mb(100),
            ..Default::default()
        };
        assert!(initial_above_budget_config.split_cache.is_none());
        assert_eq!(
            initial_above_budget_config
                .validate()
                .unwrap_err()
                .to_string(),
            format!(
                "warmup_single_split_initial_allocation ({}) must be lower or equal to \
                 warmup_memory_budget ({})",
                ByteSize::mb(300),
                ByteSize::mb(100)
            )
        );

        let max_below_initial_config = SearcherConfig {
            warmup_memory_budget: ByteSize::gb(8),
            warmup_single_split_max_allocation: Some(ByteSize::mb(200)),
            ..Default::default()
        };
        assert_eq!(
            max_below_initial_config.validate().unwrap_err().to_string(),
            format!(
                "warmup_single_split_initial_allocation ({}) must be lower or equal to \
                 warmup_single_split_max_allocation ({})",
                ByteSize::mb(300),
                ByteSize::mb(200)
            )
        );
    }

    #[test]
    fn test_searcher_config_whole_file_fetch() {
        let config: SearcherConfig = serde_yaml::from_str(
            "whole_file_fetch_max_size: 8MiB\nwhole_file_fetch_extensions: [fast]",
        )
        .unwrap();
        config.validate().unwrap();
        assert_eq!(
            config.effective_whole_file_fetch_max_size(),
            ByteSize::mib(8)
        );
        assert_eq!(config.whole_file_fetch_extensions, ["fast"]);

        let dotted_config: SearcherConfig =
            serde_yaml::from_str("whole_file_fetch_extensions: [.fast]").unwrap();
        dotted_config.validate().unwrap_err();

        // Capped to half of the per-split warmup memory, without failing the validation.
        let small_split_config = SearcherConfig {
            warmup_single_split_initial_allocation: ByteSize::mb(50),
            warmup_single_split_max_allocation: Some(ByteSize::mb(50)),
            ..Default::default()
        };
        small_split_config.validate().unwrap();
        assert_eq!(
            small_split_config.effective_whole_file_fetch_max_size(),
            ByteSize::mb(25)
        );
    }

    #[test]
    fn test_validate_ingest_api_default() {
        let ingest_api_config: IngestApiConfig = serde_yaml::from_str("").unwrap();
        assert!(ingest_api_config.validate().is_ok());
        assert_eq!(ingest_api_config, IngestApiConfig::default());
    }

    #[test]
    fn test_validate_ingest_api_config() {
        {
            let ingest_api_config: IngestApiConfig = serde_yaml::from_str(
                r#"
                    max_queue_disk_usage: 100M
                    grpc_compression_algorithm: zstd
                "#,
            )
            .unwrap();
            assert_eq!(
                ingest_api_config.validate().unwrap_err().to_string(),
                "max_queue_disk_usage must be at least 256 MiB, got `100.0 MB`"
            );
            assert_eq!(
                ingest_api_config.grpc_compression_encoding().unwrap(),
                CompressionEncoding::Zstd
            );
        }
        {
            let ingest_api_config: IngestApiConfig = serde_yaml::from_str(
                r#"
                    max_queue_memory_usage: 600M
                    max_queue_disk_usage: 500M
                "#,
            )
            .unwrap();
            assert_eq!(
                ingest_api_config.validate().unwrap_err().to_string(),
                "max_queue_disk_usage (500.0 MB) must be at least max_queue_memory_usage (600.0 \
                 MB)"
            );
        }
        {
            let ingest_api_config: IngestApiConfig = serde_yaml::from_str(
                r#"
                    shard_throughput_limit: 101MiB
                "#,
            )
            .unwrap();
            assert_eq!(
                ingest_api_config.validate().unwrap_err().to_string(),
                "shard_throughput_limit (101.0 MiB) must be within 1MiB and 100MiB"
            );
        }
        {
            let ingest_api_config: IngestApiConfig = serde_yaml::from_str(
                r#"
                    shard_throughput_limit: 512KiB
                "#,
            )
            .unwrap();
            assert_eq!(
                ingest_api_config.validate().unwrap_err().to_string(),
                "shard_throughput_limit (512.0 KiB) must be within 1MiB and 100MiB"
            );
        }
        for shard_throughput_limit in ["1MiB", "100MiB"] {
            let ingest_api_config: IngestApiConfig =
                serde_yaml::from_str(&format!("shard_throughput_limit: {shard_throughput_limit}"))
                    .unwrap();
            assert!(ingest_api_config.validate().is_ok());
        }
    }

    #[test]
    fn test_ingest_api_shard_scaling_ratios() {
        let default_config = IngestApiConfig::default();
        assert_eq!(default_config.shard_scale_up_short_term_ratio, 0.8);
        assert_eq!(default_config.shard_scale_up_long_term_ratio, 0.3);
        assert_eq!(default_config.shard_scale_down_ratio, 0.2);

        let ingest_api_config: IngestApiConfig = serde_yaml::from_str(
            r#"
                shard_scale_up_short_term_ratio: 0.9
                shard_scale_up_long_term_ratio: 0.8
                shard_scale_down_ratio: 0.6
            "#,
        )
        .unwrap();
        assert!(ingest_api_config.validate().is_ok());
        assert_eq!(ingest_api_config.shard_scale_up_short_term_ratio, 0.9);
        assert_eq!(ingest_api_config.shard_scale_up_long_term_ratio, 0.8);
        assert_eq!(ingest_api_config.shard_scale_down_ratio, 0.6);

        let ingest_api_config: IngestApiConfig = serde_yaml::from_str(
            r#"
                shard_scale_up_short_term_ratio: 0.5
                shard_scale_up_long_term_ratio: 0.5
                shard_scale_down_ratio: 0.4
            "#,
        )
        .unwrap();
        assert!(ingest_api_config.validate().is_ok());

        for (ratios_yaml, expected_error) in [
            (
                "shard_scale_down_ratio: 0.0",
                "shard_scale_down_ratio (0) must be greater than 0 and less than \
                 shard_scale_up_long_term_ratio (0.3)",
            ),
            (
                "shard_scale_down_ratio: 0.3",
                "shard_scale_down_ratio (0.3) must be greater than 0 and less than \
                 shard_scale_up_long_term_ratio (0.3)",
            ),
            (
                "shard_scale_up_long_term_ratio: 0.9",
                "shard_scale_up_long_term_ratio (0.9) must be at most \
                 shard_scale_up_short_term_ratio (0.8), which must be at most 1",
            ),
            (
                "shard_scale_up_short_term_ratio: 1.1",
                "shard_scale_up_long_term_ratio (0.3) must be at most \
                 shard_scale_up_short_term_ratio (1.1), which must be at most 1",
            ),
        ] {
            let ingest_api_config: IngestApiConfig = serde_yaml::from_str(ratios_yaml).unwrap();
            assert_eq!(
                ingest_api_config.validate().unwrap_err().to_string(),
                expected_error,
                "{ratios_yaml}"
            );
        }
    }

    #[test]
    fn test_ingest_api_shard_scaling_rate_limits() {
        let default_config = IngestApiConfig::default();
        assert_eq!(
            default_config.shard_scale_up_interval.as_duration(),
            Duration::from_secs(12)
        );
        assert_eq!(default_config.shard_scale_up_burst.get(), 5);
        assert_eq!(
            default_config.shard_scale_down_interval.as_duration(),
            Duration::from_mins(1)
        );
        assert_eq!(default_config.shard_scale_down_burst.get(), 1);

        let ingest_api_config: IngestApiConfig = serde_yaml::from_str(
            r#"
                shard_scale_up_interval: 6s
                shard_scale_up_burst: 10
                shard_scale_down_interval: 30s
                shard_scale_down_burst: 2
            "#,
        )
        .unwrap();
        assert!(ingest_api_config.validate().is_ok());
        assert_eq!(
            ingest_api_config.shard_scale_up_interval.as_duration(),
            Duration::from_secs(6)
        );
        assert_eq!(ingest_api_config.shard_scale_up_burst.get(), 10);
        assert_eq!(
            ingest_api_config.shard_scale_down_interval.as_duration(),
            Duration::from_secs(30)
        );
        assert_eq!(ingest_api_config.shard_scale_down_burst.get(), 2);

        for (interval_yaml, expected_error) in [
            (
                "shard_scale_up_interval: 0s",
                "shard_scale_up_interval must be greater than 0",
            ),
            (
                "shard_scale_down_interval: 0s",
                "shard_scale_down_interval must be greater than 0",
            ),
        ] {
            let ingest_api_config: IngestApiConfig = serde_yaml::from_str(interval_yaml).unwrap();
            assert_eq!(
                ingest_api_config.validate().unwrap_err().to_string(),
                expected_error,
                "{interval_yaml}"
            );
        }
        for burst_yaml in ["shard_scale_up_burst: 0", "shard_scale_down_burst: 0"] {
            serde_yaml::from_str::<IngestApiConfig>(burst_yaml).unwrap_err();
        }
    }

    #[test]
    fn test_ingest_api_shard_scale_down_step() {
        let default_config = IngestApiConfig::default();
        assert_eq!(default_config.shard_scale_down_step, NonZeroUsize::MIN);

        let ingest_api_config: IngestApiConfig = serde_yaml::from_str(
            r#"
                shard_scale_down_step: 5
            "#,
        )
        .unwrap();
        assert!(ingest_api_config.validate().is_ok());
        assert_eq!(
            ingest_api_config.shard_scale_down_step,
            NonZeroUsize::new(5).unwrap()
        );

        serde_yaml::from_str::<IngestApiConfig>("shard_scale_down_step: 0").unwrap_err();
    }

    #[test]
    fn test_ingest_api_max_body_size_default_and_alias() {
        let default_config = IngestApiConfig::default();
        assert_eq!(default_config.max_body_size, ByteSize::mib(10));

        // Former name, kept as an alias.
        let ingest_api_config: IngestApiConfig = serde_yaml::from_str(
            r#"
                content_length_limit: 20M
            "#,
        )
        .unwrap();
        assert_eq!(ingest_api_config.max_body_size, ByteSize::mb(20));
        assert!(ingest_api_config.validate().is_ok());

        let ingest_api_config: IngestApiConfig = serde_yaml::from_str(
            r#"
                max_body_size: 20M
            "#,
        )
        .unwrap();
        assert_eq!(ingest_api_config.max_body_size, ByteSize::mb(20));
    }

    #[test]
    fn test_ingest_api_max_decompressed_body_size() {
        let default_config = IngestApiConfig::default();
        assert_eq!(
            default_config.max_decompressed_body_size,
            ByteSize::mib(256)
        );

        let ingest_api_config: IngestApiConfig = serde_yaml::from_str(
            r#"
                max_body_size: 10MiB
                max_decompressed_body_size: 1MiB
            "#,
        )
        .unwrap();
        assert_eq!(
            ingest_api_config.validate().unwrap_err().to_string(),
            "max_decompressed_body_size (1.0 MiB) must be at least max_body_size (10.0 MiB)"
        );

        let ingest_api_config: IngestApiConfig = serde_yaml::from_str(
            r#"
                max_decompressed_body_size: 5GiB
            "#,
        )
        .unwrap();
        assert_eq!(
            ingest_api_config.validate().unwrap_err().to_string(),
            "max_decompressed_body_size (5.0 GiB) must be at most 4GiB"
        );
    }

    #[test]
    fn test_ingest_api_config_decommission_timeout() {
        let default_config = IngestApiConfig::default();
        assert_eq!(
            default_config.decommission_timeout(),
            Duration::from_mins(5)
        );

        let yaml_config: IngestApiConfig = serde_yaml::from_str(
            r#"
                decommission_timeout: 2m
            "#,
        )
        .unwrap();
        assert_eq!(yaml_config.decommission_timeout(), Duration::from_mins(2));
    }

    #[test]
    fn test_compactor_config_decommission_timeout() {
        let default_config = CompactorConfig::default();
        assert_eq!(
            default_config.decommission_timeout(),
            Duration::from_mins(5)
        );

        let yaml_config: CompactorConfig = serde_yaml::from_str(
            r#"
                decommission_timeout: 2m
            "#,
        )
        .unwrap();
        assert_eq!(yaml_config.decommission_timeout(), Duration::from_mins(2));
    }

    #[track_caller]
    fn test_keepalive_config_serialization_aux(
        keep_alive_json: serde_json::Value,
        expected_interval: Duration,
        expected_timeout: Duration,
    ) {
        let keep_alive_config: KeepAliveConfig = serde_json::from_value(keep_alive_json).unwrap();
        assert_eq!(*keep_alive_config.interval, expected_interval);
        assert_eq!(*keep_alive_config.timeout, expected_timeout);
        // The config round-trips through serde unchanged.
        let reserialized = serde_json::to_value(&keep_alive_config).unwrap();
        let roundtripped: KeepAliveConfig = serde_json::from_value(reserialized).unwrap();
        assert_eq!(*roundtripped.interval, expected_interval);
        assert_eq!(*roundtripped.timeout, expected_timeout);
    }

    #[test]
    fn test_keepalive_config_serialization() {
        test_keepalive_config_serialization_aux(
            serde_json::json!({}),
            Duration::from_secs(10),
            Duration::from_secs(5),
        );
        test_keepalive_config_serialization_aux(
            serde_json::json!({
                "interval": "3s",
                "timeout": "1s",
            }),
            Duration::from_secs(3),
            Duration::from_secs(1),
        );
    }

    #[test]
    fn test_grpc_config_serialization_default() {
        let grpc_config: GrpcConfig = serde_json::from_str(r#"{}"#).unwrap();
        assert_eq!(
            grpc_config.max_message_size,
            GrpcConfig::default().max_message_size
        );

        let grpc_config: GrpcConfig = serde_yaml::from_str(
            r#"
                max_message_size: 4MiB
            "#,
        )
        .unwrap();
        assert_eq!(grpc_config.max_message_size, ByteSize::mib(4));
    }

    #[test]
    fn test_grpc_config_validate() {
        let grpc_config = GrpcConfig {
            max_message_size: ByteSize::mb(1),
            ..Default::default()
        };
        assert!(grpc_config.validate().is_ok());

        let grpc_config = GrpcConfig {
            max_message_size: ByteSize::kb(1),
            ..Default::default()
        };
        assert!(grpc_config.validate().is_err());
    }

    #[test]
    fn test_grpc_config_validate_rejects_connection_age_grace_without_age() {
        let grpc_config = GrpcConfig {
            max_connection_age_grace: Some(HumanDuration::try_from("10s".to_string()).unwrap()),
            ..Default::default()
        };
        let error = grpc_config.validate().unwrap_err().to_string();
        assert!(
            error.contains("requires `grpc.max_connection_age`"),
            "unexpected error: {error}"
        );

        let grpc_config = GrpcConfig {
            max_connection_age: Some(HumanDuration::try_from("1h".to_string()).unwrap()),
            max_connection_age_grace: Some(HumanDuration::try_from("10s".to_string()).unwrap()),
            ..Default::default()
        };
        assert!(grpc_config.validate().is_ok());
    }

    fn tls_config(poll_interval: &str) -> TlsConfig {
        TlsConfig {
            cert_path: "/path/to/server.crt".to_string(),
            key_path: "/path/to/server.key".to_string(),
            ca_path: String::new(),
            expected_name: None,
            verify_client_cert: false,
            cert_poll_interval: HumanDuration::try_from(poll_interval.to_string()).unwrap(),
        }
    }

    #[test]
    fn test_tls_config_validate() {
        assert!(tls_config("5m").validate().is_ok());

        let error = tls_config("0s").validate().unwrap_err().to_string();
        assert!(
            error.contains("must be greater than zero"),
            "unexpected error: {error}"
        );
    }

    #[test]
    fn test_grpc_config_validate_rejects_zero_tls_poll_interval() {
        let grpc_config = GrpcConfig {
            max_message_size: ByteSize::mib(20),
            tls_config: Some(tls_config("0s")),
            ..Default::default()
        };
        assert!(grpc_config.validate().is_err());
    }
}
