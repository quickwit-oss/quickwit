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

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, LazyLock};
use std::task::{Context, Poll};
use std::time::{Duration, SystemTime};
use std::{fmt, io};

use anyhow::{Context as AnyhhowContext, anyhow};
use async_trait::async_trait;
use aws_config::retry::ErrorKind;
use aws_config::stalled_stream_protection::StalledStreamProtectionConfig;
use aws_credential_types::provider::SharedCredentialsProvider;
use aws_sdk_s3::Client as S3Client;
use aws_sdk_s3::config::{
    Credentials, Region, RequestChecksumCalculation, ResponseChecksumValidation,
};
use aws_sdk_s3::error::{ProvideErrorMetadata, SdkError};
use aws_sdk_s3::operation::delete_objects::DeleteObjectsOutput;
use aws_sdk_s3::operation::get_object::{GetObjectError, GetObjectOutput};
use aws_sdk_s3::primitives::{AggregatedBytes, ByteStream};
use aws_sdk_s3::types::builders::ObjectIdentifierBuilder;
use aws_sdk_s3::types::{
    ChecksumAlgorithm, CompletedMultipartUpload, CompletedPart, Delete, EncodingType,
    ObjectIdentifier,
};
use base64::prelude::{BASE64_STANDARD, Engine};
use bytes::Bytes;
use bytesize::ByteSize;
use futures::{StreamExt, stream};
use percent_encoding::percent_decode_str;
use quickwit_aws::retry::{AwsRetryable, aws_retry};
use quickwit_aws::{aws_behavior_version, get_aws_config};
use quickwit_common::retry::{Retry, RetryParams};
use quickwit_common::thread_pool::run_cpu_intensive;
use quickwit_common::uri::Uri;
use quickwit_common::{chunk_range, into_u64_range};
use quickwit_config::S3StorageConfig;
use quickwit_metrics::{HistogramTimer, counter, label_values};
use regex::Regex;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt, BufReader, ReadBuf};
use tokio::sync::Semaphore;
use tracing::{Instrument, info, instrument, warn};

use crate::metrics::{ERROR_CLASS, object_storage_get_slice_in_flight_guards};
use crate::object_storage::MultiPartPolicy;
use crate::stable_deref_bytes::into_owned_bytes;
use crate::storage::{SendableAsync, default_get_slice_into};
use crate::{
    BulkDeleteError, DeleteFailure, ListObjectsStream, ObjectMetadata, OwnedBytes, Storage,
    StorageError, StorageErrorKind, StorageResolverError, StorageResult,
};

static S3_MAX_CONCURRENCY: LazyLock<usize> =
    LazyLock::new(|| quickwit_common::get_from_env("QW_S3_MAX_CONCURRENCY", 10_000usize, false));

/// Semaphore to limit the number of concurrent requests to the object store. Some object stores
/// (R2, SeaweedFs...) return errors when too many concurrent requests are emitted.
static REQUEST_SEMAPHORE: LazyLock<Arc<Semaphore>> =
    LazyLock::new(|| Arc::new(Semaphore::new(*S3_MAX_CONCURRENCY)));

/// Bounded concurrency cap and per-request timeout for background `AbortMultipartUpload`
/// cleanup so aborts respect `QW_S3_MAX_CONCURRENCY` via `REQUEST_SEMAPHORE` while leaving
/// foreground request capacity available when concurrency is small.
static ABORT_MULTIPART_SEMAPHORE: LazyLock<Arc<Semaphore>> = LazyLock::new(|| {
    let max_abort_permits = (*S3_MAX_CONCURRENCY / 2).clamp(1, 16);
    Arc::new(Semaphore::new(max_abort_permits))
});
const ABORT_CLEANUP_TIMEOUT: Duration = Duration::from_secs(30);

/// Wrap the async read handle together with a permit until the handle is dropped, counting
/// downloaded bytes as they are read.
struct S3AsyncRead<T: AsyncRead + Send + Unpin> {
    pub read: T,
    pub _permit: Result<tokio::sync::SemaphorePermit<'static>, tokio::sync::AcquireError>,
}

impl<T: AsyncRead + Send + Unpin> AsyncRead for S3AsyncRead<T> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let self_unpin = self.get_mut();
        let filled_before = buf.filled().len();
        let poll_result = Pin::new(&mut self_unpin.read).poll_read(cx, buf);
        if let Poll::Ready(Ok(())) = &poll_result {
            let num_bytes_read = buf.filled().len() - filled_before;
            crate::metrics::OBJECT_STORAGE_DOWNLOAD_NUM_BYTES.inc_by(num_bytes_read as u64);
        }
        poll_result
    }
}

/// S3-compatible object storage implementation.
pub struct S3CompatibleObjectStorage {
    s3_client: S3Client,
    uri: Uri,
    bucket: String,
    prefix: PathBuf,
    multipart_policy: MultiPartPolicy,
    retry_params: RetryParams,
    disable_multi_object_delete: bool,
    disable_multipart_upload: bool,
    checksum_algorithm: quickwit_config::ChecksumAlgorithm,
}

impl fmt::Debug for S3CompatibleObjectStorage {
    fn fmt(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter
            .debug_struct("S3CompatibleObjectStorage")
            .field("bucket", &self.bucket)
            .field("prefix", &self.prefix)
            .finish()
    }
}

fn get_credentials_provider(
    s3_storage_config: &S3StorageConfig,
) -> Option<SharedCredentialsProvider> {
    match (
        &s3_storage_config.access_key_id,
        &s3_storage_config.secret_access_key,
    ) {
        (Some(access_key_id), Some(secret_access_key)) => {
            info!("using S3 credentials defined in storage config");
            let credentials = Credentials::from_keys(access_key_id, secret_access_key, None);
            let credentials_provider = SharedCredentialsProvider::new(credentials);
            Some(credentials_provider)
        }
        _ => None,
    }
}

fn get_region(s3_storage_config: &S3StorageConfig) -> Option<Region> {
    s3_storage_config.region.clone().map(|region| {
        info!(region=%region, "using S3 region defined in storage config");
        Region::new(region)
    })
}

pub async fn create_s3_client(s3_storage_config: &S3StorageConfig) -> S3Client {
    let aws_config = get_aws_config().await;
    let credentials_provider =
        get_credentials_provider(s3_storage_config).or(aws_config.credentials_provider());
    let region = get_region(s3_storage_config).or(aws_config.region().cloned());
    let mut s3_config = aws_sdk_s3::Config::builder()
        .behavior_version(aws_behavior_version())
        .region(region);

    if let Some(identity_cache) = aws_config.identity_cache() {
        s3_config.set_identity_cache(identity_cache);
    }
    s3_config.set_credentials_provider(credentials_provider);
    s3_config.set_force_path_style(s3_storage_config.force_path_style_access());
    s3_config.set_http_client(aws_config.http_client());
    s3_config.set_retry_config(aws_config.retry_config().cloned());
    s3_config.set_sleep_impl(aws_config.sleep_impl());
    let stalled_stream_protection = StalledStreamProtectionConfig::enabled()
        .upload_enabled(!s3_storage_config.disable_stalled_stream_protection_upload)
        .download_enabled(!s3_storage_config.disable_stalled_stream_protection_download)
        .build();
    s3_config.set_stalled_stream_protection(Some(stalled_stream_protection));
    s3_config.set_timeout_config(aws_config.timeout_config().cloned());

    // We always disable response checksum. We mostly do range request anyway.
    // Somehow, localstack keeps returning the full checksum on range request, which
    // causes error.
    s3_config.set_response_checksum_validation(Some(ResponseChecksumValidation::WhenRequired));
    s3_config.set_request_checksum_calculation(Some(request_checksum_calculation(
        s3_storage_config.checksum_algorithm,
    )));

    if let Some(endpoint) = s3_storage_config.endpoint() {
        info!(endpoint=%endpoint, "using S3 endpoint defined in storage config or environment variable");
        s3_config.set_endpoint_url(Some(endpoint));
    }
    S3Client::from_conf(s3_config.build())
}

impl S3CompatibleObjectStorage {
    /// Creates an object storage given a region and an uri.
    pub async fn from_uri(
        s3_storage_config: &S3StorageConfig,
        uri: &Uri,
    ) -> Result<Self, StorageResolverError> {
        let s3_client = create_s3_client(s3_storage_config).await;
        Self::from_uri_and_client(s3_storage_config, uri, s3_client).await
    }

    /// Creates an object storage given a region, an uri and an S3 client.
    pub async fn from_uri_and_client(
        s3_storage_config: &S3StorageConfig,
        uri: &Uri,
        s3_client: S3Client,
    ) -> Result<Self, StorageResolverError> {
        let (bucket, prefix) = parse_s3_uri(uri).ok_or_else(|| {
            let message = format!("failed to extract bucket name from S3 URI: {uri}");
            StorageResolverError::InvalidUri(message)
        })?;
        let retry_params = RetryParams::aggressive();
        let disable_multi_object_delete = s3_storage_config.disable_multi_object_delete;
        let disable_multipart_upload = s3_storage_config.disable_multipart_upload;
        Ok(Self {
            s3_client,
            uri: uri.clone(),
            bucket,
            prefix,
            multipart_policy: MultiPartPolicy::default(),
            retry_params,
            disable_multi_object_delete,
            disable_multipart_upload,
            checksum_algorithm: s3_storage_config.checksum_algorithm,
        })
    }

    /// Sets a specific for all buckets.
    ///
    /// This method overrides any existing prefix. (It does NOT
    /// append the argument to any existing prefix.)
    pub fn with_prefix(self, prefix: PathBuf) -> Self {
        Self {
            s3_client: self.s3_client,
            uri: self.uri,
            bucket: self.bucket,
            prefix,
            multipart_policy: self.multipart_policy,
            retry_params: self.retry_params,
            disable_multi_object_delete: self.disable_multi_object_delete,
            disable_multipart_upload: self.disable_multipart_upload,
            checksum_algorithm: self.checksum_algorithm,
        }
    }

    /// Sets the multipart policy.
    ///
    /// See `MultiPartPolicy`.
    #[cfg(feature = "integration-testsuite")]
    pub fn set_policy(&mut self, multipart_policy: MultiPartPolicy) {
        self.multipart_policy = multipart_policy;
    }
}

pub fn parse_s3_uri(uri: &Uri) -> Option<(String, PathBuf)> {
    static S3_URI_PTN: LazyLock<Regex> = LazyLock::new(|| {
        // s3://bucket/path/to/object
        Regex::new(r"s3(\+[^:]+)?://(?P<bucket>[^/]+)(/(?P<prefix>.+))?")
            .expect("The regular expression should compile.")
    });

    let captures = S3_URI_PTN.captures(uri.as_str())?;

    let bucket = captures.name("bucket")?.as_str().to_string();
    let prefix = captures
        .name("prefix")
        .map(|prefix_match| PathBuf::from(prefix_match.as_str()))
        .unwrap_or_default();
    Some((bucket, prefix))
}

/// Maps a [`ChecksumAlgorithm`] onto the AWS SDK's flexible-checksum algorithm.
/// `Md5` returns `None` because the S3 SDK silently no-ops `ChecksumAlgorithm::Md5`;
/// MD5 is instead sent via the legacy `Content-MD5` header, computed client-side.
fn aws_checksum_algorithm(
    strategy: quickwit_config::ChecksumAlgorithm,
) -> Option<ChecksumAlgorithm> {
    match strategy {
        quickwit_config::ChecksumAlgorithm::Crc32c => Some(ChecksumAlgorithm::Crc32C),
        quickwit_config::ChecksumAlgorithm::Md5 | quickwit_config::ChecksumAlgorithm::Disabled => {
            None
        }
    }
}

/// Returns the SDK-level automatic request-checksum mode for the configured [`ChecksumAlgorithm`].
///
/// Some legacy S3-compatible stores reject trailing checksums that are still computed
/// by the SDK for streaming bodies, even when manual checksum with md5 is set.
fn request_checksum_calculation(
    checksum_algorithm: quickwit_config::ChecksumAlgorithm,
) -> RequestChecksumCalculation {
    match checksum_algorithm {
        quickwit_config::ChecksumAlgorithm::Crc32c => RequestChecksumCalculation::WhenSupported,
        quickwit_config::ChecksumAlgorithm::Md5 | quickwit_config::ChecksumAlgorithm::Disabled => {
            RequestChecksumCalculation::WhenRequired
        }
    }
}

/// Coarse classification of an SDK error, used as a counter label.
/// timeout, io, throttling, transient, or other.
fn classify_sdk_error<E>(error: &SdkError<E>) -> &'static str
where E: ProvideErrorMetadata {
    match error {
        SdkError::TimeoutError(_) => "timeout",
        SdkError::DispatchFailure(failure) => {
            if failure.is_timeout() {
                "timeout"
            } else if failure.is_io() {
                "io"
            } else {
                match failure.as_other() {
                    Some(ErrorKind::ThrottlingError) => "throttling",
                    Some(ErrorKind::TransientError) => "transient",
                    _ => "other",
                }
            }
        }
        SdkError::ResponseError(_resp_error) => "response",
        SdkError::ServiceError(service_error) => {
            let Some(code_str) = service_error.err().code() else {
                return "other";
            };
            match code_str {
                "Throttling"
                | "ThrottlingException"
                | "ThrottledException"
                | "RequestThrottledException"
                | "TooManyRequestsException"
                | "RequestLimitExceeded"
                | "BandwidthLimitExceeded"
                | "LimitExceededException"
                | "RequestThrottled"
                | "SlowDown"
                | "EC2ThrottledException" => "throttling",
                _ => "other",
            }
        }
        // non-exhaustive future variants.
        _ => "other",
    }
}

const MD5_CHUNK_SIZE: usize = 1_000_000;

async fn compute_md5<T: AsyncRead + std::marker::Unpin>(mut read: T) -> io::Result<md5::Digest> {
    let mut checksum = md5::Context::new();
    let mut buf = vec![0; MD5_CHUNK_SIZE];
    loop {
        let read_len = read.read(&mut buf).await?;
        if read_len == 0 {
            return Ok(checksum.finalize());
        }
        (checksum, buf) = run_cpu_intensive(move || {
            checksum.consume(&buf[..read_len]);
            (checksum, buf)
        })
        .await
        .map_err(io::Error::other)?;
    }
}

struct MultipartUploadAbortGuard {
    s3_client: S3Client,
    bucket: String,
    key: String,
    upload_id: Option<String>,
    retry_params: RetryParams,
}

impl MultipartUploadAbortGuard {
    fn new(
        s3_client: S3Client,
        bucket: String,
        key: String,
        upload_id: String,
        retry_params: RetryParams,
    ) -> Self {
        Self {
            s3_client,
            bucket,
            key,
            upload_id: Some(upload_id),
            retry_params,
        }
    }

    fn disarm(&mut self) {
        self.upload_id = None;
    }
}

impl Drop for MultipartUploadAbortGuard {
    fn drop(&mut self) {
        let Some(upload_id) = self.upload_id.take() else {
            return;
        };
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            spawn_abort_multipart_upload(
                &handle,
                self.s3_client.clone(),
                self.bucket.clone(),
                self.key.clone(),
                upload_id,
                self.retry_params,
                Arc::clone(&ABORT_MULTIPART_SEMAPHORE),
                Arc::clone(&REQUEST_SEMAPHORE),
                ABORT_CLEANUP_TIMEOUT,
            );
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn spawn_abort_multipart_upload(
    handle: &tokio::runtime::Handle,
    s3_client: S3Client,
    bucket: String,
    key: String,
    upload_id: String,
    retry_params: RetryParams,
    abort_semaphore: Arc<Semaphore>,
    request_semaphore: Arc<Semaphore>,
    abort_timeout: Duration,
) -> tokio::task::JoinHandle<()> {
    handle.spawn(async move {
        let Ok(_abort_permit) = abort_semaphore.acquire().await else {
            return;
        };
        let Ok(_request_permit) = request_semaphore.acquire().await else {
            return;
        };
        let abort_retry_params = RetryParams {
            max_attempts: 2,
            ..retry_params
        };
        let abort_res = tokio::time::timeout(
            abort_timeout,
            abort_multipart_upload_request(
                &s3_client,
                &bucket,
                &key,
                &upload_id,
                &abort_retry_params,
            ),
        )
        .await;
        match abort_res {
            Ok(Ok(())) => {}
            Ok(Err(abort_error)) => {
                warn!(
                    key = %key,
                    error = ?abort_error,
                    "Failed to abort multipart upload on cancellation."
                );
            }
            Err(_elapsed) => {
                warn!(
                    key = %key,
                    "Timed out aborting multipart upload on cancellation."
                );
            }
        }
    })
}

async fn abort_multipart_upload_request(
    s3_client: &S3Client,
    bucket: &str,
    key: &str,
    upload_id: &str,
    retry_params: &RetryParams,
) -> StorageResult<()> {
    aws_retry(retry_params, || async {
        s3_client
            .abort_multipart_upload()
            .bucket(bucket.to_string())
            .key(key)
            .upload_id(upload_id)
            .send()
            .await
    })
    .await?;
    Ok(())
}

#[derive(Clone, Debug)]
struct MultipartUploadId(pub String);

#[derive(Clone, Debug)]
struct Part {
    pub part_number: usize,
    pub range: Range<u64>,
    /// Pre-computed MD5 of the part bytes; only populated when
    /// [`ChecksumAlgorithm::Md5`] is in use.
    pub md5: Option<md5::Digest>,
}

impl Part {
    fn len(&self) -> u64 {
        self.range.end - self.range.start
    }
}

impl S3CompatibleObjectStorage {
    fn key(&self, relative_path: &Path) -> String {
        // FIXME: This may not work on Windows.
        let prefix = self.prefix.to_string_lossy();
        let relative_path = relative_path.to_string_lossy();
        if prefix.is_empty() {
            relative_path.to_string()
        } else if relative_path.is_empty() {
            prefix.to_string()
        } else if prefix.ends_with('/') {
            format!("{prefix}{relative_path}")
        } else {
            format!("{prefix}/{relative_path}")
        }
    }

    fn relative_path(&self, key: &str) -> PathBuf {
        // FIXME: This may not work on Windows.
        let relative_key = strip_storage_prefix(key, &self.prefix)
            .expect("The prefix should have been prepended to the key before this method call.");
        PathBuf::from(relative_key)
    }

    async fn put_single_part_single_try<'a>(
        &'a self,
        bucket: &'a str,
        key: &'a str,
        payload: Box<dyn crate::PutPayload>,
        len: u64,
    ) -> Result<(), Retry<StorageError>> {
        // For MD5 uploads, compute Content-MD5 before streaming the body.
        // The AWS SDK no-ops ChecksumAlgorithm::Md5, so MD5 must be sent via
        // the legacy Content-MD5 header (same as the multipart path does per part).
        let content_md5: Option<String> = self
            .maybe_compute_part_md5(payload.as_ref(), 0..len)
            .await
            .map_err(|err| Retry::Permanent(StorageError::from(err)))?
            .map(|digest| BASE64_STANDARD.encode(digest.0));

        let body = payload
            .byte_stream()
            .await
            .map_err(|io_error| Retry::Permanent(StorageError::from(io_error)))?;

        crate::metrics::OBJECT_STORAGE_PUT_PARTS.inc();
        crate::metrics::OBJECT_STORAGE_UPLOAD_NUM_BYTES.inc_by(len);
        let _timer = HistogramTimer::new(&crate::metrics::OBJECT_STORAGE_PUT_OBJECT_DURATION);

        self.s3_client
            .put_object()
            .bucket(bucket)
            .key(key)
            .body(body)
            .content_length(len as i64)
            .set_checksum_algorithm(aws_checksum_algorithm(self.checksum_algorithm))
            .set_content_md5(content_md5)
            .send()
            .await
            .inspect_err(|error| {
                counter!(
                    parent: crate::metrics::OBJECT_STORAGE_PUT_ATTEMPT_ERRORS_TOTAL,
                    labels: [label_values!(ERROR_CLASS => classify_sdk_error(error))],
                )
                .inc();
            })
            .map_err(|sdk_error| {
                if sdk_error.is_retryable() {
                    Retry::Transient(StorageError::from(sdk_error))
                } else {
                    Retry::Permanent(StorageError::from(sdk_error))
                }
            })?;
        Ok(())
    }

    #[tracing::instrument(skip_all)]
    async fn put_single_part<'a>(
        &'a self,
        key: &'a str,
        payload: Box<dyn crate::PutPayload>,
        len: u64,
    ) -> StorageResult<()> {
        let bucket = &self.bucket;
        aws_retry(&self.retry_params, || async {
            self.put_single_part_single_try(bucket, key, payload.clone(), len)
                .await
        })
        .await
        .map_err(|error| error.into_inner())?;
        Ok(())
    }

    async fn create_multipart_upload(&self, key: &str) -> StorageResult<MultipartUploadId> {
        let upload_id = aws_retry(&self.retry_params, || async {
            self.s3_client
                .create_multipart_upload()
                .bucket(self.bucket.clone())
                .set_checksum_algorithm(aws_checksum_algorithm(self.checksum_algorithm))
                .key(key)
                .send()
                .await
        })
        .await?
        .upload_id
        .ok_or_else(|| {
            StorageErrorKind::Internal
                .with_error(anyhow!("the returned multipart upload id was null"))
        })?;
        Ok(MultipartUploadId(upload_id))
    }

    /// Returns the MD5 of the byte range when the configured strategy is
    /// [`ChecksumAlgorithm::Md5`], otherwise `None` (no I/O performed).
    async fn maybe_compute_part_md5(
        &self,
        payload: &dyn crate::PutPayload,
        range: Range<u64>,
    ) -> io::Result<Option<md5::Digest>> {
        if !self.checksum_algorithm.is_md5() {
            return Ok(None);
        }
        let read = payload.range_byte_stream(range).await?.into_async_read();
        Ok(Some(compute_md5(read).await?))
    }

    async fn create_multipart_requests(
        &self,
        payload: &dyn crate::PutPayload,
        len: u64,
        part_len: u64,
    ) -> io::Result<Vec<Part>> {
        assert!(len > 0);
        let multipart_ranges: Vec<Range<u64>> = chunk_range(0..len as usize, part_len as usize)
            .map(into_u64_range)
            .collect();
        let mut parts = Vec::with_capacity(multipart_ranges.len());
        for (multipart_id, multipart_range) in multipart_ranges.into_iter().enumerate() {
            parts.push(Part {
                part_number: multipart_id + 1, // parts are 1-indexed
                md5: self
                    .maybe_compute_part_md5(payload, multipart_range.clone())
                    .await?,
                range: multipart_range,
            });
        }
        Ok(parts)
    }

    fn build_delete_batch_requests<'a>(
        &self,
        delete_paths: &'a [&'a Path],
    ) -> anyhow::Result<Vec<(&'a [&'a Path], Delete)>> {
        #[cfg(test)]
        const MAX_NUM_KEYS: usize = 3;

        #[cfg(not(test))]
        const MAX_NUM_KEYS: usize = 1_000;

        let path_chunks = delete_paths.chunks(MAX_NUM_KEYS);
        let num_delete_requests = path_chunks.len();
        let mut delete_requests: Vec<(&[&Path], Delete)> = Vec::with_capacity(num_delete_requests);

        for path_chunk in path_chunks {
            let object_ids: Vec<ObjectIdentifier> = path_chunk
                .iter()
                .map(|path| {
                    let key = self.key(path);
                    ObjectIdentifierBuilder::default()
                        .key(key)
                        .build()
                        .context("failed to build object identifier")
                })
                .collect::<anyhow::Result<_>>()?;
            let delete = Delete::builder()
                .set_objects(Some(object_ids))
                .build()
                .context("failed to build delete request")?;
            delete_requests.push((path_chunk, delete));
        }
        Ok(delete_requests)
    }

    #[tracing::instrument(level = "debug", skip_all, fields(part_number = part.part_number, num_bytes=part.len()))]
    async fn upload_part<'a>(
        &'a self,
        upload_id: MultipartUploadId,
        key: &'a str,
        part: Part,
        payload: Box<dyn crate::PutPayload>,
    ) -> Result<CompletedPart, Retry<StorageError>> {
        let byte_stream = payload
            .range_byte_stream(part.range.clone())
            .await
            .map_err(StorageError::from)
            .map_err(Retry::Permanent)?;

        crate::metrics::OBJECT_STORAGE_PUT_PARTS.inc();
        crate::metrics::OBJECT_STORAGE_UPLOAD_NUM_BYTES.inc_by(part.len());
        let _timer = HistogramTimer::new(&crate::metrics::OBJECT_STORAGE_UPLOAD_PART_DURATION);

        let content_md5 = part.md5.map(|digest| BASE64_STANDARD.encode(digest.0));
        let upload_part_output = self
            .s3_client
            .upload_part()
            .bucket(self.bucket.clone())
            .set_checksum_algorithm(aws_checksum_algorithm(self.checksum_algorithm))
            // None if checksum isnt md5.
            .set_content_md5(content_md5)
            .key(key)
            .body(byte_stream)
            .content_length(part.len() as i64)
            .part_number(part.part_number as i32)
            .upload_id(upload_id.0)
            .send()
            .await
            .inspect_err(|error| {
                counter!(
                    parent: crate::metrics::OBJECT_STORAGE_PUT_ATTEMPT_ERRORS_TOTAL,
                    labels: [label_values!(ERROR_CLASS => classify_sdk_error(error))],
                )
                .inc();
            })
            .map_err(|s3_err| {
                if s3_err.is_retryable() {
                    Retry::Transient(StorageError::from(s3_err))
                } else {
                    Retry::Permanent(StorageError::from(s3_err))
                }
            })?;

        // Only one checksum field is populated by the SDK, matching the algorithm we
        // advertised on the upload; the rest stay `None`.
        let completed_part = CompletedPart::builder()
            .set_e_tag(upload_part_output.e_tag)
            .set_checksum_crc32_c(upload_part_output.checksum_crc32_c)
            .set_checksum_md5(upload_part_output.checksum_md5)
            .part_number(part.part_number as i32)
            .build();
        Ok(completed_part)
    }

    async fn put_multipart<'a>(
        &'a self,
        key: &'a str,
        payload: Box<dyn crate::PutPayload>,
        part_len: u64,
        total_len: u64,
    ) -> StorageResult<()> {
        let upload_id = self.create_multipart_upload(key).await?;
        let mut abort_guard = MultipartUploadAbortGuard::new(
            self.s3_client.clone(),
            self.bucket.clone(),
            key.to_string(),
            upload_id.0.clone(),
            self.retry_params,
        );
        let parts = self
            .create_multipart_requests(payload.as_ref(), total_len, part_len)
            .await?;
        let max_concurrent_upload = self.multipart_policy.max_concurrent_uploads();
        let completed_parts_res: StorageResult<Vec<CompletedPart>> =
            stream::iter(parts.into_iter().map(|part| {
                let payload = payload.clone();
                let upload_id = upload_id.clone();
                aws_retry(&self.retry_params, move || {
                    self.upload_part(upload_id.clone(), key, part.clone(), payload.clone())
                })
            }))
            .buffered(max_concurrent_upload)
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .map(|res| res.map_err(|e| e.into_inner()))
            .collect();
        match completed_parts_res {
            Ok(completed_parts) => {
                let complete_res = self
                    .complete_multipart_upload(key, completed_parts, &upload_id.0)
                    .await;
                if complete_res.is_ok() {
                    abort_guard.disarm();
                } else {
                    let abort_res = self.abort_multipart_upload(key, &upload_id.0).await;
                    abort_guard.disarm();
                    if let Err(abort_error) = abort_res {
                        warn!(
                            key = %key,
                            error = ?abort_error,
                            "Failed to abort multipart upload."
                        );
                    }
                }
                complete_res
            }
            Err(upload_error) => {
                let abort_multipart_upload_res: StorageResult<()> =
                    self.abort_multipart_upload(key, &upload_id.0).await;
                abort_guard.disarm();
                if let Err(abort_error) = abort_multipart_upload_res {
                    warn!(
                        key = %key,
                        error = ?abort_error,
                        "Failed to abort multipart upload."
                    );
                }
                Err(upload_error)
            }
        }
    }

    async fn complete_multipart_upload(
        &self,
        key: &str,
        completed_parts: Vec<CompletedPart>,
        upload_id: &str,
    ) -> StorageResult<()> {
        let completed_upload = CompletedMultipartUpload::builder()
            .set_parts(Some(completed_parts))
            .build();
        aws_retry(&self.retry_params, || async {
            self.s3_client
                .complete_multipart_upload()
                .bucket(self.bucket.clone())
                .key(key)
                .multipart_upload(completed_upload.clone())
                .upload_id(upload_id)
                .send()
                .await
        })
        .await?;
        Ok(())
    }

    async fn abort_multipart_upload(&self, key: &str, upload_id: &str) -> StorageResult<()> {
        abort_multipart_upload_request(
            &self.s3_client,
            &self.bucket,
            key,
            upload_id,
            &self.retry_params,
        )
        .await
    }

    #[allow(clippy::result_large_err)] // AWS SDK error type
    async fn get_object(
        &self,
        path: &Path,
        range_opt: Option<Range<usize>>,
    ) -> Result<GetObjectOutput, SdkError<GetObjectError>> {
        let key = self.key(path);
        let range_str = range_opt.map(|range| format!("bytes={}-{}", range.start, range.end - 1));

        crate::metrics::OBJECT_STORAGE_GET_TOTAL.inc();
        let _timer = HistogramTimer::new(&crate::metrics::OBJECT_STORAGE_GET_OBJECT_DURATION);

        self.s3_client
            .get_object()
            .bucket(self.bucket.clone())
            .key(key)
            .set_range(range_str)
            .send()
            .await
            // Count failed attempts per attempt (this method is re-invoked by `aws_retry` on each
            // retry), labeled by error class so rate limiting (class="throttled") can be measured
            // independently of other transient failures.
            .inspect_err(|error| {
                counter!(
                    parent: crate::metrics::OBJECT_STORAGE_GET_ATTEMPT_ERRORS_TOTAL,
                    labels: [label_values!(ERROR_CLASS => classify_sdk_error(error))],
                )
                .inc();
            })
    }

    async fn get_to_bytes(
        &self,
        path: &Path,
        range_opt: Option<Range<usize>>,
    ) -> StorageResult<Bytes> {
        let get_object_output = aws_retry(&self.retry_params, || {
            self.get_object(path, range_opt.clone())
        })
        .await?;
        // only record ranged get request as being in flight
        let _in_flight_guards =
            range_opt.map(|range| object_storage_get_slice_in_flight_guards(range.len()));
        download_all(get_object_output.body).await
    }

    /// Bulk delete implementation based on the DeleteObject API:
    /// <https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObject.html>
    async fn bulk_delete_single(&self, paths: &[&Path]) -> Result<(), BulkDeleteError> {
        let mut successes = Vec::with_capacity(paths.len());
        let mut failures = BTreeMap::new();

        let futures = paths
            .iter()
            .map(|path| async move {
                let delete_res = self.delete(path).await;
                (path, delete_res)
            })
            .collect::<Vec<_>>();
        let mut stream = futures::stream::iter(futures).buffer_unordered(100);

        while let Some((path, delete_res)) = stream.next().await {
            match delete_res {
                Ok(_) => successes.push(path.to_path_buf()),
                Err(error) => {
                    let failure = DeleteFailure {
                        error: Some(error),
                        ..Default::default()
                    };
                    failures.insert(path.to_path_buf(), failure);
                }
            };
        }
        if failures.is_empty() {
            Ok(())
        } else {
            Err(BulkDeleteError {
                successes,
                failures,
                ..Default::default()
            })
        }
    }

    /// Bulk delete implementation based on the DeleteObjects API, also called Multi-Object Delete
    /// API: <https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObjects.html>
    async fn bulk_delete_multi(&self, paths: &[&Path]) -> Result<(), BulkDeleteError> {
        let _permit = REQUEST_SEMAPHORE.acquire().await;

        let delete_requests: Vec<(&[&Path], Delete)> = self
            .build_delete_batch_requests(paths)
            .map_err(|error: anyhow::Error| {
                let unattempted = paths.iter().copied().map(Path::to_path_buf).collect();
                BulkDeleteError {
                    error: Some(StorageErrorKind::Internal.with_error(error)),
                    successes: Default::default(),
                    failures: Default::default(),
                    unattempted,
                }
            })?;

        let mut error = None;
        let mut successes = Vec::with_capacity(paths.len());
        let mut failures = BTreeMap::new();
        let mut unattempted = Vec::new();

        let mut delete_requests_it = delete_requests.iter();

        for (path_chunk, delete) in &mut delete_requests_it {
            let delete_objects_res: StorageResult<DeleteObjectsOutput> =
                aws_retry(&self.retry_params, || async {
                    crate::metrics::OBJECT_STORAGE_BULK_DELETE_REQUESTS_TOTAL.inc();
                    let _timer = HistogramTimer::new(
                        &crate::metrics::OBJECT_STORAGE_BULK_DELETE_REQUEST_DURATION,
                    );
                    self.s3_client
                        .delete_objects()
                        .bucket(self.bucket.clone())
                        .delete(delete.clone())
                        .send()
                        .await
                })
                .await
                .map_err(Into::into);

            match delete_objects_res {
                Ok(delete_objects_output) => {
                    if let Some(deleted_objects) = delete_objects_output.deleted {
                        for deleted_object in deleted_objects {
                            if let Some(key) = deleted_object.key {
                                let path = self.relative_path(&key);
                                successes.push(path);
                            }
                        }
                    }
                    if let Some(s3_errors) = delete_objects_output.errors {
                        for s3_error in s3_errors {
                            if let Some(key) = s3_error.key {
                                let path = self.relative_path(&key);
                                match s3_error.code {
                                    Some(code) if code == "NoSuchKey" => {
                                        successes.push(path);
                                    }
                                    _ => {
                                        let failure = DeleteFailure {
                                            code: s3_error.code,
                                            message: s3_error.message,
                                            ..Default::default()
                                        };
                                        failures.insert(path, failure);
                                    }
                                }
                            }
                        }
                    }
                }
                Err(delete_objects_error) => {
                    error = Some(delete_objects_error);
                    unattempted.extend(path_chunk.iter().copied().map(PathBuf::from));
                    break;
                }
            }
        }

        if error.is_none() && failures.is_empty() {
            return Ok(());
        }

        // Do we have remaining requests?
        for (path_chunk, _) in delete_requests_it {
            unattempted.extend(path_chunk.iter().copied().map(PathBuf::from));
        }

        Err(BulkDeleteError {
            error,
            successes,
            failures,
            unattempted,
        })
    }
}

async fn download_all(byte_stream: ByteStream) -> StorageResult<Bytes> {
    let aggregated: AggregatedBytes = byte_stream
        .collect()
        .await
        .map_err(byte_stream_to_storage_error)?;
    // `AggregatedBytes::into_bytes` returns the underlying `Bytes` without copying when the body
    // was received as a single segment, and concatenates into a fresh `Bytes` otherwise.
    let bytes = aggregated.into_bytes();
    crate::metrics::OBJECT_STORAGE_DOWNLOAD_NUM_BYTES.inc_by(bytes.len() as u64);
    Ok(bytes)
}

/// Classifies a `ByteStream::collect` failure. The response headers were already received
/// successfully at this point; what fails here is draining the body. The underlying cause can be a
/// local `io::Error` (which we classify as `Io`) or a transport-level streaming failure — stalled
/// stream, malformed body, checksum mismatch — which we classify as `Internal` and report with the
/// original error preserved as source.
fn byte_stream_to_storage_error(error: aws_sdk_s3::primitives::ByteStreamError) -> StorageError {
    let is_io_error = std::error::Error::source(&error)
        .and_then(|source| source.downcast_ref::<io::Error>())
        .is_some();
    let kind = if is_io_error {
        StorageErrorKind::Io
    } else {
        StorageErrorKind::Internal
    };
    kind.with_error(error)
}

#[async_trait]
impl Storage for S3CompatibleObjectStorage {
    async fn check_connectivity(&self) -> anyhow::Result<()> {
        // we ignore error as we never close the semaphore
        let _permit = REQUEST_SEMAPHORE.acquire().await;
        self.s3_client
            .list_objects_v2()
            .bucket(self.bucket.clone())
            .max_keys(1)
            .send()
            .await?;
        Ok(())
    }

    #[instrument(name = "storage.s3.put", level = "debug", skip(self, payload), fields(payload_len = payload.len()))]
    async fn put(
        &self,
        path: &Path,
        payload: Box<dyn crate::PutPayload>,
    ) -> crate::StorageResult<()> {
        crate::metrics::OBJECT_STORAGE_PUT_TOTAL.inc();
        let _permit = REQUEST_SEMAPHORE.acquire().await;
        let key = self.key(path);
        let total_len = payload.len();
        let part_num_bytes = self.multipart_policy.part_num_bytes(total_len);
        let put_result = if self.disable_multipart_upload || part_num_bytes >= total_len {
            self.put_single_part(&key, payload, total_len).await
        } else {
            self.put_multipart(&key, payload, part_num_bytes, total_len)
                .await
        };
        if put_result.is_err() {
            crate::metrics::OBJECT_STORAGE_PUT_ERRORS_TOTAL.inc();
        }
        put_result
    }

    #[instrument(name = "storage.s3.copy_to", level = "debug", skip(self, output))]
    async fn copy_to(&self, path: &Path, output: &mut dyn SendableAsync) -> StorageResult<()> {
        let _permit = REQUEST_SEMAPHORE.acquire().await;
        let get_object_output =
            aws_retry(&self.retry_params, || self.get_object(path, None)).await?;
        let mut body_read = BufReader::new(get_object_output.body.into_async_read());
        let num_bytes_copied = tokio::io::copy_buf(&mut body_read, output).await?;
        crate::metrics::OBJECT_STORAGE_DOWNLOAD_NUM_BYTES.inc_by(num_bytes_copied);
        output.flush().await?;
        Ok(())
    }

    #[instrument(name = "storage.s3.delete", level = "debug", skip(self))]
    async fn delete(&self, path: &Path) -> StorageResult<()> {
        let _permit = REQUEST_SEMAPHORE.acquire().await;
        let bucket = self.bucket.clone();
        let key = self.key(path);
        let delete_res = aws_retry(&self.retry_params, || async {
            crate::metrics::OBJECT_STORAGE_DELETE_REQUESTS_TOTAL.inc();
            let _timer =
                HistogramTimer::new(&crate::metrics::OBJECT_STORAGE_DELETE_REQUEST_DURATION);
            self.s3_client
                .delete_object()
                .bucket(&bucket)
                .key(&key)
                .send()
                .await
        })
        .await;

        match delete_res {
            Ok(_) => Ok(()),
            Err(error) if error.code() == Some("NoSuchKey") => Ok(()),
            Err(error) => Err(error.into()),
        }
    }

    #[instrument(name = "storage.s3.bulk_delete", level = "debug", skip(self, paths), fields(num_paths = paths.len()))]
    async fn bulk_delete<'a>(&self, paths: &[&'a Path]) -> Result<(), BulkDeleteError> {
        if self.disable_multi_object_delete {
            self.bulk_delete_single(paths).await
        } else {
            self.bulk_delete_multi(paths).await
        }
    }

    #[instrument(name = "storage.s3.list", level = "debug", skip(self), fields(prefix = %prefix.display()))]
    fn list(&self, prefix: &Path) -> ListObjectsStream {
        let s3_client = self.s3_client.clone();
        let bucket = self.bucket.clone();
        let key_prefix = self.key(prefix);
        let storage_prefix = self.prefix.clone();
        let retry_params = self.retry_params;
        let list_span = tracing::Span::current();

        enum ListPosition {
            First,
            Middle(String),
            Last,
        }
        type ListState = (
            S3Client,
            String,
            String,
            PathBuf,
            RetryParams,
            ListPosition,
            tracing::Span,
        );
        let initial_state: ListState = (
            s3_client,
            bucket,
            key_prefix,
            storage_prefix,
            retry_params,
            ListPosition::First,
            list_span,
        );
        stream::try_unfold(
            initial_state,
            |(
                s3_client,
                bucket,
                key_prefix,
                storage_prefix,
                retry_params,
                list_position,
                list_span,
            ): ListState| async move {
                let mut list_position = list_position;
                loop {
                    let continuation_token_opt = match list_position {
                        ListPosition::First => None,
                        ListPosition::Middle(token) => Some(token),
                        ListPosition::Last => return Ok(None),
                    };

                    let _permit = REQUEST_SEMAPHORE.acquire().await;
                    let list_objects_span =
                        tracing::debug_span!(parent: &list_span, "storage.s3.list_objects_v2");
                    let response = aws_retry(&retry_params, || {
                        let mut list_request = s3_client
                            .list_objects_v2()
                            .bucket(&bucket)
                            .encoding_type(EncodingType::Url)
                            .prefix(&key_prefix);
                        if let Some(continuation_token) = &continuation_token_opt {
                            list_request = list_request.continuation_token(continuation_token);
                        }
                        list_request.send()
                    })
                    .instrument(list_objects_span)
                    .await
                    .map_err(|error| {
                        StorageError::from(error).add_context("failed to list objects")
                    })?;

                    let objects = convert_list_objects(response.contents(), &storage_prefix)?;
                    let next_list_position = response
                        .next_continuation_token
                        .map(ListPosition::Middle)
                        .unwrap_or(ListPosition::Last);
                    if objects.is_empty() {
                        list_position = next_list_position;
                        continue;
                    }

                    let state = (
                        s3_client,
                        bucket,
                        key_prefix,
                        storage_prefix,
                        retry_params,
                        next_list_position,
                        list_span,
                    );
                    return Ok(Some((objects, state)));
                }
            },
        )
        .boxed()
    }

    #[instrument(name = "storage.s3.get_slice", level = "debug", skip(self, range), fields(range.start = range.start, range.end = range.end))]
    async fn get_slice(&self, path: &Path, range: Range<usize>) -> StorageResult<OwnedBytes> {
        let _permit = REQUEST_SEMAPHORE.acquire().await;
        self.get_to_bytes(path, Some(range.clone()))
            .await
            .map(into_owned_bytes)
            .map_err(|err| {
                err.add_context(format!(
                    "failed to fetch slice {:?} for object: {}/{}",
                    range,
                    self.uri,
                    path.display(),
                ))
            })
    }

    #[instrument(name = "storage.s3.get_slice_into", level = "debug", skip(self, range, buffer), fields(range.start = range.start, range.end = range.end))]
    async fn get_slice_into(
        &self,
        path: &Path,
        range: Range<usize>,
        buffer: &mut [u8],
    ) -> StorageResult<()> {
        if buffer.is_empty() {
            return Ok(());
        }
        let _in_flight_guards = object_storage_get_slice_in_flight_guards(buffer.len());
        default_get_slice_into(self, path, range, buffer).await
    }

    #[instrument(name = "storage.s3.get_slice_stream", level = "debug", skip(self, range), fields(range.start = range.start, range.end = range.end))]
    async fn get_slice_stream(
        &self,
        path: &Path,
        range: Range<usize>,
    ) -> crate::StorageResult<Box<dyn AsyncRead + Send + Unpin>> {
        let permit = REQUEST_SEMAPHORE.acquire().await;
        let get_object_output = aws_retry(&self.retry_params, || {
            self.get_object(path, Some(range.clone()))
        })
        .await?;
        Ok(Box::new(S3AsyncRead {
            read: get_object_output.body.into_async_read(),
            _permit: permit,
        }))
    }

    #[instrument(
        name = "storage.s3.get_all",
        level = "debug",
        skip(self),
        fields(num_bytes_fetched)
    )]
    async fn get_all(&self, path: &Path) -> StorageResult<OwnedBytes> {
        let _permit = REQUEST_SEMAPHORE.acquire().await;
        let bytes = self
            .get_to_bytes(path, None)
            .await
            .map(into_owned_bytes)
            .map_err(|err| {
                err.add_context(format!(
                    "failed to fetch object: {}/{}",
                    self.uri,
                    path.display()
                ))
            })?;
        tracing::Span::current().record("num_bytes_fetched", bytes.len());
        Ok(bytes)
    }

    #[instrument(name = "storage.s3.file_num_bytes", level = "debug", skip(self))]
    async fn file_num_bytes(&self, path: &Path) -> StorageResult<u64> {
        let _permit = REQUEST_SEMAPHORE.acquire().await;
        let bucket = self.bucket.clone();
        let key = self.key(path);
        let head_object_output = aws_retry(&self.retry_params, || async {
            self.s3_client
                .head_object()
                .bucket(&bucket)
                .key(&key)
                .send()
                .await
        })
        .await?;

        Ok(head_object_output.content_length().unwrap_or(0) as u64)
    }

    fn uri(&self) -> &Uri {
        &self.uri
    }
}

/// Converts S3 object metadata to paths relative to the configured storage root.
fn convert_list_objects(
    objects: &[aws_sdk_s3::types::Object],
    storage_prefix: &Path,
) -> StorageResult<Vec<ObjectMetadata>> {
    let mut object_metadata = Vec::with_capacity(objects.len());
    for object in objects {
        let Some(encoded_key) = object.key() else {
            warn!("listed object has no key, skipping");
            continue;
        };
        let key = decode_list_object_key(encoded_key)?;
        let Some(relative_key) = strip_storage_prefix(&key, storage_prefix) else {
            continue;
        };
        if relative_key.is_empty() && key != storage_prefix.to_string_lossy() {
            // The key `<storage-prefix>/` collides with `<storage-prefix>` after relativization.
            continue;
        }
        let relative_path = PathBuf::from(relative_key);
        let size_bytes = match object.size() {
            Some(size) => match u64::try_from(size) {
                Ok(size) => size,
                Err(error) => {
                    warn!("listed object size conversion failed, skipping: {error}");
                    continue;
                }
            },
            None => {
                warn!("listed object has no size, skipping");
                continue;
            }
        };
        let last_modified = match object.last_modified() {
            Some(modified) => match SystemTime::try_from(*modified) {
                Ok(last_modified) => last_modified,
                Err(error) => {
                    warn!("listed object last modified time conversion failed, skipping: {error}");
                    continue;
                }
            },
            None => {
                warn!("listed object has no last modified time, skipping");
                continue;
            }
        };
        object_metadata.push(ObjectMetadata {
            path: relative_path,
            size: ByteSize(size_bytes),
            last_modified,
        });
    }
    Ok(object_metadata)
}

fn decode_list_object_key(encoded_key: &str) -> StorageResult<Cow<'_, str>> {
    percent_decode_str(encoded_key)
        .decode_utf8()
        .map_err(|error| {
            StorageErrorKind::Internal.with_error(anyhow::anyhow!(
                "failed to URL-decode listed object key `{encoded_key}`: {error}"
            ))
        })
}

/// Strips a storage prefix from an S3 key without interpreting it as a filesystem path.
fn strip_storage_prefix<'a>(key: &'a str, storage_prefix: &Path) -> Option<&'a str> {
    let prefix = storage_prefix.to_string_lossy();
    if prefix.is_empty() {
        return Some(key);
    }
    if key == prefix {
        return Some("");
    }
    if prefix.ends_with('/') {
        key.strip_prefix(prefix.as_ref())
    } else {
        let prefix_with_separator = format!("{prefix}/");
        key.strip_prefix(&prefix_with_separator)
    }
}

#[cfg(test)]
mod tests {

    use std::path::PathBuf;

    use aws_sdk_s3::config::{Credentials, Region};
    use aws_sdk_s3::primitives::SdkBody;
    use aws_smithy_runtime::client::http::test_util::{ReplayEvent, StaticReplayClient};
    use futures::TryStreamExt;
    use hyper::http;
    use quickwit_aws::aws_behavior_version;
    use quickwit_common::chunk_range;
    use quickwit_common::uri::Uri;

    use super::*;
    use crate::{DebouncedStorage, MultiPartPolicy, S3CompatibleObjectStorage};

    #[tokio::test]
    async fn test_md5_calc() -> std::io::Result<()> {
        let data = (0..1_500_000).map(|el| el as u8).collect::<Vec<_>>();
        let md5 = compute_md5(data.as_slice()).await?;
        assert_eq!(md5, md5::compute(data));
        Ok(())
    }

    #[test]
    fn test_split_range_into_chunks_inexact() {
        assert_eq!(
            chunk_range(0..11, 3).collect::<Vec<_>>(),
            vec![0..3, 3..6, 6..9, 9..11]
        );
    }
    #[test]
    fn test_split_range_into_chunks_exact() {
        assert_eq!(
            chunk_range(0..9, 3).collect::<Vec<_>>(),
            vec![0..3, 3..6, 6..9]
        );
    }

    #[test]
    fn test_split_range_empty() {
        assert!(chunk_range(0..0, 1).collect::<Vec<_>>().is_empty());
    }

    #[test]
    fn test_parse_uri() {
        assert_eq!(
            parse_s3_uri(&Uri::for_test("s3://bucket/path/to/object")),
            Some(("bucket".to_string(), PathBuf::from("path/to/object")))
        );
        assert_eq!(
            parse_s3_uri(&Uri::for_test("s3://bucket/path")),
            Some(("bucket".to_string(), PathBuf::from("path")))
        );
        assert_eq!(
            parse_s3_uri(&Uri::for_test("s3://bucket/path/to/object")),
            Some(("bucket".to_string(), PathBuf::from("path/to/object")))
        );
        assert_eq!(
            parse_s3_uri(&Uri::for_test("s3://bucket/")),
            Some(("bucket".to_string(), PathBuf::from("")))
        );
        assert_eq!(
            parse_s3_uri(&Uri::for_test("s3://bucket")),
            Some(("bucket".to_string(), PathBuf::from("")))
        );
        assert_eq!(parse_s3_uri(&Uri::for_test("ram://path/to/file")), None);
    }

    #[tokio::test]
    async fn test_s3_compatible_storage_relative_path() {
        let sdk_config = aws_config::defaults(aws_behavior_version()).load().await;
        let s3_client = S3Client::new(&sdk_config);
        let uri = Uri::for_test("s3://bucket/indexes");
        let bucket = "bucket".to_string();
        let prefix = PathBuf::new();

        let mut s3_storage = S3CompatibleObjectStorage {
            s3_client,
            uri,
            bucket,
            prefix,
            multipart_policy: MultiPartPolicy::default(),
            retry_params: RetryParams::for_test(),
            disable_multi_object_delete: false,
            disable_multipart_upload: false,
            checksum_algorithm: quickwit_config::ChecksumAlgorithm::Crc32c,
        };
        assert_eq!(
            s3_storage.relative_path("indexes/foo"),
            PathBuf::from("indexes/foo")
        );

        s3_storage.prefix = PathBuf::from("indexes");

        assert_eq!(
            s3_storage.relative_path("indexes/foo"),
            PathBuf::from("foo")
        );
        let relative_path = s3_storage.relative_path("indexes/./foo");
        assert_eq!(relative_path.to_string_lossy(), "./foo");
        assert_eq!(s3_storage.key(&relative_path), "indexes/./foo");

        let relative_path = s3_storage.relative_path("indexes//foo");
        assert_eq!(relative_path.to_string_lossy(), "/foo");
        assert_eq!(s3_storage.key(&relative_path), "indexes//foo");

        s3_storage.prefix = PathBuf::from("indexes/");
        assert_eq!(s3_storage.key(Path::new("foo")), "indexes/foo");
        assert_eq!(
            s3_storage.relative_path("indexes/foo"),
            PathBuf::from("foo")
        );
    }

    #[tokio::test]
    async fn test_s3_compatible_storage_list_streams_all_pages() {
        let first_page = r#"<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Name>bucket</Name>
  <Prefix>indexes</Prefix>
  <KeyCount>4</KeyCount>
  <MaxKeys>1000</MaxKeys>
  <EncodingType>url</EncodingType>
  <IsTruncated>true</IsTruncated>
  <Contents>
    <Key>indexes</Key>
    <LastModified>2026-08-14T09:58:00.000Z</LastModified>
    <ETag>&quot;etag-root&quot;</ETag>
    <Size>3</Size>
    <StorageClass>STANDARD</StorageClass>
  </Contents>
  <Contents>
    <Key>indexes%2F</Key>
    <LastModified>2026-08-14T09:59:00.000Z</LastModified>
    <ETag>&quot;etag-trailing-slash-root&quot;</ETag>
    <Size>4</Size>
    <StorageClass>STANDARD</StorageClass>
  </Contents>
  <Contents>
    <Key>indexes-old%2Fobject</Key>
    <LastModified>2026-08-14T09:59:00.000Z</LastModified>
    <ETag>&quot;etag-sibling&quot;</ETag>
    <Size>4</Size>
    <StorageClass>STANDARD</StorageClass>
  </Contents>
  <Contents>
    <Key>indexes%2Fsplits%2F.%2Fa%25.split</Key>
    <LastModified>2026-08-14T10:00:00.000Z</LastModified>
    <ETag>&quot;etag-a&quot;</ETag>
    <Size>5</Size>
    <StorageClass>STANDARD</StorageClass>
  </Contents>
  <NextContinuationToken>next-token</NextContinuationToken>
</ListBucketResult>"#;
        let second_page = r#"<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Name>bucket</Name>
  <Prefix>indexes</Prefix>
  <KeyCount>1</KeyCount>
  <MaxKeys>1000</MaxKeys>
  <EncodingType>url</EncodingType>
  <IsTruncated>false</IsTruncated>
  <Contents>
    <Key>indexes%2Fsplits%2F%2Fb.split</Key>
    <LastModified>2026-08-14T10:01:00.000Z</LastModified>
    <ETag>&quot;etag-b&quot;</ETag>
    <Size>7</Size>
    <StorageClass>STANDARD</StorageClass>
  </Contents>
</ListBucketResult>"#;
        let client = StaticReplayClient::new(vec![
            ReplayEvent::new(
                http::Request::builder().body(SdkBody::empty()).unwrap(),
                http::Response::builder()
                    .status(200)
                    .body(SdkBody::from(first_page))
                    .unwrap(),
            ),
            ReplayEvent::new(
                http::Request::builder().body(SdkBody::empty()).unwrap(),
                http::Response::builder()
                    .status(200)
                    .body(SdkBody::from(second_page))
                    .unwrap(),
            ),
        ]);
        let credentials = Credentials::new("mock_key", "mock_secret", None, None, "mock_provider");
        let config = aws_sdk_s3::Config::builder()
            .behavior_version(aws_behavior_version())
            .region(Some(Region::new("Foo")))
            .http_client(client.clone())
            .credentials_provider(credentials)
            .build();
        let storage = DebouncedStorage::new(S3CompatibleObjectStorage {
            s3_client: S3Client::from_conf(config),
            uri: Uri::for_test("s3://bucket/indexes"),
            bucket: "bucket".to_string(),
            prefix: PathBuf::from("indexes"),
            multipart_policy: MultiPartPolicy::default(),
            retry_params: RetryParams::for_test(),
            disable_multi_object_delete: false,
            disable_multipart_upload: false,
            checksum_algorithm: quickwit_config::ChecksumAlgorithm::Crc32c,
        });

        let pages: Vec<Vec<ObjectMetadata>> =
            storage.list(Path::new("")).try_collect().await.unwrap();

        let num_objects: usize = pages.iter().map(Vec::len).sum();
        assert_eq!(num_objects, 3);
        assert_eq!(pages.len(), 2);
        assert_eq!(pages[0].len(), 2);
        assert_eq!(pages[0][0].path, Path::new(""));
        assert_eq!(pages[0][0].size, ByteSize(3));
        assert_eq!(pages[0][1].path.to_string_lossy(), "splits/./a%.split");
        assert_eq!(pages[0][1].size, ByteSize(5));
        assert_eq!(pages[1].len(), 1);
        assert_eq!(pages[1][0].path.to_string_lossy(), "splits//b.split");
        assert_eq!(pages[1][0].size, ByteSize(7));
        let requests: Vec<_> = client.actual_requests().collect();
        assert_eq!(requests.len(), 2);
        assert!(requests[0].uri().contains("encoding-type=url"));
        assert!(requests[0].uri().contains("prefix=indexes"));
        assert!(requests[1].uri().contains("continuation-token=next-token"));
    }

    #[tokio::test]
    async fn test_s3_compatible_storage_bulk_delete_single() {
        let client = StaticReplayClient::new(vec![
            ReplayEvent::new(
                http::Request::builder().body(SdkBody::empty()).unwrap(),
                http::Response::builder().body(SdkBody::empty()).unwrap(),
            ),
            ReplayEvent::new(
                http::Request::builder().body(SdkBody::empty()).unwrap(),
                http::Response::builder().body(SdkBody::empty()).unwrap(),
            ),
        ]);
        let credentials = Credentials::new("mock_key", "mock_secret", None, None, "mock_provider");
        let config = aws_sdk_s3::Config::builder()
            .behavior_version(aws_behavior_version())
            .region(Some(Region::new("Foo")))
            .http_client(client.clone())
            .credentials_provider(credentials)
            .build();
        let s3_client = S3Client::from_conf(config);
        let uri = Uri::for_test("s3://bucket/indexes");
        let bucket = "bucket".to_string();
        let prefix = PathBuf::new();

        let s3_storage = S3CompatibleObjectStorage {
            s3_client,
            uri,
            bucket,
            prefix,
            multipart_policy: MultiPartPolicy::default(),
            retry_params: RetryParams::for_test(),
            disable_multi_object_delete: true,
            disable_multipart_upload: false,
            checksum_algorithm: quickwit_config::ChecksumAlgorithm::Crc32c,
        };
        let _ = s3_storage
            .bulk_delete(&[Path::new("foo"), Path::new("bar")])
            .await;

        let requests = client.actual_requests().collect::<Vec<_>>();
        assert_eq!(requests.len(), 2);
        assert!(requests[0].uri().to_string().ends_with("DeleteObject"));
    }

    #[tokio::test]
    async fn test_s3_compatible_storage_bulk_delete_multi() {
        let client = StaticReplayClient::new(vec![ReplayEvent::new(
            http::Request::builder().body(SdkBody::empty()).unwrap(),
            http::Response::builder().body(SdkBody::empty()).unwrap(),
        )]);
        let credentials = Credentials::new("mock_key", "mock_secret", None, None, "mock_provider");
        let config = aws_sdk_s3::Config::builder()
            .behavior_version(aws_behavior_version())
            .region(Some(Region::new("Foo")))
            .http_client(client.clone())
            .credentials_provider(credentials)
            .build();
        let s3_client = S3Client::from_conf(config);
        let uri = Uri::for_test("s3://bucket/indexes");
        let bucket = "bucket".to_string();
        let prefix = PathBuf::new();

        let s3_storage = S3CompatibleObjectStorage {
            s3_client,
            uri,
            bucket,
            prefix,
            multipart_policy: MultiPartPolicy::default(),
            retry_params: RetryParams::for_test(),
            disable_multi_object_delete: false,
            disable_multipart_upload: false,
            checksum_algorithm: quickwit_config::ChecksumAlgorithm::Crc32c,
        };
        let _ = s3_storage
            .bulk_delete(&[Path::new("foo"), Path::new("bar")])
            .await;

        let requests = client.actual_requests().collect::<Vec<_>>();
        assert_eq!(requests.len(), 1);
        assert!(requests[0].uri().to_string().ends_with("delete"));
    }

    #[tokio::test]
    async fn test_s3_compatible_storage_bulk_delete_multi_errors() {
        let client = StaticReplayClient::new(vec![
            ReplayEvent::new(
                // This is quite fragile, currently this is *not* validated by the SDK
                // but may in future, that being said, there is no way to know what the
                // request should look like until it raises an error in reality as this
                // is up to how the validation is implemented.
                http::Request::builder().body(SdkBody::empty()).unwrap(),
                http::Response::builder()
                    .status(200)
                    .body(SdkBody::from(
                        r#"<?xml version="1.0" encoding="UTF-8"?>
                        <DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
                            <Deleted>
                                <Key>foo</Key>
                            </Deleted>
                            <Error>
                                <Key>bar</Key>
                                <Code>NoSuchKey</Code>
                                <Message>The specified key does not exist</Message>
                            </Error>
                            <Error>
                                <Key>baz</Key>
                                <Code>AccessDenied</Code>
                                <Message>Access Denied</Message>
                            </Error>
                        </DeleteResult>"#
                    ))
                    .unwrap()
            ),
            ReplayEvent::new(
                // This is quite fragile, currently this is *not* validated by the SDK
                // but may in future, that being said, there is no way to know what the
                // request should look like until it raises an error in reality as this
                // is up to how the validation is implemented.
                http::Request::builder().body(SdkBody::empty()).unwrap(),
                http::Response::builder()
                    .status(400)
                    .body(SdkBody::from(
                        r#"<?xml version="1.0" encoding="UTF-8"?>
                        <Error>
                            <Code>MalformedXML</Code>
                            <Message>The XML you provided was not well-formed or did not validate against our published schema.</Message>
                            <RequestId>264A17BF16E9E80A</RequestId>
                            <HostId>P3xqrhuhYxlrefdw3rEzmJh8z5KDtGzb+/FB7oiQaScI9Yaxd8olYXc7d1111ab+</HostId>
                        </Error>"#
                    ))
                    .unwrap()
            ),
        ]);
        let credentials = Credentials::new("mock_key", "mock_secret", None, None, "mock_provider");
        let config = aws_sdk_s3::Config::builder()
            .behavior_version(aws_behavior_version())
            .region(Some(Region::new("Foo")))
            .http_client(client)
            .credentials_provider(credentials)
            .build();
        let s3_client = S3Client::from_conf(config);
        let uri = Uri::for_test("s3://bucket/indexes");
        let bucket = "bucket".to_string();
        let prefix = PathBuf::new();

        let s3_storage = S3CompatibleObjectStorage {
            s3_client,
            uri,
            bucket,
            prefix,
            multipart_policy: MultiPartPolicy::default(),
            retry_params: RetryParams::for_test(),
            disable_multi_object_delete: false,
            disable_multipart_upload: false,
            checksum_algorithm: quickwit_config::ChecksumAlgorithm::Crc32c,
        };
        let bulk_delete_error = s3_storage
            .bulk_delete(&[
                Path::new("foo"),
                Path::new("bar"),
                Path::new("baz"),
                Path::new("foobar"),
                Path::new("foobaz"),
                Path::new("barfoo"),
                Path::new("barbaz"),
            ])
            .await
            .unwrap_err();

        assert_eq!(
            bulk_delete_error.successes,
            [PathBuf::from("foo"), PathBuf::from("bar")]
        );
        let failure = bulk_delete_error.failures.get(Path::new("baz")).unwrap();
        assert_eq!(failure.code.as_ref().unwrap(), "AccessDenied");
        assert_eq!(failure.message.as_ref().unwrap(), "Access Denied");
        assert!(failure.error.is_none());

        assert_eq!(
            bulk_delete_error.unattempted,
            [
                PathBuf::from("foobar"),
                PathBuf::from("foobaz"),
                PathBuf::from("barfoo"),
                PathBuf::from("barbaz")
            ]
        );
        let delete_objects_error = bulk_delete_error.error.unwrap();
        assert!(delete_objects_error.to_string().contains("MalformedXML"));
    }

    #[tokio::test]
    async fn test_s3_compatible_storage_retry_put() {
        let client = StaticReplayClient::new(vec![
            ReplayEvent::new(
                // This is quite fragile, currently this is *not* validated by the SDK
                // but may in future, that being said, there is no way to know what the
                // request should look like until it raises an error in reality as this
                // is up to how the validation is implemented.
                http::Request::builder().body(SdkBody::empty()).unwrap(),
                http::Response::builder()
                    .status(429)
                    .body(SdkBody::from(
                        r#"<?xml version="1.0" encoding="UTF-8"?>
                        <Error>
                          <Code>SlowDown</Code>
                          <Message>message</Message>
                          <Resource>/my-path</Resource>
                          <RequestId>4442587FB7D0A2F9</RequestId>
                        </Error>"#,
                    ))
                    .unwrap(),
            ),
            ReplayEvent::new(
                // This is quite fragile, currently this is *not* validated by the SDK
                // but may in future, that being said, there is no way to know what the
                // request should look like until it raises an error in reality as this
                // is up to how the validation is implemented.
                http::Request::builder().body(SdkBody::empty()).unwrap(),
                http::Response::builder()
                    .status(200)
                    .body(SdkBody::empty())
                    .unwrap(),
            ),
        ]);
        let credentials = Credentials::new("mock_key", "mock_secret", None, None, "mock_provider");
        let config = aws_sdk_s3::Config::builder()
            .behavior_version(aws_behavior_version())
            .region(Some(Region::new("Foo")))
            .http_client(client)
            .credentials_provider(credentials)
            .build();
        let s3_client = S3Client::from_conf(config);
        let uri = Uri::for_test("s3://bucket/indexes");
        let bucket = "bucket".to_string();
        let prefix = PathBuf::new();

        let s3_storage = S3CompatibleObjectStorage {
            s3_client,
            uri,
            bucket,
            prefix,
            multipart_policy: MultiPartPolicy::default(),
            retry_params: RetryParams::for_test(),
            disable_multi_object_delete: false,
            disable_multipart_upload: false,
            checksum_algorithm: quickwit_config::ChecksumAlgorithm::Crc32c,
        };
        s3_storage
            .put(Path::new("my-path"), Box::new(vec![1, 2, 3]))
            .await
            .unwrap();
    }

    fn make_s3_storage_with_replay(
        client: StaticReplayClient,
        checksum_algorithm: quickwit_config::ChecksumAlgorithm,
    ) -> S3CompatibleObjectStorage {
        let credentials = Credentials::new("mock_key", "mock_secret", None, None, "mock_provider");
        let config = aws_sdk_s3::Config::builder()
            .behavior_version(aws_behavior_version())
            .region(Some(Region::new("us-east-1")))
            .http_client(client)
            .credentials_provider(credentials)
            .request_checksum_calculation(request_checksum_calculation(checksum_algorithm))
            .build();
        S3CompatibleObjectStorage {
            s3_client: S3Client::from_conf(config),
            uri: Uri::for_test("s3://bucket/"),
            bucket: "bucket".to_string(),
            prefix: PathBuf::new(),
            multipart_policy: MultiPartPolicy::default(),
            retry_params: RetryParams::for_test(),
            disable_multi_object_delete: false,
            disable_multipart_upload: true,
            checksum_algorithm,
        }
    }

    #[tokio::test]
    async fn test_get_slice_into_download_metrics() {
        use crate::metrics::{
            OBJECT_STORAGE_DOWNLOAD_NUM_BYTES, OBJECT_STORAGE_GET_SLICE_IN_FLIGHT_COUNT,
            OBJECT_STORAGE_GET_SLICE_IN_FLIGHT_NUM_BYTES,
        };

        // Downloaded bytes are counted as read from the stream. Empty reads must not issue a
        // request.
        for (status, payload, succeeds, expected_bytes) in [
            (206, "world", true, 5),
            (206, "abcd", false, 4),
            (206, "abcdef", false, 6),
            (404, "", false, 0),
        ] {
            let client = StaticReplayClient::new(vec![ReplayEvent::new(
                http::Request::builder().body(SdkBody::empty()).unwrap(),
                http::Response::builder()
                    .status(status)
                    .header("content-length", payload.len())
                    .body(SdkBody::from(payload))
                    .unwrap(),
            )]);
            let storage = make_s3_storage_with_replay(
                client.clone(),
                quickwit_config::ChecksumAlgorithm::Md5,
            );
            let bytes_before = OBJECT_STORAGE_DOWNLOAD_NUM_BYTES.get();
            let count_before = OBJECT_STORAGE_GET_SLICE_IN_FLIGHT_COUNT.get();
            let in_flight_bytes_before = OBJECT_STORAGE_GET_SLICE_IN_FLIGHT_NUM_BYTES.get();

            storage
                .get_slice_into(Path::new("object"), 2..2, &mut [])
                .await
                .unwrap();
            assert_eq!(client.actual_requests().count(), 0);
            assert_eq!(OBJECT_STORAGE_DOWNLOAD_NUM_BYTES.get(), bytes_before);

            let mut buffer = [0; 5];
            let result = storage
                .get_slice_into(Path::new("object"), 2..7, &mut buffer)
                .await;
            assert_eq!(result.is_ok(), succeeds, "{result:?}");
            if succeeds {
                assert_eq!(&buffer, b"world");
            }
            assert_eq!(
                OBJECT_STORAGE_DOWNLOAD_NUM_BYTES.get() - bytes_before,
                expected_bytes,
            );
            assert_eq!(OBJECT_STORAGE_GET_SLICE_IN_FLIGHT_COUNT.get(), count_before);
            assert_eq!(
                OBJECT_STORAGE_GET_SLICE_IN_FLIGHT_NUM_BYTES.get(),
                in_flight_bytes_before,
            );
            let requests = client.actual_requests().collect::<Vec<_>>();
            assert_eq!(requests.len(), 1);
            assert_eq!(requests[0].headers().get("range"), Some("bytes=2-6"));
        }

        // Streaming counts bytes as read without charging the full range to allocated-memory
        // in-flight gauges.
        let client = StaticReplayClient::new(vec![ReplayEvent::new(
            http::Request::builder().body(SdkBody::empty()).unwrap(),
            http::Response::builder()
                .status(206)
                .header("content-length", 5)
                .body(SdkBody::from("world"))
                .unwrap(),
        )]);
        let storage = make_s3_storage_with_replay(client, quickwit_config::ChecksumAlgorithm::Md5);
        let bytes_before = OBJECT_STORAGE_DOWNLOAD_NUM_BYTES.get();
        let count_before = OBJECT_STORAGE_GET_SLICE_IN_FLIGHT_COUNT.get();
        let in_flight_bytes_before = OBJECT_STORAGE_GET_SLICE_IN_FLIGHT_NUM_BYTES.get();
        let mut reader = storage
            .get_slice_stream(Path::new("object"), 2..7)
            .await
            .unwrap();
        assert_eq!(OBJECT_STORAGE_GET_SLICE_IN_FLIGHT_COUNT.get(), count_before);
        assert_eq!(
            OBJECT_STORAGE_GET_SLICE_IN_FLIGHT_NUM_BYTES.get(),
            in_flight_bytes_before
        );
        let mut prefix = [0; 2];
        reader.read_exact(&mut prefix).await.unwrap();
        assert_eq!(&prefix, b"wo");
        assert_eq!(OBJECT_STORAGE_DOWNLOAD_NUM_BYTES.get() - bytes_before, 2);
        drop(reader);
        assert_eq!(OBJECT_STORAGE_GET_SLICE_IN_FLIGHT_COUNT.get(), count_before);
        assert_eq!(
            OBJECT_STORAGE_GET_SLICE_IN_FLIGHT_NUM_BYTES.get(),
            in_flight_bytes_before
        );
    }

    fn ok_put_response() -> ReplayEvent {
        ReplayEvent::new(
            http::Request::builder().body(SdkBody::empty()).unwrap(),
            http::Response::builder()
                .status(200)
                .body(SdkBody::empty())
                .unwrap(),
        )
    }

    #[tokio::test]
    async fn test_single_part_upload_sets_content_md5_for_md5_algorithm() {
        let client = StaticReplayClient::new(vec![ok_put_response()]);
        let s3_storage =
            make_s3_storage_with_replay(client.clone(), quickwit_config::ChecksumAlgorithm::Md5);
        let payload: Vec<u8> = b"hello world".to_vec();
        s3_storage
            .put(Path::new("test-key"), Box::new(payload.clone()))
            .await
            .unwrap();

        let requests = client.actual_requests().collect::<Vec<_>>();
        assert_eq!(requests.len(), 1);
        let content_md5 = requests[0]
            .headers()
            .get("content-md5")
            .expect("Content-MD5 header must be present for md5 checksum algorithm");
        let expected = BASE64_STANDARD.encode(md5::compute(&payload).0);
        assert_eq!(content_md5, expected.as_str());
    }

    /// Fake a stream payload, to verify that even with streaming the
    /// SDK does not emit a trailing checksum.
    #[derive(Clone)]
    struct StreamingPayload(Vec<u8>);

    #[async_trait]
    impl crate::PutPayload for StreamingPayload {
        fn len(&self) -> u64 {
            self.0.len() as u64
        }

        async fn range_byte_stream(&self, range: Range<u64>) -> io::Result<ByteStream> {
            let bytes = Bytes::copy_from_slice(&self.0[range.start as usize..range.end as usize]);
            let frame_stream =
                stream::iter(vec![Ok::<_, io::Error>(hyper::body::Frame::data(bytes))]);
            let stream_body = http_body_util::StreamBody::new(frame_stream);
            Ok(ByteStream::new(SdkBody::from_body_1_x(stream_body)))
        }
    }

    #[tokio::test]
    async fn test_md5_algorithm_streaming_upload_has_no_sdk_checksum_trailer() {
        let client = StaticReplayClient::new(vec![ok_put_response()]);
        let s3_storage =
            make_s3_storage_with_replay(client.clone(), quickwit_config::ChecksumAlgorithm::Md5);
        let payload_bytes: Vec<u8> = b"hello world".to_vec();
        s3_storage
            .put(
                Path::new("test-key"),
                Box::new(StreamingPayload(payload_bytes.clone())),
            )
            .await
            .unwrap();

        let requests = client.actual_requests().collect::<Vec<_>>();
        assert_eq!(requests.len(), 1);
        let headers = requests[0].headers();
        let content_md5 = headers
            .get("content-md5")
            .expect("Content-MD5 header must be present for md5 checksum algorithm");
        let expected = BASE64_STANDARD.encode(md5::compute(&payload_bytes).0);
        assert_eq!(content_md5, expected.as_str());
        // Some S3-compatible stores reject trailing checksums,
        // so the SDK must not inject its automatic CRC32 on top of Content-MD5.
        assert!(
            headers.get("x-amz-trailer").is_none(),
            "the SDK must not announce a trailing checksum for md5 checksum algorithm"
        );
        assert!(
            headers
                .iter()
                .all(|(name, _value)| !name.starts_with("x-amz-checksum-")),
            "the SDK must not add x-amz-checksum-* headers for md5 checksum algorithm"
        );
        assert!(
            !headers
                .get("content-encoding")
                .unwrap_or_default()
                .contains("aws-chunked"),
            "the body must not use aws-chunked encoding for md5 checksum algorithm"
        );
    }

    #[tokio::test]
    async fn test_single_part_upload_no_content_md5_for_crc32c_algorithm() {
        let client = StaticReplayClient::new(vec![ok_put_response()]);
        let s3_storage =
            make_s3_storage_with_replay(client.clone(), quickwit_config::ChecksumAlgorithm::Crc32c);
        s3_storage
            .put(Path::new("test-key"), Box::new(b"hello world".to_vec()))
            .await
            .unwrap();

        let requests = client.actual_requests().collect::<Vec<_>>();
        assert_eq!(requests.len(), 1);
        assert!(
            requests[0].headers().get("content-md5").is_none(),
            "Content-MD5 header must not be set for crc32c checksum algorithm"
        );
    }

    #[tokio::test]
    async fn test_put_multipart_cancellation_aborts_upload() {
        use std::sync::Arc;

        #[derive(Clone)]
        struct HangingMultipartPayload {
            len: u64,
            part_started: Arc<tokio::sync::Notify>,
        }

        #[async_trait]
        impl crate::PutPayload for HangingMultipartPayload {
            fn len(&self) -> u64 {
                self.len
            }

            async fn range_byte_stream(&self, _range: Range<u64>) -> io::Result<ByteStream> {
                self.part_started.notify_one();
                std::future::pending().await
            }
        }

        let create_multipart_xml = concat!(
            "<InitiateMultipartUploadResult>",
            "<Bucket>bucket</Bucket>",
            "<Key>test-multipart-key</Key>",
            "<UploadId>test-upload-id</UploadId>",
            "</InitiateMultipartUploadResult>",
        );
        let client = StaticReplayClient::new(vec![
            ReplayEvent::new(
                http::Request::builder().body(SdkBody::empty()).unwrap(),
                http::Response::builder()
                    .status(200)
                    .body(SdkBody::from(create_multipart_xml))
                    .unwrap(),
            ),
            ReplayEvent::new(
                http::Request::builder().body(SdkBody::empty()).unwrap(),
                http::Response::builder()
                    .status(204)
                    .body(SdkBody::empty())
                    .unwrap(),
            ),
        ]);
        let mut s3_storage =
            make_s3_storage_with_replay(client.clone(), quickwit_config::ChecksumAlgorithm::Crc32c);
        s3_storage.disable_multipart_upload = false;
        s3_storage.multipart_policy = MultiPartPolicy {
            target_part_num_bytes: ByteSize::b(4),
            max_num_parts: 100,
            multipart_threshold_num_bytes: ByteSize::b(4),
            max_object_num_bytes: ByteSize::b(1024),
            max_concurrent_uploads: 2,
        };

        let part_started = Arc::new(tokio::sync::Notify::new());
        let payload = HangingMultipartPayload {
            len: 10,
            part_started: Arc::clone(&part_started),
        };

        {
            let put_fut = s3_storage.put(Path::new("test-multipart-key"), Box::new(payload));
            tokio::pin!(put_fut);
            tokio::select! {
                _ = &mut put_fut => panic!("put should have blocked on hanging part"),
                _ = part_started.notified() => {}
            }
        }

        // Wait for the spawned Drop cleanup task to issue AbortMultipartUpload.
        let abort_observed = tokio::time::timeout(std::time::Duration::from_secs(2), async {
            loop {
                if client.actual_requests().count() >= 2 {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await;
        assert!(
            abort_observed.is_ok(),
            "expected AbortMultipartUpload request after put_multipart cancellation"
        );

        let requests = client.actual_requests().collect::<Vec<_>>();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].method(), "POST");
        assert!(requests[0].uri().contains("uploads"));
        assert_eq!(requests[1].method(), "DELETE");
        assert!(requests[1].uri().contains("uploadId=test-upload-id"));
    }

    #[tokio::test]
    async fn test_abort_multipart_respects_request_semaphore_limit() {
        let client = StaticReplayClient::new(vec![ReplayEvent::new(
            http::Request::builder().body(SdkBody::empty()).unwrap(),
            http::Response::builder()
                .status(204)
                .body(SdkBody::empty())
                .unwrap(),
        )]);
        let storage =
            make_s3_storage_with_replay(client.clone(), quickwit_config::ChecksumAlgorithm::Crc32c);
        let abort_semaphore = Arc::new(Semaphore::new(1));
        let request_semaphore = Arc::new(Semaphore::new(1));
        let held_request_permit = Arc::clone(&request_semaphore)
            .acquire_owned()
            .await
            .unwrap();

        let abort_task = spawn_abort_multipart_upload(
            &tokio::runtime::Handle::current(),
            storage.s3_client.clone(),
            storage.bucket.clone(),
            "queued-key".to_string(),
            "upload-1".to_string(),
            storage.retry_params,
            abort_semaphore,
            Arc::clone(&request_semaphore),
            std::time::Duration::from_secs(5),
        );

        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        assert_eq!(
            client.actual_requests().count(),
            0,
            "abort must wait for request semaphore permit instead of bypassing concurrency limit"
        );

        drop(held_request_permit);
        abort_task.await.unwrap();
        assert_eq!(client.actual_requests().count(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn test_abort_multipart_timeout_starts_after_acquiring_permits() {
        let client = StaticReplayClient::new(vec![ReplayEvent::new(
            http::Request::builder().body(SdkBody::empty()).unwrap(),
            http::Response::builder()
                .status(204)
                .body(SdkBody::empty())
                .unwrap(),
        )]);
        let storage =
            make_s3_storage_with_replay(client.clone(), quickwit_config::ChecksumAlgorithm::Crc32c);
        let abort_semaphore = Arc::new(Semaphore::new(1));
        let request_semaphore = Arc::new(Semaphore::new(1));
        let held_abort_permit = Arc::clone(&abort_semaphore).acquire_owned().await.unwrap();
        let abort_timeout = std::time::Duration::from_millis(50);

        let abort_task = spawn_abort_multipart_upload(
            &tokio::runtime::Handle::current(),
            storage.s3_client.clone(),
            storage.bucket.clone(),
            "burst-key".to_string(),
            "upload-2".to_string(),
            storage.retry_params,
            Arc::clone(&abort_semaphore),
            request_semaphore,
            abort_timeout,
        );

        // Wait longer than `abort_timeout` before a cleanup slot frees up.
        tokio::time::advance(std::time::Duration::from_millis(120)).await;
        tokio::task::yield_now().await;
        assert_eq!(client.actual_requests().count(), 0);

        drop(held_abort_permit);
        abort_task.await.unwrap();
        let requests = client.actual_requests().collect::<Vec<_>>();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].method(), "DELETE");
        assert!(requests[0].uri().contains("uploadId=upload-2"));
    }
}
