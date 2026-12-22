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
use std::collections::{BTreeMap, VecDeque};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, SystemTime};
use std::{fmt, io};

use anyhow::{Context as AnyhhowContext, anyhow};
use async_trait::async_trait;
use aws_config::retry::ErrorKind;
use aws_config::stalled_stream_protection::StalledStreamProtectionConfig;
use aws_credential_types::provider::SharedCredentialsProvider;
use aws_sdk_s3::Client as S3Client;
use aws_sdk_s3::config::interceptors::{
    BeforeDeserializationInterceptorContextRef, BeforeTransmitInterceptorContextMut,
};
use aws_sdk_s3::config::{
    ConfigBag, Credentials, Intercept, Region, RequestChecksumCalculation,
    ResponseChecksumValidation, RuntimeComponents,
};
use aws_sdk_s3::error::{BoxError, ProvideErrorMetadata, SdkError};
use aws_sdk_s3::operation::delete_objects::DeleteObjectsOutput;
use aws_sdk_s3::operation::get_object::{GetObjectError, GetObjectOutput};
use aws_sdk_s3::primitives::{AggregatedBytes, ByteStream, SdkBody};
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
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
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

/// Coordinates S3 request concurrency via `QW_S3_MAX_CONCURRENCY` and lets waiting
/// foreground requests preempt stalled background multipart abort cleanups.
struct S3RequestCoordinator {
    request_semaphore: Arc<Semaphore>,
    foreground_waiters_tx: tokio::sync::watch::Sender<usize>,
}

impl S3RequestCoordinator {
    fn new(max_concurrency: usize) -> Self {
        let (foreground_waiters_tx, _) = tokio::sync::watch::channel(0usize);
        Self {
            request_semaphore: Arc::new(Semaphore::new(max_concurrency)),
            foreground_waiters_tx,
        }
    }

    async fn acquire_foreground(
        &self,
    ) -> Result<tokio::sync::SemaphorePermit<'_>, tokio::sync::AcquireError> {
        if let Ok(permit) = self.request_semaphore.try_acquire() {
            return Ok(permit);
        }
        struct WaiterGuard<'a>(&'a tokio::sync::watch::Sender<usize>);
        impl Drop for WaiterGuard<'_> {
            fn drop(&mut self) {
                self.0.send_modify(|count| *count -= 1);
            }
        }
        self.foreground_waiters_tx.send_modify(|count| *count += 1);
        let _guard = WaiterGuard(&self.foreground_waiters_tx);
        self.request_semaphore.acquire().await
    }

    fn has_foreground_waiters(&self) -> bool {
        *self.foreground_waiters_tx.borrow() > 0
    }

    fn subscribe_foreground_waiters(&self) -> tokio::sync::watch::Receiver<usize> {
        self.foreground_waiters_tx.subscribe()
    }
}

/// Semaphore-backed coordinator to limit concurrent requests to the object store. Some object
/// stores (R2, SeaweedFs...) return errors when too many concurrent requests are emitted.
static REQUEST_COORDINATOR: LazyLock<Arc<S3RequestCoordinator>> =
    LazyLock::new(|| Arc::new(S3RequestCoordinator::new(*S3_MAX_CONCURRENCY)));

const ABORT_CLEANUP_TIMEOUT: Duration = Duration::from_secs(30);
const ABORT_PRESSURE_PREEMPT_GRACE: Duration = Duration::from_secs(2);
const ABORT_PRESSURE_COOLDOWN: Duration = Duration::from_secs(2);
const MAX_QUEUED_MULTIPART_ABORTS: usize = 256;
const MAX_ABORT_PREEMPT_RETRIES: u8 = 3;
const MAX_ABORT_UNTRANSMITTED_PREEMPT_RETRIES: u8 = 6;
const MAX_ABORT_SHORTENED_PREEMPT_RETRIES: u8 = 3;

static MULTIPART_ABORT_DISPATCHER: LazyLock<MultipartAbortDispatcher> = LazyLock::new(|| {
    let max_workers = (*S3_MAX_CONCURRENCY / 2).clamp(1, 16);
    MultipartAbortDispatcher::new(
        Arc::clone(&REQUEST_COORDINATOR),
        max_workers,
        MAX_QUEUED_MULTIPART_ABORTS,
        ABORT_CLEANUP_TIMEOUT,
    )
});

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
    abort_slot: Option<AbortSlotReservation>,
}

impl MultipartUploadAbortGuard {
    fn new(
        s3_client: S3Client,
        bucket: String,
        key: String,
        upload_id: String,
        retry_params: RetryParams,
        abort_slot: AbortSlotReservation,
    ) -> Self {
        Self {
            s3_client,
            bucket,
            key,
            upload_id: Some(upload_id),
            retry_params,
            abort_slot: Some(abort_slot),
        }
    }

    fn disarm(&mut self) {
        self.upload_id = None;
        self.abort_slot = None;
    }
}

impl Drop for MultipartUploadAbortGuard {
    fn drop(&mut self) {
        let Some(upload_id) = self.upload_id.take() else {
            return;
        };
        let Some(abort_slot) = self.abort_slot.take() else {
            return;
        };
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            MULTIPART_ABORT_DISPATCHER.enqueue(
                &handle,
                PendingMultipartAbort {
                    s3_client: self.s3_client.clone(),
                    bucket: self.bucket.clone(),
                    key: self.key.clone(),
                    upload_id,
                    retry_params: self.retry_params,
                    preempt_attempts: 0,
                    untransmitted_preempt_attempts: 0,
                    shortened_preempt_attempts: 0,
                    deferred_turns: 0,
                    aws_attempts: 0,
                    next_attempt_at: None,
                    deadline: None,
                    _abort_slot: abort_slot,
                },
            );
        }
    }
}

struct AbortSlotReservation {
    _permit: OwnedSemaphorePermit,
}

struct PendingMultipartAbort {
    s3_client: S3Client,
    bucket: String,
    key: String,
    upload_id: String,
    retry_params: RetryParams,
    preempt_attempts: u8,
    untransmitted_preempt_attempts: u8,
    shortened_preempt_attempts: u8,
    deferred_turns: u8,
    aws_attempts: usize,
    next_attempt_at: Option<tokio::time::Instant>,
    deadline: Option<tokio::time::Instant>,
    _abort_slot: AbortSlotReservation,
}

#[derive(Clone, Copy)]
struct PressureGraceWindow {
    opened_at: tokio::time::Instant,
    grace_deadline: tokio::time::Instant,
    cooldown_deadline: tokio::time::Instant,
}

#[derive(Default)]
struct MultipartAbortQueueState {
    queue: VecDeque<PendingMultipartAbort>,
    active_workers: usize,
    pressure_grace: Option<PressureGraceWindow>,
    deadline_reaper_active: bool,
}

struct WorkerSlotGuard {
    state: Arc<Mutex<MultipartAbortQueueState>>,
    worker_released_tx: tokio::sync::watch::Sender<u64>,
    active: bool,
}

impl Drop for WorkerSlotGuard {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        let has_queued = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            state.active_workers = state.active_workers.saturating_sub(1);
            !state.queue.is_empty()
        };
        if has_queued {
            self.worker_released_tx
                .send_modify(|seq| *seq = seq.wrapping_add(1));
        }
    }
}

struct ActiveJobGuard {
    state: Arc<Mutex<MultipartAbortQueueState>>,
    deadline_changed_tx: tokio::sync::watch::Sender<u64>,
    job: Option<PendingMultipartAbort>,
}

impl ActiveJobGuard {
    fn take(&mut self) -> Option<PendingMultipartAbort> {
        self.job.take()
    }
}

impl Drop for ActiveJobGuard {
    fn drop(&mut self) {
        if let Some(job) = self.job.take() {
            let has_deadline = job.deadline.is_some();
            {
                let mut state = self
                    .state
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                state.queue.push_front(job);
            }
            if has_deadline {
                self.deadline_changed_tx
                    .send_modify(|seq| *seq = seq.wrapping_add(1));
            }
        }
    }
}

struct AbortAttemptError {
    error: StorageError,
    retry_after: Option<Duration>,
    is_retryable: bool,
}

enum AbortAttemptOutcome {
    Preempted,
    Finished(Result<Result<(), AbortAttemptError>, tokio::time::error::Elapsed>),
}

enum AbortRequeueReason {
    CooldownYield,
    AwsRetry,
    Preempted {
        transmitted: bool,
        preserve_untransmitted: bool,
    },
}

/// Bounded queue and fixed worker pool for background `AbortMultipartUpload` cleanup.
///
/// Multipart uploads reserve an [`AbortSlotReservation`] up front so pending aborts are capped at
/// `max_queued` via backpressure without ever discarding an upload ID. Aborts interrupted
/// mid-flight by foreground requests are re-queued up to `MAX_ABORT_PREEMPT_RETRIES` times, while
/// preemptions before wire dispatch are bounded by `MAX_ABORT_UNTRANSMITTED_PREEMPT_RETRIES` (or
/// `MAX_ABORT_SHORTENED_PREEMPT_RETRIES` when preempted from an abbreviated inherited window) and
/// a cumulative job deadline so stalled endpoints still release their reservation slots. When the
/// reservation pool is full and a multipart upload is waiting for a slot, workers share a bounded
/// grace window (`pressure_preempt_grace`, scaling up to `4x` for repeatedly deferred aborts)
/// before foreground waiters can preempt them.
#[derive(Clone)]
struct MultipartAbortDispatcher {
    coordinator: Arc<S3RequestCoordinator>,
    max_workers: usize,
    slot_semaphore: Arc<Semaphore>,
    abort_timeout: Duration,
    max_job_duration: Duration,
    pressure_preempt_grace: Duration,
    pressure_preempt_cooldown: Duration,
    reservation_waiters_tx: tokio::sync::watch::Sender<usize>,
    worker_released_tx: tokio::sync::watch::Sender<u64>,
    deadline_changed_tx: tokio::sync::watch::Sender<u64>,
    state: Arc<Mutex<MultipartAbortQueueState>>,
}

impl MultipartAbortDispatcher {
    fn new(
        coordinator: Arc<S3RequestCoordinator>,
        max_workers: usize,
        max_queued: usize,
        abort_timeout: Duration,
    ) -> Self {
        let (reservation_waiters_tx, _) = tokio::sync::watch::channel(0usize);
        let (worker_released_tx, _) = tokio::sync::watch::channel(0u64);
        let (deadline_changed_tx, _) = tokio::sync::watch::channel(0u64);
        Self {
            coordinator,
            max_workers: max_workers.max(1),
            slot_semaphore: Arc::new(Semaphore::new(max_queued.max(1))),
            abort_timeout,
            max_job_duration: abort_timeout.saturating_mul(4),
            pressure_preempt_grace: abort_timeout.min(ABORT_PRESSURE_PREEMPT_GRACE),
            pressure_preempt_cooldown: abort_timeout.min(ABORT_PRESSURE_COOLDOWN),
            reservation_waiters_tx,
            worker_released_tx,
            deadline_changed_tx,
            state: Arc::new(Mutex::new(MultipartAbortQueueState::default())),
        }
    }

    fn has_reservation_waiters(&self) -> bool {
        *self.reservation_waiters_tx.borrow() > 0
    }

    fn subscribe_reservation_waiters(&self) -> tokio::sync::watch::Receiver<usize> {
        self.reservation_waiters_tx.subscribe()
    }

    fn pressure_grace_deadline(
        &self,
        now: tokio::time::Instant,
        deferred_turns: u8,
    ) -> (tokio::time::Instant, bool) {
        let scale = 1u32 + u32::from(deferred_turns).min(3);
        let turn_grace = self
            .pressure_preempt_grace
            .saturating_mul(scale)
            .min(self.abort_timeout);
        let mut state = self
            .state
            .lock()
            .expect("multipart abort queue mutex poisoned");
        if let Some(window) = state.pressure_grace
            && now < window.cooldown_deadline
            && (now < window.grace_deadline || self.coordinator.has_foreground_waiters())
        {
            let grace_deadline = if now < window.grace_deadline {
                let extended_grace =
                    (window.opened_at + turn_grace).min(window.opened_at + self.abort_timeout);
                if extended_grace > window.grace_deadline {
                    let updated = PressureGraceWindow {
                        opened_at: window.opened_at,
                        grace_deadline: extended_grace,
                        cooldown_deadline: extended_grace + self.pressure_preempt_cooldown,
                    };
                    state.pressure_grace = Some(updated);
                    updated.grace_deadline
                } else {
                    window.grace_deadline
                }
            } else {
                window.grace_deadline
            };
            return (grace_deadline, grace_deadline >= now + turn_grace);
        }
        let grace_deadline = now + turn_grace;
        let cooldown_deadline = grace_deadline + self.pressure_preempt_cooldown;
        state.pressure_grace = Some(PressureGraceWindow {
            opened_at: now,
            grace_deadline,
            cooldown_deadline,
        });
        (grace_deadline, true)
    }

    async fn reserve_slot(&self) -> AbortSlotReservation {
        let mut worker_released_rx = self.worker_released_tx.subscribe();
        self.prune_expired_queued();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            self.ensure_workers(&handle);
        }
        if let Ok(permit) = Arc::clone(&self.slot_semaphore).try_acquire_owned() {
            return AbortSlotReservation { _permit: permit };
        }
        struct WaiterGuard<'a>(&'a tokio::sync::watch::Sender<usize>);
        impl Drop for WaiterGuard<'_> {
            fn drop(&mut self) {
                self.0.send_modify(|count| *count -= 1);
            }
        }
        self.reservation_waiters_tx.send_modify(|count| *count += 1);
        let _guard = WaiterGuard(&self.reservation_waiters_tx);
        loop {
            tokio::select! {
                permit = Arc::clone(&self.slot_semaphore).acquire_owned() => {
                    return AbortSlotReservation {
                        _permit: permit.expect("multipart abort slot semaphore should stay open"),
                    };
                }
                Ok(()) = worker_released_rx.changed() => {
                    if let Ok(handle) = tokio::runtime::Handle::try_current() {
                        self.ensure_workers(&handle);
                    }
                }
            }
        }
    }

    fn reserve_worker_slots(&self, state: &mut MultipartAbortQueueState) -> usize {
        let target_workers = state.queue.len().min(self.max_workers);
        let needed = target_workers.saturating_sub(state.active_workers);
        state.active_workers += needed;
        needed
    }

    fn spawn_reserved_workers(&self, handle: &tokio::runtime::Handle, count: usize) {
        for _ in 0..count {
            let slot_guard = WorkerSlotGuard {
                state: Arc::clone(&self.state),
                worker_released_tx: self.worker_released_tx.clone(),
                active: true,
            };
            let dispatcher = self.clone();
            handle.spawn(async move {
                dispatcher.run_worker(slot_guard).await;
            });
        }
    }

    fn reserve_reaper_slot(state: &mut MultipartAbortQueueState, has_deadline: bool) -> bool {
        if has_deadline && !state.deadline_reaper_active {
            state.deadline_reaper_active = true;
            true
        } else {
            false
        }
    }

    fn ensure_workers(&self, handle: &tokio::runtime::Handle) {
        let (needed, spawn_reaper) = {
            let mut state = self
                .state
                .lock()
                .expect("multipart abort queue mutex poisoned");
            let needed = self.reserve_worker_slots(&mut state);
            let has_deadlines = state.queue.iter().any(|job| job.deadline.is_some());
            let spawn_reaper = Self::reserve_reaper_slot(&mut state, has_deadlines);
            (needed, spawn_reaper)
        };
        if spawn_reaper {
            self.spawn_deadline_reaper(handle);
        }
        self.spawn_reserved_workers(handle, needed);
    }

    fn enqueue(&self, handle: &tokio::runtime::Handle, job: PendingMultipartAbort) {
        let (needed, spawn_reaper, notify_reaper) = {
            let mut state = self
                .state
                .lock()
                .expect("multipart abort queue mutex poisoned");
            let has_deadline = job.deadline.is_some();
            state.queue.push_back(job);
            let needed = self.reserve_worker_slots(&mut state);
            let spawn_reaper = Self::reserve_reaper_slot(&mut state, has_deadline);
            (needed, spawn_reaper, has_deadline)
        };
        if notify_reaper {
            self.deadline_changed_tx
                .send_modify(|seq| *seq = seq.wrapping_add(1));
        }
        if spawn_reaper {
            self.spawn_deadline_reaper(handle);
        }
        self.spawn_reserved_workers(handle, needed);
    }

    fn pop_next_or_retire(
        &self,
        slot_guard: &mut WorkerSlotGuard,
    ) -> Option<PendingMultipartAbort> {
        let now = tokio::time::Instant::now();
        let handle = tokio::runtime::Handle::try_current().ok();
        let (expired, next_job, spawn_reaper) = {
            let mut state = self
                .state
                .lock()
                .expect("multipart abort queue mutex poisoned");
            let expired = Self::prune_expired_locked(&mut state, now);
            let next_job = if !state.queue.is_empty() {
                // Rank ready jobs ahead of backoff-delayed retries, and among ready jobs (or ties)
                // prioritize the most repeatedly deferred abort (FIFO among ties).
                let best_idx = state
                    .queue
                    .iter()
                    .enumerate()
                    .min_by_key(|(_, queued)| {
                        let delay_until = queued.next_attempt_at.filter(|&ready_at| ready_at > now);
                        (delay_until, std::cmp::Reverse(queued.deferred_turns))
                    })
                    .map(|(idx, _)| idx);
                best_idx.and_then(|idx| state.queue.remove(idx))
            } else {
                None
            };
            if next_job.is_none() && slot_guard.active {
                state.active_workers = state.active_workers.saturating_sub(1);
                slot_guard.active = false;
            }
            let has_deadlines = state.queue.iter().any(|job| job.deadline.is_some());
            let spawn_reaper =
                Self::reserve_reaper_slot(&mut state, handle.is_some() && has_deadlines);
            (expired, next_job, spawn_reaper)
        };
        for job in &expired {
            Self::log_deadline_expired(job);
        }
        drop(expired);
        if spawn_reaper && let Some(handle) = handle {
            self.spawn_deadline_reaper(&handle);
        }
        next_job
    }

    fn log_deadline_expired(job: &PendingMultipartAbort) {
        warn!(
            key = %job.key,
            upload_id = %job.upload_id,
            "Multipart upload abort exceeded cumulative deadline; relying on bucket lifecycle expiration."
        );
    }

    fn prune_expired_locked(
        state: &mut MultipartAbortQueueState,
        now: tokio::time::Instant,
    ) -> Vec<PendingMultipartAbort> {
        let mut expired = Vec::new();
        let mut idx = 0;
        while idx < state.queue.len() {
            let is_expired = matches!(
                state.queue[idx].deadline,
                Some(deadline)
                    if now >= deadline
                        || matches!(
                            state.queue[idx].next_attempt_at,
                            Some(ready_at) if ready_at >= deadline
                        )
            );
            if is_expired {
                if let Some(job) = state.queue.remove(idx) {
                    expired.push(job);
                }
            } else {
                idx += 1;
            }
        }
        expired
    }

    fn prune_expired_queued(&self) {
        let now = tokio::time::Instant::now();
        let expired = {
            let mut state = self
                .state
                .lock()
                .expect("multipart abort queue mutex poisoned");
            Self::prune_expired_locked(&mut state, now)
        };
        for job in &expired {
            Self::log_deadline_expired(job);
        }
    }

    fn spawn_deadline_reaper(&self, handle: &tokio::runtime::Handle) {
        struct ReaperGuard {
            state: Arc<Mutex<MultipartAbortQueueState>>,
            worker_released_tx: tokio::sync::watch::Sender<u64>,
            active: bool,
        }
        impl Drop for ReaperGuard {
            fn drop(&mut self) {
                if !self.active {
                    return;
                }
                let has_deadlines = {
                    let mut state = self
                        .state
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    state.deadline_reaper_active = false;
                    state.queue.iter().any(|job| job.deadline.is_some())
                };
                if has_deadlines {
                    self.worker_released_tx
                        .send_modify(|seq| *seq = seq.wrapping_add(1));
                }
            }
        }
        let dispatcher = self.clone();
        // Construct guard before spawning so dropping an unpolled task still clears the flag.
        let guard = ReaperGuard {
            state: Arc::clone(&dispatcher.state),
            worker_released_tx: dispatcher.worker_released_tx.clone(),
            active: true,
        };
        handle.spawn(async move {
            let mut guard = guard;
            let mut deadline_changed_rx = dispatcher.deadline_changed_tx.subscribe();
            loop {
                let now = tokio::time::Instant::now();
                let (expired, next_deadline) = {
                    let mut state = dispatcher
                        .state
                        .lock()
                        .expect("multipart abort queue mutex poisoned");
                    let expired = Self::prune_expired_locked(&mut state, now);
                    let next_deadline = state.queue.iter().filter_map(|job| job.deadline).min();
                    if next_deadline.is_none() {
                        state.deadline_reaper_active = false;
                        guard.active = false;
                    }
                    (expired, next_deadline)
                };
                for job in &expired {
                    Self::log_deadline_expired(job);
                }
                drop(expired);
                let Some(next_deadline) = next_deadline else {
                    return;
                };
                tokio::select! {
                    _ = tokio::time::sleep_until(next_deadline) => {}
                    res = deadline_changed_rx.changed() => {
                        if res.is_err() {
                            return;
                        }
                    }
                }
            }
        });
    }

    fn retire_if_expired(active_job: &mut ActiveJobGuard) -> bool {
        let Some(job) = active_job.job.as_ref() else {
            return false;
        };
        let Some(deadline) = job.deadline else {
            return false;
        };
        if tokio::time::Instant::now() < deadline {
            return false;
        }
        if let Some(expired_job) = active_job.take() {
            Self::log_deadline_expired(&expired_job);
        }
        true
    }

    fn requeue_preempted(&self, mut job: PendingMultipartAbort, reason: AbortRequeueReason) {
        if let Some(deadline) = job.deadline {
            let now = tokio::time::Instant::now();
            if now >= deadline
                || matches!(job.next_attempt_at, Some(ready_at) if ready_at >= deadline)
            {
                Self::log_deadline_expired(&job);
                return;
            }
        }
        match reason {
            AbortRequeueReason::CooldownYield | AbortRequeueReason::AwsRetry => {}
            AbortRequeueReason::Preempted {
                transmitted: true, ..
            } => {
                if job.preempt_attempts >= MAX_ABORT_PREEMPT_RETRIES {
                    warn!(
                        key = %job.key,
                        upload_id = %job.upload_id,
                        "Preempted multipart upload abort exhausted retry budget; relying on bucket lifecycle expiration."
                    );
                    return;
                }
                job.preempt_attempts += 1;
                job.deferred_turns = job.deferred_turns.saturating_add(1);
            }
            AbortRequeueReason::Preempted {
                transmitted: false,
                preserve_untransmitted: true,
            } => {
                if job.shortened_preempt_attempts >= MAX_ABORT_SHORTENED_PREEMPT_RETRIES {
                    warn!(
                        key = %job.key,
                        upload_id = %job.upload_id,
                        "Deferred multipart upload abort exhausted shortened-window retry budget; relying on bucket lifecycle expiration."
                    );
                    return;
                }
                job.shortened_preempt_attempts += 1;
                job.deferred_turns = job.deferred_turns.saturating_add(1);
            }
            AbortRequeueReason::Preempted {
                transmitted: false,
                preserve_untransmitted: false,
            } => {
                if job.untransmitted_preempt_attempts >= MAX_ABORT_UNTRANSMITTED_PREEMPT_RETRIES {
                    warn!(
                        key = %job.key,
                        upload_id = %job.upload_id,
                        "Deferred multipart upload abort exhausted pre-dispatch retry budget; relying on bucket lifecycle expiration."
                    );
                    return;
                }
                job.untransmitted_preempt_attempts += 1;
                job.deferred_turns = job.deferred_turns.saturating_add(1);
            }
        }
        let has_deadline = job.deadline.is_some();
        let handle = if has_deadline {
            tokio::runtime::Handle::try_current().ok()
        } else {
            None
        };
        let spawn_reaper = {
            let mut state = self
                .state
                .lock()
                .expect("multipart abort queue mutex poisoned");
            state.queue.push_back(job);
            Self::reserve_reaper_slot(&mut state, handle.is_some())
        };
        if has_deadline {
            self.deadline_changed_tx
                .send_modify(|seq| *seq = seq.wrapping_add(1));
        }
        if spawn_reaper && let Some(handle) = handle {
            self.spawn_deadline_reaper(&handle);
        }
    }

    fn pressure_grace_cooldown_deadline(
        &self,
        now: tokio::time::Instant,
    ) -> Option<tokio::time::Instant> {
        let state = self
            .state
            .lock()
            .expect("multipart abort queue mutex poisoned");
        match state.pressure_grace {
            Some(window) if now >= window.grace_deadline && now < window.cooldown_deadline => {
                Some(window.cooldown_deadline)
            }
            _ => None,
        }
    }

    async fn run_worker(&self, mut slot_guard: WorkerSlotGuard) {
        let mut fg_rx = self.coordinator.subscribe_foreground_waiters();
        let mut res_rx = self.subscribe_reservation_waiters();
        while let Some(job) = self.pop_next_or_retire(&mut slot_guard) {
            let mut active_job = ActiveJobGuard {
                state: Arc::clone(&self.state),
                deadline_changed_tx: self.deadline_changed_tx.clone(),
                job: Some(job),
            };
            if Self::retire_if_expired(&mut active_job) {
                continue;
            }
            let job_deadline = active_job.job.as_ref().and_then(|job| job.deadline);
            if let Some(ready_at) = active_job.job.as_ref().and_then(|job| job.next_attempt_at) {
                let now = tokio::time::Instant::now();
                if ready_at > now {
                    if matches!(job_deadline, Some(deadline) if ready_at >= deadline) {
                        if let Some(expired_job) = active_job.take() {
                            Self::log_deadline_expired(&expired_job);
                        }
                        continue;
                    }
                    tokio::time::sleep_until(ready_at).await;
                }
                if let Some(job) = active_job.job.as_mut() {
                    job.next_attempt_at = None;
                }
            }
            if self.coordinator.has_foreground_waiters() {
                let now = tokio::time::Instant::now();
                let cooldown_deadline = if self.has_reservation_waiters() {
                    self.pressure_grace_cooldown_deadline(now)
                } else {
                    None
                };
                let should_wait = !self.has_reservation_waiters() || cooldown_deadline.is_some();
                if should_wait {
                    let wait_fut = async {
                        if let Some(cooldown_deadline) = cooldown_deadline {
                            tokio::select! {
                                res = fg_rx.wait_for(|&waiters| waiters == 0) => res.is_ok(),
                                _ = tokio::time::sleep_until(cooldown_deadline) => true,
                            }
                        } else {
                            tokio::select! {
                                res = fg_rx.wait_for(|&waiters| waiters == 0) => res.is_ok(),
                                res = res_rx.wait_for(|&waiters| waiters > 0) => res.is_ok(),
                            }
                        }
                    };
                    let unblocked = if let Some(deadline) = job_deadline {
                        tokio::select! {
                            biased;
                            _ = tokio::time::sleep_until(deadline) => {
                                if let Some(expired_job) = active_job.take() {
                                    Self::log_deadline_expired(&expired_job);
                                }
                                continue;
                            }
                            ok = wait_fut => ok,
                        }
                    } else {
                        wait_fut.await
                    };
                    if !unblocked {
                        return;
                    }
                }
            }
            let permit_res = if let Some(deadline) = job_deadline {
                match tokio::time::timeout_at(
                    deadline,
                    self.coordinator.request_semaphore.acquire(),
                )
                .await
                {
                    Ok(res) => res,
                    Err(_elapsed) => {
                        if let Some(expired_job) = active_job.take() {
                            Self::log_deadline_expired(&expired_job);
                        }
                        continue;
                    }
                }
            } else {
                self.coordinator.request_semaphore.acquire().await
            };
            let Ok(request_permit) = permit_res else {
                return;
            };
            if self.coordinator.has_foreground_waiters()
                && (!self.has_reservation_waiters()
                    || self
                        .pressure_grace_cooldown_deadline(tokio::time::Instant::now())
                        .is_some())
            {
                drop(request_permit);
                if let Some(job) = active_job.take() {
                    self.requeue_preempted(job, AbortRequeueReason::CooldownYield);
                }
                continue;
            }
            let now = tokio::time::Instant::now();
            let attempt_timeout = {
                let job = active_job
                    .job
                    .as_mut()
                    .expect("active job guard should hold job");
                let deadline = *job
                    .deadline
                    .get_or_insert_with(|| now + self.max_job_duration);
                if now >= deadline {
                    drop(request_permit);
                    if let Some(expired_job) = active_job.take() {
                        Self::log_deadline_expired(&expired_job);
                    }
                    continue;
                }
                self.abort_timeout
                    .min(deadline.saturating_duration_since(now))
            };
            let transmit_signal = AbortTransmitSignal::default();
            let (outcome, full_grace_allowance) = {
                let job_ref = active_job
                    .job
                    .as_ref()
                    .expect("active job guard should hold job");
                let abort_fut = tokio::time::timeout(
                    attempt_timeout,
                    abort_multipart_upload_once(
                        &job_ref.s3_client,
                        &job_ref.bucket,
                        &job_ref.key,
                        &job_ref.upload_id,
                        transmit_signal.clone(),
                    ),
                );
                tokio::pin!(abort_fut);
                let (mut preempt_armed, grace_deadline, full_grace_allowance) =
                    if self.has_reservation_waiters() {
                        let now = tokio::time::Instant::now();
                        let (deadline, full_allowance) =
                            self.pressure_grace_deadline(now, job_ref.deferred_turns);
                        (now >= deadline, deadline, full_allowance)
                    } else {
                        (true, tokio::time::Instant::now(), true)
                    };
                let grace_sleep = tokio::time::sleep_until(grace_deadline);
                tokio::pin!(grace_sleep);
                let outcome = loop {
                    tokio::select! {
                        biased;
                        Ok(_) = fg_rx.wait_for(|&waiters| waiters > 0), if preempt_armed => {
                            break AbortAttemptOutcome::Preempted;
                        }
                        abort_res = &mut abort_fut => {
                            break AbortAttemptOutcome::Finished(abort_res);
                        }
                        Ok(_) = res_rx.wait_for(|&waiters| waiters == 0), if !preempt_armed => {
                            preempt_armed = true;
                        }
                        _ = &mut grace_sleep, if !preempt_armed => {
                            preempt_armed = true;
                        }
                    }
                };
                (outcome, full_grace_allowance)
            };
            drop(request_permit);
            let mut job = active_job
                .take()
                .expect("active job guard should hold job after select");
            match outcome {
                AbortAttemptOutcome::Preempted => {
                    self.requeue_preempted(
                        job,
                        AbortRequeueReason::Preempted {
                            transmitted: transmit_signal.is_transmitted(),
                            preserve_untransmitted: !full_grace_allowance,
                        },
                    );
                }
                AbortAttemptOutcome::Finished(Ok(Ok(()))) => {}
                AbortAttemptOutcome::Finished(Ok(Err(abort_err))) => {
                    job.aws_attempts += 1;
                    let max_attempts = job.retry_params.max_attempts.clamp(1, 2);
                    if abort_err.is_retryable && job.aws_attempts < max_attempts {
                        let delay = abort_err
                            .retry_after
                            .unwrap_or_else(|| job.retry_params.compute_delay(job.aws_attempts))
                            .min(self.abort_timeout);
                        job.next_attempt_at = Some(tokio::time::Instant::now() + delay);
                        self.requeue_preempted(job, AbortRequeueReason::AwsRetry);
                    } else {
                        warn!(
                            key = %job.key,
                            error = ?abort_err.error,
                            "Failed to abort multipart upload on cancellation."
                        );
                    }
                }
                AbortAttemptOutcome::Finished(Err(_elapsed)) => {
                    warn!(
                        key = %job.key,
                        "Timed out aborting multipart upload on cancellation."
                    );
                }
            }
        }
    }
}

#[derive(Clone, Debug, Default)]
struct AbortTransmitSignal {
    dispatched: Arc<AtomicBool>,
}

impl AbortTransmitSignal {
    fn is_transmitted(&self) -> bool {
        self.dispatched.load(Ordering::Acquire)
    }
}

#[pin_project::pin_project]
struct DispatchTrackingBody {
    #[pin]
    inner: SdkBody,
    dispatched: Arc<AtomicBool>,
}

impl hyper::body::Body for DispatchTrackingBody {
    type Data = Bytes;
    type Error = BoxError;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<hyper::body::Frame<Self::Data>, Self::Error>>> {
        self.dispatched.store(true, Ordering::Release);
        self.project().inner.poll_frame(cx)
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> hyper::body::SizeHint {
        self.inner.size_hint()
    }
}

#[derive(Debug)]
struct AbortTransmitTracker {
    signal: AbortTransmitSignal,
}

impl Intercept for AbortTransmitTracker {
    fn name(&self) -> &'static str {
        "AbortMultipartUploadTransmitTracker"
    }

    fn modify_before_transmit(
        &self,
        context: &mut BeforeTransmitInterceptorContextMut<'_>,
        _runtime_components: &RuntimeComponents,
        _cfg: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        let dispatched = Arc::clone(&self.signal.dispatched);
        let body = std::mem::replace(context.request_mut().body_mut(), SdkBody::taken());
        *context.request_mut().body_mut() = body.map_preserve_contents(move |inner| {
            SdkBody::from_body_1_x(DispatchTrackingBody {
                inner,
                dispatched: Arc::clone(&dispatched),
            })
        });
        Ok(())
    }

    fn read_after_transmit(
        &self,
        _context: &BeforeDeserializationInterceptorContextRef<'_>,
        _runtime_components: &RuntimeComponents,
        _cfg: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        self.signal.dispatched.store(true, Ordering::Release);
        Ok(())
    }
}

async fn abort_multipart_upload_once(
    s3_client: &S3Client,
    bucket: &str,
    key: &str,
    upload_id: &str,
    transmit_signal: AbortTransmitSignal,
) -> Result<(), AbortAttemptError> {
    let op = s3_client
        .abort_multipart_upload()
        .bucket(bucket.to_string())
        .key(key)
        .upload_id(upload_id)
        .customize()
        .interceptor(AbortTransmitTracker {
            signal: transmit_signal,
        });
    match op.send().await {
        Ok(_) => Ok(()),
        Err(error) => {
            let is_retryable = error.is_retryable();
            let retry_after = error.retry_after();
            Err(AbortAttemptError {
                error: error.into(),
                retry_after,
                is_retryable,
            })
        }
    }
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
        abort_slot: AbortSlotReservation,
    ) -> StorageResult<()> {
        let upload_id = self.create_multipart_upload(key).await?;
        let mut abort_guard = MultipartUploadAbortGuard::new(
            self.s3_client.clone(),
            self.bucket.clone(),
            key.to_string(),
            upload_id.0.clone(),
            self.retry_params,
            abort_slot,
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
        let _permit = REQUEST_COORDINATOR.acquire_foreground().await;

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
        let _permit = REQUEST_COORDINATOR.acquire_foreground().await;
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
        let key = self.key(path);
        let total_len = payload.len();
        let part_num_bytes = self.multipart_policy.part_num_bytes(total_len);
        let is_multipart = !(self.disable_multipart_upload || part_num_bytes >= total_len);
        let abort_slot = if is_multipart {
            Some(MULTIPART_ABORT_DISPATCHER.reserve_slot().await)
        } else {
            None
        };
        let _permit = REQUEST_COORDINATOR.acquire_foreground().await;
        let put_result = match abort_slot {
            None => self.put_single_part(&key, payload, total_len).await,
            Some(abort_slot) => {
                self.put_multipart(&key, payload, part_num_bytes, total_len, abort_slot)
                    .await
            }
        };
        if put_result.is_err() {
            crate::metrics::OBJECT_STORAGE_PUT_ERRORS_TOTAL.inc();
        }
        put_result
    }

    #[instrument(name = "storage.s3.copy_to", level = "debug", skip(self, output))]
    async fn copy_to(&self, path: &Path, output: &mut dyn SendableAsync) -> StorageResult<()> {
        let _permit = REQUEST_COORDINATOR.acquire_foreground().await;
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
        let _permit = REQUEST_COORDINATOR.acquire_foreground().await;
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

                    let _permit = REQUEST_COORDINATOR.acquire_foreground().await;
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
        let _permit = REQUEST_COORDINATOR.acquire_foreground().await;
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
        let permit = REQUEST_COORDINATOR.acquire_foreground().await;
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
        let _permit = REQUEST_COORDINATOR.acquire_foreground().await;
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
        let _permit = REQUEST_COORDINATOR.acquire_foreground().await;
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
        let coordinator = Arc::new(S3RequestCoordinator::new(1));
        let dispatcher = MultipartAbortDispatcher::new(
            Arc::clone(&coordinator),
            1,
            8,
            std::time::Duration::from_secs(5),
        );
        let held_request_permit = Arc::clone(&coordinator.request_semaphore)
            .acquire_owned()
            .await
            .unwrap();

        let slot = dispatcher.reserve_slot().await;
        dispatcher.enqueue(
            &tokio::runtime::Handle::current(),
            PendingMultipartAbort {
                s3_client: storage.s3_client.clone(),
                bucket: storage.bucket.clone(),
                key: "queued-key".to_string(),
                upload_id: "upload-1".to_string(),
                retry_params: storage.retry_params,
                preempt_attempts: 0,
                aws_attempts: 0,
                next_attempt_at: None,
                untransmitted_preempt_attempts: 0,
                shortened_preempt_attempts: 0,
                deferred_turns: 0,
                deadline: None,
                _abort_slot: slot,
            },
        );

        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        assert_eq!(
            client.actual_requests().count(),
            0,
            "abort must wait for request semaphore permit instead of bypassing concurrency limit"
        );

        drop(held_request_permit);
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while client.actual_requests().count() < 1 {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("abort should execute once permit is released");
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
        let coordinator = Arc::new(S3RequestCoordinator::new(1));
        let abort_timeout = std::time::Duration::from_millis(50);
        let dispatcher =
            MultipartAbortDispatcher::new(Arc::clone(&coordinator), 1, 8, abort_timeout);
        let held_request_permit = Arc::clone(&coordinator.request_semaphore)
            .acquire_owned()
            .await
            .unwrap();

        let slot = dispatcher.reserve_slot().await;
        dispatcher.enqueue(
            &tokio::runtime::Handle::current(),
            PendingMultipartAbort {
                s3_client: storage.s3_client.clone(),
                bucket: storage.bucket.clone(),
                key: "burst-key".to_string(),
                upload_id: "upload-2".to_string(),
                retry_params: storage.retry_params,
                preempt_attempts: 0,
                aws_attempts: 0,
                next_attempt_at: None,
                untransmitted_preempt_attempts: 0,
                shortened_preempt_attempts: 0,
                deferred_turns: 0,
                deadline: None,
                _abort_slot: slot,
            },
        );

        // Wait longer than `abort_timeout` before the request permit frees up.
        tokio::time::advance(std::time::Duration::from_millis(120)).await;
        tokio::task::yield_now().await;
        assert_eq!(client.actual_requests().count(), 0);

        drop(held_request_permit);
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while client.actual_requests().count() < 1 {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("abort should still run after queued permit becomes available");
        let requests = client.actual_requests().collect::<Vec<_>>();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].method(), "DELETE");
        assert!(requests[0].uri().contains("uploadId=upload-2"));
    }

    #[tokio::test]
    async fn test_foreground_request_reclaims_permit_from_stalled_abort_at_concurrency_one() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let abort_started = Arc::new(tokio::sync::Notify::new());
        let (release_tx, release_rx) = tokio::sync::watch::channel(false);
        let server_started = Arc::clone(&abort_started);
        let server_task = tokio::spawn(async move {
            for _ in 0..2 {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                let mut buf = [0u8; 1024];
                let _ = socket.read(&mut buf).await;
                server_started.notify_one();
                let mut rx = release_rx.clone();
                let should_reply = tokio::select! {
                    _ = rx.wait_for(|&released| released) => true,
                    _ = tokio::time::sleep(std::time::Duration::from_secs(10)) => false,
                };
                if should_reply {
                    let _ = socket
                        .write_all(b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                        .await;
                }
            }
        });

        let s3_client = S3Client::from_conf(
            aws_sdk_s3::Config::builder()
                .behavior_version(aws_behavior_version())
                .region(Region::new("us-east-1"))
                .credentials_provider(SharedCredentialsProvider::new(Credentials::for_tests()))
                .endpoint_url(format!("http://{addr}"))
                .force_path_style(true)
                .build(),
        );
        let coordinator = Arc::new(S3RequestCoordinator::new(1));
        let dispatcher = MultipartAbortDispatcher::new(
            Arc::clone(&coordinator),
            1,
            8,
            std::time::Duration::from_secs(30),
        );

        let slot = dispatcher.reserve_slot().await;
        dispatcher.enqueue(
            &tokio::runtime::Handle::current(),
            PendingMultipartAbort {
                s3_client,
                bucket: "bucket".to_string(),
                key: "stalled-abort-key".to_string(),
                upload_id: "upload-stalled".to_string(),
                retry_params: RetryParams::no_retries(),
                preempt_attempts: 0,
                aws_attempts: 0,
                next_attempt_at: None,
                untransmitted_preempt_attempts: 0,
                shortened_preempt_attempts: 0,
                deferred_turns: 0,
                deadline: None,
                _abort_slot: slot,
            },
        );
        tokio::time::timeout(std::time::Duration::from_secs(2), abort_started.notified())
            .await
            .expect("stalled abort should acquire sole permit and start request");

        // A foreground request arrives while the sole permit is held by the stalled abort.
        let fg_permit = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            coordinator.acquire_foreground(),
        )
        .await
        .expect("foreground request should reclaim the sole permit immediately")
        .expect("semaphore should stay open");
        assert_eq!(coordinator.request_semaphore.available_permits(), 0);

        drop(fg_permit);
        // Once the foreground request finishes, allow the retried abort to complete cleanly.
        let _ = release_tx.send(true);
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            loop {
                let is_idle = {
                    let state = dispatcher.state.lock().unwrap();
                    state.queue.is_empty() && state.active_workers == 0
                };
                if is_idle {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("abort worker should finish retried cleanup");
        server_task.abort();
    }

    #[tokio::test]
    async fn test_abort_multipart_queue_bounds_pending_work_on_overflow() {
        let client = StaticReplayClient::new(vec![
            ReplayEvent::new(
                http::Request::builder().body(SdkBody::empty()).unwrap(),
                http::Response::builder()
                    .status(204)
                    .body(SdkBody::empty())
                    .unwrap(),
            ),
            ReplayEvent::new(
                http::Request::builder().body(SdkBody::empty()).unwrap(),
                http::Response::builder()
                    .status(204)
                    .body(SdkBody::empty())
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
        let storage =
            make_s3_storage_with_replay(client.clone(), quickwit_config::ChecksumAlgorithm::Crc32c);
        let coordinator = Arc::new(S3RequestCoordinator::new(1));
        let dispatcher = MultipartAbortDispatcher::new(
            Arc::clone(&coordinator),
            1,
            2,
            std::time::Duration::from_secs(5),
        );
        let held_request_permit = Arc::clone(&coordinator.request_semaphore)
            .acquire_owned()
            .await
            .unwrap();

        let make_job = |idx: usize, slot: AbortSlotReservation| PendingMultipartAbort {
            s3_client: storage.s3_client.clone(),
            bucket: storage.bucket.clone(),
            key: format!("key-{idx}"),
            upload_id: format!("upload-{idx}"),
            retry_params: RetryParams::no_retries(),
            preempt_attempts: 0,
            aws_attempts: 0,
            next_attempt_at: None,
            untransmitted_preempt_attempts: 0,
            shortened_preempt_attempts: 0,
            deferred_turns: 0,
            deadline: None,
            _abort_slot: slot,
        };

        let slot1 = dispatcher.reserve_slot().await;
        dispatcher.enqueue(&tokio::runtime::Handle::current(), make_job(1, slot1));
        // Yield once so worker pops job 1 and blocks on `request_semaphore`.
        tokio::task::yield_now().await;
        let slot2 = dispatcher.reserve_slot().await;
        dispatcher.enqueue(&tokio::runtime::Handle::current(), make_job(2, slot2));

        // Both slots are now occupied (job 1 in flight + job 2 queued), so reserving a 3rd slot
        // applies backpressure until a running abort finishes instead of dropping job 3.
        let mut reserve_third = Box::pin(dispatcher.reserve_slot());
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(20), &mut reserve_third)
                .await
                .is_err(),
            "reserve_slot must backpressure once max_queued slots are occupied"
        );
        {
            let state = dispatcher.state.lock().unwrap();
            assert_eq!(state.queue.len(), 1);
            assert_eq!(state.active_workers, 1);
        }

        drop(held_request_permit);
        let slot3 = tokio::time::timeout(std::time::Duration::from_secs(2), reserve_third)
            .await
            .expect("reserve_slot should unblock once a pending abort finishes");
        dispatcher.enqueue(&tokio::runtime::Handle::current(), make_job(3, slot3));

        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while client.actual_requests().count() < 3 {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("all queued and backpressured aborts should complete without dropping any upload");
    }

    #[tokio::test]
    async fn test_abort_multipart_yield_before_dispatch_preserves_retry_budget() {
        let client = StaticReplayClient::new(vec![ReplayEvent::new(
            http::Request::builder().body(SdkBody::empty()).unwrap(),
            http::Response::builder()
                .status(204)
                .body(SdkBody::empty())
                .unwrap(),
        )]);
        let storage =
            make_s3_storage_with_replay(client.clone(), quickwit_config::ChecksumAlgorithm::Crc32c);
        let coordinator = Arc::new(S3RequestCoordinator::new(1));
        let dispatcher = MultipartAbortDispatcher::new(
            Arc::clone(&coordinator),
            1,
            4,
            std::time::Duration::from_secs(5),
        );
        let slot = dispatcher.reserve_slot().await;
        dispatcher.enqueue(
            &tokio::runtime::Handle::current(),
            PendingMultipartAbort {
                s3_client: storage.s3_client.clone(),
                bucket: storage.bucket.clone(),
                key: "yield-key".to_string(),
                upload_id: "upload-yield".to_string(),
                retry_params: RetryParams::no_retries(),
                preempt_attempts: MAX_ABORT_PREEMPT_RETRIES,
                aws_attempts: 0,
                next_attempt_at: None,
                untransmitted_preempt_attempts: 0,
                shortened_preempt_attempts: 0,
                deferred_turns: 0,
                deadline: None,
                _abort_slot: slot,
            },
        );
        // Simulate a foreground waiter present at yield-before-dispatch time even with no remaining
        // mid-flight preemption retries.
        coordinator.foreground_waiters_tx.send_modify(|c| *c = 1);
        tokio::task::yield_now().await;
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        assert_eq!(client.actual_requests().count(), 0);

        coordinator.foreground_waiters_tx.send_modify(|c| *c = 0);
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while client.actual_requests().count() < 1 {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("yielding before dispatch must not exhaust the abort retry budget");
    }

    #[test]
    fn test_abort_multipart_reclaims_worker_slot_on_runtime_shutdown() {
        let client = StaticReplayClient::new(vec![ReplayEvent::new(
            http::Request::builder().body(SdkBody::empty()).unwrap(),
            http::Response::builder()
                .status(204)
                .body(SdkBody::empty())
                .unwrap(),
        )]);
        let storage =
            make_s3_storage_with_replay(client.clone(), quickwit_config::ChecksumAlgorithm::Crc32c);
        let coordinator = Arc::new(S3RequestCoordinator::new(1));
        let dispatcher = Arc::new(MultipartAbortDispatcher::new(
            Arc::clone(&coordinator),
            1,
            4,
            std::time::Duration::from_secs(5),
        ));

        let temp_runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let held_request_permit = temp_runtime
            .block_on(Arc::clone(&coordinator.request_semaphore).acquire_owned())
            .unwrap();
        let slot = temp_runtime.block_on(dispatcher.reserve_slot());
        dispatcher.enqueue(
            temp_runtime.handle(),
            PendingMultipartAbort {
                s3_client: storage.s3_client.clone(),
                bucket: storage.bucket.clone(),
                key: "shutdown-key".to_string(),
                upload_id: "upload-shutdown".to_string(),
                retry_params: RetryParams::no_retries(),
                preempt_attempts: 0,
                aws_attempts: 0,
                next_attempt_at: None,
                untransmitted_preempt_attempts: 0,
                shortened_preempt_attempts: 0,
                deferred_turns: 0,
                deadline: None,
                _abort_slot: slot,
            },
        );
        // Let the temporary runtime poll the worker until it pops the job and blocks on permit.
        temp_runtime.block_on(async {
            tokio::task::yield_now().await;
        });
        drop(temp_runtime);

        {
            let state = dispatcher.state.lock().unwrap();
            assert_eq!(
                state.active_workers, 0,
                "worker slot must be reclaimed when its runtime shuts down"
            );
            assert_eq!(
                state.queue.len(),
                1,
                "unfinished abort job must be re-queued when its runtime shuts down"
            );
        }

        drop(held_request_permit);
        let recovery_runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        recovery_runtime.block_on(async {
            dispatcher.ensure_workers(&tokio::runtime::Handle::current());
            tokio::time::timeout(std::time::Duration::from_secs(2), async {
                while client.actual_requests().count() < 1 {
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            })
            .await
            .expect(
                "live runtime must resume and drain re-queued abort after prior runtime shutdown",
            );
        });
    }

    #[test]
    fn test_abort_multipart_enqueue_on_shutdown_runtime_does_not_deadlock() {
        let client = StaticReplayClient::new(Vec::new());
        let storage =
            make_s3_storage_with_replay(client, quickwit_config::ChecksumAlgorithm::Crc32c);
        let coordinator = Arc::new(S3RequestCoordinator::new(1));
        let dispatcher =
            MultipartAbortDispatcher::new(coordinator, 1, 4, std::time::Duration::from_secs(5));

        let temp_runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let slot = temp_runtime.block_on(dispatcher.reserve_slot());
        let closed_handle = temp_runtime.handle().clone();
        drop(temp_runtime);

        // Enqueuing against a shut-down runtime handle drops the worker future synchronously on
        // `handle.spawn`; worker slot reservation must not hold the mutex across `spawn`.
        dispatcher.enqueue(
            &closed_handle,
            PendingMultipartAbort {
                s3_client: storage.s3_client.clone(),
                bucket: storage.bucket.clone(),
                key: "closed-rt-key".to_string(),
                upload_id: "upload-closed-rt".to_string(),
                retry_params: RetryParams::no_retries(),
                preempt_attempts: 0,
                aws_attempts: 0,
                next_attempt_at: None,
                untransmitted_preempt_attempts: 0,
                shortened_preempt_attempts: 0,
                deferred_turns: 0,
                deadline: None,
                _abort_slot: slot,
            },
        );

        let state = dispatcher.state.lock().unwrap();
        assert_eq!(state.active_workers, 0);
        assert_eq!(state.queue.len(), 1);
    }

    #[test]
    fn test_abort_multipart_retires_worker_atomically_with_empty_queue() {
        let coordinator = Arc::new(S3RequestCoordinator::new(1));
        let dispatcher =
            MultipartAbortDispatcher::new(coordinator, 1, 4, std::time::Duration::from_secs(5));
        {
            let mut state = dispatcher.state.lock().unwrap();
            assert_eq!(dispatcher.reserve_worker_slots(&mut state), 0);
            state.active_workers = 1;
        }
        let mut slot_guard = WorkerSlotGuard {
            state: Arc::clone(&dispatcher.state),
            worker_released_tx: dispatcher.worker_released_tx.clone(),
            active: true,
        };
        assert!(dispatcher.pop_next_or_retire(&mut slot_guard).is_none());
        assert!(!slot_guard.active);
        assert_eq!(dispatcher.state.lock().unwrap().active_workers, 0);
        drop(slot_guard);
        assert_eq!(dispatcher.state.lock().unwrap().active_workers, 0);
    }

    #[tokio::test]
    async fn test_abort_multipart_full_queue_makes_progress_under_foreground_waiters() {
        let client = StaticReplayClient::new(vec![ReplayEvent::new(
            http::Request::builder().body(SdkBody::empty()).unwrap(),
            http::Response::builder()
                .status(204)
                .body(SdkBody::empty())
                .unwrap(),
        )]);
        let storage =
            make_s3_storage_with_replay(client.clone(), quickwit_config::ChecksumAlgorithm::Crc32c);
        let coordinator = Arc::new(S3RequestCoordinator::new(1));
        let dispatcher = MultipartAbortDispatcher::new(
            Arc::clone(&coordinator),
            1,
            1,
            std::time::Duration::from_secs(5),
        );

        coordinator.foreground_waiters_tx.send_modify(|c| *c = 1);
        let slot1 = dispatcher.reserve_slot().await;
        dispatcher.enqueue(
            &tokio::runtime::Handle::current(),
            PendingMultipartAbort {
                s3_client: storage.s3_client.clone(),
                bucket: storage.bucket.clone(),
                key: "full-queue-key".to_string(),
                upload_id: "upload-full-queue".to_string(),
                retry_params: RetryParams::no_retries(),
                preempt_attempts: 0,
                aws_attempts: 0,
                next_attempt_at: None,
                untransmitted_preempt_attempts: 0,
                shortened_preempt_attempts: 0,
                deferred_turns: 0,
                deadline: None,
                _abort_slot: slot1,
            },
        );

        // While no new upload is blocked on the abort queue, foreground waiters hold off cleanup.
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        assert_eq!(client.actual_requests().count(), 0);

        // Once the full abort queue blocks a new multipart reservation, cleanup gets a turn and
        // frees the slot even while foreground waiters remain non-zero.
        let slot2 =
            tokio::time::timeout(std::time::Duration::from_secs(2), dispatcher.reserve_slot())
                .await
                .expect(
                    "full abort queue must make progress when a new multipart upload waits for a \
                     slot",
                );
        drop(slot2);
        assert_eq!(client.actual_requests().count(), 1);
    }

    #[tokio::test]
    async fn test_abort_multipart_full_queue_still_preempts_stalled_abort_after_grace() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let abort_started = Arc::new(tokio::sync::Notify::new());
        let (release_tx, release_rx) = tokio::sync::watch::channel(false);
        let server_started = Arc::clone(&abort_started);
        let server_task = tokio::spawn(async move {
            for _ in 0..2 {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                let mut buf = [0u8; 1024];
                let _ = socket.read(&mut buf).await;
                server_started.notify_one();
                let mut rx = release_rx.clone();
                let should_reply = tokio::select! {
                    _ = rx.wait_for(|&released| released) => true,
                    _ = tokio::time::sleep(std::time::Duration::from_secs(10)) => false,
                };
                if should_reply {
                    let _ = socket
                        .write_all(b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                        .await;
                }
            }
        });

        let s3_client = S3Client::from_conf(
            aws_sdk_s3::Config::builder()
                .behavior_version(aws_behavior_version())
                .region(Region::new("us-east-1"))
                .credentials_provider(SharedCredentialsProvider::new(Credentials::for_tests()))
                .endpoint_url(format!("http://{addr}"))
                .force_path_style(true)
                .build(),
        );
        let coordinator = Arc::new(S3RequestCoordinator::new(1));
        let mut dispatcher = MultipartAbortDispatcher::new(
            Arc::clone(&coordinator),
            1,
            1,
            std::time::Duration::from_secs(5),
        );
        dispatcher.pressure_preempt_grace = std::time::Duration::from_millis(40);
        let dispatcher = Arc::new(dispatcher);

        let held_permit = Arc::clone(&coordinator.request_semaphore)
            .acquire_owned()
            .await
            .unwrap();
        let slot1 = dispatcher.reserve_slot().await;
        dispatcher.enqueue(
            &tokio::runtime::Handle::current(),
            PendingMultipartAbort {
                s3_client,
                bucket: "bucket".to_string(),
                key: "stalled-pressure-key".to_string(),
                upload_id: "upload-stalled-pressure".to_string(),
                retry_params: RetryParams::no_retries(),
                preempt_attempts: 0,
                aws_attempts: 0,
                next_attempt_at: None,
                untransmitted_preempt_attempts: 0,
                shortened_preempt_attempts: 0,
                deferred_turns: 0,
                deadline: None,
                _abort_slot: slot1,
            },
        );

        // Occupy the reservation queue before the abort attempt begins so `run_worker` enters
        // `pressure_preempt_grace` (`preempt_armed == false`).
        let pressure_dispatcher = Arc::clone(&dispatcher);
        let waiter_task = tokio::spawn(async move { pressure_dispatcher.reserve_slot().await });
        while !dispatcher.has_reservation_waiters() {
            tokio::task::yield_now().await;
        }

        drop(held_permit);
        tokio::time::timeout(std::time::Duration::from_secs(2), abort_started.notified())
            .await
            .expect("stalled abort should start");

        let fg_permit = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            coordinator.acquire_foreground(),
        )
        .await
        .expect("stalled abort must still be preempted once pressure grace elapses")
        .expect("semaphore should stay open");
        drop(fg_permit);

        let _ = release_tx.send(true);
        let slot2 = tokio::time::timeout(std::time::Duration::from_secs(2), waiter_task)
            .await
            .expect("waiter should obtain slot once abort completes")
            .unwrap();
        drop(slot2);
        server_task.abort();
    }

    #[test]
    fn test_abort_multipart_wakes_reservation_waiter_when_spawn_fails() {
        let client = StaticReplayClient::new(vec![ReplayEvent::new(
            http::Request::builder().body(SdkBody::empty()).unwrap(),
            http::Response::builder()
                .status(204)
                .body(SdkBody::empty())
                .unwrap(),
        )]);
        let storage =
            make_s3_storage_with_replay(client.clone(), quickwit_config::ChecksumAlgorithm::Crc32c);
        let coordinator = Arc::new(S3RequestCoordinator::new(1));
        let dispatcher = Arc::new(MultipartAbortDispatcher::new(
            Arc::clone(&coordinator),
            1,
            1,
            std::time::Duration::from_secs(5),
        ));

        let closed_runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let closed_handle = closed_runtime.handle().clone();
        drop(closed_runtime);

        let live_runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        live_runtime.block_on(async {
            let slot1 = dispatcher.reserve_slot().await;
            let waiter_dispatcher = Arc::clone(&dispatcher);
            let waiter_task = tokio::spawn(async move { waiter_dispatcher.reserve_slot().await });
            while !dispatcher.has_reservation_waiters() {
                tokio::task::yield_now().await;
            }

            // Enqueuing onto a closed runtime fails `handle.spawn`, dropping `WorkerSlotGuard`
            // while the live waiter is blocked in `reserve_slot`; the waiter must wake and restart
            // work.
            dispatcher.enqueue(
                &closed_handle,
                PendingMultipartAbort {
                    s3_client: storage.s3_client.clone(),
                    bucket: storage.bucket.clone(),
                    key: "wake-waiter-key".to_string(),
                    upload_id: "upload-wake".to_string(),
                    retry_params: RetryParams::no_retries(),
                    preempt_attempts: 0,
                    aws_attempts: 0,
                    next_attempt_at: None,
                    untransmitted_preempt_attempts: 0,
                    shortened_preempt_attempts: 0,
                    deferred_turns: 0,
                    deadline: None,
                    _abort_slot: slot1,
                },
            );

            let slot2 = tokio::time::timeout(std::time::Duration::from_secs(2), waiter_task)
                .await
                .expect("reservation waiter must wake and restart worker when spawn fails")
                .unwrap();
            drop(slot2);
            assert_eq!(client.actual_requests().count(), 1);
        });
    }

    #[tokio::test]
    async fn test_abort_multipart_ends_pressure_grace_when_last_waiter_leaves() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let abort_started = Arc::new(tokio::sync::Notify::new());
        let server_started = Arc::clone(&abort_started);
        let server_task = tokio::spawn(async move {
            let Ok((mut socket, _)) = listener.accept().await else {
                return;
            };
            let mut buf = [0u8; 1024];
            let _ = socket.read(&mut buf).await;
            server_started.notify_one();
            tokio::time::sleep(std::time::Duration::from_secs(10)).await;
            let _ = socket
                .write_all(
                    b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .await;
        });

        let s3_client = S3Client::from_conf(
            aws_sdk_s3::Config::builder()
                .behavior_version(aws_behavior_version())
                .region(Region::new("us-east-1"))
                .credentials_provider(SharedCredentialsProvider::new(Credentials::for_tests()))
                .endpoint_url(format!("http://{addr}"))
                .force_path_style(true)
                .build(),
        );
        let coordinator = Arc::new(S3RequestCoordinator::new(1));
        let mut dispatcher = MultipartAbortDispatcher::new(
            Arc::clone(&coordinator),
            1,
            1,
            std::time::Duration::from_secs(10),
        );
        dispatcher.pressure_preempt_grace = std::time::Duration::from_secs(5);
        let dispatcher = Arc::new(dispatcher);

        let held_permit = Arc::clone(&coordinator.request_semaphore)
            .acquire_owned()
            .await
            .unwrap();
        let slot1 = dispatcher.reserve_slot().await;
        dispatcher.enqueue(
            &tokio::runtime::Handle::current(),
            PendingMultipartAbort {
                s3_client,
                bucket: "bucket".to_string(),
                key: "waiter-leaves-key".to_string(),
                upload_id: "upload-waiter-leaves".to_string(),
                retry_params: RetryParams::no_retries(),
                preempt_attempts: 0,
                aws_attempts: 0,
                next_attempt_at: None,
                untransmitted_preempt_attempts: 0,
                shortened_preempt_attempts: 0,
                deferred_turns: 0,
                deadline: None,
                _abort_slot: slot1,
            },
        );
        let waiter_dispatcher = Arc::clone(&dispatcher);
        let waiter_task = tokio::spawn(async move { waiter_dispatcher.reserve_slot().await });
        while !dispatcher.has_reservation_waiters() {
            tokio::task::yield_now().await;
        }
        drop(held_permit);
        tokio::time::timeout(std::time::Duration::from_secs(2), abort_started.notified())
            .await
            .expect("stalled abort should start under reservation pressure");

        let fg_task = tokio::spawn({
            let coordinator = Arc::clone(&coordinator);
            async move {
                let _permit = coordinator.acquire_foreground().await.unwrap();
            }
        });
        while !coordinator.has_foreground_waiters() {
            tokio::task::yield_now().await;
        }
        // Cancel the reservation waiter before the 5s grace expires; foreground must preempt right
        // away.
        waiter_task.abort();
        let _ = waiter_task.await;
        tokio::time::timeout(std::time::Duration::from_millis(500), fg_task)
            .await
            .expect("foreground must preempt promptly once last reservation waiter leaves")
            .unwrap();
        server_task.abort();
    }

    #[tokio::test]
    async fn test_abort_multipart_bounds_cumulative_pressure_grace_for_foreground() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let abort_started = Arc::new(tokio::sync::Notify::new());
        let server_started = Arc::clone(&abort_started);
        let server_task = tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                let started = Arc::clone(&server_started);
                tokio::spawn(async move {
                    let mut buf = [0u8; 1024];
                    let _ = socket.read(&mut buf).await;
                    started.notify_one();
                    tokio::time::sleep(std::time::Duration::from_secs(10)).await;
                    let _ = socket
                        .write_all(
                            b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        )
                        .await;
                });
            }
        });

        let s3_client = S3Client::from_conf(
            aws_sdk_s3::Config::builder()
                .behavior_version(aws_behavior_version())
                .region(Region::new("us-east-1"))
                .credentials_provider(SharedCredentialsProvider::new(Credentials::for_tests()))
                .endpoint_url(format!("http://{addr}"))
                .force_path_style(true)
                .build(),
        );
        let coordinator = Arc::new(S3RequestCoordinator::new(1));
        let mut dispatcher = MultipartAbortDispatcher::new(
            Arc::clone(&coordinator),
            4,
            4,
            std::time::Duration::from_secs(10),
        );
        dispatcher.pressure_preempt_grace = std::time::Duration::from_millis(80);
        let dispatcher = Arc::new(dispatcher);

        let held_permit = Arc::clone(&coordinator.request_semaphore)
            .acquire_owned()
            .await
            .unwrap();
        for idx in 0..4 {
            let slot = dispatcher.reserve_slot().await;
            dispatcher.enqueue(
                &tokio::runtime::Handle::current(),
                PendingMultipartAbort {
                    s3_client: s3_client.clone(),
                    bucket: "bucket".to_string(),
                    key: format!("cumulative-{idx}"),
                    upload_id: format!("upload-cum-{idx}"),
                    retry_params: RetryParams::no_retries(),
                    preempt_attempts: 0,
                    aws_attempts: 0,
                    next_attempt_at: None,
                    untransmitted_preempt_attempts: 0,
                    shortened_preempt_attempts: 0,
                    deferred_turns: 0,
                    deadline: None,
                    _abort_slot: slot,
                },
            );
        }
        let waiter_dispatcher = Arc::clone(&dispatcher);
        let waiter_task = tokio::spawn(async move { waiter_dispatcher.reserve_slot().await });
        while !dispatcher.has_reservation_waiters() {
            tokio::task::yield_now().await;
        }
        drop(held_permit);
        tokio::time::timeout(std::time::Duration::from_secs(2), abort_started.notified())
            .await
            .expect("first stalled abort should start");

        // Foreground request must win after the single shared grace window even with 4 stalled
        // jobs.
        let fg_permit = tokio::time::timeout(
            std::time::Duration::from_millis(250),
            coordinator.acquire_foreground(),
        )
        .await
        .expect("cumulative grace across queued aborts must stay bounded")
        .expect("semaphore should stay open");
        drop(fg_permit);
        waiter_task.abort();
        server_task.abort();
    }

    #[tokio::test]
    async fn test_abort_multipart_preserves_retry_after_without_holding_permit() {
        let client = StaticReplayClient::new(vec![
            ReplayEvent::new(
                http::Request::builder().body(SdkBody::empty()).unwrap(),
                http::Response::builder()
                    .status(503)
                    .header("retry-after", "1")
                    .body(SdkBody::empty())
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
        let storage =
            make_s3_storage_with_replay(client.clone(), quickwit_config::ChecksumAlgorithm::Crc32c);
        let coordinator = Arc::new(S3RequestCoordinator::new(1));
        let mut dispatcher = MultipartAbortDispatcher::new(
            Arc::clone(&coordinator),
            1,
            4,
            std::time::Duration::from_secs(5),
        );
        dispatcher.pressure_preempt_grace = std::time::Duration::from_millis(50);

        let slot = dispatcher.reserve_slot().await;
        dispatcher.enqueue(
            &tokio::runtime::Handle::current(),
            PendingMultipartAbort {
                s3_client: storage.s3_client.clone(),
                bucket: storage.bucket.clone(),
                key: "retry-after-key".to_string(),
                upload_id: "upload-retry-after".to_string(),
                retry_params: RetryParams::standard(),
                preempt_attempts: 0,
                aws_attempts: 0,
                next_attempt_at: None,
                untransmitted_preempt_attempts: 0,
                shortened_preempt_attempts: 0,
                deferred_turns: 0,
                deadline: None,
                _abort_slot: slot,
            },
        );

        // Wait for attempt 1 (503 with Retry-After: 1s).
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while client.actual_requests().count() < 1 {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("first abort attempt should fire");

        // During the 1s Retry-After delay, the worker must not hold the sole request permit.
        let fg_permit = tokio::time::timeout(
            std::time::Duration::from_millis(200),
            coordinator.acquire_foreground(),
        )
        .await
        .expect("retry-after sleep must not hold the sole S3 request permit")
        .expect("semaphore should stay open");
        drop(fg_permit);

        // Attempt 2 must run after the Retry-After delay and succeed.
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            while client.actual_requests().count() < 2 {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("second abort attempt should complete after retry-after delay");
    }

    #[tokio::test]
    async fn test_abort_multipart_preemption_before_dispatch_preserves_retry_budget() {
        #[derive(Debug)]
        struct BlockingCredentialsProvider {
            started: Arc<tokio::sync::Notify>,
            gate: tokio::sync::watch::Receiver<bool>,
        }

        impl aws_credential_types::provider::ProvideCredentials for BlockingCredentialsProvider {
            fn provide_credentials<'a>(
                &'a self,
            ) -> aws_credential_types::provider::future::ProvideCredentials<'a>
            where Self: 'a {
                let started = Arc::clone(&self.started);
                let mut gate = self.gate.clone();
                aws_credential_types::provider::future::ProvideCredentials::new(async move {
                    started.notify_one();
                    let _ = gate.wait_for(|&allowed| allowed).await;
                    Ok(Credentials::for_tests())
                })
            }
        }

        let client = StaticReplayClient::new(vec![ReplayEvent::new(
            http::Request::builder().body(SdkBody::empty()).unwrap(),
            http::Response::builder()
                .status(204)
                .body(SdkBody::empty())
                .unwrap(),
        )]);
        let cred_started = Arc::new(tokio::sync::Notify::new());
        let (cred_tx, cred_rx) = tokio::sync::watch::channel(false);
        let s3_client = S3Client::from_conf(
            aws_sdk_s3::Config::builder()
                .behavior_version(aws_behavior_version())
                .region(Region::new("us-east-1"))
                .credentials_provider(SharedCredentialsProvider::new(
                    BlockingCredentialsProvider {
                        started: Arc::clone(&cred_started),
                        gate: cred_rx,
                    },
                ))
                .http_client(client.clone())
                .force_path_style(true)
                .build(),
        );
        let coordinator = Arc::new(S3RequestCoordinator::new(1));
        let dispatcher = MultipartAbortDispatcher::new(
            Arc::clone(&coordinator),
            1,
            4,
            std::time::Duration::from_secs(5),
        );
        let slot = dispatcher.reserve_slot().await;
        dispatcher.enqueue(
            &tokio::runtime::Handle::current(),
            PendingMultipartAbort {
                s3_client,
                bucket: "bucket".to_string(),
                key: "cred-preempt-key".to_string(),
                upload_id: "upload-cred-preempt".to_string(),
                retry_params: RetryParams::no_retries(),
                preempt_attempts: MAX_ABORT_PREEMPT_RETRIES,
                aws_attempts: 0,
                next_attempt_at: None,
                untransmitted_preempt_attempts: 0,
                shortened_preempt_attempts: 0,
                deferred_turns: 0,
                deadline: None,
                _abort_slot: slot,
            },
        );

        tokio::time::timeout(std::time::Duration::from_secs(2), cred_started.notified())
            .await
            .expect("abort should enter credential resolution");
        let fg_permit = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            coordinator.acquire_foreground(),
        )
        .await
        .expect("foreground should preempt during blocked credential resolution")
        .expect("semaphore should stay open");
        assert_eq!(client.actual_requests().count(), 0);
        let _ = cred_tx.send(true);
        drop(fg_permit);

        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while client.actual_requests().count() < 1 {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("preempting during credential resolution must not exhaust retry budget");
    }

    #[tokio::test]
    async fn test_abort_multipart_full_queue_gets_recurring_cleanup_turns_under_sustained_foreground()
     {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let first_started = Arc::new(tokio::sync::Notify::new());
        let server_first_started = Arc::clone(&first_started);
        let server_task = tokio::spawn(async move {
            // Attempt 1 stalls indefinitely; attempt 2 succeeds.
            if let Ok((mut socket, _)) = listener.accept().await {
                let mut buf = [0u8; 1024];
                let _ = socket.read(&mut buf).await;
                server_first_started.notify_one();
                tokio::spawn(async move {
                    let _keep_open = socket;
                    tokio::time::sleep(std::time::Duration::from_secs(30)).await;
                });
            }
            if let Ok((mut socket, _)) = listener.accept().await {
                let mut buf = [0u8; 1024];
                let _ = socket.read(&mut buf).await;
                let _ = socket
                    .write_all(
                        b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    )
                    .await;
            }
        });

        let s3_client = S3Client::from_conf(
            aws_sdk_s3::Config::builder()
                .behavior_version(aws_behavior_version())
                .region(Region::new("us-east-1"))
                .credentials_provider(SharedCredentialsProvider::new(Credentials::for_tests()))
                .endpoint_url(format!("http://{addr}"))
                .force_path_style(true)
                .build(),
        );
        let coordinator = Arc::new(S3RequestCoordinator::new(1));
        let mut dispatcher = MultipartAbortDispatcher::new(
            Arc::clone(&coordinator),
            1,
            1,
            std::time::Duration::from_secs(5),
        );
        dispatcher.pressure_preempt_grace = std::time::Duration::from_millis(40);
        dispatcher.pressure_preempt_cooldown = std::time::Duration::from_millis(80);
        let dispatcher = Arc::new(dispatcher);

        // Sustained foreground pressure stays non-zero throughout the test.
        coordinator.foreground_waiters_tx.send_modify(|c| *c = 1);
        let slot1 = dispatcher.reserve_slot().await;
        dispatcher.enqueue(
            &tokio::runtime::Handle::current(),
            PendingMultipartAbort {
                s3_client,
                bucket: "bucket".to_string(),
                key: "sustained-fg-key".to_string(),
                upload_id: "upload-sustained-fg".to_string(),
                retry_params: RetryParams::no_retries(),
                preempt_attempts: 0,
                aws_attempts: 0,
                next_attempt_at: None,
                untransmitted_preempt_attempts: 0,
                shortened_preempt_attempts: 0,
                deferred_turns: 0,
                deadline: None,
                _abort_slot: slot1,
            },
        );
        let waiter_dispatcher = Arc::clone(&dispatcher);
        let waiter_task = tokio::spawn(async move { waiter_dispatcher.reserve_slot().await });
        while !dispatcher.has_reservation_waiters() {
            tokio::task::yield_now().await;
        }

        tokio::time::timeout(std::time::Duration::from_secs(2), first_started.notified())
            .await
            .expect("first cleanup turn should start under reservation pressure");
        tokio::time::sleep(std::time::Duration::from_millis(55)).await;
        assert!(
            !waiter_task.is_finished(),
            "cooldown window must yield to foreground after grace expires"
        );

        let slot2 = tokio::time::timeout(std::time::Duration::from_secs(2), waiter_task)
            .await
            .expect(
                "cleanup must get recurring turns after cooldown even while foreground stays busy",
            )
            .unwrap();
        drop(slot2);
        server_task.abort();
    }

    #[tokio::test]
    async fn test_abort_multipart_preemption_during_connect_preserves_retry_budget() {
        use aws_smithy_runtime_api::client::connection::{
            CaptureSmithyConnection, ConnectionMetadata,
        };
        use aws_smithy_runtime_api::client::http::{
            HttpClient, HttpConnector, HttpConnectorFuture, HttpConnectorSettings,
            SharedHttpConnector,
        };
        use aws_smithy_runtime_api::client::orchestrator::{HttpRequest, HttpResponse};
        use aws_smithy_runtime_api::client::runtime_components::RuntimeComponents;
        use aws_smithy_runtime_api::shared::IntoShared;

        #[derive(Clone, Debug)]
        struct BlockingConnectHttpClient {
            connect_started: Arc<tokio::sync::Notify>,
            gate: tokio::sync::watch::Receiver<bool>,
            transmitted_hits: Arc<std::sync::atomic::AtomicUsize>,
        }

        impl HttpConnector for BlockingConnectHttpClient {
            fn call(&self, request: HttpRequest) -> HttpConnectorFuture {
                let connected = Arc::new(AtomicBool::new(false));
                if let Some(capture) = request.extension::<CaptureSmithyConnection>() {
                    let connected_ref = Arc::clone(&connected);
                    capture.set_connection_retriever(move || {
                        connected_ref
                            .load(Ordering::Acquire)
                            .then(|| ConnectionMetadata::builder().build())
                    });
                }
                let connect_started = Arc::clone(&self.connect_started);
                let mut gate = self.gate.clone();
                let transmitted_hits = Arc::clone(&self.transmitted_hits);
                HttpConnectorFuture::new(async move {
                    connect_started.notify_one();
                    let _ = gate.wait_for(|&allowed| allowed).await;
                    connected.store(true, Ordering::Release);
                    transmitted_hits.fetch_add(1, Ordering::SeqCst);
                    Ok(HttpResponse::try_from(
                        http::Response::builder()
                            .status(204)
                            .body(SdkBody::empty())
                            .unwrap(),
                    )
                    .unwrap())
                })
            }
        }

        impl HttpClient for BlockingConnectHttpClient {
            fn http_connector(
                &self,
                _settings: &HttpConnectorSettings,
                _components: &RuntimeComponents,
            ) -> SharedHttpConnector {
                self.clone().into_shared()
            }
        }

        let connect_started = Arc::new(tokio::sync::Notify::new());
        let (connect_tx, connect_rx) = tokio::sync::watch::channel(false);
        let transmitted_hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let http_client = BlockingConnectHttpClient {
            connect_started: Arc::clone(&connect_started),
            gate: connect_rx,
            transmitted_hits: Arc::clone(&transmitted_hits),
        };

        let s3_client = S3Client::from_conf(
            aws_sdk_s3::Config::builder()
                .behavior_version(aws_behavior_version())
                .region(Region::new("us-east-1"))
                .credentials_provider(SharedCredentialsProvider::new(Credentials::for_tests()))
                .http_client(http_client)
                .force_path_style(true)
                .build(),
        );
        let coordinator = Arc::new(S3RequestCoordinator::new(1));
        let dispatcher = MultipartAbortDispatcher::new(
            Arc::clone(&coordinator),
            1,
            4,
            std::time::Duration::from_secs(5),
        );
        let slot = dispatcher.reserve_slot().await;
        dispatcher.enqueue(
            &tokio::runtime::Handle::current(),
            PendingMultipartAbort {
                s3_client,
                bucket: "bucket".to_string(),
                key: "connect-preempt-key".to_string(),
                upload_id: "upload-connect-preempt".to_string(),
                retry_params: RetryParams::no_retries(),
                preempt_attempts: MAX_ABORT_PREEMPT_RETRIES,
                aws_attempts: 0,
                next_attempt_at: None,
                untransmitted_preempt_attempts: 0,
                shortened_preempt_attempts: 0,
                deferred_turns: 0,
                deadline: None,
                _abort_slot: slot,
            },
        );

        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            connect_started.notified(),
        )
        .await
        .expect("abort should enter connection establishment");
        let fg_permit = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            coordinator.acquire_foreground(),
        )
        .await
        .expect("foreground should preempt during blocked connection establishment")
        .expect("semaphore should stay open");
        assert_eq!(transmitted_hits.load(Ordering::SeqCst), 0);
        let _ = connect_tx.send(true);
        drop(fg_permit);

        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while transmitted_hits.load(Ordering::SeqCst) < 1 {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("preempting during connection establishment must not exhaust retry budget");
    }

    #[tokio::test]
    async fn test_abort_multipart_preemption_before_response_preserves_transmitted_budget() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let first_request_received = Arc::new(tokio::sync::Notify::new());
        let server_hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let server_hits_clone = Arc::clone(&server_hits);
        let first_received = Arc::clone(&first_request_received);
        let server_task = tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let mut buf = [0u8; 1024];
                let _ = socket.read(&mut buf).await;
                let hit = server_hits_clone.fetch_add(1, Ordering::SeqCst) + 1;
                if hit == 1 {
                    first_received.notify_one();
                    tokio::spawn(async move {
                        let _keep_open = socket;
                        tokio::time::sleep(std::time::Duration::from_secs(30)).await;
                    });
                } else {
                    let _ = socket
                        .write_all(b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\n\r\n")
                        .await;
                }
            }
        });

        let s3_client = S3Client::from_conf(
            aws_sdk_s3::Config::builder()
                .behavior_version(aws_behavior_version())
                .region(Region::new("us-east-1"))
                .credentials_provider(SharedCredentialsProvider::new(Credentials::for_tests()))
                .endpoint_url(format!("http://{addr}"))
                .force_path_style(true)
                .build(),
        );
        let coordinator = Arc::new(S3RequestCoordinator::new(1));
        let dispatcher = MultipartAbortDispatcher::new(
            Arc::clone(&coordinator),
            1,
            1,
            std::time::Duration::from_secs(5),
        );
        let slot = dispatcher.reserve_slot().await;
        dispatcher.enqueue(
            &tokio::runtime::Handle::current(),
            PendingMultipartAbort {
                s3_client,
                bucket: "bucket".to_string(),
                key: "tx-preempt-key".to_string(),
                upload_id: "upload-tx-preempt".to_string(),
                retry_params: RetryParams::no_retries(),
                preempt_attempts: MAX_ABORT_PREEMPT_RETRIES,
                aws_attempts: 0,
                next_attempt_at: None,
                untransmitted_preempt_attempts: 0,
                shortened_preempt_attempts: 0,
                deferred_turns: 0,
                deadline: None,
                _abort_slot: slot,
            },
        );

        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            first_request_received.notified(),
        )
        .await
        .expect("abort should connect and send HTTP request");
        let fg_permit = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            coordinator.acquire_foreground(),
        )
        .await
        .expect("foreground should preempt abort awaiting response")
        .expect("semaphore should stay open");
        drop(fg_permit);

        // Preempting before a response arrives (even after Hyper checks `is_end_stream`) must
        // charge the untransmitted budget rather than exhausting `MAX_ABORT_PREEMPT_RETRIES`.
        let slot2 =
            tokio::time::timeout(std::time::Duration::from_secs(2), dispatcher.reserve_slot())
                .await
                .expect("retried abort should complete on second attempt and release slot");
        drop(slot2);
        assert_eq!(server_hits.load(Ordering::SeqCst), 2);
        server_task.abort();
    }

    #[tokio::test]
    async fn test_abort_multipart_queue_wait_does_not_exhaust_job_deadline() {
        use aws_smithy_runtime_api::client::http::{
            HttpClient, HttpConnector, HttpConnectorFuture, HttpConnectorSettings,
            SharedHttpConnector,
        };
        use aws_smithy_runtime_api::client::orchestrator::{HttpRequest, HttpResponse};
        use aws_smithy_runtime_api::client::runtime_components::RuntimeComponents;
        use aws_smithy_runtime_api::shared::IntoShared;

        #[derive(Clone, Debug)]
        struct StalledThenRetryClient {
            blocker_delay: Duration,
            blockers_done: Arc<std::sync::atomic::AtomicUsize>,
            job2_attempts: Arc<std::sync::atomic::AtomicUsize>,
        }

        impl HttpConnector for StalledThenRetryClient {
            fn call(&self, request: HttpRequest) -> HttpConnectorFuture {
                let uri = request.uri().to_string();
                let blocker_delay = self.blocker_delay;
                let blockers_done = Arc::clone(&self.blockers_done);
                let job2_attempts = Arc::clone(&self.job2_attempts);
                HttpConnectorFuture::new(async move {
                    if uri.contains("stalled-job") {
                        tokio::time::sleep(blocker_delay).await;
                        blockers_done.fetch_add(1, Ordering::SeqCst);
                        return Ok(HttpResponse::try_from(
                            http::Response::builder()
                                .status(204)
                                .body(SdkBody::empty())
                                .unwrap(),
                        )
                        .unwrap());
                    }
                    let attempt = job2_attempts.fetch_add(1, Ordering::SeqCst) + 1;
                    let status = if attempt == 1 { 503 } else { 204 };
                    Ok(HttpResponse::try_from(
                        http::Response::builder()
                            .status(status)
                            .body(SdkBody::empty())
                            .unwrap(),
                    )
                    .unwrap())
                })
            }
        }

        impl HttpClient for StalledThenRetryClient {
            fn http_connector(
                &self,
                _settings: &HttpConnectorSettings,
                _components: &RuntimeComponents,
            ) -> SharedHttpConnector {
                self.clone().into_shared()
            }
        }

        let blockers_done = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let job2_attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let s3_client = S3Client::from_conf(
            aws_sdk_s3::Config::builder()
                .behavior_version(aws_behavior_version())
                .region(Region::new("us-east-1"))
                .credentials_provider(SharedCredentialsProvider::new(Credentials::for_tests()))
                .retry_config(aws_config::retry::RetryConfig::disabled())
                .http_client(StalledThenRetryClient {
                    // 5 * 50ms = 250ms queue wait > max_job_duration (4 * 60ms = 240ms),
                    // while each individual blocker completes within abort_timeout (60ms).
                    blocker_delay: std::time::Duration::from_millis(50),
                    blockers_done: Arc::clone(&blockers_done),
                    job2_attempts: Arc::clone(&job2_attempts),
                })
                .force_path_style(true)
                .build(),
        );
        let coordinator = Arc::new(S3RequestCoordinator::new(1));
        let dispatcher = MultipartAbortDispatcher::new(
            Arc::clone(&coordinator),
            1,
            6,
            std::time::Duration::from_millis(60),
        );
        let retry_params = RetryParams {
            base_delay: std::time::Duration::from_millis(1),
            max_delay: std::time::Duration::from_millis(5),
            max_attempts: 2,
        };
        for i in 0..5 {
            let slot = dispatcher.reserve_slot().await;
            dispatcher.enqueue(
                &tokio::runtime::Handle::current(),
                PendingMultipartAbort {
                    s3_client: s3_client.clone(),
                    bucket: "bucket".to_string(),
                    key: format!("stalled-job-{i}"),
                    upload_id: format!("upload-stalled-{i}"),
                    retry_params: RetryParams::no_retries(),
                    preempt_attempts: 0,
                    untransmitted_preempt_attempts: 0,
                    shortened_preempt_attempts: 0,
                    deferred_turns: 0,
                    aws_attempts: 0,
                    next_attempt_at: None,
                    deadline: None,
                    _abort_slot: slot,
                },
            );
        }
        let target_slot = dispatcher.reserve_slot().await;
        dispatcher.enqueue(
            &tokio::runtime::Handle::current(),
            PendingMultipartAbort {
                s3_client,
                bucket: "bucket".to_string(),
                key: "queued-retry-job".to_string(),
                upload_id: "upload-queued-retry".to_string(),
                retry_params,
                preempt_attempts: 0,
                untransmitted_preempt_attempts: 0,
                shortened_preempt_attempts: 0,
                deferred_turns: 0,
                aws_attempts: 0,
                next_attempt_at: None,
                deadline: None,
                _abort_slot: target_slot,
            },
        );

        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            let mut held = Vec::new();
            for _ in 0..6 {
                held.push(dispatcher.reserve_slot().await);
            }
        })
        .await
        .expect("all jobs should finish and release slots");
        assert_eq!(blockers_done.load(Ordering::SeqCst), 5);
        assert_eq!(job2_attempts.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn test_abort_multipart_deferred_job_prioritized_and_extends_grace_window() {
        use aws_smithy_runtime_api::client::http::{
            HttpClient, HttpConnector, HttpConnectorFuture, HttpConnectorSettings,
            SharedHttpConnector,
        };
        use aws_smithy_runtime_api::client::orchestrator::{HttpRequest, HttpResponse};
        use aws_smithy_runtime_api::client::runtime_components::RuntimeComponents;
        use aws_smithy_runtime_api::shared::IntoShared;

        #[derive(Clone, Debug)]
        struct PrioritizedOrderClient {
            blocker_release: Arc<tokio::sync::Notify>,
            order: Arc<Mutex<Vec<String>>>,
        }

        impl HttpConnector for PrioritizedOrderClient {
            fn call(&self, request: HttpRequest) -> HttpConnectorFuture {
                let uri = request.uri().to_string();
                let blocker_release = Arc::clone(&self.blocker_release);
                let order = Arc::clone(&self.order);
                HttpConnectorFuture::new(async move {
                    if uri.contains("blocker-key") {
                        blocker_release.notified().await;
                    } else if uri.contains("deferred-key") {
                        order.lock().unwrap().push("deferred".to_string());
                        // Exceeds 1x grace (30ms) so it needs its escalated 3x window (90ms).
                        tokio::time::sleep(std::time::Duration::from_millis(55)).await;
                    } else {
                        order.lock().unwrap().push("fresh".to_string());
                    }
                    Ok(HttpResponse::try_from(
                        http::Response::builder()
                            .status(204)
                            .body(SdkBody::empty())
                            .unwrap(),
                    )
                    .unwrap())
                })
            }
        }

        impl HttpClient for PrioritizedOrderClient {
            fn http_connector(
                &self,
                _settings: &HttpConnectorSettings,
                _components: &RuntimeComponents,
            ) -> SharedHttpConnector {
                self.clone().into_shared()
            }
        }

        let blocker_release = Arc::new(tokio::sync::Notify::new());
        let order = Arc::new(Mutex::new(Vec::new()));
        let s3_client = S3Client::from_conf(
            aws_sdk_s3::Config::builder()
                .behavior_version(aws_behavior_version())
                .region(Region::new("us-east-1"))
                .credentials_provider(SharedCredentialsProvider::new(Credentials::for_tests()))
                .http_client(PrioritizedOrderClient {
                    blocker_release: Arc::clone(&blocker_release),
                    order: Arc::clone(&order),
                })
                .force_path_style(true)
                .build(),
        );
        let coordinator = Arc::new(S3RequestCoordinator::new(1));
        let mut dispatcher = MultipartAbortDispatcher::new(
            Arc::clone(&coordinator),
            1,
            3,
            std::time::Duration::from_millis(300),
        );
        dispatcher.pressure_preempt_grace = std::time::Duration::from_millis(30);
        dispatcher.pressure_preempt_cooldown = std::time::Duration::from_millis(10);

        // Verify an active short window is extended when a deferred job enters it,
        // and reports whether the job received its full turn allowance.
        let t0 = tokio::time::Instant::now();
        let (short_deadline, short_full) = dispatcher.pressure_grace_deadline(t0, 0);
        let (extended_deadline, extended_full) =
            dispatcher.pressure_grace_deadline(t0 + std::time::Duration::from_millis(5), 2);
        assert!(short_full);
        assert!(!extended_full);
        assert!(extended_deadline > short_deadline);
        dispatcher.state.lock().unwrap().pressure_grace = None;

        // Keep foreground waiters and reservation waiters active so grace windows are enforced.
        coordinator.foreground_waiters_tx.send_modify(|c| *c = 1);
        let slot0 = dispatcher.reserve_slot().await;
        dispatcher.enqueue(
            &tokio::runtime::Handle::current(),
            PendingMultipartAbort {
                s3_client: s3_client.clone(),
                bucket: "bucket".to_string(),
                key: "blocker-key".to_string(),
                upload_id: "u0".to_string(),
                retry_params: RetryParams::no_retries(),
                preempt_attempts: 0,
                untransmitted_preempt_attempts: 0,
                shortened_preempt_attempts: 0,
                deferred_turns: 0,
                aws_attempts: 0,
                next_attempt_at: None,
                deadline: None,
                _abort_slot: slot0,
            },
        );
        tokio::task::yield_now().await;

        let slot1 = dispatcher.reserve_slot().await;
        dispatcher.enqueue(
            &tokio::runtime::Handle::current(),
            PendingMultipartAbort {
                s3_client: s3_client.clone(),
                bucket: "bucket".to_string(),
                key: "fresh-key".to_string(),
                upload_id: "u1".to_string(),
                retry_params: RetryParams::no_retries(),
                preempt_attempts: 0,
                untransmitted_preempt_attempts: 0,
                shortened_preempt_attempts: 0,
                deferred_turns: 0,
                aws_attempts: 0,
                next_attempt_at: None,
                deadline: None,
                _abort_slot: slot1,
            },
        );
        let slot2 = dispatcher.reserve_slot().await;
        dispatcher.enqueue(
            &tokio::runtime::Handle::current(),
            PendingMultipartAbort {
                s3_client,
                bucket: "bucket".to_string(),
                key: "deferred-key".to_string(),
                upload_id: "u2".to_string(),
                retry_params: RetryParams::no_retries(),
                preempt_attempts: 0,
                untransmitted_preempt_attempts: 2,
                shortened_preempt_attempts: 0,
                deferred_turns: 2,
                aws_attempts: 0,
                next_attempt_at: None,
                deadline: None,
                _abort_slot: slot2,
            },
        );

        let mut waiters = Vec::new();
        for _ in 0..3 {
            let disp = dispatcher.clone();
            waiters.push(tokio::spawn(async move { disp.reserve_slot().await }));
        }
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            while !dispatcher.has_reservation_waiters() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("reservation waiters should register");

        blocker_release.notify_one();
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            let mut held = Vec::new();
            for w in waiters {
                held.push(w.await.unwrap());
            }
        })
        .await
        .expect("all jobs including deferred job should finish");

        assert_eq!(
            *order.lock().unwrap(),
            vec!["deferred".to_string(), "fresh".to_string()]
        );
    }

    #[tokio::test]
    async fn test_abort_multipart_preemption_after_pool_checkout_before_dispatch_preserves_retry_budget()
     {
        use aws_smithy_runtime_api::client::connection::{
            CaptureSmithyConnection, ConnectionMetadata,
        };
        use aws_smithy_runtime_api::client::http::{
            HttpClient, HttpConnector, HttpConnectorFuture, HttpConnectorSettings,
            SharedHttpConnector,
        };
        use aws_smithy_runtime_api::client::orchestrator::{HttpRequest, HttpResponse};
        use aws_smithy_runtime_api::client::runtime_components::RuntimeComponents;
        use aws_smithy_runtime_api::shared::IntoShared;

        #[derive(Clone, Debug)]
        struct StalePoolCheckoutHttpClient {
            connect_started: Arc<tokio::sync::Notify>,
            gate: tokio::sync::watch::Receiver<bool>,
            completed_hits: Arc<std::sync::atomic::AtomicUsize>,
        }

        impl HttpConnector for StalePoolCheckoutHttpClient {
            fn call(&self, request: HttpRequest) -> HttpConnectorFuture {
                // Simulate Hyper recording a checked-out pooled connection before the request body
                // is dispatched (e.g. stale socket closed before write triggers reconnect).
                if let Some(capture) = request.extension::<CaptureSmithyConnection>() {
                    capture.set_connection_retriever(|| {
                        Some(
                            ConnectionMetadata::builder()
                                .proxied(false)
                                .poison_fn(|| {})
                                .build(),
                        )
                    });
                }
                let connect_started = Arc::clone(&self.connect_started);
                let mut gate = self.gate.clone();
                let completed_hits = Arc::clone(&self.completed_hits);
                HttpConnectorFuture::new(async move {
                    connect_started.notify_one();
                    let _ = gate.wait_for(|&allowed| allowed).await;
                    completed_hits.fetch_add(1, Ordering::SeqCst);
                    Ok(HttpResponse::try_from(
                        http::Response::builder()
                            .status(204)
                            .body(SdkBody::empty())
                            .unwrap(),
                    )
                    .unwrap())
                })
            }
        }

        impl HttpClient for StalePoolCheckoutHttpClient {
            fn http_connector(
                &self,
                _settings: &HttpConnectorSettings,
                _components: &RuntimeComponents,
            ) -> SharedHttpConnector {
                self.clone().into_shared()
            }
        }

        let connect_started = Arc::new(tokio::sync::Notify::new());
        let (connect_tx, connect_rx) = tokio::sync::watch::channel(false);
        let completed_hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let s3_client = S3Client::from_conf(
            aws_sdk_s3::Config::builder()
                .behavior_version(aws_behavior_version())
                .region(Region::new("us-east-1"))
                .credentials_provider(SharedCredentialsProvider::new(Credentials::for_tests()))
                .http_client(StalePoolCheckoutHttpClient {
                    connect_started: Arc::clone(&connect_started),
                    gate: connect_rx,
                    completed_hits: Arc::clone(&completed_hits),
                })
                .force_path_style(true)
                .build(),
        );
        let coordinator = Arc::new(S3RequestCoordinator::new(1));
        let dispatcher = MultipartAbortDispatcher::new(
            Arc::clone(&coordinator),
            1,
            4,
            std::time::Duration::from_secs(5),
        );
        let slot = dispatcher.reserve_slot().await;
        dispatcher.enqueue(
            &tokio::runtime::Handle::current(),
            PendingMultipartAbort {
                s3_client,
                bucket: "bucket".to_string(),
                key: "stale-pool-key".to_string(),
                upload_id: "upload-stale-pool".to_string(),
                retry_params: RetryParams::no_retries(),
                preempt_attempts: MAX_ABORT_PREEMPT_RETRIES,
                untransmitted_preempt_attempts: 0,
                shortened_preempt_attempts: 0,
                deferred_turns: 0,
                aws_attempts: 0,
                next_attempt_at: None,
                deadline: None,
                _abort_slot: slot,
            },
        );

        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            connect_started.notified(),
        )
        .await
        .expect("abort should enter connector call");
        let fg_permit = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            coordinator.acquire_foreground(),
        )
        .await
        .expect("foreground should preempt during reconnect after stale checkout")
        .expect("semaphore should stay open");
        assert_eq!(completed_hits.load(Ordering::SeqCst), 0);
        let _ = connect_tx.send(true);
        drop(fg_permit);

        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while completed_hits.load(Ordering::SeqCst) < 1 {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("stale pooled checkout before dispatch must not exhaust transmitted retry budget");
    }

    #[tokio::test]
    async fn test_abort_multipart_preemption_without_dispatch_bounds_retries() {
        use aws_smithy_runtime_api::client::http::{
            HttpClient, HttpConnector, HttpConnectorFuture, HttpConnectorSettings,
            SharedHttpConnector,
        };
        use aws_smithy_runtime_api::client::orchestrator::HttpRequest;
        use aws_smithy_runtime_api::client::runtime_components::RuntimeComponents;
        use aws_smithy_runtime_api::shared::IntoShared;

        #[derive(Clone, Debug)]
        struct StalledOpaqueHttpClient {
            attempts: Arc<std::sync::atomic::AtomicUsize>,
        }

        impl HttpConnector for StalledOpaqueHttpClient {
            fn call(&self, _request: HttpRequest) -> HttpConnectorFuture {
                self.attempts.fetch_add(1, Ordering::SeqCst);
                HttpConnectorFuture::new(async move {
                    std::future::pending::<()>().await;
                    unreachable!()
                })
            }
        }

        impl HttpClient for StalledOpaqueHttpClient {
            fn http_connector(
                &self,
                _settings: &HttpConnectorSettings,
                _components: &RuntimeComponents,
            ) -> SharedHttpConnector {
                self.clone().into_shared()
            }
        }

        let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let s3_client = S3Client::from_conf(
            aws_sdk_s3::Config::builder()
                .behavior_version(aws_behavior_version())
                .region(Region::new("us-east-1"))
                .credentials_provider(SharedCredentialsProvider::new(Credentials::for_tests()))
                .http_client(StalledOpaqueHttpClient {
                    attempts: Arc::clone(&attempts),
                })
                .force_path_style(true)
                .build(),
        );
        let coordinator = Arc::new(S3RequestCoordinator::new(1));
        let mut dispatcher = MultipartAbortDispatcher::new(
            Arc::clone(&coordinator),
            1,
            1,
            std::time::Duration::from_secs(5),
        );
        dispatcher.pressure_preempt_grace = std::time::Duration::from_millis(10);
        dispatcher.pressure_preempt_cooldown = std::time::Duration::from_millis(5);
        let dispatcher = Arc::new(dispatcher);

        coordinator.foreground_waiters_tx.send_modify(|c| *c = 1);
        let slot1 = dispatcher.reserve_slot().await;
        dispatcher.enqueue(
            &tokio::runtime::Handle::current(),
            PendingMultipartAbort {
                s3_client,
                bucket: "bucket".to_string(),
                key: "opaque-stalled-key".to_string(),
                upload_id: "upload-opaque-stalled".to_string(),
                retry_params: RetryParams::no_retries(),
                preempt_attempts: 0,
                untransmitted_preempt_attempts: 0,
                shortened_preempt_attempts: 0,
                deferred_turns: 0,
                aws_attempts: 0,
                next_attempt_at: None,
                deadline: None,
                _abort_slot: slot1,
            },
        );

        let slot2 =
            tokio::time::timeout(std::time::Duration::from_secs(3), dispatcher.reserve_slot())
                .await
                .expect("repeatedly deferred untransmitted abort must eventually release its slot");
        drop(slot2);
        assert_eq!(
            attempts.load(Ordering::SeqCst),
            usize::from(MAX_ABORT_UNTRANSMITTED_PREEMPT_RETRIES) + 1
        );
    }

    #[tokio::test]
    async fn test_abort_multipart_escalates_grace_for_repeatedly_deferred_aborts() {
        use aws_smithy_runtime_api::client::http::{
            HttpClient, HttpConnector, HttpConnectorFuture, HttpConnectorSettings,
            SharedHttpConnector,
        };
        use aws_smithy_runtime_api::client::orchestrator::{HttpRequest, HttpResponse};
        use aws_smithy_runtime_api::client::runtime_components::RuntimeComponents;
        use aws_smithy_runtime_api::shared::IntoShared;

        #[derive(Clone, Debug)]
        struct SlowConnectHttpClient {
            connect_delay: Duration,
            attempts: Arc<std::sync::atomic::AtomicUsize>,
            completed: Arc<std::sync::atomic::AtomicUsize>,
        }

        impl HttpConnector for SlowConnectHttpClient {
            fn call(&self, _request: HttpRequest) -> HttpConnectorFuture {
                let connect_delay = self.connect_delay;
                self.attempts.fetch_add(1, Ordering::SeqCst);
                let completed = Arc::clone(&self.completed);
                HttpConnectorFuture::new(async move {
                    tokio::time::sleep(connect_delay).await;
                    completed.fetch_add(1, Ordering::SeqCst);
                    Ok(HttpResponse::try_from(
                        http::Response::builder()
                            .status(204)
                            .body(SdkBody::empty())
                            .unwrap(),
                    )
                    .unwrap())
                })
            }
        }

        impl HttpClient for SlowConnectHttpClient {
            fn http_connector(
                &self,
                _settings: &HttpConnectorSettings,
                _components: &RuntimeComponents,
            ) -> SharedHttpConnector {
                self.clone().into_shared()
            }
        }

        let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let completed = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let s3_client = S3Client::from_conf(
            aws_sdk_s3::Config::builder()
                .behavior_version(aws_behavior_version())
                .region(Region::new("us-east-1"))
                .credentials_provider(SharedCredentialsProvider::new(Credentials::for_tests()))
                .http_client(SlowConnectHttpClient {
                    connect_delay: std::time::Duration::from_millis(65),
                    attempts: Arc::clone(&attempts),
                    completed: Arc::clone(&completed),
                })
                .force_path_style(true)
                .build(),
        );
        let coordinator = Arc::new(S3RequestCoordinator::new(1));
        let mut dispatcher = MultipartAbortDispatcher::new(
            Arc::clone(&coordinator),
            1,
            1,
            std::time::Duration::from_millis(500),
        );
        dispatcher.pressure_preempt_grace = std::time::Duration::from_millis(40);
        dispatcher.pressure_preempt_cooldown = std::time::Duration::from_millis(10);
        let dispatcher = Arc::new(dispatcher);

        coordinator.foreground_waiters_tx.send_modify(|c| *c = 1);
        let slot1 = dispatcher.reserve_slot().await;
        dispatcher.enqueue(
            &tokio::runtime::Handle::current(),
            PendingMultipartAbort {
                s3_client,
                bucket: "bucket".to_string(),
                key: "slow-connect-key".to_string(),
                upload_id: "upload-slow-connect".to_string(),
                retry_params: RetryParams::no_retries(),
                preempt_attempts: 0,
                untransmitted_preempt_attempts: 0,
                shortened_preempt_attempts: 0,
                deferred_turns: 0,
                aws_attempts: 0,
                next_attempt_at: None,
                deadline: None,
                _abort_slot: slot1,
            },
        );

        let slot2 =
            tokio::time::timeout(std::time::Duration::from_secs(2), dispatcher.reserve_slot())
                .await
                .expect("escalated grace window must allow slow connect to finish on retry");
        drop(slot2);
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
        assert_eq!(completed.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_abort_multipart_enforces_deadline_while_waiting_for_permit() {
        use aws_smithy_runtime_api::client::http::{
            HttpClient, HttpConnector, HttpConnectorFuture, HttpConnectorSettings,
            SharedHttpConnector,
        };
        use aws_smithy_runtime_api::client::orchestrator::{HttpRequest, HttpResponse};
        use aws_smithy_runtime_api::client::runtime_components::RuntimeComponents;
        use aws_smithy_runtime_api::shared::IntoShared;

        #[derive(Clone, Debug)]
        struct Instant204Client {
            attempts: Arc<std::sync::atomic::AtomicUsize>,
        }

        impl HttpConnector for Instant204Client {
            fn call(&self, _request: HttpRequest) -> HttpConnectorFuture {
                self.attempts.fetch_add(1, Ordering::SeqCst);
                HttpConnectorFuture::new(async move {
                    Ok(HttpResponse::try_from(
                        http::Response::builder()
                            .status(204)
                            .body(SdkBody::empty())
                            .unwrap(),
                    )
                    .unwrap())
                })
            }
        }

        impl HttpClient for Instant204Client {
            fn http_connector(
                &self,
                _settings: &HttpConnectorSettings,
                _components: &RuntimeComponents,
            ) -> SharedHttpConnector {
                self.clone().into_shared()
            }
        }

        let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let s3_client = S3Client::from_conf(
            aws_sdk_s3::Config::builder()
                .behavior_version(aws_behavior_version())
                .region(Region::new("us-east-1"))
                .credentials_provider(SharedCredentialsProvider::new(Credentials::for_tests()))
                .http_client(Instant204Client {
                    attempts: Arc::clone(&attempts),
                })
                .force_path_style(true)
                .build(),
        );
        let coordinator = Arc::new(S3RequestCoordinator::new(1));
        let dispatcher = MultipartAbortDispatcher::new(
            Arc::clone(&coordinator),
            1,
            1,
            std::time::Duration::from_millis(50),
        );
        let fg_permit = coordinator.acquire_foreground().await.unwrap();
        let slot1 = dispatcher.reserve_slot().await;
        dispatcher.enqueue(
            &tokio::runtime::Handle::current(),
            PendingMultipartAbort {
                s3_client,
                bucket: "bucket".to_string(),
                key: "deadline-permit-key".to_string(),
                upload_id: "upload-deadline-permit".to_string(),
                retry_params: RetryParams::no_retries(),
                preempt_attempts: 0,
                untransmitted_preempt_attempts: 0,
                shortened_preempt_attempts: 0,
                deferred_turns: 0,
                aws_attempts: 0,
                next_attempt_at: None,
                deadline: Some(tokio::time::Instant::now() + std::time::Duration::from_millis(40)),
                _abort_slot: slot1,
            },
        );

        let slot2 =
            tokio::time::timeout(std::time::Duration::from_secs(1), dispatcher.reserve_slot())
                .await
                .expect("job blocked on permit wait must retire once deadline expires");
        drop(slot2);
        drop(fg_permit);
        assert_eq!(attempts.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn test_abort_multipart_ready_job_runs_before_delayed_retry() {
        use aws_smithy_runtime_api::client::http::{
            HttpClient, HttpConnector, HttpConnectorFuture, HttpConnectorSettings,
            SharedHttpConnector,
        };
        use aws_smithy_runtime_api::client::orchestrator::{HttpRequest, HttpResponse};
        use aws_smithy_runtime_api::client::runtime_components::RuntimeComponents;
        use aws_smithy_runtime_api::shared::IntoShared;

        #[derive(Clone, Debug)]
        struct OrderClient {
            blocker_release: Arc<tokio::sync::Notify>,
            order: Arc<Mutex<Vec<String>>>,
        }

        impl HttpConnector for OrderClient {
            fn call(&self, request: HttpRequest) -> HttpConnectorFuture {
                let uri = request.uri().to_string();
                let blocker_release = Arc::clone(&self.blocker_release);
                let order = Arc::clone(&self.order);
                HttpConnectorFuture::new(async move {
                    if uri.contains("blocker-key") {
                        blocker_release.notified().await;
                    } else if uri.contains("delayed-key") {
                        order.lock().unwrap().push("delayed".to_string());
                    } else {
                        order.lock().unwrap().push("ready".to_string());
                    }
                    Ok(HttpResponse::try_from(
                        http::Response::builder()
                            .status(204)
                            .body(SdkBody::empty())
                            .unwrap(),
                    )
                    .unwrap())
                })
            }
        }

        impl HttpClient for OrderClient {
            fn http_connector(
                &self,
                _settings: &HttpConnectorSettings,
                _components: &RuntimeComponents,
            ) -> SharedHttpConnector {
                self.clone().into_shared()
            }
        }

        let blocker_release = Arc::new(tokio::sync::Notify::new());
        let order = Arc::new(Mutex::new(Vec::new()));
        let s3_client = S3Client::from_conf(
            aws_sdk_s3::Config::builder()
                .behavior_version(aws_behavior_version())
                .region(Region::new("us-east-1"))
                .credentials_provider(SharedCredentialsProvider::new(Credentials::for_tests()))
                .http_client(OrderClient {
                    blocker_release: Arc::clone(&blocker_release),
                    order: Arc::clone(&order),
                })
                .force_path_style(true)
                .build(),
        );
        let coordinator = Arc::new(S3RequestCoordinator::new(1));
        let dispatcher =
            MultipartAbortDispatcher::new(coordinator, 1, 3, std::time::Duration::from_secs(1));
        let slot0 = dispatcher.reserve_slot().await;
        dispatcher.enqueue(
            &tokio::runtime::Handle::current(),
            PendingMultipartAbort {
                s3_client: s3_client.clone(),
                bucket: "bucket".to_string(),
                key: "blocker-key".to_string(),
                upload_id: "u0".to_string(),
                retry_params: RetryParams::no_retries(),
                preempt_attempts: 0,
                untransmitted_preempt_attempts: 0,
                shortened_preempt_attempts: 0,
                deferred_turns: 0,
                aws_attempts: 0,
                next_attempt_at: None,
                deadline: None,
                _abort_slot: slot0,
            },
        );
        tokio::task::yield_now().await;

        let slot1 = dispatcher.reserve_slot().await;
        dispatcher.enqueue(
            &tokio::runtime::Handle::current(),
            PendingMultipartAbort {
                s3_client: s3_client.clone(),
                bucket: "bucket".to_string(),
                key: "delayed-key".to_string(),
                upload_id: "u1".to_string(),
                retry_params: RetryParams::no_retries(),
                preempt_attempts: 0,
                untransmitted_preempt_attempts: 3,
                shortened_preempt_attempts: 0,
                deferred_turns: 3,
                aws_attempts: 1,
                next_attempt_at: Some(
                    tokio::time::Instant::now() + std::time::Duration::from_millis(120),
                ),
                deadline: None,
                _abort_slot: slot1,
            },
        );
        let slot2 = dispatcher.reserve_slot().await;
        dispatcher.enqueue(
            &tokio::runtime::Handle::current(),
            PendingMultipartAbort {
                s3_client,
                bucket: "bucket".to_string(),
                key: "ready-key".to_string(),
                upload_id: "u2".to_string(),
                retry_params: RetryParams::no_retries(),
                preempt_attempts: 0,
                untransmitted_preempt_attempts: 0,
                shortened_preempt_attempts: 0,
                deferred_turns: 0,
                aws_attempts: 0,
                next_attempt_at: None,
                deadline: None,
                _abort_slot: slot2,
            },
        );

        blocker_release.notify_one();
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            let mut held = Vec::new();
            for _ in 0..3 {
                held.push(dispatcher.reserve_slot().await);
            }
        })
        .await
        .expect("all jobs should finish");
        assert_eq!(
            *order.lock().unwrap(),
            vec!["ready".to_string(), "delayed".to_string()]
        );
    }

    #[tokio::test]
    async fn test_abort_multipart_late_inherited_window_preserves_untransmitted_budget() {
        use aws_smithy_runtime_api::client::http::{
            HttpClient, HttpConnector, HttpConnectorFuture, HttpConnectorSettings,
            SharedHttpConnector,
        };
        use aws_smithy_runtime_api::client::orchestrator::{HttpRequest, HttpResponse};
        use aws_smithy_runtime_api::client::runtime_components::RuntimeComponents;
        use aws_smithy_runtime_api::shared::IntoShared;

        #[derive(Clone, Debug)]
        struct SlowFirstClient {
            attempts: Arc<std::sync::atomic::AtomicUsize>,
            completed: Arc<std::sync::atomic::AtomicUsize>,
        }

        impl HttpConnector for SlowFirstClient {
            fn call(&self, _request: HttpRequest) -> HttpConnectorFuture {
                let attempt = self.attempts.fetch_add(1, Ordering::SeqCst) + 1;
                let completed = Arc::clone(&self.completed);
                HttpConnectorFuture::new(async move {
                    if attempt == 1 {
                        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                    }
                    completed.fetch_add(1, Ordering::SeqCst);
                    Ok(HttpResponse::try_from(
                        http::Response::builder()
                            .status(204)
                            .body(SdkBody::empty())
                            .unwrap(),
                    )
                    .unwrap())
                })
            }
        }

        impl HttpClient for SlowFirstClient {
            fn http_connector(
                &self,
                _settings: &HttpConnectorSettings,
                _components: &RuntimeComponents,
            ) -> SharedHttpConnector {
                self.clone().into_shared()
            }
        }

        let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let completed = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let s3_client = S3Client::from_conf(
            aws_sdk_s3::Config::builder()
                .behavior_version(aws_behavior_version())
                .region(Region::new("us-east-1"))
                .credentials_provider(SharedCredentialsProvider::new(Credentials::for_tests()))
                .http_client(SlowFirstClient {
                    attempts: Arc::clone(&attempts),
                    completed: Arc::clone(&completed),
                })
                .force_path_style(true)
                .build(),
        );
        let coordinator = Arc::new(S3RequestCoordinator::new(1));
        let mut dispatcher = MultipartAbortDispatcher::new(
            Arc::clone(&coordinator),
            1,
            1,
            std::time::Duration::from_millis(400),
        );
        dispatcher.pressure_preempt_grace = std::time::Duration::from_millis(30);
        dispatcher.pressure_preempt_cooldown = std::time::Duration::from_millis(10);
        let dispatcher = Arc::new(dispatcher);

        // Open a shared grace window 15ms ago so the incoming job gets < its full 60ms allowance.
        let _ = dispatcher.pressure_grace_deadline(
            tokio::time::Instant::now() - std::time::Duration::from_millis(15),
            0,
        );
        coordinator.foreground_waiters_tx.send_modify(|c| *c = 1);
        let slot1 = dispatcher.reserve_slot().await;
        dispatcher.enqueue(
            &tokio::runtime::Handle::current(),
            PendingMultipartAbort {
                s3_client,
                bucket: "bucket".to_string(),
                key: "late-window-key".to_string(),
                upload_id: "upload-late-window".to_string(),
                retry_params: RetryParams::no_retries(),
                preempt_attempts: 0,
                untransmitted_preempt_attempts: MAX_ABORT_UNTRANSMITTED_PREEMPT_RETRIES,
                shortened_preempt_attempts: 0,
                deferred_turns: 0,
                aws_attempts: 0,
                next_attempt_at: None,
                deadline: None,
                _abort_slot: slot1,
            },
        );

        let slot2 =
            tokio::time::timeout(std::time::Duration::from_secs(2), dispatcher.reserve_slot())
                .await
                .expect(
                    "job preempted during abbreviated inherited window should retain budget and \
                     finish",
                );
        drop(slot2);
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
        assert_eq!(completed.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_abort_multipart_expired_queued_retry_releases_slot_while_worker_blocked() {
        use aws_smithy_runtime_api::client::http::{
            HttpClient, HttpConnector, HttpConnectorFuture, HttpConnectorSettings,
            SharedHttpConnector,
        };
        use aws_smithy_runtime_api::client::orchestrator::{HttpRequest, HttpResponse};
        use aws_smithy_runtime_api::client::runtime_components::RuntimeComponents;
        use aws_smithy_runtime_api::shared::IntoShared;

        #[derive(Clone, Debug)]
        struct ImmediateOkClient;

        impl HttpConnector for ImmediateOkClient {
            fn call(&self, _request: HttpRequest) -> HttpConnectorFuture {
                HttpConnectorFuture::new(async move {
                    Ok(HttpResponse::try_from(
                        http::Response::builder()
                            .status(204)
                            .body(SdkBody::empty())
                            .unwrap(),
                    )
                    .unwrap())
                })
            }
        }

        impl HttpClient for ImmediateOkClient {
            fn http_connector(
                &self,
                _settings: &HttpConnectorSettings,
                _components: &RuntimeComponents,
            ) -> SharedHttpConnector {
                self.clone().into_shared()
            }
        }

        let s3_client = S3Client::from_conf(
            aws_sdk_s3::Config::builder()
                .behavior_version(aws_behavior_version())
                .region(Region::new("us-east-1"))
                .credentials_provider(SharedCredentialsProvider::new(Credentials::for_tests()))
                .http_client(ImmediateOkClient)
                .force_path_style(true)
                .build(),
        );
        let coordinator = Arc::new(S3RequestCoordinator::new(1));
        let dispatcher = Arc::new(MultipartAbortDispatcher::new(
            Arc::clone(&coordinator),
            1,
            2,
            std::time::Duration::from_secs(5),
        ));

        // Hold the sole request permit so the single worker blocks on the first job.
        let fg_permit = coordinator.acquire_foreground().await.unwrap();
        let slot0 = dispatcher.reserve_slot().await;
        dispatcher.enqueue(
            &tokio::runtime::Handle::current(),
            PendingMultipartAbort {
                s3_client: s3_client.clone(),
                bucket: "bucket".to_string(),
                key: "worker-blocked-key".to_string(),
                upload_id: "u0".to_string(),
                retry_params: RetryParams::no_retries(),
                preempt_attempts: 0,
                untransmitted_preempt_attempts: 0,
                shortened_preempt_attempts: 0,
                deferred_turns: 0,
                aws_attempts: 0,
                next_attempt_at: None,
                deadline: None,
                _abort_slot: slot0,
            },
        );
        tokio::task::yield_now().await;

        let slot1 = dispatcher.reserve_slot().await;
        dispatcher.enqueue(
            &tokio::runtime::Handle::current(),
            PendingMultipartAbort {
                s3_client,
                bucket: "bucket".to_string(),
                key: "queued-retry-key".to_string(),
                upload_id: "u1".to_string(),
                retry_params: RetryParams::no_retries(),
                preempt_attempts: 0,
                untransmitted_preempt_attempts: 0,
                shortened_preempt_attempts: 0,
                deferred_turns: 1,
                aws_attempts: 1,
                next_attempt_at: Some(
                    tokio::time::Instant::now() + std::time::Duration::from_secs(10),
                ),
                deadline: Some(tokio::time::Instant::now() + std::time::Duration::from_millis(60)),
                _abort_slot: slot1,
            },
        );

        // Even while the worker remains blocked on u0, u1's expired reservation must release.
        let slot2 =
            tokio::time::timeout(std::time::Duration::from_secs(2), dispatcher.reserve_slot())
                .await
                .expect("expired queued retry should release reservation while worker is blocked");
        drop(slot2);
        drop(fg_permit);
    }

    #[tokio::test]
    async fn test_abort_multipart_shortened_window_bounds_untransmitted_retries() {
        use aws_smithy_runtime_api::client::http::{
            HttpClient, HttpConnector, HttpConnectorFuture, HttpConnectorSettings,
            SharedHttpConnector,
        };
        use aws_smithy_runtime_api::client::orchestrator::HttpRequest;
        use aws_smithy_runtime_api::client::runtime_components::RuntimeComponents;
        use aws_smithy_runtime_api::shared::IntoShared;

        #[derive(Clone)]
        struct StalledShortWindowClient {
            attempts: Arc<std::sync::atomic::AtomicUsize>,
            dispatcher: Arc<MultipartAbortDispatcher>,
        }

        impl fmt::Debug for StalledShortWindowClient {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.debug_struct("StalledShortWindowClient")
                    .field("attempts", &self.attempts)
                    .finish()
            }
        }

        impl HttpConnector for StalledShortWindowClient {
            fn call(&self, _request: HttpRequest) -> HttpConnectorFuture {
                self.attempts.fetch_add(1, Ordering::SeqCst);
                let wake_at = {
                    let state = self.dispatcher.state.lock().unwrap();
                    state.pressure_grace.map(|window| {
                        window.cooldown_deadline - std::time::Duration::from_millis(3)
                    })
                };
                if let Some(wake_at) = wake_at {
                    let dispatcher = Arc::clone(&self.dispatcher);
                    tokio::spawn(async move {
                        tokio::time::sleep_until(wake_at).await;
                        let now = tokio::time::Instant::now();
                        let mut state = dispatcher.state.lock().unwrap();
                        state.pressure_grace = Some(PressureGraceWindow {
                            opened_at: now - std::time::Duration::from_millis(5),
                            grace_deadline: now + std::time::Duration::from_millis(15),
                            cooldown_deadline: now + std::time::Duration::from_millis(35),
                        });
                    });
                }
                HttpConnectorFuture::new(async move {
                    std::future::pending::<()>().await;
                    unreachable!()
                })
            }
        }

        impl HttpClient for StalledShortWindowClient {
            fn http_connector(
                &self,
                _settings: &HttpConnectorSettings,
                _components: &RuntimeComponents,
            ) -> SharedHttpConnector {
                self.clone().into_shared()
            }
        }

        let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let coordinator = Arc::new(S3RequestCoordinator::new(1));
        let mut dispatcher = MultipartAbortDispatcher::new(
            Arc::clone(&coordinator),
            1,
            1,
            std::time::Duration::from_secs(5),
        );
        dispatcher.pressure_preempt_grace = std::time::Duration::from_millis(20);
        dispatcher.pressure_preempt_cooldown = std::time::Duration::from_millis(20);
        let dispatcher = Arc::new(dispatcher);

        let now = tokio::time::Instant::now();
        dispatcher.state.lock().unwrap().pressure_grace = Some(PressureGraceWindow {
            opened_at: now - std::time::Duration::from_millis(5),
            grace_deadline: now + std::time::Duration::from_millis(15),
            cooldown_deadline: now + std::time::Duration::from_millis(35),
        });

        let s3_client = S3Client::from_conf(
            aws_sdk_s3::Config::builder()
                .behavior_version(aws_behavior_version())
                .region(Region::new("us-east-1"))
                .credentials_provider(SharedCredentialsProvider::new(Credentials::for_tests()))
                .http_client(StalledShortWindowClient {
                    attempts: Arc::clone(&attempts),
                    dispatcher: Arc::clone(&dispatcher),
                })
                .force_path_style(true)
                .build(),
        );

        coordinator.foreground_waiters_tx.send_modify(|c| *c = 1);
        let slot1 = dispatcher.reserve_slot().await;
        dispatcher.enqueue(
            &tokio::runtime::Handle::current(),
            PendingMultipartAbort {
                s3_client,
                bucket: "bucket".to_string(),
                key: "stalled-short-window-key".to_string(),
                upload_id: "upload-stalled-short-window".to_string(),
                retry_params: RetryParams::no_retries(),
                preempt_attempts: 0,
                untransmitted_preempt_attempts: 0,
                shortened_preempt_attempts: 0,
                deferred_turns: 0,
                aws_attempts: 0,
                next_attempt_at: None,
                deadline: None,
                _abort_slot: slot1,
            },
        );

        let slot2 =
            tokio::time::timeout(std::time::Duration::from_secs(3), dispatcher.reserve_slot())
                .await
                .expect("repeated shortened-window preemptions must stay bounded and release slot");
        drop(slot2);
        assert_eq!(
            attempts.load(Ordering::SeqCst),
            usize::from(MAX_ABORT_SHORTENED_PREEMPT_RETRIES) + 1
        );
    }

    #[tokio::test]
    async fn test_abort_multipart_escalates_grace_across_shortened_windows() {
        use aws_smithy_runtime_api::client::http::{
            HttpClient, HttpConnector, HttpConnectorFuture, HttpConnectorSettings,
            SharedHttpConnector,
        };
        use aws_smithy_runtime_api::client::orchestrator::{HttpRequest, HttpResponse};
        use aws_smithy_runtime_api::client::runtime_components::RuntimeComponents;
        use aws_smithy_runtime_api::shared::IntoShared;

        #[derive(Clone, Debug)]
        struct SlowConnectClient {
            connect_delay: Duration,
            attempts: Arc<std::sync::atomic::AtomicUsize>,
            completed: Arc<std::sync::atomic::AtomicUsize>,
        }

        impl HttpConnector for SlowConnectClient {
            fn call(&self, _request: HttpRequest) -> HttpConnectorFuture {
                let connect_delay = self.connect_delay;
                self.attempts.fetch_add(1, Ordering::SeqCst);
                let completed = Arc::clone(&self.completed);
                HttpConnectorFuture::new(async move {
                    tokio::time::sleep(connect_delay).await;
                    completed.fetch_add(1, Ordering::SeqCst);
                    Ok(HttpResponse::try_from(
                        http::Response::builder()
                            .status(204)
                            .body(SdkBody::empty())
                            .unwrap(),
                    )
                    .unwrap())
                })
            }
        }

        impl HttpClient for SlowConnectClient {
            fn http_connector(
                &self,
                _settings: &HttpConnectorSettings,
                _components: &RuntimeComponents,
            ) -> SharedHttpConnector {
                self.clone().into_shared()
            }
        }

        let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let completed = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let s3_client = S3Client::from_conf(
            aws_sdk_s3::Config::builder()
                .behavior_version(aws_behavior_version())
                .region(Region::new("us-east-1"))
                .credentials_provider(SharedCredentialsProvider::new(Credentials::for_tests()))
                .http_client(SlowConnectClient {
                    connect_delay: std::time::Duration::from_millis(50),
                    attempts: Arc::clone(&attempts),
                    completed: Arc::clone(&completed),
                })
                .force_path_style(true)
                .build(),
        );
        let coordinator = Arc::new(S3RequestCoordinator::new(1));
        let mut dispatcher = MultipartAbortDispatcher::new(
            Arc::clone(&coordinator),
            1,
            1,
            std::time::Duration::from_millis(500),
        );
        // Base 30ms < 50ms connect_delay, escalated 2x = 60ms > 50ms.
        dispatcher.pressure_preempt_grace = std::time::Duration::from_millis(30);
        dispatcher.pressure_preempt_cooldown = std::time::Duration::from_millis(5);
        let dispatcher = Arc::new(dispatcher);

        // Open a shortened inherited window (opened 10ms ago, 20ms remaining) before attempt 1.
        let _ = dispatcher.pressure_grace_deadline(
            tokio::time::Instant::now() - std::time::Duration::from_millis(10),
            0,
        );
        coordinator.foreground_waiters_tx.send_modify(|c| *c = 1);
        let slot1 = dispatcher.reserve_slot().await;
        dispatcher.enqueue(
            &tokio::runtime::Handle::current(),
            PendingMultipartAbort {
                s3_client,
                bucket: "bucket".to_string(),
                key: "escalate-shortened-key".to_string(),
                upload_id: "upload-escalate-shortened".to_string(),
                retry_params: RetryParams::no_retries(),
                preempt_attempts: 0,
                untransmitted_preempt_attempts: 0,
                shortened_preempt_attempts: 0,
                deferred_turns: 0,
                aws_attempts: 0,
                next_attempt_at: None,
                deadline: None,
                _abort_slot: slot1,
            },
        );

        let slot2 =
            tokio::time::timeout(std::time::Duration::from_secs(2), dispatcher.reserve_slot())
                .await
                .expect("shortened-window preemption should still escalate grace and complete");
        drop(slot2);
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
        assert_eq!(completed.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_abort_multipart_reaper_flag_cleared_if_unpolled_task_dropped() {
        use aws_smithy_runtime_api::client::http::{
            HttpClient, HttpConnector, HttpConnectorFuture, HttpConnectorSettings,
            SharedHttpConnector,
        };
        use aws_smithy_runtime_api::client::orchestrator::{HttpRequest, HttpResponse};
        use aws_smithy_runtime_api::client::runtime_components::RuntimeComponents;
        use aws_smithy_runtime_api::shared::IntoShared;

        #[derive(Clone, Debug)]
        struct ImmediateOkClient;

        impl HttpConnector for ImmediateOkClient {
            fn call(&self, _request: HttpRequest) -> HttpConnectorFuture {
                HttpConnectorFuture::new(async move {
                    Ok(HttpResponse::try_from(
                        http::Response::builder()
                            .status(204)
                            .body(SdkBody::empty())
                            .unwrap(),
                    )
                    .unwrap())
                })
            }
        }

        impl HttpClient for ImmediateOkClient {
            fn http_connector(
                &self,
                _settings: &HttpConnectorSettings,
                _components: &RuntimeComponents,
            ) -> SharedHttpConnector {
                self.clone().into_shared()
            }
        }

        let s3_client = S3Client::from_conf(
            aws_sdk_s3::Config::builder()
                .behavior_version(aws_behavior_version())
                .region(Region::new("us-east-1"))
                .credentials_provider(SharedCredentialsProvider::new(Credentials::for_tests()))
                .http_client(ImmediateOkClient)
                .force_path_style(true)
                .build(),
        );
        let coordinator = Arc::new(S3RequestCoordinator::new(1));
        let dispatcher = Arc::new(MultipartAbortDispatcher::new(
            Arc::clone(&coordinator),
            1,
            1,
            std::time::Duration::from_secs(5),
        ));

        let fg_permit = coordinator.acquire_foreground().await.unwrap();
        let unpolled_rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        let slot1 = dispatcher.reserve_slot().await;
        // Enqueue onto a current-thread runtime without driving it, then drop it before poll.
        dispatcher.enqueue(
            unpolled_rt.handle(),
            PendingMultipartAbort {
                s3_client,
                bucket: "bucket".to_string(),
                key: "unpolled-reaper-key".to_string(),
                upload_id: "u-unpolled".to_string(),
                retry_params: RetryParams::no_retries(),
                preempt_attempts: 0,
                untransmitted_preempt_attempts: 0,
                shortened_preempt_attempts: 0,
                deferred_turns: 0,
                aws_attempts: 0,
                next_attempt_at: Some(
                    tokio::time::Instant::now() + std::time::Duration::from_secs(10),
                ),
                deadline: Some(tokio::time::Instant::now() + std::time::Duration::from_millis(60)),
                _abort_slot: slot1,
            },
        );
        unpolled_rt.shutdown_timeout(std::time::Duration::ZERO);
        assert!(
            !dispatcher.state.lock().unwrap().deadline_reaper_active,
            "dropping an unpolled reaper task must reset deadline_reaper_active"
        );

        let slot2 =
            tokio::time::timeout(std::time::Duration::from_secs(2), dispatcher.reserve_slot())
                .await
                .expect("surviving runtime should re-arm reaper and release expired slot");
        drop(slot2);
        drop(fg_permit);
    }

    #[tokio::test]
    async fn test_abort_multipart_rearms_reaper_on_surviving_runtime_after_abort_recovery() {
        use aws_smithy_runtime_api::client::http::{
            HttpClient, HttpConnector, HttpConnectorFuture, HttpConnectorSettings,
            SharedHttpConnector,
        };
        use aws_smithy_runtime_api::client::orchestrator::{HttpRequest, HttpResponse};
        use aws_smithy_runtime_api::client::runtime_components::RuntimeComponents;
        use aws_smithy_runtime_api::shared::IntoShared;

        #[derive(Clone, Debug)]
        struct ImmediateOkClient;

        impl HttpConnector for ImmediateOkClient {
            fn call(&self, _request: HttpRequest) -> HttpConnectorFuture {
                HttpConnectorFuture::new(async move {
                    Ok(HttpResponse::try_from(
                        http::Response::builder()
                            .status(204)
                            .body(SdkBody::empty())
                            .unwrap(),
                    )
                    .unwrap())
                })
            }
        }

        impl HttpClient for ImmediateOkClient {
            fn http_connector(
                &self,
                _settings: &HttpConnectorSettings,
                _components: &RuntimeComponents,
            ) -> SharedHttpConnector {
                self.clone().into_shared()
            }
        }

        let s3_client = S3Client::from_conf(
            aws_sdk_s3::Config::builder()
                .behavior_version(aws_behavior_version())
                .region(Region::new("us-east-1"))
                .credentials_provider(SharedCredentialsProvider::new(Credentials::for_tests()))
                .http_client(ImmediateOkClient)
                .force_path_style(true)
                .build(),
        );
        let coordinator = Arc::new(S3RequestCoordinator::new(1));
        let dispatcher = Arc::new(MultipartAbortDispatcher::new(
            Arc::clone(&coordinator),
            1,
            2,
            std::time::Duration::from_secs(5),
        ));

        let fg_permit = coordinator.acquire_foreground().await.unwrap();
        let dying_rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_time()
            .build()
            .unwrap();
        let slot0 = dispatcher.reserve_slot().await;
        dispatcher.enqueue(
            dying_rt.handle(),
            PendingMultipartAbort {
                s3_client: s3_client.clone(),
                bucket: "bucket".to_string(),
                key: "recovered-deadline-key".to_string(),
                upload_id: "u-recovered".to_string(),
                retry_params: RetryParams::no_retries(),
                preempt_attempts: 0,
                untransmitted_preempt_attempts: 0,
                shortened_preempt_attempts: 0,
                deferred_turns: 0,
                aws_attempts: 0,
                next_attempt_at: None,
                deadline: Some(tokio::time::Instant::now() + std::time::Duration::from_millis(80)),
                _abort_slot: slot0,
            },
        );
        // Let dying_rt's worker pop u-recovered and block on the foreground permit.
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(1);
        while !dispatcher.state.lock().unwrap().queue.is_empty()
            || dispatcher.state.lock().unwrap().active_workers == 0
        {
            assert!(
                tokio::time::Instant::now() < deadline,
                "worker did not pick up job"
            );
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        dying_rt.shutdown_timeout(std::time::Duration::ZERO);

        // Hold the second slot, then wait in reserve_slot() on the surviving runtime while
        // the foreground permit remains held so the replacement worker stays blocked.
        let slot1 = dispatcher.reserve_slot().await;
        let slot2 =
            tokio::time::timeout(std::time::Duration::from_secs(2), dispatcher.reserve_slot())
                .await
                .expect("surviving runtime should re-arm reaper for recovered abort deadline");
        drop(slot1);
        drop(slot2);
        drop(fg_permit);
    }

    #[tokio::test]
    async fn test_abort_multipart_wakes_reaper_when_cancelled_worker_restores_earlier_deadline() {
        use aws_smithy_runtime_api::client::http::{
            HttpClient, HttpConnector, HttpConnectorFuture, HttpConnectorSettings,
            SharedHttpConnector,
        };
        use aws_smithy_runtime_api::client::orchestrator::{HttpRequest, HttpResponse};
        use aws_smithy_runtime_api::client::runtime_components::RuntimeComponents;
        use aws_smithy_runtime_api::shared::IntoShared;

        #[derive(Clone, Debug)]
        struct ImmediateOkClient;

        impl HttpConnector for ImmediateOkClient {
            fn call(&self, _request: HttpRequest) -> HttpConnectorFuture {
                HttpConnectorFuture::new(async move {
                    Ok(HttpResponse::try_from(
                        http::Response::builder()
                            .status(204)
                            .body(SdkBody::empty())
                            .unwrap(),
                    )
                    .unwrap())
                })
            }
        }

        impl HttpClient for ImmediateOkClient {
            fn http_connector(
                &self,
                _settings: &HttpConnectorSettings,
                _components: &RuntimeComponents,
            ) -> SharedHttpConnector {
                self.clone().into_shared()
            }
        }

        let s3_client = S3Client::from_conf(
            aws_sdk_s3::Config::builder()
                .behavior_version(aws_behavior_version())
                .region(Region::new("us-east-1"))
                .credentials_provider(SharedCredentialsProvider::new(Credentials::for_tests()))
                .http_client(ImmediateOkClient)
                .force_path_style(true)
                .build(),
        );
        let coordinator = Arc::new(S3RequestCoordinator::new(1));
        let dispatcher = Arc::new(MultipartAbortDispatcher::new(
            Arc::clone(&coordinator),
            1,
            2,
            std::time::Duration::from_secs(5),
        ));

        let fg_permit = coordinator.acquire_foreground().await.unwrap();
        // Start a worker on a separate runtime holding an abort with a short deadline.
        let worker_rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_time()
            .build()
            .unwrap();
        let slot_early = dispatcher.reserve_slot().await;
        dispatcher.enqueue(
            worker_rt.handle(),
            PendingMultipartAbort {
                s3_client: s3_client.clone(),
                bucket: "bucket".to_string(),
                key: "early-deadline-key".to_string(),
                upload_id: "u-early".to_string(),
                retry_params: RetryParams::no_retries(),
                preempt_attempts: 0,
                untransmitted_preempt_attempts: 0,
                shortened_preempt_attempts: 0,
                deferred_turns: 0,
                aws_attempts: 1,
                next_attempt_at: Some(
                    tokio::time::Instant::now() + std::time::Duration::from_millis(200),
                ),
                deadline: Some(tokio::time::Instant::now() + std::time::Duration::from_millis(300)),
                _abort_slot: slot_early,
            },
        );
        // Wait until worker_rt picks up u-early, then wake worker_rt's reaper so it sees the
        // empty queue and retires before we arm the surviving runtime's reaper on u-late.
        let pick_deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(1);
        while !dispatcher.state.lock().unwrap().queue.is_empty()
            || dispatcher.state.lock().unwrap().active_workers == 0
        {
            assert!(
                tokio::time::Instant::now() < pick_deadline,
                "worker did not pick up early-deadline job"
            );
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        dispatcher
            .deadline_changed_tx
            .send_modify(|seq| *seq = seq.wrapping_add(1));
        while dispatcher.state.lock().unwrap().deadline_reaper_active {
            assert!(
                tokio::time::Instant::now() < pick_deadline,
                "initial reaper did not retire after queue drained"
            );
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }

        // Start a far-future job on the surviving runtime so its reaper sleeps on the later
        // deadline, then wait in reserve_slot() before cancelling worker_rt so ActiveJobGuard
        // must wake the sleeping reaper via deadline_changed_tx.
        let slot_late = dispatcher.reserve_slot().await;
        dispatcher.enqueue(
            &tokio::runtime::Handle::current(),
            PendingMultipartAbort {
                s3_client,
                bucket: "bucket".to_string(),
                key: "late-deadline-key".to_string(),
                upload_id: "u-late".to_string(),
                retry_params: RetryParams::no_retries(),
                preempt_attempts: 0,
                untransmitted_preempt_attempts: 0,
                shortened_preempt_attempts: 0,
                deferred_turns: 0,
                aws_attempts: 1,
                next_attempt_at: Some(
                    tokio::time::Instant::now() + std::time::Duration::from_secs(20),
                ),
                deadline: Some(tokio::time::Instant::now() + std::time::Duration::from_secs(30)),
                _abort_slot: slot_late,
            },
        );
        let reserve_dispatcher = Arc::clone(&dispatcher);
        let reserve_task = tokio::spawn(async move { reserve_dispatcher.reserve_slot().await });
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        worker_rt.shutdown_timeout(std::time::Duration::ZERO);

        let slot_reclaimed = tokio::time::timeout(std::time::Duration::from_secs(2), reserve_task)
            .await
            .expect("restoring an earlier deadline must wake the surviving reaper")
            .expect("reserve task should not panic");
        drop(slot_reclaimed);
        drop(fg_permit);
    }

    #[tokio::test]
    async fn test_abort_multipart_reaper_exit_notifies_reservation_waiters() {
        use aws_smithy_runtime_api::client::http::{
            HttpClient, HttpConnector, HttpConnectorFuture, HttpConnectorSettings,
            SharedHttpConnector,
        };
        use aws_smithy_runtime_api::client::orchestrator::{HttpRequest, HttpResponse};
        use aws_smithy_runtime_api::client::runtime_components::RuntimeComponents;
        use aws_smithy_runtime_api::shared::IntoShared;

        #[derive(Clone, Debug)]
        struct ImmediateOkClient;

        impl HttpConnector for ImmediateOkClient {
            fn call(&self, _request: HttpRequest) -> HttpConnectorFuture {
                HttpConnectorFuture::new(async move {
                    Ok(HttpResponse::try_from(
                        http::Response::builder()
                            .status(204)
                            .body(SdkBody::empty())
                            .unwrap(),
                    )
                    .unwrap())
                })
            }
        }

        impl HttpClient for ImmediateOkClient {
            fn http_connector(
                &self,
                _settings: &HttpConnectorSettings,
                _components: &RuntimeComponents,
            ) -> SharedHttpConnector {
                self.clone().into_shared()
            }
        }

        let s3_client = S3Client::from_conf(
            aws_sdk_s3::Config::builder()
                .behavior_version(aws_behavior_version())
                .region(Region::new("us-east-1"))
                .credentials_provider(SharedCredentialsProvider::new(Credentials::for_tests()))
                .http_client(ImmediateOkClient)
                .force_path_style(true)
                .build(),
        );
        let coordinator = Arc::new(S3RequestCoordinator::new(1));
        let dispatcher = Arc::new(MultipartAbortDispatcher::new(
            Arc::clone(&coordinator),
            1,
            2,
            std::time::Duration::from_secs(5),
        ));

        let fg_permit = coordinator.acquire_foreground().await.unwrap();
        // Occupy the single worker on the surviving runtime with a deadline-less job blocked
        // on the foreground permit so no reaper is active yet.
        let slot_busy = dispatcher.reserve_slot().await;
        dispatcher.enqueue(
            &tokio::runtime::Handle::current(),
            PendingMultipartAbort {
                s3_client: s3_client.clone(),
                bucket: "bucket".to_string(),
                key: "busy-worker-key".to_string(),
                upload_id: "u-busy".to_string(),
                retry_params: RetryParams::no_retries(),
                preempt_attempts: 0,
                untransmitted_preempt_attempts: 0,
                shortened_preempt_attempts: 0,
                deferred_turns: 0,
                aws_attempts: 0,
                next_attempt_at: None,
                deadline: None,
                _abort_slot: slot_busy,
            },
        );
        let pick_deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(1);
        while !dispatcher.state.lock().unwrap().queue.is_empty()
            || dispatcher.state.lock().unwrap().active_workers == 0
        {
            assert!(
                tokio::time::Instant::now() < pick_deadline,
                "surviving worker did not pick up busy job"
            );
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }

        // Enqueue a deadline-bearing job from a separate runtime while active_workers ==
        // max_workers, so only the reaper spawns on reaper_rt and no worker on reaper_rt emits
        // worker_released_tx.
        let reaper_rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_time()
            .build()
            .unwrap();
        let slot_deadline = dispatcher.reserve_slot().await;
        dispatcher.enqueue(
            reaper_rt.handle(),
            PendingMultipartAbort {
                s3_client,
                bucket: "bucket".to_string(),
                key: "queued-deadline-key".to_string(),
                upload_id: "u-queued-deadline".to_string(),
                retry_params: RetryParams::no_retries(),
                preempt_attempts: 0,
                untransmitted_preempt_attempts: 0,
                shortened_preempt_attempts: 0,
                deferred_turns: 0,
                aws_attempts: 0,
                next_attempt_at: None,
                deadline: Some(tokio::time::Instant::now() + std::time::Duration::from_millis(80)),
                _abort_slot: slot_deadline,
            },
        );

        let reserve_dispatcher = Arc::clone(&dispatcher);
        let reserve_task = tokio::spawn(async move { reserve_dispatcher.reserve_slot().await });
        while !dispatcher.has_reservation_waiters() {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        reaper_rt.shutdown_timeout(std::time::Duration::ZERO);

        let slot_reclaimed = tokio::time::timeout(std::time::Duration::from_secs(2), reserve_task)
            .await
            .expect("reaper exit with queued deadlines must wake reservation waiters")
            .expect("reserve task should not panic");
        drop(slot_reclaimed);
        drop(fg_permit);
    }
}

#[cfg(test)]
mod retry_tests;
