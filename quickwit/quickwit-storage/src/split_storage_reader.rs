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

use std::ops::Range;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::{fmt, io};

use feuer::GetOrFetchError;
use quickwit_common::uri::Uri;
use quickwit_config::StorageTimeoutPolicy;
use tantivy::directory::OwnedBytes;
use tokio::io::AsyncRead;

use crate::debouncer::StreamDebouncer;
use crate::stable_deref_bytes::into_owned_bytes;
use crate::storage_cache::{FALLTHROUGH_DOWNLOADS, FALLTHROUGH_MIN_BYTES, split_slice_key};
use crate::timeout_and_retry::with_retry_on_timeout;
use crate::{SearchSplitCache, Storage, StorageErrorKind, StorageResult};

/// Per-request download counters tracked by [`SplitStorageReader`].
///
/// `bytes` accumulates the size of every successfully fulfilled backend download; `requests`
/// counts each backend read request when it starts (including failed reads and reads rejected by
/// `max_num_read_requests`). Cache hits (`storage_cache`, `split_cache`, hotcache, short-lived
/// cache) return before reaching the backend, so the counters measure downloads from object
/// storage.
///
/// When concurrent `get_slice` readers coalesce onto a single in-flight backend read via
/// `storage_cache`, only the leader reader that initiates the backend call records the download.
/// If the leader cancels mid-flight while a waiter finishes the shared read, the download remains
/// attributed to the leader's counters.
///
/// For `get_slice_stream`, each caller that misses `storage_cache` and `split_cache` records its
/// request before entering `stream_debouncer`, so an exhausted or cancelled leader cannot poison
/// concurrent waiters.
#[derive(Debug, Default)]
pub struct DownloadCounters {
    bytes: AtomicU64,
    /// Read requests started, including the ones that failed or are still in flight.
    /// Used to enforce `SplitStorageReader::max_num_read_requests`.
    requests: AtomicU64,
}

impl DownloadCounters {
    /// Snapshots the current counters as `(bytes, requests)`.
    pub fn snapshot(&self) -> (u64, u64) {
        (
            self.bytes.load(Ordering::Relaxed),
            self.requests.load(Ordering::Relaxed),
        )
    }

    pub(crate) fn record_downloaded_bytes(&self, num_bytes: u64) {
        self.bytes.fetch_add(num_bytes, Ordering::Relaxed);
    }

    pub(crate) fn start_read_request(
        &self,
        max_num_read_requests: u64,
        path: &Path,
    ) -> StorageResult<()> {
        let num_started_requests = self.requests.fetch_add(1, Ordering::Relaxed) + 1;
        if num_started_requests <= max_num_read_requests {
            return Ok(());
        }
        // Only the first rejected read logs, so a pathological request logs once.
        if num_started_requests == max_num_read_requests + 1 {
            quickwit_common::rate_limited_warn!(
                limit_per_min = 10,
                max_num_read_requests,
                path = %path.display(),
                "request went over its limit of read requests"
            );
        }
        Err(
            StorageErrorKind::RequestLimitExceeded.with_error(anyhow::anyhow!(
                "too many storage read requests: limit of {max_num_read_requests} read requests \
                 exceeded"
            )),
        )
    }
}

/// Static read pipeline for immutable split files in object storage.
///
/// Reads pass through fixed stages:
///
/// - `get_slice`: `storage_cache` (upsert, concurrent-miss deduplication) -> `split_cache` ->
///   `timeout_policy` -> `backend` -> `download_counters`.
/// - `get_slice_stream`: `storage_cache` (lookup only) -> `split_cache` -> `download_counters` ->
///   `stream_debouncer` -> `timeout_policy` -> `backend`.
/// - `file_num_bytes`: `backend` directly.
#[derive(Clone)]
pub struct SplitStorageReader {
    backend: Arc<dyn Storage>,
    storage_cache: feuer::Cache,
    split_cache: Option<Arc<SearchSplitCache>>,
    stream_debouncer: Arc<StreamDebouncer>,
    timeout_policy: Option<StorageTimeoutPolicy>,
    download_counters: Arc<DownloadCounters>,
    max_num_read_requests: u64,
}

impl fmt::Debug for SplitStorageReader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SplitStorageReader")
            .field("uri", self.backend.uri())
            .field("storage_cache", &self.storage_cache)
            .field("split_cache", &self.split_cache.is_some())
            .field("timeout_policy", &self.timeout_policy)
            .field("download_counters", &self.download_counters.snapshot())
            .finish()
    }
}

impl SplitStorageReader {
    /// Creates a reader backed by `backend` using `storage_cache` for slice reads (caching and
    /// concurrent-miss deduplication) and `stream_debouncer` for concurrent stream opens.
    pub fn new(
        backend: Arc<dyn Storage>,
        storage_cache: feuer::Cache,
        stream_debouncer: Arc<StreamDebouncer>,
    ) -> Self {
        Self {
            backend,
            storage_cache,
            split_cache: None,
            stream_debouncer,
            timeout_policy: None,
            download_counters: Arc::new(DownloadCounters::default()),
            max_num_read_requests: u64::MAX,
        }
    }

    /// Creates a reader backed by `backend` with a zero-capacity [`feuer::Cache`] and a fresh
    /// private [`StreamDebouncer`] for tests.
    #[cfg(any(test, feature = "testsuite"))]
    pub fn for_test(backend: Arc<dyn Storage>) -> Self {
        let storage_cache = feuer::Cache::builder()
            .history_entry_limit(0)
            .open()
            .expect("zero-capacity feuer cache must open");
        Self::new(backend, storage_cache, Arc::new(StreamDebouncer::default()))
    }

    /// Replaces the exact-slice cache (`feuer::Cache`).
    pub fn with_storage_cache(mut self, storage_cache: feuer::Cache) -> Self {
        self.storage_cache = storage_cache;
        self
    }

    /// Configures the optional whole-split local disk cache (`SearchSplitCache`).
    pub fn with_split_cache(mut self, split_cache: Arc<SearchSplitCache>) -> Self {
        self.split_cache = Some(split_cache);
        self
    }

    /// Configures timeout-and-retry behavior for backend slice and stream-open calls.
    pub fn with_timeout_policy(mut self, timeout_policy: StorageTimeoutPolicy) -> Self {
        self.timeout_policy = Some(timeout_policy);
        self
    }

    /// Caps the number of backend read requests this reader can start. Reads past the limit fail
    /// with [`StorageErrorKind::RequestLimitExceeded`].
    pub fn with_max_num_read_requests(mut self, max_num_read_requests: u64) -> Self {
        self.max_num_read_requests = max_num_read_requests;
        self
    }

    /// Returns the download counters shared by this reader and its clones.
    pub fn download_counters(&self) -> &Arc<DownloadCounters> {
        &self.download_counters
    }

    /// Returns the root URI of the underlying storage backend.
    pub fn uri(&self) -> &Uri {
        self.backend.uri()
    }

    /// Returns the total byte size of an object in the underlying storage backend.
    pub async fn file_num_bytes(&self, path: &Path) -> StorageResult<u64> {
        self.backend.file_num_bytes(path).await
    }

    /// Reads a byte slice through `storage_cache`, optional `split_cache`, timeout/retry,
    /// and `backend`.
    pub async fn get_slice(&self, path: &Path, range: Range<usize>) -> StorageResult<OwnedBytes> {
        if range.is_empty() {
            return Ok(OwnedBytes::empty());
        }
        let object_uri = self
            .backend
            .uri()
            .join(path)
            .map_err(|error| StorageErrorKind::Internal.with_error(error))?
            .into_string();
        let cache_key = split_slice_key(&object_uri, &range);
        let download_size = range.len();

        let fallthrough_permit =
            (self.storage_cache.config().disk_capacity() > 0).then(|| Arc::new(Mutex::new(None)));
        let fallthrough_permit_for_fetch = fallthrough_permit.clone();
        let reader = self.clone();
        let path_owned = path.to_owned();

        let download_slice = move || async move {
            let _permit = fallthrough_permit_for_fetch
                .as_ref()
                .and_then(|permit| permit.lock().unwrap().take());
            if let Some(split_cache) = &reader.split_cache
                && let Some(bytes) = split_cache
                    .get_slice(reader.backend.uri(), &path_owned, range.clone())
                    .await
            {
                let mut buffer = reader.storage_cache.allocate_buffer(download_size)?;
                buffer.as_mut().copy_from_slice(&bytes);
                return Ok(buffer);
            }
            // The timeout covers the whole body read.
            let buffer = with_retry_on_timeout(
                reader.timeout_policy.as_ref(),
                &path_owned,
                download_size,
                download_size,
                || async {
                    reader
                        .download_counters
                        .start_read_request(reader.max_num_read_requests, &path_owned)?;
                    let buffer = reader.storage_cache.allocate_buffer(download_size)?;
                    reader
                        .backend
                        .get_slice_into(&path_owned, range.clone(), buffer)
                        .await
                },
            )
            .await?;
            reader
                .download_counters
                .record_downloaded_bytes(download_size as u64);
            Ok(buffer)
        };

        let result = if let Some(fallthrough_permit) = fallthrough_permit {
            // Decides whether to fall through to S3 instead of waiting for a disk read.
            // We want to maximize both interfaces, but don't know their exact limits, so this
            // is just a best guess for now.
            let should_fall_through = move || {
                if download_size < *FALLTHROUGH_MIN_BYTES {
                    return false;
                }
                let Ok(permit) = FALLTHROUGH_DOWNLOADS.try_acquire() else {
                    return false;
                };
                *fallthrough_permit.lock().unwrap() = Some(permit);
                true
            };
            self.storage_cache
                .get_or_fetch_with_disk_fallthrough(&cache_key, should_fall_through, download_slice)
                .await
        } else {
            self.storage_cache
                .get_or_fetch(&cache_key, download_slice)
                .await
        };

        result
            .map(into_owned_bytes)
            .map_err(|GetOrFetchError::Callback(error)| error)
    }

    /// Streams an exact byte slice through the configured pipeline.
    ///
    /// Cache hits in `storage_cache` or `split_cache` are served directly. Cache misses check
    /// `max_num_read_requests`, then stream through `stream_debouncer` and timeout/retry without
    /// inserting into `storage_cache`.
    pub async fn get_slice_stream(
        &self,
        path: &Path,
        range: Range<usize>,
    ) -> StorageResult<Box<dyn AsyncRead + Send + Unpin>> {
        if range.is_empty() {
            return Ok(Box::new(tokio::io::empty()));
        }
        let object_uri = self
            .backend
            .uri()
            .join(path)
            .map_err(|error| StorageErrorKind::Internal.with_error(error))?
            .into_string();
        let cache_key = split_slice_key(&object_uri, &range);
        if let Some(bytes) = self.storage_cache.get(&cache_key).await {
            return Ok(Box::new(io::Cursor::new(bytes)));
        }
        if let Some(split_cache) = &self.split_cache
            && let Some(stream) = split_cache
                .get_slice_stream(self.backend.uri(), path, range.clone())
                .await
        {
            return Ok(stream);
        }
        self.download_counters
            .start_read_request(self.max_num_read_requests, path)?;
        let range_len = range.len() as u64;
        let backend = self.backend.clone();
        let timeout_policy = self.timeout_policy.clone();
        let path_owned = path.to_owned();
        let range_clone = range.clone();
        let open_stream = Box::pin(async move {
            // Only opening the stream is timed and retried. Mid-body stalls rely on outer
            // deadlines.
            with_retry_on_timeout(
                timeout_policy.as_ref(),
                &path_owned,
                range_clone.len(),
                0,
                || backend.get_slice_stream(&path_owned, range_clone.clone()),
            )
            .await
        });
        let stream = self
            .stream_debouncer
            .get_slice_stream(self.backend.uri(), path, range, open_stream)
            .await?;
        // We approximate the bytes by the requested range length on success.
        // The stream may yield fewer bytes if the caller drops it early, but
        // that is rare and the over-count is bounded by the requested range.
        self.download_counters.record_downloaded_bytes(range_len);
        Ok(stream)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::RamStorageBuilder;

    #[tokio::test]
    async fn test_download_counters_track_slice_and_stream_misses_and_skip_cache_hits() {
        let backend = Arc::new(
            RamStorageBuilder::default()
                .put("foo", b"hello world")
                .build(),
        );
        let cache = feuer::Cache::builder()
            .memory_capacity(1024)
            .open()
            .unwrap();
        let reader = SplitStorageReader::for_test(backend).with_storage_cache(cache);
        let counters = reader.download_counters().clone();

        assert_eq!(
            reader
                .get_slice(Path::new("foo"), 0..5)
                .await
                .unwrap()
                .as_slice(),
            b"hello"
        );
        assert_eq!(counters.snapshot(), (5, 1));

        // Second read hits storage_cache and must not increment download counters.
        assert_eq!(
            reader
                .get_slice(Path::new("foo"), 0..5)
                .await
                .unwrap()
                .as_slice(),
            b"hello"
        );
        assert_eq!(counters.snapshot(), (5, 1));

        // Streaming the cached range hits storage_cache and does not increment counters.
        let _cached_stream = reader
            .get_slice_stream(Path::new("foo"), 0..5)
            .await
            .unwrap();
        assert_eq!(counters.snapshot(), (5, 1));

        // Streaming an uncached range misses and increments counters.
        let _missed_stream = reader
            .get_slice_stream(Path::new("foo"), 6..11)
            .await
            .unwrap();
        assert_eq!(counters.snapshot(), (10, 2));

        // Failed reads count as requests, but not as downloaded bytes; metadata calls do not count.
        assert!(reader.get_slice(Path::new("missing"), 0..5).await.is_err());
        assert_eq!(reader.file_num_bytes(Path::new("foo")).await.unwrap(), 11);
        assert_eq!(counters.snapshot(), (10, 3));
    }

    #[tokio::test]
    async fn test_request_limit() {
        let backend = Arc::new(
            RamStorageBuilder::default()
                .put("foo", b"hello world")
                .build(),
        );
        let reader = SplitStorageReader::for_test(backend).with_max_num_read_requests(2);
        let counters = reader.download_counters().clone();

        reader.get_slice(Path::new("foo"), 0..5).await.unwrap();
        // Failed reads count against the limit.
        reader
            .get_slice(Path::new("missing"), 0..5)
            .await
            .unwrap_err();
        let storage_error = reader.get_slice(Path::new("foo"), 0..5).await.unwrap_err();
        assert_eq!(storage_error.kind(), StorageErrorKind::RequestLimitExceeded);
        // Every following read fails too, whatever the read method.
        let storage_error = reader
            .get_slice_stream(Path::new("foo"), 0..5)
            .await
            .err()
            .unwrap();
        assert_eq!(storage_error.kind(), StorageErrorKind::RequestLimitExceeded);
        // Failed and rejected reads count as requests, but not as downloaded bytes.
        assert_eq!(counters.snapshot(), (5, 4));
    }

    #[tokio::test]
    async fn test_request_limit_error_to_io_error() {
        let backend = Arc::new(RamStorageBuilder::default().put("foo", b"hello").build());
        let reader = SplitStorageReader::for_test(backend).with_max_num_read_requests(0);
        let storage_error = reader.get_slice(Path::new("foo"), 0..5).await.unwrap_err();
        let io_error = std::io::Error::from(storage_error);
        assert_eq!(io_error.kind(), std::io::ErrorKind::QuotaExceeded);
    }

    #[tokio::test(start_paused = true)]
    async fn test_download_counters_for_coalesced_stream() {
        let mut backend = crate::MockStorage::new();
        backend
            .expect_uri()
            .return_const(Uri::for_test("ram:///bucket"));
        backend
            .expect_get_slice_stream()
            .times(1)
            .returning(|_, _| Ok(Box::new(io::Cursor::new(b"hello".to_vec()))));
        let backend: Arc<dyn Storage> = Arc::new(backend);
        let cache = feuer::Cache::builder()
            .history_entry_limit(0)
            .open()
            .unwrap();
        let debouncer = Arc::new(StreamDebouncer::default());
        let leader = SplitStorageReader::new(backend.clone(), cache.clone(), debouncer.clone());
        let waiter = SplitStorageReader::new(backend, cache, debouncer);

        let mut leader_future = Box::pin(leader.get_slice_stream(Path::new("foo"), 0..5));
        tokio::select! {
            _ = &mut leader_future => panic!("stream debouncer should wait for the join window"),
            _ = tokio::task::yield_now() => {}
        }

        let (leader_stream, waiter_stream) = tokio::join!(
            leader_future,
            waiter.get_slice_stream(Path::new("foo"), 0..5)
        );
        assert!(leader_stream.is_ok());
        assert!(waiter_stream.is_ok());

        // Each caller accounts for its own cache miss before entering `StreamDebouncer`, while
        // the backend only receives a single stream open.
        assert_eq!(leader.download_counters().snapshot(), (5, 1));
        assert_eq!(waiter.download_counters().snapshot(), (5, 1));
    }

    #[tokio::test(start_paused = true)]
    async fn test_stream_debouncer_isolates_exhausted_and_cancelled_leaders() {
        let backend = Arc::new(
            RamStorageBuilder::default()
                .put("foo", b"hello world")
                .build(),
        );
        let cache = feuer::Cache::builder()
            .history_entry_limit(0)
            .open()
            .unwrap();
        let debouncer = Arc::new(StreamDebouncer::default());

        // Exhausted leader fails before entering the debouncer and never poisons healthy waiters.
        let exhausted = SplitStorageReader::new(backend.clone(), cache.clone(), debouncer.clone())
            .with_max_num_read_requests(0);
        let healthy = SplitStorageReader::new(backend.clone(), cache.clone(), debouncer.clone())
            .with_max_num_read_requests(10);
        let (exhausted_res, healthy_res) = tokio::join!(
            exhausted.get_slice_stream(Path::new("foo"), 0..5),
            healthy.get_slice_stream(Path::new("foo"), 0..5),
        );
        assert_eq!(
            exhausted_res.err().unwrap().kind(),
            StorageErrorKind::RequestLimitExceeded
        );
        assert!(healthy_res.is_ok());
        assert_eq!(healthy.download_counters().snapshot(), (5, 1));

        // Cancelling a healthy leader inside the join window leaves the surviving waiter with
        // its own data and counters.
        let cancelled = SplitStorageReader::new(backend.clone(), cache.clone(), debouncer.clone())
            .with_max_num_read_requests(10);
        let survivor =
            SplitStorageReader::new(backend, cache, debouncer).with_max_num_read_requests(10);
        let mut cancelled_fut = Box::pin(cancelled.get_slice_stream(Path::new("foo"), 6..11));
        tokio::select! {
            _ = &mut cancelled_fut => panic!("stream debouncer should wait for the join window"),
            _ = tokio::task::yield_now() => {}
        }
        let mut survivor_fut = Box::pin(survivor.get_slice_stream(Path::new("foo"), 6..11));
        tokio::select! {
            _ = &mut survivor_fut => panic!("stream debouncer should wait for the join window"),
            _ = tokio::task::yield_now() => {}
        }
        drop(cancelled_fut);
        assert!(survivor_fut.await.is_ok());
        assert_eq!(survivor.download_counters().snapshot(), (5, 1));
    }
}
