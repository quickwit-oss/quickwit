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

use std::path::Path;

use futures::future::BoxFuture;
use quickwit_common::{rate_limited_info, rate_limited_warn};
use quickwit_config::StorageTimeoutPolicy;

use crate::{Storage, StorageErrorKind, StorageResult};

/// Retries an underlying storage read if an attempt takes longer than allowed by
/// `storage_timeout_policy`.
///
/// Retrying aggressively is recommended for latency-sensitive object storage reads:
/// <https://docs.aws.amazon.com/whitepapers/latest/s3-optimizing-performance-best-practices/timeouts-and-retries-for-latency-sensitive-applications.html>
pub(crate) async fn with_retry_on_timeout<T, S, F>(
    storage: &dyn Storage,
    storage_timeout_policy: Option<&StorageTimeoutPolicy>,
    path: &Path,
    num_bytes: usize,
    num_bytes_used_to_compute_timeout: usize,
    state: &mut S,
    mut op: F,
) -> StorageResult<T>
where
    S: Send + ?Sized,
    F: for<'a> FnMut(&'a dyn Storage, &'a Path, &'a mut S) -> BoxFuture<'a, StorageResult<T>>,
{
    let Some(storage_timeout_policy) = storage_timeout_policy else {
        return op(storage, path, state).await;
    };
    for (attempt_id, timeout_duration) in storage_timeout_policy
        .compute_timeout(num_bytes_used_to_compute_timeout)
        .enumerate()
    {
        // TODO test avoid aborting timed out requests. #5468
        match tokio::time::timeout(timeout_duration, op(storage, path, state)).await {
            Ok(Ok(output)) => {
                match attempt_id {
                    0 => crate::metrics::GET_SLICE_TIMEOUT_SUCCESS_AFTER_0_TIMEOUT.inc(),
                    1 => crate::metrics::GET_SLICE_TIMEOUT_SUCCESS_AFTER_1_TIMEOUT.inc(),
                    _ => crate::metrics::GET_SLICE_TIMEOUT_SUCCESS_AFTER_2_PLUS_TIMEOUT.inc(),
                }
                return Ok(output);
            }
            Ok(Err(error)) => return Err(error),
            Err(_elapsed) => {
                rate_limited_info!(
                    limit_per_min = 60,
                    num_bytes = num_bytes,
                    path = %path.display(),
                    timeout_secs = timeout_duration.as_secs_f32(),
                    "get timeout elapsed"
                );
            }
        }
    }
    rate_limited_warn!(
        limit_per_min = 60,
        num_bytes = num_bytes,
        path = %path.display(),
        "all get_slice attempts timeouted"
    );
    crate::metrics::GET_SLICE_TIMEOUT_ALL_TIMEOUTS.inc();
    Err(StorageErrorKind::Timeout.with_error(anyhow::anyhow!("internal timeout on get_slice")))
}

#[cfg(test)]
mod tests {
    use std::ops::Range;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use async_trait::async_trait;
    use bytes::Bytes;
    use futures::StreamExt;
    use quickwit_common::uri::Uri;
    use tantivy::directory::OwnedBytes;
    use tokio::io::{AsyncRead, AsyncReadExt};
    use tokio::time::Instant;

    use super::*;
    use crate::storage::SendableAsync;
    use crate::{BulkDeleteError, ListObjectsStream, PutPayload, SplitStorageReader};

    #[derive(Debug)]
    struct StorageWithDelay {
        uri: Uri,
        // Each attempt specifies its delay and the byte used to fill its response.
        attempts: Mutex<Vec<(Duration, u8)>>,
        delay_stream_open: bool,
    }

    impl StorageWithDelay {
        pub fn new(mut attempts: Vec<(Duration, u8)>) -> StorageWithDelay {
            attempts.reverse();
            StorageWithDelay {
                uri: Uri::for_test("ram:///delay"),
                attempts: Mutex::new(attempts),
                delay_stream_open: false,
            }
        }

        pub fn with_delayed_stream_open(mut self) -> Self {
            self.delay_stream_open = true;
            self
        }
    }

    #[async_trait]
    impl Storage for StorageWithDelay {
        fn uri(&self) -> &Uri {
            &self.uri
        }

        async fn check_connectivity(&self) -> anyhow::Result<()> {
            todo!()
        }
        async fn put(&self, _path: &Path, _payload: Box<dyn PutPayload>) -> StorageResult<()> {
            todo!();
        }
        async fn copy_to(
            &self,
            _path: &Path,
            _output: &mut dyn SendableAsync,
        ) -> StorageResult<()> {
            todo!();
        }

        async fn get_slice(&self, _path: &Path, range: Range<usize>) -> StorageResult<OwnedBytes> {
            let attempt = self.attempts.lock().unwrap().pop();
            let Some((delay, fill_byte)) = attempt else {
                return Err(
                    StorageErrorKind::Internal.with_error(anyhow::anyhow!("internal error"))
                );
            };
            tokio::time::sleep(delay).await;
            let buf = vec![fill_byte; range.len()];
            Ok(OwnedBytes::new(buf))
        }
        async fn get_slice_into(
            &self,
            path: &Path,
            range: Range<usize>,
            buffer: &mut [u8],
        ) -> StorageResult<()> {
            crate::default_get_slice_into(self, path, range, buffer).await
        }
        async fn get_slice_stream(
            &self,
            _path: &Path,
            range: Range<usize>,
        ) -> StorageResult<Box<dyn AsyncRead + Send + Unpin>> {
            let (delay, fill_byte) = self.attempts.lock().unwrap().pop().ok_or_else(|| {
                StorageErrorKind::Internal.with_error(anyhow::anyhow!("internal error"))
            })?;
            if self.delay_stream_open {
                tokio::time::sleep(delay).await;
                let body = futures::stream::once(async move {
                    Ok::<_, std::io::Error>(Bytes::from(vec![fill_byte; range.len()]))
                })
                .boxed();
                return Ok(Box::new(tokio_util::io::StreamReader::new(body)));
            }
            // Opening and the first byte succeed immediately; the remaining body stalls.
            let body = futures::stream::once(async move {
                Ok::<_, std::io::Error>(Bytes::from(vec![fill_byte]))
            })
            .chain(futures::stream::once(async move {
                tokio::time::sleep(delay).await;
                Ok::<_, std::io::Error>(Bytes::from(vec![fill_byte; range.len() - 1]))
            }))
            .boxed();
            Ok(Box::new(tokio_util::io::StreamReader::new(body)))
        }
        async fn get_all(&self, _path: &Path) -> StorageResult<OwnedBytes> {
            todo!();
        }
        async fn delete(&self, _path: &Path) -> StorageResult<()> {
            todo!();
        }
        async fn bulk_delete<'a>(&self, _paths: &[&'a Path]) -> Result<(), BulkDeleteError> {
            todo!();
        }
        fn list(&self, _prefix: &Path) -> ListObjectsStream {
            todo!()
        }
        async fn exists(&self, _path: &Path) -> StorageResult<bool> {
            todo!()
        }
        async fn file_num_bytes(&self, _path: &Path) -> StorageResult<u64> {
            todo!();
        }
    }

    #[tokio::test(start_paused = true)]
    async fn test_get_slice_into_times_out_body_and_reuses_buffer_on_retry() {
        let timeout_policy = StorageTimeoutPolicy {
            min_throughtput_bytes_per_secs: 100_000,
            timeout_millis: 2_000,
            max_num_retries: 1,
        };
        for (second_delay, succeeds) in [(1, true), (5, false)] {
            // Different bytes ensure the retry overwrites the first attempt's partial write.
            let retry_byte = b'b';
            let lower = Arc::new(StorageWithDelay::new(vec![
                (Duration::from_secs(5), b'a'),
                (Duration::from_secs(second_delay), retry_byte),
            ]));
            let cache = feuer::Cache::builder()
                .memory_capacity(1024 * 1024)
                .open()
                .unwrap();
            let reader = SplitStorageReader::for_test(lower.clone())
                .with_storage_cache(cache)
                .with_timeout_policy(timeout_policy.clone());
            let start = Instant::now();
            let result = reader.get_slice(Path::new("foo/bar"), 10..100).await;
            assert!(
                lower.attempts.lock().unwrap().is_empty(),
                "both attempts must run"
            );
            if succeeds {
                let bytes = result.unwrap();
                assert_eq!(bytes.as_slice(), [retry_byte; 90]);
                // Tokio timers round deadlines to millisecond ticks.
                assert!(start.elapsed().as_millis().abs_diff(3_000) < 10);
            } else {
                assert_eq!(result.unwrap_err().kind(), StorageErrorKind::Timeout);
                assert!(start.elapsed().as_millis().abs_diff(4_000) < 10);
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn test_get_slice_stream_times_out_open_and_retries() {
        let timeout_policy = StorageTimeoutPolicy {
            min_throughtput_bytes_per_secs: 100_000,
            timeout_millis: 2_000,
            max_num_retries: 1,
        };
        for (second_delay, succeeds) in [(1, true), (5, false)] {
            let retry_byte = b'b';
            let lower = Arc::new(
                StorageWithDelay::new(vec![
                    (Duration::from_secs(5), b'a'),
                    (Duration::from_secs(second_delay), retry_byte),
                ])
                .with_delayed_stream_open(),
            );
            let reader = SplitStorageReader::for_test(lower.clone())
                .with_timeout_policy(timeout_policy.clone());
            let start = Instant::now();
            // Large range ensures open timeout uses `timeout_millis` rather than full-body time.
            let result = reader
                .get_slice_stream(Path::new("foo/bar"), 0..1_000_000)
                .await;
            assert!(
                lower.attempts.lock().unwrap().is_empty(),
                "both attempts must run"
            );
            if succeeds {
                let mut stream = result.unwrap();
                let mut prefix = [0; 4];
                stream.read_exact(&mut prefix).await.unwrap();
                assert_eq!(prefix, [retry_byte; 4]);
                assert!(start.elapsed().as_millis().abs_diff(3_000) < 10);
            } else {
                let err = result.err().expect("expected timeout error");
                assert_eq!(err.kind(), StorageErrorKind::Timeout);
                assert!(start.elapsed().as_millis().abs_diff(4_000) < 10);
            }
        }
    }

    #[tokio::test]
    async fn test_storage_errors_are_returned_without_retry() {
        let mut backend = crate::MockStorage::new();
        backend
            .expect_uri()
            .return_const(Uri::for_test("ram:///bucket"));
        backend
            .expect_get_slice_into()
            .times(1)
            .returning(|_, _, _| {
                Err(StorageErrorKind::NotFound.with_error(anyhow::anyhow!("missing object")))
            });
        backend
            .expect_get_slice_stream()
            .times(1)
            .returning(|_, _| {
                Err(StorageErrorKind::NotFound.with_error(anyhow::anyhow!("missing object")))
            });
        let reader = SplitStorageReader::for_test(Arc::new(backend)).with_timeout_policy(
            StorageTimeoutPolicy {
                min_throughtput_bytes_per_secs: 100_000,
                timeout_millis: 2_000,
                max_num_retries: 1,
            },
        );
        let path = Path::new("missing");
        let error = reader.get_slice(path, 0..3).await.unwrap_err();
        assert_eq!(error.kind(), StorageErrorKind::NotFound);
        let error = reader
            .get_slice_stream(path, 0..3)
            .await
            .err()
            .expect("expected not found error");
        assert_eq!(error.kind(), StorageErrorKind::NotFound);
    }

    #[tokio::test(start_paused = true)]
    async fn test_timeout_and_retry_get_slice() {
        let timeout_policy = StorageTimeoutPolicy {
            min_throughtput_bytes_per_secs: 100_000,
            timeout_millis: 2_000,
            max_num_retries: 1,
        };
        let path = Path::new("foo/bar");
        {
            let now = Instant::now();
            let storage_with_delay = StorageWithDelay::new(vec![
                (Duration::from_secs(5), 0),
                (Duration::from_secs(3), 0),
            ]);
            let reader = SplitStorageReader::for_test(Arc::new(storage_with_delay))
                .with_timeout_policy(timeout_policy.clone());
            assert_eq!(
                reader.get_slice(path, 10..100).await.unwrap_err().kind,
                StorageErrorKind::Timeout
            );
            let elapsed = now.elapsed().as_millis();
            assert!(elapsed.abs_diff(2 * 2_000) < 100);
        }
        {
            let now = Instant::now();
            let storage_with_delay = StorageWithDelay::new(vec![
                (Duration::from_secs(5), 0),
                (Duration::from_secs(1), 0),
            ]);
            let reader = SplitStorageReader::for_test(Arc::new(storage_with_delay))
                .with_timeout_policy(timeout_policy);
            assert!(reader.get_slice(path, 10..100).await.is_ok());
            let elapsed = now.elapsed().as_millis();
            assert!(elapsed.abs_diff(2_000 + 1_000) < 100);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn test_timeout_below_debouncer_retries_fresh_backend_call_for_shared_waiters() {
        let timeout_policy = StorageTimeoutPolicy {
            min_throughtput_bytes_per_secs: 100_000,
            timeout_millis: 2_000,
            max_num_retries: 1,
        };
        // First backend call stalls for 5s; second succeeds in 1s.
        // Because timeout/retry runs inside the debounced future, both concurrent callers share
        // the retried attempt and get `b'b'` after 3s (instead of re-joining the stalled 5s call).
        let lower = Arc::new(StorageWithDelay::new(vec![
            (Duration::from_secs(5), b'a'),
            (Duration::from_secs(1), b'b'),
        ]));
        let reader =
            SplitStorageReader::for_test(lower.clone()).with_timeout_policy(timeout_policy);
        let start = Instant::now();
        let (first, second) = tokio::join!(
            reader.get_slice(Path::new("foo/bar"), 10..100),
            reader.get_slice(Path::new("foo/bar"), 10..100),
        );
        assert_eq!(first.unwrap().as_slice(), [b'b'; 90]);
        assert_eq!(second.unwrap().as_slice(), [b'b'; 90]);
        assert!(lower.attempts.lock().unwrap().is_empty());
        assert!(start.elapsed().as_millis().abs_diff(3_000) < 10);
    }
}
