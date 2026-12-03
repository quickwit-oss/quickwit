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

mod access_trace;
#[cfg(all(test, target_os = "linux"))]
mod disk_tests;
pub(crate) mod metrics;
#[cfg(test)]
mod tests;

use std::ops::Range;
use std::sync::{Arc, LazyLock};

use quickwit_common::get_from_env;
use quickwit_config::StorageCacheConfig;
use tokio::sync::Semaphore;

use crate::{FeuerIoQueues, StorageResolver};

pub(crate) static FALLTHROUGH_MIN_BYTES: LazyLock<usize> =
    LazyLock::new(|| get_from_env("QW_STORAGE_CACHE_FALLTHROUGH_MIN_BYTES", 20_000_000, false));
pub(crate) static FALLTHROUGH_DOWNLOADS: LazyLock<Semaphore> = LazyLock::new(|| {
    Semaphore::new(get_from_env(
        "QW_STORAGE_CACHE_FALLTHROUGH_MAX_IN_FLIGHT",
        32,
        false,
    ))
});

/// Optionally export native traces from an opened cache to `QW_FEUER_ACCESS_TRACE_URI`.
pub async fn attach_storage_cache_access_trace(
    cache: feuer::Cache,
    config: &StorageCacheConfig,
    resolver: &StorageResolver,
) -> anyhow::Result<feuer::Cache> {
    let destination = match std::env::var("QW_FEUER_ACCESS_TRACE_URI") {
        Ok(value) => value,
        Err(std::env::VarError::NotPresent) => return Ok(cache),
        Err(error) => return Err(error.into()),
    };
    let mut trace_config = config.clone();
    trace_config.disk_capacity = bytesize::ByteSize::b(cache.config().disk_capacity());
    let (storage, run) = access_trace::open_run(&destination, resolver, &trace_config).await?;
    Ok(access_trace::attach(cache, storage, run))
}

/// Open `storage_cache` synchronously with shared disk I/O queues.
/// Memory-only caches need no directory or runtime.
/// Disk initialization blocks and requires an entered Tokio runtime.
/// Model each source request's fixed retrieval cost as 256,000 equivalent bytes.
pub fn open_storage_cache(
    config: &StorageCacheConfig,
    queues: &FeuerIoQueues,
) -> anyhow::Result<feuer::Cache> {
    let scorer = Arc::new(feuer::FetchCostScorer {
        cost_per_request: 256_000.0,
        ..Default::default()
    });
    // Averages ~1MB per entry on a live system benchmark
    queues.open(config, "storage_cache", "storage", scorer, 1, 1024 * 1024)
}

pub(crate) fn split_slice_key<'a>(
    object_uri: &'a str,
    byte_range: &Range<usize>,
) -> (&'static str, &'a str, usize, usize) {
    (
        "split-slice-v1",
        object_uri,
        byte_range.start,
        byte_range.end,
    )
}

#[cfg(all(test, target_os = "linux"))]
pub(crate) fn config_for_test(path: impl AsRef<std::path::Path>) -> StorageCacheConfig {
    StorageCacheConfig {
        directory: Some(path.as_ref().to_path_buf()),
        disk_capacity: bytesize::ByteSize::mib(512),
        memory_capacity: bytesize::ByteSize::mib(8),
    }
}

#[cfg(test)]
mod slice_tests {
    use std::io;
    use std::path::Path;

    use quickwit_common::uri::Uri;
    use tokio::io::AsyncReadExt;

    use super::*;
    use crate::SplitStorageReader;

    #[test]
    fn test_memory_only_storage_cache_needs_no_directory_or_runtime() {
        let config = StorageCacheConfig {
            directory: None,
            disk_capacity: bytesize::ByteSize::b(0),
            memory_capacity: bytesize::ByteSize::mb(1),
        };
        open_storage_cache(&config, &FeuerIoQueues::default()).unwrap();
    }

    #[tokio::test]
    async fn test_get_slice_stream_serves_cache_hit_and_does_not_insert_on_miss() {
        let mut backend = crate::MockStorage::new();
        backend
            .expect_uri()
            .return_const(Uri::for_test("ram:///bucket"));
        backend
            .expect_get_slice_into()
            .times(1)
            .returning(|_, range, mut buffer| {
                buffer.as_mut().copy_from_slice(&b"hello world"[range]);
                Ok(buffer)
            });
        backend
            .expect_get_slice_stream()
            .times(2)
            .returning(|_, range| Ok(Box::new(io::Cursor::new(b"hello world"[range].to_vec()))));

        let cache = feuer::Cache::builder()
            .memory_capacity(1024)
            .open()
            .unwrap();
        let reader = SplitStorageReader::for_test(Arc::new(backend)).with_storage_cache(cache);
        let path = Path::new("split");

        // Populate `0..5` via buffered read; streaming that exact range must hit cache.
        assert_eq!(
            reader.get_slice(path, 0..5).await.unwrap().as_slice(),
            b"hello"
        );
        let mut buf = Vec::new();
        reader
            .get_slice_stream(path, 0..5)
            .await
            .unwrap()
            .read_to_end(&mut buf)
            .await
            .unwrap();
        assert_eq!(buf, b"hello");

        // Streaming an uncached range must miss twice (never inserted into Feuer).
        for _ in 0..2 {
            buf.clear();
            reader
                .get_slice_stream(path, 6..11)
                .await
                .unwrap()
                .read_to_end(&mut buf)
                .await
                .unwrap();
            assert_eq!(buf, b"world");
        }
    }

    #[tokio::test]
    async fn test_cache_miss_does_not_wait_for_fallthrough_capacity() {
        let mut permits = Vec::new();
        while let Ok(permit) = FALLTHROUGH_DOWNLOADS.try_acquire() {
            permits.push(permit);
        }
        let payload = vec![42; 20_000_000];
        let cache = feuer::Cache::builder()
            .memory_capacity(1024)
            .open()
            .unwrap();
        let reader = SplitStorageReader::for_test(Arc::new(
            crate::RamStorageBuilder::default()
                .put("split", &payload)
                .build(),
        ))
        .with_storage_cache(cache);
        let bytes = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            reader.get_slice(Path::new("split"), 0..payload.len()),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(bytes.as_slice(), payload);
    }

    #[test]
    fn test_split_slice_keys_include_uri_and_both_bounds() {
        let cache = feuer::Cache::builder()
            .memory_capacity(1024)
            .open()
            .unwrap();
        let hash_key =
            |uri: &str, range: &Range<usize>| cache.hash_key(&split_slice_key(uri, range));
        let key = hash_key("s3://bucket/a.split", &(1..4));
        assert_eq!(key, hash_key("s3://bucket/a.split", &(1..4)));
        for (uri, range) in [
            ("s3://other/a.split", 1..4),
            ("s3://bucket/a.split", 0..4),
            ("s3://bucket/a.split", 1..5),
            ("s3://bucket/a.split:1:4", 1..4),
        ] {
            assert_ne!(key, hash_key(uri, &range));
        }
        assert_ne!(key, cache.hash_key("s3://bucket/a.split"));
    }
}
