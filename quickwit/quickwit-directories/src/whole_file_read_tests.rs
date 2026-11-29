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
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use quickwit_common::uri::Uri;
use quickwit_storage::{
    BulkDeleteError, BundleFileRanges, OwnedBytes, PutPayload, RamStorageBuilder, SendableAsync,
    SplitBundle, SplitStorageReader, Storage, StorageResult,
};
use tantivy::Directory;
use tantivy::directory::FileHandle;
use tokio::io::AsyncRead;

use crate::hotcache::empty_hotcache_for_files;
use crate::split_directory::tests::LimitedMemoryReserver;
use crate::{ShortLivedCache, SplitDirectory};

const CONTENT: &[u8] = b"hello world";

#[derive(Debug)]
struct RecordingStorage {
    inner: Arc<dyn Storage>,
    reads: Mutex<Vec<(usize, usize)>>,
}

impl RecordingStorage {
    fn new(inner: Arc<dyn Storage>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            reads: Mutex::default(),
        })
    }

    fn drain_reads(&self) -> Vec<(usize, usize)> {
        std::mem::take(&mut *self.reads.lock().unwrap())
    }
}

#[async_trait]
impl Storage for RecordingStorage {
    async fn check_connectivity(&self) -> anyhow::Result<()> {
        self.inner.check_connectivity().await
    }

    async fn put(&self, path: &Path, payload: Box<dyn PutPayload>) -> StorageResult<()> {
        self.inner.put(path, payload).await
    }

    async fn copy_to(&self, path: &Path, output: &mut dyn SendableAsync) -> StorageResult<()> {
        self.inner.copy_to(path, output).await
    }

    async fn get_slice(&self, path: &Path, range: Range<usize>) -> StorageResult<OwnedBytes> {
        self.reads.lock().unwrap().push((range.start, range.len()));
        self.inner.get_slice(path, range).await
    }

    async fn get_slice_into(
        &self,
        path: &Path,
        range: Range<usize>,
        buffer: &mut [u8],
    ) -> StorageResult<()> {
        self.reads.lock().unwrap().push((range.start, range.len()));
        self.inner.get_slice_into(path, range, buffer).await
    }

    async fn get_slice_stream(
        &self,
        path: &Path,
        range: Range<usize>,
    ) -> StorageResult<Box<dyn AsyncRead + Send + Unpin>> {
        self.reads.lock().unwrap().push((range.start, range.len()));
        self.inner.get_slice_stream(path, range).await
    }

    async fn get_all(&self, path: &Path) -> StorageResult<OwnedBytes> {
        self.inner.get_all(path).await
    }

    async fn delete(&self, path: &Path) -> StorageResult<()> {
        self.inner.delete(path).await
    }

    async fn bulk_delete<'a>(&self, paths: &[&'a Path]) -> Result<(), BulkDeleteError> {
        self.inner.bulk_delete(paths).await
    }

    async fn file_num_bytes(&self, path: &Path) -> StorageResult<u64> {
        self.inner.file_num_bytes(path).await
    }

    fn uri(&self) -> &Uri {
        self.inner.uri()
    }
}

struct TestSetup {
    underlying: Arc<RecordingStorage>,
    split_directory: SplitDirectory,
    memory_reserver: Arc<LimitedMemoryReserver>,
    file_handle: Arc<dyn FileHandle>,
}

impl TestSetup {
    /// `test.term` contains `CONTENT`, and is eligible to whole-file reads if `eligible`.
    fn new(eligible: bool, memory_limit: u64) -> TestSetup {
        let path = Path::new("test.term");
        let ram_storage: Arc<dyn Storage> = Arc::new(
            RamStorageBuilder::default()
                .put("split", CONTENT)
                .build(),
        );
        let underlying = RecordingStorage::new(ram_storage);
        let reader = SplitStorageReader::for_test(underlying.clone());
        let files = HashMap::from([(path.to_path_buf(), 0..CONTENT.len() as u64)]);
        let bundle =
            SplitBundle::from_parts(reader, PathBuf::from("split"), BundleFileRanges { files });
        let hotcache = empty_hotcache_for_files(&[(path.to_path_buf(), CONTENT.len() as u64)]);
        let memory_reserver = LimitedMemoryReserver::new(memory_limit);
        let mut file_lengths: HashMap<PathBuf, usize> = HashMap::new();
        if eligible {
            file_lengths.insert(path.to_path_buf(), CONTENT.len());
        }
        let split_directory = SplitDirectory::open(
            bundle,
            OwnedBytes::new(hotcache),
            ShortLivedCache::Enabled(memory_reserver.clone()),
        )
        .unwrap()
        .with_whole_file_reads(file_lengths);
        let file_handle = split_directory.get_file_handle(path).unwrap();
        TestSetup {
            underlying,
            split_directory,
            memory_reserver,
            file_handle,
        }
    }

    /// The `(offset, num_bytes)` of the reads that reached the underlying storage.
    fn drain_underlying_reads(&self) -> Vec<(usize, usize)> {
        self.underlying.drain_reads()
    }
}

#[tokio::test]
async fn test_whole_file_read_serves_later_misses() {
    let setup = TestSetup::new(true, 100);
    let bytes = setup.file_handle.read_bytes_async(0..5).await.unwrap();
    assert_eq!(bytes.as_slice(), b"hello");
    let bytes = setup.file_handle.read_bytes_async(6..11).await.unwrap();
    assert_eq!(bytes.as_slice(), b"world");
    assert_eq!(setup.drain_underlying_reads(), [(0, CONTENT.len())]);
    assert_eq!(
        setup.split_directory.short_lived_cache_num_bytes(),
        CONTENT.len() as u64
    );
    assert_eq!(setup.memory_reserver.reserved(), CONTENT.len() as u64);
}

#[tokio::test]
async fn test_whole_file_read_concurrent_misses_read_once() {
    let setup = TestSetup::new(true, 100);
    let (hello_res, world_res) = futures::join!(
        setup.file_handle.read_bytes_async(0..5),
        setup.file_handle.read_bytes_async(6..11),
    );
    assert_eq!(hello_res.unwrap().as_slice(), b"hello");
    assert_eq!(world_res.unwrap().as_slice(), b"world");
    assert_eq!(setup.drain_underlying_reads(), [(0, CONTENT.len())]);
    assert_eq!(setup.memory_reserver.reserved(), CONTENT.len() as u64);
}

#[tokio::test]
async fn test_whole_file_read_not_eligible() {
    let setup = TestSetup::new(false, 100);
    setup.file_handle.read_bytes_async(0..5).await.unwrap();
    assert_eq!(setup.drain_underlying_reads(), [(0, 5)]);
    assert_eq!(setup.memory_reserver.reserved(), 5);
}

#[tokio::test]
async fn test_whole_file_read_falls_back_to_range_when_memory_unavailable() {
    let setup = TestSetup::new(true, 8);
    let bytes = setup.file_handle.read_bytes_async(0..5).await.unwrap();
    assert_eq!(bytes.as_slice(), b"hello");
    assert_eq!(setup.drain_underlying_reads(), [(0, 5)]);
    assert_eq!(setup.memory_reserver.reserved(), 5);
}
