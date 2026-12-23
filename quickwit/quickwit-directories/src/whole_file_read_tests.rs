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
use std::path::{Path, PathBuf};
use std::sync::Arc;

use quickwit_storage::ByteRangeCache;
use tantivy::Directory;
use tantivy::directory::{FileHandle, RamDirectory};

use crate::caching_directory::tests::{LimitedMemoryReserver, debug_proxy_directory_with_file};
use crate::{CachingDirectory, DebugProxyDirectory};

const CONTENT: &[u8] = b"hello world";

struct TestSetup {
    underlying: Arc<DebugProxyDirectory<RamDirectory>>,
    cache: ByteRangeCache,
    memory_reserver: Arc<LimitedMemoryReserver>,
    file_handle: Arc<dyn FileHandle>,
}

impl TestSetup {
    /// `test.term` contains `CONTENT`, and is eligible to whole-file reads if `eligible`.
    fn new(eligible: bool, memory_limit: u64) -> TestSetup {
        let path = Path::new("test.term");
        let underlying = debug_proxy_directory_with_file(path, CONTENT);
        let cache = ByteRangeCache::with_infinite_capacity();
        let memory_reserver = LimitedMemoryReserver::new(memory_limit);
        let mut file_lengths: HashMap<PathBuf, usize> = HashMap::new();
        if eligible {
            file_lengths.insert(path.to_path_buf(), CONTENT.len());
        }
        let caching_directory = CachingDirectory::new(underlying.clone(), cache.clone())
            .with_memory_reserver(memory_reserver.clone())
            .with_whole_file_reads(file_lengths);
        let file_handle = caching_directory.get_file_handle(path).unwrap();
        TestSetup {
            underlying,
            cache,
            memory_reserver,
            file_handle,
        }
    }

    /// The `(offset, num_bytes)` of the reads that reached the underlying directory.
    fn drain_underlying_reads(&self) -> Vec<(usize, usize)> {
        self.underlying
            .drain_read_operations()
            .map(|read_operation| (read_operation.offset, read_operation.num_bytes))
            .collect()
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
    assert_eq!(setup.cache.get_num_bytes(), CONTENT.len() as u64);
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
