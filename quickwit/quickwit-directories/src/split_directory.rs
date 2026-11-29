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
use std::sync::Arc;
use std::{fmt, io};

use async_trait::async_trait;
use futures::stream::BoxStream;
use quickwit_storage::{OwnedBytes, SplitBundle};
use tantivy::directory::FileHandle;
use tantivy::directory::error::OpenReadError;
use tantivy::{Directory, HasLen};
use tracing::{error, instrument};

use crate::byte_range_cache::{ByteRangeCache, FileByteRangeCache};
use crate::hotcache::{StaticDirectoryCache, StaticSliceCache};
use crate::whole_file_read::WholeFileReads;

/// Returned when reserving memory would go over the warmup memory limit of a split search.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OutOfMemoryError;

impl fmt::Display for OutOfMemoryError {
    fn fmt(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        write!(formatter, "out of warmup memory")
    }
}

impl std::error::Error for OutOfMemoryError {}

impl From<OutOfMemoryError> for io::Error {
    fn from(out_of_memory_error: OutOfMemoryError) -> io::Error {
        io::Error::new(io::ErrorKind::OutOfMemory, out_of_memory_error)
    }
}

/// Memory reserved for a read in progress, released on drop except for bytes kept via
/// [`Self::keep`].
#[must_use = "dropping a memory reservation releases its memory right away"]
pub struct MemoryReservation<'a> {
    memory_reserver: &'a dyn MemoryReserver,
    num_bytes: u64,
}

impl<'a> MemoryReservation<'a> {
    /// Contract: only called by [`MemoryReserver::reserve_memory`] for `num_bytes` it just
    /// reserved.
    pub fn new(memory_reserver: &'a dyn MemoryReserver, num_bytes: u64) -> MemoryReservation<'a> {
        MemoryReservation {
            memory_reserver,
            num_bytes,
        }
    }

    /// Keeps `num_kept_bytes` reserved and releases the rest on drop.
    pub fn keep(mut self, num_kept_bytes: u64) {
        debug_assert!(num_kept_bytes <= self.num_bytes);
        self.num_bytes = self.num_bytes.saturating_sub(num_kept_bytes);
    }
}

impl Drop for MemoryReservation<'_> {
    fn drop(&mut self) {
        if self.num_bytes > 0 {
            self.memory_reserver.release_memory(self.num_bytes);
        }
    }
}

/// Reserves memory for async reads cached in [`SplitDirectory`]'s short-lived cache.
#[async_trait]
pub trait MemoryReserver: Send + Sync + 'static {
    /// Reserves `num_bytes` before an async cache-miss read.
    ///
    /// May wait until memory is available, or fail immediately with [`OutOfMemoryError`] (mapped
    /// to `io::ErrorKind::OutOfMemory` without reading from storage). Contract: called before
    /// reading, so the caller must not hold locks another read waits on.
    async fn reserve_memory(
        &self,
        num_bytes: u64,
    ) -> Result<MemoryReservation<'_>, OutOfMemoryError>;

    /// Reserves memory for bytes a read would like to cache but does not need (see
    /// [`SplitDirectory::with_whole_file_reads`]). Never waits: returns `None` if the memory is not
    /// available right now.
    fn try_reserve_optional_memory(&self, num_bytes: u64) -> Option<MemoryReservation<'_>>;

    /// Releases `num_bytes` reserved earlier and not kept in the cache.
    ///
    /// Contract: called from `Drop` (including during unwind), so it must not panic or double-free.
    fn release_memory(&self, num_bytes: u64);
}

/// Configuration for [`SplitDirectory`]'s per-split short-lived cache.
#[derive(Clone, Default)]
pub enum ShortLivedCache {
    /// No short-lived cache; hotcache misses read directly from [`SplitBundle`].
    #[default]
    Disabled,
    /// Caches hotcache misses in memory for this split search, reserving warmup memory through the
    /// given [`MemoryReserver`] until this directory is dropped.
    Enabled(Arc<dyn MemoryReserver>),
}

/// Static Tantivy [`Directory`] over a [`SplitBundle`].
///
/// - `read_bytes`: `hotcache` -> `short_lived_cache` -> unsupported-sync-read error
/// - `read_bytes_async`: `hotcache` -> `short_lived_cache` (reserving memory via
///   [`MemoryReserver`]) -> [`SplitBundle::get_slice`]
/// - `stream_ranges`: bypasses caches, coalesces nearby ranges -> [`SplitBundle::get_slice_stream`]
#[derive(Clone)]
pub struct SplitDirectory {
    bundle: SplitBundle,
    hotcache: Arc<StaticDirectoryCache>,
    short_lived_cache: Option<(ByteRangeCache, Arc<dyn MemoryReserver>)>,
    whole_file_reads_opt: Option<Arc<WholeFileReads>>,
}

impl fmt::Debug for SplitDirectory {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "SplitDirectory({:?})", self.bundle)
    }
}

impl SplitDirectory {
    /// Opens a `SplitDirectory` over `bundle` using its serialized `hotcache_bytes`.
    pub fn open(
        bundle: SplitBundle,
        hotcache_bytes: OwnedBytes,
        short_lived_cache: ShortLivedCache,
    ) -> anyhow::Result<Self> {
        let hotcache = Arc::new(StaticDirectoryCache::open(hotcache_bytes)?);
        let short_lived_cache = match short_lived_cache {
            ShortLivedCache::Disabled => None,
            ShortLivedCache::Enabled(memory_reserver) => {
                Some((ByteRangeCache::default(), memory_reserver))
            }
        };
        Ok(Self {
            bundle,
            hotcache,
            short_lived_cache,
            whole_file_reads_opt: None,
        })
    }

    /// Widens the async cache misses of the files in `file_lengths` to the whole file, so that a
    /// cross-request cache keyed on byte ranges serves every later read of the file from one entry.
    ///
    /// Concurrent misses on a file share one read. The whole file is reserved with
    /// [`MemoryReserver::try_reserve_optional_memory`]; on refusal, only the requested range is
    /// read. Sync and streaming reads are never widened.
    pub fn with_whole_file_reads(mut self, file_lengths: HashMap<PathBuf, usize>) -> Self {
        self.whole_file_reads_opt = Some(Arc::new(WholeFileReads::new(file_lengths)));
        self
    }

    /// Bytes currently held in the per-split short-lived cache (`0` when disabled).
    pub fn short_lived_cache_num_bytes(&self) -> u64 {
        self.short_lived_cache
            .as_ref()
            .map(|(cache, _)| cache.get_num_bytes())
            .unwrap_or(0)
    }

    /// All files listed in the hotcache and their full byte lengths.
    pub fn get_file_lengths(&self) -> Vec<(PathBuf, u64)> {
        self.hotcache.get_file_lengths()
    }

    /// Sum of all file lengths excluding doc store files.
    pub fn num_bytes_without_doc_store(&self) -> u64 {
        self.get_file_lengths()
            .iter()
            .filter(|(path, _)| !path.to_string_lossy().ends_with("store"))
            .map(|(_, file_length)| *file_length)
            .sum()
    }
}

pub(crate) struct SplitFileHandle {
    pub(crate) path: PathBuf,
    file_length: u64,
    pub(crate) bundle: SplitBundle,
    hotcache: Arc<StaticSliceCache>,
    short_lived_cache: Option<(FileByteRangeCache, Arc<dyn MemoryReserver>)>,
    pub(crate) whole_file_reads_opt: Option<Arc<WholeFileReads>>,
}

impl fmt::Debug for SplitFileHandle {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "SplitFileHandle({:?})", self.path)
    }
}

impl HasLen for SplitFileHandle {
    fn len(&self) -> usize {
        self.file_length as usize
    }
}

#[async_trait]
impl FileHandle for SplitFileHandle {
    fn read_bytes(&self, byte_range: Range<usize>) -> io::Result<OwnedBytes> {
        if let Some(found_bytes) = self.hotcache.try_read_bytes(byte_range.clone()) {
            return Ok(found_bytes);
        }
        if let Some((cache, _)) = &self.short_lived_cache
            && let Some(found_bytes) = cache.get_slice(byte_range)
        {
            return Ok(found_bytes);
        }
        Err(unsupported_sync_read(&self.path))
    }

    #[instrument(
        level = "debug",
        fields(path = %self.path.to_string_lossy(), byte_range_size = byte_range.end - byte_range.start),
        skip(self)
    )]
    async fn read_bytes_async(&self, byte_range: Range<usize>) -> io::Result<OwnedBytes> {
        if let Some(found_bytes) = self.hotcache.try_read_bytes(byte_range.clone()) {
            return Ok(found_bytes);
        }
        let Some((cache, memory_reserver)) = &self.short_lived_cache else {
            return Ok(self.bundle.get_slice(&self.path, byte_range).await?);
        };
        if let Some(found_bytes) = cache.get_slice(byte_range.clone()) {
            return Ok(found_bytes);
        }
        if let Some(found_bytes) = self
            .read_whole_file_slice(byte_range.clone(), cache, memory_reserver)
            .await?
        {
            return Ok(found_bytes);
        }
        let reservation = memory_reserver
            .reserve_memory(byte_range.len() as u64)
            .await?;
        let read_bytes = self
            .bundle
            .get_slice(&self.path, byte_range.clone())
            .await?;
        let num_added_bytes = cache.put_slice(byte_range, read_bytes.clone());
        reservation.keep(num_added_bytes);
        Ok(read_bytes)
    }

    fn stream_ranges(
        &self,
        ranges: Box<dyn Iterator<Item = Range<usize>> + Send>,
    ) -> BoxStream<'_, io::Result<OwnedBytes>> {
        crate::coalesced_range_stream::stream_ranges(&self.bundle, &self.path, ranges)
    }
}

impl Directory for SplitDirectory {
    fn get_file_handle(&self, path: &Path) -> Result<Arc<dyn FileHandle>, OpenReadError> {
        let file_length = self
            .hotcache
            .get_file_length(path)
            .ok_or_else(|| OpenReadError::FileDoesNotExist(path.to_owned()))?;
        let short_lived_cache = self
            .short_lived_cache
            .as_ref()
            .map(|(cache, memory_reserver)| (cache.get_file_cache(path), memory_reserver.clone()));
        Ok(Arc::new(SplitFileHandle {
            path: path.to_path_buf(),
            file_length,
            bundle: self.bundle.clone(),
            hotcache: self.hotcache.get_slice(path),
            short_lived_cache,
            whole_file_reads_opt: self.whole_file_reads_opt.clone(),
        }))
    }

    fn exists(&self, path: &Path) -> Result<bool, OpenReadError> {
        Ok(self.hotcache.get_file_length(path).is_some())
    }

    fn atomic_read(&self, path: &Path) -> Result<Vec<u8>, OpenReadError> {
        let file_handle = self.get_file_handle(path)?;
        let len = file_handle.len();
        let owned_bytes = file_handle
            .read_bytes(0..len)
            .map_err(|io_error| OpenReadError::wrap_io_error(io_error, path.to_path_buf()))?;
        Ok(owned_bytes.as_slice().to_vec())
    }

    crate::read_only_directory!();
}

fn unsupported_sync_read(path: &Path) -> io::Error {
    let error =
        "unsupported operation: `SplitDirectory` only supports async reads for uncached data";
    error!(error, ?path);
    io::Error::other(format!("{error}: {}", path.display()))
}

#[cfg(test)]
pub(crate) mod tests {
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicU64, Ordering};

    use quickwit_storage::{
        BundleFileRanges, DownloadCounters, RamStorageBuilder, SplitStorageReader, Storage,
    };
    use tantivy::directory::RamDirectory;
    use tantivy::schema::{STRING, Schema};
    use tantivy::{Index, IndexWriter, doc};
    use tantivy_fst::Regex;

    use super::*;
    use crate::hotcache::{empty_hotcache_for_files, write_hotcache};

    pub(crate) struct LimitedMemoryReserver {
        limit: u64,
        reserved: AtomicU64,
    }

    impl LimitedMemoryReserver {
        pub(crate) fn new(limit: u64) -> Arc<Self> {
            Arc::new(Self {
                limit,
                reserved: AtomicU64::new(0),
            })
        }

        pub(crate) fn reserved(&self) -> u64 {
            self.reserved.load(Ordering::Relaxed)
        }
    }

    #[async_trait]
    impl MemoryReserver for LimitedMemoryReserver {
        async fn reserve_memory(
            &self,
            num_bytes: u64,
        ) -> Result<MemoryReservation<'_>, OutOfMemoryError> {
            self.try_reserve_optional_memory(num_bytes)
                .ok_or(OutOfMemoryError)
        }

        fn try_reserve_optional_memory(&self, num_bytes: u64) -> Option<MemoryReservation<'_>> {
            self.reserved
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |reserved| {
                    (reserved + num_bytes <= self.limit).then_some(reserved + num_bytes)
                })
                .ok()?;
            Some(MemoryReservation::new(self, num_bytes))
        }

        fn release_memory(&self, num_bytes: u64) {
            self.reserved.fetch_sub(num_bytes, Ordering::Relaxed);
        }
    }

    fn enabled_cache(reserver: &Arc<LimitedMemoryReserver>) -> ShortLivedCache {
        ShortLivedCache::Enabled(reserver.clone())
    }

    fn single_file_dir(
        storage: Arc<dyn Storage>,
        short_lived_cache: ShortLivedCache,
    ) -> (SplitDirectory, Arc<DownloadCounters>) {
        let hotcache = empty_hotcache_for_files(&[
            (PathBuf::from("test"), 11),
            (PathBuf::from("ignored.store"), 1000),
        ]);
        let reader = SplitStorageReader::for_test(storage);
        let counters = reader.download_counters().clone();
        let files = HashMap::from([(PathBuf::from("test"), 0..11)]);
        let bundle =
            SplitBundle::from_parts(reader, PathBuf::from("split"), BundleFileRanges { files });
        let dir =
            SplitDirectory::open(bundle, OwnedBytes::new(hotcache), short_lived_cache).unwrap();
        (dir, counters)
    }

    #[tokio::test]
    async fn test_short_lived_cache_and_memory_reservation() {
        let ram_storage: Arc<dyn Storage> = Arc::new(
            RamStorageBuilder::default()
                .put("split", b"hello world")
                .build(),
        );
        let reserver = LimitedMemoryReserver::new(10);
        let (dir, counters) = single_file_dir(ram_storage.clone(), enabled_cache(&reserver));
        assert_eq!(dir.num_bytes_without_doc_store(), 11);
        let handle = dir.get_file_handle(Path::new("test")).unwrap();

        // Miss reserves memory; repeat read hits cache without another backend request.
        handle.read_bytes_async(0..5).await.unwrap();
        handle.read_bytes_async(0..5).await.unwrap();
        assert_eq!((reserver.reserved(), counters.snapshot().1), (5, 1));

        // Overlapping miss: 3..5 is already cached, only 5..8 stays reserved.
        handle.read_bytes_async(3..8).await.unwrap();
        assert_eq!(counters.snapshot().1, 2);
        assert_eq!(
            (dir.short_lived_cache_num_bytes(), reserver.reserved()),
            (8, 8)
        );

        // Warmed ranges can be read synchronously; unwarmed sync reads fail.
        assert_eq!(handle.read_bytes(0..8).unwrap().as_slice(), b"hello wo");
        assert!(handle.read_bytes(0..11).is_err());

        // Exceeding the memory limit returns OutOfMemory without touching storage.
        let err = handle.read_bytes_async(8..11).await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::OutOfMemory);
        assert_eq!((counters.snapshot().1, reserver.reserved()), (2, 8));

        // Disabled short-lived cache reads directly from storage every time.
        let (uncached_dir, uncached_counters) =
            single_file_dir(ram_storage, ShortLivedCache::Disabled);
        let uncached = uncached_dir.get_file_handle(Path::new("test")).unwrap();
        assert_eq!(
            uncached.read_bytes_async(0..5).await.unwrap().as_slice(),
            b"hello"
        );
        uncached.read_bytes_async(0..5).await.unwrap();
        assert_eq!(uncached_counters.snapshot().1, 2);

        // Failed backend reads (missing split object) release their memory reservation.
        let err_reserver = LimitedMemoryReserver::new(100);
        let empty_storage = Arc::new(RamStorageBuilder::default().build());
        let (failing_dir, _) = single_file_dir(empty_storage, enabled_cache(&err_reserver));
        let failing_handle = failing_dir.get_file_handle(Path::new("test")).unwrap();
        assert!(failing_handle.read_bytes_async(0..5).await.is_err());
        assert_eq!(err_reserver.reserved(), 0);
    }

    #[tokio::test]
    async fn test_automaton_bitset_bypasses_short_lived_cache_and_memory_budget()
    -> tantivy::Result<()> {
        let ram_dir = RamDirectory::create();
        let mut schema = Schema::builder();
        let field = schema.add_text_field("field", STRING);
        let index = Index::create(ram_dir.clone(), schema.build(), Default::default())?;
        let mut writer: IndexWriter = index.writer_with_num_threads(1, 15_000_000)?;
        for value in ["a", "m", "z"] {
            writer.add_document(doc!(field => value))?;
        }
        writer.commit()?;

        let mut hotcache = Vec::new();
        write_hotcache(ram_dir.clone(), &mut hotcache)?;
        let mut split_bytes = Vec::new();
        let mut files = HashMap::new();
        for path in index
            .load_metas()?
            .list_segment_files()
            .into_iter()
            .chain([PathBuf::from("meta.json"), PathBuf::from(".managed.json")])
        {
            if let Ok(bytes) = ram_dir.atomic_read(&path) {
                let start = split_bytes.len() as u64;
                split_bytes.extend_from_slice(&bytes);
                files.insert(path, start..split_bytes.len() as u64);
            }
        }
        let backend = Arc::new(
            RamStorageBuilder::default()
                .put("split", &split_bytes)
                .build(),
        );
        let reader = SplitStorageReader::for_test(backend);
        let counters = reader.download_counters().clone();
        let bundle =
            SplitBundle::from_parts(reader, PathBuf::from("split"), BundleFileRanges { files });
        let budget_bytes = 32 * 1024 * 1024;
        let reserver = LimitedMemoryReserver::new(budget_bytes);
        let split_dir =
            SplitDirectory::open(bundle, OwnedBytes::new(hotcache), enabled_cache(&reserver))
                .unwrap();

        let index = Index::open(split_dir.clone())?;
        let searcher = index.reader()?.searcher();
        let segment = searcher.segment_reader(0);
        let inverted_index = segment.inverted_index(field)?;
        assert_eq!(counters.snapshot().1, 0);
        let initial_cached = split_dir.short_lived_cache_num_bytes();
        let _full = reserver
            .reserve_memory(budget_bytes - reserver.reserved())
            .await
            .unwrap();
        let subset = inverted_index
            .create_bitset_for_automaton(
                Regex::new("a|z").unwrap(),
                segment.max_doc(),
                |task| async move { task() },
            )
            .await?;
        assert!(subset.len() == 2 && subset.contains(0) && subset.contains(2));
        assert_eq!(split_dir.short_lived_cache_num_bytes(), initial_cached);
        assert!(counters.snapshot().1 > 0);
        Ok(())
    }
}
