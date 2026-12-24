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

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use anyhow::Context;
use bytesize::ByteSize;
use quickwit_common::fs::get_cache_directory_path;
use quickwit_common::split_file;
use quickwit_config::IndexerConfig;
use quickwit_directories::BundleDirectory;
use quickwit_proto::types::SplitId;
use quickwit_storage::StorageResult;
use tantivy::Directory;
use tantivy::directory::{Advice, MmapDirectory};
use tracing::{debug, error, warn};
use ulid::Ulid;

use super::SplitStoreQuota;
use crate::no_fsync_mmap_directory::is_split_scratch_fsync_enabled;

// TODO Make this configurable.
const SPLIT_MAX_AGE: Duration = Duration::from_hours(48); // 2 days

pub fn get_tantivy_directory_from_split_bundle(
    split_file: &Path,
) -> StorageResult<Box<dyn Directory>> {
    let mmap_directory = MmapDirectory::open_with_madvice(
        split_file.parent().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotFound,
                format!("couldn't find parent for {}", split_file.display()),
            )
        })?,
        Advice::Sequential,
    )?;
    let split_fileslice = mmap_directory.open_read(Path::new(&split_file))?;
    Ok(Box::new(BundleDirectory::open_split(split_fileslice)?))
}

/// Returns the number of bytes held in a given directory.
async fn num_bytes_in_folder(directory_path: &Path) -> io::Result<ByteSize> {
    let mut total_bytes = 0;
    let mut read_dir = tokio::fs::read_dir(directory_path).await?;
    while let Some(dir_entry) = read_dir.next_entry().await? {
        let metadata = dir_entry.metadata().await?;
        if metadata.is_file() {
            total_bytes += metadata.len();
        } else {
            warn!(
                "Unexpected directory found in split cache. {:?}",
                dir_entry.path()
            );
        }
    }
    Ok(ByteSize(total_bytes))
}

/// Syncs the files held in a given directory, then the directory itself.
async fn sync_folder(directory_path: &Path) -> io::Result<()> {
    let mut read_dir = tokio::fs::read_dir(directory_path).await?;

    while let Some(dir_entry) = read_dir.next_entry().await? {
        if dir_entry.file_type().await?.is_file() {
            let file = tokio::fs::File::open(dir_entry.path()).await?;
            file.sync_data().await?;
        }
    }
    tokio::fs::File::open(directory_path)
        .await?
        .sync_data()
        .await
}

/// Recovers the creation time of a split from its id.
///
/// TEMPORARY: the indexing split store is slated for removal once the compactor service lands.
///
/// Split IDs are either a plain 26-char ULID or the prefixed form produced when
/// `QW_RANDOM_SPLIT_PREFIX` is enabled: `<4 random chars>_<22 body chars>` (27 chars).
/// In the prefixed form the original ULID is reconstructed as `body + prefix` before parsing.
/// IDs that do not parse as a valid ULID fall back to now, treating them as freshly created.
fn split_creation_time(split_id: &SplitId) -> SystemTime {
    let s = split_id.as_str();
    // Detect the prefixed format by checking for `_` at byte position 4.
    let ulid_str: std::borrow::Cow<str> = if s.len() == 27 && s.as_bytes()[4] == b'_' {
        let prefix = &s[..4]; // chars 22-25 of the original ULID
        let body = &s[5..]; // chars 0-21 of the original ULID
        format!("{body}{prefix}").into()
    } else {
        s.into()
    };
    if let Ok(ulid) = Ulid::from_string(&ulid_str) {
        ulid.datetime()
    } else {
        SystemTime::now()
    }
}

/// The local split store is a cache for freshly indexed splits.
///
/// In order to save the cost of an extra write, we store splits in the form
/// of a directory and the split bundles are built upon upload.
#[derive(Debug, Clone, PartialEq, Eq)]
struct SplitFolder {
    created_at: SystemTime,
    split_id: SplitId,
    num_bytes: ByteSize,
}

/// Orders `SplitFolder`s for eviction: oldest `created_at` first, ties broken by
/// insertion order (`insertion_seq`) rather than by `split_id`.
#[derive(Debug, Clone, PartialEq, Eq, Ord, PartialOrd)]
struct SplitFolderOrderKey {
    created_at: SystemTime,
    insertion_seq: u64,
}

impl SplitFolder {
    /// Creates a new `SplitFolder`.
    ///
    /// There are no specific constraints on `path`.
    pub async fn create(split_id: SplitId, path: &Path) -> io::Result<Self> {
        let num_bytes = num_bytes_in_folder(path).await?;
        let created_at = split_creation_time(&split_id);
        Ok(SplitFolder {
            created_at,
            split_id,
            num_bytes,
        })
    }
}

fn split_id_from_split_folder(dir_path: &Path) -> Option<SplitId> {
    dir_path
        .file_name()?
        .to_str()?
        .strip_suffix(".split")
        .map(SplitId::from)
}

/// The [`IndexingSplitCache`] is a local cache used to improve the performance of indexing nodes.
/// Its purpose is simple: when a new split is freshly created, it is usually merged
/// very rapidly after.
///
/// In order to prevent this merge from forcing its download, we store it in the
/// [`IndexingSplitCache`]. This store is just a cache: a cache miss is acceptable and
/// just means that the split will be downloaded again.
///
/// The indexing split cache eviction policy however, is rather uncommon.
/// On our happy path, a split is stored into the cache, and is then used only once
/// to undergo a merge.
///
/// For this reason, we simply offer a way to `move splits into the cache`,
/// and `move splits out of the cache`. A split is removed from the split cache
/// after its first access.
///
/// Of course a failed merge could require accessing a given split more than once. In that
/// case the split will be downloaded again.
///
/// The cache size is limited by 3 things:
/// - a maximum number of splits as defined in the `SplitStoreQuota`.
/// - a maximum number of bytes as defined in the `SplitStoreQuota`.
/// - finally, we evict older splits to make sure that the newest split and the oldest split only
///   differ by at most `SPLIT_MAX_AGE`.
///
/// The point of this final rule invariant is to make sure that the disk space will be
/// released if the cache is NOT under pressure but some splits are actually useless.
///
/// When adding a new split into the cache, if adding the split would break one of the following
/// limit, we simply remove split one by one starting by the oldest first, until the split
/// can be added.
pub struct IndexingSplitCache {
    inner: Arc<Mutex<InnerSplitCache>>,
}

struct InnerSplitCache {
    split_registry: SplitFolderRegistry,
    pending_inserts: HashSet<SplitId>,
    pending_move_outs: HashSet<SplitId>,
    split_store_folder: PathBuf,
}

struct SplitFolderRegistry {
    /// Splits owned by the local split store, which reside in the split_store_folder.
    ///
    /// Entries are ordered by `SplitFolderOrderKey` (see its `Ord` impl), so iteration order
    /// matches creation order and the oldest split is the set's first element. We evict the oldest
    /// split first. Note this is not an LRU strategy because we do not care about the last access
    /// time, but we only consider the creation time.
    split_folders: BTreeMap<SplitFolderOrderKey, SplitFolder>,
    /// Index from `split_id` to the key used in `split_folders`, so that a split can be
    /// removed by id without recomputing `created_at` (which is not deterministic for split ids
    /// that do not parse as a ULID).
    key_by_split_id: HashMap<SplitId, SplitFolderOrderKey>,
    /// Monotonically increasing counter used as the tiebreaker component of `SplitFolderOrderKey`.
    next_insertion_seq: u64,
    /// Number of splits currently reserved for in-flight inserts or move-outs.
    reserved_num_splits: usize,
    /// Total bytes currently reserved for in-flight inserts or move-outs.
    reserved_num_bytes: ByteSize,
    /// The split store quota shared among all indexing split stores.
    split_store_quota: SplitStoreQuota,
}

impl SplitFolderRegistry {
    pub fn with_quota(split_store_quota: SplitStoreQuota) -> SplitFolderRegistry {
        SplitFolderRegistry {
            split_folders: BTreeMap::default(),
            key_by_split_id: HashMap::default(),
            next_insertion_seq: 0,
            reserved_num_splits: 0,
            reserved_num_bytes: ByteSize::default(),
            split_store_quota,
        }
    }

    /// Returns an iterator over the split folders sorted by creation time.
    #[cfg(any(test, feature = "testsuite"))]
    fn iter(&self) -> impl Iterator<Item = SplitFolder> + '_ {
        self.split_folders.values().cloned()
    }

    fn contains(&self, split_id: &SplitId) -> bool {
        self.key_by_split_id.contains_key(split_id)
    }

    fn can_fit_after_evicting_committed(&self, incoming_num_bytes: ByteSize) -> bool {
        if self.reserved_num_splits >= self.split_store_quota.max_num_splits() {
            return false;
        }
        match self
            .reserved_num_bytes
            .as_u64()
            .checked_add(incoming_num_bytes.as_u64())
        {
            Some(total) => total <= self.split_store_quota.max_num_bytes().as_u64(),
            None => false,
        }
    }

    /// Reserves space in `split_store_quota` before the split is moved into the cache directory
    /// or while an outgoing split could still be restored on failure.
    fn reserve(&mut self, num_bytes: ByteSize) {
        self.reserved_num_splits += 1;
        self.reserved_num_bytes = ByteSize(self.reserved_num_bytes.as_u64() + num_bytes.as_u64());
        self.split_store_quota.add_split(num_bytes);
    }

    fn release_reservation(&mut self, num_bytes: ByteSize) {
        self.reserved_num_splits -= 1;
        self.reserved_num_bytes = ByteSize(self.reserved_num_bytes.as_u64() - num_bytes.as_u64());
        self.split_store_quota.remove_split(num_bytes);
    }

    /// Publishes a previously reserved `SplitFolder` into `split_folders` and `key_by_split_id`.
    fn commit_reserved(&mut self, split_folder: SplitFolder) {
        self.reserved_num_splits -= 1;
        self.reserved_num_bytes =
            ByteSize(self.reserved_num_bytes.as_u64() - split_folder.num_bytes.as_u64());
        let split_folder_key = SplitFolderOrderKey {
            created_at: split_folder.created_at,
            insertion_seq: self.next_insertion_seq,
        };
        self.next_insertion_seq = self.next_insertion_seq.wrapping_add(1);
        self.key_by_split_id
            .insert(split_folder.split_id.clone(), split_folder_key.clone());
        self.split_folders.insert(split_folder_key, split_folder);
    }

    /// Returns the split folder if it was indeed present in the registry.
    fn remove(&mut self, split_id: &SplitId) -> Option<SplitFolder> {
        let split_folder_key = self.key_by_split_id.remove(split_id)?;
        let split_folder = self
            .split_folders
            .remove(&split_folder_key)
            .expect("key_by_split_id and split_folders must stay in sync");
        self.split_store_quota.remove_split(split_folder.num_bytes);
        Some(split_folder)
    }

    /// Returns the creation time of the oldest split in the registry.
    fn oldest_split_folder_key(&self) -> Option<SplitFolderOrderKey> {
        self.split_folders.keys().next().cloned()
    }

    /// Removes the oldest split.
    fn pop_oldest(&mut self) -> Option<SplitFolder> {
        let oldest_key = self.oldest_split_folder_key()?;
        let split_folder = self
            .split_folders
            .remove(&oldest_key)
            .expect("key was just read from split_folders");
        self.key_by_split_id.remove(&split_folder.split_id);
        self.split_store_quota.remove_split(split_folder.num_bytes);
        Some(split_folder)
    }

    fn quota(&self) -> &SplitStoreQuota {
        &self.split_store_quota
    }
}

struct InsertPlan {
    evicted: Vec<(SplitId, PathBuf)>,
    to_full_path: PathBuf,
}

enum MoveOutOutcome {
    Moved(PathBuf),
    Missing,
    Stuck,
}

fn delete_evicted_dirs_sync(evicted: &[(SplitId, PathBuf)]) -> io::Result<()> {
    let mut first_error = None;
    for (evicted_id, evicted_path) in evicted {
        if let Err(io_err) = std::fs::remove_dir_all(evicted_path) {
            if io_err.kind() == io::ErrorKind::NotFound {
                // This could happen if some files have been manually deleted
                // from the FS for instance.
                warn!(split_id=%evicted_id, "cached split missing from local split directory");
            } else {
                first_error.get_or_insert(io_err);
            }
        }
    }
    if let Some(err) = first_error {
        Err(err)
    } else {
        Ok(())
    }
}

fn move_out_blocking(from_path: &Path, to_full_path: &Path) -> StorageResult<MoveOutOutcome> {
    // We voluntarily use a non async operation: A rename is supposed to be
    // quick, and we want to keep this operation as transactional as
    // possible. In particular, we don't want our task to be cancelled in the
    // middle of an inconsistent state.
    if let Err(io_err) = std::fs::rename(from_path, to_full_path) {
        // We do not simply rely on the `io::ErrorKind::NotFound` here
        // because it could be about the destination and not the origin.
        return match from_path.try_exists() {
            Ok(false) => {
                // This could happen if some files have been manually
                // deleted from the FS for instance.
                warn!(from_path=%from_path.display(), to_full_path=%to_full_path.display(), error=%io_err, "cached split missing from local split directory");
                Ok(MoveOutOutcome::Missing)
            }
            Ok(true) => {
                // The file couldn't be moved out but is still in the
                // cache, we put it back to the registry to keep the
                // statistics accurate
                warn!(from_path=%from_path.display(), to_full_path=%to_full_path.display(), error=%io_err, "split stuck in local split cache");
                Ok(MoveOutOutcome::Stuck)
            }
            Err(_) => {
                // At this point, we are probably in an inconsistent state.
                // The split has been removed from our registry but we don't
                // know whether the files are still in the cache directory.
                error!(from_path=%from_path.display(), to_full_path=%to_full_path.display(), error=%io_err, "failed to move split directory out of cache");
                Err(From::from(io_err))
            }
        };
    }
    Ok(MoveOutOutcome::Moved(to_full_path.to_path_buf()))
}

struct CancelOnDrop {
    cancelled: Arc<AtomicBool>,
    armed: bool,
}

impl CancelOnDrop {
    fn new(cancelled: Arc<AtomicBool>) -> Self {
        Self {
            cancelled,
            armed: true,
        }
    }

    fn disarm(mut self) {
        self.armed = false;
    }
}

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        if self.armed {
            self.cancelled.store(true, Ordering::Release);
        }
    }
}

struct InsertReservationGuard {
    inner: Arc<Mutex<InnerSplitCache>>,
    split_id: Option<SplitId>,
    num_bytes: ByteSize,
}

impl InsertReservationGuard {
    fn new(inner: Arc<Mutex<InnerSplitCache>>, split_id: SplitId, num_bytes: ByteSize) -> Self {
        Self {
            inner,
            split_id: Some(split_id),
            num_bytes,
        }
    }

    fn commit(mut self, split_folder: SplitFolder) {
        let split_id = self
            .split_id
            .take()
            .expect("reservation must still be active on commit");
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        inner.pending_inserts.remove(&split_id);
        inner.split_registry.commit_reserved(split_folder);
    }
}

impl Drop for InsertReservationGuard {
    fn drop(&mut self) {
        if let Some(split_id) = self.split_id.take() {
            let mut inner = self
                .inner
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            inner.pending_inserts.remove(&split_id);
            inner.split_registry.release_reservation(self.num_bytes);
        }
    }
}

struct MoveOutReservationGuard {
    inner: Arc<Mutex<InnerSplitCache>>,
    split_folder: Option<SplitFolder>,
}

impl MoveOutReservationGuard {
    fn new(inner: Arc<Mutex<InnerSplitCache>>, split_folder: SplitFolder) -> Self {
        Self {
            inner,
            split_folder: Some(split_folder),
        }
    }

    fn restore(mut self) {
        let split_folder = self
            .split_folder
            .take()
            .expect("move-out reservation must still be active on restore");
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        inner.pending_move_outs.remove(&split_folder.split_id);
        inner.split_registry.commit_reserved(split_folder);
    }

    fn release(mut self) {
        let split_folder = self
            .split_folder
            .take()
            .expect("move-out reservation must still be active on release");
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        inner.pending_move_outs.remove(&split_folder.split_id);
        inner
            .split_registry
            .release_reservation(split_folder.num_bytes);
    }
}

impl Drop for MoveOutReservationGuard {
    fn drop(&mut self) {
        if let Some(split_folder) = self.split_folder.take() {
            let mut inner = self
                .inner
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            inner.pending_move_outs.remove(&split_folder.split_id);
            inner
                .split_registry
                .release_reservation(split_folder.num_bytes);
        }
    }
}

impl InnerSplitCache {
    /// Pops a split from the registry, reserves its quota until the move finishes, and prepares
    /// the paths for moving it out.
    fn prepare_move_out(
        &mut self,
        split_id: &SplitId,
        to_folder: &Path,
    ) -> Option<(SplitFolder, PathBuf, PathBuf)> {
        if self.pending_move_outs.contains(split_id) {
            return None;
        }
        let split_folder = self.split_registry.remove(split_id)?;
        self.split_registry.reserve(split_folder.num_bytes);
        self.pending_move_outs.insert(split_folder.split_id.clone());
        let from_path = self.split_path(split_id);
        let to_full_path = to_folder.join(from_path.file_name().unwrap());
        Some((split_folder, from_path, to_full_path))
    }

    /// Returns the directory filepath of a split in cache.
    fn split_path(&self, split_id: &SplitId) -> PathBuf {
        let split_file = split_file(split_id);
        self.split_store_folder.join(split_file)
    }

    fn collect_evictions(&mut self, incoming: &SplitFolder) -> Vec<(SplitId, PathBuf)> {
        let mut evicted = Vec::new();
        while !self
            .split_registry
            .quota()
            .can_fit_split(incoming.num_bytes)
        {
            let evicted_split = self
                .split_registry
                .pop_oldest()
                .expect("split cache should not be empty");
            let evicted_path = self.split_path(&evicted_split.split_id);
            evicted.push((evicted_split.split_id, evicted_path));
        }

        if let Some(creation_time_limit) = incoming.created_at.checked_sub(SPLIT_MAX_AGE) {
            while let Some(oldest_split_folder_key) = self.split_registry.oldest_split_folder_key()
            {
                if oldest_split_folder_key.created_at >= creation_time_limit {
                    break;
                }
                let evicted_split = self
                    .split_registry
                    .pop_oldest()
                    .expect("split cache should not be empty");
                let evicted_path = self.split_path(&evicted_split.split_id);
                evicted.push((evicted_split.split_id, evicted_path));
            }
        }
        evicted
    }

    /// Ensures there is room to store `split_folder`, evicts older entries from the in-memory
    /// registry, and reserves quota until the filesystem move finishes.
    fn prepare_insert(&mut self, split_folder: &SplitFolder) -> Option<InsertPlan> {
        if split_folder.num_bytes > self.split_registry.quota().max_num_bytes()
            || self.split_registry.contains(&split_folder.split_id)
            || self.pending_inserts.contains(&split_folder.split_id)
            || self.pending_move_outs.contains(&split_folder.split_id)
            || !self
                .split_registry
                .can_fit_after_evicting_committed(split_folder.num_bytes)
        {
            return None;
        }
        let evicted = self.collect_evictions(split_folder);
        self.split_registry.reserve(split_folder.num_bytes);
        self.pending_inserts.insert(split_folder.split_id.clone());
        let to_full_path = self.split_path(&split_folder.split_id);
        Some(InsertPlan {
            evicted,
            to_full_path,
        })
    }
}

impl IndexingSplitCache {
    pub fn no_caching() -> IndexingSplitCache {
        let split_store_space_quota = SplitStoreQuota::no_caching();
        let inner = Arc::new(Mutex::new(InnerSplitCache {
            split_registry: SplitFolderRegistry::with_quota(split_store_space_quota),
            pending_inserts: HashSet::default(),
            pending_move_outs: HashSet::default(),
            split_store_folder: PathBuf::from("no_caching"),
        }));
        IndexingSplitCache { inner }
    }

    /// Builds an [`IndexingSplitCache`] from an [`IndexerConfig`], rooted at
    /// `<data_dir>/indexer-split-cache/splits`.
    pub async fn from_config(
        indexer_config: &IndexerConfig,
        data_dir_path: &Path,
    ) -> anyhow::Result<IndexingSplitCache> {
        let cache_path = get_cache_directory_path(data_dir_path);
        let quota = SplitStoreQuota::try_new(
            indexer_config.split_store_max_num_splits,
            indexer_config.split_store_max_num_bytes,
        )?;
        IndexingSplitCache::open(cache_path, quota)
            .await
            .context("failed to open indexing split cache")
    }

    /// Try to open an existing local split store directory.
    ///
    /// If the directory does not exists, it will be created.
    ///
    /// The directory is expected to only contain directory
    /// with a name following the pattern `<ULID.split>`.
    ///
    /// The different pre-existing splits are recorded into
    /// the split store in their creation order. If the split store
    /// quota have been modified, the store will undergo the same
    /// eviction logic.
    pub async fn open(
        split_store_folder: PathBuf,
        space_quota: SplitStoreQuota,
    ) -> anyhow::Result<IndexingSplitCache> {
        tokio::fs::create_dir_all(&split_store_folder)
            .await
            .context("failed to create the split cache directory")?;

        let mut split_folders: Vec<SplitFolder> = Vec::new();

        let mut read_dir = tokio::fs::read_dir(&split_store_folder).await?;
        while let Some(dir_entry) = read_dir.next_entry().await? {
            let metadata = dir_entry.metadata().await?;
            let dir_path: PathBuf = dir_entry.path();

            if metadata.is_file() {
                warn!(
                    "unexpected file found in split cache directory: `{}`",
                    dir_path.display()
                );
                continue;
            }

            let split_id = split_id_from_split_folder(&dir_path).ok_or_else(|| {
                let error_msg = format!(
                    "split folder name should match the format `<split_id>.split`: got `{}`",
                    dir_path.display()
                );
                io::Error::new(io::ErrorKind::InvalidInput, error_msg)
            })?;

            let split_folder = SplitFolder::create(split_id, &dir_entry.path()).await?;
            split_folders.push(split_folder);
        }

        let mut inner_local_split_store = InnerSplitCache {
            split_store_folder: split_store_folder.clone(),
            pending_inserts: HashSet::default(),
            pending_move_outs: HashSet::default(),
            split_registry: SplitFolderRegistry::with_quota(space_quota),
        };

        split_folders.sort_by_key(|split_folder| split_folder.created_at);

        // We record all `split_folder`, sorted by `creation_time`.
        for split_folder in split_folders {
            if let Some(plan) = inner_local_split_store.prepare_insert(&split_folder) {
                tokio::task::spawn_blocking(move || delete_evicted_dirs_sync(&plan.evicted))
                    .await
                    .map_err(io::Error::other)??;
                inner_local_split_store
                    .pending_inserts
                    .remove(&split_folder.split_id);
                inner_local_split_store
                    .split_registry
                    .commit_reserved(split_folder);
            } else {
                let split_dir = inner_local_split_store.split_path(&split_folder.split_id);
                tokio::fs::remove_dir_all(&split_dir).await?;
            }
        }

        Ok(IndexingSplitCache {
            inner: Arc::new(Mutex::new(inner_local_split_store)),
        })
    }

    #[cfg(any(test, feature = "testsuite"))]
    pub async fn inspect_registry(&self) -> std::collections::HashMap<SplitId, ByteSize> {
        self.inner
            .lock()
            .expect("split cache mutex poisoned")
            .split_registry
            .iter()
            .map(|split_folder| (split_folder.split_id.clone(), split_folder.num_bytes))
            .collect()
    }

    #[cfg(any(test, feature = "testsuite"))]
    pub async fn inspect_quota(&self) -> SplitStoreQuota {
        self.inner
            .lock()
            .expect("split cache mutex poisoned")
            .split_registry
            .split_store_quota
            .clone()
    }

    #[cfg(test)]
    fn has_pending_operations(&self) -> bool {
        let inner = self.inner.lock().expect("split cache mutex poisoned");
        !inner.pending_inserts.is_empty() || !inner.pending_move_outs.is_empty()
    }

    /// Returns a cached split to performs a merge operation.
    ///
    /// For simplicity, this method optimistically assumes that the merge operation will be
    /// successful and removes the split from the cache.
    ///
    /// If the merge operation is a failure and needs to be re-executed, we will
    /// experience a cache miss, and the split will be downloaded from the
    /// storage.
    pub(super) async fn get_cached_split(
        &self,
        split_id: &SplitId,
        output_dir_path: &Path,
    ) -> StorageResult<Option<PathBuf>> {
        self.get_cached_split_with_move_hook(split_id, output_dir_path, || {})
            .await
    }

    async fn get_cached_split_with_move_hook<F>(
        &self,
        split_id: &SplitId,
        output_dir_path: &Path,
        on_before_move_out: F,
    ) -> StorageResult<Option<PathBuf>>
    where
        F: FnOnce() + Send + 'static,
    {
        let prepared = {
            let mut inner = self.inner.lock().expect("split cache mutex poisoned");
            inner.prepare_move_out(split_id, output_dir_path)
        };
        let Some((split_folder, from_path, to_full_path)) = prepared else {
            debug!(split_id=%split_id, "split folder not in cache");
            return Ok(None);
        };

        let reservation = MoveOutReservationGuard::new(self.inner.clone(), split_folder);
        let cancelled = Arc::new(AtomicBool::new(false));
        let cancel_guard = CancelOnDrop::new(cancelled.clone());
        let cancelled_worker = cancelled.clone();

        let moved_path_opt =
            tokio::task::spawn_blocking(move || -> StorageResult<Option<PathBuf>> {
                if cancelled_worker.load(Ordering::Acquire) {
                    reservation.restore();
                    return Ok(None);
                }
                on_before_move_out();
                if cancelled_worker.load(Ordering::Acquire) {
                    reservation.restore();
                    return Ok(None);
                }
                match move_out_blocking(&from_path, &to_full_path)? {
                    MoveOutOutcome::Moved(path) => {
                        reservation.release();
                        Ok(Some(path))
                    }
                    MoveOutOutcome::Missing => {
                        reservation.release();
                        Ok(None)
                    }
                    MoveOutOutcome::Stuck => {
                        reservation.restore();
                        Ok(None)
                    }
                }
            })
            .await
            .map_err(io::Error::other)??;

        cancel_guard.disarm();
        Ok(moved_path_opt)
    }

    /// Tries to move a `split_folder` file into the cache.
    ///
    /// Move is not an image here. We are literally moving the directory.
    ///
    /// If the cache capacity does not allow it, this function
    /// just logs a warning and returns Ok(false).
    ///
    /// Ok(true) means the file was effectively accepted.
    pub(super) async fn move_into_cache(
        &self,
        split_id: SplitId,
        split_path: &Path,
    ) -> io::Result<bool> {
        self.move_into_cache_with_hooks(split_id, split_path, || {}, || {})
            .await
    }

    async fn move_into_cache_with_hooks<F1, F2>(
        &self,
        split_id: SplitId,
        split_path: &Path,
        on_before_evict_delete: F1,
        on_after_rename: F2,
    ) -> io::Result<bool>
    where
        F1: FnOnce() + Send + 'static,
        F2: FnOnce() + Send + 'static,
    {
        assert!(split_path.is_dir());
        // When scratch fsync is disabled, split files may not be durable yet. The cache is
        // reloaded from disk after a restart, so we sync them here to avoid caching truncated or
        // corrupted splits after a crash.
        if !is_split_scratch_fsync_enabled() {
            sync_folder(split_path).await?;
        }
        let split_folder = SplitFolder::create(split_id, split_path).await?;
        let plan = {
            let mut inner = self.inner.lock().expect("split cache mutex poisoned");
            inner.prepare_insert(&split_folder)
        };
        let Some(plan) = plan else {
            return Ok(false);
        };

        let reservation = InsertReservationGuard::new(
            self.inner.clone(),
            split_folder.split_id.clone(),
            split_folder.num_bytes,
        );
        let cancelled = Arc::new(AtomicBool::new(false));
        let cancel_guard = CancelOnDrop::new(cancelled.clone());
        let cancelled_worker = cancelled.clone();
        let from_path = split_path.to_path_buf();

        let inserted = tokio::task::spawn_blocking(move || -> io::Result<bool> {
            // Planned evictions were already removed from the registry and quota in
            // `prepare_insert`, so they must still be deleted from disk even if cancelled.
            if !plan.evicted.is_empty() {
                on_before_evict_delete();
                delete_evicted_dirs_sync(&plan.evicted)?;
            }
            if cancelled_worker.load(Ordering::Acquire) {
                return Ok(false);
            }
            std::fs::rename(&from_path, &plan.to_full_path)?;
            on_after_rename();
            reservation.commit(split_folder);
            Ok(true)
        })
        .await
        .map_err(io::Error::other)??;

        cancel_guard.disarm();
        Ok(inserted)
    }
}

#[cfg(test)]
mod tests {
    use std::fs::File;
    use std::io;
    use std::io::Write;
    use std::path::Path;
    use std::time::{Duration, SystemTime};

    use bytesize::ByteSize;
    use quickwit_config::IndexerConfig;
    use quickwit_directories::BundleDirectory;
    use quickwit_storage::{PutPayload, SplitPayloadBuilder};
    use tantivy::Directory;
    use tantivy::directory::FileSlice;
    use tempfile::tempdir;
    use tokio::fs;
    use ulid::Ulid;

    use super::{SPLIT_MAX_AGE, SplitId, split_creation_time};
    use crate::split_store::{IndexingSplitCache, SplitStoreQuota};

    #[test]
    fn test_split_creation_time() {
        let ulid_str = "01GF5449X7DA53TK9F9W2ZJST2";
        let ulid = Ulid::from_string(ulid_str).unwrap();
        let expected = ulid.datetime();

        // A bare ULID split id (no prefix) resolves to that ULID's creation time.
        assert_eq!(split_creation_time(&SplitId::from(ulid_str)), expected);

        // A prefixed split id (QW_RANDOM_SPLIT_PREFIX format) resolves to the same creation time.
        let prefixed_split_id = SplitId::from_ulid(ulid, true);
        assert_eq!(split_creation_time(&prefixed_split_id), expected);

        // An id that does not parse as a valid ULID falls back to ~now, so a malformed split is
        // treated as freshly created rather than as the first eviction candidate.
        let now = SystemTime::now();
        let date_from_invalid = split_creation_time(&SplitId::from("this-is-not-a-valid-ulid!!"));
        let date_from_short = split_creation_time(&SplitId::from("short"));
        assert!(date_from_invalid >= now);
        assert!(date_from_short >= now);
    }

    async fn create_fake_split(
        split_cache_path: &Path,
        split_id: &str,
        len: usize,
    ) -> io::Result<()> {
        let split_path = split_cache_path.join(format!("{split_id}.split"));
        fs::create_dir(&split_path).await?;
        fs::write(split_path.join("splitdata"), &vec![0u8; len]).await?;
        Ok(())
    }

    #[tokio::test]
    async fn test_from_config() {
        let data_dir = tempdir().unwrap();
        let config = IndexerConfig::for_test().unwrap();
        let _cache = IndexingSplitCache::from_config(&config, data_dir.path())
            .await
            .unwrap();
        let cache_dir = data_dir.path().join("indexer-split-cache").join("splits");
        assert!(
            cache_dir.is_dir(),
            "from_config must open (and create) the cache directory",
        );
    }

    #[tokio::test]
    async fn test_local_split_store_load_existing_splits() -> anyhow::Result<()> {
        let temp_dir = tempfile::tempdir()?;
        let split_id1 = "01GF5449X7DA53TK9F9W2ZJST2";
        let split_id2 = "01GF545472A06WY07SEHGCJF9P";
        create_fake_split(temp_dir.path(), split_id1, 15).await?;
        create_fake_split(temp_dir.path(), split_id2, 13).await?;
        let split_store_space_quota = SplitStoreQuota::default();
        let split_store =
            IndexingSplitCache::open(temp_dir.path().to_path_buf(), split_store_space_quota)
                .await?;
        let cache_content = split_store.inspect_registry().await;
        assert_eq!(cache_content.len(), 2);
        assert_eq!(cache_content.get(split_id1).cloned(), Some(ByteSize(15)));
        assert_eq!(cache_content.get(split_id2).cloned(), Some(ByteSize(13)));
        Ok(())
    }

    #[tokio::test]
    async fn test_create_with_too_many_files() {
        let dir = tempdir().unwrap();
        create_fake_split(dir.path(), "01GF5215TMV48JT7GZ543BV193", 12)
            .await
            .unwrap(); // 1
        create_fake_split(dir.path(), "01GF520MTTRNCCTQZE264BBYWM", 23)
            .await
            .unwrap(); // 0
        create_fake_split(dir.path(), "01GF521M316V9AEHZWTHN76F2V", 5)
            .await
            .unwrap(); // 3
        create_fake_split(dir.path(), "01GF521CZC1260V8QPA81T46X7", 45)
            .await
            .unwrap(); // 2
        let split_store_space_quota = SplitStoreQuota::try_new(2, ByteSize::kb(1)).unwrap();
        let local_split_store =
            IndexingSplitCache::open(dir.path().to_path_buf(), split_store_space_quota)
                .await
                .unwrap();
        assert_eq!(local_split_store.inspect_registry().await.len(), 2);
        let quota = local_split_store.inspect_quota().await;
        assert_eq!(quota.used_num_bytes(), ByteSize(50));
    }

    #[tokio::test]
    async fn test_create_with_exceeds_num_bytes() {
        let dir = tempdir().unwrap();
        create_fake_split(dir.path(), "01GF5215TMV48JT7GZ543BV193", 12)
            .await
            .unwrap(); // 1
        create_fake_split(dir.path(), "01GF520MTTRNCCTQZE264BBYWM", 23)
            .await
            .unwrap(); // 0
        create_fake_split(dir.path(), "01GF521M316V9AEHZWTHN76F2V", 5)
            .await
            .unwrap(); // 3
        create_fake_split(dir.path(), "01GF521CZC1260V8QPA81T46X7", 45)
            .await
            .unwrap(); // 2
        let split_store_space_quota = SplitStoreQuota::try_new(6, ByteSize(61)).unwrap();
        let local_split_store =
            IndexingSplitCache::open(dir.path().to_path_buf(), split_store_space_quota)
                .await
                .unwrap();
        let cache_content = local_split_store.inspect_registry().await;
        assert_eq!(cache_content.len(), 2);
        assert_eq!(cache_content.values().map(|v| v.as_u64()).sum::<u64>(), 50);
        let quota = local_split_store.inspect_quota().await;
        assert_eq!(quota.used_num_bytes(), ByteSize(50));
    }

    #[tokio::test]
    async fn test_big_split_evicts_all() {
        let dir = tempdir().unwrap();
        create_fake_split(dir.path(), "01GF5215TMV48JT7GZ543BV193", 100)
            .await
            .unwrap(); // 1
        create_fake_split(dir.path(), "01GF520MTTRNCCTQZE264BBYWM", 100)
            .await
            .unwrap(); // 0
        create_fake_split(dir.path(), "01GF521M316V9AEHZWTHN76F2V", 100)
            .await
            .unwrap(); // 3
        create_fake_split(dir.path(), "01GF521CZC1260V8QPA81T46X7", 100)
            .await
            .unwrap(); // 2
        let split_store_space_quota = SplitStoreQuota::try_new(6, ByteSize::b(401)).unwrap();
        let local_split_store =
            IndexingSplitCache::open(dir.path().to_path_buf(), split_store_space_quota)
                .await
                .unwrap();
        assert_eq!(local_split_store.inspect_registry().await.len(), 4);

        let extra_split = tempdir().unwrap();
        fs::write(extra_split.path().join("splitdata"), &vec![0u8; 400])
            .await
            .unwrap();
        local_split_store
            .move_into_cache(
                SplitId::from("01GFCZJBMBMEPMAQSFD09VTST2"),
                extra_split.path(),
            )
            .await
            .unwrap();
        assert_eq!(local_split_store.inspect_registry().await.len(), 1);
        let quota = local_split_store.inspect_quota().await;
        assert_eq!(quota.used_num_bytes(), ByteSize(400));
    }

    #[tokio::test]
    async fn test_remove_splits_out_of_age() {
        let dir = tempdir().unwrap();
        // 2022-10-13T06:12:37.643Z
        create_fake_split(dir.path(), "01GF7ZJBMBMEPMAQSFD09VTST2", 1)
            .await
            .unwrap();
        // 2022-10-12T20:53:23.211Z
        create_fake_split(dir.path(), "01GF6ZJBMBMEPMAQSFD09VTST2", 1)
            .await
            .unwrap();
        // 2022-10-12T02:14:54.347Z
        create_fake_split(dir.path(), "01GF4ZJBMBMEPMAQSFD09VTST2", 1)
            .await
            .unwrap();
        // 2022-10-10T22:17:11.051Z
        create_fake_split(dir.path(), "01GF1ZJBMBMEPMAQSFD09VTST2", 1)
            .await
            .unwrap();
        let split_store_space_quota = SplitStoreQuota::try_new(6, ByteSize(100)).unwrap();
        let local_split_store =
            IndexingSplitCache::open(dir.path().to_path_buf(), split_store_space_quota)
                .await
                .unwrap();
        let cache_content = local_split_store.inspect_registry().await;
        assert_eq!(cache_content.len(), 3);

        // adding a split with a large time gap only keeps splits younger than SPLIT_MAX_AGE
        assert_eq!(
            SPLIT_MAX_AGE,
            Duration::from_hours(48),
            "update this test if SPLIT_MAX_AGE changes"
        );
        {
            let extra_split = tempdir().unwrap();
            local_split_store
                // 2022-10-15T4:48:49.803Z
                .move_into_cache(
                    SplitId::from("01GFCZJBMBMEPMAQSFD09VTST2"),
                    extra_split.path(),
                )
                .await
                .unwrap();
            let cache_content = local_split_store.inspect_registry().await;
            assert_eq!(cache_content.len(), 2);
            let quota = local_split_store.inspect_quota().await;
            assert_eq!(quota.used_num_bytes(), ByteSize(1));
        }
        {
            // adding a split with a huge time gap should empty the cache entirely first
            let extra_split = tempdir().unwrap();
            let was_accepted = local_split_store
                // 2025-01-13T14:28:17.364Z
                .move_into_cache(
                    SplitId::from("01JHG11FAM8F2XPWHY24R3HF6M"),
                    extra_split.path(),
                )
                .await
                .unwrap();
            assert!(was_accepted);
            let cache_content = local_split_store.inspect_registry().await;
            assert_eq!(cache_content.len(), 1);
            let quota = local_split_store.inspect_quota().await;
            assert_eq!(quota.used_num_bytes(), ByteSize(0));
        }
    }

    #[tokio::test]
    async fn test_stream_split_to_bundle_and_open() {
        let temp_dir = tempfile::tempdir().unwrap();
        let test_filepath1 = temp_dir.path().join("f1");
        let test_filepath2 = temp_dir.path().join("f2");
        let mut file1 = File::create(&test_filepath1).unwrap();
        file1.write_all(b"ab").unwrap();
        let mut file2 = File::create(&test_filepath2).unwrap();
        file2.write_all(b"def").unwrap();
        let split_streamer = SplitPayloadBuilder::get_split_payload(
            &[test_filepath1, test_filepath2],
            &[],
            None,
            b"hotcache",
        )
        .unwrap();
        let data = split_streamer.read_all().await.unwrap();
        let bundle_dir = BundleDirectory::open_split(FileSlice::from(data.to_vec())).unwrap();
        let f1_data = bundle_dir.atomic_read(Path::new("f1")).unwrap();
        assert_eq!(&*f1_data, b"ab");
        let f2_data = bundle_dir.atomic_read(Path::new("f2")).unwrap();
        assert_eq!(&f2_data[..], b"def");
    }

    #[tokio::test]
    async fn test_store_and_fetch() {
        let temp_dir_in = tempfile::tempdir().unwrap();
        let split_id: SplitId = Ulid::default().to_string().into();
        let cache_dir = tempfile::tempdir().unwrap();
        let quota = SplitStoreQuota::default();
        let local_store = IndexingSplitCache::open(cache_dir.path().to_path_buf(), quota)
            .await
            .unwrap();
        {
            let split_dir = temp_dir_in.path().join(format!("scratch_{split_id}"));
            tokio::fs::create_dir(&split_dir).await.unwrap();
            assert!(
                local_store
                    .move_into_cache(split_id.clone(), &split_dir)
                    .await
                    .unwrap()
            );
            assert!(!split_dir.try_exists().unwrap());
        }
        {
            let split_path = local_store
                .get_cached_split(&split_id, temp_dir_in.path())
                .await
                .unwrap()
                .unwrap();
            assert!(split_path.try_exists().unwrap());
            assert_eq!(split_path.parent().unwrap(), temp_dir_in.path());
        }
        {
            // cache miss because the previous get_cached_split removed the split from the cache
            let split_path_opt = local_store
                .get_cached_split(&split_id, temp_dir_in.path())
                .await
                .unwrap();
            assert_eq!(split_path_opt, None);
        }
    }

    async fn clear_dir_manually(dir: &Path) {
        let mut entries = fs::read_dir(dir).await.unwrap();
        while let Some(entry) = entries.next_entry().await.unwrap() {
            let path = entry.path();
            if path.is_dir() {
                fs::remove_dir_all(&path).await.unwrap();
            } else {
                fs::remove_file(&path).await.unwrap();
            }
        }
    }

    #[tokio::test]
    async fn test_fetch_manually_deleted_split() {
        let dir = tempdir().unwrap();
        create_fake_split(dir.path(), "01GF5215TMV48JT7GZ543BV193", 100)
            .await
            .unwrap();
        let split_store_space_quota = SplitStoreQuota::try_new(6, ByteSize::b(401)).unwrap();
        let local_split_store =
            IndexingSplitCache::open(dir.path().to_path_buf(), split_store_space_quota)
                .await
                .unwrap();
        assert_eq!(local_split_store.inspect_registry().await.len(), 1);

        clear_dir_manually(dir.path()).await;

        let target_dir = tempdir().unwrap();
        let path_opt = local_split_store
            .get_cached_split(
                &SplitId::from("01GF5215TMV48JT7GZ543BV193"),
                target_dir.path(),
            )
            .await
            .unwrap();
        assert_eq!(path_opt, None);
        assert_eq!(local_split_store.inspect_registry().await.len(), 0);
        let quota = local_split_store.inspect_quota().await;
        assert_eq!(quota.used_num_bytes(), ByteSize(0));
    }

    #[tokio::test]
    async fn test_evict_manually_deleted_split() {
        let dir = tempdir().unwrap();
        // // 2022-10-12T20:53:23.211Z
        create_fake_split(dir.path(), "01GF6ZJBMBMEPMAQSFD09VTST2", 100)
            .await
            .unwrap();
        let split_store_space_quota = SplitStoreQuota::try_new(1, ByteSize::b(401)).unwrap();
        let local_split_store =
            IndexingSplitCache::open(dir.path().to_path_buf(), split_store_space_quota)
                .await
                .unwrap();
        assert_eq!(local_split_store.inspect_registry().await.len(), 1);

        clear_dir_manually(dir.path()).await;

        let extra_split = tempdir().unwrap();
        let was_accepted = local_split_store
            // 2022-10-12T02:14:54.347Z
            .move_into_cache(
                SplitId::from("01GF4ZJBMBMEPMAQSFD09VTST2"),
                extra_split.path(),
            )
            .await
            .unwrap();
        assert!(was_accepted);
        assert_eq!(local_split_store.inspect_registry().await.len(), 1);
        let quota = local_split_store.inspect_quota().await;
        assert_eq!(quota.used_num_bytes(), ByteSize(0));
    }

    #[tokio::test]
    async fn test_load_same_split_twice() {
        let temp_dir = tempfile::tempdir().unwrap();
        let split_id = "01GF5449X7DA53TK9F9W2ZJST2";
        create_fake_split(temp_dir.path(), split_id, 15)
            .await
            .unwrap();
        let split_store_space_quota = SplitStoreQuota::default();
        let split_store =
            IndexingSplitCache::open(temp_dir.path().to_path_buf(), split_store_space_quota)
                .await
                .unwrap();

        let extra_split = tempdir().unwrap();
        let extra_split_filepath = temp_dir.path().join("splitfile");
        let mut extra_split_file = File::create(&extra_split_filepath).unwrap();
        extra_split_file.write_all(&[0u8; 15]).unwrap();

        let was_accepted = split_store
            .move_into_cache(split_id.into(), extra_split.path())
            .await
            .unwrap();
        assert!(!was_accepted);
        let quota = split_store.inspect_quota().await;
        assert_eq!(quota.used_num_bytes(), ByteSize(15));
    }

    #[tokio::test]
    async fn test_store_and_fetch_non_ulid_split_id() {
        // `split_creation_time` falls back to `SystemTime::now()` for split ids that do not
        // parse as a ULID. Before the fix, the registry recomputed the key at removal time by
        // calling `split_creation_time` again, so a split whose id does not parse as a ULID could
        // never be found again: the two `SystemTime::now()` calls (at insertion and at removal)
        // essentially never return the same value.
        let temp_dir_in = tempfile::tempdir().unwrap();
        let split_id: SplitId = SplitId::from("this-is-not-a-valid-ulid!!");
        let cache_dir = tempfile::tempdir().unwrap();
        let quota = SplitStoreQuota::default();
        let local_store = IndexingSplitCache::open(cache_dir.path().to_path_buf(), quota)
            .await
            .unwrap();

        let split_dir = temp_dir_in.path().join("scratch");
        tokio::fs::create_dir(&split_dir).await.unwrap();
        assert!(
            local_store
                .move_into_cache(split_id.clone(), &split_dir)
                .await
                .unwrap()
        );

        let split_path = local_store
            .get_cached_split(&split_id, temp_dir_in.path())
            .await
            .unwrap()
            .unwrap();
        assert!(split_path.try_exists().unwrap());
    }

    async fn wait_for_pending_operations(cache: &IndexingSplitCache) {
        tokio::time::timeout(Duration::from_secs(2), async {
            while cache.has_pending_operations() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("pending split cache operations did not finish in time");
    }

    #[tokio::test]
    async fn test_get_cached_split_does_not_wait_for_eviction_deletions() {
        let cache_dir = tempdir().unwrap();
        let out_dir = tempdir().unwrap();
        let src_dir = tempdir().unwrap();

        let s0 = SplitId::from("01GF520MTTRNCCTQZE264BBYWM"); // older -> evicted
        let s1 = SplitId::from("01GF5215TMV48JT7GZ543BV193"); // newer -> fetched
        let s2 = SplitId::from("01GF521CZC1260V8QPA81T46X7"); // incoming -> evicts s0
        create_fake_split(cache_dir.path(), s0.as_str(), 100)
            .await
            .unwrap();
        create_fake_split(cache_dir.path(), s1.as_str(), 100)
            .await
            .unwrap();

        let quota = SplitStoreQuota::try_new(2, ByteSize::b(200)).unwrap();
        let cache = std::sync::Arc::new(
            IndexingSplitCache::open(cache_dir.path().to_path_buf(), quota)
                .await
                .unwrap(),
        );

        let incoming_dir = src_dir.path().join("incoming");
        fs::create_dir(&incoming_dir).await.unwrap();
        fs::write(incoming_dir.join("splitdata"), vec![0u8; 100])
            .await
            .unwrap();

        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let cache_clone = cache.clone();
        let s2_clone = s2.clone();
        let insert_handle = tokio::spawn(async move {
            cache_clone
                .move_into_cache_with_hooks(
                    s2_clone,
                    &incoming_dir,
                    move || {
                        let _ = started_tx.send(());
                        let _ = release_rx.recv();
                    },
                    || {},
                )
                .await
        });

        started_rx.await.unwrap();

        // Fetch s1 while s2's eviction deletion is blocked: must not wait on the cache mutex.
        let fetched = tokio::time::timeout(
            Duration::from_secs(2),
            cache.get_cached_split(&s1, out_dir.path()),
        )
        .await
        .expect("get_cached_split must not block on eviction deletions")
        .unwrap();
        assert!(fetched.is_some());
        assert!(fetched.unwrap().try_exists().unwrap());

        release_tx.send(()).unwrap();
        assert!(insert_handle.await.unwrap().unwrap());
        assert_eq!(cache.inspect_registry().await.len(), 1);
        assert!(cache.inspect_registry().await.contains_key(&s2));
        assert_eq!(cache.inspect_quota().await.used_num_bytes(), ByteSize(100));
    }

    #[tokio::test]
    async fn test_move_into_cache_releases_reservation_on_rename_error() {
        let cache_dir = tempdir().unwrap();
        let src_dir = tempdir().unwrap();
        let split_id = SplitId::from("01GF521CZC1260V8QPA81T46X7");

        let quota = SplitStoreQuota::try_new(2, ByteSize::b(500)).unwrap();
        let cache = IndexingSplitCache::open(cache_dir.path().to_path_buf(), quota)
            .await
            .unwrap();

        // Pre-create a non-empty directory at the destination so `rename` fails.
        create_fake_split(cache_dir.path(), split_id.as_str(), 10)
            .await
            .unwrap();

        let incoming_dir = src_dir.path().join("incoming");
        fs::create_dir(&incoming_dir).await.unwrap();
        fs::write(incoming_dir.join("splitdata"), vec![0u8; 100])
            .await
            .unwrap();

        let res = cache.move_into_cache(split_id.clone(), &incoming_dir).await;
        assert!(res.is_err());
        assert!(cache.inspect_registry().await.is_empty());
        assert_eq!(cache.inspect_quota().await.used_num_bytes(), ByteSize(0));
    }

    #[tokio::test]
    async fn test_move_into_cache_releases_reservation_on_cancellation() {
        let cache_dir = tempdir().unwrap();
        let src_dir = tempdir().unwrap();

        let s0 = SplitId::from("01GF520MTTRNCCTQZE264BBYWM");
        let s1 = SplitId::from("01GF5215TMV48JT7GZ543BV193");
        let s2 = SplitId::from("01GF521CZC1260V8QPA81T46X7");
        create_fake_split(cache_dir.path(), s0.as_str(), 100)
            .await
            .unwrap();

        let quota = SplitStoreQuota::try_new(1, ByteSize::b(100)).unwrap();
        let cache = IndexingSplitCache::open(cache_dir.path().to_path_buf(), quota)
            .await
            .unwrap();

        let s1_dir = src_dir.path().join("s1");
        fs::create_dir(&s1_dir).await.unwrap();
        fs::write(s1_dir.join("splitdata"), vec![0u8; 100])
            .await
            .unwrap();

        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        {
            let insert_fut = cache.move_into_cache_with_hooks(
                s1.clone(),
                &s1_dir,
                move || {
                    let _ = started_tx.send(());
                    let _ = release_rx.recv();
                },
                || {},
            );
            tokio::pin!(insert_fut);
            let mut started_rx = started_rx;
            tokio::select! {
                _ = &mut insert_fut => panic!("insert should not finish before hook release"),
                _ = &mut started_rx => {}
            }
            // Drop `insert_fut` here before `spawn_blocking` reaches `rename`.
        }
        release_tx.send(()).unwrap();
        wait_for_pending_operations(&cache).await;

        assert!(cache.inspect_registry().await.is_empty());
        assert_eq!(cache.inspect_quota().await.used_num_bytes(), ByteSize(0));
        assert!(
            !cache_dir
                .path()
                .join(format!("{s0}.split"))
                .try_exists()
                .unwrap(),
            "planned eviction victim must be deleted even if insert is cancelled"
        );
        assert!(
            !cache_dir
                .path()
                .join(format!("{s1}.split"))
                .try_exists()
                .unwrap(),
            "cancelled insert must not leave an unregistered directory in the cache"
        );

        // Ensure quota is genuinely free for another split.
        let s2_dir = src_dir.path().join("s2");
        fs::create_dir(&s2_dir).await.unwrap();
        fs::write(s2_dir.join("splitdata"), vec![0u8; 100])
            .await
            .unwrap();
        assert!(cache.move_into_cache(s2.clone(), &s2_dir).await.unwrap());
        assert_eq!(cache.inspect_quota().await.used_num_bytes(), ByteSize(100));
    }

    #[tokio::test]
    async fn test_move_into_cache_commits_if_cancelled_after_rename() {
        let cache_dir = tempdir().unwrap();
        let src_dir = tempdir().unwrap();

        let s1 = SplitId::from("01GF5215TMV48JT7GZ543BV193");
        let quota = SplitStoreQuota::try_new(1, ByteSize::b(100)).unwrap();
        let cache = IndexingSplitCache::open(cache_dir.path().to_path_buf(), quota)
            .await
            .unwrap();

        let s1_dir = src_dir.path().join("s1");
        fs::create_dir(&s1_dir).await.unwrap();
        fs::write(s1_dir.join("splitdata"), vec![0u8; 100])
            .await
            .unwrap();

        let (renamed_tx, renamed_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        {
            let insert_fut = cache.move_into_cache_with_hooks(
                s1.clone(),
                &s1_dir,
                || {},
                move || {
                    let _ = renamed_tx.send(());
                    let _ = release_rx.recv();
                },
            );
            tokio::pin!(insert_fut);
            let mut renamed_rx = renamed_rx;
            tokio::select! {
                _ = &mut insert_fut => panic!("insert should not finish before hook release"),
                _ = &mut renamed_rx => {}
            }
            // Drop `insert_fut` after `rename` has already moved `s1` into the cache directory.
        }
        release_tx.send(()).unwrap();
        wait_for_pending_operations(&cache).await;

        let registry = cache.inspect_registry().await;
        assert_eq!(registry.get(&s1).cloned(), Some(ByteSize(100)));
        assert_eq!(cache.inspect_quota().await.used_num_bytes(), ByteSize(100));
        assert!(cache_dir.path().join(format!("{s1}.split")).is_dir());
    }

    #[tokio::test]
    async fn test_prepare_insert_declines_when_pending_inserts_exhaust_quota() {
        let cache_dir = tempdir().unwrap();
        let src_dir = tempdir().unwrap();

        let s0 = SplitId::from("01GF520MTTRNCCTQZE264BBYWM");
        let s1 = SplitId::from("01GF5215TMV48JT7GZ543BV193");
        let s2 = SplitId::from("01GF521CZC1260V8QPA81T46X7");
        create_fake_split(cache_dir.path(), s0.as_str(), 100)
            .await
            .unwrap();

        let quota = SplitStoreQuota::try_new(1, ByteSize::b(100)).unwrap();
        let cache = std::sync::Arc::new(
            IndexingSplitCache::open(cache_dir.path().to_path_buf(), quota)
                .await
                .unwrap(),
        );

        let s1_dir = src_dir.path().join("s1");
        fs::create_dir(&s1_dir).await.unwrap();
        fs::write(s1_dir.join("splitdata"), vec![0u8; 100])
            .await
            .unwrap();

        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let cache_clone = cache.clone();
        let s1_clone = s1.clone();
        let insert_handle = tokio::spawn(async move {
            cache_clone
                .move_into_cache_with_hooks(
                    s1_clone,
                    &s1_dir,
                    move || {
                        let _ = started_tx.send(());
                        let _ = release_rx.recv();
                    },
                    || {},
                )
                .await
        });

        started_rx.await.unwrap();

        // `s1` holds the sole reserved slot; `s2` must be declined cleanly instead of panicking.
        let s2_dir = src_dir.path().join("s2");
        fs::create_dir(&s2_dir).await.unwrap();
        fs::write(s2_dir.join("splitdata"), vec![0u8; 100])
            .await
            .unwrap();
        assert!(!cache.move_into_cache(s2.clone(), &s2_dir).await.unwrap());

        release_tx.send(()).unwrap();
        assert!(insert_handle.await.unwrap().unwrap());
        assert_eq!(cache.inspect_registry().await.len(), 1);
        assert!(cache.inspect_registry().await.contains_key(&s1));
    }

    #[test]
    fn test_delete_evicted_dirs_sync_attempts_all_entries_on_error() {
        let dir = tempdir().unwrap();
        let bad_file = dir.path().join("not_a_dir.split");
        std::fs::write(&bad_file, b"x").unwrap();
        let good_dir = dir.path().join("good_dir.split");
        std::fs::create_dir(&good_dir).unwrap();
        std::fs::write(good_dir.join("splitdata"), b"y").unwrap();

        let evicted = vec![
            (SplitId::from("01GF520MTTRNCCTQZE264BBYWM"), bad_file),
            (
                SplitId::from("01GF5215TMV48JT7GZ543BV193"),
                good_dir.clone(),
            ),
        ];
        let err = super::delete_evicted_dirs_sync(&evicted).unwrap_err();
        assert_ne!(err.kind(), io::ErrorKind::NotFound);
        assert!(
            !good_dir.try_exists().unwrap(),
            "later eviction victims must still be deleted after an earlier error"
        );
    }

    #[tokio::test]
    async fn test_get_cached_split_preserves_quota_and_restores_on_stuck_rename_and_cancellation() {
        let cache_dir = tempdir().unwrap();
        let out_dir = tempdir().unwrap();
        let src_dir = tempdir().unwrap();

        let s0 = SplitId::from("01GF520MTTRNCCTQZE264BBYWM");
        let s1 = SplitId::from("01GF5215TMV48JT7GZ543BV193");
        create_fake_split(cache_dir.path(), s0.as_str(), 100)
            .await
            .unwrap();

        let quota = SplitStoreQuota::try_new(1, ByteSize::b(100)).unwrap();
        let cache = IndexingSplitCache::open(cache_dir.path().to_path_buf(), quota)
            .await
            .unwrap();

        let s1_dir = src_dir.path().join("s1");
        fs::create_dir(&s1_dir).await.unwrap();
        fs::write(s1_dir.join("splitdata"), vec![0u8; 100])
            .await
            .unwrap();

        // Hold `get_cached_split` in flight before `rename`; meanwhile remove `out_dir` so
        // `move_out_blocking` would hit `Stuck` and cancel the future.
        let doomed_out_dir = out_dir.path().join("doomed");
        fs::create_dir(&doomed_out_dir).await.unwrap();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        {
            let fetch_fut =
                cache.get_cached_split_with_move_hook(&s0, &doomed_out_dir, move || {
                    let _ = started_tx.send(());
                    let _ = release_rx.recv();
                });
            tokio::pin!(fetch_fut);
            let mut started_rx = started_rx;
            tokio::select! {
                _ = &mut fetch_fut => panic!("fetch should not finish before hook release"),
                _ = &mut started_rx => {}
            }

            // Concurrent insert must not consume s0's reserved quota while s0 can still restore.
            assert!(!cache.move_into_cache(s1.clone(), &s1_dir).await.unwrap());
            fs::remove_dir_all(&doomed_out_dir).await.unwrap();
            // Drop `fetch_fut` while `spawn_blocking` is in flight.
        }
        release_tx.send(()).unwrap();
        wait_for_pending_operations(&cache).await;

        let registry = cache.inspect_registry().await;
        assert_eq!(registry.len(), 1);
        assert_eq!(registry.get(&s0).cloned(), Some(ByteSize(100)));
        assert_eq!(cache.inspect_quota().await.used_num_bytes(), ByteSize(100));
    }
}
