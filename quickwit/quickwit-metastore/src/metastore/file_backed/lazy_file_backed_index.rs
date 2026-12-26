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

use std::sync::{Arc, RwLock as StdRwLock, Weak};
use std::time::Duration;

use quickwit_proto::metastore::{EntityKind, MetastoreError, MetastoreResult};
use quickwit_proto::types::IndexId;
use quickwit_storage::Storage;
use tokio::sync::{Mutex, OnceCell, OwnedMutexGuard};
use tracing::error;

use super::file_backed_index::FileBackedIndex;
use super::store_operations::{METASTORE_FILE_NAME, load_index};

struct IndexCacheState {
    index: Arc<FileBackedIndex>,
    recently_modified: bool,
    discarded: bool,
    write_generation: u64,
}

/// Synchronized cache entry for a loaded [`FileBackedIndex`].
///
/// Readers clone `Arc<FileBackedIndex>` under `state` without acquiring `write_lock`, so reads do
/// not block on metadata `PUT`s or background polls. Writers serialize on `write_lock`.
pub(crate) struct CachedFileBackedIndex {
    write_lock: Arc<Mutex<()>>,
    state: StdRwLock<IndexCacheState>,
}

/// Exclusive write handle for a non-discarded [`CachedFileBackedIndex`].
pub(crate) struct IndexWriteGuard {
    _write_guard: OwnedMutexGuard<()>,
    cache: Arc<CachedFileBackedIndex>,
}

impl IndexWriteGuard {
    pub fn snapshot(&self) -> Arc<FileBackedIndex> {
        let state = self.cache.state.read().expect("index cache lock poisoned");
        debug_assert!(!state.discarded);
        Arc::clone(&state.index)
    }

    pub fn commit(self, updated_index: FileBackedIndex) {
        let updated_index = Arc::new(updated_index);
        let previous = {
            let mut state = self.cache.state.write().expect("index cache lock poisoned");
            state.recently_modified = true;
            state.write_generation = state.write_generation.wrapping_add(1);
            std::mem::replace(&mut state.index, updated_index)
        };
        drop(self);
        drop(previous);
    }

    /// Marks this entry as discarded and releases `write_lock`. Callers must have already replaced
    /// or removed the entry from the metastore map.
    pub fn mark_discarded(self) {
        self.cache
            .state
            .write()
            .expect("index cache lock poisoned")
            .discarded = true;
        drop(self);
    }

    pub fn is_same_cache(&self, other: &Arc<CachedFileBackedIndex>) -> bool {
        Arc::ptr_eq(&self.cache, other)
    }
}

impl CachedFileBackedIndex {
    pub fn new(index: FileBackedIndex) -> Self {
        Self {
            write_lock: Arc::new(Mutex::new(())),
            state: StdRwLock::new(IndexCacheState {
                index: Arc::new(index),
                recently_modified: false,
                discarded: false,
                write_generation: 0,
            }),
        }
    }

    pub fn snapshot(&self) -> Option<Arc<FileBackedIndex>> {
        let state = self.state.read().expect("index cache lock poisoned");
        (!state.discarded).then(|| Arc::clone(&state.index))
    }

    pub async fn lock_for_write(self: &Arc<Self>) -> Option<IndexWriteGuard> {
        let write_guard = Arc::clone(&self.write_lock).lock_owned().await;
        if self
            .state
            .read()
            .expect("index cache lock poisoned")
            .discarded
        {
            return None;
        }
        Some(IndexWriteGuard {
            _write_guard: write_guard,
            cache: Arc::clone(self),
        })
    }

    fn begin_poll(&self) -> Option<u64> {
        let _write_guard = self.write_lock.try_lock().ok()?;
        let mut state = self.state.write().expect("index cache lock poisoned");
        if state.discarded || std::mem::replace(&mut state.recently_modified, false) {
            return None;
        }
        Some(state.write_generation)
    }

    fn try_commit_poll(&self, expected_generation: u64, loaded_index: FileBackedIndex) {
        let Ok(_write_guard) = self.write_lock.try_lock() else {
            return;
        };
        let loaded_index = Arc::new(loaded_index);
        let previous = {
            let mut state = self.state.write().expect("index cache lock poisoned");
            if state.discarded || state.write_generation != expected_generation {
                None
            } else {
                Some(std::mem::replace(&mut state.index, loaded_index))
            }
        };
        drop(_write_guard);
        drop(previous);
    }
}

/// Lazy `FileBackedIndex`. It loads a `FileBackedIndex` on demand. When the index is first
/// loaded, it optionally spawns a task to periodically poll the storage and update the index.
pub(crate) struct LazyFileBackedIndex {
    index_id: IndexId,
    storage: Arc<dyn Storage>,
    polling_interval_opt: Option<Duration>,
    lazy_index: OnceCell<Arc<CachedFileBackedIndex>>,
}

impl LazyFileBackedIndex {
    /// Create `LazyFileBackedIndex`.
    pub fn new(
        storage: Arc<dyn Storage>,
        index_id: IndexId,
        polling_interval_opt: Option<Duration>,
        file_backed_index: Option<FileBackedIndex>,
    ) -> Self {
        let cached_index_opt =
            file_backed_index.map(|index| Arc::new(CachedFileBackedIndex::new(index)));
        // If the polling interval is configured and the index is already loaded,
        // spawn immediately the polling task
        if let Some(cached_index) = &cached_index_opt
            && let Some(polling_interval) = polling_interval_opt
        {
            spawn_index_metadata_polling_task(
                storage.clone(),
                index_id.clone(),
                Arc::downgrade(cached_index),
                polling_interval,
            );
        }
        Self {
            index_id,
            storage,
            polling_interval_opt,
            lazy_index: OnceCell::new_with(cached_index_opt),
        }
    }

    pub fn get_if_loaded(&self) -> Option<Arc<CachedFileBackedIndex>> {
        self.lazy_index.get().cloned()
    }

    /// Gets a synchronized `FileBackedIndex`. If the index wasn't provided on creation, we load it
    /// lazily on the first call of this method.
    pub async fn get(&self) -> MetastoreResult<Arc<CachedFileBackedIndex>> {
        self.lazy_index
            .get_or_try_init(|| async move {
                let index = load_index(&*self.storage, &self.index_id).await?;
                let cached_index = Arc::new(CachedFileBackedIndex::new(index));
                // When the index is loaded lazily, the polling task is not started in the
                // constructor so we do it here when the index is actually loaded.
                if let Some(polling_interval) = self.polling_interval_opt {
                    spawn_index_metadata_polling_task(
                        self.storage.clone(),
                        self.index_id.clone(),
                        Arc::downgrade(&cached_index),
                        polling_interval,
                    );
                }
                Ok(cached_index)
            })
            .await
            .cloned()
    }
}

async fn poll_index_metadata_once(
    storage: &dyn Storage,
    index_id: &str,
    cached_index: &CachedFileBackedIndex,
) {
    let Some(expected_generation) = cached_index.begin_poll() else {
        return;
    };
    let load_index_result = load_index(storage, index_id).await;

    match load_index_result {
        Ok(index) => {
            cached_index.try_commit_poll(expected_generation, index);
        }
        Err(MetastoreError::NotFound(EntityKind::Index { .. })) => {
            // The index has been deleted by the file-backed metastore holding a reference to this
            // index. When it removes an index, it does so without holding the lock on the target
            // index. As a result, the associated polling task may run for one
            // more iteration before exiting and `load_index` returns a `NotFound` error.
        }
        Err(metastore_error) => {
            error!(
                error=%metastore_error,
                "failed to load index metadata from metastore file located at `{}/{index_id}/{METASTORE_FILE_NAME}`",
                storage.uri()
            );
        }
    }
}

fn spawn_index_metadata_polling_task(
    storage: Arc<dyn Storage>,
    index_id: IndexId,
    metastore_weak: Weak<CachedFileBackedIndex>,
    polling_interval: Duration,
) {
    tokio::task::spawn(async move {
        let mut interval = tokio::time::interval(polling_interval);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        interval.tick().await; //< this is to prevent fetch right after the first population of the data.

        while let Some(cached_index) = metastore_weak.upgrade() {
            interval.tick().await;
            poll_index_metadata_once(&*storage, &index_id, &cached_index).await;
        }
    });
}
