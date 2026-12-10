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

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use quickwit_proto::metastore::{EntityKind, MetastoreError, MetastoreResult};
use quickwit_proto::types::IndexId;
use quickwit_storage::Storage;
use tokio::sync::{Mutex, OnceCell};
use tracing::error;

use super::file_backed_index::FileBackedIndex;
use super::store_operations::{METASTORE_FILE_NAME, load_index};

/// Lazy `FileBackedIndex`. It loads a `FileBackedIndex` on demand. When the index is first
/// loaded, it optionally spawns a task to periodically poll the storage and update the index.
pub(crate) struct LazyFileBackedIndex {
    index_id: IndexId,
    storage: Arc<dyn Storage>,
    polling_interval_opt: Option<Duration>,
    lazy_index: OnceCell<Arc<Mutex<FileBackedIndex>>>,
    /// Set on drop so that in-flight polls do not update an evicted index.
    evicted: Arc<AtomicBool>,
}

impl Drop for LazyFileBackedIndex {
    fn drop(&mut self) {
        self.evicted.store(true, Ordering::Release);
    }
}

impl LazyFileBackedIndex {
    /// Create `LazyFileBackedIndex`.
    pub fn new(
        storage: Arc<dyn Storage>,
        index_id: IndexId,
        polling_interval_opt: Option<Duration>,
        file_backed_index: Option<FileBackedIndex>,
    ) -> Self {
        let evicted = Arc::new(AtomicBool::new(false));
        let index_mutex_opt = file_backed_index.map(|index| Arc::new(Mutex::new(index)));
        // If the polling interval is configured and the index is already loaded,
        // spawn immediately the polling task
        if let Some(index_mutex) = &index_mutex_opt
            && let Some(polling_interval) = polling_interval_opt
        {
            spawn_index_metadata_polling_task(
                storage.clone(),
                index_id.clone(),
                Arc::downgrade(index_mutex),
                evicted.clone(),
                polling_interval,
            );
        }
        Self {
            index_id,
            storage,
            polling_interval_opt,
            lazy_index: OnceCell::new_with(index_mutex_opt),
            evicted,
        }
    }

    /// Gets a synchronized `FileBackedIndex`. If the index wasn't provided on creation, we load it
    /// lazily on the first call of this method.
    pub async fn get(&self) -> MetastoreResult<Arc<Mutex<FileBackedIndex>>> {
        self.lazy_index
            .get_or_try_init(|| async move {
                let index = load_index(&*self.storage, &self.index_id).await?;
                let index_mutex = Arc::new(Mutex::new(index));
                // When the index is loaded lazily, the polling task is not started in the
                // constructor so we do it here when the index is actually loaded.
                if let Some(polling_interval) = self.polling_interval_opt {
                    spawn_index_metadata_polling_task(
                        self.storage.clone(),
                        self.index_id.clone(),
                        Arc::downgrade(&index_mutex),
                        self.evicted.clone(),
                        polling_interval,
                    );
                }
                Ok(index_mutex)
            })
            .await
            .cloned()
    }
}

async fn poll_index_metadata_once(
    storage: &dyn Storage,
    index_id: &str,
    index_mutex: &Mutex<FileBackedIndex>,
    evicted: &AtomicBool,
) {
    let mut locked_index = index_mutex.lock().await;
    if locked_index.flip_recently_modified_down() {
        return;
    }
    let revision = locked_index.revision;
    // Do not hold the lock while loading the index so that readers are not blocked by polling.
    drop(locked_index);
    let load_index_result = load_index(storage, index_id).await;

    match load_index_result {
        Ok(index) => {
            let mut locked_index = index_mutex.lock().await;
            // Discard the snapshot if the index was evicted, discarded, or modified meanwhile.
            if !evicted.load(Ordering::Acquire)
                && !locked_index.discarded
                && locked_index.revision == revision
            {
                locked_index.replace(index);
            }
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
    metastore_weak: Weak<Mutex<FileBackedIndex>>,
    evicted: Arc<AtomicBool>,
    polling_interval: Duration,
) {
    tokio::task::spawn(async move {
        let mut interval = tokio::time::interval(polling_interval);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        interval.tick().await; //< this is to prevent fetch right after the first population of the data.

        while let Some(metadata_mutex) = metastore_weak.upgrade() {
            interval.tick().await;
            poll_index_metadata_once(&*storage, &index_id, &metadata_mutex, &evicted).await;
        }
    });
}

#[cfg(test)]
mod tests {
    use quickwit_storage::{MockStorage, OwnedBytes, RamStorage};
    use tokio::sync::oneshot;
    use tokio::task::JoinHandle;

    use super::*;
    use crate::{IndexMetadata, ListSplitsQuery, SplitMetadata};

    fn test_lazy_index() -> LazyFileBackedIndex {
        let index_metadata = IndexMetadata::for_test("test-index", "ram:///indexes/test-index");
        let storage = Arc::new(RamStorage::default());
        LazyFileBackedIndex::new(
            storage,
            "test-index".into(),
            None,
            Some(index_metadata.into()),
        )
    }

    /// Spawns a poll whose `get_all` returns a snapshot of the index taken now and stays paused
    /// until the returned sender fires.
    async fn spawn_paused_poll(
        lazy_index: &LazyFileBackedIndex,
    ) -> (
        Arc<Mutex<FileBackedIndex>>,
        JoinHandle<()>,
        oneshot::Sender<()>,
    ) {
        let index_mutex = lazy_index.get().await.unwrap();
        let snapshot = serde_json::to_vec(&*index_mutex.lock().await).unwrap();
        let (started_tx, started_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel::<()>();
        let mut storage = MockStorage::new();
        storage.expect_get_all().return_once(move |_| {
            started_tx.send(()).unwrap();
            let _ = tokio::task::block_in_place(|| release_rx.blocking_recv());
            Ok(OwnedBytes::new(snapshot))
        });
        let poll_index_mutex = index_mutex.clone();
        let evicted = lazy_index.evicted.clone();
        let poll_handle = tokio::spawn(async move {
            poll_index_metadata_once(&storage, "test-index", &poll_index_mutex, &evicted).await;
        });
        started_rx.await.unwrap();
        (index_mutex, poll_handle, release_tx)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_poll_does_not_lock_index_during_load() {
        let lazy_index = test_lazy_index();
        let (index_mutex, poll_handle, release_tx) = spawn_paused_poll(&lazy_index).await;

        // Readers such as `list_splits` must not wait for the poll to load the index.
        let locked_index = index_mutex.try_lock().unwrap();
        let splits = locked_index.list_splits(&ListSplitsQuery::for_all_indexes());
        assert!(splits.unwrap().is_empty());
        drop(locked_index);

        release_tx.send(()).unwrap();
        poll_handle.await.unwrap();
        assert_eq!(index_mutex.lock().await.revision, 1);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_poll_discards_stale_snapshot() {
        for case in ["local_mutation", "discarded", "evicted"] {
            let lazy_index = test_lazy_index();
            let (index_mutex, poll_handle, release_tx) = spawn_paused_poll(&lazy_index).await;
            match case {
                "local_mutation" => {
                    let mut locked_index = index_mutex.lock().await;
                    let mut new_index = locked_index.clone();
                    new_index
                        .stage_split(SplitMetadata::for_test("split".into()))
                        .unwrap();
                    locked_index.replace(new_index);
                }
                "discarded" => index_mutex.lock().await.discarded = true,
                _ => drop(lazy_index),
            }
            let revision = index_mutex.lock().await.revision;
            release_tx.send(()).unwrap();
            poll_handle.await.unwrap();
            assert_eq!(index_mutex.lock().await.revision, revision, "{case}");
        }
    }
}
