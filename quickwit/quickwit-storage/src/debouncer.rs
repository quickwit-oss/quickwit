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

use std::collections::hash_map::Entry as HashMapEntry;
use std::fmt;
use std::hash::Hash;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};

use ahash::HashMap;
use async_trait::async_trait;
use futures::future::{BoxFuture, Shared, WeakShared};
use futures::{Future, FutureExt};
use quickwit_common::uri::Uri;
use tantivy::directory::OwnedBytes;
use tokio::io::AsyncRead;

use crate::storage::SendableAsync;
use crate::{BulkDeleteError, ListObjectsStream, Storage, StorageResult};

mod stream;
use stream::StreamDebouncer;

/// Number of independent hash-map shards used by [`AsyncDebouncer`] and [`StreamDebouncer`].
///
/// Must be a power of two so shard selection reduces to a bitmask.
pub(super) const NUM_SHARDS: usize = 64;

const _: () = assert!(NUM_SHARDS.is_power_of_two());

struct DebouncerEntry<V> {
    id: u64,
    weak: WeakShared<BoxFuture<'static, V>>,
}

type DebouncerShard<K, V> = Mutex<HashMap<K, DebouncerEntry<V>>>;

struct AsyncDebouncerInner<K, V> {
    hasher: ahash::RandomState,
    shards: [DebouncerShard<K, V>; NUM_SHARDS],
    next_id: AtomicU64,
}

struct RemoveOnDrop<K: Hash + Eq, V> {
    inner: Weak<AsyncDebouncerInner<K, V>>,
    shard_idx: usize,
    key: Option<K>,
    id: u64,
}

impl<K: Hash + Eq, V> Drop for RemoveOnDrop<K, V> {
    fn drop(&mut self) {
        let Some(key) = self.key.take() else {
            return;
        };
        let Some(inner) = self.inner.upgrade() else {
            return;
        };
        let Ok(mut shard) = inner.shards[self.shard_idx].lock() else {
            return;
        };
        if let HashMapEntry::Occupied(occupied) = shard.entry(key)
            && occupied.get().id == self.id
        {
            occupied.remove();
        }
    }
}

/// The AsyncDebouncer debounces inflight Futures, so that concurrent async request to the same data
/// source can be deduplicated.
///
/// Since we pass the Future potentially to multiple consumer, everything needs to be cloneable. The
/// data and the future. This is reflected on the generic type bounds for the value V: Clone.
///
/// Since most Futures return an Result<V, Error>, this also encompasses the error.
pub struct AsyncDebouncer<K, V: Clone> {
    inner: Arc<AsyncDebouncerInner<K, V>>,
}

impl<K, V: Clone> Clone for AsyncDebouncer<K, V> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<K, V: Clone> Default for AsyncDebouncer<K, V> {
    fn default() -> Self {
        Self {
            inner: Arc::new(AsyncDebouncerInner {
                hasher: ahash::RandomState::new(),
                shards: std::array::from_fn(|_| Mutex::new(HashMap::default())),
                next_id: AtomicU64::new(0),
            }),
        }
    }
}

impl<K, V: Clone> AsyncDebouncer<K, V> {
    /// Returns the number of entries currently in the debouncing cache across all shards.
    pub fn len(&self) -> usize {
        self.inner
            .shards
            .iter()
            .map(|shard| shard.lock().unwrap().len())
            .sum()
    }

    /// Returns `true` if there are no inflight entries in the debouncing cache.
    pub fn is_empty(&self) -> bool {
        self.inner
            .shards
            .iter()
            .all(|shard| shard.lock().unwrap().is_empty())
    }
}

impl<K: Hash + Eq + Clone + Send + 'static, V: Clone + Send + Sync + 'static> AsyncDebouncer<K, V> {
    #[inline]
    fn shard_idx(&self, key: &K) -> usize {
        (self.inner.hasher.hash_one(key) as usize) & (NUM_SHARDS - 1)
    }

    /// Returns the inflight future for `key`, deduplicating concurrent calls: if a future for
    /// `key` is already inflight, all callers await that same shared future; otherwise
    /// `build_a_future_fast` is invoked to create one.
    ///
    /// Each inserted future is wrapped with an RAII drop guard that removes its own entry in O(1)
    /// when the inner future either resolves or is cancelled (all `Shared` handles dropped). A
    /// monotonic entry ID prevents a slow-dropping guard from removing a newer entry inserted
    /// under the same key.
    ///
    /// # Hidden contract
    ///
    /// `build_a_future_fast` is invoked **while the shard lock is held**. It must therefore:
    /// - be cheap — it only *constructs* the future, it must not perform blocking work (the future
    ///   itself is awaited later, outside the lock);
    /// - never re-enter this `AsyncDebouncer` (e.g. call `get_or_create` on the same instance),
    ///   which could deadlock, since each shard lock is a non-reentrant [`std::sync::Mutex`].
    ///
    /// Holding the shard lock across both the lookup and the insert is deliberate: it makes the
    /// lookup-then-insert atomic, so two concurrent callers for the same key cannot both build
    /// and race to insert. The lock is always released before the future is awaited.
    fn get_or_create<T, F>(&self, key: K, build_a_future_fast: T) -> Shared<BoxFuture<'static, V>>
    where
        T: FnOnce() -> F,
        F: Future<Output = V> + Send + 'static,
    {
        let shard_idx = self.shard_idx(&key);
        let mut shard_guard = self.inner.shards[shard_idx].lock().unwrap();

        // A stale entry whose last `Shared` handle just dropped (before its `RemoveOnDrop` guard
        // acquires this shard lock) fails to upgrade and is safely overwritten with a fresh ID.
        if let Some(fut) = shard_guard.get(&key).and_then(|entry| entry.weak.upgrade()) {
            return fut;
        }

        // Note that we call build_a_future_fast WHILE holding the shard lock.
        // For this reason, it is crucial to only call this function with a cheap and simple future
        // builder.
        let id = self.inner.next_id.fetch_add(1, Ordering::Relaxed);
        let inner_fut = build_a_future_fast();
        let drop_guard = RemoveOnDrop {
            inner: Arc::downgrade(&self.inner),
            shard_idx,
            key: Some(key.clone()),
            id,
        };
        let fut = Box::pin(async move {
            let _guard = drop_guard;
            inner_fut.await
        }) as BoxFuture<'static, V>;
        let fut = fut.shared();
        let weak = fut.clone().downgrade().unwrap();
        shard_guard.insert(key, DebouncerEntry { id, weak });

        fut
    }
}

type DebouncerKey = (PathBuf, Range<usize>);

/// Just to keep in mind there is a race condition on debouncing, when combined with delete
///
/// All on the same key
/// start get R1
/// start delete R2
/// end delete R2
/// start get R3
/// end get R1
/// end get R3
///
/// ==> R3 would return the cached result, although the resource has been deleted.
pub(crate) struct DebouncedStorage<T> {
    // Wrap underlying in Arc, because the Future is stored in the cache, which has 'static
    // lifetime associated.
    underlying: Arc<T>,
    slice_debouncer: AsyncDebouncer<DebouncerKey, StorageResult<OwnedBytes>>,
    stream_debouncer: StreamDebouncer,
}

impl<T> fmt::Debug for DebouncedStorage<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DebouncedStorage").finish()
    }
}

impl<T: Storage> DebouncedStorage<T> {
    pub(crate) fn new(underlying: T) -> Self {
        Self {
            underlying: Arc::new(underlying),
            slice_debouncer: AsyncDebouncer::default(),
            stream_debouncer: StreamDebouncer::default(),
        }
    }
}

#[async_trait]
impl<T: Storage> Storage for DebouncedStorage<T> {
    async fn check_connectivity(&self) -> anyhow::Result<()> {
        self.underlying.check_connectivity().await
    }

    async fn put(
        &self,
        path: &Path,
        payload: Box<dyn crate::PutPayload>,
    ) -> crate::StorageResult<()> {
        self.underlying.put(path, payload).await
    }

    async fn copy_to(&self, path: &Path, output: &mut dyn SendableAsync) -> StorageResult<()> {
        self.underlying.copy_to(path, output).await
    }

    async fn get_slice(&self, path: &Path, range: Range<usize>) -> StorageResult<OwnedBytes> {
        let underlying = self.underlying.clone();
        let key = (path.to_owned(), range);
        self.slice_debouncer
            .get_or_create(key.clone(), || async move {
                underlying.get_slice(&key.0, key.1).await
            })
            .await
    }

    async fn get_slice_into(
        &self,
        path: &Path,
        range: Range<usize>,
        buffer: &mut [u8],
    ) -> StorageResult<()> {
        // Forward caller-owned buffers directly to preserve backend accounting and streaming.
        self.underlying.get_slice_into(path, range, buffer).await
    }

    async fn get_slice_stream(
        &self,
        path: &Path,
        range: Range<usize>,
    ) -> StorageResult<Box<dyn AsyncRead + Send + Unpin>> {
        self.stream_debouncer
            .get_slice_stream(self.underlying.clone(), path, range)
            .await
    }

    async fn delete(&self, path: &Path) -> StorageResult<()> {
        self.underlying.delete(path).await
    }

    async fn bulk_delete<'a>(&self, paths: &[&'a Path]) -> Result<(), BulkDeleteError> {
        self.underlying.bulk_delete(paths).await
    }

    fn list(&self, prefix: &Path) -> ListObjectsStream {
        self.underlying.list(prefix)
    }

    async fn get_all(&self, path: &Path) -> StorageResult<OwnedBytes> {
        let underlying = self.underlying.clone();
        let key = (path.to_owned(), 0..usize::MAX);
        self.slice_debouncer
            .get_or_create(
                key.clone(),
                || async move { underlying.get_all(&key.0).await },
            )
            .await
    }

    fn uri(&self) -> &Uri {
        self.underlying.uri()
    }

    async fn file_num_bytes(&self, path: &Path) -> StorageResult<u64> {
        self.underlying.file_num_bytes(path).await
    }
}

#[cfg(test)]
mod tests {

    use std::ops::Range;
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::time::Duration;

    use tempfile::TempDir;
    use tokio::fs::{self, File};
    use tokio::io::AsyncWriteExt;
    use tokio::sync::watch;
    use tokio::task;

    use super::*;

    #[tokio::test]
    async fn test_get_slice_into_forwards_to_backend() {
        let mut backend = crate::MockStorage::new();
        backend.expect_get_slice_stream().never();
        backend
            .expect_get_slice_into()
            .times(1)
            .returning(|path, range, buffer| {
                assert_eq!(path, Path::new("object"));
                assert_eq!(range, 2..5);
                buffer.copy_from_slice(b"abc");
                Ok(())
            });
        let storage = DebouncedStorage::new(backend);
        let mut buffer = [0; 3];
        storage
            .get_slice_into(Path::new("object"), 2..5, &mut buffer)
            .await
            .unwrap();
        assert_eq!(&buffer, b"abc");
    }

    #[test]
    fn test_sync_and_send() {
        fn is_sync<T: Sync>() {}
        fn is_send<T: Send>() {}
        is_sync::<AsyncDebouncer<String, Result<String, String>>>();
        is_send::<AsyncDebouncer<String, Result<String, String>>>();
    }

    #[derive(Hash, Clone, Debug, Eq, PartialEq)]
    pub struct SliceAddress {
        pub path: PathBuf,
        pub byte_range: Range<usize>,
    }

    async fn get_test_file(temp_dir: &TempDir) -> Arc<PathBuf> {
        let test_filepath1 = Arc::new(temp_dir.path().join("f1"));

        let mut file1 = File::create(test_filepath1.as_ref()).await.unwrap();
        file1.write_all("nice cache dude".as_bytes()).await.unwrap();
        test_filepath1
    }

    #[tokio::test]
    async fn test_async_slice_cache() {
        // test data

        let temp_dir = tempfile::tempdir().unwrap();
        let test_filepath1 = get_test_file(&temp_dir).await;

        let cache: AsyncDebouncer<SliceAddress, Result<String, String>> = AsyncDebouncer::default();

        let addr1 = SliceAddress {
            path: test_filepath1.as_ref().clone(),
            byte_range: 10..20,
        };

        static COUNT: AtomicU32 = AtomicU32::new(0);

        // Load via closure
        let _val = cache
            .get_or_create(addr1.clone(), || {
                let test_filepath1 = test_filepath1.clone();
                async move {
                    COUNT.fetch_add(1, Ordering::SeqCst);
                    let contents = Box::pin(fs::read_to_string(test_filepath1.as_ref().clone()))
                        .await
                        // to string, so that the error is cloneable
                        .map_err(|err| err.to_string())?;

                    Ok(contents)
                }
            })
            .await
            .unwrap();

        // Load via function
        let _val = cache
            .get_or_create(addr1, || {
                load_via_fn(test_filepath1.as_ref().clone(), &COUNT)
            })
            .await
            .unwrap();

        assert_eq!(COUNT.load(Ordering::SeqCst), 2);

        // Load via function, new entry
        let addr2 = SliceAddress {
            path: test_filepath1.as_ref().clone(),
            byte_range: 10..30,
        };

        let _val = cache
            .get_or_create(addr2.to_owned(), || {
                load_via_fn(test_filepath1.as_ref().clone(), &COUNT)
            })
            .await
            .unwrap();

        assert_eq!(COUNT.load(Ordering::SeqCst), 3);

        let load = || load_via_fn(test_filepath1.as_ref().clone(), &COUNT);

        let handles = vec![
            cache.get_or_create(addr2.to_owned(), load),
            cache.get_or_create(addr2.to_owned(), load),
        ];

        futures::future::join_all(handles).await;

        // Count is only increased by one, because of debouncing
        assert_eq!(COUNT.load(Ordering::SeqCst), 4);

        // Quadruple debouncing
        let handles = vec![
            cache.get_or_create(addr2.to_owned(), load),
            cache.get_or_create(addr2.to_owned(), load),
            cache.get_or_create(addr2.to_owned(), load),
            cache.get_or_create(addr2.to_owned(), load),
        ];
        futures::future::join_all(handles).await;

        // Count is only increased by one, because of debouncing
        assert_eq!(COUNT.load(Ordering::SeqCst), 5);
        assert!(cache.is_empty());
    }

    #[tokio::test]
    async fn test_debounce() {
        let temp_dir = tempfile::tempdir().unwrap();
        let test_filepath1 = get_test_file(&temp_dir).await;

        let cache: AsyncDebouncer<SliceAddress, Result<String, String>> = AsyncDebouncer::default();

        let addr2 = SliceAddress {
            path: test_filepath1.as_ref().clone(),
            byte_range: 10..20,
        };
        static COUNT: AtomicU32 = AtomicU32::new(0);

        let load = || load_via_fn(test_filepath1.as_ref().clone(), &COUNT);

        let handles = vec![
            cache.get_or_create(addr2.to_owned(), load),
            cache.get_or_create(addr2.to_owned(), load),
        ];

        futures::future::join_all(handles).await;

        // Count is only increased by one, because of debouncing
        assert_eq!(COUNT.load(Ordering::SeqCst), 1);
        assert_eq!(cache.len(), 0);
    }

    #[tokio::test]
    async fn test_cancellation_future() {
        use tokio::time::timeout;
        let cache: AsyncDebouncer<String, Result<String, String>> = AsyncDebouncer::default();

        let load = || async {
            timeout(Duration::from_millis(10), load_via_fn2())
                .await
                .map_err(|err| err.to_string())
        };

        cache
            .get_or_create("key1".to_owned(), load)
            .await
            .unwrap_err();
        assert_eq!(cache.len(), 0);
        let val = cache.get_or_create("key1".to_owned(), load).await;
        assert!(val.is_err());
        assert_eq!(cache.len(), 0);
    }

    async fn load_via_fn2() -> String {
        tokio::time::sleep(Duration::from_millis(500)).await;
        "blub".to_string()
    }

    #[tokio::test]
    async fn test_cancellation_task() {
        let debouncer = AsyncDebouncer::default();
        let load = || async { load_via_fn2().await };

        let debouncer_clone = debouncer.clone();
        let handle =
            task::spawn(
                async move { debouncer_clone.get_or_create("key0".to_owned(), load).await },
            );
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(debouncer.len(), 1);

        // Aborting the task drops the only `Shared` handle, which drops the inner future and
        // immediately removes the entry via `RemoveOnDrop`.
        handle.abort();
        let _ = handle.await;
        assert_eq!(debouncer.len(), 0);

        // A subsequent call completes and removes its entry immediately on resolution.
        debouncer.get_or_create("key0".to_owned(), load).await;
        assert_eq!(debouncer.len(), 0);

        for i in 0..4_096 {
            let fut = debouncer.get_or_create(format!("key{i}"), load);
            assert_eq!(debouncer.len(), 1);
            drop(fut);
            assert_eq!(debouncer.len(), 0);
        }
    }

    #[tokio::test]
    async fn test_overwrite_race_preserves_newer_entry() {
        let debouncer: AsyncDebouncer<String, usize> = AsyncDebouncer::default();
        let (gate_tx, gate_rx) = watch::channel(false);

        let fut1 = debouncer.get_or_create("k".to_owned(), || async { 1 });
        let shard_idx = debouncer.shard_idx(&"k".to_owned());

        // Simulate a stale guard dropping after a newer entry already overwrote the same key.
        let stale_guard = RemoveOnDrop {
            inner: Arc::downgrade(&debouncer.inner),
            shard_idx,
            key: Some("k".to_owned()),
            id: 0,
        };
        drop(fut1);
        assert_eq!(debouncer.len(), 0);

        let mut rx2 = gate_rx.clone();
        let fut2 = debouncer.get_or_create("k".to_owned(), move || async move {
            let _ = rx2.wait_for(|open| *open).await;
            2
        });
        assert_eq!(debouncer.len(), 1);

        // Dropping the stale guard with id=0 must NOT remove the newer entry (id=1).
        drop(stale_guard);
        assert_eq!(debouncer.len(), 1);

        // A concurrent caller must still join fut2 rather than building a new future.
        let fut3 = debouncer.get_or_create("k".to_owned(), || async { 999 });
        gate_tx.send(true).unwrap();
        assert_eq!(fut2.await, 2);
        assert_eq!(fut3.await, 2);
        assert_eq!(debouncer.len(), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_many_concurrent_live_futures_reclaim_cleanly() {
        const NUM_TASKS: usize = 20;
        const KEYS_PER_TASK: usize = 2_500;
        const TOTAL_KEYS: usize = NUM_TASKS * KEYS_PER_TASK;

        let debouncer = AsyncDebouncer::<usize, usize>::default();
        let (gate_tx, gate_rx) = watch::channel(false);

        // Insert 50,000 live futures concurrently while holding all of them open.
        let mut insert_handles = Vec::with_capacity(NUM_TASKS);
        for task_id in 0..NUM_TASKS {
            let debouncer = debouncer.clone();
            let gate_rx = gate_rx.clone();
            insert_handles.push(tokio::spawn(async move {
                let mut futs = Vec::with_capacity(KEYS_PER_TASK);
                for offset in 0..KEYS_PER_TASK {
                    let key = task_id * KEYS_PER_TASK + offset;
                    let mut rx = gate_rx.clone();
                    let fut = debouncer.get_or_create(key, move || async move {
                        let _ = rx.wait_for(|open| *open).await;
                        key
                    });
                    futs.push((key, fut));
                }
                futs
            }));
        }

        let mut all_futs = Vec::with_capacity(TOTAL_KEYS);
        for handle in insert_handles {
            all_futs.extend(handle.await.unwrap());
        }
        assert_eq!(debouncer.len(), TOTAL_KEYS);

        // Release all futures and verify every entry is reclaimed on completion.
        gate_tx.send(true).unwrap();
        let results = futures::future::join_all(all_futs.into_iter().map(|(k, f)| async move {
            assert_eq!(f.await, k);
        }))
        .await;
        assert_eq!(results.len(), TOTAL_KEYS);
        assert!(debouncer.is_empty());
    }

    async fn load_via_fn(path: PathBuf, cnt: &AtomicU32) -> Result<String, String> {
        cnt.fetch_add(1, Ordering::SeqCst);
        let contents = Box::pin(fs::read_to_string(path))
            .await
            .map_err(|err| err.to_string())?;
        // sleep so the requests can be reproducible debounced
        tokio::time::sleep(Duration::from_millis(10)).await;
        Ok(contents)
    }
}
