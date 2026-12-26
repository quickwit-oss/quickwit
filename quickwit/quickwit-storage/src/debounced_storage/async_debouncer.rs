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

use std::hash::Hash;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};

use dashmap::DashMap;
use dashmap::mapref::entry::Entry as DashMapEntry;
use futures::future::{BoxFuture, Shared, WeakShared};
use futures::{Future, FutureExt};
use tantivy::directory::OwnedBytes;

use super::NUM_DEBOUNCER_SHARDS;
use crate::StorageResult;
use crate::debounced_storage::DebouncerKey;

struct DebouncerEntry<V> {
    id: u64,
    weak: WeakShared<BoxFuture<'static, V>>,
}

struct AsyncDebouncerInner<K, V> {
    in_flight: DashMap<K, DebouncerEntry<V>, ahash::RandomState>,
    next_id: AtomicU64,
}

struct RemoveOnDrop<K: Hash + Eq, V> {
    inner: Weak<AsyncDebouncerInner<K, V>>,
    key: K,
    id: u64,
}

impl<K: Hash + Eq, V> Drop for RemoveOnDrop<K, V> {
    fn drop(&mut self) {
        let Some(inner) = self.inner.upgrade() else {
            return;
        };
        inner
            .in_flight
            .remove_if(&self.key, |_, entry| entry.id == self.id);
    }
}

/// The AsyncDebouncer debounces inflight Futures, so that concurrent async request to the same data
/// source can be deduplicated.
///
/// Since we pass the Future potentially to multiple consumer, everything needs to be cloneable. The
/// data and the future. This is reflected on the generic type bounds for the value V: Clone.
///
/// Since most Futures return an Result<V, Error>, this also encompasses the error.
#[derive(Clone)]
pub(super) struct AsyncDebouncer<K = DebouncerKey, V: Clone = StorageResult<OwnedBytes>> {
    inner: Arc<AsyncDebouncerInner<K, V>>,
}

impl<K: Hash + Eq, V: Clone> Default for AsyncDebouncer<K, V> {
    fn default() -> Self {
        Self {
            inner: Arc::new(AsyncDebouncerInner {
                in_flight: DashMap::with_hasher_and_shard_amount(
                    ahash::RandomState::new(),
                    NUM_DEBOUNCER_SHARDS,
                ),
                next_id: AtomicU64::new(0),
            }),
        }
    }
}

#[cfg(test)]
impl<K: Hash + Eq, V: Clone> AsyncDebouncer<K, V> {
    fn len(&self) -> usize {
        self.inner.in_flight.len()
    }
}

impl<K: Hash + Eq + Clone + Send + Sync + 'static, V: Clone + Send + Sync + 'static>
    AsyncDebouncer<K, V>
{
    fn build_shared_entry<T, F>(
        &self,
        key: K,
        build_a_future_fast: T,
    ) -> (Shared<BoxFuture<'static, V>>, DebouncerEntry<V>)
    where
        T: FnOnce() -> F,
        F: Future<Output = V> + Send + 'static,
    {
        let id = self.inner.next_id.fetch_add(1, Ordering::Relaxed);
        let inner_fut = build_a_future_fast();
        let drop_guard = RemoveOnDrop {
            inner: Arc::downgrade(&self.inner),
            key,
            id,
        };
        let boxed_fut = Box::pin(async move {
            let _guard = drop_guard;
            inner_fut.await
        }) as BoxFuture<'static, V>;
        let fut = boxed_fut.shared();
        let weak = fut.clone().downgrade().unwrap();
        (fut, DebouncerEntry { id, weak })
    }

    /// Returns the inflight future for `key`, deduplicating concurrent calls: if a future for
    /// `key` is already inflight, all callers await that same shared future; otherwise
    /// `build_a_future_fast` is invoked to create one.
    ///
    /// Each inserted future is wrapped with an RAII drop guard that removes its own entry either
    /// after completion or when the entire future is dropped.
    ///
    /// A monotonic entry ID prevents a slow-dropping guard from removing a newer entry inserted
    /// under the same key.
    ///
    /// # Hidden contract
    ///
    /// `build_a_future_fast` is invoked **while the shard lock is held**. It must therefore:
    /// - be cheap — it only *constructs* the future, it must not perform blocking work (the future
    ///   itself is awaited later, outside the lock);
    /// - never re-enter this `AsyncDebouncer` (e.g. call `get_or_create` on the same instance),
    ///   which could deadlock, since each `DashMap` shard lock is non-reentrant.
    ///
    /// Holding the shard lock across both the lookup and the insert is deliberate: it makes the
    /// lookup-then-insert atomic, so two concurrent callers for the same key cannot both build
    /// and race to insert. The lock is always released before the future is awaited.
    pub(super) fn get_or_create<T, F>(
        &self,
        key: K,
        build_a_future_fast: T,
    ) -> Shared<BoxFuture<'static, V>>
    where
        T: FnOnce() -> F,
        F: Future<Output = V> + Send + 'static,
    {
        match self.inner.in_flight.entry(key.clone()) {
            DashMapEntry::Occupied(mut occupied) => {
                // A stale entry whose last `Shared` handle just dropped (before its
                // `RemoveOnDrop` guard acquires this shard lock) fails to upgrade and is
                // safely overwritten with a fresh ID.
                if let Some(existing_fut) = occupied.get().weak.upgrade() {
                    return existing_fut;
                }
                let (new_fut, entry) = self.build_shared_entry(key, build_a_future_fast);
                occupied.insert(entry);
                new_fut
            }
            DashMapEntry::Vacant(vacant) => {
                let (new_fut, entry) = self.build_shared_entry(key, build_a_future_fast);
                vacant.insert(entry);
                new_fut
            }
        }
    }

    /// Detaches any in-flight future for `key` so subsequent callers start a fresh request.
    /// Detached callers keep running and their drop guard will not evict a newer entry because
    /// each entry carries a monotonic `id`.
    pub(super) fn invalidate(&self, key: &K) {
        self.inner.in_flight.remove(key);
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
        assert_eq!(cache.len(), 0);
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

        // Simulate a stale guard dropping after a newer entry already overwrote the same key.
        let stale_guard = RemoveOnDrop {
            inner: Arc::downgrade(&debouncer.inner),
            key: "k".to_string(),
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

        // `invalidate` detaches an in-flight entry without letting it evict a replacement.
        let old = debouncer.get_or_create("k".to_owned(), || async { 10 });
        debouncer.invalidate(&"k".to_string());
        assert_eq!(debouncer.len(), 0);
        let new = debouncer.get_or_create("k".to_owned(), || async { 20 });
        assert_eq!((old.await, debouncer.len()), (10, 1));
        let joined = debouncer.get_or_create("k".to_owned(), || async { 999 });
        assert_eq!((new.await, joined.await, debouncer.len()), (20, 20, 0));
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
        assert_eq!(debouncer.len(), 0);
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
