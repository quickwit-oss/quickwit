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

use std::fmt;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use quickwit_common::uri::Uri;
use tantivy::directory::OwnedBytes;
use tokio::io::AsyncRead;

use crate::storage::SendableAsync;
use crate::{BulkDeleteError, ListObjectsStream, Storage, StorageResult};

mod async_debouncer;
mod stream;

use async_debouncer::AsyncDebouncer;
use stream::StreamDebouncer;

const NUM_DEBOUNCER_SHARDS: usize = 64;
const GET_ALL_RANGE: Range<usize> = 0..usize::MAX;

type DebouncerKey = (PathBuf, Range<usize>);

struct InvalidateGetAllOnDrop<'a> {
    debouncer: &'a AsyncDebouncer,
    paths: &'a [&'a Path],
}

impl Drop for InvalidateGetAllOnDrop<'_> {
    fn drop(&mut self) {
        for path in self.paths {
            self.debouncer
                .invalidate(&(path.to_path_buf(), GET_ALL_RANGE));
        }
    }
}

/// Storage decorator that deduplicates concurrent in-flight reads targeting the same path.
///
/// Mutations (`put`, `delete`, `bulk_delete`) detach any in-flight `get_all` entry for the
/// affected path(s) on completion or cancellation. Range reads (`get_slice`, `get_slice_stream`)
/// assume immutable objects and are not invalidated.
pub struct DebouncedStorage<T> {
    // Wrap underlying in Arc, because the Future is stored in the cache, which has 'static
    // lifetime associated.
    underlying: Arc<T>,
    slice_debouncer: AsyncDebouncer,
    stream_debouncer: StreamDebouncer,
}

impl<T> fmt::Debug for DebouncedStorage<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DebouncedStorage").finish()
    }
}

impl<T: Storage> DebouncedStorage<T> {
    /// Wraps `underlying` in a [`DebouncedStorage`].
    pub fn new(underlying: T) -> Self {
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
        let paths = [path];
        let _invalidate_guard = InvalidateGetAllOnDrop {
            debouncer: &self.slice_debouncer,
            paths: &paths,
        };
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
        let paths = [path];
        let _invalidate_guard = InvalidateGetAllOnDrop {
            debouncer: &self.slice_debouncer,
            paths: &paths,
        };
        self.underlying.delete(path).await
    }

    async fn bulk_delete<'a>(&self, paths: &[&'a Path]) -> Result<(), BulkDeleteError> {
        let _invalidate_guard = InvalidateGetAllOnDrop {
            debouncer: &self.slice_debouncer,
            paths,
        };
        self.underlying.bulk_delete(paths).await
    }

    fn list(&self, prefix: &Path) -> ListObjectsStream {
        self.underlying.list(prefix)
    }

    async fn get_all(&self, path: &Path) -> StorageResult<OwnedBytes> {
        let underlying = self.underlying.clone();
        let key = (path.to_owned(), GET_ALL_RANGE);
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
    use std::sync::Mutex;
    use std::time::Duration;

    use tokio::sync::oneshot;

    use super::*;
    use crate::{PutPayload, RamStorage, StorageErrorKind};

    type GateSlot = Mutex<Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>>;

    #[derive(Debug, Default)]
    struct GatedGetAllStorage {
        inner: RamStorage,
        get_all_gate: GateSlot,
        put_gate: GateSlot,
        fail_next_put: Mutex<bool>,
    }

    async fn wait_gate(slot: &GateSlot) {
        let gate = slot.lock().unwrap().take();
        if let Some((started_tx, release_rx)) = gate {
            let _ = started_tx.send(());
            let _ = tokio::time::timeout(Duration::from_secs(5), release_rx).await;
        }
    }

    #[async_trait]
    impl Storage for GatedGetAllStorage {
        async fn check_connectivity(&self) -> anyhow::Result<()> {
            unimplemented!()
        }

        async fn put(&self, path: &Path, payload: Box<dyn PutPayload>) -> StorageResult<()> {
            self.inner.put(path, payload).await?;
            wait_gate(&self.put_gate).await;
            if std::mem::replace(&mut *self.fail_next_put.lock().unwrap(), false) {
                return Err(StorageErrorKind::Io.with_error(anyhow::anyhow!("put failed")));
            }
            Ok(())
        }

        async fn copy_to(&self, _: &Path, _: &mut dyn SendableAsync) -> StorageResult<()> {
            unimplemented!()
        }
        async fn get_slice(&self, _: &Path, _: Range<usize>) -> StorageResult<OwnedBytes> {
            unimplemented!()
        }
        async fn get_slice_into(
            &self,
            _: &Path,
            _: Range<usize>,
            _: &mut [u8],
        ) -> StorageResult<()> {
            unimplemented!()
        }
        async fn get_slice_stream(
            &self,
            _: &Path,
            _: Range<usize>,
        ) -> StorageResult<Box<dyn AsyncRead + Send + Unpin>> {
            unimplemented!()
        }

        async fn get_all(&self, path: &Path) -> StorageResult<OwnedBytes> {
            let res = self.inner.get_all(path).await;
            wait_gate(&self.get_all_gate).await;
            res
        }

        async fn delete(&self, path: &Path) -> StorageResult<()> {
            self.inner.delete(path).await
        }
        async fn bulk_delete<'a>(&self, paths: &[&'a Path]) -> Result<(), BulkDeleteError> {
            self.inner.bulk_delete(paths).await
        }
        async fn file_num_bytes(&self, _: &Path) -> StorageResult<u64> {
            unimplemented!()
        }
        fn uri(&self) -> &Uri {
            self.inner.uri()
        }
    }

    async fn timed<F: std::future::Future>(secs: u64, fut: F) -> F::Output {
        tokio::time::timeout(Duration::from_secs(secs), fut)
            .await
            .expect("timed out")
    }

    async fn gated_get(
        storage: &Arc<DebouncedStorage<GatedGetAllStorage>>,
        path: &'static Path,
    ) -> (tokio::task::JoinHandle<OwnedBytes>, oneshot::Sender<()>) {
        let ((stx, srx), (rtx, rrx)) = (oneshot::channel(), oneshot::channel());
        *storage.underlying.get_all_gate.lock().unwrap() = Some((stx, rrx));
        let storage_clone = storage.clone();
        let task = tokio::spawn(async move { storage_clone.get_all(path).await.unwrap() });
        timed(5, srx).await.unwrap();
        (task, rtx)
    }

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

    #[tokio::test]
    async fn test_mutations_detach_in_flight_get_all() {
        let path = Path::new("index/metastore.json");
        let storage = Arc::new(DebouncedStorage::new(GatedGetAllStorage::default()));
        storage.put(path, Box::new(b"v0".to_vec())).await.unwrap();

        // PUT success: detached get_all completing does not disturb a newer in-flight get_all.
        let (stale, rel_stale) = gated_get(&storage, path).await;
        timed(5, storage.put(path, Box::new(b"v1".to_vec())))
            .await
            .unwrap();
        let (fresh, rel_fresh) = gated_get(&storage, path).await;
        let _ = rel_stale.send(());
        assert_eq!(timed(5, stale).await.unwrap().as_slice(), b"v0");
        let _ = rel_fresh.send(());
        assert_eq!(timed(1, fresh).await.unwrap().as_slice(), b"v1");

        // PUT error-after-persist detaches in-flight get_all.
        let (stale, rel) = gated_get(&storage, path).await;
        *storage.underlying.fail_next_put.lock().unwrap() = true;
        assert_eq!(
            timed(5, storage.put(path, Box::new(b"v2".to_vec())))
                .await
                .unwrap_err()
                .kind(),
            StorageErrorKind::Io
        );
        assert_eq!(
            timed(1, storage.get_all(path)).await.unwrap().as_slice(),
            b"v2"
        );
        let _ = rel.send(());
        assert_eq!(timed(5, stale).await.unwrap().as_slice(), b"v1");

        // Cancelled PUT after persist detaches in-flight get_all.
        let (stale, rel) = gated_get(&storage, path).await;
        let ((ptx, prx), (_rtx, rrx)) = (oneshot::channel(), oneshot::channel());
        *storage.underlying.put_gate.lock().unwrap() = Some((ptx, rrx));
        let storage_clone = storage.clone();
        let put_task =
            tokio::spawn(async move { storage_clone.put(path, Box::new(b"v3".to_vec())).await });
        timed(5, prx).await.unwrap();
        put_task.abort();
        let _ = timed(5, put_task).await;
        assert_eq!(
            timed(1, storage.get_all(path)).await.unwrap().as_slice(),
            b"v3"
        );
        let _ = rel.send(());
        assert_eq!(timed(5, stale).await.unwrap().as_slice(), b"v2");

        // delete and bulk_delete detach in-flight get_all.
        for (target, bulk) in [(Path::new("i/a"), false), (Path::new("i/b"), true)] {
            storage.put(target, Box::new(b"v0".to_vec())).await.unwrap();
            let (stale, rel) = gated_get(&storage, target).await;
            if bulk {
                timed(5, storage.bulk_delete(&[target])).await.unwrap();
            } else {
                timed(5, storage.delete(target)).await.unwrap();
            }
            assert_eq!(
                timed(1, storage.get_all(target)).await.unwrap_err().kind(),
                StorageErrorKind::NotFound
            );
            let _ = rel.send(());
            assert_eq!(timed(5, stale).await.unwrap().as_slice(), b"v0");
        }
    }
}
