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
/// affected path(s) on completion or cancellation, so subsequent `get_all` calls start a fresh
/// read rather than sharing one started before the mutation. Range reads (`get_slice`,
/// `get_slice_stream`) assume immutable objects and are not invalidated.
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
        let _invalidate = InvalidateGetAllOnDrop {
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
        let _invalidate = InvalidateGetAllOnDrop {
            debouncer: &self.slice_debouncer,
            paths: &paths,
        };
        self.underlying.delete(path).await
    }

    async fn bulk_delete<'a>(&self, paths: &[&'a Path]) -> Result<(), BulkDeleteError> {
        let _invalidate = InvalidateGetAllOnDrop {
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

    #[tokio::test]
    async fn test_mutations_detach_in_flight_get_all() {
        let (path, sec) = (Path::new("idx/meta"), std::time::Duration::from_secs(1));
        let mut backend = crate::MockStorage::new();
        let err = || Err(std::io::Error::other("io").into());
        backend.expect_put().times(1).returning(|_, _| Ok(()));
        backend.expect_put().times(1).returning(move |_, _| err());
        backend.expect_delete().times(1).returning(|_| Ok(()));
        backend.expect_bulk_delete().times(1).returning(|_| Ok(()));
        let v1 = OwnedBytes::new(b"v1".to_vec());
        backend.expect_get_all().returning(move |_| Ok(v1.clone()));
        let storage = DebouncedStorage::new(backend);
        let deb = &storage.slice_debouncer;
        for op in 0..4 {
            let _stale = deb.get_or_create((path.to_owned(), GET_ALL_RANGE), std::future::pending);
            assert!(futures::poll!(Box::pin(storage.get_all(path))).is_pending());
            match op {
                0 => storage.put(path, Box::new(Vec::new())).await.unwrap(),
                1 => assert!(storage.put(path, Box::new(Vec::new())).await.is_err()),
                2 => storage.delete(path).await.unwrap(),
                _ => storage.bulk_delete(&[path]).await.unwrap(),
            }
            let res = tokio::time::timeout(sec, storage.get_all(path)).await;
            assert_eq!(res.unwrap().unwrap().as_slice(), b"v1");
        }
    }
}
