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

pub use async_debouncer::AsyncDebouncer;
use stream::StreamDebouncer;

const NUM_DEBOUNCER_SHARDS: usize = 64;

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
    slice_debouncer: AsyncDebouncer,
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
}
