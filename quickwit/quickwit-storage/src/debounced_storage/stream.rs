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

use std::io;
use std::ops::Range;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use bytes::Bytes;
use dashmap::DashMap;
use dashmap::mapref::entry::Entry as DashMapEntry;
use futures::StreamExt;
use tokio::io::AsyncRead;
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;
use tokio_util::io::{ReaderStream, StreamReader};
use tokio_util::sync::{CancellationToken, DropGuard};
use tracing::Instrument;

use super::{DebouncerKey, NUM_DEBOUNCER_SHARDS};
use crate::{Storage, StorageErrorKind, StorageResult};

const JOIN_WINDOW: Duration = Duration::from_millis(5);
const CHUNK_NUM_BYTES: usize = 1024 * 1024;
// Refcounted `Bytes` chunks are shared across readers in a group, so buffering a few chunks per
// reader absorbs jitter without multiplying memory by the number of readers.
const READER_CHANNEL_CAPACITY: usize = 4;

struct StreamEntry {
    id: u64,
    group: Weak<StreamGroup>,
}

struct StreamDebouncerInner {
    groups: DashMap<DebouncerKey, StreamEntry, ahash::RandomState>,
    next_id: AtomicU64,
}

struct StreamRemoveOnDrop {
    inner: Weak<StreamDebouncerInner>,
    key: DebouncerKey,
    id: u64,
}

impl Drop for StreamRemoveOnDrop {
    fn drop(&mut self) {
        let Some(inner) = self.inner.upgrade() else {
            return;
        };
        inner
            .groups
            .remove_if(&self.key, |_, entry| entry.id == self.id);
    }
}

/// Collects concurrent reads for the same path and byte range for 5 ms, then shares one storage
/// stream across those readers. Each reader buffers up to [`READER_CHANNEL_CAPACITY`] chunks. A
/// slow reader pauses the producer once its buffer fills, and dropping the last reader cancels it.
#[derive(Clone)]
pub(super) struct StreamDebouncer {
    inner: Arc<StreamDebouncerInner>,
}

impl Default for StreamDebouncer {
    fn default() -> Self {
        Self {
            inner: Arc::new(StreamDebouncerInner {
                groups: DashMap::with_hasher_and_shard_amount(
                    ahash::RandomState::new(),
                    NUM_DEBOUNCER_SHARDS,
                ),
                next_id: AtomicU64::new(0),
            }),
        }
    }
}

#[derive(Clone)]
enum StreamItem {
    Chunk(Bytes),
    Eof,
    Error(Arc<io::Error>),
}

type OpenSender = oneshot::Sender<StorageResult<mpsc::Receiver<StreamItem>>>;

struct NewStreamGroup {
    id: u64,
    group: Arc<StreamGroup>,
    cancellation_token: CancellationToken,
    joining_readers_receiver: mpsc::UnboundedReceiver<OpenSender>,
}

struct StreamGroup {
    // Only callers keep the group alive. Declared first so dropping the last caller aborts the
    // producer task before dropping the reader registration channel.
    _producer_cancellation_guard: DropGuard,
    // The producer task owns the receiver, so its termination fails callers waiting to open.
    joining_readers: mpsc::UnboundedSender<OpenSender>,
}

impl StreamDebouncer {
    #[cfg(test)]
    fn len(&self) -> usize {
        self.inner.groups.len()
    }

    pub(super) async fn get_slice_stream<T: Storage>(
        &self,
        storage: Arc<T>,
        path: &Path,
        range: Range<usize>,
    ) -> StorageResult<Box<dyn AsyncRead + Send + Unpin>> {
        let (open_sender, open_receiver) = oneshot::channel();
        let group = self.join_or_start_group(storage, (path.to_owned(), range), open_sender);
        let item_receiver = open_receiver.await.map_err(|_| {
            StorageErrorKind::Internal.with_error(anyhow::anyhow!("stream producer stopped"))
        })??;
        let chunks = futures::stream::try_unfold(
            (item_receiver, group),
            |(mut item_receiver, group)| async {
                match item_receiver.recv().await {
                    Some(StreamItem::Chunk(bytes)) => Ok(Some((bytes, (item_receiver, group)))),
                    Some(StreamItem::Eof) => Ok(None),
                    Some(StreamItem::Error(error)) => Err(io::Error::new(error.kind(), error)),
                    None => Err(io::Error::other("stream producer stopped")),
                }
            },
        );
        Ok(Box::new(StreamReader::new(chunks.boxed())))
    }

    fn create_group(&self, reader: OpenSender) -> (NewStreamGroup, StreamEntry) {
        let id = self.inner.next_id.fetch_add(1, Ordering::Relaxed);
        let (joining_readers_sender, joining_readers_receiver) = mpsc::unbounded_channel();
        joining_readers_sender
            .send(reader)
            .expect("receiver is still owned here");
        let cancellation_token = CancellationToken::new();
        let group = Arc::new(StreamGroup {
            _producer_cancellation_guard: cancellation_token.clone().drop_guard(),
            joining_readers: joining_readers_sender,
        });
        let entry = StreamEntry {
            id,
            group: Arc::downgrade(&group),
        };
        let new_group = NewStreamGroup {
            id,
            group,
            cancellation_token,
            joining_readers_receiver,
        };
        (new_group, entry)
    }

    fn join_or_start_group<T: Storage>(
        &self,
        storage: Arc<T>,
        key: DebouncerKey,
        mut reader: OpenSender,
    ) -> Arc<StreamGroup> {
        let new_group = match self.inner.groups.entry(key.clone()) {
            DashMapEntry::Occupied(mut occupied) => {
                if let Some(existing_group) = occupied.get().group.upgrade() {
                    match existing_group.joining_readers.send(reader) {
                        Ok(()) => return existing_group,
                        // The producer closed registration.
                        Err(error) => {
                            reader = error.0;
                        }
                    }
                }
                let (new_group, entry) = self.create_group(reader);
                occupied.insert(entry);
                new_group
            }
            DashMapEntry::Vacant(vacant) => {
                let (new_group, entry) = self.create_group(reader);
                vacant.insert(entry);
                new_group
            }
        };

        // The `DashMap` shard lock is released at the end of `match`, before `remove_on_drop` is
        // created or `tokio::spawn` runs, so synchronously dropping `remove_on_drop` during
        // runtime shutdown cannot deadlock.
        let join_deadline = Instant::now() + JOIN_WINDOW;
        let remove_on_drop = StreamRemoveOnDrop {
            inner: Arc::downgrade(&self.inner),
            key: key.clone(),
            id: new_group.id,
        };
        tokio::spawn(
            new_group
                .cancellation_token
                .run_until_cancelled_owned(share_stream(
                    storage,
                    key,
                    join_deadline,
                    new_group.joining_readers_receiver,
                    remove_on_drop,
                ))
                .in_current_span(),
        );
        new_group.group
    }
}

async fn share_stream<T: Storage>(
    storage: Arc<T>,
    key: DebouncerKey,
    join_deadline: Instant,
    mut joining_readers: mpsc::UnboundedReceiver<OpenSender>,
    remove_on_drop: StreamRemoveOnDrop,
) {
    tokio::time::sleep_until(join_deadline).await;

    // Boarding time is over. Time to close the gate.
    // Further passengers will have to take the next flight.
    //
    // We do two things:
    // - close the channel so no more readers can join,
    // - drop `remove_on_drop` so this group is removed from the DashMap.
    joining_readers.close();
    // Race condition: a reader may arrive between these two statements, observe the closed
    // channel, start a new group, and insert it into the map. Checking `id` inside
    // `StreamRemoveOnDrop` ensures we do not remove that newer group.
    drop(remove_on_drop);

    let stream = storage.get_slice_stream(&key.0, key.1).await;
    let mut senders = Vec::new();
    while let Some(open_sender) = joining_readers.recv().await {
        match &stream {
            Ok(_) => {
                let (sender, receiver) = mpsc::channel(READER_CHANNEL_CAPACITY);
                if open_sender.send(Ok(receiver)).is_ok() {
                    senders.push(sender);
                }
            }
            Err(error) => {
                let _ = open_sender.send(Err(error.clone()));
            }
        }
    }
    let Ok(stream) = stream else {
        return;
    };
    let mut chunks = ReaderStream::with_capacity(stream, CHUNK_NUM_BYTES);
    loop {
        senders.retain(|sender| !sender.is_closed());
        if senders.is_empty() {
            return;
        }
        let (item, finished) = match chunks.next().await {
            Some(Ok(bytes)) => (StreamItem::Chunk(bytes), false),
            Some(Err(error)) => (StreamItem::Error(Arc::new(error)), true),
            None => (StreamItem::Eof, true),
        };
        // Deliver to ready readers first so a full reader does not delay other readers on the
        // current chunk.
        let mut full_senders = Vec::new();
        for sender in &senders {
            match sender.try_send(item.clone()) {
                Ok(()) | Err(mpsc::error::TrySendError::Closed(_)) => {}
                Err(mpsc::error::TrySendError::Full(item)) => full_senders.push((sender, item)),
            }
        }
        for (sender, item) in full_senders {
            // A dropped reader leaves the group. Remaining readers still receive every chunk.
            let _ = sender.send(item).await;
        }
        if finished {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use futures::poll;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::*;
    use crate::MockStorage;
    use crate::debounced_storage::DebouncedStorage;

    #[tokio::test(start_paused = true)]
    async fn test_groups_by_path_range_and_fixed_window() {
        let start = Instant::now();
        let mut backend = MockStorage::default();
        backend
            .expect_get_slice_stream()
            .times(4)
            .returning(move |path, range| {
                assert!(Instant::now() >= start + JOIN_WINDOW);
                let byte = path.to_str().unwrap().as_bytes()[0] + range.start as u8;
                Ok(Box::new(io::Cursor::new([byte])))
            });
        let storage = DebouncedStorage::new(backend);
        let mut first = Box::pin(storage.get_slice_stream(Path::new("a"), 0..1));
        assert!(poll!(&mut first).is_pending());
        tokio::time::advance(Duration::from_millis(4)).await;
        let (first, second) = tokio::join!(first, storage.get_slice_stream(Path::new("a"), 0..1));
        assert_eq!(Instant::now(), start + JOIN_WINDOW);
        // Late readers and different keys each open a separate stream.
        let (late, other_path, other_range) = tokio::join!(
            storage.get_slice_stream(Path::new("a"), 0..1),
            storage.get_slice_stream(Path::new("z"), 0..1),
            storage.get_slice_stream(Path::new("a"), 1..2),
        );
        assert_eq!(Instant::now(), start + 2 * JOIN_WINDOW);
        drop(storage);
        for (reader, expected) in [
            (first, b'a'),
            (second, b'a'),
            (late, b'a'),
            (other_path, b'z'),
            (other_range, b'b'),
        ] {
            let mut buf = Vec::new();
            reader.unwrap().read_to_end(&mut buf).await.unwrap();
            assert_eq!(buf, [expected]);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn test_backpressure_and_cancellation() {
        // Dropping the only caller during collection cancels before opening storage.
        let (reader, mut writer) = tokio::io::duplex(CHUNK_NUM_BYTES);
        let mut backend = MockStorage::default();
        backend
            .expect_get_slice_stream()
            .once()
            .return_once(|_, _| Ok(Box::new(reader)));
        let storage = DebouncedStorage::new(backend);
        let mut cancelled = Box::pin(storage.get_slice_stream(Path::new("cancelled"), 0..3));
        assert!(poll!(&mut cancelled).is_pending());
        drop(cancelled);
        tokio::time::advance(2 * JOIN_WINDOW).await;
        tokio::task::yield_now().await;

        let content = vec![7; (READER_CHANNEL_CAPACITY + 3) * CHUNK_NUM_BYTES];
        let (slow, fast) = tokio::join!(
            storage.get_slice_stream(Path::new("file"), 0..content.len()),
            storage.get_slice_stream(Path::new("file"), 0..content.len()),
        );
        drop(storage);
        let (slow, mut fast) = (slow.unwrap(), fast.unwrap());
        let mut bytes = vec![0; content.len()];
        let mut write = Box::pin(writer.write_all(&content));
        let mut read = Box::pin(fast.read_exact(&mut bytes));
        for _ in 0..READER_CHANNEL_CAPACITY + 6 {
            assert!(poll!(&mut write).is_pending() && poll!(&mut read).is_pending());
            tokio::task::yield_now().await;
        }
        // Dropping the slow reader releases backpressure. Dropping the last reader closes the
        // storage stream.
        drop(slow);
        let (written, read) = tokio::join!(write, read);
        written.unwrap();
        read.unwrap();
        assert_eq!(bytes, content);
        drop(fast);
        tokio::task::yield_now().await;
        assert_eq!(
            writer.write_all(b"x").await.unwrap_err().kind(),
            io::ErrorKind::BrokenPipe
        );
    }

    #[tokio::test(start_paused = true)]
    async fn test_errors_and_producer_panic_reach_all_readers() {
        let mut backend = MockStorage::default();
        backend
            .expect_get_slice_stream()
            .times(4)
            .returning(|_, range| match range.start {
                0 => Err(StorageErrorKind::Service
                    .with_error(anyhow::anyhow!("opening failed"))
                    .with_retry_after(Some(JOIN_WINDOW))),
                1 => Ok(Box::new(StreamReader::new(futures::stream::iter([
                    Ok(Bytes::from_static(b"prefix")),
                    Err(io::Error::new(
                        io::ErrorKind::ConnectionReset,
                        "interrupted",
                    )),
                ])))),
                2 => Ok(Box::new(StreamReader::new(futures::stream::poll_fn::<
                    io::Result<Bytes>,
                    _,
                >(|_| {
                    panic!("read panic")
                })))),
                _ => panic!("open panic"),
            });
        let storage = DebouncedStorage::new(backend);
        let (first, second) = tokio::join!(
            storage.get_slice_stream(Path::new("file"), 0..10),
            storage.get_slice_stream(Path::new("file"), 0..10),
        );
        for reader in [first, second] {
            let err = reader.err().unwrap();
            assert_eq!(
                (err.kind(), err.retry_after),
                (StorageErrorKind::Service, Some(JOIN_WINDOW))
            );
        }
        let (first, second) = tokio::join!(
            storage.get_slice_stream(Path::new("file"), 1..10),
            storage.get_slice_stream(Path::new("file"), 1..10),
        );
        for reader in [first, second] {
            let mut bytes = Vec::new();
            let err = reader.unwrap().read_to_end(&mut bytes).await.unwrap_err();
            assert_eq!(
                (bytes.as_slice(), err.kind()),
                (&b"prefix"[..], io::ErrorKind::ConnectionReset)
            );
        }
        let mut reader = storage
            .get_slice_stream(Path::new("file"), 2..10)
            .await
            .unwrap();
        assert_eq!(
            reader.read_u8().await.unwrap_err().to_string(),
            "stream producer stopped"
        );
        assert_eq!(
            storage
                .get_slice_stream(Path::new("file"), 3..10)
                .await
                .err()
                .unwrap()
                .kind(),
            StorageErrorKind::Internal
        );
    }

    #[tokio::test(start_paused = true)]
    async fn test_reclaims_entries_on_window_close_and_cancellation() {
        let mut backend = MockStorage::default();
        backend
            .expect_get_slice_stream()
            .times(2)
            .returning(|_, _| Ok(Box::new(io::Cursor::new(b"ok".to_vec()))));
        let storage = DebouncedStorage::new(backend);

        // Cancelling during the join window aborts `share_stream` and reclaims the entry.
        let mut cancelled = Box::pin(storage.get_slice_stream(Path::new("cancel"), 0..2));
        assert!(poll!(&mut cancelled).is_pending());
        assert_eq!(storage.stream_debouncer.len(), 1);
        drop(cancelled);
        tokio::task::yield_now().await;
        assert_eq!(storage.stream_debouncer.len(), 0);

        // Once the join window closes, the entry is removed even while the reader is still alive.
        let reader1 = storage
            .get_slice_stream(Path::new("same"), 0..2)
            .await
            .unwrap();
        assert_eq!(storage.stream_debouncer.len(), 0);

        // Simulate a stale guard (old ID) dropping after a newer group registered for the same key.
        let mut second = Box::pin(storage.get_slice_stream(Path::new("same"), 0..2));
        assert!(poll!(&mut second).is_pending());
        assert_eq!(storage.stream_debouncer.len(), 1);
        let stale_guard = StreamRemoveOnDrop {
            inner: Arc::downgrade(&storage.stream_debouncer.inner),
            key: (Path::new("same").to_owned(), 0..2),
            id: 0,
        };
        drop(stale_guard);
        assert_eq!(storage.stream_debouncer.len(), 1);

        let reader2 = second.await.unwrap();
        assert_eq!(storage.stream_debouncer.len(), 0);
        drop((reader1, reader2));
    }
}
