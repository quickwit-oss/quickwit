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
use std::iter::Peekable;
use std::ops::Range;
use std::path::Path;

use futures::stream::{BoxStream, StreamExt, TryStreamExt};
use quickwit_storage::{OwnedBytes, Storage};
use tantivy_common::VInt;
use tokio::io::{AsyncRead, AsyncReadExt, BufReader};

// Always bridge small byte gaps (adjacent SSTable blocks, contiguous postings, small splits).
const MIN_GAP_BYTES: usize = 64 * 1024;
// Bridge byte gaps up to this size into the same download when the download stays dense.
const DEFAULT_MAX_GAP_BYTES: usize = 4 * 1024 * 1024;
const MAX_GAP_BYTES_ENV_KEY: &str = "QW_RANGE_COALESCE_MAX_GAP_BYTES";
// For gaps between MIN_GAP_BYTES and max_gap_bytes, only bridge while total wasted gap bytes
// stay <= 25% of useful bytes (<= 1.25x read amplification).
const MAX_GAP_TO_USEFUL_RATIO_DENOM: usize = 4;
// Small coalesced downloads use `storage.get_slice` so they hit/populate the storage cache
// and execute concurrently in bounded batches. Larger downloads stream via `get_slice_stream`
// to avoid cache pollution and unbounded buffering.
const MAX_CACHED_DOWNLOAD_BYTES: usize = 2 * 1024 * 1024;
const MAX_CONCURRENT_SMALL_DOWNLOADS: usize = 16;
const MAX_IN_FLIGHT_SMALL_BYTES: usize = 8 * 1024 * 1024;
// Yield after coalescing this many ranges so Tokio workers stay responsive and observe
// cancellation on large range lists.
const COALESCE_YIELD_INTERVAL: usize = 4_096;

fn max_gap_bytes() -> usize {
    quickwit_common::get_from_env_cached!(
        usize,
        MAX_GAP_BYTES_ENV_KEY,
        DEFAULT_MAX_GAP_BYTES,
        false
    )
}

/// Delta-encoded `(gap, len)` `VInt` pairs for one download.
///
/// An automaton query can coalesce millions of posting lists into one download outside
/// Quickwit's memory budget. Storing `(gap, len)` `VInt`s shrinks the buffer from 16 bytes
/// per range to ~2-3 bytes.
#[derive(Default)]
struct DeltaEncodedRanges {
    bytes: Vec<u8>,
    read_pos: usize,
}

impl DeltaEncodedRanges {
    fn push_back(&mut self, gap: usize, len: usize) {
        VInt(gap as u64).serialize_into_vec(&mut self.bytes);
        VInt(len as u64).serialize_into_vec(&mut self.bytes);
    }

    fn pop_front(&mut self) -> Option<(usize, usize)> {
        let mut remaining = &self.bytes[self.read_pos..];
        if remaining.is_empty() {
            return None;
        }
        let start_len = remaining.len();
        let gap = VInt::deserialize_u64(&mut remaining).expect("valid VInt") as usize;
        let len = VInt::deserialize_u64(&mut remaining).expect("valid VInt") as usize;
        self.read_pos += start_len - remaining.len();
        Some((gap, len))
    }
}

struct CoalescedDownload {
    download_range: Range<usize>,
    encoded_ranges: DeltaEncodedRanges,
}

/// Coalesce consecutive nearby ranges into one download. Overlaps (including
/// duplicates) and backward jumps end this download so the reader yields
/// requested bytes in input order without seeking.
async fn coalesce_ranges(
    ranges: &mut Peekable<impl Iterator<Item = Range<usize>>>,
) -> Option<CoalescedDownload> {
    let mut download_range = ranges.next()?;
    let mut encoded_ranges = DeltaEncodedRanges::default();
    let mut useful_bytes = download_range.len();
    let mut gap_bytes = 0usize;
    encoded_ranges.push_back(0, download_range.len());
    let max_gap_bytes = max_gap_bytes();
    let mut num_coalesced = 0;
    while let Some(next_range) = ranges.peek()
        && let Some(gap) = next_range.start.checked_sub(download_range.end)
        && gap <= max_gap_bytes
    {
        let next_useful = useful_bytes.saturating_add(next_range.len());
        let next_gap = gap_bytes.saturating_add(gap);
        let should_coalesce = gap <= MIN_GAP_BYTES
            || next_gap.saturating_mul(MAX_GAP_TO_USEFUL_RATIO_DENOM) <= next_useful;
        if !should_coalesce {
            break;
        }
        encoded_ranges.push_back(gap, next_range.len());
        download_range.end = next_range.end;
        useful_bytes = next_useful;
        gap_bytes = next_gap;
        ranges.next();
        num_coalesced += 1;
        if num_coalesced % COALESCE_YIELD_INTERVAL == 0 {
            tokio::task::yield_now().await;
        }
    }
    Some(CoalescedDownload {
        download_range,
        encoded_ranges,
    })
}

fn slice_downloaded_ranges(
    bytes: OwnedBytes,
    mut encoded_ranges: DeltaEncodedRanges,
) -> Vec<io::Result<OwnedBytes>> {
    let mut slices = Vec::new();
    let mut offset = 0usize;
    while let Some((gap, len)) = encoded_ranges.pop_front() {
        offset = offset.saturating_add(gap);
        let end = offset.saturating_add(len);
        if end > bytes.len() {
            slices.push(Err(io::Error::from(io::ErrorKind::UnexpectedEof)));
            break;
        }
        slices.push(Ok(bytes.slice(offset..end)));
        offset = end;
    }
    slices
}

/// Download nearby ranges together and yield each range's bytes in input order.
pub(super) fn download_ranges<'a>(
    storage: &'a dyn Storage,
    path: &'a Path,
    ranges: Box<dyn Iterator<Item = Range<usize>> + Send>,
) -> BoxStream<'a, io::Result<OwnedBytes>> {
    futures::stream::try_unfold(
        (ranges.peekable(), Option::<CoalescedDownload>::None),
        move |(mut ranges, mut pending)| async move {
            let first = match pending.take() {
                Some(dl) => dl,
                None => match coalesce_ranges(&mut ranges).await {
                    Some(dl) => dl,
                    None => return io::Result::Ok(None),
                },
            };
            if first.download_range.len() <= MAX_CACHED_DOWNLOAD_BYTES {
                let mut batch_bytes = first.download_range.len();
                let mut batch = vec![first];
                while batch.len() < MAX_CONCURRENT_SMALL_DOWNLOADS {
                    let Some(next) = coalesce_ranges(&mut ranges).await else {
                        break;
                    };
                    let next_len = next.download_range.len();
                    if next_len <= MAX_CACHED_DOWNLOAD_BYTES
                        && batch_bytes.saturating_add(next_len) <= MAX_IN_FLIGHT_SMALL_BYTES
                    {
                        batch_bytes += next_len;
                        batch.push(next);
                    } else {
                        pending = Some(next);
                        break;
                    }
                }
                let download: BoxStream<'a, io::Result<OwnedBytes>> = futures::stream::iter(batch)
                    .map(move |dl| async move {
                        let bytes = if dl.download_range.is_empty() {
                            OwnedBytes::empty()
                        } else {
                            storage.get_slice(path, dl.download_range).await?
                        };
                        Ok::<_, io::Error>((bytes, dl.encoded_ranges))
                    })
                    .buffered(MAX_CONCURRENT_SMALL_DOWNLOADS)
                    .map_ok(|(bytes, encoded_ranges)| {
                        futures::stream::iter(slice_downloaded_ranges(bytes, encoded_ranges))
                    })
                    .try_flatten()
                    .boxed();
                return Ok(Some((download, (ranges, pending))));
            }
            let stream: Box<dyn AsyncRead + Send + Unpin> =
                storage.get_slice_stream(path, first.download_range).await?;
            let download: BoxStream<'a, io::Result<OwnedBytes>> = futures::stream::try_unfold(
                (BufReader::new(stream), first.encoded_ranges),
                |(mut reader, mut encoded_ranges)| async move {
                    let Some((gap, len)) = encoded_ranges.pop_front() else {
                        return Ok(None);
                    };
                    if gap > 0 {
                        tokio::io::copy_buf(
                            &mut (&mut reader).take(gap as u64),
                            &mut tokio::io::sink(),
                        )
                        .await?;
                    }
                    let mut range_bytes = vec![0; len];
                    reader.read_exact(&mut range_bytes).await?;
                    Ok(Some((
                        OwnedBytes::new(range_bytes),
                        (reader, encoded_ranges),
                    )))
                },
            )
            .boxed();
            Ok(Some((download, (ranges, pending))))
        },
    )
    .try_flatten()
    .boxed()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use quickwit_storage::{MockStorage, StorageErrorKind};
    use tokio::io::AsyncWriteExt;

    use super::*;

    #[tokio::test]
    async fn emits_in_order_across_gaps_and_overlaps() {
        let content = b"0123456789abcdef";
        let expected_downloads = Arc::new(std::sync::Mutex::new([3..11, 8..11, 1..3].into_iter()));
        let mut storage = MockStorage::default();
        storage
            .expect_get_slice()
            .times(3)
            .returning(move |_, range| {
                assert_eq!(range, expected_downloads.lock().unwrap().next().unwrap());
                Ok(OwnedBytes::new(content[range].to_vec()))
            });
        let ranges = [3..5, 8..11, 8..11, 1..3];
        let mut stream = download_ranges(
            &storage,
            Path::new("file"),
            Box::new(ranges.clone().into_iter()),
        );
        for range in ranges {
            assert_eq!(
                stream.try_next().await.unwrap().unwrap().as_slice(),
                &content[range]
            );
        }
        assert!(stream.try_next().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn avoids_bridging_large_gaps_between_sparse_ranges() {
        // Two tiny ranges separated by > MIN_GAP_BYTES (e.g., 1 MiB) should not be coalesced,
        // avoiding multi-megabyte overfetches for scattered selective lookups.
        let r1 = 0..128;
        let r2 = 1024 * 1024..1024 * 1024 + 128;
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen_clone = seen.clone();
        let mut storage = MockStorage::default();
        storage
            .expect_get_slice()
            .times(2)
            .returning(move |_, range| {
                let len = range.len();
                seen_clone.lock().unwrap().push(range);
                Ok(OwnedBytes::new(vec![9u8; len]))
            });
        let mut stream = download_ranges(
            &storage,
            Path::new("file"),
            Box::new([r1.clone(), r2.clone()].into_iter()),
        );
        for _ in 0..2 {
            let bytes = stream.try_next().await.unwrap().unwrap();
            assert_eq!((bytes.len(), bytes[0]), (128, 9));
        }
        assert!(stream.try_next().await.unwrap().is_none());
        let mut seen = seen.lock().unwrap().clone();
        seen.sort_by_key(|r| r.start);
        assert_eq!(seen, vec![r1, r2]);
    }

    #[tokio::test]
    async fn coalesces_dense_ranges_up_to_gap_limit_and_yields_on_large_batches() {
        // Build enough contiguous useful bytes (4 * max_gap_bytes) so that bridging a gap
        // equal to max_gap_bytes stays within the 25% waste budget, while max_gap_bytes + 1
        // still starts a new download.
        let max_gap_bytes = max_gap_bytes();
        const NUM_CONTIGUOUS_RANGES: usize = COALESCE_YIELD_INTERVAL * 2 + 2;
        let range_len = (max_gap_bytes * MAX_GAP_TO_USEFUL_RATIO_DENOM)
            .div_ceil(NUM_CONTIGUOUS_RANGES)
            .max(16);
        let contiguous_end = NUM_CONTIGUOUS_RANGES * range_len;
        let at_gap_limit =
            contiguous_end + max_gap_bytes..contiguous_end + max_gap_bytes + range_len;
        let past_gap_limit =
            at_gap_limit.end + max_gap_bytes + 1..at_gap_limit.end + max_gap_bytes + 1 + range_len;
        let mut storage = MockStorage::default();
        storage
            .expect_get_slice_stream()
            .once()
            .returning(move |_, range| {
                assert_eq!(range, 0..at_gap_limit.end);
                Ok(Box::new(tokio::io::repeat(7u8).take(range.len() as u64)))
            });
        let past_expected = past_gap_limit.clone();
        storage
            .expect_get_slice()
            .once()
            .returning(move |_, range| {
                assert_eq!(range, past_expected);
                Ok(OwnedBytes::new(vec![7u8; range.len()]))
            });
        let ranges = (0..NUM_CONTIGUOUS_RANGES)
            .map(move |i| i * range_len..(i + 1) * range_len)
            .chain([at_gap_limit, past_gap_limit]);
        let mut stream = download_ranges(&storage, Path::new("file"), Box::new(ranges));
        for _ in 0..NUM_CONTIGUOUS_RANGES + 2 {
            let bytes = stream.try_next().await.unwrap().unwrap();
            assert_eq!((bytes.len(), bytes[0]), (range_len, 7));
        }
        assert!(stream.try_next().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn yields_first_range_before_large_download_finishes_and_drop_closes_reader() {
        let range_len = 64 * 1024;
        let num_first_download_ranges = (MAX_CACHED_DOWNLOAD_BYTES / range_len) + 2;
        let after_gap = num_first_download_ranges * range_len + max_gap_bytes() + 1;
        let num_pulled_ranges = Arc::new(AtomicUsize::new(0));
        let pulled_counter = num_pulled_ranges.clone();
        let ranges = (0..num_first_download_ranges)
            .map(move |i| i * range_len..(i + 1) * range_len)
            .chain(std::iter::once(after_gap..after_gap + range_len))
            .inspect(move |_| {
                pulled_counter.fetch_add(1, Ordering::Relaxed);
            });
        let (reader, mut writer) = tokio::io::duplex(range_len);
        let mut storage = MockStorage::default();
        storage
            .expect_get_slice_stream()
            .once()
            .return_once(move |_, range| {
                assert_eq!(range, 0..num_first_download_ranges * range_len);
                Ok(Box::new(reader))
            });
        let mut stream = download_ranges(&storage, Path::new("file"), Box::new(ranges));
        assert_eq!(num_pulled_ranges.load(Ordering::Relaxed), 0);
        // Send only the first range. Waiting for the whole download would stall.
        let first_range_bytes = vec![42u8; range_len];
        writer.write_all(&first_range_bytes).await.unwrap();
        let bytes = tokio::time::timeout(std::time::Duration::from_secs(5), stream.try_next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(bytes.as_slice(), first_range_bytes);
        drop(stream);
        assert_eq!(
            num_pulled_ranges.load(Ordering::Relaxed),
            num_first_download_ranges + 1
        );
        assert_eq!(
            writer.write_all(b"x").await.unwrap_err().kind(),
            io::ErrorKind::BrokenPipe
        );
    }

    #[tokio::test]
    async fn propagates_open_and_truncation_errors_for_small_and_large_downloads() {
        // Small downloads (`get_slice`): open error + truncated slice.
        let mut small_storage = MockStorage::default();
        small_storage
            .expect_get_slice()
            .times(3)
            .returning(|_, range| match range.start {
                0 => Err(StorageErrorKind::NotFound.with_error(anyhow::anyhow!("missing file"))),
                1 => Ok(OwnedBytes::new(b"0123".to_vec())),
                _ => Ok(OwnedBytes::new(b"012345678".to_vec())),
            });
        let mut missing_stream = download_ranges(
            &small_storage,
            Path::new("file"),
            Box::new(std::iter::once(0..1)),
        );
        assert_eq!(
            missing_stream.try_next().await.unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        for start in [1, 2] {
            let mut stream = download_ranges(
                &small_storage,
                Path::new("file"),
                Box::new([start..start + 2, start + 8..start + 10].into_iter()),
            );
            assert_eq!(stream.try_next().await.unwrap().unwrap().as_slice(), b"01");
            assert_eq!(
                stream.try_next().await.unwrap_err().kind(),
                io::ErrorKind::UnexpectedEof
            );
            assert!(stream.try_next().await.unwrap().is_none());
        }

        // Large downloads (`get_slice_stream`): open error + truncated stream.
        let large_len = MAX_CACHED_DOWNLOAD_BYTES + 16;
        let mut large_storage = MockStorage::default();
        large_storage
            .expect_get_slice_stream()
            .times(2)
            .returning(|_, range| match range.start {
                0 => Err(StorageErrorKind::NotFound.with_error(anyhow::anyhow!("missing file"))),
                _ => Ok(Box::new(&b"0123"[..])),
            });
        let mut missing_large = download_ranges(
            &large_storage,
            Path::new("file"),
            Box::new(std::iter::once(0..large_len)),
        );
        assert_eq!(
            missing_large.try_next().await.unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        let mut truncated_large = download_ranges(
            &large_storage,
            Path::new("file"),
            Box::new(std::iter::once(1..1 + large_len)),
        );
        assert_eq!(
            truncated_large.try_next().await.unwrap_err().kind(),
            io::ErrorKind::UnexpectedEof
        );
    }
}
