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

//! See [`SplitDirectory::with_whole_file_reads`](crate::SplitDirectory::with_whole_file_reads).

use std::collections::HashMap;
use std::io;
use std::ops::Range;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use futures::FutureExt;
use futures::future::{BoxFuture, Shared, WeakShared};
use quickwit_metrics::{LazyCounter, counter, lazy_counter};
use tantivy::directory::OwnedBytes;

use crate::byte_range_cache::FileByteRangeCache;
use crate::split_directory::{MemoryReserver, SplitFileHandle};

static WHOLE_FILE_READS_TOTAL: LazyCounter = lazy_counter!(
    name: "caching_directory_whole_file_reads_total",
    description: "Async cache misses on files eligible to whole-file reads, by outcome: `widened`, \
                  `joined` (served by another whole-file read) and `memory_unavailable` (read \
                  the requested range only).",
    subsystem: "directories",
);

/// `None` if the memory reserver refused to hold the whole file. `io::Error` is not `Clone`.
type WholeFileReadResult = Result<Option<OwnedBytes>, Arc<io::Error>>;
type WholeFileReadFuture = BoxFuture<'static, WholeFileReadResult>;

/// Lengths of the files eligible to whole-file reads, and their in-flight reads.
pub(crate) struct WholeFileReads {
    file_lengths: HashMap<PathBuf, usize>,
    /// Weak, so that a read is dropped, cancelling its download and releasing its memory, once
    /// nobody waits on it anymore.
    in_flight: Mutex<HashMap<PathBuf, WeakShared<WholeFileReadFuture>>>,
}

impl WholeFileReads {
    pub(crate) fn new(file_lengths: HashMap<PathBuf, usize>) -> Self {
        WholeFileReads {
            file_lengths,
            in_flight: Mutex::default(),
        }
    }
}

fn record_outcome(outcome: &'static str) {
    counter!(parent: WHOLE_FILE_READS_TOTAL, "outcome" => outcome).inc();
}

impl SplitFileHandle {
    /// Serves the cache miss of `byte_range` from a whole-file read. Returns `None` if the file is
    /// not eligible or the memory is not available: the caller then reads `byte_range` only.
    pub(crate) async fn read_whole_file_slice(
        &self,
        byte_range: Range<usize>,
        cache: &FileByteRangeCache,
        memory_reserver: &Arc<dyn MemoryReserver>,
    ) -> io::Result<Option<OwnedBytes>> {
        let Some(whole_file_reads) = &self.whole_file_reads_opt else {
            return Ok(None);
        };
        let Some(&file_len) = whole_file_reads.file_lengths.get(&self.path) else {
            return Ok(None);
        };
        // Out of bounds ranges are left to the underlying bundle, which reports the error.
        if byte_range.end > file_len {
            return Ok(None);
        }
        let (whole_file_read, started_read) = {
            let mut in_flight = whole_file_reads
                .in_flight
                .lock()
                .expect("whole file reads lock should not be poisoned");
            if let Some(read) = in_flight.get(&self.path).and_then(WeakShared::upgrade) {
                (read, false)
            } else if let Some(owned_bytes) = cache.get_slice(byte_range.clone()) {
                // A whole-file read completed since the miss. No race: a read puts the file in
                // the cache before completing, and can be upgraded until it completes.
                record_outcome("joined");
                return Ok(Some(owned_bytes));
            } else {
                let read: Shared<WholeFileReadFuture> = self
                    .start_whole_file_read(file_len, cache, memory_reserver)
                    .shared();
                // Only `None` once the future completed, and this one was never polled.
                if let Some(weak_read) = read.downgrade() {
                    in_flight.insert(self.path.clone(), weak_read);
                }
                (read, true)
            }
        };
        let read_result = whole_file_read
            .await
            .map_err(|io_error| io::Error::new(io_error.kind(), io_error))?;
        let Some(whole_file_bytes) = read_result else {
            record_outcome("memory_unavailable");
            return Ok(None);
        };
        record_outcome(if started_read { "widened" } else { "joined" });
        Ok(Some(whole_file_bytes.slice(byte_range)))
    }

    /// Owns what it uses, so that it keeps running for the other waiting reads if the read that
    /// started it is dropped.
    fn start_whole_file_read(
        &self,
        file_len: usize,
        cache: &FileByteRangeCache,
        memory_reserver: &Arc<dyn MemoryReserver>,
    ) -> WholeFileReadFuture {
        let path = self.path.clone();
        let cache = cache.clone();
        let bundle = self.bundle.clone();
        let memory_reserver = memory_reserver.clone();
        async move {
            let Some(read_reservation) =
                memory_reserver.try_reserve_optional_memory(file_len as u64)
            else {
                return Ok(None);
            };
            let whole_file_bytes = bundle
                .get_slice(&path, 0..file_len)
                .await
                .map_err(|err| Arc::new(io::Error::from(err)))?;
            // The file lengths given to the directory must be right.
            if whole_file_bytes.len() != file_len {
                let error_message = format!(
                    "whole file read returned {} bytes, expected {file_len}",
                    whole_file_bytes.len()
                );
                return Err(Arc::new(io::Error::new(
                    io::ErrorKind::InvalidData,
                    error_message,
                )));
            }
            let num_added_bytes = cache.put_slice(0..file_len, whole_file_bytes.clone());
            read_reservation.keep(num_added_bytes);
            Ok(Some(whole_file_bytes))
        }
        .boxed()
    }
}

#[cfg(test)]
#[path = "whole_file_read_tests.rs"]
mod tests;
