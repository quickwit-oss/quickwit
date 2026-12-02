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

use bytesize::ByteSize;
#[cfg(feature = "failpoints")]
use fail::fail_point;
use mrecordlog::error::AppendError;
use quickwit_proto::ingest::DocBatchV2;
use quickwit_proto::types::{Position, QueueId};
use tracing::instrument;

use crate::MRecord;
use crate::mrecordlog_async::MultiRecordLogAsync;

#[derive(Debug, thiserror::Error)]
pub(super) enum AppendDocBatchError {
    #[error("IO error: {0}")]
    Io(#[from] io::Error),
    #[error("WAL queue `{0}` not found")]
    QueueNotFound(QueueId),
}

/// Doc batches staged for a single batched append to the WAL.
pub(super) struct StagedDocBatches {
    force_commit: bool,
    staged: Vec<(QueueId, DocBatchV2)>,
}

impl StagedDocBatches {
    pub fn new(force_commit: bool) -> Self {
        Self {
            force_commit,
            staged: Vec::new(),
        }
    }

    /// Appends a non-empty doc batch for the WAL queue `queue_id`, written on eventual commit.
    pub fn append(&mut self, queue_id: &QueueId, doc_batch: DocBatchV2) {
        self.staged.push((queue_id.clone(), doc_batch));
    }

    /// Appends all the staged doc batches in a single blocking operation and returns one append
    /// result per staged doc batch, in order. A failed append does not prevent the following ones.
    ///
    /// # Panics
    ///
    /// Panics if any staged doc batch is empty.
    #[instrument(
        name = "ingester.commit_doc_batches",
        skip_all,
        fields(num_doc_batches = self.staged.len(), force_commit = self.force_commit)
    )]
    pub async fn commit(
        self,
        mrecordlog: &mut MultiRecordLogAsync,
    ) -> Vec<Result<Position, AppendDocBatchError>> {
        if self.staged.is_empty() {
            // nothing to do.
            return Vec::new();
        }
        #[cfg(feature = "failpoints")]
        fail_point!("ingester:append_records", |_| {
            self.staged
                .iter()
                .map(|_| {
                    let io_error = io::Error::from(io::ErrorKind::PermissionDenied);
                    Err(AppendDocBatchError::Io(io_error))
                })
                .collect()
        });

        let force_commit = self.force_commit;
        let appends = self
            .staged
            .into_iter()
            .map(|(queue_id, doc_batch)| {
                let commit_mrecord_opt = if force_commit {
                    Some(MRecord::Commit.encode())
                } else {
                    None
                };
                let encoded_mrecords = doc_batch
                    .into_docs()
                    .map(|(_doc_uid, doc)| MRecord::Doc(doc).encode())
                    .chain(commit_mrecord_opt);
                (queue_id, encoded_mrecords)
            })
            .collect();

        mrecordlog
            .append_records_batch(appends)
            .await
            .into_iter()
            .map(|append_result| match append_result {
                Ok(Some(offset)) => Ok(Position::offset(offset)),
                Ok(None) => panic!("`doc_batch` should not be empty"),
                Err(AppendError::IoError(io_error)) => Err(AppendDocBatchError::Io(io_error)),
                Err(AppendError::MissingQueue(queue_id)) => {
                    Err(AppendDocBatchError::QueueNotFound(queue_id))
                }
                Err(AppendError::Past) => {
                    panic!("`append_records` should be called with `position_opt: None`")
                }
            })
            .collect()
    }
}

/// Error returned when the mrecordlog does not have enough capacity to store some records.
#[derive(Debug, Clone, Copy, thiserror::Error)]
pub(super) enum NotEnoughCapacityError {
    #[error(
        "write-ahead log is full, capacity: {capacity}, usage: {usage}, requested: {requested}"
    )]
    Disk {
        usage: ByteSize,
        capacity: ByteSize,
        requested: ByteSize,
    },
    #[error(
        "write-ahead log memory buffer is full: capacity: {capacity}, usage: {usage}, requested: \
         {requested}"
    )]
    Memory {
        usage: ByteSize,
        capacity: ByteSize,
        requested: ByteSize,
    },
}

/// Checks whether the log has enough capacity to store some records.
pub(super) fn check_enough_capacity(
    mrecordlog: &MultiRecordLogAsync,
    disk_capacity: ByteSize,
    memory_capacity: ByteSize,
    requested_capacity: ByteSize,
) -> Result<(), NotEnoughCapacityError> {
    let wal_usage = mrecordlog.resource_usage();
    let disk_used = ByteSize(wal_usage.disk_used_bytes as u64);

    if disk_used + requested_capacity > disk_capacity {
        return Err(NotEnoughCapacityError::Disk {
            usage: disk_used,
            capacity: disk_capacity,
            requested: requested_capacity,
        });
    }
    let memory_used = ByteSize(wal_usage.memory_used_bytes as u64);

    if memory_used + requested_capacity > memory_capacity {
        return Err(NotEnoughCapacityError::Memory {
            usage: memory_used,
            capacity: memory_capacity,
            requested: requested_capacity,
        });
    }
    Ok(())
}

/// Reports the WAL memory usage, disk usage, and total number of records, or `(0, 0, 0)` if the
/// WAL is not initialized.
pub(super) fn wal_stats(mrecordlog_opt: Option<&MultiRecordLogAsync>) -> (u64, u64, u64) {
    let Some(mrecordlog) = mrecordlog_opt else {
        return (0, 0, 0);
    };
    let wal_resource_usage = mrecordlog.resource_usage();
    let wal_memory_used_bytes = wal_resource_usage.memory_used_bytes as u64;
    let wal_disk_used_bytes = wal_resource_usage.disk_used_bytes as u64;
    let wal_num_records = mrecordlog
        .summary()
        .queues
        .values()
        .map(|queue_summary| {
            queue_summary
                .end
                .map(|end| end.saturating_sub(queue_summary.start) + 1)
                .unwrap_or(0)
        })
        .sum();
    (wal_memory_used_bytes, wal_disk_used_bytes, wal_num_records)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(not(feature = "failpoints"))]
    #[tokio::test]
    async fn test_staged_doc_batches_commit() {
        let tempdir = tempfile::tempdir().unwrap();
        let mut mrecordlog = MultiRecordLogAsync::open(tempdir.path()).await.unwrap();

        let queue_id_01 = "test-queue-01".to_string();
        let queue_id_02 = "test-queue-02".to_string();
        mrecordlog.create_queue(&queue_id_01).await.unwrap();

        let append_results = StagedDocBatches::new(false).commit(&mut mrecordlog).await;
        assert!(append_results.is_empty());

        let mut staged_doc_batches = StagedDocBatches::new(false);
        staged_doc_batches.append(&queue_id_01, DocBatchV2::for_test(["test-doc-foo"]));
        staged_doc_batches.append(&queue_id_02, DocBatchV2::for_test(["test-doc-bar"]));
        staged_doc_batches.append(&queue_id_01, DocBatchV2::for_test(["test-doc-baz"]));
        let append_results = staged_doc_batches.commit(&mut mrecordlog).await;

        assert_eq!(append_results.len(), 3);
        assert_eq!(append_results[0].as_ref().unwrap(), &Position::offset(0u64));
        assert!(matches!(
            append_results[1],
            Err(AppendDocBatchError::QueueNotFound(..))
        ));
        assert_eq!(append_results[2].as_ref().unwrap(), &Position::offset(1u64));

        let mut staged_doc_batches = StagedDocBatches::new(true);
        staged_doc_batches.append(&queue_id_01, DocBatchV2::for_test(["test-doc-qux"]));
        let append_results = staged_doc_batches.commit(&mut mrecordlog).await;

        assert_eq!(append_results.len(), 1);
        assert_eq!(append_results[0].as_ref().unwrap(), &Position::offset(3u64));

        mrecordlog.assert_records_eq(
            &queue_id_01,
            ..,
            &[
                (0, [0, 0], "test-doc-foo"),
                (1, [0, 0], "test-doc-baz"),
                (2, [0, 0], "test-doc-qux"),
                (3, [0, 1], ""),
            ],
        );
    }

    // This test should be run manually and independently of other tests with the `failpoints`
    // feature enabled:
    // ```sh
    // cargo test --manifest-path quickwit/Cargo.toml -p quickwit-ingest --features failpoints -- test_staged_doc_batches_commit_io_error
    // ```
    #[cfg(feature = "failpoints")]
    #[tokio::test]
    async fn test_staged_doc_batches_commit_io_error() {
        let scenario = fail::FailScenario::setup();
        fail::cfg("ingester:append_records", "return").unwrap();

        let tempdir = tempfile::tempdir().unwrap();
        let mut mrecordlog = MultiRecordLogAsync::open(tempdir.path()).await.unwrap();

        let queue_id = "test-queue".to_string();
        mrecordlog.create_queue(&queue_id).await.unwrap();

        let mut staged_doc_batches = StagedDocBatches::new(false);
        staged_doc_batches.append(&queue_id, DocBatchV2::for_test(["test-doc-foo"]));
        let append_results = staged_doc_batches.commit(&mut mrecordlog).await;

        assert_eq!(append_results.len(), 1);
        assert!(matches!(
            append_results[0],
            Err(AppendDocBatchError::Io(..))
        ));

        scenario.teardown();
    }

    #[tokio::test]
    async fn test_check_enough_capacity() {
        let tempdir = tempfile::tempdir().unwrap();
        let mrecordlog = MultiRecordLogAsync::open(tempdir.path()).await.unwrap();

        let disk_error =
            check_enough_capacity(&mrecordlog, ByteSize(0), ByteSize(0), ByteSize(12)).unwrap_err();

        assert!(matches!(disk_error, NotEnoughCapacityError::Disk { .. }));

        let memory_error =
            check_enough_capacity(&mrecordlog, ByteSize::mb(256), ByteSize(11), ByteSize(12))
                .unwrap_err();

        assert!(matches!(
            memory_error,
            NotEnoughCapacityError::Memory { .. }
        ));

        check_enough_capacity(&mrecordlog, ByteSize::mb(256), ByteSize(12), ByteSize(12)).unwrap();
    }

    #[tokio::test]
    async fn test_wal_stats() {
        assert_eq!(wal_stats(None), (0, 0, 0));

        let tempdir = tempfile::tempdir().unwrap();
        let mut mrecordlog = MultiRecordLogAsync::open(tempdir.path()).await.unwrap();

        let (wal_memory_used_bytes, _wal_disk_used_bytes, wal_num_records) =
            wal_stats(Some(&mrecordlog));
        assert_eq!(wal_memory_used_bytes, 0);
        assert_eq!(wal_num_records, 0);

        let queue_id = "test-queue".to_string();
        mrecordlog.create_queue(&queue_id).await.unwrap();

        let mut staged_doc_batches = StagedDocBatches::new(true);
        staged_doc_batches.append(&queue_id, DocBatchV2::for_test(["test-doc-foo"]));
        let append_results = staged_doc_batches.commit(&mut mrecordlog).await;
        append_results[0].as_ref().unwrap();

        let (wal_memory_used_bytes, wal_disk_used_bytes, wal_num_records) =
            wal_stats(Some(&mrecordlog));
        assert!(wal_memory_used_bytes > 0);
        assert!(wal_disk_used_bytes > 0);
        assert!(wal_num_records > 0);
    }
}
