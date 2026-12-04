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
use std::ops::RangeBounds;
use std::path::Path;

use bytes::Buf;
use mrecordlog::error::*;
use mrecordlog::{MultiRecordLog, PersistAction, PersistPolicy, Record, ResourceUsage};
use tokio::task::JoinError;
use tracing::{Span, error, info_span, instrument};

use crate::ingest_v2::metrics::{
    WAL_BYTES_WRITTEN_APPEND, WAL_BYTES_WRITTEN_CREATE_QUEUE, WAL_BYTES_WRITTEN_DELETE_QUEUE,
    WAL_BYTES_WRITTEN_TRUNCATE,
};

/// Default persist policy of the Quickwit WALs (ingest v1 queues and ingest v2 shards).
///
/// Every append and truncation is flushed from the process to the OS before it returns, so
/// acknowledged records survive a process crash (OOM kill, SIGKILL, abort) as long as the OS and
/// the WAL storage stay up. Without it, the last frame of an append stays in the process until the
/// next write, and recovery drops a record whose last frame is missing: the whole append is lost.
/// This does not fsync: a host failure or power loss can still lose acknowledged records. Queue
/// creations and deletions are fsynced by mrecordlog regardless of this policy.
///
/// Defined in Quickwit rather than inherited from mrecordlog's default, so that a dependency
/// upgrade cannot change it silently.
pub const DEFAULT_WAL_PERSIST_POLICY: PersistPolicy = PersistPolicy::Always(PersistAction::Flush);

/// A light wrapper to allow async operation in mrecordlog.
pub struct MultiRecordLogAsync {
    mrecordlog_opt: Option<MultiRecordLog>,
}

impl MultiRecordLogAsync {
    fn take(&mut self) -> MultiRecordLog {
        let Some(mrecordlog) = self.mrecordlog_opt.take() else {
            error!("wal is poisoned (on write), aborting process");
            std::process::abort();
        };
        mrecordlog
    }

    fn mrecordlog_ref(&self) -> &MultiRecordLog {
        let Some(mrecordlog) = &self.mrecordlog_opt else {
            error!("wal is poisoned (on read), aborting process");
            std::process::abort();
        };
        mrecordlog
    }

    /// Opens the WAL with the [`DEFAULT_WAL_PERSIST_POLICY`].
    pub async fn open(directory_path: &Path) -> Result<Self, ReadRecordError> {
        Self::open_with_prefs(directory_path, DEFAULT_WAL_PERSIST_POLICY).await
    }

    #[instrument(name = "mrecordlog.open_async", skip_all, fields(directory_path = %directory_path.display(), ?persist_policy))]
    pub async fn open_with_prefs(
        directory_path: &Path,
        persist_policy: PersistPolicy,
    ) -> Result<Self, ReadRecordError> {
        let directory_path = directory_path.to_path_buf();
        let mrecordlog = tokio::task::spawn(async move {
            MultiRecordLog::open_with_prefs(&directory_path, persist_policy)
        })
        .await
        .map_err(|join_err| {
            error!(error=?join_err, "failed to load WAL");
            ReadRecordError::IoError(io::Error::other("loading wal from directory failed"))
        })??;
        Ok(Self {
            mrecordlog_opt: Some(mrecordlog),
        })
    }

    async fn run_operation<F, T>(&mut self, inner_span: Span, operation: F) -> T
    where
        F: FnOnce(&mut MultiRecordLog) -> T + Send + 'static,
        T: Send + 'static,
    {
        let mut mrecordlog = self.take();

        let join_res: Result<(T, MultiRecordLog), JoinError> =
            tokio::task::spawn_blocking(move || {
                let _entered = inner_span.entered();
                let res = operation(&mut mrecordlog);
                (res, mrecordlog)
            })
            .await;

        match join_res {
            Ok((operation_result, mrecordlog)) => {
                self.mrecordlog_opt = Some(mrecordlog);
                operation_result
            }
            Err(error) => {
                // This could be caused by a panic
                error!(%error, "failed to run mrecordlog operation");
                panic!("failed to run mrecordlog operation");
            }
        }
    }

    #[instrument(name = "mrecordlog.create_queue_async", skip_all, fields(queue))]
    pub async fn create_queue(&mut self, queue: &str) -> Result<(), CreateQueueError> {
        let span = info_span!("mrecordlog.create_queue", queue);
        let queue = queue.to_string();
        self.run_operation(span, move |mrecordlog| {
            mrecordlog
                .create_queue(&queue)
                .inspect(|outcome| {
                    WAL_BYTES_WRITTEN_CREATE_QUEUE.inc_by(outcome.wal_bytes_written);
                })
                .map(|_| ())
        })
        .await
    }

    #[instrument(name = "mrecordlog.delete_queue_async", skip_all, fields(queue))]
    pub async fn delete_queue(&mut self, queue: &str) -> Result<(), DeleteQueueError> {
        let span = info_span!("mrecordlog.delete_queue", queue);
        let queue = queue.to_string();
        self.run_operation(span, move |mrecordlog| {
            mrecordlog
                .delete_queue(&queue)
                .inspect(|outcome| {
                    WAL_BYTES_WRITTEN_DELETE_QUEUE.inc_by(outcome.wal_bytes_written);
                })
                .map(|_| ())
        })
        .await
    }

    #[instrument(name = "mrecordlog.append_records_async", skip_all, fields(queue))]
    pub async fn append_records<T: Iterator<Item = impl Buf> + Send + 'static>(
        &mut self,
        queue: &str,
        position_opt: Option<u64>,
        payloads: T,
    ) -> Result<Option<u64>, AppendError> {
        let span = info_span!("mrecordlog.append_records", queue);
        let queue = queue.to_string();
        self.run_operation(span, move |mrecordlog| {
            mrecordlog
                .append_records(&queue, position_opt, payloads)
                .inspect(|outcome| {
                    WAL_BYTES_WRITTEN_APPEND.inc_by(outcome.wal_bytes_written);
                })
                .map(|outcome| outcome.last_position)
        })
        .await
    }

    /// Appends records to several queues in a single blocking operation. Returns one result per
    /// queue, in order. A failed append does not prevent the following ones.
    #[instrument(name = "mrecordlog.append_records_batch_async", skip_all, fields(num_queues = appends.len()))]
    pub async fn append_records_batch<T: Iterator<Item = impl Buf> + Send + 'static>(
        &mut self,
        appends: Vec<(String, T)>,
    ) -> Vec<Result<Option<u64>, AppendError>> {
        let span = info_span!("mrecordlog.append_records_batch");
        self.run_operation(span, move |mrecordlog| {
            appends
                .into_iter()
                .map(|(queue, payloads)| {
                    mrecordlog
                        .append_records(&queue, None, payloads)
                        .inspect(|outcome| {
                            WAL_BYTES_WRITTEN_APPEND.inc_by(outcome.wal_bytes_written);
                        })
                        .map(|outcome| outcome.last_position)
                })
                .collect()
        })
        .await
    }

    #[instrument(name = "mrecordlog.truncate_async", skip_all, fields(queue, position))]
    pub async fn truncate(&mut self, queue: &str, position: u64) -> Result<usize, TruncateError> {
        let span = info_span!("mrecordlog.truncate", queue, position);
        let queue = queue.to_string();
        self.run_operation(span, move |mrecordlog| {
            mrecordlog
                .truncate(&queue, ..=position)
                .inspect(|outcome| {
                    WAL_BYTES_WRITTEN_TRUNCATE.inc_by(outcome.wal_bytes_written);
                })
                .map(|outcome| outcome.evicted_records)
        })
        .await
    }

    pub fn range<R>(
        &self,
        queue: &str,
        range: R,
    ) -> Result<impl Iterator<Item = Record<'_>> + '_, MissingQueue>
    where
        R: RangeBounds<u64> + 'static,
    {
        self.mrecordlog_ref().range(queue, range)
    }

    pub fn queue_exists(&self, queue: &str) -> bool {
        self.mrecordlog_ref().queue_exists(queue)
    }

    pub fn list_queues(&self) -> impl Iterator<Item = &str> {
        self.mrecordlog_ref().list_queues()
    }

    pub fn resource_usage(&self) -> ResourceUsage {
        self.mrecordlog_ref().resource_usage()
    }

    pub fn summary(&self) -> mrecordlog::QueuesSummary {
        self.mrecordlog_ref().summary()
    }

    #[track_caller]
    #[cfg(test)]
    pub fn assert_records_eq<R>(
        &self,
        queue_id: &str,
        range: R,
        expected_records: &[(u64, [u8; 2], &str)],
    ) where
        R: RangeBounds<u64> + 'static,
    {
        let records = self
            .range(queue_id, range)
            .unwrap()
            .map(|Record { position, payload }| {
                let header: [u8; 2] = payload[..2].try_into().unwrap();
                let payload = String::from_utf8(payload[2..].to_vec()).unwrap();
                (position, header, payload)
            })
            .collect::<Vec<_>>();
        assert_eq!(
            records.len(),
            expected_records.len(),
            "expected {} records, got {}",
            expected_records.len(),
            records.len()
        );
        for ((position, header, payload), (expected_position, expected_header, expected_payload)) in
            records.iter().zip(expected_records.iter())
        {
            assert_eq!(
                position, expected_position,
                "expected record at position `{expected_position}`, got `{position}`",
            );
            assert_eq!(
                header, expected_header,
                "expected record header, `{expected_header:?}`, got `{header:?}`",
            );
            assert_eq!(
                payload, expected_payload,
                "expected record payload, `{expected_payload}`, got `{payload}`",
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_append_records_batch() {
        let tempdir = tempfile::tempdir().unwrap();
        let mut mrecordlog = MultiRecordLogAsync::open(tempdir.path()).await.unwrap();
        mrecordlog.create_queue("queue-01").await.unwrap();

        let append_results = mrecordlog
            .append_records_batch(vec![
                (
                    "queue-01".to_string(),
                    vec![&b"record-0"[..], &b"record-1"[..]].into_iter(),
                ),
                ("queue-02".to_string(), vec![&b"record-x"[..]].into_iter()),
                ("queue-01".to_string(), vec![&b"record-2"[..]].into_iter()),
            ])
            .await;

        assert_eq!(append_results.len(), 3);
        assert_eq!(append_results[0].as_ref().unwrap(), &Some(1));
        assert!(matches!(
            append_results[1],
            Err(AppendError::MissingQueue(..))
        ));
        assert_eq!(append_results[2].as_ref().unwrap(), &Some(2));

        let payloads: Vec<Vec<u8>> = mrecordlog
            .range("queue-01", ..)
            .unwrap()
            .map(|record| record.payload.to_vec())
            .collect();
        assert_eq!(
            payloads,
            vec![
                b"record-0".to_vec(),
                b"record-1".to_vec(),
                b"record-2".to_vec()
            ]
        );
    }
}
