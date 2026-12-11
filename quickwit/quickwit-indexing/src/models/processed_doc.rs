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

use quickwit_common::metrics::IN_FLIGHT_INDEXER_MAILBOX;
use quickwit_metastore::checkpoint::SourceCheckpointDelta;
use quickwit_metrics::GaugeGuard;
use tantivy::{DateTime, TantivyDocument};

use crate::docs_clustering::Fingerprint;

pub struct ProcessedDoc {
    pub doc: TantivyDocument,
    pub timestamp_opt: Option<DateTime>,
    pub fingerprint_opt: Option<Fingerprint>,
    pub partition: u64,
    pub num_bytes: usize,
    /// Time at which the ingest API received the raw doc, in milliseconds since the Unix epoch.
    pub arrival_timestamp_millis_opt: Option<i64>,
}

impl fmt::Debug for ProcessedDoc {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProcessedDoc")
            .field("timestamp_opt", &self.timestamp_opt)
            .field("fingerprint_opt", &self.fingerprint_opt)
            .field("partition", &self.partition)
            .field("num_bytes", &self.num_bytes)
            .field(
                "arrival_timestamp_millis_opt",
                &self.arrival_timestamp_millis_opt,
            )
            .finish()
    }
}

pub struct ProcessedDocBatch {
    // Do not directly append documents to this vector; otherwise, in-flight metrics will be
    // incorrect.
    pub docs: Vec<ProcessedDoc>,
    pub checkpoint_delta: SourceCheckpointDelta,
    pub force_commit: bool,
    _gauge_guard: GaugeGuard,
}

impl ProcessedDocBatch {
    pub fn new(
        docs: Vec<ProcessedDoc>,
        checkpoint_delta: SourceCheckpointDelta,
        force_commit: bool,
    ) -> Self {
        let delta = docs.iter().map(|doc| doc.num_bytes as i64).sum::<i64>();
        let gauge_guard = GaugeGuard::new(&IN_FLIGHT_INDEXER_MAILBOX, delta as f64);
        Self {
            docs,
            checkpoint_delta,
            force_commit,
            _gauge_guard: gauge_guard,
        }
    }
}

impl fmt::Debug for ProcessedDocBatch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProcessedDocBatch")
            .field("num_docs", &self.docs.len())
            .field("checkpoint_delta", &self.checkpoint_delta)
            .field("force_commit", &self.force_commit)
            .finish()
    }
}
