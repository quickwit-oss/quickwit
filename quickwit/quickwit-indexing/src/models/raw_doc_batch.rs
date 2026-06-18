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

use bytes::Bytes;
use quickwit_common::metrics::IN_FLIGHT_DOC_PROCESSOR_MAILBOX;
use quickwit_metastore::checkpoint::SourceCheckpointDelta;
use quickwit_metrics::GaugeGuard;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawDoc {
    pub doc: Bytes,
    /// Time at which the ingest API received the doc, in milliseconds since the Unix epoch.
    pub arrival_timestamp_millis_opt: Option<i64>,
}

impl From<Bytes> for RawDoc {
    fn from(doc: Bytes) -> Self {
        Self {
            doc,
            arrival_timestamp_millis_opt: None,
        }
    }
}

impl From<&'static str> for RawDoc {
    fn from(doc: &'static str) -> Self {
        Bytes::from(doc).into()
    }
}

impl From<Vec<u8>> for RawDoc {
    fn from(doc: Vec<u8>) -> Self {
        Bytes::from(doc).into()
    }
}

pub struct RawDocBatch {
    // Do not directly append documents to this vector; otherwise, in-flight metrics will be
    // incorrect.
    pub docs: Vec<RawDoc>,
    pub checkpoint_delta: SourceCheckpointDelta,
    pub force_commit: bool,
    _gauge_guard: GaugeGuard,
}

impl RawDocBatch {
    pub fn new(
        docs: Vec<RawDoc>,
        checkpoint_delta: SourceCheckpointDelta,
        force_commit: bool,
    ) -> Self {
        let delta = docs
            .iter()
            .map(|raw_doc| raw_doc.doc.len() as i64)
            .sum::<i64>();
        let gauge_guard = GaugeGuard::new(&IN_FLIGHT_DOC_PROCESSOR_MAILBOX, delta as f64);

        Self {
            docs,
            checkpoint_delta,
            force_commit,
            _gauge_guard: gauge_guard,
        }
    }

    #[cfg(test)]
    pub fn for_test(docs: &[&[u8]], range: std::ops::Range<u64>) -> Self {
        let docs = docs.iter().map(|doc| RawDoc::from(doc.to_vec())).collect();
        let checkpoint_delta = SourceCheckpointDelta::from_range(range);
        Self::new(docs, checkpoint_delta, false)
    }

    #[cfg(test)]
    pub fn docs_for_test(&self) -> Vec<Bytes> {
        self.docs
            .iter()
            .map(|raw_doc| raw_doc.doc.clone())
            .collect()
    }
}

impl fmt::Debug for RawDocBatch {
    fn fmt(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter
            .debug_struct("RawDocBatch")
            .field("num_docs", &self.docs.len())
            .field("checkpoint_delta", &self.checkpoint_delta)
            .field("force_commit", &self.force_commit)
            .finish()
    }
}

impl Default for RawDocBatch {
    fn default() -> Self {
        let _gauge_guard = GaugeGuard::new(&IN_FLIGHT_DOC_PROCESSOR_MAILBOX, 0.0);
        Self {
            docs: Vec::new(),
            checkpoint_delta: SourceCheckpointDelta::default(),
            force_commit: false,
            _gauge_guard,
        }
    }
}
