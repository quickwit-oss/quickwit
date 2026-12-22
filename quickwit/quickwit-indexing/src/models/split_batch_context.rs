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

use quickwit_metastore::checkpoint::IndexCheckpointDelta;
use tracing::Span;

use crate::merge_policy::MergeTask;
use crate::models::PublishLock;

/// Batch-level attributes that travel unchanged with a split batch from the indexer (or merge
/// executor) to the publisher.
#[derive(Debug)]
pub struct SplitBatchContext {
    pub checkpoint_delta_opt: Option<IndexCheckpointDelta>,
    /// Earliest router arrival timestamp of the batch docs, in milliseconds since the Unix epoch.
    pub min_arrival_timestamp_millis_opt: Option<i64>,
    pub publish_lock: PublishLock,
    /// A [`MergeTask`] tracked by either the `MergePlanner` or the `DeleteTaskPlanner`
    /// in the `MergePipeline` or `DeleteTaskPipeline`.
    /// See planners docs to understand the usage.
    /// If `None`, the split batch was built in the `IndexingPipeline`.
    pub merge_task_opt: Option<MergeTask>,
    pub batch_parent_span: Span,
}

#[cfg(test)]
impl Default for SplitBatchContext {
    fn default() -> Self {
        Self {
            checkpoint_delta_opt: None,
            min_arrival_timestamp_millis_opt: None,
            publish_lock: PublishLock::default(),
            merge_task_opt: None,
            batch_parent_span: Span::none(),
        }
    }
}
