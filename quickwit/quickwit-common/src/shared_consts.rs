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

use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::LazyLock;
use std::time::Duration;

use bytesize::ByteSize;
use tracing::warn;

/// Field name reserved for storing the dynamically indexed fields.
pub const FIELD_PRESENCE_FIELD_NAME: &str = "_field_presence";

pub const MINIMUM_DELETION_GRACE_PERIOD: Duration = Duration::from_mins(5);
const MAXIMUM_DELETION_GRACE_PERIOD: Duration = Duration::from_hours(48); // 2 days

/// We cannot safely delete splits right away as a:
/// - in-flight queries could actually have selected this split,
/// - scroll queries may also have a point in time on these splits.
///
/// We deal this probably by introducing a grace period. A split is first marked as delete,
/// and hence won't be selected for search. After a few minutes, once it reasonably safe to assume
/// that all queries involving this split have terminated, we effectively delete the split.
/// This duration is controlled by `DELETION_GRACE_PERIOD`.
pub fn split_deletion_grace_period() -> Duration {
    const DEFAULT_DELETION_GRACE_PERIOD: Duration = Duration::from_mins(32);

    static SPLIT_DELETION_GRACE_PERIOD_SECS_LOCK: LazyLock<Duration> = LazyLock::new(|| {
        let deletion_grace_period_secs: u64 = crate::get_from_env(
            "QW_SPLIT_DELETION_GRACE_PERIOD_SECS",
            DEFAULT_DELETION_GRACE_PERIOD.as_secs(),
            false,
        );
        let deletion_grace_period_secs_clamped: u64 = deletion_grace_period_secs.clamp(
            MINIMUM_DELETION_GRACE_PERIOD.as_secs(),
            MAXIMUM_DELETION_GRACE_PERIOD.as_secs(),
        );
        if deletion_grace_period_secs_clamped != deletion_grace_period_secs {
            warn!(
                "The deletion grace period is clamped to {} seconds. The provided value was {} \
                 seconds.",
                deletion_grace_period_secs_clamped, deletion_grace_period_secs
            );
        }
        Duration::from_secs(deletion_grace_period_secs_clamped)
    });
    *SPLIT_DELETION_GRACE_PERIOD_SECS_LOCK
}

/// In order to amortized search with scroll, we fetch more documents than are
/// being requested.
pub const SCROLL_BATCH_LEN: usize = 1_000;

/// Key prefix used in chitchat to broadcast the list of shards hosted by an ingester.
///
/// The concept of primary shard vs replica shard no longer exists, but the legacy key prefix is
/// retained for backward compatibility.
pub const INGESTER_SHARDS_PREFIX: &str = "ingester.primary_shards:";

/// Key used in chitchat to broadcast the status of an ingester.
pub const INGESTER_STATUS_KEY: &str = "ingester.status";

/// Prefix used in chitchat to broadcast per-source ingester capacity scores and open shard counts.
pub const INGESTER_CAPACITY_SCORE_PREFIX: &str = "ingester.capacity_score:";

/// File name for the encoded list of fields in the split
pub const SPLIT_FIELDS_FILE_NAME: &str = "split_fields";

/// Name of the recovery metadata entry embedded in split bundles.
pub const SPLIT_RECOVERY_METADATA_FILE_NAME: &str = "split_recovery_metadata";

/// More or less the indexing throughput of a core
/// i.e. PIPELINE_THROUGHPUT / PIPELINE_FULL_CAPACITY
pub const DEFAULT_SHARD_THROUGHPUT_LIMIT: ByteSize = ByteSize::mib(5);
/// Large enough to absorb small bursts but should remain defensive against unbalanced shards.
pub const DEFAULT_SHARD_BURST_LIMIT: ByteSize = ByteSize::mib(50);

/// A compromise between "exponential" scale up and moderate shard count increase.
pub const DEFAULT_SHARD_SCALE_UP_FACTOR: f32 = 1.5;

pub const DEFAULT_SHARD_SCALE_UP_SHORT_TERM_RATIO: f32 = 0.8;

pub const DEFAULT_SHARD_SCALE_UP_LONG_TERM_RATIO: f32 = 0.3;

pub const DEFAULT_SHARD_SCALE_DOWN_RATIO: f32 = 0.2;

pub const DEFAULT_SHARD_SCALE_UP_BURST: NonZeroU64 = NonZeroU64::new(5).expect("`5` is non-zero");
pub const DEFAULT_SHARD_SCALE_DOWN_BURST: NonZeroU64 = NonZeroU64::MIN;

pub const DEFAULT_SHARD_SCALE_DOWN_STEP: NonZeroUsize = NonZeroUsize::MIN;

// (Just a reexport).
pub use bytesize::MIB;
