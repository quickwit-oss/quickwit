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

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};

use enum_iterator::{Sequence, all};
use serde::{Deserialize, Serialize};

use crate::payload::TelemetryEvent;

#[derive(
    Clone, Copy, Debug, Eq, PartialEq, Hash, Ord, PartialOrd, Serialize, Deserialize, Sequence,
)]
#[serde(rename_all = "snake_case")]
#[repr(usize)]
pub enum ApiKind {
    ElasticsearchSearch,
    ElasticsearchIngest,
    ElasticsearchOther,
    NativeSearch,
    NativeIngest,
    OtlpLogs,
    OtlpTraces,
    Jaeger,
    UiIndexPageLoad,
}

struct UsageCounts {
    /// Indexed by `ApiKind as usize`, which is the position of the variant in the enum.
    num_api_requests: [AtomicU64; ApiKind::CARDINALITY],
}

impl UsageCounts {
    const fn new() -> Self {
        Self {
            num_api_requests: [const { AtomicU64::new(0) }; ApiKind::CARDINALITY],
        }
    }

    fn record_api_request(&self, api_kind: ApiKind) {
        self.num_api_requests[api_kind as usize].fetch_add(1, Ordering::Relaxed);
    }

    /// Returns the bucketed counts of the APIs that received requests, and resets the counts.
    fn take(&self) -> BTreeMap<ApiKind, String> {
        let mut api_usage = BTreeMap::new();
        for api_kind in all::<ApiKind>() {
            let num_requests = self.num_api_requests[api_kind as usize].swap(0, Ordering::Relaxed);
            if num_requests > 0 {
                api_usage.insert(api_kind, magnitude_bucket(num_requests));
            }
        }
        api_usage
    }
}

static USAGE_COUNTS: UsageCounts = UsageCounts::new();

pub fn record_api_request(api_kind: ApiKind) {
    if crate::is_telemetry_enabled() {
        USAGE_COUNTS.record_api_request(api_kind);
    }
}

impl TelemetryEvent {
    pub fn running() -> Self {
        TelemetryEvent::Running {
            api_usage: BTreeMap::new(),
        }
    }

    pub fn end_command(return_code: i32) -> Self {
        TelemetryEvent::EndCommand {
            return_code,
            api_usage: BTreeMap::new(),
        }
    }

    /// Call only after enqueueing so dropped events do not discard usage counts.
    pub(crate) fn add_usage(&mut self) {
        if let TelemetryEvent::Running { api_usage }
        | TelemetryEvent::EndCommand { api_usage, .. } = self
        {
            *api_usage = USAGE_COUNTS.take();
        }
    }
}

/// Returns the power-of-ten range that holds `count`, such as `100-999`.
fn magnitude_bucket(count: u64) -> String {
    if count == 0 {
        return "0".to_string();
    }
    let lower_bound = 10u64.pow(count.ilog10());
    match lower_bound.checked_mul(10) {
        Some(upper_bound) => format!("{lower_bound}-{}", upper_bound - 1),
        None => format!("{lower_bound}+"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_usage_counts_reports_buckets_and_resets() {
        let usage_counts = UsageCounts::new();
        usage_counts.record_api_request(ApiKind::NativeSearch);
        for _ in 0..12 {
            usage_counts.record_api_request(ApiKind::ElasticsearchIngest);
        }
        let api_usage = usage_counts.take();
        assert_eq!(
            api_usage,
            BTreeMap::from([
                (ApiKind::ElasticsearchIngest, "10-99".to_string()),
                (ApiKind::NativeSearch, "1-9".to_string()),
            ])
        );
        assert!(usage_counts.take().is_empty());
    }

    #[test]
    fn test_usage_counts_covers_every_api_kind() {
        let usage_counts = UsageCounts::new();
        for api_kind in all::<ApiKind>() {
            usage_counts.record_api_request(api_kind);
        }
        let api_usage = usage_counts.take();
        assert_eq!(api_usage.len(), ApiKind::CARDINALITY);
        assert!(api_usage.values().all(|bucket| bucket == "1-9"));
    }

    #[test]
    fn test_magnitude_bucket() {
        assert_eq!(magnitude_bucket(0), "0");
        assert_eq!(magnitude_bucket(9), "1-9");
        assert_eq!(magnitude_bucket(10), "10-99");
        assert_eq!(magnitude_bucket(1_000_000), "1000000-9999999");
        assert_eq!(magnitude_bucket(u64::MAX), "10000000000000000000+");
    }
}
