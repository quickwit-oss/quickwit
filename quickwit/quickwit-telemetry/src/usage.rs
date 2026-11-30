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
use std::mem;
use std::sync::Mutex;

use serde::{Deserialize, Serialize};

use crate::payload::TelemetryEvent;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Ord, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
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
    num_api_requests: BTreeMap<ApiKind, u64>,
}

impl UsageCounts {
    const fn new() -> Self {
        Self {
            num_api_requests: BTreeMap::new(),
        }
    }

    fn record_api_request(&mut self, api_kind: ApiKind) {
        *self.num_api_requests.entry(api_kind).or_default() += 1;
    }

    /// Returns the bucketed counts of the APIs that received requests, and resets the counts.
    fn take(&mut self) -> BTreeMap<ApiKind, String> {
        mem::take(&mut self.num_api_requests)
            .into_iter()
            .map(|(api_kind, num_requests)| (api_kind, magnitude_bucket(num_requests)))
            .collect()
    }
}

static USAGE_COUNTS: Mutex<UsageCounts> = Mutex::new(UsageCounts::new());

pub fn record_api_request(api_kind: ApiKind) {
    if crate::is_telemetry_enabled() {
        USAGE_COUNTS.lock().unwrap().record_api_request(api_kind);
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
            *api_usage = USAGE_COUNTS.lock().unwrap().take();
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
        let mut usage_counts = UsageCounts::new();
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
    fn test_magnitude_bucket() {
        assert_eq!(magnitude_bucket(0), "0");
        assert_eq!(magnitude_bucket(9), "1-9");
        assert_eq!(magnitude_bucket(10), "10-99");
        assert_eq!(magnitude_bucket(1_000_000), "1000000-9999999");
        assert_eq!(magnitude_bucket(u64::MAX), "10000000000000000000+");
    }
}
