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

use std::time::{SystemTime, UNIX_EPOCH};

/// Returns the current wall-clock time in seconds since the Unix epoch, negative if the system
/// clock is set before the epoch.
pub fn now_unix_timestamp_secs() -> i64 {
    now_unix_timestamp_nanos().div_euclid(1_000_000_000)
}

/// Returns the current wall-clock time in milliseconds since the Unix epoch, negative if the
/// system clock is set before the epoch.
pub fn now_unix_timestamp_millis() -> i64 {
    now_unix_timestamp_nanos().div_euclid(1_000_000)
}

/// Returns the current wall-clock time in nanoseconds since the Unix epoch, negative if the
/// system clock is set before the epoch.
pub fn now_unix_timestamp_nanos() -> i64 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(duration) => duration.as_nanos() as i64,
        Err(error) => -(error.duration().as_nanos() as i64),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_now_unix_timestamp() {
        let now_nanos = now_unix_timestamp_nanos();
        let now_millis = now_unix_timestamp_millis();
        let now_secs = now_unix_timestamp_secs();

        // 2024-01-01T00:00:00Z
        assert!(now_secs >= 1_704_067_200);
        assert!(now_nanos / 1_000_000 <= now_millis);
        assert!(now_millis - now_nanos / 1_000_000 <= 1_000);
        assert!(now_millis / 1_000 <= now_secs);
        assert!(now_secs - now_millis / 1_000 <= 1);
    }
}
