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

//! Injectable wall-clock abstraction for Deterministic Simulation Testing (DST).
//!
//! Monotonic timers (`tokio::time::Instant`, `tokio::time::sleep`) are already virtualized by
//! `turmoil` and paused Tokio runtimes. This trait abstracts OS wall-clock reads (`SystemTime` /
//! Unix nanos) so `GenerationId`, leases, and timestamps remain repeatable for a given seed.

use std::fmt;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::time::Instant;

/// Abstract wall clock injected into Quickwit services.
pub trait Clock: fmt::Debug + Send + Sync + 'static {
    /// Returns the current wall-clock timestamp.
    fn now_system(&self) -> SystemTime;

    /// Returns the current wall-clock time in nanoseconds since `UNIX_EPOCH`.
    fn now_unix_nanos(&self) -> u64 {
        self.now_system()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos() as u64
    }
}

/// Production [`Clock`] backed by [`SystemTime::now`].
#[derive(Clone, Copy, Debug, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now_system(&self) -> SystemTime {
        SystemTime::now()
    }
}

/// Deterministic [`Clock`] anchored to a fixed `epoch` and advancing via `tokio::time::Instant`.
///
/// Inside `turmoil` or `tokio::time::pause()`, `Instant::now()` advances deterministically, so
/// [`VirtualClock::now_system`] and [`VirtualClock::now_unix_nanos`] produce repeatable wall-clock
/// values without reading OS time or requiring any global mutable state.
#[derive(Clone, Debug)]
pub struct VirtualClock {
    epoch: SystemTime,
    base_instant: Instant,
}

impl VirtualClock {
    /// Default deterministic simulation epoch: `2026-01-01T00:00:00Z`.
    pub const DEFAULT_EPOCH_SECS: u64 = 1_767_225_600;

    /// Creates a [`VirtualClock`] anchored at `epoch` starting from the current Tokio instant.
    pub fn new(epoch: SystemTime) -> Self {
        Self {
            epoch,
            base_instant: Instant::now(),
        }
    }

    /// Creates a [`VirtualClock`] anchored at [`Self::DEFAULT_EPOCH_SECS`].
    pub fn with_default_epoch() -> Self {
        Self::new(UNIX_EPOCH + Duration::from_secs(Self::DEFAULT_EPOCH_SECS))
    }
}

impl Clock for VirtualClock {
    fn now_system(&self) -> SystemTime {
        let elapsed = Instant::now().saturating_duration_since(self.base_instant);
        self.epoch + elapsed
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn test_virtual_clock_advances_deterministically() {
        let clock = VirtualClock::with_default_epoch();
        let initial_nanos = clock.now_unix_nanos();
        assert_eq!(
            initial_nanos,
            VirtualClock::DEFAULT_EPOCH_SECS * 1_000_000_000
        );

        tokio::time::sleep(Duration::from_secs(5)).await;
        let after_nanos = clock.now_unix_nanos();
        assert_eq!(after_nanos - initial_nanos, 5_000_000_000);
    }
}
