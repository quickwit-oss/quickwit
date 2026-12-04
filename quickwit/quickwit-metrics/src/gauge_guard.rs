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

use std::sync::atomic::Ordering;

use atomic_float::AtomicF64;

use crate::Gauge;

/// RAII guard that tracks increments to a [`Gauge`] and decrements the
/// tracked amount when dropped.
///
/// Useful for tracking in-flight work (connections, requests, etc.)
/// with automatic cleanup on scope exit — even via `?`, `return`, or
/// a panic.
///
/// ```ignore
/// let guard = GaugeGuard::new(&gauge, 1.0);
/// // gauge is incremented by 1.0
/// // ... do work ...
/// // gauge is decremented by 1.0 when guard drops
/// ```
#[derive(Debug)]
pub struct GaugeGuard {
    gauge: Gauge,
    delta: AtomicF64,
}

impl GaugeGuard {
    /// Creates a guard that adds `delta` to `gauge` and tracks it until drop.
    pub fn new(gauge: &Gauge, delta: f64) -> Self {
        if delta != 0.0 {
            gauge.inc_by(delta);
        }
        Self {
            gauge: gauge.clone(),
            delta: AtomicF64::new(delta),
        }
    }

    /// Adds `delta` to the gauge and to the value this guard tracks.
    ///
    /// NOTE: if the cumulative effect of `increment` and `decrement` calls makes the
    /// tracked delta negative, the guard's drop will effectively *increment*
    /// the gauge (subtracting a negative value).
    pub fn increment(&self, delta: f64) {
        self.delta.fetch_add(delta, Ordering::Relaxed);
        self.gauge.inc_by(delta);
    }

    /// Subtracts `delta` from the gauge and from the value this guard tracks.
    ///
    /// NOTE: if the cumulative effect of `increment` and `decrement` calls makes the
    /// tracked delta negative, the guard's drop will effectively *increment*
    /// the gauge (subtracting a negative value).
    pub fn decrement(&self, delta: f64) {
        self.delta.fetch_sub(delta, Ordering::Relaxed);
        self.gauge.dec_by(delta);
    }

    /// Returns the value this guard is tracking.
    pub fn delta(&self) -> f64 {
        self.delta.load(Ordering::Relaxed)
    }
}

impl Drop for GaugeGuard {
    fn drop(&mut self) {
        self.gauge.dec_by(self.delta.load(Ordering::Relaxed));
    }
}
