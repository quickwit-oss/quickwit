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

//! Injectable runtime environment ([`RuntimeEnv`]) carrying [`Clock`] and [`RngProvider`].
//!
//! In production, [`RuntimeEnv::default`] uses [`SystemClock`] and [`RngProvider::Os`] with zero
//! synchronization overhead. In Deterministic Simulation Testing (DST), a seeded [`RuntimeEnv`] is
//! injected once at node boot (into [`quickwit_actors::Universe`] and non-actor services), and
//! each subsystem derives its own isolated sub-RNG via [`RuntimeEnv::derive`].

use std::sync::Arc;

use crate::clock::{Clock, SystemClock};
use crate::rand::RngProvider;

/// Injectable wall clock and RNG provider threaded through Quickwit services and actors.
#[derive(Clone, Debug)]
pub struct RuntimeEnv {
    clock: Arc<dyn Clock>,
    rng: RngProvider,
}

impl Default for RuntimeEnv {
    fn default() -> Self {
        Self::production()
    }
}

impl RuntimeEnv {
    /// Returns the production environment backed by [`SystemClock`] and [`RngProvider::Os`].
    pub fn production() -> Self {
        Self {
            clock: Arc::new(SystemClock),
            rng: RngProvider::os(),
        }
    }

    /// Constructs a [`RuntimeEnv`] with custom `clock` and `rng` providers.
    pub fn new(clock: Arc<dyn Clock>, rng: RngProvider) -> Self {
        Self { clock, rng }
    }

    /// Returns the injectable wall clock.
    pub fn clock(&self) -> &Arc<dyn Clock> {
        &self.clock
    }

    /// Returns the injectable RNG provider.
    pub fn rng(&self) -> &RngProvider {
        &self.rng
    }

    /// Derives a child [`RuntimeEnv`] sharing the same clock with an independent sub-RNG
    /// scoped to `label` so draws in one subsystem never perturb unrelated subsystems.
    pub fn derive(&self, label: &str) -> Self {
        Self {
            clock: Arc::clone(&self.clock),
            rng: self.rng.derive(label),
        }
    }
}

#[cfg(test)]
mod tests {
    use rand::RngExt;

    use super::*;
    use crate::clock::VirtualClock;

    #[tokio::test(start_paused = true)]
    async fn test_runtime_env_derive_isolates_subsystems() {
        let clock = Arc::new(VirtualClock::with_default_epoch());
        let env_a = RuntimeEnv::new(clock.clone(), RngProvider::seeded(12345));
        let env_b = RuntimeEnv::new(clock, RngProvider::seeded(12345));

        // Drawing from `cluster` on `env_a` must not perturb `control_plane` draws.
        let cluster_a = env_a.derive("cluster");
        let _draw_on_a: u64 = cluster_a.rng().with_rng(|rng| rng.random());

        let cp_a = env_a.derive("control_plane");
        let cp_b = env_b.derive("control_plane");
        let val_a: u64 = cp_a.rng().with_rng(|rng| rng.random());
        let val_b: u64 = cp_b.rng().with_rng(|rng| rng.random());
        assert_eq!(val_a, val_b);

        // Different labels produce different streams.
        let ingest_a = env_a.derive("ingest_router");
        let val_ingest: u64 = ingest_a.rng().with_rng(|rng| rng.random());
        assert_ne!(val_a, val_ingest);
    }
}
