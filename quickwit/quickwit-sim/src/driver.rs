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

//! Layers 3 & 4: [`Workload`], [`Nemesis`], [`Oracle`], and [`SimRunner`].
//!
//! Inspired by FoundationDB / Antithesis / Moonpool property verification:
//! - `always` invariants must hold on every step and at quiescence.
//! - `sometimes` properties track whether a fault/recovery path actually fired during a simulation
//!   campaign so tests cannot silently pass by doing nothing.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use async_trait::async_trait;
use rand::rngs::StdRng;
use serde_json::Value as JsonValue;

use crate::SimError;
use crate::cluster::{HostId, SimCluster};
use crate::env::SimSeed;
use crate::faults::StorageIoStatsSnapshot;

/// A single document tracked by the ground-truth model.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TrackedDoc {
    /// Monotonic document identifier assigned by the workload generator.
    pub doc_id: u64,
    /// Target Quickwit index identifier.
    pub index_id: String,
    /// Event timestamp (unix seconds) for time-range pruning checks.
    pub timestamp_secs: i64,
    /// Full JSON payload ingested into Quickwit (and optional reference Tantivy index).
    pub payload: JsonValue,
}

/// Lightweight ground-truth ledger maintained alongside a simulation run.
///
/// Distinguishes between documents whose ingest call succeeded (`committed`)
/// versus documents whose ingest call failed or timed out (`uncertain`, which
/// may or may not have persisted before a crash).
#[derive(Clone, Debug, Default)]
pub struct GroundTruthModel {
    /// Documents guaranteed to be acknowledged by Quickwit.
    pub committed_docs: BTreeMap<u64, TrackedDoc>,
    /// Documents whose ingest outcome was ambiguous due to a crash or partition.
    pub uncertain_docs: BTreeMap<u64, TrackedDoc>,
    /// Documents explicitly deleted via delete tasks.
    pub deleted_doc_ids: BTreeSet<u64>,
}

impl GroundTruthModel {
    /// Records a batch of documents whose ingest request returned success.
    pub fn record_committed(&mut self, docs: impl IntoIterator<Item = TrackedDoc>) {
        for doc in docs {
            self.uncertain_docs.remove(&doc.doc_id);
            self.committed_docs.insert(doc.doc_id, doc);
        }
    }

    /// Records a batch of documents whose ingest request errored or timed out.
    pub fn record_uncertain(&mut self, docs: impl IntoIterator<Item = TrackedDoc>) {
        for doc in docs {
            if !self.committed_docs.contains_key(&doc.doc_id) {
                self.uncertain_docs.insert(doc.doc_id, doc);
            }
        }
    }
}

/// Observable event emitted by a [`Workload`] step for logging and oracle tracking.
#[derive(Clone, Debug)]
pub enum WorkloadEvent {
    /// Ingested a batch of documents into `index_id`.
    Ingested {
        /// Target index.
        index_id: String,
        /// Number of documents acknowledged.
        num_docs: usize,
        /// Whether the call returned an unambiguous acknowledgement.
        acknowledged: bool,
    },
    /// Executed a search query and observed `num_hits` results.
    Searched {
        /// Target index.
        index_id: String,
        /// Query string executed.
        query: String,
        /// Total hit count returned by Quickwit.
        num_hits: u64,
    },
    /// No operation performed during this step.
    Noop,
}

/// Fault action performed by a [`Nemesis`] step.
#[derive(Clone, Debug)]
pub enum NemesisAction {
    /// Crashed a host (`SIGKILL`).
    CrashedHost(HostId),
    /// Restarted a previously crashed host.
    RebootedHost(HostId),
    /// Partitioned two hosts.
    Partitioned(HostId, HostId),
    /// Healed a partition between two hosts.
    Healed(HostId, HostId),
    /// Toggled object-storage outage state.
    StorageOutage {
        /// `true` if storage became unavailable; `false` if restored.
        unavailable: bool,
    },
    /// Toggled metastore outage state.
    MetastoreOutage {
        /// `true` if metastore became unavailable; `false` if restored.
        unavailable: bool,
    },
    /// No fault injected on this step.
    Noop,
}

/// Failure report produced when an invariant check detects a bug.
#[derive(Clone, Debug, thiserror::Error)]
#[error("invariant `{invariant_name}` violated at step {step} (SIM_SEED={seed}): {details}")]
pub struct InvariantViolation {
    /// Seed required to replay the exact failing run.
    pub seed: SimSeed,
    /// Simulation step at which the violation was observed.
    pub step: u64,
    /// Stable invariant identifier (for example `no_lost_committed_docs`).
    pub invariant_name: String,
    /// Human-readable diagnostic diff or context.
    pub details: String,
}

/// Tracks `always` and `sometimes` assertion coverage across a simulation run.
#[derive(Clone, Debug, Default)]
pub struct AssertionStats {
    /// Count of passed `always` invariant checks per invariant name.
    pub always_passed: BTreeMap<String, u64>,
    /// Count of times each `sometimes` property (e.g. recovery path) was reached.
    pub sometimes_reached: BTreeMap<String, u64>,
}

impl AssertionStats {
    /// Records a passing `always` check.
    pub fn record_always(&mut self, name: impl Into<String>) {
        *self.always_passed.entry(name.into()).or_insert(0) += 1;
    }

    /// Records that a `sometimes` scenario actually occurred.
    pub fn record_sometimes(&mut self, name: impl Into<String>) {
        *self.sometimes_reached.entry(name.into()).or_insert(0) += 1;
    }
}

/// Seeded client workload driving ingest, search, and index operations.
#[async_trait]
pub trait Workload: Send + 'static {
    /// Performs one deterministic workload step against `cluster`, updating `model`.
    async fn step(
        &mut self,
        cluster: &SimCluster,
        model: &mut GroundTruthModel,
        rng: &mut StdRng,
    ) -> anyhow::Result<WorkloadEvent>;
}

/// Seeded chaos generator injecting node crashes, partitions, and backend faults.
#[async_trait]
pub trait Nemesis: Send + 'static {
    /// Performs one deterministic fault-injection step against `cluster`.
    async fn step(
        &mut self,
        cluster: &mut SimCluster,
        rng: &mut StdRng,
    ) -> anyhow::Result<NemesisAction>;
}

/// Continuous and end-of-run invariant verifier.
#[async_trait]
pub trait Oracle: Send + 'static {
    /// Checks safety invariants that must hold even while faults are active.
    async fn check_step(
        &mut self,
        seed: SimSeed,
        step: u64,
        cluster: &SimCluster,
        model: &GroundTruthModel,
        stats: &mut AssertionStats,
    ) -> Result<(), InvariantViolation>;

    /// Checks liveness and convergence invariants after all faults are healed
    /// and the cluster has reached quiescence.
    async fn check_quiescence(
        &mut self,
        seed: SimSeed,
        final_step: u64,
        cluster: &SimCluster,
        model: &GroundTruthModel,
        stats: &mut AssertionStats,
    ) -> Result<(), InvariantViolation>;
}

/// Configuration for a [`SimRunner`] execution.
#[derive(Clone, Debug)]
pub struct SimConfig {
    /// Deterministic root seed for this run.
    pub seed: SimSeed,
    /// Total number of interleaved workload/nemesis steps to run.
    pub num_steps: u64,
    /// Maximum virtual time to wait for convergence after healing all faults.
    pub quiescence_timeout: Duration,
    /// `sometimes` property names that must be reached at least once for the run to be valid.
    pub required_sometimes: Vec<String>,
}

/// Summary produced after a successful simulation run.
#[derive(Clone, Debug)]
pub struct SimReport {
    /// Seed used for this run.
    pub seed: SimSeed,
    /// Number of steps executed.
    pub steps_executed: u64,
    /// Final object-storage I/O counters (usable for deterministic I/O regression gates).
    pub storage_io: StorageIoStatsSnapshot,
    /// Assertion and fault-coverage statistics.
    pub assertions: AssertionStats,
}

/// Orchestrates a complete deterministic simulation run:
/// boot -> interleaved workload + nemesis + online oracle -> heal -> quiescence oracle.
pub struct SimRunner {
    config: SimConfig,
}

impl SimRunner {
    /// Creates a new [`SimRunner`] with the given [`SimConfig`].
    pub fn new(config: SimConfig) -> Self {
        Self { config }
    }

    /// Executes the simulation loop and returns a [`SimReport`] or the first
    /// [`InvariantViolation`] tagged with `SIM_SEED`.
    pub async fn run(
        &self,
        cluster: &mut SimCluster,
        workload: &mut dyn Workload,
        nemesis: &mut dyn Nemesis,
        oracle: &mut dyn Oracle,
    ) -> Result<SimReport, SimError> {
        let mut workload_rng = self.config.seed.derive_sub_seed("workload").into_rng();
        let mut nemesis_rng = self.config.seed.derive_sub_seed("nemesis").into_rng();
        let mut model = GroundTruthModel::default();
        let mut assertions = AssertionStats::default();

        cluster.boot_all()?;

        for step in 0..self.config.num_steps {
            let _workload_event = workload
                .step(cluster, &mut model, &mut workload_rng)
                .await?;
            let _nemesis_action = nemesis.step(cluster, &mut nemesis_rng).await?;
            let _ = cluster.step_network()?;
            oracle
                .check_step(self.config.seed, step, cluster, &model, &mut assertions)
                .await?;
        }

        cluster.heal_all();
        oracle
            .check_quiescence(
                self.config.seed,
                self.config.num_steps,
                cluster,
                &model,
                &mut assertions,
            )
            .await?;

        Ok(SimReport {
            seed: self.config.seed,
            steps_executed: self.config.num_steps,
            storage_io: cluster.storage_faults().stats().snapshot(),
            assertions,
        })
    }
}
