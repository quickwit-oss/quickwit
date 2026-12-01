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

//! Deterministic Simulation Testing (DST) harness for Quickwit.
//!
//! `quickwit-sim` is the clean successor to `ClusterSandbox`. It separates
//! simulation concerns into four layers so that the underlying network/runtime
//! simulator (e.g. `turmoil`) remains swappable and production crates depend
//! only on narrow provider seams:
//!
//! 1. [`mod@env`] & [`turmoil_net`]: Pluggable providers ([`SimClock`], [`SimNetwork`],
//!    [`TurmoilNetwork`], [`SimRng`]) and [`NodeEnvironment`].
//! 2. [`faults`] & [`faulty_metastore`]: Seeded fault injectors and I/O counters for object storage
//!    ([`FaultyStorage`]) and metastore ([`FaultyMetastore`]).
//! 3. [`cluster`]: [`SimCluster`] and [`SimClusterBuilder`] for declarative cluster topologies,
//!    crash/bounce lifecycles, and network partitions.
//! 4. [`driver`]: [`Workload`], [`Nemesis`], [`Oracle`], and [`SimRunner`] for continuous invariant
//!    checking and seed-reproducible failure reports.

pub mod cluster;
pub mod driver;
pub mod env;
pub mod faults;
pub mod faulty_metastore;
pub mod turmoil_net;

pub use cluster::{
    HostId, HostSpec, LinkConfig, NodeSpawner, NodeState, SimCluster, SimClusterBuilder,
};
pub use driver::{
    AssertionStats, GroundTruthModel, InvariantViolation, Nemesis, NemesisAction, Oracle,
    SimConfig, SimReport, SimRunner, TrackedDoc, Workload, WorkloadEvent,
};
pub use env::{
    ClientFuture, HostAddrs, HostFactory, HostFuture, NodeEnvironment, SimClock, SimEnv,
    SimNetwork, SimRng, SimSeed, TokioSimClock,
};
pub use faults::{
    FaultController, FaultDecision, FaultProfile, FaultyStorage, FaultyStorageFactory,
    StorageIoStats, StorageIoStatsSnapshot,
};
pub use faulty_metastore::{FaultyMetastore, FaultyMetastoreFactory};
pub use turmoil_net::{
    TurmoilChitchatTransport, TurmoilListenerResolver, TurmoilNetwork, TurmoilNetworkConfig,
    TurmoilTcpConnector,
};

/// Top-level error returned by simulation harness operations.
#[derive(Debug, thiserror::Error)]
pub enum SimError {
    /// A requested simulated host does not exist in the cluster topology.
    #[error("unknown simulated host `{0}`")]
    UnknownHost(HostId),
    /// Invalid node lifecycle transition (for example, booting an already running host).
    #[error("invalid lifecycle transition for host `{host}`: {reason}")]
    InvalidLifecycleTransition {
        /// Host whose transition was rejected.
        host: HostId,
        /// Explanation of why the transition is invalid.
        reason: String,
    },
    /// A system invariant failed during simulation or quiescence verification.
    #[error(transparent)]
    InvariantViolation(#[from] InvariantViolation),
    /// Underlying harness or Quickwit error.
    #[error(transparent)]
    Other(#[from] anyhow::Error),
}
