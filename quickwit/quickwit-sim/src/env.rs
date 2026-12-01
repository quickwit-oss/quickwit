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

//! Layer 1: Provider traits, deterministic RNG, virtual clock, and [`NodeEnvironment`].
//!
//! Hidden contract:
//! - Every component derives its own sub-RNG via [`SimSeed::derive_sub_seed`] so adding a random
//!   draw in one subsystem (for example storage fault injection) does not perturb draws in
//!   unrelated subsystems.
//! - Production crates depend only on `quickwit-transport` traits ([`TcpConnector`],
//!   [`NetListenerResolver`]) and `chitchat::transport::Transport`, never on `turmoil` directly.

use std::collections::hash_map::DefaultHasher;
use std::fmt;
use std::future::Future;
use std::hash::{Hash, Hasher};
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

use async_trait::async_trait;
use chitchat::transport::Transport as ChitchatTransport;
use quickwit_common::runtimes::RuntimesConfig;
use quickwit_config::MetastoreConfig;
use quickwit_metastore::MetastoreResolver;
use quickwit_metastore::file_backed::FileBackedMetastoreFactory;
use quickwit_storage::{RamStorage, RamStorageFactory, StorageResolver};
use quickwit_transport::{NetListenerResolver, TcpConnector};
use rand::SeedableRng;
use rand::rngs::StdRng;

use crate::cluster::{HostId, LinkConfig};
use crate::faults::{FaultController, FaultyStorageFactory};
use crate::faulty_metastore::FaultyMetastoreFactory;

/// Root seed for a single deterministic simulation run.
///
/// Re-running a scenario with the same `SimSeed` (e.g. via `SIM_SEED=<u64>`)
/// must reproduce the same schedule, faults, and failure.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct SimSeed(pub u64);

impl SimSeed {
    /// Reads `SIM_SEED` from the environment if set, otherwise returns `default_seed`.
    pub fn from_env_or(default_seed: u64) -> Self {
        match std::env::var("SIM_SEED") {
            Ok(raw_seed) => {
                let parsed = raw_seed
                    .parse::<u64>()
                    .expect("SIM_SEED must be an unsigned 64-bit integer");
                Self(parsed)
            }
            Err(_) => Self(default_seed),
        }
    }

    /// Deterministically derives an independent seed for a named subsystem or host.
    pub fn derive_sub_seed(self, label: &str) -> Self {
        let mut hasher = DefaultHasher::new();
        self.0.hash(&mut hasher);
        label.hash(&mut hasher);
        Self(hasher.finish())
    }

    /// Constructs a seeded `StdRng` from this seed.
    pub fn into_rng(self) -> StdRng {
        StdRng::seed_from_u64(self.0)
    }
}

impl fmt::Display for SimSeed {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}", self.0)
    }
}

/// Thread-safe handle to a deterministic RNG scoped to a node or fault injector.
#[derive(Clone, Debug)]
pub struct SimRng {
    inner: Arc<Mutex<StdRng>>,
}

impl SimRng {
    /// Creates a new [`SimRng`] from a [`SimSeed`].
    pub fn from_seed(seed: SimSeed) -> Self {
        Self {
            inner: Arc::new(Mutex::new(seed.into_rng())),
        }
    }

    /// Executes a closure with mutable access to the underlying seeded RNG.
    pub fn with_rng<T>(&self, callback: impl FnOnce(&mut StdRng) -> T) -> T {
        let mut guard = self.inner.lock().expect("SimRng mutex poisoned");
        callback(&mut guard)
    }
}

/// Abstract monotonic and wall clock injected into Quickwit actors and services.
#[async_trait]
pub trait SimClock: fmt::Debug + Send + Sync + 'static {
    /// Monotonic instant for measuring durations and scheduling timeouts.
    fn now_instant(&self) -> Instant;

    /// Wall-clock timestamp (for example `GenerationId`, split timestamps, lease expiry).
    fn now_system(&self) -> SystemTime;

    /// Suspends the current task until `duration` has elapsed on this clock.
    async fn sleep(&self, duration: Duration);
}

/// Default Phase 1 [`SimClock`] backed by Tokio timers (which advance on `turmoil`'s
/// paused virtual clock when called from inside a `turmoil` host).
#[derive(Clone, Copy, Debug, Default)]
pub struct TokioSimClock;

#[async_trait]
impl SimClock for TokioSimClock {
    fn now_instant(&self) -> Instant {
        tokio::time::Instant::now().into_std()
    }

    fn now_system(&self) -> SystemTime {
        SystemTime::now()
    }

    async fn sleep(&self, duration: Duration) {
        tokio::time::sleep(duration).await;
    }
}

/// Boxed future executed inside a simulated Quickwit host (`turmoil::Sim::host`).
pub type HostFuture = Pin<Box<dyn Future<Output = anyhow::Result<()>> + 'static>>;

/// Factory invoked by the simulator on initial host boot and on every restart/bounce.
pub type HostFactory = Box<dyn Fn() -> HostFuture + 'static>;

/// Boxed future executed inside a simulated client (`turmoil::Sim::client`).
pub type ClientFuture = Pin<Box<dyn Future<Output = anyhow::Result<()>> + 'static>>;

/// Backend-agnostic network simulator contract (implemented by [`crate::TurmoilNetwork`]).
///
/// Intentionally single-threaded (`!Send` allowed) so deterministic simulators such as
/// `turmoil::Sim<'static>` plug in cleanly without locks or `unsafe`.
pub trait SimNetwork: fmt::Debug + 'static {
    /// Allocates deterministic addresses (REST, gRPC, gossip) for `host_id`.
    fn allocate_host_addrs(&mut self, host_id: &HostId) -> HostAddrs;

    /// Registers and boots a simulated host whose software is created by `factory`.
    fn register_host(&mut self, host_id: &HostId, factory: HostFactory);

    /// Abruptly terminates a running host (`SIGKILL` semantics).
    fn crash_host(&mut self, host_id: &HostId);

    /// Crashes (if running) and restarts a previously registered host.
    fn bounce_host(&mut self, host_id: &HostId);

    /// Registers a simulated client task that drives workload or assertions over the network.
    fn register_client(&mut self, client_name: &str, future: ClientFuture);

    /// Returns a [`TcpConnector`] bound to `host_id`'s simulated network namespace.
    fn connector_for_host(&self, host_id: &HostId) -> Arc<dyn TcpConnector>;

    /// Returns a [`NetListenerResolver`] bound to `host_id`'s simulated network namespace.
    fn listener_resolver_for_host(&self, host_id: &HostId) -> Arc<dyn NetListenerResolver>;

    /// Returns a Chitchat [`ChitchatTransport`] bound to `host_id`'s simulated UDP layer.
    fn chitchat_transport_for_host(&self, host_id: &HostId) -> Box<dyn ChitchatTransport>;

    /// Prevents packets from flowing between `host_a` and `host_b`.
    fn partition(&mut self, host_a: &HostId, host_b: &HostId);

    /// Restores connectivity between `host_a` and `host_b`.
    fn heal(&mut self, host_a: &HostId, host_b: &HostId);

    /// Configures latency and drop probability for traffic between `host_a` and `host_b`.
    fn configure_link(&mut self, host_a: &HostId, host_b: &HostId, link: LinkConfig);

    /// Advances the network simulator by a single tick; returns `true` when all clients finish.
    fn step(&mut self) -> anyhow::Result<bool>;
}

/// Deterministic socket addresses assigned to a simulated Quickwit node.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HostAddrs {
    /// REST API listen/advertise address.
    pub rest_addr: SocketAddr,
    /// Inter-node gRPC listen/advertise address.
    pub grpc_addr: SocketAddr,
    /// Chitchat gossip listen/advertise address.
    pub gossip_addr: SocketAddr,
}

/// All environment dependencies injected into a single Quickwit node at boot time.
pub struct NodeEnvironment {
    /// Deterministic runtime configuration (single-threaded under DST).
    pub runtimes_config: RuntimesConfig,
    /// Object storage resolver (backed by [`crate::FaultyStorageFactory`] in DST).
    pub storage_resolver: StorageResolver,
    /// Metastore resolver (backed by [`crate::FaultyMetastoreFactory`] in DST).
    pub metastore_resolver: MetastoreResolver,
    /// Inbound TCP listener resolver for REST and gRPC servers.
    pub listener_resolver: Arc<dyn NetListenerResolver>,
    /// Outbound TCP connector used by `quickwit_transport::ChannelFactory`.
    pub tcp_connector: Arc<dyn TcpConnector>,
    /// Chitchat gossip transport injected into `start_cluster_service_with_transport`.
    pub chitchat_transport: Box<dyn ChitchatTransport>,
    /// Virtual clock shared across the node's actors and services.
    pub clock: Arc<dyn SimClock>,
    /// Deterministic RNG scoped to this node.
    pub rng: SimRng,
}

impl fmt::Debug for NodeEnvironment {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("NodeEnvironment")
            .field("runtimes_config", &self.runtimes_config)
            .field("storage_resolver", &self.storage_resolver)
            .field("metastore_resolver", &self.metastore_resolver)
            .field("listener_resolver", &self.listener_resolver)
            .field("tcp_connector", &self.tcp_connector)
            .field("clock", &self.clock)
            .field("rng", &self.rng)
            .finish_non_exhaustive()
    }
}

/// Top-level simulation environment shared by [`crate::SimCluster`] and [`crate::Nemesis`].
#[derive(Debug)]
pub struct SimEnv {
    /// Root seed for this run.
    pub seed: SimSeed,
    /// Shared virtual clock.
    pub clock: Arc<dyn SimClock>,
    /// Simulated network backend (for example [`crate::TurmoilNetwork`]).
    pub network: Box<dyn SimNetwork>,
    /// Dynamic controller for object-storage fault injection and I/O counters.
    pub storage_faults: FaultController,
    /// Dynamic controller for metastore fault injection.
    pub metastore_faults: FaultController,
    /// Underlying raw in-memory storage (for oracle ground-truth inspection bypassing faults).
    raw_storage: Arc<RamStorage>,
    /// Shared storage resolver wrapping `raw_storage` with [`crate::FaultyStorage`].
    storage_resolver: StorageResolver,
    /// Shared metastore resolver wrapping a file-backed metastore with [`crate::FaultyMetastore`].
    metastore_resolver: MetastoreResolver,
}

impl SimEnv {
    /// Constructs a [`SimEnv`] with isolated in-memory storage, file-backed metastore,
    /// and derived sub-seeds for fault injection.
    pub fn new(seed: SimSeed, clock: Arc<dyn SimClock>, network: Box<dyn SimNetwork>) -> Self {
        let storage_faults = FaultController::new(seed.derive_sub_seed("storage-faults"));
        let metastore_faults = FaultController::new(seed.derive_sub_seed("metastore-faults"));
        let raw_storage = Arc::new(RamStorage::default());

        let raw_storage_resolver = StorageResolver::builder()
            .register(RamStorageFactory::from_storage(Arc::clone(&raw_storage)))
            .build()
            .expect("raw RAM storage resolver should build");

        let faulty_storage_factory = FaultyStorageFactory::new(
            Box::new(RamStorageFactory::from_storage(Arc::clone(&raw_storage))),
            storage_faults.clone(),
            Arc::clone(&clock),
        );
        let storage_resolver = StorageResolver::builder()
            .register(faulty_storage_factory)
            .build()
            .expect("faulty RAM storage resolver should build");

        // The file-backed metastore uses `raw_storage_resolver` underneath so metastore
        // faults are controlled independently by `metastore_faults` without double-faulting.
        let file_metastore_factory = FileBackedMetastoreFactory::new(raw_storage_resolver);
        let faulty_metastore_factory = FaultyMetastoreFactory::new(
            Box::new(file_metastore_factory),
            metastore_faults.clone(),
            Arc::clone(&clock),
        );
        let metastore_resolver = MetastoreResolver::builder()
            .register(
                faulty_metastore_factory,
                MetastoreConfig::File(Default::default()),
            )
            .build()
            .expect("faulty metastore resolver should build");

        Self {
            seed,
            clock,
            network,
            storage_faults,
            metastore_faults,
            raw_storage,
            storage_resolver,
            metastore_resolver,
        }
    }

    /// Returns the raw underlying [`RamStorage`] for oracle verification bypassing faults.
    pub fn raw_storage(&self) -> &Arc<RamStorage> {
        &self.raw_storage
    }

    /// Returns the shared fault-injecting [`StorageResolver`].
    pub fn storage_resolver(&self) -> StorageResolver {
        self.storage_resolver.clone()
    }

    /// Returns the shared fault-injecting [`MetastoreResolver`].
    pub fn metastore_resolver(&self) -> MetastoreResolver {
        self.metastore_resolver.clone()
    }

    /// Builds a fresh [`NodeEnvironment`] for `host_id` on each boot or restart.
    pub fn build_node_environment(&self, host_id: &HostId) -> NodeEnvironment {
        let node_rng = SimRng::from_seed(self.seed.derive_sub_seed(host_id.as_str()));
        NodeEnvironment {
            runtimes_config: RuntimesConfig {
                num_threads_non_blocking: 1,
                num_threads_blocking: 1,
            },
            storage_resolver: self.storage_resolver.clone(),
            metastore_resolver: self.metastore_resolver.clone(),
            listener_resolver: self.network.listener_resolver_for_host(host_id),
            tcp_connector: self.network.connector_for_host(host_id),
            chitchat_transport: self.network.chitchat_transport_for_host(host_id),
            clock: Arc::clone(&self.clock),
            rng: node_rng,
        }
    }
}
