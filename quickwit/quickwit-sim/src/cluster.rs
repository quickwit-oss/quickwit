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

//! Layer 2: [`SimCluster`] and [`SimClusterBuilder`] — clean successor to `ClusterSandbox`.
//!
//! Design goals compared to `ClusterSandbox`:
//! - No OS loopback port juggling (`127.0.0.1:0`): every host gets deterministic addresses from
//!   [`crate::SimNetwork`].
//! - Node boot logic is decoupled via [`NodeSpawner`], keeping `quickwit-sim` independent from
//!   `quickwit-serve` until wired in integration tests.
//! - First-class crash, bounce (crash + restart preserving local WAL/data dir), and network
//!   partition primitives driven synchronously on the simulator thread.

use std::collections::{BTreeMap, HashSet};
use std::fmt;
use std::net::SocketAddr;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use quickwit_common::uri::Uri;
use quickwit_config::NodeConfig;
use quickwit_config::service::QuickwitService;
use quickwit_proto::types::NodeId;
use tempfile::TempDir;

use crate::SimError;
use crate::env::{ClientFuture, HostAddrs, HostFuture, NodeEnvironment, SimEnv};
use crate::faults::{FaultController, FaultProfile};

/// Stable identifier of a simulated Quickwit host inside [`SimCluster`].
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct HostId(String);

impl HostId {
    /// Creates a new [`HostId`].
    pub fn new(name: impl Into<String>) -> Self {
        Self(name.into())
    }

    /// Returns the host name as a string slice.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for HostId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// Lifecycle state of a simulated Quickwit node.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NodeState {
    /// Host is configured in the topology but has not booted yet.
    Stopped,
    /// Host is currently registered and running inside the simulator.
    Running,
    /// Host was abruptly killed (`SIGKILL`); local WAL/data dir persists for bounce.
    Crashed,
}

/// Simulated network link characteristics between two hosts.
#[derive(Clone, Copy, Debug, Default)]
pub struct LinkConfig {
    /// Minimum one-way packet/message delay.
    pub min_latency: Duration,
    /// Maximum one-way packet/message delay.
    pub max_latency: Duration,
    /// Probability in `[0.0, 1.0]` of dropping a message on this link.
    pub drop_rate: f64,
}

/// Declarative specification of a single Quickwit host in a simulated cluster.
#[derive(Clone, Debug)]
pub struct HostSpec {
    /// Unique host identifier (also used as the Quickwit `NodeId`).
    pub host_id: HostId,
    /// Enabled Quickwit services on this node (indexer, searcher, control-plane, etc.).
    pub services: HashSet<QuickwitService>,
    /// Whether to enable the OTLP gRPC endpoint on this node.
    pub enable_otlp: bool,
    /// Whether standalone compactor mode is enabled for this node.
    pub enable_standalone_compactors: bool,
}

impl HostSpec {
    /// Creates a host specification running `services`.
    pub fn new(
        host_id: impl Into<String>,
        services: impl IntoIterator<Item = QuickwitService>,
    ) -> Self {
        Self {
            host_id: HostId::new(host_id),
            services: services.into_iter().collect(),
            enable_otlp: false,
            enable_standalone_compactors: false,
        }
    }

    /// Returns the corresponding Quickwit [`NodeId`].
    pub fn node_id(&self) -> NodeId {
        NodeId::from_str(self.host_id.as_str())
    }
}

/// Callback interface bridging [`SimCluster`] to `quickwit_serve::serve_quickwit_with_transport`.
///
/// Invoked on initial host boot and on every [`SimCluster::bounce_host`] restart so each
/// simulated host boots cleanly inside its own `turmoil` runtime.
pub trait NodeSpawner: Send + Sync + 'static {
    /// Builds the top-level future running a Quickwit node for `node_config` and `node_env`.
    fn build_node_future(&self, node_config: NodeConfig, node_env: NodeEnvironment) -> HostFuture;
}

/// Declarative builder for a [`SimCluster`].
pub struct SimClusterBuilder {
    cluster_id: String,
    hosts: Vec<HostSpec>,
    initial_storage_faults: FaultProfile,
    initial_metastore_faults: FaultProfile,
}

impl SimClusterBuilder {
    /// Starts building a simulated cluster with the given `cluster_id`.
    pub fn new(cluster_id: impl Into<String>) -> Self {
        Self {
            cluster_id: cluster_id.into(),
            hosts: Vec::new(),
            initial_storage_faults: FaultProfile::default(),
            initial_metastore_faults: FaultProfile::default(),
        }
    }

    /// Adds a host running `services` to the cluster topology.
    pub fn add_host(
        mut self,
        host_id: impl Into<String>,
        services: impl IntoIterator<Item = QuickwitService>,
    ) -> Self {
        self.hosts.push(HostSpec::new(host_id, services));
        self
    }

    /// Adds a fully customized [`HostSpec`] to the cluster topology.
    pub fn add_host_spec(mut self, host_spec: HostSpec) -> Self {
        self.hosts.push(host_spec);
        self
    }

    /// Sets the initial [`FaultProfile`] for simulated object storage.
    pub fn with_storage_faults(mut self, profile: FaultProfile) -> Self {
        self.initial_storage_faults = profile;
        self
    }

    /// Sets the initial [`FaultProfile`] for the simulated metastore.
    pub fn with_metastore_faults(mut self, profile: FaultProfile) -> Self {
        self.initial_metastore_faults = profile;
        self
    }

    /// Materializes the [`SimCluster`] topology without booting nodes yet.
    pub fn build(self, mut env: SimEnv, spawner: Arc<dyn NodeSpawner>) -> SimCluster {
        env.storage_faults.set_profile(self.initial_storage_faults);
        env.metastore_faults
            .set_profile(self.initial_metastore_faults);

        let data_root_dir = tempfile::tempdir().expect("sim temp data dir should be created");
        let mut hosts = BTreeMap::new();
        for spec in self.hosts {
            let addrs = env.network.allocate_host_addrs(&spec.host_id);
            let host_id = spec.host_id.clone();
            hosts.insert(
                host_id,
                ManagedHost {
                    spec,
                    addrs,
                    state: NodeState::Stopped,
                    registered: false,
                },
            );
        }

        SimCluster {
            cluster_id: self.cluster_id,
            data_root_dir,
            env,
            spawner,
            hosts,
        }
    }
}

struct ManagedHost {
    spec: HostSpec,
    addrs: HostAddrs,
    state: NodeState,
    registered: bool,
}

/// Orchestrates simulated Quickwit nodes, network partitions, and backend faults.
///
/// Uses `BTreeMap` for host storage so iteration order is always deterministic.
pub struct SimCluster {
    cluster_id: String,
    data_root_dir: TempDir,
    env: SimEnv,
    spawner: Arc<dyn NodeSpawner>,
    hosts: BTreeMap<HostId, ManagedHost>,
}

impl SimCluster {
    /// Returns the cluster identifier.
    pub fn cluster_id(&self) -> &str {
        &self.cluster_id
    }

    /// Returns a reference to the underlying [`SimEnv`].
    pub fn env(&self) -> &SimEnv {
        &self.env
    }

    /// Returns all host IDs in deterministic sorted order.
    pub fn host_ids(&self) -> Vec<HostId> {
        self.hosts.keys().cloned().collect()
    }

    /// Returns the current [`NodeState`] of `host_id`.
    pub fn host_state(&self, host_id: &HostId) -> Result<NodeState, SimError> {
        self.hosts
            .get(host_id)
            .map(|managed| managed.state)
            .ok_or_else(|| SimError::UnknownHost(host_id.clone()))
    }

    /// Returns the deterministic network addresses assigned to `host_id`.
    pub fn host_addrs(&self, host_id: &HostId) -> Result<HostAddrs, SimError> {
        self.hosts
            .get(host_id)
            .map(|managed| managed.addrs)
            .ok_or_else(|| SimError::UnknownHost(host_id.clone()))
    }

    /// Returns the shared [`FaultController`] for simulated object storage.
    pub fn storage_faults(&self) -> &FaultController {
        &self.env.storage_faults
    }

    /// Returns the shared [`FaultController`] for the simulated metastore.
    pub fn metastore_faults(&self) -> &FaultController {
        &self.env.metastore_faults
    }

    /// Registers a simulated client task (for example an HTTP/gRPC workload driver).
    pub fn register_client(&mut self, client_name: &str, future: ClientFuture) {
        self.env.network.register_client(client_name, future);
    }

    /// Boots all currently stopped hosts in deterministic order.
    pub fn boot_all(&mut self) -> Result<(), SimError> {
        let host_ids = self.host_ids();
        for host_id in host_ids {
            self.boot_host(&host_id)?;
        }
        Ok(())
    }

    /// Boots a stopped or crashed host inside the simulator.
    pub fn boot_host(&mut self, host_id: &HostId) -> Result<(), SimError> {
        let current_state = self.host_state(host_id)?;
        if current_state == NodeState::Running {
            return Err(SimError::InvalidLifecycleTransition {
                host: host_id.clone(),
                reason: "host is already running".to_string(),
            });
        }
        let already_registered = self
            .hosts
            .get(host_id)
            .ok_or_else(|| SimError::UnknownHost(host_id.clone()))?
            .registered;

        if already_registered {
            self.env.network.bounce_host(host_id);
        } else {
            let node_config = self.build_node_config(host_id)?;
            let spawner = Arc::clone(&self.spawner);
            let storage_resolver = self.env.storage_resolver();
            let metastore_resolver = self.env.metastore_resolver();
            let listener_resolver = self.env.network.listener_resolver_for_host(host_id);
            let tcp_connector = self.env.network.connector_for_host(host_id);
            let clock = Arc::clone(&self.env.clock);
            let seed = self.env.seed;
            let host_id_clone = host_id.clone();

            self.env.network.register_host(
                host_id,
                Box::new(move || {
                    let node_env = NodeEnvironment {
                        runtimes_config: quickwit_common::runtimes::RuntimesConfig {
                            num_threads_non_blocking: 1,
                            num_threads_blocking: 1,
                        },
                        storage_resolver: storage_resolver.clone(),
                        metastore_resolver: metastore_resolver.clone(),
                        listener_resolver: Arc::clone(&listener_resolver),
                        tcp_connector: Arc::clone(&tcp_connector),
                        chitchat_transport: Box::new(crate::TurmoilChitchatTransport),
                        clock: Arc::clone(&clock),
                        rng: crate::SimRng::from_seed(seed.derive_sub_seed(host_id_clone.as_str())),
                    };
                    spawner.build_node_future(node_config.clone(), node_env)
                }),
            );
        }

        if let Some(managed) = self.hosts.get_mut(host_id) {
            managed.registered = true;
            managed.state = NodeState::Running;
        }
        Ok(())
    }

    /// Abruptly kills a running host (`SIGKILL` semantics), keeping its local data directory.
    pub fn crash_host(&mut self, host_id: &HostId) -> Result<(), SimError> {
        let current_state = self.host_state(host_id)?;
        if current_state != NodeState::Running {
            return Err(SimError::InvalidLifecycleTransition {
                host: host_id.clone(),
                reason: format!("cannot crash host in state {current_state:?}"),
            });
        }
        self.env.network.crash_host(host_id);
        if let Some(managed) = self.hosts.get_mut(host_id) {
            managed.state = NodeState::Crashed;
        }
        Ok(())
    }

    /// Crashes `host_id` and immediately restarts it against the same local data directory.
    pub fn bounce_host(&mut self, host_id: &HostId) -> Result<(), SimError> {
        let current_state = self.host_state(host_id)?;
        if current_state == NodeState::Stopped {
            return Err(SimError::InvalidLifecycleTransition {
                host: host_id.clone(),
                reason: "cannot bounce a host that has never booted".to_string(),
            });
        }
        self.env.network.bounce_host(host_id);
        if let Some(managed) = self.hosts.get_mut(host_id) {
            managed.state = NodeState::Running;
        }
        Ok(())
    }

    /// Drops all network traffic between `host_a` and `host_b`.
    pub fn partition(&mut self, host_a: &HostId, host_b: &HostId) -> Result<(), SimError> {
        self.ensure_host_exists(host_a)?;
        self.ensure_host_exists(host_b)?;
        self.env.network.partition(host_a, host_b);
        Ok(())
    }

    /// Restores network traffic between `host_a` and `host_b`.
    pub fn heal(&mut self, host_a: &HostId, host_b: &HostId) -> Result<(), SimError> {
        self.ensure_host_exists(host_a)?;
        self.ensure_host_exists(host_b)?;
        self.env.network.heal(host_a, host_b);
        Ok(())
    }

    /// Restores connectivity between every pair of hosts and clears backend outages.
    pub fn heal_all(&mut self) {
        let host_ids = self.host_ids();
        for (i, host_a) in host_ids.iter().enumerate() {
            for host_b in host_ids.iter().skip(i + 1) {
                self.env.network.heal(host_a, host_b);
            }
        }
        self.env.storage_faults.set_unavailable(false);
        self.env.metastore_faults.set_unavailable(false);
    }

    /// Sets simulated latency and packet drop rate on the link between `host_a` and `host_b`.
    pub fn configure_link(
        &mut self,
        host_a: &HostId,
        host_b: &HostId,
        link: LinkConfig,
    ) -> Result<(), SimError> {
        self.ensure_host_exists(host_a)?;
        self.ensure_host_exists(host_b)?;
        self.env.network.configure_link(host_a, host_b, link);
        Ok(())
    }

    /// Advances the underlying network simulator by one tick; returns `true` when all clients
    /// finish.
    pub fn step_network(&mut self) -> Result<bool, SimError> {
        self.env.network.step().map_err(SimError::Other)
    }

    /// Steps the simulator until all registered client futures complete.
    pub fn run_until_clients_complete(&mut self) -> Result<u64, SimError> {
        let mut ticks = 0u64;
        loop {
            ticks += 1;
            if self.step_network()? {
                return Ok(ticks);
            }
        }
    }

    fn build_node_config(&self, host_id: &HostId) -> Result<NodeConfig, SimError> {
        let managed = self
            .hosts
            .get(host_id)
            .ok_or_else(|| SimError::UnknownHost(host_id.clone()))?;
        let addrs = managed.addrs;
        let mut config =
            NodeConfig::for_test_from_ports(addrs.rest_addr.port(), addrs.grpc_addr.port());
        config.cluster_id = self.cluster_id.clone();
        config.node_id = managed.spec.node_id();
        let unspecified_ip = std::net::IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED);
        config.rest_config.listen_addr = SocketAddr::new(unspecified_ip, addrs.rest_addr.port());
        config.grpc_listen_addr = SocketAddr::new(unspecified_ip, addrs.grpc_addr.port());
        config.grpc_advertise_addr = addrs.grpc_addr;
        config.gossip_listen_addr = SocketAddr::new(unspecified_ip, addrs.gossip_addr.port());
        config.gossip_advertise_addr = addrs.gossip_addr;
        config.gossip_interval = Duration::from_millis(50);
        config.enabled_services = managed.spec.services.clone();
        config.indexer_config.enable_otlp_endpoint = managed.spec.enable_otlp;
        config.enable_standalone_compactors = managed.spec.enable_standalone_compactors;
        config.data_dir_path = self.data_root_dir.path().join(host_id.as_str());
        config.metastore_uri = Uri::from_str(&format!("ram:///{}/metastore", self.cluster_id))
            .map_err(SimError::Other)?;
        config.default_index_root_uri =
            Uri::from_str(&format!("ram:///{}/indexes", self.cluster_id))
                .map_err(SimError::Other)?;
        config.peer_seeds = self
            .hosts
            .iter()
            .filter(|(other_id, _)| *other_id != host_id)
            .map(|(_, other)| other.addrs.gossip_addr.to_string())
            .collect();
        Ok(config)
    }

    fn ensure_host_exists(&self, host_id: &HostId) -> Result<(), SimError> {
        if !self.hosts.contains_key(host_id) {
            return Err(SimError::UnknownHost(host_id.clone()));
        }
        Ok(())
    }
}
