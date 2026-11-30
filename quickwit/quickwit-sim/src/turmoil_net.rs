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

//! `turmoil`-backed [`SimNetwork`] provider, TCP connector/listener, and Chitchat UDP transport.
//!
//! Hidden contract:
//! - [`TurmoilTcpConnector`], [`TurmoilListenerResolver`], and [`TurmoilChitchatTransport`] must
//!   only be awaited from tasks running inside a `turmoil` host or client runtime.
//! - Pass `actor_runtime_handle_opt: Some(tokio::runtime::Handle::current())` inside
//!   `ServeTransport` when booting Quickwit nodes in `turmoil` so all actors stay inside their
//!   host's Tokio runtime.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex as StdMutex};
use std::time::Duration;
use std::{fmt, io};

use anyhow::Context;
use async_trait::async_trait;
use chitchat::ChitchatEnvelope;
use chitchat::transport::{RecvOutcome, SendOutcome, Socket, Transport};
use quickwit_transport::{BoxedNetStream, NetListener, NetListenerResolver, TcpConnector};
use tokio::sync::Mutex;
use tracing::warn;

use crate::cluster::{HostId, LinkConfig};
use crate::env::{ClientFuture, HostAddrs, HostFactory, SimNetwork, SimSeed};

const SIM_REST_PORT: u16 = 7280;
const SIM_GRPC_PORT: u16 = 7281;
const SIM_GOSSIP_PORT: u16 = 7282;

/// Maximum in-flight envelopes retained before evicting stale entries dropped by simulated UDP.
const MAX_INFLIGHT_ENVELOPES: usize = 8192;

/// Side-table storing `ChitchatEnvelope` values while their 8-byte ticket IDs travel over
/// real `turmoil::net::UdpSocket` datagrams. This preserves full `turmoil` latency, drop,
/// partition, and crash semantics without requiring `chitchat` to expose its `pub(crate)`
/// wire serializer.
static INFLIGHT_ENVELOPES: LazyLock<StdMutex<HashMap<u64, ChitchatEnvelope>>> =
    LazyLock::new(|| StdMutex::new(HashMap::new()));
static NEXT_ENVELOPE_ID: AtomicU64 = AtomicU64::new(1);

/// Tuning parameters for [`TurmoilNetwork`].
#[derive(Clone, Debug)]
pub struct TurmoilNetworkConfig {
    /// Maximum virtual time the simulation is allowed to run before timing out.
    pub simulation_duration: Duration,
    /// Simulated time advanced per `sim.step()` tick.
    pub tick_duration: Duration,
    /// Minimum baseline one-way message latency across links.
    pub min_message_latency: Duration,
    /// Maximum baseline one-way message latency across links.
    pub max_message_latency: Duration,
}

impl Default for TurmoilNetworkConfig {
    fn default() -> Self {
        Self {
            simulation_duration: Duration::from_secs(300),
            tick_duration: Duration::from_millis(10),
            min_message_latency: Duration::from_millis(1),
            max_message_latency: Duration::from_millis(5),
        }
    }
}

/// Outbound TCP connector dialing peers over `turmoil::net::TcpStream`.
#[derive(Clone, Copy, Debug, Default)]
pub struct TurmoilTcpConnector;

#[async_trait]
impl TcpConnector for TurmoilTcpConnector {
    async fn connect(&self, peer_addr: SocketAddr) -> io::Result<BoxedNetStream> {
        let stream = turmoil::net::TcpStream::connect(peer_addr).await?;
        let _ = stream.set_nodelay(true);
        Ok(BoxedNetStream::new(stream))
    }
}

/// Inbound TCP listener wrapping `turmoil::net::TcpListener`.
pub struct TurmoilTcpListener {
    local_addr: SocketAddr,
    listener: Mutex<turmoil::net::TcpListener>,
}

#[async_trait]
impl NetListener for TurmoilTcpListener {
    fn local_addr(&self) -> io::Result<SocketAddr> {
        Ok(self.local_addr)
    }

    async fn accept(&self) -> io::Result<(BoxedNetStream, SocketAddr)> {
        let guard = self.listener.lock().await;
        let (stream, remote_addr) = guard.accept().await?;
        let _ = stream.set_nodelay(true);
        Ok((BoxedNetStream::new(stream), remote_addr))
    }
}

/// [`NetListenerResolver`] that binds simulated listeners via `turmoil::net::TcpListener`.
#[derive(Clone, Copy, Debug, Default)]
pub struct TurmoilListenerResolver;

#[async_trait]
impl NetListenerResolver for TurmoilListenerResolver {
    async fn resolve(&self, bind_addr: SocketAddr) -> anyhow::Result<Box<dyn NetListener>> {
        let listener = turmoil::net::TcpListener::bind(bind_addr)
            .await
            .with_context(|| format!("failed to bind turmoil TCP listener on {bind_addr}"))?;
        let local_addr = listener.local_addr()?;
        Ok(Box::new(TurmoilTcpListener {
            local_addr,
            listener: Mutex::new(listener),
        }))
    }
}

/// Chitchat gossip [`Transport`] backed by `turmoil::net::UdpSocket`.
#[derive(Clone, Copy, Debug, Default)]
pub struct TurmoilChitchatTransport;

#[async_trait]
impl Transport for TurmoilChitchatTransport {
    async fn open(&self, listen_addr: SocketAddr) -> anyhow::Result<Box<dyn Socket>> {
        let socket = turmoil::net::UdpSocket::bind(listen_addr)
            .await
            .with_context(|| format!("failed to bind turmoil UDP socket on {listen_addr}"))?;
        Ok(Box::new(TurmoilChitchatSocket { socket }))
    }
}

struct TurmoilChitchatSocket {
    socket: turmoil::net::UdpSocket,
}

#[async_trait]
impl Socket for TurmoilChitchatSocket {
    fn local_addr(&self) -> anyhow::Result<SocketAddr> {
        self.socket
            .local_addr()
            .context("failed to read turmoil UDP local address")
    }

    async fn send(
        &mut self,
        to_addr: SocketAddr,
        envelope: ChitchatEnvelope,
    ) -> anyhow::Result<SendOutcome> {
        let ticket_id = NEXT_ENVELOPE_ID.fetch_add(1, Ordering::Relaxed);
        {
            let mut inflight = INFLIGHT_ENVELOPES
                .lock()
                .expect("inflight envelope table lock poisoned");
            if inflight.len() >= MAX_INFLIGHT_ENVELOPES {
                let eviction_cutoff = ticket_id.saturating_sub(MAX_INFLIGHT_ENVELOPES as u64 / 2);
                inflight.retain(|stored_id, _| *stored_id >= eviction_cutoff);
            }
            inflight.insert(ticket_id, envelope);
        }
        let ticket_bytes = ticket_id.to_le_bytes();
        let num_bytes_sent = self
            .socket
            .send_to(&ticket_bytes, to_addr)
            .await
            .with_context(|| format!("failed to send Chitchat UDP datagram to {to_addr}"))?;
        Ok(SendOutcome { num_bytes_sent })
    }

    async fn recv(&mut self) -> anyhow::Result<RecvOutcome> {
        let mut ticket_buf = [0u8; 8];
        loop {
            let (num_bytes_received, from_addr) = self
                .socket
                .recv_from(&mut ticket_buf)
                .await
                .context("failed to receive Chitchat UDP datagram")?;
            if num_bytes_received != 8 {
                warn!(
                    payload_len = num_bytes_received,
                    from = %from_addr,
                    "ignoring unexpected simulated Chitchat datagram size"
                );
                continue;
            }
            let ticket_id = u64::from_le_bytes(ticket_buf);
            let envelope_opt = INFLIGHT_ENVELOPES
                .lock()
                .expect("inflight envelope table lock poisoned")
                .remove(&ticket_id);
            if let Some(envelope) = envelope_opt {
                return Ok(RecvOutcome {
                    from_addr,
                    envelope,
                    num_bytes_received,
                });
            }
        }
    }
}

/// [`SimNetwork`] implementation owning a seeded `turmoil::Sim<'static>`.
pub struct TurmoilNetwork {
    sim: turmoil::Sim<'static>,
}

impl fmt::Debug for TurmoilNetwork {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TurmoilNetwork")
            .field("elapsed", &self.sim.elapsed())
            .finish()
    }
}

impl TurmoilNetwork {
    /// Creates a deterministic [`TurmoilNetwork`] seeded with `seed`.
    pub fn new(seed: SimSeed, config: TurmoilNetworkConfig) -> Self {
        let mut builder = turmoil::Builder::new();
        builder
            .rng_seed(seed.0)
            .simulation_duration(config.simulation_duration)
            .tick_duration(config.tick_duration)
            .min_message_latency(config.min_message_latency)
            .max_message_latency(config.max_message_latency);
        Self {
            sim: builder.build(),
        }
    }

    /// Returns elapsed simulated virtual time.
    pub fn elapsed(&self) -> Duration {
        self.sim.elapsed()
    }
}

impl SimNetwork for TurmoilNetwork {
    fn allocate_host_addrs(&mut self, host_id: &HostId) -> HostAddrs {
        let ip_addr = self.sim.lookup(host_id.as_str());
        HostAddrs {
            rest_addr: SocketAddr::new(ip_addr, SIM_REST_PORT),
            grpc_addr: SocketAddr::new(ip_addr, SIM_GRPC_PORT),
            gossip_addr: SocketAddr::new(ip_addr, SIM_GOSSIP_PORT),
        }
    }

    fn register_host(&mut self, host_id: &HostId, factory: HostFactory) {
        self.sim.host(host_id.as_str(), move || {
            let fut = factory();
            async move { fut.await.map_err(|err| anyhow::anyhow!("{err:#}").into()) }
        });
    }

    fn crash_host(&mut self, host_id: &HostId) {
        self.sim.crash(host_id.as_str());
    }

    fn bounce_host(&mut self, host_id: &HostId) {
        self.sim.bounce(host_id.as_str());
    }

    fn register_client(&mut self, client_name: &str, future: ClientFuture) {
        self.sim.client(client_name, async move {
            future.await.map_err(|err| err.into())
        });
    }

    fn connector_for_host(&self, _host_id: &HostId) -> Arc<dyn TcpConnector> {
        Arc::new(TurmoilTcpConnector)
    }

    fn listener_resolver_for_host(&self, _host_id: &HostId) -> Arc<dyn NetListenerResolver> {
        Arc::new(TurmoilListenerResolver)
    }

    fn chitchat_transport_for_host(&self, _host_id: &HostId) -> Box<dyn Transport> {
        Box::new(TurmoilChitchatTransport)
    }

    fn partition(&mut self, host_a: &HostId, host_b: &HostId) {
        self.sim.partition(host_a.as_str(), host_b.as_str());
    }

    fn heal(&mut self, host_a: &HostId, host_b: &HostId) {
        self.sim.repair(host_a.as_str(), host_b.as_str());
    }

    fn configure_link(&mut self, host_a: &HostId, host_b: &HostId, link: LinkConfig) {
        self.sim
            .set_link_latency(host_a.as_str(), host_b.as_str(), link.min_latency);
        self.sim
            .set_link_max_message_latency(host_a.as_str(), host_b.as_str(), link.max_latency);
        self.sim
            .set_link_fail_rate(host_a.as_str(), host_b.as_str(), link.drop_rate);
    }

    fn step(&mut self) -> anyhow::Result<bool> {
        self.sim
            .step()
            .map_err(|err| anyhow::anyhow!("turmoil simulation step failed: {err}"))
    }
}
