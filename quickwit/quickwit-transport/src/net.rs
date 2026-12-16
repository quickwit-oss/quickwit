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

//! Pluggable TCP stream and listener traits used by gRPC and REST transports.
//!
//! In production, these wrap `tokio::net::TcpStream` and `tokio::net::TcpListener`.
//! In Deterministic Simulation Testing (for example `quickwit-sim` with `turmoil`),
//! they allow simulated streams and listeners to plug directly into `ChannelFactory`,
//! `quickwit-serve`, and `accept_tls_incoming`.

use std::net::SocketAddr;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;
use std::{fmt, io};

use async_trait::async_trait;
use futures_util::Stream;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpListener;
use tonic::transport::server::Connected;
use tracing::warn;

const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_secs(1);

/// Bidirectional async byte stream accepted by Quickwit's gRPC and REST servers.
pub trait NetStream: AsyncRead + AsyncWrite + Unpin + Send + 'static {}

impl<StreamType> NetStream for StreamType where StreamType: AsyncRead + AsyncWrite + Unpin + Send + 'static
{}

/// Type-erased [`NetStream`] implementing [`AsyncRead`], [`AsyncWrite`], and
/// Tonic's [`Connected`] marker trait.
pub struct BoxedNetStream {
    inner: Box<dyn NetStream>,
}

impl BoxedNetStream {
    /// Boxes any stream implementing [`NetStream`].
    pub fn new(stream: impl NetStream) -> Self {
        Self {
            inner: Box::new(stream),
        }
    }
}

impl AsyncRead for BoxedNetStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.inner).poll_read(cx, buf)
    }
}

impl AsyncWrite for BoxedNetStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut *self.inner).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.inner).poll_shutdown(cx)
    }
}

impl Connected for BoxedNetStream {
    type ConnectInfo = ();

    fn connect_info(&self) -> Self::ConnectInfo {}
}

/// Outbound TCP connector plugged into [`crate::ChannelFactory`].
#[async_trait]
pub trait TcpConnector: fmt::Debug + Send + Sync + 'static {
    /// Opens an outbound connection to `peer_addr`.
    async fn connect(&self, peer_addr: SocketAddr) -> io::Result<BoxedNetStream>;
}

/// Inbound TCP listener abstraction generalizing [`tokio::net::TcpListener`].
#[async_trait]
pub trait NetListener: Send + Sync + 'static {
    /// Returns the bound local address of this listener.
    fn local_addr(&self) -> io::Result<SocketAddr>;

    /// Accepts the next inbound connection and returns the stream and remote peer address.
    async fn accept(&self) -> io::Result<(BoxedNetStream, SocketAddr)>;
}

#[async_trait]
impl NetListener for TcpListener {
    fn local_addr(&self) -> io::Result<SocketAddr> {
        TcpListener::local_addr(self)
    }

    async fn accept(&self) -> io::Result<(BoxedNetStream, SocketAddr)> {
        let (tcp_stream, remote_addr) = TcpListener::accept(self).await?;
        let _ = tcp_stream.set_nodelay(true);
        Ok((BoxedNetStream::new(tcp_stream), remote_addr))
    }
}

/// Resolves a bind address into a [`NetListener`] (generalizing `TcpListenerResolver`).
#[async_trait]
pub trait NetListenerResolver: fmt::Debug + Send + Sync + 'static {
    /// Binds or retrieves a listener for `bind_addr`.
    async fn resolve(&self, bind_addr: SocketAddr) -> anyhow::Result<Box<dyn NetListener>>;
}

fn is_connection_error(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::ConnectionRefused
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::ConnectionReset
    )
}

/// Adapts a [`NetListener`] into a boxed `Stream` of accepted [`BoxedNetStream`]s suitable
/// for both Tonic (`serve_with_incoming_shutdown`) and Hyper/Warp servers.
///
/// Mirrors Tonic's `TcpIncoming` backoff behavior: per-connection errors (`ConnectionReset`,
/// `ConnectionAborted`, `ConnectionRefused`) are surfaced immediately, while resource-exhaustion
/// errors (such as `EMFILE` / `ENFILE`) sleep briefly before yielding so accept loops cannot spin
/// at 100% CPU.
pub fn listener_incoming(
    listener: Box<dyn NetListener>,
) -> Pin<Box<dyn Stream<Item = io::Result<BoxedNetStream>> + Send>> {
    Box::pin(futures_util::stream::unfold(
        listener,
        |listener: Box<dyn NetListener>| async move {
            let accept_res = listener.accept().await.map(|(stream, _remote_addr)| stream);
            if let Err(ref accept_err) = accept_res
                && !is_connection_error(accept_err)
            {
                warn!(
                    error = %accept_err,
                    backoff = ?ACCEPT_ERROR_BACKOFF,
                    "listener accept failed; backing off before retrying"
                );
                tokio::time::sleep(ACCEPT_ERROR_BACKOFF).await;
            }
            Some((accept_res, listener))
        },
    ))
}
