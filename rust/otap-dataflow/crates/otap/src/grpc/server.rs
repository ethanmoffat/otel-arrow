// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Shared Tonic server tuning and connection metadata.

use super::settings::GrpcServerSettings;
use ::http::Extensions;
use futures::Stream;
use otel_arrow_dfe_engine::tcp_acceptor::{AcceptedTcpStream, TcpAcceptor};
use socket2::{SockRef, TcpKeepalive};
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tonic::transport::Server;
use tonic::transport::server::{Connected, TcpConnectInfo, TlsConnectInfo};

/// Extracts a peer address from plaintext or TLS Tonic connection information.
///
/// Returns `None` for transports without TCP connection information.
#[must_use]
pub fn peer_addr_from_extensions(extensions: &Extensions) -> Option<SocketAddr> {
    extensions
        .get::<TcpConnectInfo>()
        .and_then(|info| info.remote_addr())
        .or_else(|| {
            extensions
                .get::<TlsConnectInfo<TcpConnectInfo>>()
                .and_then(|info| info.get_ref().remote_addr())
        })
}

/// Applies transport concurrency, load shedding, HTTP/2 windows, keepalive, and timeout.
///
/// The caller configures stream limits, message sizes, compression, and TLS.
pub fn apply_server_tuning<L>(builder: Server<L>, config: &GrpcServerSettings) -> Server<L> {
    let transport_limit = config
        .transport_concurrency_limit
        .filter(|&limit| limit != 0)
        .unwrap_or(config.max_concurrent_requests)
        .max(1);

    let mut builder = builder
        .concurrency_limit_per_connection(transport_limit)
        .load_shed(config.load_shed)
        .initial_stream_window_size(config.initial_stream_window_size)
        .initial_connection_window_size(config.initial_connection_window_size)
        .max_frame_size(config.max_frame_size)
        .http2_adaptive_window(Some(config.http2_adaptive_window))
        .http2_keepalive_interval(config.http2_keepalive_interval)
        .http2_keepalive_timeout(config.http2_keepalive_timeout);

    if let Some(timeout) = config.timeout {
        builder = builder.timeout(timeout);
    }

    builder
}

/// Incoming connections from a [`TcpAcceptor`], for tonic's `serve_with_incoming_shutdown`.
///
/// Applies `TCP_NODELAY` and TCP keepalive to each accepted connection the same way tonic's
/// `TcpIncoming` does. Build it with
/// [`GrpcServerSettings::build_acceptor_incoming`].
#[derive(Debug)]
pub struct AcceptorIncoming {
    acceptor: TcpAcceptor,
    nodelay: Option<bool>,
    keepalive: Option<TcpKeepalive>,
}

impl AcceptorIncoming {
    pub(crate) fn new(
        acceptor: TcpAcceptor,
        nodelay: Option<bool>,
        keepalive_time: Option<Duration>,
        keepalive_interval: Option<Duration>,
        keepalive_retries: Option<u32>,
    ) -> Self {
        Self {
            acceptor,
            nodelay,
            keepalive: make_keepalive(keepalive_time, keepalive_interval, keepalive_retries),
        }
    }

    /// Returns the address the acceptor is bound to.
    ///
    /// # Errors
    ///
    /// Returns an error if the address of a per-core listener cannot be read.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.acceptor.local_addr()
    }
}

impl Stream for AcceptorIncoming {
    type Item = io::Result<AcceptedConnection>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        this.acceptor.poll_accept(cx).map(|accepted| {
            Some(accepted.map(|(stream, _)| {
                set_accepted_socket_options(&stream, this.nodelay, this.keepalive.as_ref());
                AcceptedConnection(stream)
            }))
        })
    }
}

/// A connection yielded by [`AcceptorIncoming`].
///
/// Provides tonic with the same [`TcpConnectInfo`] as a plain TCP stream, so
/// [`peer_addr_from_extensions`] works unchanged.
#[derive(Debug)]
pub struct AcceptedConnection(AcceptedTcpStream);

impl AcceptedConnection {
    /// Returns the accepted stream.
    #[must_use]
    pub fn into_inner(self) -> AcceptedTcpStream {
        self.0
    }
}

impl Connected for AcceptedConnection {
    type ConnectInfo = TcpConnectInfo;

    fn connect_info(&self) -> Self::ConnectInfo {
        TcpConnectInfo {
            local_addr: self.0.local_addr().ok(),
            remote_addr: self.0.peer_addr().ok(),
        }
    }
}

impl AsyncRead for AcceptedConnection {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().0).poll_read(cx, buf)
    }
}

impl AsyncWrite for AcceptedConnection {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().0).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().0).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.0.is_write_vectored()
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().0).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().0).poll_shutdown(cx)
    }
}

/// Matches tonic's `TcpIncoming`: a failure is logged and the connection is still served.
fn set_accepted_socket_options(
    stream: &AcceptedTcpStream,
    nodelay: Option<bool>,
    keepalive: Option<&TcpKeepalive>,
) {
    if let Some(nodelay) = nodelay
        && let Err(error) = stream.set_nodelay(nodelay)
    {
        otel_arrow_dfe_telemetry::otel_warn!(
            "grpc.server.set_nodelay_failed",
            error = error.to_string(),
        );
    }
    if let Some(keepalive) = keepalive
        && let Err(error) = SockRef::from(stream.get_ref()).set_tcp_keepalive(keepalive)
    {
        otel_arrow_dfe_telemetry::otel_warn!(
            "grpc.server.set_keepalive_failed",
            error = error.to_string(),
        );
    }
}

/// Matches tonic's `TcpIncoming`: keepalive is enabled when any of its settings is present.
fn make_keepalive(
    time: Option<Duration>,
    interval: Option<Duration>,
    retries: Option<u32>,
) -> Option<TcpKeepalive> {
    let mut keepalive = TcpKeepalive::new();
    let mut enabled = false;
    if let Some(time) = time {
        keepalive = keepalive.with_time(time);
        enabled = true;
    }
    if let Some(interval) = interval {
        keepalive = keepalive.with_interval(interval);
        enabled = true;
    }
    #[cfg(not(windows))]
    if let Some(retries) = retries {
        keepalive = keepalive.with_retries(retries);
        enabled = true;
    }
    #[cfg(windows)]
    let _ = retries;
    enabled.then_some(keepalive)
}
