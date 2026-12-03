// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! TCP socket option helpers shared across servers/clients.

use socket2::{SockRef, TcpKeepalive};
use std::io;
use std::time::Duration;
use tokio::net::TcpStream;

/// Applies TCP socket options (nodelay, keepalive) to a tokio [`TcpStream`].
///
/// See [`set_socket_options`].
pub(crate) fn apply_socket_options(
    stream: TcpStream,
    tcp_nodelay: bool,
    tcp_keepalive: Option<Duration>,
    tcp_keepalive_interval: Option<Duration>,
    tcp_keepalive_retries: Option<u32>,
) -> io::Result<TcpStream> {
    set_socket_options(
        &stream,
        tcp_nodelay,
        tcp_keepalive,
        tcp_keepalive_interval,
        tcp_keepalive_retries,
    )?;
    Ok(stream)
}

/// Sets TCP socket options (nodelay, keepalive) on a tokio [`TcpStream`].
///
/// Keepalive is configured through `socket2`, since tokio does not expose the keepalive
/// interval or retries. The keepalive interval and retries only apply when a keepalive time is
/// set.
pub(crate) fn set_socket_options(
    stream: &TcpStream,
    tcp_nodelay: bool,
    tcp_keepalive: Option<Duration>,
    tcp_keepalive_interval: Option<Duration>,
    tcp_keepalive_retries: Option<u32>,
) -> io::Result<()> {
    stream.set_nodelay(tcp_nodelay)?;

    if let Some(keepalive_time) = tcp_keepalive {
        let mut keepalive = TcpKeepalive::new().with_time(keepalive_time);

        if let Some(interval) = tcp_keepalive_interval {
            keepalive = keepalive.with_interval(interval);
        }

        #[cfg(not(target_os = "windows"))]
        if let Some(retries) = tcp_keepalive_retries {
            keepalive = keepalive.with_retries(retries);
        }

        #[cfg(target_os = "windows")]
        if tcp_keepalive_retries.is_some() {
            otel_arrow_dfe_telemetry::otel_warn!(
                "Socket.KeepaliveRetriesIgnored",
                platform = "windows",
                message = "tcp_keepalive_retries is configured but ignored on Windows: TcpKeepalive::with_retries is not available on this platform"
            );
        }

        SockRef::from(stream).set_tcp_keepalive(&keepalive)?;
    }

    Ok(())
}
