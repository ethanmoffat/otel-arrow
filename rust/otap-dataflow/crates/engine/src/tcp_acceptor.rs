// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! TCP connection distribution across pipeline cores.
//!
//! Every core that runs a receiver asks for its own [`TcpAcceptor`] on the
//! receiver's listen address. How new connections reach those cores depends on
//! the platform, and the choice is made in one place,
//! [`TcpDistribution::for_current_platform`]:
//!
//! - [`TcpDistribution::ReusePort`]: each core binds its own listener with
//!   `SO_REUSEPORT` and the kernel spreads new connections across them. Linux
//!   and the other Unix platforms use this.
//! - [`TcpDistribution::Acceptor`]: the first core that asks for an address
//!   binds the only listener for it, and a dedicated acceptor thread accepts
//!   connections and hands each one to a registered core through a bounded
//!   per-core queue. The acceptor detaches each socket from its own reactor
//!   before the handoff and the core attaches it to its own runtime. Windows
//!   uses this because it has no socket option that balances connections across
//!   listeners bound to the same port.
//!
//! The acceptor picks a core with a [`TcpBalancing`] policy. When the chosen
//! core's queue is full it tries the next one; when every queue is full it
//! stops accepting, and the kernel backlog holds new connections until a core
//! takes one. A core deregisters when its [`TcpAcceptor`] is dropped:
//! connections still queued for it go to the remaining cores, or are closed
//! when none remain, and the listening socket closes once the last core has
//! deregistered. A core that registers the same address before that happens
//! (for example a replacement pipeline instance) keeps the listener open.
//! Connections already accepted by a core are not affected by any of this.
//!
//! The acceptor is the one place where cores share state for networking: one
//! listening socket feeds several core runtimes. The per-address state sits
//! behind a mutex that the acceptor thread takes once per connection handed off
//! and cores take only when they register or deregister. Active connection
//! counts are atomics because a connection closes on its own core while the
//! acceptor reads the count.

use futures_core::Stream;
use otel_arrow_dfe_telemetry::otel_warn;
use parking_lot::Mutex;
use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::runtime::Runtime;
use tokio::sync::{Notify, mpsc};

/// Listen backlog for engine-created TCP listeners.
const LISTEN_BACKLOG: i32 = 8192;

/// Connections that can wait in one core's queue before the acceptor tries
/// another core.
const DEFAULT_QUEUE_CAPACITY: usize = 64;

/// Pause after an accept error that is not specific to one connection (for
/// example running out of file descriptors), so the acceptor does not spin.
const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_millis(100);

/// How connections to one listen address reach the cores that serve it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TcpDistribution {
    /// Each core binds its own listener with `SO_REUSEPORT` and the kernel
    /// distributes new connections.
    ReusePort,
    /// One listener per address; an acceptor thread hands each connection to
    /// a registered core.
    Acceptor,
}

impl TcpDistribution {
    /// Returns the distribution this platform uses.
    #[must_use]
    pub const fn for_current_platform() -> Self {
        if cfg!(windows) {
            Self::Acceptor
        } else {
            Self::ReusePort
        }
    }
}

/// How the acceptor picks a core for a new connection.
///
/// Only used by [`TcpDistribution::Acceptor`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum TcpBalancing {
    /// The core with the fewest open connections, counting connections queued
    /// for it. Ties go round-robin.
    #[default]
    LeastActive,
    /// Each core in turn, regardless of how many connections it has open.
    RoundRobin,
}

/// Engine-owned registry of TCP acceptors, shared by every pipeline the
/// controller runs.
///
/// Receivers do not use this directly: they call `tcp_acceptor` on their
/// effect handler, which reaches the controller's registry through the
/// pipeline context.
#[derive(Clone)]
pub struct TcpAcceptorRegistry {
    inner: Arc<RegistryInner>,
}

struct RegistryInner {
    distribution: TcpDistribution,
    balancing: TcpBalancing,
    queue_capacity: usize,
    groups: Mutex<HashMap<SocketAddr, Arc<AcceptGroup>>>,
}

impl Default for TcpAcceptorRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for TcpAcceptorRegistry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TcpAcceptorRegistry")
            .field("distribution", &self.inner.distribution)
            .field("balancing", &self.inner.balancing)
            .finish_non_exhaustive()
    }
}

impl TcpAcceptorRegistry {
    /// Creates a registry that uses this platform's distribution and the
    /// default balancing policy.
    #[must_use]
    pub fn new() -> Self {
        Self::with_strategy(
            TcpDistribution::for_current_platform(),
            TcpBalancing::default(),
        )
    }

    /// Creates a registry with an explicit distribution and balancing policy.
    #[must_use]
    pub fn with_strategy(distribution: TcpDistribution, balancing: TcpBalancing) -> Self {
        Self::with_queue_capacity(distribution, balancing, DEFAULT_QUEUE_CAPACITY)
    }

    pub(crate) fn with_queue_capacity(
        distribution: TcpDistribution,
        balancing: TcpBalancing,
        queue_capacity: usize,
    ) -> Self {
        Self {
            inner: Arc::new(RegistryInner {
                distribution,
                balancing,
                queue_capacity: queue_capacity.max(1),
                groups: Mutex::new(HashMap::new()),
            }),
        }
    }

    /// Returns how this registry distributes connections.
    #[must_use]
    pub fn distribution(&self) -> TcpDistribution {
        self.inner.distribution
    }

    /// Returns the acceptor's balancing policy.
    #[must_use]
    pub fn balancing(&self) -> TcpBalancing {
        self.inner.balancing
    }

    /// Returns an acceptor for `addr` on the calling core.
    ///
    /// With [`TcpDistribution::ReusePort`] this binds a new listener. With
    /// [`TcpDistribution::Acceptor`] the first call for an address binds the
    /// listener and starts its acceptor thread, and later calls register with
    /// it. A request for port 0 always binds a new listener; cores that should
    /// share it register with the address it was given, see
    /// [`TcpAcceptor::local_addr`].
    ///
    /// Call this from the runtime that will accept the connections.
    ///
    /// # Errors
    ///
    /// Returns an error if the listener cannot be bound or the acceptor thread
    /// cannot be started.
    pub fn acceptor(&self, addr: SocketAddr) -> io::Result<TcpAcceptor> {
        match self.inner.distribution {
            TcpDistribution::ReusePort => {
                let listener = TcpListener::from_std(bind_listener(addr, PortSharing::PerCore)?)?;
                Ok(TcpAcceptor {
                    kind: AcceptorKind::Listener(listener),
                })
            }
            TcpDistribution::Acceptor => self.inner.join_or_start(addr),
        }
    }

    /// Returns whether both handles address the same registry.
    #[cfg(test)]
    pub(crate) fn shares_state_with(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.inner, &other.inner)
    }

    /// Takes the acceptor thread for `addr` so a test can join it after the
    /// last core deregisters.
    #[cfg(test)]
    fn take_acceptor_thread(&self, addr: SocketAddr) -> Option<std::thread::JoinHandle<()>> {
        self.inner
            .groups
            .lock()
            .get(&addr)
            .and_then(|group| group.thread.lock().take())
    }
}

impl RegistryInner {
    fn join_or_start(self: &Arc<Self>, addr: SocketAddr) -> io::Result<TcpAcceptor> {
        // Holding the registry lock across the bind keeps two cores from
        // binding the same address, and orders a new bind after the close of a
        // listener whose last core just left.
        let mut groups = self.groups.lock();
        if addr.port() != 0
            && let Some(group) = groups.get(&addr)
        {
            return Ok(TcpAcceptor::member(group, self.queue_capacity));
        }

        let listener = bind_listener(addr, PortSharing::Exclusive)?;
        let local_addr = listener.local_addr()?;
        let runtime = AcceptorRuntime::new()?;
        let listener = runtime.register(listener)?;
        let group = Arc::new(AcceptGroup::new(local_addr, self.balancing));
        let acceptor = TcpAcceptor::member(&group, self.queue_capacity);
        let thread = std::thread::Builder::new()
            .name(format!("dfe-accept-{}", local_addr.port()))
            .spawn({
                let group = Arc::clone(&group);
                let registry = Arc::clone(self);
                move || runtime.run(run_acceptor(group, registry, listener))
            })?;
        *group.thread.lock() = Some(thread);
        let _ = groups.insert(local_addr, group);
        Ok(acceptor)
    }

    /// Closes `group` if no core is registered with it, returning the listener
    /// when a core registered in the meantime.
    fn close_if_unused(
        &self,
        group: &Arc<AcceptGroup>,
        listener: TcpListener,
    ) -> Option<TcpListener> {
        let mut groups = self.groups.lock();
        let mut state = group.state.lock();
        if !state.members.is_empty() {
            return Some(listener);
        }
        let unclaimed = std::mem::take(&mut state.pending);
        drop(state);
        Self::remove_group(&mut groups, group);
        // Close the socket before releasing the registry lock, so the next
        // core that asks for this address can bind it again.
        drop(listener);
        drop(groups);
        drop(unclaimed);
        None
    }

    fn remove_group(groups: &mut HashMap<SocketAddr, Arc<AcceptGroup>>, group: &Arc<AcceptGroup>) {
        if groups
            .get(&group.local_addr)
            .is_some_and(|current| Arc::ptr_eq(current, group))
        {
            let _ = groups.remove(&group.local_addr);
        }
    }
}

/// Whether a listener shares its port with other listeners.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PortSharing {
    /// One listener per core on the same address (`SO_REUSEPORT` on Unix).
    PerCore,
    /// The only listener on the address.
    Exclusive,
}

/// Binds a nonblocking TCP listener with the engine's socket options.
pub(crate) fn bind_listener(
    addr: SocketAddr,
    sharing: PortSharing,
) -> io::Result<std::net::TcpListener> {
    let sock = socket2::Socket::new(
        socket2::Domain::for_address(addr),
        socket2::Type::STREAM,
        None,
    )?;
    // Allows binding while a previous socket on this port is in TIME_WAIT, so
    // the server can restart without waiting for the OS to release the port.
    // On Windows the option instead lets other sockets bind the same port and
    // take its connections, so the exclusive listener does not set it there.
    // socket2 does not expose SO_EXCLUSIVEADDRUSE, so it is not set either.
    if !(cfg!(windows) && sharing == PortSharing::Exclusive) {
        sock.set_reuse_address(true)?;
    }
    // Lets every core bind and listen on the same address; the kernel spreads
    // incoming connections across them.
    #[cfg(unix)]
    if sharing == PortSharing::PerCore {
        sock.set_reuse_port(true)?;
    }
    sock.set_nonblocking(true)?;
    sock.bind(&addr.into())?;
    sock.listen(LISTEN_BACKLOG)?;
    Ok(sock.into())
}

/// The acceptor thread's runtime. Dropping a Tokio runtime blocks, which is
/// not allowed on a core's runtime thread, so every drop shuts it down in the
/// background instead.
struct AcceptorRuntime(Option<Runtime>);

impl AcceptorRuntime {
    fn new() -> io::Result<Self> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_io()
            .enable_time()
            .build()?;
        Ok(Self(Some(runtime)))
    }

    fn register(&self, listener: std::net::TcpListener) -> io::Result<TcpListener> {
        let runtime = self
            .0
            .as_ref()
            .ok_or_else(|| io::Error::other("acceptor runtime already shut down"))?;
        let _guard = runtime.enter();
        TcpListener::from_std(listener)
    }

    fn run(self, future: impl Future<Output = ()>) {
        if let Some(runtime) = &self.0 {
            runtime.block_on(future);
        }
    }
}

impl Drop for AcceptorRuntime {
    fn drop(&mut self) {
        if let Some(runtime) = self.0.take() {
            runtime.shutdown_background();
        }
    }
}

/// The acceptor for one listen address and the cores registered with it.
struct AcceptGroup {
    local_addr: SocketAddr,
    balancing: TcpBalancing,
    state: Mutex<GroupState>,
    /// Wakes the acceptor when a core registers, deregisters, or takes a
    /// connection from its queue.
    wake: Notify,
    #[cfg_attr(not(test), allow(dead_code))]
    thread: Mutex<Option<std::thread::JoinHandle<()>>>,
}

#[derive(Default)]
struct GroupState {
    members: Vec<Member>,
    next_member_id: u64,
    /// Rotation cursor: the position after the last core that got a
    /// connection.
    next_start: usize,
    /// Accepted connections that no core has taken yet, including ones
    /// returned by a core that deregistered.
    pending: VecDeque<Incoming>,
    /// Scratch space for the order in which cores are tried.
    candidates: Vec<(usize, usize)>,
}

struct Member {
    id: u64,
    queue: mpsc::Sender<Handoff>,
    active: Arc<AtomicUsize>,
}

struct Incoming {
    stream: std::net::TcpStream,
    peer: SocketAddr,
}

struct Handoff {
    incoming: Incoming,
    slot: ActiveSlot,
}

enum Dispatch {
    /// Every pending connection was handed to a core.
    Idle,
    /// Every core's queue is full.
    Blocked,
    /// No core is registered.
    NoMembers,
}

impl AcceptGroup {
    fn new(local_addr: SocketAddr, balancing: TcpBalancing) -> Self {
        Self {
            local_addr,
            balancing,
            state: Mutex::new(GroupState::default()),
            wake: Notify::new(),
            thread: Mutex::new(None),
        }
    }
}

impl GroupState {
    fn dispatch_pending(&mut self, balancing: TcpBalancing) -> Dispatch {
        if self.members.is_empty() {
            return Dispatch::NoMembers;
        }
        while let Some(incoming) = self.pending.pop_front() {
            if let Err(incoming) = self.hand_off(incoming, balancing) {
                self.pending.push_front(incoming);
                return Dispatch::Blocked;
            }
        }
        Dispatch::Idle
    }

    /// Sends `incoming` to the first core, in balancing order, whose queue has
    /// room.
    fn hand_off(&mut self, incoming: Incoming, balancing: TcpBalancing) -> Result<(), Incoming> {
        let Self {
            members,
            next_start,
            candidates,
            ..
        } = self;
        let count = members.len();
        candidates.clear();
        candidates.extend((0..count).map(|position| {
            let index = (*next_start + position) % count;
            let load = match balancing {
                TcpBalancing::LeastActive => members[index].active.load(Ordering::Relaxed),
                TcpBalancing::RoundRobin => 0,
            };
            (load, position)
        }));
        candidates.sort_unstable();
        for &(_, position) in candidates.iter() {
            let index = (*next_start + position) % count;
            let member = &members[index];
            if let Ok(permit) = member.queue.try_reserve() {
                permit.send(Handoff {
                    incoming,
                    slot: ActiveSlot::new(Arc::clone(&member.active)),
                });
                *next_start = (index + 1) % count;
                return Ok(());
            }
        }
        Err(incoming)
    }
}

/// Counts one connection against a core until the connection closes.
struct ActiveSlot(Arc<AtomicUsize>);

impl ActiveSlot {
    fn new(active: Arc<AtomicUsize>) -> Self {
        let _ = active.fetch_add(1, Ordering::Relaxed);
        Self(active)
    }
}

impl Drop for ActiveSlot {
    fn drop(&mut self) {
        let _ = self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Deregisters the core when its acceptor is dropped.
struct GroupMember {
    group: Arc<AcceptGroup>,
    id: u64,
    queue: mpsc::Receiver<Handoff>,
}

impl GroupMember {
    fn poll_accept(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<(AcceptedTcpStream, SocketAddr)>> {
        match self.queue.poll_recv(cx) {
            Poll::Ready(Some(Handoff { incoming, slot })) => {
                self.group.wake.notify_one();
                let peer = incoming.peer;
                Poll::Ready(
                    TcpStream::from_std(incoming.stream)
                        .map(|stream| (AcceptedTcpStream::new(stream, Some(slot)), peer)),
                )
            }
            Poll::Ready(None) => Poll::Ready(Err(io::Error::other(format!(
                "TCP acceptor for {} stopped",
                self.group.local_addr
            )))),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl Drop for GroupMember {
    fn drop(&mut self) {
        let mut state = self.group.state.lock();
        // Removing the member drops the only sender, so nothing new can arrive
        // after the queue is drained below.
        state.members.retain(|member| member.id != self.id);
        self.queue.close();
        while let Ok(handoff) = self.queue.try_recv() {
            state.pending.push_back(handoff.incoming);
        }
        drop(state);
        self.group.wake.notify_one();
    }
}

/// Clears the group if the acceptor thread stops for any reason, so registered
/// cores see an error instead of waiting forever.
struct AcceptorExit {
    group: Arc<AcceptGroup>,
    registry: Arc<RegistryInner>,
}

impl Drop for AcceptorExit {
    fn drop(&mut self) {
        let mut groups = self.registry.groups.lock();
        RegistryInner::remove_group(&mut groups, &self.group);
        let mut state = self.group.state.lock();
        state.members.clear();
        state.pending.clear();
    }
}

async fn run_acceptor(
    group: Arc<AcceptGroup>,
    registry: Arc<RegistryInner>,
    listener: TcpListener,
) {
    let _exit = AcceptorExit {
        group: Arc::clone(&group),
        registry: Arc::clone(&registry),
    };
    let mut listener = listener;
    loop {
        let dispatch = group.state.lock().dispatch_pending(group.balancing);
        match dispatch {
            Dispatch::Idle => {}
            Dispatch::Blocked => {
                // Stop accepting until a core takes a connection or the set of
                // cores changes; the kernel backlog holds new connections.
                group.wake.notified().await;
                continue;
            }
            Dispatch::NoMembers => match registry.close_if_unused(&group, listener) {
                None => return,
                Some(reopened) => {
                    listener = reopened;
                    continue;
                }
            },
        }

        tokio::select! {
            accepted = listener.accept() => match accepted {
                Ok((stream, peer)) => match stream.into_std() {
                    // into_std deregisters the socket from this runtime, so the
                    // core can register it with its own.
                    Ok(stream) => group.state.lock().pending.push_back(Incoming { stream, peer }),
                    Err(error) => otel_warn!(
                        "tcp_acceptor.detach_failed",
                        local_addr = group.local_addr.to_string(),
                        error = error.to_string(),
                    ),
                },
                Err(error) if is_connection_error(&error) => {}
                Err(error) => {
                    otel_warn!(
                        "tcp_acceptor.accept_failed",
                        local_addr = group.local_addr.to_string(),
                        error = error.to_string(),
                    );
                    tokio::time::sleep(ACCEPT_ERROR_BACKOFF).await;
                }
            },
            () = group.wake.notified() => {}
        }
    }
}

/// Accept errors that concern only the connection being accepted.
fn is_connection_error(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::ConnectionAborted
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::BrokenPipe
            | io::ErrorKind::Interrupted
            | io::ErrorKind::WouldBlock
            | io::ErrorKind::TimedOut
    )
}

/// Accepts TCP connections for a receiver on one core.
///
/// Obtained from a receiver effect handler's `tcp_acceptor`. Use
/// [`accept`](Self::accept) in an accept loop, or pass the acceptor to a server
/// as a [`Stream`] of connections. Dropping it stops this core from receiving
/// new connections; connections it already accepted are not affected.
pub struct TcpAcceptor {
    kind: AcceptorKind,
}

enum AcceptorKind {
    Listener(TcpListener),
    Member(GroupMember),
}

impl fmt::Debug for TcpAcceptor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TcpAcceptor")
            .field("distribution", &self.distribution())
            .field("local_addr", &self.local_addr().ok())
            .finish()
    }
}

impl TcpAcceptor {
    fn member(group: &Arc<AcceptGroup>, queue_capacity: usize) -> Self {
        let (sender, queue) = mpsc::channel(queue_capacity);
        let mut state = group.state.lock();
        let id = state.next_member_id;
        state.next_member_id += 1;
        state.members.push(Member {
            id,
            queue: sender,
            active: Arc::new(AtomicUsize::new(0)),
        });
        drop(state);
        group.wake.notify_one();
        Self {
            kind: AcceptorKind::Member(GroupMember {
                group: Arc::clone(group),
                id,
                queue,
            }),
        }
    }

    /// Accepts the next connection for this core, returning it with the
    /// peer's address.
    ///
    /// This method is cancel safe: if it is used in `tokio::select!` and
    /// another branch completes first, no connection is lost.
    ///
    /// # Errors
    ///
    /// Returns an error if the connection cannot be accepted or attached to
    /// this core's runtime. The error concerns that connection only; later
    /// calls can succeed.
    pub async fn accept(&mut self) -> io::Result<(AcceptedTcpStream, SocketAddr)> {
        std::future::poll_fn(|cx| self.poll_accept(cx)).await
    }

    /// Polls for the next connection for this core.
    ///
    /// # Errors
    ///
    /// See [`accept`](Self::accept).
    pub fn poll_accept(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<(AcceptedTcpStream, SocketAddr)>> {
        match &mut self.kind {
            AcceptorKind::Listener(listener) => listener
                .poll_accept(cx)
                .map_ok(|(stream, peer)| (AcceptedTcpStream::new(stream, None), peer)),
            AcceptorKind::Member(member) => member.poll_accept(cx),
        }
    }

    /// Returns the address the listener is bound to.
    ///
    /// # Errors
    ///
    /// Returns an error if the address of a per-core listener cannot be read.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        match &self.kind {
            AcceptorKind::Listener(listener) => listener.local_addr(),
            AcceptorKind::Member(member) => Ok(member.group.local_addr),
        }
    }

    /// Returns how connections reach this acceptor.
    #[must_use]
    pub const fn distribution(&self) -> TcpDistribution {
        match self.kind {
            AcceptorKind::Listener(_) => TcpDistribution::ReusePort,
            AcceptorKind::Member(_) => TcpDistribution::Acceptor,
        }
    }
}

impl Stream for TcpAcceptor {
    type Item = io::Result<AcceptedTcpStream>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.get_mut()
            .poll_accept(cx)
            .map(|accepted| Some(accepted.map(|(stream, _)| stream)))
    }
}

/// A connection accepted by a [`TcpAcceptor`], attached to the accepting
/// core's runtime.
///
/// It reads and writes like the [`TcpStream`] it wraps. With
/// [`TcpDistribution::Acceptor`] it also counts as an active connection on
/// its core until it is dropped, which the acceptor uses to balance new
/// connections.
pub struct AcceptedTcpStream {
    stream: TcpStream,
    _slot: Option<ActiveSlot>,
}

impl fmt::Debug for AcceptedTcpStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AcceptedTcpStream")
            .field("stream", &self.stream)
            .finish_non_exhaustive()
    }
}

impl AcceptedTcpStream {
    fn new(stream: TcpStream, slot: Option<ActiveSlot>) -> Self {
        Self {
            stream,
            _slot: slot,
        }
    }

    /// Returns the underlying stream, for example to set socket options.
    #[must_use]
    pub const fn get_ref(&self) -> &TcpStream {
        &self.stream
    }

    /// Returns the underlying stream mutably.
    pub const fn get_mut(&mut self) -> &mut TcpStream {
        &mut self.stream
    }

    /// Returns the address of the connected peer.
    ///
    /// # Errors
    ///
    /// Returns an error if the socket's peer address cannot be read.
    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        self.stream.peer_addr()
    }

    /// Returns the local address of this connection.
    ///
    /// # Errors
    ///
    /// Returns an error if the socket's local address cannot be read.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.stream.local_addr()
    }

    /// Sets `TCP_NODELAY` on the connection.
    ///
    /// # Errors
    ///
    /// Returns an error if the option cannot be set.
    pub fn set_nodelay(&self, nodelay: bool) -> io::Result<()> {
        self.stream.set_nodelay(nodelay)
    }
}

impl AsyncRead for AcceptedTcpStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().stream).poll_read(cx, buf)
    }
}

impl AsyncWrite for AcceptedTcpStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().stream).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().stream).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.stream.is_write_vectored()
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().stream).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().stream).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::sync::mpsc as std_mpsc;
    use std::time::Instant;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// Failure guard for waits on other threads and sockets, generous enough
    /// for loaded CI machines. No test relies on it elapsing.
    const DEADLINE: Duration = Duration::from_secs(30);

    fn loopback() -> SocketAddr {
        SocketAddr::from(([127, 0, 0, 1], 0))
    }

    fn acceptor_registry(balancing: TcpBalancing) -> TcpAcceptorRegistry {
        TcpAcceptorRegistry::with_strategy(TcpDistribution::Acceptor, balancing)
    }

    enum Command {
        /// Start accepting connections.
        Serve,
        /// Drop the core's acceptor; connections it accepted stay open.
        DropAcceptor,
    }

    enum Event {
        Registered(SocketAddr),
        Accepted,
        Closed,
        Deregistered,
    }

    struct CoreHandle {
        commands: Option<mpsc::UnboundedSender<Command>>,
        thread: Option<std::thread::JoinHandle<io::Result<()>>>,
    }

    /// Pipeline cores sharing one address: each runs on its own thread with a
    /// current-thread runtime and one acceptor. Each accepted connection gets
    /// the core's id as its first byte and is then echoed until the client
    /// closes it.
    struct Cores {
        registry: TcpAcceptorRegistry,
        addr: SocketAddr,
        handles: Vec<CoreHandle>,
        event_tx: std_mpsc::Sender<(usize, Event)>,
        events: std_mpsc::Receiver<(usize, Event)>,
        registered: Vec<Option<SocketAddr>>,
        accepted: Vec<usize>,
        closed: Vec<usize>,
        deregistered: Vec<bool>,
    }

    impl Cores {
        /// Starts one core per entry of `serving`; core 0 binds an
        /// OS-assigned port and the others register with it. A core that is
        /// not serving registers but does not accept until told to.
        fn start(registry: TcpAcceptorRegistry, serving: &[bool]) -> Self {
            let (event_tx, events) = std_mpsc::channel();
            let mut cores = Self {
                registry,
                addr: loopback(),
                handles: Vec::new(),
                event_tx,
                events,
                registered: Vec::new(),
                accepted: Vec::new(),
                closed: Vec::new(),
                deregistered: Vec::new(),
            };
            for serve in serving {
                let core = cores.add(*serve);
                if core == 0 {
                    cores.addr = cores.registered[0].expect("core 0 registered");
                }
            }
            cores
        }

        /// Starts another core on the shared address and waits until it is
        /// registered.
        fn add(&mut self, serve: bool) -> usize {
            let id = self.handles.len();
            let registry = self.registry.clone();
            let addr = self.addr;
            let events = self.event_tx.clone();
            let (commands, command_rx) = mpsc::unbounded_channel();
            let thread = std::thread::spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()?;
                let local = tokio::task::LocalSet::new();
                local.block_on(
                    &runtime,
                    run_core(id, registry, addr, serve, command_rx, events),
                )
            });
            self.handles.push(CoreHandle {
                commands: Some(commands),
                thread: Some(thread),
            });
            self.registered.push(None);
            self.accepted.push(0);
            self.closed.push(0);
            self.deregistered.push(false);
            self.wait(&format!("core {id} to register"), |cores| {
                cores.registered[id].is_some()
            });
            id
        }

        /// Processes core events until `done` holds.
        fn wait(&mut self, what: &str, done: impl Fn(&Self) -> bool) {
            let deadline = Instant::now() + DEADLINE;
            while !done(self) {
                let remaining = deadline.saturating_duration_since(Instant::now());
                match self.events.recv_timeout(remaining) {
                    Ok((core, Event::Registered(addr))) => self.registered[core] = Some(addr),
                    Ok((core, Event::Accepted)) => self.accepted[core] += 1,
                    Ok((core, Event::Closed)) => self.closed[core] += 1,
                    Ok((core, Event::Deregistered)) => self.deregistered[core] = true,
                    Err(error) => panic!(
                        "waiting for {what}: {error}; accepted {:?}, closed {:?}",
                        self.accepted, self.closed
                    ),
                }
            }
        }

        fn wait_accepted(&mut self, core: usize, count: usize) {
            self.wait(&format!("core {core} to accept {count}"), |cores| {
                cores.accepted[core] >= count
            });
        }

        fn send(&self, core: usize, command: Command) {
            self.handles[core]
                .commands
                .as_ref()
                .and_then(|commands| commands.send(command).ok())
                .unwrap_or_else(|| panic!("core {core} stopped"));
        }

        fn serve(&self, core: usize) {
            self.send(core, Command::Serve);
        }

        fn drop_acceptor(&mut self, core: usize) {
            self.send(core, Command::DropAcceptor);
            self.wait(&format!("core {core} to deregister"), |cores| {
                cores.deregistered[core]
            });
        }

        /// Stops every core, closing its acceptor and connections, and checks
        /// that each thread finished cleanly.
        fn stop(mut self) {
            for handle in &mut self.handles {
                drop(handle.commands.take());
            }
            for (core, handle) in self.handles.iter_mut().enumerate() {
                let thread = handle.thread.take().expect("core thread");
                join_within(thread, &format!("core {core}")).expect("core finished cleanly");
            }
        }
    }

    async fn run_core(
        id: usize,
        registry: TcpAcceptorRegistry,
        addr: SocketAddr,
        mut serve: bool,
        mut commands: mpsc::UnboundedReceiver<Command>,
        events: std_mpsc::Sender<(usize, Event)>,
    ) -> io::Result<()> {
        let mut acceptor = Some(registry.acceptor(addr)?);
        let local_addr = acceptor
            .as_ref()
            .map_or(Ok(addr), TcpAcceptor::local_addr)?;
        let _ = events.send((id, Event::Registered(local_addr)));
        loop {
            let next = async {
                match acceptor.as_mut() {
                    Some(acceptor) => acceptor.accept().await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                command = commands.recv() => match command {
                    Some(Command::Serve) => serve = true,
                    Some(Command::DropAcceptor) => {
                        acceptor = None;
                        let _ = events.send((id, Event::Deregistered));
                    }
                    None => return Ok(()),
                },
                accepted = next, if serve => {
                    let (stream, _) = accepted?;
                    let _task = tokio::task::spawn_local(serve_connection(id, stream, events.clone()));
                }
            }
        }
    }

    async fn serve_connection(
        id: usize,
        mut stream: AcceptedTcpStream,
        events: std_mpsc::Sender<(usize, Event)>,
    ) {
        let tag = u8::try_from(id).unwrap_or(u8::MAX);
        if stream.write_all(&[tag]).await.is_ok() {
            let _ = events.send((id, Event::Accepted));
            let mut buf = [0u8; 64];
            while let Ok(read) = stream.read(&mut buf).await {
                if read == 0 || stream.write_all(&buf[..read]).await.is_err() {
                    break;
                }
            }
        }
        // Drop the stream before reporting, so the core's active count is
        // already lower when the test sees the event.
        drop(stream);
        let _ = events.send((id, Event::Closed));
    }

    fn join_within<T: Send + 'static>(thread: std::thread::JoinHandle<T>, what: &str) -> T {
        let (done_tx, done_rx) = std_mpsc::channel();
        let _joiner = std::thread::spawn(move || {
            let _ = done_tx.send(thread.join());
        });
        match done_rx.recv_timeout(DEADLINE) {
            Ok(Ok(value)) => value,
            Ok(Err(_)) => panic!("{what} panicked"),
            Err(error) => panic!("{what} did not finish: {error}"),
        }
    }

    fn connect(addr: SocketAddr) -> std::net::TcpStream {
        let stream = std::net::TcpStream::connect_timeout(&addr, DEADLINE)
            .unwrap_or_else(|error| panic!("connect to {addr}: {error}"));
        stream
            .set_read_timeout(Some(DEADLINE))
            .expect("set read timeout");
        stream
    }

    /// Reads the id of the core that serves `stream`.
    fn core_of(stream: &mut std::net::TcpStream) -> usize {
        let mut id = [0u8];
        stream
            .read_exact(&mut id)
            .expect("serving core sends its id");
        usize::from(id[0])
    }

    fn assert_echoes(stream: &mut std::net::TcpStream) {
        stream
            .write_all(b"ping")
            .expect("write to served connection");
        let mut reply = [0u8; 4];
        stream
            .read_exact(&mut reply)
            .expect("served connection echoes");
        assert_eq!(&reply, b"ping");
    }

    /// Scenario: Four cores, each on its own thread with a current-thread
    /// runtime, register with one acceptor address, and a client opens 100
    /// connections that all stay open.
    /// Guarantees: Every core serves connections, and with least-active
    /// balancing and no connection closing the per-core counts differ by at
    /// most one (25 each).
    #[test]
    fn acceptor_spreads_connections_across_all_cores() {
        let cores = Cores::start(acceptor_registry(TcpBalancing::LeastActive), &[true; 4]);

        let mut per_core = [0usize; 4];
        let mut clients = Vec::new();
        for _ in 0..100 {
            let mut client = connect(cores.addr);
            per_core[core_of(&mut client)] += 1;
            clients.push(client);
        }
        eprintln!("connections per core: {per_core:?}");

        let most = per_core.iter().max().copied().unwrap_or(0);
        let fewest = per_core.iter().min().copied().unwrap_or(0);
        assert!(fewest > 0, "a core served no connections: {per_core:?}");
        assert!(most - fewest <= 1, "uneven distribution: {per_core:?}");
        assert_echoes(&mut clients[99]);

        drop(clients);
        cores.stop();
    }

    /// Opens four connections on two cores (two each), closes core 0's two,
    /// then returns the cores that serve the next two connections.
    fn cores_after_closing(balancing: TcpBalancing) -> [usize; 2] {
        let mut cores = Cores::start(acceptor_registry(balancing), &[true; 2]);

        let mut clients: Vec<_> = (0..4)
            .map(|_| {
                let mut client = connect(cores.addr);
                (core_of(&mut client), client)
            })
            .collect();
        let first: Vec<usize> = clients.iter().map(|(core, _)| *core).collect();
        assert_eq!(first, [0, 1, 0, 1], "first connections alternate");

        clients.retain(|(core, _)| *core != 0);
        cores.wait("core 0 to close two connections", |cores| {
            cores.closed[0] >= 2
        });

        let next = [
            core_of(&mut connect(cores.addr)),
            core_of(&mut connect(cores.addr)),
        ];
        drop(clients);
        cores.stop();
        next
    }

    /// Scenario: Two cores each hold two connections; core 0's connections
    /// close, then two new connections arrive with least-active balancing.
    /// Guarantees: Both new connections go to core 0, the core with fewer
    /// open connections.
    #[test]
    fn least_active_prefers_core_with_fewer_open_connections() {
        assert_eq!(cores_after_closing(TcpBalancing::LeastActive), [0, 0]);
    }

    /// Scenario: The same sequence as the least-active test, with round-robin
    /// balancing.
    /// Guarantees: Round-robin ignores open-connection counts and keeps
    /// alternating between cores.
    #[test]
    fn round_robin_ignores_open_connections() {
        assert_eq!(cores_after_closing(TcpBalancing::RoundRobin), [0, 1]);
    }

    /// Scenario: Three cores share an address with a two-connection queue per
    /// core; core 0 registers but never accepts, and 20 connections arrive.
    /// Guarantees: The other two cores serve 18 connections while core 0 is
    /// stalled, core 0 keeps no more than its full queue (2), and those two
    /// are served once it starts accepting.
    #[test]
    fn stalled_core_does_not_block_other_cores() {
        let registry = TcpAcceptorRegistry::with_queue_capacity(
            TcpDistribution::Acceptor,
            TcpBalancing::LeastActive,
            2,
        );
        let mut cores = Cores::start(registry, &[false, true, true]);

        let mut clients: Vec<_> = (0..20).map(|_| connect(cores.addr)).collect();
        cores.wait("cores 1 and 2 to accept 18", |cores| {
            cores.accepted[1] + cores.accepted[2] >= 18
        });
        cores.serve(0);
        cores.wait_accepted(0, 2);

        let mut per_core = [0usize; 3];
        for client in &mut clients {
            per_core[core_of(client)] += 1;
        }
        assert_eq!(per_core[0], 2, "stalled core kept its queue: {per_core:?}");
        assert_eq!(per_core[1] + per_core[2], 18, "{per_core:?}");

        drop(clients);
        cores.stop();
    }

    /// Scenario: Two cores with a one-connection queue each register but do
    /// not accept, five connections arrive, then core 0 starts accepting.
    /// Guarantees: With every queue full the acceptor holds further
    /// connections instead of dropping them and resumes handing them to core
    /// 0 as it takes them; core 1 gets only what fit in its queue.
    #[test]
    fn acceptor_waits_while_every_queue_is_full() {
        let registry = TcpAcceptorRegistry::with_queue_capacity(
            TcpDistribution::Acceptor,
            TcpBalancing::LeastActive,
            1,
        );
        let mut cores = Cores::start(registry, &[false, false]);

        let mut clients: Vec<_> = (0..5).map(|_| connect(cores.addr)).collect();
        cores.serve(0);
        cores.wait_accepted(0, 4);
        cores.serve(1);
        cores.wait_accepted(1, 1);

        let served: Vec<usize> = clients.iter_mut().map(core_of).collect();
        assert_eq!(
            served.iter().filter(|core| **core == 0).count(),
            4,
            "{served:?}"
        );
        assert_eq!(
            served.iter().filter(|core| **core == 1).count(),
            1,
            "{served:?}"
        );

        drop(clients);
        cores.stop();
    }

    /// Scenario: Core 0 never accepts and has two connections queued while
    /// core 1 serves two; core 0 then drops its acceptor.
    /// Guarantees: Core 0's queued connections are handed to core 1 and
    /// served rather than lost.
    #[test]
    fn dropping_a_core_redistributes_its_queued_connections() {
        let mut cores = Cores::start(acceptor_registry(TcpBalancing::LeastActive), &[false, true]);

        // Least-active alternates starting with core 0, so once core 1 has
        // accepted its second connection core 0 holds two in its queue.
        let mut clients: Vec<_> = (0..4).map(|_| connect(cores.addr)).collect();
        cores.wait_accepted(1, 2);
        cores.drop_acceptor(0);
        cores.wait_accepted(1, 4);

        for client in &mut clients {
            assert_eq!(core_of(client), 1);
        }
        drop(clients);
        cores.stop();
    }

    /// Scenario: Core 0 has a connection queued that it never accepted, core
    /// 1 serves one, then core 1 and core 0 (the last) drop their acceptors.
    /// Guarantees: Once the last core deregisters the acceptor thread stops,
    /// the queued connection is closed, new connections are refused, and the
    /// connection core 1 already accepted keeps working.
    #[test]
    fn dropping_last_core_closes_listener_but_not_established_connections() {
        let registry = acceptor_registry(TcpBalancing::LeastActive);
        let mut cores = Cores::start(registry.clone(), &[false, true]);
        let addr = cores.addr;
        let acceptor_thread = registry
            .take_acceptor_thread(addr)
            .expect("acceptor thread for the address");

        // Connections are accepted in order, so core 1 serving the second
        // means the first is queued for core 0.
        let mut queued = connect(addr);
        let mut established = connect(addr);
        assert_eq!(core_of(&mut established), 1);

        cores.drop_acceptor(1);
        cores.drop_acceptor(0);
        join_within(acceptor_thread, "acceptor thread");

        let mut buf = [0u8; 1];
        match queued.read(&mut buf) {
            Ok(0) => {}
            Ok(_) => panic!("queued connection was served after its core left"),
            Err(error) => assert!(
                matches!(
                    error.kind(),
                    io::ErrorKind::ConnectionReset | io::ErrorKind::ConnectionAborted
                ),
                "queued connection was not closed: {error}"
            ),
        }
        let refused =
            std::net::TcpStream::connect_timeout(&addr, DEADLINE).expect_err("listener is closed");
        assert_eq!(refused.kind(), io::ErrorKind::ConnectionRefused);
        assert_echoes(&mut established);

        drop(established);
        cores.stop();
    }

    /// Scenario: A replacement core registers an address while the core it
    /// replaces still holds it, then the old core drops its acceptor while
    /// one of its connections is still open.
    /// Guarantees: The listener stays open across the handover: new
    /// connections go to the replacement core and the old core's connection
    /// keeps working.
    #[test]
    fn reregistering_during_drain_keeps_listener_open() {
        let registry = acceptor_registry(TcpBalancing::LeastActive);
        let mut cores = Cores::start(registry.clone(), &[true]);
        let acceptor_thread = registry
            .take_acceptor_thread(cores.addr)
            .expect("acceptor thread for the address");
        let mut draining = connect(cores.addr);
        assert_eq!(core_of(&mut draining), 0);

        let replacement = cores.add(true);
        cores.drop_acceptor(0);
        let mut fresh = connect(cores.addr);
        assert_eq!(core_of(&mut fresh), replacement);
        assert_echoes(&mut draining);
        assert!(!acceptor_thread.is_finished());

        drop((draining, fresh));
        cores.stop();
        join_within(acceptor_thread, "acceptor thread");
    }

    /// Scenario: A registry for the current platform hands out acceptors for
    /// one address to two cores.
    /// Guarantees: Linux and other non-Windows platforms keep per-core
    /// `SO_REUSEPORT` listeners with no shared acceptor; Windows shares one
    /// acceptor.
    #[test]
    fn platform_default_distribution() {
        let expected = if cfg!(windows) {
            TcpDistribution::Acceptor
        } else {
            TcpDistribution::ReusePort
        };
        assert_eq!(TcpDistribution::for_current_platform(), expected);

        let registry = TcpAcceptorRegistry::new();
        assert_eq!(registry.distribution(), expected);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let (first, second) = runtime.block_on(async {
            let first = registry.acceptor(loopback()).expect("first acceptor");
            let addr = first.local_addr().expect("bound address");
            let second = registry.acceptor(addr).expect("second acceptor");
            (first, second)
        });
        assert_eq!(first.distribution(), expected);
        assert_eq!(second.distribution(), expected);
        let addr = first.local_addr().expect("first address");
        assert_eq!(second.local_addr().expect("second address"), addr);
        let acceptor_thread = registry.take_acceptor_thread(addr);
        assert_eq!(
            acceptor_thread.is_some(),
            expected == TcpDistribution::Acceptor
        );

        drop((first, second));
        if let Some(thread) = acceptor_thread {
            join_within(thread, "acceptor thread");
        }
    }

    /// Scenario: On Windows, a shared acceptor holds an address while a second
    /// engine instance (another registry) and a plain listener try to bind it.
    /// Guarantees: Both binds fail with `AddrInUse`, so the acceptor's
    /// listener is not shared: a second engine with the same configuration
    /// fails at startup instead of silently taking some of the connections.
    #[cfg(windows)]
    #[test]
    fn windows_acceptor_listener_is_not_shared() {
        let registry = acceptor_registry(TcpBalancing::LeastActive);
        let acceptor = registry.acceptor(loopback()).expect("acceptor binds");
        let addr = acceptor.local_addr().expect("bound address");
        let acceptor_thread = registry
            .take_acceptor_thread(addr)
            .expect("acceptor thread for the address");

        let other_engine = acceptor_registry(TcpBalancing::LeastActive)
            .acceptor(addr)
            .expect_err("a second engine cannot bind the address");
        assert_eq!(other_engine.kind(), io::ErrorKind::AddrInUse);
        let plain = std::net::TcpListener::bind(addr).expect_err("a plain bind fails");
        assert_eq!(plain.kind(), io::ErrorKind::AddrInUse);

        drop(acceptor);
        join_within(acceptor_thread, "acceptor thread");
    }

    /// Scenario: Two requests for port 0 on an acceptor registry.
    /// Guarantees: Each binds its own listener on a different port, as
    /// per-core listeners do, instead of sharing the first one.
    #[test]
    fn port_zero_binds_a_new_listener() {
        let registry = acceptor_registry(TcpBalancing::LeastActive);
        let first = registry.acceptor(loopback()).expect("first acceptor");
        let second = registry.acceptor(loopback()).expect("second acceptor");
        let first_addr = first.local_addr().expect("first address");
        let second_addr = second.local_addr().expect("second address");
        assert_ne!(first_addr, second_addr);

        let threads = [
            registry.take_acceptor_thread(first_addr),
            registry.take_acceptor_thread(second_addr),
        ];
        drop((first, second));
        for thread in threads {
            join_within(thread.expect("acceptor thread"), "acceptor thread");
        }
    }
}
