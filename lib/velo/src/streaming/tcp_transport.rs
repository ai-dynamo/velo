// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! TCP-based [`FrameTransport`] implementation backed by a single shared listener.
//!
//! [`TcpFrameTransport`] opens **one** TCP listener at construction time and
//! demuxes incoming connections to per-stream readers via a 16-byte handshake
//! (`anchor_id` + `session_id`, both u64 big-endian) sent on the wire by the
//! connecting peer.
//!
//! # Endpoint resolution
//!
//! There is no endpoint string in the streaming attach handshake. The
//! transport advertises its listener interface(s) via `address` (which
//! the Velo builder merges into the local PeerInfo's WorkerAddress). When a
//! peer is registered (by `register_peer`, discovery, or its `_hello`), the
//! transport extracts the peer's endpoint, resolves the best socket address using
//! [`select_best_endpoint`], and caches it keyed by [`WorkerId`].
//!
//! `connect` looks up the cached SocketAddr by `WorkerId` — no
//! per-attach DNS or string parsing happens.
//!
//! # Connection lifecycle
//!
//! 1. `new()` binds one [`TcpListener`] and spawns one accept loop.
//! 2. `bind(anchor, session)` registers a Sender keyed by `(anchor, session)`
//!    and returns the matching receiver.
//! 3. `connect(peer, anchor, session)` opens a TCP socket to the peer's
//!    cached SocketAddr, writes a 16-byte handshake, and spawns a pump task
//!    that forwards frames from the returned Sender.
//! 4. The accept loop reads the 16-byte handshake from each new connection,
//!    looks up the registered Sender by `(anchor, session)`, and pumps the
//!    framed stream into it. Unknown handshakes are dropped with a warning.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use super::tasks::StreamTasks;
use crate::transports::MessageType;
use crate::transports::address::WorkerAddressBuilder;
use crate::transports::coalesce::{
    Coalescable, WriterExit, WriterFailure, WriterObserver, run_coalescing_writer,
};
use crate::transports::tcp::TcpFrameCodec;
use crate::transports::tcp::framing::{DEFAULT_SHRINK_THRESHOLD, maybe_shrink_read_buffer};
use crate::transports::utils::interfaces::{
    InterfaceEndpoint, InterfaceFilter, parse_endpoints, resolve_advertise_endpoints,
    select_best_endpoint,
};
use anyhow::{Result, anyhow};
use dashmap::DashMap;
use futures::StreamExt;
use futures::future::BoxFuture;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_util::codec::Framed;
use tokio_util::sync::CancellationToken;
use velo_ext::{PeerInfo, TransportKey, WorkerAddress, WorkerId};

use crate::streaming::control::RetireGuard;
use crate::streaming::sender::RetiresOn;
use crate::streaming::sender::is_terminal_sentinel;
use crate::streaming::transport::{Bound, Connected, FrameTransport};

/// Maximum time a registered (anchor, session) slot may sit unused before its
/// slot is freed. After expiry, an arriving connection with that handshake is
/// treated as unknown.
const ACCEPT_TIMEOUT: Duration = Duration::from_secs(60);

/// Maximum time the accept loop will wait for a connecting peer to send its
/// 16-byte handshake. Bounds attacker-induced fd holding from open-but-silent
/// connections.
const TOKEN_READ_TIMEOUT: Duration = Duration::from_secs(20);

/// Default streaming-transport key used by the convenience constructors. The
/// suffix `-stream` distinguishes the streaming listener from the messenger
/// TCP transport's `tcp` entry in the same WorkerAddress map.
pub const TCP_STREAM_KEY: &str = "tcp-stream";

/// One slot in the per-(anchor, session) registry. The deliverer-side
/// [`flume::Sender`] is removed from the map and given to the per-stream
/// reader task on a successful handshake.
struct PendingStream {
    frame_tx: flume::Sender<Vec<u8>>,
}

type SessionRegistry = DashMap<(u64, u64), PendingStream>;

/// The per-stream TCP transport, backed by a single shared listener.
///
/// One listener + one accept loop per transport instance, regardless of how
/// many concurrent streams are active. `bind()` is O(1).
pub(crate) struct TcpFrameTransport {
    key: TransportKey,
    bind_addr: SocketAddr,
    local_address: WorkerAddress,
    /// Cached local interfaces for endpoint selection (lazy-init on first
    /// register).
    local_interfaces: std::sync::OnceLock<Vec<InterfaceEndpoint>>,
    interface_filter: InterfaceFilter,
    numa_hint: Option<u32>,
    /// Resolved peer endpoints keyed by WorkerId.
    peers: Arc<DashMap<WorkerId, SocketAddr>>,
    registry: Arc<SessionRegistry>,
    /// Drop stops accepting; explicit shutdown also stops active streams.
    listener_cancel: CancellationToken,
    tasks: StreamTasks,
    /// Optional metrics handle. Set once by the Velo builder via
    /// [`Self::set_metrics`] before any bind/connect; read on the hot path
    /// by the accept loop and the pump tasks.
    metrics: Arc<std::sync::OnceLock<Arc<crate::observability::VeloMetrics>>>,
}

impl TcpFrameTransport {
    /// Construct a TCP streaming transport with a custom transport key,
    /// interface filter, and NUMA hint.
    ///
    /// Mirrors the construction shape of the messenger TCP transport (binds
    /// once on `bind_addr`, advertises one or more interfaces via
    /// `Vec<InterfaceEndpoint>` encoded into [`WorkerAddress`]).
    pub async fn with_config(
        bind_addr: SocketAddr,
        key: TransportKey,
        interface_filter: InterfaceFilter,
        numa_hint: Option<u32>,
    ) -> Result<Arc<Self>> {
        // Built by hand instead of TcpListener::bind so the socket buffers are
        // sized before listen() — accepted sockets inherit them at handshake
        // time, before the dialing peer's first frame can arrive (see
        // `configure_socket_buffers`).
        let socket = match bind_addr {
            SocketAddr::V4(_) => tokio::net::TcpSocket::new_v4(),
            SocketAddr::V6(_) => tokio::net::TcpSocket::new_v6(),
        }?;
        // tokio's TcpListener::bind sets SO_REUSEADDR on Unix; keep that.
        socket.set_reuseaddr(true)?;
        configure_socket_buffers(&socket);
        socket.bind(bind_addr)?;
        // 1024 matches tokio's TcpListener::bind backlog.
        let listener = socket.listen(1024)?;
        let actual_addr = listener.local_addr()?;
        // Encode the listener's interface(s) for advertisement.
        let endpoints = resolve_advertise_endpoints(actual_addr, &interface_filter)?;
        let encoded = rmp_serde::to_vec(&endpoints)
            .map_err(|e| anyhow!("Failed to encode interface endpoints: {e}"))?;
        let mut addr_builder = WorkerAddressBuilder::new();
        addr_builder
            .add_entry(key.as_str(), encoded)
            .map_err(|e| anyhow!("Failed to build WorkerAddress entry: {e}"))?;
        let local_address = addr_builder
            .build()
            .map_err(|e| anyhow!("Failed to build WorkerAddress: {e}"))?;

        let registry: Arc<SessionRegistry> = Arc::new(DashMap::new());
        let tasks = StreamTasks::default();
        let listener_cancel = CancellationToken::new();
        let metrics: Arc<std::sync::OnceLock<Arc<crate::observability::VeloMetrics>>> =
            Arc::new(std::sync::OnceLock::new());

        let accept_loop = run_accept_loop(
            Arc::new(listener),
            registry.clone(),
            tasks.clone(),
            metrics.clone(),
        );
        let accept_cancel = listener_cancel.clone();
        tasks.spawn(async move {
            accept_cancel.run_until_cancelled_owned(accept_loop).await;
        });

        Ok(Arc::new(Self {
            key,
            bind_addr: actual_addr,
            local_address,
            local_interfaces: std::sync::OnceLock::new(),
            interface_filter,
            numa_hint,
            peers: Arc::new(DashMap::new()),
            registry,
            listener_cancel,
            tasks,
            metrics,
        }))
    }

    /// Install a metrics handle. Called by the Velo builder before any
    /// `bind`/`connect`. No-op if already set; safe to call multiple times.
    pub(crate) fn set_metrics(&self, metrics: Arc<crate::observability::VeloMetrics>) {
        let _ = self.metrics.set(metrics);
    }

    /// Construct a TCP streaming transport with default key (`"tcp-stream"`),
    /// `InterfaceFilter::All`, no NUMA hint, bound on `(bind_ip, 0)` (ephemeral
    /// port). This is the convenience constructor used by `Velo::builder()`.
    pub async fn new(bind_ip: std::net::IpAddr) -> Result<Arc<Self>> {
        Self::with_config(
            SocketAddr::new(bind_ip, 0),
            TransportKey::new(TCP_STREAM_KEY),
            InterfaceFilter::All,
            None,
        )
        .await
    }

    /// Convenience: bind on `0.0.0.0:0`.
    #[cfg(test)]
    pub(crate) async fn default_bound() -> Result<Arc<Self>> {
        Self::new(std::net::IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED)).await
    }

    /// Returns the actual bound listener address. Useful for tests that need
    /// to dial the listener directly.
    #[cfg(test)]
    pub(crate) fn bound_addr(&self) -> SocketAddr {
        self.bind_addr
    }

    pub(crate) fn stop(&self) {
        self.listener_cancel.cancel();
        self.tasks.stop();
        self.registry.clear();
    }

    pub(crate) async fn shutdown(&self) {
        self.stop();
        self.tasks.wait().await;
    }
}

impl Drop for TcpFrameTransport {
    fn drop(&mut self) {
        self.listener_cancel.cancel();
    }
}

/// Single accept loop per transport.
async fn run_accept_loop(
    listener: Arc<TcpListener>,
    registry: Arc<SessionRegistry>,
    tasks: StreamTasks,
    metrics: Arc<std::sync::OnceLock<Arc<crate::observability::VeloMetrics>>>,
) {
    loop {
        match listener.accept().await {
            Ok((stream, _peer)) => {
                let pump_metrics = metrics.get().cloned();
                tasks.spawn(handle_one_connection(
                    stream,
                    registry.clone(),
                    pump_metrics,
                ));
            }
            Err(e) => {
                tracing::warn!("TCP streaming accept error: {}", e);
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    }
}

/// Per-connection task: 16-byte handshake (anchor_id BE + session_id BE) + frame pump.
async fn handle_one_connection(
    mut stream: TcpStream,
    registry: Arc<SessionRegistry>,
    metrics: Option<Arc<crate::observability::VeloMetrics>>,
) {
    let mut handshake = [0u8; 16];
    let read_result = tokio::time::timeout(
        TOKEN_READ_TIMEOUT,
        AsyncReadExt::read_exact(&mut stream, &mut handshake),
    )
    .await;

    let (anchor_id, session_id) = match read_result {
        Ok(Ok(_)) => (
            u64::from_be_bytes(handshake[..8].try_into().unwrap()),
            u64::from_be_bytes(handshake[8..].try_into().unwrap()),
        ),
        Ok(Err(e)) => {
            tracing::warn!("TCP streaming handshake read failed: {}", e);
            return;
        }
        Err(_) => {
            tracing::warn!(
                "TCP streaming handshake timed out after {:?}",
                TOKEN_READ_TIMEOUT
            );
            return;
        }
    };

    let pending = match registry.remove(&(anchor_id, session_id)) {
        Some((_, p)) => p,
        None => {
            tracing::warn!(
                "TCP streaming: rejecting unknown session anchor={} session={} (expired or never registered)",
                anchor_id,
                session_id
            );
            return;
        }
    };

    configure_socket(&stream);
    pump_frames(stream, pending.frame_tx, metrics).await;
}

/// Read frames off the stream and forward them to the per-stream channel.
async fn pump_frames(
    stream: TcpStream,
    frame_tx: flume::Sender<Vec<u8>>,
    metrics: Option<Arc<crate::observability::VeloMetrics>>,
) {
    let mut framed = Framed::new(stream, TcpFrameCodec::new());
    let mut last_was_terminal = false;
    let mut consumer_dropped = false;

    while let Some(result) = framed.next().await {
        match result {
            Ok((_msg_type, header, payload)) => {
                let frame_size = header.len() + payload.len();
                let payload_vec = payload.to_vec();
                last_was_terminal = is_terminal_sentinel(&payload_vec);
                // Try non-blocking first so we can record server-pump
                // backpressure on the slow path before falling through to
                // the awaited send. The bind-side frame channel is
                // bounded(4096); it begins to fill once reader_pump has
                // already saturated the per-anchor channel above it.
                match frame_tx.try_send(payload_vec) {
                    Ok(()) => {}
                    Err(flume::TrySendError::Full(b)) => {
                        if let Some(m) = metrics.as_ref() {
                            m.record_server_pump_backpressure();
                        }
                        if frame_tx.send_async(b).await.is_err() {
                            consumer_dropped = true;
                            break;
                        }
                    }
                    Err(flume::TrySendError::Disconnected(_)) => {
                        consumer_dropped = true;
                        break;
                    }
                }

                maybe_shrink_read_buffer(
                    framed.read_buffer_mut(),
                    DEFAULT_SHRINK_THRESHOLD,
                    frame_size,
                );
            }
            Err(e) => {
                tracing::warn!("TCP streaming read error: {}", e);
                break;
            }
        }
    }

    if !last_was_terminal && !consumer_dropped {
        tracing::warn!(
            "TCP streaming server pump: injecting Dropped (last frame was not terminal, consumer still attached)"
        );
        let _ = frame_tx
            .send_async(crate::streaming::sender::cached_dropped().clone())
            .await;
    }

    let mut stream = framed.into_inner();
    if let Err(e) = stream.shutdown().await {
        tracing::debug!("TCP streaming receiver shutdown: {}", e);
    }
}

/// Producer-side egress pump: drains the frame channel onto the socket,
/// coalescing whatever is already queued into a single `write_all`.
///
/// The loop itself lives in [`crate::transports::coalesce`], shared with the
/// messenger TCP and UDS writers — see that module for why coalescing is
/// wire-compatible with an unmodified peer and why it adds no latency. The
/// trick this path relies on is that the frames a forward pass emits
/// back-to-back are already sitting in the channel by the time the pump wakes.
///
/// `retire` is the stream's retirement, when a sender asked for it: reported
/// `Sent` once the terminal is on the socket, and dropped, as `Discarded`, on
/// every other exit (the socket failed, the channel closed without a terminal,
/// or the task was stopped with the transport).
async fn egress_pump(
    mut stream: TcpStream,
    rx: flume::Receiver<Vec<u8>>,
    metrics: Option<Arc<crate::observability::VeloMetrics>>,
    retire: Option<RetireGuard>,
) {
    // No cancellation token: this pump stops when the channel closes, when a
    // terminal sentinel goes out, or when the socket fails. Each frame is
    // wrapped as it comes off the channel — see `EgressFrame`.
    let exit = run_coalescing_writer(
        &mut stream,
        &rx,
        EgressFrame,
        None,
        &EgressObserver { metrics },
    )
    .await;

    let flushed = stream.flush().await;
    if let Err(e) = &flushed {
        tracing::debug!("TCP streaming flush on close: {}", e);
    }
    if let Some(retire) = retire
        && exit == WriterExit::Terminal
        && flushed.is_ok()
    {
        retire.sent();
    }
    if let Err(e) = stream.shutdown().await {
        tracing::debug!("TCP streaming shutdown on close: {}", e);
    }
}

/// One egress frame, as the coalescing writer sees it.
///
/// `FrameTransport::connect` fixes the egress channel's item type to
/// `Vec<u8>`, so the pump wraps each frame as it comes off the channel. The
/// wrap is a move into a transparent newtype: no allocation, no copy, and the
/// frame's bytes are never touched.
///
/// Wrapping rather than implementing [`Coalescable`] on `Vec<u8>` directly is
/// what keeps `is_terminal`'s streaming sentinel check on the streaming path.
/// A crate-wide impl on a type this ubiquitous would hand those semantics to
/// any future caller that happened to feed a coalescing writer a `Vec<u8>`
/// (gRPC's `FrameTransport::connect` returns the same channel type).
///
/// `#[repr(transparent)]` documents the layout equivalence; nothing here
/// depends on it, since the wrap is an ordinary move.
#[repr(transparent)]
struct EgressFrame(Vec<u8>);

impl Coalescable for EgressFrame {
    /// The streaming data plane has no per-frame error handler, so there is
    /// nothing to retain: the frame is dropped the moment its bytes are staged
    /// and `Vec<()>` costs the writer nothing. Keeping a whole batch of
    /// payloads alive alongside the copy of them in the staging buffer would
    /// double live memory on the path coalescing exists to speed up.
    ///
    /// A dead socket surfaces to the consumer as a missing terminal and is
    /// caught by the heartbeat watchdog (see `docs/src/operations/saturation.md`).
    type FailureToken = ();

    fn msg_type(&self) -> MessageType {
        MessageType::Message
    }

    fn header(&self) -> &[u8] {
        &[]
    }

    fn payload(&self) -> &[u8] {
        &self.0
    }

    fn into_failure_token(self) {}

    fn fail(_token: (), _reason: &str) {}

    /// After a terminal sentinel (Finalized / Dropped / Detached /
    /// TransportError) the pump stops. Any frame queued behind it — e.g. a
    /// heartbeat that landed between `heartbeat_cancel.cancel()` and the next
    /// producer loop iteration — is discarded, because sending it would race
    /// the consumer's post-terminal cleanup and trigger spurious "Connection
    /// reset by peer" RSTs on the wire.
    fn is_terminal(&self) -> bool {
        is_terminal_sentinel(&self.0)
    }
}

/// Feeds the egress pump's batching counters and error logs.
struct EgressObserver {
    metrics: Option<Arc<crate::observability::VeloMetrics>>,
}

impl WriterObserver for EgressObserver {
    fn on_flush(&self, frames: usize) {
        if let Some(m) = &self.metrics {
            m.record_streaming_egress_flush(frames);
        }
    }

    fn on_failure(&self, kind: WriterFailure, err: &std::io::Error, _frames: usize) {
        match kind {
            WriterFailure::Write => tracing::error!("TCP streaming write error: {}", err),
            WriterFailure::Encode => tracing::error!("TCP streaming encode error: {}", err),
        }
    }
}

/// Configure per-socket TCP options matching TcpTransport patterns.
///
/// Deliberately does *not* touch SO_SNDBUF/SO_RCVBUF: on the accept path this
/// runs after the handshake, when the dialing peer's first frames may already
/// be in flight, and applying SO_RCVBUF then permanently collapses the TCP
/// receive window (see the messenger `TcpListener` for the full mechanism).
/// Buffer sizing happens on the listening socket (inherited at accept) and on
/// the dialing socket before its first write ([`configure_socket_buffers`]).
fn configure_socket(stream: &TcpStream) {
    if let Err(e) = stream.set_nodelay(true) {
        tracing::warn!("Failed to set TCP_NODELAY: {}", e);
    }
    let sock = socket2::SockRef::from(stream);
    if let Err(e) = sock.set_tcp_keepalive(
        &socket2::TcpKeepalive::new()
            .with_time(Duration::from_secs(60))
            .with_interval(Duration::from_secs(10)),
    ) {
        tracing::warn!("Failed to set TCP keepalive: {}", e);
    }
    // TCP_USER_TIMEOUT is Linux-only; socket2 does not expose it elsewhere.
    #[cfg(any(target_os = "linux", target_os = "android", target_os = "fuchsia"))]
    if let Err(e) = sock.set_tcp_user_timeout(Some(Duration::from_secs(30))) {
        tracing::warn!("Failed to set TCP_USER_TIMEOUT: {}", e);
    }
}

/// Size the socket buffers. Only safe where no data can be in flight yet: the
/// listening socket *before* `listen()` (accepted sockets inherit the values
/// when the kernel creates them during the handshake) and a freshly dialed
/// socket that has not written its handshake.
fn configure_socket_buffers<'a>(sock: impl Into<socket2::SockRef<'a>>) {
    let sock = sock.into();
    if let Err(e) = sock.set_send_buffer_size(1_048_576) {
        tracing::warn!("Failed to set send buffer size: {}", e);
    }
    if let Err(e) = sock.set_recv_buffer_size(1_048_576) {
        tracing::warn!("Failed to set recv buffer size: {}", e);
    }
}

impl TcpFrameTransport {
    /// Dial the peer, hand it the stream's identity, and start the egress
    /// pump; `retire` goes to the pump.
    fn connect_with(
        &self,
        peer: WorkerId,
        anchor_id: u64,
        session_id: u64,
        retire: Option<crate::streaming::control::SenderClosed>,
    ) -> BoxFuture<'_, Result<Connected>> {
        // The pump reports the stream's retirement only when it holds the
        // stream's flag; without one, the sender reports `Sent` as it queues.
        let retires_on = if retire.is_some() {
            RetiresOn::Transport
        } else {
            RetiresOn::Queue
        };
        let retire = retire.map(RetireGuard::new);
        let peers = self.peers.clone();
        let metrics = self.metrics.clone();
        // Dialed with the transport's runtime entered, so the socket and the
        // tasks a client library spawns belong to it: under
        // `TaskRuntime::Dedicated` that is velo's runtime, not the caller's.
        Box::pin(crate::task_runtime::entered(
            self.tasks.runtime(),
            async move {
                if self.tasks.is_stopped() {
                    return Err(anyhow!("TCP streaming transport shut down"));
                }
                let addr = *peers.get(&peer).ok_or_else(|| {
                    anyhow!(
                        "TCP streaming: peer {} not registered (call register_peer first)",
                        peer
                    )
                })?;

                // Bound the dial and handshake write so an unreachable / stalled
                // peer surfaces as a fast `connect timed out` instead of hanging
                // an attach for the full kernel SYN backoff or longer.
                let mut stream = tokio::time::timeout(TOKEN_READ_TIMEOUT, TcpStream::connect(addr))
                    .await
                    .map_err(|_| {
                        anyhow!(
                            "TCP streaming: connect to peer {} ({}) timed out after {:?}",
                            peer,
                            addr,
                            TOKEN_READ_TIMEOUT
                        )
                    })??;
                configure_socket(&stream);
                configure_socket_buffers(&stream);
                let mut handshake = [0u8; 16];
                handshake[..8].copy_from_slice(&anchor_id.to_be_bytes());
                handshake[8..].copy_from_slice(&session_id.to_be_bytes());
                tokio::time::timeout(TOKEN_READ_TIMEOUT, stream.write_all(&handshake))
                    .await
                    .map_err(|_| {
                        anyhow!(
                            "TCP streaming: handshake write to peer {} ({}) timed out after {:?}",
                            peer,
                            addr,
                            TOKEN_READ_TIMEOUT
                        )
                    })??;

                let (tx, rx) = flume::bounded::<Vec<u8>>(4096);
                let pump_metrics = metrics.get().cloned();

                if !self
                    .tasks
                    .spawn(egress_pump(stream, rx, pump_metrics, retire))
                {
                    return Err(anyhow!("TCP streaming transport shut down"));
                }

                Ok(Connected {
                    tx,
                    retires_on,
                    // The codec's frame limit. `EgressFrame` carries no header,
                    // so an item at this size is exactly what the codec still
                    // encodes.
                    item_limit: Some(crate::streaming::transport::MAX_ITEM_BYTES),
                })
            },
        ))
    }
}

impl FrameTransport for TcpFrameTransport {
    fn key(&self) -> TransportKey {
        self.key.clone()
    }

    fn address(&self) -> WorkerAddress {
        self.local_address.clone()
    }

    fn register(&self, peer_info: &PeerInfo) -> Result<()> {
        let raw = peer_info
            .worker_address()
            .get_entry(self.key.as_str())
            .map_err(|e| anyhow!("decoding peer WorkerAddress: {e}"))?
            .ok_or_else(|| {
                anyhow!(
                    "peer {} has no '{}' streaming endpoint entry",
                    peer_info.worker_id(),
                    self.key
                )
            })?;

        let remote_endpoints =
            parse_endpoints(&raw).map_err(|e| anyhow!("Failed to parse TCP endpoints: {e}"))?;

        let local = self.local_interfaces.get_or_init(|| {
            resolve_advertise_endpoints(self.bind_addr, &self.interface_filter).unwrap_or_default()
        });

        let addr =
            select_best_endpoint(&remote_endpoints, local, self.numa_hint).ok_or_else(|| {
                anyhow!(
                    "no suitable endpoint for peer {} from {:?}",
                    peer_info.worker_id(),
                    remote_endpoints
                )
            })?;

        self.peers.insert(peer_info.worker_id(), addr);
        Ok(())
    }

    fn unregister(&self, instance_id: velo_ext::InstanceId) {
        self.peers.remove(&instance_id.worker_id());
    }

    fn bind(&self, anchor_id: u64, session_id: u64) -> BoxFuture<'_, Result<Bound>> {
        let registry = self.registry.clone();
        Box::pin(async move {
            if self.tasks.is_stopped() {
                return Err(anyhow!("TCP streaming transport shut down"));
            }
            let (frame_tx, frame_rx) = flume::bounded::<Vec<u8>>(4096);
            registry.insert((anchor_id, session_id), PendingStream { frame_tx });

            // Expire the slot if no peer connects within ACCEPT_TIMEOUT.
            let expiry_registry = registry.clone();
            if !self.tasks.spawn(async move {
                tokio::time::sleep(ACCEPT_TIMEOUT).await;
                if expiry_registry.remove(&(anchor_id, session_id)).is_some() {
                    tracing::warn!(
                        "TCP streaming: session anchor={} session={} expired before peer connected",
                        anchor_id,
                        session_id
                    );
                }
            }) {
                registry.remove(&(anchor_id, session_id));
                return Err(anyhow!("TCP streaming transport shut down"));
            }

            Ok(Bound::uncredited(frame_rx))
        })
    }

    fn connect(
        &self,
        peer: WorkerId,
        anchor_id: u64,
        session_id: u64,
        retire: Option<crate::streaming::control::SenderClosed>,
    ) -> BoxFuture<'_, Result<Connected>> {
        self.connect_with(peer, anchor_id, session_id, retire)
    }
}

#[cfg(test)]
impl TcpFrameTransport {
    /// Whether an address is cached for `peer`, for tests outside this module.
    pub(crate) fn knows_peer(&self, peer: WorkerId) -> bool {
        self.peers.contains_key(&peer)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use velo_ext::InstanceId;

    /// Build a PeerInfo whose worker_id is xxh3_64-derived from the random
    /// InstanceId — accept whatever WorkerId comes out and use it as the
    /// connect() target so register/connect cache lookups stay consistent.
    fn fresh_peer(address: WorkerAddress) -> (WorkerId, PeerInfo) {
        let inst = InstanceId::new_v4();
        let wid = inst.worker_id();
        (wid, PeerInfo::new(inst, address))
    }

    #[tokio::test]
    async fn shutdown_closes_listener_pending_binds_and_idle_connections() {
        let server = TcpFrameTransport::new(std::net::Ipv4Addr::LOCALHOST.into())
            .await
            .unwrap();
        let addr = server.bound_addr();
        let pending = server.bind(1, 1).await.unwrap().rx;
        let mut idle = TcpStream::connect(addr).await.unwrap();
        tokio::time::timeout(Duration::from_secs(2), server.shutdown())
            .await
            .unwrap();
        assert!(pending.is_disconnected());
        assert!(server.bind(2, 2).await.is_err());
        let mut byte = [0];
        let closed = tokio::time::timeout(Duration::from_secs(2), idle.read(&mut byte))
            .await
            .unwrap();
        assert!(matches!(closed, Ok(0) | Err(_)));
        let _listener = TcpListener::bind(addr)
            .await
            .expect("listener released before shutdown returns");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn round_trip_via_register_and_connect() {
        let server = TcpFrameTransport::default_bound().await.unwrap();
        let client = TcpFrameTransport::default_bound().await.unwrap();

        let (server_worker, server_peer) = fresh_peer(server.address());
        let (client_worker, client_peer) = fresh_peer(client.address());
        client.register(&server_peer).unwrap();
        server.register(&client_peer).unwrap();
        let _ = client_worker; // currently unused on this side

        // Server binds, client connects.
        let rx = server.bind(42, 7).await.unwrap().rx;
        let tx = client.connect(server_worker, 42, 7, None).await.unwrap().tx;

        let frame_bytes =
            rmp_serde::to_vec(&crate::streaming::frame::StreamFrame::<u32>::Item(99)).unwrap();
        tx.send_async(frame_bytes.clone()).await.unwrap();

        let received = tokio::time::timeout(Duration::from_secs(5), rx.recv_async())
            .await
            .expect("recv timeout")
            .expect("channel closed");
        assert_eq!(received, frame_bytes);
        // Public transport handles may go away before retained channels finish.
        drop(server);
        drop(client);
        let finalized = crate::streaming::sender::cached_finalized().clone();
        tx.send_async(finalized.clone()).await.unwrap();
        drop(tx);
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), rx.recv_async())
                .await
                .expect("retained stream stalled after transport drop")
                .unwrap(),
            finalized
        );
    }

    /// `unregister` drops the cached address: `connect` then fails as for a
    /// peer never registered, and a new `register` makes it work again.
    #[tokio::test(flavor = "multi_thread")]
    async fn unregister_forgets_the_peers_address() {
        let server = TcpFrameTransport::default_bound().await.unwrap();
        let client = TcpFrameTransport::default_bound().await.unwrap();
        let (server_worker, server_peer) = fresh_peer(server.address());
        client.register(&server_peer).unwrap();
        client.unregister(server_peer.instance_id());
        let err = client.connect(server_worker, 1, 1, None).await.unwrap_err();
        assert!(format!("{err}").contains("not registered"), "{err}");

        client.register(&server_peer).unwrap();
        let _rx = server.bind(1, 1).await.unwrap().rx;
        client.connect(server_worker, 1, 1, None).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn unknown_session_is_rejected() {
        let transport = TcpFrameTransport::default_bound().await.unwrap();
        let rx = transport.bind(1, 1).await.unwrap().rx;

        // Connect manually with a wrong session_id handshake.
        let addr = transport.bound_addr();
        let mut stream = TcpStream::connect(addr).await.unwrap();
        let mut wrong = [0u8; 16];
        wrong[..8].copy_from_slice(&1u64.to_be_bytes());
        wrong[8..].copy_from_slice(&999u64.to_be_bytes());
        stream.write_all(&wrong).await.unwrap();

        let result = tokio::time::timeout(Duration::from_millis(500), rx.recv_async()).await;
        assert!(
            result.is_err(),
            "should not receive frames from invalid handshake"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn dropped_sentinel_injected_on_abrupt_close() {
        let server = TcpFrameTransport::default_bound().await.unwrap();
        let client = TcpFrameTransport::default_bound().await.unwrap();
        let (server_worker, server_peer) = fresh_peer(server.address());
        client.register(&server_peer).unwrap();

        let rx = server.bind(1, 1).await.unwrap().rx;
        let tx = client.connect(server_worker, 1, 1, None).await.unwrap().tx;
        let frame = rmp_serde::to_vec(&crate::streaming::frame::StreamFrame::<String>::Item(
            "data".to_string(),
        ))
        .unwrap();
        tx.send_async(frame.clone()).await.unwrap();
        drop(tx);

        let received = tokio::time::timeout(Duration::from_secs(5), rx.recv_async())
            .await
            .expect("timeout")
            .expect("channel closed");
        assert_eq!(received, frame);

        let sentinel = tokio::time::timeout(Duration::from_secs(5), rx.recv_async())
            .await
            .expect("timeout waiting for Dropped sentinel")
            .expect("channel closed before Dropped sentinel");
        assert_eq!(
            sentinel.as_slice(),
            crate::streaming::sender::cached_dropped().as_slice(),
            "should receive Dropped sentinel after abrupt close"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn no_extra_dropped_after_finalized() {
        let server = TcpFrameTransport::default_bound().await.unwrap();
        let client = TcpFrameTransport::default_bound().await.unwrap();
        let (server_worker, server_peer) = fresh_peer(server.address());
        client.register(&server_peer).unwrap();

        let rx = server.bind(1, 1).await.unwrap().rx;
        let tx = client.connect(server_worker, 1, 1, None).await.unwrap().tx;

        let finalized =
            rmp_serde::to_vec(&crate::streaming::frame::StreamFrame::<()>::Finalized).unwrap();
        tx.send_async(finalized.clone()).await.unwrap();
        drop(tx);

        let received = tokio::time::timeout(Duration::from_secs(5), rx.recv_async())
            .await
            .expect("timeout")
            .expect("channel closed");
        assert_eq!(received, finalized);

        let result = tokio::time::timeout(Duration::from_secs(2), rx.recv_async()).await;
        match result {
            Ok(Ok(extra)) => {
                assert_ne!(
                    extra.as_slice(),
                    crate::streaming::sender::cached_dropped().as_slice(),
                    "should not inject Dropped after Finalized"
                );
            }
            Ok(Err(_)) => {} // channel closed — expected
            Err(_) => {}     // timeout — also fine
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn shared_listener_serves_many_concurrent_streams() {
        let server = TcpFrameTransport::default_bound().await.unwrap();
        let client = TcpFrameTransport::default_bound().await.unwrap();
        let (server_worker, server_peer) = fresh_peer(server.address());
        client.register(&server_peer).unwrap();

        let mut handles = Vec::new();
        for i in 0u64..32 {
            let server = server.clone();
            let client = client.clone();
            handles.push(tokio::spawn(async move {
                let rx = server.bind(i, 0).await.unwrap().rx;
                let tx = client.connect(server_worker, i, 0, None).await.unwrap().tx;
                let payload =
                    rmp_serde::to_vec(&crate::streaming::frame::StreamFrame::<u64>::Item(i))
                        .unwrap();
                tx.send_async(payload.clone()).await.unwrap();
                let received = tokio::time::timeout(Duration::from_secs(5), rx.recv_async())
                    .await
                    .expect("recv timeout")
                    .expect("channel closed");
                assert_eq!(received, payload);
            }));
        }
        for h in handles {
            h.await.unwrap();
        }
    }

    /// A peer that is only a listener: the kernel completes the handshake and
    /// takes what its buffers hold, and then the pump blocks. Registered under
    /// `client`'s key, the way a real peer's address is.
    fn raw_peer(
        client: &TcpFrameTransport,
        listener: &std::net::TcpListener,
    ) -> (WorkerId, PeerInfo) {
        let addr = listener.local_addr().unwrap();
        let endpoints = resolve_advertise_endpoints(addr, &InterfaceFilter::default()).unwrap();
        let encoded = rmp_serde::to_vec(&endpoints).unwrap();
        let mut builder = WorkerAddressBuilder::new();
        builder.add_entry(client.key().as_str(), encoded).unwrap();
        fresh_peer(builder.build().unwrap())
    }

    fn item(len: usize) -> Vec<u8> {
        rmp_serde::to_vec(&crate::streaming::frame::StreamFrame::Item(vec![0u8; len])).unwrap()
    }

    fn retired(
        closed: &crate::streaming::control::SenderClosed,
    ) -> impl std::future::Future<Output = crate::streaming::Retirement> + '_ {
        crate::streaming::Retired::new(closed.clone())
    }

    /// The pump reports the stream's retirement: `Discarded` when the socket
    /// goes before the terminal is written, `Sent` once the terminal is on
    /// the socket. While the peer does not read, the terminal waits behind
    /// the frames the kernel cannot take, and the stream is not retired. A
    /// sender that reported as it queued the terminal would say `Sent` here,
    /// with the terminal still on this node.
    ///
    /// The first peer never reads, so its window stays at zero, and the
    /// socket's 30 s `TCP_USER_TIMEOUT` (`configure_socket`) aborts the
    /// connection if the test is still queueing frames then. Encoding a 1 MiB
    /// frame is about a million msgpack integers, slow in a debug build on a
    /// busy host, so the test encodes one frame before it connects and queues
    /// copies of it. The waits for retirement only catch a hang; they do not
    /// check speed.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_pump_retires_the_stream_once_it_wrote_the_terminal() {
        use crate::streaming::Retirement;
        use futures::FutureExt;
        // Well past what loopback buffers hold on any OS, so the pump blocks
        // with the terminal still queued behind it.
        const FRAMES: usize = 64;
        const PAYLOAD: usize = 1 << 20;
        const HANG: Duration = Duration::from_secs(60);
        let frame = item(PAYLOAD);
        let client = TcpFrameTransport::default_bound().await.unwrap();

        // The peer closes first.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let (peer, info) = raw_peer(&client, &listener);
        client.register(&info).unwrap();
        let closed = crate::streaming::control::SenderClosed::default();
        let tx = client
            .connect(peer, 1, 1, Some(closed.clone()))
            .await
            .unwrap()
            .tx;
        for _ in 0..FRAMES {
            tx.send_async(frame.clone()).await.unwrap();
        }
        tx.send_async(crate::streaming::sender::cached_finalized().clone())
            .await
            .unwrap();
        assert_eq!(
            retired(&closed).now_or_never(),
            None,
            "the terminal is queued behind frames the peer has not taken"
        );
        drop(listener);
        assert_eq!(
            tokio::time::timeout(HANG, retired(&closed)).await,
            Ok(Retirement::Discarded)
        );

        // The peer reads everything.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let (peer, info) = raw_peer(&client, &listener);
        client.register(&info).unwrap();
        let drained = std::thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            std::io::copy(&mut socket, &mut std::io::sink()).unwrap_or(0)
        });
        let closed = crate::streaming::control::SenderClosed::default();
        let tx = client
            .connect(peer, 2, 2, Some(closed.clone()))
            .await
            .unwrap()
            .tx;
        for _ in 0..FRAMES {
            tx.send_async(frame.clone()).await.unwrap();
        }
        tx.send_async(crate::streaming::sender::cached_finalized().clone())
            .await
            .unwrap();
        assert_eq!(
            tokio::time::timeout(HANG, retired(&closed)).await,
            Ok(Retirement::Sent)
        );
        drop(tx);
        assert!(drained.join().unwrap() > (FRAMES * PAYLOAD) as u64);
    }
}
