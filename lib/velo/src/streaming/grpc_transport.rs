// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! gRPC-based [`FrameTransport`] backed by the VeloStreaming proto service.
//!
//! Hosts a single shared tonic server per instance with per-(anchor, session)
//! routing via [`dashmap::DashMap`]. Each `bind()` call registers a routing
//! slot keyed by `(anchor_id, session_id)`; each `connect()` call opens a
//! bidirectional gRPC stream and routes frames to the bound receiver.
//!
//! Endpoint resolution: there is no endpoint string in the streaming attach
//! handshake. The transport advertises its listener interface(s) via
//! `address`. Peers are registered via `register`, which
//! caches a [`SocketAddr`] keyed by [`WorkerId`]. `connect` looks up
//! the cached SocketAddr and dials it.

use std::net::SocketAddr;
use std::sync::Arc;

use super::tasks::StreamTasks;
use anyhow::{Result, anyhow};
use dashmap::DashMap;
use futures::StreamExt;
use futures::future::BoxFuture;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Request, Response, Status, Streaming};
use velo_ext::{PeerInfo, TransportKey, WorkerAddress, WorkerId};

mod connection;

use crate::streaming::control::RetireGuard;
use crate::streaming::sender::RetiresOn;
use crate::streaming::transport::{Bound, Connected, FrameTransport};
use crate::transports::address::WorkerAddressBuilder;
use crate::transports::utils::interfaces::{
    InterfaceEndpoint, InterfaceFilter, parse_endpoints, resolve_advertise_endpoints,
    select_best_endpoint,
};

// ---------------------------------------------------------------------------
// Proto-generated code
// ---------------------------------------------------------------------------

pub(crate) mod proto {
    tonic::include_proto!("velo.streaming.v1");
}

use proto::{
    FramedData,
    velo_streaming_client::VeloStreamingClient,
    velo_streaming_server::{VeloStreaming, VeloStreamingServer},
};

/// Default streaming-transport key for gRPC. Matches the `tcp-stream`
/// convention so streaming entries don't collide with messenger entries in
/// the WorkerAddress map.
pub const GRPC_STREAM_KEY: &str = "grpc-stream";

const ANCHOR_ID_META: &str = "x-anchor-id";
const SESSION_ID_META: &str = "x-session-id";

/// How long the client-side frame pump waits, after half-closing the request
/// stream, for the server to end its response — the acknowledgement that every
/// frame (including the terminal sentinel) was handed to the consumer.
///
/// Sized above the consumer's own liveness budget
/// (`DETECTION_MULTIPLIER * heartbeat_interval`, 15s at the protocol defaults)
/// so the heartbeat watchdog is what reports a wedged consumer, not this.
const TERMINAL_ACK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(20);

use crate::streaming::transport::MAX_ITEM_BYTES;

/// Room for the protobuf envelope around an item at the limit: a few bytes
/// of field tags and lengths, with margin to spare.
const MESSAGE_ENVELOPE: usize = 64 * 1024;

/// How long `shutdown` lets open HTTP/2 connections finish GOAWAY before it
/// cancels connection I/O. A clean close takes one round trip; this bounds the case
/// where a peer never answers.
const SERVER_CLOSE_GRACE: std::time::Duration = std::time::Duration::from_secs(1);

use crate::streaming::sender::is_terminal_sentinel;

// ---------------------------------------------------------------------------
// GrpcStreamingService (server-side handler)
// ---------------------------------------------------------------------------

/// Routing key: (anchor_id, session_id) -> per-stream Sender.
type SessionRouting = DashMap<(u64, u64), flume::Sender<Vec<u8>>>;

#[derive(Clone)]
struct GrpcStreamingService {
    tasks: StreamTasks,
    routing: Arc<SessionRouting>,
    metrics: Arc<std::sync::OnceLock<Arc<crate::observability::VeloMetrics>>>,
}

#[tonic::async_trait]
impl VeloStreaming for GrpcStreamingService {
    type StreamStream =
        std::pin::Pin<Box<dyn futures::Stream<Item = Result<FramedData, Status>> + Send + 'static>>;

    async fn stream(
        &self,
        request: Request<Streaming<FramedData>>,
    ) -> Result<Response<Self::StreamStream>, Status> {
        let anchor_id = read_u64_meta(&request, ANCHOR_ID_META).map_err(|boxed| *boxed)?;
        let session_id = read_u64_meta(&request, SESSION_ID_META).map_err(|boxed| *boxed)?;

        let frame_tx = match self.routing.remove(&(anchor_id, session_id)) {
            Some((_, tx)) => tx,
            None => {
                return Err(Status::not_found(format!(
                    "no routing slot for (anchor_id={}, session_id={})",
                    anchor_id, session_id
                )));
            }
        };

        let mut stream = request.into_inner();
        let metrics = self.metrics.get().cloned();

        // The pump stays on its own task so that an abrupt client disconnect
        // (RST_STREAM, killed peer) still runs the `Dropped` injection below —
        // if it lived inside the response body it would simply be dropped
        // mid-poll and the consumer would be left waiting on the 15s heartbeat
        // watchdog instead.
        // `true` once every request frame reached the consumer's channel;
        // `false`, or dropped, when the consumer left first.
        let (done_tx, done_rx) = tokio::sync::oneshot::channel::<bool>();
        if !self.tasks.spawn(async move {
            let mut last_was_terminal = false;
            let mut frames_seen = 0u64;
            let mut end_reason = "end-of-stream";
            while let Some(result) = stream.next().await {
                match result {
                    Ok(framed) => {
                        frames_seen += 1;
                        let payload = framed.payload;
                        last_was_terminal = is_terminal_sentinel(&payload);
                        // Try non-blocking first so we can record server-pump
                        // backpressure on the slow path before falling through
                        // to send_async. The bind-side frame channel is
                        // bounded(4096); it begins to fill once reader_pump
                        // has saturated the per-anchor channel above it.
                        match frame_tx.try_send(payload) {
                            Ok(()) => {}
                            Err(flume::TrySendError::Full(b)) => {
                                if let Some(m) = metrics.as_ref() {
                                    m.record_server_pump_backpressure();
                                }
                                if frame_tx.send_async(b).await.is_err() {
                                    // Consumer dropped: no Dropped injection.
                                    let _ = done_tx.send(false);
                                    return;
                                }
                            }
                            Err(flume::TrySendError::Disconnected(_)) => {
                                let _ = done_tx.send(false);
                                return;
                            }
                        }
                    }
                    Err(e) => {
                        end_reason = "recv-error";
                        tracing::warn!(
                            "gRPC streaming recv error for anchor={} session={}: {}",
                            anchor_id,
                            session_id,
                            e
                        );
                        break;
                    }
                }
            }
            if !last_was_terminal {
                // Mirrors the TCP server pump's warning. Without it the only
                // trace of a lost terminal sentinel is a bare `SenderDropped`
                // surfacing to the consumer with no way to tell it apart from
                // the heartbeat watchdog or a genuine producer crash.
                tracing::warn!(
                    anchor_id,
                    session_id,
                    frames_seen,
                    end_reason,
                    "gRPC server pump: last frame was not a terminal sentinel, injecting Dropped"
                );
                let _ = frame_tx
                    .send_async(crate::streaming::sender::cached_dropped().clone())
                    .await;
            }
            // Release the client's post-terminal drain (see `connect`). This
            // fires only after every request frame has been handed to the
            // consumer's channel, so the client observing end-of-response is a
            // genuine delivery acknowledgement. A stream that ended without
            // its terminal (a receive error, such as a frame over the decode
            // limit) was not taken: the client's pump must not report it
            // sent, so the call ends with an error instead.
            let _ = done_tx.send(last_was_terminal);
        }) {
            return Err(Status::unavailable("streaming transport shut down"));
        }

        // The response carries no items; it exists purely so that its
        // completion (the gRPC trailers) signals "request stream fully
        // consumed". Returning an already-empty stream here would let tonic
        // send the trailers before the request body was read, which is what
        // made the client's teardown race the delivery of its last frames.
        // A consumer that left, a stream that ended without its terminal, or
        // a pump dropped with the transport, ends the call with an error
        // instead: the client's pump then reports the stream discarded, not
        // sent for frames nobody took.
        let response_stream = futures::stream::once(done_rx).filter_map(|taken| {
            std::future::ready(match taken {
                Ok(true) => None::<Result<FramedData, Status>>,
                _ => Some(Err(Status::aborted(
                    "the server did not take the whole stream",
                ))),
            })
        });

        Ok(Response::new(Box::pin(response_stream)))
    }
}

fn read_u64_meta<T>(request: &Request<T>, name: &str) -> Result<u64, Box<Status>> {
    let meta = request.metadata().get(name).ok_or_else(|| {
        Box::new(Status::invalid_argument(format!(
            "missing {} metadata header",
            name
        )))
    })?;
    let s = meta.to_str().map_err(|_| {
        Box::new(Status::invalid_argument(format!(
            "{} metadata is not valid UTF-8",
            name
        )))
    })?;
    s.parse::<u64>().map_err(|_| {
        Box::new(Status::invalid_argument(format!(
            "{} is not a valid u64",
            name
        )))
    })
}

// ---------------------------------------------------------------------------
// GrpcFrameTransport (public API)
// ---------------------------------------------------------------------------

/// The per-stream gRPC transport, providing per-(anchor, session) routing via
/// a shared tonic server.
pub(crate) struct GrpcFrameTransport {
    key: TransportKey,
    bind_addr: SocketAddr,
    local_address: WorkerAddress,
    local_interfaces: std::sync::OnceLock<Vec<InterfaceEndpoint>>,
    interface_filter: InterfaceFilter,
    numa_hint: Option<u32>,
    peers: Arc<DashMap<WorkerId, SocketAddr>>,
    routing: Arc<SessionRouting>,
    listener_cancel: tokio_util::sync::CancellationToken,
    tasks: StreamTasks,
    connections: tokio_util::task::TaskTracker,
    /// Optional metrics handle. Set once by the Velo builder via
    /// [`Self::set_metrics`] before any bind/connect.
    metrics: Arc<std::sync::OnceLock<Arc<crate::observability::VeloMetrics>>>,
}

impl GrpcFrameTransport {
    /// Construct with a custom transport key, interface filter, and NUMA hint.
    pub async fn with_config(
        bind_addr: SocketAddr,
        key: TransportKey,
        interface_filter: InterfaceFilter,
        numa_hint: Option<u32>,
    ) -> Result<Arc<Self>> {
        let routing: Arc<SessionRouting> = Arc::new(DashMap::new());
        let tasks = StreamTasks::default();
        let connections = tokio_util::task::TaskTracker::new();
        let listener_cancel = tokio_util::sync::CancellationToken::new();
        let metrics: Arc<std::sync::OnceLock<Arc<crate::observability::VeloMetrics>>> =
            Arc::new(std::sync::OnceLock::new());

        let listener = tokio::net::TcpListener::bind(bind_addr).await?;
        let bound_addr = listener.local_addr()?;

        let endpoints = resolve_advertise_endpoints(bound_addr, &interface_filter)?;
        let encoded = rmp_serde::to_vec(&endpoints)
            .map_err(|e| anyhow!("Failed to encode interface endpoints: {e}"))?;
        let mut addr_builder = WorkerAddressBuilder::new();
        addr_builder
            .add_entry(key.as_str(), encoded)
            .map_err(|e| anyhow!("Failed to build WorkerAddress entry: {e}"))?;
        let local_address = addr_builder
            .build()
            .map_err(|e| anyhow!("Failed to build WorkerAddress: {e}"))?;

        let service = GrpcStreamingService {
            tasks: tasks.clone(),
            routing: routing.clone(),
            metrics: metrics.clone(),
        };

        let cancel = listener_cancel.clone();
        let accepted = connections.clone();
        tasks.spawn_until_done(async move {
            let force_close = tokio_util::sync::CancellationToken::new();
            // Also close accepted sockets if serving exits with an error.
            let _close_connections = force_close.clone().drop_guard();
            let incoming = TcpListenerStream::new(listener).map(|socket| {
                socket.map(|socket| {
                    connection::Connection::new(socket, force_close.clone(), accepted.token())
                })
            });
            let server = tonic::transport::Server::builder().add_service(
                VeloStreamingServer::new(service)
                    .max_decoding_message_size(MAX_ITEM_BYTES + MESSAGE_ENVELOPE),
            );
            let serve = server.serve_with_incoming_shutdown(incoming, cancel.cancelled());
            tokio::pin!(serve);
            let grace_expired = async {
                cancel.cancelled().await;
                tokio::time::sleep(SERVER_CLOSE_GRACE).await;
            };
            let result = tokio::select! {
                result = &mut serve => result,
                () = grace_expired => {
                    // Dropping `serve` would leave tonic's connection tasks alive.
                    // Interrupt their I/O, then let the server join them.
                    force_close.cancel();
                    serve.await
                }
            };
            if let Err(error) = result {
                tracing::warn!(%error, "GrpcFrameTransport server failed");
            }
        });

        Ok(Arc::new(Self {
            key,
            bind_addr: bound_addr,
            local_address,
            local_interfaces: std::sync::OnceLock::new(),
            interface_filter,
            numa_hint,
            peers: Arc::new(DashMap::new()),
            routing,
            listener_cancel,
            tasks,
            connections,
            metrics,
        }))
    }

    /// Install a metrics handle. Called by the Velo builder before any
    /// `bind`/`connect`. No-op if already set.
    pub(crate) fn set_metrics(&self, metrics: Arc<crate::observability::VeloMetrics>) {
        let _ = self.metrics.set(metrics);
    }

    /// Convenience constructor: `grpc-stream` key, `InterfaceFilter::All`,
    /// no NUMA hint, bound on the given IP at port 0.
    pub async fn new(bind_addr: SocketAddr) -> Result<Arc<Self>> {
        Self::with_config(
            bind_addr,
            TransportKey::new(GRPC_STREAM_KEY),
            InterfaceFilter::All,
            None,
        )
        .await
    }

    /// Convenience: bind on `0.0.0.0:0`.
    #[cfg(test)]
    pub(crate) async fn default_new() -> Result<Arc<Self>> {
        Self::new("0.0.0.0:0".parse().unwrap()).await
    }

    /// The bound listener address, for tests that dial it directly.
    #[cfg(test)]
    pub(crate) fn bound_addr(&self) -> SocketAddr {
        self.bind_addr
    }

    pub(crate) fn stop(&self) {
        self.listener_cancel.cancel();
        self.tasks.stop();
        self.routing.clear();
    }

    pub(crate) async fn shutdown(&self) {
        self.stop();
        self.tasks.wait().await;
        self.connections.close();
        self.connections.wait().await;
    }
}

impl Drop for GrpcFrameTransport {
    fn drop(&mut self) {
        self.listener_cancel.cancel();
    }
}

impl GrpcFrameTransport {
    /// Open the call and start the pump; `retire` goes to the pump, which
    /// reports `Sent` once the server has taken the terminal, and drops it,
    /// as `Discarded`, on every other exit.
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
        // Dialed with the transport's runtime entered, so the socket and the
        // tasks a client library spawns belong to it: under
        // `TaskRuntime::Dedicated` that is velo's runtime, not the caller's.
        Box::pin(crate::task_runtime::entered(
            self.tasks.runtime(),
            async move {
                if self.tasks.is_stopped() {
                    return Err(anyhow!("gRPC streaming transport shut down"));
                }
                let addr = *peers.get(&peer).ok_or_else(|| {
                    anyhow!(
                        "gRPC streaming: peer {} not registered (call register_peer first)",
                        peer
                    )
                })?;

                let channel = tonic::transport::Channel::from_shared(format!("http://{}", addr))?
                    .connect()
                    .await?;

                let mut client = VeloStreamingClient::new(channel)
                    .max_encoding_message_size(MAX_ITEM_BYTES + MESSAGE_ENVELOPE);

                let (mpsc_tx, mpsc_rx) = tokio::sync::mpsc::channel::<FramedData>(256);
                let (frame_tx, frame_rx) = flume::bounded::<Vec<u8>>(4096);

                let request_stream = tokio_stream::wrappers::ReceiverStream::new(mpsc_rx);

                let mut request = Request::new(request_stream);
                request.metadata_mut().insert(
                    ANCHOR_ID_META,
                    anchor_id
                        .to_string()
                        .parse()
                        .map_err(|_| anyhow!("failed to encode anchor_id as metadata"))?,
                );
                request.metadata_mut().insert(
                    SESSION_ID_META,
                    session_id
                        .to_string()
                        .parse()
                        .map_err(|_| anyhow!("failed to encode session_id as metadata"))?,
                );

                let response = client
                    .stream(request)
                    .await
                    .map_err(|status| anyhow!("gRPC stream rejected: {}", status))?;

                if !self.tasks.spawn(async move {
                // Hold the inbound half (and thus the underlying H2 bidi call)
                // for as long as we are pumping frames; dropping it sends
                // RST_STREAM and cancels the call.
                let mut inbound = response.into_inner();
                let mut sent_terminal = false;
                while let Ok(payload) = frame_rx.recv_async().await {
                    let is_terminal = is_terminal_sentinel(&payload);
                    let framed = FramedData {
                        preamble: vec![],
                        header: vec![],
                        payload,
                    };
                    if mpsc_tx.send(framed).await.is_err() {
                        break;
                    }
                    // Mirror TCP: after pushing a terminal sentinel (Finalized
                    // / Dropped / Detached / TransportError), exit the pump.
                    // Any frame still queued behind the terminal (e.g. a
                    // heartbeat that snuck through between cancel and drop)
                    // would otherwise reach the server and be interpreted as
                    // the new last frame, causing the server to inject Dropped
                    // on close -- which kills a reattached session.
                    if is_terminal {
                        sent_terminal = true;
                        break;
                    }
                }

                // Half-close the request stream: this is the gRPC equivalent of
                // the TCP pump's `shutdown()` and is what makes the server's
                // `stream.next()` return `None`.
                drop(mpsc_tx);

                // Then wait for the server to end its response. `mpsc_tx.send`
                // only queues into a 256-slot channel — it says nothing about
                // whether the bytes reached the wire — and tearing the call
                // down here cancels the H2 stream, discarding whatever is still
                // buffered. On a short stream this routinely threw away *every*
                // frame including the terminal sentinel, leaving the server to
                // inject `Dropped` and the consumer to fail with
                // `StreamError::SenderDropped` even though the producer had
                // finalized cleanly. The server completes its response only
                // after consuming the whole request stream, so end-of-response
                // is the acknowledgement that the terminal sentinel landed.
                let drain = async {
                    while let Some(next) = inbound.next().await {
                        if let Err(status) = next {
                            tracing::debug!(
                                anchor_id,
                                session_id,
                                %status,
                                "gRPC streaming: error draining response after terminal sentinel"
                            );
                            return false;
                        }
                    }
                    true
                };
                match tokio::time::timeout(TERMINAL_ACK_TIMEOUT, drain).await {
                    // The server took the whole request stream, terminal
                    // included: the stream retires as sent. Anything else
                    // drops the guard, as discarded.
                    Ok(true) if sent_terminal => {
                        if let Some(retire) = retire {
                            retire.sent();
                        }
                    }
                    Ok(_) => {}
                    Err(_) => {
                        // Only reachable when the consumer has wedged its own
                        // channel: the server pump is blocked forwarding a frame,
                        // so it never completes the call. Give up rather than leak
                        // the task; the consumer's heartbeat watchdog is the
                        // backstop from here.
                        tracing::warn!(
                            anchor_id,
                            session_id,
                            timeout_ms = TERMINAL_ACK_TIMEOUT.as_millis() as u64,
                            "gRPC streaming: timed out waiting for the server to acknowledge the \
                             terminal sentinel"
                        );
                    }
                }
            }) {
                return Err(anyhow!("gRPC streaming transport shut down"));
            }

                Ok(Connected {
                    tx: frame_tx,
                    retires_on,
                    item_limit: Some(MAX_ITEM_BYTES),
                })
            },
        ))
    }
}

impl FrameTransport for GrpcFrameTransport {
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
            parse_endpoints(&raw).map_err(|e| anyhow!("Failed to parse gRPC endpoints: {e}"))?;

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
        let routing = self.routing.clone();
        Box::pin(async move {
            if self.tasks.is_stopped() {
                return Err(anyhow!("gRPC streaming transport shut down"));
            }
            let (frame_tx, frame_rx) = flume::bounded::<Vec<u8>>(4096);
            if routing.insert((anchor_id, session_id), frame_tx).is_some() {
                tracing::warn!(
                    anchor_id,
                    session_id,
                    "GrpcFrameTransport::bind overwrote an existing routing entry; \
                     previous frame_tx dropped (consumer will see channel close)"
                );
            }
            if self.tasks.is_stopped() {
                routing.remove(&(anchor_id, session_id));
                return Err(anyhow!("gRPC streaming transport shut down"));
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
mod tests {
    use std::time::Duration;

    use super::*;
    use velo_ext::InstanceId;

    fn fresh_peer(address: WorkerAddress) -> (WorkerId, PeerInfo) {
        let inst = InstanceId::new_v4();
        let wid = inst.worker_id();
        (wid, PeerInfo::new(inst, address))
    }

    #[tokio::test]
    async fn shutdown_closes_listener_binds_and_active_pumps() {
        let server = GrpcFrameTransport::new("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let addr = server.bound_addr();
        let pending = server.bind(1, 1).await.unwrap().rx;
        let active = server.bind(2, 2).await.unwrap().rx;
        let client = GrpcFrameTransport::new("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let (peer, info) = fresh_peer(server.address());
        client.register(&info).unwrap();
        let sender = client.connect(peer, 2, 2, None).await.unwrap().tx;
        sender.send_async(b"data".to_vec()).await.unwrap();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), active.recv_async())
                .await
                .unwrap()
                .unwrap(),
            b"data"
        );
        tokio::time::timeout(Duration::from_secs(2), server.shutdown())
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(2), client.shutdown())
            .await
            .unwrap();
        assert!(sender.is_disconnected());
        assert!(active.is_disconnected());
        assert!(pending.is_disconnected());
        assert!(server.bind(2, 2).await.is_err());
        let _listener = tokio::net::TcpListener::bind(addr)
            .await
            .expect("listener released before shutdown returns");
    }

    /// A peer that opens TCP to the stream port and never sends the HTTP/2
    /// preface (a health check, a port scan, a peer that died mid-handshake)
    /// must not hold shutdown open. tonic's graceful shutdown waits for every
    /// connection, and hyper cannot send GOAWAY before the handshake ends, so
    /// waiting for the server task alone never returns.
    #[tokio::test]
    async fn shutdown_does_not_wait_for_silent_connection() {
        let server = GrpcFrameTransport::new("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let addr = server.bound_addr();
        let mut silent = tokio::net::TcpStream::connect(addr).await.unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            while server.connections.is_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("connection was not accepted");
        tokio::time::timeout(Duration::from_secs(5), server.shutdown())
            .await
            .expect("shutdown waited for a connection that never spoke HTTP/2");
        assert!(server.connections.is_empty());
        let closed = tokio::time::timeout(
            Duration::from_secs(1),
            tokio::io::AsyncReadExt::read_to_end(&mut silent, &mut Vec::new()),
        )
        .await
        .expect("accepted socket stayed open after shutdown");
        if let Err(error) = closed {
            assert_eq!(error.kind(), std::io::ErrorKind::ConnectionReset);
        }
        let _listener = tokio::net::TcpListener::bind(addr)
            .await
            .expect("listener released before shutdown returns");
    }

    /// Regression: the streaming RPC must not complete its response until it
    /// has consumed the whole request stream.
    ///
    /// `connect`'s frame pump uses end-of-response as the acknowledgement that
    /// its terminal sentinel reached the consumer. When the handler answered
    /// with an already-empty stream, tonic sent the trailers before reading the
    /// request body, so the pump had nothing to wait on: it queued its frames
    /// into a 256-slot channel and tore the call down, discarding whatever had
    /// not yet been flushed. On a short stream that routinely threw away *every*
    /// frame including the terminal, and the server — having seen a request
    /// stream that ended without a sentinel — injected `Dropped`. The consumer
    /// then failed with `SenderDropped` despite a clean `finalize()`.
    #[tokio::test(flavor = "multi_thread")]
    async fn response_completes_only_after_request_stream_drains() {
        let server = GrpcFrameTransport::default_new().await.unwrap();
        let rx = server.bind(9, 4).await.unwrap().rx;

        let addr = SocketAddr::new(
            std::net::Ipv4Addr::LOCALHOST.into(),
            server.bound_addr().port(),
        );
        let channel = tonic::transport::Channel::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect()
            .await
            .unwrap();
        let mut client = VeloStreamingClient::new(channel);

        let (tx, req_rx) = tokio::sync::mpsc::channel::<FramedData>(8);
        let mut request = Request::new(tokio_stream::wrappers::ReceiverStream::new(req_rx));
        request
            .metadata_mut()
            .insert(ANCHOR_ID_META, "9".parse().unwrap());
        request
            .metadata_mut()
            .insert(SESSION_ID_META, "4".parse().unwrap());
        let mut inbound = client.stream(request).await.unwrap().into_inner();

        let framed = |payload: Vec<u8>| FramedData {
            preamble: vec![],
            header: vec![],
            payload,
        };

        // A frame lands, but the request stream is still open: the call must
        // stay open too, or the client has no delivery acknowledgement to wait
        // on before tearing the stream down.
        tx.send(framed(b"frame".to_vec())).await.unwrap();
        assert_eq!(rx.recv_async().await.unwrap(), b"frame".to_vec());
        assert!(
            tokio::time::timeout(Duration::from_millis(250), inbound.next())
                .await
                .is_err(),
            "response completed while the request stream was still open"
        );

        // Half-close the request stream; now the response must finish.
        tx.send(framed(crate::streaming::sender::cached_finalized().clone()))
            .await
            .unwrap();
        drop(tx);
        let drained = tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(item) = inbound.next().await {
                item.expect("response stream must end cleanly");
            }
        })
        .await;
        assert!(
            drained.is_ok(),
            "response never completed after the request stream ended"
        );
    }

    /// Regression: rapid short-lived sessions must never lose their terminal
    /// sentinel.
    ///
    /// Mirrors soak scenario S4 (rapid create/finalize cycles). A short stream
    /// pushes every frame into the client-side request channel before the H2
    /// body task has flushed any of it; tearing the call down at that point
    /// used to discard the whole buffer, so the server saw a request stream
    /// that ended with zero frames and injected `Dropped` — surfacing to the
    /// consumer as `SenderDropped` even though the producer had finalized
    /// cleanly. The client now waits for the server to end its response before
    /// dropping the call.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn terminal_sentinel_survives_rapid_session_cycles() {
        const CYCLES: u64 = 96;
        const FRAMES: u64 = 8;

        let server = GrpcFrameTransport::default_new().await.unwrap();
        let client = GrpcFrameTransport::default_new().await.unwrap();
        let (server_worker, server_peer) = fresh_peer(server.address());
        client.register(&server_peer).unwrap();

        let finalized = crate::streaming::sender::cached_finalized().clone();
        let dropped = crate::streaming::sender::cached_dropped().clone();

        for cycle in 1..=CYCLES {
            let rx = server.bind(cycle, cycle).await.unwrap().rx;
            let tx = client
                .connect(server_worker, cycle, cycle, None)
                .await
                .unwrap()
                .tx;

            let fin = finalized.clone();
            let producer = tokio::spawn(async move {
                for i in 0..FRAMES {
                    tx.send_async(i.to_be_bytes().to_vec()).await.unwrap();
                }
                tx.send_async(fin).await.unwrap();
                // Sender goes out of scope here, exactly as `StreamSender`
                // does after `finalize()`.
            });

            let mut items = 0u64;
            let mut saw_finalized = false;
            while let Ok(frame) = tokio::time::timeout(Duration::from_secs(10), rx.recv_async())
                .await
                .unwrap_or_else(|_| panic!("cycle {cycle}: timed out after {items} frames"))
            {
                assert_ne!(
                    frame, dropped,
                    "cycle {cycle}: server injected Dropped after {items} frames"
                );
                if frame == finalized {
                    saw_finalized = true;
                    break;
                }
                items += 1;
            }
            producer.await.unwrap();
            assert!(
                saw_finalized,
                "cycle {cycle}: channel closed after {items} frames without Finalized"
            );
            assert_eq!(items, FRAMES, "cycle {cycle}: wrong frame count");
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn round_trip_via_register_and_connect() {
        let server = GrpcFrameTransport::default_new().await.unwrap();
        let client = GrpcFrameTransport::default_new().await.unwrap();
        let (server_worker, server_peer) = fresh_peer(server.address());
        client.register(&server_peer).unwrap();

        let rx = server.bind(7, 1).await.unwrap().rx;
        let tx = client.connect(server_worker, 7, 1, None).await.unwrap().tx;
        let payload = b"hello".to_vec();
        tx.send_async(payload.clone()).await.unwrap();
        let received = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv_async())
            .await
            .expect("recv timeout")
            .expect("channel closed");
        assert_eq!(received, payload);
        // Dropping the public handles stops listeners, not active streams.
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

    #[tokio::test(flavor = "multi_thread")]
    async fn bind_overwrite_emits_warn_and_returns_new_rx() {
        let server = GrpcFrameTransport::default_new().await.unwrap();
        // First bind grabs the slot.
        let rx1 = server.bind(42, 7).await.unwrap().rx;
        // Second bind for the same (anchor_id, session_id) overwrites; the
        // previous frame_tx is dropped, so rx1's channel closes.
        let _rx2 = server.bind(42, 7).await.unwrap().rx;
        // rx1 should observe the close (no more frames will arrive on it).
        let res = tokio::time::timeout(std::time::Duration::from_millis(200), rx1.recv_async())
            .await
            .expect("rx1 should have closed promptly");
        assert!(res.is_err(), "rx1 must observe channel closed");
    }

    #[test]
    fn read_u64_meta_missing_header_returns_invalid_argument() {
        let req: Request<()> = Request::new(());
        let err = read_u64_meta(&req, "x-missing").unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
        assert!(
            err.message().contains("missing x-missing"),
            "got: {}",
            err.message()
        );
    }

    #[test]
    fn read_u64_meta_non_u64_value_returns_invalid_argument() {
        let mut req: Request<()> = Request::new(());
        req.metadata_mut()
            .insert("x-bad", "not-a-number".parse().unwrap());
        let err = read_u64_meta(&req, "x-bad").unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
        assert!(
            err.message().contains("not a valid u64"),
            "got: {}",
            err.message()
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn register_rejects_peer_without_grpc_entry() {
        let transport = GrpcFrameTransport::default_new().await.unwrap();
        // PeerInfo with an empty WorkerAddress has no "grpc-stream" entry.
        let (_, peer) = fresh_peer(WorkerAddress::empty());
        let err = transport.register(&peer).unwrap_err();
        let msg = format!("{err}");
        assert!(
            msg.contains("has no") && msg.contains("streaming endpoint entry"),
            "got: {msg}"
        );
    }

    /// `unregister` drops the cached address, as in the TCP frame transport.
    #[tokio::test(flavor = "multi_thread")]
    async fn unregister_forgets_the_peers_address() {
        let server = GrpcFrameTransport::default_new().await.unwrap();
        let client = GrpcFrameTransport::default_new().await.unwrap();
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
    async fn connect_to_unregistered_peer_errors() {
        let transport = GrpcFrameTransport::default_new().await.unwrap();
        let bogus = InstanceId::new_v4().worker_id();
        let err = transport.connect(bogus, 1, 1, None).await.unwrap_err();
        let msg = format!("{err}");
        assert!(msg.contains("not registered"), "got: {msg}");
    }

    /// Mirror of `tcp_transport::tests::no_extra_dropped_after_finalized` —
    /// once the client-side forwarder writes a terminal sentinel (Finalized
    /// / Dropped / Detached / TransportError), it must exit immediately so
    /// any frame queued behind the terminal (e.g. a late heartbeat) cannot
    /// reach the server. Without the per-frame `is_terminal_sentinel` check
    /// in the forwarder, the server would see the late heartbeat as the
    /// last frame and inject `Dropped` on stream close, which would kill a
    /// reattached session sharing the routing slot.
    #[tokio::test(flavor = "multi_thread")]
    async fn grpc_client_pump_breaks_after_terminal_sentinel() {
        let server = GrpcFrameTransport::default_new().await.unwrap();
        let client = GrpcFrameTransport::default_new().await.unwrap();
        let (server_worker, server_peer) = fresh_peer(server.address());
        client.register(&server_peer).unwrap();

        let rx = server.bind(11, 3).await.unwrap().rx;
        let tx = client.connect(server_worker, 11, 3, None).await.unwrap().tx;

        let finalized =
            rmp_serde::to_vec(&crate::streaming::frame::StreamFrame::<()>::Finalized).unwrap();
        tx.send_async(finalized.clone()).await.unwrap();

        // Queue a heartbeat behind the terminal. With the terminal-break in
        // place this should never reach the server.
        let heartbeat =
            rmp_serde::to_vec(&crate::streaming::frame::StreamFrame::<()>::Heartbeat).unwrap();
        let _ = tx.send_async(heartbeat.clone()).await;
        drop(tx);

        let received = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv_async())
            .await
            .expect("recv timeout")
            .expect("channel closed");
        assert_eq!(
            received, finalized,
            "first frame on the server side must be the Finalized sentinel"
        );

        // No further frame should arrive (channel either silent or closed).
        let next =
            tokio::time::timeout(std::time::Duration::from_millis(500), rx.recv_async()).await;
        if let Ok(Ok(extra)) = next {
            assert_ne!(
                extra, heartbeat,
                "heartbeat queued behind Finalized must not reach the server"
            );
            assert_ne!(
                extra.as_slice(),
                crate::streaming::sender::cached_dropped().as_slice(),
                "server must not inject Dropped after Finalized"
            );
        }
        // Ok(Err(_)) (channel closed) and Err(_) (timeout) are both fine.
    }

    /// The pump reports `Sent` only once the server has taken the whole
    /// stream. A server whose consumer left answers the call with an error,
    /// and the stream retires as discarded; a call that ended cleanly here
    /// would have said `Sent` for frames nobody took.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_stream_the_server_does_not_take_retires_as_discarded() {
        let server = GrpcFrameTransport::new("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let client = GrpcFrameTransport::new("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let (peer, info) = fresh_peer(server.address());
        client.register(&info).unwrap();
        let consumer = server.bind(3, 3).await.unwrap().rx;
        let closed = crate::streaming::control::SenderClosed::default();
        let tx = client
            .connect(peer, 3, 3, Some(closed.clone()))
            .await
            .unwrap()
            .tx;
        drop(consumer);
        tx.send_async(b"data".to_vec()).await.unwrap();
        tx.send_async(crate::streaming::sender::cached_finalized().clone())
            .await
            .unwrap();
        let retired = crate::streaming::Retired::new(closed.clone());
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), retired).await,
            Ok(crate::streaming::Retirement::Discarded)
        );
        tokio::time::timeout(Duration::from_secs(2), server.shutdown())
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(2), client.shutdown())
            .await
            .unwrap();
    }

    /// Open a call on `server` for stream `session` through a raw tonic
    /// client with no encode limit, as a client from another velo might,
    /// send one frame of `len` bytes and then the terminal, and return
    /// whether the response ended cleanly.
    ///
    /// With `wait_for_end`, the terminal is sent only after the server has
    /// ended the call, which makes certain an order that otherwise depends on
    /// how fast the server rejects the frame.
    async fn call_ends_cleanly_after(
        server: &GrpcFrameTransport,
        session: u64,
        len: usize,
        wait_for_end: bool,
    ) -> bool {
        let addr = SocketAddr::new(
            std::net::Ipv4Addr::LOCALHOST.into(),
            server.bound_addr().port(),
        );
        let channel = tonic::transport::Channel::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect()
            .await
            .unwrap();
        let mut client = VeloStreamingClient::new(channel).max_encoding_message_size(usize::MAX);
        let (tx, req_rx) = tokio::sync::mpsc::channel::<FramedData>(8);
        let mut request = Request::new(tokio_stream::wrappers::ReceiverStream::new(req_rx));
        request
            .metadata_mut()
            .insert(ANCHOR_ID_META, session.to_string().parse().unwrap());
        request
            .metadata_mut()
            .insert(SESSION_ID_META, session.to_string().parse().unwrap());
        let mut inbound = client.stream(request).await.unwrap().into_inner();
        let framed = |payload: Vec<u8>| FramedData {
            preamble: vec![],
            header: vec![],
            payload,
        };
        tx.send(framed(vec![7u8; len])).await.unwrap();
        if wait_for_end {
            // The request body is dropped once the server has ended the call.
            tokio::time::timeout(Duration::from_secs(10), tx.closed())
                .await
                .expect("the server ends the call");
        }
        // A server that rejects a frame ends the call, and that drops the
        // request body, so this send can fail. That is not a failure of the
        // test: whether the call ended with an error is read from the
        // response below.
        let terminal = tx
            .send(framed(crate::streaming::sender::cached_finalized().clone()))
            .await;
        if wait_for_end {
            assert!(terminal.is_err(), "the call ended before the terminal");
        }
        drop(tx);
        let mut clean = true;
        tokio::time::timeout(Duration::from_secs(10), async {
            while let Some(item) = inbound.next().await {
                if item.is_err() {
                    clean = false;
                }
            }
        })
        .await
        .expect("the call ends");
        clean
    }

    /// A frame the server cannot receive, one past the decode limit it sets
    /// from `MAX_ITEM_BYTES`, ends the request stream with an error; the
    /// terminal behind it never reaches the consumer, which reads `Dropped`.
    /// The call must end with an error too, so that a client's pump reads
    /// `Discarded`: a call that ended cleanly here said `Sent` for a stream
    /// the consumer never got. A velo client never sends such a frame (its
    /// sender refuses it, and its encoder would too), so the frame comes
    /// from a raw client with no encode limit. The control, well under the
    /// limit, ends cleanly with its item and terminal delivered.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_frame_the_server_cannot_receive_ends_the_call_with_an_error() {
        const OVER_THE_DECODE_LIMIT: usize = MAX_ITEM_BYTES + (1 << 20);
        const UNDER_IT: usize = 1 << 20;
        let server = GrpcFrameTransport::new("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();

        let consumer = server.bind(4, 4).await.unwrap().rx;
        assert!(call_ends_cleanly_after(&server, 4, UNDER_IT, false).await);
        let item = consumer.recv_async().await.unwrap();
        assert_eq!(item.len(), UNDER_IT);
        assert_eq!(
            consumer.recv_async().await.unwrap(),
            *crate::streaming::sender::cached_finalized()
        );

        let consumer = server.bind(5, 5).await.unwrap().rx;
        assert!(!call_ends_cleanly_after(&server, 5, OVER_THE_DECODE_LIMIT, false).await);
        assert_eq!(
            consumer.recv_async().await.unwrap(),
            *crate::streaming::sender::cached_dropped()
        );
        tokio::time::timeout(Duration::from_secs(2), server.shutdown())
            .await
            .unwrap();
    }

    /// The server can end the call before the client sends the terminal
    /// behind an oversized frame: it rejects the frame at once, and the
    /// client's request body is dropped. The call must still read as an error.
    /// The test above reaches this order only when the server is fast, so a
    /// loaded host failed it now and then with a `SendError` on the terminal.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_call_the_server_ended_first_still_reads_as_an_error() {
        const OVER_THE_DECODE_LIMIT: usize = MAX_ITEM_BYTES + (1 << 20);
        let server = GrpcFrameTransport::new("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();

        let consumer = server.bind(6, 6).await.unwrap().rx;
        assert!(!call_ends_cleanly_after(&server, 6, OVER_THE_DECODE_LIMIT, true).await);
        assert_eq!(
            consumer.recv_async().await.unwrap(),
            *crate::streaming::sender::cached_dropped()
        );
        tokio::time::timeout(Duration::from_secs(2), server.shutdown())
            .await
            .unwrap();
    }
}
