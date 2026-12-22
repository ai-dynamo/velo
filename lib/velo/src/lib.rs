// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! # Velo
//!
//! Active messaging runtime for Velo distributed systems. Wraps [`Messenger`]
//! with builder sugar for discovery wiring and re-exports the full public API.
//!
//! Out-of-tree implementors of [`Transport`], [`PeerDiscovery`], or
//! [`crate::discovery::ServiceDiscovery`] should depend on the smaller
//! [`velo_ext`] crate instead of `velo`. Everything that lives
//! here is the runtime and concrete impls.

use std::sync::Arc;

use crate::discovery::PeerDiscovery;
use crate::messenger::MessengerParts;
use crate::observability::VeloMetrics;
#[cfg(all(target_os = "linux", feature = "ucx"))]
use crate::rendezvous::rdma::{PinnedBuf, RdmaError, RegionGuard};
use anyhow::Result;

// ── Subsystem modules (each was previously a sibling crate) ────────────────
pub mod discovery;
#[cfg(feature = "services")]
pub mod events;
pub mod messenger;
pub mod observability;
#[cfg(feature = "services")]
pub mod queue;
pub mod rendezvous;
pub mod streaming;
mod task_runtime;
pub mod transports;

#[cfg(feature = "simulation")]
pub mod simulation;

// Not a supported API, and hidden so that `cargo semver-checks`, which
// builds with every feature, does not gate releases on it.
#[cfg(feature = "test-helpers")]
#[doc(hidden)]
pub mod test_helpers;

#[cfg(test)]
mod crash_report_tests;
#[cfg(test)]
mod learned_peer_tests;
#[cfg(test)]
mod peer_miss_tests;
#[cfg(test)]
pub(crate) mod test_alloc;
#[cfg(test)]
mod velo_methods_tests;

// ── Convenience re-exports for the most-used public types ──────────────────

// Identity / address types live in velo-ext but are re-exported here so the
// vast majority of consumers depend only on `velo`.
pub use velo_ext::{
    AdmissionState, InstanceId, PeerInfo, ShutdownPolicy, Transport, TransportKey, WorkerAddress,
    WorkerId,
};

// Choosing the transport for one send.
pub use crate::transports::choice::{PeerProbeError, TransportChoiceError, TransportRoute};

// Public re-exports for the velo-ext crate.
pub use velo_ext as ext;

// Messenger surface
pub use crate::messenger::client::builders::{
    Admitted, AmSendBuilder, AmSyncBuilder, FireResult, RequestTimeout, SyncResult,
    TypedUnaryBuilder, TypedUnaryResult, UnaryBuilder, UnaryResult,
};
pub use crate::messenger::handlers::{
    AmHandlerBuilder, AsyncExecutor, Context, Handler, HandlerExecutor, OrderedConfig, OrderingKey,
    OverflowPolicy, SyncExecutor, TypedContext, TypedUnaryHandlerBuilder, UnaryHandlerBuilder,
    UnifiedResponse,
};
pub use crate::messenger::messenger::Messenger;
pub use crate::task_runtime::TaskRuntime;

// Events
#[cfg(feature = "services")]
pub use crate::events::event::{Event, EventBackend};
#[cfg(feature = "services")]
pub use crate::events::handle::EventHandle;
#[cfg(feature = "services")]
pub use crate::events::manager::EventManager;
#[cfg(feature = "services")]
pub use crate::events::slot::EventAwaiter;
#[cfg(feature = "services")]
pub use crate::events::status::{EventPoison, EventStatus};
#[cfg(feature = "services")]
pub use crate::messenger::events::VeloEvents;

// Streaming: the types a `Velo` stream method takes or returns. Configuration
// and the rest of the stream surface are under [`streaming`].
pub use crate::streaming::anchor::{AttachError, StreamAnchor, StreamController};
pub use crate::streaming::control::StreamOpenTicket;
pub use crate::streaming::frame::{SendError, StreamError, StreamFrame};
pub use crate::streaming::handle::StreamAnchorHandle;
pub use crate::streaming::sender::StreamSender;

// Rendezvous
pub use crate::rendezvous::handle::DataHandle;
pub use crate::rendezvous::protocol::DataMetadata;
pub use crate::rendezvous::store::RegisterOptions;
pub use crate::rendezvous::write::RendezvousWrite;

#[cfg(all(target_os = "linux", feature = "ucx"))]
pub use crate::rendezvous::write::PinnedWriter;
/// The registered `get_into` destination, and the capability that describes it.
///
/// `RdmaDestination` is unconditional so the [`RendezvousWrite`] trait has one
/// shape in every build; only velo can construct one, so a build without the
/// RDMA path simply never does.
pub use crate::rendezvous::write::RdmaDestination;

/// Configuration for TCP streaming transport.
///
/// Controls the bind address for the TCP streaming listener.
#[derive(Debug, Clone)]
pub struct TcpConfig {
    /// IP address to bind the TCP streaming listener on. Defaults to 0.0.0.0.
    pub bind_addr: std::net::IpAddr,
}

impl Default for TcpConfig {
    fn default() -> Self {
        Self {
            bind_addr: std::net::IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED),
        }
    }
}

impl TcpConfig {
    /// Create a new `TcpConfig` with an explicit bind address.
    pub fn new(bind_addr: std::net::IpAddr) -> Self {
        Self { bind_addr }
    }
}

/// Configuration for gRPC streaming transport.
///
/// Only available when the `grpc` feature is enabled.
#[cfg(feature = "grpc")]
#[derive(Debug, Clone)]
pub struct GrpcConfig {
    /// Socket address to bind the gRPC streaming server. Defaults to 0.0.0.0:0 (OS-assigned port).
    pub bind_addr: std::net::SocketAddr,
}

#[cfg(feature = "grpc")]
impl Default for GrpcConfig {
    fn default() -> Self {
        Self {
            bind_addr: "0.0.0.0:0".parse().unwrap(),
        }
    }
}

/// Streaming transport configuration for a [`Velo`] instance.
///
/// Only one `StreamConfig` may be set per [`VeloBuilder`] instance —
/// one streaming server per Velo instance is enforced.
///
/// # Default
///
/// None. A builder that calls neither [`VeloBuilder::stream_config`] nor
/// [`VeloBuilder::stream_bind_addr`] opens no per-stream listener: the
/// messenger mux carries its remote streams, and a peer without the mux
/// cannot attach to it. Set a `StreamConfig` to serve such peers, or to keep
/// streaming with the mux turned off.
///
/// `StreamConfig::Tcp(None)` binds `0.0.0.0:<ephemeral>` and advertises every
/// UP non-loopback interface via
/// [`Vec<InterfaceEndpoint>`](crate::transports::utils::interfaces::InterfaceEndpoint)
/// in the local [`WorkerAddress`]. The peer-side `register()` walks the
/// advertised list and calls `select_best_endpoint` (NUMA + subnet match)
/// against its own interfaces to choose a routable address.
///
/// # Variants
///
/// - [`StreamConfig::Tcp`]: TCP-based streaming, under the `tcp-stream` key.
///   Pass `None` to bind on `0.0.0.0:0`, or provide a [`TcpConfig`] for an
///   explicit single-interface bind.
///
/// - [`StreamConfig::Grpc`]: gRPC-based streaming, under the `grpc-stream`
///   key. Only available when the `grpc` feature is enabled. Same
///   advertise-and-select semantics as `Tcp`.
#[derive(Debug, Clone)]
pub enum StreamConfig {
    /// TCP-based streaming transport, under the `tcp-stream` key.
    Tcp(Option<TcpConfig>),
    /// gRPC-based streaming transport, under the `grpc-stream` key.
    #[cfg(feature = "grpc")]
    Grpc(Option<GrpcConfig>),
}

/// High-level facade for the Velo distributed system.
///
/// Wraps a [`Messenger`], the anchor manager, and the rendezvous manager,
/// and provides the same public API with a simpler name.
///
/// `Velo` is a handle: cloning it is one reference-count increment, and every
/// clone is the same instance. Share it by cloning; do not wrap it in an
/// [`Arc`].
///
/// Clones share ownership of streaming services. Final drop cancels them;
/// a retained [`Arc<Messenger>`] keeps only active messaging available.
/// Use [`Self::shutdown`] to drain work and join owned tasks before dropping.
#[derive(Clone)]
pub struct Velo {
    inner: Arc<VeloInner>,
}

/// A reference to a [`Velo`] that does not keep it alive.
///
/// A handler lives in its own instance's registry. A handler that holds a
/// `Velo` clone makes the instance hold itself, so its final drop never runs
/// and streaming is never cancelled. Hold a `WeakVelo` there instead, and
/// [`upgrade`](Self::upgrade) it on each call.
#[derive(Clone)]
pub struct WeakVelo {
    inner: std::sync::Weak<VeloInner>,
}

impl WeakVelo {
    /// The instance, if a [`Velo`] clone of it is still alive.
    pub fn upgrade(&self) -> Option<Velo> {
        self.inner.upgrade().map(|inner| Velo { inner })
    }
}

/// Prints no state, as `std::sync::Weak` does: reading the instance would
/// need an upgrade, and a `Debug` call must not extend its life.
impl std::fmt::Debug for WeakVelo {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("WeakVelo")
    }
}

/// A handle that points at no instance; [`upgrade`](WeakVelo::upgrade)
/// returns `None`, as it does for `std::sync::Weak::new()`.
impl Default for WeakVelo {
    fn default() -> Self {
        Self {
            inner: std::sync::Weak::new(),
        }
    }
}

/// The state every [`Velo`] clone shares. One `Arc` around it makes a clone a
/// single increment and makes the final drop of the last clone the one place
/// a drop cancels the streaming services.
struct VeloInner {
    messenger: Arc<Messenger>,
    anchor_manager: Arc<crate::streaming::AnchorManager>,
    rendezvous_manager: Arc<crate::rendezvous::RendezvousManager>,
    stream_owner: StreamOwner,
    /// RDMA registration layer, present only when a UCX transport was added
    /// through [`VeloBuilder::add_ucx_transport`].
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    rdma: Option<Arc<crate::rendezvous::rdma::RdmaRegistry>>,
    /// Serialises the messenger half of [`shutdown`](Velo::shutdown).
    ///
    /// [`Velo`] is `Clone`, so two clones can call it at once. Without this the
    /// second caller finds the transport's join handle already taken, skips the
    /// join, and races ahead to declare registrations released — while the
    /// first caller is still inside that join and the progress thread is still
    /// running. It would free arena pages the NIC may still have. Every clone
    /// reaches the same `VeloInner`, so every clone contends on the same lock.
    shutdown: ShutdownOnce,
    /// The runtime velo's own tasks run on, under [`TaskRuntime::Dedicated`].
    task_runtime: Option<crate::task_runtime::VeloRuntime>,
}

/// Under [`TaskRuntime::Dedicated`], the last drop stops velo's runtime, on a
/// background thread so the drop never blocks. The order is the default
/// runtime's, with the runtime kept running until the end:
///
/// 1. The fields below drop. Dropping the streams tells remote producers
///    their streams ended, through the transports, which are still up.
/// 2. The `Messenger`'s own drop starts the transports' teardown. Mux tasks
///    on velo's runtime hold the `Messenger`, so this waits for them to end.
///    A `Messenger` that is still held after [`MESSENGER_DROP_WAIT`] (an
///    application kept a clone) does not hold the teardown back.
/// 3. The teardown and each transport's close run, as in [`Velo::shutdown`].
/// 4. The runtime stops.
///
/// Stopping the runtime first would drop the mux tasks before the teardown
/// started, and the shutdown hooks would then find its drivers shut down.
impl Drop for VeloInner {
    fn drop(&mut self) {
        if let Some(runtime) = self.task_runtime.as_mut() {
            let backend = Arc::clone(self.messenger.backend());
            runtime.stop_detached(Box::pin(async move {
                let deadline = tokio::time::Instant::now() + MESSENGER_DROP_WAIT;
                while !backend.teardown_requested() && tokio::time::Instant::now() < deadline {
                    tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                }
                backend.teardown_and_close().await;
            }));
        }
    }
}

/// How long the last drop of a `Velo` on a dedicated runtime waits for the
/// `Messenger`'s own drop to start the teardown. See `VeloInner`'s drop.
const MESSENGER_DROP_WAIT: std::time::Duration = std::time::Duration::from_secs(1);

/// Makes the messenger half of [`Velo::shutdown`] run exactly once, and makes
/// concurrent callers wait for the run rather than start their own.
struct ShutdownOnce {
    lock: tokio::sync::Mutex<()>,
    done: std::sync::atomic::AtomicBool,
}

/// Concrete handles let shutdown join listeners without changing `FrameTransport`.
enum OwnedStreamTransport {
    Tcp(Arc<crate::streaming::TcpFrameTransport>),
    #[cfg(feature = "grpc")]
    Grpc(Arc<crate::streaming::GrpcFrameTransport>),
}

impl OwnedStreamTransport {
    fn stop(&self) {
        match self {
            Self::Tcp(transport) => transport.stop(),
            #[cfg(feature = "grpc")]
            Self::Grpc(transport) => transport.stop(),
        }
    }

    async fn shutdown(&self) {
        match self {
            Self::Tcp(transport) => transport.shutdown().await,
            #[cfg(feature = "grpc")]
            Self::Grpc(transport) => transport.shutdown().await,
        }
    }
}

/// Owned by [`VeloInner`], so shared by Velo clones, but not by Messenger or
/// individual stream handles.
///
/// Drop detaches streams before the Messenger can tear its transports down,
/// because `AnchorManager` holds its Messenger strongly. A weak back-link
/// there would let the Velo's own Messenger reference go first and tear
/// down transports under live streams.
struct StreamOwner {
    manager: Arc<crate::streaming::AnchorManager>,
    transport: Option<OwnedStreamTransport>,
}

impl Drop for StreamOwner {
    fn drop(&mut self) {
        self.manager.stop();
        if let Some(transport) = &self.transport {
            transport.stop();
        }
    }
}

/// Builder for configuring and creating a [`Velo`] instance.
pub struct VeloBuilder {
    inner: MessengerParts,
    stream_config: Option<StreamConfig>,
    mux_config: Option<crate::streaming::MuxConfig>,
    reservation_config: crate::streaming::ReservationConfig,
    mux_only: bool,
    /// See [`task_runtime`](Self::task_runtime).
    task_runtime: TaskRuntime,
    metrics: Option<Arc<VeloMetrics>>,
    /// See [`staged_payload_max`](Self::staged_payload_max).
    staged_payload_max: Option<usize>,
    staged_fetch_timeout: Option<std::time::Duration>,
    /// The concrete UCX transport, kept beside the type-erased one so the
    /// registration layer can reach its RMA endpoint. `Arc<dyn Transport>`
    /// cannot be downcast, and adding an RDMA accessor to the `velo-ext` trait
    /// would be a coordinated breaking change for every external implementor
    /// (D10) — so the builder simply remembers what it was handed.
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    ucx_transport: Option<Arc<crate::transports::ucx::UcxTransport>>,
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    rdma_config: Option<crate::rendezvous::rdma::RdmaConfig>,
}

impl VeloBuilder {
    /// Configure anchor waiting lifetimes.
    pub fn reservation_config(mut self, config: crate::streaming::ReservationConfig) -> Self {
        self.reservation_config = config;
        self
    }

    /// Create a new empty builder.
    pub fn new() -> Self {
        Self {
            inner: MessengerParts::new(),
            stream_config: None,
            mux_config: None,
            reservation_config: Default::default(),
            mux_only: false,
            task_runtime: TaskRuntime::default(),
            metrics: None,
            staged_payload_max: None,
            staged_fetch_timeout: None,
            #[cfg(all(target_os = "linux", feature = "ucx"))]
            ucx_transport: None,
            #[cfg(all(target_os = "linux", feature = "ucx"))]
            rdma_config: None,
        }
    }

    /// Add a transport to the system.
    pub fn add_transport(mut self, transport: Arc<dyn Transport>) -> Self {
        self.inner = self.inner.add_transport(transport);
        self
    }

    /// Add the UCX transport, and with it the RDMA registration layer.
    ///
    /// Registers the transport exactly as [`add_transport`](Self::add_transport)
    /// would, and additionally keeps the concrete handle so
    /// [`build`](Self::build) can construct an
    /// [`RdmaRegistry`](crate::rendezvous::rdma::RdmaRegistry) over its RMA
    /// endpoint. Adding the same transport through `add_transport` instead
    /// leaves messaging fully working and the RDMA registration APIs
    /// unavailable, which is a legitimate configuration.
    ///
    /// Only the last call counts: one registry per instance, over one backend.
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    pub fn add_ucx_transport(
        mut self,
        transport: Arc<crate::transports::ucx::UcxTransport>,
    ) -> Self {
        self.ucx_transport = Some(Arc::clone(&transport));
        self.add_transport(transport)
    }

    /// Tune the RDMA registration layer: arena sizing, the registered-bytes
    /// budget, and the shutdown budgets. Ignored without a UCX transport.
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    pub fn rdma_config(mut self, config: crate::rendezvous::rdma::RdmaConfig) -> Self {
        self.rdma_config = Some(config);
        self
    }

    /// Opt in to the per-stream path: install a TCP or gRPC stream listener
    /// beside the messenger mux.
    ///
    /// Without this call, or [`stream_bind_addr`](Self::stream_bind_addr),
    /// the node opens no stream listener, and a peer that does not offer the
    /// mux cannot attach to it. With it, each attach picks the mux or this
    /// transport from what the peer offers, and turning the mux off falls
    /// back to this transport.
    ///
    /// Only one transport server is allowed per Velo instance. Returns [`Err`]
    /// if called more than once on the same builder.
    pub fn stream_config(mut self, config: StreamConfig) -> Result<Self> {
        if self.stream_config.is_some() {
            return Err(anyhow::anyhow!(
                "stream_config called more than once: only one streaming server allowed per Velo instance"
            ));
        }
        self.stream_config = Some(config);
        Ok(self)
    }

    /// Opt in to the per-stream path with a TCP stream listener pinned to one
    /// interface IP, instead of `0.0.0.0` and every interface advertised.
    /// See [`stream_config`](Self::stream_config).
    pub fn stream_bind_addr(self, addr: std::net::IpAddr) -> Self {
        self.stream_config(StreamConfig::Tcp(Some(TcpConfig::new(addr))))
            .unwrap()
    }

    /// Configure the batched, multiplexed streaming transport
    /// (`messenger-mux-v2`), described in `docs/src/concepts/batched-streaming.md`.
    ///
    /// **The mux is on by default.** A builder that never calls this installs
    /// `MuxConfig::default()`, whose
    /// [`enabled`](crate::streaming::MuxConfig::enabled) is `true`. Call this
    /// to tune it, or with `enabled: false` to turn it off, in which case
    /// nothing is registered and nothing is advertised.
    ///
    /// A node that opted in to the per-stream path with
    /// [`stream_config`](Self::stream_config) or
    /// [`stream_bind_addr`](Self::stream_bind_addr) registers both
    /// transports, and each attach picks between them from what the peer
    /// advertised, so a peer without the mux is still served. On such a node
    /// **rollback is the same flag**: set it to `false` and the node stops
    /// advertising `messenger-mux-v2`, so the next attach negotiates the
    /// per-stream path, with no wire change. The peer needs the same
    /// per-stream transport: with the mux off, each side offers and accepts
    /// only its own per-stream key (`tcp-stream` or `grpc-stream`), and a
    /// peer on the default build has only the mux, so an attach finds no
    /// transport in common. Give the peers the same `stream_config` (or
    /// `stream_bind_addr`, which is TCP) before the mux goes off. An
    /// application that never calls this can still turn the mux off: set
    /// `VELO_MESSENGER_MUX_DISABLE=1` and restart. The variable is read once,
    /// per [`build`](Self::build), and it wins over `enabled: true` set in
    /// code.
    ///
    /// A node with no stream config has no per-stream transport to fall back
    /// to, so turning its mux off, by either form, makes
    /// [`build`](Self::build) fail. On a default node the error names
    /// `stream_config` and `stream_bind_addr`; on a `mux_only()` node it
    /// names `mux_only`.
    ///
    /// Only one mux may be installed per instance: its `_stream_batch` handler
    /// is registered on the messenger for its lifetime. The messenger would
    /// replace a second registration without an error, so this check is the
    /// guard. Calling this twice fails here.
    pub fn messenger_mux(mut self, config: crate::streaming::MuxConfig) -> Result<Self> {
        if self.mux_config.is_some() {
            return Err(anyhow::anyhow!(
                "messenger_mux called more than once: only one messenger mux is allowed per Velo instance"
            ));
        }
        self.mux_config = Some(config);
        Ok(self)
    }

    /// Use only the messenger mux for remote streams, with no extra listener.
    ///
    /// A builder with no stream config already does this. `mux_only()` also
    /// makes the choice explicit: an explicit `stream_config` or
    /// `stream_bind_addr`, a disabled mux, or an active
    /// `VELO_MESSENGER_MUX_DISABLE` makes `build` return an error that names
    /// `mux_only`. Peers must support the messenger mux.
    pub fn mux_only(mut self) -> Self {
        self.mux_only = true;
        self
    }

    /// Choose where velo runs its own tasks: the transports, the inbound loop,
    /// the messenger mux and its batch lanes, the streams' heartbeats,
    /// watchdogs and deadline sweeps, and velo's own handlers. The
    /// application's handlers run on the runtime that calls
    /// [`build`](Self::build) either way.
    ///
    /// The default, [`TaskRuntime::Application`], runs them on that runtime
    /// too. [`TaskRuntime::Dedicated`] runs them on a runtime this instance
    /// builds and shuts down, so an application task that holds its worker
    /// thread cannot stall them; [`TaskRuntime`] gives what that costs.
    /// [`build`](Self::build) fails if `Dedicated` asks for other than 1 or 2
    /// threads.
    pub fn task_runtime(mut self, runtime: TaskRuntime) -> Self {
        self.task_runtime = runtime;
        self
    }

    /// Set the peer discovery backend.
    pub fn discovery(mut self, discovery: Arc<dyn PeerDiscovery>) -> Self {
        self.inner = self.inner.discovery(discovery);
        self
    }

    /// The largest payload, in bytes, this node takes from a peer by
    /// rendezvous. Unset, nothing bounds it but the owner's word.
    ///
    /// A payload over the eager threshold (256 KiB) is staged by its sender and
    /// pulled by this node before its handler runs. The pull checks the size the
    /// owner states before it allocates anything, and refuses a larger payload:
    /// the staged copy is released on its owner, and the message is lost. A
    /// request that expects a reply gets an error that names both sizes. A
    /// stream item on the messenger mux ends its own stream with a
    /// `StreamError::TransportError` that names both sizes, and the stream's
    /// producer is told to stop; other streams from the same peer go on. A
    /// payload under the eager threshold is never staged, so this does not
    /// bound it: the transport's frame limit does.
    pub fn staged_payload_max(mut self, bytes: usize) -> Self {
        self.staged_payload_max = Some(bytes);
        self
    }

    /// Install Prometheus collectors for this Velo instance.
    pub fn metrics(mut self, metrics: Arc<VeloMetrics>) -> Self {
        self.inner = self.inner.metrics(metrics.clone());
        self.metrics = Some(metrics);
        self
    }

    /// Bound how long this instance fetches a staged payload before it gives
    /// up on the message.
    ///
    /// A message whose payload is over the staging threshold (256 KiB) does
    /// not carry the payload. The sender stages it, and this instance fetches
    /// it from the sender before the handler runs. The fetch holds one of this
    /// instance's response slots and the message's drain guard until it ends.
    ///
    /// A sync or unary call with a `.timeout` already bounds the fetch: the
    /// sender sends what is left of it with the message. This bound covers the
    /// rest: fire-and-forget sends, calls without a timeout, and senders that
    /// do not send a bound. When both are present the smaller one applies.
    ///
    /// When it runs out, the fetch is dropped, its response slot is released,
    /// the handler does not run, and a sync or unary caller gets an error
    /// reply.
    ///
    /// It does not apply to the items of a stream. Dropping one would lose it
    /// with no word to the stream, whose consumer would see its sender as
    /// gone; the stream's own watchdog decides that.
    ///
    /// Unset by default: the fetch then has only the sender's bound, if any.
    pub fn staged_fetch_timeout(mut self, timeout: std::time::Duration) -> Self {
        self.staged_fetch_timeout = Some(timeout);
        self
    }

    /// Bound how long a reply waits for discovery to find the peer it answers.
    ///
    /// A reply goes back through this node's peer table. When the table has
    /// forgotten the peer, the reply resolves it through [`PeerDiscovery`]
    /// and registers it before sending. This bounds that lookup: it ends a
    /// lookup that is still waiting on discovery. When the lookup ends this
    /// way, or discovery cannot find the peer, the node reads its table
    /// again. If a `_hello` or a `register_peer` brought the peer back
    /// meanwhile, the reply is sent. Otherwise the reply is dropped and the
    /// caller waits for its own timeout.
    ///
    /// Default 5 s. A bound too large to add to the clock, such as
    /// `Duration::MAX`, gives the lookup a 30 s bound instead. Any other bound
    /// is used as given. It applies only on a miss: a reply to a peer still in the table sets no
    /// timer. Without discovery a miss fails at once.
    ///
    /// The handler that sends the reply does not wait for the lookup. The
    /// reply finishes on a task of [`Velo::tracker`], so an ordered handler's
    /// lane goes on to its next message, and a graceful shutdown waits for
    /// the task. Each transport registers the found peer synchronously, and
    /// the bound does not interrupt that. The bound is this node's own, not the caller's,
    /// so a reply whose peer is registered is sent, also when the answer is
    /// read or the registration ends after the bound.
    pub fn reply_lookup_timeout(mut self, timeout: std::time::Duration) -> Self {
        self.inner = self.inner.reply_lookup_timeout(timeout);
        self
    }

    /// Build the Velo system with the configured transports and discovery.
    ///
    /// Validates the streaming mode before starting transports. A builder with
    /// no stream config, and one that calls `mux_only`, installs only the mux.
    /// A builder with `stream_config` or `stream_bind_addr` installs the mux
    /// beside a per-stream TCP or gRPC listener. Every mode retains the full
    /// rendezvous API.
    ///
    /// # Errors
    ///
    /// Fails before it starts a transport when the mux is turned off, by
    /// `MuxConfig { enabled: false, .. }` or `VELO_MESSENGER_MUX_DISABLE`, and
    /// no stream config is set, because the node would have no remote stream
    /// transport. Also fails when `mux_only` is combined with a stream config
    /// or a disabled mux.
    pub async fn build(self) -> Result<Velo> {
        anyhow::ensure!(
            !self.mux_only || self.stream_config.is_none(),
            "mux_only cannot be combined with stream_config or stream_bind_addr"
        );
        self.reservation_config.validate()?;
        self.task_runtime.validate()?;
        let mode = if self.mux_only {
            StreamMode::MuxOnly
        } else if self.stream_config.is_some() {
            StreamMode::PerStream
        } else {
            StreamMode::MuxDefault
        };
        // Read the override once at build so this instance keeps the same
        // transport offers for every attach.
        let config = resolve_mux_config(
            self.mux_config.unwrap_or_default(),
            messenger_mux_disabled_by_env(),
            mode,
        )?;
        // Built before the messenger, so the transports start on it. A failed
        // build stops it without blocking (see `BuildingRuntime`).
        let (runtime, parts) = match self.task_runtime {
            TaskRuntime::Application => (None, self.inner),
            TaskRuntime::Dedicated { threads } => {
                let (runtime, handle) = crate::task_runtime::VeloRuntime::build(threads)?;
                (Some(runtime), self.inner.task_runtime(handle))
            }
        };
        let mut task_runtime = crate::task_runtime::BuildingRuntime::new(runtime);
        let messenger = parts.build().await?;
        task_runtime.started(messenger.backend());
        let worker_id = messenger.instance_id().worker_id();
        let mux = if config.enabled {
            let mux = crate::streaming::messenger_mux::MessengerMuxTransport::new(
                Arc::clone(&messenger),
                config,
                self.metrics.clone(),
                self.reservation_config.prebind_timeout,
            )?;
            Some(mux)
        } else {
            None
        };

        // A node with a stream config keeps a per-stream listener for peers
        // without the mux. Otherwise the mux itself fills the default
        // transport field. Set metrics before type erasure: the
        // FrameTransport trait carries no metrics handle.
        let (stream_transport, owned_stream_transport): (
            Arc<dyn crate::streaming::FrameTransport>,
            Option<OwnedStreamTransport>,
        ) = match self.stream_config {
            None => {
                // `resolve_mux_config` refused a disabled mux in this mode.
                let mux = mux.as_ref().ok_or_else(|| {
                    anyhow::anyhow!("no stream config requires the messenger mux")
                })?;
                (Arc::clone(mux) as _, None)
            }
            Some(StreamConfig::Tcp(tcp_cfg)) => {
                let bind_addr = tcp_cfg.unwrap_or_default().bind_addr;
                // Built with velo's task runtime entered: its listener and its
                // tasks take the runtime current here.
                let tcp = crate::task_runtime::entered(
                    messenger.task_runtime(),
                    crate::streaming::TcpFrameTransport::new(bind_addr),
                )
                .await?;
                if let Some(metrics) = &self.metrics {
                    tcp.set_metrics(Arc::clone(metrics));
                }
                (tcp.clone() as _, Some(OwnedStreamTransport::Tcp(tcp)))
            }
            #[cfg(feature = "grpc")]
            Some(StreamConfig::Grpc(grpc_cfg)) => {
                let bind_addr = grpc_cfg.unwrap_or_default().bind_addr;
                let grpc = crate::task_runtime::entered(
                    messenger.task_runtime(),
                    crate::streaming::GrpcFrameTransport::new(bind_addr),
                )
                .await
                .map_err(|e| anyhow::anyhow!("Failed to start gRPC streaming transport: {e}"))?;
                if let Some(metrics) = &self.metrics {
                    grpc.set_metrics(Arc::clone(metrics));
                }
                (grpc.clone() as _, Some(OwnedStreamTransport::Grpc(grpc)))
            }
        };
        // Every way the messenger learns a peer reaches the stream
        // transport through this observer, and `_hello` carries the stream
        // endpoint, so a peer that learns this node by `_hello` can attach.
        let backend = messenger.backend();
        backend.set_advertised_peer_info(crate::streaming::peer_table::complete_peer_info(
            messenger.peer_info(),
            stream_transport.as_ref(),
        ))?;
        backend.set_peer_observer(Arc::new(
            crate::streaming::peer_table::StreamPeerTable::new(Arc::downgrade(&stream_transport)),
        ))?;
        let mut registry = std::collections::HashMap::new();
        registry.insert(
            stream_transport.key().as_str().to_string(),
            Arc::clone(&stream_transport),
        );
        if owned_stream_transport.is_some()
            && let Some(mux) = &mux
        {
            registry.insert(
                crate::streaming::FrameTransport::key(mux.as_ref())
                    .as_str()
                    .to_string(),
                Arc::clone(mux) as Arc<dyn crate::streaming::FrameTransport>,
            );
        }

        let anchor_manager = Arc::new(
            crate::streaming::AnchorManagerBuilder::default()
                .default_unattached_timeout(self.reservation_config.unattached_timeout)
                .worker_id(worker_id)
                .transport(Arc::clone(&stream_transport))
                .transport_registry(Arc::new(registry))
                .messenger(Some(Arc::clone(&messenger)))
                .metrics(self.metrics.clone())
                .build()
                .map_err(|e| anyhow::anyhow!("{}", e))?,
        );
        if let Some(mux) = mux {
            anchor_manager.install_mux(mux)?;
        }

        // Register streaming control-plane handlers
        anchor_manager.register_handlers(Arc::clone(&messenger))?;

        // Create RendezvousManager and register handlers
        let rendezvous_manager = Arc::new(match self.metrics.as_ref() {
            Some(m) => crate::rendezvous::RendezvousManager::with_metrics(worker_id, Arc::clone(m)),
            None => crate::rendezvous::RendezvousManager::new(worker_id),
        });
        rendezvous_manager.register_handlers(Arc::clone(&messenger))?;

        // Enable transparent large payload support
        let stager = Arc::new(crate::rendezvous::RendezvousStager::new(Arc::clone(
            &rendezvous_manager,
        )));
        let resolver = crate::rendezvous::RendezvousResolver::new(Arc::clone(&rendezvous_manager))
            .with_fetch_timeout(self.staged_fetch_timeout);
        let resolver = Arc::new(match self.staged_payload_max {
            Some(limit) => resolver.with_limit(limit),
            None => resolver,
        });
        messenger.set_large_payload_support(stager, resolver);

        // Build the RDMA registration layer, if a UCX transport was
        // added through `add_ucx_transport`.
        //
        // Ordering: `MessengerParts::build` above has already called
        // `Transport::start` on every transport (`transports.rs`), so the RMA
        // endpoint this wraps is live. Constructing it earlier would not be
        // unsound — `RdmaEndpoint` is two `Arc`s and answers `NotStarted` until
        // the transport marks itself started — but it would let a registration
        // fail for a reason that reads like a bug.
        #[cfg(all(target_os = "linux", feature = "ucx"))]
        let rdma = match self.ucx_transport.as_ref() {
            Some(transport) => {
                let mut config = self.rdma_config.clone().unwrap_or_default();
                // The kill switch (D6), read once at build. An environment
                // variable rather than only a config field so a rollback is a
                // restart rather than a rebuild, and applied here rather than
                // at each decision point so one process cannot answer half its
                // acquires one way and half the other.
                if rdma_rendezvous_disabled_by_env() {
                    tracing::info!(
                        "VELO_RDMA_RENDEZVOUS_DISABLE is set: the rendezvous RDMA path is off. \
                         Staged data is still readable — every slot answers the chunked path."
                    );
                    config.rendezvous.enabled = false;
                }
                let rendezvous_config = config.rendezvous.clone();
                let registry = Arc::new(crate::rendezvous::rdma::RdmaRegistry::new(
                    crate::rendezvous::rdma::UcxBackend::new(transport.rdma_endpoint()),
                    config,
                    messenger.runtime().clone(),
                    self.metrics.clone(),
                ));
                // Hand the rendezvous manager the registry it was built too
                // early to be given: the registry wraps an RMA endpoint on a
                // transport that has to have started first. This also starts
                // the lease reaper.
                rendezvous_manager.set_rdma_context(
                    Arc::clone(&registry),
                    rendezvous_config,
                    messenger.runtime(),
                )?;
                Some(registry)
            }
            None => None,
        };

        // Assemble Velo
        Ok(Velo {
            inner: Arc::new(VeloInner {
                messenger,
                stream_owner: StreamOwner {
                    manager: Arc::clone(&anchor_manager),
                    transport: owned_stream_transport,
                },
                anchor_manager,
                rendezvous_manager,
                #[cfg(all(target_os = "linux", feature = "ucx"))]
                rdma,
                shutdown: ShutdownOnce {
                    lock: tokio::sync::Mutex::new(()),
                    done: std::sync::atomic::AtomicBool::new(false),
                },
                task_runtime: task_runtime.finish(),
            }),
        })
    }
}

impl Default for VeloBuilder {
    fn default() -> Self {
        Self::new()
    }
}

/// Whether `VELO_RDMA_RENDEZVOUS_DISABLE` asks for the rendezvous RDMA path to
/// be switched off (D6). Parsed by [`kill_switch_set`].
#[cfg(all(target_os = "linux", feature = "ucx"))]
fn rdma_rendezvous_disabled_by_env() -> bool {
    kill_switch_set(
        std::env::var("VELO_RDMA_RENDEZVOUS_DISABLE")
            .ok()
            .as_deref(),
    )
}

/// Which remote stream transports [`VeloBuilder::build`] installs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StreamMode {
    /// `mux_only()`: the mux alone, chosen explicitly.
    MuxOnly,
    /// No stream config: the mux alone, by default.
    MuxDefault,
    /// `stream_config` or `stream_bind_addr`: a per-stream listener, with
    /// the mux beside it unless the mux is off.
    PerStream,
}

/// The mux config `build` installs, with the kill switch applied, or the
/// reason the node cannot start.
///
/// Kept apart from the environment read so the whole grid of mode, config
/// and switch can be tested without setting a process-wide variable.
fn resolve_mux_config(
    mut config: crate::streaming::MuxConfig,
    disabled_by_env: bool,
    mode: StreamMode,
) -> Result<crate::streaming::MuxConfig> {
    let mux_off = !config.enabled || disabled_by_env;
    match mode {
        StreamMode::MuxOnly => anyhow::ensure!(
            !mux_off,
            "mux_only requires the messenger mux; it was disabled by config or VELO_MESSENGER_MUX_DISABLE"
        ),
        // Checked before any transport starts: without the mux this node
        // would have no remote stream transport, and every attach to it would
        // fail long after startup.
        StreamMode::MuxDefault => anyhow::ensure!(
            !mux_off,
            "the messenger mux is disabled (by MuxConfig::enabled or VELO_MESSENGER_MUX_DISABLE) \
             and no per-stream transport is configured: call stream_config or stream_bind_addr \
             on the builder to stream without the mux"
        ),
        StreamMode::PerStream => {}
    }
    if disabled_by_env && config.enabled {
        tracing::info!("VELO_MESSENGER_MUX_DISABLE is set: disabling the messenger mux");
        config.enabled = false;
    }
    Ok(config)
}

/// Whether `VELO_MESSENGER_MUX_DISABLE` asks for the messenger mux to be
/// switched off. Parsed by [`kill_switch_set`].
///
/// The mux is on by default, so an application that never calls
/// `messenger_mux()` has no configuration of its own to turn it off with.
/// This variable makes that rollback a restart rather than a rebuild.
fn messenger_mux_disabled_by_env() -> bool {
    kill_switch_set(std::env::var("VELO_MESSENGER_MUX_DISABLE").ok().as_deref())
}

/// The parsing half of every `*_DISABLE` kill switch, split out so it can be
/// tested.
///
/// Only `1`, `true`, `yes` and `on` (any case) count. A variable set to
/// anything else — `0`, `false`, an empty string, a typo — leaves the feature
/// enabled, because a kill switch that fires on a typo is worse than one that
/// occasionally does not fire on a misspelling: the first silently costs
/// performance in production, the second is visible the moment somebody checks
/// the metric.
///
/// The environment is process-global and `cargo test` runs in parallel, so a
/// test that *set* a variable would silently switch the feature off for every
/// other test building a `Velo` at that moment. Splitting the decision from the
/// read means the rule can be checked exhaustively without touching the
/// process; each switch's end-to-end effect is covered through the config
/// field it writes, or by a test binary of its own.
fn kill_switch_set(value: Option<&str>) -> bool {
    value.is_some_and(|v| {
        let v = v.trim().to_ascii_lowercase();
        v == "1" || v == "true" || v == "yes" || v == "on"
    })
}

impl Velo {
    /// Create a builder for configuring Velo.
    pub fn builder() -> VeloBuilder {
        VeloBuilder::new()
    }

    /// A [`WeakVelo`] for this instance. Use it where a strong clone would
    /// make the instance keep itself alive, such as in its own handlers.
    pub fn downgrade(&self) -> WeakVelo {
        WeakVelo {
            inner: Arc::downgrade(&self.inner),
        }
    }

    /// Get the underlying messenger.
    pub fn messenger(&self) -> &Arc<Messenger> {
        &self.inner.messenger
    }

    /// Begin Phase 1 (Gate) of graceful shutdown: reject new inbound requests
    /// while responses, acks, events, and the messages of streams already open
    /// keep flowing.
    ///
    /// Transport listeners answer each rejected request with a ShuttingDown
    /// correlation reply, so remote senders fail fast ("peer is shutting
    /// down") instead of hanging until their response timeout. Handlers
    /// already running continue to completion. Call [`shutdown`](Self::shutdown)
    /// to also wait for them and tear down. To let open streams finish first,
    /// call this, wait for them, then call `shutdown`. Idempotent.
    pub fn begin_drain(&self) {
        self.inner.messenger.begin_drain();
    }

    /// The messenger half of [`shutdown`](Self::shutdown): the RDMA sweep,
    /// then gate, drain, mux-send join, teardown and close. It runs once per
    /// instance, under the lock every clone shares.
    async fn shutdown_messenger(&self, policy: ShutdownPolicy) {
        // Serialised, and run once. `Velo` is `Clone`, so two clones can arrive
        // here together; the sequence below takes a transport join handle and
        // then declares memory released on the strength of that join having
        // finished, which is only true for whoever took it. A second caller
        // waits here and returns as soon as the first is done.
        let _running = self.inner.shutdown.lock.lock().await;
        if self
            .inner
            .shutdown
            .done
            .load(std::sync::atomic::Ordering::Acquire)
        {
            return;
        }
        // A failed teardown is final. Running the RDMA sweep again would spend
        // its budget against torn-down transports, then panic anyway. (The
        // backend refuses to drain again on its own.)
        if let Some(error) = self.inner.messenger.backend().teardown_failure() {
            panic!("transport teardown failed: {error}");
        }

        // Shadowed with what is left of the caller budget after the sweep, so
        // the two phases share one deadline instead of taking one each.
        #[cfg(all(target_os = "linux", feature = "ucx"))]
        let policy = {
            let started = std::time::Instant::now();
            if let Some(rdma) = &self.inner.rdma {
                self.begin_drain();
                // Before the sweep, and load-bearing for it. This stops the
                // lease reaper — so it is not taking the same memory apart
                // from the other end while the sweep walks it — and moves
                // every pinned slot to the heap, which is what releases the
                // pool suballocations and region in-flight guards the sweep's
                // drains are about to wait on. A single long-lived anchor left
                // in place would consume the entire budget below on a drain
                // that cannot finish.
                //
                // The demotion copies everything currently staged in
                // registered memory onto the heap, once. That is the cost of
                // letting a chunked pull admitted before the gate finish
                // rather than fail mid-transfer, and it is bounded by what was
                // staged.
                //
                // Cancelling the reaper is not a join: a tick already running
                // may still complete. That overlap is benign — both paths end
                // a lease through the same atomic store operations, and the
                // sweep is trying to make slots disappear anyway.
                self.inner.rendezvous_manager.shutdown();
                let budget = match &policy {
                    ShutdownPolicy::Timeout(deadline) => *deadline,
                    ShutdownPolicy::WaitForever => rdma.shutdown_timeout(),
                };
                rdma.shutdown(budget).await;
            }
            match &policy {
                ShutdownPolicy::Timeout(deadline) => {
                    ShutdownPolicy::Timeout(deadline.saturating_sub(started.elapsed()))
                }
                ShutdownPolicy::WaitForever => ShutdownPolicy::WaitForever,
            }
        };

        let backend = self.inner.messenger.backend();
        backend.drain(policy).await;
        // A cancelled task can still be in a poll that sends a batch. Join it
        // before transport teardown, but leave ingress for reader detachment.
        self.inner.anchor_manager.stop_sending().await;
        backend.finish_shutdown().await;

        // Teardown has returned, so the progress thread has force-unmapped
        // everything it still held: nothing is pinned any more, and every latch
        // the sweep could not resolve honestly can be resolved now.
        #[cfg(all(target_os = "linux", feature = "ucx"))]
        if let Some(rdma) = &self.inner.rdma {
            rdma.latch_all_deregistered();
        }

        self.inner
            .shutdown
            .done
            .store(true, std::sync::atomic::Ordering::Release);
    }

    /// Shut this instance down: drain messenger work, tear down its
    /// transports, and stop its streaming services.
    ///
    /// The messenger transports go through four phases:
    ///
    /// 1. **Gate** — new inbound requests are rejected (see
    ///    [`begin_drain`](Self::begin_drain)).
    /// 2. **Drain** — wait, per `policy`, for accepted work to finish: both
    ///    handlers that are running and requests still on the inbound queue,
    ///    which are counted from the moment a transport admits them. Their
    ///    responses still flow out through the gate.
    /// 3. **Teardown** — cancel listeners, connections, and transports.
    /// 4. **Close** — wait for each transport's [`Transport::closed`], so what
    ///    it wrote is on the wire (bounded by the transport, not by `policy`).
    ///
    /// Then the streaming services stop. Live streams are cancelled, and the
    /// receive loops and the streaming transport tasks owned by the builder
    /// are joined. Stream reader pumps are cancelled, not joined. Custom frame
    /// transports remain the caller's responsibility. Stream watchdogs and
    /// heartbeats are cancelled. If the sender of a stream is on this
    /// instance, shutdown cancels that sender: its `cancellation_token` fires,
    /// and later sends fail. The reader ends when the application drops or
    /// finalizes the sender.
    ///
    /// After this returns the instance can no longer send or receive, and no
    /// further handler is dispatched. Use it when an instance is removed while
    /// its Tokio runtime stays alive. It closes resources; drop the instance
    /// and its handles to release their memory.
    ///
    /// # Open streams and the drain
    ///
    /// Streams opened before the drain keep flowing through it: the gate lets
    /// their messages through. The drain counts each such message only while
    /// its handler runs, not the stream, so an open stream, busy or quiet, does
    /// not hold this call open. Teardown then ends the streams that ride the
    /// messenger mux. To let streams finish, call
    /// [`begin_drain`](Self::begin_drain), wait for them, then call this.
    ///
    /// # What a timeout leaves behind
    ///
    /// Under [`ShutdownPolicy::WaitForever`] the drain costs nothing: it
    /// completes only once the queue is empty *and* every accepted handler has
    /// finished, so every admitted request ran to completion. Under
    /// [`ShutdownPolicy::Timeout`] two things outlive the return.
    ///
    /// Work still queued when teardown starts is abandoned rather than
    /// dispatched: the message handler drops the backlog at teardown.
    /// Teardown starts after the drain timeout and after the mux's send tasks
    /// are joined, so work queued in that gap can still be dispatched. Its
    /// senders were admitted, so they get no `ShuttingDown` correlation and
    /// wait out their own response timeout. (The in-flight guards riding with
    /// those messages *are* released as they are dropped. Left parked in the
    /// channel buffer, they would pin the in-flight count above zero for good
    /// and wedge every later drain wait.)
    ///
    /// A handler already *running* when the timeout expires is not cancelled
    /// either: teardown stops dispatch, it does not abort tasks. It finishes in
    /// the background after this call has returned. Sequence anything a
    /// handler touches accordingly. Both are the price of bounding shutdown.
    ///
    /// # RDMA registrations go first, and are declared released last
    ///
    /// When an RDMA registration layer is installed, shutdown has four
    /// steps:
    ///
    /// 1. [`begin_drain`](Self::begin_drain) — idempotent, and repeated by the
    ///    messenger shutdown below. Closing the inbound gate first means no new
    ///    request can start while registrations are being torn down. The pull
    ///    of a payload staged before the drain still passes the gate, but a
    ///    draining owner answers it chunked, never with an RDMA descriptor.
    /// 2. The registry sweep: registrations refused,
    ///    in-flight transfers drained, every region and arena unmapped.
    /// 3. Messenger gate, drain, teardown and close, unchanged.
    /// 4. Every registration that survived step 2 is declared released.
    ///
    /// Step 1 to 2 is load-bearing, not tidiness. An RDMA GET is issued by the
    /// *peer's* NIC, so it never appears in this instance's in-flight counts;
    /// tearing the transport down first and unmapping afterwards would
    /// deregister memory a peer is still reading.
    ///
    /// Step 4 is what makes [`RegionGuard::deregistered`] a signal worth
    /// waiting on. A region whose unmap could not be confirmed in step 2 — a
    /// wedged backend, a transport already going down — is nonetheless
    /// genuinely unmapped once step 3 returns, because transport teardown
    /// force-unmaps everything the progress thread still holds. Without step 4
    /// those latches would stay pending forever and a caller waiting on one
    /// would hold its memory for the life of the process.
    ///
    /// Step 2 begins by moving anything staged in registered memory onto the
    /// heap. That releases what the sweep's own drains wait on, and it costs
    /// one transient copy of everything staged — the price of letting a
    /// chunked transfer that was already admitted finish rather than fail
    /// halfway through.
    ///
    /// Step 4 is itself conditional: it checks with the backend that nothing is
    /// still registered, and declines to declare anything released if the
    /// answer is not "none". After an abnormal teardown — a panicking progress
    /// thread — the latches therefore stay pending and that memory is leaked on
    /// purpose. Velo will not tell a caller to free pages it cannot establish
    /// were released.
    ///
    /// # A dedicated task runtime
    ///
    /// Under [`TaskRuntime::Dedicated`] this stops velo's runtime last, after
    /// the transports have closed, and returns once its threads have exited.
    /// A task that blocks one of them gets 2 seconds; the thread is then left
    /// behind. Calls and streams on a clone fail from then on, as they do
    /// after shutdown on the application's runtime.
    ///
    /// # Where to call it
    ///
    /// Not from a handler of this instance, and not from a task a handler
    /// waits for. The handler's own message is work in flight, so
    /// [`ShutdownPolicy::WaitForever`] would wait for itself. Not from a task on
    /// velo's own runtime either, such as one that a transport from another
    /// crate spawned there: the stop drops that task before this returns.
    ///
    /// # Called once, even from clones
    ///
    /// [`Velo`] is `Clone`, so concurrent callers are possible. They are
    /// serialised: the first runs the four steps above, and the rest wait for
    /// it and skip them. Every caller then runs the streaming step and waits
    /// for the transports to close, so each returns once both are done.
    ///
    /// Only one caller can take the transport's join handle, and step 4's
    /// claim rests on that join having completed — a second caller running
    /// the tail concurrently would be declaring memory released while the
    /// progress thread was still alive.
    ///
    /// # One deadline, not one per phase
    ///
    /// [`ShutdownPolicy::Timeout`] bounds the sweep and messenger drain
    /// together, rather than giving each phase the full duration. Joining mux
    /// tasks comes after the drain and needs the owning runtime to make
    /// progress. The transports' close step also comes on top: it is bounded by each
    /// transport's own [`Transport::closed`] (QUIC: 2.5 s; TCP and UDS: their
    /// teardown grace, 1 s unless the builder set it, plus 1.5 s), not by the policy,
    /// because cutting it short would discard frames already written.
    /// Under [`ShutdownPolicy::WaitForever`] the sweep still takes
    /// [`RdmaConfig::shutdown_timeout`](crate::rendezvous::rdma::RdmaConfig::shutdown_timeout), because a peer that crashed
    /// mid-transfer must not wedge shutdown forever even when the caller is
    /// willing to wait on local work.
    ///
    /// # Panics
    ///
    /// Panics if a transport's shutdown hook panicked. The other hooks still
    /// ran, but shutdown cannot report the instance, or its RDMA memory, as
    /// released. A later call panics at once, without draining again.
    pub async fn shutdown(&self, policy: ShutdownPolicy) {
        self.shutdown_messenger(policy).await;
        self.inner.anchor_manager.shutdown().await;
        if let Some(transport) = &self.inner.stream_owner.transport {
            transport.shutdown().await;
        }
        self.inner.messenger.closed().await;
        // Last: the transports have closed, and nothing above still needs a
        // task on this runtime.
        if let Some(runtime) = &self.inner.task_runtime {
            runtime.stop().await;
        }
    }

    /// Get the instance ID of this system.
    pub fn instance_id(&self) -> InstanceId {
        self.inner.messenger.instance_id()
    }

    /// The route for this node's transport `key`, to name on sends with
    /// `.route(...)`.
    ///
    /// Resolve it once and reuse it: a send with a route hashes nothing.
    /// Fails with [`TransportChoiceError::NotInstalled`] when this node has
    /// no transport with that key.
    pub fn transport_route(
        &self,
        key: impl Into<TransportKey>,
    ) -> Result<TransportRoute, TransportChoiceError> {
        self.inner.messenger.backend().transport_route(&key.into())
    }

    /// The transports `instance` is registered on, its primary first and then
    /// the rest in this node's priority order. `None` when it is not
    /// registered.
    ///
    /// A send may name any transport in the list. One that names another
    /// fails with [`TransportChoiceError::NotServedByPeer`].
    pub fn peer_transports(&self, instance: InstanceId) -> Option<Vec<TransportKey>> {
        self.inner.messenger.backend().peer_transports(instance)
    }

    /// The largest frame, header and payload, that this node's transport for
    /// `route` says it carries to `instance`, or `None` when the transport
    /// cannot say.
    ///
    /// This is this node's outbound limit on the route, not the limit at the
    /// peer's end. Fails when the route was made by another node, or
    /// `instance` is not registered on its transport.
    pub fn route_capacity(
        &self,
        instance: InstanceId,
        route: TransportRoute,
    ) -> Result<Option<usize>, TransportChoiceError> {
        self.inner
            .messenger
            .backend()
            .route_capacity(instance, route)
    }

    /// Probe `instance` over `route`'s transport, with
    /// [`Transport::check_health`]. Never falls back to another transport.
    ///
    /// Fails with [`PeerProbeError::Choice`] before any probe runs when the
    /// route cannot be used for `instance`, and with
    /// [`PeerProbeError::Health`] when the probe fails.
    pub async fn probe_peer(
        &self,
        instance: InstanceId,
        route: TransportRoute,
        timeout: std::time::Duration,
    ) -> Result<(), PeerProbeError> {
        self.inner
            .messenger
            .backend()
            .probe_peer(instance, route, timeout)
            .await
    }

    /// This node's transports, in its priority order: the order they were
    /// added to the builder.
    pub fn transport_keys(&self) -> Vec<TransportKey> {
        self.inner.messenger.backend().transport_keys()
    }

    /// Write everything the messenger mux has staged, to every peer.
    ///
    /// This is the flush point
    /// [`FlushPolicy::Manual`](crate::streaming::FlushPolicy::Manual) is named
    /// for. A serving loop calls it once per forward pass:
    ///
    /// ```ignore
    /// for request in &mut active {
    ///     request.sender.send(token).await?;   // stage
    /// }
    /// velo.flush_batch();                      // one write per peer
    /// ```
    ///
    /// **Sync and non-blocking.** It kicks each batcher and returns; it does not
    /// wait for the write, and it is not a backpressure point. Whether a
    /// congested peer slows the producer down stays the job of per-slot credit
    /// and of transport admission, exactly as it is when nobody calls this.
    ///
    /// **Every peer, not one.** A producer holds `StreamSender`s and cannot know
    /// which batcher each one feeds — the destination is packed into the anchor
    /// handle and resolved several layers below. So there is nothing to name,
    /// and the flush covers whatever this node has staged for anyone.
    ///
    /// **Valid under either policy, and never an error.** Under
    /// [`FlushPolicy::Auto`](crate::streaming::FlushPolicy::Auto) it forces a
    /// write ahead of the conditions the batcher would otherwise have waited
    /// for; under `Manual` it is the write. It is a cheap no-op when no mux is
    /// installed or when nothing is staged, so a call site does not have to know
    /// how the node was configured.
    ///
    /// A burst between two calls is a *hint*, not a frame boundary: the size
    /// clamps, the records that carry liveness, and credit may each cut a wire
    /// batch in between, so a caller may not assume what it bracketed arrives as
    /// one `_stream_batch`. See `docs/src/concepts/batched-streaming.md` § "Flush policy".
    pub fn flush_batch(&self) {
        self.inner.anchor_manager.flush_mux_batches();
    }

    /// Get the peer information for this instance.
    ///
    /// The returned [`PeerInfo`] carries the messenger transport entries.
    /// A node built with [`VeloBuilder::stream_config`] or
    /// [`VeloBuilder::stream_bind_addr`] also publishes a per-stream endpoint,
    /// such as `tcp-stream` or `grpc-stream`, for the peer's per-stream
    /// transport to connect to. Otherwise the primary
    /// stream transport is the mux, which uses the messenger endpoints and
    /// adds no streaming endpoint.
    pub fn peer_info(&self) -> PeerInfo {
        self.inner.messenger.backend().advertised_peer_info()
    }

    /// Get the distributed event system.
    #[cfg(feature = "services")]
    pub fn events(&self) -> &Arc<VeloEvents> {
        self.inner.messenger.events()
    }

    /// Create an EventManager wired with the distributed backend.
    #[cfg(feature = "services")]
    pub fn event_manager(&self) -> EventManager {
        self.inner.messenger.event_manager()
    }

    /// Fire-and-forget builder (no response expected).
    pub fn am_send(&self, handler: &str) -> Result<AmSendBuilder> {
        self.inner.messenger.am_send(handler)
    }

    /// Active-message synchronous completion (await handler finish).
    pub fn am_sync(&self, handler: &str) -> Result<AmSyncBuilder> {
        self.inner.messenger.am_sync(handler)
    }

    /// Unary builder returning raw bytes.
    pub fn unary(&self, handler: &str) -> Result<UnaryBuilder> {
        self.inner.messenger.unary(handler)
    }

    /// Typed unary builder returning deserialized response.
    pub fn typed_unary<R: serde::de::DeserializeOwned + Send + 'static>(
        &self,
        handler: &str,
    ) -> Result<TypedUnaryBuilder<R>> {
        self.inner.messenger.typed_unary(handler)
    }

    /// Register a handler on this instance.
    pub fn register_handler(&self, handler: Handler) -> Result<()> {
        self.inner.messenger.register_handler(handler)
    }

    /// Connect to a peer by registering their peer information.
    ///
    /// Fans out to every messenger transport and to the streaming transport,
    /// so each can extract its own entry from the peer's [`WorkerAddress`]
    /// and cache the resolved endpoint. Fails only if no messenger transport
    /// accepts the peer. A streaming endpoint this node cannot use is logged
    /// as a warning; the peer can still be messaged, and an attach to it
    /// fails as one to a peer never registered.
    ///
    /// A peer learned any other way reaches the streaming transport too: by
    /// its `_hello`, or by discovery when a send names its worker.
    pub fn register_peer(&self, peer_info: PeerInfo) -> Result<()> {
        self.inner.messenger.register_peer(peer_info)
    }

    /// Forget a peer that [`register_peer`](Self::register_peer) added.
    ///
    /// A long-lived node whose peers come and go calls this when a peer
    /// leaves. A restarted peer has a new instance id, so without it the
    /// node keeps the state of every peer it ever served. This drops the
    /// peer from every messenger transport and from the streaming
    /// transport, closes the connections to it, and forgets its handler
    /// list. Then a send to it fails as a send to a peer never registered
    /// does, and a later `register_peer`, with the same or a new id, starts
    /// fresh. Other peers are not affected.
    ///
    /// Synchronous, cheap, and idempotent. Unregister only an idle peer: a
    /// send, stream, or handshake in flight to it may fail, and one that
    /// finishes after this call can register the peer again. A `_hello`
    /// from the peer registers it again too. The messenger mux keeps small
    /// per-peer receive tables that this does not drop.
    pub fn unregister_peer(&self, instance_id: InstanceId) {
        self.inner.messenger.unregister_peer(instance_id);
    }

    /// Discover a peer by instance_id and register it for communication.
    ///
    /// Resolves the [`PeerInfo`] through the configured [`PeerDiscovery`]
    /// backend and registers it as [`Self::register_peer`] does.
    pub async fn discover_and_register_peer(&self, instance_id: InstanceId) -> Result<()> {
        let discovery = self.inner.messenger.discovery().ok_or_else(|| {
            anyhow::anyhow!(
                "No discovery backend configured. Cannot discover instance {}",
                instance_id
            )
        })?;
        let peer_info = discovery.discover_by_instance_id(instance_id).await?;
        self.register_peer(peer_info)
    }

    /// Check whether a specific instance has subscribed to a locally-owned event.
    #[cfg(feature = "services")]
    pub fn has_event_subscriber(&self, handle: EventHandle, subscriber: InstanceId) -> bool {
        self.inner
            .messenger
            .has_event_subscriber(handle, subscriber)
    }

    /// Get the list of handlers available on a remote instance.
    pub async fn available_handlers(&self, instance_id: InstanceId) -> Result<Vec<String>> {
        self.inner.messenger.available_handlers(instance_id).await
    }

    /// Refresh the handler list for a remote instance.
    pub async fn refresh_handlers(&self, instance_id: InstanceId) -> Result<()> {
        self.inner.messenger.refresh_handlers(instance_id).await
    }

    /// Wait for a specific handler to become available on a remote instance.
    ///
    /// Returns at once, with no network I/O, when the handler list already
    /// learned for `instance_id` names `handler_name`. Otherwise it refreshes
    /// the list with a `_hello` round trip up to 10 times, 100 ms apart, and
    /// returns a timeout error if the handler has not appeared. It is
    /// therefore not a reachability probe: once a handler is known, a later
    /// call does not check that the peer is still there. The cached list is
    /// kept until [`Self::unregister_peer`], which is safe because an instance
    /// id names one process, and a restarted peer has a new one.
    pub async fn wait_for_handler(
        &self,
        instance_id: InstanceId,
        handler_name: &str,
    ) -> Result<()> {
        self.inner
            .messenger
            .wait_for_handler(instance_id, handler_name)
            .await
    }

    /// Get the list of handlers registered on this local instance.
    pub fn list_local_handlers(&self) -> Vec<String> {
        self.inner.messenger.list_local_handlers()
    }

    /// The metrics of the runtime velo runs its own tasks on, or `None` under
    /// [`TaskRuntime::Application`], where they share the application's.
    ///
    /// A `worker_total_busy_duration` that grows as fast as the clock means that
    /// the worker is saturated.
    ///
    /// tokio adds to that duration when the worker parks, and between batches of
    /// tasks. A worker that one task holds therefore shows no new busy time until
    /// the task lets go. Once the runtime has stopped, the counters stay where
    /// they were, and `num_workers` still gives the configured count.
    pub fn task_runtime_metrics(&self) -> Option<tokio::runtime::RuntimeMetrics> {
        self.inner
            .task_runtime
            .as_ref()
            .map(|runtime| runtime.metrics())
    }

    /// The runtime that built this instance. The application's handlers run
    /// on it.
    pub fn runtime(&self) -> &tokio::runtime::Handle {
        self.inner.messenger.runtime()
    }

    /// Get the task tracker.
    pub fn tracker(&self) -> &tokio_util::task::TaskTracker {
        self.inner.messenger.tracker()
    }

    /// Create a new streaming anchor.
    ///
    /// Returns a [`StreamAnchor<T>`] that embeds the [`StreamAnchorHandle`];
    /// obtain it via [`.handle()`](StreamAnchor::handle) to pass to a sender
    /// (possibly on another worker) for attachment.
    pub fn create_anchor<T>(&self) -> StreamAnchor<T> {
        self.inner.anchor_manager.create_anchor::<T>()
    }

    /// Create a new streaming anchor with per-anchor liveness settings.
    ///
    /// Each `Some` field of `config` overrides this node's default; `None`
    /// inherits it.
    pub fn create_anchor_with_config<T>(&self, config: streaming::AnchorConfig) -> StreamAnchor<T> {
        self.inner
            .anchor_manager
            .create_anchor_with_config::<T>(config)
    }

    /// How many SPSC anchors this node holds now.
    ///
    /// MPSC anchors are not counted. The `velo_streaming_active_anchors`
    /// gauge counts both kinds.
    pub fn active_anchor_count(&self) -> usize {
        self.inner.anchor_manager.active_anchor_count()
    }

    /// Renew anchor reservations this node holds on other nodes, or on itself,
    /// before a producer opens its stream.
    ///
    /// Reservations that are attached, cancelled, expired or replaced are
    /// skipped. Only a transport failure returns an error, so `Ok` does not
    /// prove that a reservation still exists. The caller decides when to renew
    /// and bounds the call with its own deadline.
    pub async fn renew_reservations(
        &self,
        reservations: &[streaming::AnchorReservation],
    ) -> Result<()> {
        self.inner
            .anchor_manager
            .renew_reservations(reservations)
            .await
    }

    /// Renew held reservations every `interval`, where velo's own tasks run.
    ///
    /// Under [`TaskRuntime::Dedicated`] the renewals go on while the
    /// application holds all its worker threads. Choose at most a third of the
    /// reservations' lifetime, so that one lost renewal does not end them. Hold
    /// a reservation as soon as its request arrives: its first renewal comes up
    /// to one interval later, and does not help one that expires before that.
    /// Fails if `interval` is zero.
    ///
    /// ```no_run
    /// # use std::time::Duration;
    /// # use velo::streaming::AnchorReservation;
    /// # fn wait_for_a_worker(velo: &velo::Velo, reply: velo::StreamAnchorHandle) -> anyhow::Result<()> {
    /// let keeper = velo.keep_reservations(Duration::from_secs(30))?;
    /// let held = keeper.hold(AnchorReservation::new(reply, None));
    /// // The request waits for a worker. When its stream is attached:
    /// drop(held);
    /// # Ok(())
    /// # }
    /// ```
    pub fn keep_reservations(
        &self,
        interval: std::time::Duration,
    ) -> Result<streaming::ReservationKeeper> {
        streaming::ReservationKeeper::start(&self.inner.anchor_manager, interval)
    }

    /// Attach a sender to an existing anchor.
    ///
    /// A handle whose anchor lives on another worker attaches over the
    /// network: this node asks the anchor's node with an `_anchor_attach`
    /// message, and the stream rides the transport the two agree on. A handle
    /// whose anchor lives on this node attaches locally: the anchor must exist
    /// and have no sender, and it is marked attached at once. Items from a
    /// local sender go straight to the [`StreamAnchor<T>`], with no transport.
    ///
    /// # Errors
    /// - [`AttachError::AnchorNotFound`] if this node holds no anchor for the
    ///   handle (local path)
    /// - [`AttachError::AlreadyAttached`] if another sender is already connected, which
    ///   includes a pre-bound slot an `OpenSlot` has already claimed (local path)
    /// - [`AttachError::TransportError`] for all remote path errors (messenger unavailable,
    ///   AM send failed, remote error response)
    ///
    /// Over the mux, the consumer places the stream on the lane with the
    /// fewest streams from this worker;
    /// [`attach_anchor_keyed`](Self::attach_anchor_keyed) places
    /// it by a key instead.
    pub async fn attach_anchor<T: serde::Serialize>(
        &self,
        handle: StreamAnchorHandle,
    ) -> Result<StreamSender<T>, AttachError> {
        self.inner
            .anchor_manager
            .attach_stream_anchor::<T>(handle)
            .await
    }

    /// Attach a sender to an anchor, placing the stream on the mux lane `key`
    /// hashes to.
    ///
    /// The key is a placement hint, not an ordering guarantee: streams with
    /// one key to one consumer share a lane, but the mux never orders records
    /// across streams. [`attach_anchor`](Velo::attach_anchor) lets the
    /// consumer pick the least-used lane instead.
    pub async fn attach_anchor_keyed<T: serde::Serialize>(
        &self,
        handle: StreamAnchorHandle,
        key: u64,
    ) -> Result<StreamSender<T>, AttachError> {
        self.inner
            .anchor_manager
            .attach_stream_anchor_keyed::<T>(handle, key)
            .await
    }

    /// Bind a mux slot for `handle` and start its feed now, so its sender
    /// never has to ask for one.
    ///
    /// Returns the terms that sender must open on, to be carried to it in
    /// whatever envelope the application already sends — see
    /// [`StreamOpenTicket`] and its counterpart
    /// [`open_anchor_stream`](Self::open_anchor_stream). Everything the
    /// `_anchor_attach` handler would have done on the round trip happens here
    /// instead, so the sender's first record is its first message.
    ///
    /// `None` means *no ticket was minted; attach the ordinary way*, and as a
    /// return it is never an error. With no mux installed nothing here can run
    /// and every stream takes the per-stream path — which is what keeps
    /// `MuxConfig::enabled` the complete rollback for this path too, and why
    /// that `None` alone is silent.
    ///
    /// `None` is also the answer for a handle this node cannot pre-bind: one
    /// belonging to another worker, an MPSC anchor, an anchor already attached
    /// or already pre-bound, or one that has since been removed. Those are
    /// logged at debug and recorded as `outcome="error"` under
    /// `velo_streaming_anchor_operations_total{operation="prebind"}`, because
    /// unlike the rollback they are a caller mistake rather than a
    /// configuration.
    ///
    /// Must be called from a runtime context: it spawns the stream watchdog,
    /// exactly as the attach handler does for a mux bind.
    ///
    /// The ticket waits for the configured reservation timeout (180 seconds
    /// by default). Holders can extend it with [`Self::renew_reservations`].
    /// Heartbeat detection starts when `OpenSlot` claims the bind. The ordinary
    /// unattached timeout stays paused while the reservation exists.
    /// Renewing a claimed, expired, cancelled, or replaced reservation is a no-op.
    ///
    /// The ticket names the mux lane with the least load on this node: its
    /// live slots from every peer, plus its pre-binds not yet claimed,
    /// released or expired. [`prebind_anchor_keyed`](Self::prebind_anchor_keyed)
    /// places it by a key instead.
    pub fn prebind_anchor(
        &self,
        handle: StreamAnchorHandle,
    ) -> Option<streaming::control::StreamOpenTicket> {
        self.inner.anchor_manager.prebind_anchor(handle)
    }

    /// As [`prebind_anchor`](Velo::prebind_anchor), placing the stream on the
    /// mux lane `key` hashes to.
    ///
    pub fn prebind_anchor_keyed(
        &self,
        handle: StreamAnchorHandle,
        key: u64,
    ) -> Option<streaming::control::StreamOpenTicket> {
        self.inner.anchor_manager.prebind_anchor_keyed(handle, key)
    }

    /// Open the sender half of a stream whose slot the receiver already bound.
    ///
    /// The zero-RTT twin of [`attach_anchor`](Self::attach_anchor):
    /// the same tail with the `_anchor_attach` round trip cut out, because
    /// `ticket` already carries the answer that round trip existed to fetch.
    /// The receiver minted it with [`prebind_anchor`](Self::prebind_anchor);
    /// the application carried it here.
    ///
    /// The worker's first batch opens the pre-bound slot by the ticket's
    /// routing session id, which is the claim — bind-on-`OpenSlot` is how a mux
    /// bind has always been taken up, and nothing about that changes.
    ///
    /// `Ok` means the local egress slot is staged, not that the receiver has
    /// accepted the ticket: the `OpenSlot` this call stages is eager and
    /// unacked, the same as an ordinary attach's, so a ticket whose bind was
    /// already released or has expired still returns `Ok` here and only
    /// surfaces later, as a send failure on the returned `StreamSender`.
    ///
    /// Slot lifecycle signals reach the producer even before its first send.
    ///
    /// # Errors
    /// - [`AttachError::TransportError`] if `handle` names this node's own
    ///   worker id (a ticket is for a *different* worker to open; a
    ///   same-worker sender should use
    ///   [`attach_anchor`](Self::attach_anchor) instead), if
    ///   the ticket names `messenger-mux-v2` but this node has no mux
    ///   installed, if the ticket names a transport key this node cannot
    ///   resolve, or if staging the local slot fails after retrying a
    ///   batcher that keeps retiring underneath it.
    pub async fn open_anchor_stream<T: serde::Serialize>(
        &self,
        handle: StreamAnchorHandle,
        ticket: streaming::control::StreamOpenTicket,
    ) -> Result<StreamSender<T>, AttachError> {
        self.inner
            .anchor_manager
            .open_anchor_stream::<T>(handle, ticket)
            .await
    }

    // -----------------------------------------------------------------------
    // MPSC anchor API
    // -----------------------------------------------------------------------

    /// Create a new MPSC streaming anchor with manager defaults.
    ///
    /// Returns an [`streaming::mpsc::MpscStreamAnchor`] that accepts frames
    /// from many senders (each tagged with a unique
    /// [`streaming::mpsc::SenderId`]) and surfaces them to a single consumer.
    /// Sender lifecycle events (`Detached`, `Dropped`) are non-terminal — the
    /// stream only ends when the consumer cancels it or the anchor is dropped.
    pub fn create_mpsc_anchor<T>(&self) -> streaming::mpsc::MpscStreamAnchor<T> {
        self.inner.anchor_manager.create_mpsc_anchor::<T>()
    }

    /// Create a new MPSC streaming anchor with per-anchor config
    /// (`max_senders`, `unattached_timeout`, `heartbeat_interval`,
    /// `channel_capacity`).
    pub fn create_mpsc_anchor_with_config<T>(
        &self,
        config: streaming::mpsc::MpscAnchorConfig,
    ) -> streaming::mpsc::MpscStreamAnchor<T> {
        self.inner
            .anchor_manager
            .create_mpsc_anchor_with_config::<T>(config)
    }

    /// Attach a sender to an MPSC anchor. Handles both local (same-worker)
    /// and cross-worker targets automatically.
    pub async fn attach_mpsc_anchor<T: serde::Serialize>(
        &self,
        handle: StreamAnchorHandle,
    ) -> Result<streaming::mpsc::MpscStreamSender<T>, AttachError> {
        self.inner
            .anchor_manager
            .attach_mpsc_stream_anchor::<T>(handle)
            .await
    }

    /// As [`attach_mpsc_anchor`](Velo::attach_mpsc_anchor), placing the sender
    /// on the mux lane `key` hashes to.
    ///
    pub async fn attach_mpsc_anchor_keyed<T: serde::Serialize>(
        &self,
        handle: StreamAnchorHandle,
        key: u64,
    ) -> Result<streaming::mpsc::MpscStreamSender<T>, AttachError> {
        self.inner
            .anchor_manager
            .attach_mpsc_stream_anchor_keyed::<T>(handle, key)
            .await
    }

    // -----------------------------------------------------------------------
    // Rendezvous API
    // -----------------------------------------------------------------------

    /// Stage data at this worker and return a [`DataHandle`].
    ///
    /// The handle encodes this worker's ID and a local slot ID. Pass it to
    /// consumers via any channel (AM, event, typed message field).
    /// Default refcount is 1.
    pub fn register_data(&self, data: bytes::Bytes) -> DataHandle {
        self.inner.rendezvous_manager.register_data(data)
    }

    /// Stage data with options (TTL, etc.) and return a [`DataHandle`].
    pub fn register_data_with(&self, data: bytes::Bytes, opts: RegisterOptions) -> DataHandle {
        self.inner.rendezvous_manager.register_data_with(data, opts)
    }

    /// Stage data in RDMA-registered pool memory, so consumers that can issue
    /// an RDMA GET read it without a chunk round trip.
    ///
    /// # This never fails
    ///
    /// It returns a [`DataHandle`], not a `Result`, and that is the contract.
    /// Pool exhaustion, a registered-bytes budget that is already spent, a
    /// switched-off kill switch, an instance with no UCX transport at all —
    /// every one of them stages the data in plain memory instead and records
    /// the reason on `velo_rendezvous_rdma_path_total`. Pinning is a transfer
    /// optimisation, and a *staging* call that failed because the pool was busy
    /// would push a fallback onto every caller that most of them would get
    /// wrong.
    ///
    /// The slot is readable either way: a pinned slot still answers the chunked
    /// path, so falling back changes how fast the data moves and never whether
    /// it can be reached.
    ///
    /// # Cost
    ///
    /// One copy, always: the bytes are copied into registered memory here so a
    /// peer's NIC can read them later, and the fallback copies them into a
    /// `Bytes`. Zero-length data is staged in plain memory — there is nothing
    /// for a GET to transfer.
    ///
    /// To stage without a copy, register the memory yourself and use
    /// `register_data_in_region` (UCX builds).
    pub async fn register_data_pinned(&self, data: &[u8]) -> DataHandle {
        self.inner
            .rendezvous_manager
            .register_data_pinned(data)
            .await
    }

    /// Stage a range of memory the caller registered, without copying it.
    ///
    /// The zero-copy counterpart to
    /// [`register_data_pinned`](Self::register_data_pinned): the bytes stay
    /// where the caller put them and the slot merely describes them. `range` is
    /// measured from the pointer that was registered, not from
    /// [`RegionGuard::effective_range`](crate::rendezvous::rdma::RegionGuard::effective_range), so
    /// a caller can never name a byte inside the registration but outside its
    /// own allocation.
    ///
    /// # The staged slot holds the region open
    ///
    /// The slot takes an in-flight guard on `guard`'s own accounting, so
    /// [`RegionGuard::unregister`](crate::rendezvous::rdma::RegionGuard::unregister) drains the
    /// anchors staged inside the region before it unmaps. Freeing the slot —
    /// the last `release` — is what lets the deregistration through. A caller
    /// that stages anchors and then unregisters without releasing them sees
    /// `unregister` wait and, if it runs out of budget, unmap anyway with a
    /// warning.
    ///
    /// Reads of that slot refuse from the moment the region's
    /// [`deregistered`](crate::rendezvous::rdma::RegionGuard::deregistered) latch closes — which
    /// is the moment the caller is told it may free the memory, and is what the
    /// refusal protects. Between the unmap and the latch a read may still run:
    /// unmapping deregisters rather than frees, so the pages are still there.
    /// The read and the latch are ordered against each other by the region's
    /// copy gate, so neither can catch the other half-done.
    ///
    /// # Errors
    ///
    /// [`NotConfigured`](crate::rendezvous::rdma::RdmaError::NotConfigured) without a UCX
    /// transport, [`OutOfRange`](crate::rendezvous::rdma::RdmaError::OutOfRange) for an empty,
    /// inverted, or out-of-bounds range, and
    /// [`ShuttingDown`](crate::rendezvous::rdma::RdmaError::ShuttingDown) once the region or the
    /// registry has begun to go away.
    ///
    /// Unlike `register_data_pinned` this *does* return a `Result`, because no
    /// fallback could honour what was asked: staging in plain memory would
    /// silently copy bytes the caller asked not to be copied.
    ///
    /// The kill switch does not affect it. The memory is registered either way,
    /// so anchoring in it costs nothing extra; the switch decides whether
    /// `_rv_acquire` answers with a descriptor, and a switched-off owner serves
    /// the same slot chunked.
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    pub fn register_data_in_region(
        &self,
        guard: &RegionGuard,
        range: std::ops::Range<u64>,
    ) -> Result<DataHandle, RdmaError> {
        self.inner
            .rendezvous_manager
            .register_data_in_region(guard, range)
    }

    /// Query metadata about the data behind a handle (no lock acquired).
    pub async fn metadata(&self, handle: DataHandle) -> Result<DataMetadata> {
        self.inner.rendezvous_manager.metadata(handle).await
    }

    /// Pull data from a handle. Acquires a read lock on the owner side.
    ///
    /// Returns `(data, lease_id)`. The `lease_id` must be passed to
    /// [`detach()`](Self::detach) or [`release()`](Self::release) when done.
    pub async fn get(&self, handle: DataHandle) -> Result<(bytes::Bytes, u64)> {
        self.inner.rendezvous_manager.get(handle).await
    }

    /// Pull data from a handle into registered memory, with no copy out.
    ///
    /// The zero-copy counterpart to [`get`](Self::get): where the owner answers
    /// with an RDMA descriptor, the bytes land in the returned buffer written
    /// by this instance's NIC and are never copied. Where it answers chunked —
    /// a heap-staged slot, a payload under the threshold, a kill switch, an
    /// owner without the RDMA path — the chunks are pulled and copied into a
    /// pooled buffer, so the return type does not depend on what the owner
    /// decided.
    ///
    /// # Holding the buffer
    ///
    /// Dropping the [`PinnedBuf`] returns its space to the
    /// pool; nothing else is required and nothing is unregistered. Until then
    /// the space is a live reservation against the registered-bytes budget, so
    /// hold it for as long as the bytes are being used and no longer.
    ///
    /// The lease is a separate matter, and this does **not** hold it open for
    /// you: the renewal ticker is scoped to the transfer, so a caller that
    /// keeps the buffer past the lease deadline will find the owner has
    /// force-released the lease. Release it as soon as the transfer is done —
    /// the returned buffer stays valid, because it is this instance's memory.
    ///
    /// # Errors
    ///
    /// Everything [`get`](Self::get) can fail with, plus
    /// [`RdmaError::NotConfigured`] when this
    /// instance has no RDMA registry to allocate a destination from — including
    /// for a purely local handle, which still needs somewhere pinned to copy
    /// into.
    ///
    /// # Cancellation
    ///
    /// Dropping this future does not stop the transfer. UCX has no way to
    /// recall a submitted RMA operation, so the NIC keeps writing into the
    /// destination until it is done; what the drop abandons is the
    /// notification, not the work.
    ///
    /// Velo makes that safe rather than pretending otherwise: the destination's
    /// pool space is reserved by the *transfer*, not by this future, so it is
    /// returned when the backend finishes and never while a write is still
    /// landing in it. Without that a cancelled transfer would silently
    /// overwrite whatever the pool handed the space to next.
    ///
    /// The visible cost is that the space stays spoken for a little after the
    /// cancellation. A caller that drops one of these and immediately retries
    /// at the same size can see the retry answer
    /// [`BudgetExceeded`](crate::rendezvous::rdma::RdmaError::BudgetExceeded) under a tight pool,
    /// until the abandoned transfer completes. That is the reservation working,
    /// not a leak.
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    pub async fn get_pinned(&self, handle: DataHandle) -> Result<(PinnedBuf, u64)> {
        self.inner.rendezvous_manager.get_pinned(handle).await
    }

    /// Allocate a registered [`get_into`](Self::get_into) destination, so an
    /// RDMA transfer into it costs no copy at all.
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    pub async fn alloc_pinned_writer(&self, len: usize) -> Result<PinnedWriter, RdmaError> {
        self.inner.rendezvous_manager.alloc_pinned_writer(len).await
    }

    /// Pull data from a handle into an explicit destination buffer.
    ///
    /// Returns `lease_id`.
    pub async fn get_into(
        &self,
        handle: DataHandle,
        dest: &mut impl RendezvousWrite,
    ) -> Result<u64> {
        self.inner.rendezvous_manager.get_into(handle, dest).await
    }

    /// Increment the refcount on a handle (for additional consumers).
    pub async fn ref_handle(&self, handle: DataHandle) -> Result<()> {
        self.inner.rendezvous_manager.ref_handle(handle).await
    }

    /// Release the read lock WITHOUT decrementing refcount.
    /// The handle remains alive and can be `get()`-ed again.
    pub async fn detach(&self, handle: DataHandle, lease_id: u64) -> Result<()> {
        self.inner.rendezvous_manager.detach(handle, lease_id).await
    }

    /// Release the read lock AND decrement refcount.
    /// Data is freed when both refcount and read_lock_count reach zero.
    ///
    /// This is the reader's call: it ends the lease that [`get`](Self::get)
    /// returned. The owner drops its own reference with
    /// [`unregister_data`](Self::unregister_data).
    pub async fn release(&self, handle: DataHandle, lease_id: u64) -> Result<()> {
        self.inner
            .rendezvous_manager
            .release(handle, lease_id)
            .await
    }

    /// Drop the owner's reference to data this node staged.
    ///
    /// This is the owner's call. [`register_data`](Self::register_data) and
    /// the other `register_data_*` calls give the owner one reference; this
    /// gives it back. A reader ends its own lease with
    /// [`release`](Self::release) or [`detach`](Self::detach) instead.
    ///
    /// If no reader holds a lease, the slot is freed now. Otherwise it is freed
    /// when the last reader detaches or releases, or when its lease expires
    /// and is reaped. For a slot staged with
    /// [`register_data_in_region`](Self::register_data_in_region), freeing it
    /// gives back its hold on the region, so `RegionGuard::unregister` does
    /// not wait for it.
    ///
    /// Synchronous: it does not `await` and needs no tokio runtime, so an
    /// owner can call it from `Drop`. Returns true if this call dropped the
    /// owner's reference. A second call, or a handle this node did not stage
    /// or no longer holds, does nothing and returns false.
    pub fn unregister_data(&self, handle: DataHandle) -> bool {
        self.inner.rendezvous_manager.unregister_data(handle)
    }

    /// The payload size above which this node stages a message through
    /// rendezvous instead of sending it inline.
    ///
    /// A payload is staged when its length is greater than this value. It is
    /// 256 KiB today, and `VeloBuilder` has no setting for it.
    pub fn staging_threshold(&self) -> usize {
        self.inner
            .messenger
            .client()
            .large_payload_stager
            .get()
            .map_or(rendezvous::transparent::DEFAULT_THRESHOLD, |stager| {
                stager.threshold()
            })
    }

    /// Which transport this instance chose as `instance`'s primary, if it is
    /// registered.
    ///
    /// Exposed for tests only. The RDMA path's eligibility rule deliberately
    /// accepts a peer reachable over UCX *whether or not* UCX is the primary
    /// transport — a TCP control plane with UCX beside it is the expected
    /// deployment — and a test covering that branch has to be able to say which
    /// branch it is on. Without it, a change to transport priority could move
    /// the coverage back onto the primary path with nothing failing.
    #[cfg(feature = "test-helpers")]
    #[doc(hidden)]
    pub fn primary_transport_key(&self, instance: InstanceId) -> Option<String> {
        self.inner
            .messenger
            .backend()
            .primary_transport_key(instance)
            .map(|key| key.as_str().to_string())
    }

    /// How many response slots this instance holds right now: one for each
    /// request that is still waiting for its answer.
    ///
    /// Exposed for tests only. A request that gives up (`.timeout` runs out, or
    /// its result is dropped) must give its slot back, and the arena is fixed
    /// size, so a leak shows up here long before it exhausts the arena.
    #[cfg(feature = "test-helpers")]
    #[doc(hidden)]
    pub fn response_slots_in_use(&self) -> usize {
        self.inner
            .messenger
            .client()
            .response_manager
            .pending_outcome_count()
    }

    /// How many senders attached through this instance are still live: one
    /// for each `StreamSender` or `MpscStreamSender` that has not ended.
    ///
    /// Exposed for tests only. Every way a sender ends (finalize, detach,
    /// drop, a cancel from the anchor, an abandoned detach future) must take
    /// it out of the sender registry. A sender left there keeps its cancel
    /// path and its heartbeat state alive for the life of the node.
    #[cfg(feature = "test-helpers")]
    #[doc(hidden)]
    pub fn stream_senders_in_use(&self) -> usize {
        self.inner.anchor_manager.sender_registry.senders.len()
    }

    /// The keys of the stream transports this instance installed, sorted:
    /// the mux and the per-stream transport, as the builder chose them.
    ///
    /// Exposed for tests only. Which transports a node installs follows from
    /// several builder settings (`stream_config`, `messenger_mux`,
    /// `mux_only`, and the mux kill switch); a test of those rules must see
    /// the result, and the peer address shows only the transports that
    /// listen.
    #[cfg(feature = "test-helpers")]
    #[doc(hidden)]
    pub fn stream_transport_keys(&self) -> Vec<String> {
        let mut keys: Vec<String> = self
            .inner
            .anchor_manager
            .transport_registry
            .keys()
            .cloned()
            .collect();
        keys.sort();
        keys
    }

    /// The key of the stream transport this instance falls back to when an
    /// attach does not negotiate one: the per-stream transport when the
    /// builder set a stream config, and the mux otherwise.
    ///
    /// Exposed for tests only, for the same reason as
    /// [`stream_transport_keys`](Self::stream_transport_keys).
    #[cfg(feature = "test-helpers")]
    #[doc(hidden)]
    pub fn default_stream_transport_key(&self) -> String {
        crate::streaming::FrameTransport::key(self.inner.anchor_manager.transport.as_ref())
            .as_str()
            .to_string()
    }

    /// The length of the payload this instance holds staged under
    /// `local_id`, or `None` once it is gone.
    ///
    /// Exposed for tests only. Every way a staged payload ends (release,
    /// detach, a reaped lease, a TTL, the owner's own release) must free its
    /// slot, and a slot that is never freed holds its bytes for the life of
    /// the node.
    #[cfg(feature = "test-helpers")]
    #[doc(hidden)]
    pub fn staged_payload_len(&self, local_id: u64) -> Option<u64> {
        self.inner
            .rendezvous_manager
            .data_store()
            .get_total_len(local_id)
    }

    /// What this instance's `_rv_acquire` handler answers to `request` and
    /// `headers`, as an owner that is not draining.
    ///
    /// Exposed for tests only, for a test that wraps the handler, for example
    /// to stall a fetch.
    #[cfg(feature = "test-helpers")]
    #[doc(hidden)]
    pub fn serve_rv_acquire(
        &self,
        request: &crate::test_helpers::RvAcquireRequest,
        headers: Option<&std::collections::HashMap<String, String>>,
    ) -> Result<crate::test_helpers::AcquireResponse> {
        crate::rendezvous::handlers::acquire_lease(
            self.inner.rendezvous_manager.data_store(),
            request,
            headers,
        )
    }

    /// Arm one fault for this instance's next RDMA transfer. See
    /// [`RdmaTestHook`](crate::rendezvous::RdmaTestHook).
    ///
    /// Exposed for tests only.
    #[cfg(all(target_os = "linux", feature = "ucx", feature = "test-helpers"))]
    #[doc(hidden)]
    pub fn arm_rdma_hook(&self, hook: crate::rendezvous::RdmaTestHook) {
        self.inner.rendezvous_manager.arm_rdma_hook(hook);
    }

    // -----------------------------------------------------------------------
    // RDMA registration API (ucx only)
    // -----------------------------------------------------------------------

    /// Register memory this instance does not own for RDMA access.
    ///
    /// Returns a [`RegionGuard`] the caller must keep. See its documentation
    /// for the lifecycle; the short version is that the guard, not the call, is
    /// what holds the registration open.
    ///
    /// # Errors
    ///
    /// [`RdmaError::NotConfigured`] if no UCX transport was installed through
    /// [`VeloBuilder::add_ucx_transport`], [`RdmaError::ShuttingDown`] once
    /// shutdown has begun, [`RdmaError::BudgetExceeded`] over the configured
    /// registered-bytes ceiling, [`RdmaError::OutOfRange`] for a null pointer,
    /// a zero length, or a range that wraps.
    ///
    /// # Safety
    ///
    /// The registration lasts until [`RegionGuard::deregistered`] resolves —
    /// which happens on a confirmed unmap, or at the end of
    /// [`shutdown`](Self::shutdown), whichever comes first.
    /// It does **not** end when the guard is dropped, and it does not end when
    /// an `unregister` returns `Err`. For that whole time, all of the following
    /// must hold.
    ///
    /// * `ptr` is valid for **both reads and writes** of `len` bytes. Read
    ///   validity is not enough: registering a range for RMA makes it remotely
    ///   writable by any holder of its key, because UCP carries no enforceable
    ///   protection field and the GET-only shape of the rendezvous protocol is
    ///   a convention rather than an enforcement. Registering a read-only
    ///   mapping is undefined behaviour even though velo never writes to it.
    /// * `ptr + len` does not wrap the address space.
    /// * The allocation is not freed, moved, remapped, or reallocated —
    ///   `realloc` included, whether or not it grows in place.
    /// * **No Rust reference into the range exists**: not `&[u8]`, not
    ///   `&mut [u8]`, not a reference to anything stored inside it. A peer may
    ///   write at any moment, which contradicts what a shared reference
    ///   promises and what a mutable one claims exclusively. Use raw pointers.
    ///
    /// Registration pins whole pages, so bytes adjacent to the allocation share
    /// its pinning *and its remote writability*;
    /// [`RegionGuard::effective_range`] reports what was actually pinned.
    ///
    /// Registering is therefore a trust decision about the peers this instance
    /// talks to, not merely a performance one.
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    pub async unsafe fn register_external_memory(
        &self,
        ptr: std::ptr::NonNull<u8>,
        len: usize,
    ) -> Result<RegionGuard, RdmaError> {
        let rdma = self.rdma_registry()?;
        // SAFETY: forwarded verbatim. This method's contract is the registry's
        // contract, and nothing in between touches the memory.
        unsafe { rdma.register_external(ptr, len) }.await
    }

    /// Register a buffer, handing ownership of it to velo.
    ///
    /// The safe counterpart to
    /// [`register_external_memory`](Self::register_external_memory): velo holds
    /// the allocation until a deregistration is confirmed, so the caller cannot
    /// free it early. Recover it with [`RegionGuard::unregister_owned`], or let
    /// it drop with the region.
    ///
    /// On failure the buffer comes back inside the error.
    /// [`RdmaError::BudgetExceeded`] is a routine refusal that a caller answers
    /// by staging chunked, and an error that consumed the allocation would make
    /// that fallback cost more than the path it falls back from.
    ///
    /// Note that a `Box<[u8]>` is byte-aligned while registration pins whole
    /// pages, so neighbouring heap shares the pinning — and with it the remote
    /// writability. [`RegionGuard::effective_range`] is how to see it.
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    pub async fn register_owned(
        &self,
        buf: Box<[u8]>,
    ) -> Result<RegionGuard, crate::rendezvous::rdma::RegisterOwnedError> {
        let Some(rdma) = self.inner.rdma.as_ref() else {
            return Err(crate::rendezvous::rdma::RegisterOwnedError {
                buffer: Some(buf),
                cause: RdmaError::NotConfigured,
            });
        };
        rdma.register_owned(buf).await
    }

    /// Bytes currently registered for RDMA, pool and external together.
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    pub fn rdma_registered_bytes(&self) -> u64 {
        self.inner
            .rdma
            .as_ref()
            .map(|r| r.registered_bytes())
            .unwrap_or(0)
    }

    /// Transfers the NIC is still writing into this instance's arenas.
    ///
    /// Exposed for tests only. A test that wants to act *while* a transfer is
    /// in flight has to be able to see that it started; timing the caller's
    /// future instead races the acquire round trip, and a cancelled future
    /// looks identical whether the transfer began or never did.
    #[cfg(all(target_os = "linux", feature = "ucx", feature = "test-helpers"))]
    #[doc(hidden)]
    pub fn rdma_in_flight_transfers(&self) -> usize {
        self.inner
            .rdma
            .as_ref()
            .map(|r| r.in_flight_transfers())
            .unwrap_or(0)
    }

    /// The registration layer, for tests that need to observe it directly.
    #[cfg(all(target_os = "linux", feature = "ucx", test))]
    pub(crate) fn rdma(&self) -> Option<&Arc<crate::rendezvous::rdma::RdmaRegistry>> {
        self.inner.rdma.as_ref()
    }

    /// The registration layer, for staging and transfers.
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    pub(crate) fn rdma_registry(
        &self,
    ) -> Result<&Arc<crate::rendezvous::rdma::RdmaRegistry>, RdmaError> {
        self.inner.rdma.as_ref().ok_or(RdmaError::NotConfigured)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rendezvous::RendezvousManager;

    /// Under `TaskRuntime::Dedicated` the builder's per-stream transport runs
    /// on velo's runtime too: built with it entered and dialing with it
    /// entered, so its sockets and pumps do not need the application's
    /// runtime to move a frame.
    #[test]
    fn a_dedicated_per_stream_writer_runs_without_the_application() {
        use crate::streaming::transport::FrameTransport;
        use std::time::Duration;

        let application = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let peer_runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let peer = peer_runtime
            .block_on(crate::streaming::TcpFrameTransport::new(
                std::net::Ipv4Addr::LOCALHOST.into(),
            ))
            .unwrap();
        let received = peer_runtime.block_on(peer.bind(17, 23)).unwrap().rx;
        let peer_info = PeerInfo::new(InstanceId::new_v4(), peer.address());
        let (velo, sender) = application.block_on(async {
            let velo = Velo::builder()
                .task_runtime(TaskRuntime::dedicated())
                .stream_bind_addr(std::net::Ipv4Addr::LOCALHOST.into())
                .messenger_mux(crate::streaming::MuxConfig {
                    enabled: false,
                    ..Default::default()
                })
                .unwrap()
                .build()
                .await
                .unwrap();
            let Some(OwnedStreamTransport::Tcp(transport)) = &velo.inner.stream_owner.transport
            else {
                panic!("the builder did not install its TCP streaming transport");
            };
            transport.register(&peer_info).unwrap();
            let sender = transport
                .connect(peer_info.worker_id(), 17, 23, None)
                .await
                .unwrap()
                .tx;
            sender.send(b"warm".to_vec()).unwrap();
            assert_eq!(
                tokio::time::timeout(Duration::from_secs(5), received.recv_async())
                    .await
                    .unwrap()
                    .unwrap(),
                b"warm"
            );
            (velo, sender)
        });

        // A current-thread runtime runs nothing outside block_on.
        sender.send(b"held".to_vec()).unwrap();
        let during_hold = received.recv_timeout(Duration::from_secs(1));
        application.block_on(velo.shutdown(ShutdownPolicy::WaitForever));
        peer_runtime.block_on(peer.shutdown());
        assert_eq!(
            during_hold,
            Ok(b"held".to_vec()),
            "the builder-owned per-stream writer still needs the application's runtime"
        );
    }

    /// Every mode against both kill-switch forms, the config field and the
    /// environment variable. Only a node that opted in to the per-stream path
    /// starts with the mux off; the other two would have no remote stream
    /// transport, and each says which call to make.
    #[test]
    fn the_kill_switch_needs_a_stream_config() {
        for mode in [
            StreamMode::MuxOnly,
            StreamMode::MuxDefault,
            StreamMode::PerStream,
        ] {
            for enabled in [true, false] {
                for disabled_by_env in [false, true] {
                    let config = crate::streaming::MuxConfig {
                        enabled,
                        ..Default::default()
                    };
                    let case = format!("{mode:?}, enabled {enabled}, env {disabled_by_env}");
                    let resolved = resolve_mux_config(config, disabled_by_env, mode);
                    let mux_off = !enabled || disabled_by_env;
                    match (mode, mux_off) {
                        (_, false) => assert!(resolved.unwrap().enabled, "{case}"),
                        (StreamMode::PerStream, true) => {
                            assert!(!resolved.unwrap().enabled, "{case}")
                        }
                        (StreamMode::MuxOnly, true) => {
                            let error = resolved.unwrap_err().to_string();
                            assert!(error.contains("mux_only"), "{case}: {error}");
                        }
                        (StreamMode::MuxDefault, true) => {
                            let error = resolved.unwrap_err().to_string();
                            assert!(error.contains("stream_config"), "{case}: {error}");
                            assert!(error.contains("stream_bind_addr"), "{case}: {error}");
                        }
                    }
                }
            }
        }
    }

    /// Every kill switch fires on an affirmative and on nothing else.
    ///
    /// The asymmetry is deliberate and worth pinning down: a switch that fired
    /// on a typo would silently cost performance in production, while one that
    /// misses a misspelling shows up the moment anybody reads the feature's
    /// signal: `velo_rendezvous_rdma_path_total` for RDMA, and
    /// `StreamSender::negotiated_transport()` for the mux.
    #[test]
    fn the_kill_switches_read_only_affirmatives() {
        for on in [
            "1", "true", "TRUE", "True", "yes", "YES", "on", "ON", " 1 ", "\ttrue\n",
        ] {
            assert!(
                kill_switch_set(Some(on)),
                "{on:?} should switch the feature off"
            );
        }
        for off in [
            "0", "false", "no", "off", "", "  ", "2", "disable", "ture", "1 1",
        ] {
            assert!(
                !kill_switch_set(Some(off)),
                "{off:?} must not switch the feature off"
            );
        }
        assert!(
            !kill_switch_set(None),
            "an unset variable must leave the feature on"
        );
    }

    /// Test: stream_config double-call returns Err (GRPC-07)
    ///
    /// VeloBuilder enforces one streaming server per instance.
    /// A second call to stream_config() must return Err, not panic.
    #[test]
    fn test_stream_config_double_call_error() {
        let builder = Velo::builder();
        let builder = builder
            .stream_config(StreamConfig::Tcp(None))
            .expect("first stream_config should succeed");
        let result = builder.stream_config(StreamConfig::Tcp(None));
        assert!(
            result.is_err(),
            "second stream_config call should return Err"
        );
        // Extract error without unwrap_err() to avoid T: Debug bound on VeloBuilder
        let err = result.err().unwrap();
        assert!(
            err.to_string().contains("more than once") || err.to_string().contains("one streaming"),
            "error message should indicate double-call: {}",
            err
        );
    }

    #[cfg(feature = "grpc")]
    #[tokio::test]
    async fn failed_stream_start_stops_messenger_listener() {
        let occupied = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let messenger_addr = listener.local_addr().unwrap();
        let transport = Arc::new(
            crate::transports::tcp::TcpTransportBuilder::new()
                .from_listener(listener)
                .unwrap()
                .build()
                .unwrap(),
        );
        let result = Velo::builder()
            .add_transport(transport)
            .stream_config(StreamConfig::Grpc(Some(GrpcConfig {
                bind_addr: occupied.local_addr().unwrap(),
            })))
            .unwrap()
            .build()
            .await;
        assert!(
            result.is_err(),
            "occupied streaming port must reject the build"
        );
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            loop {
                if let Ok(listener) = std::net::TcpListener::bind(messenger_addr) {
                    break listener;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("failed build retained the messenger listener");
    }

    /// Handlers never own their manager, and a manager never owns its
    /// messenger beyond what it needs for ordering. Registration through the
    /// public API therefore forms no cycle: once the caller drops its
    /// references, the Messenger drops and starts its teardown.
    #[tokio::test]
    async fn standalone_registration_does_not_retain_the_messenger() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let transport = Arc::new(
            crate::transports::tcp::TcpTransportBuilder::new()
                .from_listener(listener)
                .unwrap()
                .build()
                .unwrap(),
        );
        let messenger = MessengerParts::new()
            .add_transport(transport)
            .build()
            .await
            .unwrap();
        let worker_id = messenger.instance_id().worker_id();
        let stream = crate::streaming::TcpFrameTransport::new(std::net::Ipv4Addr::LOCALHOST.into())
            .await
            .unwrap();
        let anchors = Arc::new(crate::streaming::AnchorManager::new(
            worker_id,
            Arc::clone(&stream) as Arc<dyn crate::streaming::FrameTransport>,
        ));
        anchors.register_handlers(Arc::clone(&messenger)).unwrap();
        let rendezvous = Arc::new(RendezvousManager::new(worker_id));
        rendezvous
            .register_handlers(Arc::clone(&messenger))
            .unwrap();

        let weak = Arc::downgrade(&messenger);
        let weak_anchors = Arc::downgrade(&anchors);
        drop(messenger);
        drop(anchors);
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while weak.upgrade().is_some() || weak_anchors.upgrade().is_some() {
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("public handler registration kept the messenger alive");
        drop(rendezvous);
        stream.shutdown().await;
    }

    /// A `Velo` is one pointer, so a clone is one reference-count increment
    /// and carries no state of its own. Per-clone state added beside `inner`
    /// would make clones diverge and the clone cost grow; this size check is
    /// what fails when that happens.
    ///
    /// Dropping a clone while another lives must not cancel streaming; that
    /// is covered by `final_velo_drop_stops_streaming_but_keeps_a_retained_messenger`,
    /// which drops one owner, drives a stream through the other, and only then
    /// drops the last.
    #[test]
    fn velo_is_one_pointer() {
        assert_eq!(std::mem::size_of::<Velo>(), std::mem::size_of::<usize>());
        assert_eq!(
            std::mem::size_of::<WeakVelo>(),
            std::mem::size_of::<usize>()
        );
    }

    /// `WeakVelo` replaces `std::sync::Weak<Velo>`, which is `Debug` and
    /// `Default` for every target. A type that holds a weak handle and derives
    /// either trait compiled against `Weak<Velo>`; it must keep compiling. The
    /// default handle points at nothing, as `Weak::new()` does.
    #[test]
    fn weak_velo_keeps_the_debug_and_default_of_weak() {
        #[derive(Debug, Default)]
        struct Holder {
            velo: WeakVelo,
        }
        let holder = Holder::default();
        assert!(holder.velo.upgrade().is_none());
        assert!(format!("{holder:?}").contains("WeakVelo"));
    }

    /// A handler lives in its own instance's registry. If it held a `Velo`
    /// clone, the instance would hold itself, its final drop would never run,
    /// and streaming would never be cancelled. A `WeakVelo` is how a handler
    /// reaches its own instance without that cycle: it upgrades while a clone
    /// is alive, and stops upgrading once the last clone drops. The request
    /// is sent from a peer so the upgrade runs inside real dispatch.
    #[tokio::test]
    async fn weak_velo_in_a_handler_does_not_keep_the_instance_alive() {
        let velo = tcp_stream_node(None).await;
        let client = tcp_stream_node(None).await;
        velo.register_peer(client.peer_info()).unwrap();
        client.register_peer(velo.peer_info()).unwrap();

        let weak = velo.downgrade();
        let captured = weak.clone();
        velo.register_handler(
            Handler::unary_handler("self_ref", move |_ctx| {
                let own = captured
                    .upgrade()
                    .ok_or_else(|| anyhow::anyhow!("instance is gone"))?;
                Ok(Some(bytes::Bytes::from(own.instance_id().to_string())))
            })
            .build(),
        )
        .unwrap();
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            client.wait_for_handler(velo.instance_id(), "self_ref"),
        )
        .await
        .unwrap()
        .unwrap();

        let reply = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            client
                .unary("self_ref")
                .unwrap()
                .raw_payload(bytes::Bytes::new())
                .instance(velo.instance_id())
                .send(),
        )
        .await
        .unwrap()
        .expect("the handler must reach its own instance through the WeakVelo");
        assert_eq!(reply, velo.instance_id().to_string().as_bytes());

        velo.shutdown(ShutdownPolicy::WaitForever).await;
        client.shutdown(ShutdownPolicy::WaitForever).await;
        drop(velo);
        assert!(
            weak.upgrade().is_none(),
            "a handler holding a WeakVelo kept the instance alive"
        );
    }

    /// Shutdown through one clone is shutdown of the instance: the other clone
    /// sees it as done, and a repeat call through the other clone returns.
    ///
    /// `transports::tests::concurrent_shutdowns_through_two_clones_drain_once`
    /// counts the runs, and
    /// `rendezvous::rdma::tests::concurrent_shutdowns_are_serialised` counts
    /// one RDMA sweep across eight clones.
    #[tokio::test]
    async fn shutdown_through_one_clone_is_seen_by_the_other() {
        let velo = tcp_stream_node(None).await;
        let clone = velo.clone();
        let ran = |velo: &Velo| {
            velo.inner
                .shutdown
                .done
                .load(std::sync::atomic::Ordering::Acquire)
        };
        assert!(!ran(&clone));

        velo.shutdown(ShutdownPolicy::WaitForever).await;
        assert!(ran(&clone), "the other clone did not see the shutdown");
        assert!(clone.messenger().backend().teardown_requested());

        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            clone.shutdown(ShutdownPolicy::WaitForever),
        )
        .await
        .expect("a second shutdown through another clone did not return");
    }

    /// Every clone contends on one shutdown lock, so a second caller waits for
    /// the first rather than starting a teardown of its own. Holding the lock
    /// stands in for a first caller that is mid-sequence.
    #[tokio::test]
    async fn clones_serialise_shutdown_on_one_lock() {
        let velo = tcp_stream_node(None).await;
        let clone = velo.clone();

        let guard = velo.inner.shutdown.lock.lock().await;
        let blocked = clone.shutdown(ShutdownPolicy::WaitForever);
        futures::pin_mut!(blocked);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(100), blocked.as_mut())
                .await
                .is_err(),
            "a clone ran shutdown while another held the lock"
        );
        assert!(!velo.messenger().backend().teardown_requested());
        drop(guard);

        tokio::time::timeout(std::time::Duration::from_secs(5), blocked)
            .await
            .expect("shutdown stayed blocked after the lock was released");
        assert!(velo.messenger().backend().teardown_requested());

        velo.shutdown(ShutdownPolicy::WaitForever).await;
    }

    /// Shutdown must close resources while Tokio remains alive.
    #[tokio::test]
    async fn shutdown_joins_owned_tasks_and_closes_listener() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let messenger_addr = listener.local_addr().unwrap();
        let transport = {
            Arc::new(
                crate::transports::tcp::TcpTransportBuilder::new()
                    .from_listener(listener)
                    .unwrap()
                    .build()
                    .unwrap(),
            )
        };
        // Opt in to the per-stream path: this test checks that shutdown
        // closes its listener.
        let velo = Velo::builder()
            .add_transport(transport)
            .stream_bind_addr(std::net::Ipv4Addr::LOCALHOST.into())
            .build()
            .await
            .unwrap();

        let stream_addr = match velo.inner.stream_owner.transport.as_ref().unwrap() {
            OwnedStreamTransport::Tcp(transport) => transport.bound_addr(),
            #[cfg(feature = "grpc")]
            OwnedStreamTransport::Grpc(_) => unreachable!(),
        };

        let messenger = Arc::downgrade(&velo.inner.messenger);
        let manager = Arc::downgrade(&velo.inner.anchor_manager);
        let rendezvous = Arc::downgrade(&velo.inner.rendezvous_manager);
        #[cfg(feature = "services")]
        let events = Arc::downgrade(velo.inner.messenger.events());
        let events_alive = || {
            #[cfg(feature = "services")]
            {
                events.upgrade().is_some()
            }
            #[cfg(not(feature = "services"))]
            {
                false
            }
        };
        #[cfg(feature = "services")]
        {
            let pending_event = velo
                .inner
                .messenger
                .events()
                .new_event()
                .unwrap()
                .into_handle();
            #[derive(serde::Serialize)]
            struct Subscription {
                handle: u128,
                subscriber_worker: u64,
                subscriber_instance: InstanceId,
            }
            let subscribe = Subscription {
                handle: pending_event.raw(),
                subscriber_worker: velo.instance_id().worker_id().as_u64(),
                subscriber_instance: velo.instance_id(),
            };
            velo.inner
                .messenger
                .events()
                .handle_subscribe(bytes::Bytes::from(serde_json::to_vec(&subscribe).unwrap()))
                .await
                .unwrap();
        }

        let anchor: crate::StreamAnchor<String> = velo.create_anchor::<String>();
        let handle = anchor.handle();

        let result: Result<crate::StreamSender<String>, crate::AttachError> =
            velo.attach_anchor::<String>(handle).await;

        let sender = result.expect("local attach should succeed");
        drop(sender);
        drop(anchor);
        velo.shutdown(ShutdownPolicy::Timeout(std::time::Duration::from_secs(1)))
            .await;
        assert!(velo.inner.anchor_manager.registry.is_empty());
        velo.tracker().close();
        tokio::time::timeout(std::time::Duration::from_secs(2), velo.tracker().wait())
            .await
            .expect("shutdown retained a tracked task");
        std::net::TcpListener::bind(messenger_addr)
            .expect("shutdown retained the messenger listener");
        std::net::TcpListener::bind(stream_addr).expect("shutdown retained the streaming listener");
        drop(velo);
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while messenger.upgrade().is_some()
                || manager.upgrade().is_some()
                || rendezvous.upgrade().is_some()
                || events_alive()
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("shutdown retained a runtime manager");
    }

    #[tokio::test]
    async fn final_velo_drop_stops_streaming_but_keeps_a_retained_messenger() {
        use futures::StreamExt;

        async fn node(mux_only: bool) -> (Velo, std::net::SocketAddr) {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let builder = Velo::builder().add_transport(Arc::new(
                crate::transports::tcp::TcpTransportBuilder::new()
                    .from_listener(listener)
                    .unwrap()
                    .build()
                    .unwrap(),
            ));
            // The other arm opts in to the per-stream path, so that final
            // drop is checked with a builder-owned stream listener too.
            let builder = if mux_only {
                builder.mux_only()
            } else {
                builder.stream_bind_addr(std::net::Ipv4Addr::LOCALHOST.into())
            };
            let node = builder.build().await.unwrap();
            (node, addr)
        }

        async fn wait_for_listener_close(addr: std::net::SocketAddr) {
            tokio::time::timeout(std::time::Duration::from_secs(2), async {
                loop {
                    if std::net::TcpListener::bind(addr).is_ok() {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("drop retained a listener");
        }

        for mux_only in [false, true] {
            let (server, messenger_addr) = node(mux_only).await;
            let (client, _) = node(mux_only).await;
            client.register_peer(server.peer_info()).unwrap();
            server.register_peer(client.peer_info()).unwrap();
            server
                .register_handler(
                    Handler::unary_handler("ping", |ctx| Ok(Some(ctx.payload))).build(),
                )
                .unwrap();
            let mut anchor = server.create_anchor::<u32>();
            let manager = Arc::downgrade(&server.inner.anchor_manager);
            let retained = Arc::clone(server.messenger());
            let messenger = Arc::downgrade(&retained);
            let backend = Arc::clone(retained.backend());
            let tracker = retained.tracker().clone();
            let frame_transport = match &server.inner.stream_owner.transport {
                Some(OwnedStreamTransport::Tcp(transport)) => Some(Arc::clone(transport)),
                #[cfg(feature = "grpc")]
                Some(OwnedStreamTransport::Grpc(_)) => unreachable!(),
                None => None,
            };
            assert_eq!(
                frame_transport.is_some(),
                !mux_only,
                "only the per-stream arm owns a stream listener"
            );
            let stream_addr = frame_transport
                .as_ref()
                .map(|transport| transport.bound_addr());
            let last_owner = server.clone();
            drop(server);

            let sender = tokio::time::timeout(
                std::time::Duration::from_secs(2),
                client.attach_anchor::<u32>(anchor.handle()),
            )
            .await
            .expect("a Velo clone lost its receive loop")
            .expect("a Velo clone lost streaming control handlers");
            sender.send(7).await.unwrap();
            let frame = tokio::time::timeout(std::time::Duration::from_secs(2), anchor.next())
                .await
                .expect("a Velo clone lost its stream");
            assert!(matches!(frame, Some(Ok(crate::StreamFrame::Item(7)))));

            drop(last_owner);
            let ended = tokio::time::timeout(std::time::Duration::from_secs(2), anchor.next())
                .await
                .expect("final Velo drop left its stream open");
            assert!(ended.is_none(), "final Velo drop returned {ended:?}");
            if let Some(stream_addr) = stream_addr {
                wait_for_listener_close(stream_addr).await;
            }
            assert!(manager.upgrade().is_none());
            let response = tokio::time::timeout(
                std::time::Duration::from_secs(2),
                client
                    .unary("ping")
                    .unwrap()
                    .raw_payload(bytes::Bytes::from_static(b"alive"))
                    .instance(retained.instance_id())
                    .send(),
            )
            .await
            .expect("retained Messenger stopped with Velo")
            .unwrap();
            assert_eq!(response, bytes::Bytes::from_static(b"alive"));
            // Cleanup handlers stay idempotent once the manager is gone: an
            // absent manager holds no anchor, so a peer's cleanup has succeeded.
            // That includes the rollback of a failed connect.
            let handle = anchor.handle();
            let cleanups = [
                ("_anchor_detach", serde_json::json!({ "handle": handle })),
                ("_anchor_finalize", serde_json::json!({ "handle": handle })),
                ("_anchor_cancel", serde_json::json!({ "handle": handle })),
                (
                    "_anchor_abort_attach",
                    serde_json::to_value(crate::streaming::control::AnchorAbortAttachRequest {
                        handle,
                        stream_cancel_handle: crate::streaming::control::StreamCancelHandle::pack(
                            client.instance_id().worker_id(),
                            1,
                        ),
                    })
                    .unwrap(),
                ),
                (
                    "_mpsc_anchor_detach",
                    serde_json::json!({ "handle": handle, "sender_id": 1 }),
                ),
                (
                    "_mpsc_anchor_cancel",
                    serde_json::json!({ "handle": handle }),
                ),
            ];
            for (name, request) in cleanups {
                tokio::time::timeout(
                    std::time::Duration::from_secs(2),
                    client
                        .messenger()
                        .typed_unary_streaming::<()>(name)
                        .payload(request)
                        .unwrap()
                        .instance(retained.instance_id())
                        .send(),
                )
                .await
                .unwrap_or_else(|_| panic!("{name} did not answer"))
                .unwrap_or_else(|error| panic!("{name} failed after final Velo drop: {error}"));
            }
            assert!(manager.upgrade().is_none());

            drop(anchor);
            drop(sender);
            drop(retained);
            // Teardown runs on its own thread; wait for it before timing the
            // receive loops, so the budget below covers only their exit.
            wait_for_final_messenger_drop(&messenger, &backend).await;
            tracker.close();
            tokio::time::timeout(std::time::Duration::from_secs(2), tracker.wait())
                .await
                .expect("final Messenger drop retained its receive loops");
            wait_for_listener_close(messenger_addr).await;
            if let Some(frame_transport) = frame_transport {
                frame_transport.shutdown().await;
            }
            client.shutdown(ShutdownPolicy::WaitForever).await;
        }
    }

    /// `unregister_peer` forgets a peer everywhere the runtime keeps it, and
    /// leaves other peers alone.
    ///
    /// A worker registers each frontend it serves, and a restarted frontend
    /// comes back with a new instance id. Unless the worker forgets the old
    /// one, it stays in the backend routes, the handler cache, the transport's
    /// peer and connection maps, and, on a node with a per-stream listener,
    /// the stream transport's address cache. After `unregister_peer` none of
    /// them holds the peer, a unary to it fails as one to a peer never
    /// registered, a unary to another peer still works, and registering the
    /// peer again handshakes and dials afresh. A per-stream node and a
    /// `mux_only()` node both run, because only the per-stream transport
    /// caches peers.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn unregister_peer_forgets_the_peer_and_leaves_others_alone() {
        use crate::transports::tcp::{TcpTransport, TcpTransportBuilder};

        async fn node(mux_only: bool) -> (Velo, Arc<TcpTransport>) {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let tcp = Arc::new(
                TcpTransportBuilder::new()
                    .from_listener(listener)
                    .unwrap()
                    .build()
                    .unwrap(),
            );
            let builder = Velo::builder().add_transport(tcp.clone());
            let builder = if mux_only {
                builder.mux_only()
            } else {
                builder.stream_bind_addr(std::net::Ipv4Addr::LOCALHOST.into())
            };
            let node = builder.build().await.unwrap();
            node.register_handler(
                Handler::unary_handler("echo", |ctx| Ok(Some(ctx.payload))).build(),
            )
            .unwrap();
            (node, tcp)
        }

        async fn echo(from: &Velo, to: InstanceId) -> Result<bytes::Bytes> {
            tokio::time::timeout(
                std::time::Duration::from_secs(5),
                from.unary("echo")?
                    .raw_payload(bytes::Bytes::from_static(b"hi"))
                    .instance(to)
                    .send(),
            )
            .await?
        }

        /// The stream transport's address cache, or `None` in mux-only mode.
        fn stream_knows(node: &Velo, peer: InstanceId) -> Option<bool> {
            match &node.inner.stream_owner.transport {
                Some(OwnedStreamTransport::Tcp(transport)) => {
                    Some(transport.knows_peer(peer.worker_id()))
                }
                #[cfg(feature = "grpc")]
                Some(OwnedStreamTransport::Grpc(_)) => unreachable!(),
                None => None,
            }
        }

        for mux_only in [false, true] {
            let (worker, worker_tcp) = node(mux_only).await;
            let (gone, _) = node(mux_only).await;
            let (stays, _) = node(mux_only).await;
            for frontend in [&gone, &stays] {
                worker.register_peer(frontend.peer_info()).unwrap();
                frontend.register_peer(worker.peer_info()).unwrap();
                echo(&worker, frontend.instance_id()).await.unwrap();
            }
            let gone_id = gone.instance_id();
            let backend = worker.messenger().backend();
            let client = worker.messenger().client();
            assert!(worker_tcp.has_lane_connection(gone_id, 0));
            assert!(client.has_handler_info(gone_id));
            assert_eq!(stream_knows(&worker, gone_id), (!mux_only).then_some(true));

            worker.unregister_peer(gone_id);
            assert!(!backend.is_registered(gone_id));
            assert!(
                backend
                    .try_translate_worker_id(gone_id.worker_id())
                    .is_err()
            );
            assert!(!client.knows_peer(gone_id));
            assert!(!worker_tcp.knows_peer(gone_id));
            assert!(!worker_tcp.has_lane_connection(gone_id, 0));
            assert_eq!(stream_knows(&worker, gone_id), (!mux_only).then_some(false));
            let err = echo(&worker, gone_id).await.unwrap_err();
            assert!(format!("{err:#}").contains("not registered"), "{err:#}");

            echo(&worker, stays.instance_id()).await.unwrap();
            assert!(worker_tcp.has_lane_connection(stays.instance_id(), 0));

            // A second call is a no-op, and registering again starts fresh.
            worker.unregister_peer(gone_id);
            worker.register_peer(gone.peer_info()).unwrap();
            assert!(!client.has_handler_info(gone_id));
            echo(&worker, gone_id).await.unwrap();
            assert!(worker_tcp.has_lane_connection(gone_id, 0));

            for node in [worker, gone, stays] {
                node.shutdown(ShutdownPolicy::WaitForever).await;
            }
        }
    }

    /// A node with one TCP transport on a loopback port and a loopback stream listener.
    async fn tcp_stream_node(metrics: Option<Arc<VeloMetrics>>) -> Velo {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let mut builder = Velo::builder()
            .add_transport(Arc::new(
                crate::transports::tcp::TcpTransportBuilder::new()
                    .from_listener(listener)
                    .unwrap()
                    .build()
                    .unwrap(),
            ))
            .stream_bind_addr(std::net::Ipv4Addr::LOCALHOST.into());
        if let Some(metrics) = metrics {
            builder = builder.metrics(metrics);
        }
        builder.build().await.unwrap()
    }

    /// A (consumer, producer) pair that know each other and both serve `attach_handler`.
    async fn connected_pair(
        consumer_metrics: Option<Arc<VeloMetrics>>,
        attach_handler: &str,
    ) -> (Velo, Velo) {
        let consumer = tcp_stream_node(consumer_metrics).await;
        let producer = tcp_stream_node(None).await;
        consumer.register_peer(producer.peer_info()).unwrap();
        producer.register_peer(consumer.peer_info()).unwrap();
        for (node, peer) in [
            (&consumer, producer.instance_id()),
            (&producer, consumer.instance_id()),
        ] {
            tokio::time::timeout(
                std::time::Duration::from_secs(5),
                node.wait_for_handler(peer, attach_handler),
            )
            .await
            .unwrap()
            .unwrap();
        }
        (consumer, producer)
    }

    /// Shutdown must not write to peers after its transports are gone.
    ///
    /// Credit and slot-close records can race transport teardown even when
    /// the application has stopped sending. Graceful shutdown must stop and
    /// join the mux before closing its transports, then detach readers before
    /// retiring ingress slots.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn shutdown_with_live_mux_stream_sends_nothing_after_teardown() {
        use crate::observability::test_helpers::MetricSnapshot;
        use futures::StreamExt;

        let registry = prometheus::Registry::new();
        let metrics = Arc::new(VeloMetrics::register(&registry).unwrap());
        let (consumer, producer) = connected_pair(Some(metrics), "_anchor_attach").await;

        let mut anchor = consumer.create_anchor::<u32>();
        let sender = producer
            .attach_anchor::<u32>(anchor.handle())
            .await
            .unwrap();
        sender.send(1).await.unwrap();
        let first = tokio::time::timeout(std::time::Duration::from_secs(5), anchor.next())
            .await
            .unwrap();
        assert!(matches!(first, Some(Ok(crate::StreamFrame::Item(1)))));

        let send_errors = || {
            MetricSnapshot::from_registry(&registry).counter(
                "velo_transport_rejections_total",
                &[("transport", "tcp"), ("reason", "send_error")],
            )
        };
        let before = send_errors();
        tokio::time::timeout(
            std::time::Duration::from_secs(10),
            consumer.shutdown(ShutdownPolicy::WaitForever),
        )
        .await
        .expect("consumer shutdown hung");
        // A failed dial reports from the writer task after shutdown returns.
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        assert_eq!(
            send_errors(),
            before,
            "shutdown sent a frame after its transport was torn down"
        );

        drop(sender);
        drop(anchor);
        producer.shutdown(ShutdownPolicy::WaitForever).await;
    }

    /// The renewals of a keeper go on while accepted work drains, and end
    /// before the transports do: a transport can take long to close.
    #[tokio::test(start_paused = true)]
    async fn shutdown_sends_no_renewal_after_the_transports_stop() {
        const INTERVAL: std::time::Duration = std::time::Duration::from_secs(1);
        // Room for every renewal, so none waits for the one before.
        let transport = Stalling::new(1_000, INTERVAL * 20);
        let velo = Velo::builder()
            .task_runtime(crate::TaskRuntime::Application)
            .add_transport(transport.clone())
            .mux_only()
            .build()
            .await
            .unwrap();
        let owner = crate::InstanceId::new_v4();
        velo.register_peer(velo_ext::PeerInfo::new(owner, stalling_address()))
            .unwrap();
        let keeper = velo.keep_reservations(INTERVAL).unwrap();
        let anchor = StreamAnchorHandle::pack(owner.worker_id(), 1);
        let _held = keeper.hold(crate::streaming::AnchorReservation::new(anchor, None));
        tokio::time::sleep(INTERVAL * 5).await;

        velo.shutdown(ShutdownPolicy::Timeout(INTERVAL)).await;
        let sends = transport.sends.load(std::sync::atomic::Ordering::SeqCst);
        let at_the_hook = *transport.sends_at_shutdown.get().expect("the hook ran");
        assert!(
            at_the_hook >= 4,
            "control: renewals were sent: {at_the_hook}"
        );
        assert_eq!(
            sends, at_the_hook,
            "sent after the transport's shutdown hook"
        );
    }

    /// Final Messenger drop runs transport teardown on its own thread. Wait
    /// until the Messenger is gone and that teardown has finished.
    async fn wait_for_final_messenger_drop(
        messenger: &std::sync::Weak<Messenger>,
        backend: &crate::transports::VeloBackend,
    ) {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while messenger.upgrade().is_some() {
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("final Velo drop retained its Messenger");
        // The Weak clears when the count reaches zero, just before
        // `Messenger::drop` runs on the dropping thread, so wait for the
        // request rather than read it once. Checked before `request_teardown`
        // below, which would start teardown itself.
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while !backend.teardown_requested() {
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("final Messenger drop did not start teardown");
        backend.request_teardown().await.unwrap();
    }

    /// A consumer still reading when its node shuts down must see the stream
    /// end, not `SenderDropped`: the sender did nothing wrong.
    ///
    /// Stopping the mux retires every ingress slot by injecting `Dropped` into
    /// it. A consumer whose direct feed is still installed reads that record
    /// as its sender's. So each anchor's feed must be withdrawn before the mux
    /// stops, which is also what `AnchorEntry::drop` does before it closes a
    /// slot, for the same reason.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn shutdown_ends_a_live_mux_stream_without_sender_dropped() {
        use futures::StreamExt;

        // Explicit shutdown; final Velo drop with a retained Messenger; and
        // final Velo drop that is also the final Messenger drop.
        for (drop_owner, retain_messenger) in [(false, true), (true, true), (true, false)] {
            let (consumer, producer) = connected_pair(None, "_anchor_attach").await;

            let mut anchor = consumer.create_anchor::<u32>();
            let sender = producer
                .attach_anchor::<u32>(anchor.handle())
                .await
                .unwrap();
            sender.send(1).await.unwrap();
            let first = tokio::time::timeout(std::time::Duration::from_secs(5), anchor.next())
                .await
                .unwrap();
            assert!(matches!(first, Some(Ok(crate::StreamFrame::Item(1)))));

            let reader = tokio::spawn(async move { anchor.next().await });
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            let messenger = Arc::downgrade(consumer.messenger());
            let backend = Arc::clone(consumer.messenger().backend());
            let retained = retain_messenger.then(|| Arc::clone(consumer.messenger()));
            if drop_owner {
                drop(consumer);
            } else {
                tokio::time::timeout(
                    std::time::Duration::from_secs(10),
                    consumer.shutdown(ShutdownPolicy::WaitForever),
                )
                .await
                .expect("consumer shutdown hung");
            }
            let ended = tokio::time::timeout(std::time::Duration::from_secs(5), reader)
                .await
                .expect("reader still waiting after shutdown")
                .unwrap();
            assert!(
                ended.is_none(),
                "shutdown must end a live stream cleanly, got {ended:?}"
            );
            if !retain_messenger {
                wait_for_final_messenger_drop(&messenger, &backend).await;
            }

            drop(sender);
            producer.shutdown(ShutdownPolicy::WaitForever).await;
            drop(retained);
        }
    }

    /// The MPSC form of the test above. An MPSC slot's records reach the
    /// consumer through a pump, so stopping the mux injects `Dropped` that a
    /// live pump forwards as the sender's own `Dropped`. The pumps must stop
    /// before the mux does.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn shutdown_ends_a_live_mpsc_mux_stream_without_dropped() {
        use futures::StreamExt;

        use crate::observability::test_helpers::MetricSnapshot;

        // Explicit shutdown; final Velo drop with a retained Messenger; and
        // final Velo drop that is also the final Messenger drop.
        for (drop_owner, retain_messenger) in [(false, true), (true, true), (true, false)] {
            let registry = prometheus::Registry::new();
            let metrics = Arc::new(VeloMetrics::register(&registry).unwrap());
            let (consumer, producer) = connected_pair(Some(metrics), "_mpsc_anchor_attach").await;

            let mut anchor = consumer.create_mpsc_anchor::<u32>();
            let sender = producer
                .attach_mpsc_anchor::<u32>(anchor.handle())
                .await
                .unwrap();
            sender.send(1).await.unwrap();
            let first = tokio::time::timeout(std::time::Duration::from_secs(5), anchor.next())
                .await
                .unwrap();
            assert!(matches!(
                first,
                Some(Ok((_, crate::streaming::MpscFrame::Item(1))))
            ));

            let send_errors = || {
                MetricSnapshot::from_registry(&registry).counter(
                    "velo_transport_rejections_total",
                    &[("transport", "tcp"), ("reason", "send_error")],
                )
            };
            let before = send_errors();
            let reader = tokio::spawn(async move { anchor.next().await });
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            let messenger = Arc::downgrade(consumer.messenger());
            let backend = Arc::clone(consumer.messenger().backend());
            let retained = retain_messenger.then(|| Arc::clone(consumer.messenger()));
            if drop_owner {
                drop(consumer);
            } else {
                tokio::time::timeout(
                    std::time::Duration::from_secs(10),
                    consumer.shutdown(ShutdownPolicy::WaitForever),
                )
                .await
                .expect("consumer shutdown hung");
            }
            let ended = tokio::time::timeout(std::time::Duration::from_secs(5), reader)
                .await
                .expect("reader still waiting after shutdown")
                .unwrap();
            assert!(
                ended.is_none(),
                "shutdown must end a live MPSC stream cleanly, got {ended:?}"
            );
            if !retain_messenger {
                wait_for_final_messenger_drop(&messenger, &backend).await;
            }
            // A stopped pump releases its slot; that must not reach the wire.
            // Only explicit shutdown can check this. A retained Messenger keeps
            // the transports up, so no send can fail; and on a final drop that
            // also drops the Messenger, the notices to remote producers are
            // admitted just before teardown and may fail there, by design
            // (best effort, see the shutdown chapter).
            if !drop_owner {
                tokio::time::sleep(std::time::Duration::from_millis(300)).await;
                assert_eq!(
                    send_errors(),
                    before,
                    "shutdown sent a frame after its transport was torn down"
                );
            }

            drop(sender);
            producer.shutdown(ShutdownPolicy::WaitForever).await;
            drop(retained);
        }
    }

    /// Final Velo drop with a retained Messenger must tell remote producers
    /// their stream ended, however the stream was opened. The
    /// mux stops on drop, and a retained Messenger's mux handler drops their
    /// batches once the mux is gone, so a producer told nothing fills its
    /// window and then waits forever. An attached stream is told by
    /// `_stream_cancel`. A zero-RTT stream records no cancel handle; it is
    /// told by its slot close, which must go out before the mux stops.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn final_velo_drop_cancels_remote_mux_producers() {
        use futures::StreamExt;

        for mode in ["attach", "mpsc", "ticket"] {
            for retain in [true, false] {
                let handler = if mode == "mpsc" {
                    "_mpsc_anchor_attach"
                } else {
                    "_anchor_attach"
                };
                let (consumer, producer) = connected_pair(None, handler).await;
                // The cancel token, plus the sender that must outlive the wait.
                let (token, _mpsc_sender, _sender) = if mode == "mpsc" {
                    let mut anchor = consumer.create_mpsc_anchor::<u32>();
                    let sender = producer
                        .attach_mpsc_anchor::<u32>(anchor.handle())
                        .await
                        .unwrap();
                    sender.send(1).await.unwrap();
                    tokio::time::timeout(std::time::Duration::from_secs(5), anchor.next())
                        .await
                        .unwrap();
                    let token = sender.cancellation_token();
                    tokio::spawn(async move { while anchor.next().await.is_some() {} });
                    (token, Some(sender), None)
                } else {
                    let mut anchor = consumer.create_anchor::<u32>();
                    let sender = if mode == "ticket" {
                        let ticket = consumer.prebind_anchor(anchor.handle()).unwrap();
                        producer
                            .open_anchor_stream::<u32>(anchor.handle(), ticket)
                            .await
                            .unwrap()
                    } else {
                        producer
                            .attach_anchor::<u32>(anchor.handle())
                            .await
                            .unwrap()
                    };
                    sender.send(1).await.unwrap();
                    tokio::time::timeout(std::time::Duration::from_secs(5), anchor.next())
                        .await
                        .unwrap();
                    let token = sender.cancellation_token();
                    tokio::spawn(async move { while anchor.next().await.is_some() {} });
                    (token, None, Some(sender))
                };
                let retained = retain.then(|| Arc::clone(consumer.messenger()));
                drop(consumer);
                let told =
                    tokio::time::timeout(std::time::Duration::from_secs(5), token.cancelled())
                        .await;
                // Only with a retained Messenger is the notice certain. Without
                // one, the Messenger's own final drop tears the transport down
                // right after the notice is queued, and may fail it there: best
                // effort, as the shutdown chapter says. That arm still has to
                // drop cleanly, without a panic or a hang.
                if retain {
                    told.unwrap_or_else(|_| {
                        panic!("{mode}: the remote producer was never told its stream ended")
                    });
                }
                drop((token, _mpsc_sender, _sender));
                producer.shutdown(ShutdownPolicy::WaitForever).await;
                drop(retained);
            }
        }
    }

    /// What `Velo::shutdown` does to a stream whose sender is on this node
    /// and still held by the application: the sender is cancelled (its
    /// `cancellation_token` fires and later sends fail), and its reader ends
    /// when the application drops it. Shutdown does not end the reader itself:
    /// a consumer poll that watched for it would cost every read a check.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn shutdown_cancels_a_held_local_sender_and_its_reader_ends_on_drop() {
        use futures::StreamExt;

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let velo = Velo::builder()
            .add_transport(Arc::new(
                crate::transports::tcp::TcpTransportBuilder::new()
                    .from_listener(listener)
                    .unwrap()
                    .build()
                    .unwrap(),
            ))
            .build()
            .await
            .unwrap();

        let mut anchor = velo.create_anchor::<u32>();
        let sender = velo.attach_anchor::<u32>(anchor.handle()).await.unwrap();
        let mut mpsc_anchor = velo.create_mpsc_anchor::<u32>();
        let mpsc_sender = velo
            .attach_mpsc_anchor::<u32>(mpsc_anchor.handle())
            .await
            .unwrap();
        let reader = tokio::spawn(async move { anchor.next().await });
        let mpsc_reader = tokio::spawn(async move { mpsc_anchor.next().await });
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        tokio::time::timeout(
            std::time::Duration::from_secs(10),
            velo.shutdown(ShutdownPolicy::WaitForever),
        )
        .await
        .expect("shutdown hung");
        assert!(sender.cancellation_token().is_cancelled());
        assert!(mpsc_sender.cancellation_token().is_cancelled());
        assert!(sender.send(1).await.is_err());
        assert!(mpsc_sender.send(1).await.is_err());

        drop(sender);
        drop(mpsc_sender);
        let ended = tokio::time::timeout(std::time::Duration::from_secs(2), reader)
            .await
            .expect("SPSC reader still waiting after its sender was dropped")
            .unwrap();
        assert!(
            matches!(ended, Some(Err(crate::StreamError::SenderDropped))),
            "got {ended:?}"
        );
        let ended = tokio::time::timeout(std::time::Duration::from_secs(2), mpsc_reader)
            .await
            .expect("MPSC reader still waiting after its sender was dropped")
            .unwrap();
        assert!(
            matches!(
                ended,
                Some(Ok((_, crate::streaming::MpscFrame::Dropped(_))))
            ),
            "got {ended:?}"
        );
    }

    /// Every state change in shutdown happens before its first await.
    ///
    /// A caller can bound `Velo::shutdown` with a timeout and drop it while it
    /// waits for the mux's tasks. Streams must already be off their slots and
    /// their anchors removed by then; a dropped future that had withdrawn the
    /// feeds but not removed the anchors would leave their readers waiting on
    /// nothing. The runtime is single-threaded, so the mux's own tasks have
    /// not run and its join is still pending at the first poll.
    #[tokio::test(flavor = "current_thread")]
    async fn abandoning_anchor_shutdown_still_removes_every_anchor() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let velo = Velo::builder()
            .add_transport(Arc::new(
                crate::transports::tcp::TcpTransportBuilder::new()
                    .from_listener(listener)
                    .unwrap()
                    .build()
                    .unwrap(),
            ))
            .build()
            .await
            .unwrap();
        let _anchor = velo.create_anchor::<u32>();
        let _mpsc_anchor = velo.create_mpsc_anchor::<u32>();
        {
            let shutdown = velo.inner.anchor_manager.shutdown();
            futures::pin_mut!(shutdown);
            assert!(
                futures::poll!(shutdown.as_mut()).is_pending(),
                "the test needs shutdown to wait at its first poll"
            );
        }
        assert!(velo.inner.anchor_manager.registry.is_empty());
        assert!(velo.inner.anchor_manager.mpsc_registry.is_empty());
    }

    /// Final Velo drop can run on a thread with no Tokio context, and after
    /// the runtime that built the instance is gone. The anchor cleanup that
    /// `Velo::shutdown` runs on the runtime now also runs in `Drop`.
    #[test]
    fn final_velo_drop_off_runtime_with_live_mux_streams() {
        for stop_runtime in [false, true] {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap();
            let (consumer, producer, senders, tokens) = runtime.block_on(async {
                let (consumer, producer) = connected_pair(None, "_anchor_attach").await;
                let mut anchor = consumer.create_anchor::<u32>();
                let ticket = consumer.prebind_anchor(anchor.handle()).unwrap();
                let zero_rtt = producer
                    .open_anchor_stream::<u32>(anchor.handle(), ticket)
                    .await
                    .unwrap();
                zero_rtt.send(1).await.unwrap();
                tokio::time::timeout(
                    std::time::Duration::from_secs(5),
                    futures::StreamExt::next(&mut anchor),
                )
                .await
                .unwrap();
                tokio::spawn(async move {
                    while futures::StreamExt::next(&mut anchor).await.is_some() {}
                });
                let mut anchor2 = consumer.create_anchor::<u32>();
                let attached = producer
                    .attach_anchor::<u32>(anchor2.handle())
                    .await
                    .unwrap();
                attached.send(1).await.unwrap();
                tokio::time::timeout(
                    std::time::Duration::from_secs(5),
                    futures::StreamExt::next(&mut anchor2),
                )
                .await
                .unwrap();
                tokio::spawn(async move {
                    while futures::StreamExt::next(&mut anchor2).await.is_some() {}
                });
                let tokens = (zero_rtt.cancellation_token(), attached.cancellation_token());
                (consumer, producer, (zero_rtt, attached), tokens)
            });
            let messenger = Arc::downgrade(consumer.messenger());
            let backend = Arc::clone(consumer.messenger().backend());
            let runtime = if stop_runtime {
                drop(runtime);
                None
            } else {
                Some(runtime)
            };
            // A plain thread: no Tokio context at all.
            std::thread::spawn(move || drop(consumer))
                .join()
                .unwrap_or_else(|_| {
                    panic!("stop_runtime={stop_runtime}: final Velo drop panicked off the runtime")
                });
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            while messenger.upgrade().is_some() && std::time::Instant::now() < deadline {
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            assert!(
                messenger.upgrade().is_none(),
                "stop_runtime={stop_runtime}: final Velo drop left the Messenger alive"
            );
            futures::executor::block_on(backend.request_teardown()).unwrap();
            if let Some(runtime) = runtime {
                // With the runtime alive, both remote producers must be told.
                runtime.block_on(async {
                    tokio::time::timeout(std::time::Duration::from_secs(5), tokens.0.cancelled())
                        .await
                        .expect("zero-RTT producer was never told");
                    tokio::time::timeout(std::time::Duration::from_secs(5), tokens.1.cancelled())
                        .await
                        .expect("attached producer was never told");
                    drop(senders);
                    producer.shutdown(ShutdownPolicy::WaitForever).await;
                });
                drop(runtime);
            } else {
                drop(senders);
                drop(producer);
            }
        }
    }

    /// A transport whose peer reads only what the test takes off `wire`: its
    /// gate holds `capacity` frames, and every later send waits on admission.
    pub(crate) struct Stalling {
        gate: velo_ext::AdmissionGate<(bytes::Bytes, bytes::Bytes)>,
        pub(crate) wire: flume::Receiver<(bytes::Bytes, bytes::Bytes)>,
        /// How many sends reached the transport, admitted or parked.
        pub(crate) sends: std::sync::atomic::AtomicUsize,
        /// The adapter `start` was given, so a test can feed inbound frames.
        adapter: std::sync::OnceLock<velo_ext::TransportAdapter>,
        /// `sends` at the shutdown hook.
        sends_at_shutdown: std::sync::OnceLock<usize>,
        /// How long `closed` takes.
        close_time: std::time::Duration,
    }
    impl Stalling {
        fn new(capacity: usize, close_time: std::time::Duration) -> Arc<Self> {
            let (tx, wire) = flume::bounded(capacity);
            Arc::new(Self {
                gate: velo_ext::AdmissionGate::new(tx, tokio::runtime::Handle::current()),
                wire,
                sends: Default::default(),
                adapter: std::sync::OnceLock::new(),
                sends_at_shutdown: std::sync::OnceLock::new(),
                close_time,
            })
        }
    }
    fn stalling_address() -> velo_ext::WorkerAddress {
        let entries =
            std::collections::HashMap::from([("stalling".to_string(), b"stalling".to_vec())]);
        velo_ext::WorkerAddress::from_encoded(rmp_serde::to_vec(&entries).unwrap())
    }
    impl velo_ext::Transport for Stalling {
        fn key(&self) -> velo_ext::TransportKey {
            velo_ext::TransportKey::new("stalling")
        }
        fn address(&self) -> velo_ext::WorkerAddress {
            stalling_address()
        }
        fn register(&self, _: velo_ext::PeerInfo) -> Result<(), velo_ext::TransportError> {
            Ok(())
        }
        fn send_message(
            &self,
            _: velo_ext::InstanceId,
            header: bytes::Bytes,
            payload: bytes::Bytes,
            _: velo_ext::MessageType,
            _: Arc<dyn velo_ext::TransportErrorHandler>,
        ) -> velo_ext::SendOutcome {
            self.sends.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.gate.send((header, payload))
        }
        fn max_message_size(&self, _: velo_ext::InstanceId) -> Option<usize> {
            None
        }
        fn start(
            &self,
            _: velo_ext::InstanceId,
            adapter: velo_ext::TransportAdapter,
            _: tokio::runtime::Handle,
        ) -> futures::future::BoxFuture<'_, anyhow::Result<()>> {
            let _ = self.adapter.set(adapter);
            Box::pin(async { Ok(()) })
        }
        fn shutdown(&self) {
            let sends = self.sends.load(std::sync::atomic::Ordering::SeqCst);
            let _ = self.sends_at_shutdown.set(sends);
        }
        fn closed(&self) -> futures::future::BoxFuture<'_, ()> {
            Box::pin(tokio::time::sleep(self.close_time))
        }
        fn check_health(
            &self,
            _: velo_ext::InstanceId,
            _: std::time::Duration,
        ) -> std::pin::Pin<
            Box<
                dyn std::future::Future<Output = Result<(), velo_ext::HealthCheckError>>
                    + Send
                    + '_,
            >,
        > {
            Box::pin(async { Ok(()) })
        }
    }

    /// A Messenger on a [`Stalling`] transport, with one registered peer.
    pub(crate) async fn stalled_messenger() -> (Arc<Messenger>, crate::InstanceId) {
        let (messenger, peer, _) = counted_stalled_messenger().await;
        (messenger, peer)
    }

    /// [`stalled_messenger`], with its transport.
    pub(crate) async fn counted_stalled_messenger()
    -> (Arc<Messenger>, crate::InstanceId, Arc<Stalling>) {
        let transport = Stalling::new(1, std::time::Duration::ZERO);
        let messenger = MessengerParts::new()
            .add_transport(transport.clone())
            .build()
            .await
            .unwrap();
        let peer_instance = crate::InstanceId::new_v4();
        messenger
            .register_peer(velo_ext::PeerInfo::new(peer_instance, stalling_address()))
            .unwrap();
        (messenger, peer_instance, transport)
    }

    /// The detach a dropped lease guard sends must not hold the Messenger
    /// either. A guard drops armed when a get fails or is cancelled, which is
    /// most likely when the payload's owner has stopped answering.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_stalled_lease_detach_does_not_hold_the_messenger() {
        let (messenger, peer_instance) = stalled_messenger().await;
        let rendezvous = Arc::new(RendezvousManager::new(messenger.instance_id().worker_id()));
        rendezvous
            .register_handlers(Arc::clone(&messenger))
            .unwrap();
        let weak = Arc::downgrade(&messenger);
        let backend = Arc::clone(messenger.backend());
        // The gate holds one frame: the first detach is admitted at once, the
        // second waits on admission for as long as the peer stays stalled.
        for lease in 1..=2 {
            let handle = crate::DataHandle::pack(peer_instance.worker_id(), lease);
            drop(rendezvous.lease_guard(handle, lease, Some(messenger.client())));
        }
        drop(messenger);
        let gone = tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while weak.upgrade().is_some() {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await;
        let still_alive = weak.upgrade().is_some();
        backend.shutdown_now();
        let _ = backend.request_teardown().await;
        assert!(
            gone.is_ok() && !still_alive,
            "a detach parked in admission kept the Messenger alive after its final drop"
        );
    }

    /// No remote rendezvous call may hold the Messenger while it waits on the
    /// owner. The large-payload resolver is an internal task that runs `get`
    /// and then `release`, so an owner that stops answering would otherwise
    /// keep the Messenger, and so its transport teardown, alive forever.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_stalled_rendezvous_call_does_not_hold_the_messenger() {
        let (messenger, peer_instance, transport) = counted_stalled_messenger().await;
        let rendezvous = Arc::new(RendezvousManager::new(messenger.instance_id().worker_id()));
        rendezvous
            .register_handlers(Arc::clone(&messenger))
            .unwrap();
        let weak = Arc::downgrade(&messenger);
        let backend = Arc::clone(messenger.backend());
        // The gate holds one frame. Fill it first, so every call below waits
        // on admission, the fire-and-forget ones included.
        messenger
            .am_send_streaming("_fill")
            .unwrap()
            .worker(peer_instance.worker_id())
            .send()
            .await
            .unwrap();
        let handle = crate::DataHandle::pack(peer_instance.worker_id(), 1);
        let calls: Vec<tokio::task::JoinHandle<()>> = vec![
            tokio::spawn({
                let rendezvous = Arc::clone(&rendezvous);
                async move { drop(rendezvous.get(handle).await) }
            }),
            tokio::spawn({
                let rendezvous = Arc::clone(&rendezvous);
                async move { drop(rendezvous.metadata(handle).await) }
            }),
            tokio::spawn({
                let rendezvous = Arc::clone(&rendezvous);
                async move { drop(rendezvous.ref_handle(handle).await) }
            }),
            tokio::spawn({
                let rendezvous = Arc::clone(&rendezvous);
                async move { drop(rendezvous.detach(handle, 1).await) }
            }),
            tokio::spawn({
                let rendezvous = Arc::clone(&rendezvous);
                async move { drop(rendezvous.release(handle, 1).await) }
            }),
        ];
        // Every call has reached its wait once the fill and all five sends
        // have reached the transport.
        let calls_parked = calls.len() + 1;
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while transport.sends.load(std::sync::atomic::Ordering::SeqCst) < calls_parked {
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("not every rendezvous call reached the stalled transport");
        drop(messenger);
        let gone = tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while weak.upgrade().is_some() {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await;
        let still_alive = weak.upgrade().is_some();
        for call in calls {
            call.abort();
        }
        backend.shutdown_now();
        let _ = backend.request_teardown().await;
        assert!(
            gone.is_ok() && !still_alive,
            "a rendezvous call waiting on a stalled owner kept the Messenger alive after its final drop"
        );
    }

    /// A typed handler that cannot decode its input still owes the caller an
    /// error reply, and that reply can wait on admission to a peer that stopped
    /// reading. The handler task must not hold the Messenger meanwhile.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_stalled_decode_error_reply_does_not_hold_the_messenger() {
        let (messenger, peer_instance, transport) = counted_stalled_messenger().await;
        let weak = Arc::downgrade(&messenger);
        let backend = Arc::clone(messenger.backend());
        let handler = crate::Handler::typed_unary("typed", |_: TypedContext<u32>| Ok(0u32)).build();
        // The gate holds one frame: the first error reply is admitted at once,
        // the second waits on admission for as long as the peer stays stalled.
        for slot in 1..=2u128 {
            handler.dispatcher.dispatch(
                crate::messenger::server::InboundCall {
                    message_id: crate::messenger::common::responses::ResponseId::from_u128(
                        u128::from(peer_instance.worker_id().as_u64()) | (slot << 64),
                    ),
                    payload: bytes::Bytes::from_static(b"not json"),
                    response_type: crate::messenger::common::messages::ResponseType::Unary,
                    headers: None,
                    staged: false,
                    in_flight: None,
                    origin: None,
                },
                &messenger,
            );
        }
        // Wait until both replies reached the transport, so the handler
        // tasks are past their upgrade and parked on the stalled peer.
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while transport.sends.load(std::sync::atomic::Ordering::SeqCst) < 2 {
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("the replies never reached the stalled transport");
        drop(messenger);
        let gone = tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while weak.upgrade().is_some() {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await;
        let still_alive = weak.upgrade().is_some();
        backend.shutdown_now();
        let _ = backend.request_teardown().await;
        assert!(
            gone.is_ok() && !still_alive,
            "a decode-error reply parked in admission kept the Messenger alive after its final drop"
        );
    }

    /// An ordered lane runs one message at a time, so while one reply waits
    /// on admission to a peer that stopped reading, the messages behind it
    /// wait in the lane queue. Those queued messages must not hold the
    /// Messenger, or its final drop, and so its teardown, never runs.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_stalled_ordered_lane_does_not_hold_the_messenger() {
        let (messenger, peer_instance, transport) = counted_stalled_messenger().await;
        let weak = Arc::downgrade(&messenger);
        let backend = Arc::clone(messenger.backend());
        let handler = crate::Handler::typed_unary("ordered", |_: TypedContext<u32>| Ok(0u32))
            .ordered()
            .build();
        // The gate holds one frame: the first reply is admitted at once, the
        // second waits on admission, and the third waits in the lane queue.
        for slot in 1..=3u128 {
            handler.dispatcher.dispatch(
                crate::messenger::server::InboundCall {
                    message_id: crate::messenger::common::responses::ResponseId::from_u128(
                        u128::from(peer_instance.worker_id().as_u64()) | (slot << 64),
                    ),
                    payload: bytes::Bytes::from_static(b"1"),
                    response_type: crate::messenger::common::messages::ResponseType::Unary,
                    headers: None,
                    staged: false,
                    in_flight: None,
                    origin: None,
                },
                &messenger,
            );
        }
        // Wait until both replies reached the transport, so the handler
        // tasks are past their upgrade and parked on the stalled peer.
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while transport.sends.load(std::sync::atomic::Ordering::SeqCst) < 2 {
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("the replies never reached the stalled transport");
        drop(messenger);
        let gone = tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while weak.upgrade().is_some() {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await;
        let still_alive = weak.upgrade().is_some();
        backend.shutdown_now();
        let _ = backend.request_teardown().await;
        assert!(
            gone.is_ok() && !still_alive,
            "a message queued on an ordered lane kept the Messenger alive after its final drop"
        );
    }

    /// A resolver that waits forever, as a pull from an owner that stopped
    /// answering does.
    #[derive(Default)]
    struct NeverResolves {
        called: std::sync::atomic::AtomicBool,
    }
    impl crate::messenger::large_payload::LargePayloadStager for NeverResolves {
        fn stage(&self, _: bytes::Bytes, _: Option<std::time::Duration>) -> String {
            unreachable!("the test sends nothing large")
        }
        fn threshold(&self) -> usize {
            usize::MAX
        }
    }
    impl crate::messenger::large_payload::LargePayloadResolver for NeverResolves {
        fn resolve(
            &self,
            _: &str,
            _: Option<std::time::Duration>,
        ) -> futures::future::BoxFuture<'_, anyhow::Result<bytes::Bytes>> {
            self.called.store(true, std::sync::atomic::Ordering::SeqCst);
            Box::pin(std::future::pending())
        }
    }

    /// A large-payload message whose owner never answers must not keep its
    /// resolver task past teardown, through the real receive loop: final
    /// Messenger drop does not complete the pull, so only the teardown token
    /// the loop hands the task can end it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_large_payload_resolve_ends_at_final_messenger_drop() {
        let transport = Stalling::new(1, std::time::Duration::ZERO);
        let messenger = MessengerParts::new()
            .add_transport(transport.clone())
            .build()
            .await
            .unwrap();
        let resolver = Arc::new(NeverResolves::default());
        let resolver_alive = Arc::downgrade(&resolver);
        messenger.set_large_payload_support(resolver.clone(), resolver);
        let backend = Arc::clone(messenger.backend());
        let headers = std::collections::HashMap::from([(
            crate::messenger::large_payload::RV_HEADER_KEY.to_string(),
            "1".to_string(),
        )]);
        let (header, payload, _) = crate::messenger::common::messages::ActiveMessage {
            metadata: crate::messenger::common::messages::MessageMetadata::new_fire(
                crate::messenger::common::responses::ResponseId::from_u128(1),
                "large".to_string(),
                Some(headers),
            ),
            payload: bytes::Bytes::new(),
        }
        .encode()
        .unwrap();
        assert!(matches!(
            transport
                .adapter
                .get()
                .unwrap()
                .admit_message(header, payload),
            velo_ext::AdmitOutcome::Admitted
        ));
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while !resolver_alive
                .upgrade()
                .is_some_and(|r| r.called.load(std::sync::atomic::Ordering::SeqCst))
            {
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("the receive loop never started the resolve");
        drop(messenger);
        let ended = tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while resolver_alive.upgrade().is_some() {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await;
        backend.shutdown_now();
        assert!(
            ended.is_ok(),
            "a resolve waiting on its owner outlived the final Messenger drop"
        );
    }

    /// The event handlers send completions to the peer that asked, inline in
    /// the handler. A handler body that keeps its context keeps the Messenger
    /// across that send, which can wait on a peer that stopped reading. The
    /// handler bodies pass only `ctx.payload` into their `async move` block,
    /// and the block captures only that field, so the context, and its
    /// Messenger, drops before the send. Touching `ctx` itself inside the
    /// block would capture all of it; this test fails if that happens.
    #[cfg(feature = "services")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_stalled_event_completion_does_not_hold_the_messenger() {
        let (messenger, peer_instance) = stalled_messenger().await;
        let weak = Arc::downgrade(&messenger);
        let backend = Arc::clone(messenger.backend());
        let handlers = std::sync::Mutex::new(Vec::new());
        crate::messenger::events::handlers::register_event_handlers(
            |handler| {
                handlers.lock().unwrap().push(handler);
                Ok(())
            },
            Arc::clone(messenger.events()),
        )
        .unwrap();
        let handlers = handlers.into_inner().unwrap();
        let subscribe = handlers
            .iter()
            .find(|handler| handler.name() == "_event_subscribe")
            .unwrap();
        // The gate holds one frame: the first completion is admitted at once,
        // the second waits on admission for as long as the peer stays stalled.
        for slot in 1..=2u128 {
            let event = messenger.event_manager().new_event().unwrap();
            let handle = event.handle();
            event.trigger().unwrap();
            let payload =
                serde_json::to_vec(&crate::messenger::events::messages::EventSubscribeMessage {
                    handle: handle.raw(),
                    subscriber_worker: peer_instance.worker_id().as_u64(),
                    subscriber_instance: peer_instance,
                })
                .unwrap();
            subscribe.dispatcher.dispatch(
                crate::messenger::server::InboundCall {
                    message_id: crate::messenger::common::responses::ResponseId::from_u128(
                        u128::from(peer_instance.worker_id().as_u64()) | (slot << 64),
                    ),
                    payload: bytes::Bytes::from(payload),
                    response_type: crate::messenger::common::messages::ResponseType::FireAndForget,
                    headers: None,
                    staged: false,
                    in_flight: None,
                    origin: None,
                },
                &messenger,
            );
        }
        drop(handlers);
        drop(messenger);
        let gone = tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while weak.upgrade().is_some() {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await;
        let still_alive = weak.upgrade().is_some();
        backend.shutdown_now();
        let _ = backend.request_teardown().await;
        assert!(
            gone.is_ok() && !still_alive,
            "an event completion parked in admission kept the Messenger alive after its final drop"
        );
    }

    /// A best-effort `_stream_cancel` to a peer that never admits a frame
    /// must not keep the Messenger alive after its final drop.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_stalled_stream_cancel_does_not_hold_the_messenger() {
        let (messenger, peer_instance) = stalled_messenger().await;
        let registry = Arc::new(crate::streaming::control::SenderRegistry::default());
        let weak = Arc::downgrade(&messenger);
        let backend = Arc::clone(messenger.backend());
        // The gate holds one frame: the first notice is admitted at once, the
        // second parks in admission for as long as the peer stays stalled.
        for id in 1..=2 {
            crate::streaming::control::request_sender_cancel(
                crate::streaming::control::StreamCancelHandle::pack(peer_instance.worker_id(), id),
                messenger.instance_id().worker_id(),
                &registry,
                Some(&messenger),
            );
        }
        drop(messenger);
        let gone = tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while weak.upgrade().is_some() {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await;
        let still_alive = weak.upgrade().is_some();
        // Force the teardown so the test exits cleanly either way.
        backend.shutdown_now();
        let _ = backend.request_teardown().await;
        assert!(
            gone.is_ok() && !still_alive,
            "a notice parked in admission to a stalled peer kept the Messenger alive after its final drop"
        );
    }

    /// The per-stream transports of this crate report a stream's retirement
    /// from their pump. `connect_streaming` hands each one the stream's
    /// retirement, and each says it reports it, so a sender over either of
    /// them retires on its transport. Without that, the sender would report
    /// as the terminal enters the channel.
    async fn per_stream_node(config: StreamConfig) -> Velo {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        Velo::builder()
            .add_transport(Arc::new(
                crate::transports::tcp::TcpTransportBuilder::new()
                    .from_listener(listener)
                    .unwrap()
                    .build()
                    .unwrap(),
            ))
            .stream_config(config)
            .unwrap()
            .messenger_mux(crate::streaming::MuxConfig {
                enabled: false,
                ..crate::streaming::MuxConfig::default()
            })
            .unwrap()
            .build()
            .await
            .unwrap()
    }

    async fn per_stream_sender_retires_on_its_transport(
        config: impl Fn() -> StreamConfig,
        key: &str,
    ) {
        let consumer = per_stream_node(config()).await;
        let producer = per_stream_node(config()).await;
        consumer.register_peer(producer.peer_info()).unwrap();
        producer.register_peer(consumer.peer_info()).unwrap();
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            producer.wait_for_handler(consumer.instance_id(), "_anchor_attach"),
        )
        .await
        .unwrap()
        .unwrap();
        let anchor = consumer.create_anchor::<u32>();
        let sender = producer
            .attach_anchor::<u32>(anchor.handle())
            .await
            .unwrap();
        assert_eq!(sender.negotiated_transport().map(|k| k.as_str()), Some(key));
        assert_eq!(
            sender.retires_on(),
            crate::streaming::sender::RetiresOn::Transport,
            "a per-stream transport must take the stream's retirement in `connect` and report it from its pump"
        );
        drop(anchor);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_tcp_per_stream_sender_retires_on_its_transport() {
        per_stream_sender_retires_on_its_transport(|| StreamConfig::Tcp(None), "tcp-stream").await;
    }

    #[cfg(feature = "grpc")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_grpc_per_stream_sender_retires_on_its_transport() {
        per_stream_sender_retires_on_its_transport(
            || {
                StreamConfig::Grpc(Some(GrpcConfig {
                    bind_addr: "127.0.0.1:0".parse().unwrap(),
                }))
            },
            "grpc-stream",
        )
        .await;
    }
}
