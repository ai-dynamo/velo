// SPDX-FileCopyrightText: Copyright (c) 2024-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#![deny(missing_docs)]

//! Multi-transport active message routing framework.
//!
//! This module abstracts TCP, UDS, QUIC, HTTP, NATS, gRPC, ZMQ, and UCX behind
//! a unified [`Transport`] trait with zero-copy [`bytes::Bytes`],
//! fire-and-forget error callbacks, priority-based peer routing, and 4-phase
//! graceful shutdown.
//!
//! # Architecture
//!
//! The backend inside each [`Messenger`](crate::Messenger) is the central
//! orchestrator. It holds a set of transports, each identified by a
//! [`TransportKey`]. When a peer registers, the backend
//! selects a *primary* transport (highest-priority compatible transport) and
//! records any alternatives. Outbound messages are routed through the primary
//! transport by default, or through an explicit alternative.
//!
//! Inbound messages arrive via [`DataStreams`] — four independent channels
//! for messages, responses, events, and drain rejections (`ShuttingDown`).
//!
//! # Shutdown
//!
//! Graceful shutdown follows four phases:
//! 1. **Gate** — flip the draining flag; transports reject new inbound requests.
//! 2. **Drain** — wait for all in-flight requests to complete.
//! 3. **Teardown** — cancel listeners/writers and call `shutdown()` on each transport.
//! 4. **Close** — await `closed()` on each transport, so written data reaches the peer.

pub(crate) mod address;

/// Write coalescing shared by the TCP, UDS, QUIC, and streaming writer loops.
pub(crate) mod coalesce;

/// Inbound frame routing shared by the TCP, UDS, and QUIC listeners and the
/// read half of their dialed connections.
pub(crate) mod ingress;

/// What the TCP and UDS connection writers keep doing after their transport
/// tears down, and for how long.
pub(crate) mod teardown_grace;

/// The state a transport makes for a peer on the first send to it.
#[cfg(any(
    feature = "nats-transport",
    feature = "zmq",
    all(target_os = "linux", feature = "ucx")
))]
pub(crate) mod peer_state;

pub mod tcp;

/// Shared utility functions for transport implementations.
pub mod utils;

#[cfg(unix)]
pub mod uds;

#[cfg(all(target_os = "linux", feature = "ucx"))]
pub mod ucx;

// #[cfg(feature = "http")]
// pub mod http;

#[cfg(feature = "nats-transport")]
pub mod nats;

#[cfg(feature = "grpc")]
pub mod grpc;

#[cfg(feature = "zmq")]
pub mod zmq;

#[cfg(feature = "quic")]
pub mod quic;

/// Choosing the transport for one send.
pub(crate) mod choice;
mod peer_lookup;
pub(crate) mod teardown;
mod transport;

use std::sync::OnceLock;
use std::{collections::HashMap, sync::Arc};

use crate::messenger::PeerDiscovery;
use crate::observability::{Direction, TransportRejection, VeloMetrics};
use bytes::Bytes;
use dashmap::DashMap;
use parking_lot::Mutex;

// Identity / address types from velo-ext are reachable as `velo::InstanceId`,
// `velo::PeerInfo`, etc. and via the `velo_ext` crate root. Pulling them in
// here too is just noise.
use velo_ext::{InstanceId, PeerInfo, TransportKey, TransportOrigin, WorkerAddress, WorkerId};

use choice::{
    MAX_TRANSPORTS, PeerRoute, ReplyTooLarge, Route, TransportChoiceError, TransportRoute,
};

// Internal builder for address construction
use address::WorkerAddressBuilder;

// Re-export interface discovery types (used by host-affinity tests + ZMQ NUMA hints)

// Trait surface — fully defined in `velo-ext`. Re-exported here as a
// convenience for callers reaching into `velo::transports::*` for transport
// orchestration, but `velo_ext::*` is the canonical source.
pub use transport::{
    AdmissionError, AdmissionGate, AdmitOutcome, DataStreams, HealthCheckError, InFlightGuard,
    InboundMessage, MessageType, SendAdmission, SendOutcome, ShutdownState, TransportAdapter,
    TransportError, TransportErrorHandler, make_channels,
};
// Their public path is the crate root (`velo::Transport`, ...).
pub(crate) use transport::{AdmissionState, ShutdownPolicy, Transport};

pub(crate) use peer_lookup::{
    LookupFor, LookupTimedOut, MAX_CONCURRENT_LOOKUPS, MAX_PENDING_LOOKUPS, PeerKey,
};

/// Errors from the transport backend that routes a messenger's sends. A send
/// that fails for one of these reasons carries it in its `anyhow::Error`.
#[derive(Debug, thiserror::Error)]
pub enum VeloBackendError {
    /// No transport could accept the peer's address.
    #[error("No compatible transports found")]
    NoCompatibleTransports,

    /// The target instance was never registered, or was unregistered.
    #[error("Transport not found for instance: {0}")]
    InstanceNotRegistered(InstanceId),

    /// The worker ID is not in the fast-path cache.
    #[error("Worker not found: {0}")]
    WorkerNotRegistered(WorkerId),
}

/// Central orchestrator that aggregates multiple transports and routes messages
/// to peers via priority-based transport selection.
///
/// Each peer is registered with all compatible transports; the highest-priority
/// compatible transport becomes the *primary* for that peer. Worker IDs are
/// cached for fast-path routing without discovery lookups.
///
/// Crate-private: a [`Messenger`](crate::Messenger) owns one, and applications
/// reach it through `Velo`.
pub(crate) struct VeloBackend {
    instance_id: InstanceId,
    address: WorkerAddress,
    capabilities: velo_ext::PeerCapabilities,
    priorities: Mutex<Vec<TransportKey>>,
    transports: HashMap<TransportKey, Arc<dyn Transport>>,
    /// The transports in the order they were added. A transport's index here
    /// is its [`TransportOrigin`]: the number on the frames it admits, and
    /// its bit in a [`PeerRoute`]. Never changes after `new`, so a send reads
    /// it with no lock.
    by_index: Box<[Arc<dyn Transport>]>,
    /// Each transport's index in `by_index`, for a send that names a key.
    index_of: HashMap<TransportKey, TransportOrigin>,
    transport_metrics: HashMap<TransportKey, Arc<crate::observability::TransportMetricsHandle>>,
    primary_transport: DashMap<InstanceId, PeerRoute>,
    /// Per-peer mutex serializing `register_peer` calls so registrations of one
    /// peer run one at a time (invariant I9).
    registration_locks: DashMap<InstanceId, Arc<parking_lot::Mutex<()>>>,
    /// Registrations, of any peer, that found the peer's registration lock
    /// held. Tests wait for this to rise, not for the lock's `Arc` count: a
    /// count of the `Arc` shows a clone, not a lock attempt (gotcha 8).
    #[cfg(any(test, feature = "test-helpers"))]
    registration_contentions: std::sync::atomic::AtomicUsize,
    alternative_transports: DashMap<InstanceId, Vec<TransportKey>>,
    workers: DashMap<WorkerId, InstanceId>,
    shutdown_state: ShutdownState,
    teardown: OnceLock<teardown::Completion>,
    teardown_outcome: teardown::Outcome,
    runtime: tokio::runtime::Handle,
    observability: Option<Arc<VeloMetrics>>,
    /// `velo_transport_reply_reroutes_total`, one child per (wanted, used)
    /// pair of transport indices, bound on its first reroute. Empty without
    /// metrics.
    reroutes: Box<[OnceLock<prometheus::Counter>]>,
    /// Each registered peer's `PeerInfo`, so that an observer installed
    /// late hears of it. Written under the peer's `primary_transport` entry.
    peers: DashMap<InstanceId, PeerInfo>,
    peer_observer: OnceLock<Arc<dyn PeerTableObserver>>,
    advertised: OnceLock<PeerInfo>,
    /// Discovery for a peer the table missed. Unset without a discovery
    /// backend, and then a miss fails as it always has.
    peer_discovery: OnceLock<Arc<dyn PeerDiscovery>>,
    /// One permit per discovery lookup in flight. See
    /// [`MAX_CONCURRENT_LOOKUPS`].
    lookup_permits: tokio::sync::Semaphore,
    /// One place per miss that runs or waits for a lookup. See
    /// [`MAX_PENDING_LOOKUPS`].
    lookup_places: tokio::sync::Semaphore,
    /// Ends every lookup. A child of the teardown token, cancelled by
    /// `request_teardown` itself: the teardown token is cancelled by the
    /// teardown worker, after the transports' `begin_drain` hooks, and a hook
    /// that takes its time would leave lookups registering peers meanwhile.
    lookup_cancel: tokio_util::sync::CancellationToken,
    /// See [`VeloBuilder::reply_lookup_timeout`](crate::VeloBuilder::reply_lookup_timeout).
    reply_lookup_timeout: OnceLock<std::time::Duration>,
    /// The messenger's task tracker. A handler's reply that misses the table
    /// finishes on a task here, so the handler returns at once.
    reply_tasks: OnceLock<tokio_util::task::TaskTracker>,
}

/// A frame [`VeloBackend::try_send_routed`] found no route for, handed back
/// unsent.
struct Unsent {
    frame: OutboundFrame,
    on_error: SendErrorHandler,
}

/// A frame [`VeloBackend::send_under_route`] handed to its transport.
struct Routed<'a> {
    outcome: SendOutcome,
    /// The metrics of the transport that took the frame. Borrowed from the
    /// backend, not from the route.
    metrics: Option<&'a Arc<crate::observability::TransportMetricsHandle>>,
}

/// Why [`VeloBackend::send_under_route`] did not hand the frame over. Each
/// case gives the frame back, so that it drops after the route guard.
enum Refused {
    /// `target` has no route. Nothing was sent.
    NoRoute(Unsent),
    /// The route refused the frame, for the reason in `error`.
    Route {
        error: anyhow::Error,
        unsent: Unsent,
    },
}

/// A reply that [`VeloBackend::try_send_reply_to_worker`] found no route for,
/// while discovery may find its worker. Nothing was sent.
pub(crate) struct ReplyMiss {
    worker_id: WorkerId,
    route: Route,
    unsent: Unsent,
}

/// Wait until the frame is on its send channel.
pub(crate) async fn admitted(outcome: SendOutcome) -> anyhow::Result<()> {
    if let SendOutcome::Pending(admission) = outcome {
        admission.await?;
    }
    Ok(())
}

/// Told when the backend's peer table changes.
///
/// The backend's table is the one every way of learning a peer goes
/// through: `Velo::register_peer`, `Messenger::register_peer`, `_hello`,
/// and discovery when a send names an unknown worker. `VeloBuilder::build`
/// installs one observer that keeps the per-stream transport's own peer
/// table in step, so that no path can fill one table and not the other.
///
/// The backend calls it while it holds the peer's `primary_transport`
/// entry, so that a register and an unregister of one peer reach it in the
/// order they change the route. It must not block, and it must not call
/// back into the backend.
pub(crate) trait PeerTableObserver: Send + Sync {
    /// The peer was added: at least one messenger transport accepted it.
    /// Infallible, because the messenger's registration stands either way;
    /// an observer logs what it could not do.
    fn registered(&self, peer: &PeerInfo);

    /// The peer was dropped. Called for every `unregister_peer`, also for a
    /// peer never registered, so it must be cheap and idempotent.
    fn unregistered(&self, instance_id: InstanceId);
}

/// Stop completed transports if construction fails or is cancelled.
struct StartupTransports {
    transports: HashMap<TransportKey, Arc<dyn Transport>>,
    shutdown: Option<ShutdownState>,
}

impl StartupTransports {
    fn stop(&mut self) -> Result<(), Arc<str>> {
        let Some(shutdown) = self.shutdown.take() else {
            return Ok(());
        };
        // Construction has no caller to drain work for. Use a zero budget.
        stop_transports(&shutdown, &self.transports)
    }

    fn finish(mut self) -> HashMap<TransportKey, Arc<dyn Transport>> {
        self.shutdown = None;
        std::mem::take(&mut self.transports)
    }
}

/// Gate, tear down, and shut down every transport. Both `begin_drain` calls
/// are idempotent, so this is safe after a graceful drain already ran.
///
/// Teardown runs once, so a panicking hook must not skip the hooks after it:
/// a skipped hook would leave its threads and memory for the life of the
/// process. Each hook runs in its own `catch_unwind`; the first panic is
/// returned after all of them have run.
fn stop_transports(
    state: &ShutdownState,
    transports: &HashMap<TransportKey, Arc<dyn Transport>>,
) -> Result<(), Arc<str>> {
    let mut failure = None;
    // Logged here, so every path that runs the hooks reports the same way.
    let mut run = |key: &TransportKey, hook: &dyn Fn()| {
        if let Err(panic) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(hook)) {
            let message = panic
                .downcast_ref::<String>()
                .map(String::as_str)
                .or_else(|| panic.downcast_ref::<&str>().copied())
                .unwrap_or("transport shutdown hook panicked");
            tracing::error!(transport = %key.as_str(), error = message, "Transport teardown failed");
            failure.get_or_insert_with(|| Arc::<str>::from(message));
        }
    };
    state.begin_drain();
    for (key, transport) in transports {
        run(key, &|| transport.begin_drain());
    }
    state.teardown_token().cancel();
    for (key, transport) in transports {
        run(key, &|| transport.shutdown());
    }
    failure.map_or(Ok(()), Err)
}

impl Drop for StartupTransports {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}

/// Removes a peer's entry from `registration_locks` when it drops, unless
/// another registration of that peer still has the lock's `Arc`. A caller
/// that cloned the `Arc` holds a second count, so the entry is never removed
/// under it.
struct IdleLockRemoval<'a> {
    locks: &'a DashMap<InstanceId, Arc<parking_lot::Mutex<()>>>,
    peer: InstanceId,
}

impl Drop for IdleLockRemoval<'_> {
    fn drop(&mut self) {
        self.locks
            .remove_if(&self.peer, |_, lock| Arc::strong_count(lock) == 1);
    }
}

impl VeloBackend {
    /// Create a new backend from a list of transports.
    ///
    /// Each transport is started (bound, listening) and its address is merged
    /// into a composite [`WorkerAddress`]. Returns the backend and the
    /// [`DataStreams`] receivers for inbound messages.
    pub async fn new(
        backend_transports: Vec<Arc<dyn Transport>>,
        observability: Option<Arc<VeloMetrics>>,
    ) -> anyhow::Result<(Self, DataStreams)> {
        let instance_id = InstanceId::new_v4();

        // build worker address
        let mut priorities = Vec::new();
        let mut builder = WorkerAddressBuilder::new();
        let mut transport_metrics = HashMap::new();

        let (adapter, data_streams) = transport::make_channels();
        let shutdown_state = adapter.shutdown_state.clone();
        let mut started = StartupTransports {
            transports: HashMap::new(),
            shutdown: Some(shutdown_state.clone()),
        };

        let runtime = tokio::runtime::Handle::current();

        anyhow::ensure!(
            backend_transports.len() <= MAX_TRANSPORTS,
            "A node can have at most {MAX_TRANSPORTS} transports, not {}",
            backend_transports.len()
        );
        let startup = async {
            for (index, transport) in backend_transports.into_iter().enumerate() {
                let key = transport.key();
                anyhow::ensure!(
                    !started.transports.contains_key(&key),
                    "Duplicate transport key: {key}"
                );
                if let Some(metrics) = observability.as_ref() {
                    let handle = Arc::new(metrics.bind_transport(key.as_str()));
                    transport.set_observability(
                        handle.clone() as Arc<dyn velo_ext::TransportObservability>
                    );
                    transport_metrics.insert(key.clone(), handle);
                }
                // Numbered, so a reply can go back over the transport its
                // request came in on. The bound above keeps the cast exact.
                let origin = TransportOrigin::new(index as u16);
                transport
                    .start(
                        instance_id,
                        adapter.clone().with_origin(origin),
                        runtime.clone(),
                    )
                    .await?;
                started
                    .transports
                    .insert(key.clone(), Arc::clone(&transport));
                builder.merge(&transport.address())?;
                priorities.push(key.clone());
            }
            Ok::<_, anyhow::Error>(builder.build()?)
        }
        .await;
        let address = match startup {
            Ok(address) => address,
            Err(error) => {
                // A hook that panicked may never set up what its `closed`
                // waits on, so wait only after a clean teardown, as
                // `finish_shutdown` does.
                if started.stop().is_ok() {
                    futures::future::join_all(started.transports.values().map(|t| t.closed()))
                        .await;
                }
                return Err(error);
            }
        };

        let transports = started.finish();
        // `priorities` still holds the add order here.
        let by_index: Box<[Arc<dyn Transport>]> = priorities
            .iter()
            .map(|key| Arc::clone(&transports[key]))
            .collect();
        let index_of = priorities
            .iter()
            .enumerate()
            .map(|(index, key)| (key.clone(), TransportOrigin::new(index as u16)))
            .collect();
        let reroutes = match observability {
            Some(_) => (0..by_index.len() * by_index.len())
                .map(|_| OnceLock::new())
                .collect(),
            None => Box::default(),
        };
        Ok((
            Self {
                instance_id,
                address,
                transports,
                by_index,
                index_of,
                transport_metrics,
                priorities: Mutex::new(priorities),
                primary_transport: DashMap::new(),
                registration_locks: DashMap::new(),
                #[cfg(any(test, feature = "test-helpers"))]
                registration_contentions: std::sync::atomic::AtomicUsize::new(0),
                alternative_transports: DashMap::new(),
                workers: DashMap::new(),
                lookup_cancel: shutdown_state.teardown_token().child_token(),
                shutdown_state,
                teardown: OnceLock::new(),
                teardown_outcome: Default::default(),
                runtime,
                observability,
                reroutes,
                peers: DashMap::new(),
                peer_observer: OnceLock::new(),
                advertised: OnceLock::new(),
                capabilities: [choice::ROUTED_FETCH].into_iter().collect(),
                peer_discovery: OnceLock::new(),
                lookup_permits: tokio::sync::Semaphore::new(MAX_CONCURRENT_LOOKUPS),
                lookup_places: tokio::sync::Semaphore::new(
                    MAX_CONCURRENT_LOOKUPS + MAX_PENDING_LOOKUPS,
                ),
                reply_lookup_timeout: OnceLock::new(),
                reply_tasks: OnceLock::new(),
            },
            data_streams,
        ))
    }

    /// The metrics this backend was built with. Borrowed, so a reader on a
    /// per-message path pays for no reference count unless it keeps one.
    pub(crate) fn observability(&self) -> Option<&Arc<VeloMetrics>> {
        self.observability.as_ref()
    }

    /// Returns this backend's unique instance identifier.
    pub fn instance_id(&self) -> InstanceId {
        self.instance_id
    }

    /// Returns a [`PeerInfo`] describing this backend (instance ID + composite address + capabilities).
    pub fn peer_info(&self) -> PeerInfo {
        PeerInfo::new(self.instance_id, self.address.clone())
            .with_capabilities(self.capabilities.clone())
    }

    /// What this node sends to a peer in `_hello`: its complete address.
    ///
    /// [`peer_info`](Self::peer_info) has the messenger transports only. A
    /// `Velo` node also listens for streams on an endpoint of its own, and a
    /// peer that learns the node by `_hello` must get that endpoint too, or
    /// it cannot attach to the node's anchors. `VeloBuilder::build` sets the
    /// complete address; a plain messenger has nothing to add.
    pub(crate) fn advertised_peer_info(&self) -> PeerInfo {
        match self.advertised.get() {
            Some(peer_info) => peer_info.clone(),
            None => self.peer_info(),
        }
    }

    /// Set the address [`advertised_peer_info`](Self::advertised_peer_info)
    /// returns. Once only: a node's address does not change.
    pub(crate) fn set_advertised_peer_info(&self, peer_info: PeerInfo) -> anyhow::Result<()> {
        anyhow::ensure!(
            peer_info.instance_id() == self.instance_id,
            "advertised address belongs to another instance"
        );
        self.advertised
            .set(peer_info)
            .map_err(|_| anyhow::anyhow!("advertised address already set"))
    }

    /// Install the one [`PeerTableObserver`]. Fails if one is installed.
    ///
    /// The observer first hears of every peer already registered: the
    /// transports start before `VeloBuilder::build` can install it, and a
    /// `_hello` can register a peer in between.
    pub(crate) fn set_peer_observer(
        &self,
        observer: Arc<dyn PeerTableObserver>,
    ) -> anyhow::Result<()> {
        self.peer_observer
            .set(Arc::clone(&observer))
            .map_err(|_| anyhow::anyhow!("a peer table observer is already installed"))?;
        // Installed first, so a register from here on tells it, and one that
        // the walk also finds is told twice, which is one register. The walk
        // holds each shard while it calls, so a register or an unregister of
        // that peer comes after it.
        for peer in self.peers.iter() {
            observer.registered(peer.value());
        }
        Ok(())
    }

    /// Returns `true` if the given instance has been registered via [`register_peer`](Self::register_peer).
    pub fn is_registered(&self, instance_id: InstanceId) -> bool {
        self.primary_transport.contains_key(&instance_id)
    }

    /// Fast-path lookup of worker_id -> instance_id from cache.
    ///
    /// Returns `WorkerNotRegistered` if the worker is not in the cache.
    /// Higher layers (Velo, VeloEvents, ActiveMessageClient) should handle
    /// discovery fallback when this returns an error.
    ///
    /// # Example
    /// ```ignore
    /// match backend.try_translate_worker_id(worker_id) {
    ///     Ok(instance_id) => { /* fast path: send immediately */ }
    ///     Err(VeloBackendError::WorkerNotRegistered(_)) => {
    ///         /* slow path: query discovery, then register_peer() */
    ///     }
    /// }
    /// ```
    pub fn try_translate_worker_id(
        &self,
        worker_id: WorkerId,
    ) -> Result<InstanceId, VeloBackendError> {
        self.workers
            .get(&worker_id)
            .map(|entry| *entry)
            .ok_or(VeloBackendError::WorkerNotRegistered(worker_id))
    }

    /// Returns the [`TransportKey`] of the primary transport selected for `target`,
    /// or `None` if the peer has not been registered. For tests.
    #[cfg(any(test, feature = "test-helpers"))]
    #[doc(hidden)]
    pub fn primary_transport_key(&self, target: InstanceId) -> Option<TransportKey> {
        self.primary_transport
            .get(&target)
            .map(|entry| entry.value().primary.key())
    }

    /// Probe the selected transport without changing its priority or fallback.
    pub(crate) async fn check_peer_health(
        &self,
        target: InstanceId,
        timeout: std::time::Duration,
    ) -> Result<(), transport::HealthCheckError> {
        let transport = self
            .primary_transport
            .get(&target)
            .map(|entry| entry.value().primary.clone())
            .ok_or(transport::HealthCheckError::PeerNotRegistered)?;
        transport.check_health(target, timeout).await
    }

    /// Probe `target` over `route`'s transport, with no fallback to another.
    pub(crate) async fn probe_peer(
        &self,
        target: InstanceId,
        route: TransportRoute,
        timeout: std::time::Duration,
    ) -> Result<(), choice::PeerProbeError> {
        let Route::Named(origin) = self.named_route(route)? else {
            unreachable!("named_route returns a named route");
        };
        // The guard drops here: the probe can wait for `timeout`.
        let transport = {
            // No probe runs for a peer that is not registered, so this is a
            // route that cannot be used, as `route_capacity` reports it.
            let peer = self
                .primary_transport
                .get(&target)
                .ok_or(TransportChoiceError::PeerNotRegistered { peer: target })?;
            if !peer.serves(origin) {
                return Err(TransportChoiceError::NotServedByPeer {
                    peer: target,
                    transport: self.key_of(origin),
                }
                .into());
            }
            Arc::clone(&self.by_index[origin_slot(origin)])
        };
        Ok(transport.check_health(target, timeout).await?)
    }

    /// Largest `header + payload` the transport `route` sends on will carry
    /// to `target` in one send, or `None` when that cannot be established.
    ///
    /// `None` covers two cases that are the same answer to a caller: the
    /// transport does not know its own limit, and `target` was never
    /// registered so there is no transport to ask. Either way there is no
    /// capacity to plan against and the caller falls back to its own
    /// conservative budget.
    ///
    /// [`Route::Primary`] reads the peer's primary transport, and a named or
    /// reply route the transport it names.
    pub(crate) fn max_message_size(&self, target: InstanceId, route: Route) -> Option<usize> {
        let origin = match route {
            // Only the origin is read under the route guard, which drops at
            // the end of this statement: a transport can report a failure from
            // `max_message_size`, and a report must not run under the guard.
            // `by_index` holds the primary at `primary_origin`, and needs no
            // reference count.
            Route::Primary | Route::Reply(None) => {
                self.primary_transport.get(&target)?.primary_origin
            }
            // The transport the send will use: no peer lookup, so the named
            // path reads an index. A send to a peer not registered on it
            // fails at the send, not here.
            Route::Named(origin)
            | Route::NamedStaged(origin)
            | Route::Reply(Some(origin))
            | Route::StrictReply(origin) => origin,
        };
        self.by_index
            .get(origin_slot(origin))
            .and_then(|transport| transport.max_message_size(target))
    }

    /// Returns the ordered list of alternative [`TransportKey`]s for `target`,
    /// or `None` if the peer has not been registered.
    #[cfg(test)]
    pub fn alternative_transport_keys(&self, target: InstanceId) -> Option<Vec<TransportKey>> {
        self.alternative_transports
            .get(&target)
            .map(|entry| entry.value().clone())
    }

    /// Send a message to a registered peer via its primary transport.
    ///
    /// Returns [`VeloBackendError::InstanceNotRegistered`] if the peer has not
    /// been registered with [`register_peer`](Self::register_peer).
    ///
    /// The [`SendOutcome`] distinguishes synchronous admission
    /// ([`SendOutcome::Admitted`]) from a saturated channel for the target's
    /// lane 0
    /// ([`SendOutcome::Pending`]), where the frame is queued behind its
    /// predecessors and the contained [`SendAdmission`] reports when it lands.
    #[cfg(test)]
    fn send_message(
        &self,
        target: InstanceId,
        header: Bytes,
        payload: Bytes,
        message_type: MessageType,
        on_error: Arc<dyn TransportErrorHandler>,
    ) -> anyhow::Result<SendOutcome> {
        self.send_message_on_lane(target, 0, header, payload, message_type, on_error)
    }

    /// How many lanes the primary transport to `target` keeps. See
    /// [`Transport::lanes`].
    ///
    /// Returns [`VeloBackendError::InstanceNotRegistered`] if the peer has not
    /// been registered.
    pub fn lanes(&self, target: InstanceId) -> anyhow::Result<std::num::NonZeroU16> {
        // The transport is asked after the route guard drops, as in
        // `max_message_size`.
        let origin = self
            .primary_transport
            .get(&target)
            .map(|peer| peer.primary_origin)
            .ok_or(VeloBackendError::InstanceNotRegistered(target))?;
        Ok(self.by_index[origin_slot(origin)].lanes(target))
    }

    /// The most lanes any installed transport keeps, for a choice made before
    /// the peer is known.
    ///
    /// Asks each transport about this node's own instance, because there is
    /// no peer to name. That is right only while `lanes()` ignores its target,
    /// which every in-tree transport does today; one that answered per peer
    /// would need a peer here.
    pub(crate) fn max_lanes(&self) -> std::num::NonZeroU16 {
        self.transports
            .values()
            .map(|transport| transport.lanes(self.instance_id))
            .max()
            .unwrap_or(std::num::NonZeroU16::MIN)
    }

    /// Send a message to a registered peer on one of its primary transport's
    /// lanes.
    ///
    /// Frames sent on one `(target, lane)` arrive in order, and nothing is
    /// ordered across lanes. So `Message` frames for an ordered handler must
    /// stay on one lane: the messenger's own traffic uses lane 0. See
    /// [`Transport::send_message_on_lane`] for the contract, and
    /// [`send_message`](Self::send_message) for everything else, which is the
    /// same.
    #[cfg(test)]
    pub(crate) fn send_message_on_lane(
        &self,
        target: InstanceId,
        lane: u16,
        header: Bytes,
        payload: Bytes,
        message_type: MessageType,
        on_error: Arc<dyn TransportErrorHandler>,
    ) -> anyhow::Result<SendOutcome> {
        self.send_routed(
            target,
            Route::Primary,
            lane,
            OutboundFrame {
                header,
                payload,
                message_type,
            },
            SendErrorHandler::new(on_error),
        )
    }

    /// Send on the transport `route` picks. Frames on the same lane stay in order.
    /// See [`Transport::send_message_on_lane`] for the admission contract.
    ///
    /// A [`Route::Named`] transport the peer is not registered on fails with
    /// [`TransportChoiceError::NotServedByPeer`]. A [`Route::Reply`]
    /// transport the peer is not registered on falls back to the primary and
    /// is counted, because a reply that could not be sent would leave its
    /// caller waiting with no word of why.
    ///
    /// For the same reason a [`Route::Reply`] frame over its transport's
    /// [`Transport::max_message_size`] fails here with [`ReplyTooLarge`], and
    /// is not offered to the transport. The transport would refuse it through
    /// `on_error`, which cannot tell the caller. The error lets the reply's
    /// sender put a short error reply in its place. A transport that reports
    /// no limit gets every frame, as before.
    ///
    /// A failure reported while the send runs reaches its handler after the
    /// send has dropped the peer's route, before this returns. So a handler
    /// may register a peer, also one whose registration is running. Each
    /// such report runs once. If a handler panics, the reports behind it
    /// still run, and then the first panic propagates.
    pub(crate) fn send_routed(
        &self,
        target: InstanceId,
        route: Route,
        lane: u16,
        frame: OutboundFrame,
        on_error: SendErrorHandler,
    ) -> anyhow::Result<SendOutcome> {
        self.try_send_routed(target, route, lane, frame, on_error)
            .unwrap_or_else(|_unsent| {
                // A named send whose peer was forgotten after `check_served`
                // passed, for example during its `_hello`, still gets the
                // typed error.
                Err(match route {
                    Route::Named(_) | Route::NamedStaged(_) => {
                        anyhow::Error::new(TransportChoiceError::PeerNotRegistered { peer: target })
                    }
                    _ => VeloBackendError::InstanceNotRegistered(target).into(),
                })
            })
    }

    /// [`send_routed`](Self::send_routed), handing the frame back when
    /// `target` has no route. Nothing was sent then, so a caller that can
    /// find the peer again may send it once more. Every other failure is the
    /// inner error.
    ///
    /// Synchronous on purpose: the report hold it runs in must never span an
    /// `.await` (see [`with_report_hold`]).
    fn try_send_routed(
        &self,
        target: InstanceId,
        route: Route,
        lane: u16,
        frame: OutboundFrame,
        on_error: SendErrorHandler,
    ) -> Result<anyhow::Result<SendOutcome>, Unsent> {
        with_report_hold(|| {
            // Copies that outlive the route guard, so the frame and the
            // handler never lose their last reference under it: their drop can
            // run the caller's code. The transport may drop its own copies at
            // once, or panic.
            let header = frame.header.clone();
            let payload = frame.payload.clone();
            let handler = on_error.clone();
            let message_type = frame.message_type;
            let sent = self.send_under_route(target, route, lane, frame, on_error);
            // The route guard is gone. The frame, the copies, a refusal's
            // error and the admission hook below all drop or run after it.
            match sent {
                Ok(Routed { outcome, metrics }) => Ok(Ok(finalize_send_outcome(
                    outcome,
                    SendReport {
                        metrics,
                        on_error: handler,
                        message_type,
                        header,
                        payload,
                    },
                ))),
                Err(Refused::NoRoute(unsent)) => Err(unsent),
                Err(Refused::Route { error, unsent }) => {
                    drop(unsent);
                    Ok(Err(error))
                }
            }
        })
    }

    /// The part of a send that runs under `target`'s route guard: pick the
    /// transport, check the frame, and hand it over.
    ///
    /// The guard stays across the transport's `send_message`, because a
    /// registration that turns routed fetch off takes the route's write entry
    /// to wait for every send that read the old flag. Every caller value is
    /// declared before the guard, so the guard drops first, also on unwind. A
    /// refusal hands the frame back, and nothing here drops a caller value.
    /// The transport runs inside the caller's report hold.
    fn send_under_route(
        &self,
        target: InstanceId,
        route: Route,
        lane: u16,
        frame: OutboundFrame,
        on_error: SendErrorHandler,
    ) -> Result<Routed<'_>, Refused> {
        let OutboundFrame {
            header,
            payload,
            message_type,
        } = frame;
        let Some(entry) = self.primary_transport.get(&target) else {
            return Err(Refused::NoRoute(Unsent {
                frame: OutboundFrame {
                    header,
                    payload,
                    message_type,
                },
                on_error,
            }));
        };
        let refuse = |error: anyhow::Error, header, payload, on_error| {
            Err(Refused::Route {
                error,
                unsent: Unsent {
                    frame: OutboundFrame {
                        header,
                        payload,
                        message_type,
                    },
                    on_error,
                },
            })
        };
        let peer = entry.value();
        let mut rerouted = None;
        let transport: &Arc<dyn Transport> = match route {
            Route::Primary => &peer.primary,
            Route::Named(origin) if peer.serves(origin) => &self.by_index[origin_slot(origin)],
            Route::Named(origin) => {
                let error = TransportChoiceError::NotServedByPeer {
                    peer: target,
                    transport: self.key_of(origin),
                };
                return refuse(error.into(), header, payload, on_error);
            }
            Route::NamedStaged(origin) if peer.serves(origin) && peer.fetches_on_route => {
                &self.by_index[origin_slot(origin)]
            }
            Route::NamedStaged(origin) if !peer.serves(origin) => {
                let error = TransportChoiceError::NotServedByPeer {
                    peer: target,
                    transport: self.key_of(origin),
                };
                return refuse(error.into(), header, payload, on_error);
            }
            Route::NamedStaged(origin) => {
                let error = choice::RoutedFetchRefused {
                    transport: self.key_of(origin),
                };
                return refuse(error.into(), header, payload, on_error);
            }
            Route::Reply(Some(origin)) if peer.serves(origin) => {
                &self.by_index[origin_slot(origin)]
            }
            Route::Reply(Some(origin)) => {
                rerouted = Some(origin);
                &peer.primary
            }
            Route::Reply(None) => &peer.primary,
            Route::StrictReply(origin) if peer.serves(origin) => {
                &self.by_index[origin_slot(origin)]
            }
            Route::StrictReply(origin) => {
                let error = self.unserved_strict_origin(target, origin);
                return refuse(error.into(), header, payload, on_error);
            }
        };
        if matches!(route, Route::Reply(_) | Route::StrictReply(_)) {
            let len = header.len() + payload.len();
            if let Some(capacity) = transport.max_message_size(target)
                && len > capacity
            {
                let error = ReplyTooLarge {
                    transport: transport.key(),
                    len,
                    capacity,
                };
                return refuse(error.into(), header, payload, on_error);
            }
            // Counted once the reply will be sent, so that a reply refused
            // above counts only its error reply.
            if let Some(wanted) = rerouted {
                self.note_reply_reroute(target, wanted, peer.primary_origin);
            }
        }
        let transport_key = transport.key();
        // Only the span below needs this; `finalize_send_outcome` recomputes it
        // from the report's own frame handles.
        #[cfg(feature = "distributed-tracing")]
        let bytes = header.len() + payload.len();
        let metrics = self.transport_metrics.get(&transport_key);
        let error_handler = instrument_transport_error_handler(metrics.cloned(), on_error);

        #[cfg(feature = "distributed-tracing")]
        let outcome = {
            let span = tracing::info_span!(
                "velo.transport.send",
                transport = transport_key.as_str(),
                message_type = message_type_label(message_type),
                bytes
            );
            let _entered = span.enter();
            transport.send_message_on_lane(
                target,
                lane,
                header,
                payload,
                message_type,
                error_handler,
            )
        };

        #[cfg(not(feature = "distributed-tracing"))]
        let outcome = transport.send_message_on_lane(
            target,
            lane,
            header,
            payload,
            message_type,
            error_handler,
        );

        Ok(Routed { outcome, metrics })
    }

    /// Send a reply to a worker, over the transport its request came in on,
    /// and wait for its admission.
    ///
    /// `origin` is the request's [`InboundMessage::origin`]. When the worker
    /// is not registered on that transport, the reply goes over this node's
    /// primary for the worker and `velo_transport_reply_reroutes_total`
    /// counts it. `None` (a request
    /// from an adapter nobody numbered) uses the primary.
    ///
    /// [`try_send_reply_to_worker`](Self::try_send_reply_to_worker), then
    /// [`send_reply_miss`](Self::send_reply_miss) on a miss, in this future.
    /// A handler's reply finishes a miss on a task instead; see
    /// `messenger::handlers::send_reply`.
    pub(crate) async fn send_reply_to_worker(
        &self,
        worker_id: WorkerId,
        origin: Option<TransportOrigin>,
        strict: bool,
        frame: OutboundFrame,
        on_error: SendErrorHandler,
    ) -> anyhow::Result<()> {
        match self.try_send_reply_to_worker(worker_id, origin, strict, frame, on_error) {
            Ok(sent) => admitted(sent?).await,
            // Boxed, so a hit's future does not carry the lookup's state.
            Err(miss) => Box::pin(self.send_reply_miss(miss)).await,
        }
    }

    /// Send a reply to a worker the table holds a route for.
    ///
    /// A table hit sends at once, as a send to a known instance does: no
    /// timer, no task. On a miss, with discovery, the reply comes back unsent
    /// as a [`ReplyMiss`] for [`send_reply_miss`](Self::send_reply_miss). A
    /// route that `unregister_peer` removed after the worker lookup is a miss
    /// too: nothing was sent, so the reply is sent at most once. Without
    /// discovery a miss is the table's error, as it always was.
    pub(crate) fn try_send_reply_to_worker(
        &self,
        worker_id: WorkerId,
        origin: Option<TransportOrigin>,
        strict: bool,
        frame: OutboundFrame,
        on_error: SendErrorHandler,
    ) -> Result<anyhow::Result<SendOutcome>, ReplyMiss> {
        let route = match (strict, origin) {
            (true, Some(origin)) => Route::StrictReply(origin),
            (_, origin) => Route::Reply(origin),
        };
        let (unsent, miss) = match self.try_translate_worker_id(worker_id) {
            Ok(target) => match self.try_send_routed(target, route, 0, frame, on_error) {
                Ok(sent) => return Ok(sent),
                Err(unsent) => (unsent, VeloBackendError::InstanceNotRegistered(target)),
            },
            Err(miss) => (Unsent { frame, on_error }, miss),
        };
        // Without discovery a miss fails as it always has: the caller that
        // owes the reply counts and logs it, and nothing else does.
        if !self.has_peer_discovery() {
            return Ok(Err(miss.into()));
        }
        Err(ReplyMiss {
            worker_id,
            route,
            unsent,
        })
    }

    /// Resolve a reply's worker through discovery, bounded by
    /// [`reply_lookup_timeout`](crate::VeloBuilder::reply_lookup_timeout),
    /// then send the reply and wait for its admission.
    pub(crate) async fn send_reply_miss(&self, miss: ReplyMiss) -> anyhow::Result<()> {
        let bound = self.reply_lookup_timeout();
        // A bound too large to add to the clock leaves the lookup its
        // fallback bound.
        let deadline = tokio::time::Instant::now().checked_add(bound);
        let key = PeerKey::Worker(miss.worker_id);
        let target = self.resolve_peer(key, deadline, LookupFor::Reply).await?;
        let Unsent { frame, on_error } = miss.unsent;
        let outcome = self.send_routed(target, miss.route, 0, frame, on_error)?;
        admitted(outcome).await
    }

    /// The route for this node's transport `key`, to name on sends.
    pub(crate) fn transport_route(
        &self,
        key: &TransportKey,
    ) -> Result<TransportRoute, TransportChoiceError> {
        self.index_of
            .get(key)
            .map(|origin| TransportRoute {
                owner: self.instance_id,
                origin: *origin,
            })
            .ok_or_else(|| TransportChoiceError::NotInstalled {
                transport: key.clone(),
            })
    }

    /// The send route for `route`, if this node made it.
    pub(crate) fn named_route(&self, route: TransportRoute) -> Result<Route, TransportChoiceError> {
        if route.owner != self.instance_id {
            return Err(TransportChoiceError::ForeignRoute { owner: route.owner });
        }
        Ok(Route::Named(route.origin))
    }

    /// Fail now if a named `route` cannot reach `target`: it is not
    /// registered, or not on the route's transport. The caller then learns
    /// it before it takes a response slot. A send that names no transport
    /// passes, and reports a peer that is not registered at the send.
    pub(crate) fn check_served(
        &self,
        target: InstanceId,
        route: Route,
    ) -> Result<(), TransportChoiceError> {
        let Route::Named(origin) = route else {
            return Ok(());
        };
        match self.primary_transport.get(&target) {
            Some(peer) if peer.serves(origin) => Ok(()),
            Some(_) => Err(TransportChoiceError::NotServedByPeer {
                peer: target,
                transport: self.key_of(origin),
            }),
            None => Err(TransportChoiceError::PeerNotRegistered { peer: target }),
        }
    }

    /// Check that a staged named send on `origin` can reach `target` and that
    /// `target` can fetch staged payloads on that route.
    pub(crate) fn check_named_stage(
        &self,
        target: InstanceId,
        origin: TransportOrigin,
        len: usize,
        threshold: usize,
    ) -> Result<(), TransportChoiceError> {
        match self.primary_transport.get(&target) {
            None => Err(TransportChoiceError::PeerNotRegistered { peer: target }),
            Some(peer) if !peer.serves(origin) => Err(TransportChoiceError::NotServedByPeer {
                peer: target,
                transport: self.key_of(origin),
            }),
            Some(peer) if !peer.fetches_on_route => Err(TransportChoiceError::WouldStage {
                transport: self.key_of(origin),
                len,
                threshold,
            }),
            Some(_) => Ok(()),
        }
    }

    /// Pin `target`'s current primary transport as a [`TransportRoute`].
    pub(crate) fn primary_route(
        &self,
        target: InstanceId,
    ) -> Result<TransportRoute, TransportChoiceError> {
        self.primary_transport
            .get(&target)
            .map(|peer| TransportRoute {
                owner: self.instance_id,
                origin: peer.primary_origin,
            })
            .ok_or(TransportChoiceError::PeerNotRegistered { peer: target })
    }

    /// The largest frame `route`'s transport reports it carries to `target`:
    /// [`Transport::max_message_size`]. `Ok(None)` when the transport cannot
    /// say.
    pub(crate) fn route_capacity(
        &self,
        target: InstanceId,
        route: TransportRoute,
    ) -> Result<Option<usize>, TransportChoiceError> {
        let Route::Named(origin) = self.named_route(route)? else {
            unreachable!("named_route returns a named route");
        };
        let transport = {
            let peer = self
                .primary_transport
                .get(&target)
                .ok_or(TransportChoiceError::PeerNotRegistered { peer: target })?;
            if !peer.serves(origin) {
                return Err(TransportChoiceError::NotServedByPeer {
                    peer: target,
                    transport: self.key_of(origin),
                });
            }
            Arc::clone(&self.by_index[origin_slot(origin)])
        };
        Ok(transport.max_message_size(target))
    }

    /// The transport a reply to `worker` takes, given the transport its
    /// request came in on, and that transport's capacity to the worker. When
    /// `strict` is true and `origin` is `Some`, fails if the worker is not
    /// registered on `origin`; otherwise falls back to the primary.
    pub(crate) fn reply_capacity(
        &self,
        worker: WorkerId,
        origin: Option<TransportOrigin>,
        strict: bool,
    ) -> anyhow::Result<(TransportKey, Option<usize>)> {
        let target = self.try_translate_worker_id(worker)?;
        let transport = {
            let peer = self
                .primary_transport
                .get(&target)
                .ok_or(VeloBackendError::InstanceNotRegistered(target))?;
            match origin {
                Some(origin) if peer.serves(origin) => {
                    Arc::clone(&self.by_index[origin_slot(origin)])
                }
                Some(origin) if strict => {
                    return Err(self.unserved_strict_origin(target, origin).into());
                }
                _ => Arc::clone(&peer.primary),
            }
        };
        Ok((transport.key(), transport.max_message_size(target)))
    }

    /// The transports `target` is registered on, primary first and then in
    /// this node's priority order, or `None` when it is not registered.
    pub(crate) fn peer_transports(&self, target: InstanceId) -> Option<Vec<TransportKey>> {
        let served = self.primary_transport.get(&target)?.served;
        Some(
            self.priorities
                .lock()
                .iter()
                .filter(|key| {
                    self.index_of
                        .get(*key)
                        .is_some_and(|origin| choice::serves(served, *origin))
                })
                .cloned()
                .collect(),
        )
    }

    /// This node's transports, in its priority order.
    pub(crate) fn transport_keys(&self) -> Vec<TransportKey> {
        self.priorities.lock().clone()
    }

    /// The key of the transport with this origin.
    pub(crate) fn transport_key(&self, origin: TransportOrigin) -> TransportKey {
        self.key_of(origin)
    }

    fn key_of(&self, origin: TransportOrigin) -> TransportKey {
        self.by_index[origin_slot(origin)].key()
    }

    /// Typed refusal for a strict reply whose arrival `origin` is either not
    /// installed on this node or not served by `peer`.
    fn unserved_strict_origin(
        &self,
        peer: InstanceId,
        origin: TransportOrigin,
    ) -> TransportChoiceError {
        match self.by_index.get(origin_slot(origin)) {
            Some(transport) => TransportChoiceError::NotServedByPeer {
                peer,
                transport: transport.key(),
            },
            None => TransportChoiceError::NotInstalled {
                transport: TransportKey::from(format!("origin:{}", origin.index())),
            },
        }
    }

    /// Count and log a reply that could not go back over its request's
    /// transport.
    #[cold]
    fn note_reply_reroute(
        &self,
        target: InstanceId,
        wanted: TransportOrigin,
        used: TransportOrigin,
    ) {
        // A number that is no transport of this node has no key to report:
        // a transport numbered its own adapter. Not counted, for the same
        // reason.
        if origin_slot(wanted) >= self.by_index.len() {
            tracing::debug!(
                peer = %target,
                origin = wanted.index(),
                used = %self.key_of(used),
                "Reply sent over the primary: the request's origin is no transport of this node"
            );
            return;
        }
        tracing::debug!(
            peer = %target,
            wanted = %self.key_of(wanted),
            used = %self.key_of(used),
            "Reply sent over the primary: the peer is not registered on the request's transport"
        );
        let cell = origin_slot(wanted) * self.by_index.len() + origin_slot(used);
        if let (Some(metrics), Some(counter)) =
            (self.observability.as_ref(), self.reroutes.get(cell))
        {
            counter
                .get_or_init(|| {
                    metrics.reply_reroute_counter(
                        self.key_of(wanted).as_str(),
                        self.key_of(used).as_str(),
                    )
                })
                .inc();
        }
    }

    /// Number of peers currently holding a registration lock entry.
    #[cfg(test)]
    pub(crate) fn registration_locks_len(&self) -> usize {
        self.registration_locks.len()
    }

    /// How many registrations, of any peer, found that peer's registration
    /// lock held and waited for it. A test that checks that a registration
    /// waits reads this first, then waits until it rises.
    #[cfg(any(test, feature = "test-helpers"))]
    pub(crate) fn registration_contentions(&self) -> usize {
        self.registration_contentions
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Register a remote peer with all compatible transports.
    ///
    /// The highest-priority compatible transport becomes the peer's *primary*.
    /// Returns [`VeloBackendError::NoCompatibleTransports`] if no transport
    /// can accept the peer's address.
    pub fn register_peer(&self, peer: PeerInfo) -> Result<(), VeloBackendError> {
        let instance_id = peer.instance_id();
        // The record this registration replaces. A record's bytes can run
        // caller code when they drop, and that code can register this peer.
        // So this record and `peer` drop after the registration lock, also
        // on unwind: this local is declared before the lock, and a parameter
        // drops after every local.
        let mut replaced = None;
        // The last registration of this peer removes the peer's lock entry,
        // also when it unwinds. This local is declared before the lock, so it
        // drops after the turn and after this call's count of the lock.
        let _entry = IdleLockRemoval {
            locks: &self.registration_locks,
            peer: instance_id,
        };
        // Registrations of one peer run one at a time, so the flag a send
        // reads is the one the last registration published (I9). The map's
        // shard guard ends with this statement: never wait for the lock
        // while holding it.
        let lock = Arc::clone(&self.registration_locks.entry(instance_id).or_default());
        let _turn = match lock.try_lock() {
            Some(turn) => turn,
            None => {
                // A contender that found the lock held. The tests wait for
                // this, not for the Arc's count (gotcha 8).
                #[cfg(any(test, feature = "test-helpers"))]
                self.registration_contentions
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                lock.lock()
            }
        };
        self.register_peer_locked(&peer, &mut replaced)
    }

    /// The part of a registration that runs under the peer's registration
    /// lock. It drops no record: `peer` stays the caller's, and the record
    /// this one replaces goes to the caller's `replaced`.
    fn register_peer_locked(
        &self,
        peer: &PeerInfo,
        replaced: &mut Option<PeerInfo>,
    ) -> Result<(), VeloBackendError> {
        let instance_id = peer.instance_id();
        let supports = peer.capabilities().contains(choice::ROUTED_FETCH);
        let found = (!supports).then(|| {
            self.primary_transport
                .get_mut(&instance_id)
                .map(|mut route| std::mem::replace(&mut route.fetches_on_route, false))
        });
        let mut compatible_transports = Vec::new();
        let mut failures = Vec::new();
        for (key, transport) in self.transports.iter() {
            match transport.register(peer.clone()) {
                Ok(()) => compatible_transports.push(key.clone()),
                Err(error) => failures.push((key, error)),
            }
        }
        if compatible_transports.is_empty() {
            if found == Some(Some(true))
                && let Some(mut route) = self.primary_transport.get_mut(&instance_id)
            {
                // Every transport refused the record and kept what it held, so the
                // route found here still sends where it did.
                route.fetches_on_route = true;
            }
            tracing::warn!(peer = %instance_id, ?failures, "No transport could register peer");
            return Err(VeloBackendError::NoCompatibleTransports);
        }

        // sort against the preferred transports
        let sorted_transports = self
            .priorities
            .lock()
            .iter()
            .filter(|key| compatible_transports.contains(key))
            .cloned()
            .collect::<Vec<TransportKey>>();

        assert!(
            !sorted_transports.is_empty(),
            "failed to properly sort compatible transports"
        );

        let primary_transport_key = sorted_transports[0].clone();
        let alternative_transport_keys = sorted_transports[1..].to_vec();
        tracing::debug!(peer = %instance_id, transport = %primary_transport_key, "Registered peer");

        let primary_transport = self.transports.get(&primary_transport_key).unwrap();
        let served = compatible_transports
            .iter()
            .filter_map(|key| self.index_of.get(key))
            .fold(0u32, |bits, origin| bits | (1 << origin.index()));

        // The route's entry orders this against an unregister of the same
        // peer, so the observer's table ends as the route does. No lock of
        // the backend's own: a send's error handler can register a peer.
        // The record this one replaces goes to the caller's slot, which
        // outlives the entry and the registration lock.
        let route = self.primary_transport.entry(instance_id).insert(PeerRoute {
            primary: primary_transport.clone(),
            primary_origin: self.index_of[&primary_transport_key],
            served,
            fetches_on_route: supports,
        });
        *replaced = self.peers.insert(instance_id, peer.clone());
        if let Some(observer) = self.peer_observer.get() {
            observer.registered(peer);
        }
        drop(route);
        self.alternative_transports
            .insert(instance_id, alternative_transport_keys);
        self.workers.insert(instance_id.worker_id(), instance_id);
        Ok(())
    }

    /// Forget a peer that [`register_peer`](Self::register_peer) added.
    ///
    /// Drops the peer's routes, then has every transport drop its state for
    /// the peer and close its connections (see [`Transport::unregister`]).
    /// A send to it then fails with [`VeloBackendError::InstanceNotRegistered`].
    /// Idempotent; other peers are not affected.
    pub fn unregister_peer(&self, instance_id: InstanceId) {
        // Routes first, so a new send fails here and does not reach a
        // transport that is closing the peer's connections. The observer is
        // told under the route's entry, as `register_peer` tells it. The
        // removed record drops last, after every transport forgot the peer:
        // its bytes can run caller code when they drop, and a registration
        // of this peer from there must not lose its state to this call.
        let removed: Option<(InstanceId, PeerInfo)>;
        let route = self.primary_transport.entry(instance_id);
        removed = self.peers.remove(&instance_id);
        if let Some(observer) = self.peer_observer.get() {
            observer.unregistered(instance_id);
        }
        // A vacant entry holds the shard too: drop it here, not at return.
        match route {
            dashmap::Entry::Occupied(route) => drop(route.remove()),
            dashmap::Entry::Vacant(route) => drop(route),
        }
        self.alternative_transports.remove(&instance_id);
        self.workers
            .remove_if(&instance_id.worker_id(), |_, id| *id == instance_id);
        // A transport fails the peer's queued sends here and runs their
        // error handlers, so it runs under no entry.
        // Every transport, not only the routes: a re-registration that one
        // transport refused leaves that transport out of the routes, but it
        // can still hold the peer from before.
        for transport in self.transports.values() {
            transport.unregister(instance_id);
        }
        tracing::debug!(peer = %instance_id, "Unregistered peer");
        drop(removed);
    }

    /// `unregister_peer` stopped after its first step: the route is gone and
    /// the worker entry is not.
    #[cfg(test)]
    pub(crate) fn drop_route(&self, instance_id: InstanceId) {
        self.primary_transport.remove(&instance_id);
    }

    /// Get the available transports.
    #[cfg(test)]
    pub fn available_transports(&self) -> Vec<TransportKey> {
        self.transports.keys().cloned().collect()
    }

    /// Set the order in which `register_peer` picks a peer's primary
    /// transport. Every available transport must occur exactly once.
    ///
    /// Test-only: the library keeps the order the transports were added in.
    #[cfg(test)]
    pub(crate) fn set_transport_priority(&self, priorities: Vec<TransportKey>) {
        let mut available = self.available_transports();
        let mut given = priorities.clone();
        available.sort_by(|a, b| a.as_str().cmp(b.as_str()));
        given.sort_by(|a, b| a.as_str().cmp(b.as_str()));
        assert_eq!(
            given, available,
            "a priority list names each available transport once"
        );
        *self.priorities.lock() = priorities;
    }

    /// Get the shared shutdown state.
    pub fn shutdown_state(&self) -> &ShutdownState {
        &self.shutdown_state
    }

    /// Begin Phase 1 (Gate) of graceful shutdown: flip the shared drain flag
    /// and notify each transport via `begin_drain()`.
    ///
    /// Listeners then reject new `Message` frames with ShuttingDown
    /// correlation replies while responses, acks, and events keep flowing.
    /// Idempotent. Phase 2 is [`drain`](Self::drain)'s job, and phases 3–4
    /// are [`finish_shutdown`](Self::finish_shutdown)'s; calling this alone
    /// leaves the instance serving in-flight work indefinitely.
    pub fn begin_drain(&self) {
        self.shutdown_state.begin_drain();
        for transport in self.transports.values() {
            transport.begin_drain();
        }
    }

    /// Request transport cleanup without waiting for native thread joins.
    pub(crate) fn shutdown_now(&self) {
        // The worker starts immediately; polling the completion is not required.
        drop(self.request_teardown());
    }

    /// The error of a teardown that has already run and failed. Teardown runs
    /// once, so the failure is final.
    ///
    /// Reads the result the teardown wrote, not the completion: `Shared::peek`
    /// sees only a result some waiter already took, and polling a clone can
    /// say "not yet" for a finished teardown when the task has spent its
    /// cooperative budget. Either way a retry would drain again.
    pub(crate) fn teardown_failure(&self) -> Option<Arc<str>> {
        self.teardown_outcome.get()?.clone().err()
    }

    /// Whether this backend has started its own teardown. Not the shared
    /// teardown token, which an out-of-tree transport may cancel itself.
    pub(crate) fn teardown_requested(&self) -> bool {
        self.teardown.get().is_some()
    }

    pub(crate) fn request_teardown(&self) -> teardown::Completion {
        self.shutdown_state.begin_drain();
        // Here, not on the teardown worker: no lookup starts to register a
        // peer once this has returned, whatever the transports' hooks then
        // do. One already inside `register_peer` finishes it, then takes the
        // peer out again and fails: the route and the observer's
        // `registered` can be seen until then.
        self.lookup_cancel.cancel();
        self.teardown
            .get_or_init(|| {
                teardown::start(
                    self.shutdown_state.clone(),
                    self.transports.clone(),
                    self.runtime.clone(),
                    Arc::clone(&self.teardown_outcome),
                )
            })
            .clone()
    }

    /// Perform a graceful 4-phase shutdown.
    ///
    /// 1. **Gate**: Flip the draining flag and notify each transport via `begin_drain()`.
    /// 2. **Drain**: Wait for all in-flight requests to complete (per `policy`).
    /// 3. **Teardown**: Cancel the teardown token and call `shutdown()` on each transport.
    /// 4. **Close**: Await each transport's `closed()`, so what it wrote reaches the peer
    ///    before this returns.
    ///
    /// # Panics
    ///
    /// Panics if a transport's shutdown hook panicked. The other hooks still
    /// ran, but shutdown cannot report the instance as stopped. A later call
    /// panics at once, without draining again.
    ///
    /// Test-only: `Velo::shutdown` runs these phases itself, to join the mux
    /// senders between drain and teardown.
    #[cfg(test)]
    pub async fn graceful_shutdown(&self, policy: ShutdownPolicy) {
        // A failed teardown is final: draining again would only spend the
        // caller's budget against torn-down transports.
        if let Some(error) = self.teardown_failure() {
            panic!("transport teardown failed: {error}");
        }
        self.drain(policy).await;
        self.finish_shutdown().await;
    }

    /// Gate and drain while transports still serve accepted work.
    pub(crate) async fn drain(&self, policy: ShutdownPolicy) {
        // Phase 1: Gate
        self.begin_drain();

        // Phase 2: Drain
        match policy {
            ShutdownPolicy::WaitForever => {
                self.shutdown_state.wait_for_drain().await;
            }
            ShutdownPolicy::Timeout(duration) => {
                let _ = tokio::time::timeout(duration, self.shutdown_state.wait_for_drain()).await;
            }
        }
    }

    /// Tear down after services that send through these transports have stopped.
    pub(crate) async fn finish_shutdown(&self) {
        // Phase 3: All callers wait for the same hooks before inspecting close.
        if let Err(error) = self.request_teardown().await {
            // Returning success would let Velo report RDMA memory as released.
            panic!("transport teardown failed: {error}");
        }

        // Phase 4: Wait for each transport's close to finish on the wire, so a
        // process that exits right after this returns does not discard frames
        // a transport keeps in user space (QUIC). Each transport bounds its
        // own wait; the default returns at once.
        futures::future::join_all(self.transports.values().map(|t| t.closed())).await;
    }
}

pub(crate) fn message_type_label(message_type: MessageType) -> &'static str {
    match message_type {
        MessageType::Message => "message",
        MessageType::Response => "response",
        MessageType::Ack => "ack",
        MessageType::Event => "event",
        MessageType::ShuttingDown => "shutting_down",
    }
}

/// The error handler of a send's caller, made to wait while a send on this
/// thread holds a peer's route guard. Build one per handler, not per send: a
/// send clones it.
///
/// A send runs under its peer's `primary_transport` entry, and a transport
/// can report a failure while that send runs: from `send_message`, from
/// `max_message_size`, or from an admission hook it resolves there. That can
/// be another send's failure: TCP fails a dead connection's queued frames when
/// a send reaps it. A handler can register a peer, and a registration needs
/// the route's shard. So a failure reported on a thread inside
/// [`with_report_hold`] waits there, and runs once the send has dropped its
/// guard. A failure reported anywhere else runs at once.
#[derive(Clone)]
pub(crate) struct SendErrorHandler(Arc<dyn TransportErrorHandler>);

impl SendErrorHandler {
    pub(crate) fn new(handler: Arc<dyn TransportErrorHandler>) -> Self {
        Self(Arc::new(HeldErrorHandler { inner: handler }))
    }
}

/// The handler inside a [`SendErrorHandler`].
struct HeldErrorHandler {
    inner: Arc<dyn TransportErrorHandler>,
}

impl TransportErrorHandler for HeldErrorHandler {
    fn on_error(&self, header: Bytes, payload: Bytes, error: String) {
        let held = HOLD.get();
        if held.is_null() {
            self.inner.on_error(header, payload, error);
            return;
        }
        let report = HeldReport {
            handler: Arc::clone(&self.inner),
            header,
            payload,
            error,
        };
        // SAFETY: `held` points at the list on the stack of the outermost
        // `with_report_hold` running on this thread. The push relies on three
        // rules, which `with_report_hold` keeps:
        // 1. The list outlives the pointer. The pointer is set only while the
        //    list lives, and is cleared once `catch_unwind` returns, which it
        //    does on a panic too, before the list is read, moved or dropped.
        // 2. Only this thread reads the pointer: `HOLD` is thread-local, and
        //    the list does not move while the pointer is set.
        // 3. No other reference to the list is alive. `with_report_hold` does
        //    not touch the list while the pointer is set, and an inner hold
        //    only reads the pointer. This push runs no code that could reach
        //    the list again: it moves owned values into it, and only a third
        //    report grows the overflow `Vec`, which calls the allocator.
        unsafe { (*held).push(report) };
    }
}

struct InstrumentedTransportErrorHandler {
    metrics: Arc<crate::observability::TransportMetricsHandle>,
    inner: Arc<dyn TransportErrorHandler>,
}

impl TransportErrorHandler for InstrumentedTransportErrorHandler {
    fn on_error(&self, header: Bytes, payload: Bytes, error: String) {
        self.metrics.record_rejection(TransportRejection::SendError);
        self.inner.on_error(header, payload, error);
    }
}

/// The handler a send gives its transport. It counts each failure the
/// transport reports, also one whose caller's handler waits for the send. A
/// failed admission is counted by `finalize_send_outcome` instead.
fn instrument_transport_error_handler(
    metrics: Option<Arc<crate::observability::TransportMetricsHandle>>,
    inner: SendErrorHandler,
) -> Arc<dyn TransportErrorHandler> {
    match metrics {
        Some(metrics) => Arc::new(InstrumentedTransportErrorHandler {
            metrics,
            inner: inner.0,
        }),
        None => inner.0,
    }
}

/// A failure reported inside [`with_report_hold`], and the handler it is for.
struct HeldReport {
    handler: Arc<dyn TransportErrorHandler>,
    header: Bytes,
    payload: Bytes,
    error: String,
}

/// The failures reported during one outermost send, in the order they were
/// reported. Two fit in place, so a send that reports its own frame and an
/// earlier one allocates nothing. A third and later ones go to `overflow`,
/// which allocates at the third and grows the way a `Vec` does after that.
struct HeldReports {
    inline: [Option<HeldReport>; 2],
    overflow: Vec<HeldReport>,
}

impl HeldReports {
    fn new() -> Self {
        Self {
            inline: [None, None],
            overflow: Vec::new(),
        }
    }

    /// Keep `report`. The inline slots fill first and are not emptied while
    /// reports are kept, so the order of the reports is the order of the
    /// calls.
    fn push(&mut self, report: HeldReport) {
        match self.inline.iter_mut().find(|slot| slot.is_none()) {
            Some(slot) => *slot = Some(report),
            None => self.overflow.push(report),
        }
    }

    /// True when no report was kept: the first inline slot fills first.
    fn is_empty(&self) -> bool {
        self.inline[0].is_none()
    }

    /// Run each report once, in order, each in its own `catch_unwind`, so a
    /// handler that panics does not lose the reports behind it: a lost report
    /// can leave its caller waiting for a response. Returns the first panic.
    /// Only one panic can propagate, so a later one is logged and dropped.
    ///
    /// Out of line, because most sends carry no report. Inlined into the
    /// send, this loop costs an admitted send 6 instructions.
    #[cold]
    #[inline(never)]
    fn deliver(self) -> Option<Box<dyn std::any::Any + Send>> {
        let Self { inline, overflow } = self;
        let mut first = None;
        for report in inline.into_iter().flatten().chain(overflow) {
            let HeldReport {
                handler,
                header,
                payload,
                error,
            } = report;
            // The handler stays outside the call, because this can be its
            // last reference. A handler that panics must not drop while its
            // thread unwinds: a drop that panics there aborts the process.
            let ran = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                handler.on_error(header, payload, error)
            }));
            // Its drop is caught on its own. The call's panic comes first.
            let dropped =
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || drop(handler)));
            for panic in [ran.err(), dropped.err()].into_iter().flatten() {
                match first {
                    None => first = Some(panic),
                    Some(_) => discard_panic(panic),
                }
            }
        }
        first
    }
}

/// Log and drop a send error handler's panic that cannot propagate, because
/// an earlier panic does. No panic leaves this function, so the reports behind
/// this one still run and the earlier panic still propagates.
#[cold]
fn discard_panic(panic: Box<dyn std::any::Any + Send>) {
    contain_panic(|| {
        tracing::error!(
            error = panic_message(&*panic),
            "A send error handler panicked after an earlier panic; this one is dropped"
        )
    });
    drop_panic(panic);
}

/// Run `f`, and drop a panic that it raises. No panic leaves this function.
/// For a log line on a path that must not unwind: the line runs a subscriber,
/// which is the application's code and can panic.
#[cold]
pub(crate) fn contain_panic(f: impl FnOnce()) {
    if let Err(panic) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(f)) {
        drop_panic(panic);
    }
}

/// Drop a caught panic's payload. No panic leaves this function: a payload's
/// drop can panic, so it runs in `catch_unwind`. That panic's own payload is
/// leaked, because its drop could panic as well.
#[cold]
pub(crate) fn drop_panic(panic: Box<dyn std::any::Any + Send>) {
    let dropped = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || drop(panic)));
    if let Err(second) = dropped {
        std::mem::forget(second);
    }
}

/// The text of a panic's payload, for a log line.
pub(crate) fn panic_message(panic: &(dyn std::any::Any + Send)) -> &str {
    panic
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| panic.downcast_ref::<&str>().copied())
        .unwrap_or("non-string panic payload")
}

thread_local! {
    /// The report list of the outermost send running on this thread, or null.
    /// A raw pointer in a `Cell` has no destructor, so the slot stays usable
    /// while the thread's other thread-locals are torn down at its exit: a
    /// send from one of their destructors still holds its reports.
    static HOLD: std::cell::Cell<*mut HeldReports> =
        const { std::cell::Cell::new(std::ptr::null_mut()) };
}

/// Run `f`, a send that takes a route guard, and deliver each failure
/// reported on this thread during `f` after `f` returns, when no guard of the
/// send is held. Inside another send's hold, `f`'s reports join that hold's
/// list, and that hold delivers them.
///
/// Each report runs exactly once, also when `f` or a handler panics: `f` runs
/// in `catch_unwind`, every report is delivered, and then the first panic
/// propagates, `f`'s before a handler's.
///
/// The hold must never span an `.await`, so `f` and every caller of this are
/// synchronous. The list lives on this stack frame and the pointer to it in
/// this thread's slot; a task that moved to another thread at an `.await`
/// would leave both behind.
fn with_report_hold<R>(f: impl FnOnce() -> R) -> R {
    if !HOLD.get().is_null() {
        return f();
    }
    let mut held = HeldReports::new();
    HOLD.set(&mut held);
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(f));
    // Cleared before the list is read, so a handler that sends opens a hold
    // of its own.
    HOLD.set(std::ptr::null_mut());
    // Most sends report nothing; they skip the delivery loop.
    let handler_panic = if held.is_empty() {
        None
    } else {
        held.deliver()
    };
    let value = match result {
        Ok(value) => value,
        Err(send_panic) => {
            if let Some(panic) = handler_panic {
                discard_panic(panic);
            }
            std::panic::resume_unwind(send_panic);
        }
    };
    if let Some(panic) = handler_panic {
        std::panic::resume_unwind(panic);
    }
    value
}

/// One frame to send: what [`VeloBackend::send_routed`] hands the transport.
pub(crate) struct OutboundFrame {
    pub(crate) header: Bytes,
    pub(crate) payload: Bytes,
    pub(crate) message_type: MessageType,
}

/// `origin`'s slot in `VeloBackend::by_index`.
#[inline]
fn origin_slot(origin: TransportOrigin) -> usize {
    usize::from(origin.index())
}

/// What [`finalize_send_outcome`] needs to close the loop on one send.
///
/// The frame handles are `Bytes` clones taken before the route guard: two
/// reference counts, so that the frame's last reference never drops under
/// the guard, and an admission that fails can still hand the original frame
/// to `on_error` the way a wire failure does.
struct SendReport<'a> {
    metrics: Option<&'a Arc<crate::observability::TransportMetricsHandle>>,
    on_error: SendErrorHandler,
    message_type: MessageType,
    header: Bytes,
    payload: Bytes,
}

/// Attach the backend's bookkeeping to a transport's [`SendOutcome`]. Runs
/// after the send's route guard drops.
///
/// The outbound-frame metric must count frames that reached the send channel,
/// not frames that were offered, so:
///
/// - [`SendOutcome::Admitted`] records immediately — the frame is on the
///   channel by the time the transport returned.
/// - [`SendOutcome::Pending`] records from a completion hook, and only if the
///   admission resolves `Ok`. A hook rather than a wrapper future because
///   fire-and-forget senders drop the admission unpolled; the frame is still
///   delivered, so the metric still has to fire. An admission that resolved
///   before the hook is added runs it here, at once.
///
/// A failed admission is a frame that never reached the wire, which is what
/// `on_error` reports, so it goes to the caller's handler. It is counted as a
/// rejection here, once: the handler the transport was given counts only the
/// failures the transport reports itself.
fn finalize_send_outcome(outcome: SendOutcome, report: SendReport<'_>) -> SendOutcome {
    let SendReport {
        metrics,
        on_error,
        message_type,
        header,
        payload,
    } = report;
    let label = message_type_label(message_type);
    let bytes = header.len() + payload.len();

    match outcome {
        SendOutcome::Admitted => {
            if let Some(metrics) = metrics {
                metrics.record_frame(Direction::Outbound, label, bytes);
            }
            SendOutcome::Admitted
        }
        SendOutcome::Pending(admission) => {
            let metrics = metrics.cloned();
            SendOutcome::Pending(admission.on_resolved(move |result| match result {
                Ok(()) => {
                    if let Some(metrics) = metrics {
                        metrics.record_frame(Direction::Outbound, label, bytes);
                    }
                }
                Err(error) => {
                    if let Some(metrics) = metrics {
                        metrics.record_rejection(TransportRejection::SendError);
                    }
                    on_error
                        .0
                        .on_error(header, payload, format!("Send not admitted: {error}"));
                }
            }))
        }
    }
}

#[cfg(test)]
mod tests;
