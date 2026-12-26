// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! The UCX messenger [`Transport`].
//!
//! Connection model: there is no listener. `address()` publishes the local
//! `ucp_worker`'s packed address (plus negotiation fields) through discovery;
//! `register()` validates and stores the peer's blob; the endpoint itself is
//! created lazily on the progress thread at first send (`ucp_ep_create` from
//! the blob — UCX's address-based wireup needs no in-band handshake from us).
//!
//! Send path: `send_message` performs the pre-wire checks, then admits the
//! frame through a per-peer [`AdmissionGate`] into the progress thread's ring
//! — the gate provides the per-target ordering the trait contract requires,
//! and the single FIFO ring behind all gates cannot reorder what the gates
//! admitted. Frames are posted as UCX Active Messages with
//! `UCP_AM_SEND_FLAG_EAGER` pinned (velo caps AM size and routes bulk through
//! `velo::rendezvous` instead of UCX's rendezvous).

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use anyhow::Result;
use bytes::Bytes;
use dashmap::DashMap;
use futures::future::BoxFuture;
use tracing::{debug, info, warn};

use crate::transports::transport::{
    AdmissionError, AdmissionGate, HealthCheckError, SendOutcome, ShutdownState, TransportError,
    TransportErrorHandler,
};
use velo_ext::{
    InstanceId, MessageType, PeerInfo, Transport, TransportAdapter, TransportKey, WorkerAddress,
};

use super::address::{AM_ID_BASE, BLOB_VERSION, UcxEndpoint};
use super::ring::{CommandReceiver, CommandSender, command_ring};
use super::rma::{RdmaEndpoint, RmaState};
use super::worker::{
    Cmd, Doorbell, SendTask, StartupOut, StartupSlot, WorkerArgs, WorkerShared, worker_main,
};
use crate::transports::peer_state;

/// Hard ceiling on `eager_max`, matching the TCP codec's frame cap.
const MAX_EAGER: u32 = 16 * 1024 * 1024;

/// Tuning for the UCX transport.
#[derive(Debug, Clone)]
pub struct UcxConfig {
    /// Largest `header + payload` this side accepts in one AM send, bytes.
    /// The effective per-peer limit is `min(local, remote)`. Default 1 MiB;
    /// payloads above the messenger's large-payload threshold ride
    /// `velo::rendezvous` rather than the AM path.
    pub eager_max: u32,
    /// How long the progress thread keeps spinning after its last activity
    /// before arming the wakeup fd and parking. Parked wakeups cost ~1-3 µs
    /// (`ucp_worker_signal`) plus platform idle-exit latency; the spin window
    /// makes loaded submission a plain ring push. Default 20 µs.
    pub spin_us: u64,
    /// Capacity of the command ring between senders and the progress thread.
    /// Also bounds each peer's queued and outstanding sends. Admission waits
    /// for UCX completion when a peer exhausts its send permits.
    pub channel_capacity: usize,
    /// Override for `UCX_TLS` (e.g. `"rc_verbs,ud_verbs,self"` or `"tcp"`),
    /// applied only when the environment does not already set it. Note an
    /// RC-only list cannot wire up — UCX needs a `ud`-class transport alongside
    /// RC for wireup/keepalive.
    ///
    /// UCX answers a list that names only unavailable transports by falling
    /// back, with no error. A deployment can then believe it is on RDMA and
    /// not be. Check the lane as `docs/src/guides/ucx-rdma.md` ("Verify the
    /// lane") describes.
    pub tls: Option<String>,
    /// Override for `UCX_NET_DEVICES` (e.g. `"mlx5_0:1"`), applied only when
    /// the environment does not already set it.
    pub net_devices: Option<String>,
    /// Close an endpoint nothing has used for this long. `None` (the default)
    /// never closes one.
    ///
    /// See [`UcxTransportBuilder::ep_idle_timeout`] for what "used" counts as
    /// and what the next use pays.
    pub ep_idle_timeout: Option<Duration>,
    /// Wire an endpoint up at [`Transport::register`] instead of at first use.
    ///
    /// See [`UcxTransportBuilder::eager_endpoints`]. Default `false`.
    pub eager_endpoints: bool,
}

/// Floor on [`UcxConfig::ep_idle_timeout`].
///
/// Sized to **dominate our own endpoint wireup**. It does not have to cover
/// the peer's: until the peer's first frame arrives, the endpoint is still
/// being set up and the reaper does not count idle time against it (up to a
/// bound; see `worker::EP_SETUP_BOUND`). Under load the peer's `ucp_ep_create`
/// took 630-1250 ms, more than this floor, and before that rule a reaper at the
/// floor closed endpoints whose peer had not yet answered. A send posted on an
/// endpoint we own
/// holds that endpoint open at any timeout, so a short timeout cancels none of
/// those sends. (Replies posted on the endpoint UCX hands the receive callback
/// are not counted.) What a short timeout does is close endpoints between
/// ordinary uses, and each close makes the next use pay wireup again and costs
/// the peer its next Messages and pings to us, if it sends any before keepalive
/// fails its endpoint (see [`UcxTransportBuilder::ep_idle_timeout`]). The first
/// RDMA GET on a fresh two-process pair over CX-7 InfiniBand (`rc_verbs`) took
/// ~14 ms, wireup included, and wireup over the tcp lane in CI takes upwards of
/// 10 ms, so half a second is roughly thirty-five times the 14 ms. In the
/// in-process test harness over tcp on a GB200 node, with several UCX workers
/// per process, one `ucp_ep_create` call took 110-150 ms, and 630 ms at the
/// median across 31 creates in one process; the cause is not isolated. In that
/// harness a fresh pair's first frame took 360-420 ms to arrive with the node's
/// CPUs oversubscribed.
///
/// It is a builder-level ergonomic guard, not an invariant of the reaper: a test
/// constructing a [`UcxConfig`] directly can go below it deliberately.
const MIN_EP_IDLE_TIMEOUT: Duration = Duration::from_millis(500);

impl Default for UcxConfig {
    fn default() -> Self {
        Self {
            eager_max: 1 << 20,
            spin_us: 20,
            channel_capacity: 1024,
            tls: None,
            net_devices: None,
            ep_idle_timeout: None,
            eager_endpoints: false,
        }
    }
}

/// Per-peer connection state: the admission gate in front of the shared ring.
///
/// One gate per peer preserves per-target FIFO admission; all gates feed the
/// same ring, whose single consumer (the progress thread) preserves what the
/// gates admitted. An epoch is retired when the peer's endpoint fails.
#[derive(Clone)]
struct ConnHandle {
    admission: Arc<Mutex<()>>,
    gate: AdmissionGate<SendTask>,
    _lifetime: Arc<tokio_util::sync::DropGuard>,
}

/// UCX messenger transport. See the module docs for the model.
pub struct UcxTransport {
    key: TransportKey,
    config: UcxConfig,
    incarnation: u64,

    ring_tx: CommandSender,
    ring_rx: Mutex<Option<CommandReceiver>>,
    shared: Arc<WorkerShared>,

    /// Populated at `start()`; `address()` before start returns an empty map.
    local_address: OnceLock<WorkerAddress>,
    startup: StartupSlot,

    connections: Arc<DashMap<InstanceId, ConnHandle>>,
    runtime: OnceLock<tokio::runtime::Handle>,
    shutdown_state: OnceLock<ShutdownState>,
    join: Mutex<Option<std::thread::JoinHandle<()>>>,
    ping_token: AtomicU64,
    /// Submit-side RMA bookkeeping, shared with every [`RdmaEndpoint`] handed
    /// out by [`UcxTransport::rdma_endpoint`].
    rma: Arc<RmaState>,
    /// Leave UCX's software RMA emulation on. Off unless a test asked for it
    /// with [`UcxTransportBuilder::allow_software_rma`]; see that method.
    software_rma: bool,
}

impl UcxTransport {
    fn new(key: TransportKey, config: UcxConfig) -> Self {
        let (ring_tx, ring_rx) = command_ring(config.channel_capacity);
        // Never zero: the receiver's sighting slots use zero for "empty".
        let incarnation = (uuid::Uuid::new_v4().as_u128() as u64).max(1);
        let shared = Arc::new(WorkerShared {
            ring_tx: ring_tx.clone(),
            doorbell: Arc::new(Doorbell::new()),
            peers: Arc::new(DashMap::new()),
            pending_pings: Arc::new(DashMap::new()),
            failed_peers: Arc::new(DashMap::new()),
            no_native_get: Arc::new(DashMap::new()),
            inflight_ops: Arc::new(Default::default()),
            shutdown_requested: Arc::new(Default::default()),
            reg_epoch: Arc::new(Default::default()),
            live_regions: Arc::new(Default::default()),
            live_rkeys: Arc::new(Default::default()),
            eps_open: Arc::new(Default::default()),
            eps_closed_idle: Arc::new(Default::default()),
            eps_stamped_inbound: Arc::new(Default::default()),
            eps_inbound_unmatched: Arc::new(Default::default()),
            senders: Arc::new(super::worker::SenderSightings::new()),
            incarnation,
            metrics: OnceLock::new(),
            reaper_clock: Default::default(),
            #[cfg(test)]
            track_inbound: std::sync::atomic::AtomicBool::new(false),
            #[cfg(test)]
            last_inbound: Default::default(),
            #[cfg(test)]
            eps_reaped_while_active: AtomicU64::new(0),
            #[cfg(test)]
            ep_create_delay_ms: AtomicU64::new(0),
            #[cfg(test)]
            progress_stall_ms: AtomicU64::new(0),
            #[cfg(test)]
            pre_progress_hold: std::sync::atomic::AtomicBool::new(false),
            #[cfg(test)]
            pre_progress_held: std::sync::atomic::AtomicBool::new(false),
            #[cfg(test)]
            post_progress_stall_ms: AtomicU64::new(0),
            #[cfg(test)]
            passes: AtomicU64::new(0),
            #[cfg(test)]
            ep_setup_bound_ms: AtomicU64::new(super::worker::EP_SETUP_BOUND.as_millis() as u64),
            #[cfg(test)]
            cmds_handled: AtomicU64::new(0),
            #[cfg(test)]
            progress_hold: std::sync::atomic::AtomicBool::new(false),
            #[cfg(test)]
            progress_held: std::sync::atomic::AtomicBool::new(false),
            #[cfg(test)]
            map_replies_delivered: AtomicU64::new(0),
            #[cfg(test)]
            progress_passes: AtomicU64::new(0),
            #[cfg(test)]
            teardown_log: parking_lot::Mutex::new(Vec::new()),
            #[cfg(test)]
            fail_unmaps: std::sync::atomic::AtomicBool::new(false),
            #[cfg(test)]
            rkey_counts: Arc::new(Default::default()),
        });
        Self {
            key,
            config,
            incarnation,
            ring_tx,
            ring_rx: Mutex::new(Some(ring_rx)),
            shared,
            local_address: OnceLock::new(),
            startup: OnceLock::new(),
            connections: Arc::new(DashMap::new()),
            runtime: OnceLock::new(),
            shutdown_state: OnceLock::new(),
            join: Mutex::new(None),
            ping_token: AtomicU64::new(1),
            rma: Arc::new(RmaState::new()),
            software_rma: false,
        }
    }

    /// Handle for the RMA operations this transport's progress thread can
    /// perform (`velo::rendezvous`'s GET fast path consumes it).
    ///
    /// Valid only after [`Transport::start`] has resolved; before that every
    /// method on it answers `RmaError::NotStarted`.
    // Consumed by `rendezvous::rdma::UcxBackend`, which the builder wires up
    // after `start()` has resolved.
    pub(crate) fn rdma_endpoint(&self) -> RdmaEndpoint {
        RdmaEndpoint::new(Arc::clone(&self.shared), Arc::clone(&self.rma))
    }

    /// Regions the progress thread currently holds mapped.
    ///
    /// The authoritative count, maintained by the progress thread itself, and
    /// the one thing that can prove a registration was really released rather
    /// than merely forgotten by a bookkeeping layer above. `rendezvous::rdma`
    /// asserts on it, since it cannot reach `shared` directly.
    ///
    /// A test and diagnostics accessor: nothing on a production path reads it,
    /// which is why it carries an explicit allow rather than being deleted.
    #[allow(dead_code)]
    pub(crate) fn live_regions(&self) -> usize {
        self.shared.live_regions.load(Ordering::SeqCst)
    }

    /// The end-of-teardown steps the progress thread has logged, in order.
    /// For `rendezvous::rdma`'s tests, which cannot reach `shared`.
    #[cfg(test)]
    pub(crate) fn teardown_log(&self) -> Vec<super::worker::TeardownStep> {
        self.shared.teardown_log.lock().clone()
    }

    /// Endpoints open now. For tests outside this module, which cannot
    /// reach `shared`.
    #[cfg(test)]
    pub(crate) fn eps_open(&self) -> usize {
        self.shared.eps_open.load(Ordering::SeqCst)
    }

    /// Endpoints the idle reaper has closed.
    #[cfg(test)]
    pub(crate) fn eps_closed_idle(&self) -> u64 {
        self.shared.eps_closed_idle.load(Ordering::SeqCst)
    }

    /// Remote keys the progress thread has unpacked and destroyed, in all.
    #[cfg(test)]
    pub(crate) fn rkey_counts(&self) -> (u64, u64) {
        let counts = &self.shared.rkey_counts;
        (
            counts.unpacked.load(Ordering::SeqCst),
            counts.destroyed.load(Ordering::SeqCst),
        )
    }

    /// Age endpoints only when the test moves the reaper clock, and count a
    /// new endpoint as set up at once. A test whose peer never sends to this
    /// node would otherwise wait out the setup bound first.
    #[cfg(test)]
    pub(crate) fn freeze_reaper_clock(&self) {
        self.shared.ep_setup_bound_ms.store(0, Ordering::Relaxed);
        self.shared.reaper_clock.manual().freeze();
    }

    /// Wait for two passes of the progress thread, move the reaper clock
    /// forward by `by`, then wait for two more passes: one may have read the
    /// clock before it moved.
    ///
    /// The first wait is for the pass under way. A GET answers its caller
    /// inside `ucp_worker_progress`, and the pass stamps its endpoint later,
    /// with the clock it reads after that call. A clock moved in between
    /// stamps the GET at the moved time, and the endpoint never looks idle
    /// (`a_get_is_stamped_before_the_test_moves_the_reaper_clock`).
    #[cfg(test)]
    pub(crate) async fn advance_reaper_clock(&self, by: Duration) {
        self.two_more_passes().await;
        self.shared.reaper_clock.manual().advance(by);
        self.two_more_passes().await;
    }

    /// Wait until the progress thread has ended two passes after this call.
    #[cfg(test)]
    async fn two_more_passes(&self) {
        let passes = self.shared.passes.load(Ordering::Acquire);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            // Read before the check, so the last check comes at or after
            // the deadline.
            let now = tokio::time::Instant::now();
            if self.shared.passes.load(Ordering::Acquire) >= passes + 2 {
                return;
            }
            assert!(now < deadline, "the progress thread ran no more passes");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    /// Unpacked remote keys the progress thread has not destroyed yet. Same
    /// discipline as [`live_regions`](Self::live_regions); signed, because a
    /// negative value would mean a double destroy and is worth seeing.
    #[allow(dead_code)]
    pub(crate) fn live_rkeys(&self) -> i64 {
        self.shared.live_rkeys.load(Ordering::SeqCst)
    }

    /// The effective `header + payload` cap for `peer`:
    /// `min(local eager_max, peer's advertised eager_max)`.
    fn eager_limit(&self, peer: InstanceId) -> Option<usize> {
        self.shared
            .peers
            .get(&peer)
            .map(|e| self.config.eager_max.min(e.value().eager_max) as usize)
    }

    fn get_or_create_connection(&self, peer: InstanceId) -> Result<ConnHandle, TransportError> {
        if let Some(handle) = self.connections.get(&peer) {
            return Ok(handle.clone());
        }
        let rt = self.runtime.get().ok_or(TransportError::NotStarted)?;
        // The check runs under the entry, so a send that arrives after
        // `unregister` leaves no connection and no forwarder task.
        let handle = peer_state::for_registered(
            &self.connections,
            peer,
            || self.shared.peers.contains_key(&peer),
            || {
                let (tx, rx) = flume::bounded::<SendTask>(self.config.channel_capacity);
                let gate = AdmissionGate::new(tx, rt.clone());
                // Identifies this epoch in cleanup; cheaper per send than a
                // channel sender clone inside every `ConnHandle` copy.
                let admission = Arc::new(Mutex::new(()));
                let epoch_admission = admission.clone();
                let connections = Arc::downgrade(&self.connections);
                let cancel = tokio_util::sync::CancellationToken::new();
                let lifetime = Arc::new(cancel.clone().drop_guard());
                let permits = Arc::new(tokio::sync::Semaphore::new(self.config.channel_capacity));
                let ring = self.ring_tx.clone();
                let doorbell = self.shared.doorbell.clone();
                let pending = gate.clone();
                let metrics = self.shared.metrics.get().cloned();
                rt.spawn(async move {
                    loop {
                        let mut task = tokio::select! {
                            biased;
                            _ = cancel.cancelled() => break,
                            task = rx.recv_async() => match task { Ok(task) => task, Err(_) => break },
                        };
                        let permit = tokio::select! {
                            biased;
                            _ = cancel.cancelled() => {
                                task.fail("ucx connection closed");
                                break;
                            }
                            permit = permits.clone().acquire_owned() => permit.expect("send permits remain open"),
                        };
                        task.permit = Some(permit);
                        match ring.try_send(Cmd::Send(task)) {
                            Ok(()) => {}
                            Err(tokio::sync::mpsc::error::TrySendError::Closed(command)) => {
                                command.refuse_for_shutdown();
                                break;
                            }
                            Err(tokio::sync::mpsc::error::TrySendError::Full(Cmd::Send(task))) => {
                                let header = task.header.clone();
                                let payload = task.payload.clone();
                                let on_error = task.on_error.clone();
                                tokio::select! {
                                    biased;
                                    _ = cancel.cancelled() => {
                                        on_error.on_error(header, payload, "ucx connection closed".into());
                                        break;
                                    }
                                    result = ring.send_async(Cmd::Send(task)) => {
                                        if let Err(error) = result {
                                            error.0.refuse_for_shutdown();
                                            break;
                                        }
                                    }
                                }
                            }
                            Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => unreachable!("only sends enter the peer queue"),
                        }
                        doorbell.ring();
                    }
                    if let Some(connections) = connections.upgrade() {
                        if let Some((_, stale)) = connections.remove_if(&peer, |_, h| Arc::ptr_eq(&h.admission, &epoch_admission)) {
                            stale.gate.fail_all(AdmissionError::ChannelClosed);
                        }
                        if let Some(metrics) = metrics.as_ref() {
                            metrics.set_active_connections(connections.len());
                        }
                    } else if let Some(metrics) = metrics {
                        metrics.set_active_connections(0);
                    }
                    pending.fail_all(AdmissionError::ChannelClosed);
                    drop(pending);
                    while let Ok(task) = rx.recv_async().await {
                        task.fail("ucx connection closed");
                    }
                });
                ConnHandle { admission, gate, _lifetime: lifetime }
            },
        )
        .ok_or(TransportError::PeerNotRegistered(peer))?;
        if let Some(m) = self.shared.metrics.get() {
            m.set_active_connections(self.connections.len());
        }
        Ok(handle)
    }

    fn admit(&self, handle: &ConnHandle, task: SendTask) -> SendOutcome {
        // Serialize the capacity check with admission. The gate's driver can
        // only reduce the queue while this lock is held.
        let admission = handle.admission.lock().unwrap_or_else(|e| e.into_inner());
        if handle.gate.queued_len() >= self.config.channel_capacity {
            drop(admission);
            task.fail("ucx peer admission queue full");
            return SendOutcome::Admitted;
        }
        let outcome = handle.gate.send(task);
        drop(admission);
        if matches!(&outcome, SendOutcome::Pending(_))
            && let Some(m) = self.shared.metrics.get()
        {
            m.record_send_backpressure();
        }
        outcome
    }

    /// Retire a peer's epoch after its endpoint failed: queued frames belong
    /// to a connection that no longer exists.
    ///
    /// Edge-triggered: the `failed_peers` entry is *claimed* (removed) so
    /// exactly one caller retires the epoch. A level-triggered check would
    /// let every subsequent send re-reap the freshly created replacement gate
    /// and fail its queued frames.
    fn reap_failed_connection(&self, peer: InstanceId) {
        if self.shared.failed_peers.remove(&peer).is_some()
            && let Some((_, stale)) = self.connections.remove(&peer)
        {
            stale.gate.fail_all(AdmissionError::ConnectionReplaced);
            if let Some(m) = self.shared.metrics.get() {
                m.set_active_connections(self.connections.len());
            }
        }
    }

    async fn finish_startup(
        &self,
        startup: tokio::sync::oneshot::Receiver<Result<StartupOut>>,
    ) -> Result<()> {
        // The worker belongs to this future until its address is published.
        // Generic transport cleanup cannot call shutdown on a partial start.
        struct StartupGuard<'a>(Option<&'a UcxTransport>);
        impl Drop for StartupGuard<'_> {
            fn drop(&mut self) {
                if let Some(transport) = self.0 {
                    transport.stop_worker();
                }
            }
        }
        let mut guard = StartupGuard(Some(self));
        let out = startup
            .await
            .map_err(|_| anyhow::anyhow!("ucx progress thread died during startup"))??;
        let blob = UcxEndpoint {
            v: BLOB_VERSION,
            am_id_base: AM_ID_BASE,
            eager_max: self.config.eager_max.min(MAX_EAGER),
            incarnation: self.incarnation,
            worker_addr: out.worker_addr.clone(),
        }
        .encode()?;
        let mut builder = crate::transports::address::WorkerAddressBuilder::new();
        builder.add_entry(self.key.clone(), blob)?;
        let address = builder.build()?;
        info!(
            "UCX transport started (worker address {} B, max_am_header {} B)",
            out.worker_addr.len(),
            out.max_am_header
        );
        self.startup.set(out).ok();
        self.local_address.set(address).ok();
        // RMA becomes available only after the worker consumes commands.
        self.rma.mark_started(self.runtime.get().cloned());
        guard.0 = None;
        Ok(())
    }

    fn stop_worker(&self) {
        // The flag remains reliable when the ring is full; the doorbell wakes
        // a parked worker so it can drain and destroy its native resources.
        self.shared
            .shutdown_requested
            .store(true, Ordering::Release);
        let _ = self.ring_tx.try_send(Cmd::Shutdown);
        self.shared.doorbell.ring_force();
        if let Some(join) = self.join.lock().unwrap_or_else(|e| e.into_inner()).take()
            && join.join().is_err()
        {
            warn!("ucx progress thread panicked during shutdown");
        }
    }
}

impl Drop for UcxTransport {
    /// Stop the progress thread of a transport dropped without `shutdown`.
    ///
    /// The ring never closes on its own: `WorkerShared` holds a sender, and the
    /// progress thread holds `WorkerShared`. Without this, the thread would run
    /// for the life of the process and keep every region it maps registered.
    /// The flag ends the loop at its next pass, and the doorbell wakes a parked
    /// thread. The thread is detached, not joined, so a drop never waits for
    /// teardown. A transport that never started, or that `shutdown` already
    /// joined, has no thread to stop.
    fn drop(&mut self) {
        let thread = self
            .join
            .get_mut()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        if thread.is_none() {
            return;
        }
        self.shared
            .shutdown_requested
            .store(true, Ordering::Release);
        self.shared.doorbell.ring_force();
    }
}

impl Transport for UcxTransport {
    fn key(&self) -> TransportKey {
        self.key.clone()
    }

    fn address(&self) -> WorkerAddress {
        self.local_address.get().cloned().unwrap_or_else(|| {
            // Before start() there is no worker address yet. An empty map
            // is unregisterable by peers, which is the honest signal.
            crate::transports::address::WorkerAddressBuilder::new()
                .build()
                .expect("empty WorkerAddress")
        })
    }

    fn register(&self, peer_info: PeerInfo) -> Result<(), TransportError> {
        let entry = peer_info
            .worker_address()
            .get_entry(&self.key)
            .map_err(|_| TransportError::NoEndpoint)?
            .ok_or(TransportError::NoEndpoint)?;
        // A warning, not a debug line: a refused blob is a misconfigured or
        // mixed-version fleet (a blob version 1 peer after the move to 2), and
        // `InvalidEndpoint` alone does not say which.
        let endpoint = UcxEndpoint::decode(&entry).map_err(|e| {
            warn!("ucx: rejecting peer blob: {e}");
            TransportError::InvalidEndpoint
        })?;
        let peer = peer_info.instance_id();
        // A fresh registration supersedes any failed epoch: the new blob may
        // be a restarted incarnation.
        self.shared.failed_peers.remove(&peer);
        self.shared.peers.insert(peer, endpoint);
        // Tell the progress thread to revalidate cached endpoints: a
        // re-registration may carry a new incarnation of the same instance.
        self.shared.reg_epoch.fetch_add(1, Ordering::AcqRel);
        // Eager wireup (opt-in). Pushed *after* the peers map is populated —
        // `ensure_ep` reads the blob from there, so the reverse order would
        // wire up nothing. `try_send` rather than an await because `register` is
        // synchronous: a full ring drops the hint and the peer is wired up at
        // first use, which is the behaviour with the knob off.
        if self.config.eager_endpoints && self.ring_tx.try_send(Cmd::EnsureEp { peer }).is_err() {
            debug!("ucx: eager wireup for {peer} skipped (ring full or closed)");
        }
        self.shared.doorbell.ring();
        if let Some(m) = self.shared.metrics.get() {
            m.set_registered_peers(self.shared.peers.len());
        }
        debug!("ucx: registered peer {peer}");
        Ok(())
    }

    /// The endpoint lives on the progress thread, which may close it only at
    /// a safe point in its loop (see `revalidate_eps`). So this drops the
    /// peer's blob and gate here, and bumps `reg_epoch`: the next pass finds
    /// the endpoint's peer gone and closes it. The blob goes first and the
    /// connection second, which `get_or_create_connection` relies on.
    fn unregister(&self, instance_id: InstanceId) {
        let known = self.shared.peers.remove(&instance_id).is_some();
        self.shared.failed_peers.remove(&instance_id);
        self.shared.no_native_get.remove(&instance_id);
        if let Some((_, handle)) = self.connections.remove(&instance_id) {
            // The forwarder task ends once the last clone of the handle is
            // dropped.
            handle.gate.fail_all(AdmissionError::ChannelClosed);
        }
        if known {
            self.shared.reg_epoch.fetch_add(1, Ordering::AcqRel);
            self.shared.doorbell.ring();
        }
        if let Some(m) = self.shared.metrics.get() {
            m.set_registered_peers(self.shared.peers.len());
            m.set_active_connections(self.connections.len());
        }
        debug!("ucx: unregistered peer {instance_id}");
    }

    fn send_message(
        &self,
        instance_id: InstanceId,
        header: Bytes,
        payload: Bytes,
        message_type: MessageType,
        on_error: Arc<dyn TransportErrorHandler>,
    ) -> SendOutcome {
        let task = SendTask {
            peer: instance_id,
            msg_type: message_type,
            permit: None,
            header,
            payload,
            on_error,
        };

        // Pre-wire failures report through on_error and return Admitted:
        // there is nothing for the caller to wait on (trait contract).
        if self.runtime.get().is_none() {
            task.on_error.on_error(
                task.header,
                task.payload,
                "ucx transport not started".into(),
            );
            return SendOutcome::Admitted;
        }
        if let Some(out) = self.startup.get()
            && task.header.len() > out.max_am_header
        {
            let why = format!(
                "header {} bytes exceeds ucx max_am_header {}",
                task.header.len(),
                out.max_am_header
            );
            task.on_error.on_error(task.header, task.payload, why);
            return SendOutcome::Admitted;
        }
        match self.eager_limit(instance_id) {
            Some(limit) if task.header.len() + task.payload.len() > limit => {
                let why = format!(
                    "frame {} bytes exceeds negotiated ucx eager limit {limit}",
                    task.header.len() + task.payload.len()
                );
                task.on_error.on_error(task.header, task.payload, why);
                return SendOutcome::Admitted;
            }
            Some(_) => {}
            None => {
                task.on_error.on_error(
                    task.header,
                    task.payload,
                    format!("peer not registered: {instance_id}"),
                );
                return SendOutcome::Admitted;
            }
        }

        self.reap_failed_connection(instance_id);
        match self.get_or_create_connection(instance_id) {
            Ok(handle) => self.admit(&handle, task),
            Err(e) => {
                task.fail(format!("ucx connection unavailable: {e}"));
                SendOutcome::Admitted
            }
        }
    }

    fn max_message_size(&self, target: InstanceId) -> Option<usize> {
        self.eager_limit(target)
    }

    fn start(
        &self,
        _instance_id: InstanceId,
        channels: TransportAdapter,
        rt: tokio::runtime::Handle,
    ) -> BoxFuture<'_, Result<()>> {
        self.runtime.set(rt).ok();
        self.shutdown_state
            .set(channels.shutdown_state.clone())
            .ok();

        let ring_rx = self
            .ring_rx
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();

        Box::pin(async move {
            let ring_rx =
                ring_rx.ok_or_else(|| anyhow::anyhow!("ucx transport already started"))?;
            let (startup_tx, startup_rx) = tokio::sync::oneshot::channel();
            let args = WorkerArgs {
                config: self.config.clone(),
                software_rma: self.software_rma,
                ring_rx,
                shared: Arc::clone(&self.shared),
                adapter: channels,
                startup: startup_tx,
            };
            let join = std::thread::Builder::new()
                .name("velo-ucx-progress".into())
                .spawn(move || worker_main(args))?;
            *self.join.lock().unwrap_or_else(|e| e.into_inner()) = Some(join);

            self.finish_startup(startup_rx).await
        })
    }

    fn begin_drain(&self) {
        // Per-frame gating happens in the AM recv trampoline via the shared
        // ShutdownState — no-op here, mirroring TCP.
    }

    fn shutdown(&self) {
        info!("Shutting down UCX transport");
        if let Some(state) = self.shutdown_state.get() {
            state.teardown_token().cancel();
        }
        self.stop_worker();
        for entry in self.connections.iter() {
            entry.value().gate.fail_all(AdmissionError::ChannelClosed);
        }
        self.connections.clear();
        if let Some(m) = self.shared.metrics.get() {
            m.set_active_connections(0);
        }
    }

    fn set_observability(&self, observability: Arc<dyn velo_ext::TransportObservability>) {
        let _ = self.shared.metrics.set(observability);
        if let Some(m) = self.shared.metrics.get() {
            m.set_registered_peers(self.shared.peers.len());
            m.set_active_connections(self.connections.len());
        }
    }

    fn check_health(
        &self,
        instance_id: InstanceId,
        timeout: Duration,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<(), HealthCheckError>> + Send + '_>,
    > {
        Box::pin(async move {
            if self.runtime.get().is_none() {
                return Err(HealthCheckError::TransportNotStarted);
            }
            if !self.shared.peers.contains_key(&instance_id) {
                return Err(HealthCheckError::PeerNotRegistered);
            }
            let connection_existed = self.connections.contains_key(&instance_id)
                && !self.shared.failed_peers.contains_key(&instance_id);

            let token = self.ping_token.fetch_add(1, Ordering::Relaxed);
            let (tx, rx) = tokio::sync::oneshot::channel();
            self.shared.pending_pings.insert(token, tx);
            // Removes the entry on every exit — including this future being
            // cancelled mid-await, which would otherwise leak it forever.
            struct PingGuard {
                map: Arc<DashMap<u64, tokio::sync::oneshot::Sender<()>>>,
                token: u64,
            }
            impl Drop for PingGuard {
                fn drop(&mut self) {
                    self.map.remove(&self.token);
                }
            }
            let _guard = PingGuard {
                map: Arc::clone(&self.shared.pending_pings),
                token,
            };

            // A momentarily full ring is backpressure, not peer failure: wait
            // for admission inside the caller's deadline. A closed ring means
            // the worker is gone.
            let probe = async {
                self.ring_tx
                    .send_async(Cmd::Ping {
                        peer: instance_id,
                        token,
                    })
                    .await
                    .map_err(|_| HealthCheckError::ConnectionFailed)?;
                self.shared.doorbell.ring();
                rx.await.map_err(|_| HealthCheckError::ConnectionFailed)
            };

            match tokio::time::timeout(timeout, probe).await {
                Ok(Ok(())) => {
                    // Mirrors TCP: a peer that answers but had no established
                    // connection reports NeverConnected on the first probe.
                    if connection_existed {
                        Ok(())
                    } else {
                        Err(HealthCheckError::NeverConnected)
                    }
                }
                Ok(Err(e)) => Err(e),
                Err(_) => {
                    if self.shared.failed_peers.contains_key(&instance_id) {
                        Err(HealthCheckError::ConnectionFailed)
                    } else {
                        Err(HealthCheckError::Timeout)
                    }
                }
            }
        })
    }
}

/// Builder for [`UcxTransport`].
pub struct UcxTransportBuilder {
    key: Option<TransportKey>,
    config: UcxConfig,
    software_rma: bool,
}

impl UcxTransportBuilder {
    /// Create a builder with the default [`UcxConfig`].
    pub fn new() -> Self {
        Self {
            key: None,
            config: UcxConfig::default(),
            software_rma: false,
        }
    }

    /// Override the transport key (default `"ucx"`).
    pub fn key(mut self, key: TransportKey) -> Self {
        self.key = Some(key);
        self
    }

    /// Largest `header + payload` accepted in one AM send (capped at 16 MiB).
    pub fn eager_max(mut self, bytes: u32) -> Self {
        self.config.eager_max = bytes.min(MAX_EAGER);
        self
    }

    /// Progress-thread spin window before parking, in microseconds.
    pub fn spin_us(mut self, us: u64) -> Self {
        self.config.spin_us = us;
        self
    }

    /// Command-ring capacity (default 1024).
    pub fn channel_capacity(mut self, capacity: usize) -> Self {
        self.config.channel_capacity = capacity.max(1);
        self
    }

    /// Set `UCX_TLS` for this transport (env wins if already set).
    pub fn tls(mut self, tls: impl Into<String>) -> Self {
        self.config.tls = Some(tls.into());
        self
    }

    /// Set `UCX_NET_DEVICES` for this transport (env wins if already set).
    pub fn net_devices(mut self, devices: impl Into<String>) -> Self {
        self.config.net_devices = Some(devices.into());
        self
    }

    /// Close endpoints idle for longer than `timeout`. `None` — the default —
    /// keeps every endpoint until shutdown.
    ///
    /// # What it costs
    ///
    /// The first operation to a peer pays UCX's lazy endpoint wireup, measured
    /// at roughly **14 ms** on a CX-7 InfiniBand fabric against a warm RDMA read
    /// of 108–229 µs. Closing an idle endpoint hands that bill to whoever uses
    /// the peer next, which is why this is off by default: D9 (see
    /// `docs/src/development/rdma-design.md`) keeps it that way: an idle endpoint costs NIC resources, and
    /// a reconnect costs two orders of magnitude more than the operation that
    /// triggers it. Turn it on when a process talks to far more peers over its
    /// lifetime than it talks to at any one time.
    ///
    /// # What counts as use — both directions
    ///
    /// Anything this side initiates: a frame send, an RDMA GET, an eager
    /// wireup. **And every frame the peer sends us**, of any kind. Each frame
    /// starts with its sender's incarnation, and the receiver refreshes the
    /// endpoint to the peer whose blob carries it. So "idle" means idle in
    /// both directions: a peer that keeps sending us Messages, or keeps
    /// streaming Responses or Events back to us, does not have its endpoint
    /// reaped under its own traffic. `a_peer_that_keeps_sending_keeps_its_endpoint`,
    /// `a_peer_that_keeps_sending_responses_keeps_its_endpoint` and
    /// `a_peer_that_keeps_sending_events_keeps_its_endpoint` pin that.
    ///
    /// The progress thread holds each sender once until it drains them. If
    /// more than eight different peers send frames between two drains, it
    /// stamps every endpoint instead, so no sender is missed. Under heavy
    /// fan-in, idle endpoints can therefore stay open longer.
    ///
    /// # Health probes are not free here
    ///
    /// A `check_health` probe both counts as use *and* **creates** an endpoint
    /// if none exists. For a peer this instance otherwise talks to, that is
    /// harmless: the probe simply keeps a live endpoint warm, and a probe
    /// interval shorter than this timeout means nothing is ever reaped.
    ///
    /// For a peer this instance *only* probes, it is a create/reap/disrupt
    /// generator: each probe wires an endpoint up, the reaper closes it about
    /// one timeout later (see the close window), and every close costs that
    /// peer its next Messages and pings to us, if it sends any before keepalive
    /// fails its endpoint (see below). Probing on an interval longer than this
    /// timeout therefore manufactures exactly the disruption this knob is
    /// trying to be worth. There is no periodic prober in-tree — `check_health`
    /// has no in-tree periodic caller — so this only applies to a caller that
    /// has built one; if you have, either probe faster than the timeout or do
    /// not enable this.
    ///
    /// # What it promises
    ///
    /// An endpoint is closed once one timeout has passed since its last use in
    /// either direction, at the next scan. The scan period is half the
    /// timeout, capped at one second, and on an idle worker a due scan runs at
    /// most 100 ms late (the progress thread's park timeout), so the close
    /// comes between one timeout and one timeout plus one scan period plus
    /// 100 ms after the last use. A long pass on a busy worker delays it
    /// further. Uses are stamped from a clock the progress thread reads a few
    /// times per pass, not per use. Inbound frames are stamped after they
    /// arrive, which errs toward keeping the endpoint open. A send is stamped
    /// at most one command drain before it is posted, which can shorten the
    /// timeout by that much. An endpoint is never closed while an RDMA
    /// operation to that peer is outstanding, and the operation's completion
    /// restarts the idle clock. The next use re-establishes it
    /// transparently — no error surfaces, nothing has to be re-registered.
    ///
    /// An endpoint is idle only when no send posted on it is in flight and none
    /// has completed for the timeout. A send slower than the timeout therefore
    /// keeps its endpoint open, and the idle clock starts again when it
    /// completes. Replies posted on the endpoint UCX hands the receive callback
    /// (Pongs and ShuttingDown echoes) are not counted: the inbound frame that
    /// caused each one refreshes the endpoint in the same loop pass, before the
    /// reaper scans. The time `ucp_ep_create` takes does not count as idle
    /// either.
    ///
    /// Setup does not count as idle time. An endpoint is set up once a frame
    /// from its peer has arrived; until then the peer may still be creating
    /// its own endpoint back to us, which took up to 1.25 s under load. Setup
    /// has a bound of 5 s, so an endpoint to a peer that never sends to us (for
    /// example one used only for RDMA reads) closes up to 5 s later than the
    /// timeout alone would close it.
    ///
    /// Values below half a second are raised to it; see the transport's
    /// `MIN_EP_IDLE_TIMEOUT` for why that is the number.
    ///
    /// # What it costs the peer — read this before enabling
    ///
    /// Closing an endpoint is not a local act. UCX pairs endpoints by remote
    /// worker: velo's REPLY-flagged Active Messages cause UCX to create a
    /// matching endpoint on the peer, and the peer's own `ucp_ep_create` back
    /// to this instance is then *matched onto that same connection* instead of
    /// building a fresh one. After this side closes, the peer's next
    /// REPLY-flagged frame to us is dropped. Why: per the UCX source, a
    /// REPLY-flagged frame carries an endpoint id for the reply path, and a
    /// frame whose endpoint id no longer resolves is dropped. That is inferred
    /// from the source and a measurement, not proven. Measured over the tcp
    /// lane, with both close modes:
    ///
    /// 1. The peer's next Message to us is admitted and **silently lost** — no
    ///    error at its end, no arrival at ours (measured). Every Message it
    ///    sends after that is lost too, until step 2: retrying does not help,
    ///    and neither does this side establishing a fresh endpoint of its own
    ///    (measured by hand; `reaping_disrupts_the_peers_path_back` asserts
    ///    only that the first frame does not arrive). By the same inferred
    ///    mechanism, its next ping gets no Pong, so its `check_health` returns
    ///    `Timeout` (or `ConnectionFailed` if keepalive fails the endpoint
    ///    while the probe is waiting). Later pings are expected to be lost the
    ///    same way (inferred, not measured). Its Responses and Events still
    ///    arrive (measured: 8 of 8 arrived in every recorded run). Acks carry
    ///    no REPLY flag either, so the same is expected, but it was not
    ///    measured.
    /// 2. UCX keepalive (default interval ~20 s) eventually declares the peer's
    ///    endpoint failed and fires its error handler.
    /// 3. The frame after that takes velo's existing failed-connection path onto
    ///    a fresh endpoint and arrives normally.
    ///
    /// So it self-heals. Per reaped endpoint, the peer's Messages and pings to
    /// us are lost, silently, until keepalive (~20 s) fails its endpoint; the
    /// first loss is a Message with no error, or a ping that times out. That is
    /// what makes the bidirectional freshness stamp above load-bearing rather
    /// than a nicety: a peer that keeps sending us frames of any kind is not
    /// reaped, so it does not pay this.
    ///
    /// Which leaves the patterns where it is still paid, and they are the ones
    /// to check before enabling:
    ///
    /// * **Genuinely symmetric-idle peers** — neither side has spoken for a
    ///   timeout. This is the case the knob is for, and it still carries the
    ///   cost above, whichever side speaks first, when the peer keeps its
    ///   endpoint to us. If we speak first, our send arrives with no error
    ///   (`idle_endpoint_closes_and_the_next_send_wires_up_again`), and the
    ///   peer still loses its next Messages to us, and, by the same inferred
    ///   mechanism, its pings. If the peer also runs the reaper and has closed
    ///   its own endpoint, its next send creates a fresh one; that case is not
    ///   measured.
    /// * **Send-side-only fan-out** — this instance sends to many peers it never
    ///   hears from. Reaping costs nothing, since the disruption is to the
    ///   *peer's* path back and no peer is using one.
    /// * **Probe-only peers** — see the health-probe section above. Avoid.
    ///
    /// Note what is *not* on that list: "one-directional" is not by itself a
    /// safe answer, because the receiving side of a one-directional flow is the
    /// worst case — it is the side whose path back gets disrupted. The stamp
    /// makes that case correct, for every frame kind, but a deployment
    /// reasoning about the knob should reason about it per-direction rather
    /// than per-link.
    ///
    /// # Wire compatibility
    ///
    /// The sender tag that makes every frame kind count is part of the frame
    /// layout, which the blob version (2) covers. A node on blob version 1
    /// and a node on version 2 refuse each other at registration, so all UCX
    /// peers must be upgraded together.
    ///
    /// This is why the default is off, and why D9 left connection-pool policy to
    /// be revisited with exactly this measurement in hand.
    /// `reaping_disrupts_the_peers_path_back` pins the behaviour.
    ///
    /// # Expected log noise
    ///
    /// Over the tcp lane UCX logs `tcp_ep … recv(-1) failed: Input/output error`
    /// at ERROR level on the peer's side for each reaped endpoint. That is UCX
    /// reporting a close it did not initiate, not a velo fault.
    pub fn ep_idle_timeout(mut self, timeout: Option<Duration>) -> Self {
        self.config.ep_idle_timeout = timeout.map(|t| {
            if t < MIN_EP_IDLE_TIMEOUT {
                debug!("ucx: ep_idle_timeout {t:?} raised to the {MIN_EP_IDLE_TIMEOUT:?} floor");
                MIN_EP_IDLE_TIMEOUT
            } else {
                t
            }
        });
        self
    }

    /// Establish each peer's endpoint at [`Transport::register`] rather than at
    /// its first use. Default `false`.
    ///
    /// The ~14 ms of lazy UCX wireup (measured on CX-7 InfiniBand; a warm RDMA
    /// read is 108–229 µs) is otherwise paid by whichever operation happens to
    /// go first — typically the first rendezvous GET, where it dwarfs the
    /// transfer it is attached to. Registration is the natural place to spend
    /// it: discovery has just produced the peer, and nothing is waiting.
    ///
    /// The wireup is a fire-and-forget hint. `register()` does not wait for it,
    /// a failure is logged and forgotten, and a peer whose eager wireup was
    /// dropped (a full command ring) is simply wired up at first use as before.
    /// Nothing observable changes except when the cost is paid.
    ///
    /// # Composing with [`ep_idle_timeout`](Self::ep_idle_timeout)
    ///
    /// The two knobs deliberately pull in opposite directions and are meant to
    /// be usable together: eager wireup amortises the connection cost away from
    /// the first transfer, and the reaper reclaims it again if the peer turns
    /// out never to be used. An eagerly established endpoint's idle clock starts
    /// when `ucp_ep_create` returns, but a peer that is never used never sends
    /// to us, so its endpoint stays in setup for the 5 s setup bound. With both
    /// on, such a peer is wired up once and closed about one setup bound, or
    /// one timeout if that is longer (see the close window in
    /// [`ep_idle_timeout`](Self::ep_idle_timeout)), after that call returned.
    /// The UCX wireup itself finishes later, in the background. That is the
    /// intended behaviour, not a conflict.
    pub fn eager_endpoints(mut self, eager: bool) -> Self {
        self.config.eager_endpoints = eager;
        self
    }

    /// Let UCX emulate RMA in software where no lane can do it in hardware,
    /// as over a tcp-only lane. For tests only: CI has no RDMA hardware, and
    /// the RMA tests need a GET to run.
    ///
    /// **The emulation can abort the owner's process.** In UCX 1.22, an owner
    /// serving a software GET aborts when the puller goes away during the
    /// reply: `ucs_fatal` in `ucp_request_try_send`, or an assertion in
    /// `uct_tcp_ep_pending_purge`. A crashed puller is enough. So velo leaves
    /// it off by default, and a GET with no lane that can do it in hardware is
    /// refused; the rendezvous layer then moves the bytes over its chunked
    /// path. The protection is on the puller's side: an owner is safe when
    /// every puller that reads from it has the emulation off.
    ///
    /// A deployment that accepts the risk can set
    /// `UCX_PROTO_EMULATION_ENABLE=y` instead. The environment always wins, as
    /// for every other `UCX_*` setting velo has a default for.
    #[cfg(any(test, feature = "test-helpers"))]
    #[doc(hidden)]
    pub fn allow_software_rma(mut self, allow: bool) -> Self {
        self.software_rma = allow;
        self
    }

    /// Build the [`UcxTransport`]. UCX initialisation is deferred to
    /// [`Transport::start`]; building never touches UCX.
    pub fn build(self) -> Result<UcxTransport> {
        let key = self.key.unwrap_or_else(|| TransportKey::from("ucx"));
        let mut transport = UcxTransport::new(key, self.config);
        transport.software_rma = self.software_rma;
        Ok(transport)
    }
}

impl Default for UcxTransportBuilder {
    fn default() -> Self {
        Self::new()
    }
}

// `#[path]` keeps the tests beside their siblings as `ucx/tests.rs`.
#[cfg(test)]
#[path = "tests.rs"]
mod tests;
