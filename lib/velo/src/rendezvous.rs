// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Rendezvous: stage bytes at one instance and let other instances read them.
//!
//! The *owner* stages bytes in a [`DataAnchor`](crate::DataAnchor) and passes
//! a [`DataHandle`] or an [`OwnedHandle`](crate::OwnedHandle)
//! to readers by any means. Each reader pulls the bytes. The owner only
//! answers.
//!
//! ```text
//! data_anchor(bytes)      the owner's hold. Dropping the anchor ends it.
//! anchor.hand_off(ttl)    one reference with a deadline, as an OwnedHandle
//! get(handle)             read while another hold keeps the bytes
//! take(owned)             read, then drop the reference
//! release(owned)          drop the reference without a read
//! ```
//!
//! The owner frees the bytes when no hold is left: no anchor, no reference,
//! and no read in progress.
//!
//! # One read
//!
//! A read of another instance's handle has three steps. `_rv_attach` adds
//! an attach hold with a deadline, and its answer says how the bytes move.
//! Then the bytes move. Then `_rv_done` ends the attach and, for a take,
//! drops the reference. Until the done, one task per instance renews each
//! attach with `_rv_renew`. A read of this instance's own handle makes no
//! call.
//!
//! # Two ways the bytes move
//!
//! * **Chunks.** The reader pulls `_rv_chunk` answers of at most 512 KiB,
//!   sized for the route that the answers take. Every owner serves chunks.
//! * **RDMA.** The reader's NIC reads the bytes with GETs into the reader's
//!   arena. The owner answers with an arena place when the anchor is in its
//!   arena, the reader offered RDMA, the payload is at least
//!   [`rdma_min_bytes`](rdma::RdmaRendezvousConfig::rdma_min_bytes), and
//!   neither side has switched the RDMA path off. The bytes are good only if
//!   the done's answer says that the attach was alive. A failed GET reads
//!   every byte again by chunks, under the same attach.
//!
//! # Deadlines
//!
//! An attach ends at its deadline unless it is renewed. A reference ends at
//! its deadline unless [`Velo::renew`](crate::Velo::renew) extends it. The
//! builder sets the attach timeout, the receipt window in which a done
//! that got no answer can be sent again, and the hand-off timeout.

#[cfg(test)]
mod active_slots_tests;
pub(crate) mod anchor;
#[cfg(all(target_os = "linux", feature = "ucx"))]
pub(crate) mod descriptor;
pub(crate) mod handle;
pub(crate) mod handlers;
#[cfg(test)]
mod owner_release_tests;
/// Slot bodies staged in RDMA-registered memory. Gated with the registration
/// layer it depends on, and runtime-internal: a `PinnedSlot` is how the store
/// holds staged memory, not something a caller names.
#[cfg(all(target_os = "linux", feature = "ucx"))]
pub(crate) mod pinned;
pub(crate) mod protocol;
#[cfg(test)]
mod shutdown_tests;
#[cfg(test)]
mod ttl_tests;
// The RDMA registration layer, gated exactly as `transports::ucx` is.
#[cfg(all(target_os = "linux", feature = "ucx"))]
pub mod rdma;
pub(crate) mod read;
pub(crate) mod reader;
pub(crate) mod store;
pub(crate) mod transparent;
#[cfg(all(target_os = "linux", feature = "ucx"))]
pub(crate) mod write;

// Their public path is the crate root (`velo::DataHandle`, ...).
pub(crate) use handle::DataHandle;
pub(crate) use transparent::{RendezvousResolver, RendezvousStager};

use std::sync::{Arc, OnceLock, Weak};
use std::time::Instant;

use crate::observability::{HandlerOutcome, RendezvousOp, VeloMetrics};
use anyhow::Result;
use bytes::Bytes;
use velo_ext::{InstanceId, WorkerId};

/// How often shutdown's drain looks at the holds again while one is live.
/// A done or a pull does not wake it, so those paths carry no notify, and
/// the drain sees the last hold end at most this long after it does.
const DRAIN_POLL: std::time::Duration = std::time::Duration::from_millis(100);

/// Central manager for rendezvous data staging and retrieval.
///
/// Each Velo worker creates one `RendezvousManager`. It owns the [`DataStore`](store::DataStore)
/// for locally staged data, and the reader's side of each read.
pub(crate) struct RendezvousManager {
    /// The data store holding staged anchors and their holds. It knows the
    /// instance it stages for, which decides whether a handle is local.
    store: Arc<store::DataStore>,
    /// Messenger and its runtime, set once via `register_handlers()`.
    messenger_lock: OnceLock<MessengerLink>,
    /// Optional Prometheus metrics.
    metrics: Option<Arc<VeloMetrics>>,
    /// One armed fault for the next RDMA transfer. See
    /// [`arm_rdma_hook`](Self::arm_rdma_hook).
    #[cfg(all(target_os = "linux", feature = "ucx", feature = "test-helpers"))]
    test_hook: Arc<parking_lot::Mutex<Option<RdmaTestHook>>>,
    /// The arena metadata of the owners this instance reads from.
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    arena_cache: Arc<reader::ArenaCache>,
    /// Keeps this instance's attaches alive while their reads run.
    renewer: Arc<reader::Renewer>,
    /// What a test puts in place of the reader's GETs.
    #[cfg(all(test, target_os = "linux", feature = "ucx"))]
    reader_seam: parking_lot::Mutex<ReaderSeam>,
    /// How long each read of this instance waits before it asks for its
    /// attach, so a test can let an owner's shutdown pass that point first.
    #[cfg(test)]
    attach_delay: parking_lot::Mutex<std::time::Duration>,
}

/// What a test puts in place of the reader's GETs: a backend for `endpoint`
/// and `get`, and the number of segments a read is split into.
#[cfg(all(test, target_os = "linux", feature = "ucx"))]
#[derive(Default, Clone)]
pub(crate) struct ReaderSeam {
    pub(crate) backend: Option<Arc<dyn rdma::RdmaBackend>>,
    pub(crate) segments: Option<u64>,
}

/// The messenger is held weakly: its owner, not this manager, keeps it alive.
/// Its runtime handles are kept beside it, so a task can be spawned without
/// upgrading the messenger.
struct MessengerLink {
    messenger: Weak<crate::messenger::Messenger>,
    /// The application's runtime.
    runtime: tokio::runtime::Handle,
    /// Where velo's own tasks run.
    task_runtime: tokio::runtime::Handle,
}

/// A condition to force on the next RDMA transfer, for tests.
///
/// Every variant is something that either cannot happen over `UCX_TLS=tcp` or
/// cannot happen without a peer that misbehaves, and velo has an answer to
/// each. Arming it is how those answers stay covered.
///
/// Behind `test-helpers`, so it is not part of a release build's surface,
/// and hidden, so that `cargo semver-checks`, which builds with every
/// feature, does not count it either.
#[cfg(all(target_os = "linux", feature = "ucx", feature = "test-helpers"))]
#[doc(hidden)]
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum RdmaTestHook {
    /// Fail the GET, as an RDMA lane would on a remote access error.
    FailGet,
    /// Delay the transfer.
    ///
    /// **Not a failure.** A transfer that takes longer than half an attach
    /// deadline is the condition the renewals exist for, and over
    /// `UCX_TLS=tcp` on a loopback there is no honest way to produce one.
    SlowGet(std::time::Duration),
    /// Hold the transfer until the test opens the gate.
    ///
    /// **Not a failure**, and not a delay. A test that checks what holds while
    /// a transfer runs must not race the transfer's end. A delay of any
    /// length can end before a slow test thread makes its check.
    HoldGet(RdmaGetGate),
    /// Owner-side fault: answer the next `_rv_attach` with an arena place
    /// even when the reader sent no offer.
    AnswerWithoutOffer,
}

/// Take the fault armed in `slot`.
#[cfg(all(target_os = "linux", feature = "ucx", feature = "test-helpers"))]
pub(crate) fn take_get_fault(
    slot: &parking_lot::Mutex<Option<RdmaTestHook>>,
) -> Option<RdmaTestHook> {
    slot.lock().take()
}

/// The gate of [`RdmaTestHook::HoldGet`]. A clone is the same gate.
#[cfg(all(target_os = "linux", feature = "ucx", feature = "test-helpers"))]
#[doc(hidden)]
#[derive(Debug, Clone)]
pub struct RdmaGetGate(Arc<tokio::sync::Semaphore>);

#[cfg(all(target_os = "linux", feature = "ucx", feature = "test-helpers"))]
impl RdmaGetGate {
    /// Let the held transfer run. The gate stays open.
    pub fn open(&self) {
        self.0.close();
    }

    /// Wait until the gate is open.
    pub(crate) async fn opened(&self) {
        // The semaphore has no permit, so this ends only when `open` closes
        // it.
        let _ = self.0.acquire().await;
    }
}

/// A closed gate.
#[cfg(all(target_os = "linux", feature = "ucx", feature = "test-helpers"))]
impl Default for RdmaGetGate {
    fn default() -> Self {
        Self(Arc::new(tokio::sync::Semaphore::new(0)))
    }
}

/// Two gates are equal when they are one gate.
#[cfg(all(target_os = "linux", feature = "ucx", feature = "test-helpers"))]
impl PartialEq for RdmaGetGate {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

#[cfg(all(target_os = "linux", feature = "ucx", feature = "test-helpers"))]
impl Eq for RdmaGetGate {}

/// The RDMA registry and the policy the rendezvous protocol applies to it.
///
/// Bound late — the registry wraps an RMA endpoint on a transport that must
/// have started first — and held by the [`DataStore`](store::DataStore), which
/// is the one thing the `_rv_attach` handler closure already has an `Arc` to.
/// See the field's own docs for why capturing the manager instead would be a
/// reference cycle.
#[cfg(all(target_os = "linux", feature = "ucx"))]
pub(crate) struct RdmaContext {
    /// The registration layer: the arena pool, the external regions, the GET.
    pub(crate) registry: Arc<rdma::RdmaRegistry>,
    /// Thresholds and the kill switch.
    pub(crate) config: rdma::RdmaRendezvousConfig,
    /// The wire discriminator for `registry`'s backend, resolved once at bind
    /// time rather than re-parsed from a string on every attach.
    pub(crate) backend: descriptor::DescriptorBackend,
    /// The key of the UCX transport whose endpoint owns `registry`.
    pub(crate) transport: velo_ext::TransportKey,
}

impl RendezvousManager {
    /// Create a new `RendezvousManager` for the given instance.
    #[cfg(test)]
    pub fn new(instance_id: InstanceId) -> Self {
        Self::build(instance_id, None, store::HoldTimeouts::default())
    }

    /// Create a new `RendezvousManager` with metrics.
    #[cfg(test)]
    pub fn with_metrics(instance_id: InstanceId, metrics: Arc<VeloMetrics>) -> Self {
        Self::build(instance_id, Some(metrics), store::HoldTimeouts::default())
    }

    /// A manager whose store gives `holds` to its attaches, receipts and
    /// hand-offs.
    pub(crate) fn build(
        instance_id: InstanceId,
        metrics: Option<Arc<VeloMetrics>>,
        holds: store::HoldTimeouts,
    ) -> Self {
        Self {
            store: Arc::new(
                store::DataStore::with_metrics(instance_id, metrics.clone())
                    .with_hold_timeouts(holds),
            ),
            messenger_lock: OnceLock::new(),
            metrics,
            #[cfg(all(target_os = "linux", feature = "ucx", feature = "test-helpers"))]
            test_hook: Arc::default(),
            #[cfg(all(target_os = "linux", feature = "ucx"))]
            arena_cache: Arc::default(),
            renewer: Arc::default(),
            #[cfg(all(test, target_os = "linux", feature = "ucx"))]
            reader_seam: parking_lot::Mutex::default(),
            #[cfg(test)]
            attach_delay: parking_lot::Mutex::default(),
        }
    }

    /// Keeps this instance's attaches alive while their reads run.
    pub(crate) fn renewer(&self) -> &Arc<reader::Renewer> {
        &self.renewer
    }

    /// Make each read of this instance wait `delay` before it asks for its
    /// attach.
    #[cfg(test)]
    pub(crate) fn set_attach_delay(&self, delay: std::time::Duration) {
        *self.attach_delay.lock() = delay;
    }

    /// How long each read waits before it asks for its attach.
    #[cfg(test)]
    pub(crate) fn attach_delay(&self) -> std::time::Duration {
        *self.attach_delay.lock()
    }

    /// The arena metadata of the owners this instance reads from. `build`
    /// gives it to the backend's peer table, which drops an owner's entry
    /// when the owner registers again.
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    pub(crate) fn arena_cache(&self) -> &Arc<reader::ArenaCache> {
        &self.arena_cache
    }

    /// Put `seam` in place of the reader's GETs.
    #[cfg(all(test, target_os = "linux", feature = "ucx"))]
    pub(crate) fn set_reader_seam(&self, seam: ReaderSeam) {
        *self.reader_seam.lock() = seam;
    }

    /// What the reader posts its GETs through, and into how many segments
    /// it splits a read.
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    fn reader_gets(&self, registry: &rdma::RdmaRegistry) -> (Arc<dyn rdma::RdmaBackend>, u64) {
        #[cfg(test)]
        {
            let seam = self.reader_seam.lock().clone();
            (
                seam.backend.unwrap_or_else(|| registry.backend()),
                seam.segments.unwrap_or(1),
            )
        }
        #[cfg(not(test))]
        (registry.backend(), 1)
    }

    /// Register the rendezvous control-plane handlers on the messenger.
    ///
    /// The manager holds the messenger weakly; the caller keeps it alive.
    ///
    /// Must be called exactly once. Registers the eight handlers of the
    /// hold protocol ([`handlers::holds`]): `_rv_attach`, `_rv_renew`,
    /// `_rv_done`, `_rv_chunk`, `_rv_fill`, `_rv_ref_add`, `_rv_ref_drop`,
    /// `_rv_ref_renew`. All eight are registered on every build, the ones
    /// without the RDMA path included, so a reader never meets an "unknown
    /// handler" from an owner built another way.
    pub fn register_handlers(
        self: &Arc<Self>,
        messenger: Arc<crate::messenger::Messenger>,
    ) -> Result<()> {
        // Every handler but `_rv_ref_add` serves a read of a payload staged
        // before the drain, such as a large record or response already in
        // flight. A new reference is new work, so the drain gate refuses it.
        {
            use handlers::holds::{
                create_rv_attach_handler, create_rv_chunk_handler, create_rv_done_handler,
                create_rv_fill_handler, create_rv_ref_add_handler, create_rv_ref_drop_handler,
                create_rv_ref_renew_handler, create_rv_renew_handler,
            };
            let store = &self.store;
            messenger.register_drain_exempt_handler(create_rv_attach_handler(Arc::clone(store)))?;
            messenger.register_drain_exempt_handler(create_rv_renew_handler(Arc::clone(store)))?;
            messenger.register_drain_exempt_handler(create_rv_done_handler(Arc::clone(store)))?;
            messenger.register_drain_exempt_handler(create_rv_chunk_handler(Arc::clone(store)))?;
            messenger.register_drain_exempt_handler(create_rv_fill_handler(Arc::clone(store)))?;
            messenger.register_system_handler(create_rv_ref_add_handler(Arc::clone(store)))?;
            messenger
                .register_drain_exempt_handler(create_rv_ref_drop_handler(Arc::clone(store)))?;
            messenger
                .register_drain_exempt_handler(create_rv_ref_renew_handler(Arc::clone(store)))?;
        }

        // Before the messenger link: a read that can reach an owner finds
        // the renewer able to start.
        self.renewer
            .set_link(Arc::downgrade(&messenger), messenger.task_runtime().clone());
        self.messenger_lock
            .set(MessengerLink {
                messenger: Arc::downgrade(&messenger),
                runtime: messenger.runtime().clone(),
                task_runtime: messenger.task_runtime().clone(),
            })
            .map_err(|_| anyhow::anyhow!("register_handlers called twice"))?;
        // The sweep of deadlines and time-to-live starts on this runtime, so
        // a payload staged by a send from outside any runtime is still swept.
        // It is the application's: the sweep drops payloads, and so runs the
        // drop of their owners. A late sweep keeps memory longer and changes
        // nothing else, because reads and the drain compare the deadlines.
        self.store.set_runtime(messenger.runtime().clone());

        Ok(())
    }

    /// Hold the messenger only while a remote operation needs it.
    fn messenger(&self) -> Result<Arc<crate::messenger::Messenger>> {
        self.messenger_lock
            .get()
            .and_then(|link| link.messenger.upgrade())
            .ok_or_else(|| anyhow::anyhow!("Rendezvous messenger is unavailable"))
    }

    /// The messenger's client, for a remote operation that waits on the
    /// owner. The Messenger itself is dropped before any wait: the resolver
    /// for large payloads runs these calls on an internal task, and holding
    /// the Messenger there would keep its final drop, and so its transport
    /// teardown, from ever running while an owner stays silent.
    fn client(&self) -> Result<Arc<crate::messenger::ActiveMessageClient>> {
        Ok(Arc::clone(self.messenger()?.client()))
    }

    /// Where the transfer task of a read runs. A read the application asked
    /// for copies its bytes on the application's runtime. The fetch of a
    /// staged message is velo's own work: the message, and a drain that waits
    /// for it, must not need a worker of the application.
    fn transfer_runtime(&self, fetches_message: bool) -> Result<tokio::runtime::Handle> {
        self.messenger_lock
            .get()
            .map(|link| {
                if fetches_message {
                    link.task_runtime.clone()
                } else {
                    link.runtime.clone()
                }
            })
            .ok_or_else(|| anyhow::anyhow!("Rendezvous messenger is unavailable"))
    }

    // -----------------------------------------------------------------------
    // Owner-side API
    // -----------------------------------------------------------------------

    /// Backs [`Velo::data_anchor`](crate::Velo::data_anchor), whose docs
    /// carry the contract.
    pub(crate) fn data_anchor(&self, data: Bytes) -> anchor::DataAnchor {
        #[cfg(all(target_os = "linux", feature = "ucx"))]
        if let Some(mut buf) = self.arena_buf(data.len()) {
            buf.copy_from_slice(&data);
            return buf.seal();
        }
        let handle = self.store.insert_anchor(store::SlotBody::InMemory(data));
        anchor::DataAnchor::new(handle, Arc::clone(&self.store))
    }

    /// Backs [`Velo::data_anchor_buf`](crate::Velo::data_anchor_buf), whose
    /// docs carry the contract.
    pub(crate) fn data_anchor_buf(&self, len: usize) -> anchor::AnchorBuf {
        #[cfg(all(target_os = "linux", feature = "ucx"))]
        if let Some(buf) = self.arena_buf(len) {
            return buf;
        }
        anchor::AnchorBuf::heap(len, Arc::clone(&self.store))
    }

    /// A buffer of `len` bytes cut from this instance's arena, when it has
    /// one with RDMA on and room. Otherwise `None`, and the path metric
    /// counts why.
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    fn arena_buf(&self, len: usize) -> Option<anchor::AnchorBuf> {
        use crate::observability::RdmaPathReason;
        if len == 0 {
            return None;
        }
        let ctx = self.store.rdma()?;
        if !ctx.config.enabled {
            self.store.record_path(RdmaPathReason::KillSwitch);
            return None;
        }
        match ctx.registry.alloc_pinned(len) {
            Ok(buf) => Some(anchor::AnchorBuf::arena(
                buf,
                ctx.backend,
                Arc::clone(&self.store),
            )),
            Err(e) => {
                self.store.record_path(rdma::refusal_reason(&e));
                tracing::debug!(
                    bytes = len,
                    error = %e,
                    "rendezvous: no arena room for an anchor; staging it on the heap"
                );
                None
            }
        }
    }

    /// Backs [`Velo::renew`](crate::Velo::renew), whose docs carry the
    /// contract.
    pub(crate) async fn renew(
        &self,
        owned: &anchor::OwnedHandle,
        ttl: std::time::Duration,
    ) -> Result<()> {
        let handle = owned.handle();
        let ended = || anyhow::anyhow!("the reference to {handle} has ended");
        if self.is_local(&handle) {
            return match self.store.renew_ref(&handle, owned.ref_id(), ttl)? {
                Some(_) => Ok(()),
                None => Err(ended()),
            };
        }
        let request = protocol::RvRefRenewRequest {
            handle,
            ref_id: owned.ref_id(),
            ttl_ms: handlers::holds::millis(ttl),
        };
        // A unary call has no deadline of its own.
        let answer =
            crate::TypedUnaryBuilder::<protocol::Answer<protocol::RefRenewal>>::new_unchecked(
                self.client()?,
                handlers::holds::REF_RENEW,
            )
            .payload(request)?
            .worker(handle.owner().worker_id())
            .timeout(reader::CALL_TIMEOUT)
            .send()
            .await?;
        match answer {
            Ok(protocol::RefRenewal::Renewed { .. }) => Ok(()),
            Ok(protocol::RefRenewal::Ended) | Err(protocol::Refusal::NotFound) => Err(ended()),
            Err(protocol::Refusal::NotMine { this }) => Err(anyhow::anyhow!(
                "{this} answered for {handle}, which names another instance"
            )),
            Err(protocol::Refusal::ShuttingDown) => {
                Err(anyhow::anyhow!("the owner of {handle} is shutting down"))
            }
        }
    }

    /// Backs [`Velo::ref_handle`](crate::Velo::ref_handle), whose docs
    /// carry the contract.
    pub(crate) async fn add_ref(
        &self,
        handle: DataHandle,
        ttl: std::time::Duration,
    ) -> Result<anchor::OwnedHandle> {
        let started = Instant::now();
        let result = if self.is_local(&handle) {
            self.add_ref_local(handle, ttl)
        } else {
            self.add_ref_remote(handle, ttl).await
        };
        self.record(RendezvousOp::Ref, started, result.is_ok());
        result
    }

    /// A reference to this instance's own payload. A draining instance
    /// refuses it, as its transport gate refuses the remote call. A call
    /// that races the start of the drain can still get one. The drain does
    /// not wait for an application's references, so that changes no wait.
    fn add_ref_local(
        &self,
        handle: DataHandle,
        ttl: std::time::Duration,
    ) -> Result<anchor::OwnedHandle> {
        if self.messenger()?.backend().shutdown_state().is_draining() {
            anyhow::bail!("the owner of {handle} is shutting down");
        }
        self.store
            .add_ref(&handle, store::holds::new_hold_id(), ttl)
            .map(|(ref_id, _)| anchor::OwnedHandle::new(handle, ref_id))
            .map_err(Into::into)
    }

    async fn add_ref_remote(
        &self,
        handle: DataHandle,
        ttl: std::time::Duration,
    ) -> Result<anchor::OwnedHandle> {
        let request = protocol::RvRefAddRequest {
            handle,
            ttl_ms: handlers::holds::millis(ttl),
        };
        // A unary call has no deadline of its own.
        let answer =
            crate::TypedUnaryBuilder::<protocol::Answer<protocol::RefGrant>>::new_unchecked(
                self.client()?,
                handlers::holds::REF_ADD,
            )
            .payload(request)?
            .worker(handle.owner().worker_id())
            .timeout(reader::CALL_TIMEOUT)
            .send()
            .await?;
        match answer {
            Ok(grant) => Ok(anchor::OwnedHandle::new(handle, grant.ref_id)),
            Err(protocol::Refusal::NotFound) => {
                Err(anyhow::anyhow!("{handle} is not staged at its owner"))
            }
            Err(protocol::Refusal::NotMine { this }) => Err(anyhow::anyhow!(
                "{this} answered for {handle}, which names another instance"
            )),
            Err(protocol::Refusal::ShuttingDown) => {
                Err(anyhow::anyhow!("the owner of {handle} is shutting down"))
            }
        }
    }

    /// Backs [`Velo::release`](crate::Velo::release), whose docs carry the
    /// contract.
    pub(crate) async fn release_ref(&self, owned: anchor::OwnedHandle) -> Result<()> {
        let started = Instant::now();
        let handle = owned.handle();
        let result = if self.is_local(&handle) {
            self.store
                .drop_ref(&handle, owned.ref_id())
                .map_err(Into::into)
        } else {
            match self.client() {
                Ok(client) => drop_ref_remote(client, handle, owned.ref_id(), None).await,
                Err(e) => Err(e),
            }
        };
        self.record(RendezvousOp::Release, started, result.is_ok());
        result
    }

    /// Count one rendezvous call and its time.
    fn record(&self, op: RendezvousOp, started: Instant, ok: bool) {
        if let Some(m) = &self.metrics {
            let outcome = if ok {
                HandlerOutcome::Success
            } else {
                HandlerOutcome::Error
            };
            m.record_rendezvous_operation(op, outcome, started.elapsed());
        }
    }

    /// The deadline of a staged message's reference when its send has none.
    pub(crate) fn handoff_timeout(&self) -> std::time::Duration {
        self.store.handoff_timeout()
    }

    /// Drop the hand-off `owned` of an anchor this instance holds. A second
    /// drop changes nothing and is not an error.
    pub(crate) fn drop_local_ref(
        &self,
        owned: &anchor::OwnedHandle,
    ) -> Result<(), handle::HandleRefusal> {
        self.store.drop_ref(&owned.handle(), owned.ref_id())
    }

    /// Take the hand-off `owned` of an anchor this instance holds: its
    /// bytes, then its reference goes. No attach, because the bytes are in
    /// this process: a heap body is the same `Bytes`, and an arena body is
    /// copied out.
    pub(crate) fn take_local(&self, owned: &anchor::OwnedHandle) -> Result<Bytes> {
        let handle = owned.handle();
        let bytes = self.store.view_anchor(&handle)?.body.to_bytes();
        // The reference goes whether or not the bytes could be read.
        self.store.drop_ref(&handle, owned.ref_id())?;
        bytes.ok_or_else(|| anyhow::anyhow!("the bytes of {handle} could not be read"))
    }

    /// Drop the hand-off `ref_id` of `handle` at its remote owner, from a
    /// task of its own, so that nothing waits for the answer. Over `route`
    /// when there is one, and otherwise over the owner's primary. Best
    /// effort: the reference's deadline ends it anyway.
    pub(crate) fn drop_ref_detached(
        &self,
        handle: DataHandle,
        ref_id: store::holds::HoldId,
        route: Option<reader::TransferRoute>,
    ) {
        let (Ok(client), Some(link)) = (self.client(), self.messenger_lock.get()) else {
            return;
        };
        link.task_runtime.spawn(async move {
            if let Err(error) = drop_ref_remote(client, handle, ref_id, route).await {
                tracing::debug!(%handle, %error, "rendezvous: could not drop a reference a take gave up");
            }
        });
    }

    /// Count one read of staged data: its outcome and its time, and its
    /// bytes when it read them.
    pub(crate) fn record_get(&self, started: Instant, read: Option<usize>) {
        if let Some(m) = &self.metrics {
            let outcome = if read.is_some() {
                HandlerOutcome::Success
            } else {
                HandlerOutcome::Error
            };
            m.record_rendezvous_operation(RendezvousOp::Get, outcome, started.elapsed());
            if let Some(len) = read {
                m.record_rendezvous_bytes(RendezvousOp::Get, len);
            }
        }
    }

    /// Whether `handle` names data this instance staged.
    pub(crate) fn is_local(&self, handle: &DataHandle) -> bool {
        handle.owner() == self.store.owner()
    }

    /// Bind the RDMA registry.
    ///
    /// Called once, by `VeloBuilder::build`, after the transports have started
    /// and the registry exists. Mirrors `messenger_lock`: the manager is
    /// constructed before the thing it needs, and the binding is a set-once.
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    pub(crate) fn set_rdma_context(
        &self,
        registry: Arc<rdma::RdmaRegistry>,
        config: rdma::RdmaRendezvousConfig,
        transport: velo_ext::TransportKey,
    ) -> Result<()> {
        let key = registry.backend_key().to_string();
        let backend = descriptor::DescriptorBackend::from_key(&key)
            .ok_or_else(|| anyhow::anyhow!("rdma backend {key:?} has no wire discriminator"))?;
        let ctx = RdmaContext {
            registry,
            config,
            backend,
            transport,
        };
        if self.store.set_rdma(ctx).is_err() {
            anyhow::bail!("set_rdma_context called twice");
        }
        Ok(())
    }

    /// Set the cutoff of shutdown's rendezvous drain. Under
    /// `Timeout(budget)` it is now plus `budget`: no renewal or pull moves a
    /// deadline past it, and the drain stops waiting there. `WaitForever`
    /// sets none, and neither does a budget past the clock's range.
    ///
    /// Each call replaces the cutoff of the call before it, so a shutdown
    /// that follows a cancelled one keeps its own budget.
    ///
    /// Called by `Velo::shutdown` before the messenger drain, so the
    /// renewals during that drain are capped too.
    pub(crate) fn begin_shutdown(&self, policy: &velo_ext::ShutdownPolicy) {
        let cutoff = match *policy {
            velo_ext::ShutdownPolicy::Timeout(budget) => {
                self.store.clock().now().checked_add(budget)
            }
            _ => None,
        };
        self.store.set_cutoff(cutoff);
    }

    /// Wait for the rendezvous work that shutdown lets finish, then refuse
    /// new attaches.
    ///
    /// First it waits until no attach is live and no reference a send
    /// handed off is live, so a large message sent just before shutdown is
    /// read before teardown. Then it closes attaches, and waits until no
    /// attach is live: an attach granted just before the close gets its
    /// pulls and its done. No attach is granted after the close, so the
    /// second wait cannot start over. Each wait then waits for the handlers
    /// in flight, and both end at the cutoff, if one is set.
    ///
    /// Called by `Velo::shutdown` after the messenger drain, before teardown.
    pub(crate) async fn drain(&self, shutdown: &velo_ext::ShutdownState) {
        self.wait_for_holds(shutdown, true).await;
        self.store.close_attaches();
        self.wait_for_holds(shutdown, false).await;
    }

    /// Wait until no attach is live, and, with `sent`, no reference a send
    /// handed off is live. Then wait until no handler is in flight, and
    /// read the holds again. Ends at the cutoff.
    ///
    /// A handler in flight can still stage a send, or answer a done whose
    /// attach it already ended, so the count must reach zero after the
    /// holds are gone. The messenger's own wait returns at the first zero
    /// after it begins. A sample of the count can miss the zeros between the
    /// calls of a busy handler, and then holds shutdown for as long as that
    /// handler stays busy.
    async fn wait_for_holds(&self, shutdown: &velo_ext::ShutdownState, sent: bool) {
        let cutoff = self.store.cutoff();
        let live =
            |wait: store::holds::DrainWait| wait.attaches > 0 || (sent && wait.sent_refs > 0);
        loop {
            let now = self.store.clock().now();
            if cutoff.is_some_and(|cutoff| now >= cutoff) {
                return;
            }
            let wait = self.store.drain_wait(now);
            if live(wait) {
                let wake = [wait.next, cutoff]
                    .into_iter()
                    .flatten()
                    .fold(now + DRAIN_POLL, Instant::min);
                tokio::time::sleep(wake.saturating_duration_since(now)).await;
                continue;
            }
            #[cfg(test)]
            self.store.note_drain_quiet();
            // The wait ends on a SeqCst load of zero, after every handler in
            // flight dropped its guard. What they staged is then in the
            // store for the read below.
            let drained = shutdown.wait_for_drain();
            match cutoff {
                Some(cutoff) => {
                    let left = cutoff.saturating_duration_since(self.store.clock().now());
                    if tokio::time::timeout(left, drained).await.is_err() {
                        return;
                    }
                }
                None => drained.await,
            }
            if !live(self.store.drain_wait(self.store.clock().now())) {
                return;
            }
        }
    }

    /// Stop the store's sweep of hold deadlines.
    ///
    /// Called by `Velo::shutdown` after the rendezvous drain, so the sweep
    /// ends the holds that lapse during it. Cancelling is not a join: a
    /// sweep already running may still finish, and it ends holds through
    /// the same store operations a done uses.
    pub(crate) fn shutdown(&self) {
        self.store.stop_reaper();
    }

    /// Arm one fault on the next RDMA transfer this instance performs.
    ///
    /// The fallback paths are the ones that must not rot, and every condition
    /// that reaches them is either impossible to provoke over `UCX_TLS=tcp` (a
    /// GET that fails) or impossible to provoke at all without a peer that
    /// lies (an arena place with no offer). Arming the condition here tests
    /// *velo's* response to it.
    ///
    /// One-shot: the next transfer takes it and clears it. Sticky would pass
    /// today only because the fallback reads by chunks and posts no second
    /// GET, a property of the code under test, which is not something a test
    /// should quietly rely on.
    #[cfg(all(target_os = "linux", feature = "ucx", feature = "test-helpers"))]
    #[doc(hidden)]
    pub fn arm_rdma_hook(&self, hook: RdmaTestHook) {
        if matches!(hook, RdmaTestHook::AnswerWithoutOffer) {
            self.store.arm_answer_without_offer();
            return;
        }
        *self.test_hook.lock() = Some(hook);
    }

    /// Where an armed fault waits. The reader takes a transfer fault only
    /// when it posts its GETs, so a read by chunks leaves it armed.
    #[cfg(all(target_os = "linux", feature = "ucx", feature = "test-helpers"))]
    pub(crate) fn fault_slot(&self) -> Arc<parking_lot::Mutex<Option<RdmaTestHook>>> {
        Arc::clone(&self.test_hook)
    }

    /// Pin the transport route for one remote transfer before its first frame.
    ///
    /// A named transfer resolves the named transport key on this node. An
    /// unnamed transfer resolves the owner's current primary transport once
    /// so the attach and every chunk stay on that route. Either discovers an
    /// owner this node does not hold first, when discovery is configured, so
    /// the RDMA offer can see the owner. A frame with no payload goes on the
    /// route first and can leave it: see [`reader::route_lost`].
    pub(crate) async fn transfer_route(
        &self,
        worker: WorkerId,
        named: Option<&str>,
    ) -> Result<reader::TransferRoute> {
        let backend = Arc::clone(self.messenger()?.backend());
        let found = match backend.try_translate_worker_id(worker) {
            Ok(instance) => Ok(instance),
            Err(_) if backend.has_peer_discovery() => Ok(backend
                .resolve_peer(
                    crate::transports::PeerKey::Worker(worker),
                    None,
                    crate::transports::LookupFor::Send,
                )
                .await?),
            Err(miss) => Err(miss),
        };
        // With no discovery, a named transfer to an owner this node does not
        // hold still goes, and its attach reports the miss. With discovery,
        // a failed lookup has already returned its error.
        if let Some(key) = named {
            return self.named_route(key);
        }
        let route = backend.primary_route(found?)?;
        Ok(reader::TransferRoute::primary(route))
    }

    /// The route of a transfer that names its transport. It needs no lookup
    /// of the owner.
    pub(crate) fn named_route(&self, key: &str) -> Result<reader::TransferRoute> {
        let route = self
            .messenger()?
            .backend()
            .transport_route(&velo_ext::TransportKey::from(key))?;
        Ok(reader::TransferRoute::named(route))
    }

    /// Backs [`Velo::alloc_pinned_writer`](crate::Velo::alloc_pinned_writer).
    ///
    /// # Errors
    ///
    /// [`NotConfigured`](rdma::RdmaError::NotConfigured) without an arena,
    /// [`ArenaFull`](rdma::RdmaError::ArenaFull) when the arena has no room,
    /// [`OutOfRange`](rdma::RdmaError::OutOfRange) for a zero length.
    ///
    /// Unlike the staging APIs there is no fallback here, because there is
    /// nothing to fall back *to*: the caller asked for registered memory
    /// specifically, and an ordinary `Vec` would silently not be one. A caller
    /// that can live with a copy should use [`Get::bytes`](crate::Get::bytes),
    /// which still rides the RDMA path.
    ///
    /// Dropping the writer releases its claim on the arena space, but a
    /// transfer into it that is still outstanding holds a claim of its own, so
    /// the space comes back when the *later* of the two lets go, and never
    /// while a NIC write is still landing.
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    pub async fn alloc_pinned_writer(
        &self,
        len: usize,
    ) -> Result<write::PinnedWriter, rdma::RdmaError> {
        let ctx = self.store.rdma().ok_or(rdma::RdmaError::NotConfigured)?;
        Ok(write::PinnedWriter::new(ctx.registry.alloc_pinned(len)?))
    }

    /// Get direct access to the data store (for transparent mode integration).
    #[cfg(any(
        test,
        feature = "test-helpers",
        all(target_os = "linux", feature = "ucx")
    ))]
    #[doc(hidden)]
    pub fn data_store(&self) -> &Arc<store::DataStore> {
        &self.store
    }
}

/// Drop the hand-off `ref_id` of `handle` at its owner, over `route` when
/// there is one. When this node no longer has the owner on that route, the
/// drop goes once more with no route. A reference that is already gone is
/// not an error.
async fn drop_ref_remote(
    client: Arc<crate::messenger::ActiveMessageClient>,
    handle: DataHandle,
    ref_id: store::holds::HoldId,
    route: Option<reader::TransferRoute>,
) -> Result<()> {
    let send = |route: Option<reader::TransferRoute>| -> Result<_> {
        let mut call = crate::TypedUnaryBuilder::<protocol::Answer<()>>::new_unchecked(
            Arc::clone(&client),
            handlers::holds::REF_DROP,
        )
        .payload(protocol::RvRefDropRequest { handle, ref_id })?
        .worker(handle.owner().worker_id())
        // A unary call has no deadline of its own.
        .timeout(reader::CALL_TIMEOUT);
        if let Some(route) = route {
            call = call.route(route.route);
            if let Some(headers) = protocol::transfer_headers(route.named) {
                call = call.headers(headers);
            }
        }
        Ok(call.send())
    };
    let answer = match send(route)?.await {
        Err(e) if route.is_some() && reader::route_lost(&e) => send(None)?.await,
        other => other,
    };
    match answer? {
        Ok(()) | Err(protocol::Refusal::NotFound) => Ok(()),
        Err(protocol::Refusal::NotMine { this }) => Err(anyhow::anyhow!(
            "{this} answered for {handle}, which names another instance"
        )),
        Err(protocol::Refusal::ShuttingDown) => {
            Err(anyhow::anyhow!("the owner of {handle} is shutting down"))
        }
    }
}
