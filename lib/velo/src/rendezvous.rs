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
// The lease API has no caller now. It goes with the lease handlers.
#[allow(dead_code)]
pub(crate) mod consumer;
/// The RDMA transfer descriptor. Runtime-internal: it is a wire format velo
/// owns end to end, and nothing outside the crate constructs or reads one.
///
/// Deliberately *not* feature-gated even though only the RDMA path produces or
/// consumes one. It is pure byte manipulation with no dependency on a backend,
/// and keeping it unconditional keeps its round-trip and strict-decode tests
/// running in every build — including the builds that cannot produce a
/// descriptor, which are exactly the ones that would not notice the format
/// drifting. The `allow` is the price of that, and it is one decision stated
/// here rather than an attribute on each item.
#[allow(dead_code)]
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
mod reclaim_tests;
#[cfg(test)]
mod ttl_tests;
// The RDMA registration layer, gated exactly as `transports::ucx` is.
#[cfg(all(target_os = "linux", feature = "ucx"))]
pub mod rdma;
pub(crate) mod read;
pub(crate) mod reader;
pub(crate) mod store;
pub(crate) mod transparent;
pub(crate) mod write;

// Their public path is the crate root (`velo::DataHandle`, ...).
pub(crate) use handle::DataHandle;
pub(crate) use protocol::DataMetadata;
pub(crate) use store::RegisterOptions;
pub(crate) use transparent::{RendezvousResolver, RendezvousStager};
pub(crate) use write::RendezvousWrite;

use std::sync::{Arc, OnceLock, Weak};
use std::time::Instant;

use crate::observability::{HandlerOutcome, RendezvousOp, VeloMetrics};
use anyhow::Result;
use bytes::Bytes;
use velo_ext::{InstanceId, WorkerId};

/// Central manager for rendezvous data staging and retrieval.
///
/// Each Velo worker creates one `RendezvousManager`. It owns the [`DataStore`](store::DataStore)
/// for locally staged data and provides methods for both owner-side (register) and
/// consumer-side (get, release) operations.
pub(crate) struct RendezvousManager {
    /// The data store holding staged slots and active transfers. It knows the
    /// instance it stages for, which decides whether a handle is local.
    store: Arc<store::DataStore>,
    /// Messenger and its runtime, set once via `register_handlers()`.
    messenger_lock: OnceLock<MessengerLink>,
    /// Optional Prometheus metrics.
    metrics: Option<Arc<VeloMetrics>>,
    /// Stops the RDMA lease reaper. Cancelled by `Velo::shutdown` before the
    /// messenger drain.
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    reaper_shutdown: tokio_util::sync::CancellationToken,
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
/// Its runtime handle is kept beside it, so a local lease can name the runtime
/// without upgrading the messenger on every get.
struct MessengerLink {
    messenger: Weak<crate::messenger::Messenger>,
    runtime: tokio::runtime::Handle,
}

/// A condition to force on the next RDMA transfer, for tests.
///
/// Every variant is something that either cannot happen over `UCX_TLS=tcp` or
/// cannot happen without a peer that misbehaves — and every one of them has a
/// velo-side response this phase is responsible for. Arming it is how those
/// responses stay covered.
///
/// Behind `test-helpers`, so it is not part of a release build's surface,
/// and hidden, so that `cargo semver-checks`, which builds with every
/// feature, does not count it either.
#[cfg(all(target_os = "linux", feature = "ucx", feature = "test-helpers"))]
#[doc(hidden)]
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum RdmaTestHook {
    /// Overwrite the received descriptor's backend discriminator with one no
    /// build knows.
    UnknownBackend,
    /// Drop the descriptor's last byte, so its key length overstates what
    /// follows.
    TruncateDescriptor,
    /// Append a byte the framing cannot account for.
    TrailingByte,
    /// Overstate the descriptor's declared key length without changing its
    /// bytes.
    LyingKeyLength,
    /// Fail the transfer after the descriptor has decoded, as an RDMA lane
    /// would on a remote access error.
    FailGet,
    /// Delay the transfer.
    ///
    /// **Not a failure.** A transfer that takes longer than half a lease
    /// deadline is the condition the renewal ticker exists for, and over
    /// `UCX_TLS=tcp` on a loopback there is no honest way to produce one.
    SlowGet(std::time::Duration),
    /// Hold the transfer until the test opens the gate.
    ///
    /// **Not a failure**, and not a delay. A test that checks what holds while
    /// a transfer runs must not race the transfer's end. A delay of any
    /// length can end before a slow test thread makes its check.
    HoldGet(RdmaGetGate),
    /// Owner-side fault: answer the next `_rv_acquire` with an RDMA descriptor
    /// even when the consumer sent no offer.
    AnswerWithoutOffer,
}

/// Take the fault armed in `slot` if it is a transfer fault.
#[cfg(all(target_os = "linux", feature = "ucx", feature = "test-helpers"))]
pub(crate) fn take_get_fault(
    slot: &parking_lot::Mutex<Option<RdmaTestHook>>,
) -> Option<RdmaTestHook> {
    let mut slot = slot.lock();
    match slot.as_ref() {
        Some(hook) if !hook.is_descriptor_fault() => slot.take(),
        _ => None,
    }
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

#[cfg(all(target_os = "linux", feature = "ucx", feature = "test-helpers"))]
impl RdmaTestHook {
    /// Whether this fault applies to the descriptor rather than the transfer.
    fn is_descriptor_fault(&self) -> bool {
        matches!(
            self,
            Self::UnknownBackend
                | Self::TruncateDescriptor
                | Self::TrailingByte
                | Self::LyingKeyLength
        )
    }

    /// Apply a descriptor fault to the bytes the owner sent.
    ///
    /// Deliberately operates on the encoded form rather than on a decoded
    /// struct: what is under test is the decoder's accounting of the bytes on
    /// the wire, and re-encoding a mutated struct would only ever produce blobs
    /// the encoder considers well-formed.
    // The lease API has no caller now. It goes with the lease handlers.
    #[allow(dead_code)]
    fn corrupt(&self, mut descriptor: Vec<u8>) -> Vec<u8> {
        match self {
            Self::UnknownBackend => {
                if let Some(byte) = descriptor.first_mut() {
                    *byte = 0xEE;
                }
            }
            Self::TruncateDescriptor => {
                descriptor.pop();
            }
            Self::TrailingByte => descriptor.push(0),
            Self::LyingKeyLength => {
                // The `rkey_len` field sits at the end of the fixed header.
                let at = descriptor::HEADER_LEN - 2;
                if descriptor.len() >= descriptor::HEADER_LEN {
                    descriptor[at..at + 2].copy_from_slice(&u16::MAX.to_le_bytes());
                }
            }
            Self::FailGet | Self::SlowGet(_) | Self::HoldGet(_) | Self::AnswerWithoutOffer => {}
        }
        descriptor
    }
}

/// The RDMA registry and the policy the rendezvous protocol applies to it.
///
/// Bound late — the registry wraps an RMA endpoint on a transport that must
/// have started first — and held by the [`DataStore`](store::DataStore), which
/// is the one thing the `_rv_acquire` handler closure already has an `Arc` to.
/// See the field's own docs for why capturing the manager instead would be a
/// reference cycle.
#[cfg(all(target_os = "linux", feature = "ucx"))]
pub(crate) struct RdmaContext {
    /// The registration layer: the arena pool, the external regions, the GET.
    pub(crate) registry: Arc<rdma::RdmaRegistry>,
    /// Thresholds, the kill switch, and the lease deadline.
    pub(crate) config: rdma::RdmaRendezvousConfig,
    /// The wire discriminator for `registry`'s backend, resolved once at bind
    /// time rather than re-parsed from a string on every acquire.
    pub(crate) backend: descriptor::DescriptorBackend,
    /// The key of the UCX transport whose endpoint owns `registry`.
    pub(crate) transport: velo_ext::TransportKey,
}

// The lease API has no caller now. It goes with the lease handlers.
#[allow(dead_code)]
impl RendezvousManager {
    /// Create a new `RendezvousManager` for the given instance.
    #[cfg(test)]
    pub fn new(instance_id: InstanceId) -> Self {
        Self::build(
            instance_id,
            None,
            store::DEFAULT_CHUNKED_LEASE_TIMEOUT,
            store::HoldTimeouts::default(),
        )
    }

    /// Create a new `RendezvousManager` with metrics.
    #[cfg(test)]
    pub fn with_metrics(instance_id: InstanceId, metrics: Arc<VeloMetrics>) -> Self {
        Self::build(
            instance_id,
            Some(metrics),
            store::DEFAULT_CHUNKED_LEASE_TIMEOUT,
            store::HoldTimeouts::default(),
        )
    }

    /// A manager whose store gives `chunked_lease_timeout` to a chunked lease
    /// whose consumer asks for no deadline, and `holds` to its attaches and
    /// receipts.
    pub(crate) fn build(
        instance_id: InstanceId,
        metrics: Option<Arc<VeloMetrics>>,
        chunked_lease_timeout: std::time::Duration,
        holds: store::HoldTimeouts,
    ) -> Self {
        Self {
            store: Arc::new(
                store::DataStore::with_metrics(instance_id, metrics.clone())
                    .with_chunked_lease_timeout(chunked_lease_timeout)
                    .with_hold_timeouts(holds),
            ),
            messenger_lock: OnceLock::new(),
            metrics,
            #[cfg(all(target_os = "linux", feature = "ucx"))]
            reaper_shutdown: tokio_util::sync::CancellationToken::new(),
            #[cfg(all(target_os = "linux", feature = "ucx", feature = "test-helpers"))]
            test_hook: Arc::default(),
            #[cfg(all(target_os = "linux", feature = "ucx"))]
            arena_cache: Arc::default(),
            renewer: Arc::default(),
            #[cfg(all(test, target_os = "linux", feature = "ucx"))]
            reader_seam: parking_lot::Mutex::default(),
        }
    }

    /// Keeps this instance's attaches alive while their reads run.
    pub(crate) fn renewer(&self) -> &Arc<reader::Renewer> {
        &self.renewer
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
    /// Must be called exactly once. Registers seven underscore-prefixed
    /// lease handlers: `_rv_metadata`, `_rv_acquire`, `_rv_pull`, `_rv_ref`,
    /// `_rv_detach`, `_rv_release`, `_rv_lease_renew`. Beside them it
    /// registers the seven handlers of the hold protocol
    /// ([`handlers::holds`]): `_rv_attach`, `_rv_renew`, `_rv_done`,
    /// `_rv_chunk`, `_rv_ref_add`, `_rv_ref_drop`, `_rv_ref_renew`.
    ///
    /// All fourteen are registered unconditionally, including on a build
    /// without the RDMA path. `_rv_lease_renew` on such an owner is a no-op that logs
    /// at `debug` — no lease it grants ever carries a deadline — and that is
    /// the point: a consumer must not have to know whether the owner can grant
    /// RDMA leases before it is allowed to send a keepalive, and a handler that
    /// existed only in some builds would turn a benign fire-and-forget into an
    /// "unknown handler" error in exactly the mixed deployment the
    /// `#[serde(default)]` discipline exists to survive.
    pub fn register_handlers(
        self: &Arc<Self>,
        messenger: Arc<crate::messenger::Messenger>,
    ) -> Result<()> {
        use handlers::{
            create_rv_acquire_handler, create_rv_detach_handler, create_rv_lease_renew_handler,
            create_rv_metadata_handler, create_rv_pull_handler, create_rv_ref_handler,
            create_rv_release_handler,
        };

        // A pull and its lease (acquire, pull, detach, release, renew) serve a
        // payload staged before the drain, such as a large record or response
        // already in flight, so the drain gate lets them through. A draining
        // owner answers such an acquire chunked, never by RDMA; see
        // `rdma_response`. `_rv_metadata` and `_rv_ref` start a new consumer,
        // which is new work, so they stay gated.
        messenger
            .register_streaming_handler(create_rv_metadata_handler(Arc::clone(&self.store)))?;
        messenger
            .register_drain_exempt_handler(create_rv_acquire_handler(Arc::clone(&self.store)))?;
        messenger.register_drain_exempt_handler(create_rv_pull_handler(Arc::clone(&self.store)))?;
        messenger.register_streaming_handler(create_rv_ref_handler(Arc::clone(&self.store)))?;
        messenger
            .register_drain_exempt_handler(create_rv_detach_handler(Arc::clone(&self.store)))?;
        messenger
            .register_drain_exempt_handler(create_rv_release_handler(Arc::clone(&self.store)))?;
        messenger.register_drain_exempt_handler(create_rv_lease_renew_handler(Arc::clone(
            &self.store,
        )))?;

        // The hold protocol. Every handler but `_rv_ref_add` serves a read of
        // a payload staged before the drain. A new reference is new work, so
        // the drain gate refuses it.
        {
            use handlers::holds::{
                create_rv_attach_handler, create_rv_chunk_handler, create_rv_done_handler,
                create_rv_ref_add_handler, create_rv_ref_drop_handler, create_rv_ref_renew_handler,
                create_rv_renew_handler,
            };
            let store = &self.store;
            messenger.register_drain_exempt_handler(create_rv_attach_handler(Arc::clone(store)))?;
            messenger.register_drain_exempt_handler(create_rv_renew_handler(Arc::clone(store)))?;
            messenger.register_drain_exempt_handler(create_rv_done_handler(Arc::clone(store)))?;
            messenger.register_drain_exempt_handler(create_rv_chunk_handler(Arc::clone(store)))?;
            messenger.register_streaming_handler(create_rv_ref_add_handler(Arc::clone(store)))?;
            messenger
                .register_drain_exempt_handler(create_rv_ref_drop_handler(Arc::clone(store)))?;
            messenger
                .register_drain_exempt_handler(create_rv_ref_renew_handler(Arc::clone(store)))?;
        }

        // Before the messenger link: a read that can reach an owner finds
        // the renewer able to start.
        self.renewer
            .set_link(Arc::downgrade(&messenger), messenger.runtime().clone());
        self.messenger_lock
            .set(MessengerLink {
                messenger: Arc::downgrade(&messenger),
                runtime: messenger.runtime().clone(),
            })
            .map_err(|_| anyhow::anyhow!("register_handlers called twice"))?;
        // The sweep of deadlines and time-to-live starts on this runtime, so
        // a payload staged by a send from outside any runtime is still swept.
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

    /// The messenger's runtime. A read's transfer task runs on it.
    fn runtime(&self) -> Result<tokio::runtime::Handle> {
        self.messenger_lock
            .get()
            .map(|link| link.runtime.clone())
            .ok_or_else(|| anyhow::anyhow!("Rendezvous messenger is unavailable"))
    }

    // -----------------------------------------------------------------------
    // Owner-side API
    // -----------------------------------------------------------------------

    /// Stage data at this worker and return a [`DataHandle`].
    ///
    /// The handle names this instance, a new anchor id and the length. Pass
    /// it to consumers via any channel (AM, event, typed message field).
    ///
    /// Default refcount is 1.
    pub fn register_data(&self, data: Bytes) -> DataHandle {
        self.stage(store::SlotBody::InMemory(data), None)
    }

    /// Stage data with options (TTL, etc.) and return a [`DataHandle`].
    pub fn register_data_with(&self, data: Bytes, opts: RegisterOptions) -> DataHandle {
        self.stage(store::SlotBody::InMemory(data), Some(opts))
    }

    /// Insert a body and account for it. The one place a slot is created.
    fn stage(&self, body: store::SlotBody, opts: Option<RegisterOptions>) -> DataHandle {
        let started = Instant::now();
        let data_len = body.total_len() as usize;
        let expires = opts.as_ref().is_some_and(|o| o.ttl.is_some());
        let handle = self.store.register_body(body, opts);
        if expires {
            store::ensure_reaper(&self.store);
        }
        if let Some(m) = &self.metrics {
            m.record_rendezvous_operation(
                RendezvousOp::Register,
                HandlerOutcome::Success,
                started.elapsed(),
            );
            m.record_rendezvous_bytes(RendezvousOp::Register, data_len);
        }
        handle
    }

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
            self.store
                .add_ref(&handle, store::holds::new_hold_id(), ttl)
                .map(|(ref_id, _)| anchor::OwnedHandle::new(handle, ref_id))
                .map_err(Into::into)
        } else {
            self.add_ref_remote(handle, ttl).await
        };
        self.record(RendezvousOp::Ref, started, result.is_ok());
        result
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
        route: Option<consumer::TransferRoute>,
    ) {
        let (Ok(client), Ok(runtime)) = (self.client(), self.runtime()) else {
            return;
        };
        runtime.spawn(async move {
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

    /// Backs [`Velo::register_data_pinned`](crate::Velo::register_data_pinned), whose docs
    /// carry the contract.
    pub async fn register_data_pinned(&self, data: &[u8]) -> DataHandle {
        #[cfg(all(target_os = "linux", feature = "ucx"))]
        if !data.is_empty()
            && let Some(ctx) = self.store.rdma()
        {
            use crate::observability::RdmaPathReason;
            if !ctx.config.enabled {
                self.store.record_path(RdmaPathReason::KillSwitch);
            } else {
                match ctx.registry.alloc_pinned(data.len()) {
                    Ok(mut buf) => {
                        // `alloc_pinned` hands back exactly the requested
                        // length, so this cannot be a partial copy.
                        buf.copy_from_slice(data);
                        return self.stage(
                            store::SlotBody::Pinned(pinned::PinnedSlot::from_pool(
                                buf,
                                ctx.backend,
                            )),
                            None,
                        );
                    }
                    Err(e) => {
                        self.store.record_path(rdma::refusal_reason(&e));
                        tracing::debug!(
                            bytes = data.len(),
                            error = %e,
                            "rendezvous: pinned staging refused; staging in plain memory"
                        );
                    }
                }
            }
        }
        self.register_data(Bytes::copy_from_slice(data))
    }

    /// Bind the RDMA registry and start the lease reaper.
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
        runtime: &tokio::runtime::Handle,
    ) -> Result<()> {
        let key = registry.backend_key().to_string();
        let backend = descriptor::DescriptorBackend::from_key(&key).ok_or_else(|| {
            anyhow::anyhow!("rdma backend {key:?} has no descriptor discriminator")
        })?;
        // Normalised *once*, here, so the owner's deadline and the milliseconds
        // on the wire cannot come from different numbers. See
        // `normalize_lease_timeout`.
        let mut config = config;
        config.lease_timeout = normalize_lease_timeout(config.lease_timeout);

        // Half the deadline. The floor keeps a tiny timeout from turning the
        // reaper into a spin. A lease is reaped no earlier than one timeout
        // after its last renewal, and normally within one timeout plus one
        // reaper period. The period is half the timeout, but at least 10 ms.
        // A busy runtime can delay a sweep further, so this is not a hard
        // bound. For a 1 ms lease the normal bound is 11 ms. A renewal that
        // arrives after a sweep found the lease due is refused, and the sweep
        // releases the lease.
        let period = (config.lease_timeout / 2).max(std::time::Duration::from_millis(10));

        let ctx = RdmaContext {
            registry: Arc::clone(&registry),
            config,
            backend,
            transport,
        };
        if self.store.set_rdma(ctx).is_err() {
            anyhow::bail!("set_rdma_context called twice");
        }

        // Weak on both sides: a `Velo` dropped without `shutdown` must
        // not be kept alive by its own reaper. The token is the orderly exit,
        // the upgrade failure is the backstop, so neither a forgotten shutdown
        // nor an abandoned runtime leaves the task holding a store.
        let store = Arc::downgrade(&self.store);
        let registry = Arc::downgrade(&registry);
        let token = self.reaper_shutdown.clone();
        runtime.spawn(async move {
            reap_expired_leases(store, registry, token, period).await;
        });
        Ok(())
    }

    /// Stop the lease reapers: the RDMA one, and the store's sweep of chunked
    /// lease deadlines and time-to-live.
    ///
    /// Called by `Velo::shutdown` before the messenger drain. Cancelling is not
    /// a join: a tick already running may still finish, and it ends leases
    /// through the same store operations a release uses.
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    pub(crate) fn shutdown(&self) {
        self.reaper_shutdown.cancel();
        self.store.stop_reaper();
    }

    /// Arm one fault on the next RDMA transfer this instance performs.
    ///
    /// The fallback paths are the ones that must not rot, and every condition
    /// that reaches them is either impossible to provoke over `UCX_TLS=tcp` (a
    /// GET that fails) or impossible to provoke at all without a peer that
    /// lies (a malformed descriptor). Arming the condition here tests *velo's*
    /// response to it, which is the part this phase owns.
    ///
    /// One-shot: the next transfer takes it and clears it. Sticky would pass
    /// today only because the fallback re-acquire carries no offer and so never
    /// sees a second descriptor — a property of the code under test, which is
    /// not something a test should quietly rely on.
    #[cfg(all(target_os = "linux", feature = "ucx", feature = "test-helpers"))]
    #[doc(hidden)]
    pub fn arm_rdma_hook(&self, hook: RdmaTestHook) {
        if matches!(hook, RdmaTestHook::AnswerWithoutOffer) {
            self.store.arm_answer_without_offer();
            return;
        }
        *self.test_hook.lock() = Some(hook);
    }

    /// Take an armed descriptor fault, if the armed one is a descriptor fault.
    ///
    /// Split from [`take_get_hook`](Self::take_get_hook) so one slot can hold
    /// either kind without a descriptor test consuming a GET fault or the
    /// reverse.
    #[cfg(all(target_os = "linux", feature = "ucx", feature = "test-helpers"))]
    fn take_descriptor_hook(&self) -> Option<RdmaTestHook> {
        let mut slot = self.test_hook.lock();
        match slot.as_ref() {
            Some(hook) if hook.is_descriptor_fault() => slot.take(),
            _ => None,
        }
    }

    /// Take an armed transfer fault, if the armed one is a transfer fault.
    #[cfg(all(target_os = "linux", feature = "ucx", feature = "test-helpers"))]
    fn take_get_hook(&self) -> Option<RdmaTestHook> {
        take_get_fault(&self.test_hook)
    }

    /// Where an armed fault waits. The reader takes a transfer fault only
    /// when it posts its GETs, so a read by chunks leaves it armed.
    #[cfg(all(target_os = "linux", feature = "ucx", feature = "test-helpers"))]
    pub(crate) fn fault_slot(&self) -> Arc<parking_lot::Mutex<Option<RdmaTestHook>>> {
        Arc::clone(&self.test_hook)
    }

    // -----------------------------------------------------------------------
    // Consumer-side API
    // -----------------------------------------------------------------------

    /// Query metadata about the data behind a handle (no lock acquired).
    ///
    /// For local handles, this is a DashMap lookup. For remote handles,
    /// sends a `_rv_metadata` typed unary to the owner.
    pub async fn metadata(&self, handle: DataHandle) -> Result<DataMetadata> {
        let started = Instant::now();
        let result = if self.is_local(&handle) {
            // Local fast-path
            self.store
                .check_handle(&handle)
                .map_err(anyhow::Error::from)
                .and_then(|local_id| {
                    self.store
                        .metadata(local_id)
                        .ok_or_else(|| anyhow::anyhow!("rendezvous handle not found: {handle}"))
                })
        } else {
            // Built in its own statement so the Messenger is dropped before the wait.
            let send = consumer::Consumer::metadata_request(self.messenger()?.client(), handle)?;
            send.send().await
        };
        if let Some(m) = &self.metrics {
            let outcome = if result.is_ok() {
                HandlerOutcome::Success
            } else {
                HandlerOutcome::Error
            };
            m.record_rendezvous_operation(RendezvousOp::Metadata, outcome, started.elapsed());
        }
        result
    }

    /// Pin the transport route for one remote transfer before its first frame.
    ///
    /// A named transfer resolves the named transport key on this node. An
    /// unnamed transfer resolves the owner's current primary transport once
    /// (discovering the worker first when discovery is configured) so the
    /// acquire and every pull stay on that route. A lease frame goes on it
    /// first and can leave it: see [`consumer::send_lease_frame`].
    pub(crate) async fn transfer_route(
        &self,
        worker: WorkerId,
        named: Option<&str>,
    ) -> Result<consumer::TransferRoute> {
        let backend = Arc::clone(self.messenger()?.backend());
        if let Some(key) = named {
            let route = backend.transport_route(&velo_ext::TransportKey::from(key))?;
            return Ok(consumer::TransferRoute::named(route));
        }
        let instance = match backend.try_translate_worker_id(worker) {
            Ok(instance) => instance,
            Err(_) if backend.has_peer_discovery() => {
                backend
                    .resolve_peer(
                        crate::transports::PeerKey::Worker(worker),
                        None,
                        crate::transports::LookupFor::Send,
                    )
                    .await?
            }
            Err(miss) => return Err(miss.into()),
        };
        let route = backend.primary_route(instance)?;
        Ok(consumer::TransferRoute::primary(route))
    }

    /// Pull data from a handle. Acquires a read lock on the owner side.
    ///
    /// Returns `(data, lease_id)`. The `lease_id` must be passed to
    /// [`detach()`](Self::detach) or [`release()`](Self::release) when done.
    ///
    /// For local handles: DashMap lookup + `Bytes::clone()` (cheap refcount bump).
    /// For remote handles: receiver-driven pull via `_rv_acquire` + `_rv_pull` AMs.
    pub async fn get(&self, handle: DataHandle) -> Result<(Bytes, u64)> {
        let (data, lease_id, _) = self.get_within(handle, u64::MAX, None, None).await?;
        Ok((data, lease_id))
    }

    /// As [`get`](Self::get), for the messenger's resolver: refuse a remote
    /// payload over `limit` bytes before anything of its size is allocated,
    /// and ask its owner to end a chunked lease that no pull renews within
    /// `lease_timeout`. See
    /// [`Consumer::get_within`](consumer::Consumer::get_within). A local
    /// handle is not checked: its bytes are already in this process.
    pub(crate) async fn get_within(
        &self,
        handle: DataHandle,
        limit: u64,
        lease_timeout: Option<std::time::Duration>,
        named: Option<&str>,
    ) -> Result<(Bytes, u64, Option<consumer::TransferRoute>)> {
        let started = Instant::now();
        let result = if self.is_local(&handle) {
            // Local fast-path: acquire lock and clone bytes
            let local_id = self.store.check_handle(&handle)?;
            let lease_id = self
                .store
                .acquire_read_lock(local_id)
                .ok_or_else(|| anyhow::anyhow!("rendezvous handle not found: {handle}"))?;
            let lease = self.lease_guard(handle, lease_id, None);
            let data = self
                .store
                .get_data(local_id)
                .ok_or_else(|| anyhow::anyhow!("slot vanished after lock acquire"))?;
            Ok((data, lease.disarm(), None))
        } else {
            match self.transfer_route(handle.owner().worker_id(), named).await {
                Ok(route) => {
                    consumer::Consumer::get_within(self, handle, limit, lease_timeout, route)
                        .await
                        .map(|(data, lease_id)| (data, lease_id, Some(route)))
                }
                Err(e) => Err(e),
            }
        };
        if let Some(m) = &self.metrics {
            let outcome = if result.is_ok() {
                HandlerOutcome::Success
            } else {
                HandlerOutcome::Error
            };
            m.record_rendezvous_operation(RendezvousOp::Get, outcome, started.elapsed());
            if let Ok((ref data, _, _)) = result {
                m.record_rendezvous_bytes(RendezvousOp::Get, data.len());
            }
        }
        result
    }

    /// Backs [`Velo::get_pinned`](crate::Velo::get_pinned), whose docs
    /// carry the contract.
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    pub async fn get_pinned(&self, handle: DataHandle) -> Result<(rdma::PinnedBuf, u64)> {
        let started = Instant::now();
        let result = if self.is_local(&handle) {
            // Local: there is no transfer to make zero-copy, so this is an
            // acquire plus a copy into an arena buffer. Offered anyway so a
            // caller can use one code path for handles that may be either.
            let local_id = self.store.check_handle(&handle)?;
            let lease_id = self
                .store
                .acquire_read_lock(local_id)
                .ok_or_else(|| anyhow::anyhow!("rendezvous handle not found: {handle}"))?;
            // Guarded from here: `NotConfigured` is a *documented* outcome of
            // this call on an instance with no UCX transport, so without the
            // guard the ordinary configuration leaked a deadline-free lease on
            // every single invocation.
            let lease = self.lease_guard(handle, lease_id, None);
            let data = self
                .store
                .get_data(local_id)
                .ok_or_else(|| anyhow::anyhow!("slot vanished after lock acquire"))?;
            let ctx = self.store.rdma().ok_or(rdma::RdmaError::NotConfigured)?;
            let mut buf = ctx.registry.alloc_pinned(data.len())?;
            buf.copy_from_slice(&data);
            Ok((buf, lease.disarm()))
        } else if !self
            .store
            .rdma()
            .is_some_and(|ctx| ctx.registry.has_arena())
        {
            // No arena means no buffer to return, so no byte moves.
            Err(rdma::RdmaError::NotConfigured.into())
        } else {
            match self.transfer_route(handle.owner().worker_id(), None).await {
                Ok(route) => consumer::Consumer::get_pinned(self, handle, route).await,
                Err(e) => Err(e),
            }
        };
        if let Some(m) = &self.metrics {
            let outcome = if result.is_ok() {
                HandlerOutcome::Success
            } else {
                HandlerOutcome::Error
            };
            m.record_rendezvous_operation(RendezvousOp::Get, outcome, started.elapsed());
            if let Ok((ref buf, _)) = result {
                m.record_rendezvous_bytes(RendezvousOp::Get, buf.len());
            }
        }
        result
    }

    /// Allocate a registered destination for [`get_into`](Self::get_into).
    ///
    /// The only [`RendezvousWrite`] a remote NIC can write into directly. Pass
    /// it to `get_into` and, where the owner answers with a descriptor, the
    /// transfer lands in it with no copy at all.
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

    /// Pull data from a handle into an explicit destination buffer.
    ///
    /// Returns `lease_id`. The caller must call [`detach()`](Self::detach) or
    /// [`release()`](Self::release) when done.
    ///
    /// A [`PinnedWriter`](write::PinnedWriter) destination is filled by the
    /// NIC with no copy; every other destination gets one copy out of a pooled
    /// buffer when the owner offers RDMA, and the chunk-by-chunk path when it
    /// does not.
    ///
    /// # Cancellation
    ///
    /// Dropping this future does not stop a transfer already in flight — UCX
    /// cannot recall one — so `dest` may still be written after the drop and
    /// must be treated as holding unspecified bytes. The destination's own arena
    /// space, where it has some, stays reserved until the backend finishes, so
    /// a cancelled transfer can never land in memory the arena has since
    /// handed to somebody else.
    pub async fn get_into(
        &self,
        handle: DataHandle,
        dest: &mut impl RendezvousWrite,
    ) -> Result<u64> {
        let started = Instant::now();
        let result = if self.is_local(&handle) {
            // Local fast-path
            let local_id = self.store.check_handle(&handle)?;
            let lease_id = self
                .store
                .acquire_read_lock(local_id)
                .ok_or_else(|| anyhow::anyhow!("rendezvous handle not found: {handle}"))?;
            let lease = self.lease_guard(handle, lease_id, None);
            let data = self
                .store
                .get_data(local_id)
                .ok_or_else(|| anyhow::anyhow!("slot vanished after lock acquire"))?;
            dest.write_chunk(0, &data)?;
            Ok(lease.disarm())
        } else {
            match self.transfer_route(handle.owner().worker_id(), None).await {
                Ok(route) => consumer::Consumer::get_into(self, handle, dest, route).await,
                Err(e) => Err(e),
            }
        };
        if let Some(m) = &self.metrics {
            let outcome = if result.is_ok() {
                HandlerOutcome::Success
            } else {
                HandlerOutcome::Error
            };
            m.record_rendezvous_operation(RendezvousOp::Get, outcome, started.elapsed());
        }
        result
    }

    /// Increment the refcount on a handle (for additional consumers).
    pub async fn ref_handle(&self, handle: DataHandle) -> Result<()> {
        let started = Instant::now();
        let result = if self.is_local(&handle) {
            let local_id = self.store.check_handle(&handle)?;
            if !self.store.ref_increment(local_id) {
                anyhow::bail!("rendezvous handle not found: {handle}");
            }
            Ok(())
        } else {
            // Built in its own statement so the Messenger is dropped before the wait.
            let send = consumer::Consumer::ref_request(self.messenger()?.client(), handle)?;
            send.send().await.map(drop)
        };
        if let Some(m) = &self.metrics {
            let outcome = if result.is_ok() {
                HandlerOutcome::Success
            } else {
                HandlerOutcome::Error
            };
            m.record_rendezvous_operation(RendezvousOp::Ref, outcome, started.elapsed());
        }
        result
    }

    /// Release the read lock WITHOUT decrementing refcount. The handle remains
    /// alive and can be `get()`-ed again, unless its owner has already dropped
    /// its reference: then the last reader's detach frees the slot.
    pub async fn detach(&self, handle: DataHandle, lease_id: u64) -> Result<()> {
        let started = Instant::now();
        let result = if self.is_local(&handle) {
            let local_id = self.store.check_handle(&handle)?;
            match self
                .store
                .end_lease(lease_id, local_id, store::LeaseEnd::Detach)
            {
                store::LeaseOutcome::Consumed => Ok(()),
                outcome => {
                    anyhow::bail!(
                        "invalid or already-consumed lease {lease_id} for {handle}: {outcome:?}"
                    )
                }
            }
        } else {
            // Built in its own statement so the Messenger is dropped before the wait.
            let send = consumer::Consumer::detach_request(
                self.messenger()?.client(),
                handle,
                lease_id,
                None,
            )?;
            send.send().await
        };
        if let Some(m) = &self.metrics {
            let outcome = if result.is_ok() {
                HandlerOutcome::Success
            } else {
                HandlerOutcome::Error
            };
            m.record_rendezvous_operation(RendezvousOp::Detach, outcome, started.elapsed());
        }
        result
    }

    /// Release the read lock AND decrement refcount. Data is freed when both
    /// refcount and read_lock_count reach zero.
    pub async fn release(&self, handle: DataHandle, lease_id: u64) -> Result<()> {
        self.release_on(handle, lease_id, None).await
    }

    /// As [`release`](Self::release), sending the remote release over `route`
    /// when one was pinned for the transfer.
    pub(crate) async fn release_on(
        &self,
        handle: DataHandle,
        lease_id: u64,
        route: Option<consumer::TransferRoute>,
    ) -> Result<()> {
        let started = Instant::now();
        let result = if self.is_local(&handle) {
            let local_id = self.store.check_handle(&handle)?;
            match self
                .store
                .end_lease(lease_id, local_id, store::LeaseEnd::Release)
            {
                store::LeaseOutcome::Consumed => Ok(()),
                outcome => {
                    anyhow::bail!(
                        "invalid or already-consumed lease {lease_id} for {handle}: {outcome:?}"
                    )
                }
            }
        } else {
            // Taken in its own statement so the Messenger is dropped before the wait.
            let client = Arc::clone(self.messenger()?.client());
            consumer::end_lease_remote(
                &client,
                handle,
                lease_id,
                route,
                consumer::LeaseEndKind::Release,
            )
            .await
        };
        if let Some(m) = &self.metrics {
            let outcome = if result.is_ok() {
                HandlerOutcome::Success
            } else {
                HandlerOutcome::Error
            };
            m.record_rendezvous_operation(RendezvousOp::Release, outcome, started.elapsed());
        }
        result
    }

    /// Drop the owner's reference to a handle this worker staged. See
    /// [`Velo::unregister_data`](crate::Velo::unregister_data).
    ///
    /// A handle another worker staged is not this worker's to drop, and a
    /// synchronous call cannot reach that worker anyway, so it does nothing.
    pub(crate) fn unregister_data(&self, handle: DataHandle) -> bool {
        self.store
            .check_handle(&handle)
            .is_ok_and(|local_id| self.store.release_owner_reference(local_id))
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

    /// Take responsibility for a lease until it is handed back.
    ///
    /// Wrap every step between acquiring a lease and returning it; see
    /// [`LeaseGuard`] for why the alternative did not survive contact with a
    /// fourth error arm.
    ///
    /// `client` is what a remote lease is detached through; the caller passes
    /// the one it already holds. It is ignored for a local lease.
    pub(crate) fn lease_guard(
        &self,
        handle: DataHandle,
        lease_id: u64,
        client: Option<&Arc<crate::messenger::ActiveMessageClient>>,
    ) -> LeaseGuard {
        self.lease_guard_on(handle, lease_id, client, None)
    }

    pub(crate) fn lease_guard_on(
        &self,
        handle: DataHandle,
        lease_id: u64,
        client: Option<&Arc<crate::messenger::ActiveMessageClient>>,
        route: Option<consumer::TransferRoute>,
    ) -> LeaseGuard {
        // Locality comes from the handle, never from whether there is a
        // client: a remote get can lose its Messenger while it waits, and a
        // remote lease read as local would be released from this store, where
        // the owner's lease and slot ids can name a live lease of our own.
        let lease = if self.is_local(&handle) {
            Lease::Local
        } else {
            Lease::Remote(client.cloned(), route)
        };
        let runtime = self
            .messenger_lock
            .get()
            .map(|link| link.runtime.clone())
            .unwrap_or_else(tokio::runtime::Handle::current);
        LeaseGuard {
            store: Arc::clone(&self.store),
            lease,
            runtime,
            handle,
            lease_id,
            armed: true,
        }
    }
}

/// The smallest lease timeout that can be expressed on the wire.
///
/// `AcquireResponse::Rdma` carries the deadline in **milliseconds**, and zero is
/// the documented "no deadline" encoding, so anything under a millisecond
/// rounds to a value that means the opposite of what was configured.
#[cfg(all(target_os = "linux", feature = "ucx"))]
const MIN_LEASE_TIMEOUT: std::time::Duration = std::time::Duration::from_millis(1);

/// Bring a configured lease timeout up to something the wire can carry.
///
/// # The two realities that must not diverge
///
/// The owner sets its reaper deadline from a `Duration` and tells the consumer
/// about it in milliseconds. A sub-millisecond timeout satisfies the first and
/// truncates to `0` in the second — and `0` is not "very short", it is *no
/// deadline*, which is how an owner from before the reaper existed answers. So
/// the owner would arm a deadline the consumer was told did not exist: no
/// renewal ticker would start, the reaper would force-release the lease while
/// the GET was still running, and the freed arena space could be handed to the
/// next allocation while a peer's NIC was still writing into it. Silent wrong
/// data, from a config field with no validation on it.
///
/// Normalising here rather than at each use is the point: the deadline and the
/// wire value are then derived from one number by construction, and a future
/// third consumer of the timeout cannot reintroduce the split.
///
/// # A clamp is not an endorsement
///
/// This makes a degenerate config *defined*, not sensible. A one-millisecond
/// lease is still shorter than the five-millisecond renewal floor and the
/// ten-millisecond reaper floor, so live transfers under it will be reaped —
/// correctly, and as configured. See
/// [`RdmaRendezvousConfig::lease_timeout`](rdma::RdmaRendezvousConfig::lease_timeout)
/// for the range that actually works.
#[cfg(all(target_os = "linux", feature = "ucx"))]
fn normalize_lease_timeout(configured: std::time::Duration) -> std::time::Duration {
    if configured >= MIN_LEASE_TIMEOUT {
        return configured;
    }
    tracing::warn!(
        configured = ?configured,
        clamped_to = ?MIN_LEASE_TIMEOUT,
        "rendezvous: the configured RDMA lease timeout is below the millisecond the wire \
         format can carry, where it would encode as \"no deadline\" while the owner still \
         armed one. Clamping. A timeout this short will reap live transfers."
    );
    MIN_LEASE_TIMEOUT
}

/// Releases a lease a `get` acquired but never handed back to its caller.
/// It is armed from the acquire answer, so a dropped future ends the lease.
///
/// # Why a guard rather than cleanup on each error arm
///
/// Every `get` variant is *acquire a lease, then do some work, then return the
/// lease*. Each step between can fail — the slot vanished under the lock, this
/// instance has no arena to allocate a destination from, the arena was full,
/// the caller's buffer was too small — and each failure that returns without
/// the lease leaves the owner holding a read lock nobody will ever release.
///
/// For a lease with no deadline that is worse than an ordinary leak: the
/// reaper cannot reclaim it, so the slot lives for ever
/// (`store::tests::a_lease_the_store_grants_directly_has_no_deadline`). A
/// local lease has none. The failure modes that produce one are the unlucky
/// paths, so it would be invisible.
///
/// Hand-written cleanup on each arm is what let four of them drift apart in the
/// first place, and it cannot survive a fifth step being added later. The guard
/// makes releasing the default and returning it the deliberate act.
///
/// # What `Drop` can and cannot do
///
/// A *local* lease is released inline: it is a handful of map operations with
/// nothing to await, so it cannot fail to happen. A *remote* one needs
/// `_rv_detach` on the wire, which is async, so `Drop` spawns it on the runtime
/// captured at construction: `Drop` must not block inside a runtime worker.
///
/// The spawn is caught rather than trusted, because `Handle::spawn` panics on a
/// runtime that has already shut down and a panic inside `Drop` during an
/// unwind aborts the process.
///
/// # When the detach does not land
///
/// If that spawn does not land, a remote lease is not detached. What happens
/// next depends on the lease:
///
/// - An RDMA lease has a deadline. An RDMA GET whose caller was cancelled
///   drops this guard holding one when the GET ends. If the detach does not
///   land, the owner's reaper ends the lease no earlier than one timeout
///   after its last renewal, and normally within one timeout plus one reaper
///   period. The period is half the timeout, but at least 10 ms. A busy
///   runtime can delay a sweep further, so this is not a hard bound. For a
///   1 ms lease the normal bound is 11 ms.
/// - A chunked lease, taken by the fallback or by a `Ready` answer, has a
///   deadline too: the bound its fetch asked for (`_rv_lease_ms`), or else
///   the owner's `chunked_lease_timeout`, 30 s by default. The owner ends the
///   lease no earlier than one deadline after its last pull, and normally
///   within one sweep period, 100 ms, more. An owner whose default gives no
///   deadline, or an owner from before the default, keeps the lease for the
///   life of the slot.
///
/// The spawn fails only on an error path taken while the runtime shuts down.
#[must_use = "the lease is released when this is dropped; call disarm() to keep it"]
// The lease API has no caller now. It goes with the lease handlers.
#[allow(dead_code)]
pub(crate) struct LeaseGuard {
    store: Arc<store::DataStore>,
    lease: Lease,
    runtime: tokio::runtime::Handle,
    handle: DataHandle,
    lease_id: u64,
    armed: bool,
}

/// Where a guarded lease lives, and so how it is released.
// The lease API has no caller now. It goes with the lease handlers.
#[allow(dead_code)]
enum Lease {
    /// On this instance's own store, released without touching the network.
    Local,
    /// On another instance, detached through the client. `None` when the
    /// caller gave no client, so the lease cannot be detached from here.
    Remote(
        Option<Arc<crate::messenger::ActiveMessageClient>>,
        Option<consumer::TransferRoute>,
    ),
}

// The lease API has no caller now. It goes with the lease handlers.
#[allow(dead_code)]
impl LeaseGuard {
    /// Keep the lease and hand its id back. The success path.
    pub(crate) fn disarm(mut self) -> u64 {
        self.armed = false;
        self.lease_id
    }

    /// Fire one `_rv_lease_renew` keepalive from the guard's own client so
    /// renewal does not keep the `Messenger` alive. It goes as
    /// [`consumer::send_lease_frame`] sends it.
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    pub(crate) async fn renew(&self) {
        let (client, route) = match &self.lease {
            Lease::Remote(Some(client), route) => (client, *route),
            Lease::Remote(None, _) => {
                tracing::debug!(
                    handle = %self.handle,
                    lease = self.lease_id,
                    "rendezvous: skipping lease renewal because no client was given"
                );
                return;
            }
            Lease::Local => {
                debug_assert!(false, "RDMA GET lease guard should never be Local");
                return;
            }
        };
        let sent = consumer::send_lease_frame(
            route,
            |route| {
                let payload = serde_json::to_vec(&protocol::RvLeaseRenewRequest {
                    handle: self.handle,
                    lease_id: self.lease_id,
                })?;
                let builder = crate::messenger::client::builders::AmSendBuilder::new_unchecked(
                    Arc::clone(client),
                    "_rv_lease_renew",
                )
                .raw_payload(Bytes::from(payload))
                .worker(self.handle.owner().worker_id());
                Ok(match route {
                    Some(route) => builder.route(route.route),
                    None => builder,
                })
            },
            |error| {
                tracing::debug!(
                    lease = self.lease_id,
                    %error,
                    "rendezvous: lease renewal failed on its pinned route; sending it with no route"
                )
            },
        )
        .await;
        if let Err(e) = sent {
            tracing::debug!(
                lease = self.lease_id,
                error = %e,
                "rendezvous: lease renewal not delivered; the standing deadline still applies"
            );
        }
    }
}

impl Drop for LeaseGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let local_id = self.handle.id();
        let lease_id = self.lease_id;
        let handle = self.handle;

        let (client, route) = match std::mem::replace(&mut self.lease, Lease::Local) {
            Lease::Local => {
                self.store
                    .end_lease(lease_id, local_id, store::LeaseEnd::Detach);
                return;
            }
            Lease::Remote(Some(client), route) => (client, route),
            Lease::Remote(None, _) => {
                tracing::warn!(%handle, lease = lease_id,
                    "rendezvous: could not detach a lease after a failed get: no client was given, so \
                     the lease cannot be detached from here");
                return;
            }
        };

        tracing::debug!(
            %handle,
            lease = lease_id,
            "rendezvous: releasing a lease whose get did not complete"
        );
        // Sent from the client alone: the detach can wait on admission to an
        // owner that stopped answering, the likely reason this guard is armed,
        // and a task holding the Messenger there would keep its final drop, and
        // so its transport teardown, from ever happening.
        //
        // `AssertUnwindSafe` because the only thing this closure touches is a
        // runtime handle and the values it moves, and a panic from `spawn` leaves
        // neither observably half-updated.
        let spawned = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            self.runtime.spawn(async move {
                if let Err(e) = consumer::end_lease_remote(
                    &client,
                    handle,
                    lease_id,
                    route,
                    consumer::LeaseEndKind::Detach,
                )
                .await
                {
                    tracing::warn!(
                        %handle,
                        lease = lease_id,
                        error = %e,
                        "rendezvous: could not detach a lease after a failed get"
                    );
                }
            })
        }));
        if spawned.is_err() {
            tracing::warn!(
                %handle,
                lease = lease_id,
                "rendezvous: the runtime is gone, so this lease was not detached; the owner \
                 reclaims it when its deadline passes"
            );
        }
    }
}

/// The RDMA subsystem's periodic tick: force-release expired leases (D8),
/// and sample the backend's region count for its gauge. The period is set in
/// `set_rdma_context`.
///
/// # Why an RDMA lease has its own deadline
///
/// A chunked transfer is *visible*: every chunk is an inbound request, and a
/// consumer that died stops sending them, so the owner notices once no pull
/// renews the lease. An RDMA GET is issued by the consumer's NIC into the
/// owner's memory without the owner's CPU being involved at all — there is no
/// completion the owner sees, no error it is told about, and nothing to time
/// out. Only the consumer's renewals tell the owner that a GET still runs.
/// Without a deadline, a consumer that crashes between `_rv_acquire` and
/// `_rv_release` leaves the read lock and its reference held forever, and the
/// slot becomes immortal. That compounding leak is the failure an earlier
/// version shipped.
///
/// # Why the store's sweep shares the work
///
/// The store's own sweep reads the same deadlines. Both call
/// [`reap_expired_leases`](store::DataStore::reap_expired_leases), which says
/// how a lease that one of them takes is never lost to the other.
///
/// # Why the handles are weak
///
/// A `Velo` dropped without `shutdown` — a panic, a test that lets it
/// fall out of scope — must not be kept alive by its own reaper. The token is
/// the orderly exit; the upgrade failure is the backstop for every other way a
/// runtime ends.
#[cfg(all(target_os = "linux", feature = "ucx"))]
async fn reap_expired_leases(
    store: std::sync::Weak<store::DataStore>,
    registry: std::sync::Weak<rdma::RdmaRegistry>,
    token: tokio_util::sync::CancellationToken,
    period: std::time::Duration,
) {
    loop {
        tokio::select! {
            _ = token.cancelled() => return,
            _ = tokio::time::sleep(period) => {}
        }
        let Some(store) = store.upgrade() else { return };

        // Counts the leases it reaps and warns once, as the store's own
        // sweep does: either one can take a lease's bucket.
        store.reap_expired_leases(Instant::now());
        if let Some(m) = store.metrics() {
            // Sampled on the tick, so the gauge reads current at scrape time.
            if let Some(registry) = registry.upgrade()
                && let Some(regions) = registry.live_regions()
            {
                m.set_rdma_live_regions(regions);
            }
        }
    }
}

#[cfg(all(target_os = "linux", feature = "ucx", test))]
mod lease_timeout_tests {
    use super::*;
    use std::time::Duration;

    /// The normalisation is the single point where the owner's deadline and the
    /// wire's milliseconds are reconciled, so it is asserted on its own rather
    /// than only through a transfer.
    #[test]
    fn a_lease_timeout_always_survives_the_trip_to_milliseconds() {
        for degenerate in [
            Duration::ZERO,
            Duration::from_nanos(1),
            Duration::from_micros(1),
            Duration::from_micros(999),
        ] {
            let normalized = normalize_lease_timeout(degenerate);
            assert_eq!(normalized, MIN_LEASE_TIMEOUT, "{degenerate:?}");
            assert_ne!(
                normalized.as_millis(),
                0,
                "{degenerate:?} still encodes as \"no deadline\" on the wire"
            );
        }
        for sane in [
            Duration::from_millis(1),
            Duration::from_millis(250),
            Duration::from_secs(30),
        ] {
            assert_eq!(
                normalize_lease_timeout(sane),
                sane,
                "a usable timeout must be left alone"
            );
        }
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
    route: Option<consumer::TransferRoute>,
) -> Result<()> {
    let send = |route: Option<consumer::TransferRoute>| -> Result<_> {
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
            if let Some(headers) = protocol::transfer_headers(route.named, None) {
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
    }
}

#[cfg(test)]
mod lease_guard_tests {
    use super::*;

    /// A remote lease whose guard has no client must not be released from
    /// this instance's own store. Lease ids count from 1 on every instance,
    /// so the remote owner's lease id can name a live local lease, and the
    /// Messenger can drop while a remote get waits, leaving no client.
    #[tokio::test]
    async fn a_remote_lease_guard_never_touches_the_local_store() {
        let manager = RendezvousManager::new(InstanceId::new_v4());
        let local = manager.register_data(Bytes::from_static(b"local"));
        let slot = local.id();
        let lease = manager.data_store().acquire_read_lock(slot).unwrap();
        let remote = DataHandle::new(InstanceId::new_v4(), slot, local.len());
        drop(manager.lease_guard(remote, lease, None));
        assert_eq!(
            manager.data_store().consume_lease(lease, slot),
            store::LeaseOutcome::Consumed,
            "a remote lease guard released a local lease with the same ids"
        );
    }
}
