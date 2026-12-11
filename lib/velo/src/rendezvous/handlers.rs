// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Control-plane handler constructors for the rendezvous protocol.
//!
//! The handlers of the hold protocol are in [`holds`]. Until the readers move
//! to it, the lease handlers below serve every read.
//!
//! Seven lease handlers are registered on the owner side:
//! - [`create_rv_metadata_handler`]: lock-free metadata query
//! - [`create_rv_acquire_handler`]: acquires read lock, returns an RDMA
//!   descriptor or chunked transfer metadata
//! - [`create_rv_pull_handler`]: returns a specific chunk
//! - [`create_rv_ref_handler`]: increments refcount
//! - [`create_rv_detach_handler`]: releases read lock only
//! - [`create_rv_release_handler`]: releases read lock + decrements refcount
//! - [`create_rv_lease_renew_handler`]: pushes an RDMA lease's deadline out

use std::sync::Arc;
use std::time::Duration;

use crate::rendezvous::handle::HandleRefusal;
use crate::rendezvous::protocol::{
    AcquireResponse, RvAcquireRequest, RvDetachRequest, RvLeaseRenewRequest, RvMetadataRequest,
    RvPullRequest, RvRefRequest, RvReleaseRequest, requested_lease_timeout,
};
use crate::rendezvous::store::{
    DEFAULT_CHUNK_SIZE, DataStore, LeaseEnd, LeaseOutcome, ensure_reaper,
};

pub(crate) mod holds;

/// Build the `_rv_metadata` handler: returns [`DataMetadata`](crate::rendezvous::protocol::DataMetadata)
/// without acquiring a read lock.
pub fn create_rv_metadata_handler(store: Arc<DataStore>) -> crate::Handler {
    crate::Handler::typed_unary(
        "_rv_metadata",
        move |ctx: crate::TypedContext<RvMetadataRequest>| serve_metadata(&store, &ctx.input),
    )
    .build()
}

/// What the `_rv_metadata` handler answers to `request`.
fn serve_metadata(
    store: &DataStore,
    request: &RvMetadataRequest,
) -> anyhow::Result<crate::rendezvous::protocol::DataMetadata> {
    let handle = request.handle;
    let local_id = store.check_handle(&handle)?;
    match store.metadata(local_id) {
        Some(meta) => Ok(meta),
        None => anyhow::bail!("rendezvous handle not found: {handle}"),
    }
}

/// Build the `_rv_acquire` handler: acquires a read lock and answers with
/// either an RDMA descriptor or chunked transfer metadata.
///
/// The read lock is taken *first*, before either answer is composed, so the
/// slot cannot be freed between the decision and the response. Which answer the
/// consumer gets never changes what it must do afterwards: both carry a lease,
/// and both end in a detach or a release.
pub fn create_rv_acquire_handler(store: Arc<DataStore>) -> crate::Handler {
    crate::Handler::typed_unary(
        "_rv_acquire",
        move |ctx: crate::TypedContext<RvAcquireRequest>| {
            let backend = ctx.msg.backend();
            let draining = backend.shutdown_state().is_draining();
            let lease_timeout = requested_lease_timeout(ctx.headers.as_ref());
            // The pulls come in on the transport this acquire came in on, and
            // their replies go back over it: size the chunks for it. Before
            // the read lock, so a refusal leaves nothing held.
            let max_chunk = pull_chunk_limit(
                backend,
                ctx.sender_worker_id(),
                crate::transports::choice::request_origin(),
                crate::rendezvous::protocol::is_strict(ctx.headers.as_ref()),
                ctx.headers.as_ref(),
            )?;
            serve_acquire(&store, &ctx.input, lease_timeout, draining, max_chunk)
        },
    )
    .reads_origin()
    .strict_reply_when_marked()
    .build()
}

/// What the `_rv_acquire` handler does with a call's `request` and `headers`,
/// for a test that wraps the handler, for example to stall it. It answers as
/// an owner that is not draining.
#[cfg(feature = "test-helpers")]
#[doc(hidden)]
pub fn acquire_lease(
    store: &Arc<DataStore>,
    request: &RvAcquireRequest,
    headers: Option<&std::collections::HashMap<String, String>>,
) -> anyhow::Result<AcquireResponse> {
    serve_acquire(
        store,
        request,
        requested_lease_timeout(headers),
        false,
        DEFAULT_CHUNK_SIZE,
    )
}

/// The room an `_rv_acquire` answer needs after its reply header: the most
/// bytes the chunked answer encodes to, which a test below pins. The RDMA
/// answer is not counted: its lease always has a deadline, and a chunked
/// lease has none when the owner's default cannot be held by `Instant`.
pub(crate) const ACQUIRE_ANSWER_ROOM: usize = 160;

/// The largest chunk one `_rv_pull` reply to `worker` can carry over the
/// transport that reply takes ([`VeloBackend::reply_capacity`]): its
/// capacity, less the reply header. The pull carries the fetch's headers
/// back, which are at most the acquire's, so the acquire's header bounds the
/// pull's. With no capacity reported, the default chunk.
///
/// A transport with less than [`ACQUIRE_ANSWER_ROOM`] after the header is
/// refused. The acquire's answer goes back over the same transport with the
/// same header. An answer over the limit is replaced by an error reply that
/// names no lease, and the consumer cannot end a lease it never saw. The
/// lease would hold the slot until its deadline.
///
/// [`VeloBackend::reply_capacity`]: crate::transports::VeloBackend::reply_capacity
pub(crate) fn pull_chunk_limit(
    backend: &crate::transports::VeloBackend,
    worker: crate::WorkerId,
    origin: Option<velo_ext::TransportOrigin>,
    strict: bool,
    headers: Option<&std::collections::HashMap<String, String>>,
) -> anyhow::Result<u32> {
    let (transport, capacity) = backend.reply_capacity(worker, origin, strict)?;
    let Some(capacity) = capacity else {
        return Ok(DEFAULT_CHUNK_SIZE);
    };
    let header = reply_header_len(headers)?;
    anyhow::ensure!(
        capacity.saturating_sub(header) >= ACQUIRE_ANSWER_ROOM,
        "transport {transport} carries {capacity} bytes: after the {header}-byte reply header \
         that is less than the {ACQUIRE_ANSWER_ROOM} bytes the acquire answer can need"
    );
    Ok(u32::try_from(capacity - header)
        .unwrap_or(u32::MAX)
        .min(DEFAULT_CHUNK_SIZE))
}

/// The bytes of a reply header that carries `headers` back.
pub(super) fn reply_header_len(
    headers: Option<&std::collections::HashMap<String, String>>,
) -> anyhow::Result<usize> {
    Ok(crate::messenger::common::responses::encode_response_header(
        crate::messenger::common::responses::ResponseId::from_u128(0),
        crate::messenger::common::events::Outcome::Ok,
        headers.cloned(),
    )?
    .len())
}

/// The bytes a reply to `worker` can carry after its header, over the
/// transport that reply takes ([`VeloBackend::reply_capacity`]). `None`
/// when that transport reports no limit. The reply header carries the
/// request's `headers` back, so they count.
///
/// [`VeloBackend::reply_capacity`]: crate::transports::VeloBackend::reply_capacity
fn reply_room(
    backend: &crate::transports::VeloBackend,
    worker: crate::WorkerId,
    origin: Option<velo_ext::TransportOrigin>,
    strict: bool,
    headers: Option<&std::collections::HashMap<String, String>>,
) -> anyhow::Result<Option<usize>> {
    let (_, capacity) = backend.reply_capacity(worker, origin, strict)?;
    match capacity {
        Some(capacity) => Ok(Some(capacity.saturating_sub(reply_header_len(headers)?))),
        None => Ok(None),
    }
}

fn serve_acquire(
    store: &Arc<DataStore>,
    request: &RvAcquireRequest,
    lease_timeout: Option<Duration>,
    draining: bool,
    max_chunk: u32,
) -> anyhow::Result<AcquireResponse> {
    let handle = request.handle;
    let local_id = store.check_handle(&handle)?;

    // Acquire read lock
    let lease_id = store
        .acquire_read_lock(local_id)
        .ok_or_else(|| anyhow::anyhow!("rendezvous handle not found: {handle}"))?;

    let total_len = store
        .get_total_len(local_id)
        .ok_or_else(|| anyhow::anyhow!("slot vanished after lock acquire"))?;

    #[cfg(all(target_os = "linux", feature = "ucx"))]
    if let Some(response) = rdma_response(
        store,
        local_id,
        lease_id,
        total_len,
        request.rdma.as_ref(),
        draining,
    ) {
        return Ok(response);
    }
    #[cfg(not(all(target_os = "linux", feature = "ucx")))]
    let _ = draining;

    // Always use chunked transfer (even for 1 chunk) to avoid
    // JSON-encoding binary data in the typed-unary response.
    let (transfer_id, chunk_size, chunk_count) = store
        .create_transfer(local_id, lease_id, max_chunk)
        .ok_or_else(|| anyhow::anyhow!("slot vanished after lock acquire"))?;
    // The deadline the consumer asked for, or this owner's default. A
    // consumer that gave up, stopped, or never got this answer says nothing,
    // and without a deadline the lease would hold the slot until this owner
    // tears down. The reaper ends it once no pull renews it.
    let timeout = lease_timeout.unwrap_or_else(|| store.chunked_lease_timeout());
    if store.set_lease_deadline(lease_id, local_id, timeout) {
        ensure_reaper(store);
    }
    Ok(AcquireResponse::Ready {
        lease_id,
        transfer_id,
        total_len,
        chunk_size,
        chunk_count,
    })
}

/// The checks an owner runs before it lets a reader GET a staged payload,
/// cheapest first. `Err` is why it serves chunks, which the caller records
/// on `velo_rendezvous_rdma_path_total`: the series that makes a path nobody
/// can see answerable in production. Each check is a plain fact about the
/// read:
///
/// 1. The reader offered nothing, so it could not use an arena place.
/// 2. This instance has no arena, so it has no pinned payloads either.
/// 3. The kill switch is off (D6): rollback without a rebuild.
/// 4. The payload is plain heap bytes. `pinned` is asked only here, after
///    the cheaper checks.
/// 5. The payload is below `rdma_min_bytes`, where one GET does not pay for
///    itself against the single pull it would replace (D11).
/// 6. The reader's offer does not name the backend this owner serves (D12).
///    A NIXL-only reader talking to a UCX owner is well-formed and simply
///    unservable.
/// 7. This owner is draining (`draining`). The drain gate lets the read
///    through so that a payload staged before the drain can still be pulled.
///    Teardown destroys this owner's UCX worker, and a GET still running then
///    fails, so a draining owner serves chunks. It comes after the facts
///    above so that it counts only the reads the drain changed: a
///    heap-staged payload on a draining owner is still `not_pinned`, and one
///    with no arena still `not_configured`, as the reader labels it. The flag
///    is read without ordering: a read that races `begin_drain` can still get
///    the arena, which is the same straggler case as a read admitted before
///    the gate.
#[cfg(all(target_os = "linux", feature = "ucx"))]
fn rdma_gate<'a>(
    store: &'a DataStore,
    offer: Option<&crate::rendezvous::protocol::RdmaOffer>,
    pinned: impl FnOnce() -> bool,
    total_len: u64,
    draining: bool,
) -> Result<&'a crate::rendezvous::RdmaContext, crate::observability::RdmaPathReason> {
    use crate::observability::RdmaPathReason;

    let offer = offer.ok_or(RdmaPathReason::NoOffer)?;
    // No arena: no `add_ucx_transport`, a zero arena size, or an arena that
    // failed to map. That is a configuration fact, not a staging one, and
    // `NotPinned` below means the payload exists on the heap. The reader
    // records `NotConfigured` for this same condition, so any other label
    // makes the two sides disagree about one fact.
    let rdma = store
        .rdma()
        .filter(|r| r.registry.has_arena())
        .ok_or(RdmaPathReason::NotConfigured)?;
    if !rdma.config.enabled {
        return Err(RdmaPathReason::KillSwitch);
    }
    if !pinned() {
        return Err(RdmaPathReason::NotPinned);
    }
    if total_len < rdma.config.rdma_min_bytes {
        return Err(RdmaPathReason::BelowMin);
    }
    if !offer.backends.iter().any(|name| name == rdma.backend.key()) {
        return Err(RdmaPathReason::NoOffer);
    }
    if draining {
        return Err(RdmaPathReason::Draining);
    }
    Ok(rdma)
}

/// Decide whether this acquire can be answered with an RDMA descriptor.
///
/// `None` means "serve it chunked", and every `None` has recorded why. The
/// checks are [`rdma_gate`]'s, and one more: the slot is gone, or the
/// descriptor would not encode. That is counted as `not_pinned`, because
/// from the acquire's point of view that is what it now is.
///
/// A lease that *is* answered with a descriptor always gets a deadline. A
/// chunked lease gets one in `serve_acquire`: the deadline its consumer asks
/// for, or else the store's default.
#[cfg(all(target_os = "linux", feature = "ucx"))]
fn rdma_response(
    store: &Arc<DataStore>,
    local_id: crate::rendezvous::handle::AnchorId,
    lease_id: u64,
    total_len: u64,
    offer: Option<&crate::rendezvous::protocol::RdmaOffer>,
    draining: bool,
) -> Option<AcquireResponse> {
    use crate::observability::RdmaPathReason;
    use crate::rendezvous::store::StageMode;

    let decline = |reason: RdmaPathReason| -> Option<AcquireResponse> {
        store.record_path(reason);
        None
    };

    #[cfg(feature = "test-helpers")]
    let forced = (offer.is_none() && store.take_answer_without_offer())
        .then(|| {
            store
                .rdma()
                .map(|r| crate::rendezvous::protocol::RdmaOffer {
                    backends: vec![r.backend.key().to_string()],
                })
        })
        .flatten();
    #[cfg(feature = "test-helpers")]
    let offer = offer.or(forced.as_ref());
    let pinned = || store.stage_mode(local_id) == Some(StageMode::Pinned);
    let rdma = match rdma_gate(store, offer, pinned, total_len, draining) {
        Ok(rdma) => rdma,
        Err(reason) => return decline(reason),
    };
    let backend = rdma.backend;

    // Built under the slot's map guard and encoded outside it. `None` here is a
    // slot that vanished or a slot staged for a different backend.
    let descriptor = store
        .with_pinned(local_id, |slot| {
            (slot.backend() == backend).then(|| slot.descriptor())
        })
        .flatten();
    let Some(bytes) = descriptor.and_then(|d| d.encode()) else {
        return decline(RdmaPathReason::NotPinned);
    };

    // Derived first, and the deadline armed only if the consumer is being told
    // about it. `set_rdma_context` normalises the timeout so this cannot be
    // zero; the check is here because the alternative — a deadline the consumer
    // was told did not exist, so never renews — force-releases a lease while
    // the peer's NIC is still reading, and that is silent wrong data rather
    // than a visible failure.
    let lease_timeout_ms = u64::try_from(rdma.config.lease_timeout.as_millis()).unwrap_or(u64::MAX);
    if lease_timeout_ms != 0 {
        // The lease is now the owner's only handle on a transfer it cannot
        // observe.
        store.set_rdma_lease_deadline(lease_id, local_id, rdma.config.lease_timeout);
    }
    store.record_path(RdmaPathReason::Ok);
    Some(AcquireResponse::Rdma {
        lease_id,
        descriptor: bytes,
        lease_timeout_ms,
    })
}

/// Build the `_rv_pull` handler: returns chunk bytes for a given transfer + index.
pub fn create_rv_pull_handler(store: Arc<DataStore>) -> crate::Handler {
    crate::Handler::unary_handler(
        "_rv_pull",
        move |ctx: crate::Context| -> crate::UnifiedResponse {
            let req: RvPullRequest = serde_json::from_slice(&ctx.payload)?;
            serve_pull(&store, &req).map(Some)
        },
    )
    .strict_reply_when_marked()
    .build()
}

/// What the `_rv_pull` handler answers to `request`.
fn serve_pull(store: &DataStore, request: &RvPullRequest) -> anyhow::Result<bytes::Bytes> {
    let anchor = store.check_handle(&request.handle)?;
    match store.pull_chunk(anchor, request.transfer_id, request.chunk_index) {
        Some(chunk) => Ok(chunk),
        None => anyhow::bail!(
            "chunk not found: transfer_id={}, chunk_index={}",
            request.transfer_id,
            request.chunk_index
        ),
    }
}

/// Build the `_rv_ref` handler: increments refcount.
///
/// Returns an empty ack so the caller can confirm the increment completed
/// before proceeding (avoids races between fire-and-forget and metadata queries).
pub fn create_rv_ref_handler(store: Arc<DataStore>) -> crate::Handler {
    crate::Handler::unary_handler(
        "_rv_ref",
        move |ctx: crate::Context| -> crate::UnifiedResponse {
            let req: RvRefRequest = serde_json::from_slice(&ctx.payload)?;
            serve_ref(&store, &req)?;
            Ok(None)
        },
    )
    .build()
}

/// What the `_rv_ref` handler does with `request`.
fn serve_ref(store: &DataStore, request: &RvRefRequest) -> anyhow::Result<()> {
    let handle = request.handle;
    let local_id = store.check_handle(&handle)?;
    if !store.ref_increment(local_id) {
        anyhow::bail!("_rv_ref: handle not found: {handle}");
    }
    Ok(())
}

/// Build the `_rv_lease_renew` handler: pushes an RDMA lease's deadline out by
/// the timeout it was granted under (D8).
///
/// Fire-and-forget, and forgiving by design. A renewal that names a lease which
/// has already been detached, released or reaped does nothing and says so at
/// `debug`: the keepalive races the release that ends the transfer, and a
/// consumer whose last renewal crossed its own release has done nothing wrong.
/// Anything louder would make the normal end of every renewed transfer look
/// like a fault.
///
/// The `handle` is checked against the lease the same way detach and release
/// check theirs, so a renewal cannot extend a lease on a slot the caller does
/// not name — a lease id is a small integer, and a confused or hostile peer
/// guessing one must not be able to keep somebody else's slot alive.
pub fn create_rv_lease_renew_handler(store: Arc<DataStore>) -> crate::Handler {
    crate::Handler::am_handler("_rv_lease_renew", move |ctx: crate::Context| {
        let req: RvLeaseRenewRequest = serde_json::from_slice(&ctx.payload)?;
        serve_lease_renew(&store, &req);
        Ok(())
    })
    .build()
}

/// What the `_rv_lease_renew` handler does with `request`.
fn serve_lease_renew(store: &DataStore, req: &RvLeaseRenewRequest) {
    let handle = req.handle;
    let local_id = match store.check_handle(&handle) {
        Ok(id) => id,
        Err(refusal) => {
            // The renewal races the release that ends the transfer, and a
            // release can free the anchor first. Only another instance's
            // handle is worth more than a debug line.
            if matches!(refusal, HandleRefusal::NotMine { .. }) {
                tracing::warn!(lease = req.lease_id, "_rv_lease_renew: {refusal}");
            } else {
                tracing::debug!(lease = req.lease_id, "_rv_lease_renew: {refusal}");
            }
            return;
        }
    };

    match store.lease_slot(req.lease_id) {
        Some(expected_local_id) if expected_local_id == local_id => {
            if !store.renew_lease(req.lease_id) {
                tracing::debug!(
                    lease = req.lease_id,
                    %handle,
                    "_rv_lease_renew: lease carries no deadline to renew, or its reap has begun"
                );
            }
        }
        Some(expected_local_id) => {
            tracing::warn!(
                "_rv_lease_renew: lease {} maps to slot {}, not {}",
                req.lease_id,
                expected_local_id,
                local_id,
            );
        }
        None => {
            tracing::debug!(
                lease = req.lease_id,
                %handle,
                "_rv_lease_renew: lease already ended"
            );
        }
    }
}

/// Build the `_rv_detach` handler: releases read lock without decrementing refcount.
/// Frees the slot if that was its last reader and its refcount is already zero.
pub fn create_rv_detach_handler(store: Arc<DataStore>) -> crate::Handler {
    crate::Handler::am_handler("_rv_detach", move |ctx: crate::Context| {
        let req: RvDetachRequest = serde_json::from_slice(&ctx.payload)?;
        serve_detach(&store, &req);
        Ok(())
    })
    .build()
}

/// What the `_rv_detach` handler does with `request`.
fn serve_detach(store: &DataStore, req: &RvDetachRequest) {
    let handle = req.handle;
    let local_id = match store.check_handle(&handle) {
        Ok(id) => id,
        Err(refusal) => {
            tracing::warn!(lease = req.lease_id, "_rv_detach: {refusal}; ignored");
            return;
        }
    };

    match store.end_lease(req.lease_id, local_id, LeaseEnd::Detach) {
        LeaseOutcome::Consumed => {
            #[cfg(feature = "test-helpers")]
            store.note_remote_detach();
        }
        // Nothing was consumed, so nothing is released and the lease keeps
        // its deadline — a mismatched detach cannot strand the slot it
        // names *or* the slot it does not.
        LeaseOutcome::Mismatch { actual } => {
            tracing::warn!(
                "_rv_detach: lease {} maps to slot {}, not {}; ignored",
                req.lease_id,
                actual,
                local_id,
            );
        }
        LeaseOutcome::Unknown => {
            tracing::warn!(
                "_rv_detach: invalid or already-consumed lease {} for {handle}",
                req.lease_id,
            );
        }
    }
}

/// Build the `_rv_release` handler: releases read lock AND decrements refcount.
/// Frees the slot if both reach zero.
pub fn create_rv_release_handler(store: Arc<DataStore>) -> crate::Handler {
    crate::Handler::am_handler("_rv_release", move |ctx: crate::Context| {
        let req: RvReleaseRequest = serde_json::from_slice(&ctx.payload)?;
        serve_release(&store, &req);
        Ok(())
    })
    .build()
}

/// What the `_rv_release` handler does with `request`.
fn serve_release(store: &DataStore, req: &RvReleaseRequest) {
    let handle = req.handle;
    let local_id = match store.check_handle(&handle) {
        Ok(id) => id,
        Err(refusal) => {
            tracing::warn!(lease = req.lease_id, "_rv_release: {refusal}; ignored");
            return;
        }
    };

    match store.end_lease(req.lease_id, local_id, LeaseEnd::Release) {
        LeaseOutcome::Consumed => {}
        LeaseOutcome::Mismatch { actual } => {
            tracing::warn!(
                "_rv_release: lease {} maps to slot {}, not {}; ignored",
                req.lease_id,
                actual,
                local_id,
            );
        }
        LeaseOutcome::Unknown => {
            tracing::warn!(
                "_rv_release: invalid or already-consumed lease {} for {handle}",
                req.lease_id,
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::time::Instant;

    use bytes::Bytes;

    use velo_ext::InstanceId;

    use crate::rendezvous::DataHandle;
    use crate::rendezvous::handle::{AnchorId, new_anchor_id};
    use crate::rendezvous::store::{DEFAULT_CHUNKED_LEASE_TIMEOUT, SlotBody};

    /// One 4 KiB slot in `store`, and the acquire a consumer sends for it.
    fn staged(store: &DataStore) -> (AnchorId, RvAcquireRequest) {
        let handle = store.register_body(SlotBody::InMemory(Bytes::from(vec![7u8; 4096])), None);
        let request = RvAcquireRequest { handle, rdma: None };
        (handle.id(), request)
    }

    fn refusal(err: &anyhow::Error) -> Option<HandleRefusal> {
        err.downcast_ref::<HandleRefusal>().copied()
    }

    /// A handle that names another instance is refused before any lookup,
    /// even when an anchor here has its id. A stale route can deliver a
    /// request to the process that replaced the handle's owner at the same
    /// address, and ids once counted from 1 in every process, so that
    /// process could hold a slot with the same id and serve its bytes. Every
    /// handler that takes a handle is checked, with a live lease and
    /// transfer of the anchor for the requests that name one.
    #[test]
    fn a_handle_for_another_instance_is_not_mine_even_when_its_id_is_staged_here() {
        let store = Arc::new(DataStore::new());
        let (id, request) = staged(&store);
        let mine = request.handle;
        let foreign = DataHandle::new(InstanceId::new_v4(), id, mine.len());
        let not_mine = |err: anyhow::Error| {
            assert!(
                matches!(refusal(&err), Some(HandleRefusal::NotMine { .. })),
                "{err}"
            );
            assert!(err.to_string().contains("not to this instance"), "{err}");
        };
        let (lease, transfer) =
            granted(serve_acquire(&store, &request, None, false, DEFAULT_CHUNK_SIZE).unwrap());

        not_mine(serve_metadata(&store, &RvMetadataRequest { handle: foreign }).unwrap_err());
        let acquire = RvAcquireRequest {
            handle: foreign,
            rdma: None,
        };
        not_mine(serve_acquire(&store, &acquire, None, false, DEFAULT_CHUNK_SIZE).unwrap_err());
        not_mine(serve_ref(&store, &RvRefRequest { handle: foreign }).unwrap_err());
        let pull = RvPullRequest {
            handle: foreign,
            transfer_id: transfer,
            chunk_index: 0,
        };
        not_mine(serve_pull(&store, &pull).unwrap_err());
        let lease_of = |handle| RvReleaseRequest {
            handle,
            lease_id: lease,
        };
        serve_detach(
            &store,
            &RvDetachRequest {
                handle: foreign,
                lease_id: lease,
            },
        );
        serve_release(&store, &lease_of(foreign));

        assert_eq!(store.lease_slot(lease), Some(id), "the lease survives");
        let slot = store.slots.get(&id).unwrap();
        assert_eq!(slot.refcount.load(std::sync::atomic::Ordering::Relaxed), 1);
        assert_eq!(
            slot.read_lock_count
                .load(std::sync::atomic::Ordering::Relaxed),
            1
        );
        drop(slot);
        assert_eq!(store.deadline_count(), 1, "one lease was granted");

        // A renewal with the foreign handle does not save a lease that is
        // due. The sweep reaps it.
        let past = Instant::now().checked_sub(Duration::from_secs(2)).unwrap();
        assert!(store.set_lease_deadline_at(lease, id, Duration::from_secs(1), past));
        serve_lease_renew(
            &store,
            &RvLeaseRenewRequest {
                handle: foreign,
                lease_id: lease,
            },
        );
        assert_eq!(store.sweep_expired(Instant::now()), (1, 0));
    }

    /// An id this owner never staged gets `NotFound`, as does a staged id
    /// with a length that is not the anchor's: a longer one could read past
    /// the anchor into memory staged for another. No lease is granted, so no
    /// transfer exists for a consumer to read, and a pull, a reference or a
    /// metadata query with the wrong handle is refused the same way.
    #[test]
    fn an_unknown_id_or_a_wrong_length_is_not_found() {
        let store = Arc::new(DataStore::new());
        let (id, request) = staged(&store);
        let len = request.handle.len();
        let (_, transfer) =
            granted(serve_acquire(&store, &request, None, false, DEFAULT_CHUNK_SIZE).unwrap());
        let not_found = |handle: DataHandle, err: anyhow::Error| {
            assert!(
                matches!(refusal(&err), Some(HandleRefusal::NotFound { .. })),
                "{handle:?}: {err}"
            );
        };
        for handle in [
            DataHandle::new(store.owner(), new_anchor_id(), len),
            DataHandle::new(store.owner(), id, len + 1),
            DataHandle::new(store.owner(), id, len - 1),
            DataHandle::new(store.owner(), id, 0),
        ] {
            let wrong = RvAcquireRequest { handle, rdma: None };
            not_found(
                handle,
                serve_acquire(&store, &wrong, None, false, DEFAULT_CHUNK_SIZE).unwrap_err(),
            );
            not_found(
                handle,
                serve_metadata(&store, &RvMetadataRequest { handle }).unwrap_err(),
            );
            not_found(
                handle,
                serve_ref(&store, &RvRefRequest { handle }).unwrap_err(),
            );
            let pull = RvPullRequest {
                handle,
                transfer_id: transfer,
                chunk_index: 0,
            };
            not_found(handle, serve_pull(&store, &pull).unwrap_err());
        }
        assert_eq!(
            store.deadline_count(),
            1,
            "only the first acquire got a lease"
        );
        assert_eq!(store.transfers.len(), 1);
        assert_eq!(store.metadata(id).unwrap().refcount, 1);
    }

    /// The lease and the transfer of a chunked answer.
    fn granted(answer: AcquireResponse) -> (u64, u64) {
        match answer {
            AcquireResponse::Ready {
                lease_id,
                transfer_id,
                ..
            } => (lease_id, transfer_id),
            AcquireResponse::Rdma { .. } => panic!("an acquire with no offer got an RDMA answer"),
        }
    }

    /// Every chunked lease gets a deadline: the one its consumer asks for,
    /// longer than the owner's default or not, and otherwise the owner's
    /// default. A consumer that cannot end its lease, because it stopped or
    /// never got the answer, then does not hold the slot until the owner
    /// shuts down.
    #[test]
    fn every_chunked_lease_gets_a_deadline() {
        let store = Arc::new(DataStore::new());
        for (asked, expected) in [
            (None, DEFAULT_CHUNKED_LEASE_TIMEOUT),
            (Some(Duration::from_secs(5)), Duration::from_secs(5)),
            (Some(Duration::from_secs(600)), Duration::from_secs(600)),
        ] {
            let (_, request) = staged(&store);
            let answer = serve_acquire(&store, &request, asked, false, DEFAULT_CHUNK_SIZE).unwrap();
            let (lease, _) = granted(answer);
            assert_eq!(
                store.lease_timeout(lease),
                Some(expected),
                "asked for {asked:?}"
            );
        }
    }

    /// A lease that a `get` caller holds after its last pull is reaped one
    /// default deadline after that pull, as an RDMA lease is. The pull renews
    /// the lease, so the deadline counts from the pull.
    #[test]
    fn a_lease_held_after_its_last_pull_is_reaped_one_deadline_later() {
        let store = Arc::new(DataStore::new());
        let (_, request) = staged(&store);
        let answer = serve_acquire(&store, &request, None, false, DEFAULT_CHUNK_SIZE).unwrap();
        let (lease, transfer) = granted(answer);
        let pulled = Instant::now();
        assert!(store.pull_chunk(request.handle.id(), transfer, 0).is_some());

        let early = pulled + DEFAULT_CHUNKED_LEASE_TIMEOUT - Duration::from_millis(1);
        assert_eq!(
            store.sweep_expired(early),
            (0, 0),
            "reaped before one deadline after its last pull"
        );
        assert_eq!(
            store.sweep_expired(Instant::now() + DEFAULT_CHUNKED_LEASE_TIMEOUT),
            (1, 0),
            "an idle lease outlived its deadline"
        );
        assert_eq!(store.lease_slot(lease), None);
    }

    /// A default too large to add to the clock gives no deadline, so a lease
    /// is never reaped. It is the setting that lets a `get` caller hold its
    /// lease for as long as it likes.
    #[test]
    fn a_default_past_what_instant_holds_gives_no_deadline() {
        let store = Arc::new(DataStore::new().with_chunked_lease_timeout(Duration::MAX));
        let (id, request) = staged(&store);
        let answer = serve_acquire(&store, &request, None, false, DEFAULT_CHUNK_SIZE).unwrap();
        let (lease, _) = granted(answer);
        assert_eq!(store.lease_timeout(lease), None);
        assert_eq!(
            store.sweep_expired(Instant::now() + Duration::from_secs(3600)),
            (0, 0)
        );
        assert_eq!(store.lease_slot(lease), Some(id));
    }

    /// A zero default reaps a lease at the first sweep after its last pull.
    /// It is not clamped: the deadline of a chunked lease never goes on the
    /// wire, so zero cannot be read as "no deadline" anywhere.
    #[test]
    fn a_zero_default_reaps_a_lease_at_the_next_sweep() {
        let store = Arc::new(DataStore::new().with_chunked_lease_timeout(Duration::ZERO));
        let (_, request) = staged(&store);
        let answer = serve_acquire(&store, &request, None, false, DEFAULT_CHUNK_SIZE).unwrap();
        let (lease, _) = granted(answer);
        assert_eq!(store.lease_timeout(lease), Some(Duration::ZERO));
        assert_eq!(store.sweep_expired(Instant::now()), (1, 0));
    }

    /// [`ACQUIRE_ANSWER_ROOM`] covers the chunked answer with every field at
    /// its largest value, in the encoding a typed handler replies with. If a
    /// field is added to the answer, this fails until the room grows with it.
    #[test]
    fn the_answer_room_covers_the_largest_chunked_answer() {
        let largest = serde_json::to_vec(&AcquireResponse::Ready {
            lease_id: u64::MAX,
            transfer_id: u64::MAX,
            total_len: u64::MAX,
            chunk_size: u32::MAX,
            chunk_count: u32::MAX,
        })
        .unwrap();
        assert!(
            largest.len() <= ACQUIRE_ANSWER_ROOM,
            "the largest chunked answer is {} bytes",
            largest.len()
        );
    }
}
