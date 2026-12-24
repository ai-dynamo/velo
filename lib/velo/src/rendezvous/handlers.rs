// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Control-plane handler constructors for the rendezvous protocol.
//!
//! Seven handlers are registered on the owner side:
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

use crate::messenger::common::events::Outcome;
use crate::messenger::common::responses::{ResponseId, encode_response_header};
use crate::rendezvous::protocol::{
    AcquireResponse, RvAcquireRequest, RvDetachRequest, RvLeaseRenewRequest, RvMetadataRequest,
    RvPullRequest, RvRefRequest, RvReleaseRequest, requested_lease_timeout,
};
use crate::rendezvous::store::{
    DEFAULT_CHUNK_SIZE, DataStore, LeaseEnd, LeaseOutcome, ensure_reaper,
};

/// Build the `_rv_metadata` handler: returns [`DataMetadata`](crate::rendezvous::protocol::DataMetadata)
/// without acquiring a read lock.
pub fn create_rv_metadata_handler(store: Arc<DataStore>) -> crate::messenger::Handler {
    crate::messenger::Handler::typed_unary(
        "_rv_metadata",
        move |ctx: crate::messenger::TypedContext<RvMetadataRequest>| {
            let handle = ctx.input.handle.to_handle();
            let (_, local_id) = handle.unpack();
            match store.metadata(local_id) {
                Some(meta) => Ok(meta),
                None => anyhow::bail!("rendezvous handle not found: {handle}"),
            }
        },
    )
    .build()
}

/// Build the `_rv_acquire` handler: acquires a read lock and answers with
/// either an RDMA descriptor or chunked transfer metadata.
///
/// The read lock is taken *first*, before either answer is composed, so the
/// slot cannot be freed between the decision and the response. Which answer the
/// consumer gets never changes what it must do afterwards: both carry a lease,
/// and both end in a detach or a release.
pub fn create_rv_acquire_handler(store: Arc<DataStore>) -> crate::messenger::Handler {
    crate::messenger::Handler::typed_unary(
        "_rv_acquire",
        move |ctx: crate::messenger::TypedContext<RvAcquireRequest>| {
            let backend = ctx.msg.backend();
            let draining = backend.shutdown_state().is_draining();
            let lease_timeout = requested_lease_timeout(ctx.headers.as_ref());
            // A reply goes back over the consumer's primary transport, and so
            // do the pulls' replies: size the chunks for it. Before the read
            // lock, so a refusal leaves nothing held.
            let capacity = ctx
                .sender_instance_id()
                .and_then(|consumer| backend.max_message_size(consumer));
            let max_chunk = pull_chunk_limit(capacity, ctx.headers.as_ref())?;
            serve_acquire(&store, &ctx.input, lease_timeout, draining, max_chunk)
        },
    )
    .build()
}

/// What the `_rv_acquire` handler does with a call's `request` and `headers`,
/// for a test that wraps the handler, for example to stall it. It answers as
/// an owner that is not draining.
#[cfg(feature = "test-helpers")]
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
/// answer is not counted: its lease always has a deadline.
pub(crate) const ACQUIRE_ANSWER_ROOM: usize = 160;

/// Room for the trace headers of a pull. An acquire that finds its owner
/// through discovery goes out from a task of its own, outside the caller's
/// trace, so it can lack the headers that the pulls then carry.
const TRACE_ROOM: usize = 1024;

/// The largest chunk that one `_rv_pull` reply can carry over a transport
/// that carries `capacity` bytes: the capacity less the reply header and
/// [`TRACE_ROOM`], and at most [`DEFAULT_CHUNK_SIZE`]. With no capacity
/// known, the default chunk. Trace headers take at most half of what a small
/// capacity leaves.
///
/// A reply carries its request's headers back, so the acquire's `headers`
/// count too.
///
/// A capacity with less than [`ACQUIRE_ANSWER_ROOM`] after the header is
/// refused, before the read lock: the acquire's own answer might not fit, and
/// the lease it grants would then stay held with no reader.
fn pull_chunk_limit(
    capacity: Option<usize>,
    headers: Option<&std::collections::HashMap<String, String>>,
) -> anyhow::Result<u32> {
    let Some(capacity) = capacity else {
        return Ok(DEFAULT_CHUNK_SIZE);
    };
    let header =
        encode_response_header(ResponseId::from_u128(0), Outcome::Ok, headers.cloned())?.len();
    anyhow::ensure!(
        capacity.saturating_sub(header) >= ACQUIRE_ANSWER_ROOM,
        "the transport carries {capacity} bytes: after the {header}-byte reply header that is \
         less than the {ACQUIRE_ANSWER_ROOM} bytes the acquire answer can need"
    );
    let room = capacity - header;
    Ok(u32::try_from(room - TRACE_ROOM.min(room / 2))
        .unwrap_or(u32::MAX)
        .min(DEFAULT_CHUNK_SIZE))
}

fn serve_acquire(
    store: &Arc<DataStore>,
    request: &RvAcquireRequest,
    lease_timeout: Option<Duration>,
    draining: bool,
    max_chunk: u32,
) -> anyhow::Result<AcquireResponse> {
    let handle = request.handle.to_handle();
    let (_, local_id) = handle.unpack();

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
    // A consumer whose fetch has a bound gives up at it and says nothing.
    // Granted late, after it gave up, this lease would hold the slot until
    // this owner tears down; with a deadline, the reaper ends it once no pull
    // renews it.
    if let Some(timeout) =
        lease_timeout.filter(|t| std::time::Instant::now().checked_add(*t).is_some())
    {
        store.set_lease_deadline(lease_id, local_id, timeout);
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

/// Decide whether this acquire can be answered with an RDMA descriptor.
///
/// `None` means "serve it chunked", and every `None` has recorded *why* on
/// `velo_rendezvous_rdma_path_total` before returning — the series that makes a
/// path nobody can see answerable in production. The checks run cheapest-first,
/// and each one is a plain fact about this acquire:
///
/// 1. The consumer offered nothing, so it could not decode a descriptor.
/// 2. This instance has no registry, so it has no pinned slots either.
/// 3. The kill switch is off (D6): rollback without a rebuild.
/// 4. The slot is plain heap bytes.
/// 5. The payload is below `rdma_min_bytes`, where one GET does not pay for
///    itself against the single pull it would replace (D11).
/// 6. The consumer's offer does not name the backend this owner serves (D12) —
///    a NIXL-only consumer talking to a UCX owner is well-formed and simply
///    unservable.
/// 7. This owner is draining (`draining`). The drain gate lets `_rv_acquire`
///    through so that a payload staged before the drain can still be pulled,
///    but the shutdown sweep that follows frees pinned memory, and a
///    descriptor handed out now could name memory that a peer's NIC is still
///    reading at that point. It comes after the facts above so that it counts
///    only the acquires the drain changed: a heap-staged slot on a draining
///    owner is still `not_pinned`, and one with no registry still
///    `not_configured`, as the consumer labels it. The flag is read without
///    ordering: an acquire that races `begin_drain` can still get a
///    descriptor, which is the same straggler case as an acquire admitted
///    before the gate.
/// 8. The staging is gone: an external region was deregistered under the slot,
///    or the descriptor would not encode. Counted as `not_pinned`, because from
///    the acquire's point of view that is what it now is.
///
/// A lease that *is* answered with a descriptor gets a deadline, and that is
/// the only place one is set. Chunked leases stay deadline-free.
#[cfg(all(target_os = "linux", feature = "ucx"))]
fn rdma_response(
    store: &Arc<DataStore>,
    local_id: u64,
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

    let Some(offer) = offer else {
        return decline(RdmaPathReason::NoOffer);
    };
    let Some(rdma) = store.rdma() else {
        // No registry at all: a `ucx` build whose instance never got
        // `add_ucx_transport`. That is a transport-configuration fact, not a
        // staging one, and `NotPinned` below means something else entirely —
        // the slot exists and is heap-staged. The consumer records
        // `NotConfigured` for this same condition, so labelling it anything
        // else makes the two sides disagree about one fact.
        return decline(RdmaPathReason::NotConfigured);
    };
    if !rdma.config.enabled {
        return decline(RdmaPathReason::KillSwitch);
    }
    if store.stage_mode(local_id) != Some(StageMode::Pinned) {
        return decline(RdmaPathReason::NotPinned);
    }
    if total_len < rdma.config.rdma_min_bytes {
        return decline(RdmaPathReason::BelowMin);
    }
    let backend = rdma.backend;
    if !offer.backends.iter().any(|name| name == backend.key()) {
        return decline(RdmaPathReason::NoOffer);
    }
    if draining {
        return decline(RdmaPathReason::Draining);
    }

    // Built under the slot's map guard and encoded outside it. `None` here is a
    // slot that vanished, a slot staged for a different backend, or an external
    // region that has been deregistered underneath it — all of which mean the
    // memory is not readable by a peer's NIC any more.
    let descriptor = store
        .with_pinned(local_id, |slot| {
            (slot.backend() == backend).then(|| slot.descriptor())?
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
        store.set_lease_deadline(lease_id, local_id, rdma.config.lease_timeout);
    }
    store.record_path(RdmaPathReason::Ok);
    Some(AcquireResponse::Rdma {
        lease_id,
        descriptor: bytes,
        lease_timeout_ms,
    })
}

/// Build the `_rv_pull` handler: returns chunk bytes for a given transfer + index.
pub fn create_rv_pull_handler(store: Arc<DataStore>) -> crate::messenger::Handler {
    crate::messenger::Handler::unary_handler(
        "_rv_pull",
        move |ctx: crate::messenger::Context| -> crate::messenger::UnifiedResponse {
            let req: RvPullRequest = serde_json::from_slice(&ctx.payload)?;
            match store.pull_chunk(req.transfer_id, req.chunk_index) {
                Some(chunk) => Ok(Some(chunk)),
                None => anyhow::bail!(
                    "chunk not found: transfer_id={}, chunk_index={}",
                    req.transfer_id,
                    req.chunk_index
                ),
            }
        },
    )
    .build()
}

/// Build the `_rv_ref` handler: increments refcount.
///
/// Returns an empty ack so the caller can confirm the increment completed
/// before proceeding (avoids races between fire-and-forget and metadata queries).
pub fn create_rv_ref_handler(store: Arc<DataStore>) -> crate::messenger::Handler {
    crate::messenger::Handler::unary_handler(
        "_rv_ref",
        move |ctx: crate::messenger::Context| -> crate::messenger::UnifiedResponse {
            let req: RvRefRequest = serde_json::from_slice(&ctx.payload)?;
            let handle = req.handle.to_handle();
            let (_, local_id) = handle.unpack();
            if !store.ref_increment(local_id) {
                anyhow::bail!("_rv_ref: handle not found: {handle}");
            }
            Ok(None)
        },
    )
    .build()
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
pub fn create_rv_lease_renew_handler(store: Arc<DataStore>) -> crate::messenger::Handler {
    crate::messenger::Handler::am_handler(
        "_rv_lease_renew",
        move |ctx: crate::messenger::Context| {
            let req: RvLeaseRenewRequest = serde_json::from_slice(&ctx.payload)?;
            let handle = req.handle.to_handle();
            let (_, local_id) = handle.unpack();

            match store.lease_slot(req.lease_id) {
                Some(expected_local_id) if expected_local_id == local_id => {
                    if !store.renew_lease(req.lease_id) {
                        tracing::debug!(
                            lease = req.lease_id,
                            %handle,
                            "_rv_lease_renew: lease carries no deadline to renew"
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
            Ok(())
        },
    )
    .build()
}

/// Build the `_rv_detach` handler: releases read lock without decrementing refcount.
/// Frees the slot if that was its last reader and its refcount is already zero.
pub fn create_rv_detach_handler(store: Arc<DataStore>) -> crate::messenger::Handler {
    crate::messenger::Handler::am_handler("_rv_detach", move |ctx: crate::messenger::Context| {
        let req: RvDetachRequest = serde_json::from_slice(&ctx.payload)?;
        let handle = req.handle.to_handle();
        let (_, local_id) = handle.unpack();

        match store.end_lease(req.lease_id, local_id, LeaseEnd::Detach) {
            LeaseOutcome::Consumed => {}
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
        Ok(())
    })
    .build()
}

/// Build the `_rv_release` handler: releases read lock AND decrements refcount.
/// Frees the slot if both reach zero.
pub fn create_rv_release_handler(store: Arc<DataStore>) -> crate::messenger::Handler {
    crate::messenger::Handler::am_handler("_rv_release", move |ctx: crate::messenger::Context| {
        let req: RvReleaseRequest = serde_json::from_slice(&ctx.payload)?;
        let handle = req.handle.to_handle();
        let (_, local_id) = handle.unpack();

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
        Ok(())
    })
    .build()
}

#[cfg(test)]
mod tests {
    use super::*;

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

    /// The pulls of a read can carry trace headers that its acquire did not:
    /// see [`TRACE_ROOM`]. The chunk leaves room for them, or the first full
    /// chunk is refused and the read fails.
    #[test]
    fn a_pull_chunk_leaves_room_for_trace_headers_the_acquire_lacked() {
        let traced = std::collections::HashMap::from([
            ("traceparent".to_string(), "0".repeat(55)),
            // The longest `tracestate` that W3C asks every hop to pass on.
            ("tracestate".to_string(), "v".repeat(512)),
        ]);
        let header = encode_response_header(ResponseId::from_u128(0), Outcome::Ok, Some(traced))
            .unwrap()
            .len();
        let capacity = 256 * 1024;
        let chunk = pull_chunk_limit(Some(capacity), None).unwrap() as usize;
        assert!(chunk + header <= capacity, "{chunk} + {header} bytes");
    }

    /// A chunk, its reply header and [`TRACE_ROOM`] fit the capacity, up to
    /// the default chunk. The acquire's headers grow the header and shrink the
    /// chunk. Below the room an acquire answer needs, the acquire is refused
    /// rather than given a chunk of zero bytes.
    #[test]
    fn a_pull_chunk_fits_one_reply() {
        let header_with = |headers: Option<&std::collections::HashMap<String, String>>| {
            encode_response_header(ResponseId::from_u128(0), Outcome::Ok, headers.cloned())
                .unwrap()
                .len()
        };
        let bare = header_with(None);
        let small = 256 * 1024;

        assert_eq!(pull_chunk_limit(None, None).unwrap(), DEFAULT_CHUNK_SIZE);
        assert_eq!(
            pull_chunk_limit(Some(1 << 20), None).unwrap(),
            DEFAULT_CHUNK_SIZE
        );
        assert_eq!(
            pull_chunk_limit(Some(small), None).unwrap() as usize,
            small - bare - TRACE_ROOM
        );

        let lease = crate::rendezvous::protocol::lease_timeout_headers(Duration::from_secs(5));
        let with_lease = header_with(Some(&lease));
        assert!(with_lease > bare);
        assert_eq!(
            pull_chunk_limit(Some(small), Some(&lease)).unwrap() as usize,
            small - with_lease - TRACE_ROOM
        );

        assert_eq!(
            pull_chunk_limit(Some(bare + ACQUIRE_ANSWER_ROOM), None).unwrap() as usize,
            ACQUIRE_ANSWER_ROOM / 2
        );
        assert!(pull_chunk_limit(Some(bare + ACQUIRE_ANSWER_ROOM - 1), None).is_err());
        assert!(pull_chunk_limit(Some(0), None).is_err());
    }
}
