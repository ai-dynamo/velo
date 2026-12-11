// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! The owner's handlers for holds: attaches, renewals, dones, chunks and
//! handed-off references. The rules they apply are in `store::holds`.
//!
//! | Handler | Answer | Drain |
//! |---|---|---|
//! | `_rv_attach` | `Answer<AttachGrant>` | exempt |
//! | `_rv_renew` | `Answer<RenewAnswer>` | exempt |
//! | `_rv_done` | `Answer<Verdict>` | exempt |
//! | `_rv_chunk` | the chunk's bytes | exempt |
//! | `_rv_fill` | `Answer<Fill>` | exempt |
//! | `_rv_ref_add` | `Answer<RefGrant>` | gated |
//! | `_rv_ref_drop` | `Answer<()>` | exempt |
//! | `_rv_ref_renew` | `Answer<RefRenewal>` | exempt |
//!
//! The exempt handlers serve reads of payloads staged before the drain. A
//! new reference is new work, so the drain gate refuses it.
//!
//! A refusal of a handle is part of the answer, as a [`Refusal`]. An error
//! reply carries only text, and the reader acts on which refusal it got.
//! `_rv_chunk` answers raw bytes, so its refusals are error replies. A reader
//! whose pull fails sends its done, and the verdict says whether the attach
//! had ended. A fill that breaks the refill rule, names no buffer, or starts
//! past the anchor's end gets an error reply too: no conforming reader sends
//! one.

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;

use crate::rendezvous::protocol::{
    Answer, AttachGrant, Fill, Place, RefGrant, RefRenewal, Refusal, RenewAnswer, RvAttachRequest,
    RvChunkRequest, RvDoneRequest, RvFillRequest, RvRefAddRequest, RvRefDropRequest,
    RvRefRenewRequest, RvRenewRequest, Verdict, millis_until,
};
use crate::rendezvous::store::holds::{AttachTerms, DoneRequest, new_hold_id};
use crate::rendezvous::store::{DEFAULT_CHUNK_SIZE, DataStore};

pub(crate) const ATTACH: &str = "_rv_attach";
pub(crate) const RENEW: &str = "_rv_renew";
pub(crate) const DONE: &str = "_rv_done";
pub(crate) const CHUNK: &str = "_rv_chunk";
pub(crate) const FILL: &str = "_rv_fill";
pub(crate) const REF_ADD: &str = "_rv_ref_add";
pub(crate) const REF_DROP: &str = "_rv_ref_drop";
pub(crate) const REF_RENEW: &str = "_rv_ref_renew";

/// Build the `_rv_attach` handler.
pub(crate) fn create_rv_attach_handler(store: Arc<DataStore>) -> crate::Handler {
    crate::Handler::typed_unary(ATTACH, move |ctx: crate::TypedContext<RvAttachRequest>| {
        let backend = ctx.msg.backend();
        let draining = backend.shutdown_state().is_draining();
        // The chunks go back over the route this answer takes. Sized before
        // the attach is made, so a refusal leaves nothing held.
        let room = super::reply_room(
            backend,
            ctx.sender_worker_id(),
            crate::transports::choice::request_origin(),
            crate::rendezvous::protocol::is_strict(ctx.headers.as_ref()),
            ctx.headers.as_ref(),
        )?;
        serve_attach(&store, &ctx.input, room, draining)
    })
    .reads_origin()
    .strict_reply_when_marked()
    .build()
}

/// What the `_rv_attach` handler answers. `room` is the bytes the answer
/// can take after the reply header, or `None` for no limit.
///
/// The answer is sized before the attach is made. An answer over the
/// route's limit is replaced by an error reply that names no attach, and no
/// reader could end the attach. An arena answer that does not fit becomes a
/// chunked one. A chunked answer that does not fit is refused.
pub(crate) fn serve_attach(
    store: &Arc<DataStore>,
    request: &RvAttachRequest,
    room: Option<usize>,
    draining: bool,
) -> anyhow::Result<Answer<AttachGrant>> {
    #[cfg(test)]
    store.note_attach_request();
    let handle = request.handle;
    let view = match store.view_anchor(&handle) {
        Ok(view) => view,
        Err(refusal) => return Ok(Err(refusal.into())),
    };
    let chunk_size = room.map_or(DEFAULT_CHUNK_SIZE, |room| {
        u32::try_from(room)
            .unwrap_or(u32::MAX)
            .min(DEFAULT_CHUNK_SIZE)
    });
    let timeout = store.attach_timeout();
    let mut grant = AttachGrant {
        attach_id: new_hold_id(),
        // The widest the deadline can be. The one sent is never later.
        deadline_ms: millis(timeout),
        receipt_window_ms: millis(store.receipt_window()),
        len: view.len,
        chunk_size,
        place: Place::Chunked,
    };
    let fits = |grant: &AttachGrant| -> anyhow::Result<bool> {
        Ok(match room {
            None => true,
            Some(room) => serde_json::to_vec(&Answer::Ok(grant))?.len() <= room,
        })
    };

    #[cfg(all(target_os = "linux", feature = "ucx"))]
    let (reason, bounce) = match rdma_place(store, &view, request, draining) {
        Ok(placed) => {
            let rdma = AttachGrant {
                place: placed.place,
                ..grant.clone()
            };
            // A place that does not fit drops its bounce buffers here.
            if fits(&rdma)? {
                grant = rdma;
                (placed.reason, placed.bounce)
            } else {
                (crate::observability::RdmaPathReason::RouteTooSmall, None)
            }
        }
        Err(reason) => (reason, None),
    };
    #[cfg(not(all(target_os = "linux", feature = "ucx")))]
    let bounce = {
        let _ = draining;
        None
    };

    if !fits(&grant)? {
        let needs = serde_json::to_vec(&Answer::Ok(&grant))?.len();
        anyhow::bail!(
            "the reply route has {} bytes after its header, less than the {needs} bytes \
             the chunked attach answer for {handle} needs",
            room.unwrap_or(0),
        );
    }
    let terms = AttachTerms {
        id: grant.attach_id,
        timeout,
        chunk_size,
        rdma: !matches!(grant.place, Place::Chunked),
    };
    let deadline = match store.attach_owning(&handle, terms, bounce) {
        Ok(deadline) => deadline,
        Err(refusal) => return Ok(Err(refusal.into())),
    };
    grant.deadline_ms = millis_until(deadline, store.clock().now());
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    store.record_path(reason);
    Ok(Ok(grant))
}

/// An RDMA place for an attach, the owner's bounce buffers it holds, and
/// the reason the owner records for it.
#[cfg(all(target_os = "linux", feature = "ucx"))]
struct Placed {
    place: Place,
    bounce: Option<crate::rendezvous::store::holds::OwnerBounce>,
    reason: crate::observability::RdmaPathReason,
}

/// The RDMA place for an attach on `view`, or why it gets chunks.
///
/// An anchor in the arena gets an arena place. A heap anchor gets a bounce
/// place when the reader offers bounce buffers and the owner can cut at
/// least one of its own. It passes the same checks as an arena place,
/// the drain among them.
#[cfg(all(target_os = "linux", feature = "ucx"))]
fn rdma_place(
    store: &DataStore,
    view: &crate::rendezvous::store::holds::AnchorView,
    request: &RvAttachRequest,
    draining: bool,
) -> Result<Placed, crate::observability::RdmaPathReason> {
    use crate::observability::RdmaPathReason;
    use crate::rendezvous::store::SlotBody;

    let pinned = match &*view.body {
        SlotBody::Pinned(slot) => Some(slot),
        SlotBody::InMemory(_) => None,
    };
    let forced = forced_offer(store, request);
    let offer = request.rdma.as_ref().or(forced.as_ref());
    // An owner with bounce buffers off answers a heap anchor `NotPinned`,
    // as before they existed.
    let can_bounce = offer.is_some_and(|offer| offer.bounce)
        && store
            .rdma()
            .is_some_and(|rdma| rdma.registry.bounce().enabled());
    let rdma = super::rdma_gate(
        store,
        offer,
        || pinned.is_some() || can_bounce,
        view.len,
        draining,
    )?;
    let incarnation = rdma.registry.incarnation();
    let Some(slot) = pinned else {
        let buffers = rdma.registry.bounce_buffers(view.len);
        let Some(first) = buffers.first() else {
            return Err(RdmaPathReason::PoolExhausted);
        };
        let buffer_bytes = rdma.registry.bounce().buffer_bytes;
        let place = Place::Bounce {
            buffers: buffers.iter().map(|buf| buf.arena_offset()).collect(),
            buffer_bytes,
            incarnation,
            arena: (request.cached_arena != Some(incarnation))
                .then(|| crate::rendezvous::pinned::meta_of(first.arena_region())),
        };
        return Ok(Placed {
            place,
            bounce: Some(crate::rendezvous::store::holds::OwnerBounce::new(
                buffers,
                buffer_bytes,
            )),
            reason: RdmaPathReason::BounceOwner,
        });
    };
    let slot = Some(slot)
        .filter(|slot| slot.backend() == rdma.backend)
        .ok_or(RdmaPathReason::NotPinned)?;
    Ok(Placed {
        place: Place::Arena {
            offset: slot.arena_offset(),
            incarnation,
            arena: (request.cached_arena != Some(incarnation)).then(|| slot.arena_meta()),
        },
        bounce: None,
        reason: RdmaPathReason::Ok,
    })
}

/// The offer an armed `AnswerWithoutOffer` puts on an attach that made none,
/// so the owner answers as if the reader had offered its backend.
#[cfg(all(
    target_os = "linux",
    feature = "ucx",
    any(test, feature = "test-helpers")
))]
fn forced_offer(
    store: &DataStore,
    request: &RvAttachRequest,
) -> Option<crate::rendezvous::protocol::RdmaOffer> {
    if request.rdma.is_some() || !store.take_answer_without_offer() {
        return None;
    }
    store
        .rdma()
        .map(|rdma| crate::rendezvous::protocol::RdmaOffer {
            backends: vec![rdma.backend.key().to_string()],
            bounce: false,
        })
}

/// Nothing can arm the fault in this build.
#[cfg(all(
    target_os = "linux",
    feature = "ucx",
    not(any(test, feature = "test-helpers"))
))]
fn forced_offer(
    _store: &DataStore,
    _request: &RvAttachRequest,
) -> Option<crate::rendezvous::protocol::RdmaOffer> {
    None
}

/// A duration in whole milliseconds, rounded down.
pub(crate) fn millis(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}

/// Build the `_rv_renew` handler.
pub(crate) fn create_rv_renew_handler(store: Arc<DataStore>) -> crate::Handler {
    crate::Handler::typed_unary(RENEW, move |ctx: crate::TypedContext<RvRenewRequest>| {
        Ok(serve_renew(&store, &ctx.input))
    })
    .strict_reply_when_marked()
    .build()
}

/// What the `_rv_renew` handler answers: the entries it could not renew.
fn serve_renew(store: &DataStore, request: &RvRenewRequest) -> Answer<RenewAnswer> {
    #[cfg(test)]
    store.note_renew(request.entries.iter().map(|entry| entry.attach));
    if request.owner != store.owner() {
        return Err(Refusal::NotMine {
            this: store.owner(),
        });
    }
    let ended = store.renew_attaches(request.entries.iter().map(|e| (e.anchor, e.attach)));
    #[cfg(test)]
    store.note_renewed();
    Ok(RenewAnswer { ended })
}

/// Build the `_rv_done` handler.
pub(crate) fn create_rv_done_handler(store: Arc<DataStore>) -> crate::Handler {
    crate::Handler::typed_unary(DONE, move |ctx: crate::TypedContext<RvDoneRequest>| {
        Ok(serve_done(&store, &ctx.input))
    })
    .strict_reply_when_marked()
    .build()
}

/// What the `_rv_done` handler answers.
fn serve_done(store: &DataStore, request: &RvDoneRequest) -> Answer<Verdict> {
    #[cfg(test)]
    store.note_done_request();
    let done = DoneRequest {
        outcome: request.outcome,
        drop_ref: request.drop_ref,
        source_quiet: request.source_quiet,
    };
    let verdict = store.done(&request.handle, request.attach_id, done)?;
    #[cfg(test)]
    store.note_done((request.outcome, verdict));
    Ok(verdict)
}

/// Build the `_rv_chunk` handler.
pub(crate) fn create_rv_chunk_handler(store: Arc<DataStore>) -> crate::Handler {
    crate::Handler::unary_handler(
        CHUNK,
        move |ctx: crate::Context| -> crate::UnifiedResponse {
            let request: RvChunkRequest = serde_json::from_slice(&ctx.payload)?;
            serve_chunk(&store, &request).map(Some)
        },
    )
    .strict_reply_when_marked()
    .build()
}

/// What the `_rv_chunk` handler answers. The body stays held until the
/// chunk has its own bytes, even if the attach ends during the copy.
fn serve_chunk(store: &DataStore, request: &RvChunkRequest) -> anyhow::Result<Bytes> {
    #[cfg(test)]
    store.note_chunk_request();
    let chunk = store.chunk(&request.handle, request.attach_id, request.chunk_index)?;
    #[cfg(test)]
    store.note_chunk_taken();
    chunk.read().ok_or_else(|| {
        anyhow::anyhow!(
            "chunk {} of {} is outside its body",
            request.chunk_index,
            request.handle
        )
    })
}

/// Build the `_rv_fill` handler.
pub(crate) fn create_rv_fill_handler(store: Arc<DataStore>) -> crate::Handler {
    crate::Handler::typed_unary_async(FILL, move |ctx: crate::TypedContext<RvFillRequest>| {
        let store = Arc::clone(&store);
        async move { serve_fill(&store, &ctx.input).await }
    })
    .strict_reply_when_marked()
    .build()
}

/// What the `_rv_fill` handler answers: `Filled` once the buffer holds the
/// chunk, or `Ended` when the attach has ended.
async fn serve_fill(store: &DataStore, request: &RvFillRequest) -> anyhow::Result<Answer<Fill>> {
    #[cfg(test)]
    store.note_fill_request(request.buffer, request.chunk_index);
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    {
        use crate::rendezvous::store::holds::FillRefusal;
        let hold = match store.fill(
            &request.handle,
            request.attach_id,
            request.buffer,
            request.chunk_index,
        ) {
            Ok(hold) => hold,
            Err(FillRefusal::Handle(refusal)) => return Ok(Err(refusal.into())),
            Err(FillRefusal::Ended { .. }) => return Ok(Ok(Fill::Ended)),
            Err(other) => return Err(other.into()),
        };
        let len = hold.fill().await?;
        Ok(Ok(Fill::Filled { len }))
    }
    // No owner without the RDMA path grants a bounce place.
    #[cfg(not(all(target_os = "linux", feature = "ucx")))]
    {
        let _ = store;
        anyhow::bail!(
            "this owner has no bounce buffers, so it fills none for {}",
            request.handle
        )
    }
}

/// Build the `_rv_ref_add` handler.
pub(crate) fn create_rv_ref_add_handler(store: Arc<DataStore>) -> crate::Handler {
    crate::Handler::typed_unary(REF_ADD, move |ctx: crate::TypedContext<RvRefAddRequest>| {
        let room = super::reply_room(
            ctx.msg.backend(),
            ctx.sender_worker_id(),
            crate::transports::choice::request_origin(),
            crate::rendezvous::protocol::is_strict(ctx.headers.as_ref()),
            ctx.headers.as_ref(),
        )?;
        serve_ref_add(&store, &ctx.input, room)
    })
    .reads_origin()
    .strict_reply_when_marked()
    .build()
}

/// What the `_rv_ref_add` handler answers. `room` is the bytes the answer
/// can take after the reply header, or `None` for no limit.
///
/// The answer is sized before the reference is added. An answer over the
/// route's limit is replaced by an error reply that names no reference, and
/// the reference would hold the bytes for its whole time to live with no
/// holder to release it.
fn serve_ref_add(
    store: &Arc<DataStore>,
    request: &RvRefAddRequest,
    room: Option<usize>,
) -> anyhow::Result<Answer<RefGrant>> {
    let ttl = Duration::from_millis(request.ttl_ms);
    let ref_id = new_hold_id();
    // The widest the answer can be. The deadline sent is never later.
    let widest = RefGrant {
        ref_id,
        deadline_ms: millis(ttl.min(crate::rendezvous::store::MAX_REF_TTL)),
    };
    if let Some(room) = room {
        let needs = serde_json::to_vec(&Answer::Ok(&widest))?.len();
        if needs > room {
            anyhow::bail!(
                "the reply route has {room} bytes after its header, less than the {needs} \
                 bytes the reference grant for {} needs",
                request.handle
            );
        }
    }
    Ok(store
        .add_ref(&request.handle, ref_id, ttl)
        .map(|(ref_id, deadline)| RefGrant {
            ref_id,
            deadline_ms: millis_until(deadline, store.clock().now()),
        })
        .map_err(Into::into))
}

/// Build the `_rv_ref_drop` handler.
pub(crate) fn create_rv_ref_drop_handler(store: Arc<DataStore>) -> crate::Handler {
    crate::Handler::typed_unary(
        REF_DROP,
        move |ctx: crate::TypedContext<RvRefDropRequest>| Ok(serve_ref_drop(&store, &ctx.input)),
    )
    .strict_reply_when_marked()
    .build()
}

/// What the `_rv_ref_drop` handler answers.
fn serve_ref_drop(store: &DataStore, request: &RvRefDropRequest) -> Answer<()> {
    #[cfg(test)]
    store.note_ref_drop_request();
    Ok(store.drop_ref(&request.handle, request.ref_id)?)
}

/// Build the `_rv_ref_renew` handler.
pub(crate) fn create_rv_ref_renew_handler(store: Arc<DataStore>) -> crate::Handler {
    crate::Handler::typed_unary(
        REF_RENEW,
        move |ctx: crate::TypedContext<RvRefRenewRequest>| Ok(serve_ref_renew(&store, &ctx.input)),
    )
    .strict_reply_when_marked()
    .build()
}

/// What the `_rv_ref_renew` handler answers.
fn serve_ref_renew(store: &Arc<DataStore>, request: &RvRefRenewRequest) -> Answer<RefRenewal> {
    let ttl = Duration::from_millis(request.ttl_ms);
    Ok(
        match store.renew_ref(&request.handle, request.ref_id, ttl)? {
            Some(deadline) => RefRenewal::Renewed {
                deadline_ms: millis_until(deadline, store.clock().now()),
            },
            None => RefRenewal::Ended,
        },
    )
}

#[cfg(test)]
mod tests;
