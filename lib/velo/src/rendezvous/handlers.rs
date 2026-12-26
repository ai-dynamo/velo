// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Control-plane handlers for the rendezvous protocol.
//!
//! The handlers are in [`holds`]. This module keeps what they share: the
//! room a reply has on its route, and the checks an owner runs before it
//! grants an arena place.

#[cfg(all(target_os = "linux", feature = "ucx"))]
use crate::rendezvous::store::DataStore;

pub(crate) mod holds;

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
///    itself against the single chunk it would replace (D11).
/// 6. The reader's offer does not name the backend this owner serves (D12).
///    A NIXL-only reader talking to a UCX owner is well-formed and simply
///    unservable.
/// 7. This owner is draining (`draining`). The drain gate lets the read
///    through so that a payload staged before the drain can still be read.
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
