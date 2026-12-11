// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Consumer-side logic for pulling rendezvous data.
//!
//! The receiver drives everything: `_rv_acquire` takes a read lock and settles
//! how the bytes will travel, and then either chunks are pulled or a single
//! RDMA GET is issued. Either way the caller ends holding a lease to detach or
//! release.
//!
//! # Eligibility is decided here, locally, before the acquire (D6)
//!
//! The offer that rides the acquire is built from facts this side already
//! knows: whether this instance has an RDMA arena, whether its kill switch is
//! off, whether the arena has room for the handle's length now, and whether the
//! owner is registered on a transport whose key matches the registry's backend.
//! The last is a lookup in the messenger's own peer table: the GET rides
//! *this* consumer's UCX endpoint to the owner, so "UCX is registered for that
//! peer" is the whole condition. UCX does not have to be the primary
//! transport. A control plane on TCP with UCX beside it is the expected
//! deployment.
//!
//! The room check reads the handle's length, so a full arena costs no
//! descriptor, failed allocation and second acquire. It is a hint: another
//! caller can take the space before the GET's destination is cut, and then
//! the fallback below runs.
//!
//! Nothing is asked of the owner, which is what makes the scheme skew-safe: an
//! owner that does not understand the offer ignores it and answers chunked.
//!
//! A peer that is not registered yet is looked up through discovery before the
//! offer is built, so the first get can take the RDMA path. Without discovery,
//! a get to an unknown owner fails, as any send to it does.
//!
//! # Falling back is a routing decision, never an error
//!
//! Four things can go wrong once the owner has answered with a descriptor: it
//! does not decode, it names a backend this consumer does not have, no
//! registered destination can be had, or the GET itself fails. All four detach
//! the lease, re-acquire with no offer, and pull chunks — which always works,
//! because a pinned slot serves the chunked path too.
//!
//! **Exactly one attempt.** The re-acquire carries no offer, so an owner that
//! answers it with another descriptor is broken; that is an error rather than a
//! second fallback, because a loop here would turn one misbehaving owner into
//! an unbounded storm of round trips.

use std::sync::Arc;

use crate::messenger::ActiveMessageClient;
use crate::messenger::large_payload::PayloadTooLarge;
use crate::{AmSendBuilder, TypedUnaryBuilder, UnaryBuilder};
use anyhow::Result;
use bytes::{Bytes, BytesMut};
use velo_ext::WorkerId;

use crate::rendezvous::RendezvousManager;
use crate::rendezvous::handle::DataHandle;
use crate::rendezvous::protocol::{
    AcquireResponse, DataMetadata, RdmaOffer, RvAcquireRequest, RvDetachRequest, RvMetadataRequest,
    RvPullRequest, RvRefRequest, RvReleaseRequest,
};
use crate::rendezvous::write::RendezvousWrite;
use crate::transports::choice::TransportRoute;

#[cfg(all(target_os = "linux", feature = "ucx"))]
use crate::observability::RdmaPathReason;

/// The transport route pinned once at the start of a remote transfer.
#[derive(Clone, Copy, Debug)]
pub(crate) struct TransferRoute {
    pub(crate) route: TransportRoute,
    pub(crate) named: bool,
}

impl TransferRoute {
    pub(crate) fn named(route: TransportRoute) -> Self {
        Self { route, named: true }
    }

    pub(crate) fn primary(route: TransportRoute) -> Self {
        Self {
            route,
            named: false,
        }
    }
}

/// Consumer-side operations for the rendezvous protocol.
///
/// Free functions over the [`RendezvousManager`] that holds the state, called
/// by that manager once it has decided a handle is remote.
pub struct Consumer;

impl Consumer {
    /// The metadata query, built without sending it.
    pub(crate) fn metadata_request(
        client: &Arc<ActiveMessageClient>,
        handle: DataHandle,
    ) -> Result<TypedUnaryBuilder<DataMetadata>> {
        Ok(
            TypedUnaryBuilder::new_unchecked(Arc::clone(client), "_rv_metadata")
                .payload(&RvMetadataRequest { handle })?
                .worker(handle.owner().worker_id()),
        )
    }

    /// Pull data from a remote handle into a new `Bytes`. The read lock stays
    /// held until the caller detaches or releases. Built for a consumer that
    /// may give up and say nothing, as the messenger's resolver does.
    ///
    /// It refuses a payload of more than `limit` bytes before anything of its
    /// size is allocated. The size checked is the one the owner states in its
    /// acquire answer: `total_len` on the chunked path, the descriptor's
    /// length on the RDMA path. A refusal releases the handle, which is
    /// single-use where a limit is set, and fails with [`PayloadTooLarge`].
    ///
    /// It asks the owner to end a chunked lease that no pull renews within
    /// `lease_timeout`. A lease this call still holds when it returns is
    /// reaped once `lease_timeout` passes, so release it at once.
    pub(crate) async fn get_within(
        manager: &RendezvousManager,
        handle: DataHandle,
        limit: u64,
        lease_timeout: Option<std::time::Duration>,
        route: TransferRoute,
    ) -> Result<(Bytes, u64)> {
        let client = &manager.client()?;
        let target_worker = handle.owner().worker_id();
        let offer = rdma_offer(manager, target_worker, &route, Some(handle.len()));
        let offered = offer.is_some();
        let response = acquire(client, handle, route, offer, lease_timeout).await?;
        let lease = manager.lease_guard_on(handle, response.lease_id(), Some(client), Some(route));

        match response {
            AcquireResponse::Ready {
                lease_id,
                transfer_id,
                total_len,
                chunk_size,
                chunk_count,
            } => {
                match pull_chunks(
                    client,
                    target_worker,
                    route,
                    ChunkPlan {
                        handle,
                        transfer_id,
                        total_len,
                        chunk_size,
                        chunk_count,
                    },
                    limit,
                )
                .await
                {
                    Ok(data) => Ok((data.freeze(), lease.disarm())),
                    Err(e) => {
                        abandon(client, handle, lease_id, route, &e).await;
                        lease.disarm();
                        Err(e)
                    }
                }
            }
            #[cfg(all(target_os = "linux", feature = "ucx"))]
            AcquireResponse::Rdma { .. } if !offered => {
                unsolicited_rdma(
                    manager,
                    client,
                    handle,
                    lease,
                    route,
                    FetchLimits {
                        limit,
                        lease_timeout,
                    },
                )
                .await
            }
            #[cfg(all(target_os = "linux", feature = "ucx"))]
            AcquireResponse::Rdma {
                lease_id,
                descriptor,
                lease_timeout_ms,
            } => {
                let descriptor = with_descriptor_hook(manager, descriptor);
                // Checked here rather than left to the chunked fallback: the
                // fallback would refuse too, but only after a detach and a
                // second acquire, and it would count the refusal as an RDMA
                // path failure.
                if let Some(len) = descriptor_len(&descriptor)
                    && len > limit
                {
                    let refused = PayloadTooLarge { len, limit }.into();
                    abandon(client, handle, lease_id, route, &refused).await;
                    lease.disarm();
                    return Err(refused);
                }
                let mut lease = Some(lease);
                match rdma_pull(
                    manager,
                    handle,
                    &mut lease,
                    route,
                    &descriptor,
                    lease_timeout_ms,
                )
                .await
                {
                    // One copy out of registered memory, so the caller holds an
                    // ordinary `Bytes` with no relationship to the arena and the
                    // space goes back immediately. `get_pinned` is the version
                    // that skips this copy.
                    Ok(buf) => Ok((
                        Bytes::copy_from_slice(&buf),
                        lease.map_or(lease_id, super::LeaseGuard::disarm),
                    )),
                    Err(reason) => {
                        fallback_chunked(
                            manager,
                            client,
                            handle,
                            lease,
                            route,
                            reason,
                            FetchLimits {
                                limit,
                                lease_timeout,
                            },
                        )
                        .await
                    }
                }
            }
            #[cfg(not(all(target_os = "linux", feature = "ucx")))]
            AcquireResponse::Rdma { .. } => {
                let _ = offered;
                unsolicited_rdma(
                    manager,
                    client,
                    handle,
                    lease,
                    route,
                    FetchLimits {
                        limit,
                        lease_timeout,
                    },
                )
                .await
            }
        }
    }

    /// Pull data from a remote handle straight into registered memory, with no
    /// copy out.
    ///
    /// When the owner answers with a descriptor the NIC writes into the
    /// returned buffer and nothing is copied at all. When it answers chunked —
    /// an in-memory slot, a payload under the threshold, a kill switch — the
    /// chunks are pulled and then copied into an arena buffer, so the return
    /// type is the same either way and the caller does not branch.
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    pub(crate) async fn get_pinned(
        manager: &RendezvousManager,
        handle: DataHandle,
        route: TransferRoute,
    ) -> Result<(crate::rendezvous::rdma::PinnedBuf, u64)> {
        let client = &manager.client()?;
        let target_worker = handle.owner().worker_id();
        let offer = rdma_offer(manager, target_worker, &route, Some(handle.len()));
        let offered = offer.is_some();
        let response = acquire(client, handle, route, offer, None).await?;
        let lease = manager.lease_guard_on(handle, response.lease_id(), Some(client), Some(route));

        match response {
            AcquireResponse::Rdma { .. } if !offered => {
                let (data, lease_id) = unsolicited_rdma(
                    manager,
                    client,
                    handle,
                    lease,
                    route,
                    FetchLimits {
                        limit: u64::MAX,
                        lease_timeout: None,
                    },
                )
                .await?;
                let lease = manager.lease_guard_on(handle, lease_id, Some(client), Some(route));
                let buf = copy_into_pool(manager, &data)?;
                Ok((buf, lease.disarm()))
            }
            AcquireResponse::Rdma {
                lease_id,
                descriptor,
                lease_timeout_ms,
            } => {
                let descriptor = with_descriptor_hook(manager, descriptor);
                let mut lease = Some(lease);
                match rdma_pull(
                    manager,
                    handle,
                    &mut lease,
                    route,
                    &descriptor,
                    lease_timeout_ms,
                )
                .await
                {
                    Ok(buf) => Ok((buf, lease.map_or(lease_id, super::LeaseGuard::disarm))),
                    Err(reason) => {
                        // The fallback returns a *fresh* lease, and the copy
                        // below can still fail — a full arena, a
                        // registry that has gone away. Guard it, or the failure
                        // holds a chunked lease until the owner reaps it.
                        let (data, lease_id) = fallback_chunked(
                            manager,
                            client,
                            handle,
                            lease,
                            route,
                            reason,
                            FetchLimits {
                                limit: u64::MAX,
                                lease_timeout: None,
                            },
                        )
                        .await?;
                        let lease =
                            manager.lease_guard_on(handle, lease_id, Some(client), Some(route));
                        let buf = copy_into_pool(manager, &data)?;
                        Ok((buf, lease.disarm()))
                    }
                }
            }
            AcquireResponse::Ready {
                lease_id,
                transfer_id,
                total_len,
                chunk_size,
                chunk_count,
            } => {
                match pull_chunks(
                    client,
                    target_worker,
                    route,
                    ChunkPlan {
                        handle,
                        transfer_id,
                        total_len,
                        chunk_size,
                        chunk_count,
                    },
                    u64::MAX,
                )
                .await
                {
                    Ok(data) => {
                        let buf = copy_into_pool(manager, &data)?;
                        Ok((buf, lease.disarm()))
                    }
                    Err(e) => {
                        if let Err(cleanup_err) = detach(client, handle, lease_id, route).await {
                            tracing::warn!(
                                "Failed to detach lease {lease_id} after pull failure: {cleanup_err}"
                            );
                        }
                        lease.disarm();
                        Err(e)
                    }
                }
            }
        }
    }

    /// Pull data from a remote handle into an explicit destination buffer.
    ///
    /// Acquires a read lock and transfers the data into `dest`. The read lock
    /// remains held until `detach()` or `release()` is called.
    pub(crate) async fn get_into(
        manager: &RendezvousManager,
        handle: DataHandle,
        dest: &mut impl RendezvousWrite,
        route: TransferRoute,
    ) -> Result<u64> {
        let client = &manager.client()?;
        let target_worker = handle.owner().worker_id();
        // A destination in this instance's arena needs no arena space. Any
        // other lands the GET in an arena buffer first, so it needs room for
        // the payload.
        let room_for = local_destination(manager, dest)
            .is_none()
            .then_some(handle.len());
        let offer = rdma_offer(manager, target_worker, &route, room_for);
        let offered = offer.is_some();
        let response = acquire(client, handle, route, offer, None).await?;
        let lease = manager.lease_guard_on(handle, response.lease_id(), Some(client), Some(route));

        match response {
            AcquireResponse::Ready {
                lease_id,
                transfer_id,
                total_len,
                chunk_size,
                chunk_count,
            } => {
                match pull_chunks_into(
                    client,
                    target_worker,
                    route,
                    ChunkPlan {
                        handle,
                        transfer_id,
                        total_len,
                        chunk_size,
                        chunk_count,
                    },
                    dest,
                )
                .await
                {
                    Ok(()) => Ok(lease.disarm()),
                    Err(e) => {
                        // Best-effort cleanup: release read lock to prevent owner-side leak
                        if let Err(cleanup_err) = detach(client, handle, lease_id, route).await {
                            tracing::warn!(
                                "Failed to detach lease {lease_id} after pull failure: {cleanup_err}"
                            );
                        }
                        lease.disarm();
                        Err(e)
                    }
                }
            }
            #[cfg(all(target_os = "linux", feature = "ucx"))]
            AcquireResponse::Rdma { .. } if !offered => {
                let (data, lease_id) = unsolicited_rdma(
                    manager,
                    client,
                    handle,
                    lease,
                    route,
                    FetchLimits {
                        limit: u64::MAX,
                        lease_timeout: None,
                    },
                )
                .await?;
                let lease = manager.lease_guard_on(handle, lease_id, Some(client), Some(route));
                dest.write_chunk(0, &data)?;
                Ok(lease.disarm())
            }
            #[cfg(all(target_os = "linux", feature = "ucx"))]
            AcquireResponse::Rdma {
                lease_id,
                descriptor,
                lease_timeout_ms,
            } => {
                let descriptor = with_descriptor_hook(manager, descriptor);
                let mut lease = Some(lease);
                match rdma_pull_into(
                    manager,
                    handle,
                    &mut lease,
                    route,
                    &descriptor,
                    lease_timeout_ms,
                    dest,
                )
                .await
                {
                    Ok(()) => Ok(lease.map_or(lease_id, super::LeaseGuard::disarm)),
                    Err(reason) => {
                        let (data, lease_id) = fallback_chunked(
                            manager,
                            client,
                            handle,
                            lease,
                            route,
                            reason,
                            FetchLimits {
                                limit: u64::MAX,
                                lease_timeout: None,
                            },
                        )
                        .await?;
                        // `write_chunk` refuses a destination too small for the
                        // payload, and that refusal must not take the fresh
                        // lease with it.
                        let lease =
                            manager.lease_guard_on(handle, lease_id, Some(client), Some(route));
                        dest.write_chunk(0, &data)?;
                        Ok(lease.disarm())
                    }
                }
            }
            #[cfg(not(all(target_os = "linux", feature = "ucx")))]
            AcquireResponse::Rdma { .. } => {
                let _ = offered;
                let (data, lease_id) = unsolicited_rdma(
                    manager,
                    client,
                    handle,
                    lease,
                    route,
                    FetchLimits {
                        limit: u64::MAX,
                        lease_timeout: None,
                    },
                )
                .await?;
                let lease = manager.lease_guard_on(handle, lease_id, Some(client), Some(route));
                dest.write_chunk(0, &data)?;
                Ok(lease.disarm())
            }
        }
    }

    /// The refcount increment, built without sending it.
    pub(crate) fn ref_request(
        client: &Arc<ActiveMessageClient>,
        handle: DataHandle,
    ) -> Result<UnaryBuilder> {
        Ok(UnaryBuilder::new_unchecked(Arc::clone(client), "_rv_ref")
            .raw_payload(Bytes::from(serde_json::to_vec(&RvRefRequest { handle })?))
            .worker(handle.owner().worker_id()))
    }

    /// The detach message, built without sending it. The send holds only the
    /// messenger's client, so a task that awaits it does not keep the
    /// Messenger alive.
    pub(crate) fn detach_request(
        client: &Arc<ActiveMessageClient>,
        handle: DataHandle,
        lease_id: u64,
        route: Option<TransferRoute>,
    ) -> Result<AmSendBuilder> {
        let mut send = AmSendBuilder::new_unchecked(Arc::clone(client), "_rv_detach")
            .raw_payload(Bytes::from(serde_json::to_vec(&RvDetachRequest {
                handle,
                lease_id,
            })?))
            .worker(handle.owner().worker_id());
        if let Some(tr) = route {
            send = send.route(tr.route);
        }
        Ok(send)
    }

    /// The release message, built without sending it.
    pub(crate) fn release_request(
        client: &Arc<ActiveMessageClient>,
        handle: DataHandle,
        lease_id: u64,
        route: Option<TransferRoute>,
    ) -> Result<AmSendBuilder> {
        let mut send = AmSendBuilder::new_unchecked(Arc::clone(client), "_rv_release")
            .raw_payload(Bytes::from(serde_json::to_vec(&RvReleaseRequest {
                handle,
                lease_id,
            })?))
            .worker(handle.owner().worker_id());
        if let Some(tr) = route {
            send = send.route(tr.route);
        }
        Ok(send)
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum LeaseEndKind {
    Detach,
    Release,
}

/// Send a lease frame: a renewal or a lease end. It carries no payload.
///
/// The frame goes on the transfer's pinned route first. If that send fails,
/// `rerouted` gets the error and the frame goes once more with no route. A
/// lease must not depend on one route. The GET of an unnamed fetch does not
/// run on the pinned route and can outlast it, and the owner reaps a lease
/// that is not renewed while that GET still reads the slot. A lease with no
/// deadline stays on the owner when its end is lost.
///
/// Only a failure that the first send reports starts the second one. A frame
/// that waits for admission keeps waiting. The send looks for a failure once,
/// at admission, and a later one does not reach this call.
///
/// The second frame is safe when the first one arrived after all: the owner
/// ends a lease id once and never gives the id out again.
pub(crate) async fn send_lease_frame(
    route: Option<TransferRoute>,
    build: impl Fn(Option<TransferRoute>) -> Result<AmSendBuilder>,
    rerouted: impl FnOnce(&anyhow::Error),
) -> Result<()> {
    let first = build(route)?.send().await;
    match first {
        Err(error) if route.is_some() => {
            rerouted(&error);
            build(None)?.send().await
        }
        other => other,
    }
}

/// End a lease on its owner, as [`send_lease_frame`] sends it.
pub(crate) async fn end_lease_remote(
    client: &Arc<ActiveMessageClient>,
    handle: DataHandle,
    lease_id: u64,
    route: Option<TransferRoute>,
    kind: LeaseEndKind,
) -> Result<()> {
    send_lease_frame(
        route,
        |route| match kind {
            LeaseEndKind::Detach => Consumer::detach_request(client, handle, lease_id, route),
            LeaseEndKind::Release => Consumer::release_request(client, handle, lease_id, route),
        },
        |error| {
            tracing::warn!(
                %handle,
                lease = lease_id,
                %error,
                "rendezvous: lease end failed on its pinned route; sending it with no route"
            )
        },
    )
    .await
}

/// Detach a lease through the client alone.
async fn detach(
    client: &Arc<ActiveMessageClient>,
    handle: DataHandle,
    lease_id: u64,
    route: TransferRoute,
) -> Result<()> {
    end_lease_remote(client, handle, lease_id, Some(route), LeaseEndKind::Detach).await
}

/// Give up a lease after a failed pull.
///
/// A payload refused for its size is released, not detached: only the
/// transparent resolver sets a limit, its handles are single-use, and a
/// detached one would keep the payload on its owner with nobody left to take
/// it. Any other failure detaches, so the read lock does not leak on the
/// owner. Best effort: a failure to send is logged.
async fn abandon(
    client: &Arc<ActiveMessageClient>,
    handle: DataHandle,
    lease_id: u64,
    route: TransferRoute,
    error: &anyhow::Error,
) {
    let sent = if error.downcast_ref::<PayloadTooLarge>().is_some() {
        end_lease_remote(client, handle, lease_id, Some(route), LeaseEndKind::Release).await
    } else {
        detach(client, handle, lease_id, route).await
    };
    if let Err(e) = sent {
        tracing::warn!(%handle, lease = lease_id, error = %e, "rendezvous: could not give up a lease after a failed pull");
    }
}

/// Send one `_rv_acquire`, carrying `offer` if there is one, and asking for a
/// chunked lease deadline of `lease_timeout` if there is one.
async fn acquire(
    client: &Arc<ActiveMessageClient>,
    handle: DataHandle,
    route: TransferRoute,
    offer: Option<RdmaOffer>,
    lease_timeout: Option<std::time::Duration>,
) -> Result<AcquireResponse> {
    let mut call =
        TypedUnaryBuilder::<AcquireResponse>::new_unchecked(Arc::clone(client), "_rv_acquire")
            .payload(&RvAcquireRequest {
                handle,
                rdma: offer,
            })?
            .worker(handle.owner().worker_id())
            .route(route.route);
    if let Some(headers) = crate::rendezvous::protocol::transfer_headers(route.named, lease_timeout)
    {
        call = call.headers(headers);
    }
    let response: AcquireResponse = call.send().await?;
    Ok(response)
}

/// A build without the RDMA path never offers. The function exists so the call
/// sites read the same either way.
#[cfg(not(all(target_os = "linux", feature = "ucx")))]
pub(crate) fn rdma_offer(
    _manager: &RendezvousManager,
    _target: WorkerId,
    _route: &TransferRoute,
    _room_for: Option<u64>,
) -> Option<RdmaOffer> {
    None
}

/// `dest`'s registered range, when it lies in this instance's arena.
///
/// Region ids are local to a transport, and every instance maps its arena at
/// build. So a [`PinnedWriter`](crate::PinnedWriter) from another instance in
/// this process names a region here by accident, and a GET to it would land
/// over a buffer of this instance. The offer and the transfer both ask here,
/// so they cannot disagree.
#[cfg(all(target_os = "linux", feature = "ucx"))]
fn local_destination<'a>(
    manager: &RendezvousManager,
    dest: &'a mut impl RendezvousWrite,
) -> Option<crate::rendezvous::write::RdmaDestination<'a>> {
    let ctx = manager.data_store().rdma()?;
    dest.rdma_destination()
        .filter(|target| ctx.registry.owns(target))
}

/// Without UCX no destination is registered memory.
#[cfg(not(all(target_os = "linux", feature = "ucx")))]
fn local_destination<'a>(
    _manager: &RendezvousManager,
    _dest: &'a mut impl RendezvousWrite,
) -> Option<crate::rendezvous::write::RdmaDestination<'a>> {
    None
}

/// What this consumer can pull with, for an acquire aimed at `target` (D6).
///
/// `room_for` is the length the GET's destination will take from the arena,
/// or `None` when the caller brings its own destination.
///
/// Computed per get rather than cached: peer registration changes over a
/// process's life, and an offer that outlived the endpoint it was based on
/// would send the owner down a path this side can no longer walk. See the
/// module docs for the conditions.
#[cfg(all(target_os = "linux", feature = "ucx"))]
pub(crate) fn rdma_offer(
    manager: &RendezvousManager,
    target: WorkerId,
    route: &TransferRoute,
    room_for: Option<u64>,
) -> Option<RdmaOffer> {
    let store = manager.data_store();
    let Some(ctx) = store.rdma().filter(|ctx| ctx.registry.has_arena()) else {
        store.record_path(RdmaPathReason::NotConfigured);
        return None;
    };
    if !ctx.config.enabled {
        store.record_path(RdmaPathReason::KillSwitch);
        return None;
    }
    if let Some(len) = room_for
        && !ctx.registry.could_fit(len)
    {
        store.record_path(RdmaPathReason::PoolExhausted);
        return None;
    }
    let messenger = manager.messenger().ok()?;
    let backend = messenger.backend();
    // An owner this instance has never registered has no endpoint to GET over,
    // whatever transports it advertises.
    let Ok(instance) = backend.try_translate_worker_id(target) else {
        store.record_path(RdmaPathReason::NoOffer);
        return None;
    };
    // A named fetch uses RDMA only when it names the transport that owns the
    // RDMA registry. An unnamed fetch keeps "registered is enough", checked
    // against that same transport rather than the backend kind string.
    let serves = if route.named {
        backend.transport_key(route.route.origin) == ctx.transport
    } else {
        backend
            .transport_route(&ctx.transport)
            .and_then(|r| {
                backend.check_served(instance, crate::transports::choice::Route::Named(r.origin))
            })
            .is_ok()
    };
    if !serves {
        store.record_path(RdmaPathReason::NoOffer);
        return None;
    }
    // A GET to this owner was refused before: over a tcp-only lane velo does
    // not use UCX's software GET. Offering again would cost a descriptor, a
    // refused GET and a second acquire per transfer, for the same chunks.
    if ctx.registry.refuses_get(instance) {
        store.record_path(RdmaPathReason::NoNativeGet);
        return None;
    }
    Some(RdmaOffer {
        backends: vec![ctx.backend.key().to_string()],
    })
}

/// Apply an armed descriptor fault, if there is one. Identity in a release
/// build, where the hook does not exist.
#[cfg(all(target_os = "linux", feature = "ucx"))]
fn with_descriptor_hook(manager: &RendezvousManager, descriptor: Vec<u8>) -> Vec<u8> {
    #[cfg(feature = "test-helpers")]
    if let Some(hook) = manager.take_descriptor_hook() {
        return hook.corrupt(descriptor);
    }
    let _ = manager;
    descriptor
}

/// What an armed transfer fault asks of the GET. Always `None` in a build
/// without `test-helpers`, where nothing can arm one.
#[cfg(all(target_os = "linux", feature = "ucx"))]
#[cfg_attr(not(feature = "test-helpers"), allow(dead_code))]
enum TransferHook {
    /// Report the transfer as failed without issuing it.
    Fail,
    /// Issue it, but only when this future ends.
    After(futures::future::BoxFuture<'static, ()>),
}

#[cfg(all(target_os = "linux", feature = "ucx"))]
fn take_transfer_hook(manager: &RendezvousManager) -> Option<TransferHook> {
    #[cfg(feature = "test-helpers")]
    {
        use crate::rendezvous::RdmaTestHook;
        let wait: futures::future::BoxFuture<'static, ()> = match manager.take_get_hook()? {
            RdmaTestHook::FailGet => return Some(TransferHook::Fail),
            // The sleep is made on the first poll, so the delay starts when
            // the transfer task does.
            RdmaTestHook::SlowGet(delay) => Box::pin(async move {
                tokio::time::sleep(delay).await;
            }),
            RdmaTestHook::HoldGet(gate) => Box::pin(async move {
                gate.opened().await;
            }),
            _ => return None,
        };
        Some(TransferHook::After(wait))
    }
    #[cfg(not(feature = "test-helpers"))]
    {
        let _ = manager;
        None
    }
}

/// Why an RDMA transfer could not be completed.
///
/// Every variant means the same thing to the caller — detach, re-acquire
/// chunked, once — so this exists to carry the *reason* to the metric and the
/// log rather than to be matched on.
#[cfg(all(target_os = "linux", feature = "ucx"))]
struct RdmaFallback {
    reason: RdmaPathReason,
    detail: String,
}

#[cfg(all(target_os = "linux", feature = "ucx"))]
impl RdmaFallback {
    fn new(reason: RdmaPathReason, detail: impl Into<String>) -> Self {
        Self {
            reason,
            detail: detail.into(),
        }
    }
}

/// Read the range the owner's descriptor names into an arena buffer.
#[cfg(all(target_os = "linux", feature = "ucx"))]
async fn rdma_pull(
    manager: &RendezvousManager,
    handle: DataHandle,
    lease: &mut Option<super::LeaseGuard>,
    route: TransferRoute,
    descriptor: &[u8],
    lease_timeout_ms: u64,
) -> Result<crate::rendezvous::rdma::PinnedBuf, RdmaFallback> {
    let (ctx, desc) = decode_for(manager, descriptor)?;
    let len = usize::try_from(desc.len).map_err(|_| {
        RdmaFallback::new(
            RdmaPathReason::DecodeError,
            format!(
                "descriptor length {} does not fit this address space",
                desc.len
            ),
        )
    })?;

    let buf = ctx
        .registry
        .alloc_pinned(len)
        .map_err(|e| RdmaFallback::new(super::rdma::refusal_reason(&e), e.to_string()))?;

    // The destination holds the transfer's claim on the arena space. If this
    // future is dropped mid-flight, `buf` goes with it but the space does not
    // come back until the backend has finished writing into it.
    let dest = crate::rendezvous::write::RdmaDestination::held(&buf);
    run_get(manager, handle, lease, route, &desc, dest, lease_timeout_ms).await?;
    Ok(buf)
}

/// Read the descriptor into the caller's destination, using the destination's
/// own registered memory when it has some.
#[cfg(all(target_os = "linux", feature = "ucx"))]
async fn rdma_pull_into(
    manager: &RendezvousManager,
    handle: DataHandle,
    lease: &mut Option<super::LeaseGuard>,
    route: TransferRoute,
    descriptor: &[u8],
    lease_timeout_ms: u64,
    dest: &mut impl RendezvousWrite,
) -> Result<(), RdmaFallback> {
    let (_ctx, desc) = decode_for(manager, descriptor)?;
    let len = usize::try_from(desc.len).map_err(|_| {
        RdmaFallback::new(
            RdmaPathReason::DecodeError,
            format!(
                "descriptor length {} does not fit this address space",
                desc.len
            ),
        )
    })?;

    // The zero-copy case: the destination is registered memory in this
    // instance's arena, so the NIC writes into it and nothing is copied.
    if let Some(target) = local_destination(manager, dest) {
        if target.capacity() < desc.len {
            return Err(RdmaFallback::new(
                RdmaPathReason::DecodeError,
                format!(
                    "destination holds {} bytes, descriptor names {}",
                    target.capacity(),
                    desc.len
                ),
            ));
        }
        return run_get(
            manager,
            handle,
            lease,
            route,
            &desc,
            target,
            lease_timeout_ms,
        )
        .await;
    }

    // Otherwise the GET lands in an arena buffer and is copied once. This is
    // still the RDMA path — one memcpy against the several `_rv_pull` round
    // trips the chunked path would have cost — and the destination's own
    // semantics are exactly what they were. A `Vec`, a `BytesMut` and a
    // `&mut [u8]` all take this branch.
    //
    // Deliberately *no* capacity check here: `write_chunk` is what decides
    // whether a destination can take the bytes, and the growable destinations
    // answer that by resizing. Pre-empting it with `capacity()` would send a
    // `Vec::with_capacity(0)` down the fallback path over a number that says
    // nothing about whether the write would have succeeded. The registered
    // branch above does need its check, because the NIC writes without asking.
    let _ = len;
    let buf = rdma_pull(manager, handle, lease, route, descriptor, lease_timeout_ms).await?;
    // A destination that refuses the write refuses it on the chunked path too,
    // so this reaches the caller as an error either way — one extra round trip
    // for a destination that was never going to work.
    dest.write_chunk(0, &buf)
        .map_err(|e| RdmaFallback::new(RdmaPathReason::GetFailed, e.to_string()))
}

/// The length a descriptor states, or `None` when it does not decode: the
/// transfer then falls back to the chunked path, which checks its own length.
#[cfg(all(target_os = "linux", feature = "ucx"))]
fn descriptor_len(descriptor: &[u8]) -> Option<u64> {
    crate::rendezvous::descriptor::RdmaDescriptor::decode(descriptor)
        .ok()
        .map(|desc| desc.len)
}

/// Decode a descriptor and check it against this instance's backend.
#[cfg(all(target_os = "linux", feature = "ucx"))]
fn decode_for<'a>(
    manager: &'a RendezvousManager,
    descriptor: &[u8],
) -> Result<
    (
        &'a crate::rendezvous::RdmaContext,
        crate::rendezvous::descriptor::RdmaDescriptor,
    ),
    RdmaFallback,
> {
    let ctx = manager.data_store().rdma().ok_or_else(|| {
        RdmaFallback::new(
            RdmaPathReason::PoolExhausted,
            "no rdma registry on this instance",
        )
    })?;
    let desc = crate::rendezvous::descriptor::RdmaDescriptor::decode(descriptor)
        .map_err(|e| RdmaFallback::new(RdmaPathReason::DecodeError, e.to_string()))?;
    if desc.backend != ctx.backend {
        return Err(RdmaFallback::new(
            RdmaPathReason::DecodeError,
            format!(
                "descriptor names backend {:?}, this instance serves {:?}",
                desc.backend, ctx.backend
            ),
        ));
    }
    Ok((ctx, desc))
}

/// Issue the GET, keeping the lease alive while it runs.
#[cfg(all(target_os = "linux", feature = "ucx"))]
async fn run_get(
    manager: &RendezvousManager,
    handle: DataHandle,
    lease: &mut Option<super::LeaseGuard>,
    _route: TransferRoute,
    desc: &crate::rendezvous::descriptor::RdmaDescriptor,
    mut dest: crate::rendezvous::write::RdmaDestination<'_>,
    lease_timeout_ms: u64,
) -> Result<(), RdmaFallback> {
    let store = manager.data_store();
    let ctx = store.rdma().ok_or_else(|| {
        RdmaFallback::new(
            RdmaPathReason::PoolExhausted,
            "no rdma registry on this instance",
        )
    })?;
    // The owner refuses a handle with the wrong length, so a descriptor of
    // another length comes from a broken owner. No GET posts for it.
    if desc.len != handle.len() {
        return Err(RdmaFallback::new(
            RdmaPathReason::DecodeError,
            format!(
                "descriptor length {} does not match {handle}, which is {} bytes long",
                desc.len,
                handle.len()
            ),
        ));
    }
    let peer = manager
        .messenger()
        .map_err(|e| RdmaFallback::new(RdmaPathReason::GetFailed, e.to_string()))?
        .backend()
        .try_translate_worker_id(handle.owner().worker_id())
        .map_err(|e| {
            RdmaFallback::new(
                RdmaPathReason::GetFailed,
                format!("owner is not registered: {e}"),
            )
        })?;

    let req = crate::rendezvous::rdma::BackendGet {
        peer,
        remote_addr: desc.addr,
        packed_key: desc.packed_key.clone(),
        local_region_id: dest.region_id(),
        local_offset: dest.offset(),
        len: desc.len,
        // A lease descriptor names no incarnation.
        incarnation: None,
        endpoint: None,
    };

    let wait = match take_transfer_hook(manager) {
        Some(TransferHook::Fail) => {
            return Err(RdmaFallback::new(
                RdmaPathReason::GetFailed,
                "injected transfer failure",
            ));
        }
        Some(TransferHook::After(wait)) => Some(wait),
        None => None,
    };

    // The transfer is *spawned*, not awaited in place, and both the
    // destination's reservation and the owner's `LeaseGuard` move into it,
    // along with the lease-renewal loop.
    //
    // Dropping a `get`, `get_pinned`, or `get_into` future must neither free
    // the destination's granules nor stop renewing or detach the owner's pinned
    // slot while the NIC is still reading from it. Running `with_lease_renewal`
    // inside the spawned task keeps the lease alive until `registry.get(req)`
    // completes or is cancelled at the UCX level ("cancel before drop").
    //
    // The reservation goes to the backend with the GET, and the backend lets
    // it go once the GET can no longer write the range. That can be after
    // `get` answers: the worker answers `ShuttingDown` at teardown before UCX
    // has finished.
    let hold: crate::rendezvous::rdma::Keepalive = Arc::new(dest.take_hold());
    let lease_guard = lease.take().expect("lease guard armed");
    let registry = Arc::clone(&ctx.registry);
    let transfer = ctx.registry.runtime().spawn(async move {
        let outcome = with_lease_renewal(&lease_guard, lease_timeout_ms, async {
            if let Some(wait) = wait {
                wait.await;
            }
            registry.get(req, hold).await
        })
        .await;
        (outcome, lease_guard)
    });

    let started = std::time::Instant::now();
    let outcome = match transfer.await {
        Ok((outcome, lease_guard)) => {
            *lease = Some(lease_guard);
            outcome
        }
        // The task panicked or the runtime is going down. The reservation
        // and lease guard went with it either way.
        Err(join) => Err(crate::rendezvous::rdma::RdmaError::Backend(format!(
            "rdma transfer task: {join}"
        ))),
    };

    match outcome {
        Ok(()) => {
            if let Some(m) = store.metrics() {
                m.record_rendezvous_rdma_get(started.elapsed());
            }
            store.record_path(RdmaPathReason::Ok);
            Ok(())
        }
        Err(e) => Err(RdmaFallback::new(RdmaPathReason::GetFailed, e.to_string())),
    }
}

/// Run `transfer` while keeping its lease alive with `_rv_lease_renew` (D8).
///
/// The renewal is GET-scoped and nothing else. It runs inside the spawned GET
/// task and stops when the GET ends — not when the caller's future is dropped,
/// because the NIC may still be reading the source until the backend finishes.
///
/// The GET's end stops it at once, also while a renewal waits for admission
/// on a full send channel. So the task polls the GET beside the whole renewal
/// loop. A renewal in a `select!` arm's body would run alone: the task would
/// not see the GET finish, and would keep the destination pinned and the
/// caller waiting until the renewal was admitted.
///
/// **Holding a lease idle is not supported in v1.** Once the transfer is done
/// the standing deadline applies and the reaper is the backstop, so a caller
/// that wants to hold a lease across a long pause should release and re-acquire
/// instead. Renewing for as long as a caller holds a lease would leave the
/// reaper unable to tell a live holder from a crashed one, which is the entire
/// reason it exists.
///
/// A `lease_timeout_ms` of zero is an owner that set no deadline — there is
/// nothing to renew, and the transfer runs unwrapped.
#[cfg(all(target_os = "linux", feature = "ucx"))]
async fn with_lease_renewal<F, T>(
    guard: &super::LeaseGuard,
    lease_timeout_ms: u64,
    transfer: F,
) -> T
where
    F: std::future::Future<Output = T>,
{
    if lease_timeout_ms == 0 {
        return transfer.await;
    }
    // Half the deadline, floored so a tiny timeout does not spin. The owner
    // scans at the same cadence, so two renewals fit inside every deadline even
    // if one is lost.
    let period = std::time::Duration::from_millis(lease_timeout_ms / 2)
        .max(std::time::Duration::from_millis(5));
    tokio::select! {
        biased;
        out = transfer => out,
        never = renew_every(guard, period) => match never {},
    }
}

/// Renew `guard`'s lease every `period`, until dropped.
///
/// No panic leaves a renewal: it is logged, and the loop goes on. This runs
/// in the task that owns the GET's destination and its lease guard. A panic
/// that left that task would drop both while UCX can still write into the
/// destination and read the source. A lost renewal is harmless: the standing
/// deadline still applies.
#[cfg(all(target_os = "linux", feature = "ucx"))]
async fn renew_every(
    guard: &super::LeaseGuard,
    period: std::time::Duration,
) -> std::convert::Infallible {
    loop {
        tokio::time::sleep(period).await;
        // `AssertUnwindSafe`: a renewal only reads the guard.
        let renewal = std::panic::AssertUnwindSafe(guard.renew());
        if let Err(panic) = futures::FutureExt::catch_unwind(renewal).await {
            // The line runs a subscriber, which can panic too.
            contain_panic(|| {
                tracing::error!(
                    lease = guard.lease_id,
                    panic = panic_message(&*panic),
                    "rendezvous: a lease renewal panicked; the GET goes on and the standing \
                     deadline still applies"
                )
            });
            drop_panic(panic);
        }
    }
}

/// Run `f`, and drop a panic that it raises. No panic leaves this function.
/// For a log line on a path that must not unwind: the line runs a subscriber,
/// which is the application's code and can panic.
#[cfg(all(target_os = "linux", feature = "ucx"))]
#[cold]
fn contain_panic(f: impl FnOnce()) {
    if let Err(panic) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(f)) {
        drop_panic(panic);
    }
}

/// Drop a caught panic's payload. No panic leaves this function: a payload's
/// drop can panic, so it runs in `catch_unwind`. That panic's own payload is
/// leaked, because its drop could panic as well.
#[cfg(all(target_os = "linux", feature = "ucx"))]
#[cold]
fn drop_panic(panic: Box<dyn std::any::Any + Send>) {
    let dropped = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || drop(panic)));
    if let Err(second) = dropped {
        std::mem::forget(second);
    }
}

/// The text of a panic's payload, for a log line.
#[cfg(all(target_os = "linux", feature = "ucx"))]
fn panic_message(panic: &(dyn std::any::Any + Send)) -> &str {
    panic
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| panic.downcast_ref::<&str>().copied())
        .unwrap_or("non-string panic payload")
}

struct FetchLimits {
    limit: u64,
    lease_timeout: Option<std::time::Duration>,
}

/// Detach the lease and pull the same handle chunked instead. **One attempt.**
#[cfg(all(target_os = "linux", feature = "ucx"))]
async fn fallback_chunked(
    manager: &RendezvousManager,
    client: &Arc<ActiveMessageClient>,
    handle: DataHandle,
    lease: Option<super::LeaseGuard>,
    route: TransferRoute,
    fallback: RdmaFallback,
    limits: FetchLimits,
) -> Result<(Bytes, u64)> {
    let store = manager.data_store();
    store.record_path(fallback.reason);
    tracing::warn!(
        %handle,
        lease = lease.as_ref().map(|g| g.lease_id),
        reason = fallback.reason.as_str(),
        detail = %fallback.detail,
        "rendezvous: falling back to the chunked path for this transfer"
    );

    // The owner's lease is tied to a transfer that will never happen. Detach it
    // before asking for another, or the slot carries two read locks and the
    // first is released only when its deadline passes.
    if let Some(lease) = lease {
        let lease_id = lease.lease_id;
        if let Err(e) = detach(client, handle, lease_id, route).await {
            tracing::warn!(%handle, error = %e, "rendezvous: could not detach before falling back");
        }
        lease.disarm();
    }
    chunked_only(
        manager,
        client,
        handle,
        route,
        limits.limit,
        limits.lease_timeout,
    )
    .await
}

/// An owner answered `Rdma` to an acquire that carried no offer.
///
/// Reachable from a build without the RDMA path, or from a nonconforming owner
/// that ignored a missing offer (for example on a non-UCX named route). Detach
/// that lease and re-acquire chunked with no offer.
async fn unsolicited_rdma(
    manager: &RendezvousManager,
    client: &Arc<ActiveMessageClient>,
    handle: DataHandle,
    lease: super::LeaseGuard,
    route: TransferRoute,
    limits: FetchLimits,
) -> Result<(Bytes, u64)> {
    let lease_id = lease.lease_id;
    tracing::warn!(
        %handle,
        "rendezvous: owner answered with an RDMA descriptor for an acquire that offered \
         nothing; falling back to the chunked path"
    );
    if let Err(e) = detach(client, handle, lease_id, route).await {
        tracing::warn!(%handle, error = %e, "rendezvous: could not detach before falling back");
    }
    lease.disarm();
    chunked_only(
        manager,
        client,
        handle,
        route,
        limits.limit,
        limits.lease_timeout,
    )
    .await
}

/// Acquire with no offer and pull the chunks.
///
/// The terminal path: it does not fall back to anything. An owner that answers
/// a no-offer acquire with a descriptor is broken, and this reports that rather
/// than recursing — a retry loop here would turn one such owner into an
/// unbounded storm of round trips.
async fn chunked_only(
    manager: &RendezvousManager,
    client: &Arc<ActiveMessageClient>,
    handle: DataHandle,
    route: TransferRoute,
    limit: u64,
    lease_timeout: Option<std::time::Duration>,
) -> Result<(Bytes, u64)> {
    let target_worker = handle.owner().worker_id();
    let response = acquire(client, handle, route, None, lease_timeout).await?;
    let lease = manager.lease_guard_on(handle, response.lease_id(), Some(client), Some(route));
    match response {
        AcquireResponse::Ready {
            lease_id,
            transfer_id,
            total_len,
            chunk_size,
            chunk_count,
        } => {
            match pull_chunks(
                client,
                target_worker,
                route,
                ChunkPlan {
                    handle,
                    transfer_id,
                    total_len,
                    chunk_size,
                    chunk_count,
                },
                limit,
            )
            .await
            {
                Ok(data) => Ok((data.freeze(), lease.disarm())),
                Err(e) => {
                    abandon(client, handle, lease_id, route, &e).await;
                    lease.disarm();
                    Err(e)
                }
            }
        }
        AcquireResponse::Rdma { lease_id, .. } => {
            if let Err(e) = detach(client, handle, lease_id, route).await {
                tracing::warn!(
                    %handle,
                    error = %e,
                    "rendezvous: could not detach an unusable lease"
                );
            }
            lease.disarm();
            anyhow::bail!(
                "rendezvous owner answered {handle} with an RDMA descriptor for an acquire that \
                 carried no offer; refusing to retry"
            )
        }
    }
}

/// Copy bytes the chunked path produced into an arena buffer, so
/// [`Consumer::get_pinned`] returns the same type whichever way it got them.
#[cfg(all(target_os = "linux", feature = "ucx"))]
fn copy_into_pool(
    manager: &RendezvousManager,
    data: &[u8],
) -> Result<crate::rendezvous::rdma::PinnedBuf> {
    let ctx = manager
        .data_store()
        .rdma()
        .ok_or(crate::rendezvous::rdma::RdmaError::NotConfigured)?;
    let mut buf = ctx.registry.alloc_pinned(data.len())?;
    buf.copy_from_slice(data);
    Ok(buf)
}

/// Pull all chunks for a chunked transfer into a `BytesMut` buffer, refusing
/// a `total_len` over `limit` before the buffer is allocated: the length is
/// the owner's word, and nothing else bounds it.
/// Refuse chunk metadata that does not fit the size the owner states.
///
/// The owner states all three in its acquire answer, and an owner splits a
/// payload into exactly `total_len.div_ceil(chunk_size)` chunks. Any other
/// count would make the pull index past the buffer sized from `total_len`,
/// or pull without end.
fn check_chunks(total_len: u64, chunk_size: u32, chunk_count: u32) -> Result<()> {
    let fits = match chunk_size {
        0 => total_len == 0 && chunk_count == 0,
        size => total_len.div_ceil(u64::from(size)) == u64::from(chunk_count),
    };
    if !fits {
        anyhow::bail!(
            "the owner stated {chunk_count} chunks of {chunk_size} bytes for a payload of {total_len} bytes"
        );
    }
    Ok(())
}

/// Refuse an owner's stated length that is not the handle's. The owner
/// refuses a handle with the wrong length, so only a broken owner states
/// another, and a reader that trusted it would size its buffer from it.
fn check_len(handle: DataHandle, stated: u64) -> Result<()> {
    if stated != handle.len() {
        anyhow::bail!(
            "the owner stated {stated} bytes for {handle}, which is {} bytes long",
            handle.len()
        );
    }
    Ok(())
}

/// Refuse a chunk that is not the length its place in the payload gives it:
/// `chunk_size`, or what is left for the last one. A short chunk would leave
/// a gap of zeros, and a long one would run past the payload.
fn check_chunk(total_len: u64, chunk_size: u32, chunk_index: u32, len: usize) -> Result<()> {
    let offset = u64::from(chunk_index) * u64::from(chunk_size);
    let expected = u64::from(chunk_size).min(total_len.saturating_sub(offset));
    if len as u64 != expected {
        anyhow::bail!(
            "the owner sent {len} bytes for chunk {chunk_index}, which is {expected} bytes long"
        );
    }
    Ok(())
}

struct ChunkPlan {
    /// The handle the transfer reads. Each pull names it, and the owner's
    /// stated length must be its length.
    handle: DataHandle,
    transfer_id: u64,
    total_len: u64,
    chunk_size: u32,
    chunk_count: u32,
}

async fn pull_chunks(
    client: &Arc<ActiveMessageClient>,
    target_worker: WorkerId,
    route: TransferRoute,
    plan: ChunkPlan,
    limit: u64,
) -> Result<BytesMut> {
    let ChunkPlan {
        handle,
        transfer_id,
        total_len,
        chunk_size,
        chunk_count,
    } = plan;
    check_len(handle, total_len)?;
    if total_len > limit {
        return Err(PayloadTooLarge {
            len: total_len,
            limit,
        }
        .into());
    }
    check_chunks(total_len, chunk_size, chunk_count)?;
    let mut buf = BytesMut::with_capacity(total_len as usize);
    buf.resize(total_len as usize, 0);

    // Pull chunks sequentially. Pipelining can be added as an optimization.
    for chunk_index in 0..chunk_count {
        let req = RvPullRequest {
            handle,
            transfer_id,
            chunk_index,
        };
        let payload = serde_json::to_vec(&req)?;

        let mut call = UnaryBuilder::new_unchecked(Arc::clone(client), "_rv_pull")
            .raw_payload(Bytes::from(payload))
            .worker(target_worker)
            .route(route.route);
        if route.named {
            call = call.headers(
                crate::rendezvous::protocol::transfer_headers(true, None)
                    .expect("named transfer headers are non-empty"),
            );
        }
        let chunk_bytes: Bytes = call.send().await?;

        let offset = chunk_index as usize * chunk_size as usize;
        check_chunk(total_len, chunk_size, chunk_index, chunk_bytes.len())?;
        buf[offset..offset + chunk_bytes.len()].copy_from_slice(&chunk_bytes);
    }

    Ok(buf)
}

/// Pull all chunks for a chunked transfer into an explicit destination.
async fn pull_chunks_into(
    client: &Arc<ActiveMessageClient>,
    target_worker: WorkerId,
    route: TransferRoute,
    plan: ChunkPlan,
    dest: &mut impl RendezvousWrite,
) -> Result<()> {
    let ChunkPlan {
        handle,
        transfer_id,
        total_len,
        chunk_size,
        chunk_count,
    } = plan;
    check_len(handle, total_len)?;
    check_chunks(total_len, chunk_size, chunk_count)?;
    for chunk_index in 0..chunk_count {
        let req = RvPullRequest {
            handle,
            transfer_id,
            chunk_index,
        };
        let payload = serde_json::to_vec(&req)?;

        let mut call = UnaryBuilder::new_unchecked(Arc::clone(client), "_rv_pull")
            .raw_payload(Bytes::from(payload))
            .worker(target_worker)
            .route(route.route);
        if route.named {
            call = call.headers(
                crate::rendezvous::protocol::transfer_headers(true, None)
                    .expect("named transfer headers are non-empty"),
            );
        }
        let chunk_bytes: Bytes = call.send().await?;

        let offset = chunk_index as usize * chunk_size as usize;
        check_chunk(total_len, chunk_size, chunk_index, chunk_bytes.len())?;
        dest.write_chunk(offset, &chunk_bytes)?;
    }

    Ok(())
}
