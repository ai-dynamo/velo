// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Reading an arena place by GETs.
//!
//! A read splits its anchor into segments, and each segment is one GET from
//! the owner's arena into the same offset of the destination. Every address
//! is checked before any GET posts: a GET posts an absolute address, and
//! over a lane that emulates RMA in software nothing checks it again.
//!
//! The done goes only after every GET has let go of the destination. A GET
//! can answer before that: a worker that shuts down answers before UCX is
//! done with the GET.

use std::sync::Arc;

use futures::StreamExt;
use futures::stream::FuturesUnordered;
use tokio::sync::oneshot;

use velo_ext::WorkerId;

use super::{
    ArenaCache, Buffer, ReadError, ReadSpec, Rebuild, Reply, Transfer, TransferRoute,
    chunks::ChunkPlan, output,
};
use crate::observability::RdmaPathReason;
use crate::rendezvous::RendezvousManager;
use crate::rendezvous::handle::DataHandle;
use crate::rendezvous::protocol::{
    ArenaMeta, AttachGrant, MemType, RdmaOffer, ReadOutcome, Verdict,
};
use crate::rendezvous::rdma::{
    BackendGet, Keepalive, PinnedBuf, RdmaBackend, RdmaError, RdmaRegistry, TransferHold,
};
use crate::rendezvous::store::DataStore;
use crate::transports::VeloBackend;

/// What reads an arena place: this instance's arena, the backend that posts
/// the GETs, and the arena metadata of the owners.
pub(super) struct RdmaReader {
    pub(super) registry: Arc<RdmaRegistry>,
    pub(super) backend: Arc<dyn RdmaBackend>,
    cache: Arc<ArenaCache>,
    /// The incarnation of the owner whose metadata the attach names.
    named: Option<u64>,
    pub(super) store: Arc<DataStore>,
    segments: u64,
    /// Where a test arms a fault for the next GETs.
    #[cfg(feature = "test-helpers")]
    faults: Arc<parking_lot::Mutex<Option<crate::rendezvous::RdmaTestHook>>>,
}

impl RdmaReader {
    /// The offer of a read into `buffer`, and what reads an arena place.
    /// Nothing when this instance cannot GET from the owner over the read's
    /// route, or when a heap read has no room in the arena now.
    pub(super) fn for_read(
        manager: &RendezvousManager,
        spec: &ReadSpec,
        buffer: &Buffer,
    ) -> (Option<RdmaOffer>, Option<Self>) {
        let handle = spec.handle;
        // A heap read cuts its arena range after the answer. A pinned read
        // or a writer brings its range.
        let room_for = matches!(buffer, Buffer::Heap(_)).then_some(handle.len());
        let offer = rdma_offer(manager, handle.owner().worker_id(), &spec.route, room_for);
        let (Some(offer), Some(ctx)) = (offer, manager.data_store().rdma()) else {
            return (None, None);
        };
        let (backend, segments) = manager.reader_gets(&ctx.registry);
        let reader = Self {
            registry: Arc::clone(&ctx.registry),
            backend,
            cache: Arc::clone(manager.arena_cache()),
            named: manager.arena_cache().incarnation(handle.owner()),
            store: Arc::clone(manager.data_store()),
            segments,
            #[cfg(feature = "test-helpers")]
            faults: manager.fault_slot(),
        };
        (Some(offer), Some(reader))
    }

    /// The incarnation of the owner whose arena metadata this instance
    /// holds, to name in the attach.
    pub(super) fn cached(&self) -> Option<u64> {
        self.named
    }

    /// The arena metadata of `handle`'s owner at `incarnation`: the one its
    /// answer sent, or the cached one. The cache keeps an answer's metadata
    /// only while the entry the attach named is current, and only while
    /// `peers` holds the owner. `None` when neither exists or the memory is
    /// not host memory, and the read goes by chunks.
    pub(super) fn owner_meta(
        &self,
        handle: DataHandle,
        incarnation: u64,
        sent: Option<ArenaMeta>,
        peers: &VeloBackend,
    ) -> Option<ArenaMeta> {
        let owner = handle.owner();
        let meta = match sent {
            Some(meta) => {
                self.cache
                    .put_if(owner, self.named, incarnation, meta.clone());
                // An unregister while the attach was out forgot the owner
                // before this put. Read the registration again after it, so
                // the entry goes with the peer.
                if !peers.is_registered(owner) {
                    self.cache.forget(owner);
                }
                Some(meta)
            }
            None => self.cache.get(owner, incarnation),
        };
        let meta = meta.filter(|meta| meta.mem_type == MemType::Dram);
        if meta.is_none() {
            tracing::debug!(
                %handle,
                incarnation,
                "rendezvous: no usable arena metadata for the owner's incarnation; reading by \
                 chunks under the same attach"
            );
        }
        meta
    }

    /// Apply a transfer fault a test armed: fail the GETs without posting
    /// them, or post them only once a delay or a gate ends.
    #[cfg(feature = "test-helpers")]
    pub(super) async fn fault(&self) -> Option<Posted> {
        use crate::rendezvous::RdmaTestHook;
        match crate::rendezvous::take_get_fault(&self.faults)? {
            RdmaTestHook::FailGet => Some(Posted::Failed(RdmaError::Backend(
                "injected transfer failure".to_string(),
            ))),
            RdmaTestHook::SlowGet(delay) => {
                tokio::time::sleep(delay).await;
                None
            }
            RdmaTestHook::HoldGet(gate) => {
                gate.opened().await;
                None
            }
            _ => None,
        }
    }
}

/// What this reader can GET with, for an attach aimed at `target` (D6).
///
/// `room_for` is the length the GET's destination will take from the arena,
/// or `None` when the caller brings its own destination.
///
/// Built from facts this side already knows, so nothing is asked of the
/// owner: this instance has an arena and its kill switch is off, the arena
/// has room for `room_for` now, or a bounce buffer to read it through, the
/// owner is registered on the transport
/// that owns the arena (for a named read, the read names that transport),
/// and no GET to the owner was refused before. UCX does not have to be the
/// primary transport. The room check is a hint: another caller can take the
/// space before the destination is cut, and the read then falls back to
/// chunks.
///
/// Computed per read rather than cached: peer registration changes over a
/// process's life, and an offer that outlived the endpoint it was based on
/// would send the owner down a path this side can no longer walk.
fn rdma_offer(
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
        && !ctx.registry.could_bounce(len)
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
    // not use UCX's software GET. Offering again would cost an arena place
    // and a refused GET per transfer, for the same chunks.
    if ctx.registry.refuses_get(instance) {
        store.record_path(RdmaPathReason::NoNativeGet);
        return None;
    }
    Some(RdmaOffer {
        backends: vec![ctx.backend.key().to_string()],
        bounce: ctx.registry.bounce().enabled(),
    })
}

/// An arena place, as the owner's answer states it.
pub(super) struct ArenaPlace {
    pub(super) offset: u64,
    pub(super) incarnation: u64,
    pub(super) arena: Option<ArenaMeta>,
}

/// What the backend keeps for one GET. Dropping it gives the range back and
/// tells the read that this GET can no longer write the destination.
pub(super) struct SegmentHold {
    _range: TransferHold,
    _settled: oneshot::Sender<()>,
}

impl SegmentHold {
    /// The hold for one GET into `dest`, and what ends once the GET lets
    /// go of it. An error on the receiver is that signal too.
    pub(super) fn on(dest: &PinnedBuf) -> (Keepalive, oneshot::Receiver<()>) {
        let (signal, settled) = oneshot::channel();
        let hold: Keepalive = Arc::new(Self {
            _range: dest.hold(),
            _settled: signal,
        });
        (hold, settled)
    }
}

/// How the GETs of a read ended. When this is known, every GET has let go
/// of the destination.
pub(super) enum Posted {
    Done,
    /// This instance's worker is shutting down. No chunk goes into the
    /// destination after this.
    ShuttingDown,
    Failed(RdmaError),
}

impl Transfer {
    /// Read an arena place by GETs. When no GET can be posted, read it by
    /// chunks under the same attach.
    pub(super) async fn read_arena(
        &self,
        grant: &AttachGrant,
        chunks: &ChunkPlan,
        place: ArenaPlace,
        buffer: Buffer,
        reply: Reply,
    ) {
        let Some(rdma) = &self.rdma else {
            return self.read_chunks(grant, chunks, buffer, reply).await;
        };
        let handle = self.spec.handle;
        let owner = handle.owner();
        let Some(meta) =
            rdma.owner_meta(handle, place.incarnation, place.arena, &self.client.backend)
        else {
            rdma.store.record_path(RdmaPathReason::DecodeError);
            return self.read_chunks(grant, chunks, buffer, reply).await;
        };
        let (dest, rebuild) = match buffer.into_pinned() {
            Ok(pinned) => pinned,
            Err(heap) => {
                let cut = usize::try_from(chunks.len)
                    .ok()
                    .and_then(|len| rdma.registry.alloc_pinned(len).ok());
                match cut {
                    Some(landing) => (landing, Buffer::Landing as Rebuild),
                    None => {
                        let buffers = rdma.registry.bounce_buffers(chunks.len);
                        if buffers.is_empty() {
                            rdma.store.record_path(RdmaPathReason::PoolExhausted);
                            let heap = Buffer::Heap(heap);
                            return self.read_chunks(grant, chunks, heap, reply).await;
                        }
                        let bounced = super::bounce::Bounced {
                            meta,
                            offset: place.offset,
                            incarnation: place.incarnation,
                            buffers,
                        };
                        return self.read_bounced(rdma, grant, chunks, bounced, reply).await;
                    }
                }
            }
        };
        let segments = split(chunks.len, rdma.segments);
        let gets = match plan_gets(
            &segments,
            chunks.len,
            &meta,
            place.offset,
            dest.arena_offset(),
        ) {
            Ok(gets) => gets,
            Err(e) => {
                tracing::warn!(
                    %handle,
                    error = %e,
                    "rendezvous: the owner's arena place cannot be read; reading by chunks \
                     under the same attach"
                );
                rdma.store.record_path(RdmaPathReason::DecodeError);
                return self.read_chunks(grant, chunks, rebuild(dest), reply).await;
            }
        };
        // Every segment of the read goes over one endpoint, named before
        // any posts, so the segments can run at once.
        let endpoint = if gets.len() > 1 {
            match rdma.backend.endpoint(owner, place.incarnation).await {
                Ok(endpoint) => Some(endpoint),
                Err(e) => {
                    tracing::debug!(
                        %handle,
                        error = %e,
                        "rendezvous: no endpoint for the read's GETs; reading by chunks under \
                         the same attach"
                    );
                    rdma.store.record_path(RdmaPathReason::GetFailed);
                    return self.read_chunks(grant, chunks, rebuild(dest), reply).await;
                }
            }
        } else {
            None
        };
        if self.decision.left() {
            self.end(grant, ReadOutcome::Abandoned, None, false).await;
            return;
        }

        let started = std::time::Instant::now();
        let target = GetTarget {
            meta: &meta,
            incarnation: place.incarnation,
            endpoint,
            dest: &dest,
        };
        #[cfg(feature = "test-helpers")]
        let posted = match rdma.fault().await {
            Some(failed) => failed,
            None => self.post(rdma, &gets, target).await,
        };
        #[cfg(not(feature = "test-helpers"))]
        let posted = self.post(rdma, &gets, target).await;
        let mut buffer = rebuild(dest);
        match posted {
            Posted::Done => {
                if let Some(metrics) = rdma.store.metrics() {
                    metrics.record_rendezvous_rdma_get(started.elapsed());
                }
                rdma.store.record_path(RdmaPathReason::Ok);
                self.confirm(grant, buffer, reply).await;
            }
            Posted::ShuttingDown => {
                self.end(grant, ReadOutcome::Abandoned, None, false).await;
                let error = ReadError::transport(handle, RdmaError::ShuttingDown);
                let _ = reply.send(Err(buffer.fail_written(error, handle.len()).await));
            }
            Posted::Failed(e) => {
                tracing::debug!(
                    %handle,
                    error = %e,
                    "rendezvous: a GET failed; reading every byte by chunks under the same attach"
                );
                rdma.store.record_path(RdmaPathReason::GetFailed);
                match self.pull_chunks(chunks, &mut buffer).await {
                    Ok(()) => self.confirm(grant, buffer, reply).await,
                    Err(stop) => self.stop_chunks(grant, stop, buffer, reply).await,
                }
            }
        }
    }

    /// Post every GET at once, then wait until each has answered and each
    /// has let go of the destination.
    async fn post(&self, rdma: &RdmaReader, gets: &[PlannedGet], target: GetTarget<'_>) -> Posted {
        let peer = self.spec.handle.owner();
        let mut settled = Vec::with_capacity(gets.len());
        let mut answers: FuturesUnordered<_> = gets
            .iter()
            .map(|get| {
                let (hold, quiet) = SegmentHold::on(target.dest);
                settled.push(quiet);
                let request = BackendGet {
                    peer,
                    remote_addr: get.remote_addr,
                    packed_key: target.meta.packed_key.clone(),
                    local_region_id: target.dest.backend_region_id(),
                    local_offset: get.local_offset,
                    len: get.len,
                    incarnation: target.incarnation,
                    endpoint: target.endpoint,
                };
                rdma.backend.get(request, hold)
            })
            .collect();
        let mut posted = Posted::Done;
        while let Some(answer) = answers.next().await {
            posted = match (posted, answer) {
                (posted, Ok(())) => posted,
                (_, Err(RdmaError::ShuttingDown)) | (Posted::ShuttingDown, Err(_)) => {
                    Posted::ShuttingDown
                }
                (Posted::Done, Err(e)) => Posted::Failed(e),
                (failed @ Posted::Failed(_), Err(_)) => failed,
            };
        }
        for quiet in settled {
            // An error means the backend let the hold go, which is the
            // signal.
            let _ = quiet.await;
        }
        posted
    }

    /// The GETs, or the chunks after a failed GET, filled the buffer. The
    /// bytes are good only if the owner answers that the attach was alive
    /// when the done arrived.
    pub(super) async fn confirm(&self, grant: &AttachGrant, buffer: Buffer, reply: Reply) {
        let handle = self.spec.handle;
        if !self.decision.submit() {
            self.end(grant, ReadOutcome::Abandoned, None, false).await;
            return;
        }
        // The GETs ended at or after the read's limit, so no time is left
        // for the done's verdict. The caller hears `TimedOut` and keeps a
        // take's reference: the done abandons the attach on the owner's time.
        if self.out_of_time() {
            let error = ReadError::TimedOut(handle);
            let _ = reply.send(Err(buffer.fail_written(error, handle.len()).await));
            self.end(grant, ReadOutcome::Abandoned, None, false).await;
            return;
        }
        let verdict = self
            .end(grant, ReadOutcome::Read, self.spec.drop_ref, true)
            .await;
        let error = match verdict {
            Some(Verdict::Alive) => {
                let _ = reply.send(output(handle, buffer).await);
                return;
            }
            Some(Verdict::Ended) => ReadError::AttachLapsed(handle),
            Some(Verdict::Unknown) | None => ReadError::Indeterminate(handle),
        };
        let _ = reply.send(Err(buffer.fail_written(error, handle.len()).await));
    }
}

/// Where the GETs of a read go, and over which connection.
struct GetTarget<'a> {
    meta: &'a ArenaMeta,
    incarnation: u64,
    endpoint: Option<u64>,
    dest: &'a PinnedBuf,
}

/// One GET: `len` bytes at `offset` of the anchor, into the same offset of
/// the destination.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Segment {
    pub(super) offset: u64,
    pub(super) len: u64,
}

/// `[0, len)` in `count` segments, none empty. The first ones are a byte
/// longer when `count` does not divide `len`.
pub(super) fn split(len: u64, count: u64) -> Vec<Segment> {
    if len == 0 {
        return Vec::new();
    }
    let count = count.clamp(1, len);
    let (size, longer) = (len / count, len % count);
    let mut offset = 0;
    (0..count)
        .map(|index| {
            let len = size + u64::from(index < longer);
            let segment = Segment { offset, len };
            offset += len;
            segment
        })
        .collect()
}

/// One GET as the backend takes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct PlannedGet {
    pub(super) remote_addr: u64,
    /// The offset in this instance's arena.
    pub(super) local_offset: u64,
    pub(super) len: u64,
}

/// Why the GETs of a read cannot be posted. The read then goes by chunks
/// under the same attach.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub(super) enum PlanError {
    #[error("{len} bytes at offset {offset} pass the end of the owner's {arena_len}-byte arena")]
    PastArena {
        offset: u64,
        len: u64,
        arena_len: u64,
    },
    #[error("the segments do not cover [0, {len}) once, in order")]
    Coverage { len: u64 },
    #[error("an address of the read wraps")]
    Wraps,
    #[error("the owner named {count} bounce buffers")]
    Buffers { count: usize },
    #[error("the owner stated bounce chunks of 0 bytes")]
    EmptyChunks,
    #[error("the owner's bounce buffers overlap")]
    Overlap,
}

/// Plan the GETs of `segments` for an anchor of `len` bytes at `offset` in
/// the owner's `arena`, into the destination at `local_offset` in this
/// instance's arena.
///
/// The anchor must lie inside the arena, the segments must cover `[0, len)`
/// once and in order, and no address may wrap.
pub(super) fn plan_gets(
    segments: &[Segment],
    len: u64,
    arena: &ArenaMeta,
    offset: u64,
    local_offset: u64,
) -> Result<Vec<PlannedGet>, PlanError> {
    let end = offset.checked_add(len).ok_or(PlanError::Wraps)?;
    if end > arena.len {
        return Err(PlanError::PastArena {
            offset,
            len,
            arena_len: arena.len,
        });
    }
    let start = arena.base.checked_add(offset).ok_or(PlanError::Wraps)?;
    arena.base.checked_add(arena.len).ok_or(PlanError::Wraps)?;

    let mut next = 0u64;
    for segment in segments {
        if segment.len == 0 || segment.offset != next {
            return Err(PlanError::Coverage { len });
        }
        next = segment
            .offset
            .checked_add(segment.len)
            .ok_or(PlanError::Wraps)?;
    }
    if next != len {
        return Err(PlanError::Coverage { len });
    }

    segments
        .iter()
        .map(|segment| {
            Ok(PlannedGet {
                remote_addr: start.checked_add(segment.offset).ok_or(PlanError::Wraps)?,
                local_offset: local_offset
                    .checked_add(segment.offset)
                    .ok_or(PlanError::Wraps)?,
                len: segment.len,
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;
    use crate::rendezvous::protocol::MemType;

    fn arena(base: u64, len: u64) -> ArenaMeta {
        ArenaMeta {
            base,
            len,
            packed_key: Bytes::from_static(b"key"),
            mem_type: MemType::Dram,
            device_id: 0,
        }
    }

    fn segment(offset: u64, len: u64) -> Segment {
        Segment { offset, len }
    }

    /// The segments cover `[0, len)` once, in order, with none empty, also
    /// when the count does not divide the length or passes it.
    #[test]
    fn a_split_covers_the_anchor_once() {
        assert_eq!(split(10, 3), [segment(0, 4), segment(4, 3), segment(7, 3)]);
        assert_eq!(split(2, 5), [segment(0, 1), segment(1, 1)]);
        assert_eq!(split(7, 0), [segment(0, 7)]);
        assert!(split(0, 2).is_empty());
    }

    /// A valid list maps each segment to its owner address and its offset in
    /// this instance's arena.
    #[test]
    fn a_valid_list_maps_each_segment_to_both_addresses() {
        let gets = plan_gets(&split(100, 2), 100, &arena(0x1000, 4096), 512, 64).unwrap();
        assert_eq!(
            gets,
            [
                PlannedGet {
                    remote_addr: 0x1000 + 512,
                    local_offset: 64,
                    len: 50
                },
                PlannedGet {
                    remote_addr: 0x1000 + 562,
                    local_offset: 114,
                    len: 50
                },
            ]
        );
    }

    /// Test 18: an answer whose range passes the arena's end is refused
    /// before any GET is planned. So is one at the very end.
    #[test]
    fn a_range_past_the_arena_end_is_refused() {
        let meta = arena(0x1000, 4096);
        assert!(plan_gets(&split(4096, 1), 4096, &meta, 0, 0).is_ok());
        assert_eq!(
            plan_gets(&split(100, 1), 100, &meta, 4000, 0),
            Err(PlanError::PastArena {
                offset: 4000,
                len: 100,
                arena_len: 4096
            })
        );
        assert_eq!(
            plan_gets(&split(1, 1), 1, &meta, 4096, 0),
            Err(PlanError::PastArena {
                offset: 4096,
                len: 1,
                arena_len: 4096
            })
        );
    }

    /// Test 42: a duplicate source offset, a gap, an overlap, an empty
    /// segment, a list out of order and a list short of the end are all
    /// refused.
    #[test]
    fn a_list_that_does_not_cover_the_anchor_once_is_refused() {
        let meta = arena(0x1000, 4096);
        let refused = |segments: &[Segment]| {
            assert_eq!(
                plan_gets(segments, 100, &meta, 0, 0),
                Err(PlanError::Coverage { len: 100 }),
                "{segments:?}"
            );
        };
        refused(&[segment(0, 50), segment(0, 50)]);
        refused(&[segment(0, 50), segment(60, 40)]);
        refused(&[segment(0, 60), segment(50, 50)]);
        refused(&[segment(0, 50), segment(50, 0), segment(50, 50)]);
        refused(&[segment(50, 50), segment(0, 50)]);
        refused(&[segment(0, 50)]);
        refused(&[]);
    }

    /// Test 42: arithmetic that wraps is refused, at the arena, the anchor
    /// and the destination.
    #[test]
    fn address_arithmetic_that_wraps_is_refused() {
        assert_eq!(
            plan_gets(&split(16, 1), 16, &arena(u64::MAX - 8, 4096), 0, 0),
            Err(PlanError::Wraps)
        );
        assert_eq!(
            plan_gets(&split(16, 1), 16, &arena(0x1000, u64::MAX), u64::MAX - 4, 0),
            Err(PlanError::Wraps)
        );
        assert_eq!(
            plan_gets(&split(16, 2), 16, &arena(0x1000, 4096), 0, u64::MAX - 4),
            Err(PlanError::Wraps)
        );
    }
}
