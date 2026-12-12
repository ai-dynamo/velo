// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Reading through bounce buffers.
//!
//! Two kinds of bounce buffer meet here, and a read can use either or both.
//!
//! - The owner's bounce buffers hold a heap anchor's chunks. Chunk j goes
//!   through owner buffer j mod c, and the reader GETs it only after an
//!   `_rv_fill` answered that the buffer holds it.
//! - The reader's bounce buffers take the GETs of a heap read whose arena
//!   has no room. Segment j goes into reader buffer j mod c, and a copy then
//!   appends it to the output. The copies go in order, so the output only
//!   grows at its end and is never set to zero first.
//!
//! Each stage runs in order, at most c segments ahead of the stage after it:
//!
//! - the fill of segment j goes once the GET of segment j - c let go of its
//!   buffer, so a fill never writes a buffer a GET still reads;
//! - the GET of segment j goes once its fill answered, and once the copy out
//!   of segment j - c ended;
//! - the copy of segment j goes once its GET let go of its buffer.
//!
//! No done goes while a GET can still write a buffer.

use bytes::BytesMut;
use futures::StreamExt;
use futures::future::BoxFuture;
use futures::stream::FuturesUnordered;

#[cfg(feature = "test-helpers")]
use super::segments::Posted;
use super::segments::{PlanError, PlannedGet, RdmaReader, Segment, SegmentHold, plan_gets};
use super::{Buffer, ReadError, Rebuild, Reply, Transfer, chunks};
use crate::observability::RdmaPathReason;
use crate::rendezvous::handlers::holds::FILL;
use crate::rendezvous::protocol::{
    Answer, ArenaMeta, AttachGrant, Fill, ReadOutcome, Refusal, RvFillRequest,
};
use crate::rendezvous::rdma::{BackendGet, BounceConfig, PinnedBuf, RdmaError};

/// A heap read that goes through the reader's bounce buffers, and the
/// owner's arena place it reads.
pub(super) struct Bounced {
    pub(super) meta: ArenaMeta,
    /// The anchor's offset in the owner's arena.
    pub(super) offset: u64,
    pub(super) incarnation: u64,
    /// One buffer or more, each as long as a segment.
    pub(super) buffers: Vec<PinnedBuf>,
}

/// The owner's bounce place, as its answer states it.
pub(super) struct BouncePlace {
    pub(super) buffers: Vec<u64>,
    pub(super) buffer_bytes: u64,
    pub(super) incarnation: u64,
    pub(super) arena: Option<ArenaMeta>,
}

/// What a bounce read moves, and how it ends.
struct MoveSpec<'a> {
    meta: &'a ArenaMeta,
    incarnation: u64,
    /// GET j: its owner address and length, and its offset in a destination.
    gets: &'a [PlannedGet],
    /// Segments in flight at once.
    window: usize,
    /// The GETs read the owner's bounce buffers, so each waits for a fill.
    fills: bool,
    sink: Sink,
    /// The path a read that ends well records.
    reason: RdmaPathReason,
}

/// What the moves of a bounce read read, as `pump` takes it.
struct Moves<'a> {
    meta: &'a ArenaMeta,
    incarnation: u64,
    endpoint: Option<u64>,
    gets: &'a [PlannedGet],
    window: usize,
    /// The attach whose owner buffers the GETs read, when they do.
    fills: Option<&'a AttachGrant>,
}

/// Where the GETs of a bounce read write.
enum Sink {
    /// One registered destination for the whole payload, and how to make
    /// the caller's buffer again from it.
    Dest(PinnedBuf, Rebuild),
    /// The reader's own bounce buffers, and the output their copies grow.
    /// A buffer and the output are out of their slots only while a copy
    /// runs.
    Buffers {
        slots: Vec<Option<PinnedBuf>>,
        out: Option<BytesMut>,
    },
}

impl Sink {
    /// The reader's bounce buffers, with an output of `len` bytes to grow.
    /// `None` when `len` does not fit this machine.
    fn buffers(len: u64, buffers: Vec<PinnedBuf>) -> Option<Self> {
        let out = BytesMut::with_capacity(usize::try_from(len).ok()?);
        Some(Self::Buffers {
            slots: buffers.into_iter().map(Some).collect(),
            out: Some(out),
        })
    }

    /// The buffer the read goes on with: the caller's, made again from its
    /// destination, or the output.
    fn give_back(self) -> Buffer {
        match self {
            Self::Dest(dest, rebuild) => rebuild(dest),
            Self::Buffers { out, .. } => Buffer::Heap(out.unwrap_or_default()),
        }
    }
}

/// Why a bounce read stopped before its last segment.
enum Halt {
    /// The caller left.
    Left,
    /// A renewal or a fill answered that the attach ended.
    Ended,
    /// A fill, a GET or a copy failed. The read pulls every chunk instead.
    Failed(anyhow::Error),
    /// This instance's worker is shutting down. No chunk goes after this.
    ShuttingDown,
}

/// One step of a bounce read.
enum Event {
    /// The fill of segment `index` answered.
    Filled(usize, anyhow::Result<Answer<Fill>>),
    /// GET `index` answered and let go of its buffer.
    Got(usize, Result<(), RdmaError>),
    /// The copy of the next segment ended. It gives back the output and the
    /// buffer.
    Copied(Result<(BytesMut, PinnedBuf), tokio::task::JoinError>),
}

impl Transfer {
    /// Read an arena place through the reader's bounce buffers, into a new
    /// heap buffer. When a GET fails, read every chunk under the same
    /// attach.
    pub(super) async fn read_bounced(
        &self,
        rdma: &RdmaReader,
        grant: &AttachGrant,
        chunks: &chunks::ChunkPlan,
        bounced: Bounced,
        reply: Reply,
    ) {
        let Bounced {
            meta,
            offset,
            incarnation,
            buffers,
        } = bounced;
        let len = chunks.len;
        let size = rdma.registry.bounce().buffer_bytes;
        let gets = match plan_gets(&every(len, size), len, &meta, offset, 0) {
            Ok(gets) => gets,
            Err(e) => {
                return self
                    .unplannable(rdma, grant, chunks, e, heap(), reply)
                    .await;
            }
        };
        let window = buffers.len();
        let Some(sink) = Sink::buffers(len, buffers) else {
            return self.read_chunks(grant, chunks, heap(), reply).await;
        };
        let spec = MoveSpec {
            meta: &meta,
            incarnation,
            gets: &gets,
            window,
            fills: false,
            sink,
            reason: RdmaPathReason::BounceReader,
        };
        self.move_through(rdma, grant, chunks, spec, reply).await;
    }

    /// Read the owner's bounce place: GET each chunk from the owner's
    /// buffers once a fill answered, into the destination when it has room,
    /// and through the reader's bounce buffers when it has not. With
    /// neither, or when the place cannot be read, read by chunks under the
    /// same attach.
    pub(super) async fn read_owner_bounce(
        &self,
        grant: &AttachGrant,
        chunks: &chunks::ChunkPlan,
        place: BouncePlace,
        buffer: Buffer,
        reply: Reply,
    ) {
        let Some(rdma) = &self.rdma else {
            return self.read_chunks(grant, chunks, buffer, reply).await;
        };
        let len = chunks.len;
        let Some(meta) = rdma.owner_meta(
            self.spec.handle,
            place.incarnation,
            place.arena,
            &self.client.backend,
        ) else {
            rdma.store.record_path(RdmaPathReason::DecodeError);
            return self.read_chunks(grant, chunks, buffer, reply).await;
        };
        // Checked whole before any buffer is cut here.
        if let Err(e) = plan_owner_gets(len, place.buffer_bytes, &place.buffers, &meta) {
            return self
                .unplannable(rdma, grant, chunks, e, buffer, reply)
                .await;
        }
        let (sink, reason) = match buffer.into_pinned() {
            Ok((dest, rebuild)) => (Sink::Dest(dest, rebuild), RdmaPathReason::BounceOwner),
            Err(heap) => match usize::try_from(len)
                .ok()
                .and_then(|len| rdma.registry.alloc_pinned(len).ok())
            {
                Some(landing) => (
                    Sink::Dest(landing, Buffer::Landing as Rebuild),
                    RdmaPathReason::BounceOwner,
                ),
                None => {
                    let buffers = rdma.registry.bounce_buffers_of(
                        len,
                        place.buffer_bytes,
                        place.buffers.len(),
                    );
                    let sink = (!buffers.is_empty())
                        .then(|| Sink::buffers(len, buffers))
                        .flatten();
                    let Some(sink) = sink else {
                        rdma.store.record_path(RdmaPathReason::PoolExhausted);
                        let heap = Buffer::Heap(heap);
                        return self.read_chunks(grant, chunks, heap, reply).await;
                    };
                    (sink, RdmaPathReason::BounceBoth)
                }
            },
        };
        // The reader uses as many of the owner's buffers as it has of its
        // own. The others stay idle until the done.
        let window = match &sink {
            Sink::Dest(..) => place.buffers.len(),
            Sink::Buffers { slots, .. } => slots.len(),
        };
        let gets = match plan_owner_gets(len, place.buffer_bytes, &place.buffers[..window], &meta) {
            Ok(gets) => gets,
            Err(e) => {
                let buffer = sink.give_back();
                return self
                    .unplannable(rdma, grant, chunks, e, buffer, reply)
                    .await;
            }
        };
        let spec = MoveSpec {
            meta: &meta,
            incarnation: place.incarnation,
            gets: &gets,
            window,
            fills: true,
            sink,
            reason,
        };
        self.move_through(rdma, grant, chunks, spec, reply).await;
    }

    /// The owner's place cannot be read: read by chunks under the same
    /// attach.
    async fn unplannable(
        &self,
        rdma: &RdmaReader,
        grant: &AttachGrant,
        chunks: &chunks::ChunkPlan,
        error: PlanError,
        buffer: Buffer,
        reply: Reply,
    ) {
        tracing::warn!(
            handle = %self.spec.handle,
            %error,
            "rendezvous: the owner's place cannot be read; reading by chunks under the same \
             attach"
        );
        rdma.store.record_path(RdmaPathReason::DecodeError);
        self.read_chunks(grant, chunks, buffer, reply).await;
    }

    /// Run the moves of `spec`, then end the read as they ended.
    async fn move_through(
        &self,
        rdma: &RdmaReader,
        grant: &AttachGrant,
        chunks: &chunks::ChunkPlan,
        spec: MoveSpec<'_>,
        reply: Reply,
    ) {
        let handle = self.spec.handle;
        let MoveSpec {
            meta,
            incarnation,
            gets,
            window,
            fills,
            sink,
            reason,
        } = spec;
        // Every segment goes over one endpoint, named before any posts, so
        // the segments can run at once.
        let endpoint = if gets.len() > 1 {
            match rdma.backend.endpoint(handle.owner(), incarnation).await {
                Ok(endpoint) => Some(endpoint),
                Err(e) => {
                    tracing::debug!(
                        %handle,
                        error = %e,
                        "rendezvous: no endpoint for the read's GETs; reading by chunks under \
                         the same attach"
                    );
                    rdma.store.record_path(RdmaPathReason::GetFailed);
                    let buffer = sink.give_back();
                    return self.read_chunks(grant, chunks, buffer, reply).await;
                }
            }
        } else {
            None
        };
        let moves = Moves {
            meta,
            incarnation,
            endpoint,
            gets,
            window: window.max(1),
            fills: fills.then_some(grant),
        };
        #[cfg(feature = "test-helpers")]
        let halt = match rdma.fault().await {
            Some(Posted::Failed(e)) => Some(Halt::Failed(e.into())),
            Some(Posted::ShuttingDown) => Some(Halt::ShuttingDown),
            Some(Posted::Done) | None => None,
        };
        #[cfg(not(feature = "test-helpers"))]
        let halt = None;
        let (halt, sink) = self.pump(rdma, &moves, sink, halt).await;
        let mut buffer = sink.give_back();

        match halt {
            None => {
                rdma.store.record_path(reason);
                self.confirm(grant, buffer, reply).await;
            }
            Some(Halt::Left) => {
                self.end(grant, ReadOutcome::Abandoned, None, false).await;
            }
            Some(Halt::Ended) => {
                let cause = anyhow::anyhow!("the owner answered that the attach on {handle} ended");
                self.stop_chunks(grant, chunks::Stop::Failed(cause), buffer, reply)
                    .await;
            }
            Some(Halt::ShuttingDown) => {
                self.end(grant, ReadOutcome::Abandoned, None, false).await;
                let error = ReadError::transport(handle, RdmaError::ShuttingDown);
                let _ = reply.send(Err(buffer.fail_written(error, handle.len()).await));
            }
            Some(Halt::Failed(cause)) => {
                tracing::debug!(
                    %handle,
                    error = %cause,
                    "rendezvous: a bounce read failed; reading every byte by chunks under the \
                     same attach"
                );
                rdma.store.record_path(RdmaPathReason::GetFailed);
                if let Err(e) = buffer.size_for(chunks.len) {
                    self.end(grant, ReadOutcome::Abandoned, None, false).await;
                    let _ = reply.send(Err(buffer.fail(ReadError::transport(handle, e))));
                    return;
                }
                match self.pull_chunks(chunks, &mut buffer).await {
                    Ok(()) => self.confirm(grant, buffer, reply).await,
                    Err(stop) => self.stop_chunks(grant, stop, buffer, reply).await,
                }
            }
        }
    }

    /// Move every segment of `moves` into `sink`, and return why the read
    /// stopped early, if it did. Returns only once no GET can write a
    /// buffer, and gives the buffers back first. A fill still in flight
    /// then is dropped: the owner's buffers go back at the done.
    async fn pump(
        &self,
        rdma: &RdmaReader,
        moves: &Moves<'_>,
        mut sink: Sink,
        mut halt: Option<Halt>,
    ) -> (Option<Halt>, Sink) {
        let n = moves.gets.len();
        let window = moves.window;
        let mut filled = vec![moves.fills.is_none(); n];
        let mut settled = vec![false; n];
        // The first segment whose GET has not let go of its buffer.
        let mut unsettled = 0;
        let (mut next_fill, mut next_post, mut next_copy) = (0, 0, 0);
        let (mut open_gets, mut copying) = (0, false);
        let mut steps: FuturesUnordered<BoxFuture<'_, Event>> = FuturesUnordered::new();
        loop {
            if let Some(grant) = moves.fills {
                while halt.is_none() && next_fill < n && next_fill < unsettled + window {
                    halt = self.stopped();
                    if halt.is_none() {
                        steps.push(self.fill(grant, next_fill, window));
                        next_fill += 1;
                    }
                }
            }
            while halt.is_none() && next_post < n && filled[next_post] {
                // Segment j takes reader buffer j mod count once segment
                // j - count is copied out of it.
                let get = &moves.gets[next_post];
                let into = match &sink {
                    Sink::Dest(dest, _) => Some((dest, dest.arena_offset() + get.local_offset)),
                    Sink::Buffers { slots, .. } if next_post < next_copy + slots.len() => slots
                        [next_post % slots.len()]
                    .as_ref()
                    .map(|buf| (buf, buf.arena_offset())),
                    Sink::Buffers { .. } => None,
                };
                let Some((buf, at)) = into else {
                    break;
                };
                // Before the GET exists: making it can post it.
                halt = self.stopped();
                if halt.is_some() {
                    break;
                }
                steps.push(self.bounce_get(rdma, moves, get, buf, at, next_post));
                next_post += 1;
                open_gets += 1;
            }
            if let Sink::Buffers { slots, out } = &mut sink
                && halt.is_none()
                && !copying
                && next_copy < n
                && settled[next_copy]
                && let slot = next_copy % slots.len()
                && let (Some(buf), Some(output)) = (slots[slot].take(), out.take())
            {
                copying = true;
                steps.push(copy_out(buf, output, moves.gets[next_copy].len));
            }
            // After a halt, wait only for what can still write a buffer.
            if halt.is_some() && open_gets == 0 && !copying {
                break;
            }
            let Some(step) = steps.next().await else {
                break;
            };
            match step {
                Event::Filled(index, answer) => match self.filled(answer, moves.gets[index].len) {
                    Ok(()) => filled[index] = true,
                    Err(stop) => {
                        halt.get_or_insert(stop);
                    }
                },
                Event::Got(index, answer) => {
                    open_gets -= 1;
                    settled[index] = true;
                    while unsettled < n && settled[unsettled] {
                        unsettled += 1;
                    }
                    match answer {
                        Ok(()) => {}
                        Err(RdmaError::ShuttingDown) => halt = Some(Halt::ShuttingDown),
                        Err(e) => {
                            halt.get_or_insert(Halt::Failed(e.into()));
                        }
                    }
                }
                Event::Copied(Ok((output, buf))) => {
                    copying = false;
                    if let Sink::Buffers { slots, out } = &mut sink {
                        let slot = next_copy % slots.len();
                        *out = Some(output);
                        slots[slot] = Some(buf);
                        next_copy += 1;
                    }
                }
                Event::Copied(Err(e)) => {
                    copying = false;
                    halt.get_or_insert(Halt::Failed(e.into()));
                }
            }
        }
        let moved = match &sink {
            Sink::Dest(..) => unsettled,
            Sink::Buffers { .. } => next_copy,
        };
        if halt.is_none() && moved < n {
            let stopped = anyhow::anyhow!("the bounce read stopped at segment {moved}");
            halt = Some(Halt::Failed(stopped));
        }
        (halt, sink)
    }

    /// Why the read must stop before its next move: the caller left, or a
    /// renewal answered that the attach ended.
    fn stopped(&self) -> Option<Halt> {
        if self.decision.left() {
            Some(Halt::Left)
        } else if self.renewal.as_ref().is_some_and(|renewal| renewal.ended()) {
            Some(Halt::Ended)
        } else {
            None
        }
    }

    /// Ask the owner to fill buffer `index` mod `window` with segment
    /// `index`.
    fn fill<'a>(
        &'a self,
        grant: &AttachGrant,
        index: usize,
        window: usize,
    ) -> BoxFuture<'a, Event> {
        let request = RvFillRequest {
            handle: self.spec.handle,
            attach_id: grant.attach_id,
            buffer: u32::try_from(index % window).unwrap_or(u32::MAX),
            chunk_index: u32::try_from(index).unwrap_or(u32::MAX),
        };
        Box::pin(async move {
            let answer = self
                .call::<Answer<Fill>>(FILL, &request, self.call_timeout())
                .await;
            Event::Filled(index, answer)
        })
    }

    /// What a fill's answer means for the read. `len` is the length of its
    /// segment.
    fn filled(&self, answer: anyhow::Result<Answer<Fill>>, len: u64) -> Result<(), Halt> {
        match answer {
            Ok(Ok(Fill::Filled { len: filled })) if filled == len => Ok(()),
            Ok(Ok(Fill::Filled { len: filled })) => Err(Halt::Failed(anyhow::anyhow!(
                "the owner filled {filled} bytes of a {len}-byte segment"
            ))),
            // The attach is gone, and the anchor with it once no reference
            // was left. The done that follows gets the verdict.
            Ok(Ok(Fill::Ended) | Err(Refusal::NotFound)) => Err(Halt::Ended),
            Ok(Err(refusal)) => Err(Halt::Failed(anyhow::anyhow!(
                "the owner refused a fill: {refusal:?}"
            ))),
            Err(e) => Err(Halt::Failed(e)),
        }
    }

    /// Post `get` into `buf`, at offset `at` of this instance's arena. Its
    /// step ends once the GET answered and let go of the buffer.
    fn bounce_get<'a>(
        &self,
        rdma: &'a RdmaReader,
        moves: &Moves<'_>,
        get: &PlannedGet,
        buf: &PinnedBuf,
        at: u64,
        index: usize,
    ) -> BoxFuture<'a, Event> {
        let (hold, settled) = SegmentHold::on(buf);
        let request = BackendGet {
            peer: self.spec.handle.owner(),
            remote_addr: get.remote_addr,
            packed_key: moves.meta.packed_key.clone(),
            local_region_id: buf.backend_region_id(),
            local_offset: at,
            len: get.len,
            incarnation: moves.incarnation,
            endpoint: moves.endpoint,
        };
        let answer = rdma.backend.get(request, hold);
        Box::pin(async move {
            let answer = answer.await;
            // An error means the backend let the hold go, which is the
            // signal.
            let _ = settled.await;
            Event::Got(index, answer)
        })
    }
}

/// Append the first `len` bytes of `buf` to `out`, off the runtime's
/// threads, and give both back.
fn copy_out(buf: PinnedBuf, mut out: BytesMut, len: u64) -> BoxFuture<'static, Event> {
    Box::pin(async move {
        let copied = tokio::task::spawn_blocking(move || {
            let len = usize::try_from(len).map_or(buf.len(), |len| len.min(buf.len()));
            out.extend_from_slice(&buf[..len]);
            (out, buf)
        })
        .await;
        Event::Copied(copied)
    })
}

/// `[0, len)` in segments of `size` bytes. The last one is what is left.
fn every(len: u64, size: u64) -> Vec<Segment> {
    let size = size.max(1);
    (0..len.div_ceil(size))
        .map(|index| {
            let offset = index * size;
            Segment {
                offset,
                len: size.min(len - offset),
            }
        })
        .collect()
}

/// Plan the GETs of an anchor of `len` bytes from the owner's bounce
/// `buffers`, at offsets in its `arena`: chunk j, `size` bytes or what is
/// left, from buffer j mod the count, to offset j x `size` of a destination.
///
/// The owner states between one and [`BounceConfig::MAX_BUFFERS`] buffers,
/// chunks of at least one byte and at most `u32::MAX` of them, and buffers
/// that lie inside its arena and do not overlap. No address may wrap.
pub(super) fn plan_owner_gets(
    len: u64,
    size: u64,
    buffers: &[u64],
    arena: &ArenaMeta,
) -> Result<Vec<PlannedGet>, PlanError> {
    let count = buffers.len();
    if count == 0 || count > BounceConfig::MAX_BUFFERS {
        return Err(PlanError::Buffers { count });
    }
    if size == 0 {
        return Err(PlanError::EmptyChunks);
    }
    if u32::try_from(len.div_ceil(size)).is_err() {
        return Err(PlanError::Coverage { len });
    }
    // Each buffer holds at most one chunk.
    let each = size.min(len);
    let mut ranges = Vec::with_capacity(count);
    for &offset in buffers {
        let end = offset.checked_add(each).ok_or(PlanError::Wraps)?;
        if end > arena.len {
            return Err(PlanError::PastArena {
                offset,
                len: each,
                arena_len: arena.len,
            });
        }
        arena.base.checked_add(end).ok_or(PlanError::Wraps)?;
        ranges.push((offset, end));
    }
    ranges.sort_unstable();
    if ranges.windows(2).any(|pair| pair[0].1 > pair[1].0) {
        return Err(PlanError::Overlap);
    }
    Ok(every(len, size)
        .iter()
        .enumerate()
        .map(|(j, segment)| PlannedGet {
            remote_addr: arena.base + buffers[j % count],
            local_offset: segment.offset,
            len: segment.len,
        })
        .collect())
}

/// An empty heap buffer, for a read that goes on by chunks.
fn heap() -> Buffer {
    Buffer::Heap(BytesMut::new())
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

    /// Chunk j comes from buffer j mod the count, into its own offset of the
    /// destination. The last chunk is what is left.
    #[test]
    fn a_bounce_place_maps_each_chunk_to_its_buffer() {
        let gets = plan_owner_gets(250, 100, &[0, 512], &arena(0x1000, 4096)).unwrap();
        let planned = |remote_addr, local_offset, len| PlannedGet {
            remote_addr,
            local_offset,
            len,
        };
        assert_eq!(
            gets,
            [
                planned(0x1000, 0, 100),
                planned(0x1000 + 512, 100, 100),
                planned(0x1000, 200, 50),
            ]
        );
    }

    /// A bounce place a conforming owner never states is refused before any
    /// GET: no buffer, too many, chunks of 0 bytes, a buffer past the arena's
    /// end, buffers that overlap, and an address that wraps.
    #[test]
    fn a_bounce_place_no_conforming_owner_states_is_refused() {
        let meta = arena(0x1000, 4096);
        assert_eq!(
            plan_owner_gets(100, 100, &[], &meta),
            Err(PlanError::Buffers { count: 0 })
        );
        assert_eq!(
            plan_owner_gets(100, 100, &[0, 128, 256, 384], &meta),
            Err(PlanError::Buffers { count: 4 })
        );
        assert_eq!(
            plan_owner_gets(100, 0, &[0], &meta),
            Err(PlanError::EmptyChunks)
        );
        assert_eq!(
            plan_owner_gets(100, 100, &[4000], &meta),
            Err(PlanError::PastArena {
                offset: 4000,
                len: 100,
                arena_len: 4096
            })
        );
        assert_eq!(
            plan_owner_gets(300, 100, &[0, 50], &meta),
            Err(PlanError::Overlap)
        );
        assert!(plan_owner_gets(300, 100, &[0, 100, 200], &meta).is_ok());
        assert_eq!(
            plan_owner_gets(16, 16, &[0], &arena(u64::MAX - 8, 4096)),
            Err(PlanError::Wraps)
        );
        assert_eq!(
            plan_owner_gets(16, 16, &[u64::MAX - 4], &arena(0, u64::MAX)),
            Err(PlanError::Wraps)
        );
    }

    /// A payload of one chunk needs a buffer only as long as the payload, so
    /// a short buffer at the arena's end is in range.
    #[test]
    fn a_short_payload_checks_only_its_own_length() {
        assert!(plan_owner_gets(10, 100, &[4086], &arena(0x1000, 4096)).is_ok());
    }
}
