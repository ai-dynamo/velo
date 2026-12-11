// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Reading an arena place through bounce buffers.
//!
//! A heap read whose arena has no room for the payload reads it through one
//! to three small buffers of the reader's arena. Segment j, the bytes from
//! j x S, is read by one GET into buffer j mod B. A copy then appends it to
//! the output, and the buffer takes segment j + B. The copies go in order,
//! so the output only grows at its end and is never set to zero first.
//!
//! A buffer takes its next GET only after its last GET let go of it and its
//! copy ended. No done goes while a GET can still write a buffer.

use bytes::BytesMut;
use futures::StreamExt;
use futures::future::BoxFuture;
use futures::stream::FuturesUnordered;

#[cfg(feature = "test-helpers")]
use super::segments::Posted;
use super::segments::{PlannedGet, RdmaReader, Segment, SegmentHold, plan_gets};
use super::{Buffer, ReadError, Reply, Transfer, chunks};
use crate::observability::RdmaPathReason;
use crate::rendezvous::protocol::{ArenaMeta, AttachGrant, ReadOutcome};
use crate::rendezvous::rdma::{BackendGet, PinnedBuf, RdmaError};

/// A heap read that goes through bounce buffers, and the owner's place it
/// reads.
pub(super) struct Bounced {
    pub(super) meta: ArenaMeta,
    /// The anchor's offset in the owner's arena.
    pub(super) offset: u64,
    pub(super) incarnation: u64,
    /// One buffer or more, each as long as a segment.
    pub(super) buffers: Vec<PinnedBuf>,
}

/// Why a bounce read stopped before its last copy.
enum Halt {
    /// The caller left.
    Left,
    /// A renewal answered that the attach ended.
    Ended,
    /// A GET or a copy failed. The read pulls every chunk instead.
    Failed(anyhow::Error),
    /// This instance's worker is shutting down. No chunk goes after this.
    ShuttingDown,
}

/// One step of a bounce read.
enum Event {
    /// GET `index` answered and let go of its buffer.
    Got(usize, Result<(), RdmaError>),
    /// The copy of the next segment ended. It gives back the output and the
    /// buffer.
    Copied(Result<(BytesMut, PinnedBuf), tokio::task::JoinError>),
}

/// Where the GETs of a bounce read come from, and over which connection.
struct Source<'a> {
    meta: &'a ArenaMeta,
    incarnation: u64,
    endpoint: Option<u64>,
}

impl Transfer {
    /// Read an arena place through `bounced`'s buffers into a new heap
    /// buffer. When a GET fails, read every chunk under the same attach.
    pub(super) async fn read_bounced(
        &self,
        rdma: &RdmaReader,
        grant: &AttachGrant,
        chunks: &chunks::ChunkPlan,
        bounced: Bounced,
        reply: Reply,
    ) {
        let handle = self.spec.handle;
        let Bounced {
            meta,
            offset,
            incarnation,
            buffers,
        } = bounced;
        let len = chunks.len;
        let size = rdma.registry.bounce().buffer_bytes;
        let gets = match plan_gets(&every(len, size), len, &meta, offset, 0) {
            Ok(gets) if !buffers.is_empty() => gets,
            Ok(_) => {
                rdma.store.record_path(RdmaPathReason::PoolExhausted);
                return self.read_chunks(grant, chunks, heap(), reply).await;
            }
            Err(e) => {
                tracing::warn!(
                    %handle,
                    error = %e,
                    "rendezvous: the owner's arena place cannot be read; reading by chunks \
                     under the same attach"
                );
                rdma.store.record_path(RdmaPathReason::DecodeError);
                return self.read_chunks(grant, chunks, heap(), reply).await;
            }
        };
        let out = match usize::try_from(len) {
            Ok(len) => BytesMut::with_capacity(len),
            Err(e) => {
                self.end(grant, ReadOutcome::Abandoned, None, false).await;
                let _ = reply.send(Err(ReadError::transport(handle, e).into()));
                return;
            }
        };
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
                    return self.read_chunks(grant, chunks, heap(), reply).await;
                }
            }
        } else {
            None
        };
        let source = Source {
            meta: &meta,
            incarnation,
            endpoint,
        };

        #[cfg(feature = "test-helpers")]
        let halt = match rdma.fault().await {
            Some(Posted::Failed(e)) => Some(Halt::Failed(e.into())),
            Some(Posted::ShuttingDown) => Some(Halt::ShuttingDown),
            Some(Posted::Done) | None => None,
        };
        #[cfg(not(feature = "test-helpers"))]
        let halt = None;
        let (halt, out) = self.bounce(rdma, &gets, &source, buffers, out, halt).await;

        match halt {
            None => {
                rdma.store.record_path(RdmaPathReason::BounceReader);
                self.confirm(grant, Buffer::Heap(out), reply).await;
            }
            Some(Halt::Left) => {
                self.end(grant, ReadOutcome::Abandoned, None, false).await;
            }
            Some(Halt::Ended) => {
                let cause = anyhow::anyhow!("a renewal answered that the attach on {handle} ended");
                self.stop_chunks(grant, chunks::Stop::Failed(cause), heap(), reply)
                    .await;
            }
            Some(Halt::ShuttingDown) => {
                self.end(grant, ReadOutcome::Abandoned, None, false).await;
                let error = ReadError::transport(handle, RdmaError::ShuttingDown);
                let _ = reply.send(Err(error.into()));
            }
            Some(Halt::Failed(cause)) => {
                tracing::debug!(
                    %handle,
                    error = %cause,
                    "rendezvous: a bounce GET failed; reading every byte by chunks under the \
                     same attach"
                );
                rdma.store.record_path(RdmaPathReason::GetFailed);
                let mut buffer = heap();
                if let Err(e) = buffer.size_for(len) {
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

    /// Move every segment of `gets` through `buffers` into `out`, and
    /// return why the read stopped early, if it did. Returns only once no
    /// GET can write a buffer, and gives the buffers back first.
    async fn bounce(
        &self,
        rdma: &RdmaReader,
        gets: &[PlannedGet],
        source: &Source<'_>,
        buffers: Vec<PinnedBuf>,
        out: BytesMut,
        mut halt: Option<Halt>,
    ) -> (Option<Halt>, BytesMut) {
        let count = buffers.len();
        // A buffer leaves its slot only while its copy runs.
        let mut slots: Vec<Option<PinnedBuf>> = buffers.into_iter().map(Some).collect();
        let mut landed = vec![false; count];
        let mut out = Some(out);
        let (mut next_post, mut next_copy) = (0, 0);
        let mut copying = false;
        let mut steps: FuturesUnordered<BoxFuture<'_, Event>> = FuturesUnordered::new();
        loop {
            // Segment j takes buffer j mod count once segment j - count is
            // copied out of it.
            while halt.is_none() && next_post < gets.len() && next_post < next_copy + count {
                if self.decision.left() {
                    halt = Some(Halt::Left);
                } else if self.renewal.as_ref().is_some_and(|renewal| renewal.ended()) {
                    halt = Some(Halt::Ended);
                } else if let Some(buf) = &slots[next_post % count] {
                    steps.push(self.bounce_get(rdma, &gets[next_post], buf, source, next_post));
                    next_post += 1;
                    continue;
                }
                break;
            }
            let slot = next_copy % count;
            // The buffer and the output are out of their slots only while a
            // copy runs, so neither take below can find the other empty.
            if halt.is_none()
                && !copying
                && next_copy < next_post
                && landed[slot]
                && let (Some(buf), Some(into)) = (slots[slot].take(), out.take())
            {
                landed[slot] = false;
                copying = true;
                steps.push(copy_out(buf, into, gets[next_copy].len));
            }
            let Some(step) = steps.next().await else {
                break;
            };
            match step {
                Event::Got(index, Ok(())) => landed[index % count] = true,
                Event::Got(_, Err(RdmaError::ShuttingDown)) => halt = Some(Halt::ShuttingDown),
                Event::Got(_, Err(e)) => {
                    halt.get_or_insert(Halt::Failed(e.into()));
                }
                Event::Copied(Ok((into, buf))) => {
                    copying = false;
                    out = Some(into);
                    slots[slot] = Some(buf);
                    next_copy += 1;
                }
                Event::Copied(Err(e)) => {
                    copying = false;
                    halt.get_or_insert(Halt::Failed(e.into()));
                }
            }
        }
        if halt.is_none() && next_copy < gets.len() {
            let stopped = anyhow::anyhow!("the bounce read stopped at segment {next_copy}");
            halt = Some(Halt::Failed(stopped));
        }
        (halt, out.unwrap_or_default())
    }

    /// Post the GET of `get` into `buf`. Its step ends once the GET answered
    /// and let go of the buffer.
    fn bounce_get<'a>(
        &self,
        rdma: &'a RdmaReader,
        get: &PlannedGet,
        buf: &PinnedBuf,
        source: &Source<'_>,
        index: usize,
    ) -> BoxFuture<'a, Event> {
        let (hold, settled) = SegmentHold::on(buf);
        let request = BackendGet {
            peer: self.spec.handle.owner(),
            remote_addr: get.remote_addr,
            packed_key: source.meta.packed_key.clone(),
            local_region_id: buf.backend_region_id(),
            local_offset: buf.arena_offset(),
            len: get.len,
            incarnation: source.incarnation,
            endpoint: source.endpoint,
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

/// An empty heap buffer, for a read that goes on by chunks.
fn heap() -> Buffer {
    Buffer::Heap(BytesMut::new())
}
