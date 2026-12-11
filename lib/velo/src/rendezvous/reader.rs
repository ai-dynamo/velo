// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! The reader of the hold protocol: attach, move the bytes, then the done.
//!
//! One task runs the whole transfer, the attach included, and owns the
//! destination. A caller that stops waiting frees nothing that a transfer
//! can still write, and the task ends the attach it made.
//!
//! # One decision
//!
//! A read's outcome is decided at one point, just before its done is
//! submitted. A caller that leaves before that point gets an abandoned done,
//! which keeps its reference. After that point the done stands, because the
//! owner may already have acted on it.
//!
//! # Deadlines
//!
//! Every call the reader waits on has a deadline: the time left of the
//! read's limit, or [`CALL_TIMEOUT`] when it has none. A unary call has no
//! deadline of its own, so an owner that never answered would hold the read
//! for good.
//!
//! A done that gets no answer is sent once more, the same request. The
//! owner keeps the verdict it committed for its receipt window and gives it
//! again, so a lost reply costs a second call, not the read. Both attempts
//! share one deadline: the receipt window, and the time left of the read's
//! limit while the caller waits.
//!
//! # GETs
//!
//! A reader with an arena offers RDMA. An owner that answers with an arena
//! place gets its bytes read by GETs into this instance's arena, and the
//! done waits until every GET has let go of the destination. The bytes are
//! good only if the owner answers that the attach was alive. A failed GET
//! reads every byte again by chunks, under the same attach.
//!
//! # Renewals
//!
//! From its grant until its done, an attach is renewed by the instance's
//! one renewal task. A renewal that answers that the attach ended stops the
//! chunk pulls, and the done's verdict then names the failure.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::sync::oneshot;
use tokio::time::Instant;
use velo_ext::InstanceId;

use crate::TypedUnaryBuilder;
use crate::messenger::ActiveMessageClient;
use crate::rendezvous::RendezvousManager;
use crate::rendezvous::consumer::TransferRoute;
use crate::rendezvous::handle::DataHandle;
use crate::rendezvous::handlers::holds::{ATTACH, DONE};
use crate::rendezvous::protocol::{
    Answer, AttachGrant, Place, RdmaOffer, ReadOutcome, Refusal, RvAttachRequest, RvDoneRequest,
    Verdict, transfer_headers,
};
use crate::rendezvous::store::holds::HoldId;

#[cfg(all(target_os = "linux", feature = "ucx"))]
use crate::rendezvous::rdma::PinnedBuf;
#[cfg(all(target_os = "linux", feature = "ucx"))]
use crate::rendezvous::write::PinnedWriter;

#[cfg(all(target_os = "linux", feature = "ucx"))]
mod arena_cache;
mod chunks;
mod renewer;
#[cfg(all(target_os = "linux", feature = "ucx"))]
mod segments;
#[cfg(test)]
mod tests;

#[cfg(all(target_os = "linux", feature = "ucx"))]
pub(crate) use arena_cache::ArenaCache;
pub(crate) use renewer::Renewer;

/// The deadline of a call when the read has no time limit.
pub(crate) const CALL_TIMEOUT: Duration = Duration::from_secs(30);

/// The shortest wait for each attempt of a done. An owner that states a
/// shorter receipt window still answers a done that reaches it in time.
const MIN_DONE_TIMEOUT: Duration = Duration::from_secs(1);

/// Why a read failed.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub(crate) enum ReadError {
    /// Another instance answered for the handle's owner: a process replaced
    /// the owner.
    #[error("{answered} answered for {handle}, which names another instance")]
    NotMine {
        handle: DataHandle,
        answered: InstanceId,
    },
    /// The owner holds no live anchor with this id and this length.
    #[error("{0} is not staged at its owner")]
    NotFound(DataHandle),
    /// The handle is longer than the read's limit. Refused before the
    /// attach, because the handle carries its length.
    #[error("{handle} is {len} bytes, over the {limit}-byte limit")]
    TooLarge {
        handle: DataHandle,
        len: u64,
        limit: u64,
    },
    /// The attach ended before the owner confirmed the read. The bytes were
    /// discarded, and a `take` kept its reference, so a retry can succeed.
    #[error("the attach on {0} ended before the owner confirmed the read")]
    AttachLapsed(DataHandle),
    /// The owner did not say whether the attach lived until the done. The
    /// bytes were discarded.
    // Only a read by GETs waits for the owner's answer, and it needs `ucx`.
    #[cfg_attr(not(all(target_os = "linux", feature = "ucx")), allow(dead_code))]
    #[error("the owner of {0} did not confirm the read")]
    Indeterminate(DataHandle),
    /// The arena has no room for the destination now.
    // Only a pinned destination fails this way, and it needs `ucx`.
    #[cfg_attr(not(all(target_os = "linux", feature = "ucx")), allow(dead_code))]
    #[error("the arena has no room for {requested} bytes")]
    ArenaFull { requested: u64 },
    /// The destination cannot take this read. Refused before the attach.
    #[cfg_attr(not(all(target_os = "linux", feature = "ucx")), allow(dead_code))]
    #[error("the destination cannot take {handle}: {reason}")]
    Destination {
        handle: DataHandle,
        reason: &'static str,
    },
    /// The read did not finish inside its time limit, and no done was
    /// submitted. A `take` kept its reference.
    #[error("the read of {0} timed out")]
    TimedOut(DataHandle),
    /// A call failed, or the owner answered what no conforming owner sends.
    #[error("reading {handle}: {cause:#}")]
    Transport {
        handle: DataHandle,
        #[source]
        cause: anyhow::Error,
    },
}

impl ReadError {
    fn transport(handle: DataHandle, cause: impl Into<anyhow::Error>) -> Self {
        Self::Transport {
            handle,
            cause: cause.into(),
        }
    }
}

/// What to read, and how.
pub(crate) struct ReadSpec {
    pub(crate) handle: DataHandle,
    /// The handed-off reference a `take` gives up once the read is
    /// confirmed.
    pub(crate) drop_ref: Option<HoldId>,
    pub(crate) route: TransferRoute,
    /// The time limit of the whole read.
    pub(crate) timeout: Option<Duration>,
    /// The longest handle the read accepts.
    pub(crate) max_len: u64,
}

/// Where a read puts the bytes.
// Only tests read into the arena: the public API does not use the reader
// yet, and the messenger reads into the heap.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) enum Destination {
    /// A new `Bytes`.
    Heap,
    /// A buffer cut from this instance's arena before the attach.
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    Arena,
    /// The caller's buffer from this instance's arena. It comes back when
    /// the read ends.
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    Writer(PinnedWriter),
}

/// A read's bytes, in the destination it asked for.
#[derive(Debug)]
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) enum ReadOutput {
    Heap(Bytes),
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    Arena(PinnedBuf),
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    Writer(PinnedWriter),
}

impl ReadOutput {
    /// The bytes of a read into [`Destination::Heap`].
    pub(crate) fn into_heap(self) -> Option<Bytes> {
        match self {
            Self::Heap(bytes) => Some(bytes),
            #[cfg(all(target_os = "linux", feature = "ucx"))]
            Self::Arena(_) | Self::Writer(_) => None,
        }
    }
}

/// A failed read, and the caller's writer, which comes back once no
/// transfer can write it.
#[derive(Debug)]
pub(crate) struct ReadFailure {
    pub(crate) error: ReadError,
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) writer: Option<PinnedWriter>,
}

impl From<ReadError> for ReadFailure {
    fn from(error: ReadError) -> Self {
        Self {
            error,
            #[cfg(all(target_os = "linux", feature = "ucx"))]
            writer: None,
        }
    }
}

const RUNNING: u8 = 0;
const LEFT: u8 = 1;
const SUBMITTED: u8 = 2;

/// Who ended the read: the caller, by leaving, or the transfer, by
/// submitting its done. Exactly one wins.
#[derive(Default)]
struct Decision(AtomicU8);

impl Decision {
    /// The caller leaves. False when the done was submitted first.
    fn leave(&self) -> bool {
        self.0
            .compare_exchange(RUNNING, LEFT, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }

    /// The transfer submits its done. False when the caller left first.
    fn submit(&self) -> bool {
        self.0
            .compare_exchange(RUNNING, SUBMITTED, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }

    /// Whether the caller has left.
    fn left(&self) -> bool {
        self.0.load(Ordering::Acquire) == LEFT
    }
}

/// Leaves the read when the caller's future is dropped.
struct LeaveOnDrop(Arc<Decision>);

impl Drop for LeaveOnDrop {
    fn drop(&mut self) {
        self.0.leave();
    }
}

/// Read `spec.handle`, which names another instance, into `dest`.
pub(crate) async fn read(
    manager: &RendezvousManager,
    spec: ReadSpec,
    dest: Destination,
) -> Result<ReadOutput, ReadFailure> {
    let handle = spec.handle;
    if handle.len() > spec.max_len {
        return Err(ReadError::TooLarge {
            handle,
            len: handle.len(),
            limit: spec.max_len,
        }
        .into());
    }
    let buffer = prepare(manager, handle, dest)?;
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    let (offer, rdma) = segments::RdmaReader::for_read(manager, &spec, &buffer);
    #[cfg(not(all(target_os = "linux", feature = "ucx")))]
    let offer = None;
    let client = manager
        .client()
        .map_err(|e| ReadError::transport(handle, e))?;
    let runtime = manager
        .runtime()
        .map_err(|e| ReadError::transport(handle, e))?;
    let deadline = spec.timeout.and_then(|t| Instant::now().checked_add(t));
    let decision = Arc::new(Decision::default());
    let _leave = LeaveOnDrop(Arc::clone(&decision));
    let (reply, mut answer) = oneshot::channel();
    let transfer = Transfer {
        client,
        headers: transfer_headers(spec.route.named, None),
        spec,
        deadline,
        decision: Arc::clone(&decision),
        offer,
        #[cfg(all(target_os = "linux", feature = "ucx"))]
        rdma,
        renewer: Arc::clone(manager.renewer()),
        renewal: None,
    };
    runtime.spawn(transfer.run(buffer, reply));
    let answered = match deadline {
        Some(at) => match tokio::time::timeout_at(at, &mut answer).await {
            Ok(answered) => answered,
            // No done is submitted yet. The transfer abandons its attach.
            Err(_) if decision.leave() => return Err(ReadError::TimedOut(handle).into()),
            // The done is submitted, and its deadline is inside the read's.
            Err(_) => answer.await,
        },
        None => answer.await,
    };
    answered.unwrap_or_else(|_| {
        Err(ReadError::transport(
            handle,
            anyhow::anyhow!("the transfer task ended without an answer"),
        )
        .into())
    })
}

/// The destination, cut or checked before the attach.
fn prepare(
    manager: &RendezvousManager,
    handle: DataHandle,
    dest: Destination,
) -> Result<Buffer, ReadFailure> {
    match dest {
        Destination::Heap => {
            let _ = (manager, handle);
            Ok(Buffer::Heap(BytesMut::new()))
        }
        #[cfg(all(target_os = "linux", feature = "ucx"))]
        Destination::Arena => {
            use crate::rendezvous::rdma::RdmaError;
            let no_arena = ReadError::Destination {
                handle,
                reason: "this instance has no arena",
            };
            let ctx = manager.data_store().rdma().ok_or(no_arena)?;
            let len = usize::try_from(handle.len()).map_err(|_| ReadError::ArenaFull {
                requested: handle.len(),
            })?;
            match ctx.registry.alloc_pinned(len) {
                Ok(buf) => Ok(Buffer::Pinned { buf, writer: false }),
                Err(RdmaError::ArenaFull { requested, .. }) => {
                    Err(ReadError::ArenaFull { requested }.into())
                }
                Err(RdmaError::NotConfigured) => Err(ReadError::Destination {
                    handle,
                    reason: "this instance has no arena",
                }
                .into()),
                Err(RdmaError::OutOfRange) => Err(ReadError::Destination {
                    handle,
                    reason: "an arena buffer cannot be empty",
                }
                .into()),
                Err(e) => Err(ReadError::transport(handle, e).into()),
            }
        }
        #[cfg(all(target_os = "linux", feature = "ucx"))]
        Destination::Writer(writer) => {
            let buf = writer.into_inner();
            // Region ids are numbered per instance, so a GET into another
            // instance's buffer would land in a buffer of this one.
            let reason = if !manager
                .data_store()
                .rdma()
                .is_some_and(|ctx| ctx.registry.owns_buf(&buf))
            {
                Some("the writer is not from this instance's arena")
            } else if (buf.len() as u64) < handle.len() {
                Some("the writer is shorter than the handle")
            } else {
                None
            };
            match reason {
                Some(reason) => Err(ReadFailure {
                    error: ReadError::Destination { handle, reason },
                    writer: Some(PinnedWriter::new(buf)),
                }),
                None => Ok(Buffer::Pinned { buf, writer: true }),
            }
        }
    }
}

/// The destination while the transfer owns it.
enum Buffer {
    /// Sized once the owner has confirmed the length.
    Heap(BytesMut),
    /// A heap read that GETs into this instance's arena, and copies out
    /// once the owner confirms it.
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    Landing(PinnedBuf),
    /// Cut before the attach, at least the handle's length.
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    Pinned { buf: PinnedBuf, writer: bool },
}

impl Buffer {
    /// Make room for `len` bytes.
    fn size_for(&mut self, len: u64) -> anyhow::Result<()> {
        match self {
            Self::Heap(buf) => {
                let len = usize::try_from(len)?;
                *buf = BytesMut::zeroed(len);
            }
            #[cfg(all(target_os = "linux", feature = "ucx"))]
            Self::Landing(_) | Self::Pinned { .. } => {}
        }
        Ok(())
    }

    /// Copy `data` in at `offset`.
    fn write_at(&mut self, offset: u64, data: &[u8]) -> anyhow::Result<()> {
        let bytes: &mut [u8] = match self {
            Self::Heap(buf) => buf,
            #[cfg(all(target_os = "linux", feature = "ucx"))]
            Self::Landing(buf) | Self::Pinned { buf, .. } => buf,
        };
        let start = usize::try_from(offset)?;
        let available = bytes.len();
        let range = start
            .checked_add(data.len())
            .and_then(|end| bytes.get_mut(start..end))
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "{} bytes at {offset} do not fit a buffer of {available}",
                    data.len()
                )
            })?;
        range.copy_from_slice(data);
        Ok(())
    }

    fn into_output(self) -> ReadOutput {
        match self {
            Self::Heap(buf) => ReadOutput::Heap(buf.freeze()),
            // One copy out, so the arena space goes back at once.
            #[cfg(all(target_os = "linux", feature = "ucx"))]
            Self::Landing(buf) => ReadOutput::Heap(Bytes::copy_from_slice(&buf)),
            #[cfg(all(target_os = "linux", feature = "ucx"))]
            Self::Pinned { buf, writer: false } => ReadOutput::Arena(buf),
            #[cfg(all(target_os = "linux", feature = "ucx"))]
            Self::Pinned { buf, writer: true } => ReadOutput::Writer(PinnedWriter::new(buf)),
        }
    }

    /// A failure that gives a writer back. Call it only once no transfer can
    /// write the buffer.
    fn fail(self, error: ReadError) -> ReadFailure {
        #[cfg(all(target_os = "linux", feature = "ucx"))]
        if let Self::Pinned { buf, writer: true } = self {
            return ReadFailure {
                error,
                writer: Some(PinnedWriter::new(buf)),
            };
        }
        error.into()
    }

    /// The arena range a GET writes, and how to make the buffer again
    /// from it. A heap buffer has no range, and comes back as it was.
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    fn into_pinned(self) -> Result<(PinnedBuf, Rebuild), BytesMut> {
        match self {
            Self::Heap(heap) => Err(heap),
            Self::Landing(buf) => Ok((buf, Self::Landing)),
            Self::Pinned { buf, writer: true } => {
                Ok((buf, |buf| Self::Pinned { buf, writer: true }))
            }
            Self::Pinned { buf, writer: false } => {
                Ok((buf, |buf| Self::Pinned { buf, writer: false }))
            }
        }
    }
}

/// Makes a buffer again from the arena range [`Buffer::into_pinned`] took.
#[cfg(all(target_os = "linux", feature = "ucx"))]
type Rebuild = fn(PinnedBuf) -> Buffer;

/// One read, run by its own task.
struct Transfer {
    client: Arc<ActiveMessageClient>,
    /// Every call of the read carries these. A chunk's answer was sized for
    /// the attach's reply header, which carries them back.
    headers: Option<HashMap<String, String>>,
    spec: ReadSpec,
    deadline: Option<Instant>,
    decision: Arc<Decision>,
    /// The RDMA the attach offers. None asks for chunks.
    offer: Option<RdmaOffer>,
    /// What reads an arena place. Set whenever `offer` is.
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    rdma: Option<segments::RdmaReader>,
    renewer: Arc<Renewer>,
    /// The attach's place in the renewals, from its grant until its done.
    renewal: Option<renewer::Renewal>,
}

type Reply = oneshot::Sender<Result<ReadOutput, ReadFailure>>;

impl Transfer {
    async fn run(mut self, buffer: Buffer, reply: Reply) {
        let handle = self.spec.handle;
        let grant = match self.attach().await {
            Ok(grant) => grant,
            Err(error) => {
                let _ = reply.send(Err(buffer.fail(error)));
                return;
            }
        };
        self.renewal = Some(self.renewer.register(handle, self.spec.route, &grant));
        let plan = match chunks::ChunkPlan::new(handle, &grant) {
            Ok(plan) => plan,
            Err(e) => {
                self.end(&grant, ReadOutcome::Abandoned, None, false).await;
                let _ = reply.send(Err(buffer.fail(ReadError::transport(handle, e))));
                return;
            }
        };
        match &grant.place {
            Place::Chunked => self.read_chunks(&grant, &plan, buffer, reply).await,
            Place::Arena { .. } if self.offer.is_none() => {
                tracing::warn!(
                    %handle,
                    "rendezvous: the owner gave an arena place to an attach that offered no \
                     RDMA; reading by chunks under the same attach"
                );
                self.read_chunks(&grant, &plan, buffer, reply).await;
            }
            #[cfg(all(target_os = "linux", feature = "ucx"))]
            Place::Arena {
                offset,
                incarnation,
                arena,
            } => {
                let place = segments::ArenaPlace {
                    offset: *offset,
                    incarnation: *incarnation,
                    arena: arena.clone(),
                };
                self.read_arena(&grant, &plan, place, buffer, reply).await;
            }
            #[cfg(not(all(target_os = "linux", feature = "ucx")))]
            Place::Arena { .. } => self.read_chunks(&grant, &plan, buffer, reply).await,
        }
    }

    /// Read every byte by chunks. No GET wrote the buffer, so the bytes are
    /// good whatever the verdict.
    async fn read_chunks(
        &self,
        grant: &AttachGrant,
        plan: &chunks::ChunkPlan,
        mut buffer: Buffer,
        reply: Reply,
    ) {
        let handle = self.spec.handle;
        if let Err(e) = buffer.size_for(plan.len) {
            self.end(grant, ReadOutcome::Abandoned, None, false).await;
            let _ = reply.send(Err(buffer.fail(ReadError::transport(handle, e))));
            return;
        }
        match self.pull_chunks(plan, &mut buffer).await {
            Ok(()) => self.finish_chunks(grant, buffer, reply).await,
            Err(stop) => self.stop_chunks(grant, stop, buffer, reply).await,
        }
    }

    /// The pulls stopped short. A caller that left gets no answer.
    async fn stop_chunks(
        &self,
        grant: &AttachGrant,
        stop: chunks::Stop,
        buffer: Buffer,
        reply: Reply,
    ) {
        let handle = self.spec.handle;
        match stop {
            chunks::Stop::Left => {
                self.end(grant, ReadOutcome::Abandoned, None, false).await;
            }
            chunks::Stop::Failed(cause) => {
                let error = match self.end(grant, ReadOutcome::Abandoned, None, true).await {
                    Some(Verdict::Alive) | None => ReadError::transport(handle, cause),
                    Some(Verdict::Ended | Verdict::Unknown) => ReadError::AttachLapsed(handle),
                };
                let _ = reply.send(Err(buffer.fail(error)));
            }
        }
    }

    /// Every chunk arrived. Each was copied under a live attach, so the
    /// bytes are good whatever the verdict, and the caller has them before
    /// the done leaves.
    async fn finish_chunks(&self, grant: &AttachGrant, buffer: Buffer, reply: Reply) {
        if self.decision.submit() {
            let _ = reply.send(Ok(buffer.into_output()));
            self.end(grant, ReadOutcome::Chunks, self.spec.drop_ref, false)
                .await;
        } else {
            self.end(grant, ReadOutcome::Abandoned, None, false).await;
        }
    }

    /// Ask the owner for an attach.
    async fn attach(&self) -> Result<AttachGrant, ReadError> {
        let handle = self.spec.handle;
        let request = RvAttachRequest {
            handle,
            rdma: self.offer.clone(),
            #[cfg(all(target_os = "linux", feature = "ucx"))]
            cached_arena: self.rdma.as_ref().and_then(|rdma| rdma.cached(handle)),
            #[cfg(not(all(target_os = "linux", feature = "ucx")))]
            cached_arena: None,
        };
        match self
            .call::<Answer<AttachGrant>>(ATTACH, &request, self.call_timeout())
            .await
        {
            Ok(Ok(grant)) => Ok(grant),
            Ok(Err(Refusal::NotMine { this })) => Err(ReadError::NotMine {
                handle,
                answered: this,
            }),
            Ok(Err(Refusal::NotFound)) => Err(ReadError::NotFound(handle)),
            Err(e) => Err(self.call_failed(e)),
        }
    }

    /// Send the attach's done, and return the verdict. `None` when neither
    /// attempt got one. `caller_waits` bounds the wait by the read's limit.
    async fn end(
        &self,
        grant: &AttachGrant,
        outcome: ReadOutcome,
        drop_ref: Option<HoldId>,
        caller_waits: bool,
    ) -> Option<Verdict> {
        // From here the done's verdict decides the read, not a renewal.
        if let Some(renewal) = &self.renewal {
            renewal.finish();
        }
        let handle = self.spec.handle;
        let request = RvDoneRequest {
            handle,
            attach_id: grant.attach_id,
            outcome,
            drop_ref,
            source_quiet: true,
        };
        let deadline = self.done_deadline(grant, caller_waits);
        for retry in [false, true] {
            let left = deadline.saturating_duration_since(Instant::now());
            // The first attempt leaves half for the retry.
            let timeout = if retry { left } else { left / 2 };
            if timeout.is_zero() {
                break;
            }
            match self.call::<Answer<Verdict>>(DONE, &request, timeout).await {
                Ok(Ok(verdict)) => return Some(verdict),
                Ok(Err(refusal)) => {
                    tracing::debug!(%handle, ?refusal, "rendezvous: the owner refused a done");
                    return None;
                }
                Err(e) => {
                    tracing::debug!(%handle, retry, error = %e, "rendezvous: a done got no answer");
                }
            }
        }
        None
    }

    /// One typed call to the owner, over the read's route, with its headers.
    async fn call<R>(
        &self,
        handler: &str,
        payload: &impl Serialize,
        timeout: Duration,
    ) -> anyhow::Result<R>
    where
        R: DeserializeOwned + Send + 'static,
    {
        let mut call = TypedUnaryBuilder::<R>::new_unchecked(Arc::clone(&self.client), handler)
            .payload(payload)?
            .worker(self.spec.handle.owner().worker_id())
            .route(self.spec.route.route)
            .timeout(timeout);
        if let Some(headers) = &self.headers {
            call = call.headers(headers.clone());
        }
        call.send().await
    }

    /// The deadline of the next call: the time left of the read's limit, or
    /// [`CALL_TIMEOUT`] when it has none.
    fn call_timeout(&self) -> Duration {
        match self.deadline {
            Some(at) => at.saturating_duration_since(Instant::now()),
            None => CALL_TIMEOUT,
        }
    }

    /// When a done's last attempt gives up: the grant's receipt window from
    /// now, so a retry reaches the owner while it still keeps the verdict,
    /// and no sooner than two [`MIN_DONE_TIMEOUT`]s. While the caller waits,
    /// no later than the read's limit.
    fn done_deadline(&self, grant: &AttachGrant, caller_waits: bool) -> Instant {
        let window = Duration::from_millis(grant.receipt_window_ms).max(MIN_DONE_TIMEOUT * 2);
        let now = Instant::now();
        let at = now.checked_add(window).unwrap_or(now);
        match self.deadline {
            Some(limit) if caller_waits => at.min(limit),
            _ => at,
        }
    }

    /// The error for a failed call: `TimedOut` once the read's limit passed.
    fn call_failed(&self, cause: anyhow::Error) -> ReadError {
        match self.deadline {
            Some(at) if Instant::now() >= at => ReadError::TimedOut(self.spec.handle),
            _ => ReadError::transport(self.spec.handle, cause),
        }
    }
}

/// Run `f`, and drop a panic that it raises. No panic leaves this function.
/// For a log line on a path that must not unwind: the line runs a subscriber,
/// which is the application's code and can panic.
#[cold]
pub(super) fn contain_panic(f: impl FnOnce()) {
    if let Err(panic) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(f)) {
        drop_panic(panic);
    }
}

/// Drop a caught panic's payload. No panic leaves this function: a payload's
/// drop can panic, so it runs in `catch_unwind`. That panic's own payload is
/// leaked, because its drop could panic as well.
#[cold]
pub(super) fn drop_panic(panic: Box<dyn std::any::Any + Send>) {
    let dropped = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || drop(panic)));
    if let Err(second) = dropped {
        std::mem::forget(second);
    }
}

/// The text of a panic's payload, for a log line.
pub(super) fn panic_message(panic: &(dyn std::any::Any + Send)) -> &str {
    panic
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| panic.downcast_ref::<&str>().copied())
        .unwrap_or("non-string panic payload")
}
