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
use crate::rendezvous::handle::DataHandle;
use crate::rendezvous::handlers::holds::{ATTACH, DONE};
use crate::rendezvous::protocol::{
    Answer, AttachGrant, Place, RdmaOffer, ReadOutcome, Refusal, RvAttachRequest, RvDoneRequest,
    Verdict, transfer_headers,
};
use crate::rendezvous::store::holds::HoldId;
use crate::transports::choice::TransportRoute;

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

/// A done's two attempts wait at least twice this in all. An owner that
/// states a shorter receipt window still answers a done that reaches it in
/// time.
const MIN_DONE_TIMEOUT: Duration = Duration::from_secs(1);

/// The shortest first attempt of a done. A shorter one could time out on
/// a reply that is only slow, and then fail a read that the owner
/// confirmed, once its receipt is gone.
const MIN_FIRST_DONE: Duration = Duration::from_millis(100);

/// Why a read of a staged payload failed.
///
/// A read whose bytes did not arrive whole and confirmed returns no bytes.
/// A [`take`](crate::Velo::take) keeps its reference after every error but
/// `NotMine` and `NotFound`, where the reference is gone.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ReadError {
    /// Another instance answered for the handle's owner: a process replaced
    /// the owner, and the payload is gone with it.
    #[error("{answered} answered for {handle}, which names another instance")]
    NotMine {
        /// The handle read.
        handle: DataHandle,
        /// The instance that answered.
        answered: InstanceId,
    },
    /// The owner holds no live payload with this id and this length.
    #[error("{0} is not staged at its owner")]
    NotFound(DataHandle),
    /// The handle is longer than the read's [`max_len`](crate::Get::max_len).
    /// Refused before any call, because the handle carries its length.
    #[error("{handle} is {len} bytes, over the {limit}-byte limit")]
    TooLarge {
        /// The handle read.
        handle: DataHandle,
        /// The handle's length.
        len: u64,
        /// The read's limit.
        limit: u64,
    },
    /// The read's attach ended before the owner confirmed the read, so the
    /// bytes were discarded. A retry can succeed.
    #[error("the attach on {0} ended before the owner confirmed the read")]
    AttachLapsed(DataHandle),
    /// The owner did not say whether the read's attach lived until the end,
    /// so the bytes were discarded. A `take` may have given up its
    /// reference all the same.
    #[error("the owner of {0} did not confirm the read")]
    Indeterminate(DataHandle),
    /// This instance's arena has no room for the destination now.
    #[error("the arena has no room for {requested} bytes")]
    ArenaFull {
        /// The bytes asked for.
        requested: u64,
    },
    /// The destination cannot take this read. Refused before any call.
    #[error("the destination cannot take {handle}: {reason}")]
    Destination {
        /// The handle read.
        handle: DataHandle,
        /// Why the destination was refused.
        reason: &'static str,
    },
    /// The read did not finish inside its [`timeout`](crate::Get::timeout).
    #[error("the read of {0} timed out")]
    TimedOut(DataHandle),
    /// A call to the owner failed, or the owner answered what no conforming
    /// owner sends.
    #[error("reading {handle}: {cause:#}")]
    Transport {
        /// The handle read.
        handle: DataHandle,
        /// What failed.
        #[source]
        cause: anyhow::Error,
    },
}

impl ReadError {
    pub(crate) fn transport(handle: DataHandle, cause: impl Into<anyhow::Error>) -> Self {
        Self::Transport {
            handle,
            cause: cause.into(),
        }
    }
}

/// Whether `error` says that this node no longer has a call's peer on the
/// transport the call named. That route can carry nothing more, and a frame
/// with no payload bytes may leave it.
pub(crate) fn route_lost(error: &anyhow::Error) -> bool {
    matches!(
        error.downcast_ref::<crate::transports::choice::TransportChoiceError>(),
        Some(crate::transports::choice::TransportChoiceError::NotServedByPeer { .. })
    )
}

/// The transport route pinned once at the start of a remote transfer.
#[derive(Clone, Copy, Debug)]
pub(crate) struct TransferRoute {
    /// The route every call of the transfer takes first.
    pub(crate) route: TransportRoute,
    /// The caller named the transport, rather than taking the owner's
    /// primary. The owner then replies on the transport a call arrived on.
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

impl Destination {
    /// A failure before the read made its buffer, which gives a writer back.
    pub(crate) fn refuse(self, error: ReadError) -> ReadFailure {
        #[cfg(all(target_os = "linux", feature = "ucx"))]
        if let Self::Writer(writer) = self {
            return ReadFailure {
                error,
                writer: Some(writer),
            };
        }
        error.into()
    }
}

/// A read's bytes, in the destination it asked for.
#[derive(Debug)]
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

    /// The buffer of a read into [`Destination::Arena`].
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    pub(crate) fn into_arena(self) -> Option<PinnedBuf> {
        match self {
            Self::Arena(buf) => Some(buf),
            Self::Heap(_) | Self::Writer(_) => None,
        }
    }

    /// The writer of a read into [`Destination::Writer`].
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    pub(crate) fn into_writer(self) -> Option<PinnedWriter> {
        match self {
            Self::Writer(writer) => Some(writer),
            Self::Heap(_) | Self::Arena(_) => None,
        }
    }
}

/// A failed read, and the caller's writer, which comes back once no
/// transfer can write it.
#[derive(Debug)]
pub(crate) struct ReadFailure {
    pub(crate) error: ReadError,
    #[cfg(all(target_os = "linux", feature = "ucx"))]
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
///
/// It also keeps the destination until the attach is granted. A caller
/// that leaves before then takes it back, and no transfer writes it.
struct Decision {
    state: AtomicU8,
    buffer: parking_lot::Mutex<Option<Buffer>>,
}

impl Decision {
    fn holding(buffer: Buffer) -> Self {
        Self {
            state: AtomicU8::new(RUNNING),
            buffer: parking_lot::Mutex::new(Some(buffer)),
        }
    }

    /// The caller leaves. False when the done was submitted first.
    fn leave(&self) -> bool {
        self.state
            .compare_exchange(RUNNING, LEFT, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }

    /// The transfer submits its done. False when the caller left first.
    fn submit(&self) -> bool {
        self.state
            .compare_exchange(RUNNING, SUBMITTED, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }

    /// Whether the caller has left.
    fn left(&self) -> bool {
        self.state.load(Ordering::Acquire) == LEFT
    }

    /// Take the destination. `None` once the other side took it.
    fn take_buffer(&self) -> Option<Buffer> {
        self.buffer.lock().take()
    }

    /// The transfer fails the read before it took the destination: its
    /// attach failed. It ends the read as a done would, so the caller waits
    /// for this failure, which holds the destination, and does not leave
    /// without it. `None` when the caller left first and takes it back.
    fn answer_failure(&self, error: ReadError) -> Option<ReadFailure> {
        self.submit().then(|| self.fail(error))
    }

    /// The transfer takes the destination after the grant. `None` once the
    /// caller left: it takes the destination back. The state is read under
    /// the destination's lock, so a caller that left first always finds it.
    fn take_for_transfer(&self) -> Option<Buffer> {
        let mut buffer = self.buffer.lock();
        if self.left() {
            return None;
        }
        buffer.take()
    }

    /// A failure with the destination, if it is still here.
    fn fail(&self, error: ReadError) -> ReadFailure {
        match self.take_buffer() {
            Some(buffer) => buffer.fail(error),
            None => error.into(),
        }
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
    dest: Prepared,
) -> Result<ReadOutput, ReadFailure> {
    let handle = spec.handle;
    if handle.len() > spec.max_len {
        return Err(dest.refuse(ReadError::TooLarge {
            handle,
            len: handle.len(),
            limit: spec.max_len,
        }));
    }
    let Prepared(buffer) = dest;
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    let (offer, rdma) = segments::RdmaReader::for_read(manager, &spec, &buffer);
    #[cfg(not(all(target_os = "linux", feature = "ucx")))]
    let offer = None;
    let (client, runtime) = match (manager.client(), manager.runtime()) {
        (Ok(client), Ok(runtime)) => (client, runtime),
        (Err(e), _) | (_, Err(e)) => return Err(buffer.fail(ReadError::transport(handle, e))),
    };
    let deadline = spec.timeout.and_then(|t| Instant::now().checked_add(t));
    let decision = Arc::new(Decision::holding(buffer));
    let _leave = LeaveOnDrop(Arc::clone(&decision));
    let (reply, mut answer) = oneshot::channel();
    let transfer = Transfer {
        client,
        headers: transfer_headers(spec.route.named),
        spec,
        deadline,
        decision: Arc::clone(&decision),
        offer,
        #[cfg(all(target_os = "linux", feature = "ucx"))]
        rdma,
        renewer: Arc::clone(manager.renewer()),
        renewal: None,
        #[cfg(test)]
        attach_delay: manager.attach_delay(),
    };
    runtime.spawn(transfer.run(reply));
    let answered = match deadline {
        Some(at) => match tokio::time::timeout_at(at, &mut answer).await {
            Ok(answered) => answered,
            // No done is submitted yet. The transfer abandons its attach,
            // and a destination it has not taken comes back unwritten.
            Err(_) if decision.leave() => return Err(decision.fail(ReadError::TimedOut(handle))),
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

/// A destination cut or checked by [`prepare`].
pub(crate) struct Prepared(Buffer);

impl Prepared {
    /// A heap destination. It has nothing to check.
    pub(crate) fn heap() -> Self {
        Self(Buffer::Heap(BytesMut::new()))
    }

    /// A failure before the transfer, which gives a writer back.
    pub(crate) fn refuse(self, error: ReadError) -> ReadFailure {
        self.0.fail(error)
    }
}

/// Cut or check `dest` before the lookup of the owner, which can ask
/// discovery: a destination that cannot take the bytes needs no call.
pub(crate) fn prepare(
    manager: &RendezvousManager,
    handle: DataHandle,
    dest: Destination,
) -> Result<Prepared, ReadFailure> {
    match dest {
        Destination::Heap => {
            let _ = (manager, handle);
            Ok(Prepared::heap())
        }
        #[cfg(all(target_os = "linux", feature = "ucx"))]
        Destination::Arena => Ok(Prepared(Buffer::Pinned {
            buf: alloc_arena(manager, handle)?,
            writer: false,
        })),
        #[cfg(all(target_os = "linux", feature = "ucx"))]
        Destination::Writer(writer) => match writer_refusal(manager, handle, &writer) {
            Some(reason) => Err(ReadFailure {
                error: ReadError::Destination { handle, reason },
                writer: Some(writer),
            }),
            None => Ok(Prepared(Buffer::Pinned {
                buf: writer.into_inner(),
                writer: true,
            })),
        },
    }
}

/// A buffer for the bytes of `handle`, cut from this instance's arena.
#[cfg(all(target_os = "linux", feature = "ucx"))]
pub(crate) fn alloc_arena(
    manager: &RendezvousManager,
    handle: DataHandle,
) -> Result<PinnedBuf, ReadError> {
    use crate::rendezvous::rdma::RdmaError;
    let no_arena = ReadError::Destination {
        handle,
        reason: "this instance has no arena",
    };
    let ctx = manager.data_store().rdma().ok_or(no_arena)?;
    let len = usize::try_from(handle.len()).map_err(|_| ReadError::ArenaFull {
        requested: handle.len(),
    })?;
    ctx.registry.alloc_pinned(len).map_err(|e| match e {
        RdmaError::ArenaFull { requested, .. } => ReadError::ArenaFull { requested },
        RdmaError::NotConfigured => ReadError::Destination {
            handle,
            reason: "this instance has no arena",
        },
        RdmaError::OutOfRange => ReadError::Destination {
            handle,
            reason: "an arena buffer cannot be empty",
        },
        e => ReadError::transport(handle, e),
    })
}

/// Why `writer` cannot take the bytes of `handle`, or `None` when it can.
#[cfg(all(target_os = "linux", feature = "ucx"))]
pub(crate) fn writer_refusal(
    manager: &RendezvousManager,
    handle: DataHandle,
    writer: &PinnedWriter,
) -> Option<&'static str> {
    // Region ids are numbered per instance, so a GET into another
    // instance's buffer would land in a buffer of this one.
    if !manager
        .data_store()
        .rdma()
        .is_some_and(|ctx| ctx.registry.owns_buf(writer.buf()))
    {
        Some("the writer is not from this instance's arena")
    } else if (writer.len() as u64) < handle.len() {
        Some("the writer is shorter than the handle")
    } else {
        None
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

    /// A failure after the read wrote the buffer. A writer comes back with
    /// its first `len` bytes set to zero: they can hold bytes the owner did
    /// not confirm, or part of the payload.
    async fn fail_written(self, error: ReadError, len: u64) -> ReadFailure {
        #[cfg(all(target_os = "linux", feature = "ucx"))]
        if let Self::Pinned {
            mut buf,
            writer: true,
        } = self
        {
            let end = usize::try_from(len).map_or(buf.len(), |len| len.min(buf.len()));
            // A pass over the whole range, so a large writer does not hold a
            // runtime thread.
            return match tokio::task::spawn_blocking(move || {
                buf[..end].fill(0);
                buf
            })
            .await
            {
                Ok(buf) => ReadFailure {
                    error,
                    writer: Some(PinnedWriter::new(buf)),
                },
                // The task dropped the buffer, which frees it.
                Err(_) => error.into(),
            };
        }
        #[cfg(not(all(target_os = "linux", feature = "ucx")))]
        let _ = len;
        self.fail(error)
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
    /// How long to wait before the attach. See
    /// [`RendezvousManager::set_attach_delay`].
    #[cfg(test)]
    attach_delay: Duration,
}

type Reply = oneshot::Sender<Result<ReadOutput, ReadFailure>>;

impl Transfer {
    async fn run(mut self, reply: Reply) {
        let handle = self.spec.handle;
        let grant = match self.attach().await {
            Ok(grant) => grant,
            Err(error) => {
                if let Some(failure) = self.decision.answer_failure(error) {
                    let _ = reply.send(Err(failure));
                }
                return;
            }
        };
        // A caller that left before the grant took its destination back.
        let Some(buffer) = self.decision.take_for_transfer() else {
            self.end(&grant, ReadOutcome::Abandoned, None, false).await;
            return;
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
            // A pull that failed at the read's limit leaves no time for the
            // done's verdict. The caller hears `TimedOut` first, then the done
            // ends the attach on the owner's time.
            chunks::Stop::Failed(_) if self.out_of_time() => {
                let error = ReadError::TimedOut(handle);
                let _ = reply.send(Err(buffer.fail_written(error, handle.len()).await));
                self.end(grant, ReadOutcome::Abandoned, None, false).await;
            }
            chunks::Stop::Failed(cause) => {
                let error = match self.end(grant, ReadOutcome::Abandoned, None, true).await {
                    Some(Verdict::Alive) | None => self.call_failed(cause),
                    Some(Verdict::Ended | Verdict::Unknown) => ReadError::AttachLapsed(handle),
                };
                let _ = reply.send(Err(buffer.fail_written(error, handle.len()).await));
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
        #[cfg(test)]
        if !self.attach_delay.is_zero() {
            tokio::time::sleep(self.attach_delay).await;
        }
        let handle = self.spec.handle;
        let request = RvAttachRequest {
            handle,
            rdma: self.offer.clone(),
            #[cfg(all(target_os = "linux", feature = "ucx"))]
            cached_arena: self.rdma.as_ref().and_then(|rdma| rdma.cached()),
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
            // Not `NotFound`: the anchor lives on, so a take keeps its
            // reference.
            Ok(Err(Refusal::ShuttingDown)) => Err(ReadError::transport(
                handle,
                anyhow::anyhow!("the owner is shutting down and admits no new read"),
            )),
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
        let window = Duration::from_millis(grant.receipt_window_ms);
        for retry in [false, true] {
            let left = deadline.saturating_duration_since(Instant::now());
            // The first attempt leaves half for the retry, and ends inside
            // the receipt window, so the retry finds the owner's verdict.
            // It always goes: when the read's limit has passed, it gets
            // `MIN_FIRST_DONE`, so the owner still ends the attach.
            let timeout = match (retry, (window / 2).max(MIN_FIRST_DONE).min(left / 2)) {
                (true, _) => left,
                (false, first) if first.is_zero() => MIN_FIRST_DONE,
                (false, first) => first,
            };
            if timeout.is_zero() {
                break;
            }
            match self
                .call_control::<Answer<Verdict>>(DONE, &request, timeout)
                .await
            {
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
        self.call_on(handler, payload, timeout, true).await
    }

    /// [`call`](Self::call) for a frame with no payload bytes. When this
    /// node no longer has the owner on the read's route, the frame goes once
    /// more with no route, to the owner's primary. A lost route can never
    /// carry it, and the bytes of the read do not depend on its route.
    async fn call_control<R>(
        &self,
        handler: &str,
        payload: &impl Serialize,
        timeout: Duration,
    ) -> anyhow::Result<R>
    where
        R: DeserializeOwned + Send + 'static,
    {
        match self.call_on(handler, payload, timeout, true).await {
            Err(e) if route_lost(&e) => {
                tracing::debug!(
                    handle = %self.spec.handle,
                    handler,
                    error = %e,
                    "rendezvous: the read's route is lost; sending the call with no route"
                );
                self.call_on(handler, payload, timeout, false).await
            }
            other => other,
        }
    }

    async fn call_on<R>(
        &self,
        handler: &str,
        payload: &impl Serialize,
        timeout: Duration,
        routed: bool,
    ) -> anyhow::Result<R>
    where
        R: DeserializeOwned + Send + 'static,
    {
        let mut call = TypedUnaryBuilder::<R>::new_unchecked(Arc::clone(&self.client), handler)
            .payload(payload)?
            .worker(self.spec.handle.owner().worker_id())
            .timeout(timeout);
        // A call with no route is not strict: no named route is left to
        // keep its reply on.
        if routed {
            call = call.route(self.spec.route.route);
            if let Some(headers) = &self.headers {
                call = call.headers(headers.clone());
            }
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

    /// Whether the read's limit has passed.
    fn out_of_time(&self) -> bool {
        self.deadline.is_some_and(|at| Instant::now() >= at)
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
