// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! The reads of the public API: [`Velo::get`](crate::Velo::get) and
//! [`Velo::take`](crate::Velo::take).
//!
//! Each builds one read of a handle, and a terminal method runs it. A
//! handle this instance staged is read here with no call: a heap payload is
//! shared into `bytes`, and every other read copies once. A remote handle
//! is read with the hold reader. A take then gives up its reference, a
//! remote one only once its owner confirmed the read.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use tokio::time::Instant;

use crate::rendezvous::RendezvousManager;
use crate::rendezvous::anchor::OwnedHandle;
use crate::rendezvous::handle::{DataHandle, HandleRefusal};
use crate::rendezvous::reader::{self, Destination, ReadError, ReadFailure, ReadOutput, ReadSpec};
use crate::rendezvous::store::holds::HoldId;

#[cfg(all(target_os = "linux", feature = "ucx"))]
use crate::rendezvous::rdma::PinnedBuf;
#[cfg(all(target_os = "linux", feature = "ucx"))]
use crate::rendezvous::write::PinnedWriter;

/// The options of one read.
#[derive(Clone, Debug, Default)]
struct Options {
    timeout: Option<Duration>,
    max_len: Option<u64>,
    transport: Option<String>,
}

/// A read of a staged payload that holds no reference of its own.
///
/// Built by [`Velo::get`](crate::Velo::get). Set its options, then run it
/// with [`bytes`](Self::bytes), [`pinned`](Self::pinned) or
/// [`write_into`](Self::write_into). While it runs, the read holds the
/// payload with an attach, which velo renews. It needs the payload staged
/// when it starts: held by its owner, or by a reference.
///
/// ```no_run
/// # async fn example(velo: velo::Velo, handle: velo::DataHandle) -> anyhow::Result<()> {
/// let bytes = velo
///     .get(handle)
///     .timeout(std::time::Duration::from_secs(5))
///     .bytes()
///     .await?;
/// # Ok(())
/// # }
/// ```
#[must_use = "a read does nothing until `bytes`, `pinned` or `write_into` runs it"]
pub struct Get {
    manager: Arc<RendezvousManager>,
    handle: DataHandle,
    options: Options,
}

/// A read of a staged payload that gives up a handed-off reference once its
/// bytes are confirmed.
///
/// A read by chunks returns its bytes before the owner drops the
/// reference, and the owner drops it after.
///
/// Built by [`Velo::take`](crate::Velo::take), with the options and the
/// terminal methods of [`Get`]. When the read fails, the reference comes
/// back in [`TakeError::owned`], so the caller can try again or
/// [`release`](crate::Velo::release) it. A take that is dropped before it
/// ends gives nothing back, and can leave the reference at the owner until
/// its deadline.
///
/// ```no_run
/// # async fn example(velo: velo::Velo, owned: velo::OwnedHandle) -> anyhow::Result<()> {
/// let bytes = velo.take(owned).bytes().await?;
/// # Ok(())
/// # }
/// ```
#[must_use = "a take does nothing until `bytes`, `pinned` or `write_into` runs it"]
pub struct Take {
    manager: Arc<RendezvousManager>,
    owned: OwnedHandle,
    options: Options,
}

impl Get {
    pub(crate) fn new(manager: Arc<RendezvousManager>, handle: DataHandle) -> Self {
        Self {
            manager,
            handle,
            options: Options::default(),
        }
    }

    /// End the read after `bound` with [`ReadError::TimedOut`]. Without a
    /// bound, each call to the owner still ends after 30 s. A read of this
    /// instance's own payload checks the bound once, before its copy.
    pub fn timeout(mut self, bound: Duration) -> Self {
        self.options.timeout = Some(bound);
        self
    }

    /// Refuse a handle longer than `max` bytes with
    /// [`ReadError::TooLarge`], before any call to its owner.
    pub fn max_len(mut self, max: u64) -> Self {
        self.options.max_len = Some(max);
        self
    }

    /// Make every call of the read on the transport `key`. The bytes never
    /// leave it, and the read fails when the owner cannot be reached on it.
    /// Without it, the read takes the owner's primary transport when it
    /// starts, and keeps it.
    pub fn transport(mut self, key: impl Into<String>) -> Self {
        self.options.transport = Some(key.into());
        self
    }

    /// Read the bytes into a new `Bytes`.
    ///
    /// # Errors
    ///
    /// See [`ReadError`].
    pub async fn bytes(self) -> Result<Bytes, ReadError> {
        let output = run(
            &self.manager,
            self.handle,
            None,
            &self.options,
            Destination::Heap,
        )
        .await
        .map_err(|failure| failure.error)?;
        heap(self.handle, output)
    }

    /// Read the bytes into a new buffer cut from this instance's RDMA arena.
    /// Where the owner's bytes are in its arena, this instance's NIC reads
    /// them into the buffer, and nothing copies them.
    ///
    /// Dropping the buffer gives its space back to the arena.
    ///
    /// # Errors
    ///
    /// [`ReadError::ArenaFull`] when the arena has no room, and
    /// [`ReadError::Destination`] when this instance has no arena, both
    /// before any call. Otherwise see [`ReadError`].
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    pub async fn pinned(self) -> Result<PinnedBuf, ReadError> {
        let output = run(
            &self.manager,
            self.handle,
            None,
            &self.options,
            Destination::Arena,
        )
        .await
        .map_err(|failure| failure.error)?;
        arena(self.handle, output)
    }

    /// Read the bytes into the front of `writer`, and give it back.
    ///
    /// # Errors
    ///
    /// The writer comes back in [`WriteIntoError::writer`] once no transfer
    /// can write it. If the read wrote it, its first `handle.len()` bytes
    /// come back set to zero. A writer from another instance, or one shorter
    /// than the handle, is refused with [`ReadError::Destination`] before
    /// any call.
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    pub async fn write_into(self, writer: PinnedWriter) -> Result<PinnedWriter, WriteIntoError> {
        let dest = Destination::Writer(writer);
        match run(&self.manager, self.handle, None, &self.options, dest).await {
            Ok(output) => written(self.handle, output).map_err(|error| WriteIntoError {
                error,
                writer: None,
            }),
            Err(failure) => Err(WriteIntoError {
                error: failure.error,
                writer: failure.writer,
            }),
        }
    }
}

impl Take {
    pub(crate) fn new(manager: Arc<RendezvousManager>, owned: OwnedHandle) -> Self {
        Self {
            manager,
            owned,
            options: Options::default(),
        }
    }

    /// As [`Get::timeout`].
    pub fn timeout(mut self, bound: Duration) -> Self {
        self.options.timeout = Some(bound);
        self
    }

    /// As [`Get::max_len`].
    pub fn max_len(mut self, max: u64) -> Self {
        self.options.max_len = Some(max);
        self
    }

    /// As [`Get::transport`].
    pub fn transport(mut self, key: impl Into<String>) -> Self {
        self.options.transport = Some(key.into());
        self
    }

    /// As [`Get::bytes`], and the reference goes.
    ///
    /// # Errors
    ///
    /// See [`TakeError`].
    pub async fn bytes(self) -> Result<Bytes, TakeError> {
        let (handle, result) = self.run(Destination::Heap).await;
        result.and_then(|(output, _spent)| heap(handle, output).map_err(TakeError::after))
    }

    /// As [`Get::pinned`], and the reference goes.
    ///
    /// # Errors
    ///
    /// See [`TakeError`].
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    pub async fn pinned(self) -> Result<PinnedBuf, TakeError> {
        let (handle, result) = self.run(Destination::Arena).await;
        result.and_then(|(output, _spent)| arena(handle, output).map_err(TakeError::after))
    }

    /// As [`Get::write_into`], and the reference goes.
    ///
    /// # Errors
    ///
    /// See [`TakeError`]. The writer comes back in [`TakeError::writer`]
    /// once no transfer can write it, as for [`Get::write_into`].
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    pub async fn write_into(self, writer: PinnedWriter) -> Result<PinnedWriter, TakeError> {
        let (handle, result) = self.run(Destination::Writer(writer)).await;
        result.and_then(|(output, _spent)| written(handle, output).map_err(TakeError::after))
    }

    /// Run the take. On success the reference is gone, and `owned` names
    /// only what it was.
    async fn run(
        self,
        dest: Destination,
    ) -> (DataHandle, Result<(ReadOutput, OwnedHandle), TakeError>) {
        let Self {
            manager,
            owned,
            options,
        } = self;
        let handle = owned.handle();
        let result = match run(&manager, handle, Some(owned.ref_id()), &options, dest).await {
            Ok(output) => Ok((output, owned)),
            Err(failure) => Err(TakeError::from_failure(failure, owned)),
        };
        (handle, result)
    }
}

impl fmt::Debug for Get {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Get")
            .field("handle", &self.handle)
            .field("options", &self.options)
            .finish()
    }
}

impl fmt::Debug for Take {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Take")
            .field("owned", &self.owned)
            .field("options", &self.options)
            .finish()
    }
}

/// Why a [`Take`] failed, and what it gives back.
#[derive(Debug)]
#[non_exhaustive]
pub struct TakeError {
    /// Why the read failed.
    pub error: ReadError,
    /// The reference, after every error but [`ReadError::NotMine`] and
    /// [`ReadError::NotFound`], where it is gone. After
    /// [`ReadError::Indeterminate`] the owner may have dropped it already.
    pub owned: Option<OwnedHandle>,
    /// The writer of [`Take::write_into`], once no transfer can write it.
    /// If the read wrote it, its first bytes, as many as the handle is long,
    /// are set to zero.
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    pub writer: Option<PinnedWriter>,
}

impl TakeError {
    fn from_failure(failure: ReadFailure, owned: OwnedHandle) -> Self {
        let owned = match failure.error {
            ReadError::NotMine { .. } | ReadError::NotFound(_) => None,
            _ => Some(owned),
        };
        Self {
            error: failure.error,
            owned,
            #[cfg(all(target_os = "linux", feature = "ucx"))]
            writer: failure.writer,
        }
    }

    /// A failure after the read succeeded and the reference went.
    fn after(error: ReadError) -> Self {
        Self {
            error,
            owned: None,
            #[cfg(all(target_os = "linux", feature = "ucx"))]
            writer: None,
        }
    }
}

impl fmt::Display for TakeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.error, f)
    }
}

impl std::error::Error for TakeError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        std::error::Error::source(&self.error)
    }
}

/// Why [`Get::write_into`] failed, and the writer.
#[cfg(all(target_os = "linux", feature = "ucx"))]
#[derive(Debug)]
#[non_exhaustive]
pub struct WriteIntoError {
    /// Why the read failed.
    pub error: ReadError,
    /// The writer, once no transfer can write it. `None` when the read
    /// timed out after the owner granted its attach: the read frees the
    /// writer once no GET writes it. If the read wrote it, its first bytes,
    /// as many as the handle is long, are set to zero.
    pub writer: Option<PinnedWriter>,
}

#[cfg(all(target_os = "linux", feature = "ucx"))]
impl fmt::Display for WriteIntoError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.error, f)
    }
}

#[cfg(all(target_os = "linux", feature = "ucx"))]
impl std::error::Error for WriteIntoError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        std::error::Error::source(&self.error)
    }
}

/// Read `handle` into `dest`, here or at its owner. `drop_ref` is the
/// reference a take gives up.
async fn run(
    manager: &RendezvousManager,
    handle: DataHandle,
    drop_ref: Option<HoldId>,
    options: &Options,
    dest: Destination,
) -> Result<ReadOutput, ReadFailure> {
    let started = std::time::Instant::now();
    let max_len = options.max_len.unwrap_or(u64::MAX);
    let result = if handle.len() > max_len {
        Err(dest.refuse(ReadError::TooLarge {
            handle,
            len: handle.len(),
            limit: max_len,
        }))
    } else if manager.is_local(&handle) {
        // A remote read with no time left times out and keeps the
        // reference. A local one does the same, before it drops it.
        let spent = options
            .timeout
            .is_some_and(|bound| started.elapsed() >= bound);
        if spent {
            Err(dest.refuse(ReadError::TimedOut(handle)))
        } else {
            read_local(manager, handle, drop_ref, dest)
        }
    } else {
        read_remote(manager, handle, drop_ref, options, max_len, dest).await
    };
    let read = result
        .is_ok()
        .then(|| usize::try_from(handle.len()).unwrap_or(usize::MAX));
    manager.record_get(started, read);
    result
}

/// Read a handle this instance staged. No attach: the view holds the body
/// through the copy, and the anchor cannot free it under the view.
fn read_local(
    manager: &RendezvousManager,
    handle: DataHandle,
    drop_ref: Option<HoldId>,
    dest: Destination,
) -> Result<ReadOutput, ReadFailure> {
    let view = match manager.store.view_anchor(&handle) {
        Ok(view) => view,
        Err(refusal) => return Err(dest.refuse(refused(handle, refusal))),
    };
    let output = match dest {
        Destination::Heap => match view.body.to_bytes() {
            Some(bytes) => ReadOutput::Heap(bytes),
            None => return Err(unreadable(handle).into()),
        },
        #[cfg(all(target_os = "linux", feature = "ucx"))]
        Destination::Arena => {
            let mut buf = reader::alloc_arena(manager, handle)?;
            if !view.body.copy_into(&mut buf) {
                return Err(unreadable(handle).into());
            }
            ReadOutput::Arena(buf)
        }
        #[cfg(all(target_os = "linux", feature = "ucx"))]
        Destination::Writer(writer) => {
            if let Some(reason) = reader::writer_refusal(manager, handle, &writer) {
                return Err(ReadFailure {
                    error: ReadError::Destination { handle, reason },
                    writer: Some(writer),
                });
            }
            let mut buf = writer.into_inner();
            if !view.body.copy_into(&mut buf) {
                return Err(ReadFailure {
                    error: unreadable(handle),
                    writer: Some(PinnedWriter::new(buf)),
                });
            }
            ReadOutput::Writer(PinnedWriter::new(buf))
        }
    };
    if let Some(ref_id) = drop_ref {
        // The handle is this instance's, so the store cannot refuse it.
        let _ = manager.store.drop_ref(&handle, ref_id);
    }
    Ok(output)
}

/// Read a handle another instance staged, under one deadline from the
/// route lookup on.
async fn read_remote(
    manager: &RendezvousManager,
    handle: DataHandle,
    drop_ref: Option<HoldId>,
    options: &Options,
    max_len: u64,
    dest: Destination,
) -> Result<ReadOutput, ReadFailure> {
    // A destination that cannot take the bytes is refused before the
    // lookup, which can ask discovery.
    let dest = reader::prepare(manager, handle, dest)?;
    let deadline = options.timeout.and_then(|t| Instant::now().checked_add(t));
    let lookup = manager.transfer_route(handle.owner().worker_id(), options.transport.as_deref());
    let route = match deadline {
        Some(at) => match tokio::time::timeout_at(at, lookup).await {
            Ok(route) => route,
            Err(_) => return Err(dest.refuse(ReadError::TimedOut(handle))),
        },
        None => lookup.await,
    };
    let route = match route {
        Ok(route) => route,
        Err(e) => return Err(dest.refuse(ReadError::transport(handle, e))),
    };
    let timeout = match deadline {
        Some(at) => {
            let left = at.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(dest.refuse(ReadError::TimedOut(handle)));
            }
            Some(left)
        }
        None => None,
    };
    let spec = ReadSpec {
        handle,
        drop_ref,
        route,
        timeout,
        max_len,
        fetches_message: false,
    };
    reader::read(manager, spec, dest).await
}

fn refused(handle: DataHandle, refusal: HandleRefusal) -> ReadError {
    match refusal {
        HandleRefusal::NotMine { this, .. } => ReadError::NotMine {
            handle,
            answered: this,
        },
        HandleRefusal::NotFound { .. } => ReadError::NotFound(handle),
        refusal @ HandleRefusal::ShuttingDown { .. } => ReadError::transport(handle, refusal),
    }
}

fn unreadable(handle: DataHandle) -> ReadError {
    ReadError::transport(
        handle,
        anyhow::anyhow!("the staged bytes of {handle} could not be read"),
    )
}

fn heap(handle: DataHandle, output: ReadOutput) -> Result<Bytes, ReadError> {
    output.into_heap().ok_or_else(|| wrong_output(handle))
}

#[cfg(all(target_os = "linux", feature = "ucx"))]
fn arena(handle: DataHandle, output: ReadOutput) -> Result<PinnedBuf, ReadError> {
    output.into_arena().ok_or_else(|| wrong_output(handle))
}

#[cfg(all(target_os = "linux", feature = "ucx"))]
fn written(handle: DataHandle, output: ReadOutput) -> Result<PinnedWriter, ReadError> {
    output.into_writer().ok_or_else(|| wrong_output(handle))
}

/// A read answered with another destination than it asked for. The reader
/// never does this.
fn wrong_output(handle: DataHandle) -> ReadError {
    ReadError::transport(
        handle,
        anyhow::anyhow!("the read of {handle} returned another destination"),
    )
}
