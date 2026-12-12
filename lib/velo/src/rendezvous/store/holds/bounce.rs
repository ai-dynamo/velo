// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! The owner's bounce buffers: the registered buffers that the chunks of a
//! heap anchor pass through, on their way to a reader's GETs.
//!
//! An attach granted a bounce place owns its buffers. So every way an
//! attach ends gives them back: a done, the sweep, the anchor's free and
//! the store's drop. A fill in flight holds its own buffer until its copy
//! ends.
//!
//! # The refill rule
//!
//! A fill writes a buffer only for a chunk past every chunk the buffer
//! took before. A fill for the chunk the buffer holds writes nothing. A
//! fill for the chunk a copy is writing waits for that copy. A fill for an
//! earlier chunk is refused. So a late fill never writes over a chunk that
//! a reader's GET may still read.
//!
//! A copy holds the buffer's lock from its start to its end, on a blocking
//! thread. No other fill can write the buffer while it runs, even when the
//! fill that started it is dropped. A copy that fails or panics leaves the
//! buffer holding no chunk, and the next fill for that chunk copies again.

use std::sync::Arc;

#[cfg(all(test, feature = "ucx"))]
use bytes::Bytes;

use super::{DataStore, HoldId};
use crate::rendezvous::handle::{DataHandle, HandleRefusal};
use crate::rendezvous::rdma::PinnedBuf;
use crate::rendezvous::store::SlotBody;

/// The bounce buffers of one attach.
pub(crate) struct OwnerBounce {
    slots: Vec<Arc<tokio::sync::Mutex<Slot>>>,
    /// The size of each chunk but the last.
    buffer_bytes: u64,
}

/// One bounce buffer, and the chunks it took.
struct Slot {
    buf: PinnedBuf,
    /// The chunk the last copy started on.
    started: Option<u32>,
    /// The chunk the buffer holds, once its copy ended.
    filled: Option<u32>,
}

impl OwnerBounce {
    /// The buffers of an attach whose chunks are `buffer_bytes` long.
    pub(crate) fn new(buffers: Vec<PinnedBuf>, buffer_bytes: u64) -> Self {
        let slots = buffers
            .into_iter()
            .map(|buf| {
                Arc::new(tokio::sync::Mutex::new(Slot {
                    buf,
                    started: None,
                    filled: None,
                }))
            })
            .collect();
        Self {
            slots,
            buffer_bytes,
        }
    }

    /// The bytes buffer `index` holds now, or `None` while a copy writes
    /// it.
    #[cfg(all(test, feature = "ucx"))]
    pub(crate) fn bytes(&self, index: usize) -> Option<Bytes> {
        let slot = self.slots.get(index)?.try_lock().ok()?;
        Some(Bytes::copy_from_slice(&slot.buf))
    }
}

/// Why the owner refused a fill.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub(crate) enum FillRefusal {
    #[error(transparent)]
    Handle(#[from] HandleRefusal),
    /// The attach has ended, or never existed here.
    #[error("rendezvous attach {attach} has ended")]
    Ended { attach: HoldId },
    /// The attach was not granted a bounce place.
    #[error("rendezvous attach {attach} has no bounce buffers")]
    NotBounce { attach: HoldId },
    /// The attach has fewer buffers.
    #[error("rendezvous attach {attach} has no bounce buffer {buffer}")]
    NoBuffer { attach: HoldId, buffer: u32 },
    /// The chunk starts at or past the anchor's end.
    #[error("chunk {index} is past the end of {handle}")]
    OutOfRange { handle: DataHandle, index: u32 },
}

/// One fill: the chunk's range, with the anchor's body and the buffer held
/// until the copy ends.
pub(crate) struct FillHold {
    body: Arc<SlotBody>,
    offset: u64,
    len: usize,
    index: u32,
    slot: Arc<tokio::sync::Mutex<Slot>>,
    #[cfg(test)]
    seams: Arc<FillSeams>,
}

impl FillHold {
    /// Copy the chunk into its buffer, under the refill rule. Returns the
    /// chunk's length once the buffer holds it.
    pub(crate) async fn fill(self) -> anyhow::Result<u64> {
        let Self {
            body,
            offset,
            len,
            index,
            slot,
            #[cfg(test)]
            seams,
        } = self;
        let mut slot = slot.lock_owned().await;
        if let Some(started) = slot.started
            && index < started
        {
            anyhow::bail!(
                "a bounce buffer that took chunk {started} cannot take chunk {index}, which \
                 comes before it"
            );
        }
        if slot.filled == Some(index) {
            return Ok(len as u64);
        }
        slot.started = Some(index);
        slot.filled = None;
        // The guard goes with the copy, so the buffer stays locked until the
        // copy ends, even if this fill is dropped.
        let copied = tokio::task::spawn_blocking(move || {
            #[cfg(test)]
            seams.before_copy(index);
            let chunk = body.read_at(offset, len)?;
            slot.buf.get_mut(..len)?.copy_from_slice(&chunk);
            slot.filled = Some(index);
            #[cfg(test)]
            seams
                .copies
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Some(())
        })
        .await;
        match copied {
            Ok(Some(())) => Ok(len as u64),
            Ok(None) => anyhow::bail!("chunk {index} does not fit its body or its buffer"),
            Err(e) => anyhow::bail!("the copy of chunk {index} failed: {e}"),
        }
    }
}

impl DataStore {
    /// Start a fill of chunk `index` into bounce buffer `buffer` of a live
    /// attach: check the attach, the buffer and the range, move the deadline
    /// out as a chunk pull does, and hold the body and the buffer for the
    /// copy. A refused fill moves no deadline.
    pub(crate) fn fill(
        &self,
        handle: &DataHandle,
        attach_id: HoldId,
        buffer: u32,
        index: u32,
    ) -> Result<FillHold, FillRefusal> {
        let ended = FillRefusal::Ended { attach: attach_id };
        let mut anchor = self.anchor_mut(handle)?.ok_or(ended)?;
        let now = self.clock.now();
        let len = anchor.len;
        let body = Arc::clone(&anchor.body);
        let attach = anchor.attaches.get_mut(&attach_id).ok_or(ended)?;
        if attach.deadline <= now {
            return Err(ended);
        }
        let bounce = attach
            .bounce
            .as_ref()
            .ok_or(FillRefusal::NotBounce { attach: attach_id })?;
        let slot =
            bounce
                .slots
                .get(buffer as usize)
                .map(Arc::clone)
                .ok_or(FillRefusal::NoBuffer {
                    attach: attach_id,
                    buffer,
                })?;
        let size = bounce.buffer_bytes;
        let offset = u64::from(index)
            .checked_mul(size)
            .filter(|&offset| offset < len)
            .ok_or(FillRefusal::OutOfRange {
                handle: *handle,
                index,
            })?;
        self.extend(attach, now);
        let chunk = size.min(len - offset);
        Ok(FillHold {
            body,
            offset,
            len: usize::try_from(chunk).unwrap_or(usize::MAX),
            index,
            slot,
            #[cfg(test)]
            seams: Arc::clone(&self.fill_seams),
        })
    }

    /// The bytes bounce buffer `buffer` of an attach holds, or `None` when
    /// the attach has no such buffer or a copy writes it now.
    #[cfg(all(test, feature = "ucx"))]
    pub(crate) fn bounce_bytes(
        &self,
        handle: &DataHandle,
        attach_id: HoldId,
        buffer: usize,
    ) -> Option<Bytes> {
        let anchor = self.anchors.get(&handle.id())?;
        anchor
            .attaches
            .get(&attach_id)?
            .bounce
            .as_ref()?
            .bytes(buffer)
    }

    /// Copies the fills made.
    #[cfg(all(test, feature = "ucx"))]
    pub(crate) fn fill_copies(&self) -> u64 {
        self.fill_seams
            .copies
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Run `hook` on the copy's thread before each fill copies, with the
    /// chunk's index. Set once.
    #[cfg(all(test, feature = "ucx"))]
    pub(crate) fn on_fill_copy(&self, hook: impl Fn(u32) + Send + Sync + 'static) {
        assert!(
            self.fill_seams.before_copy.set(Box::new(hook)).is_ok(),
            "a fill copy hook is already set"
        );
    }
}

/// What a test sees of the fills, and where it acts in them.
#[cfg(test)]
#[derive(Default)]
pub(crate) struct FillSeams {
    copies: std::sync::atomic::AtomicU64,
    before_copy: std::sync::OnceLock<Box<dyn Fn(u32) + Send + Sync>>,
}

#[cfg(test)]
impl FillSeams {
    fn before_copy(&self, index: u32) {
        if let Some(hook) = self.before_copy.get() {
            hook(index);
        }
    }
}
