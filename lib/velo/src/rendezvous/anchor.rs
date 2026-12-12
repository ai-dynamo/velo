// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! The owner's side of rendezvous: anchors, and the references handed off
//! from them.
//!
//! A [`DataAnchor`] stages bytes on this instance and holds the owner's
//! reference to them. Its [`handle`](DataAnchor::handle) names the bytes to
//! a reader. [`hand_off`](DataAnchor::hand_off) gives out one more
//! reference, with a deadline, as an [`OwnedHandle`]. The bytes stay while
//! any reference or read holds them.

use std::fmt;
use std::ops::{Deref, DerefMut};
use std::sync::Arc;
use std::time::Duration;

use bytes::BytesMut;

use super::handle::{DataHandle, ParseHandleError, owned_text, parse_owned_text};
use super::store::holds::{HoldId, new_hold_id};
use super::store::{DataStore, SlotBody};

/// Bytes staged on this instance for other instances to read.
///
/// Made by [`Velo::data_anchor`](crate::Velo::data_anchor) or by sealing an
/// [`AnchorBuf`]. The value is the owner's reference: dropping it drops that
/// reference, on any thread and with no runtime. The bytes stay while a
/// reference handed off with [`hand_off`](Self::hand_off), or a read, still
/// holds them.
pub struct DataAnchor {
    handle: DataHandle,
    store: Arc<DataStore>,
}

impl DataAnchor {
    pub(crate) fn new(handle: DataHandle, store: Arc<DataStore>) -> Self {
        Self { handle, store }
    }

    /// The handle that names the bytes to a reader.
    pub fn handle(&self) -> DataHandle {
        self.handle
    }

    /// The length of the bytes, in bytes.
    pub fn len(&self) -> u64 {
        self.handle.len()
    }

    /// Whether the anchor holds no bytes.
    pub fn is_empty(&self) -> bool {
        self.handle.is_empty()
    }

    /// One more reference to the bytes, which ends at `ttl` from now unless
    /// it is renewed, released or taken first. A `ttl` over a year is cut
    /// to a year.
    pub fn hand_off(&self, ttl: Duration) -> OwnedHandle {
        self.hand_off_as(ttl, false)
    }

    /// As [`hand_off`](Self::hand_off), for a transparent send. Shutdown's
    /// drain waits for this reference until a reader takes it or it lapses.
    pub(crate) fn hand_off_for_send(&self, ttl: Duration) -> OwnedHandle {
        self.hand_off_as(ttl, true)
    }

    fn hand_off_as(&self, ttl: Duration, sent: bool) -> OwnedHandle {
        let ref_id = new_hold_id();
        let added = if sent {
            self.store.add_sent_ref(&self.handle, ref_id, ttl)
        } else {
            self.store.add_ref(&self.handle, ref_id, ttl)
        };
        // The owner's reference keeps the anchor's entry, and with it a live
        // reference, while this value lives. So the add cannot be refused.
        if let Err(refusal) = added {
            tracing::error!(
                handle = %self.handle,
                %refusal,
                "rendezvous: a hand-off from a live anchor was refused"
            );
        }
        OwnedHandle::new(self.handle, ref_id)
    }
}

impl Drop for DataAnchor {
    fn drop(&mut self) {
        self.store.release_owner_hold(self.handle.id());
    }
}

impl fmt::Debug for DataAnchor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DataAnchor")
            .field("handle", &self.handle)
            .finish()
    }
}

/// A buffer to write the bytes of a new anchor into.
///
/// Made by [`Velo::data_anchor_buf`](crate::Velo::data_anchor_buf). It is
/// cut from this instance's arena when there is room, so a reader can fetch
/// the anchor with RDMA and no copy is made, and is on the heap otherwise.
/// Its bytes start unset: an arena buffer can hold what an earlier buffer
/// wrote. Write every byte. [`seal`](Self::seal) makes it an anchor, and the
/// bytes cannot change after that.
///
/// Write the bytes, then seal:
///
/// ```no_run
/// # fn demo(velo: &velo::Velo) {
/// let mut buf = velo.data_anchor_buf(4);
/// buf.copy_from_slice(b"abcd");
/// let anchor = buf.seal();
/// let handle = anchor.handle();
/// # let _ = handle;
/// # }
/// ```
///
/// The buffer is gone once sealed:
///
/// ```compile_fail,E0382
/// # fn demo(velo: &velo::Velo) {
/// let mut buf = velo.data_anchor_buf(4);
/// let anchor = buf.seal();
/// buf.copy_from_slice(b"abcd");
/// # }
/// ```
///
/// And no borrow of its bytes lives past the seal:
///
/// ```compile_fail,E0505
/// # fn demo(velo: &velo::Velo) {
/// let mut buf = velo.data_anchor_buf(4);
/// let bytes: &mut [u8] = &mut buf;
/// let anchor = buf.seal();
/// bytes[0] = 1;
/// # }
/// ```
pub struct AnchorBuf {
    body: BufBody,
    store: Arc<DataStore>,
}

enum BufBody {
    Heap(BytesMut),
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    Arena {
        buf: super::rdma::PinnedBuf,
        backend: super::descriptor::DescriptorBackend,
    },
}

impl AnchorBuf {
    pub(crate) fn heap(len: usize, store: Arc<DataStore>) -> Self {
        Self {
            body: BufBody::Heap(BytesMut::zeroed(len)),
            store,
        }
    }

    #[cfg(all(target_os = "linux", feature = "ucx"))]
    pub(crate) fn arena(
        buf: super::rdma::PinnedBuf,
        backend: super::descriptor::DescriptorBackend,
        store: Arc<DataStore>,
    ) -> Self {
        Self {
            body: BufBody::Arena { buf, backend },
            store,
        }
    }

    /// Make the buffer an anchor that this instance holds. The bytes are
    /// not copied.
    pub fn seal(self) -> DataAnchor {
        let Self { body, store } = self;
        let body = match body {
            BufBody::Heap(buf) => SlotBody::InMemory(buf.freeze()),
            #[cfg(all(target_os = "linux", feature = "ucx"))]
            BufBody::Arena { buf, backend } => {
                SlotBody::Pinned(super::pinned::PinnedSlot::from_pool(buf, backend))
            }
        };
        let handle = store.insert_anchor(body);
        DataAnchor::new(handle, store)
    }
}

impl Deref for AnchorBuf {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        match &self.body {
            BufBody::Heap(buf) => buf,
            #[cfg(all(target_os = "linux", feature = "ucx"))]
            BufBody::Arena { buf, .. } => buf,
        }
    }
}

impl DerefMut for AnchorBuf {
    fn deref_mut(&mut self) -> &mut [u8] {
        match &mut self.body {
            BufBody::Heap(buf) => buf,
            #[cfg(all(target_os = "linux", feature = "ucx"))]
            BufBody::Arena { buf, .. } => buf,
        }
    }
}

impl fmt::Debug for AnchorBuf {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AnchorBuf")
            .field("len", &self.len())
            .finish()
    }
}

/// A reference to an anchor's bytes, handed off by its owner.
///
/// It keeps the bytes until a reader takes them, its holder releases it, or
/// its deadline passes. [`Velo::renew`](crate::Velo::renew) moves the
/// deadline. Dropping it sends nothing: the deadline ends it.
///
/// It is neither `Copy` nor `Clone`, because two copies would release one
/// reference twice. It crosses to another process only as text, through
/// [`into_wire`](Self::into_wire), which consumes it.
pub struct OwnedHandle {
    handle: DataHandle,
    ref_id: HoldId,
}

impl OwnedHandle {
    pub(crate) fn new(handle: DataHandle, ref_id: HoldId) -> Self {
        Self { handle, ref_id }
    }

    /// The handle of the anchor this reference holds.
    pub fn handle(&self) -> DataHandle {
        self.handle
    }

    /// The id of the reference at its owner.
    pub(crate) fn ref_id(&self) -> HoldId {
        self.ref_id
    }

    /// The text form, for another process to read with
    /// [`from_wire`](Self::from_wire).
    pub fn into_wire(self) -> String {
        owned_text(&self.handle, self.ref_id)
    }

    /// Read the text form [`into_wire`](Self::into_wire) wrote.
    ///
    /// # Errors
    ///
    /// [`ParseHandleError::Legacy`] for a velo 0.22 handle, and
    /// [`ParseHandleError::Malformed`] for any other text, a plain
    /// [`DataHandle`] included.
    pub fn from_wire(text: &str) -> Result<Self, ParseHandleError> {
        let (handle, ref_id) = parse_owned_text(text)?;
        Ok(Self::new(handle, ref_id))
    }
}

impl fmt::Debug for OwnedHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OwnedHandle")
            .field("handle", &self.handle)
            .field("ref_id", &self.ref_id)
            .finish()
    }
}

#[cfg(test)]
mod tests;
