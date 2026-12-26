// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! [`PinnedWriter`], a destination a peer's NIC can write into directly.

/// A buffer cut from this instance's RDMA arena, for a read to land its
/// bytes in with no copy: [`Get::write_into`](crate::Get::write_into) and
/// [`Take::write_into`](crate::Take::write_into).
///
/// Obtained from [`Velo::alloc_pinned_writer`](crate::Velo::alloc_pinned_writer).
/// Only the instance that cut it can read into it. Another instance refuses
/// it before any call, because region ids are numbered per instance.
///
/// Holding one holds arena space. Drop it, or take the buffer with
/// [`into_inner`](Self::into_inner), once the bytes have been used.
///
/// # A dropped read keeps it until its GETs end
///
/// UCX cannot recall a posted GET. A read whose future is dropped while a
/// GET writes the writer keeps the writer until every GET has let go of
/// it, and then frees it.
pub struct PinnedWriter {
    buf: super::rdma::PinnedBuf,
}

impl PinnedWriter {
    pub(crate) fn new(buf: super::rdma::PinnedBuf) -> Self {
        Self { buf }
    }

    /// The arena buffer.
    pub(crate) fn buf(&self) -> &super::rdma::PinnedBuf {
        &self.buf
    }

    /// Length of the destination in bytes.
    pub fn len(&self) -> usize {
        self.buf.len()
    }

    /// Whether the destination is empty. Never true: the arena refuses
    /// zero-length allocations.
    pub fn is_empty(&self) -> bool {
        self.buf.is_empty()
    }

    /// The bytes, as a slice.
    pub fn as_slice(&self) -> &[u8] {
        &self.buf
    }

    /// Take the underlying registered buffer.
    pub fn into_inner(self) -> super::rdma::PinnedBuf {
        self.buf
    }
}

impl std::ops::Deref for PinnedWriter {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        &self.buf
    }
}

impl std::fmt::Debug for PinnedWriter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PinnedWriter")
            .field("buf", &self.buf)
            .finish()
    }
}
