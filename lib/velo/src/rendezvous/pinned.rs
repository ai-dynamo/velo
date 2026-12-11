// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Anchor bodies a peer can read with an RDMA GET.
//!
//! A [`PinnedSlot`] holds a [`PinnedBuf`] cut from the arena and the remote
//! description of where those bytes are. The buffer keeps the range reserved.
//! The description keeps nothing alive: it only says where the bytes are.

use bytes::Bytes;

use super::descriptor::DescriptorBackend;
use super::protocol::{ArenaMeta, MemType};
use super::rdma::PinnedBuf;
#[cfg(test)]
use super::store::StageMode;

/// Where some staged bytes are in this process, and which provider
/// registered them.
#[derive(Clone, Debug)]
pub(crate) struct PinnedRemote {
    /// The provider that registered the arena.
    pub backend: DescriptorBackend,
    /// Absolute address of the first staged byte in this process.
    pub addr: u64,
    /// Length of the staged range.
    pub len: u64,
    /// Generation of the registration behind `addr`.
    pub generation: u64,
}

/// Staged data that lives in the registered arena.
pub(crate) struct PinnedSlot {
    buf: PinnedBuf,
    remote: PinnedRemote,
}

impl PinnedSlot {
    /// Stage into arena memory the caller has already filled.
    pub(crate) fn from_pool(buf: PinnedBuf, backend: DescriptorBackend) -> Self {
        let r = buf.remote();
        Self {
            remote: PinnedRemote {
                backend,
                addr: r.addr,
                len: r.len,
                generation: r.generation,
            },
            buf,
        }
    }

    /// Staged length in bytes.
    pub(crate) fn len(&self) -> u64 {
        self.remote.len
    }

    /// Which backend serves this anchor, for matching a reader's offer.
    pub(crate) fn backend(&self) -> DescriptorBackend {
        self.remote.backend
    }

    /// Where the staged bytes start in the arena.
    pub(crate) fn arena_offset(&self) -> u64 {
        self.buf.arena_offset()
    }

    /// The arena's metadata, for a reader that holds none for this owner.
    pub(crate) fn arena_meta(&self) -> ArenaMeta {
        meta_of(self.buf.arena_region())
    }

    /// Copy `len` staged bytes starting at `offset` into fresh memory, or
    /// `None` if the range falls outside the slot.
    ///
    /// The copy is velo's own buffer, so the caller may hold it with no tie to
    /// the arena.
    pub(crate) fn read_at(&self, offset: u64, len: usize) -> Option<Bytes> {
        if len == 0 {
            return Some(Bytes::new());
        }
        let start = usize::try_from(offset).ok()?;
        let stop = start.checked_add(len)?;
        self.buf.get(start..stop).map(Bytes::copy_from_slice)
    }

    /// Copy the whole staged range out, for a local `get`.
    pub(crate) fn to_bytes(&self) -> Option<Bytes> {
        self.read_at(0, usize::try_from(self.remote.len).ok()?)
    }

    /// Copy the whole staged range into the front of `dest`. False, and
    /// nothing copied, when `dest` is shorter.
    pub(crate) fn copy_into(&self, dest: &mut [u8]) -> bool {
        let Ok(len) = usize::try_from(self.remote.len) else {
            return false;
        };
        match (self.buf.get(..len), dest.get_mut(..len)) {
            (Some(src), Some(dest)) => {
                dest.copy_from_slice(src);
                true
            }
            _ => false,
        }
    }

    /// Where the body is staged, for a test.
    #[cfg(test)]
    pub(crate) fn stage_mode(&self) -> StageMode {
        StageMode::Pinned
    }
}

impl std::fmt::Debug for PinnedSlot {
    /// Never prints the staged bytes: these are routinely megabytes.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PinnedSlot")
            .field("addr", &self.remote.addr)
            .field("len", &self.remote.len)
            .field("generation", &self.remote.generation)
            .finish()
    }
}

/// The metadata a reader needs to GET from `arena`.
pub(crate) fn meta_of(arena: crate::rendezvous::rdma::arena::ArenaRegion) -> ArenaMeta {
    ArenaMeta {
        base: arena.base,
        len: arena.len,
        packed_key: arena.packed_key,
        mem_type: MemType::Dram,
        device_id: 0,
    }
}
