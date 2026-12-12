// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! The arena metadata a reader keeps for each owner.
//!
//! An owner sends its arena's base, length and key with an attach answer
//! when the reader names no incarnation, or another one. The reader keeps
//! that metadata under the owner's worker incarnation, and uses it only for
//! an answer that names the same incarnation. A register or an unregister
//! of the owner drops its entry, so the owner is asked again. An answer is
//! kept only if the entry still holds the incarnation its attach named, so
//! an answer older than a register, or than another answer, changes nothing.

use dashmap::DashMap;
use velo_ext::{InstanceId, PeerInfo};

use crate::rendezvous::protocol::ArenaMeta;
use crate::transports::PeerTableObserver;

/// The arena metadata of an owner's worker incarnation.
struct CachedArena {
    incarnation: u64,
    meta: ArenaMeta,
}

/// One entry per owner this instance reads from.
#[derive(Default)]
pub(crate) struct ArenaCache {
    entries: DashMap<InstanceId, CachedArena>,
}

impl ArenaCache {
    /// The incarnation of `owner` this instance holds metadata for, to name
    /// in an attach.
    pub(crate) fn incarnation(&self, owner: InstanceId) -> Option<u64> {
        self.entries.get(&owner).map(|entry| entry.incarnation)
    }

    /// The metadata of `owner` under `incarnation`. None when this instance
    /// holds none, or holds another incarnation's.
    pub(crate) fn get(&self, owner: InstanceId, incarnation: u64) -> Option<ArenaMeta> {
        self.entries
            .get(&owner)
            .filter(|entry| entry.incarnation == incarnation)
            .map(|entry| entry.meta.clone())
    }

    /// Keep `meta` for `owner` under `incarnation`, in place of any other.
    #[cfg(test)]
    pub(crate) fn put(&self, owner: InstanceId, incarnation: u64, meta: ArenaMeta) {
        self.entries
            .insert(owner, CachedArena { incarnation, meta });
    }

    /// Keep `meta` for `owner` under `incarnation`, if the entry still holds
    /// `named`: the incarnation the attach named, or none. Otherwise a
    /// register, an unregister, or another answer changed the entry after
    /// the attach left, and this answer is older than that change.
    pub(crate) fn put_if(
        &self,
        owner: InstanceId,
        named: Option<u64>,
        incarnation: u64,
        meta: ArenaMeta,
    ) {
        match self.entries.entry(owner) {
            dashmap::Entry::Occupied(mut entry) if Some(entry.get().incarnation) == named => {
                entry.insert(CachedArena { incarnation, meta });
            }
            dashmap::Entry::Vacant(entry) if named.is_none() => {
                entry.insert(CachedArena { incarnation, meta });
            }
            _ => {}
        }
    }

    /// Drop what this instance holds for `owner`.
    pub(crate) fn forget(&self, owner: InstanceId) {
        self.entries.remove(&owner);
    }
}

/// A peer that registers again may be a restarted process with a new worker
/// and arena under the same id.
impl PeerTableObserver for ArenaCache {
    fn registered(&self, peer: &PeerInfo) {
        self.forget(peer.instance_id());
    }

    fn unregistered(&self, instance_id: InstanceId) {
        self.forget(instance_id);
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;
    use crate::rendezvous::protocol::MemType;

    fn meta(base: u64) -> ArenaMeta {
        ArenaMeta {
            base,
            len: 1 << 20,
            packed_key: Bytes::from_static(b"key"),
            mem_type: MemType::Dram,
            device_id: 0,
        }
    }

    /// An entry answers only for its own incarnation, and a newer one
    /// replaces it.
    #[test]
    fn an_entry_answers_only_for_its_incarnation() {
        let cache = ArenaCache::default();
        let owner = InstanceId::new_v4();
        assert_eq!(cache.incarnation(owner), None);

        cache.put(owner, 1, meta(0x1000));
        assert_eq!(cache.incarnation(owner), Some(1));
        assert_eq!(cache.get(owner, 1), Some(meta(0x1000)));
        assert_eq!(cache.get(owner, 2), None);

        cache.put(owner, 2, meta(0x2000));
        assert_eq!(cache.get(owner, 1), None);
        assert_eq!(cache.get(owner, 2), Some(meta(0x2000)));
    }

    /// A register or an unregister of the owner drops its entry. Other
    /// owners keep theirs.
    #[test]
    fn a_register_or_unregister_of_the_owner_drops_its_entry() {
        let cache = ArenaCache::default();
        let (owner, other) = (InstanceId::new_v4(), InstanceId::new_v4());
        cache.put(owner, 1, meta(0x1000));
        cache.put(other, 1, meta(0x3000));

        cache.unregistered(owner);
        assert_eq!(cache.incarnation(owner), None);
        assert_eq!(cache.incarnation(other), Some(1));

        cache.put(owner, 1, meta(0x1000));
        let info = PeerInfo::new(owner, velo_ext::WorkerAddress::empty());
        cache.registered(&info);
        assert_eq!(cache.incarnation(owner), None);
        assert_eq!(cache.incarnation(other), Some(1));
    }
}
