// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! The state that a transport makes for a peer on the first send to it.

use dashmap::{DashMap, Entry};
use velo_ext::InstanceId;

/// The value for `peer` in `state`, made by `make` on the first send to it.
/// `None` when `registered` returns false, and then `state` is unchanged.
///
/// The backend calls a transport's send with no lock held, so a send can run
/// after `unregister` of the same peer. `registered` runs under the map entry
/// of `peer`. A transport's `unregister` must remove the registration first
/// and this state second. It then also removes a value made here, so a late
/// send leaves no state behind.
pub(crate) fn for_registered<V: Clone>(
    state: &DashMap<InstanceId, V>,
    peer: InstanceId,
    registered: impl FnOnce() -> bool,
    make: impl FnOnce() -> V,
) -> Option<V> {
    match state.entry(peer) {
        Entry::Occupied(found) => Some(found.get().clone()),
        Entry::Vacant(slot) => registered().then(|| slot.insert(make()).clone()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A peer that is not registered gets no value, and the map keeps no
    /// entry for it.
    #[test]
    fn a_peer_that_is_not_registered_gets_no_state() {
        let state = DashMap::new();
        let peer = InstanceId::new_v4();

        let made = for_registered(&state, peer, || false, || 1u8);

        assert_eq!(made, None);
        assert!(state.is_empty());
        assert_eq!(for_registered(&state, peer, || true, || 2u8), Some(2));
        assert_eq!(for_registered(&state, peer, || false, || 3u8), Some(2));
    }

    /// The registration check runs while the entry of the peer is held.
    ///
    /// `unregister` removes the registration first and the state second. A
    /// check made before the entry is taken can pass, then `unregister` can
    /// run whole, and then the insert leaves state for a peer that is not
    /// registered. With the entry held, the second step of `unregister` waits
    /// for the insert and removes it.
    #[test]
    fn the_registration_check_runs_under_the_entry() {
        let state = DashMap::new();
        let peer = InstanceId::new_v4();

        let made = for_registered(
            &state,
            peer,
            || {
                assert!(
                    state.try_entry(peer).is_none(),
                    "the check ran with the entry free, so an unregister can run after it"
                );
                true
            },
            || 1u8,
        );

        assert_eq!(made, Some(1));
    }
}
