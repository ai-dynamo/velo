// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! A payload staged by a send with no timeout is freed once nobody has read
//! it for a while.

use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use velo_ext::WorkerId;

use super::RendezvousManager;
use super::store::DEFAULT_CHUNK_SIZE;
use super::transparent::{RendezvousStager, UNTIMED_IDLE_TIMEOUT};
use crate::messenger::large_payload::LargePayloadStager;

fn stager() -> (Arc<RendezvousManager>, RendezvousStager) {
    let manager = Arc::new(RendezvousManager::new(WorkerId::from_u64(1)));
    let stager = RendezvousStager::new(Arc::clone(&manager));
    (manager, stager)
}

fn slot_of(handle: &str) -> u64 {
    crate::DataHandle::from_u128(handle.parse().unwrap())
        .unpack()
        .1
}

/// A receiver that died, or never fetched, used to leave the payload staged
/// until the owner shut down.
#[test]
fn an_untimed_payload_nobody_reads_is_freed() {
    let (manager, stager) = stager();
    let slot = slot_of(&stager.stage(Bytes::from(vec![7u8; 4096]), None));
    let store = manager.data_store();

    store.sweep_expired(Instant::now() + UNTIMED_IDLE_TIMEOUT + Duration::from_secs(1));

    assert!(
        store.metadata(slot).is_none(),
        "the payload is still staged"
    );
}

/// Each acquire and chunk read moves the deadline, so a read that is still
/// going is never cut off, however long it takes in all. A deadline counted
/// from staging alone would end a slow read of a large payload partway.
///
/// The sweep takes its time as an argument, so the test moves it, not the
/// clock. The 10 ms sleeps put each read after the last deadline it moves.
#[test]
fn a_read_moves_the_deadline() {
    let (manager, stager) = stager();
    let payload = Bytes::from(vec![7u8; 2 * DEFAULT_CHUNK_SIZE as usize]);
    let slot = slot_of(&stager.stage(payload, None));
    let unread = slot_of(&stager.stage(Bytes::from(vec![7u8; 4096]), None));
    let store = manager.data_store();
    let just_before = |read: Instant| read + UNTIMED_IDLE_TIMEOUT - Duration::from_millis(1);

    std::thread::sleep(Duration::from_millis(10));
    let acquired = Instant::now();
    let lease = store.acquire_read_lock(slot).unwrap();
    store.sweep_expired(just_before(acquired));
    assert!(
        store.metadata(unread).is_none(),
        "control: the sweep is past the deadline of a payload nobody read"
    );
    assert!(
        store.metadata(slot).is_some(),
        "the acquire did not move it"
    );

    let (transfer, _, chunks) = store
        .create_transfer(slot, lease, DEFAULT_CHUNK_SIZE)
        .unwrap();
    assert_eq!(chunks, 2);
    std::thread::sleep(Duration::from_millis(10));
    let pulled = Instant::now();
    assert!(store.pull_chunk(transfer, 0).is_some());
    store.sweep_expired(just_before(pulled));
    assert!(
        store.metadata(slot).is_some(),
        "the chunk read did not move it"
    );

    store.sweep_expired(pulled + UNTIMED_IDLE_TIMEOUT + Duration::from_secs(1));
    assert!(
        store.metadata(slot).is_none(),
        "a read that stopped did not end at its deadline"
    );
    assert!(
        store.pull_chunk(transfer, 1).is_none(),
        "the freed payload's transfer still serves chunks"
    );
}

/// A reader that renews its lease keeps an untimed payload, as one that
/// pulls does. An RDMA GET reads the slot's memory with no pull the owner
/// sees, and renews its lease while it runs. Freeing the slot at the idle
/// deadline would let that GET read memory the pool has reused.
#[test]
fn a_lease_renewal_moves_the_deadline() {
    let (manager, stager) = stager();
    let slot = slot_of(&stager.stage(Bytes::from(vec![7u8; 4096]), None));
    let store = manager.data_store();
    let lease = store.acquire_read_lock(slot).unwrap();
    store.set_lease_deadline(lease, slot, 2 * UNTIMED_IDLE_TIMEOUT);

    std::thread::sleep(Duration::from_millis(10));
    let renewed = Instant::now();
    assert!(store.renew_read(lease, slot));
    store.sweep_expired(renewed + UNTIMED_IDLE_TIMEOUT - Duration::from_millis(1));

    assert!(
        store.metadata(slot).is_some(),
        "the renewal did not move it"
    );
}

/// A send with a timeout keeps its fixed deadline: once the caller has given
/// up, a read still going is not worth the memory.
#[test]
fn a_timed_payload_ends_at_its_deadline_even_while_read() {
    let (manager, stager) = stager();
    let ttl = Duration::from_secs(5);
    let slot = slot_of(&stager.stage(Bytes::from(vec![7u8; 4096]), Some(ttl)));
    // Read after staging, so the deadline is no later than this plus `ttl`.
    let staged = Instant::now();
    let store = manager.data_store();

    store.acquire_read_lock(slot).unwrap();
    store.sweep_expired(staged + ttl);

    assert!(
        store.metadata(slot).is_none(),
        "the read kept a timed payload"
    );
}

/// The reaper runs for an untimed payload, so the deadline holds with no
/// other call to sweep.
#[tokio::test]
async fn the_reaper_frees_an_untimed_payload_nobody_reads() {
    let (manager, stager) = stager();
    let stager = stager.with_untimed_idle(Duration::from_millis(50));
    let slot = slot_of(&stager.stage(Bytes::from(vec![7u8; 4096]), None));
    let store = manager.data_store();

    let deadline = Instant::now() + Duration::from_secs(5);
    while store.metadata(slot).is_some() {
        assert!(
            Instant::now() < deadline,
            "the reaper never freed the payload"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}
