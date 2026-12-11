// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! A slot is freed when its last reader and its last reference are both gone,
//! whichever goes last, on every path that ends a lease.
//!
//! The case these tests pin: the owner drops its reference while a reader
//! still holds a lease, so the reference count is already 0 when the reader
//! finishes. Six paths end a lease: local and remote detach, local and remote
//! release, a `LeaseGuard` drop, and the reaper. Each once decided whether to
//! free from the counter it changed itself: detach looked at nothing, and
//! release and the reaper asked `ref_decrement`, which returns false when the
//! count is already 0. So every path left a slot nobody could reach, for the
//! life of the process. With RDMA staging the slot also held its arena
//! space for good.

use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;

use super::RendezvousManager;
use super::handle::DataHandle;
use super::store::{DataStore, SlotBody};

const PAYLOAD: &[u8] = b"payload";

/// Drop the owner's reference the way the owner's release does it, while
/// the reader's lease still holds the slot.
fn drop_owner_reference(store: &DataStore, handle: DataHandle, lease: u64) {
    let slot = handle.id();
    assert_eq!(
        store.lease_slot(lease),
        Some(slot),
        "the reader is attached"
    );
    assert_eq!(store.metadata(slot).unwrap().refcount, 1);
    assert!(store.release_owner_reference(slot));
    let meta = store
        .metadata(slot)
        .expect("the reader's lease keeps the slot");
    assert_eq!(meta.refcount, 0);
}

fn local() -> RendezvousManager {
    RendezvousManager::new(velo_ext::InstanceId::new_v4())
}

#[tokio::test]
async fn local_detach_frees_the_slot_of_a_released_owner() {
    let manager = local();
    let handle = manager.register_data(Bytes::from_static(PAYLOAD));
    let (_, lease) = manager.get(handle).await.unwrap();
    drop_owner_reference(manager.data_store(), handle, lease);

    manager.detach(handle, lease).await.unwrap();

    assert!(manager.data_store().lease_slot(lease).is_none());
    assert!(
        manager.data_store().metadata(handle.id()).is_none(),
        "local detach left a slot with no reader and no reference"
    );
}

#[tokio::test]
async fn local_release_frees_the_slot_of_a_released_owner() {
    let manager = local();
    let handle = manager.register_data(Bytes::from_static(PAYLOAD));
    let (_, lease) = manager.get(handle).await.unwrap();
    drop_owner_reference(manager.data_store(), handle, lease);

    manager.release(handle, lease).await.unwrap();

    assert!(manager.data_store().lease_slot(lease).is_none());
    assert!(
        manager.data_store().metadata(handle.id()).is_none(),
        "local release left a slot with no reader and no reference"
    );
}

#[tokio::test]
async fn a_lease_guard_drop_frees_the_slot_of_a_released_owner() {
    let manager = local();
    let handle = manager.register_data(Bytes::from_static(PAYLOAD));
    let slot = handle.id();
    let lease = manager.data_store().acquire_read_lock(slot).unwrap();
    let guard = manager.lease_guard(handle, lease, None);
    drop_owner_reference(manager.data_store(), handle, lease);

    drop(guard);

    assert!(manager.data_store().lease_slot(lease).is_none());
    assert!(
        manager.data_store().metadata(slot).is_none(),
        "LeaseGuard::drop left a slot with no reader and no reference"
    );
}

#[test]
fn the_reaper_frees_the_slot_of_a_released_owner() {
    let store = DataStore::new();
    let handle = store.register_body(SlotBody::InMemory(Bytes::from_static(PAYLOAD)), None);
    let slot = handle.id();
    let lease = store.acquire_read_lock(slot).unwrap();
    store.set_lease_deadline(lease, slot, Duration::from_secs(1));
    drop_owner_reference(&store, handle, lease);

    assert_eq!(
        store.sweep_expired(Instant::now() + Duration::from_secs(2)),
        (1, 0),
        "the sweep reaped the lease"
    );

    assert!(store.lease_slot(lease).is_none());
    assert!(
        store.metadata(slot).is_none(),
        "the reaper ended the last lease but left a slot with no reference"
    );
}

/// The control: a second reader is still attached, so the first reader's
/// detach must not free the slot, and the second can still read it.
#[tokio::test]
async fn a_slot_with_a_reader_still_attached_is_not_freed() {
    let manager = local();
    let handle = manager.register_data(Bytes::from_static(PAYLOAD));
    let slot = handle.id();
    let (_, first) = manager.get(handle).await.unwrap();
    let (_, second) = manager.get(handle).await.unwrap();
    drop_owner_reference(manager.data_store(), handle, first);

    manager.detach(handle, first).await.unwrap();
    assert_eq!(manager.data_store().lease_slot(second), Some(slot));
    assert_eq!(
        manager.data_store().get_data(slot).unwrap(),
        Bytes::from_static(PAYLOAD),
        "the attached reader still reads the slot"
    );

    manager.detach(handle, second).await.unwrap();
    assert!(manager.data_store().metadata(slot).is_none());
}

/// The same control on the reaper: reaping one of two leases keeps the slot.
#[test]
fn reaping_one_of_two_leases_keeps_the_slot() {
    let store = DataStore::new();
    let handle = store.register_body(SlotBody::InMemory(Bytes::from_static(PAYLOAD)), None);
    let slot = handle.id();
    let first = store.acquire_read_lock(slot).unwrap();
    let second = store.acquire_read_lock(slot).unwrap();
    store.set_lease_deadline(first, slot, Duration::from_secs(1));
    drop_owner_reference(&store, handle, first);

    assert_eq!(
        store.sweep_expired(Instant::now() + Duration::from_secs(2)),
        (1, 0)
    );
    assert_eq!(store.lease_slot(second), Some(slot));
    assert_eq!(store.get_data(slot).unwrap(), Bytes::from_static(PAYLOAD));
}

/// A reader that attaches before the last one detaches keeps the slot of a
/// released owner, and so does a later `try_free`: it checks both counts as
/// it removes.
#[test]
fn a_reader_that_attaches_before_try_free_keeps_the_slot() {
    let store = DataStore::new();
    let slot = store
        .register_body(SlotBody::InMemory(Bytes::from_static(PAYLOAD)), None)
        .id();
    let first = store.acquire_read_lock(slot).unwrap();
    assert!(store.release_owner_reference(slot));

    let second = store.acquire_read_lock(slot).unwrap();
    assert_eq!(
        store.end_lease(first, slot, super::store::LeaseEnd::Detach),
        super::store::LeaseOutcome::Consumed
    );
    store.try_free(slot);
    assert_eq!(store.metadata(slot).unwrap().refcount, 0);
    assert_eq!(store.get_data(slot).unwrap(), Bytes::from_static(PAYLOAD));
    assert_eq!(
        store.consume_lease(second, slot),
        super::store::LeaseOutcome::Consumed
    );
}

/// A chunk the reader already holds stays valid after the reaper frees its
/// slot: a heap chunk is a `Bytes` that owns its share of the payload.
#[test]
fn a_reaped_heap_chunk_stays_owned() {
    let store = DataStore::new();
    let slot = store
        .register_body(SlotBody::InMemory(Bytes::from(vec![42u8; 2048])), None)
        .id();
    let lease = store.acquire_read_lock(slot).unwrap();
    let (transfer, _, _) = store.create_transfer(slot, lease, 1024).unwrap();
    let held = store.get_chunk(transfer, 0).unwrap();
    store.set_lease_deadline(lease, slot, Duration::from_secs(1));

    assert_eq!(
        store.sweep_expired(Instant::now() + Duration::from_secs(2)),
        (1, 0)
    );

    assert!(store.metadata(slot).is_none());
    assert!(store.get_chunk(transfer, 1).is_none());
    assert_eq!(held.as_ref(), &[42u8; 1024]);
}

/// The owner's reference and the last reader's lock can drop at the same time,
/// on two threads. One of the two must free the slot. If each side compared a
/// relaxed load of the other's count, both could read the old value on a
/// weakly ordered CPU and neither would free. The owner here leaves through
/// `release_owner_reference`, the call the owner's release makes.
#[test]
fn an_owner_and_its_last_reader_leaving_together_free_the_slot() {
    use super::store::LeaseEnd;
    use std::sync::Barrier;

    for _ in 0..2_000 {
        let store = Arc::new(DataStore::new());
        let slot = store
            .register_body(SlotBody::InMemory(Bytes::from_static(PAYLOAD)), None)
            .id();
        let lease = store.acquire_read_lock(slot).unwrap();
        let start = Arc::new(Barrier::new(2));
        let owner = {
            let (store, start) = (Arc::clone(&store), Arc::clone(&start));
            std::thread::spawn(move || {
                start.wait();
                store.release_owner_reference(slot);
            })
        };
        start.wait();
        assert_eq!(
            store.end_lease(lease, slot, LeaseEnd::Detach),
            super::store::LeaseOutcome::Consumed
        );
        owner.join().unwrap();
        assert!(
            store.metadata(slot).is_none(),
            "neither side freed the slot"
        );
    }
}
