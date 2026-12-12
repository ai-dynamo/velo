// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! `velo_rendezvous_active_slots` reads the number of staged anchors after
//! an anchor is freed, on every path that frees one.
//!
//! The gauge was set only by the calls that knew they changed the count: a
//! registration, a local release, and the reapers. Other calls freed a slot
//! through the same store call and left the gauge at its old value. Each
//! test frees the only anchor through one path and reads the gauge.

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use prometheus::Registry;

use super::anchor::{DataAnchor, OwnedHandle};
use super::handle::AnchorId;
use super::store::{DataStore, SlotBody};
use crate::observability::VeloMetrics;
use crate::observability::test_helpers::MetricSnapshot;

const PAYLOAD: &[u8] = b"payload";
const GAUGE: &str = "velo_rendezvous_active_slots";
const TTL: Duration = Duration::from_secs(60);

fn active_slots(registry: &Registry) -> f64 {
    MetricSnapshot::from_registry(registry).gauge(GAUGE, &[])
}

async fn tcp_node(metrics: Option<Arc<VeloMetrics>>) -> crate::Velo {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let mut builder = crate::Velo::builder().add_transport(Arc::new(
        crate::transports::tcp::TcpTransportBuilder::new()
            .from_listener(listener)
            .unwrap()
            .build()
            .unwrap(),
    ));
    if let Some(metrics) = metrics {
        builder = builder.metrics(metrics);
    }
    builder.build().await.unwrap()
}

/// A node that emits into a fresh registry.
async fn metered_node() -> (crate::Velo, Registry) {
    let registry = Registry::new();
    let metrics = Arc::new(VeloMetrics::register(&registry).unwrap());
    (tcp_node(Some(metrics)).await, registry)
}

/// Stage one payload and check that the gauge counts it, so a later 0 is a
/// refresh and not a series that was never set.
fn stage_one(node: &crate::Velo, registry: &Registry) -> DataAnchor {
    let anchor = node.data_anchor(Bytes::from_static(PAYLOAD));
    assert_eq!(active_slots(registry), 1.0, "control: the gauge counts it");
    anchor
}

/// Hand off one reference and drop the anchor, so the reference alone keeps
/// the bytes.
fn hand_off_only(anchor: DataAnchor, registry: &Registry) -> OwnedHandle {
    let owned = anchor.hand_off(TTL);
    drop(anchor);
    assert_eq!(
        active_slots(registry),
        1.0,
        "the reference keeps the anchor"
    );
    owned
}

fn store_of(node: &crate::Velo) -> Arc<DataStore> {
    Arc::clone(node.inner.rendezvous_manager.data_store())
}

/// Wait up to 5 s for the owner to free `id`. A remote handler runs after
/// the reader's call returns, so the test polls for the end state.
async fn freed(store: &DataStore, id: AnchorId) -> bool {
    tokio::time::timeout(Duration::from_secs(5), async {
        while store.holds_anchor(id) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .is_ok()
}

async fn shut_down(nodes: impl IntoIterator<Item = crate::Velo>) {
    for node in nodes {
        node.shutdown(crate::ShutdownPolicy::Timeout(Duration::from_secs(2)))
            .await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropping_the_anchor_refreshes_the_gauge() {
    let (owner, registry) = metered_node().await;
    let anchor = stage_one(&owner, &registry);
    let id = anchor.handle().id();

    drop(anchor);

    assert!(!store_of(&owner).holds_anchor(id));
    let gauge = active_slots(&registry);
    shut_down([owner]).await;
    assert_eq!(gauge, 0.0, "dropping the DataAnchor freed the anchor");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_local_take_refreshes_the_gauge() {
    let (owner, registry) = metered_node().await;
    let owned = hand_off_only(stage_one(&owner, &registry), &registry);
    let id = owned.handle().id();

    let data = owner.take(owned).bytes().await.unwrap();

    assert_eq!(data, Bytes::from_static(PAYLOAD));
    assert!(!store_of(&owner).holds_anchor(id));
    let gauge = active_slots(&registry);
    shut_down([owner]).await;
    assert_eq!(gauge, 0.0, "the local take freed the anchor");
}

/// Two connected nodes. The first stages a payload, hands one reference to
/// the second, and drops its anchor, so the reference alone keeps it.
async fn remote_hand_off() -> (crate::Velo, crate::Velo, Registry, OwnedHandle) {
    let (owner, registry) = metered_node().await;
    let reader = tcp_node(None).await;
    reader.register_peer(owner.peer_info()).unwrap();
    owner.register_peer(reader.peer_info()).unwrap();
    let owned = hand_off_only(stage_one(&owner, &registry), &registry);
    (owner, reader, registry, owned)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_remote_take_refreshes_the_gauge() {
    let (owner, reader, registry, owned) = remote_hand_off().await;
    let id = owned.handle().id();

    let data = reader.take(owned).bytes().await.unwrap();

    assert_eq!(data, Bytes::from_static(PAYLOAD));
    let anchor_freed = freed(&store_of(&owner), id).await;
    let gauge = active_slots(&registry);
    shut_down([reader, owner]).await;
    assert!(
        anchor_freed,
        "the owner's _rv_done handler freed the anchor"
    );
    assert_eq!(gauge, 0.0, "the owner's _rv_done handler freed the anchor");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_remote_release_refreshes_the_gauge() {
    let (owner, reader, registry, owned) = remote_hand_off().await;
    let id = owned.handle().id();

    reader.release(owned).await.unwrap();

    let anchor_freed = freed(&store_of(&owner), id).await;
    let gauge = active_slots(&registry);
    shut_down([reader, owner]).await;
    assert!(anchor_freed, "the owner's _rv_ref_drop handler freed it");
    assert_eq!(gauge, 0.0, "the owner's _rv_ref_drop handler freed it");
}

/// Eight threads each free an anchor at the same time. With every anchor
/// gone the gauge must read 0.
///
/// A gauge set to the slot count read after a free can go stale: thread A
/// frees and reads 1 left, thread B frees and reads 0 and sets 0, then A
/// sets 1. The gauge then reads 1 with nothing staged until the next change.
/// A barrier lines the frees up, and each round reads the gauge while every
/// thread waits. Set from the count, this failed within a few hundred rounds
/// on every run.
#[test]
fn concurrent_frees_leave_the_gauge_at_zero() {
    const THREADS: usize = 8;
    const ROUNDS: usize = 5_000;
    let registry = Registry::new();
    let metrics = Arc::new(VeloMetrics::register(&registry).unwrap());
    let store = DataStore::with_metrics(velo_ext::InstanceId::new_v4(), Some(metrics));
    let barrier = std::sync::Barrier::new(THREADS);
    let stale = parking_lot::Mutex::new(None);
    std::thread::scope(|scope| {
        for _ in 0..THREADS {
            let (store, registry, barrier, stale) = (&store, &registry, &barrier, &stale);
            scope.spawn(move || {
                for round in 0..ROUNDS {
                    let id = store
                        .insert_anchor(SlotBody::InMemory(Bytes::from_static(PAYLOAD)))
                        .id();
                    barrier.wait();
                    assert!(store.release_owner_hold(id));
                    if barrier.wait().is_leader() {
                        let value = active_slots(registry);
                        if value != 0.0 {
                            *stale.lock() = Some((round, value));
                        }
                    }
                    // Every thread sees the leader's verdict for this round.
                    barrier.wait();
                    if stale.lock().is_some() {
                        return;
                    }
                }
            });
        }
    });
    assert_eq!(
        stale.into_inner(),
        None,
        "(round, gauge) with every anchor freed"
    );
}

/// A store dropped with anchors still staged counts them out of the gauge. A
/// node rebuilt on the same metrics handle would otherwise start from the old
/// store's count, and every later step would move from that wrong base.
#[test]
fn replacing_a_manager_with_the_same_metrics_counts_only_live_slots() {
    let registry = Registry::new();
    let metrics = Arc::new(VeloMetrics::register(&registry).unwrap());
    let first = super::RendezvousManager::with_metrics(
        velo_ext::InstanceId::new_v4(),
        Arc::clone(&metrics),
    );
    // Staged with no `DataAnchor`, whose store `Arc` would keep the store.
    first
        .data_store()
        .insert_anchor(SlotBody::InMemory(Bytes::from_static(PAYLOAD)));
    assert_eq!(active_slots(&registry), 1.0);
    let discarded = Arc::downgrade(first.data_store());
    drop(first);
    assert!(discarded.upgrade().is_none(), "the first store was dropped");

    let replacement =
        super::RendezvousManager::with_metrics(velo_ext::InstanceId::new_v4(), metrics);
    let anchor = replacement.data_anchor(Bytes::from_static(PAYLOAD));
    assert_eq!(replacement.data_store().anchor_count(), 1);
    let with_one_anchor = active_slots(&registry);
    drop(anchor);
    assert_eq!(replacement.data_store().anchor_count(), 0);
    assert_eq!(
        (with_one_anchor, active_slots(&registry)),
        (1.0, 0.0),
        "stages and frees must not keep counting the discarded store's anchor"
    );
}
