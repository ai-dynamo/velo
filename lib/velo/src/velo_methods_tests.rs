// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! The anchor and staging methods on [`Velo`](crate::Velo) that replace
//! reaching through `anchor_manager()` and `rendezvous_manager()`.
//!
//! Each test checks that the method reaches the state its manager form
//! changes, not only that it returns.

use std::sync::Arc;
use std::time::Duration;

use crate::streaming::{AnchorConfig, AnchorReservation};

async fn tcp_node() -> crate::Velo {
    tcp_node_on(crate::TaskRuntime::default()).await
}

async fn tcp_node_on(task_runtime: crate::TaskRuntime) -> crate::Velo {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    crate::Velo::builder()
        .task_runtime(task_runtime)
        .add_transport(Arc::new(
            crate::transports::tcp::TcpTransportBuilder::new()
                .from_listener(listener)
                .unwrap()
                .build()
                .unwrap(),
        ))
        .build()
        .await
        .unwrap()
}

async fn shut_down(velo: crate::Velo) {
    velo.shutdown(crate::ShutdownPolicy::Timeout(Duration::from_secs(2)))
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn create_anchor_with_config_applies_the_config() {
    let velo = tcp_node().await;
    let timeout = Duration::from_secs(4_321);

    let anchor = velo.create_anchor_with_config::<u32>(AnchorConfig {
        unattached_timeout: Some(timeout),
        ..AnchorConfig::default()
    });

    let entry = velo
        .inner
        .anchor_manager
        .registry
        .get(&anchor.handle().unpack().1)
        .map(|entry| entry.unattached_timeout);
    drop(anchor);
    shut_down(velo).await;
    assert_eq!(entry, Some(Some(timeout)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn active_anchor_count_counts_spsc_anchors() {
    let velo = tcp_node().await;
    assert_eq!(velo.active_anchor_count(), 0);

    let first = velo.create_anchor::<u32>();
    let second = velo.create_anchor_with_config::<u32>(AnchorConfig::default());
    let mpsc = velo.create_mpsc_anchor::<u32>();
    let count = velo.active_anchor_count();

    drop((first, second, mpsc));
    shut_down(velo).await;
    assert_eq!(count, 2, "two SPSC anchors; the MPSC anchor is not counted");
}

/// A renewal moves an unattached anchor's deadline later. Read straight
/// from the entry, so the test does not wait on a timer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn renew_reservations_moves_the_unattached_deadline() {
    let velo = tcp_node().await;
    let anchor = velo.create_anchor_with_config::<u32>(AnchorConfig {
        unattached_timeout: Some(Duration::from_secs(60)),
        ..AnchorConfig::default()
    });
    let id = anchor.handle().unpack().1;
    let expires = |velo: &crate::Velo| {
        velo.inner
            .anchor_manager
            .registry
            .get(&id)
            .and_then(|entry| entry.expires)
            .expect("an unattached anchor has a deadline")
    };
    let before = expires(&velo);
    tokio::time::sleep(Duration::from_millis(20)).await;

    let renewed = velo
        .renew_reservations(&[AnchorReservation::new(anchor.handle(), None)])
        .await;
    let after = expires(&velo);

    drop(anchor);
    shut_down(velo).await;
    renewed.expect("a local renewal needs no transport");
    assert!(after > before, "the renewal did not move the deadline");
}

/// The threshold is the one the send path uses: a payload of exactly the
/// threshold goes inline, one byte more is staged.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn staging_threshold_is_the_one_the_send_path_uses() {
    let velo = tcp_node().await;
    let threshold = velo.staging_threshold();
    let client = velo.inner.messenger.client();
    let inline = client.stager_for(threshold).is_none();
    let staged = client.stager_for(threshold + 1).is_some();

    shut_down(velo).await;
    assert_eq!(
        threshold,
        crate::rendezvous::transparent::DEFAULT_THRESHOLD,
        "Velo installs the default stager"
    );
    assert!(inline, "a payload of exactly the threshold goes inline");
    assert!(staged, "a payload over the threshold is staged");
}

/// Under `TaskRuntime::Dedicated` the keeper's renewals do not need an
/// application worker: with every one held, the deadlines still move, on this
/// node and on a peer.
#[test]
fn a_kept_reservation_is_renewed_while_every_worker_is_held() {
    const WORKERS: usize = 2;
    let application = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(WORKERS)
        .enable_all()
        .build()
        .unwrap();
    let (nodes, anchors, keeper) = application.block_on(async {
        let nodes = [
            tcp_node_on(crate::TaskRuntime::dedicated()).await,
            tcp_node_on(crate::TaskRuntime::dedicated()).await,
        ];
        nodes[0].register_peer(nodes[1].peer_info()).unwrap();
        nodes[1].register_peer(nodes[0].peer_info()).unwrap();
        // Off the held path: the test is about the renewals, not the first
        // contact.
        nodes[0]
            .wait_for_handler(nodes[1].instance_id(), "_anchor_renew")
            .await
            .unwrap();
        let anchors = nodes.each_ref().map(|node| node.create_anchor::<u32>());
        let keeper = nodes[0]
            .keep_reservations(Duration::from_millis(20))
            .unwrap();
        (nodes, anchors, keeper)
    });
    let expires = || -> [_; 2] {
        std::array::from_fn(|i| {
            let id = anchors[i].handle().unpack().1;
            let manager = &nodes[i].inner.anchor_manager;
            manager.registry.get(&id).unwrap().expires.unwrap()
        })
    };
    let (started, starts) = std::sync::mpsc::channel();
    // Each holder waits for its sender to drop. A failed assert drops them as
    // it unwinds, so the runtime can still end.
    let workers: Vec<_> = (0..WORKERS)
        .map(|_| {
            let (hold, released) = std::sync::mpsc::channel::<()>();
            let started = started.clone();
            application.spawn(async move {
                let _ = started.send(());
                let _ = released.recv();
            });
            hold
        })
        .collect();
    for _ in 0..WORKERS {
        starts.recv_timeout(Duration::from_secs(5)).unwrap();
    }

    let before = expires();
    let held = anchors
        .each_ref()
        .map(|anchor| keeper.hold(AnchorReservation::new(anchor.handle(), None)));
    let moved = || -> [bool; 2] { std::array::from_fn(|i| expires()[i] > before[i]) };
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while moved() != [true; 2] && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    let renewed = moved();
    drop(workers);
    drop((held, keeper, anchors));
    application.block_on(async {
        for node in nodes {
            shut_down(node).await;
        }
    });
    assert_eq!(renewed, [true; 2], "[own anchor, the peer's anchor]");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_a_dedicated_runtime_has_metrics_of_its_own() {
    for (runtime, threads) in [
        (crate::TaskRuntime::Application, None),
        (crate::TaskRuntime::Dedicated { threads: 1 }, Some(1)),
        (crate::TaskRuntime::Dedicated { threads: 2 }, Some(2)),
    ] {
        let velo = crate::Velo::builder()
            .task_runtime(runtime)
            .build()
            .await
            .unwrap();
        let metrics = velo.task_runtime_metrics();
        assert_eq!(metrics.map(|metrics| metrics.num_workers()), threads);
        shut_down(velo).await;
    }
}
