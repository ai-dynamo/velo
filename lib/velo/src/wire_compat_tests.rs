// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! A node admits a peer only inside the wire window, on every way it learns
//! one.
//!
//! Each node carries a `velo.wire` marker in its address (see
//! `transports::wire`). `VeloBackend::register_peer` reads it and refuses a
//! peer outside the window with a typed error. The ways a node learns a peer
//! are `Velo::register_peer`, `Messenger::register_peer`, `_hello`, and
//! discovery when a send names an unknown worker. All of them must refuse,
//! and a refused peer must reach no transport. A peer left half-registered
//! would take sends that it then cannot read.
//!
//! A peer from a later line is made here by rewriting a real node's marker.

use super::*;
use crate::learned_peer_tests::{close, messenger_only, node, ping, stream_knows};
use crate::messenger::server::system_handlers::HelloRequest;
use crate::transports::VeloBackendError;
use crate::transports::wire::{MARKER_KEY, Marker, OLDEST, WIRE};
use bytes::Bytes;
use std::collections::HashMap;
use std::time::Duration;

/// `peer`'s address under `instance_id`, with its marker replaced by
/// `marker`, or removed for `None`.
fn with_marker(peer: &PeerInfo, instance_id: InstanceId, marker: Option<Vec<u8>>) -> PeerInfo {
    let mut map: HashMap<String, Vec<u8>> =
        rmp_serde::from_slice(peer.worker_address().as_bytes()).unwrap();
    match marker {
        Some(marker) => map.insert(MARKER_KEY.to_string(), marker),
        None => map.remove(MARKER_KEY),
    };
    PeerInfo::new(
        instance_id,
        WorkerAddress::from_encoded(rmp_serde::to_vec(&map).unwrap()),
    )
}

/// A later line's marker.
fn marker(wire: u32, oldest: u32) -> Vec<u8> {
    Marker {
        wire,
        oldest,
        release: format!("0.{wire}.0"),
        caps: Vec::new(),
    }
    .encode()
}

fn assert_incompatible(error: &anyhow::Error, peer: InstanceId, peer_wire: u32, peer_oldest: u32) {
    match error.downcast_ref::<VeloBackendError>() {
        Some(VeloBackendError::IncompatibleWire {
            peer: refused,
            peer_wire: w,
            peer_oldest: o,
            wire,
            oldest,
        }) => {
            assert_eq!(
                (*refused, *w, *o, *wire, *oldest),
                (peer, peer_wire, peer_oldest, WIRE, OLDEST)
            );
        }
        _ => panic!("expected IncompatibleWire, got: {error:#}"),
    }
}

/// Both kinds of node carry the marker: a `Velo`, whose address also has its
/// stream endpoint, and a bare messenger. `_hello` sends the same address.
#[tokio::test]
#[allow(deprecated)] // Messenger::graceful_shutdown is deprecated in 0.22.1; a bare messenger has no other.
async fn every_node_advertises_its_wire() {
    let velo = node(None, false).await;
    let messenger = messenger_only().await;
    for peer in [velo.peer_info(), messenger.peer_info()] {
        let bytes = peer
            .worker_address()
            .get_entry(MARKER_KEY)
            .unwrap()
            .expect("the address has a marker");
        assert_eq!(Marker::decode(&bytes).unwrap(), Marker::local());
    }
    close(&[&velo]).await;
    messenger
        .graceful_shutdown(ShutdownPolicy::Timeout(Duration::from_secs(2)))
        .await;
}

/// `Velo::register_peer` and `Messenger::register_peer` refuse a 0.25 peer
/// (wire 25, oldest 24) with a typed error, and the peer reaches neither the
/// messenger's transports nor the stream transport. A 0.24 peer (wire 24,
/// oldest 23) is admitted.
#[tokio::test]
#[allow(deprecated)] // Messenger::register_peer is deprecated in 0.22.1; it is one of the paths.
async fn direct_registration_refuses_a_peer_outside_the_window() {
    let local = node(None, false).await;
    let other = node(None, false).await;

    let refused = with_marker(
        &other.peer_info(),
        InstanceId::new_v4(),
        Some(marker(25, 24)),
    );
    let error = local.register_peer(refused.clone()).unwrap_err();
    assert_incompatible(&error, refused.instance_id(), 25, 24);
    let error = local
        .messenger()
        .register_peer(refused.clone())
        .unwrap_err();
    assert_incompatible(&error, refused.instance_id(), 25, 24);
    assert!(
        !local
            .messenger()
            .backend()
            .is_registered(refused.instance_id())
    );
    assert!(!stream_knows(&local, refused.instance_id()));

    let admitted = with_marker(
        &other.peer_info(),
        InstanceId::new_v4(),
        Some(marker(24, 23)),
    );
    local.register_peer(admitted.clone()).unwrap();
    assert!(
        local
            .messenger()
            .backend()
            .is_registered(admitted.instance_id())
    );

    close(&[&local, &other]).await;
}

/// A marker that does not decode is refused with its own typed error.
#[tokio::test]
async fn a_marker_that_does_not_decode_is_refused() {
    let local = node(None, false).await;
    let other = node(None, false).await;

    let garbled = with_marker(&other.peer_info(), InstanceId::new_v4(), Some(vec![0xc1]));
    let error = local.register_peer(garbled.clone()).unwrap_err();
    assert!(
        matches!(
            error.downcast_ref::<VeloBackendError>(),
            Some(VeloBackendError::InvalidWireMarker { peer, .. }) if *peer == garbled.instance_id()
        ),
        "expected InvalidWireMarker, got: {error:#}"
    );
    assert!(
        !local
            .messenger()
            .backend()
            .is_registered(garbled.instance_id())
    );

    close(&[&local, &other]).await;
}

/// The `_hello` handler runs the same check, and answers with the refusal.
///
/// It can answer only a sender it has a route to. A `_hello` from a peer the
/// receiver cannot register gets no answer, as before the marker existed. Two
/// nodes that both check never get there: the check is the same from both
/// sides, and the sender ran it when it registered the receiver. So this test
/// registers the sender first, then sends a `_hello` that claims wire 25 for
/// the same instance. The receiver refuses it and keeps the registration it
/// had.
#[tokio::test]
async fn hello_refuses_a_peer_outside_the_window() {
    let sender = node(None, false).await;
    let receiver = node(None, false).await;
    sender.register_peer(receiver.peer_info()).unwrap();
    receiver.register_peer(sender.peer_info()).unwrap();

    let refused = with_marker(
        &sender.peer_info(),
        sender.instance_id(),
        Some(marker(25, 24)),
    );
    let request = serde_json::to_vec(&HelloRequest { peer_info: refused }).unwrap();
    let answer = tokio::time::timeout(
        Duration::from_secs(5),
        sender
            .messenger()
            .unary_streaming("_hello")
            .raw_payload(Bytes::from(request))
            .instance(receiver.instance_id())
            .send(),
    )
    .await
    .expect("a sender the receiver can reach gets an answer");
    let error = answer.expect_err("the receiver refuses the claimed wire");
    assert!(
        format!("{error:#}").contains("speaks velo wire 25"),
        "the answer names the refusal: {error:#}"
    );
    ping(&receiver, &sender, false).await;

    close(&[&sender, &receiver]).await;
}

/// A send to an unknown worker resolves it through discovery and registers
/// it. A 0.25 peer found that way is refused, and the send fails with the
/// refusal.
#[tokio::test]
async fn discovery_refuses_a_peer_outside_the_window() {
    let target = node(None, false).await;
    let refused = with_marker(
        &target.peer_info(),
        target.instance_id(),
        Some(marker(25, 24)),
    );
    let local = node(Some(refused), false).await;
    target
        .register_handler(Handler::unary_handler("ping", |_| Ok(Some(Bytes::new()))).build())
        .unwrap();

    let sent = tokio::time::timeout(
        Duration::from_secs(5),
        local
            .unary("ping")
            .unwrap()
            .raw_payload(Bytes::new())
            .worker(target.instance_id().worker_id())
            .send(),
    )
    .await
    .expect("the refusal must fail the send, not time it out");
    let error = sent.expect_err("discovery found a peer outside the window");
    // Typed, so a caller can tell a permanent refusal from a discovery
    // failure that a retry can fix.
    assert_incompatible(&error, target.instance_id(), 25, 24);
    assert!(
        error.to_string().starts_with("Discovery failed: peer "),
        "{error}"
    );
    assert!(
        !local
            .messenger()
            .backend()
            .is_registered(target.instance_id())
    );

    close(&[&local, &target]).await;
}

/// A peer with no marker is velo 0.22, and 0.23 talks to it: the node
/// registers it, and a message reaches it over that registration.
#[tokio::test]
async fn a_peer_without_a_marker_is_admitted() {
    let local = node(None, false).await;
    let old = node(None, false).await;
    local
        .register_peer(with_marker(&old.peer_info(), old.instance_id(), None))
        .unwrap();
    ping(&local, &old, false).await;
    close(&[&local, &old]).await;
}

/// A node with its own metrics registry.
async fn node_with_metrics() -> (Velo, prometheus::Registry) {
    let registry = prometheus::Registry::new();
    let metrics = Arc::new(crate::observability::VeloMetrics::register(&registry).unwrap());
    let velo = Velo::builder()
        .metrics(metrics)
        .add_transport(crate::learned_peer_tests::tcp_transport())
        .build()
        .await
        .unwrap();
    (velo, registry)
}

fn wire_peers(registry: &prometheus::Registry, wire: &str) -> f64 {
    registry
        .gather()
        .iter()
        .filter(|family| family.name() == "velo_wire_peers")
        .flat_map(|family| family.get_metric())
        .filter(|metric| {
            metric
                .get_label()
                .iter()
                .any(|pair| pair.name() == "wire" && pair.value() == wire)
        })
        .map(|metric| metric.get_gauge().value())
        .sum()
}

fn wire_refusals(registry: &prometheus::Registry, reason: &str) -> f64 {
    registry
        .gather()
        .iter()
        .filter(|family| family.name() == "velo_wire_refusals_total")
        .flat_map(|family| family.get_metric())
        .filter(|metric| {
            metric
                .get_label()
                .iter()
                .any(|pair| pair.name() == "reason" && pair.value() == reason)
        })
        .map(|metric| metric.get_counter().value())
        .sum()
}

/// `velo_wire_peers` counts each registered peer once, under the wire it
/// speaks, or `none` without a marker. Registering a peer again does not
/// count it twice, and unregistering it takes it out.
#[tokio::test]
async fn the_gauge_counts_registered_peers_by_wire() {
    let (local, registry) = node_with_metrics().await;
    let other = node(None, false).await;

    local.register_peer(other.peer_info()).unwrap();
    local.register_peer(other.peer_info()).unwrap();
    let unmarked = with_marker(&other.peer_info(), InstanceId::new_v4(), None);
    local.register_peer(unmarked.clone()).unwrap();
    let newer = with_marker(
        &other.peer_info(),
        InstanceId::new_v4(),
        Some(marker(24, 23)),
    );
    local.register_peer(newer.clone()).unwrap();
    let counts =
        |registry| [WIRE.to_string().as_str(), "none", "24"].map(|wire| wire_peers(registry, wire));
    assert_eq!(counts(&registry), [1.0, 1.0, 1.0]);

    local.unregister_peer(other.instance_id());
    local.unregister_peer(unmarked.instance_id());
    local.unregister_peer(newer.instance_id());
    assert_eq!(counts(&registry), [0.0, 0.0, 0.0]);

    close(&[&local, &other]).await;
}

/// A peer that registers again with another wire moves to that wire's series,
/// and unregistering it leaves neither behind.
#[tokio::test]
async fn a_peer_that_changes_its_wire_moves_between_series() {
    let (local, registry) = node_with_metrics().await;
    let other = node(None, false).await;
    let id = other.instance_id();
    let own = WIRE.to_string();
    let counts = || [own.as_str(), "24"].map(|wire| wire_peers(&registry, wire));

    let newer = with_marker(&other.peer_info(), id, Some(marker(24, 23)));
    local.register_peer(newer).unwrap();
    assert_eq!(counts(), [0.0, 1.0]);
    local.register_peer(other.peer_info()).unwrap();
    assert_eq!(counts(), [1.0, 0.0]);
    local.unregister_peer(id);
    assert_eq!(counts(), [0.0, 0.0]);

    close(&[&local, &other]).await;
}

/// Every `velo_wire_peers` series in `registry`, by its `wire` label. A series
/// stays after its gauge returns to zero.
fn wire_labels(registry: &prometheus::Registry) -> Vec<String> {
    registry
        .gather()
        .iter()
        .filter(|family| family.name() == "velo_wire_peers")
        .flat_map(|family| family.get_metric())
        .flat_map(|metric| metric.get_label())
        .filter(|pair| pair.name() == "wire")
        .map(|pair| pair.value().to_string())
        .collect()
}

/// A wire past the labeled range counts under `other`. The peer picks its
/// wire, and a series stays in the registry after its gauge returns to zero,
/// so a label per value would let one peer grow the registry without bound.
#[tokio::test]
async fn a_wire_past_the_labeled_range_counts_as_other() {
    let (local, registry) = node_with_metrics().await;
    let other = node(None, false).await;
    let far = InstanceId::new_v4();

    for wire in [u32::MAX, u32::MAX - 1] {
        let peer = with_marker(&other.peer_info(), far, Some(marker(wire, OLDEST)));
        local.register_peer(peer).unwrap();
        assert_eq!(wire_peers(&registry, "other"), 1.0, "wire {wire}");
    }
    local.unregister_peer(far);
    assert_eq!(wire_peers(&registry, "other"), 0.0);
    assert_eq!(wire_labels(&registry), ["other"]);

    close(&[&local, &other]).await;
}

/// Log lines a subscriber wrote.
#[derive(Clone, Default)]
struct CapturedLogs(Arc<parking_lot::Mutex<Vec<u8>>>);

impl CapturedLogs {
    fn count(&self, needle: &str) -> usize {
        String::from_utf8_lossy(&self.0.lock())
            .matches(needle)
            .count()
    }
}

impl std::io::Write for CapturedLogs {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for CapturedLogs {
    type Writer = CapturedLogs;
    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

/// Marks the child process that `logs_in_child` starts.
const LOG_CHILD: &str = "VELO_WIRE_LOG_TEST_CHILD";

/// Reruns `test` alone in a child process with a global subscriber at `WARN`,
/// and returns `None` in the parent once the child passes.
///
/// `tracing` caches per callsite whether a subscriber wants its events. In the
/// shared test binary, a parallel thread with no subscriber can register the
/// callsite while only one dispatcher exists and cache "never" for every
/// thread. In the child no other test runs, and the subscriber is global, so
/// every thread sees it.
fn logs_in_child(test: &str) -> Option<CapturedLogs> {
    if std::env::var_os(LOG_CHILD).is_some() {
        let logs = CapturedLogs::default();
        tracing::subscriber::set_global_default(
            tracing_subscriber::fmt()
                .with_writer(logs.clone())
                .with_max_level(tracing::Level::WARN)
                .with_ansi(false)
                .finish(),
        )
        .expect("the child process sets the only global subscriber");
        return Some(logs);
    }
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", test, "--nocapture", "--test-threads=1"])
        .env(LOG_CHILD, "1")
        .output()
        .expect("run the test in a child process");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "{test} failed in its child process:\n{stdout}\n{stderr}"
    );
    assert!(
        stdout.contains("1 passed"),
        "the child process ran no test named {test}:\n{stdout}"
    );
    None
}

/// A peer with no marker, or with a wire the next release refuses, is warned
/// about once per peer instance, however often it registers again. A peer on
/// this line is not warned about.
#[tokio::test]
async fn an_old_peer_is_warned_about_once() {
    let Some(warnings) = logs_in_child("wire_compat_tests::an_old_peer_is_warned_about_once")
    else {
        return;
    };
    let local = node(None, false).await;
    let other = node(None, false).await;

    let unmarked = with_marker(&other.peer_info(), InstanceId::new_v4(), None);
    let older = with_marker(
        &other.peer_info(),
        InstanceId::new_v4(),
        Some(marker(22, 21)),
    );
    for _ in 0..3 {
        local.register_peer(unmarked.clone()).unwrap();
        local.register_peer(older.clone()).unwrap();
        local.register_peer(other.peer_info()).unwrap();
    }

    assert_eq!(warnings.count("no velo wire marker"), 1);
    assert_eq!(warnings.count("velo 0.24 will refuse it"), 1);
    assert_eq!(
        warnings.count("WARN"),
        2,
        "a peer on this line is not warned about"
    );

    close(&[&local, &other]).await;
}

/// A backend that goes away counts its peers out of `velo_wire_peers`.
///
/// Nothing unregisters the peers left at shutdown, and the gauge can outlive
/// the node: two nodes can share one `VeloMetrics`, and a process can build
/// a new `Velo` on the old registry. Without the count-out, the gauge keeps
/// peers no node holds.
#[tokio::test]
async fn a_dropped_node_counts_its_peers_out() {
    let registry = prometheus::Registry::new();
    let metrics = Arc::new(crate::observability::VeloMetrics::register(&registry).unwrap());
    let build = || {
        Velo::builder()
            .metrics(Arc::clone(&metrics))
            .add_transport(crate::learned_peer_tests::tcp_transport())
            .build()
    };
    let leaving = build().await.unwrap();
    let staying = build().await.unwrap();
    let peer = node(None, false).await;
    leaving.register_peer(peer.peer_info()).unwrap();
    staying.register_peer(peer.peer_info()).unwrap();
    let wire = WIRE.to_string();
    assert_eq!(wire_peers(&registry, &wire), 2.0);

    close(&[&leaving]).await;
    drop(leaving);
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while wire_peers(&registry, &wire) != 1.0 && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        wire_peers(&registry, &wire),
        1.0,
        "the dropped node's peer is still counted"
    );

    close(&[&staying, &peer]).await;
}

/// `velo_wire_refusals_total` counts incompatible and undecodable markers,
/// including an inbound `_hello` from a peer the receiver has no route back to.
#[tokio::test]
async fn wire_refusals_are_counted_by_reason() {
    let (receiver, registry) = node_with_metrics().await;
    let sender = node(None, false).await;

    let incompatible = with_marker(
        &sender.peer_info(),
        InstanceId::new_v4(),
        Some(marker(25, 24)),
    );
    receiver.register_peer(incompatible).unwrap_err();
    let garbled = with_marker(&sender.peer_info(), InstanceId::new_v4(), Some(vec![0xc1]));
    receiver.register_peer(garbled).unwrap_err();
    receiver.register_peer(sender.peer_info()).unwrap();
    receiver.unregister_peer(sender.instance_id());
    assert_eq!(wire_refusals(&registry, "incompatible"), 1.0);
    assert_eq!(wire_refusals(&registry, "invalid_marker"), 1.0);

    // Sender knows receiver, receiver does not know sender: `_hello` cannot
    // route its error reply back, so the counter on the receiver is the signal.
    sender.register_peer(receiver.peer_info()).unwrap();
    let unroutable = with_marker(
        &sender.peer_info(),
        sender.instance_id(),
        Some(marker(25, 24)),
    );
    let payload = serde_json::to_vec(&HelloRequest {
        peer_info: unroutable,
    })
    .unwrap();
    let _ = tokio::time::timeout(
        Duration::from_millis(100),
        sender
            .messenger()
            .unary_streaming("_hello")
            .raw_payload(Bytes::from(payload))
            .instance(receiver.instance_id())
            .send(),
    )
    .await;
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while wire_refusals(&registry, "incompatible") < 2.0 && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(wire_refusals(&registry, "incompatible"), 2.0);
    // Summed over every label, so the check holds wherever a refused peer
    // would have been counted.
    let counted: f64 = wire_labels(&registry)
        .iter()
        .map(|wire| wire_peers(&registry, wire))
        .sum();
    assert_eq!(
        counted, 0.0,
        "a refused peer was counted in velo_wire_peers"
    );

    close(&[&receiver, &sender]).await;
}
