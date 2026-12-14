// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

use super::capped_fetch::CappedUds;
use super::{DEADLINE, Kind, Node, node, pair, shutdown, traffic, transport};
use bytes::Bytes;
use prometheus::Registry;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::sync::oneshot;
use velo::ext::{PeerInfo, Transport, WorkerAddress};
use velo::observability::VeloMetrics;
use velo::observability::test_helpers::MetricSnapshot;
use velo::{DataHandle, Handler, OwnedHandle, ReadError, ShutdownPolicy, Velo};

fn reply_reroutes(reg: &Registry) -> u64 {
    let mut total = 0;
    for family in reg.gather() {
        if family.name() != "velo_transport_reply_reroutes_total" {
            continue;
        }
        for metric in family.get_metric() {
            total += metric.get_counter().value() as u64;
        }
    }
    total
}

fn response_bytes(reg: &Registry, transport: &str) -> u64 {
    reg.gather()
        .into_iter()
        .find(|f| f.name() == "velo_transport_frame_bytes_total")
        .map(|f| {
            f.get_metric()
                .iter()
                .filter(|m| {
                    [
                        ("transport", transport),
                        ("direction", "outbound"),
                        ("message_type", "response"),
                    ]
                    .into_iter()
                    .all(|(name, value)| {
                        m.get_label()
                            .iter()
                            .any(|label| label.name() == name && label.value() == value)
                    })
                })
                .map(|m| m.get_counter().value() as u64)
                .sum::<u64>()
        })
        .unwrap_or(0)
}

async fn node_with_transports(transports: Vec<Arc<dyn Transport>>) -> Node {
    let reg = Registry::new();
    let mut builder = Velo::builder()
        .mux_only()
        .metrics(Arc::new(VeloMetrics::register(&reg).unwrap()));
    for t in transports {
        builder = builder.add_transport(t);
    }
    let velo = builder.build().await.unwrap();
    velo.register_handler(
        Handler::unary_handler("echo_len", |c| {
            Ok(Some(Bytes::from(c.payload.len().to_le_bytes().to_vec())))
        })
        .build(),
    )
    .unwrap();
    Node {
        velo,
        reg,
        notes: Arc::new(AtomicU64::new(0)),
    }
}

/// When the receiver has the sender registered only on TCP, a staged call named
/// on UDS must not fetch over TCP. The fetch fails on UDS instead. The
/// receiver's drop of the sender's reference is the one message TCP carries,
/// so the sender frees the payload at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_staged_fetch_does_not_leave_a_named_route() {
    let dir = tempfile::tempdir().unwrap();
    let (a, b) = pair(&dir, &[Kind::Tcp, Kind::Uds], &[Kind::Tcp, Kind::Uds]).await;
    let a_id = a.velo.instance_id();
    let b_id = b.velo.instance_id();
    a.velo.available_handlers(b_id).await.unwrap();
    b.velo.available_handlers(a_id).await.unwrap();

    let info = a.velo.peer_info();
    let tcp = info.worker_address().get_entry("tcp").unwrap().unwrap();
    let filtered = rmp_serde::to_vec(&BTreeMap::from([("tcp", tcp)])).unwrap();
    b.velo
        .register_peer(PeerInfo::new(
            a_id,
            WorkerAddress::from_encoded(Bytes::from(filtered)),
        ))
        .unwrap();
    assert_eq!(b.velo.peer_transports(a_id), Some(vec!["tcp".into()]));

    let mut response = None;
    let seen = traffic(&a.reg, &b.reg, async {
        response = Some(
            a.velo
                .unary("echo_len")
                .unwrap()
                .transport("uds")
                .raw_payload(Bytes::from(vec![1; 300 * 1024]))
                .instance(b_id)
                .timeout(DEADLINE)
                .send()
                .await,
        );
        // The drop leaves from a detached task, so wait for the free.
        while active_slots(&a.reg) != 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    assert!(
        response.as_ref().is_some_and(Result::is_err),
        "expected fetch refusal without UDS reverse route, got {response:?}"
    );
    assert_eq!(seen.a_to_b.get(&("uds".into(), "message".into())), Some(&1));
    assert_eq!(
        seen.b_to_a.get(&("tcp".into(), "message".into())),
        Some(&1),
        "TCP carried more than the reference drop for a staged UDS call. Result: \
         {response:?}",
    );
    shutdown([&a, &b]).await;
}

/// Named cells of the staged-route matrix: symmetric and asymmetric transport
/// order, wide and capped outbound route at the owner. Every frame both ways
/// stays on the named transport, and no frame exceeds its transport's limit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_staged_frame_follows_the_call_route() {
    let len = 300 * 1024;
    let narrow = 128 * 1024;
    let expected = "uds";
    for asymmetric in [false, true] {
        for capped in [false, true] {
            let cell = format!("named=true asymmetric={asymmetric} capped={capped}");
            let dir = tempfile::tempdir().unwrap();
            let wrap = |kind, key: &str| {
                let capacity = if capped && key == expected {
                    narrow
                } else {
                    usize::MAX
                };
                CappedUds::new(transport(kind, &dir), capacity)
            };
            let (tcp, uds) = (wrap(Kind::Tcp, "tcp"), wrap(Kind::Uds, "uds"));
            let caller = node_with_transports(vec![tcp.clone(), uds.clone()]).await;
            let order = if asymmetric {
                [Kind::Uds, Kind::Tcp]
            } else {
                [Kind::Tcp, Kind::Uds]
            };
            let receiver = node(&dir, &order).await;
            caller
                .velo
                .register_peer(receiver.velo.peer_info())
                .unwrap();
            receiver
                .velo
                .register_peer(caller.velo.peer_info())
                .unwrap();
            let id = receiver.velo.instance_id();

            let seen = traffic(&caller.reg, &receiver.reg, async {
                let call = caller
                    .velo
                    .unary("echo_len")
                    .unwrap()
                    .raw_payload(Bytes::from(vec![1; len]))
                    .instance(id)
                    .timeout(DEADLINE)
                    .transport(expected);
                let reply = tokio::time::timeout(DEADLINE + Duration::from_secs(1), call.send())
                    .await
                    .unwrap_or_else(|_| panic!("{cell}: the call timed out"))
                    .unwrap_or_else(|e| panic!("{cell}: the call failed: {e:#}"));
                assert_eq!(&reply[..], &len.to_le_bytes(), "{cell}");
                // The receiver sends its done after the handler has the
                // bytes. The owner frees the slot when it takes the done.
                while active_slots(&caller.reg) != 0 {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await;
            assert_eq!(seen.transports(), vec![expected.to_string()], "{cell}");
            for capped_t in [&tcp, &uds] {
                assert_eq!(
                    capped_t.rejected_bytes.load(Ordering::Relaxed),
                    0,
                    "{cell}: a frame was too large for its transport"
                );
            }
            let fetches = seen
                .b_to_a
                .get(&(expected.into(), "message".into()))
                .copied()
                .unwrap_or(0);
            let chunks = if capped { len.div_ceil(narrow - 64) } else { 1 };
            assert!(
                fetches as usize >= 2 + chunks,
                "{cell}: {fetches} fetch messages for {chunks} chunks"
            );
            shutdown([&caller, &receiver]).await;
        }
    }
}

/// When the owner loses the reader's arrival transport after granting
/// `_rv_attach` and before answering `_rv_chunk`, strict replies refuse to
/// move the staged chunks onto TCP and return a short error reply instead.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn staged_bytes_do_not_reroute_after_the_owner_loses_the_named_route() {
    let dir = tempfile::tempdir().unwrap();
    let owner = node(&dir, &[Kind::Tcp, Kind::Uds]).await;
    let consumer_uds = CappedUds::new(transport(Kind::Uds, &dir), 1024 * 1024);
    let consumer =
        node_with_transports(vec![transport(Kind::Tcp, &dir), consumer_uds.clone()]).await;
    let owner_id = owner.velo.instance_id();
    let consumer_id = consumer.velo.instance_id();
    owner.velo.register_peer(consumer.velo.peer_info()).unwrap();
    consumer.velo.register_peer(owner.velo.peer_info()).unwrap();
    owner.velo.available_handlers(consumer_id).await.unwrap();
    consumer.velo.available_handlers(owner_id).await.unwrap();

    let info = consumer.velo.peer_info();
    let tcp = info.worker_address().get_entry("tcp").unwrap().unwrap();
    let filtered = rmp_serde::to_vec(&BTreeMap::from([("tcp", tcp)])).unwrap();
    let filtered_peer = PeerInfo::new(
        consumer_id,
        WorkerAddress::from_encoded(Bytes::from(filtered)),
    );
    // The consumer's 1st outbound UDS message is `_rv_attach` (which the owner
    // grants on UDS) and its 2nd is `_rv_chunk`. Drop UDS on the owner right
    // before `_rv_chunk` leaves the consumer so only `_rv_chunk`'s strict reply
    // keeps the 300 KiB chunk off TCP.
    let owner_velo = owner.velo.clone();
    *consumer_uds.before_message.lock() = Some((
        2,
        Box::new(move || {
            owner_velo.register_peer(filtered_peer).unwrap();
            assert_eq!(
                owner_velo.peer_transports(consumer_id),
                Some(vec!["tcp".into()])
            );
        }),
    ));

    let before = response_bytes(&owner.reg, "tcp");
    let len = 300 * 1024;
    let mut response = None;
    let seen = traffic(&owner.reg, &consumer.reg, async {
        response = Some(
            owner
                .velo
                .unary("echo_len")
                .unwrap()
                .transport("uds")
                .raw_payload(Bytes::from(vec![1; len]))
                .instance(consumer_id)
                .timeout(DEADLINE)
                .send()
                .await,
        );
    })
    .await;
    assert!(
        response.as_ref().is_some_and(Result::is_err),
        "expected strict reply failure after losing UDS route mid-transfer, got {response:?}"
    );
    assert_eq!(seen.a_to_b.get(&("uds".into(), "message".into())), Some(&1));
    assert!(
        seen.b_to_a
            .get(&("uds".into(), "message".into()))
            .copied()
            .unwrap_or(0)
            >= 2,
        "expected both _rv_attach and _rv_chunk on UDS: {:?}",
        seen.b_to_a
    );
    let rerouted_bytes = response_bytes(&owner.reg, "tcp") - before;
    assert!(
        rerouted_bytes < len as u64,
        "TCP carried {rerouted_bytes} response bytes for a staged UDS call. Result: {response:?}",
    );
    shutdown([&owner, &consumer]).await;
}

/// A done refused at admission on the named route is sent again, and the
/// receiver keeps the payload it took.
///
/// The receiver of a named staged send takes the payload over the named
/// transport, UDS, and ends its attach there with a done. Here UDS fails the
/// admission of the first done. The done's second attempt goes over UDS
/// too, and the owner drops the reference when it takes it. The call has an
/// hour to run, so a free inside the wait is the done's, not the hand-off
/// deadline's. Nothing of the take goes over TCP, the receiver's primary.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_done_refused_at_admission_on_the_named_route_is_sent_again() {
    let dir = tempfile::tempdir().unwrap();
    let uds = CappedUds::new(transport(Kind::Uds, &dir), 1024 * 1024);
    let receiver = node_with_transports(vec![transport(Kind::Tcp, &dir), uds.clone()]).await;
    let sender = node(&dir, &[Kind::Tcp, Kind::Uds]).await;
    sender
        .velo
        .register_peer(receiver.velo.peer_info())
        .unwrap();
    receiver
        .velo
        .register_peer(sender.velo.peer_info())
        .unwrap();
    *uds.refuse_first.lock() = Some((b"_rv_done", 0));
    let tcp_messages = || {
        MetricSnapshot::from_registry(&receiver.reg).counter_sum(
            "velo_transport_frames_total",
            &[
                ("transport", "tcp"),
                ("direction", "outbound"),
                ("message_type", "message"),
            ],
        )
    };
    let tcp_before = tcp_messages();

    let len = 300 * 1024;
    let reply = sender
        .velo
        .unary("echo_len")
        .unwrap()
        .transport("uds")
        .raw_payload(Bytes::from(vec![0x3c; len]))
        .instance(receiver.velo.instance_id())
        .timeout(Duration::from_secs(3600))
        .send()
        .await
        .expect("the receiver dropped a payload that it had taken");
    assert_eq!(&reply[..], &len.to_le_bytes());
    // A take by chunks replies before its done leaves, so wait for the free.
    let deadline = tokio::time::Instant::now() + DEADLINE;
    while active_slots(&sender.reg) != 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the sender kept the staged payload: no done reached it"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let on_uds = uds.refuse_first.lock().map_or(0, |(_, seen)| seen);
    let on_tcp = tcp_messages() - tcp_before;
    assert_eq!(
        (on_uds, on_tcp),
        (2, 0.0),
        "the done must go twice, over UDS: UDS was given {on_uds} dones, and TCP sent \
         {on_tcp} message frames"
    );
    shutdown([&sender, &receiver]).await;
}

/// When the receiver of a named staged send loses the named route after
/// `_rv_attach`, its chunk pull fails on that route. Its done and its
/// `_rv_ref_drop` then go once more with no route, over TCP, so the sender
/// frees the payload at once.
///
/// The wait is half the attach timeout and far below the hand-off timeout,
/// so only those two calls can free the payload in time.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_receiver_that_loses_the_named_route_ends_its_holds_over_the_primary() {
    let dir = tempfile::tempdir().unwrap();
    let uds = CappedUds::new(transport(Kind::Uds, &dir), 1024 * 1024);
    let sender = node_with_transports(vec![transport(Kind::Tcp, &dir), uds.clone()]).await;
    let receiver = node(&dir, &[Kind::Tcp, Kind::Uds]).await;
    let sender_id = sender.velo.instance_id();
    let receiver_id = receiver.velo.instance_id();
    sender
        .velo
        .register_peer(receiver.velo.peer_info())
        .unwrap();
    receiver
        .velo
        .register_peer(sender.velo.peer_info())
        .unwrap();
    sender.velo.available_handlers(receiver_id).await.unwrap();
    receiver.velo.available_handlers(sender_id).await.unwrap();

    // The sender's next response over UDS answers the receiver's attach.
    let info = sender.velo.peer_info();
    let tcp = info.worker_address().get_entry("tcp").unwrap().unwrap();
    let encoded = rmp_serde::to_vec(&BTreeMap::from([("tcp", tcp)])).unwrap();
    let tcp_only_sender =
        PeerInfo::new(sender_id, WorkerAddress::from_encoded(Bytes::from(encoded)));
    let peer = receiver.velo.clone();
    *uds.before_response.lock() = Some(Box::new(move || {
        peer.register_peer(tcp_only_sender).unwrap();
        assert_eq!(peer.peer_transports(sender_id), Some(vec!["tcp".into()]));
    }));
    let tcp_messages = || {
        MetricSnapshot::from_registry(&receiver.reg).counter_sum(
            "velo_transport_frames_total",
            &[
                ("transport", "tcp"),
                ("direction", "outbound"),
                ("message_type", "message"),
            ],
        )
    };
    let tcp_before = tcp_messages();

    let reply = sender
        .velo
        .unary("echo_len")
        .unwrap()
        .transport("uds")
        .raw_payload(Bytes::from(vec![0x3c; 300 * 1024]))
        .instance(receiver_id)
        .timeout(DEADLINE)
        .send()
        .await;
    assert!(
        reply.is_err(),
        "the receiver read over a lost route: {reply:?}"
    );
    let freed = tokio::time::timeout(Duration::from_secs(5), async {
        while active_slots(&sender.reg) != 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    let on_tcp = tcp_messages() - tcp_before;
    shutdown([&sender, &receiver]).await;
    assert!(freed.is_ok(), "the sender kept the payload");
    assert_eq!(
        on_tcp, 2.0,
        "the done and the reference drop must each go once over TCP"
    );
}

/// When the reader loses its pinned route after `_rv_attach`, the
/// `_rv_chunk` pull fails without leaving the route, and the done takes one
/// unrouted retry over the primary, so the attach ends at once.
///
/// The wait for the attach to end is half the owner's attach timeout, so
/// only the done can end it in time.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lost_route_after_attach_still_ends_the_attach() {
    let dir = tempfile::tempdir().unwrap();
    let uds = CappedUds::new(transport(Kind::Uds, &dir), 1024 * 1024);
    let owner = node_with_transports(vec![transport(Kind::Tcp, &dir), uds.clone()]).await;
    let consumer = node(&dir, &[Kind::Uds, Kind::Tcp]).await;
    let owner_id = owner.velo.instance_id();
    owner.velo.register_peer(consumer.velo.peer_info()).unwrap();
    consumer.velo.register_peer(owner.velo.peer_info()).unwrap();
    consumer.velo.available_handlers(owner_id).await.unwrap();

    let original = owner.velo.peer_info();
    let tcp = original.worker_address().get_entry("tcp").unwrap().unwrap();
    let encoded = rmp_serde::to_vec(&BTreeMap::from([("tcp", tcp)])).unwrap();
    let tcp_only_owner = PeerInfo::new(owner_id, WorkerAddress::from_encoded(Bytes::from(encoded)));
    let peer = consumer.velo.clone();
    *uds.before_response.lock() = Some(Box::new(move || {
        peer.register_peer(tcp_only_owner).unwrap();
        assert_eq!(peer.peer_transports(owner_id), Some(vec!["tcp".into()]));
    }));

    let before_tcp_resp = response_bytes(&owner.reg, "tcp");
    let anchor = owner.velo.data_anchor(Bytes::from(vec![7; 300 * 1024]));
    let handle = anchor.handle();
    let mut result = None;
    let seen = traffic(&consumer.reg, &owner.reg, async {
        result = Some(
            tokio::time::timeout(DEADLINE, consumer.velo.get(handle).bytes())
                .await
                .expect("get reached no result before its deadline"),
        );
    })
    .await;
    let result = result.unwrap();
    assert!(
        matches!(result, Err(ReadError::Transport { .. })),
        "the pull must fail on the lost route: {result:?}"
    );
    assert_eq!(seen.a_to_b.get(&("uds".into(), "message".into())), Some(&1));
    // The one unrouted done. No chunk pull leaves the pinned route.
    assert_eq!(
        seen.a_to_b.get(&("tcp".into(), "message".into())),
        Some(&1),
        "expected only the one unrouted done on TCP",
    );
    assert!(
        response_bytes(&owner.reg, "tcp") - before_tcp_resp < 1024,
        "owner-to-consumer TCP response bytes exceeded 1024"
    );
    let ended = tokio::time::timeout(Duration::from_secs(5), async {
        while owner
            .velo
            .staged_holds(handle)
            .is_some_and(|held| held.attaches != 0)
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    assert!(ended.is_ok(), "the undeliverable done left the attach");
    let held = owner
        .velo
        .staged_holds(handle)
        .expect("the anchor holds the payload");
    assert!(held.owner, "the done took the owner's hold: {held:?}");
    drop(anchor);
    assert_eq!(owner.velo.staged_payload_len(handle), None);
    shutdown([&owner, &consumer]).await;
}

/// An unnamed `get` is not strict, so when the owner loses the arrival
/// transport during `_rv_attach`, the reply falls back to the owner's primary
/// transport and the transfer succeeds.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unnamed_get_whose_owner_loses_the_arrival_transport_is_answered_over_the_primary() {
    let dir = tempfile::tempdir().unwrap();
    let uds = CappedUds::new(transport(Kind::Uds, &dir), 1024 * 1024);
    let owner = node_with_transports(vec![transport(Kind::Tcp, &dir), uds.clone()]).await;
    let consumer = node(&dir, &[Kind::Uds, Kind::Tcp]).await;
    let consumer_id = consumer.velo.instance_id();
    owner.velo.register_peer(consumer.velo.peer_info()).unwrap();
    consumer.velo.register_peer(owner.velo.peer_info()).unwrap();

    let info = consumer.velo.peer_info();
    let tcp = info.worker_address().get_entry("tcp").unwrap().unwrap();
    let filtered = rmp_serde::to_vec(&BTreeMap::from([("tcp", tcp)])).unwrap();
    let tcp_only_consumer = PeerInfo::new(
        consumer_id,
        WorkerAddress::from_encoded(Bytes::from(filtered)),
    );
    let owner_velo = owner.velo.clone();
    *uds.on_max_message_size.lock() = Some(Box::new(move || {
        owner_velo.register_peer(tcp_only_consumer).unwrap();
        assert_eq!(
            owner_velo.peer_transports(consumer_id),
            Some(vec!["tcp".into()])
        );
    }));

    let data = Bytes::from(vec![0xab; 300 * 1024]);
    let anchor = owner.velo.data_anchor(data.clone());
    let fetched = tokio::time::timeout(DEADLINE, consumer.velo.get(anchor.handle()).bytes())
        .await
        .expect("get timed out")
        .expect("unnamed get must succeed via primary fallback");
    assert_eq!(fetched, data);
    assert!(
        reply_reroutes(&owner.reg) >= 1,
        "expected at least one reply reroute on owner"
    );
    drop(anchor);
    shutdown([&owner, &consumer]).await;
}

/// When a strict attach reply is refused with `NotServedByPeer` and the
/// ordinary fallback transport is tiny (32 B), `send_refused_reply` cuts the
/// replacement error text to fit the fallback transport so the caller fails
/// at once instead of hanging.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_strict_refusal_is_answered_within_a_small_fallback() {
    let dir = tempfile::tempdir().unwrap();
    let uds = CappedUds::new(transport(Kind::Uds, &dir), 1024 * 1024);
    let owner = node_with_transports(vec![
        CappedUds::new(transport(Kind::Tcp, &dir), 32),
        uds.clone(),
    ])
    .await;
    let consumer = node(&dir, &[Kind::Uds, Kind::Tcp]).await;
    let consumer_id = consumer.velo.instance_id();
    owner.velo.register_peer(consumer.velo.peer_info()).unwrap();
    consumer.velo.register_peer(owner.velo.peer_info()).unwrap();

    let info = consumer.velo.peer_info();
    let tcp = info.worker_address().get_entry("tcp").unwrap().unwrap();
    let filtered = rmp_serde::to_vec(&BTreeMap::from([("tcp", tcp)])).unwrap();
    let tcp_only_consumer = PeerInfo::new(
        consumer_id,
        WorkerAddress::from_encoded(Bytes::from(filtered)),
    );
    let owner_velo = owner.velo.clone();
    *uds.on_max_message_size.lock() = Some(Box::new(move || {
        owner_velo.register_peer(tcp_only_consumer).unwrap();
        assert_eq!(
            owner_velo.peer_transports(consumer_id),
            Some(vec!["tcp".into()])
        );
    }));

    let len = 300 * 1024;
    let anchor = owner.velo.data_anchor(Bytes::from(vec![0xab; len]));
    let _error = tokio::time::timeout(
        Duration::from_secs(2),
        consumer.velo.get(anchor.handle()).transport("uds").bytes(),
    )
    .await
    .expect("the named get timed out")
    .expect_err("the named get must fail when the strict attach reply is refused");
    drop(anchor);
    // The owner granted the attach that its reply could not carry, so the
    // attach stays live until its deadline, and it would hold a bounded
    // drain to its cutoff.
    owner
        .velo
        .shutdown(ShutdownPolicy::Timeout(Duration::from_millis(200)))
        .await;
    consumer
        .velo
        .shutdown(ShutdownPolicy::Timeout(Duration::from_secs(2)))
        .await;
}

pub(super) fn active_slots(reg: &Registry) -> u64 {
    reg.gather()
        .into_iter()
        .find(|f| f.name() == "velo_rendezvous_active_slots")
        .and_then(|f| f.get_metric().first().map(|m| m.get_gauge().value() as u64))
        .unwrap_or(0)
}

/// A peer learned only through `_hello` carries its capabilities in its
/// `PeerInfo`, so the responder can send a 1 MiB named staged call back to it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_peer_learned_by_hello_keeps_its_routed_fetch_support() {
    let dir = tempfile::tempdir().unwrap();
    let a = node(&dir, &[Kind::Tcp, Kind::Uds]).await;
    let b = node(&dir, &[Kind::Tcp, Kind::Uds]).await;
    a.velo.register_peer(b.velo.peer_info()).unwrap();
    assert!(b.velo.peer_transports(a.velo.instance_id()).is_none());

    // A makes a small unnamed call to B so B learns A via `_hello`.
    let reply = a
        .velo
        .unary("echo_len")
        .unwrap()
        .raw_payload(Bytes::from_static(b"hi"))
        .instance(b.velo.instance_id())
        .timeout(DEADLINE)
        .send()
        .await
        .unwrap();
    assert_eq!(&reply[..], &2usize.to_le_bytes());

    let len = 1024 * 1024;
    let seen = traffic(&b.reg, &a.reg, async {
        let reply = b
            .velo
            .unary("echo_len")
            .unwrap()
            .transport("uds")
            .raw_payload(Bytes::from(vec![0x5a; len]))
            .instance(a.velo.instance_id())
            .timeout(DEADLINE)
            .send()
            .await
            .unwrap();
        assert_eq!(&reply[..], &len.to_le_bytes());
        // Count the done too: it leaves after the handler has the bytes.
        while active_slots(&b.reg) != 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    assert_eq!(seen.transports(), vec!["uds".to_string()]);
    shutdown([&a, &b]).await;
}

/// Holds the owner's first chunk answer until the returned sender lets it
/// go. The receiver fires once the answer is held.
pub(super) fn hold_first_chunk(
    uds: &CappedUds,
) -> (oneshot::Receiver<()>, std::sync::mpsc::Sender<()>) {
    let (reached, started) = oneshot::channel();
    let (resume, pause) = std::sync::mpsc::channel::<()>();
    *uds.hold_chunk.lock() = Some(Box::new(move || {
        reached.send(()).unwrap();
        pause.recv_timeout(Duration::from_secs(8)).unwrap();
    }));
    (started, resume)
}

/// Whether the attaches on `handle` reach `count` within half the owner's
/// attach timeout, so that no attach can expire in the wait.
async fn attaches_reach(owner: &Node, handle: DataHandle, count: usize) -> bool {
    tokio::time::timeout(Duration::from_secs(5), async {
        while owner
            .velo
            .staged_holds(handle)
            .is_some_and(|held| held.attaches != count)
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .is_ok()
}

/// A `get` cancelled while a chunk pull is in flight ends its attach with an
/// abandoned done, and the owner's hold stays.
///
/// The read's task outlives the caller. It takes the held chunk answer, sees
/// that the caller left, and sends the done.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_get_cancelled_during_a_pull_ends_its_attach() {
    let dir = tempfile::tempdir().unwrap();
    let uds = CappedUds::new(transport(Kind::Uds, &dir), 1024 * 1024);
    let owner = node_with_transports(vec![uds.clone()]).await;
    let reader = node(&dir, &[Kind::Uds]).await;
    owner.velo.register_peer(reader.velo.peer_info()).unwrap();
    reader.velo.register_peer(owner.velo.peer_info()).unwrap();
    let anchor = owner.velo.data_anchor(Bytes::from(vec![1; 300 * 1024]));
    let handle = anchor.handle();
    let (started, resume) = hold_first_chunk(&uds);
    let client = reader.velo.clone();
    let read = tokio::spawn(async move { client.get(handle).bytes().await });
    tokio::time::timeout(DEADLINE, started)
        .await
        .unwrap()
        .unwrap();
    assert!(attaches_reach(&owner, handle, 1).await);
    read.abort();
    assert!(read.await.unwrap_err().is_cancelled());
    resume.send(()).unwrap();
    let ended = attaches_reach(&owner, handle, 0).await;
    let held = owner.velo.staged_holds(handle);
    shutdown([&owner, &reader]).await;
    assert!(ended, "the attach outlived a get cancelled during a pull");
    assert!(
        held.is_some_and(|held| held.owner),
        "the abandoned done took the owner's hold: {held:?}"
    );
}

/// A `take` cancelled while a chunk pull is in flight sends an abandoned
/// done, so its attach ends and its reference stays. A later take with the
/// same reference reads the bytes and frees the payload.
///
/// The payload is two chunks, so the read's task sees that the caller left
/// before it pulls the second one. The `get` test above has one chunk, and
/// sees it after the last one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_take_cancelled_during_a_pull_keeps_its_reference() {
    let dir = tempfile::tempdir().unwrap();
    let uds = CappedUds::new(transport(Kind::Uds, &dir), 1024 * 1024);
    let owner = node_with_transports(vec![uds.clone()]).await;
    let reader = node(&dir, &[Kind::Uds]).await;
    owner.velo.register_peer(reader.velo.peer_info()).unwrap();
    reader.velo.register_peer(owner.velo.peer_info()).unwrap();
    let data = Bytes::from(vec![1; 600 * 1024]);
    let anchor = owner.velo.data_anchor(data.clone());
    let handle = anchor.handle();
    // Two copies of one reference: the cancelled take consumes the first.
    let wire = anchor.hand_off(Duration::from_secs(3600)).into_wire();
    drop(anchor);
    let (started, resume) = hold_first_chunk(&uds);
    let client = reader.velo.clone();
    let owned = OwnedHandle::from_wire(&wire).unwrap();
    let read = tokio::spawn(async move { client.take(owned).bytes().await });
    tokio::time::timeout(DEADLINE, started)
        .await
        .unwrap()
        .unwrap();
    read.abort();
    assert!(read.await.unwrap_err().is_cancelled());
    resume.send(()).unwrap();
    assert!(
        attaches_reach(&owner, handle, 0).await,
        "the attach outlived a take cancelled during a pull"
    );
    let held = owner
        .velo
        .staged_holds(handle)
        .expect("the reference holds the payload");
    assert_eq!((held.owner, held.refs), (false, 1), "{held:?}");

    let spare = OwnedHandle::from_wire(&wire).unwrap();
    let bytes = tokio::time::timeout(DEADLINE, reader.velo.take(spare).bytes())
        .await
        .expect("the second take timed out")
        .expect("the reference survived the cancelled take");
    assert!(bytes == data);
    // A take by chunks replies before its done leaves, so wait for the free.
    let freed = tokio::time::timeout(DEADLINE, async {
        while owner.velo.staged_payload_len(handle).is_some() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    shutdown([&owner, &reader]).await;
    assert!(freed.is_ok(), "the confirmed take left the payload");
}
