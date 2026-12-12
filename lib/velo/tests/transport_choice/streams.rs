// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

use super::{Kind, Node, Traffic, pair, shutdown, traffic};
use bytes::Bytes;
use futures::StreamExt;
use velo::ext::{PeerInfo, WorkerAddress};
use velo::streaming::{AnchorConfig, MESSENGER_MUX_KEY};
use velo::{
    AttachError, SendError, StreamAnchor, StreamError, StreamFrame, StreamOpenTicket, StreamSender,
    TransportChoiceError,
};

const BOTH: &[Kind] = &[Kind::Tcp, Kind::Uds];

async fn warm(a: &Node, b: &Node) {
    a.velo
        .available_handlers(b.velo.instance_id())
        .await
        .unwrap();
    b.velo
        .available_handlers(a.velo.instance_id())
        .await
        .unwrap();
}

// The attach reply is where the sender learns the route. Count from before
// attach because its first batch can already be in flight when it returns.
fn check_attach(mut seen: Traffic) {
    assert_eq!(
        seen.a_to_b.remove(&("tcp".into(), "message".into())),
        Some(1)
    );
    assert_eq!(
        seen.b_to_a.remove(&("tcp".into(), "response".into())),
        Some(1)
    );
    assert!(!seen.b_to_a.is_empty());
    assert_eq!(seen.transports(), ["uds"]);
}

fn named<T>(consumer: &Node) -> StreamAnchor<T> {
    consumer.velo.create_anchor_with_config(AnchorConfig {
        route: Some(consumer.velo.transport_route("uds").unwrap()),
        ..Default::default()
    })
}

fn prebind<T>(consumer: &Node) -> (StreamAnchor<T>, StreamOpenTicket) {
    let anchor = named(consumer);
    let ticket = consumer.velo.prebind_anchor(anchor.handle()).unwrap();
    (anchor, ticket)
}

async fn open<T: serde::Serialize>(
    producer: &Node,
    anchor: &StreamAnchor<T>,
    ticket: StreamOpenTicket,
) -> StreamSender<T> {
    producer
        .velo
        .open_anchor_stream(anchor.handle(), ticket)
        .await
        .unwrap()
}

// Many windows of credit must return before the last item can arrive.
async fn round_trip(sender: StreamSender<u32>, mut anchor: StreamAnchor<u32>, start: u32) {
    assert_eq!(
        sender.negotiated_transport().unwrap().as_str(),
        MESSENGER_MUX_KEY
    );
    tokio::join!(
        async {
            for i in start..start + 1_000 {
                sender.send(i).await.unwrap();
            }
            sender.finalize().unwrap();
        },
        async {
            for i in start..start + 1_000 {
                assert!(matches!(anchor.next().await, Some(Ok(StreamFrame::Item(n))) if n == i));
            }
            assert!(matches!(
                anchor.next().await,
                Some(Ok(StreamFrame::Finalized))
            ));
        }
    );
}

#[tokio::test]
async fn a_ticket_stream_and_its_credit_ride_the_named_transport() {
    let dir = tempfile::tempdir().unwrap();
    let (a, b) = pair(&dir, BOTH, BOTH).await;
    let (anchor, ticket) = prebind(&b);
    // An older producer matches the mux key exactly. It must fail to
    // resolve this ticket before it sends an OpenSlot on the primary.
    assert_eq!(
        ticket.streaming_transport_key.as_str(),
        format!("{MESSENGER_MUX_KEY}@uds")
    );
    for decoded in [
        serde_json::from_slice::<StreamOpenTicket>(&serde_json::to_vec(&ticket).unwrap()).unwrap(),
        rmp_serde::from_slice(&rmp_serde::to_vec_named(&ticket).unwrap()).unwrap(),
    ] {
        assert_eq!(
            decoded.streaming_transport_key,
            ticket.streaming_transport_key
        );
        assert_eq!(decoded.lane, 0);
    }
    let wire = rmp_serde::to_vec(&ticket).unwrap();
    let seen = traffic(&a.reg, &b.reg, async {
        let sender = a
            .velo
            .open_anchor_stream(anchor.handle(), rmp_serde::from_slice(&wire).unwrap())
            .await
            .unwrap();
        round_trip(sender, anchor, 0).await;
    })
    .await;
    assert!(!seen.a_to_b.is_empty() && !seen.b_to_a.is_empty());
    assert_eq!(seen.transports(), ["uds"]);
    shutdown([&a, &b]).await;
}

#[tokio::test]
async fn a_stream_opened_by_attach_rides_the_named_transport() {
    let dir = tempfile::tempdir().unwrap();
    let (a, b) = pair(&dir, BOTH, BOTH).await;
    let anchor = named(&b);
    warm(&a, &b).await;
    let seen = traffic(&a.reg, &b.reg, async {
        let sender = a.velo.attach_anchor(anchor.handle()).await.unwrap();
        round_trip(sender, anchor, 0).await;
    })
    .await;
    check_attach(seen);
    shutdown([&a, &b]).await;
}

// The route's local index differs between nodes. The producer receives
// just a handle and has to adopt the terms of an existing prebind.
#[tokio::test]
async fn attach_adopts_a_prebound_route_by_name() {
    let dir = tempfile::tempdir().unwrap();
    let (a, b) = pair(&dir, BOTH, &[Kind::Uds, Kind::Tcp]).await;
    let anchor = named(&b);
    b.velo.prebind_anchor(anchor.handle()).unwrap();
    warm(&a, &b).await;
    let seen = traffic(&a.reg, &b.reg, async {
        let sender = a.velo.attach_anchor(anchor.handle()).await.unwrap();
        round_trip(sender, anchor, 0).await;
    })
    .await;
    check_attach(seen);
    shutdown([&a, &b]).await;
}

#[cfg(feature = "services")]
#[tokio::test]
async fn a_named_ticket_can_discover_its_consumer() {
    use velo::discovery::FilesystemPeerDiscovery;
    let dir = tempfile::tempdir().unwrap();
    let b = super::node(&dir, BOTH).await;
    let discovery =
        std::sync::Arc::new(FilesystemPeerDiscovery::new(dir.path().join("peers.json")).unwrap());
    let _registration = discovery
        .register_peer_info(&b.velo.peer_info())
        .await
        .unwrap();
    let a = super::node_with_builder(&dir, BOTH, velo::Velo::builder().discovery(discovery)).await;
    // Only the producer needs discovery. System messages skip the handler
    // handshake, so the consumer must already know where to send credit.
    b.velo.register_peer(a.velo.peer_info()).unwrap();
    let (anchor, ticket) = prebind(&b);
    assert_eq!(a.velo.peer_transports(b.velo.instance_id()), None);
    let seen = traffic(&a.reg, &b.reg, async {
        let sender = open(&a, &anchor, ticket).await;
        round_trip(sender, anchor, 0).await;
    })
    .await;
    assert_eq!(seen.transports(), ["uds"]);
    shutdown([&a, &b]).await;
}

#[tokio::test]
async fn a_named_and_an_unnamed_stream_to_one_peer_keep_their_own_order() {
    let dir = tempfile::tempdir().unwrap();
    let (a, b) = pair(&dir, BOTH, BOTH).await;
    let seen = traffic(&a.reg, &b.reg, async {
        let run = async |anchor: StreamAnchor<u32>, start| {
            let ticket = b.velo.prebind_anchor(anchor.handle()).unwrap();
            let sender = open(&a, &anchor, ticket).await;
            round_trip(sender, anchor, start).await;
        };
        tokio::join!(run(named(&b), 0), run(b.velo.create_anchor(), 2_000));
    })
    .await;
    assert_eq!(seen.transports(), ["tcp", "uds"]);
    shutdown([&a, &b]).await;
}

#[tokio::test]
async fn a_named_streams_cancel_and_stop_ride_its_transport() {
    let dir = tempfile::tempdir().unwrap();
    for (by_ticket, cancel) in [(false, true), (false, false), (true, true), (true, false)] {
        let (a, b) = pair(&dir, BOTH, BOTH).await;
        warm(&a, &b).await;
        let mut anchor = named::<u32>(&b);
        let seen = traffic(&a.reg, &b.reg, async {
            let sender = if by_ticket {
                let ticket = b.velo.prebind_anchor(anchor.handle()).unwrap();
                open(&a, &anchor, ticket).await
            } else {
                a.velo.attach_anchor::<u32>(anchor.handle()).await.unwrap()
            };
            sender.send(1).await.unwrap();
            assert!(matches!(
                anchor.next().await,
                Some(Ok(StreamFrame::Item(1)))
            ));
            if cancel {
                anchor.controller().cancel();
                sender.cancellation_token().cancelled().await;
            } else {
                anchor.controller().request_stop();
                sender.stop_token().cancelled().await;
            }
        })
        .await;
        if by_ticket {
            assert_eq!(seen.transports(), ["uds"]);
        } else {
            check_attach(seen);
        }
        shutdown([&a, &b]).await;
    }
}

fn tcp_only(node: &Node, peer: &Node) {
    let tcp = peer
        .velo
        .peer_info()
        .worker_address()
        .get_entry("tcp")
        .unwrap()
        .unwrap();
    let address = rmp_serde::to_vec(&std::collections::BTreeMap::from([("tcp", tcp)])).unwrap();
    node.velo
        .register_peer(PeerInfo::new(
            peer.velo.instance_id(),
            WorkerAddress::from_encoded(address),
        ))
        .unwrap();
}

#[tokio::test]
async fn a_peer_without_the_named_transport_refuses_the_open() {
    let dir = tempfile::tempdir().unwrap();
    let (a, b) = pair(&dir, BOTH, BOTH).await;
    let id = b.velo.instance_id();
    tcp_only(&a, &b);
    let (anchor, ticket) = prebind::<u32>(&b);
    let seen = traffic(&a.reg, &b.reg, async {
        let result = a
            .velo
            .open_anchor_stream::<u32>(anchor.handle(), ticket)
            .await;
        assert!(matches!(result, Err(AttachError::TransportChoice(
            TransportChoiceError::NotServedByPeer { peer, transport }
        )) if peer == id && transport.as_str() == "uds"));
    })
    .await;
    assert!(seen.transports().is_empty());
    shutdown([&a, &b]).await;
}

#[tokio::test]
async fn a_producer_without_the_transport_rejects_the_ticket() {
    let dir = tempfile::tempdir().unwrap();
    let (a, b) = pair(&dir, &[Kind::Tcp], BOTH).await;
    let (anchor, ticket) = prebind::<u32>(&b);
    let error = a
        .velo
        .open_anchor_stream::<u32>(anchor.handle(), ticket)
        .await
        .unwrap_err();
    assert!(matches!(error, AttachError::TransportChoice(
        TransportChoiceError::NotInstalled { transport }
    ) if transport.as_str() == "uds"));
    shutdown([&a, &b]).await;
}

#[tokio::test]
async fn a_route_from_another_node_cannot_bind() {
    let dir = tempfile::tempdir().unwrap();
    let (a, b) = pair(&dir, BOTH, BOTH).await;
    let anchor = b.velo.create_anchor_with_config::<u32>(AnchorConfig {
        route: Some(a.velo.transport_route("uds").unwrap()),
        ..Default::default()
    });
    assert!(b.velo.prebind_anchor(anchor.handle()).is_none());
    assert!(a.velo.attach_anchor::<u32>(anchor.handle()).await.is_err());
    shutdown([&a, &b]).await;
}

// TCP would pack all these records together. UDS must cut several batches.
#[tokio::test]
async fn the_batch_cap_comes_from_the_named_transport() {
    use velo::streaming::{FlushPolicy, MuxConfig};
    let dir = tempfile::tempdir().unwrap();
    let uds = super::capped_fetch::CappedUds::new(super::transport(Kind::Uds, &dir), 4096);
    let builder = velo::Velo::builder()
        .add_transport(super::transport(Kind::Tcp, &dir))
        .add_transport(uds.clone())
        .messenger_mux(MuxConfig {
            flush_policy: FlushPolicy::Manual,
            ..Default::default()
        })
        .unwrap();
    let a = super::node_with_builder(&dir, &[], builder).await;
    let b = super::node(&dir, BOTH).await;
    a.velo.register_peer(b.velo.peer_info()).unwrap();
    b.velo.register_peer(a.velo.peer_info()).unwrap();
    let (mut anchor, ticket) = prebind::<Bytes>(&b);
    let seen = traffic(&a.reg, &b.reg, async {
        let sender = open(&a, &anchor, ticket).await;
        for i in 0..16 {
            sender.send_bytes([i; 1024]).await.unwrap();
        }
        sender.finalize().unwrap();
        for i in 0..16 {
            assert!(matches!(anchor.next_bytes().await, Some(Ok(StreamFrame::Item(b))) if b.as_ref() == [i; 1024]));
        }
        assert!(matches!(anchor.next_bytes().await, Some(Ok(StreamFrame::Finalized))));
    }).await;
    assert_eq!(seen.transports(), ["uds"]);
    assert_eq!(
        uds.rejected_bytes
            .load(std::sync::atomic::Ordering::Relaxed),
        0
    );
    shutdown([&a, &b]).await;
}

#[tokio::test]
async fn a_named_stream_whose_peer_drops_the_transport_never_falls_back() {
    let dir = tempfile::tempdir().unwrap();
    let (a, b) = pair(&dir, BOTH, BOTH).await;
    let (mut anchor, ticket) = prebind::<u32>(&b);
    let seen = traffic(&a.reg, &b.reg, async {
        let sender = open(&a, &anchor, ticket).await;
        sender.send(1).await.unwrap();
        assert!(matches!(
            anchor.next().await,
            Some(Ok(StreamFrame::Item(1)))
        ));
        tcp_only(&a, &b);
        // The send enters the queue. Its admission failure closes the slot.
        sender.send(2).await.unwrap();
        sender.cancellation_token().cancelled().await;
        assert!(matches!(
            sender.send(3).await,
            Err(SendError::ChannelClosed)
        ));
    })
    .await;
    assert_eq!(seen.transports(), ["uds"]);
    shutdown([&a, &b]).await;
}

#[tokio::test]
async fn a_named_stream_whose_credit_cannot_return_ends_on_the_consumer() {
    let dir = tempfile::tempdir().unwrap();
    let (a, b) = pair(&dir, BOTH, BOTH).await;
    warm(&a, &b).await;
    tcp_only(&b, &a);
    let (mut anchor, ticket) = prebind::<u32>(&b);
    let seen = traffic(&a.reg, &b.reg, async {
        let window = ticket.initial_credit;
        let sender = open(&a, &anchor, ticket).await;
        for n in 0..window {
            sender.send(n).await.unwrap();
        }
        while let Some(frame) = anchor.next().await {
            match frame {
                Ok(StreamFrame::Item(_)) => (),
                Err(StreamError::TransportError(why)) if why.contains("uds") => return,
                other => panic!("unexpected result {other:?}"),
            }
        }
        panic!("no transport error");
    })
    .await;
    assert_eq!(seen.transports(), ["uds"]);
    shutdown([&a, &b]).await;
}

#[tokio::test]
async fn an_open_that_lost_the_route_is_rejected_even_for_a_late_reader() {
    let dir = tempfile::tempdir().unwrap();
    let (a, b) = pair(&dir, BOTH, BOTH).await;
    let (mut anchor, mut ticket) = prebind::<u32>(&b);
    ticket.streaming_transport_key = MESSENGER_MUX_KEY.into();
    let sender = open(&a, &anchor, ticket).await;
    // Wait for RejectSlot before polling. The watchdog must not reap
    // this as an unused ticket and replace the error with SenderDropped.
    tokio::time::timeout(super::DEADLINE, sender.cancellation_token().cancelled())
        .await
        .unwrap();
    let end = tokio::time::timeout(super::DEADLINE, anchor.next())
        .await
        .unwrap();
    assert!(
        matches!(end, Some(Err(StreamError::TransportError(ref why))) if why.contains("transport")),
        "{end:?}"
    );
    shutdown([&a, &b]).await;
}

#[tokio::test]
async fn a_staged_record_without_routed_fetch_is_refused_before_queueing() {
    let dir = tempfile::tempdir().unwrap();
    let a = super::node(&dir, BOTH).await;
    let b = super::node(&dir, BOTH).await;
    // A bare address can come from discovery without capabilities.
    a.velo
        .register_peer(PeerInfo::new(
            b.velo.instance_id(),
            b.velo.peer_info().worker_address().clone(),
        ))
        .unwrap();
    b.velo.register_peer(a.velo.peer_info()).unwrap();
    let (mut anchor, ticket) = prebind::<Bytes>(&b);
    let sender = open(&a, &anchor, ticket).await;
    let large = Bytes::from(vec![7; 300 * 1024]);
    for result in [
        sender.send_bytes(&large).await,
        sender.send(large.clone()).await,
        sender.send_err("x".repeat(large.len())).await,
    ] {
        let Err(SendError::TransportChoice(error)) = result else {
            panic!("expected a transport refusal, got {result:?}");
        };
        assert!(matches!(*error, TransportChoiceError::WouldStage {
            transport, ..
        } if transport.as_str() == "uds"));
    }
    sender.send_bytes(b"small").await.unwrap();
    sender.finalize().unwrap();
    assert!(matches!(anchor.next_bytes().await, Some(Ok(StreamFrame::Item(b))) if b == "small"));
    assert!(matches!(
        anchor.next_bytes().await,
        Some(Ok(StreamFrame::Finalized))
    ));
    shutdown([&a, &b]).await;
}

#[tokio::test]
async fn a_refused_staged_record_ends_its_named_stream() {
    let dir = tempfile::tempdir().unwrap();
    let a = super::node(&dir, BOTH).await;
    let b = super::node_with_builder(
        &dir,
        BOTH,
        velo::Velo::builder().staged_payload_max(280 * 1024),
    )
    .await;
    a.velo.register_peer(b.velo.peer_info()).unwrap();
    b.velo.register_peer(a.velo.peer_info()).unwrap();
    let (mut anchor, ticket) = prebind::<Bytes>(&b);
    let sender = open(&a, &anchor, ticket).await;
    sender.send_bytes(b"first").await.unwrap();
    assert!(matches!(anchor.next_bytes().await, Some(Ok(StreamFrame::Item(b))) if b == "first"));
    sender.send_bytes(vec![7; 300 * 1024]).await.unwrap();
    let end = tokio::time::timeout(super::DEADLINE, anchor.next_bytes())
        .await
        .unwrap();
    assert!(
        matches!(end, Some(Err(StreamError::TransportError(ref why))) if why.contains("286720")),
        "{end:?}"
    );
    shutdown([&a, &b]).await;
}

#[tokio::test]
async fn a_staged_record_of_a_named_stream_is_fetched_on_its_transport() {
    let dir = tempfile::tempdir().unwrap();
    let (a, b) = pair(&dir, BOTH, BOTH).await;
    let (mut anchor, ticket) = prebind::<Bytes>(&b);
    let seen = traffic(&a.reg, &b.reg, async {
        let sender = open(&a, &anchor, ticket).await;
        let bytes = vec![42; 300 * 1024];
        sender.send_bytes(&bytes).await.unwrap();
        sender.finalize().unwrap();
        assert!(matches!(anchor.next_bytes().await, Some(Ok(StreamFrame::Item(b))) if b == bytes));
        assert!(matches!(
            anchor.next_bytes().await,
            Some(Ok(StreamFrame::Finalized))
        ));
        while super::staged::active_slots(&a.reg) != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert!(seen.b_to_a.keys().any(|(_, kind)| kind == "message"));
    assert_eq!(seen.transports(), ["uds"]);
    shutdown([&a, &b]).await;
}

/// Hold the first chunk reply so cancellation happens with a live fetch.
/// Once the reply can finish, the producer must release the staged batch
/// even though the anchor will never read it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_named_stream_cancelled_during_a_staged_fetch_leaves_no_lease() {
    let dir = tempfile::tempdir().unwrap();
    let uds = super::capped_fetch::CappedUds::new(super::transport(Kind::Uds, &dir), 512 * 1024);
    let builder = velo::Velo::builder()
        .add_transport(super::transport(Kind::Tcp, &dir))
        .add_transport(uds.clone());
    let a = super::node_with_builder(&dir, &[], builder).await;
    let b = super::node(&dir, BOTH).await;
    a.velo.register_peer(b.velo.peer_info()).unwrap();
    b.velo.register_peer(a.velo.peer_info()).unwrap();
    let (anchor, ticket) = prebind::<Bytes>(&b);
    let seen = traffic(&a.reg, &b.reg, async {
        let sender = open(&a, &anchor, ticket).await;
        let (started, resume) = super::staged::hold_first_chunk(&uds);
        sender.send_bytes(vec![7; 1024 * 1024]).await.unwrap();
        started.await.unwrap();
        assert_eq!(super::staged::active_slots(&a.reg), 1);
        anchor.controller().cancel();
        resume.send(()).unwrap();
        sender.cancellation_token().cancelled().await;
        while super::staged::active_slots(&a.reg) != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert_eq!(seen.transports(), ["uds"]);
    shutdown([&a, &b]).await;
}
