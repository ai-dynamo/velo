// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! The transparent path on anchors. A send over the staging threshold
//! stages its payload as an anchor and hands off one reference, and the
//! receiver takes that reference before the handler runs.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::StreamExt;

use super::*;
use crate::messenger::large_payload::{
    LargePayloadResolver, LargePayloadStager, RV_HEADER_KEY, RefusedPayload,
};
use crate::rendezvous::anchor::OwnedHandle;
use crate::rendezvous::store::{DEFAULT_CHUNK_SIZE, DataStore};
use crate::{StreamAnchor, StreamError, StreamFrame, Velo, VeloBuilder};

/// Generous ceiling for anything that should resolve promptly. Shorter
/// than the 15 s a stream's watchdog waits, so a stream that ends inside
/// it did not end by its watchdog.
const T: Duration = Duration::from_secs(10);

/// A hand-off deadline far past every test, so only a drop frees what it
/// holds.
const LONG: Duration = Duration::from_secs(3600);

/// Over the staging threshold (256 KiB), so a send stages it.
const STAGED: usize = 512 * 1024;

/// Bytes that differ from one offset to the next.
fn pattern(len: usize) -> Bytes {
    Bytes::from((0..len).map(|i| (i % 251) as u8).collect::<Vec<u8>>())
}

/// Poll `cond` until it holds or `budget` runs out. The last check starts
/// at or after the deadline.
async fn wait_until(budget: Duration, mut cond: impl FnMut() -> bool) -> bool {
    let deadline = tokio::time::Instant::now() + budget;
    loop {
        let now = tokio::time::Instant::now();
        if cond() {
            return true;
        }
        if now >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

/// A gate that a sync hook at the owner waits at until the test opens it,
/// or for [`T`] at most, so a failing test does not hang.
#[derive(Clone, Default)]
struct Blocker(Arc<(parking_lot::Mutex<bool>, parking_lot::Condvar)>);

impl Blocker {
    fn open(&self) {
        *self.0.0.lock() = true;
        self.0.1.notify_all();
    }

    fn wait(&self) {
        tokio::task::block_in_place(|| {
            let mut open = self.0.0.lock();
            let _ = self.0.1.wait_while_for(&mut open, |open| !*open, T);
        });
    }
}

fn tcp_transport() -> Arc<crate::transports::tcp::TcpTransport> {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    Arc::new(
        crate::transports::tcp::TcpTransportBuilder::new()
            .from_listener(listener)
            .unwrap()
            .build()
            .unwrap(),
    )
}

async fn node(builder: VeloBuilder) -> Velo {
    builder
        .add_transport(tcp_transport())
        .build()
        .await
        .unwrap()
}

/// Two nodes that know each other.
async fn pair(a: VeloBuilder, b: VeloBuilder) -> (Velo, Velo) {
    let (a, b) = (node(a).await, node(b).await);
    a.register_peer(b.peer_info()).unwrap();
    b.register_peer(a.peer_info()).unwrap();
    (a, b)
}

/// A producer built from `producer` and a consumer, each with the other's
/// stream control plane up.
async fn streaming_pair(producer: VeloBuilder) -> (Velo, Velo) {
    let (producer, consumer) = pair(producer, Velo::builder()).await;
    for (from, to) in [(&producer, &consumer), (&consumer, &producer)] {
        tokio::time::timeout(T, from.wait_for_handler(to.instance_id(), "_anchor_attach"))
            .await
            .expect("the peer's control plane came up")
            .unwrap();
    }
    (producer, consumer)
}

fn store(node: &Velo) -> &Arc<DataStore> {
    node.inner.rendezvous_manager.data_store()
}

fn resolver(node: &Velo) -> RendezvousResolver {
    RendezvousResolver::new(Arc::clone(&node.inner.rendezvous_manager))
}

/// A unary handler named `sink` that answers with the length it got.
fn sink(node: &Velo) {
    node.register_handler(
        crate::Handler::unary_handler("sink", |ctx: crate::Context| {
            Ok(Some(Bytes::from(ctx.payload.len().to_string())))
        })
        .build(),
    )
    .unwrap();
}

/// The headers of a message whose payload is staged under `token`.
fn staged_under(token: String) -> HashMap<String, String> {
    HashMap::from([(RV_HEADER_KEY.to_string(), token)])
}

/// A unary call from `from` to `to`'s `handler`, with no time limit, so a
/// staged payload is handed off for the sender's hand-off timeout.
async fn call(
    from: &Velo,
    to: &Velo,
    handler: &str,
    payload: Bytes,
    headers: Option<HashMap<String, String>>,
) -> anyhow::Result<Bytes> {
    let mut call =
        crate::UnaryBuilder::new_unchecked(Arc::clone(from.messenger().client()), handler)
            .raw_payload(payload)
            .instance(to.instance_id());
    if let Some(headers) = headers {
        call = call.headers(headers);
    }
    tokio::time::timeout(T, call.send())
        .await
        .expect("the call came back")
}

/// The error a stream fails with, which must come before [`T`].
async fn stream_error(anchor: &mut StreamAnchor<Vec<u8>>) -> String {
    match tokio::time::timeout(T, anchor.next()).await {
        Ok(Some(Err(StreamError::TransportError(why)))) => why,
        Ok(Some(Ok(StreamFrame::Item(item)))) => {
            panic!("the stream delivered an item of {} bytes", item.len())
        }
        Ok(other) => panic!("expected a transport error, got {other:?}"),
        Err(_) => panic!("the stream did not fail within {T:?}"),
    }
}

/// Test 26, first half. A payload refused for its size drops its reference
/// at once. The sender hands it off for an hour, so only the drop can free
/// it inside the test.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_payload_refused_for_its_size_drops_its_reference_at_once() {
    let (sender, receiver) = pair(
        Velo::builder().rendezvous_handoff_timeout(LONG),
        Velo::builder().staged_payload_max(1024),
    )
    .await;
    sink(&receiver);

    let error = call(&sender, &receiver, "sink", pattern(STAGED), None)
        .await
        .expect_err("refused for its size");
    let text = format!("{error:#}");
    assert!(
        text.contains("over this node's limit of 1024 bytes"),
        "{text}"
    );

    let store = store(&sender);
    assert!(
        wait_until(T, || store.ref_drop_requests() == 1).await,
        "the receiver did not drop the refused payload's reference"
    );
    assert!(
        wait_until(T, || store.anchor_count() == 0).await,
        "the refused payload is still staged"
    );
}

/// Test 26, second half. A staged payload that no reader takes frees at its
/// hand-off deadline: the call's budget when it has one, the hand-off
/// timeout when it has none. The stager keeps no reference of its own.
#[tokio::test]
async fn a_payload_with_no_reader_frees_at_its_hand_off_deadline() {
    let node = node(Velo::builder()).await;
    let stager = RendezvousStager::new(Arc::clone(&node.inner.rendezvous_manager));
    let store = store(&node);
    let budget = Duration::from_secs(5);
    for (ttl, deadline) in [(None, store.handoff_timeout()), (Some(budget), budget)] {
        let token = stager.stage(pattern(STAGED), ttl);
        let owned = OwnedHandle::from_wire(&token).expect("an owned hand-off");
        let id = owned.handle().id();
        assert_eq!(store.ref_count(id), 1, "{ttl:?}");

        store.clock().advance(deadline - Duration::from_secs(1));
        let _ = store.sweep_holds(store.clock().now());
        assert!(store.holds_anchor(id), "freed before its deadline: {ttl:?}");
        store.clock().advance(Duration::from_secs(2));
        let _ = store.sweep_holds(store.clock().now());
        assert!(!store.holds_anchor(id), "held past its deadline: {ttl:?}");
    }
}

/// A send refused before it reached a transport discards its token, which
/// frees the payload at once.
#[tokio::test]
async fn a_discarded_token_frees_its_payload_at_once() {
    let node = node(Velo::builder()).await;
    let stager = RendezvousStager::new(Arc::clone(&node.inner.rendezvous_manager));
    let token = stager.stage(pattern(STAGED), None);
    let id = OwnedHandle::from_wire(&token)
        .expect("an owned hand-off")
        .handle()
        .id();
    assert!(store(&node).holds_anchor(id));

    stager.discard(&token);
    assert!(!store(&node).holds_anchor(id));
}

/// Test 55, a valid token. A refusal for size drops the reference the token
/// names and no other: a second reference keeps the anchor.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_size_refusal_drops_only_the_named_reference() {
    let (owner, receiver) = pair(Velo::builder(), Velo::builder().staged_payload_max(1024)).await;
    sink(&receiver);
    let anchor = owner.data_anchor(pattern(STAGED));
    let named = anchor.hand_off(LONG);
    let other = anchor.hand_off(LONG);
    drop(anchor);
    let (id, named_ref, other_ref) = (named.handle().id(), named.ref_id(), other.ref_id());

    let error = call(
        &owner,
        &receiver,
        "sink",
        Bytes::from_static(b"x"),
        Some(staged_under(named.into_wire())),
    )
    .await
    .expect_err("refused for its size");
    let text = format!("{error:#}");
    assert!(text.contains("limit of 1024 bytes"), "{text}");
    assert!(text.contains(&STAGED.to_string()), "{text}");

    let store = store(&owner);
    assert!(
        wait_until(T, || !store.holds_ref(id, named_ref)).await,
        "the named reference outlived its refusal"
    );
    assert!(
        store.holds_ref(id, other_ref),
        "the refusal dropped another reference"
    );
    assert!(store.holds_anchor(id));
    assert_eq!(store.ref_drop_requests(), 1);
}

/// Test 55, tokens that do not parse. A legacy token and a malformed one
/// each fail with their decode error: in the reply to a unary call, and
/// through the refusal hook of a fire-and-forget handler. Neither names a
/// reference, so nothing goes to the owner. The sender's deadline ends the
/// reference.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_token_that_does_not_parse_reports_why_and_sends_no_drop() {
    let (owner, receiver) = pair(Velo::builder(), Velo::builder()).await;
    sink(&receiver);
    receiver
        .register_handler(crate::Handler::am_handler("sink_am", |_| Ok(())).build())
        .unwrap();
    let heard = Arc::new(parking_lot::Mutex::new(Vec::<String>::new()));
    receiver.messenger().on_payload_refused(
        "sink_am",
        Arc::new({
            let heard = Arc::clone(&heard);
            move |refused: &RefusedPayload<'_>| heard.lock().push(format!("{:#}", refused.error))
        }),
    );
    let anchor = owner.data_anchor(pattern(16));
    let owned = anchor.hand_off(LONG);
    drop(anchor);
    let (id, ref_id) = (owned.handle().id(), owned.ref_id());
    let text = owned.into_wire();
    let malformed = text[..text.len() - 1].to_string();

    for (token, why) in [
        ("12345".to_string(), "velo 0.22 or older"),
        (malformed, "invalid rendezvous handle"),
    ] {
        let error = call(
            &owner,
            &receiver,
            "sink",
            Bytes::from_static(b"x"),
            Some(staged_under(token.clone())),
        )
        .await
        .expect_err("the token does not parse");
        assert!(format!("{error:#}").contains(why), "{error:#}");

        crate::AmSendBuilder::new_unchecked(Arc::clone(owner.messenger().client()), "sink_am")
            .raw_payload(Bytes::from_static(b"x"))
            .headers(staged_under(token))
            .instance(receiver.instance_id())
            .send()
            .await
            .expect("the fire-and-forget left");
        assert!(
            wait_until(T, || heard.lock().iter().any(|heard| heard.contains(why))).await,
            "the refusal hook did not hear {why:?}: {:?}",
            heard.lock()
        );
    }

    let store = store(&owner);
    assert_eq!(store.ref_drop_requests(), 0);
    assert!(store.holds_ref(id, ref_id));
}

/// A take whose caller leaves before the bytes arrive still drops its
/// reference. The server drops the resolve when its fetch bound runs out,
/// and the server's timer can fire before the read's own, so the drop
/// cannot wait for code that runs after the read. The owner holds the
/// attach until the test has dropped the resolve.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_take_left_before_its_bytes_drops_its_reference() {
    let (owner, reader) = pair(Velo::builder(), Velo::builder()).await;
    let store = Arc::clone(store(&owner));
    let held = Blocker::default();
    store.on_attach_request({
        let held = held.clone();
        move |_| held.wait()
    });
    let anchor = owner.data_anchor(pattern(STAGED));
    let owned = anchor.hand_off(LONG);
    drop(anchor);
    let (id, ref_id) = (owned.handle().id(), owned.ref_id());
    let token = owned.into_wire();
    let resolver = resolver(&reader);

    {
        let mut resolve = resolver.resolve(&token, Some(LONG), None);
        tokio::select! {
            result = &mut resolve => {
                panic!("the take ended while its attach was held: {:?}", result.map(|b| b.len()))
            }
            reached = wait_until(T, || store.attach_requests() == 1) => {
                assert!(reached, "the attach did not reach the owner");
            }
        }
    }
    let dropped = wait_until(T, || !store.holds_ref(id, ref_id)).await;
    held.open();
    assert!(dropped, "a take left before its bytes kept its reference");
    assert!(
        wait_until(T, || !store.holds_anchor(id)).await,
        "the anchor outlived its last hold"
    );
}

/// A take that runs out of time ends with [`FetchTimedOut`], which the
/// server reads as its fetch bound running out, and its reference goes. Both
/// ways a take runs out: no time left before an attempt, which sends no
/// attach, and an attempt whose time runs out while the owner holds its
/// attach.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_take_out_of_time_says_so_and_drops_its_reference() {
    let (owner, reader) = pair(Velo::builder(), Velo::builder()).await;
    let store = Arc::clone(store(&owner));
    let held = Blocker::default();
    store.on_attach_request({
        let held = held.clone();
        move |_| held.wait()
    });
    let resolver = resolver(&reader);

    for within in [Duration::ZERO, Duration::from_millis(200)] {
        let anchor = owner.data_anchor(pattern(STAGED));
        let owned = anchor.hand_off(LONG);
        drop(anchor);
        let (id, ref_id) = (owned.handle().id(), owned.ref_id());
        let error =
            tokio::time::timeout(T, resolver.resolve(&owned.into_wire(), Some(within), None))
                .await
                .expect("the take ended by its own time limit")
                .expect_err("the take ran out of time");
        assert!(error.is::<FetchTimedOut>(), "{within:?}: {error:#}");
        assert!(
            wait_until(T, || !store.holds_ref(id, ref_id)).await,
            "{within:?}: a take out of time kept its reference"
        );
    }
    held.open();
    assert_eq!(
        store.attach_requests(),
        1,
        "a take with no time left sent an attach"
    );
}

/// A token this instance staged is taken here, without an attach.
#[tokio::test(flavor = "multi_thread")]
async fn a_local_token_is_taken_without_an_attach() {
    let node = node(Velo::builder()).await;
    let data = pattern(STAGED);
    let anchor = node.data_anchor(data.clone());
    let owned = anchor.hand_off(LONG);
    drop(anchor);
    let id = owned.handle().id();

    let bytes = resolver(&node)
        .resolve(&owned.into_wire(), None, None)
        .await
        .expect("a local take");
    assert!(bytes == data, "the take read other bytes");
    let store = store(&node);
    assert!(!store.holds_anchor(id), "a local take kept its reference");
    assert_eq!(store.attach_requests(), 0);
}

/// Test 28, a lapse. A staged stream item whose take lapses twice fails its
/// stream before the stream's watchdog, and its producer lets the item go.
/// The producer's clock passes the attach deadline at each chunk, so each
/// attach serves its first pull and refuses its second. The resolver takes
/// once more after the first lapse, and gives up after the second.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stream_item_whose_take_lapses_twice_fails_its_stream() {
    let (producer, consumer) = streaming_pair(Velo::builder()).await;
    let store = Arc::clone(store(&producer));
    store.on_chunk(|store| {
        store
            .clock()
            .advance(store.attach_timeout() + Duration::from_secs(1));
    });
    let mut anchor = consumer.create_anchor::<Vec<u8>>();
    let tx = producer
        .attach_anchor::<Vec<u8>>(anchor.handle())
        .await
        .expect("attach");
    tx.send(vec![7u8; 2 * DEFAULT_CHUNK_SIZE as usize])
        .await
        .expect("send the staged item");

    let why = stream_error(&mut anchor).await;
    assert!(why.contains("ended before the owner confirmed"), "{why}");
    assert_eq!(
        store.attach_requests(),
        2,
        "the take was not tried once more"
    );
    assert!(
        wait_until(T, || store.anchor_count() == 0).await,
        "the producer still holds the item"
    );
}

/// Test 28, a version error. A staged stream item whose token this velo
/// cannot read fails its stream before the watchdog. The token names no
/// reference, so nothing goes to the producer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stream_item_with_a_legacy_token_fails_its_stream() {
    let (producer, consumer) =
        streaming_pair(Velo::builder().stage_token(|_| "12345".to_string())).await;
    let mut anchor = consumer.create_anchor::<Vec<u8>>();
    let tx = producer
        .attach_anchor::<Vec<u8>>(anchor.handle())
        .await
        .expect("attach");
    tx.send(vec![7u8; STAGED])
        .await
        .expect("send the staged item");

    let why = stream_error(&mut anchor).await;
    assert!(why.contains("velo 0.22 or older"), "{why}");
    let store = store(&producer);
    assert_eq!(store.attach_requests(), 0);
    assert_eq!(store.ref_drop_requests(), 0);
}

/// A take's route lookup ends at the take's deadline, named or not. The
/// lookup asks discovery for an owner this node does not hold, and the
/// discovery here never answers. The take ends with `FetchTimedOut` at its
/// deadline, as one that runs out at the owner does, and does not wait out
/// the lookup's own 30 s bound.
#[tokio::test(flavor = "multi_thread")]
async fn a_take_whose_lookup_never_answers_ends_at_its_deadline() {
    struct SilentDiscovery;
    impl crate::discovery::PeerDiscovery for SilentDiscovery {
        fn discover_by_worker_id(
            &self,
            _: velo_ext::WorkerId,
        ) -> futures::future::BoxFuture<'_, anyhow::Result<velo_ext::PeerInfo>> {
            Box::pin(futures::future::pending())
        }
        fn discover_by_instance_id(
            &self,
            _: velo_ext::InstanceId,
        ) -> futures::future::BoxFuture<'_, anyhow::Result<velo_ext::PeerInfo>> {
            Box::pin(futures::future::pending())
        }
    }

    let reader = node(Velo::builder().discovery(Arc::new(SilentDiscovery) as _)).await;
    let resolver = resolver(&reader);
    for route in [None, Some("tcp")] {
        let handle = crate::DataHandle::new(
            velo_ext::InstanceId::new_v4(),
            crate::rendezvous::handle::new_anchor_id(),
            STAGED as u64,
        );
        let owned = OwnedHandle::new(handle, crate::rendezvous::store::holds::new_hold_id());
        let take = resolver.resolve(&owned.into_wire(), Some(Duration::from_millis(200)), route);
        let error = tokio::time::timeout(T, take)
            .await
            .expect("the take ended by its own time limit")
            .expect_err("no owner answered");
        assert!(error.is::<FetchTimedOut>(), "{route:?}: {error:#}");
    }
}

/// A take over `staged_payload_max` is refused with `PayloadTooLarge`
/// before its route lookup, named or not, as a `get` over its `max_len` is.
/// The token states the payload's length, so the refusal needs no lookup.
/// The discovery here fails every lookup: a take that looked up the owner
/// first would end with that failure, not with the error that names both
/// sizes.
#[tokio::test(flavor = "multi_thread")]
async fn a_take_over_the_limit_is_refused_before_its_lookup() {
    struct FailingDiscovery;
    impl crate::discovery::PeerDiscovery for FailingDiscovery {
        fn discover_by_worker_id(
            &self,
            _: velo_ext::WorkerId,
        ) -> futures::future::BoxFuture<'_, anyhow::Result<velo_ext::PeerInfo>> {
            Box::pin(async { Err(anyhow::anyhow!("discovery was asked")) })
        }
        fn discover_by_instance_id(
            &self,
            _: velo_ext::InstanceId,
        ) -> futures::future::BoxFuture<'_, anyhow::Result<velo_ext::PeerInfo>> {
            Box::pin(async { Err(anyhow::anyhow!("discovery was asked")) })
        }
    }

    let reader = node(Velo::builder().discovery(Arc::new(FailingDiscovery) as _)).await;
    // The limit `staged_payload_max` sets on the node's own resolver.
    let resolver = resolver(&reader).with_limit(1024);
    for route in [None, Some("tcp")] {
        let handle = crate::DataHandle::new(
            velo_ext::InstanceId::new_v4(),
            crate::rendezvous::handle::new_anchor_id(),
            STAGED as u64,
        );
        let owned = OwnedHandle::new(handle, crate::rendezvous::store::holds::new_hold_id());
        let take = resolver.resolve(&owned.into_wire(), None, route);
        let error = tokio::time::timeout(T, take)
            .await
            .expect("the take ended")
            .expect_err("over staged_payload_max");
        let refusal = error.downcast_ref::<crate::messenger::large_payload::PayloadTooLarge>();
        assert!(
            refusal.is_some_and(|r| r.len == STAGED as u64 && r.limit == 1024),
            "{route:?}: {error:#}"
        );
    }
}
