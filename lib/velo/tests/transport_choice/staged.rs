// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

use super::capped_fetch::CappedUds;
use super::{DEADLINE, Kind, Node, node, pair, shutdown, traffic, transport};
use bytes::Bytes;
use futures::future::BoxFuture;
use prometheus::Registry;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use velo::ext::{
    HealthCheckError, InstanceId, MessageType, PeerInfo, SendOutcome, Transport, TransportAdapter,
    TransportError, TransportErrorHandler, TransportKey, WorkerAddress,
};
use velo::observability::VeloMetrics;
use velo::{Handler, Velo};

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

/// Dummy transport that inflates a node's `WorkerAddress` past the 256 KiB
/// staging threshold so its `_hello` payload must be staged.
struct Pad;

impl Transport for Pad {
    fn key(&self) -> TransportKey {
        TransportKey::from("pad")
    }

    fn address(&self) -> WorkerAddress {
        let encoded =
            rmp_serde::to_vec(&BTreeMap::from([("pad", vec![b'p'; 300 * 1024])])).unwrap();
        WorkerAddress::from_encoded(Bytes::from(encoded))
    }

    fn register(&self, _peer: PeerInfo) -> Result<(), TransportError> {
        Err(TransportError::NoEndpoint)
    }

    fn send_message(
        &self,
        _target: InstanceId,
        header: Bytes,
        payload: Bytes,
        _message_type: MessageType,
        on_error: Arc<dyn TransportErrorHandler>,
    ) -> SendOutcome {
        on_error.on_error(header, payload, "pad transport does not send".to_string());
        SendOutcome::Admitted
    }

    fn start(
        &self,
        _instance_id: InstanceId,
        _channels: TransportAdapter,
        _rt: tokio::runtime::Handle,
    ) -> BoxFuture<'_, anyhow::Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn shutdown(&self) {}

    fn check_health(
        &self,
        _instance_id: InstanceId,
        _timeout: Duration,
    ) -> BoxFuture<'_, Result<(), HealthCheckError>> {
        Box::pin(async { Ok(()) })
    }
}

/// A named unary call with a payload over the staging threshold must stage and
/// fetch its payload over the named transport, with every request, acquire,
/// pull, release, and reply staying on that transport and zero reroutes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_named_call_fetches_its_staged_payload_on_the_named_transport() {
    let dir = tempfile::tempdir().unwrap();
    let (a, b) = pair(&dir, &[Kind::Tcp, Kind::Uds], &[Kind::Tcp, Kind::Uds]).await;
    let route = a.velo.transport_route("uds").unwrap();
    let len = 1024 * 1024;
    let payload = Bytes::from(vec![0x5a; len]);

    let seen = traffic(&a.reg, &b.reg, async {
        let reply = a
            .velo
            .unary("echo_len")
            .unwrap()
            .route(route)
            .raw_payload(payload)
            .instance(b.velo.instance_id())
            .timeout(DEADLINE)
            .send()
            .await
            .unwrap();
        assert_eq!(&reply[..], &len.to_le_bytes());
    })
    .await;

    assert_eq!(seen.transports(), vec!["uds".to_string()]);
    assert!(
        seen.b_to_a
            .get(&("uds".into(), "message".into()))
            .copied()
            .unwrap_or(0)
            >= 3,
        "expected acquire, at least one pull, and release on uds: {:?}",
        seen.b_to_a
    );
    assert_eq!(reply_reroutes(&a.reg), 0);
    assert_eq!(reply_reroutes(&b.reg), 0);
    shutdown([&a, &b]).await;
}

/// Invariant I7: a named `_hello` over the staging threshold is refused with
/// `WouldStage` before taking a slot, even when the receiver already knows the
/// sender and advertises routed fetch.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_named_hello_over_the_threshold_is_refused_by_a_peer_that_knows_the_sender() {
    let dir = tempfile::tempdir().unwrap();
    let a = node_with_transports(vec![
        transport(Kind::Tcp, &dir),
        transport(Kind::Uds, &dir),
        Arc::new(Pad),
    ])
    .await;
    let b = node(&dir, &[Kind::Tcp, Kind::Uds]).await;
    a.velo.register_peer(b.velo.peer_info()).unwrap();
    b.velo.register_peer(a.velo.peer_info()).unwrap();

    let route = a.velo.transport_route("uds").unwrap();
    let err = a
        .velo
        .unary("echo_len")
        .unwrap()
        .route(route)
        .raw_payload(Bytes::from_static(b"hello"))
        .instance(b.velo.instance_id())
        .timeout(DEADLINE)
        .send()
        .await
        .unwrap_err();
    assert!(
        matches!(
            err.downcast_ref::<velo::TransportChoiceError>(),
            Some(velo::TransportChoiceError::WouldStage { transport, len, .. })
                if transport.as_str() == "uds" && *len > 300 * 1024
        ),
        "expected WouldStage for oversized named _hello, got {err:#}"
    );
    assert!(
        super::frames(&a.reg)
            .iter()
            .all(|((_, dir, mtype), count)| !(dir == "outbound"
                && mtype == "message"
                && *count > 0)),
        "a refused named _hello sent an outbound message"
    );
    assert_eq!(active_slots(&a.reg), 0);
    shutdown([&a, &b]).await;
}

/// Invariant I7 (first contact): a named `_hello` over the staging threshold
/// is refused with `WouldStage` before any slot or staging.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_named_first_contact_hello_over_the_threshold_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let a = node_with_transports(vec![
        transport(Kind::Tcp, &dir),
        transport(Kind::Uds, &dir),
        Arc::new(Pad),
    ])
    .await;
    let b = node(&dir, &[Kind::Tcp, Kind::Uds]).await;
    a.velo.register_peer(b.velo.peer_info()).unwrap();
    assert!(b.velo.peer_transports(a.velo.instance_id()).is_none());

    let route = a.velo.transport_route("uds").unwrap();
    let err = a
        .velo
        .unary("echo_len")
        .unwrap()
        .route(route)
        .raw_payload(Bytes::from_static(b"hello"))
        .instance(b.velo.instance_id())
        .timeout(Duration::from_secs(2))
        .send()
        .await
        .unwrap_err();
    assert!(
        matches!(
            err.downcast_ref::<velo::TransportChoiceError>(),
            Some(velo::TransportChoiceError::WouldStage { transport, len, .. })
                if transport.as_str() == "uds" && *len > 300 * 1024
        ),
        "expected WouldStage for first-contact oversized named _hello, got {err:#}"
    );
    assert!(
        super::frames(&a.reg)
            .iter()
            .all(|((_, dir, mtype), count)| !(dir == "outbound"
                && mtype == "message"
                && *count > 0)),
        "a refused first-contact named _hello sent an outbound message"
    );
    assert_eq!(active_slots(&a.reg), 0);
    shutdown([&a, &b]).await;
}

/// An active `get` fixes its transfer route once before `_rv_acquire` and keeps
/// it through every pull, even if peer registration changes its primary mid-get.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_active_get_keeps_the_route_it_acquired_on() {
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

    let data = Bytes::from(vec![7; 300 * 1024]);
    let handle = owner.velo.register_data(data.clone());
    let mut fetched = false;
    let seen = traffic(&consumer.reg, &owner.reg, async {
        let result = tokio::time::timeout(DEADLINE, consumer.velo.get(handle))
            .await
            .expect("get reached no result before its deadline");
        if let Ok((bytes, _)) = result {
            assert!(bytes == data);
            fetched = true;
        }
    })
    .await;
    assert_eq!(seen.a_to_b.get(&("uds".into(), "message".into())), Some(&1));
    // the one unrouted detach; payload frames never leave the pinned route
    assert_eq!(
        seen.a_to_b.get(&("tcp".into(), "message".into())),
        Some(&1),
        "the get sent a pull on TCP after acquiring on UDS; payload returned: {fetched}",
    );
    assert!(!fetched);
    shutdown([&owner, &consumer]).await;
}

/// When the receiver has the sender registered only on TCP, a staged call named
/// on UDS must not fetch over TCP; the fetch fails on UDS instead.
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
    })
    .await;
    assert!(
        response.as_ref().is_some_and(Result::is_err),
        "expected fetch refusal without UDS reverse route, got {response:?}"
    );
    assert_eq!(seen.a_to_b.get(&("uds".into(), "message".into())), Some(&1));
    assert_eq!(
        seen.b_to_a.get(&("tcp".into(), "message".into())),
        None,
        "TCP carried fetch requests for a staged UDS call. Result: {response:?}",
    );
    shutdown([&a, &b]).await;
}

/// Chunks pulled for a named staged send are sized for the named transport's
/// capacity, not the owner's primary transport.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn staged_chunks_fit_the_named_transport() {
    let dir = tempfile::tempdir().unwrap();
    let peer = node(&dir, &[Kind::Tcp, Kind::Uds]).await;
    let cap = CappedUds::new(transport(Kind::Uds, &dir), 1024 * 1024);
    let sender = Velo::builder()
        .mux_only()
        .add_transport(transport(Kind::Tcp, &dir))
        .add_transport(cap.clone())
        .build()
        .await
        .unwrap();
    sender.register_peer(peer.velo.peer_info()).unwrap();
    peer.velo.register_peer(sender.peer_info()).unwrap();
    let instance = peer.velo.instance_id();
    let route = sender.transport_route("uds").unwrap();
    let len = 300usize * 1024;
    let send = || {
        sender
            .unary("echo_len")
            .unwrap()
            .route(route)
            .raw_payload(Bytes::from(vec![1; len]))
            .instance(instance)
            .timeout(DEADLINE)
            .send()
    };

    assert_eq!(&send().await.unwrap()[..], &len.to_le_bytes());
    let narrow = 128 * 1024;
    cap.capacity.store(narrow, Ordering::Relaxed);
    assert_eq!(
        sender.route_capacity(instance, route).unwrap(),
        Some(narrow)
    );
    let reply = tokio::select! {
        reply = send() => reply.unwrap(),
        _ = cap.rejected.notified() => {
            let size = cap.rejected_bytes.load(Ordering::Relaxed);
            panic!("staged fetch tried to send a {size}-byte frame over a {narrow}-byte route");
        }
    };
    assert_eq!(&reply[..], &len.to_le_bytes());
    sender
        .shutdown(velo::ShutdownPolicy::Timeout(Duration::from_secs(2)))
        .await;
    peer.velo
        .shutdown(velo::ShutdownPolicy::Timeout(Duration::from_secs(2)))
        .await;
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

/// When the owner loses the requester's arrival transport after granting
/// `_rv_acquire` and before answering `_rv_pull`, strict replies refuse to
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
    // The consumer's 1st outbound UDS message is `_rv_acquire` (which the owner
    // grants on UDS) and its 2nd is `_rv_pull`. Drop UDS on the owner right
    // before `_rv_pull` leaves the consumer so only `_rv_pull`'s strict reply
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
        "expected both _rv_acquire and _rv_pull on UDS: {:?}",
        seen.b_to_a
    );
    let rerouted_bytes = response_bytes(&owner.reg, "tcp") - before;
    assert!(
        rerouted_bytes < len as u64,
        "TCP carried {rerouted_bytes} response bytes for a staged UDS call. Result: {response:?}",
    );
    shutdown([&owner, &consumer]).await;
}

/// If `_rv_acquire` grants a lease for a named `get`, and the owner then loses
/// the arrival transport before sending the strict reply, the owner must
/// release that lease so `unregister_data` frees the slot.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_named_get_whose_strict_reply_is_refused_fails_and_ends_its_lease() {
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
    // `reply_capacity` drops its DashMap read guard before calling
    // `max_message_size`. Dropping UDS here lets `serve_acquire` grant the
    // lease and then makes the strict reply fail with `NotServedByPeer`.
    *uds.on_max_message_size.lock() = Some(Box::new(move || {
        owner_velo.register_peer(tcp_only_consumer).unwrap();
        assert_eq!(
            owner_velo.peer_transports(consumer_id),
            Some(vec!["tcp".into()])
        );
    }));

    let len = 300 * 1024;
    let handle = owner.velo.register_data(Bytes::from(vec![0xab; len]));
    let error = tokio::time::timeout(DEADLINE, consumer.velo.get_named(handle, "uds"))
        .await
        .expect("get timed out")
        .expect_err("get must fail when strict acquire reply is refused");
    assert!(
        error.to_string().contains("Reply not sent") && error.to_string().contains("uds"),
        "expected strict reply refusal error, got: {error:#}"
    );

    assert!(owner.velo.unregister_data(handle));
    assert!(
        owner.velo.metadata(handle).await.is_err(),
        "slot stayed alive after unregister_data: acquire lease was orphaned"
    );
    shutdown([&owner, &consumer]).await;
}

/// Transport wrapper with unknown frame capacity (`max_message_size() == None`)
/// that rejects `MessageType::Response` frames via `on_error` while still
/// returning `SendOutcome::Admitted`, or fails admission via a closed
/// `AdmissionGate`.
struct FailingResponseTransport {
    inner: Arc<dyn Transport>,
    failed: Arc<tokio::sync::Notify>,
    fail_admission: bool,
    on_max_message_size: parking_lot::Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl Transport for FailingResponseTransport {
    fn key(&self) -> TransportKey {
        self.inner.key()
    }

    fn address(&self) -> WorkerAddress {
        self.inner.address()
    }

    fn register(&self, peer: PeerInfo) -> Result<(), TransportError> {
        self.inner.register(peer)
    }

    fn unregister(&self, instance_id: InstanceId) {
        self.inner.unregister(instance_id)
    }

    fn set_observability(&self, observability: Arc<dyn velo::ext::TransportObservability>) {
        self.inner.set_observability(observability)
    }

    fn begin_drain(&self) {
        self.inner.begin_drain()
    }

    fn max_message_size(&self, _: InstanceId) -> Option<usize> {
        let action = self.on_max_message_size.lock().take();
        if let Some(action) = action {
            action();
        }
        None
    }

    fn send_message(
        &self,
        instance: InstanceId,
        header: Bytes,
        payload: Bytes,
        message_type: MessageType,
        on_error: Arc<dyn TransportErrorHandler>,
    ) -> SendOutcome {
        if message_type == MessageType::Response {
            if self.fail_admission {
                let (tx, rx) = flume::bounded::<()>(1);
                tx.try_send(()).unwrap();
                let gate = velo::ext::AdmissionGate::new(tx, tokio::runtime::Handle::current());
                let outcome = gate.send(());
                drop(rx);
                self.failed.notify_one();
                return outcome;
            }
            on_error.on_error(header, payload, "zero-byte send limit".to_string());
            self.failed.notify_one();
            return SendOutcome::Admitted;
        }
        self.inner
            .send_message(instance, header, payload, message_type, on_error)
    }

    fn start(
        &self,
        instance: InstanceId,
        adapter: TransportAdapter,
        runtime: tokio::runtime::Handle,
    ) -> BoxFuture<'_, anyhow::Result<()>> {
        self.inner.start(instance, adapter, runtime)
    }

    fn shutdown(&self) {
        self.inner.shutdown()
    }

    fn closed(&self) -> BoxFuture<'_, ()> {
        self.inner.closed()
    }

    fn check_health(
        &self,
        instance: InstanceId,
        timeout: Duration,
    ) -> BoxFuture<'_, Result<(), HealthCheckError>> {
        self.inner.check_health(instance, timeout)
    }
}

/// Invariant I2: any `TransportErrorHandler::on_error` after the transport
/// returned `SendOutcome::Admitted` is ambiguous (a partial batch write can
/// report a frame that already reached the peer), so the owner keeps the
/// acquire lease rather than revoking a potentially live lease. Limitation:
/// a public chunked `get` without a deadline keeps its slot until teardown.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_acquire_reply_failed_through_on_error_keeps_its_lease() {
    let dir = tempfile::tempdir().unwrap();
    let failed = Arc::new(tokio::sync::Notify::new());
    let failing_uds = Arc::new(FailingResponseTransport {
        inner: transport(Kind::Uds, &dir),
        failed: Arc::clone(&failed),
        fail_admission: false,
        on_max_message_size: parking_lot::Mutex::new(None),
    });
    let owner = node_with_transports(vec![transport(Kind::Tcp, &dir), failing_uds]).await;
    let consumer = node(&dir, &[Kind::Uds, Kind::Tcp]).await;
    owner.velo.register_peer(consumer.velo.peer_info()).unwrap();
    consumer.velo.register_peer(owner.velo.peer_info()).unwrap();

    let len = 300 * 1024;
    let handle = owner.velo.register_data(Bytes::from(vec![0xcd; len]));
    let get_task = tokio::spawn({
        let consumer_velo = consumer.velo.clone();
        async move { consumer_velo.get(handle).await }
    });
    tokio::time::timeout(DEADLINE, failed.notified())
        .await
        .expect("acquire reply never hit on_error");
    get_task.abort();

    assert!(owner.velo.unregister_data(handle));
    assert!(
        owner.velo.metadata(handle).await.is_ok(),
        "ambiguous on_error after Admitted must keep the lease"
    );
    shutdown([&owner, &consumer]).await;
}

/// If `_rv_acquire` grants a deadline-free lease and the reply's
/// `SendOutcome::Pending` admission fails, the owner must release the lease
/// once (never twice) so `unregister_data` frees the slot.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_orphaned_acquire_lease_is_released_when_admission_fails() {
    let dir = tempfile::tempdir().unwrap();
    let failed = Arc::new(tokio::sync::Notify::new());
    let failing_uds = Arc::new(FailingResponseTransport {
        inner: transport(Kind::Uds, &dir),
        failed: Arc::clone(&failed),
        fail_admission: true,
        on_max_message_size: parking_lot::Mutex::new(None),
    });
    let owner = node_with_transports(vec![transport(Kind::Tcp, &dir), failing_uds]).await;
    let consumer = node(&dir, &[Kind::Uds, Kind::Tcp]).await;
    owner.velo.register_peer(consumer.velo.peer_info()).unwrap();
    consumer.velo.register_peer(owner.velo.peer_info()).unwrap();

    let len = 300 * 1024;
    let handle = owner.velo.register_data(Bytes::from(vec![0xef; len]));
    let get_task = tokio::spawn({
        let consumer_velo = consumer.velo.clone();
        async move { consumer_velo.get(handle).await }
    });
    tokio::time::timeout(DEADLINE, failed.notified())
        .await
        .expect("acquire reply never hit failing admission");
    get_task.abort();

    assert!(owner.velo.unregister_data(handle));
    let deadline = tokio::time::Instant::now() + DEADLINE;
    while owner.velo.metadata(handle).await.is_ok() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "slot stayed alive after unregister_data: acquire lease leaked after failed admission"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    shutdown([&owner, &consumer]).await;
}

/// Invariant I2 after a discovery miss: when discovery resolves the peer and
/// the transport reports `on_error` after `Admitted`, the failure is ambiguous
/// so the owner keeps the lease rather than revoking a potentially live one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_acquire_reply_failed_through_on_error_after_a_miss_keeps_its_lease() {
    use velo::ext::discovery::PeerDiscovery;

    struct StaticDiscovery(PeerInfo);
    impl PeerDiscovery for StaticDiscovery {
        fn discover_by_worker_id(
            &self,
            worker: velo::WorkerId,
        ) -> BoxFuture<'_, anyhow::Result<PeerInfo>> {
            assert_eq!(worker, self.0.instance_id().worker_id());
            let info = self.0.clone();
            Box::pin(async move { Ok(info) })
        }

        fn discover_by_instance_id(
            &self,
            _: InstanceId,
        ) -> BoxFuture<'_, anyhow::Result<PeerInfo>> {
            unreachable!("reply discovery resolves by worker id")
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let consumer = node(&dir, &[Kind::Uds, Kind::Tcp]).await;
    let consumer_id = consumer.velo.instance_id();
    let failed = Arc::new(tokio::sync::Notify::new());
    let failing_uds = Arc::new(FailingResponseTransport {
        inner: transport(Kind::Uds, &dir),
        failed: Arc::clone(&failed),
        fail_admission: false,
        on_max_message_size: parking_lot::Mutex::new(None),
    });
    let owner = Velo::builder()
        .mux_only()
        .add_transport(transport(Kind::Tcp, &dir))
        .add_transport(failing_uds.clone())
        .discovery(Arc::new(StaticDiscovery(consumer.velo.peer_info())))
        .build()
        .await
        .unwrap();
    owner.register_peer(consumer.velo.peer_info()).unwrap();
    consumer.velo.register_peer(owner.peer_info()).unwrap();

    // Unregister consumer inside `max_message_size` so `serve_acquire` runs
    // and then `try_send_reply_to_worker` misses the table and spawns
    // `finish_reply_miss`, which re-discovers consumer and hits `on_error`.
    let owner_for_hook = owner.clone();
    *failing_uds.on_max_message_size.lock() = Some(Box::new(move || {
        owner_for_hook.unregister_peer(consumer_id);
    }));

    let len = 300 * 1024;
    let handle = owner.register_data(Bytes::from(vec![0x77; len]));
    let get_task = tokio::spawn({
        let consumer_velo = consumer.velo.clone();
        async move { consumer_velo.get(handle).await }
    });
    tokio::time::timeout(DEADLINE, failed.notified())
        .await
        .expect("discovery-miss acquire reply never hit on_error");
    get_task.abort();

    assert!(owner.unregister_data(handle));
    assert!(
        owner.metadata(handle).await.is_ok(),
        "ambiguous on_error after discovery miss must keep the lease"
    );
    owner
        .shutdown(velo::ShutdownPolicy::Timeout(Duration::from_secs(2)))
        .await;
    consumer
        .velo
        .shutdown(velo::ShutdownPolicy::Timeout(Duration::from_secs(2)))
        .await;
}

/// Invariant I1 case e, with discovery: when the acquire reply misses the peer
/// table and discovery does not find the consumer either, the reply never
/// left and the owner ends the lease.
///
/// Such a reply is finished on the messenger's tracker (`finish_reply_miss`),
/// not in the handler, and that path has a cleanup call of its own. Without
/// discovery a miss fails in the handler, which is the path of the test
/// below. With the tracker's cleanup call removed, every other test passed.
///
/// The test waits for the lookup, which runs after the lease was given.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_acquire_lease_is_ended_when_its_reply_misses_and_discovery_fails() {
    use velo::ext::discovery::PeerDiscovery;

    /// A discovery that knows nobody, and tells the test that it was asked.
    struct KnowsNobody(Arc<tokio::sync::Notify>);
    impl PeerDiscovery for KnowsNobody {
        fn discover_by_worker_id(
            &self,
            worker: velo::WorkerId,
        ) -> BoxFuture<'_, anyhow::Result<PeerInfo>> {
            self.0.notify_one();
            Box::pin(async move { anyhow::bail!("worker {worker:?} is not known") })
        }

        fn discover_by_instance_id(
            &self,
            _: InstanceId,
        ) -> BoxFuture<'_, anyhow::Result<PeerInfo>> {
            unreachable!("reply discovery resolves by worker id")
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let consumer = node(&dir, &[Kind::Uds, Kind::Tcp]).await;
    let consumer_id = consumer.velo.instance_id();
    let asked = Arc::new(tokio::sync::Notify::new());
    let uds = Arc::new(FailingResponseTransport {
        inner: transport(Kind::Uds, &dir),
        failed: Arc::new(tokio::sync::Notify::new()),
        fail_admission: false,
        on_max_message_size: parking_lot::Mutex::new(None),
    });
    let owner = Velo::builder()
        .mux_only()
        .add_transport(transport(Kind::Tcp, &dir))
        .add_transport(uds.clone())
        .discovery(Arc::new(KnowsNobody(Arc::clone(&asked))))
        .build()
        .await
        .unwrap();
    owner.register_peer(consumer.velo.peer_info()).unwrap();
    consumer.velo.register_peer(owner.peer_info()).unwrap();

    // Unregister the consumer inside `max_message_size`, so the handler gives
    // the lease and its reply then misses the table.
    let owner_for_hook = owner.clone();
    *uds.on_max_message_size.lock() = Some(Box::new(move || {
        owner_for_hook.unregister_peer(consumer_id);
    }));

    let len = 300 * 1024;
    let handle = owner.register_data(Bytes::from(vec![0x66; len]));
    let get_task = tokio::spawn({
        let consumer_velo = consumer.velo.clone();
        async move { consumer_velo.get(handle).await }
    });
    tokio::time::timeout(DEADLINE, asked.notified())
        .await
        .expect("the reply's miss never asked discovery");
    get_task.abort();

    assert!(owner.unregister_data(handle));
    let deadline = tokio::time::Instant::now() + DEADLINE;
    while owner.metadata(handle).await.is_ok() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "slot stayed alive after unregister_data: the lease of a reply that discovery \
             could not deliver was not ended"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    owner
        .shutdown(velo::ShutdownPolicy::Timeout(Duration::from_secs(2)))
        .await;
    consumer
        .velo
        .shutdown(velo::ShutdownPolicy::Timeout(Duration::from_secs(2)))
        .await;
}

/// Invariant I1 case e: when the acquire reply misses the peer table and
/// cannot be resolved (no discovery), the reply definitely never left and the
/// owner ends the lease.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_acquire_lease_is_ended_when_its_reply_misses_and_the_lookup_fails() {
    let dir = tempfile::tempdir().unwrap();
    let unregistered = Arc::new(tokio::sync::Notify::new());
    let failing_uds = Arc::new(FailingResponseTransport {
        inner: transport(Kind::Uds, &dir),
        failed: Arc::new(tokio::sync::Notify::new()),
        fail_admission: false,
        on_max_message_size: parking_lot::Mutex::new(None),
    });
    let owner = node_with_transports(vec![transport(Kind::Tcp, &dir), failing_uds.clone()]).await;
    let consumer = node(&dir, &[Kind::Uds, Kind::Tcp]).await;
    let consumer_id = consumer.velo.instance_id();
    owner.velo.register_peer(consumer.velo.peer_info()).unwrap();
    consumer.velo.register_peer(owner.velo.peer_info()).unwrap();

    let owner_velo = owner.velo.clone();
    let notify = Arc::clone(&unregistered);
    *failing_uds.on_max_message_size.lock() = Some(Box::new(move || {
        owner_velo.unregister_peer(consumer_id);
        notify.notify_one();
    }));

    let len = 300 * 1024;
    let handle = owner.velo.register_data(Bytes::from(vec![0x55; len]));
    let get_task = tokio::spawn({
        let consumer_velo = consumer.velo.clone();
        async move { consumer_velo.get(handle).await }
    });
    tokio::time::timeout(DEADLINE, unregistered.notified())
        .await
        .expect("acquire handler never ran");
    get_task.abort();

    assert!(owner.velo.unregister_data(handle));
    let deadline = tokio::time::Instant::now() + DEADLINE;
    while owner.velo.metadata(handle).await.is_ok() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "slot stayed alive after unregister_data: acquire lease leaked on failed miss"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    shutdown([&owner, &consumer]).await;
}

/// Invariant I2: a transport `on_error` reported after the acquire reply was
/// already delivered (for example from a partial batch write) must never
/// revoke a live lease that the consumer holds.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failure_reported_after_the_acquire_reply_was_written_keeps_the_lease() {
    let dir = tempfile::tempdir().unwrap();
    let uds = CappedUds::new(transport(Kind::Uds, &dir), 1024 * 1024);
    let owner = node_with_transports(vec![uds.clone()]).await;
    let reader = node(&dir, &[Kind::Uds]).await;
    owner.velo.register_peer(reader.velo.peer_info()).unwrap();
    reader.velo.register_peer(owner.velo.peer_info()).unwrap();
    let handle = owner.velo.register_data(Bytes::from_static(b"data"));
    uds.capture_report.store(true, Ordering::SeqCst);
    let (data, lease) = reader.velo.get(handle).await.unwrap();
    assert_eq!(data, Bytes::from_static(b"data"));
    assert!(owner.velo.unregister_data(handle));
    assert!(owner.velo.metadata(handle).await.is_ok());
    uds.report
        .lock()
        .take()
        .expect("acquire reply error handler")();
    assert!(
        owner.velo.metadata(handle).await.is_ok(),
        "late batch failure freed a slot while the reader still held lease {lease}"
    );
    reader.velo.detach(handle, lease).await.unwrap();
    shutdown([&owner, &reader]).await;
}

/// Invariant I3: when the consumer loses its pinned route after `_rv_acquire`,
/// `_rv_pull` fails without leaving the pinned route, and the cleanup detach
/// takes one unrouted retry over the primary so the public lease is reclaimed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lost_route_after_acquire_still_ends_the_public_lease() {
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
    let data = Bytes::from(vec![7; 300 * 1024]);
    let handle = owner.velo.register_data(data.clone());
    let mut fetched = false;
    let seen = traffic(&consumer.reg, &owner.reg, async {
        let result = tokio::time::timeout(DEADLINE, consumer.velo.get(handle))
            .await
            .expect("get reached no result before its deadline");
        if let Ok((bytes, _)) = result {
            assert!(bytes == data);
            fetched = true;
        }
    })
    .await;
    assert_eq!(seen.a_to_b.get(&("uds".into(), "message".into())), Some(&1));
    // the one unrouted detach; payload frames never leave the pinned route
    assert_eq!(
        seen.a_to_b.get(&("tcp".into(), "message".into())),
        Some(&1),
        "expected only the one unrouted detach on TCP; payload returned: {fetched}",
    );
    assert!(
        response_bytes(&owner.reg, "tcp") - before_tcp_resp < 1024,
        "owner-to-consumer TCP response bytes exceeded 1024"
    );
    assert!(!fetched);
    assert!(owner.velo.unregister_data(handle));
    // `traffic` returns when the owner has counted the detach frame in, and
    // that is before `_rv_detach` runs. So wait for the slot to go.
    let deadline = tokio::time::Instant::now() + DEADLINE;
    while owner.velo.metadata(handle).await.is_ok() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "undeliverable detach left a live slot after unregister_data"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    shutdown([&owner, &consumer]).await;
}

/// Invariant I4: an unnamed `get` is not strict, so when the owner loses the
/// arrival transport during `_rv_acquire`, the reply falls back to the owner's
/// primary transport and the transfer succeeds.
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
    let handle = owner.velo.register_data(data.clone());
    let (fetched, lease) = tokio::time::timeout(DEADLINE, consumer.velo.get(handle))
        .await
        .expect("get timed out")
        .expect("unnamed get must succeed via primary fallback");
    assert_eq!(fetched, data);
    assert!(
        reply_reroutes(&owner.reg) >= 1,
        "expected at least one reply reroute on owner"
    );
    consumer.velo.detach(handle, lease).await.unwrap();
    shutdown([&owner, &consumer]).await;
}

/// When an unnamed acquire reply falls back to a tiny primary transport (32 B),
/// the `ReplyTooLarge` error reply is cut to fit that transport so the caller
/// fails at once and the lease is ended.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_acquire_reply_is_answered_within_a_small_fallback() {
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
    let handle = owner.velo.register_data(Bytes::from(vec![0xab; len]));
    let _error = tokio::time::timeout(Duration::from_secs(2), consumer.velo.get(handle))
        .await
        .expect("get timed out")
        .expect_err("get must fail when fallback reply is too large");
    assert!(owner.velo.unregister_data(handle));
    assert!(
        owner.velo.metadata(handle).await.is_err(),
        "slot stayed alive after unregister_data: acquire lease was orphaned"
    );
    shutdown([&owner, &consumer]).await;
}

/// When a strict acquire reply is refused with `NotServedByPeer` and the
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
    let handle = owner.velo.register_data(Bytes::from(vec![0xab; len]));
    let _error = tokio::time::timeout(
        Duration::from_secs(2),
        consumer.velo.get_named(handle, "uds"),
    )
    .await
    .expect("get_named timed out")
    .expect_err("get_named must fail when strict acquire reply is refused");
    assert!(owner.velo.unregister_data(handle));
    assert!(
        owner.velo.metadata(handle).await.is_err(),
        "slot stayed alive after unregister_data: acquire lease was orphaned"
    );
    shutdown([&owner, &consumer]).await;
}

fn active_slots(reg: &Registry) -> u64 {
    reg.gather()
        .into_iter()
        .find(|f| f.name() == "velo_rendezvous_active_slots")
        .and_then(|f| f.get_metric().first().map(|m| m.get_gauge().value() as u64))
        .unwrap_or(0)
}

/// Invariants I5 & I6: if the peer loses routed-fetch capability during the
/// `_hello` handshake before the staged payload frame is sent, the final check
/// inside `try_send_routed` refuses with `WouldStage` and discards the staged
/// payload so `velo_rendezvous_active_slots` returns to 0.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_capability_lost_before_dispatch_refuses_and_discards_the_staged_payload() {
    let dir = tempfile::tempdir().unwrap();
    let a = node(&dir, &[Kind::Tcp, Kind::Uds]).await;
    let uds = CappedUds::new(transport(Kind::Uds, &dir), 1024 * 1024);
    let b = node_with_transports(vec![transport(Kind::Tcp, &dir), uds.clone()]).await;
    let info = b.velo.peer_info();
    let id = info.instance_id();
    a.velo.register_peer(info.clone()).unwrap();
    b.velo.register_peer(a.velo.peer_info()).unwrap();
    let plain: BTreeMap<_, _> = ["tcp", "uds"]
        .into_iter()
        .map(|k| (k, info.worker_address().get_entry(k).unwrap().unwrap()))
        .collect();
    let old = PeerInfo::new(
        id,
        WorkerAddress::from_encoded(Bytes::from(rmp_serde::to_vec(&plain).unwrap())),
    );
    let av = a.velo.clone();
    let ran = Arc::new(AtomicU64::new(0));
    let nr = ran.clone();
    *uds.before_response.lock() = Some(Box::new(move || {
        av.register_peer(old).unwrap();
        nr.fetch_add(1, Ordering::SeqCst);
    }));
    let sent = a
        .velo
        .unary("echo_len")
        .unwrap()
        .raw_payload(Bytes::from(vec![1; 300 * 1024]))
        .instance(id)
        .transport("uds")
        .timeout(DEADLINE)
        .send()
        .await;
    assert_eq!(ran.load(Ordering::SeqCst), 1);
    let err = sent.expect_err("capability removed before payload dispatch must fail");
    assert!(
        matches!(
            err.downcast_ref::<velo::TransportChoiceError>(),
            Some(velo::TransportChoiceError::WouldStage { transport, .. }) if transport.as_str() == "uds"
        ),
        "expected WouldStage on uds, got {err:#}"
    );
    assert_eq!(
        active_slots(&a.reg),
        0,
        "staged payload was not discarded on WouldStage"
    );
    let control = a
        .velo
        .unary("echo_len")
        .unwrap()
        .raw_payload(Bytes::from(vec![1; 300 * 1024]))
        .instance(id)
        .transport("uds")
        .timeout(DEADLINE)
        .send()
        .await
        .unwrap_err();
    assert!(matches!(
        control.downcast_ref::<velo::TransportChoiceError>(),
        Some(velo::TransportChoiceError::WouldStage { .. })
    ));
    shutdown([&a, &b]).await;
}

#[cfg(feature = "services")]
#[tokio::test]
async fn a_discovered_older_peer_refuses_a_large_named_send() {
    use velo::discovery::FilesystemPeerDiscovery;

    let dir = tempfile::tempdir().unwrap();
    let peer = node(&dir, &[Kind::Tcp, Kind::Uds]).await;
    let info = peer.velo.peer_info();
    let id = info.instance_id();
    let plain: BTreeMap<_, _> = ["tcp", "uds"]
        .into_iter()
        .map(|k| (k, info.worker_address().get_entry(k).unwrap().unwrap()))
        .collect();
    let legacy = PeerInfo::new(
        id,
        WorkerAddress::from_encoded(Bytes::from(rmp_serde::to_vec(&plain).unwrap())),
    );
    let discovery = Arc::new(FilesystemPeerDiscovery::new(dir.path().join("peers.json")).unwrap());
    let _registration = discovery.register_peer_info(&legacy).await.unwrap();
    let caller = super::node_with_builder(
        &dir,
        &[Kind::Tcp, Kind::Uds],
        Velo::builder().discovery(discovery),
    )
    .await;
    peer.velo.register_peer(caller.velo.peer_info()).unwrap();
    assert!(caller.velo.peer_transports(id).is_none());
    let result = caller
        .velo
        .unary("echo_len")
        .unwrap()
        .transport("uds")
        .raw_payload(Bytes::from(vec![1; 300 * 1024]))
        .worker(id.worker_id())
        .timeout(DEADLINE)
        .send()
        .await;
    assert!(
        matches!(
            result
                .as_ref()
                .err()
                .and_then(|e| e.downcast_ref::<velo::TransportChoiceError>()),
            Some(velo::TransportChoiceError::WouldStage { .. })
        ),
        "discovery sent without the capability: {result:?}"
    );
    shutdown([&caller, &peer]).await;
}

/// Invariant I8: a node with a transport keyed `_velo_routed_fetch` still
/// builds and advertises routed fetch in `PeerInfo.capabilities`.
#[tokio::test]
async fn a_transport_keyed_like_the_old_marker_still_builds() {
    let t = velo::transports::tcp::TcpTransportBuilder::new()
        .key("_velo_routed_fetch".into())
        .from_listener(std::net::TcpListener::bind("127.0.0.1:0").unwrap())
        .unwrap()
        .build()
        .unwrap();
    let v = Velo::builder()
        .mux_only()
        .add_transport(Arc::new(t))
        .build()
        .await
        .expect("existing transport key must still build");
    assert!(v.peer_info().capabilities().contains("velo.routed-fetch/1"));
    v.shutdown(velo::ShutdownPolicy::Timeout(Duration::from_secs(2)))
        .await;
}

/// Invariant I8: an endpoint value under `_velo_routed_fetch` that does not
/// equal the exact marker token must not be treated as routed-fetch support.
#[cfg(feature = "services")]
#[tokio::test]
async fn an_endpoint_under_the_marker_key_is_not_routed_fetch_support() {
    use velo::discovery::FilesystemPeerDiscovery;

    let dir = tempfile::tempdir().unwrap();
    let peer = node(&dir, &[Kind::Tcp, Kind::Uds]).await;
    let info = peer.velo.peer_info();
    let id = info.instance_id();
    let mut plain: BTreeMap<_, _> = ["tcp", "uds"]
        .into_iter()
        .map(|k| (k, info.worker_address().get_entry(k).unwrap().unwrap()))
        .collect();
    plain.insert("_velo_routed_fetch", Bytes::from_static(b"127.0.0.1:9988"));
    let legacy = PeerInfo::new(
        id,
        WorkerAddress::from_encoded(Bytes::from(rmp_serde::to_vec(&plain).unwrap())),
    );
    let discovery = Arc::new(FilesystemPeerDiscovery::new(dir.path().join("peers.json")).unwrap());
    let _registration = discovery.register_peer_info(&legacy).await.unwrap();
    let caller = super::node_with_builder(
        &dir,
        &[Kind::Tcp, Kind::Uds],
        Velo::builder().discovery(discovery),
    )
    .await;
    peer.velo.register_peer(caller.velo.peer_info()).unwrap();
    assert!(caller.velo.peer_transports(id).is_none());
    let result = caller
        .velo
        .unary("echo_len")
        .unwrap()
        .transport("uds")
        .raw_payload(Bytes::from(vec![1; 300 * 1024]))
        .worker(id.worker_id())
        .timeout(DEADLINE)
        .send()
        .await;
    assert!(
        matches!(
            result
                .as_ref()
                .err()
                .and_then(|e| e.downcast_ref::<velo::TransportChoiceError>()),
            Some(velo::TransportChoiceError::WouldStage { .. })
        ),
        "discovery sent without the capability: {result:?}"
    );
    shutdown([&caller, &peer]).await;
}

/// Invariant I8: `_rv_route` is an ordinary application header again; the
/// fetch route rides inside `_rv` as `<handle>@<key>`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_application_rv_route_header_passes_through() {
    let dir = tempfile::tempdir().unwrap();
    let (owner, receiver) = pair(&dir, &[Kind::Tcp, Kind::Uds], &[Kind::Tcp, Kind::Uds]).await;
    let id = receiver.velo.instance_id();
    // Answers with the `_rv_route` header it was given and the payload's
    // length, so the test sees both what the handler got and what was fetched.
    receiver
        .velo
        .register_handler(
            Handler::unary_handler("rv_route_and_len", |c| {
                let route = c
                    .headers
                    .as_ref()
                    .and_then(|headers| headers.get("_rv_route"))
                    .cloned()
                    .unwrap_or_default();
                Ok(Some(Bytes::from(format!("{route}:{}", c.payload.len()))))
            })
            .build(),
        )
        .unwrap();
    owner.velo.available_handlers(id).await.unwrap();
    let info = owner.velo.peer_info();
    let plain: BTreeMap<_, _> = ["tcp", "uds"]
        .into_iter()
        .map(|k| (k, info.worker_address().get_entry(k).unwrap().unwrap()))
        .collect();
    receiver
        .velo
        .register_peer(PeerInfo::new(
            owner.velo.instance_id(),
            WorkerAddress::from_encoded(Bytes::from(rmp_serde::to_vec(&plain).unwrap())),
        ))
        .unwrap();
    let len = 300usize * 1024;
    let handle = owner.velo.register_data(Bytes::from(vec![1; len]));
    let hdr = std::collections::HashMap::from([
        ("_rv".into(), handle.as_u128().to_string()),
        ("_rv_route".into(), "app-value".into()),
    ]);
    let response = owner
        .velo
        .unary("rv_route_and_len")
        .unwrap()
        .headers(hdr)
        .instance(id)
        .timeout(DEADLINE)
        .send()
        .await;
    assert_eq!(response.unwrap(), Bytes::from(format!("app-value:{len}")));
    shutdown([&owner, &receiver]).await;
}

/// Invariant I8: a transport keyed `_velo_routed_fetch` is an ordinary
/// transport, and its node still advertises routed-fetch support in
/// `PeerInfo.capabilities`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transport_keyed_like_the_old_marker_is_an_ordinary_transport() {
    let dir = tempfile::tempdir().unwrap();
    let marker_tcp = Arc::new(
        velo::transports::tcp::TcpTransportBuilder::new()
            .key("_velo_routed_fetch".into())
            .from_listener(std::net::TcpListener::bind("127.0.0.1:0").unwrap())
            .unwrap()
            .build()
            .unwrap(),
    );
    let x = node_with_transports(vec![marker_tcp, transport(Kind::Uds, &dir)]).await;
    let y = node(&dir, &[Kind::Tcp, Kind::Uds]).await;

    x.velo.register_peer(y.velo.peer_info()).unwrap();
    assert_eq!(
        x.velo.peer_transports(y.velo.instance_id()),
        Some(vec!["uds".into()])
    );

    y.velo.register_peer(x.velo.peer_info()).unwrap();
    let len = 300 * 1024;
    let seen = traffic(&y.reg, &x.reg, async {
        let reply = y
            .velo
            .unary("echo_len")
            .unwrap()
            .transport("uds")
            .raw_payload(Bytes::from(vec![1; len]))
            .instance(x.velo.instance_id())
            .timeout(DEADLINE)
            .send()
            .await
            .unwrap();
        assert_eq!(&reply[..], &len.to_le_bytes());
    })
    .await;
    assert_eq!(seen.transports(), vec!["uds".to_string()]);
    shutdown([&x, &y]).await;
}

/// Invariant I8: a transport keyed `_velo_routed_fetch` whose address is empty
/// does not interfere with routed-fetch support in `PeerInfo.capabilities`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transport_with_an_empty_address_does_not_change_routed_fetch_support() {
    struct EmptyMarkerTransport;

    impl Transport for EmptyMarkerTransport {
        fn key(&self) -> TransportKey {
            TransportKey::from("_velo_routed_fetch")
        }

        fn address(&self) -> WorkerAddress {
            WorkerAddress::empty()
        }

        fn register(&self, _peer: PeerInfo) -> Result<(), TransportError> {
            Err(TransportError::NoEndpoint)
        }

        fn send_message(
            &self,
            _target: InstanceId,
            header: Bytes,
            payload: Bytes,
            _message_type: MessageType,
            on_error: Arc<dyn TransportErrorHandler>,
        ) -> SendOutcome {
            on_error.on_error(header, payload, "empty marker transport".to_string());
            SendOutcome::Admitted
        }

        fn start(
            &self,
            _instance_id: InstanceId,
            _channels: TransportAdapter,
            _rt: tokio::runtime::Handle,
        ) -> BoxFuture<'_, anyhow::Result<()>> {
            Box::pin(async { Ok(()) })
        }

        fn shutdown(&self) {}

        fn check_health(
            &self,
            _instance_id: InstanceId,
            _timeout: Duration,
        ) -> BoxFuture<'_, Result<(), HealthCheckError>> {
            Box::pin(async { Ok(()) })
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let x = node_with_transports(vec![
        Arc::new(EmptyMarkerTransport),
        transport(Kind::Uds, &dir),
    ])
    .await;
    let info = x.velo.peer_info();
    assert_eq!(
        info.worker_address()
            .get_entry("_velo_routed_fetch")
            .unwrap(),
        None
    );
    assert!(info.capabilities().contains("velo.routed-fetch/1"));
    shutdown([&x, &x]).await;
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
    })
    .await;
    assert_eq!(seen.transports(), vec!["uds".to_string()]);
    shutdown([&a, &b]).await;
}

/// Invariant I9: a registration without routed-fetch support lowers the peer's
/// flag before any transport installs the new endpoint, so a staged named send
/// racing with the downgrade is refused with `WouldStage` and never reaches the
/// replacement endpoint.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_downgrade_in_progress_refuses_a_staged_named_send() {
    let dir = tempfile::tempdir().unwrap();
    let uds = CappedUds::new(transport(Kind::Uds, &dir), 1024 * 1024);
    let a = node_with_transports(vec![transport(Kind::Tcp, &dir), uds.clone()]).await;
    let old_address = node(&dir, &[Kind::Tcp, Kind::Uds]).await;
    let replacement = node(&dir, &[Kind::Uds]).await;
    let peer = old_address.velo.instance_id();
    a.velo.register_peer(old_address.velo.peer_info()).unwrap();
    old_address.velo.register_peer(a.velo.peer_info()).unwrap();
    a.velo.available_handlers(peer).await.unwrap();
    let endpoint = replacement
        .velo
        .peer_info()
        .worker_address()
        .get_entry("uds")
        .unwrap()
        .unwrap();
    let new_peer = PeerInfo::new(
        peer,
        WorkerAddress::from_encoded(Bytes::from(
            rmp_serde::to_vec(&BTreeMap::from([("uds", endpoint)])).unwrap(),
        )),
    );
    let (reached, started) = tokio::sync::oneshot::channel();
    let (resume, pause) = std::sync::mpsc::channel();
    *uds.after_register.lock() = Some(Box::new(move || {
        reached.send(()).unwrap();
        pause.recv_timeout(Duration::from_secs(8)).unwrap();
    }));
    let client = a.velo.clone();
    let change = tokio::task::spawn_blocking(move || client.register_peer(new_peer));
    tokio::time::timeout(DEADLINE, started)
        .await
        .unwrap()
        .unwrap();
    let sending = a.velo.clone();
    let sending = tokio::spawn(async move {
        sending
            .am_send("note")
            .unwrap()
            .transport("uds")
            .raw_payload(Bytes::from(vec![9; 300 * 1024]))
            .instance(peer)
            .send()
            .await
    });
    let reached_unmarked_endpoint = tokio::time::timeout(Duration::from_secs(1), async {
        while !super::frames(&replacement.reg)
            .iter()
            .any(|((t, d, m), n)| t == "uds" && d == "inbound" && m == "message" && *n > 0)
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .is_ok();
    resume.send(()).unwrap();
    change.await.unwrap().unwrap();
    let result = sending.await.unwrap();
    shutdown([&a, &old_address]).await;
    replacement
        .velo
        .shutdown(super::ShutdownPolicy::Timeout(Duration::from_secs(2)))
        .await;
    assert!(
        !reached_unmarked_endpoint,
        "staged frame reached the replacement UDS endpoint before its missing capability was published: {result:?}"
    );
    assert!(
        result.as_ref().is_err_and(|e| matches!(
            e.downcast_ref::<velo::TransportChoiceError>(),
            Some(velo::TransportChoiceError::WouldStage { transport, .. })
                if transport.as_str() == "uds"
        )),
        "expected WouldStage on uds, got {result:?}"
    );
}

/// Pins today's transport behaviour (limit of invariant I9), not a goal:
/// in-tree transports keep an already-open connection on its original endpoint
/// across a re-registration of the same `InstanceId`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_live_connection_outlasts_a_reregistration() {
    let dir = tempfile::tempdir().unwrap();
    let a = node(&dir, &[Kind::Tcp, Kind::Uds]).await;
    let old_address = node(&dir, &[Kind::Tcp, Kind::Uds]).await;
    let replacement = node(&dir, &[Kind::Uds]).await;
    let peer = old_address.velo.instance_id();

    a.velo.register_peer(old_address.velo.peer_info()).unwrap();
    old_address.velo.register_peer(a.velo.peer_info()).unwrap();

    // Open A's UDS connection to Old with one small named message.
    let reply = a
        .velo
        .unary("echo_len")
        .unwrap()
        .transport("uds")
        .raw_payload(Bytes::from_static(b"open"))
        .instance(peer)
        .timeout(DEADLINE)
        .send()
        .await
        .unwrap();
    assert_eq!(&reply[..], &4usize.to_le_bytes());

    let before_old = *super::frames(&old_address.reg)
        .get(&("uds".into(), "inbound".into(), "message".into()))
        .unwrap_or(&0);

    // Re-register the same instance id with Replacement's UDS endpoint and
    // routed-fetch support.
    let endpoint = replacement
        .velo
        .peer_info()
        .worker_address()
        .get_entry("uds")
        .unwrap()
        .unwrap();
    let caps = ["velo.routed-fetch/1"].into_iter().collect();
    let replacement_record = PeerInfo::new(
        peer,
        WorkerAddress::from_encoded(Bytes::from(
            rmp_serde::to_vec(&BTreeMap::from([("uds", endpoint)])).unwrap(),
        )),
    )
    .with_capabilities(caps);
    a.velo.register_peer(replacement_record).unwrap();

    let len = 300 * 1024;
    a.velo
        .am_send("note")
        .unwrap()
        .transport("uds")
        .raw_payload(Bytes::from(vec![7; len]))
        .instance(peer)
        .send()
        .await
        .unwrap();

    let reached_old = tokio::time::timeout(DEADLINE, async {
        loop {
            let now = *super::frames(&old_address.reg)
                .get(&("uds".into(), "inbound".into(), "message".into()))
                .unwrap_or(&0);
            if now > before_old {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .is_ok();
    let replacement_inbound = *super::frames(&replacement.reg)
        .get(&("uds".into(), "inbound".into(), "message".into()))
        .unwrap_or(&0);

    shutdown([&a, &old_address]).await;
    replacement
        .velo
        .shutdown(super::ShutdownPolicy::Timeout(Duration::from_secs(2)))
        .await;
    assert!(reached_old, "expected live UDS connection to keep Old");
    assert_eq!(replacement_inbound, 0);
}

/// Invariant I7: an explicit caller-sent named `_hello` over the staging
/// threshold is refused with `WouldStage` even when the receiver knows the sender.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_caller_sent_named_hello_over_the_threshold_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let a = node_with_transports(vec![transport(Kind::Uds, &dir), Arc::new(Pad)]).await;
    let b = node(&dir, &[Kind::Uds]).await;
    a.velo.register_peer(b.velo.peer_info()).unwrap();
    b.velo.register_peer(a.velo.peer_info()).unwrap();
    let info = serde_json::to_vec(&serde_json::json!({"peer_info": a.velo.peer_info()})).unwrap();
    assert!(info.len() > 256 * 1024);
    let reply = a
        .velo
        .messenger()
        .unary_streaming("_hello")
        .transport("uds")
        .raw_payload(Bytes::from(info))
        .instance(b.velo.instance_id())
        .timeout(DEADLINE)
        .send()
        .await;
    shutdown([&a, &b]).await;
    assert!(
        reply.as_ref().is_err_and(|e| matches!(
            e.downcast_ref::<velo::TransportChoiceError>(),
            Some(velo::TransportChoiceError::WouldStage { .. })
        )),
        "oversized named hello returned {reply:?}"
    );
}

/// Invariant I7: an explicit caller-sent named `_hello` over the staging
/// threshold on first contact is refused immediately with `WouldStage`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_caller_sent_named_hello_on_first_contact_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let a = node_with_transports(vec![transport(Kind::Uds, &dir), Arc::new(Pad)]).await;
    let b = node(&dir, &[Kind::Uds]).await;
    a.velo.register_peer(b.velo.peer_info()).unwrap();
    assert!(b.velo.peer_transports(a.velo.instance_id()).is_none());
    let info = serde_json::to_vec(&serde_json::json!({"peer_info": a.velo.peer_info()})).unwrap();
    assert!(info.len() > 256 * 1024);
    let reply = a
        .velo
        .messenger()
        .unary_streaming("_hello")
        .transport("uds")
        .raw_payload(Bytes::from(info))
        .instance(b.velo.instance_id())
        .timeout(DEADLINE)
        .send()
        .await;
    shutdown([&a, &b]).await;
    assert!(
        reply.as_ref().is_err_and(|e| matches!(
            e.downcast_ref::<velo::TransportChoiceError>(),
            Some(velo::TransportChoiceError::WouldStage { .. })
        )),
        "oversized named hello returned {reply:?}"
    );
}

/// Invariant I3: cancelling a public `get` after it has learned its lease id
/// (while a chunk pull is in flight) drops the armed `LeaseGuard` and ends the
/// lease on the owner.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_get_cancelled_during_a_pull_ends_its_lease() {
    let dir = tempfile::tempdir().unwrap();
    let uds = CappedUds::new(transport(Kind::Uds, &dir), 1024 * 1024);
    let owner = node_with_transports(vec![uds.clone()]).await;
    let reader = node(&dir, &[Kind::Uds]).await;
    owner.velo.register_peer(reader.velo.peer_info()).unwrap();
    reader.velo.register_peer(owner.velo.peer_info()).unwrap();
    let handle = owner.velo.register_data(Bytes::from(vec![1; 300 * 1024]));
    let (reached, started) = tokio::sync::oneshot::channel();
    let (resume, pause) = std::sync::mpsc::channel();
    *uds.hold_chunk.lock() = Some(Box::new(move || {
        reached.send(()).unwrap();
        pause.recv_timeout(Duration::from_secs(8)).unwrap();
    }));
    let client = reader.velo.clone();
    let read = tokio::spawn(async move { client.get(handle).await });
    tokio::time::timeout(DEADLINE, started)
        .await
        .unwrap()
        .unwrap();
    read.abort();
    assert!(read.await.unwrap_err().is_cancelled());
    resume.send(()).unwrap();
    assert!(owner.velo.unregister_data(handle));
    let removed = tokio::time::timeout(Duration::from_secs(2), async {
        while owner.velo.metadata(handle).await.is_ok() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .is_ok();
    shutdown([&owner, &reader]).await;
    assert!(
        removed,
        "owner retained a deadline-free lease after the reader dropped get during pull"
    );
}

/// Invariant I3: cancelling a public `get_into` after it has learned its lease
/// id (while a chunk pull is in flight) drops the armed `LeaseGuard` and ends
/// the lease on the owner.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_get_into_cancelled_during_a_pull_ends_its_lease() {
    let dir = tempfile::tempdir().unwrap();
    let uds = CappedUds::new(transport(Kind::Uds, &dir), 1024 * 1024);
    let owner = node_with_transports(vec![uds.clone()]).await;
    let reader = node(&dir, &[Kind::Uds]).await;
    owner.velo.register_peer(reader.velo.peer_info()).unwrap();
    reader.velo.register_peer(owner.velo.peer_info()).unwrap();
    let handle = owner.velo.register_data(Bytes::from(vec![1; 300 * 1024]));
    let (reached, started) = tokio::sync::oneshot::channel();
    let (resume, pause) = std::sync::mpsc::channel();
    *uds.hold_chunk.lock() = Some(Box::new(move || {
        reached.send(()).unwrap();
        pause.recv_timeout(Duration::from_secs(8)).unwrap();
    }));
    let client = reader.velo.clone();
    let read = tokio::spawn(async move {
        let mut dest = Vec::new();
        client.get_into(handle, &mut dest).await
    });
    tokio::time::timeout(DEADLINE, started)
        .await
        .unwrap()
        .unwrap();
    read.abort();
    assert!(read.await.unwrap_err().is_cancelled());
    resume.send(()).unwrap();
    assert!(owner.velo.unregister_data(handle));
    let removed = tokio::time::timeout(Duration::from_secs(2), async {
        while owner.velo.metadata(handle).await.is_ok() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .is_ok();
    shutdown([&owner, &reader]).await;
    assert!(
        removed,
        "owner retained a deadline-free lease after the reader dropped get_into during pull"
    );
}

/// Pins the stated limitation in invariant I3: a `get` cancelled after its
/// `_rv_acquire` left and before the answer arrived does not know the lease id,
/// so the deadline-free lease stays until the owner tears down. This test flips
/// when a protocol fix lands.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_get_cancelled_before_its_acquire_answer_keeps_the_lease() {
    let dir = tempfile::tempdir().unwrap();
    let uds = CappedUds::new(transport(Kind::Uds, &dir), 1024 * 1024);
    let owner = node_with_transports(vec![uds.clone()]).await;
    let reader = node(&dir, &[Kind::Uds]).await;
    owner.velo.register_peer(reader.velo.peer_info()).unwrap();
    reader.velo.register_peer(owner.velo.peer_info()).unwrap();
    let handle = owner.velo.register_data(Bytes::from(vec![1; 300 * 1024]));
    let (reached, started) = tokio::sync::oneshot::channel();
    let (resume, pause) = std::sync::mpsc::channel();
    *uds.hold_first_response.lock() = Some(Box::new(move || {
        reached.send(()).unwrap();
        pause.recv_timeout(Duration::from_secs(8)).unwrap();
    }));
    let client = reader.velo.clone();
    let read = tokio::spawn(async move { client.get(handle).await });
    tokio::time::timeout(DEADLINE, started)
        .await
        .unwrap()
        .unwrap();
    read.abort();
    assert!(read.await.unwrap_err().is_cancelled());
    resume.send(()).unwrap();
    assert!(owner.velo.unregister_data(handle));
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(
        owner.velo.metadata(handle).await.is_ok(),
        "expected deadline-free lease to stay after pre-answer cancel"
    );
    shutdown([&owner, &reader]).await;
}

/// Invariant I9: registrations of one peer run one at a time, so an earlier
/// supported registration paused after UDS took its endpoint cannot publish
/// after a later downgrade and re-enable staging to the replacement endpoint.
///
/// Schedule: pause a supported registration of `peer` inside UDS `register`;
/// spawn a downgrade registration of `peer` (no capabilities) and verify it
/// waits for the first registration; resume and join both; send a 300 KiB
/// named `uds` message and assert `WouldStage` with nothing reaching the
/// replacement endpoint.
///
/// The downgrade has reached the lock when the instance's registration
/// contention count has risen by one: it counts only a registration that
/// found the lock held. A count of the lock's `Arc` shows a clone, not a lock
/// attempt. A fixed sleep instead let a slow worker thread start the
/// downgrade after the check, and the test then passed with the lock removed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_completed_downgrade_is_not_undone_by_an_earlier_registration() {
    let dir = tempfile::tempdir().unwrap();
    let uds = CappedUds::new(transport(Kind::Uds, &dir), 1024 * 1024);
    let a = node_with_transports(vec![transport(Kind::Tcp, &dir), uds.clone()]).await;
    let old_address = node(&dir, &[Kind::Tcp, Kind::Uds]).await;
    let replacement = node(&dir, &[Kind::Uds]).await;
    let peer = old_address.velo.instance_id();
    a.velo.register_peer(old_address.velo.peer_info()).unwrap();
    old_address.velo.register_peer(a.velo.peer_info()).unwrap();
    a.velo.available_handlers(peer).await.unwrap();
    let endpoint = replacement
        .velo
        .peer_info()
        .worker_address()
        .get_entry("uds")
        .unwrap()
        .unwrap();
    let new_peer = PeerInfo::new(
        peer,
        WorkerAddress::from_encoded(Bytes::from(
            rmp_serde::to_vec(&BTreeMap::from([("uds", endpoint)])).unwrap(),
        )),
    );
    let (reached, started) = tokio::sync::oneshot::channel();
    let (resume, pause) = std::sync::mpsc::channel();
    *uds.after_register.lock() = Some(Box::new(move || {
        reached.send(()).unwrap();
        pause.recv_timeout(Duration::from_secs(8)).unwrap();
    }));
    let client = a.velo.clone();
    let supported = old_address.velo.peer_info();
    let change = tokio::task::spawn_blocking(move || client.register_peer(supported));
    tokio::time::timeout(DEADLINE, started)
        .await
        .unwrap()
        .unwrap();
    let client2 = a.velo.clone();
    let before = a.velo.registration_contentions();
    let downgrade = tokio::task::spawn_blocking(move || client2.register_peer(new_peer));
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while a.velo.registration_contentions() == before {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the downgrade never found the registration lock held"
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    // With the lock the downgrade cannot finish now. One that skipped the
    // lock finishes well inside this time.
    let end = tokio::time::Instant::now() + Duration::from_millis(200);
    while tokio::time::Instant::now() < end {
        assert!(
            !downgrade.is_finished(),
            "second registration of the same peer must wait for the running one"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    resume.send(()).unwrap();
    change.await.unwrap().unwrap();
    downgrade.await.unwrap().unwrap();
    let sending = a.velo.clone();
    let sending = tokio::spawn(async move {
        sending
            .am_send("note")
            .unwrap()
            .transport("uds")
            .raw_payload(Bytes::from(vec![9; 300 * 1024]))
            .instance(peer)
            .send()
            .await
    });
    let reached_unmarked_endpoint = tokio::time::timeout(Duration::from_secs(1), async {
        while !super::frames(&replacement.reg)
            .iter()
            .any(|((t, d, m), n)| t == "uds" && d == "inbound" && m == "message" && *n > 0)
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .is_ok();
    let result = sending.await.unwrap();
    shutdown([&a, &old_address]).await;
    replacement
        .velo
        .shutdown(super::ShutdownPolicy::Timeout(Duration::from_secs(2)))
        .await;
    assert!(
        !reached_unmarked_endpoint,
        "staged frame reached the replacement UDS endpoint after its downgrade completed: {result:?}"
    );
    assert!(
        result.as_ref().is_err_and(|e| matches!(
            e.downcast_ref::<velo::TransportChoiceError>(),
            Some(velo::TransportChoiceError::WouldStage { transport, .. })
                if transport.as_str() == "uds"
        )),
        "expected WouldStage on uds, got {result:?}"
    );
}
