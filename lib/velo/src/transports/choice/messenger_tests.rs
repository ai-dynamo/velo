// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! A messenger with two transports, `wide` (added first, so the primary) and
//! `narrow` (a small frame capacity). Each records what it was asked to
//! send, so a test reads which transport carried a frame, and whether that
//! transport's own capacity refused it. A request "arrives" on a transport
//! through the adapter the backend numbered for it.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use bytes::Bytes;
use prometheus::Registry;
use velo_ext::{
    HealthCheckError, InstanceId, MessageType, PeerInfo, SendOutcome, Transport, TransportAdapter,
    TransportError, TransportErrorHandler, TransportKey, WorkerAddress,
};

use super::{PeerProbeError, Route, TransportChoiceError};
use crate::Handler;
use crate::messenger::Messenger;
use crate::messenger::common::ActiveMessage;
use crate::messenger::common::messages::MessageMetadata;
use crate::messenger::common::responses::ResponseId;
use crate::observability::VeloMetrics;
use crate::transports::address::WorkerAddressBuilder;

const WIDE: usize = 1 << 20;
const NARROW: usize = 4 * 1024;

/// A transport that takes every frame up to `capacity` and refuses the rest,
/// as a real transport's frame check does: through the send's error handler.
struct Recording {
    key: TransportKey,
    capacity: usize,
    sent: Mutex<Vec<(MessageType, Bytes, Bytes)>>,
    refused: AtomicUsize,
    probes: AtomicUsize,
    adapter: OnceLock<TransportAdapter>,
    on_register: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl Recording {
    fn new(key: &str, capacity: usize) -> Arc<Self> {
        Arc::new(Self {
            key: TransportKey::from(key),
            capacity,
            sent: Mutex::new(Vec::new()),
            refused: AtomicUsize::new(0),
            probes: AtomicUsize::new(0),
            adapter: OnceLock::new(),
            on_register: Mutex::new(None),
        })
    }

    fn sent_types(&self) -> Vec<MessageType> {
        self.sent
            .lock()
            .unwrap()
            .iter()
            .map(|(t, _, _)| *t)
            .collect()
    }

    fn sent_count(&self) -> usize {
        self.sent.lock().unwrap().len()
    }

    /// Hand `frame` to the runtime as if it came in on this transport.
    fn deliver(&self, (header, payload): (Bytes, Bytes)) {
        let adapter = self.adapter.get().expect("started");
        assert!(matches!(
            adapter.admit_message(header, payload),
            velo_ext::AdmitOutcome::Admitted
        ));
    }
}

impl Transport for Recording {
    fn key(&self) -> TransportKey {
        self.key.clone()
    }

    fn address(&self) -> WorkerAddress {
        address(&[self.key.as_str()])
    }

    fn max_message_size(&self, _target: InstanceId) -> Option<usize> {
        Some(self.capacity)
    }

    /// A peer is served when its address has this transport's key.
    fn register(&self, peer: PeerInfo) -> Result<(), TransportError> {
        let hook = self.on_register.lock().unwrap().take();
        if let Some(hook) = hook {
            hook();
        }
        match peer.worker_address().get_entry(self.key.as_str()) {
            Ok(Some(_)) => Ok(()),
            _ => Err(TransportError::NoEndpoint),
        }
    }

    fn send_message(
        &self,
        _target: InstanceId,
        header: Bytes,
        payload: Bytes,
        message_type: MessageType,
        on_error: Arc<dyn TransportErrorHandler>,
    ) -> SendOutcome {
        if header.len() + payload.len() > self.capacity {
            self.refused.fetch_add(1, Ordering::SeqCst);
            on_error.on_error(header, payload, format!("over {} capacity", self.key));
            return SendOutcome::Admitted;
        }
        self.sent
            .lock()
            .unwrap()
            .push((message_type, header, payload));
        SendOutcome::Admitted
    }

    fn start(
        &self,
        _instance_id: InstanceId,
        channels: TransportAdapter,
        _rt: tokio::runtime::Handle,
    ) -> futures::future::BoxFuture<'_, anyhow::Result<()>> {
        let _ = self.adapter.set(channels);
        Box::pin(async { Ok(()) })
    }

    fn shutdown(&self) {}

    fn check_health(
        &self,
        _instance_id: InstanceId,
        _timeout: Duration,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<(), HealthCheckError>> + Send + '_>,
    > {
        self.probes.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(()) })
    }
}

/// An address with an entry for each key.
fn address(keys: &[&str]) -> WorkerAddress {
    let mut builder = WorkerAddressBuilder::new();
    for key in keys {
        builder
            .add_entry(*key, Bytes::from(format!("{key}://peer")))
            .unwrap();
    }
    builder.build().unwrap()
}

/// Add the routed-fetch capability to `peer`.
fn routed(peer: PeerInfo) -> PeerInfo {
    let caps = [super::ROUTED_FETCH].into_iter().collect();
    peer.with_capabilities(caps)
}

async fn node_routed(peer_keys: &[&str]) -> Node {
    let n = node(peer_keys).await;
    n.messenger
        .register_peer(routed(PeerInfo::new(n.peer, address(peer_keys))))
        .unwrap();
    n
}

struct Node {
    messenger: Arc<Messenger>,
    wide: Arc<Recording>,
    narrow: Arc<Recording>,
    registry: Registry,
    /// A peer registered with an entry for each key in `peer_keys`.
    peer: InstanceId,
}

async fn node(peer_keys: &[&str]) -> Node {
    node_with_narrow(peer_keys, NARROW).await
}

async fn node_with_narrow(peer_keys: &[&str], narrow: usize) -> Node {
    let wide = Recording::new("wide", WIDE);
    let narrow = Recording::new("narrow", narrow);
    let registry = Registry::new();
    let messenger = crate::messenger::MessengerParts::new()
        .add_transport(wide.clone())
        .add_transport(narrow.clone())
        .metrics(Arc::new(VeloMetrics::register(&registry).unwrap()))
        .build()
        .await
        .unwrap();
    let peer = InstanceId::new_v4();
    messenger
        .register_peer(PeerInfo::new(peer, address(peer_keys)))
        .unwrap();
    // A handler that answers with as many bytes as its request names.
    messenger
        .register_handler(
            Handler::unary_handler("sized", |ctx| {
                let n = u32::from_le_bytes(ctx.payload[..4].try_into().unwrap());
                Ok(Some(Bytes::from(vec![7u8; n as usize])))
            })
            .build(),
        )
        .unwrap();
    Node {
        messenger,
        wide,
        narrow,
        registry,
        peer,
    }
}

/// A unary request from `peer` for a reply of `reply_len` bytes.
fn request_from(peer: InstanceId, reply_len: u32) -> (Bytes, Bytes) {
    let id = ResponseId::from_u128(u128::from(peer.worker_id().as_u64()) | (1u128 << 64));
    let message = ActiveMessage {
        metadata: MessageMetadata::new_unary(id, "sized".to_string(), None),
        payload: Bytes::copy_from_slice(&reply_len.to_le_bytes()),
    };
    let (header, payload, _) = crate::messenger::client::encode_outbound(message, None).unwrap();
    (header, payload)
}

/// Wait for a count that only grows to reach `at_least`.
async fn reaches(count: impl Fn() -> usize, at_least: usize) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while count() < at_least {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("the count never got there");
}

fn reroutes(registry: &Registry, wanted: &str, used: &str) -> f64 {
    crate::observability::test_helpers::MetricSnapshot::from_registry(registry).counter(
        "velo_transport_reply_reroutes_total",
        &[("wanted", wanted), ("used", used)],
    )
}

/// The budget a send sizes against is the capacity of the transport it will
/// use. Sized to the narrow budget, a frame fills the narrow transport
/// exactly; one byte more and the narrow transport refuses it, while the same
/// payload unnamed rides the wide primary.
#[tokio::test]
async fn the_named_budget_is_exact_at_the_named_transports_capacity() {
    let node = node(&["wide", "narrow"]).await;
    let backend = node.messenger.backend();
    let route = backend
        .named_route(backend.transport_route(&"narrow".into()).unwrap())
        .unwrap();
    let budget = node
        .messenger
        .effective_eager_payload(node.peer, route, "_sink", None);
    let send = |len: usize, named: bool| {
        let mut builder = node
            .messenger
            .am_send_streaming("_sink")
            .unwrap()
            .raw_payload(Bytes::from(vec![0u8; len]))
            .instance(node.peer);
        if named {
            builder = builder.transport("narrow");
        }
        builder.send()
    };

    let primary = node
        .messenger
        .effective_eager_payload(node.peer, Route::Primary, "_sink", None);
    assert_eq!(
        WIDE - primary,
        NARROW - budget,
        "one envelope comes off each transport's own capacity"
    );

    send(budget, true)
        .await
        .expect("a budget-sized named send fits");
    let (header, payload) = {
        let sent = node.narrow.sent.lock().unwrap();
        assert_eq!(sent.len(), 1);
        (sent[0].1.clone(), sent[0].2.clone())
    };
    assert_eq!(header.len() + payload.len(), NARROW);

    let over = send(budget + 1, true).await;
    assert!(over.is_err(), "one byte over the named capacity is refused");
    assert_eq!(node.narrow.refused.load(Ordering::SeqCst), 1);
    assert_eq!(node.wide.sent_count(), 0, "a named send never falls back");

    send(budget + 1, false)
        .await
        .expect("the primary carries it");
    assert_eq!(node.wide.sent_count(), 1);
    assert_eq!(node.narrow.sent_count(), 1);
}

/// A reply goes back over the transport its request came in on, and that
/// transport's capacity bounds it: a frame that fills the narrow capacity is
/// sent on the narrow transport, and one byte more is never sent on the
/// primary. The narrow transport then carries an error reply in its place
/// (`a_reply_over_its_transports_capacity_is_answered_with_an_error`).
#[tokio::test]
async fn a_reply_follows_its_request_and_that_transports_capacity() {
    let node = node(&["wide", "narrow"]).await;
    // An empty reply first, to learn the reply header's size: it carries the
    // request's headers back, which tracing can add to.
    node.narrow.deliver(request_from(node.peer, 0));
    reaches(|| node.narrow.sent_count(), 1).await;
    let header_len = node.narrow.sent.lock().unwrap()[0].1.len();
    let fits = (NARROW - header_len) as u32;

    node.narrow.deliver(request_from(node.peer, fits));
    reaches(|| node.narrow.sent_count(), 2).await;
    assert_eq!(
        node.narrow.sent_types(),
        vec![MessageType::Response, MessageType::Response]
    );
    let (_, header, payload) = node.narrow.sent.lock().unwrap()[1].clone();
    assert_eq!(header.len() + payload.len(), NARROW);

    node.narrow.deliver(request_from(node.peer, fits + 1));
    reaches(|| node.narrow.sent_count(), 3).await;
    let (_, header, payload) = node.narrow.sent.lock().unwrap()[2].clone();
    assert!(header.len() + payload.len() < NARROW, "the error reply");
    assert_eq!(node.narrow.refused.load(Ordering::SeqCst), 0);
    assert_eq!(node.wide.sent_count(), 0, "no reply leaves on the primary");
    assert_eq!(reroutes(&node.registry, "narrow", "wide"), 0.0);

    // The same request on the primary is answered on the primary.
    node.wide.deliver(request_from(node.peer, fits + 1));
    reaches(|| node.wide.sent_count(), 1).await;
    assert_eq!(node.wide.sent_types(), vec![MessageType::Response]);
}

/// A request that came in on a transport the caller is not registered on is
/// answered over the caller's primary, and counted with both transports, so
/// a pinned edge whose replies leave it can be alerted on.
#[tokio::test]
async fn a_reply_the_arrival_transport_cannot_carry_goes_over_the_primary_and_is_counted() {
    let node = node(&["wide"]).await;
    node.narrow.deliver(request_from(node.peer, 8));
    reaches(|| node.wide.sent_count(), 1).await;
    assert_eq!(node.wide.sent_types(), vec![MessageType::Response]);
    assert_eq!(node.narrow.sent_count(), 0);
    assert_eq!(reroutes(&node.registry, "narrow", "wide"), 1.0);
}

/// The choice errors are typed, need no slot, and never send.
#[tokio::test]
async fn choice_errors_are_typed_and_send_nothing() {
    let node = node(&["wide"]).await;
    let backend = node.messenger.backend();

    assert_eq!(
        backend.transport_route(&"quic".into()),
        Err(TransportChoiceError::NotInstalled {
            transport: "quic".into()
        })
    );
    let error = node
        .messenger
        .unary("sized")
        .unwrap()
        .raw_payload(Bytes::from_static(&[0, 0, 0, 0]))
        .instance(node.peer)
        .transport("narrow")
        .send()
        .await
        .unwrap_err();
    assert_eq!(
        error.downcast_ref::<TransportChoiceError>(),
        Some(&TransportChoiceError::NotServedByPeer {
            peer: node.peer,
            transport: "narrow".into()
        })
    );
    assert_eq!(
        node.messenger
            .client()
            .response_manager
            .pending_outcome_count(),
        0
    );

    let other = node_with_id().await;
    let foreign = other.backend().transport_route(&"wide".into()).unwrap();
    let error = node
        .messenger
        .am_send("sized")
        .unwrap()
        .raw_payload(Bytes::new())
        .instance(node.peer)
        .route(foreign)
        .send()
        .await
        .unwrap_err();
    assert!(matches!(
        error.downcast_ref::<TransportChoiceError>(),
        Some(TransportChoiceError::ForeignRoute { .. })
    ));
    assert_eq!(node.wide.sent_count() + node.narrow.sent_count(), 0);
}

async fn node_with_id() -> Arc<Messenger> {
    crate::messenger::MessengerParts::new()
        .add_transport(Recording::new("wide", WIDE))
        .build()
        .await
        .unwrap()
}

/// A call pinned to a transport sends its handshake there too: with the
/// peer's handlers unknown, the `_hello` that precedes the call goes over the
/// named transport, and nothing goes over the primary.
#[tokio::test]
async fn the_handshake_of_a_named_call_uses_the_named_transport() {
    let node = node(&["wide", "narrow"]).await;
    let call = node
        .messenger
        .unary("sized")
        .unwrap()
        .raw_payload(Bytes::from_static(&[0, 0, 0, 0]))
        .instance(node.peer)
        .transport("narrow")
        .send();
    // Nobody answers the `_hello`; the call stays parked on it.
    let pending = tokio::spawn(call);
    reaches(|| node.narrow.sent_count(), 1).await;
    pending.abort();
    let (_, header, _) = node.narrow.sent.lock().unwrap()[0].clone();
    assert_eq!(
        crate::messenger::common::messages::handler_name_from_request_header(&header),
        Some(&b"_hello"[..])
    );
    assert_eq!(node.wide.sent_count(), 0);
}

/// `peer_transports` lists the transports the peer is registered on, primary
/// first; `route_capacity` reads the named transport's capacity; `probe_peer`
/// probes the named transport only. A transport the peer is not on is an
/// error for both, not a fallback.
#[tokio::test]
async fn peer_transports_capacity_and_probe_read_the_named_transport() {
    let node = node(&["wide", "narrow"]).await;
    let backend = node.messenger.backend();
    assert_eq!(
        backend.peer_transports(node.peer),
        Some(vec!["wide".into(), "narrow".into()])
    );
    assert_eq!(
        backend.transport_keys(),
        vec!["wide".into(), "narrow".into()]
    );
    let narrow = backend.transport_route(&"narrow".into()).unwrap();
    assert_eq!(backend.route_capacity(node.peer, narrow), Ok(Some(NARROW)));
    backend
        .probe_peer(node.peer, narrow, Duration::from_secs(1))
        .await
        .unwrap();
    assert_eq!(node.narrow.probes.load(Ordering::SeqCst), 1);
    assert_eq!(node.wide.probes.load(Ordering::SeqCst), 0);

    let stranger = InstanceId::new_v4();
    assert_eq!(backend.peer_transports(stranger), None);
    assert_eq!(
        backend.route_capacity(stranger, narrow),
        Err(TransportChoiceError::PeerNotRegistered { peer: stranger })
    );
    // No probe ran, so this is a route that cannot be used, not a failed
    // probe: the same error as `route_capacity` and a named send give.
    assert!(matches!(
        backend
            .probe_peer(stranger, narrow, Duration::from_secs(1))
            .await,
        Err(PeerProbeError::Choice(TransportChoiceError::PeerNotRegistered { peer }))
            if peer == stranger
    ));
    assert_eq!(node.narrow.probes.load(Ordering::SeqCst), 1);

    let only_wide = node_only_wide().await;
    let backend = only_wide.messenger.backend();
    let narrow = backend.transport_route(&"narrow".into()).unwrap();
    assert_eq!(
        backend.peer_transports(only_wide.peer),
        Some(vec!["wide".into()])
    );
    let not_served = TransportChoiceError::NotServedByPeer {
        peer: only_wide.peer,
        transport: "narrow".into(),
    };
    assert_eq!(
        backend.route_capacity(only_wide.peer, narrow),
        Err(not_served.clone())
    );
    assert!(matches!(
        backend
            .probe_peer(only_wide.peer, narrow, Duration::from_secs(1))
            .await,
        Err(PeerProbeError::Choice(error)) if error == not_served
    ));
    assert_eq!(only_wide.narrow.probes.load(Ordering::SeqCst), 0);
    assert_eq!(only_wide.wide.probes.load(Ordering::SeqCst), 0);
}

async fn node_only_wide() -> Node {
    node(&["wide"]).await
}

/// Registering the peer again with fewer transports clears their bits: a
/// send named onto one it dropped fails, and the route reports it.
#[tokio::test]
async fn a_re_registration_replaces_the_served_transports() {
    let node = node(&["wide", "narrow"]).await;
    let backend = node.messenger.backend();
    let narrow = backend.transport_route(&"narrow".into()).unwrap();
    assert!(
        backend
            .check_served(node.peer, Route::Named(narrow.origin))
            .is_ok()
    );
    node.messenger
        .register_peer(PeerInfo::new(node.peer, address(&["wide"])))
        .unwrap();
    assert_eq!(
        backend.peer_transports(node.peer),
        Some(vec!["wide".into()])
    );
    assert!(
        backend
            .check_served(node.peer, Route::Named(narrow.origin))
            .is_err()
    );
}

/// A named send that the peer cannot take is refused before slot
/// acquisition, so it reports the route even with every slot taken: a
/// caller that refuses edges learns why, not that the arena is full. The
/// unnamed send is the control that the arena really is full.
#[tokio::test]
async fn a_refused_route_is_reported_with_the_slot_arena_exhausted() {
    let node = node(&["wide"]).await;
    let client = node.messenger.client();
    let mut held = Vec::new();
    while let Ok(awaiter) = client.register_outcome() {
        held.push(awaiter);
    }
    assert!(!held.is_empty());

    let unnamed = node
        .messenger
        .am_send("sized")
        .unwrap()
        .raw_payload(Bytes::new())
        .instance(node.peer)
        .send()
        .await
        .unwrap_err();
    assert!(
        unnamed.downcast_ref::<TransportChoiceError>().is_none(),
        "the control send fails on the arena: {unnamed}"
    );

    for named in [
        node.messenger
            .am_send("sized")
            .unwrap()
            .transport("narrow")
            .raw_payload(Bytes::new())
            .instance(node.peer)
            .send()
            .await,
        node.messenger
            .am_send("sized")
            .unwrap()
            .transport("narrow")
            .raw_payload(Bytes::new())
            .worker(node.peer.worker_id())
            .send()
            .await,
    ] {
        assert_eq!(
            named.unwrap_err().downcast_ref::<TransportChoiceError>(),
            Some(&TransportChoiceError::NotServedByPeer {
                peer: node.peer,
                transport: "narrow".into()
            })
        );
    }
    assert_eq!(node.wide.sent_count() + node.narrow.sent_count(), 0);
}

#[tokio::test(start_paused = true)]
async fn a_timed_out_named_send_waiting_for_a_slot_stays_unsent() {
    use futures::future::BoxFuture;
    use tokio::sync::Notify;
    use velo_ext::{PeerDiscovery, WorkerId};

    struct Discovery {
        peer: PeerInfo,
        entered: Notify,
        release: Notify,
    }

    impl PeerDiscovery for Discovery {
        fn discover_by_worker_id(
            &self,
            worker: WorkerId,
        ) -> BoxFuture<'_, anyhow::Result<PeerInfo>> {
            Box::pin(async move {
                assert_eq!(worker, self.peer.instance_id().worker_id());
                self.entered.notify_one();
                self.release.notified().await;
                Ok(self.peer.clone())
            })
        }

        fn discover_by_instance_id(
            &self,
            _: InstanceId,
        ) -> BoxFuture<'_, anyhow::Result<PeerInfo>> {
            unreachable!("the send resolves a worker ID");
        }
    }

    let peer = InstanceId::new_v4();
    let worker = peer.worker_id();
    let discovery = Arc::new(Discovery {
        peer: PeerInfo::new(peer, address(&["narrow"])),
        entered: Notify::new(),
        release: Notify::new(),
    });
    let narrow = Recording::new("narrow", NARROW);
    let messenger = crate::messenger::MessengerParts::new()
        .discovery(discovery.clone())
        .add_transport(narrow.clone())
        .build()
        .await
        .unwrap();
    let client = messenger.client();
    let mut held = Vec::new();
    while let Ok(awaiter) = client.register_outcome() {
        held.push(awaiter);
    }
    assert!(!held.is_empty());

    let deadline = Duration::from_secs(10);
    let mut call = messenger
        .unary("sized")
        .unwrap()
        .transport("narrow")
        .worker(worker)
        .await_capacity()
        .timeout(deadline)
        .send();
    discovery.entered.notified().await;
    discovery.release.notify_one();
    reaches(
        || usize::from(messenger.backend().try_translate_worker_id(worker).is_ok()),
        1,
    )
    .await;
    let error = (&mut call).await.unwrap_err();
    assert!(error.is::<crate::RequestTimeout>());
    assert_eq!(call.admission_state(), velo_ext::AdmissionState::Failed);
    assert_eq!(narrow.sent_count(), 0);

    held.clear();
    let sent = tokio::time::timeout(Duration::from_millis(100), async {
        while narrow.sent_count() == 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await;
    assert!(
        sent.is_err(),
        "the timed-out call sent a frame after a slot freed"
    );
}

/// A named send whose payload the stager would take is refused before it
/// takes a slot when the peer did not advertise routed-fetch support (the
/// older-receiver case: `node()`'s peer address omits `_velo_routed_fetch`).
/// Staging without receiver support would move the payload's bytes in a fetch
/// the call does not route, possibly by RDMA. One byte under the threshold
/// goes out on the named transport; the unnamed send of the same large payload
/// stages as before.
#[tokio::test]
async fn a_named_send_that_would_stage_is_refused_before_a_slot() {
    const THRESHOLD: usize = 1024;
    let node = node(&["wide", "narrow"]).await;
    let manager = Arc::new(crate::rendezvous::RendezvousManager::new(
        velo_ext::WorkerId::from_u64(7),
    ));
    node.messenger.set_large_payload_support(
        Arc::new(
            crate::rendezvous::transparent::RendezvousStager::new(manager.clone())
                .with_threshold(THRESHOLD),
        ),
        Arc::new(crate::rendezvous::transparent::RendezvousResolver::new(
            manager,
        )),
    );
    let send = |len: usize, named: bool| {
        let mut builder = node
            .messenger
            .am_send_streaming("_sink")
            .unwrap()
            .raw_payload(Bytes::from(vec![0u8; len]))
            .instance(node.peer);
        if named {
            builder = builder.transport("narrow");
        }
        builder.send()
    };

    let error = send(THRESHOLD + 1, true).await.unwrap_err();
    assert_eq!(
        error.downcast_ref::<TransportChoiceError>(),
        Some(&TransportChoiceError::WouldStage {
            transport: "narrow".into(),
            len: THRESHOLD + 1,
            threshold: THRESHOLD,
        })
    );
    assert_eq!(
        node.messenger
            .client()
            .response_manager
            .pending_outcome_count(),
        0
    );
    assert_eq!(node.wide.sent_count() + node.narrow.sent_count(), 0);

    send(THRESHOLD, true)
        .await
        .expect("at the threshold it is not staged");
    assert_eq!(node.narrow.sent_count(), 1);

    send(THRESHOLD + 1, false)
        .await
        .expect("an unnamed send stages");
    let (_, header, payload) = node.wide.sent.lock().unwrap()[0].clone();
    assert!(payload.is_empty(), "staging leaves no payload to carry");
    assert!(header.len() < THRESHOLD);
}

/// A sync (ack or nack) request from `peer` for handler `handler`.
fn sync_request_from(peer: InstanceId, handler: &str) -> (ResponseId, (Bytes, Bytes)) {
    let id = ResponseId::from_u128(u128::from(peer.worker_id().as_u64()) | (2u128 << 64));
    let message = ActiveMessage {
        metadata: MessageMetadata::new_sync(id, handler.to_string(), None),
        payload: Bytes::new(),
    };
    let (header, payload, _) = crate::messenger::client::encode_outbound(message, None).unwrap();
    (id, (header, payload))
}

/// A JSON-encoded unary or sync request from `peer` for handler `handler`.
fn typed_request_from(peer: InstanceId, handler: &str, json: &[u8], unary: bool) -> (Bytes, Bytes) {
    let id = ResponseId::from_u128(u128::from(peer.worker_id().as_u64()) | (3u128 << 64));
    let metadata = if unary {
        MessageMetadata::new_unary(id, handler.to_string(), None)
    } else {
        MessageMetadata::new_sync(id, handler.to_string(), None)
    };
    let message = ActiveMessage {
        metadata,
        payload: Bytes::copy_from_slice(json),
    };
    let (header, payload, _) = crate::messenger::client::encode_outbound(message, None).unwrap();
    (header, payload)
}

/// The id `request_from` puts on its request.
fn unary_id(peer: InstanceId) -> ResponseId {
    ResponseId::from_u128(u128::from(peer.worker_id().as_u64()) | (1u128 << 64))
}

/// A reply that its transport cannot carry must still end the call. The
/// transport refuses an oversized frame at this node, through the send's
/// error handler, and nothing reaches the caller: a caller with no timeout
/// then waits for ever. This was so before replies followed the request, for
/// a reply over the primary's limit. Replies that follow the request made it
/// worse: a reply that fits the responder's primary can be over the limit of
/// the transport the request came in on.
///
/// So the responder checks the reply against the transport it takes, before
/// the send. A reply that is too large is not offered to the transport. The
/// caller gets a short error reply in its place, over the same transport,
/// that names the transport and both sizes. The reply never moves to the
/// primary: a caller that keeps an edge on one transport must be able to
/// rely on that for the reply too.
#[tokio::test]
async fn a_reply_over_its_transports_capacity_is_answered_with_an_error() {
    use crate::messenger::common::events::Outcome;
    use crate::messenger::common::responses::decode_response_header;

    let node = node(&["wide", "narrow"]).await;
    node.narrow
        .deliver(request_from(node.peer, (NARROW + 1) as u32));
    reaches(|| node.narrow.sent_count(), 1).await;

    let (message_type, header, payload) = node.narrow.sent.lock().unwrap()[0].clone();
    assert_eq!(message_type, MessageType::Response);
    let (id, outcome, _) = decode_response_header(header).unwrap();
    assert_eq!(id, unary_id(node.peer), "the error names the caller's call");
    assert!(matches!(outcome, Outcome::Error));
    let text = String::from_utf8(payload.to_vec()).unwrap();
    assert!(
        text.contains("narrow") && text.contains(&NARROW.to_string()),
        "the error names the transport and its limit: {text}"
    );
    assert_eq!(
        node.narrow.refused.load(Ordering::SeqCst),
        0,
        "the oversized reply was offered to the transport"
    );
    assert_eq!(node.wide.sent_count(), 0, "no reply leaves on the primary");
    assert_eq!(reroutes(&node.registry, "narrow", "wide"), 0.0);
    // The handler's own reply is counted as not sent. The count is made
    // after the error reply is handed on, so wait for it.
    reaches(
        || {
            crate::observability::test_helpers::MetricSnapshot::from_registry(&node.registry)
                .counter(
                    "velo_messenger_dispatch_failures_total",
                    &[("stage", "response_send"), ("reason", "unary")],
                ) as usize
        },
        1,
    )
    .await;
}

/// The same for a nack. Its payload is the handler's error text, which has
/// no bound. A nack over the transport's capacity is replaced by a short
/// nack, so an `am_sync` caller is answered too.
#[tokio::test]
async fn a_nack_over_its_transports_capacity_is_answered_with_a_short_nack() {
    use crate::messenger::common::events::{EventType, Outcome, decode_event_header};

    let node = node(&["wide", "narrow"]).await;
    node.messenger
        .register_handler(
            Handler::am_handler("long_error", |_ctx| {
                Err(anyhow::anyhow!("{}", "e".repeat(NARROW + 1)))
            })
            .build(),
        )
        .unwrap();
    let (id, request) = sync_request_from(node.peer, "long_error");
    node.narrow.deliver(request);
    reaches(|| node.narrow.sent_count(), 1).await;

    let (message_type, header, payload) = node.narrow.sent.lock().unwrap()[0].clone();
    assert_eq!(message_type, MessageType::Ack);
    let Some(EventType::Ack(got, Outcome::Error)) = decode_event_header(header) else {
        panic!("the reply is not a nack");
    };
    assert_eq!(got, id);
    assert!(payload.len() < NARROW);
    assert_eq!(node.narrow.refused.load(Ordering::SeqCst), 0);
    assert_eq!(node.wide.sent_count(), 0, "no reply leaves on the primary");
}

/// A named send to an instance that is not registered is refused before slot
/// acquisition, like a named send to a peer that is not on the transport.
/// With every slot taken it reports the peer, not a full arena, and with
/// `await_capacity` it does not wait for a slot to learn that it cannot
/// send. The unnamed send keeps its old behavior: it fails on the arena.
#[tokio::test]
async fn a_named_send_to_an_unregistered_instance_is_refused_before_a_slot() {
    let node = node(&["wide"]).await;
    let stranger = InstanceId::new_v4();
    let client = node.messenger.client();
    let mut held = Vec::new();
    while let Ok(awaiter) = client.register_outcome() {
        held.push(awaiter);
    }
    assert!(!held.is_empty());

    let unnamed = node
        .messenger
        .am_send("sized")
        .unwrap()
        .raw_payload(Bytes::new())
        .instance(stranger)
        .send()
        .await
        .unwrap_err();
    assert!(
        unnamed.downcast_ref::<TransportChoiceError>().is_none(),
        "the control send fails on the arena: {unnamed}"
    );

    let refused = TransportChoiceError::PeerNotRegistered { peer: stranger };
    let named = node
        .messenger
        .am_send("sized")
        .unwrap()
        .transport("wide")
        .raw_payload(Bytes::new())
        .instance(stranger)
        .send()
        .await
        .unwrap_err();
    assert_eq!(named.downcast_ref::<TransportChoiceError>(), Some(&refused));

    // With `await_capacity` the send would wait for a slot that never comes.
    let waiting = tokio::time::timeout(
        Duration::from_secs(5),
        node.messenger
            .unary("sized")
            .unwrap()
            .transport("wide")
            .raw_payload(Bytes::new())
            .instance(stranger)
            .await_capacity()
            .send(),
    )
    .await
    .expect("the named send waited for a response slot")
    .unwrap_err();
    assert_eq!(
        waiting.downcast_ref::<TransportChoiceError>(),
        Some(&refused)
    );
    assert_eq!(node.wide.sent_count() + node.narrow.sent_count(), 0);
}

/// A named send refused for a staging header says so. Its payload can be
/// one byte, so an error that reports a payload over the staging threshold
/// would send the caller to shorten a payload that is not the cause.
#[tokio::test]
async fn a_named_send_refused_for_a_staging_header_names_the_header() {
    let node = node(&["wide", "narrow"]).await;
    let error = node
        .messenger
        .am_send("sized")
        .unwrap()
        .headers(std::collections::HashMap::from([(
            crate::messenger::large_payload::RV_HEADER_KEY.to_string(),
            "1".to_string(),
        )]))
        .raw_payload(Bytes::from_static(b"x"))
        .transport("narrow")
        .instance(node.peer)
        .send()
        .await
        .unwrap_err();
    assert_eq!(
        error.downcast_ref::<TransportChoiceError>(),
        Some(&TransportChoiceError::StagingHeader {
            transport: "narrow".into()
        })
    );
    let text = error.to_string();
    assert!(text.contains("_rv"), "{text}");
    assert!(!text.contains("threshold"), "{text}");
    assert_eq!(node.wide.sent_count() + node.narrow.sent_count(), 0);
}

/// A request tagged with a number that is no transport of this node is
/// still answered, over the primary. Only the runtime numbers adapters, but
/// `TransportAdapter::with_origin` is public, so a transport can number its
/// own by mistake. Its replies must not panic the handler task.
///
/// The panic was in the arguments of a `debug!` line, which run only when a
/// subscriber wants that line. So the test runs again in a child process,
/// alone, with a global subscriber at the debug level: a per-thread
/// subscriber in this shared binary may never see the line (see "Check a
/// log line in a process of its own" in the coding gotchas).
#[tokio::test]
async fn a_reply_to_an_origin_that_is_no_transport_goes_over_the_primary() {
    const CHILD: &str = "VELO_TEST_UNKNOWN_ORIGIN_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let test = "transports::choice::messenger_tests::\
                    a_reply_to_an_origin_that_is_no_transport_goes_over_the_primary";
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", test, "--nocapture", "--test-threads=1"])
            .env(CHILD, "1")
            .output()
            .expect("run the test in a child process");
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            output.status.success(),
            "the test failed in its child process:\n{stdout}\n{stderr}"
        );
        assert!(
            stdout.contains("1 passed"),
            "the child process ran no test named {test}:\n{stdout}"
        );
        return;
    }
    tracing::subscriber::set_global_default(
        tracing_subscriber::fmt()
            .with_writer(std::io::sink)
            .with_max_level(tracing::Level::DEBUG)
            .finish(),
    )
    .expect("the child process sets the only global subscriber");

    let node = node(&["wide", "narrow"]).await;
    let unknown = node
        .narrow
        .adapter
        .get()
        .unwrap()
        .clone()
        .with_origin(velo_ext::TransportOrigin::new(7));
    let (header, payload) = request_from(node.peer, 8);
    assert!(matches!(
        unknown.admit_message(header, payload),
        velo_ext::AdmitOutcome::Admitted
    ));
    reaches(|| node.wide.sent_count(), 1).await;
    assert_eq!(node.wide.sent_types(), vec![MessageType::Response]);
    assert_eq!(node.narrow.sent_count(), 0);
}

/// The error reply that takes the place of an oversized reply must fit the
/// transport too. Its text names the transport and both sizes, about 100
/// bytes. A transport that carries less would refuse it as well, and the
/// caller would again wait for ever. So the text is cut to the room that
/// the header leaves, and the frame fills the transport at most. The same
/// holds for the short nack.
#[tokio::test]
async fn the_error_for_a_reply_too_large_is_cut_to_fit_the_transport() {
    use crate::messenger::common::events::{EventType, Outcome, decode_event_header};
    use crate::messenger::common::responses::decode_response_header;

    const TINY: usize = 64;
    let node = node_with_narrow(&["wide", "narrow"], TINY).await;
    node.messenger
        .register_handler(
            Handler::am_handler("long_error", |_ctx| {
                Err(anyhow::anyhow!("{}", "e".repeat(TINY + 1)))
            })
            .build(),
        )
        .unwrap();

    node.narrow
        .deliver(request_from(node.peer, (TINY + 1) as u32));
    reaches(|| node.narrow.sent_count(), 1).await;
    let (message_type, header, payload) = node.narrow.sent.lock().unwrap()[0].clone();
    assert_eq!(message_type, MessageType::Response);
    assert_eq!(header.len() + payload.len(), TINY, "cut to fill the frame");
    let (id, outcome, _) = decode_response_header(header).unwrap();
    assert_eq!(id, unary_id(node.peer));
    assert!(matches!(outcome, Outcome::Error));
    assert!(payload.starts_with(b"Reply not sent: "));

    let (id, request) = sync_request_from(node.peer, "long_error");
    node.narrow.deliver(request);
    reaches(|| node.narrow.sent_count(), 2).await;
    let (message_type, header, payload) = node.narrow.sent.lock().unwrap()[1].clone();
    assert_eq!(message_type, MessageType::Ack);
    assert_eq!(header.len() + payload.len(), TINY, "cut to fill the frame");
    let Some(EventType::Ack(got, Outcome::Error)) = decode_event_header(header) else {
        panic!("the reply is not a nack");
    };
    assert_eq!(got, id);

    assert_eq!(node.narrow.refused.load(Ordering::SeqCst), 0);
    assert_eq!(node.wide.sent_count(), 0, "no reply leaves on the primary");
}

/// The dispatcher's own error replies take the same path as a handler's
/// replies. The error for an unknown handler carries the handler's name,
/// which the caller chose. Over the transport's capacity, it is replaced by
/// a short nack, so the caller is still answered. Before, the dispatcher
/// sent these replies itself and only logged the refusal.
#[tokio::test]
async fn an_unknown_handler_error_over_the_capacity_is_answered_with_a_short_nack() {
    use crate::messenger::common::events::{EventType, Outcome, decode_event_header};

    let node = node(&["wide", "narrow"]).await;
    let (id, request) = sync_request_from(node.peer, &"h".repeat(NARROW));
    node.narrow.deliver(request);
    reaches(|| node.narrow.sent_count(), 1).await;

    let (message_type, header, payload) = node.narrow.sent.lock().unwrap()[0].clone();
    assert_eq!(message_type, MessageType::Ack);
    let Some(EventType::Ack(got, Outcome::Error)) = decode_event_header(header) else {
        panic!("the reply is not a nack");
    };
    assert_eq!(got, id);
    assert!(payload.starts_with(b"Reply not sent: "));
    assert!(payload.len() < NARROW);
    assert_eq!(node.narrow.refused.load(Ordering::SeqCst), 0);
    assert_eq!(node.wide.sent_count(), 0, "no reply leaves on the primary");
}

/// A named call does not stage the `_hello` that goes before it. The
/// `_hello` carries this node's address, and `send_message` stages any
/// payload over the threshold: the peer would then fetch the address apart
/// from the call's route. With the real threshold (256 KiB) only an address
/// with a very large entry gets there, so the threshold here is small. The
/// call is refused before the `_hello` takes a slot. The unnamed call
/// stages its `_hello` as before.
#[tokio::test]
async fn a_named_call_whose_hello_would_stage_is_refused_before_a_slot() {
    const THRESHOLD: usize = 16;
    let node = node(&["wide", "narrow"]).await;
    let manager = Arc::new(crate::rendezvous::RendezvousManager::new(
        velo_ext::WorkerId::from_u64(7),
    ));
    node.messenger.set_large_payload_support(
        Arc::new(
            crate::rendezvous::transparent::RendezvousStager::new(manager.clone())
                .with_threshold(THRESHOLD),
        ),
        Arc::new(crate::rendezvous::transparent::RendezvousResolver::new(
            manager,
        )),
    );
    let call = |named: bool| {
        let mut builder = node
            .messenger
            .unary("sized")
            .unwrap()
            .raw_payload(Bytes::from_static(&[0, 0, 0, 0]))
            .instance(node.peer);
        if named {
            builder = builder.transport("narrow");
        }
        builder.send()
    };

    let error = tokio::time::timeout(Duration::from_secs(5), call(true))
        .await
        .expect("the call is refused, not parked on a staged `_hello`")
        .unwrap_err();
    assert!(
        matches!(
            error.downcast_ref::<TransportChoiceError>(),
            Some(TransportChoiceError::WouldStage { transport, len, threshold })
                if transport.as_str() == "narrow" && *len > THRESHOLD && *threshold == THRESHOLD
        ),
        "{error:#}"
    );
    assert_eq!(
        node.messenger
            .client()
            .response_manager
            .pending_outcome_count(),
        0
    );
    assert_eq!(node.wide.sent_count() + node.narrow.sent_count(), 0);

    // Nobody answers the `_hello`; the unnamed call stays parked on it.
    let pending = tokio::spawn(call(false));
    reaches(|| node.wide.sent_count(), 1).await;
    pending.abort();
    let (_, header, payload) = node.wide.sent.lock().unwrap()[0].clone();
    assert_eq!(
        crate::messenger::common::messages::handler_name_from_request_header(&header),
        Some(&b"_hello"[..])
    );
    assert!(payload.is_empty(), "staging leaves no payload to carry");
}

/// The same refusal with every response slot taken. The call reserves its
/// own slot before the handshake runs, so a check made only in the handshake
/// comes too late: the caller sees a full arena, or waits for a slot, and
/// does not learn that the call can never be sent. So the builder makes the
/// check before the slot, as it does for every other refused route.
#[tokio::test]
async fn a_named_handshake_that_would_stage_is_refused_with_a_full_arena() {
    const THRESHOLD: usize = 16;
    let node = node(&["wide", "narrow"]).await;
    let manager = Arc::new(crate::rendezvous::RendezvousManager::new(
        velo_ext::WorkerId::from_u64(7),
    ));
    node.messenger.set_large_payload_support(
        Arc::new(
            crate::rendezvous::transparent::RendezvousStager::new(manager.clone())
                .with_threshold(THRESHOLD),
        ),
        Arc::new(crate::rendezvous::transparent::RendezvousResolver::new(
            manager,
        )),
    );
    let client = node.messenger.client();
    let mut held = Vec::new();
    while let Ok(awaiter) = client.register_outcome() {
        held.push(awaiter);
    }
    assert!(!held.is_empty());

    let error = node
        .messenger
        .unary("sized")
        .unwrap()
        .transport("narrow")
        .raw_payload(Bytes::new())
        .instance(node.peer)
        .send()
        .await
        .unwrap_err();

    assert!(
        matches!(
            error.downcast_ref::<TransportChoiceError>(),
            Some(TransportChoiceError::WouldStage { transport, len, threshold })
                if transport.as_str() == "narrow" && *len > THRESHOLD && *threshold == THRESHOLD
        ),
        "expected WouldStage for the handshake, got {error:#}"
    );
}

#[tokio::test]
async fn a_peer_removed_between_route_and_readiness_checks_keeps_its_error_type() {
    let node = node(&["wide", "narrow"]).await;
    let peer = node.peer;
    let backend = node.messenger.backend();
    let narrow = backend.transport_route(&"narrow".into()).unwrap();
    let route = Route::Named(narrow.origin);
    backend.check_served(peer, route).unwrap();
    node.messenger.unregister_peer(peer);

    let client = node.messenger.client();
    let named = client
        .ensure_peer_ready(peer, "sized", route)
        .await
        .unwrap_err();
    assert_eq!(
        named.downcast_ref::<TransportChoiceError>(),
        Some(&TransportChoiceError::PeerNotRegistered { peer }),
        "{named:#}"
    );
    let unnamed = client
        .ensure_peer_ready(peer, "sized", Route::Primary)
        .await
        .unwrap_err();
    assert_eq!(
        unnamed.to_string(),
        format!("Peer {peer} not registered. Call Velo::register_peer first.")
    );
}

/// A named call whose peer is forgotten while its `_hello` is in flight
/// still fails with the typed error. `check_served` passed before the
/// handshake, so the send after it is the first to see that the peer is
/// gone. Route selection reports that as `PeerNotRegistered` for a named
/// send, not as the backend's untyped error.
#[tokio::test]
async fn a_named_call_reports_an_unregistered_peer_after_its_handshake() {
    use crate::messenger::common::events::Outcome;
    use crate::messenger::common::messages::decode_response_id_from_request_header;
    use crate::messenger::common::responses::encode_response_header;

    let node = node(&["wide", "narrow"]).await;
    let call = node
        .messenger
        .unary("sized")
        .unwrap()
        .transport("narrow")
        .raw_payload(Bytes::new())
        .instance(node.peer)
        .send();
    reaches(|| node.narrow.sent_count(), 1).await;
    let (_, hello, _) = node.narrow.sent.lock().unwrap()[0].clone();
    assert_eq!(
        crate::messenger::common::messages::handler_name_from_request_header(&hello),
        Some(&b"_hello"[..])
    );
    let hello_id = decode_response_id_from_request_header(&hello).unwrap();

    // A handshake reply is already on its way when the application forgets the peer.
    node.messenger.unregister_peer(node.peer);
    node.narrow
        .adapter
        .get()
        .unwrap()
        .response_stream
        .send((
            encode_response_header(hello_id, Outcome::Ok, None).unwrap(),
            Bytes::from_static(br#"{"handlers":["sized"]}"#),
        ))
        .unwrap();

    let error = tokio::time::timeout(Duration::from_secs(5), call)
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(node.narrow.sent_count(), 1);
    assert_eq!(node.wide.sent_count(), 0);
    assert_eq!(
        error.downcast_ref::<TransportChoiceError>(),
        Some(&TransportChoiceError::PeerNotRegistered { peer: node.peer }),
        "{error:#}"
    );
}

/// A peer forgotten between the route check and the `_hello` check is
/// reported as not registered. The `_hello` check asks whether the peer's
/// handler is known, and a peer that is gone has no known handler: read
/// alone, that says the call needs a `_hello`, and the caller would get
/// `WouldStage` for a peer that no longer exists. The stager here forgets
/// the peer inside its `threshold` call, which runs between the two checks.
#[tokio::test]
async fn a_peer_forgotten_during_the_hello_preflight_is_reported_as_unregistered() {
    use crate::messenger::common::events::Outcome;
    use crate::messenger::common::messages::decode_response_id_from_request_header;
    use crate::messenger::common::responses::encode_response_header;
    use crate::messenger::large_payload::LargePayloadStager;

    struct ForgetPeer {
        messenger: std::sync::Weak<Messenger>,
        peer: InstanceId,
        checks: AtomicUsize,
    }

    impl LargePayloadStager for ForgetPeer {
        fn threshold(&self) -> usize {
            // The payload check comes first. Forget the peer after the route check.
            if self.checks.fetch_add(1, Ordering::Relaxed) == 1 {
                self.messenger.upgrade().unwrap().unregister_peer(self.peer);
            }
            16
        }

        fn stage(&self, _: Bytes, _: Option<Duration>) -> String {
            panic!("the request payload is empty");
        }

        fn discard(&self, _: &str) {}
    }

    let node = node(&["wide", "narrow"]).await;
    let refresh = tokio::spawn({
        let messenger = node.messenger.clone();
        let peer = node.peer;
        async move { messenger.refresh_handlers(peer).await }
    });
    reaches(|| node.wide.sent_count(), 1).await;
    let (_, hello, _) = node.wide.sent.lock().unwrap()[0].clone();
    let hello_id = decode_response_id_from_request_header(&hello).unwrap();
    node.wide
        .adapter
        .get()
        .unwrap()
        .response_stream
        .send((
            encode_response_header(hello_id, Outcome::Ok, None).unwrap(),
            Bytes::from_static(br#"{"handlers":["sized"]}"#),
        ))
        .unwrap();
    refresh.await.unwrap().unwrap();
    assert!(
        node.messenger
            .client()
            .can_send_directly(node.peer, "sized")
    );

    let manager = Arc::new(crate::rendezvous::RendezvousManager::new(
        velo_ext::WorkerId::from_u64(7),
    ));
    node.messenger.set_large_payload_support(
        Arc::new(ForgetPeer {
            messenger: Arc::downgrade(&node.messenger),
            peer: node.peer,
            checks: AtomicUsize::new(0),
        }),
        Arc::new(crate::rendezvous::RendezvousResolver::new(manager)),
    );
    let error = node
        .messenger
        .unary("sized")
        .unwrap()
        .transport("narrow")
        .raw_payload(Bytes::new())
        .instance(node.peer)
        .send()
        .await
        .unwrap_err();

    assert!(!node.messenger.backend().is_registered(node.peer));
    assert_eq!(node.narrow.sent_count(), 0);
    assert_eq!(
        error.downcast_ref::<TransportChoiceError>(),
        Some(&TransportChoiceError::PeerNotRegistered { peer: node.peer }),
        "{error:#}"
    );
}

/// An acquire is refused when the transport its answer takes leaves less
/// room than the chunked answer can need. The refusal comes before the read
/// lock. Without it, an answer over the limit is replaced by an error reply
/// that names no lease: the consumer cannot end a lease it never saw, and a
/// chunked lease has no deadline unless the consumer asked for one, so the
/// lease holds the payload until the owner tears down. At exactly that room,
/// the acquire goes on, with chunks of that size.
#[tokio::test]
async fn an_acquire_needs_room_for_its_answer_on_the_reply_transport() {
    use crate::rendezvous::handlers::{ACQUIRE_ANSWER_ROOM, pull_chunk_limit};

    let header = crate::messenger::common::responses::encode_response_header(
        ResponseId::from_u128(0),
        crate::messenger::common::events::Outcome::Ok,
        None,
    )
    .unwrap()
    .len();
    let narrow = Some(velo_ext::TransportOrigin::new(1));

    let short = node_with_narrow(&["wide", "narrow"], header + ACQUIRE_ANSWER_ROOM - 1).await;
    let error = pull_chunk_limit(
        short.messenger.backend(),
        short.peer.worker_id(),
        narrow,
        false,
        None,
    )
    .unwrap_err();
    assert!(error.to_string().contains("narrow"), "{error}");

    let enough = node_with_narrow(&["wide", "narrow"], header + ACQUIRE_ANSWER_ROOM).await;
    assert_eq!(
        pull_chunk_limit(
            enough.messenger.backend(),
            enough.peer.worker_id(),
            narrow,
            false,
            None,
        )
        .unwrap(),
        ACQUIRE_ANSWER_ROOM as u32
    );
}

/// A peer whose record carries `velo.routed-fetch/1` accepts staged named
/// sends: the frame goes out on the named transport only, with empty payload
/// and `_rv = "<handle>@narrow"`.
#[tokio::test]
async fn a_named_send_to_a_peer_that_fetches_on_its_route_is_staged() {
    use crate::messenger::common::messages::decode_active_message;
    use crate::messenger::large_payload::RV_HEADER_KEY;

    const THRESHOLD: usize = 1024;
    let node = node(&["wide", "narrow"]).await;
    let capable_peer = InstanceId::new_v4();
    node.messenger
        .register_peer(routed(PeerInfo::new(
            capable_peer,
            address(&["wide", "narrow"]),
        )))
        .unwrap();

    let manager = Arc::new(crate::rendezvous::RendezvousManager::new(
        velo_ext::WorkerId::from_u64(7),
    ));
    node.messenger.set_large_payload_support(
        Arc::new(
            crate::rendezvous::transparent::RendezvousStager::new(manager.clone())
                .with_threshold(THRESHOLD),
        ),
        Arc::new(crate::rendezvous::transparent::RendezvousResolver::new(
            manager,
        )),
    );

    node.messenger
        .am_send_streaming("_sink")
        .unwrap()
        .transport("narrow")
        .raw_payload(Bytes::from(vec![0u8; THRESHOLD + 1]))
        .instance(capable_peer)
        .send()
        .await
        .unwrap();
    assert_eq!(node.wide.sent_count(), 0);
    assert_eq!(node.narrow.sent_count(), 1);
    let (_, header, payload) = node.narrow.sent.lock().unwrap()[0].clone();
    let decoded = decode_active_message(header, payload).unwrap();
    assert!(decoded.payload.is_empty());
    let headers = decoded.metadata.headers.as_ref().unwrap();
    assert!(
        headers
            .get(RV_HEADER_KEY)
            .is_some_and(|v| v.ends_with("@narrow")),
        "expected @narrow route in _rv: {headers:?}"
    );
    assert!(!headers.contains_key("_rv_route"));
}

/// Invariant I7: a named `_hello` over the threshold is refused with
/// `WouldStage` even when the peer advertises routed-fetch support.
#[tokio::test]
async fn a_named_hello_is_not_staged_for_a_peer_that_fetches_on_its_route() {
    let hello_node = node_with_narrow(&["wide", "narrow"], NARROW).await;
    let hello_peer = InstanceId::new_v4();
    hello_node
        .messenger
        .register_peer(routed(PeerInfo::new(
            hello_peer,
            address(&["wide", "narrow"]),
        )))
        .unwrap();
    let hello_manager = Arc::new(crate::rendezvous::RendezvousManager::new(
        velo_ext::WorkerId::from_u64(8),
    ));
    hello_node.messenger.set_large_payload_support(
        Arc::new(
            crate::rendezvous::transparent::RendezvousStager::new(hello_manager.clone())
                .with_threshold(16),
        ),
        Arc::new(crate::rendezvous::transparent::RendezvousResolver::new(
            hello_manager,
        )),
    );
    let err = hello_node
        .messenger
        .unary("sized")
        .unwrap()
        .transport("narrow")
        .raw_payload(Bytes::from_static(&[0, 0, 0, 0]))
        .instance(hello_peer)
        .send()
        .await
        .unwrap_err();
    assert!(matches!(
        err.downcast_ref::<TransportChoiceError>(),
        Some(TransportChoiceError::WouldStage { transport, threshold: 16, .. })
            if transport.as_str() == "narrow"
    ));
    assert_eq!(hello_node.wide.sent_count(), 0);
    assert_eq!(hello_node.narrow.sent_count(), 0);
}

/// Invariant I7: a named call with a deadline whose `_hello` exceeds the
/// threshold returns `WouldStage` and stages nothing.
#[tokio::test]
async fn a_named_hello_with_a_deadline_stages_nothing() {
    let hello_node = node_with_narrow(&["wide", "narrow"], NARROW).await;
    let hello_peer = InstanceId::new_v4();
    hello_node
        .messenger
        .register_peer(routed(PeerInfo::new(
            hello_peer,
            address(&["wide", "narrow"]),
        )))
        .unwrap();
    let hello_manager = Arc::new(crate::rendezvous::RendezvousManager::new(
        velo_ext::WorkerId::from_u64(8),
    ));
    hello_node.messenger.set_large_payload_support(
        Arc::new(
            crate::rendezvous::transparent::RendezvousStager::new(hello_manager.clone())
                .with_threshold(16),
        ),
        Arc::new(crate::rendezvous::transparent::RendezvousResolver::new(
            hello_manager.clone(),
        )),
    );
    let err = hello_node
        .messenger
        .unary("sized")
        .unwrap()
        .transport("narrow")
        .raw_payload(Bytes::from_static(&[0, 0, 0, 0]))
        .timeout(Duration::from_secs(10))
        .instance(hello_peer)
        .send()
        .await
        .unwrap_err();
    assert!(matches!(
        err.downcast_ref::<TransportChoiceError>(),
        Some(TransportChoiceError::WouldStage { .. })
    ));
    let (_leases, slots) = hello_manager
        .data_store()
        .sweep_expired(std::time::Instant::now() + Duration::from_secs(86_400));
    assert_eq!(slots, 0);
}

/// Invariant I7: an unnamed `_hello` over the threshold is staged with a TTL
/// equal to the handshake timeout so it expires instead of staying forever.
#[tokio::test]
async fn a_staged_unnamed_hello_expires_with_the_handshake_timeout() {
    use crate::messenger::client::DEFAULT_HANDSHAKE_TIMEOUT;

    let hello_node = node_with_narrow(&["wide", "narrow"], NARROW).await;
    let hello_peer = InstanceId::new_v4();
    hello_node
        .messenger
        .register_peer(routed(PeerInfo::new(
            hello_peer,
            address(&["wide", "narrow"]),
        )))
        .unwrap();
    let hello_manager = Arc::new(crate::rendezvous::RendezvousManager::new(
        velo_ext::WorkerId::from_u64(8),
    ));
    hello_node.messenger.set_large_payload_support(
        Arc::new(
            crate::rendezvous::transparent::RendezvousStager::new(hello_manager.clone())
                .with_threshold(16),
        ),
        Arc::new(crate::rendezvous::transparent::RendezvousResolver::new(
            hello_manager.clone(),
        )),
    );
    let pending = tokio::spawn({
        let messenger = hello_node.messenger.clone();
        async move {
            messenger
                .unary("sized")
                .unwrap()
                .raw_payload(Bytes::from_static(&[0, 0, 0, 0]))
                .instance(hello_peer)
                .send()
                .await
        }
    });
    reaches(|| hello_node.wide.sent_count(), 1).await;
    pending.abort();

    assert_eq!(
        hello_manager
            .data_store()
            .sweep_expired(std::time::Instant::now())
            .1,
        0
    );
    assert_eq!(
        hello_manager
            .data_store()
            .sweep_expired(
                std::time::Instant::now() + DEFAULT_HANDSHAKE_TIMEOUT + Duration::from_secs(1)
            )
            .1,
        1
    );
}

/// An out-of-bounds `TransportOrigin` on a strict reply or `reply_capacity`
/// must return a typed `TransportChoiceError::NotInstalled` refusal rather
/// than panicking on `by_index[origin]`.
#[tokio::test]
async fn a_strict_reply_with_an_unknown_origin_fails_without_panicking() {
    use crate::transports::OutboundFrame;

    let node = node(&["wide", "narrow"]).await;
    let backend = node.messenger.backend();
    let bad_origin = velo_ext::TransportOrigin::new(7);

    let cap_err = backend
        .reply_capacity(node.peer.worker_id(), Some(bad_origin), true)
        .unwrap_err();
    assert!(
        matches!(
            cap_err.downcast_ref::<TransportChoiceError>(),
            Some(TransportChoiceError::NotInstalled { .. })
        ),
        "expected NotInstalled from reply_capacity, got: {cap_err:#}"
    );

    let response_id = ResponseId::from_u128(u128::from(node.peer.worker_id().as_u64()));
    let frame = OutboundFrame {
        header: crate::messenger::common::responses::encode_response_header(
            response_id,
            crate::messenger::common::events::Outcome::Ok,
            None,
        )
        .unwrap(),
        payload: Bytes::from_static(b"ok"),
        message_type: MessageType::Response,
    };
    struct Noop;
    impl TransportErrorHandler for Noop {
        fn on_error(&self, _: Bytes, _: Bytes, _: String) {}
    }

    let send_err = crate::messenger::handlers::send_reply(
        backend,
        Some(bad_origin),
        true,
        response_id,
        frame,
        || crate::transports::SendErrorHandler::new(Arc::new(Noop)),
        None,
    )
    .await
    .unwrap_err();
    assert!(
        matches!(
            send_err.downcast_ref::<TransportChoiceError>(),
            Some(TransportChoiceError::NotInstalled { .. })
        ),
        "expected NotInstalled from strict send_reply, got: {send_err:#}"
    );
    assert_eq!(
        node.wide.sent_count(),
        1,
        "replace_refused should send the short error reply over the primary"
    );
    assert_eq!(node.narrow.sent_count(), 0);
}

/// Invariant I1: a typed unary handler's `on_reply_failed` hook runs once on
/// each definite refusal (serialization failure, `ReplyTooLarge`, `AckNack`)
/// and never on a delivered reply.
#[tokio::test]
async fn a_typed_reply_failure_hook_runs_once_per_definite_refusal() {
    struct BadSerialize;
    impl serde::Serialize for BadSerialize {
        fn serialize<S: serde::Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
            Err(serde::ser::Error::custom("no"))
        }
    }

    // Control: small output on wide -> count 0.
    let n = node(&["wide", "narrow"]).await;
    let count = Arc::new(AtomicUsize::new(0));
    let c = Arc::clone(&count);
    n.messenger
        .register_handler(
            Handler::typed_unary("typed", |_: crate::TypedContext<u32>| Ok("ok".to_string()))
                .on_reply_failed(move |_| {
                    c.fetch_add(1, Ordering::SeqCst);
                })
                .build(),
        )
        .unwrap();
    n.wide
        .deliver(typed_request_from(n.peer, "typed", b"1", true));
    reaches(|| n.wide.sent_count(), 1).await;
    assert_eq!(count.load(Ordering::SeqCst), 0);

    // Case a: serialization fails -> count 1.
    let n = node(&["wide", "narrow"]).await;
    let count = Arc::new(AtomicUsize::new(0));
    let c = Arc::clone(&count);
    n.messenger
        .register_handler(
            Handler::typed_unary("typed", |_: crate::TypedContext<u32>| Ok(BadSerialize))
                .on_reply_failed(move |_| {
                    c.fetch_add(1, Ordering::SeqCst);
                })
                .build(),
        )
        .unwrap();
    n.wide
        .deliver(typed_request_from(n.peer, "typed", b"1", true));
    reaches(|| count.load(Ordering::SeqCst), 1).await;
    reaches(|| n.wide.sent_count(), 1).await;
    assert_eq!(count.load(Ordering::SeqCst), 1);

    // Case c: ReplyTooLarge on narrow -> count 1.
    let n = node(&["wide", "narrow"]).await;
    let count = Arc::new(AtomicUsize::new(0));
    let c = Arc::clone(&count);
    n.messenger
        .register_handler(
            Handler::typed_unary("typed", |_: crate::TypedContext<u32>| {
                Ok("x".repeat(NARROW + 1))
            })
            .on_reply_failed(move |_| {
                c.fetch_add(1, Ordering::SeqCst);
            })
            .build(),
        )
        .unwrap();
    n.narrow
        .deliver(typed_request_from(n.peer, "typed", b"1", true));
    reaches(|| count.load(Ordering::SeqCst), 1).await;
    reaches(|| n.narrow.sent_count(), 1).await;
    assert_eq!(count.load(Ordering::SeqCst), 1);

    // Case f: AckNack request carries no output -> count 1.
    let n = node(&["wide", "narrow"]).await;
    let count = Arc::new(AtomicUsize::new(0));
    let c = Arc::clone(&count);
    n.messenger
        .register_handler(
            Handler::typed_unary("typed", |_: crate::TypedContext<u32>| Ok("ok".to_string()))
                .on_reply_failed(move |_| {
                    c.fetch_add(1, Ordering::SeqCst);
                })
                .build(),
        )
        .unwrap();
    n.wide
        .deliver(typed_request_from(n.peer, "typed", b"1", false));
    reaches(|| count.load(Ordering::SeqCst), 1).await;
    reaches(|| n.wide.sent_count(), 1).await;
    assert_eq!(count.load(Ordering::SeqCst), 1);
}

/// Invariant I3: `end_lease_remote` retries once unrouted over the primary
/// when its pinned route is refused locally with `NotServedByPeer`, and does
/// not retry when the pinned route is served.
#[tokio::test]
async fn a_lease_end_whose_pinned_route_is_gone_goes_over_the_primary() {
    use crate::messenger::common::messages::decode_active_message;
    use crate::rendezvous::DataHandle;
    use crate::rendezvous::consumer::{LeaseEndKind, TransferRoute, end_lease_remote};

    let n = node(&["wide"]).await;
    let handle = DataHandle::pack(n.peer.worker_id(), 1);
    let narrow = TransferRoute::named(
        n.messenger
            .backend()
            .transport_route(&"narrow".into())
            .unwrap(),
    );
    let wide = TransferRoute::named(
        n.messenger
            .backend()
            .transport_route(&"wide".into())
            .unwrap(),
    );

    end_lease_remote(
        n.messenger.client(),
        handle,
        7,
        Some(narrow),
        LeaseEndKind::Detach,
    )
    .await
    .unwrap();
    reaches(|| n.wide.sent_count(), 1).await;
    assert_eq!(n.narrow.sent_count(), 0);
    let (_, header, payload) = n.wide.sent.lock().unwrap()[0].clone();
    let decoded = decode_active_message(header, payload).unwrap();
    assert_eq!(decoded.metadata.handler_name, "_rv_detach");

    end_lease_remote(
        n.messenger.client(),
        handle,
        8,
        Some(narrow),
        LeaseEndKind::Release,
    )
    .await
    .unwrap();
    reaches(|| n.wide.sent_count(), 2).await;
    assert_eq!(n.narrow.sent_count(), 0);
    let (_, header, payload) = n.wide.sent.lock().unwrap()[1].clone();
    let decoded = decode_active_message(header, payload).unwrap();
    assert_eq!(decoded.metadata.handler_name, "_rv_release");

    // Control: when the peer serves the pinned route, send once with no retry.
    end_lease_remote(
        n.messenger.client(),
        handle,
        9,
        Some(wide),
        LeaseEndKind::Detach,
    )
    .await
    .unwrap();
    assert_eq!(n.wide.sent_count(), 3);
    assert_eq!(n.narrow.sent_count(), 0);
}

/// Invariant I5 preflight: a named send to a registered peer without routed
/// fetch is refused before taking a slot and never calls `stage`.
#[tokio::test]
async fn a_named_send_to_a_peer_without_routed_fetch_never_stages() {
    use crate::messenger::large_payload::LargePayloadStager;

    struct PanicStager;
    impl LargePayloadStager for PanicStager {
        fn stage(&self, _: Bytes, _: Option<Duration>) -> String {
            panic!("preflight must refuse before staging")
        }
        fn threshold(&self) -> usize {
            16
        }
        fn discard(&self, _: &str) {
            panic!("nothing was staged")
        }
    }

    let n = node(&["wide", "narrow"]).await;
    let manager = Arc::new(crate::rendezvous::RendezvousManager::new(
        velo_ext::WorkerId::from_u64(7),
    ));
    n.messenger.set_large_payload_support(
        Arc::new(PanicStager),
        Arc::new(crate::rendezvous::RendezvousResolver::new(manager)),
    );

    let err = n
        .messenger
        .am_send_streaming("_sink")
        .unwrap()
        .transport("narrow")
        .raw_payload(Bytes::from(vec![1u8; 17]))
        .instance(n.peer)
        .send()
        .await
        .unwrap_err();
    assert!(matches!(
        err.downcast_ref::<TransportChoiceError>(),
        Some(TransportChoiceError::WouldStage { transport, len: 17, threshold: 16 })
            if transport.as_str() == "narrow"
    ));
    assert_eq!(
        n.messenger
            .client()
            .response_manager
            .pending_outcome_count(),
        0
    );
    assert_eq!(n.wide.sent_count() + n.narrow.sent_count(), 0);
}

/// Invariant I5 after discovery: a discovered peer without routed fetch is
/// refused before taking a slot and never calls `stage`.
#[tokio::test]
async fn a_discovered_peer_without_routed_fetch_never_stages() {
    use crate::messenger::large_payload::LargePayloadStager;
    use futures::future::BoxFuture;
    use velo_ext::{PeerDiscovery, WorkerId};

    struct PanicStager;
    impl LargePayloadStager for PanicStager {
        fn stage(&self, _: Bytes, _: Option<Duration>) -> String {
            panic!("post-discovery check must refuse before staging")
        }
        fn threshold(&self) -> usize {
            16
        }
        fn discard(&self, _: &str) {
            panic!("nothing was staged")
        }
    }

    struct Discovery(PeerInfo);
    impl PeerDiscovery for Discovery {
        fn discover_by_worker_id(
            &self,
            worker: WorkerId,
        ) -> BoxFuture<'_, anyhow::Result<PeerInfo>> {
            assert_eq!(worker, self.0.instance_id().worker_id());
            let peer = self.0.clone();
            Box::pin(async move { Ok(peer) })
        }
        fn discover_by_instance_id(
            &self,
            _: InstanceId,
        ) -> BoxFuture<'_, anyhow::Result<PeerInfo>> {
            unreachable!("send resolves by worker ID")
        }
    }

    let peer = InstanceId::new_v4();
    let wide = Recording::new("wide", WIDE);
    let narrow = Recording::new("narrow", NARROW);
    let messenger = crate::messenger::MessengerParts::new()
        .add_transport(wide.clone())
        .add_transport(narrow.clone())
        .discovery(Arc::new(Discovery(PeerInfo::new(
            peer,
            address(&["wide", "narrow"]),
        ))))
        .build()
        .await
        .unwrap();
    let manager = Arc::new(crate::rendezvous::RendezvousManager::new(
        velo_ext::WorkerId::from_u64(8),
    ));
    messenger.set_large_payload_support(
        Arc::new(PanicStager),
        Arc::new(crate::rendezvous::RendezvousResolver::new(manager)),
    );

    let err = messenger
        .am_send_streaming("_sink")
        .unwrap()
        .transport("narrow")
        .raw_payload(Bytes::from(vec![1u8; 17]))
        .worker(peer.worker_id())
        .send()
        .await
        .unwrap_err();
    assert!(matches!(
        err.downcast_ref::<TransportChoiceError>(),
        Some(TransportChoiceError::WouldStage { transport, len: 17, threshold: 16 })
            if transport.as_str() == "narrow"
    ));
    assert_eq!(
        messenger.client().response_manager.pending_outcome_count(),
        0
    );
    assert_eq!(wide.sent_count() + narrow.sent_count(), 0);
}

/// Invariant I6: a payload staged inside `send_message` is discarded before
/// `send_message` returns if the peer vanished before `send_routed` or if
/// header encoding fails.
#[tokio::test]
async fn a_send_refused_after_staging_discards_the_payload() {
    use crate::messenger::large_payload::LargePayloadStager;

    struct ForgetOnStage {
        messenger: std::sync::Weak<Messenger>,
        peer: InstanceId,
        forget: std::sync::atomic::AtomicBool,
        discards: Arc<AtomicUsize>,
    }
    impl LargePayloadStager for ForgetOnStage {
        fn stage(&self, _: Bytes, _: Option<Duration>) -> String {
            if self.forget.load(Ordering::SeqCst) {
                self.messenger.upgrade().unwrap().unregister_peer(self.peer);
            }
            "1".to_string()
        }
        fn threshold(&self) -> usize {
            16
        }
        fn discard(&self, _: &str) {
            self.discards.fetch_add(1, Ordering::SeqCst);
        }
    }

    let n = node_routed(&["wide", "narrow"]).await;
    let discards = Arc::new(AtomicUsize::new(0));
    let stager = Arc::new(ForgetOnStage {
        messenger: Arc::downgrade(&n.messenger),
        peer: n.peer,
        forget: std::sync::atomic::AtomicBool::new(true),
        discards: Arc::clone(&discards),
    });
    let manager = Arc::new(crate::rendezvous::RendezvousManager::new(
        velo_ext::WorkerId::from_u64(9),
    ));
    n.messenger.set_large_payload_support(
        stager.clone(),
        Arc::new(crate::rendezvous::RendezvousResolver::new(manager)),
    );

    // Named send: peer forgotten during stage -> PeerNotRegistered, discard 1.
    let err = n
        .messenger
        .am_send_streaming("_sink")
        .unwrap()
        .transport("narrow")
        .raw_payload(Bytes::from(vec![1u8; 17]))
        .instance(n.peer)
        .send()
        .await
        .unwrap_err();
    assert_eq!(
        err.downcast_ref::<TransportChoiceError>(),
        Some(&TransportChoiceError::PeerNotRegistered { peer: n.peer })
    );
    assert_eq!(discards.load(Ordering::SeqCst), 1);

    // Unnamed send: peer forgotten during stage -> InstanceNotRegistered, discard 2.
    n.messenger
        .register_peer(routed(PeerInfo::new(n.peer, address(&["wide", "narrow"]))))
        .unwrap();
    let err = n
        .messenger
        .am_send_streaming("_sink")
        .unwrap()
        .raw_payload(Bytes::from(vec![1u8; 17]))
        .instance(n.peer)
        .send()
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("Transport not found for instance"),
        "expected InstanceNotRegistered, got {err:#}"
    );
    assert_eq!(discards.load(Ordering::SeqCst), 2);

    // Encoding fails (headers > 64 KiB) after staging -> error, discard 3.
    stager.forget.store(false, Ordering::SeqCst);
    n.messenger
        .register_peer(routed(PeerInfo::new(n.peer, address(&["wide", "narrow"]))))
        .unwrap();
    let huge_headers =
        std::collections::HashMap::from([("big".to_string(), "x".repeat(70 * 1024))]);
    let err = n
        .messenger
        .am_send_streaming("_sink")
        .unwrap()
        .headers(huge_headers)
        .raw_payload(Bytes::from(vec![1u8; 17]))
        .instance(n.peer)
        .send()
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("Header")
            || err.to_string().contains("header")
            || err.to_string().contains("too large"),
        "{err:#}"
    );
    assert_eq!(discards.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn a_backend_advertises_routed_fetch_in_its_peer_record() {
    let n = node(&["wide"]).await;
    let info = n.messenger.peer_info();
    assert!(info.capabilities().contains(super::ROUTED_FETCH));
    let mut keys = info.worker_address().available_transports().unwrap();
    keys.sort();
    assert_eq!(
        keys,
        vec![TransportKey::from("narrow"), TransportKey::from("wide")]
    );
}

/// Invariant I8: a capability in `PeerInfo.capabilities` is never placed in
/// `WorkerAddress`, so an opaque transport cannot mistake it for an endpoint.
#[tokio::test]
async fn a_capability_is_never_a_transport_endpoint() {
    let opaque = Recording::new("_velo_routed_fetch", WIDE);
    let wide = Recording::new("wide", WIDE);
    let x = crate::messenger::MessengerParts::new()
        .add_transport(opaque.clone())
        .add_transport(wide)
        .build()
        .await
        .unwrap();
    let other = node(&["wide"]).await;
    let info = other.messenger.backend().peer_info();
    let peer = info.instance_id();
    x.register_peer(info).unwrap();
    assert_eq!(
        x.backend().peer_transports(peer).unwrap(),
        vec![TransportKey::from("wide")]
    );
}

/// Invariant I8: an address entry under `_velo_routed_fetch` never grants
/// routed-fetch support when `PeerInfo.capabilities` is empty.
#[tokio::test]
async fn an_endpoint_named_like_a_capability_is_not_support() {
    let marker_transport = Recording::new("_velo_routed_fetch", WIDE);
    let other_wide = Recording::new("wide", WIDE);
    let x = crate::messenger::MessengerParts::new()
        .add_transport(marker_transport)
        .add_transport(other_wide)
        .build()
        .await
        .unwrap();
    let sender = node(&["wide"]).await;
    let info = x.peer_info();
    let peer = info.instance_id();
    // Register X's address without capabilities.
    let without_caps = PeerInfo::new(peer, info.worker_address().clone());
    sender.messenger.register_peer(without_caps).unwrap();
    let backend = sender.messenger.backend();
    let origin = backend.transport_route(&"wide".into()).unwrap().origin;
    assert!(
        matches!(
            backend.check_named_stage(peer, origin, 4096, 64),
            Err(TransportChoiceError::WouldStage { .. })
        ),
        "the endpoint bytes alone authorized staging"
    );
}

/// Wait until a second registration waits for the registration lock: the
/// backend's contention count has risen by one from `before`, which the test
/// reads before it starts the second registration. The count rises only when
/// a registration finds the lock held. A fixed sleep instead passes or fails
/// with the speed of the worker thread that starts the second registration,
/// and a count of the lock's `Arc` shows a clone, not a lock attempt.
async fn wait_for_a_waiting_registration(backend: &crate::transports::VeloBackend, before: usize) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while backend.registration_contentions() == before {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the second registration never found the registration lock held"
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    assert_eq!(
        backend.registration_contentions(),
        before + 1,
        "more than one registration found the registration lock held"
    );
}

/// Check for 200 ms that `waiting`, which has reached the registration lock,
/// does not finish. With the lock it cannot. A registration that skipped the
/// lock finishes well inside this time, so the check fails then.
async fn assert_it_waits<T>(waiting: &tokio::task::JoinHandle<T>, what: &str) {
    let end = tokio::time::Instant::now() + Duration::from_millis(200);
    while tokio::time::Instant::now() < end {
        assert!(!waiting.is_finished(), "{what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Invariant I9: a supported registration waits for a running downgrade of the
/// same peer instead of raising `fetches_on_route` while the downgrade runs.
#[tokio::test]
async fn a_registration_waits_for_the_running_one() {
    let n = node(&["wide", "narrow"]).await;
    n.messenger
        .register_peer(routed(PeerInfo::new(n.peer, address(&["wide", "narrow"]))))
        .unwrap();
    let backend = n.messenger.backend();
    let narrow_origin = backend.transport_route(&"narrow".into()).unwrap().origin;

    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    *n.narrow.on_register.lock().unwrap() = Some(Box::new(move || {
        entered_tx.send(()).unwrap();
        release_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    }));

    let messenger = Arc::clone(&n.messenger);
    let peer = n.peer;
    let downgrade = tokio::task::spawn_blocking(move || {
        messenger.register_peer(PeerInfo::new(peer, address(&["wide", "narrow"])))
    });
    entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();

    assert!(matches!(
        backend.check_named_stage(peer, narrow_origin, 17, 16),
        Err(TransportChoiceError::WouldStage { .. })
    ));

    // A supported registration of the same peer waits behind the downgrade.
    let messenger2 = Arc::clone(&n.messenger);
    let before = backend.registration_contentions();
    let supported = tokio::task::spawn_blocking(move || {
        messenger2.register_peer(routed(PeerInfo::new(peer, address(&["wide", "narrow"]))))
    });
    wait_for_a_waiting_registration(backend, before).await;
    assert_it_waits(
        &supported,
        "supported registration must wait for the running downgrade",
    )
    .await;
    assert!(
        matches!(
            backend.check_named_stage(peer, narrow_origin, 17, 16),
            Err(TransportChoiceError::WouldStage { .. })
        ),
        "supported registration must not raise flag while downgrade runs"
    );

    release_tx.send(()).unwrap();
    downgrade.await.unwrap().unwrap();
    supported.await.unwrap().unwrap();

    // Supported registration ran last, so the flag is raised again.
    assert!(
        backend
            .check_named_stage(peer, narrow_origin, 17, 16)
            .is_ok()
    );

    // A failed downgrade leaves no lock entry behind.
    let err = n
        .messenger
        .register_peer(PeerInfo::new(peer, address(&["none"])));
    assert!(err.is_err());
    assert_eq!(backend.registration_locks_len(), 0);
}

/// Invariant I9: an upgrade raises `fetches_on_route` only when the route is
/// published, after every transport has installed its endpoint.
#[tokio::test]
async fn an_upgrade_raises_the_flag_only_when_the_route_is_published() {
    let n = node(&["wide", "narrow"]).await;
    let backend = n.messenger.backend();
    let narrow_origin = backend.transport_route(&"narrow".into()).unwrap().origin;
    let peer = n.peer;

    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    *n.narrow.on_register.lock().unwrap() = Some(Box::new(move || {
        entered_tx.send(()).unwrap();
        release_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    }));

    let messenger = Arc::clone(&n.messenger);
    let upgrade = tokio::task::spawn_blocking(move || {
        messenger.register_peer(routed(PeerInfo::new(peer, address(&["wide", "narrow"]))))
    });
    entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();

    assert!(matches!(
        backend.check_named_stage(peer, narrow_origin, 17, 16),
        Err(TransportChoiceError::WouldStage { .. })
    ));

    release_tx.send(()).unwrap();
    upgrade.await.unwrap().unwrap();
    assert!(
        backend
            .check_named_stage(peer, narrow_origin, 17, 16)
            .is_ok()
    );
}

/// Invariant I7: an explicit caller-sent named `_hello` over the threshold is
/// refused in `make_stage` before reaching the stager or taking a response slot.
#[tokio::test]
async fn a_caller_sent_named_hello_never_reaches_the_stager() {
    use crate::messenger::large_payload::LargePayloadStager;

    struct NoStage(usize);
    impl LargePayloadStager for NoStage {
        fn stage(&self, _: Bytes, _: Option<Duration>) -> String {
            panic!("stager must not be called for a named _hello")
        }
        fn threshold(&self) -> usize {
            self.0
        }
        fn discard(&self, _: &str) {}
    }

    let n = node_routed(&["wide", "narrow"]).await;
    let manager = Arc::new(crate::rendezvous::RendezvousManager::new(
        velo_ext::WorkerId::from_u64(9),
    ));
    n.messenger.set_large_payload_support(
        Arc::new(NoStage(16)),
        Arc::new(crate::rendezvous::RendezvousResolver::new(manager)),
    );
    let route = n
        .messenger
        .backend()
        .transport_route(&"narrow".into())
        .unwrap();
    let err = n
        .messenger
        .unary_streaming("_hello")
        .route(route)
        .raw_payload(Bytes::from(vec![1u8; 17]))
        .instance(n.peer)
        .send()
        .await
        .unwrap_err();
    assert!(
        matches!(
            err.downcast_ref::<TransportChoiceError>(),
            Some(TransportChoiceError::WouldStage {
                transport,
                len: 17,
                threshold: 16,
            }) if transport.as_str() == "narrow"
        ),
        "expected WouldStage on narrow, got {err:#}"
    );
    assert_eq!(
        n.messenger
            .client()
            .response_manager
            .pending_outcome_count(),
        0
    );
    assert_eq!(n.narrow.sent_count(), 0);
}

/// Invariant I7: `send_message` itself refuses a named `_hello` over the
/// staging threshold before calling `stager.stage`, even if preflight is bypassed.
#[tokio::test]
async fn send_message_refuses_a_named_hello_before_staging() {
    use crate::messenger::large_payload::LargePayloadStager;

    struct NoStage(usize);
    impl LargePayloadStager for NoStage {
        fn stage(&self, _: Bytes, _: Option<Duration>) -> String {
            panic!("stager must not be called for a named _hello")
        }
        fn threshold(&self) -> usize {
            self.0
        }
        fn discard(&self, _: &str) {}
    }

    let n = node_routed(&["wide", "narrow"]).await;
    let manager = Arc::new(crate::rendezvous::RendezvousManager::new(
        velo_ext::WorkerId::from_u64(9),
    ));
    n.messenger.set_large_payload_support(
        Arc::new(NoStage(16)),
        Arc::new(crate::rendezvous::RendezvousResolver::new(manager)),
    );
    let origin = n
        .messenger
        .backend()
        .transport_route(&"narrow".into())
        .unwrap()
        .origin;
    let outcome = n.messenger.client().register_outcome().unwrap();
    let msg = crate::messenger::common::ActiveMessage {
        metadata: crate::messenger::common::messages::MessageMetadata::new_unary(
            outcome.response_id(),
            "_hello".to_string(),
            None,
        ),
        payload: Bytes::from(vec![1u8; 17]),
    };
    let err = n
        .messenger
        .client()
        .send_message(n.peer, msg, 0, Route::Named(origin), None)
        .unwrap_err();
    assert!(
        matches!(
            err.downcast_ref::<TransportChoiceError>(),
            Some(TransportChoiceError::WouldStage {
                transport,
                len: 17,
                threshold: 16,
            }) if transport.as_str() == "narrow"
        ),
        "expected WouldStage on narrow, got {err:#}"
    );
    assert_eq!(n.narrow.sent_count(), 0);
}

/// Invariant I10: a typed unary handler with no reply-failure hook keeps no
/// extra copy of its output across the reply's `await`.
///
/// Measured with `cargo test --all-features -p velo --lib a_typed_reply_future_holds_no_extra_copy_of_its_output -- --nocapture`:
/// - base `d8721e6`: 8 KiB = 33,512 bytes, 16 KiB = 66,280 bytes (4 copies)
/// - unboxed hook (`1f440c1`): 8 KiB = 42,592 bytes, 16 KiB = 83,552 bytes (5 copies)
/// - boxed hook: 8 KiB = 33,528 bytes, 16 KiB = 66,296 bytes (4 copies)
#[tokio::test]
async fn a_typed_reply_future_holds_no_extra_copy_of_its_output() {
    use crate::messenger::handlers::{FUTURE_SIZE_PROBE, future_size};

    struct Inline<const N: usize>([u8; N]);
    impl<const N: usize> serde::Serialize for Inline<N> {
        fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
            s.serialize_u8(self.0[0])
        }
    }

    let name_8k = format!("{FUTURE_SIZE_PROBE}8k");
    let name_16k = format!("{FUTURE_SIZE_PROBE}16k");

    let n = node(&["wide"]).await;
    n.messenger
        .register_handler(
            crate::Handler::typed_unary(name_8k.clone(), |_: crate::TypedContext<u32>| {
                Ok(Inline([3; 8192]))
            })
            .build(),
        )
        .unwrap();
    n.messenger
        .register_handler(
            crate::Handler::typed_unary(name_16k.clone(), |_: crate::TypedContext<u32>| {
                Ok(Inline([3; 16384]))
            })
            .build(),
        )
        .unwrap();

    n.wide
        .deliver(typed_request_from(n.peer, &name_8k, b"1", true));
    n.wide
        .deliver(typed_request_from(n.peer, &name_16k, b"1", true));
    reaches(|| n.wide.sent_count(), 2).await;

    let size_8k = future_size(&name_8k).expect("8k future size recorded");
    let size_16k = future_size(&name_16k).expect("16k future size recorded");
    eprintln!(
        "future_size_probe: 8k={size_8k} bytes, 16k={size_16k} bytes, delta={}",
        size_16k - size_8k
    );
    assert!(
        size_16k - size_8k <= 4 * 8192,
        "typed unary handler future holds an extra copy of its output: \
         8k={size_8k}, 16k={size_16k}, delta={} (expected <= {})",
        size_16k - size_8k,
        4 * 8192
    );
}

/// Invariant I6: `LargePayloadStager::discard` is best effort and does not
/// panic when the staging TTL reaper has already removed the slot.
#[tokio::test]
async fn a_discard_after_the_reaper_removed_the_slot_is_quiet() {
    use crate::messenger::large_payload::LargePayloadStager;
    let manager = Arc::new(crate::rendezvous::RendezvousManager::new(
        velo_ext::WorkerId::from_u64(9),
    ));
    let stager = crate::rendezvous::RendezvousStager::new(manager.clone());
    let handle = stager.stage(Bytes::from_static(b"data"), Some(Duration::ZERO));
    let (_, removed) = manager
        .data_store()
        .sweep_expired(std::time::Instant::now() + Duration::from_secs(1));
    assert_eq!(removed, 1);
    stager.discard(&handle);
}

/// Invariant I9: a registration that every transport rejects leaves the
/// previous working route and its `fetches_on_route` flag intact.
#[tokio::test]
async fn a_rejected_registration_keeps_the_route_it_found() {
    let n = node(&["wide", "narrow"]).await;
    n.messenger
        .register_peer(routed(PeerInfo::new(n.peer, address(&["wide", "narrow"]))))
        .unwrap();
    let backend = n.messenger.backend();
    let origin = backend.transport_route(&"narrow".into()).unwrap().origin;
    assert!(backend.check_named_stage(n.peer, origin, 17, 16).is_ok());
    assert!(
        n.messenger
            .register_peer(PeerInfo::new(n.peer, address(&["none"])))
            .is_err()
    );
    let result = backend.check_named_stage(n.peer, origin, 17, 16);
    assert!(
        result.is_ok(),
        "existing route after every transport rejected the new record: {result:?}"
    );
    assert_eq!(backend.registration_locks_len(), 0);
}

/// Invariant I9: a second downgrade waits for the first, and a subsequent
/// supported registration waits for the second downgrade before raising the flag.
#[tokio::test]
async fn a_second_downgrade_waits_for_the_first() {
    let n = node(&["wide", "narrow"]).await;
    let peer = n.peer;
    let supported = move || routed(PeerInfo::new(peer, address(&["wide", "narrow"])));
    let downgrade_info = move || PeerInfo::new(peer, address(&["wide", "narrow"]));
    n.messenger.register_peer(supported()).unwrap();
    let backend = n.messenger.backend();
    let origin = backend.transport_route(&"narrow".into()).unwrap().origin;
    assert!(backend.check_named_stage(peer, origin, 17, 16).is_ok());

    // 2. Arm H1 and start downgrade D1.
    let (h1_tx, h1_rx) = std::sync::mpsc::channel();
    let (r1_tx, r1_rx) = std::sync::mpsc::channel();
    *n.narrow.on_register.lock().unwrap() = Some(Box::new(move || {
        h1_tx.send(()).unwrap();
        r1_rx.recv_timeout(Duration::from_secs(8)).unwrap();
    }));
    let c1 = n.messenger.clone();
    let d1 = tokio::task::spawn_blocking(move || c1.register_peer(downgrade_info()));
    h1_rx.recv_timeout(Duration::from_secs(8)).unwrap();

    // 3. Start downgrade D2; it waits behind D1.
    let c2 = n.messenger.clone();
    let before = backend.registration_contentions();
    let d2 = tokio::task::spawn_blocking(move || c2.register_peer(downgrade_info()));
    wait_for_a_waiting_registration(backend, before).await;
    assert_it_waits(&d2, "second downgrade must wait for the first").await;

    // 4. Arm H2 (H1 is spent), release D1, join D1, wait for D2 to hit H2.
    let (h2_tx, h2_rx) = std::sync::mpsc::channel();
    let (r2_tx, r2_rx) = std::sync::mpsc::channel();
    *n.narrow.on_register.lock().unwrap() = Some(Box::new(move || {
        h2_tx.send(()).unwrap();
        r2_rx.recv_timeout(Duration::from_secs(8)).unwrap();
    }));
    r1_tx.send(()).unwrap();
    d1.await.unwrap().unwrap();
    h2_rx.recv_timeout(Duration::from_secs(8)).unwrap();

    // 5. Start supported registration S; it waits behind D2 and flag stays down.
    let c3 = n.messenger.clone();
    let before = backend.registration_contentions();
    let s = tokio::task::spawn_blocking(move || c3.register_peer(supported()));
    wait_for_a_waiting_registration(backend, before).await;
    assert_it_waits(&s, "supported registration must wait for D2").await;
    let check = backend.check_named_stage(peer, origin, 17, 16);
    assert!(
        matches!(check, Err(TransportChoiceError::WouldStage { .. })),
        "second downgrade is still running: {check:?}"
    );

    // 6. Release D2, join D2 and S. S ran last -> Ok, lock map empty.
    r2_tx.send(()).unwrap();
    d2.await.unwrap().unwrap();
    s.await.unwrap().unwrap();
    assert!(backend.check_named_stage(peer, origin, 17, 16).is_ok());
    assert_eq!(backend.registration_locks_len(), 0);
}

/// Invariant I9: an unregister during a rejected registration is not undone
/// when the rejected registration returns `NoCompatibleTransports`.
#[tokio::test]
async fn a_rejected_registration_after_an_unregister_brings_nothing_back() {
    let n = node(&["wide", "narrow"]).await;
    let peer = n.peer;
    n.messenger
        .register_peer(routed(PeerInfo::new(peer, address(&["wide", "narrow"]))))
        .unwrap();
    let backend = n.messenger.backend();
    let origin = backend.transport_route(&"narrow".into()).unwrap().origin;

    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    *n.narrow.on_register.lock().unwrap() = Some(Box::new(move || {
        entered_tx.send(()).unwrap();
        release_rx.recv_timeout(Duration::from_secs(8)).unwrap();
    }));

    let c = n.messenger.clone();
    let rejected = tokio::task::spawn_blocking(move || {
        c.register_peer(PeerInfo::new(peer, address(&["none"])))
    });
    entered_rx.recv_timeout(Duration::from_secs(8)).unwrap();

    // Unregister takes no registration lock, so it completes immediately.
    n.messenger.unregister_peer(peer);

    release_tx.send(()).unwrap();
    assert!(rejected.await.unwrap().is_err());
    assert_eq!(
        backend.check_named_stage(peer, origin, 17, 16),
        Err(TransportChoiceError::PeerNotRegistered { peer })
    );
    assert_eq!(backend.registration_locks_len(), 0);
}
