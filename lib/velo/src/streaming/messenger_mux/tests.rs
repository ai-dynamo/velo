// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Transport-level tests: two `MessengerMuxTransport`s over a real in-process
//! messenger pair.
//!
//! These drive `bind` / `connect` end to end, so they exercise the egress
//! batcher, the `_stream_batch` handler and the credit loop together — the
//! interlock, rather than either half. The full two-node matrix (fairness,
//! reconnect, slow-consumer memory bounds) belongs to the integration stage that
//! follows; what is pinned here is that the pieces compose.

use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use velo_ext::WorkerId;

use super::peer_batcher::test_hooks::TestHooks;
use super::test_support::{lane0, stalled_producer};
use super::*;
use crate::observability::test_helpers::MetricSnapshot;
use crate::streaming::sender::{cached_dropped, cached_finalized};
use crate::streaming::{AnchorConfig, AnchorManager, AnchorManagerBuilder};
use crate::transports::tcp::TcpTransportBuilder;
use crate::{Context, Handler, StreamAnchorHandle, StreamFrame};

const RECV_TIMEOUT: Duration = Duration::from_secs(10);

fn test_config() -> MuxConfig {
    MuxConfig {
        // Fast enough that a parked sender resumes inside a test's patience.
        credit_sweep_interval: Duration::from_millis(1),
        ..MuxConfig::default()
    }
}

pub(super) fn tcp_transport() -> Arc<crate::transports::tcp::TcpTransport> {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind loopback");
    Arc::new(
        TcpTransportBuilder::new()
            .from_listener(listener)
            .expect("from_listener")
            .build()
            .expect("build transport"),
    )
}

async fn messenger_pair() -> (Arc<Messenger>, Arc<Messenger>) {
    let a = crate::messenger::MessengerParts::new()
        .add_transport(tcp_transport())
        .build()
        .await
        .expect("messenger a");
    let b = crate::messenger::MessengerParts::new()
        .add_transport(tcp_transport())
        .build()
        .await
        .expect("messenger b");
    a.register_peer(b.peer_info()).expect("register b on a");
    b.register_peer(a.peer_info()).expect("register a on b");
    tokio::time::sleep(Duration::from_millis(200)).await;
    (a, b)
}

/// Two mux transports, each on its own messenger, plus a shared metrics
/// registry so slot bookkeeping is observable from either side.
struct Pair {
    consumer: Arc<MessengerMuxTransport>,
    producer: Arc<MessengerMuxTransport>,
    consumer_worker: WorkerId,
    producer_worker: WorkerId,
    registry: prometheus::Registry,
    _messengers: (Arc<Messenger>, Arc<Messenger>),
}

async fn mux_pair(config: MuxConfig) -> Pair {
    let (m_consumer, m_producer) = messenger_pair().await;
    let registry = prometheus::Registry::new();
    let metrics = Arc::new(VeloMetrics::register(&registry).expect("register metrics"));
    let consumer = MessengerMuxTransport::new(
        Arc::clone(&m_consumer),
        config.clone(),
        Some(Arc::clone(&metrics)),
        crate::streaming::ReservationConfig::default().prebind_timeout,
    )
    .expect("consumer mux");
    let producer = MessengerMuxTransport::new(
        Arc::clone(&m_producer),
        config,
        Some(Arc::clone(&metrics)),
        crate::streaming::ReservationConfig::default().prebind_timeout,
    )
    .expect("producer mux");
    let consumer_worker = m_consumer.instance_id().worker_id();
    let producer_worker = m_producer.instance_id().worker_id();
    Pair {
        consumer,
        producer,
        consumer_worker,
        producer_worker,
        registry,
        _messengers: (m_consumer, m_producer),
    }
}

impl Pair {
    /// `bind` on the consumer mux, with the drain signal the attach path would
    /// hand the direct feed it installs.
    async fn bind(&self, anchor_id: u64, session_id: u64) -> BoundSlot {
        bind_slot(&self.consumer, anchor_id, session_id).await
    }

    fn snapshot(&self) -> MetricSnapshot {
        MetricSnapshot::from_registry(&self.registry)
    }

    fn live_slots(&self) -> f64 {
        self.snapshot().gauge("velo_streaming_mux_live_slots", &[])
    }

    /// The applier's `try_send` never failed on space credit had reserved.
    ///
    /// The `C + 1` buffer against `C` data credits plus one terminal is what
    /// makes the ingress lane nonblocking, and this counter is the only way a
    /// break in it is visible from outside. Every test that pushes on the credit
    /// loop checks it, because a stall would otherwise show up as nothing at all
    /// — the records still arrive, they just came through a path that was
    /// supposed to be unreachable.
    fn assert_no_reader_stall(&self) {
        assert_eq!(
            self.snapshot()
                .counter("velo_streaming_mux_reader_stall_total", &[]),
            0.0,
            "the credit invariant broke: the applier hit a full slot buffer"
        );
    }
}

fn item(n: u32) -> Vec<u8> {
    rmp_serde::to_vec(&StreamFrame::Item(n)).expect("encode item")
}

async fn recv(rx: &flume::Receiver<Vec<u8>>) -> Vec<u8> {
    tokio::time::timeout(RECV_TIMEOUT, rx.recv_async())
        .await
        .expect("timed out waiting for a frame")
        .expect("frame channel closed")
}

/// One bound slot's consumer side, standing in for a mux-fed `StreamAnchor`.
///
/// The attach path installs a direct feed holding both the receiver and the
/// drain signal that `bind` returned for that pair, and the consumer
/// counts every record it takes out on that signal. Credit is returned against
/// that count, so a test taking records straight from the receiver would look
/// to the ledger like a stream whose consumer was gone — and the first thing that reaches is
/// `credit_returns_let_a_producer_outrun_its_window`, whose producer would park
/// after four records and never be woken.
struct BoundSlot {
    rx: flume::Receiver<Vec<u8>>,
    drain: Arc<ingress::DrainSignal>,
}

impl BoundSlot {
    /// Take one record, counting it the way a mux-fed `StreamAnchor` does.
    async fn recv(&self) -> Vec<u8> {
        let frame = recv(&self.rx).await;
        self.drain.drained();
        frame
    }

    fn is_disconnected(&self) -> bool {
        self.rx.is_disconnected()
    }
}

/// `bind` on `mux`, with the drain signal the attach path would hand the feed.
async fn bind_slot(mux: &MessengerMuxTransport, anchor_id: u64, session_id: u64) -> BoundSlot {
    let bound = mux.bind(anchor_id, session_id).await.expect("bind");
    let drain = bound
        .drain
        .expect("a mux bind hands back a drain signal for the attach path");
    BoundSlot {
        rx: bound.rx,
        drain,
    }
}

/// The error of a staged item over this node's limit.
fn too_large() -> anyhow::Error {
    crate::messenger::large_payload::PayloadTooLarge {
        len: 64 << 20,
        limit: 1 << 20,
    }
    .into()
}

/// A staged item can finish resolving after its batcher's epoch ends.
/// Its refusal must not end a stream that reuses the id in the next epoch.
#[tokio::test]
async fn a_stale_payload_refusal_spares_a_stream_in_a_new_epoch() {
    use protocol::{BatchEncoder, SlotId};

    let messenger = crate::messenger::MessengerParts::new()
        .add_transport(tcp_transport())
        .build()
        .await
        .expect("messenger");
    let mux = MessengerMuxTransport::new(
        messenger,
        test_config(),
        None,
        crate::streaming::ReservationConfig::default().prebind_timeout,
    )
    .expect("mux");
    let key = lane0(WorkerId::from_u64(0xABCD));
    let id = SlotId::new(0, 0).expect("slot id");
    let first = bind_slot(&mux, 7, 11).await;
    let mut open = BatchEncoder::new(1, 0, key.lane);
    open.push_open_slot(id, 0, 7, 11).expect("first open");
    mux.core.deliver_batch(key, &open.finish().freeze());
    assert_eq!(mux.core.ingress.live_slot_ids(key), vec![id]);

    // The resolver retains these headers while it waits for the first item's owner.
    let headers = singleton_headers(1, id, 11);
    let refused = RefusedPayload {
        sender: key.peer,
        route: key.origin(),
        headers: Some(&headers),
        error: &too_large(),
    };
    let replacement = bind_slot(&mux, 7, 12).await;
    let mut open = BatchEncoder::new(2, 0, key.lane);
    open.push_open_slot(id, 0, 7, 12).expect("replacement open");
    open.push_data(id, 1, &item(7)).expect("replacement item");
    mux.core.deliver_batch(key, &open.finish().freeze());
    assert!(first.is_disconnected(), "the first epoch has ended");
    assert_eq!(replacement.recv().await, item(7));

    mux.core.refuse_singleton(key, &refused);

    assert!(
        !replacement.is_disconnected(),
        "the first epoch's refused item closed the replacement stream: {:?}",
        replacement.rx.try_recv()
    );
    assert_eq!(mux.core.ingress.live_slot_ids(key), vec![id]);
}

/// Cancel can retire a slot while its resolve still runs. Its eight-bit
/// generation can wrap before that resolve's refusal arrives.
#[tokio::test]
async fn a_refusal_after_cancel_spares_a_reused_id_in_the_same_epoch() {
    use protocol::{BatchEncoder, CloseReason, SlotId};

    let node = prebinding_node(test_config(), None).await;
    let mux = &node.mux;
    let key = lane0(WorkerId::from_u64(0xABCD));
    let id = SlotId::new(0, 0).expect("slot id");
    let first = bind_slot(mux, 7, 11).await;
    let mut open = BatchEncoder::new(1, 0, key.lane);
    open.push_open_slot(id, 0, 7, 11).expect("first open");
    mux.core.deliver_batch(key, &open.finish().freeze());
    let headers = singleton_headers(1, id, 11);
    let refused = RefusedPayload {
        sender: key.peer,
        route: key.origin(),
        headers: Some(&headers),
        error: &too_large(),
    };
    assert!(
        mux.core
            .ingress
            .close_consumer_gone(key, id, None, Some(11))
            .is_some()
    );
    assert!(first.is_disconnected(), "cancel retired the first stream");

    for generation in 1..=u8::MAX {
        let session = 11 + u64::from(generation);
        let consumer = bind_slot(mux, 7, session).await;
        let next_id = SlotId::new(0, generation).expect("slot id");
        let mut batch = BatchEncoder::new(1, u32::from(generation), key.lane);
        batch.push_open_slot(next_id, 0, 7, session).expect("open");
        batch
            .push_data(next_id, 1, cached_finalized())
            .expect("terminal");
        batch
            .push_close_slot(next_id, 2, CloseReason::TerminalSent)
            .expect("close");
        mux.core.deliver_batch(key, &batch.finish().freeze());
        assert_eq!(consumer.recv().await, *cached_finalized());
        assert!(consumer.is_disconnected());
    }

    let replacement = bind_slot(mux, 7, 267).await;
    let mut open = BatchEncoder::new(1, 256, key.lane);
    open.push_open_slot(id, 0, 7, 267)
        .expect("replacement open");
    open.push_data(id, 1, &item(7)).expect("replacement item");
    mux.core.deliver_batch(key, &open.finish().freeze());
    assert_eq!(replacement.recv().await, item(7));

    mux.core.refuse_singleton(key, &refused);

    assert!(
        !replacement.is_disconnected(),
        "the cancelled stream's refusal closed a later stream after generation wrap"
    );
    assert_eq!(mux.core.ingress.live_slot_ids(key), vec![id]);
}

/// A terminal held behind a refused item must not leave the anchor waiting.
#[tokio::test]
async fn a_payload_refusal_ends_an_anchor_with_a_terminal_in_the_hold() {
    use protocol::{BatchEncoder, CloseReason, SlotId};

    let node = prebinding_node(test_config(), None).await;
    let mut anchor = node.manager.create_anchor::<u32>();
    let (_, anchor_id) = anchor.handle().unpack();
    let ticket = node
        .manager
        .prebind_anchor(anchor.handle())
        .expect("ticket");
    let key = lane0(WorkerId::from_u64(0xABCD));
    let id = SlotId::new(0, 0).expect("slot id");
    let mut batch = BatchEncoder::new(1, 0, key.lane);
    batch
        .push_open_slot(id, 0, anchor_id, ticket.routing_session_id)
        .expect("open");
    batch.push_data(id, 1, &item(7)).expect("first item");
    batch
        .push_data(id, 3, cached_finalized())
        .expect("terminal ahead of seq 2");
    batch
        .push_close_slot(id, 4, CloseReason::TerminalSent)
        .expect("close");
    node.mux.core.deliver_batch(key, &batch.finish().freeze());
    let first = tokio::time::timeout(Duration::from_secs(1), anchor.next())
        .await
        .expect("first item arrives");
    assert!(matches!(first, Some(Ok(StreamFrame::Item(7)))));

    let headers = singleton_headers(1, id, ticket.routing_session_id);
    node.mux.core.refuse_singleton(
        key,
        &RefusedPayload {
            sender: key.peer,
            route: key.origin(),
            headers: Some(&headers),
            error: &too_large(),
        },
    );
    assert_eq!(node.mux.core.ingress.live_slots(key), 0);

    let terminal = tokio::time::timeout(Duration::from_secs(1), anchor.next())
        .await
        .expect("the refused item must end the anchor even when its terminal arrived first");
    let Some(Err(crate::StreamError::TransportError(why))) = terminal else {
        panic!("expected the size error, got {terminal:?}");
    };
    assert!(why.contains("67108864"), "{why}");
    assert!(why.contains("1048576"), "{why}");
}

/// An eager open can be queued while the detached resolver refuses its first item.
/// The refusal must follow that open through the ordered lane.
#[tokio::test]
async fn a_payload_refusal_ends_a_stream_whose_open_is_queued() {
    use crate::messenger::common::messages::ResponseType;
    use crate::messenger::common::responses::ResponseId;
    use crate::messenger::server::{DispatcherHub, InboundCall};
    use protocol::{BatchEncoder, SlotId};

    let node = prebinding_node(test_config(), None).await;
    let mut anchor = node.manager.create_anchor::<u32>();
    let (_, anchor_id) = anchor.handle().unpack();
    let ticket = node
        .manager
        .prebind_anchor(anchor.handle())
        .expect("ticket");
    let message_id = ResponseId::from_u128(1);
    let key = lane0(WorkerId::from_u64(message_id.worker_id()));
    let id = SlotId::new(0, 0).expect("slot id");
    let core = Arc::clone(&node.mux.core);
    let handler = Handler::am_handler_async(key.lane.handler_name(), move |ctx: Context| {
        let core = Arc::clone(&core);
        async move {
            core.deliver_batch(key, &ctx.payload);
            Ok(())
        }
    })
    .ordered()
    .build();
    let hub = DispatcherHub::new(Arc::clone(node.messenger.backend()));
    hub.set_system(Arc::clone(&node.messenger)).expect("system");
    hub.handlers_arc()
        .insert(key.lane.handler_name().to_string(), handler.dispatcher);
    let core = Arc::clone(&node.mux.core);
    hub.on_refused(
        key.lane.handler_name(),
        Arc::new(move |refused| core.refuse_singleton(key, refused)),
    );
    let mut open = BatchEncoder::new(1, 0, key.lane);
    open.push_open_slot(id, 0, anchor_id, ticket.routing_session_id)
        .expect("open");
    hub.dispatch_message(
        key.lane.handler_name(),
        InboundCall {
            message_id,
            payload: open.finish().freeze(),
            response_type: ResponseType::FireAndForget,
            headers: None,
            staged: false,
            in_flight: None,
            origin: None,
        },
        &node.messenger,
    );
    assert_eq!(node.mux.core.ingress.live_slots(key), 0);

    // No yield: the open is queued, as when the resolver runs on another worker.
    let headers = singleton_headers(1, id, ticket.routing_session_id);
    hub.refused(
        key.lane.handler_name(),
        crate::messenger::server::StagedRefusal {
            sender: key.peer,
            route: key.origin(),
            headers: Some(headers),
            error: too_large(),
            in_flight: None,
        },
    );

    let terminal = tokio::time::timeout(Duration::from_secs(1), anchor.next())
        .await
        .expect("a refusal must survive an OpenSlot already queued on its ordered lane");
    assert!(
        matches!(terminal, Some(Err(crate::StreamError::TransportError(_)))),
        "expected the size error, got {terminal:?}"
    );
    assert_eq!(node.mux.core.ingress.live_slots(key), 0);
}

async fn eventually(mut predicate: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + RECV_TIMEOUT;
    while tokio::time::Instant::now() < deadline {
        if predicate() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("condition never held within {RECV_TIMEOUT:?}");
}

/// Tokio can drop a batcher before its run loop unregisters it. The mux must
/// stop accepting work even when callers still hold its transport handles.
#[test]
fn runtime_shutdown_cancels_a_mux_with_live_batchers() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let (pair, _receiver, _sender) = runtime.block_on(async {
        let pair = mux_pair(test_config()).await;
        let receiver = pair.bind(1, 1).await;
        let sender = pair
            .producer
            .connect(pair.consumer_worker, 1, 1, None)
            .await
            .unwrap()
            .tx;
        (pair, receiver, sender)
    });
    runtime.shutdown_timeout(Duration::from_secs(5));
    assert!(
        pair.producer.core.tasks.is_stopped(),
        "an aborted batcher must stop retries on its closed registry entry"
    );
    // The consumer has no batcher yet. Submitting one to its stopped runtime
    // drops the task synchronously; neither admission nor registry may deadlock.
    let (done, result) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let key = lane0(pair.producer_worker);
        assert!(pair.consumer.core.batcher(key).is_err());
        assert!(pair.consumer.core.tasks.is_stopped());
        assert!(futures::executor::block_on(pair.consumer.bind(2, 2)).is_err());
        done.send(()).unwrap();
    });
    result
        .recv_timeout(Duration::from_secs(5))
        .expect("stopped runtime must refuse promptly");
}

/// Closing the control inbox starts the final flush; it does not finish teardown.
#[test]
fn aborting_a_retiring_batchers_final_flush_stops_the_mux() {
    use super::test_support::{StallingTransport, stalling_address};

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let (mux, receiver, _wire) = runtime.block_on(async {
        let (transport, wire) = StallingTransport::new(tokio::runtime::Handle::current());
        let messenger = crate::messenger::MessengerParts::new()
            .add_transport(transport.clone())
            .build()
            .await
            .unwrap();
        let peer = velo_ext::InstanceId::new_v4();
        messenger
            .register_peer(velo_ext::PeerInfo::new(peer, stalling_address()))
            .unwrap();
        let mux = MessengerMuxTransport::new(
            messenger,
            MuxConfig {
                credit_sweep_interval: Duration::from_secs(60),
                // The first sweep tick is immediate; retirement here is manual.
                batcher_idle_ttl: Duration::from_secs(600),
                ..MuxConfig::default()
            },
            None,
            crate::streaming::ReservationConfig::default().prebind_timeout,
        )
        .unwrap();
        let hooks = Arc::new(TestHooks::default());
        assert!(mux.core.hooks.set(hooks.clone()).is_ok());
        let receiver = mux.bind(1, 1).await.unwrap().rx;
        let key = lane0(peer.worker_id());
        let batcher = mux.core.batcher(key).unwrap();
        let slot = protocol::SlotId::from_raw(7);
        assert!(batcher.reply(&[peer_batcher::ReplyRecord::CloseSlot {
            slot,
            reason: protocol::CloseReason::UnknownSlot,
        }]));
        eventually(|| wire.len() == 1).await;

        hooks.pause();
        let (_, evicted) = mux
            .core
            .batchers
            .remove_if(&key, |_, handle| handle.try_retire(0))
            .unwrap();
        evicted.retire();
        hooks.wait_until_parked().await;
        assert!(batcher.reply(&[peer_batcher::ReplyRecord::credit(slot, 1, 1)]));
        hooks.release();
        eventually(|| batcher.is_closed() && transport.stalled() == 1).await;
        assert!(!mux.core.tasks.is_stopped());
        (mux, receiver, wire)
    });
    runtime.shutdown_timeout(Duration::from_secs(5));
    assert!(mux.core.tasks.is_stopped());
    assert!(receiver.is_disconnected());
}

/// Once shutdown has stopped the mux's tasks, the slots stay open until
/// `shutdown` retires them, even when the stop drops a batcher mid-wake.
///
/// `AnchorManager::shutdown` stops the mux, then takes every stream off its
/// slot, then retires the slots: retirement injects `Dropped`, and a reader
/// still on its slot would take that as its sender's. A batcher parked at an
/// await outside its own cancel arm is dropped by its task wrapper when the
/// stop lands, and its `Drop` used to retire every slot on the spot, inside
/// that window.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_batcher_dropped_by_stop_sending_leaves_slots_to_shutdown() {
    use super::test_support::{StallingTransport, stalling_address};

    let (transport, _wire) = StallingTransport::new(tokio::runtime::Handle::current());
    let messenger = crate::messenger::MessengerParts::new()
        .add_transport(transport)
        .build()
        .await
        .unwrap();
    let peer = velo_ext::InstanceId::new_v4();
    messenger
        .register_peer(velo_ext::PeerInfo::new(peer, stalling_address()))
        .unwrap();
    let mux = MessengerMuxTransport::new(
        messenger,
        MuxConfig::default(),
        None,
        crate::streaming::ReservationConfig::default().prebind_timeout,
    )
    .unwrap();
    let hooks = Arc::new(TestHooks::default());
    assert!(mux.core.hooks.set(hooks.clone()).is_ok());
    let receiver = mux.bind(1, 1).await.unwrap().rx;
    let batcher = mux.core.batcher(lane0(peer.worker_id())).unwrap();

    hooks.pause();
    assert!(batcher.reply(&[peer_batcher::ReplyRecord::CloseSlot {
        slot: protocol::SlotId::from_raw(7),
        reason: protocol::CloseReason::UnknownSlot,
    }]));
    hooks.wait_until_parked().await;
    mux.stop_sending();
    eventually(|| batcher.is_closed()).await;
    assert!(
        !receiver.is_disconnected(),
        "a batcher dropped by the stop retired the slots before shutdown did"
    );

    hooks.release();
    mux.shutdown().await;
    assert!(receiver.is_disconnected());
}

/// A mux task already running must exit before transport teardown. Cancelling
/// a shutdown caller while it waits must leave that ordering intact on retry.
#[tokio::test]
async fn velo_joins_mux_tasks_before_transport_teardown() {
    let velo = crate::Velo::builder().build().await.unwrap();
    let mux = velo
        .inner
        .anchor_manager
        .mux_handle()
        .unwrap()
        .upgrade()
        .unwrap();
    let stopped = mux.core.tasks.cancellation_token();
    let state = velo.inner.messenger.backend().shutdown_state();
    let teardown = state.teardown_token();
    let accepted = state.acquire();
    let (exiting, exit_started) = tokio::sync::oneshot::channel();
    let (release, released) = tokio::sync::oneshot::channel();
    assert!(mux.core.tasks.spawn_until_done(async move {
        stopped.cancelled().await;
        let _ = exiting.send(());
        let _ = released.await;
    }));

    let mut shutdown = Box::pin(velo.shutdown(crate::ShutdownPolicy::WaitForever));
    assert!(futures::poll!(&mut shutdown).is_pending());
    assert!(
        !mux.core.tasks.is_stopped(),
        "mux stopped before drain ended"
    );
    drop(accepted);
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::select! {
            result = exit_started => result.unwrap(),
            _ = &mut shutdown => panic!("shutdown did not join the mux task"),
        }
    })
    .await
    .expect("shutdown did not stop the mux");
    assert!(
        !teardown.is_cancelled(),
        "transport teardown overtook a running mux task"
    );

    drop(shutdown);
    release.send(()).unwrap();
    tokio::time::timeout(
        Duration::from_secs(5),
        velo.shutdown(crate::ShutdownPolicy::WaitForever),
    )
    .await
    .expect("cancelled shutdown could not resume");
    assert!(teardown.is_cancelled());
}

#[test]
fn a_secondary_runtime_does_not_own_the_mux_batchers() {
    let owner = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let caller = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let pair = owner.block_on(mux_pair(test_config()));
    let receiver = owner.block_on(pair.bind(1, 1));
    let sender = caller
        .block_on(pair.producer.connect(pair.consumer_worker, 1, 1, None))
        .unwrap()
        .tx;
    caller.shutdown_timeout(Duration::from_secs(1));
    owner.block_on(async {
        assert!(!pair.producer.core.tasks.is_stopped());
        sender.send_async(vec![7]).await.unwrap();
        assert_eq!(receiver.recv().await, vec![7]);
        pair.producer.shutdown().await;
        pair.consumer.shutdown().await;
    });
}

#[tokio::test(flavor = "multi_thread")]
async fn a_closed_registered_batcher_fails_without_replacement() {
    let pair = mux_pair(test_config()).await;
    let key = lane0(pair.producer_worker);
    let handle = pair.consumer.core.batcher(key).unwrap();
    pair.consumer.core.batchers.remove(&key);
    handle.retire();
    eventually(|| handle.is_closed()).await;
    // Model the registry entry left by an aborted task.
    pair.consumer.core.batchers.insert(key, Arc::clone(&handle));
    let (done, result) = std::sync::mpsc::channel();
    let core = Arc::clone(&pair.consumer.core);
    std::thread::spawn(move || {
        core.send_replies(&handle, key, &[]);
        assert!(core.tasks.is_stopped());
        assert!(Arc::ptr_eq(
            core.batchers.get(&key).unwrap().value(),
            &handle
        ));
        done.send(()).unwrap();
    });
    result
        .recv_timeout(Duration::from_secs(5))
        .expect("closed handle must not spin");
}

// ---------------------------------------------------------------------------
// Identity
// ---------------------------------------------------------------------------

/// The key is a wire constant, so its *value* is pinned here rather than only
/// its uses.
///
/// Everything else in the tree reads the constant, which is what keeps the
/// copies from drifting — and is exactly why nothing else would notice it being
/// renamed. A rename is a silent interop break: negotiation matches on this
/// string, so a peer built either side of it simply never selects the mux and
/// falls back to the legacy path, with no error anywhere to say why.
#[test]
fn the_negotiated_key_is_the_string_that_shipped() {
    assert_eq!(MESSENGER_MUX_KEY, "messenger-mux-v2");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_transport_answers_to_the_negotiated_key_and_advertises_no_endpoint() {
    let pair = mux_pair(test_config()).await;
    assert_eq!(pair.consumer.key().as_str(), MESSENGER_MUX_KEY);
    assert!(
        pair.consumer
            .address()
            .available_transports()
            .expect("decodable address")
            .is_empty(),
        "the mux piggybacks on the messenger, so it has no listener to advertise \
         and the Velo builder has nothing to merge into the local PeerInfo"
    );
    // The trait default is the right `register`: the messenger already tracks
    // the peer, so there is no endpoint cache to fill.
    let peer = velo_ext::PeerInfo::new(
        velo_ext::InstanceId::new_v4(),
        velo_ext::WorkerAddress::empty(),
    );
    assert!(pair.consumer.register(&peer).is_ok());
}

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------

/// The default credit window is 32; a larger default is a TTFT regression
/// under a saturated consumer.
///
/// When the consumer node is the bottleneck, every stream runs at its window,
/// so the windows together set how much sits in the shared path between a
/// producer and that node, and a new stream's first record queues behind all
/// of it. The cost appears only when the consumer falls behind, so a larger
/// window that "measures faster" on an unsaturated box has not been tested
/// against it. Re-measure on a saturated consumer before changing this; the
/// numbers are in `docs/src/operations/response-plane-performance.md`.
#[test]
fn the_default_credit_window_is_32() {
    assert_eq!(MuxConfig::default().initial_credit, 32);
}

/// A zero sweep interval is refused where the mux is built, not on its first
/// tick.
///
/// The sweep runs on a `tokio::time::interval`, which panics on a zero
/// period. That panic landed inside the spawned sweep task, so `new` returned
/// `Ok` and only the sweep died — and with it the periodic credit backstop,
/// batcher eviction, and the drain doorbell, whose only reader is that task.
/// Zero is a plausible thing to write here because the two neighbouring
/// knobs, `drain_visit_floor` and `reply_linger`, accept `Duration::ZERO` as
/// "off".
///
/// The control below builds the same messenger with a positive interval, so
/// the refusal is about the interval and comes before the mux takes the
/// messenger's one `_stream_batch` handler slot.
#[tokio::test(flavor = "multi_thread")]
async fn a_zero_sweep_interval_is_refused_when_the_mux_is_built() {
    let messenger = crate::messenger::MessengerParts::new()
        .add_transport(tcp_transport())
        .build()
        .await
        .expect("messenger");

    let error = MessengerMuxTransport::new(
        Arc::clone(&messenger),
        MuxConfig {
            credit_sweep_interval: Duration::ZERO,
            ..MuxConfig::default()
        },
        None,
        crate::streaming::ReservationConfig::default().prebind_timeout,
    )
    .err()
    .expect("a zero sweep interval cannot tick, so the build must say so");
    assert!(
        error.to_string().contains("credit_sweep_interval"),
        "the refusal names the field: {error}"
    );

    MessengerMuxTransport::new(
        messenger,
        MuxConfig {
            credit_sweep_interval: Duration::from_millis(1),
            ..MuxConfig::default()
        },
        None,
        crate::streaming::ReservationConfig::default().prebind_timeout,
    )
    .expect("the same messenger takes a mux with a positive interval");
}

// ---------------------------------------------------------------------------
// Round trips
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn a_stream_round_trips_and_ends_on_its_terminal() {
    let pair = mux_pair(test_config()).await;

    let rx = pair.bind(1, 1).await;
    let tx = pair
        .producer
        .connect(pair.consumer_worker, 1, 1, None)
        .await
        .expect("connect")
        .tx;

    for n in 0..8u32 {
        tx.send_async(item(n)).await.expect("send item");
    }
    tx.send_async(cached_finalized().clone())
        .await
        .expect("send terminal");

    for n in 0..8u32 {
        assert_eq!(rx.recv().await, item(n), "frame {n} out of order");
    }
    assert_eq!(rx.recv().await, *cached_finalized());
    eventually(|| rx.is_disconnected()).await;
    // The consumer counts its slot closed after it hands the terminal to the
    // reader, so the gauge can trail the end the reader saw.
    eventually(|| pair.live_slots() == 0.0).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn credit_returns_let_a_producer_outrun_its_window() {
    // A window far smaller than the traffic, so the sender parks repeatedly and
    // only the credit loop can un-park it.
    let pair = mux_pair(MuxConfig {
        initial_credit: 4,
        ..test_config()
    })
    .await;

    let rx = pair.bind(2, 2).await;
    let tx = pair
        .producer
        .connect(pair.consumer_worker, 2, 2, None)
        .await
        .expect("connect")
        .tx;

    const FRAMES: u32 = 200;
    let producer = tokio::spawn(async move {
        for n in 0..FRAMES {
            tx.send_async(item(n)).await.expect("send item");
        }
        tx.send_async(cached_finalized().clone())
            .await
            .expect("send terminal");
    });

    for n in 0..FRAMES {
        assert_eq!(rx.recv().await, item(n), "frame {n} out of order");
    }
    assert_eq!(rx.recv().await, *cached_finalized());
    producer.await.expect("producer task");
    pair.assert_no_reader_stall();
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_sessions_on_one_anchor_stay_separate() {
    let pair = mux_pair(test_config()).await;

    let rx_a = pair.bind(5, 1).await;
    let rx_b = pair.bind(5, 2).await;
    let tx_a = pair
        .producer
        .connect(pair.consumer_worker, 5, 1, None)
        .await
        .expect("connect a")
        .tx;
    let tx_b = pair
        .producer
        .connect(pair.consumer_worker, 5, 2, None)
        .await
        .expect("connect b")
        .tx;

    for n in 0..16u32 {
        tx_a.send_async(item(n)).await.expect("send a");
        tx_b.send_async(item(1000 + n)).await.expect("send b");
    }

    for n in 0..16u32 {
        assert_eq!(rx_a.recv().await, item(n));
        assert_eq!(rx_b.recv().await, item(1000 + n));
    }
    pair.assert_no_reader_stall();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_session_nobody_bound_is_rejected_without_disturbing_a_live_one() {
    let pair = mux_pair(test_config()).await;

    let rx = pair.bind(9, 1).await;
    let live = pair
        .producer
        .connect(pair.consumer_worker, 9, 1, None)
        .await
        .expect("connect live")
        .tx;
    let orphan = pair
        .producer
        .connect(pair.consumer_worker, 9, 999, None)
        .await
        .expect("connect orphan")
        .tx;

    // The reverse race: the receiver replies `CloseSlot{UnknownSlot}` and the
    // sender's channel closes. The peer itself is never failed.
    eventually(|| orphan.is_disconnected()).await;

    live.send_async(item(1)).await.expect("live send");
    assert_eq!(rx.recv().await, item(1));
    assert!(!live.is_disconnected());
}

#[tokio::test(flavor = "multi_thread")]
async fn dropping_a_producer_without_a_terminal_injects_dropped() {
    let pair = mux_pair(test_config()).await;

    let rx = pair.bind(11, 1).await;
    let tx = pair
        .producer
        .connect(pair.consumer_worker, 11, 1, None)
        .await
        .expect("connect")
        .tx;

    tx.send_async(item(1)).await.expect("send item");
    assert_eq!(rx.recv().await, item(1));
    drop(tx);

    assert_eq!(
        rx.recv().await,
        *cached_dropped(),
        "a stream that ends without a terminal is `Dropped`, never `TransportError`"
    );
    eventually(|| pair.live_slots() == 0.0).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn live_slots_returns_to_zero_when_the_producers_go_away() {
    let pair = mux_pair(test_config()).await;

    let mut receivers = Vec::new();
    let mut senders = Vec::new();
    for session in 0..4u64 {
        receivers.push(pair.bind(20, session).await);
        senders.push(
            pair.producer
                .connect(pair.consumer_worker, 20, session, None)
                .await
                .expect("connect")
                .tx,
        );
    }
    for tx in &senders {
        tx.send_async(item(1)).await.expect("send");
    }
    for rx in &receivers {
        assert_eq!(rx.recv().await, item(1));
    }
    eventually(|| pair.live_slots() == 8.0).await;

    drop(senders);
    for rx in &receivers {
        assert_eq!(rx.recv().await, *cached_dropped());
    }
    eventually(|| pair.live_slots() == 0.0).await;
    pair.assert_no_reader_stall();
}

/// Dropping the transports themselves has to reach zero too, and promptly.
///
/// The failure this guards against is a strong reference held across `bind`'s
/// accept window: the transport would keep every slot, batcher task
/// and ingress entry alive for the whole window after its last owner let go, and the
/// gauge would come back only when the timers did.
#[tokio::test(flavor = "multi_thread")]
async fn dropping_the_transports_tears_every_slot_down_promptly() {
    let pair = mux_pair(test_config()).await;

    let mut receivers = Vec::new();
    let mut senders = Vec::new();
    for session in 0..4u64 {
        receivers.push(pair.bind(30, session).await);
        senders.push(
            pair.producer
                .connect(pair.consumer_worker, 30, session, None)
                .await
                .expect("connect")
                .tx,
        );
    }
    // One bind with no `connect` behind it, so an accept window really is open.
    let _pending = pair.bind(30, 99).await;
    for tx in &senders {
        tx.send_async(item(1)).await.expect("send");
    }
    for rx in &receivers {
        assert_eq!(rx.recv().await, item(1));
    }
    eventually(|| pair.live_slots() == 8.0).await;

    // The producer channels and consumer receivers stay alive on purpose: the
    // teardown under test is the transport's, not the channels'.
    let registry = pair.registry.clone();
    drop(pair);

    for rx in &receivers {
        assert_eq!(
            rx.recv().await,
            *cached_dropped(),
            "a consumer must not wait out its heartbeat watchdog for a sender \
             that has already been dismantled"
        );
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        if MetricSnapshot::from_registry(&registry).gauge("velo_streaming_mux_live_slots", &[])
            == 0.0
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("live_slots never returned to zero after the transports were dropped");
}

// ---------------------------------------------------------------------------
// End to end through the anchor layer
// ---------------------------------------------------------------------------

/// Fast remote sender, slow consumer, over the mux.
///
/// Ported from the deleted `VeloFrameTransport` ordering regression. The hazard
/// it caught was real and is not gone — the AM dispatcher still spawns a task
/// per inbound message by default — it has moved: the mux registers
/// `_stream_batch` with ordered per-sender dispatch and stamps a per-slot
/// `frame_seq`, so ordering is now a protocol obligation this test holds it to.
#[tokio::test(flavor = "multi_thread")]
async fn a_remote_stream_preserves_send_order_under_a_slow_consumer() {
    const FRAMES: u32 = 200;

    let (m_consumer, m_producer) = messenger_pair().await;
    let consumer_worker = m_consumer.instance_id().worker_id();
    let producer_worker = m_producer.instance_id().worker_id();

    let mux_consumer = MessengerMuxTransport::new(
        Arc::clone(&m_consumer),
        test_config(),
        None,
        crate::streaming::ReservationConfig::default().prebind_timeout,
    )
    .expect("mux a");
    let mux_producer = MessengerMuxTransport::new(
        Arc::clone(&m_producer),
        test_config(),
        None,
        crate::streaming::ReservationConfig::default().prebind_timeout,
    )
    .expect("mux b");

    let am_consumer = Arc::new(
        AnchorManagerBuilder::default()
            .worker_id(consumer_worker)
            .transport(Arc::clone(&mux_consumer) as Arc<dyn FrameTransport>)
            .build()
            .expect("consumer anchor manager"),
    );
    let am_producer = Arc::new(
        AnchorManagerBuilder::default()
            .worker_id(producer_worker)
            .transport(Arc::clone(&mux_producer) as Arc<dyn FrameTransport>)
            .build()
            .expect("producer anchor manager"),
    );
    // Installed, not merely wired in as the default transport. Negotiation is
    // what carries the credit window now, and only an installed mux has a
    // window to advertise or a `connect_negotiated` to open a slot through.
    am_consumer
        .install_mux(mux_consumer)
        .expect("install consumer mux");
    am_producer
        .install_mux(mux_producer)
        .expect("install producer mux");
    am_consumer
        .register_handlers(Arc::clone(&m_consumer))
        .expect("consumer handlers");
    am_producer
        .register_handlers(Arc::clone(&m_producer))
        .expect("producer handlers");

    let mut anchor = am_consumer.create_anchor::<u32>();
    let handle = StreamAnchorHandle::from_u128(anchor.handle().as_u128());

    let sender = am_producer
        .attach_stream_anchor::<u32>(handle)
        .await
        .expect("remote attach");

    let send_task = tokio::spawn(async move {
        for n in 0..FRAMES {
            sender.send(n).await.expect("send item");
        }
        sender.finalize().expect("finalize");
    });

    let collect = async {
        let mut items = Vec::with_capacity(FRAMES as usize);
        while let Some(frame) = anchor.next().await {
            match frame.expect("no stream error") {
                StreamFrame::Item(value) => {
                    items.push(value);
                    // Yield so inbound batches accumulate behind the consumer.
                    tokio::task::yield_now().await;
                }
                StreamFrame::Finalized => break,
                other => panic!("unexpected frame: {other:?}"),
            }
        }
        items
    };

    let items = tokio::time::timeout(Duration::from_secs(30), collect)
        .await
        .expect("timed out collecting items");
    send_task.await.expect("send task");

    assert_eq!(
        items,
        (0..FRAMES).collect::<Vec<_>>(),
        "frames out of order"
    );
}

// ---------------------------------------------------------------------------
// Flush fan-out
// ---------------------------------------------------------------------------

/// One `flush_batch()` reaches every peer this node has staged records for.
///
/// The batcher-level tests pin what a kick does to one batcher. This pins the
/// property the *public* call has to have, and the reason it takes no argument:
/// a producer holds `StreamSender`s and cannot know which batcher each one
/// feeds, so a flush that reached only some peers would be a call whose correct
/// use requires knowing something the API hides. Two consumers, a round of
/// sends spread across both, one flush — and exactly one batch to each.
#[tokio::test(flavor = "multi_thread")]
async fn one_flush_reaches_every_peer_batcher() {
    const PEERS: usize = 2;
    const SLOTS_PER_PEER: u64 = 3;

    let producer_messenger = crate::messenger::MessengerParts::new()
        .add_transport(tcp_transport())
        .build()
        .await
        .expect("producer messenger");
    let mut consumers = Vec::with_capacity(PEERS);
    for _ in 0..PEERS {
        let m = crate::messenger::MessengerParts::new()
            .add_transport(tcp_transport())
            .build()
            .await
            .expect("consumer messenger");
        producer_messenger
            .register_peer(m.peer_info())
            .expect("register consumer");
        m.register_peer(producer_messenger.peer_info())
            .expect("register producer");
        consumers.push(m);
    }
    tokio::time::sleep(Duration::from_millis(200)).await;

    // The producer gets its own registry, so the batch counter below is its
    // writes and nobody else's.
    let registry = prometheus::Registry::new();
    let metrics = Arc::new(VeloMetrics::register(&registry).expect("register metrics"));
    let config = MuxConfig {
        flush_policy: crate::streaming::FlushPolicy::Manual,
        ..test_config()
    };
    let producer = MessengerMuxTransport::new(
        Arc::clone(&producer_messenger),
        config.clone(),
        Some(Arc::clone(&metrics)),
        crate::streaming::ReservationConfig::default().prebind_timeout,
    )
    .expect("producer mux");

    let mut receivers = Vec::new();
    let mut senders = Vec::new();
    let mut consumer_muxes = Vec::new();
    for (peer, messenger) in consumers.iter().enumerate() {
        let mux = MessengerMuxTransport::new(
            Arc::clone(messenger),
            config.clone(),
            None,
            crate::streaming::ReservationConfig::default().prebind_timeout,
        )
        .expect("consumer mux");
        let worker = messenger.instance_id().worker_id();
        for slot in 0..SLOTS_PER_PEER {
            let id = (peer as u64 + 1) * 100 + slot;
            receivers.push(bind_slot(&mux, id, id).await);
            senders.push(
                producer
                    .connect(worker, id, id, None)
                    .await
                    .expect("connect")
                    .tx,
            );
        }
        consumer_muxes.push(mux);
    }

    let sent_batches = || {
        MetricSnapshot::from_registry(&registry)
            .counter("velo_streaming_mux_batches_total", &[("direction", "sent")])
    };
    // Every `OpenSlot` was flushed eagerly and on its own, so the opens are
    // behind us and the count below starts from a known place.
    let after_opens = sent_batches();
    assert_eq!(
        after_opens,
        (PEERS as u64 * SLOTS_PER_PEER) as f64,
        "one eager batch per OpenSlot"
    );

    // One round: a record on every slot, spread across both peers.
    for (n, tx) in senders.iter().enumerate() {
        tx.send_async(item(n as u32)).await.expect("send item");
    }
    // The records are staged, not written — that is the policy under test.
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        sent_batches(),
        after_opens,
        "manual holds the round until the application flushes it"
    );

    producer.flush_batches();

    for (n, rx) in receivers.iter().enumerate() {
        assert_eq!(
            rx.recv().await,
            item(n as u32),
            "slot {n} did not receive the record its peer's flush carried"
        );
    }
    assert_eq!(
        sent_batches(),
        after_opens + PEERS as f64,
        "one flush, one batch per peer — not one per slot and not only the first peer"
    );
}

// ---------------------------------------------------------------------------
// Ordered-lane observability
// ---------------------------------------------------------------------------

/// The ordered lane is observed once per *batch*, never once per record.
///
/// This is what makes `velo_messenger_ordered_lane_wait_seconds` readable as a
/// queue measurement rather than a throughput one: a `_stream_batch` carrying N
/// records costs exactly one lane observation, so the wait it reports is the
/// wait of the batch, and the records that batch carried are counted separately
/// by `velo_streaming_mux_records_per_batch`. Were the dispatcher ever to
/// observe per record the two series would move together and the wait would
/// read N times too heavy — the same series, silently measuring nothing.
///
/// The consumer messenger gets a registry of its own on purpose: credit rides
/// home to the producer on `_stream_batch` too, so one registry shared by both
/// messengers would count that return traffic as ingress here.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_ordered_lane_is_observed_once_per_batch_not_once_per_record() {
    const RECORDS: u32 = 8;

    let consumer_reg = prometheus::Registry::new();
    let consumer_metrics =
        Arc::new(VeloMetrics::register(&consumer_reg).expect("register metrics"));

    let producer_messenger = crate::messenger::MessengerParts::new()
        .add_transport(tcp_transport())
        .build()
        .await
        .expect("producer messenger");
    let consumer_messenger = crate::messenger::MessengerParts::new()
        .add_transport(tcp_transport())
        .metrics(Arc::clone(&consumer_metrics))
        .build()
        .await
        .expect("consumer messenger");
    producer_messenger
        .register_peer(consumer_messenger.peer_info())
        .expect("register consumer");
    consumer_messenger
        .register_peer(producer_messenger.peer_info())
        .expect("register producer");
    tokio::time::sleep(Duration::from_millis(200)).await;

    // Manual flush so "one batch" is something the test states rather than
    // something it hopes the flush timer happened to produce.
    let config = MuxConfig {
        flush_policy: crate::streaming::FlushPolicy::Manual,
        ..test_config()
    };
    let consumer = MessengerMuxTransport::new(
        Arc::clone(&consumer_messenger),
        config.clone(),
        Some(Arc::clone(&consumer_metrics)),
        crate::streaming::ReservationConfig::default().prebind_timeout,
    )
    .expect("consumer mux");
    let producer = MessengerMuxTransport::new(
        Arc::clone(&producer_messenger),
        config,
        None,
        crate::streaming::ReservationConfig::default().prebind_timeout,
    )
    .expect("producer mux");

    let rx = consumer.bind(1, 1).await.expect("bind").rx;
    let tx = producer
        .connect(consumer_messenger.instance_id().worker_id(), 1, 1, None)
        .await
        .expect("connect")
        .tx;

    let snapshot = || MetricSnapshot::from_registry(&consumer_reg);
    let waits = || {
        snapshot().histogram_count(
            "velo_messenger_ordered_lane_wait_seconds",
            &[("handler", LaneIndex::ZERO.handler_name())],
        )
    };
    let records = || {
        snapshot().histogram_sum(
            "velo_streaming_mux_records_per_batch",
            &[("direction", "received")],
        )
    };

    // `connect` flushes its OpenSlot eagerly, so one batch has already crossed.
    // Wait on that batch's *record* count rather than its lane observation: the
    // receive path stamps the records inside the handler, after the lane wait
    // for the same batch, so `records() >= 1` is the only one of the two that
    // proves no batch is still in flight when the baseline is taken.
    eventually(|| records() >= 1.0).await;
    let waits_before = waits();
    let records_before = records();
    assert_eq!(
        waits_before, 1,
        "the OpenSlot batch must have been observed on the ordered lane — it is \
         not, while the `_` prefix of `_stream_batch` keeps it off the allowlist"
    );

    for n in 0..RECORDS {
        tx.send_async(item(n)).await.expect("send item");
    }
    producer.flush_batches();
    for n in 0..RECORDS {
        assert_eq!(recv(&rx).await, item(n), "record {n} out of order");
    }

    assert_eq!(
        waits() - waits_before,
        1,
        "one flush is one batch is one lane observation"
    );
    assert_eq!(
        records() - records_before,
        f64::from(RECORDS),
        "the batch that cost one lane observation carried every record"
    );
    assert!(
        snapshot().gauge(
            "velo_messenger_ordered_lanes",
            &[("handler", LaneIndex::ZERO.handler_name())]
        ) >= 1.0,
        "the sending peer's lane must be live while its stream is"
    );
}

// ---------------------------------------------------------------------------
// Opening a slot into a congested peer
// ---------------------------------------------------------------------------

/// How long a `connect` may take before it counts as having waited.
///
/// Far longer than an open costs when it does not wait, and far shorter than
/// the peer here ever un-parks — which is never. Nothing in between is a
/// judgement call this test has to make.
const ACK_PATIENCE: Duration = Duration::from_secs(2);

/// A stream may open while the peer's send channel is full.
///
/// The measured shape: at the published concurrency every mocker process sits
/// with its per-connection channel full, and a worker cannot start generating
/// until its stream is open. Today the ack waits for the `OpenSlot`'s own
/// admission, so opening a stream costs a place in exactly the queue that is
/// full — the wait is not the network, it is the batch already in front of it.
/// The `OpenSlot` still goes to the transport before the ack; what stops is
/// waiting for the transport to take it.
#[tokio::test(flavor = "multi_thread")]
async fn connect_returns_while_the_data_channel_is_full() {
    let stalled = stalled_producer(MuxConfig {
        async_open_ack: true,
        ..test_config()
    })
    .await;

    // The first open takes the gate's one free place, so it is admitted and
    // says nothing about the property. It is how the channel gets full.
    //
    // Its inlet is held for the rest of the test on purpose: dropping it is the
    // producer going away, which queues a `CloseSlot{PeerGone}` and parks the
    // batcher on *that* write instead — a stall that has nothing to do with the
    // open being measured.
    let _first_inlet = stalled
        .connect(1, RECV_TIMEOUT)
        .await
        .expect("the first open is admitted immediately");
    eventually(|| stalled.wire.is_full()).await;

    // The second one's `OpenSlot` parks behind it.
    assert!(
        stalled.connect(2, ACK_PATIENCE).await.is_some(),
        "connect must return while the peer's send channel is full"
    );
}

/// With the gate off, `connect` waits for the admission exactly as it always
/// did.
///
/// This is what makes the bound above mean something. A fixture whose channel
/// never actually filled would let the fast return pass for the wrong reason;
/// here the same fixture, the same peer and the same full channel do not answer
/// at all.
#[tokio::test(flavor = "multi_thread")]
async fn gate_off_reproduces_the_awaited_ack() {
    let stalled = stalled_producer(test_config()).await;
    assert!(
        !MuxConfig::default().async_open_ack,
        "the awaited ack is the default"
    );

    let _first_inlet = stalled
        .connect(1, RECV_TIMEOUT)
        .await
        .expect("the first open is admitted immediately");
    eventually(|| stalled.wire.is_full()).await;

    assert!(
        stalled.connect(2, ACK_PATIENCE).await.is_none(),
        "the default must keep waiting for the OpenSlot's own admission"
    );
}

// ---------------------------------------------------------------------------
// The doorbell's per-peer floor
// ---------------------------------------------------------------------------

/// The scheduling half of the floor, taken away from the runtime.
///
/// `mux_credit.rs` observes the rate over a real pair of nodes, which is the
/// claim that matters and also the slower, noisier way to find out that a
/// boundary case is wrong. These pin the boundary itself: what `admit` does on
/// each side of the floor, that a deferred peer is handed back exactly once,
/// and that the re-check inside `due` cannot spin.
mod drain_visit_floor {
    use super::super::PeerLane;
    use super::super::sweep::DrainVisits;
    use super::super::test_support::lane0;
    use std::time::Duration;
    use tokio::time::Instant;
    use velo_ext::WorkerId;

    const FLOOR: Duration = Duration::from_millis(2);

    fn peer(id: u64) -> PeerLane {
        lane0(WorkerId::from_u64(id))
    }

    #[test]
    fn a_first_wake_is_walked_immediately() {
        let mut visits = DrainVisits::new(FLOOR);
        let now = Instant::now();
        assert_eq!(
            visits.admit(peer(1), now),
            Some(peer(1)),
            "a peer with no visit behind it has nothing to wait for"
        );
        assert!(
            visits.next_due().is_none(),
            "an admitted wake is walked, not queued"
        );
    }

    #[test]
    fn a_wake_inside_the_floor_is_deferred_to_the_floor() {
        let mut visits = DrainVisits::new(FLOOR);
        let start = Instant::now();
        assert_eq!(visits.admit(peer(1), start), Some(peer(1)));

        assert_eq!(
            visits.admit(peer(1), start + FLOOR / 2),
            None,
            "the floor has not elapsed, so this wake must not walk"
        );
        assert_eq!(
            visits.next_due(),
            Some(start + FLOOR),
            "the deferred visit is due one floor after the last walk, not one floor from now — \
             the second form would let a stream of wakes push it out indefinitely"
        );
    }

    #[test]
    fn a_wake_past_the_floor_is_walked_immediately() {
        let mut visits = DrainVisits::new(FLOOR);
        let start = Instant::now();
        assert_eq!(visits.admit(peer(1), start), Some(peer(1)));
        assert_eq!(
            visits.admit(peer(1), start + FLOOR),
            Some(peer(1)),
            "exactly one floor later is late enough: the ceiling is one visit per floor"
        );
    }

    #[test]
    fn a_deferred_peer_comes_back_once_when_due() {
        let mut visits = DrainVisits::new(FLOOR);
        let start = Instant::now();
        assert_eq!(visits.admit(peer(1), start), Some(peer(1)));
        assert_eq!(visits.admit(peer(1), start + FLOOR / 2), None);

        assert!(
            visits.due(start + FLOOR / 2).is_empty(),
            "nothing is due before the floor elapses"
        );
        assert_eq!(
            visits.due(start + FLOOR),
            vec![peer(1)],
            "the deferred visit comes back exactly once"
        );
        assert!(
            visits.next_due().is_none(),
            "and is not left in the queue behind it"
        );
    }

    /// A wake landing while a walk is already queued coalesces into it.
    ///
    /// The queued walk is the authoritative next one, so `admit` refuses to
    /// walk a scheduled peer even once the floor has elapsed. Racing it instead
    /// is what leaves the queued entry behind as residue, and residue is what
    /// the ratchet below is made of.
    #[test]
    fn a_wake_while_a_walk_is_queued_coalesces_into_it() {
        let mut visits = DrainVisits::new(FLOOR);
        let start = Instant::now();
        assert_eq!(visits.admit(peer(1), start), Some(peer(1)));
        assert_eq!(visits.admit(peer(1), start + FLOOR / 2), None);

        assert_eq!(
            visits.admit(peer(1), start + FLOOR),
            None,
            "the queued walk answers this wake; walking it here would strand that entry"
        );
        assert_eq!(visits.queued(), 1, "and buys no second entry");
        assert_eq!(
            visits.due(start + FLOOR),
            vec![peer(1)],
            "the queued walk is what serves both wakes"
        );
        assert_eq!(visits.queued(), 0);
    }

    /// Two wakes inside one floor queue one walk, and leave nothing behind.
    ///
    /// This is the ratchet in miniature. The periodic tick calls `sweep_peer` on
    /// every peer, including one already sitting in the deferred queue, and that
    /// clears its wake; the consumer's next drain re-arms and posts a second
    /// wake inside the same floor. If that wake queues an entry of its own, the
    /// pair falls due together, one walk is taken and the other entry is put
    /// back — permanent residue, one entry per tick, with the sweep task's queue
    /// work growing with it.
    #[test]
    fn a_peer_wakened_twice_inside_the_floor_is_queued_once() {
        let mut visits = DrainVisits::new(FLOOR);
        let start = Instant::now();
        assert_eq!(visits.admit(peer(1), start), Some(peer(1)));
        assert_eq!(visits.admit(peer(1), start + FLOOR / 4), None);
        assert_eq!(visits.admit(peer(1), start + FLOOR / 2), None);
        assert_eq!(
            visits.queued(),
            1,
            "one peer, one queued walk — the second wake has nothing to add to it"
        );

        assert_eq!(
            visits.due(start + FLOOR),
            vec![peer(1)],
            "one walk serves both wakes"
        );
        assert_eq!(
            visits.queued(),
            0,
            "and the queue is empty behind it: nothing was put back"
        );
        assert_eq!(visits.next_due(), None);
    }

    /// The ratchet, run forward.
    ///
    /// Each round is one periodic tick clearing an armed-deferred peer's flag
    /// and the drain that follows it, then the walk falling due. Before the
    /// bound, every round left one more entry in the queue and it never came
    /// back down — CPU in the sweep task before memory anywhere.
    #[test]
    fn rounds_of_tick_cleared_wakes_do_not_grow_the_queue() {
        const ROUNDS: usize = 64;

        let mut visits = DrainVisits::new(FLOOR);
        let mut now = Instant::now();
        assert_eq!(visits.admit(peer(1), now), Some(peer(1)));

        for round in 0..ROUNDS {
            // The drain that re-armed after the walk, and the one that re-armed
            // after a tick cleared the flag underneath the queued walk.
            assert_eq!(visits.admit(peer(1), now + FLOOR / 4), None);
            assert_eq!(visits.admit(peer(1), now + FLOOR / 2), None);
            assert!(
                visits.queued() <= 1,
                "round {round}: the queue holds {} entries for one peer",
                visits.queued()
            );

            now += FLOOR;
            assert_eq!(visits.due(now), vec![peer(1)], "round {round}");
        }
        assert_eq!(
            visits.queued(),
            0,
            "after the last walk the queue is empty, not {ROUNDS} entries deep"
        );
    }

    /// The prune must not orphan a queued walk.
    ///
    /// `forget_stale` drops per-peer state whose last walk is older than the
    /// floor, which is exactly the state that says "this peer already has a walk
    /// queued". Dropping it lets the next wake walk immediately and queue a
    /// second entry behind the one still sitting there — the same residue by
    /// another route.
    #[test]
    fn a_queued_walk_survives_the_periodic_prune() {
        let mut visits = DrainVisits::new(FLOOR);
        let start = Instant::now();
        assert_eq!(visits.admit(peer(1), start), Some(peer(1)));
        assert_eq!(visits.admit(peer(1), start + FLOOR / 2), None);

        // The tick's prune runs while the deferred walk is still queued, at a
        // point where the peer's last walk is already a floor old.
        visits.forget_stale(start + FLOOR);

        assert_eq!(
            visits.admit(peer(1), start + FLOOR),
            None,
            "the queued walk is still the authoritative next one"
        );
        assert_eq!(
            visits.queued(),
            1,
            "the prune must not have let a second entry in behind the queued one"
        );
        assert_eq!(visits.due(start + FLOOR), vec![peer(1)]);
        assert_eq!(visits.queued(), 0);
    }

    /// An absurd floor is clamped rather than left to overflow the deadline.
    ///
    /// `drain_visit_floor` is an operator-set `Duration` and the deferral
    /// deadline is `last + floor`, which panics the sweep task on overflow.
    /// A floor of hours already means "the doorbell is off"; every larger value
    /// means the same thing, so clamping loses nothing and keeps the arithmetic
    /// total.
    #[test]
    fn an_absurd_floor_is_clamped_rather_than_overflowing_the_deadline() {
        let mut visits = DrainVisits::new(Duration::MAX);
        let start = Instant::now();
        assert_eq!(visits.admit(peer(1), start), Some(peer(1)));
        assert_eq!(
            visits.admit(peer(1), start),
            None,
            "still inside the floor, so still deferred — and computing when to \
             is what would have panicked"
        );
        assert_eq!(visits.queued(), 1);
    }

    #[test]
    fn peers_are_independent() {
        let mut visits = DrainVisits::new(FLOOR);
        let start = Instant::now();
        assert_eq!(visits.admit(peer(1), start), Some(peer(1)));
        assert_eq!(visits.admit(peer(2), start), Some(peer(2)));
        // Naming the primary keeps its visit floor separate from the default route.
        let named = peer(1).on(velo_ext::TransportOrigin::new(0));
        assert_eq!(visits.admit(named, start), Some(named));
        assert_eq!(visits.admit(named, start), None);
    }

    /// The map holds the peers currently draining, not every peer ever seen.
    #[test]
    fn stale_stamps_are_forgotten_and_change_no_decision() {
        let mut visits = DrainVisits::new(FLOOR);
        let start = Instant::now();
        assert_eq!(visits.admit(peer(1), start), Some(peer(1)));
        assert_eq!(visits.admit(peer(2), start + FLOOR), Some(peer(2)));

        visits.forget_stale(start + FLOOR);
        assert_eq!(
            visits.admit(peer(1), start + FLOOR),
            Some(peer(1)),
            "the forgotten stamp was already past the floor, so the answer is unchanged"
        );
        assert_eq!(
            visits.admit(peer(2), start + FLOOR),
            None,
            "a stamp still inside the floor is kept"
        );
    }
}

// ---------------------------------------------------------------------------
// Zero-RTT pre-binds
// ---------------------------------------------------------------------------

/// One node that can pre-bind: a messenger, the mux installed on it, and an
/// anchor manager that knows about both.
///
/// `prebind_anchor` needs all three at once — the mux for the bind, the manager
/// for the registry entry the `PreBind` lives in — so every test below would
/// otherwise open with the same twelve lines.
struct PrebindingNode {
    messenger: Arc<Messenger>,
    mux: Arc<MessengerMuxTransport>,
    manager: AnchorManager,
}

async fn prebinding_node(
    config: MuxConfig,
    unattached_timeout: Option<Duration>,
) -> PrebindingNode {
    prebinding_node_with_window(
        config,
        unattached_timeout,
        crate::streaming::ReservationConfig::default().prebind_timeout,
    )
    .await
}

/// [`prebinding_node`] with the mux's accept window set.
async fn prebinding_node_with_window(
    config: MuxConfig,
    unattached_timeout: Option<Duration>,
    accept_window: Duration,
) -> PrebindingNode {
    let messenger = crate::messenger::MessengerParts::new()
        .add_transport(tcp_transport())
        .build()
        .await
        .expect("messenger");
    let mux = MessengerMuxTransport::new(Arc::clone(&messenger), config, None, accept_window)
        .expect("mux");
    let mut builder = AnchorManagerBuilder::default()
        .worker_id(messenger.instance_id().worker_id())
        .transport(Arc::clone(&mux) as Arc<dyn crate::streaming::transport::FrameTransport>);
    if let Some(timeout) = unattached_timeout {
        builder = builder.default_unattached_timeout(timeout);
    }
    let manager = builder.build().expect("anchor manager");
    manager.install_mux(Arc::clone(&mux)).expect("install mux");
    PrebindingNode {
        messenger,
        mux,
        manager,
    }
}

async fn tcp_nodes() -> (crate::Velo, crate::Velo) {
    let node = || {
        crate::Velo::builder()
            .mux_only()
            .add_transport(tcp_transport())
            .build()
    };
    let (a, b) = tokio::try_join!(node(), node()).unwrap();
    a.register_peer(b.peer_info()).unwrap();
    b.register_peer(a.peer_info()).unwrap();
    (a, b)
}

/// Repeated stream opens can share the ticket key. Resolving that name
/// on a known peer should allocate only the sender's staging guard.
#[tokio::test]
async fn repeated_route_selection_reuses_the_transport_names() {
    use crate::test_alloc::allocations_in;
    use futures::FutureExt;

    let (a, b) = tcp_nodes().await;
    let mux = a
        .inner
        .anchor_manager
        .mux_handle()
        .unwrap()
        .upgrade()
        .unwrap();
    let route = a.transport_route("tcp").unwrap();
    let choose = || mux.choose_lane(None, None, Some(route)).unwrap();
    let (_, key) = choose();
    let name = crate::streaming::negotiation::mux_route(&key);
    let resolve = || {
        mux.sender_lane(b.instance_id().worker_id(), 0, name)
            .now_or_never()
            .unwrap()
            .unwrap()
    };
    resolve();
    let (_, bind_allocs) = allocations_in(choose);
    let ((_, guard), open_allocs) = allocations_in(resolve);
    assert_eq!((bind_allocs, open_allocs), (0, u64::from(guard.is_some())));
}

#[tokio::test]
async fn naming_the_primary_keeps_its_own_batcher_and_slot_table() {
    let (a, b) = tcp_nodes().await;
    let mut named = b.create_anchor_with_config::<u32>(AnchorConfig {
        route: Some(b.transport_route("tcp").unwrap()),
        ..Default::default()
    });
    let mut ordinary = b.create_anchor::<u32>();
    let open = async |handle| {
        let ticket = b.prebind_anchor(handle).unwrap();
        a.open_anchor_stream::<u32>(handle, ticket).await.unwrap()
    };
    let (s1, s2) = tokio::join!(open(named.handle()), open(ordinary.handle()));
    s1.send(1).await.unwrap();
    s2.send(2).await.unwrap();
    assert!(matches!(named.next().await, Some(Ok(StreamFrame::Item(1)))));
    assert!(matches!(
        ordinary.next().await,
        Some(Ok(StreamFrame::Item(2)))
    ));

    let mux = |node: &crate::Velo| {
        node.inner
            .anchor_manager
            .mux_handle()
            .unwrap()
            .upgrade()
            .unwrap()
    };
    let out = mux(&a);
    let to_b = lane0(b.instance_id().worker_id());
    assert!(out.core.batchers.contains_key(&to_b));
    assert!(
        out.core
            .batchers
            .contains_key(&to_b.on(a.transport_route("tcp").unwrap().origin))
    );
    let incoming = mux(&b);
    let from_a = lane0(a.instance_id().worker_id());
    assert_eq!(incoming.core.ingress.live_slots(from_a), 1);
    assert_eq!(
        incoming
            .core
            .ingress
            .live_slots(from_a.on(b.transport_route("tcp").unwrap().origin)),
        1
    );
}

/// A sender may already have queued the record when the peer registration
/// changes. Only its slot should fail, even if another slot shares the batcher.
#[tokio::test]
async fn losing_routed_fetch_after_queueing_ends_only_the_large_stream() {
    use bytes::Bytes;
    let (a, b) = tcp_nodes().await;
    let mux = a
        .inner
        .anchor_manager
        .mux_handle()
        .unwrap()
        .upgrade()
        .unwrap();
    let hooks = Arc::new(TestHooks::default());
    assert!(mux.core.hooks.set(hooks.clone()).is_ok());
    let open = async || {
        let anchor = b.create_anchor_with_config::<Bytes>(AnchorConfig {
            route: Some(b.transport_route("tcp").unwrap()),
            ..Default::default()
        });
        let ticket = b.prebind_anchor(anchor.handle()).unwrap();
        let sender = a
            .open_anchor_stream::<Bytes>(anchor.handle(), ticket)
            .await
            .unwrap();
        (sender, anchor)
    };
    let (large, mut first) = open().await;
    let (small, mut second) = open().await;
    // Observe delivery on both slots before holding the writer.
    large.send_bytes(b"first").await.unwrap();
    small.send_bytes(b"second").await.unwrap();
    assert!(matches!(
        first.next_bytes().await,
        Some(Ok(StreamFrame::Item(_)))
    ));
    assert!(matches!(
        second.next_bytes().await,
        Some(Ok(StreamFrame::Item(_)))
    ));
    hooks.pause();
    a.flush_batch();
    hooks.wait_until_parked().await;
    large.send_bytes(vec![7; 300 * 1024]).await.unwrap();
    a.unregister_peer(b.instance_id());
    a.register_peer(velo_ext::PeerInfo::new(
        b.instance_id(),
        b.peer_info().worker_address().clone(),
    ))
    .unwrap();
    hooks.release();
    small.send_bytes(b"still alive").await.unwrap();
    assert!(
        matches!(second.next_bytes().await, Some(Ok(StreamFrame::Item(b))) if b == "still alive")
    );
    let end = first.next_bytes().await;
    assert!(
        matches!(end, Some(Err(crate::StreamError::TransportError(ref why))) if why.contains("tcp")),
        "{end:?}"
    );
}

/// A bind nobody claimed goes back when its anchor dies, not when the accept
/// window closes.
///
/// Zero-RTT setup binds a slot at request registration, so a request that dies
/// before its first token — a client that hangs up, a prompt that is refused —
/// leaves one behind. The accept window would collect it eventually and stays
/// as the backstop, but at the rate a frontend registers requests, a whole window of
/// leaked bind, drain signal and stream watchdog per abandoned one is not a
/// reclamation policy.
///
/// The assertion runs with no `.await` between it and the drop, which is what
/// pins the claim: nothing asynchronous — no timer, no sweep, no spawned task —
/// can have run in between, so the reclamation is the drop and nothing else.
/// That is stronger than pausing the clock and advancing it a little, and it
/// avoids the trap in the weaker version: under `start_paused` an idle runtime
/// auto-advances to the next deadline, which is the configured accept window
/// this test exists to prove is not involved.
#[tokio::test(flavor = "multi_thread")]
async fn unclaimed_bind_is_reclaimed_on_anchor_death_without_the_timer() {
    let node = prebinding_node(test_config(), None).await;
    let (messenger, mux, manager) = (&node.messenger, &node.mux, &node.manager);

    let anchor = manager.create_anchor::<u32>();
    let ticket = manager
        .prebind_anchor(anchor.handle())
        .expect("a mux is installed, so a ticket is minted");
    assert!(ticket.routing_session_id > 0);
    assert_eq!(mux.pending_binds(), 1, "the pre-bind registered a bind");

    drop(anchor);

    assert_eq!(
        mux.pending_binds(),
        0,
        "the anchor died unclaimed, so its bind must be gone with it"
    );
    assert_eq!(
        mux.live_ingress_slots(lane0(messenger.instance_id().worker_id())),
        0
    );
}

/// Closing a claimed slot twice closes it once, and telling nobody is the
/// answer for a slot that is not there.
///
/// A pre-bind's drop is not the only thing that retires a slot whose consumer
/// has gone — the arrival path reaches the same verdict whenever a record
/// follows the consumer's death — so the two run in whichever order the traffic
/// decides. The second one must find nothing to do rather than close whatever
/// now holds that dense index.
#[tokio::test(flavor = "multi_thread")]
async fn close_claimed_slot_is_idempotent() {
    let pair = mux_pair(test_config()).await;

    // A slot this side never opened: nothing to close, and nothing to say.
    pair.consumer
        .close_claimed_slot(lane0(pair.producer_worker), protocol::SlotId::from_raw(0));

    let rx = pair.consumer.bind(1, 1).await.expect("bind").rx;
    let tx = pair
        .producer
        .connect(pair.consumer_worker, 1, 1, None)
        .await
        .expect("connect")
        .tx;
    tx.send_async(item(0)).await.expect("send item");
    assert_eq!(recv(&rx).await, item(0));

    let ids = pair.consumer.live_slot_ids(lane0(pair.producer_worker));
    assert_eq!(ids.len(), 1, "one stream, one receive-side slot");
    let slot = ids[0];

    pair.consumer
        .close_claimed_slot(lane0(pair.producer_worker), slot);
    assert_eq!(
        pair.consumer
            .live_ingress_slots(lane0(pair.producer_worker)),
        0,
        "the close must retire the slot here, not only tell the peer"
    );
    // The peer is told, so its producer stops rather than waiting for a record
    // it will never be asked for.
    eventually(|| tx.is_disconnected()).await;

    // Second close: same slot, already gone.
    pair.consumer
        .close_claimed_slot(lane0(pair.producer_worker), slot);
    assert_eq!(
        pair.consumer
            .live_ingress_slots(lane0(pair.producer_worker)),
        0
    );
}

/// The prompt close survives its peer's batcher retiring underneath it.
///
/// `close_claimed_slot` retires the last ingress slot for the peer -- exactly
/// what makes that peer's batcher evictable -- and only then posts the
/// `CloseSlot` the idle producer needs. The sweep can claim the batcher in
/// between, and the batcher's own last drain can precede the post. A reply
/// landing there used to be applied by nobody, and the producer never learned:
/// its later records are dropped on this side as `ClosedSlot`, with no reply.
///
/// Reproduced by hand at the seam every reply path shares, `send_replies`: the
/// handle is resolved as `close_claimed_slot` resolves it, the sweep's
/// claim-and-post runs, the batcher is held past the drain that carried
/// `retire`, and only then is the close posted. The batcher's own harness pins
/// the mechanism (`a_reply_posted_after_the_retire_drain_rides_the_final_flush`);
/// this pins the consequence, on the producer.
#[tokio::test(flavor = "multi_thread")]
async fn a_close_posted_past_the_batchers_last_drain_still_reaches_the_producer() {
    let hooks = Arc::new(TestHooks::default());
    let pair = mux_pair(test_config()).await;
    assert!(
        pair.consumer.core.hooks.set(Arc::clone(&hooks)).is_ok(),
        "installed before any batcher exists, so every one of them carries it"
    );

    let _rx = pair.bind(1, 1).await;
    let tx = pair
        .producer
        .connect(pair.consumer_worker, 1, 1, None)
        .await
        .expect("connect")
        .tx;
    eventually(|| {
        pair.consumer
            .live_ingress_slots(lane0(pair.producer_worker))
            == 1
    })
    .await;
    let slot = pair.consumer.live_slot_ids(lane0(pair.producer_worker))[0];

    // Resolved first, as `close_claimed_slot` resolves it. Nothing has been
    // drained, so no credit is owed and the batcher is idle from birth — which
    // is what makes `retire` its first wake and the barrier below a park past
    // the drain that carried it, rather than past some earlier one.
    assert!(
        !pair
            .consumer
            .core
            .batchers
            .contains_key(&lane0(pair.producer_worker)),
        "an admitted OpenSlot owes no reply, so no batcher exists yet"
    );
    let batcher = pair
        .consumer
        .core
        .batcher(lane0(pair.producer_worker))
        .unwrap();

    // The sweep's eviction, by hand, in the window after its live-slot check
    // passed: claim under the registry lock, then post.
    hooks.pause();
    let (_, evicted) = pair
        .consumer
        .core
        .batchers
        .remove_if(&lane0(pair.producer_worker), |_, handle| {
            handle.try_retire(0)
        })
        .expect("an idle batcher with no egress slots is evictable");
    evicted.retire();
    // Parked past the drain that carried `retire`, one step from exiting.
    hooks.wait_until_parked().await;

    pair.consumer.core.send_replies(
        &batcher,
        lane0(pair.producer_worker),
        &[peer_batcher::ReplyRecord::CloseSlot {
            slot,
            reason: protocol::CloseReason::UnknownSlot,
        }],
    );
    hooks.release();

    // The producer learned: its egress slot is closed and its sender sees it.
    eventually(|| tx.is_disconnected()).await;
}

/// A reply the retired batcher refuses reaches the producer through the
/// batcher that replaces it.
///
/// The other half of the test above, which parks the batcher before its last
/// read so the reply rides the final flush and `send_replies`' re-resolve loop
/// never turns. Here the batcher is left to exit: its inbox is closed by the
/// time the reply is posted, so the first `reply` is refused and the loop has
/// to resolve a fresh batcher for the peer. What is pinned is that the
/// producer learns through that one — and that the fresh batcher is what the
/// refusal produced, not the retired one handed back.
#[tokio::test(flavor = "multi_thread")]
async fn a_close_refused_by_a_retired_batcher_reaches_the_producer_through_its_replacement() {
    let pair = mux_pair(test_config()).await;

    let _rx = pair.bind(1, 1).await;
    let tx = pair
        .producer
        .connect(pair.consumer_worker, 1, 1, None)
        .await
        .expect("connect")
        .tx;
    eventually(|| {
        pair.consumer
            .live_ingress_slots(lane0(pair.producer_worker))
            == 1
    })
    .await;
    let slot = pair.consumer.live_slot_ids(lane0(pair.producer_worker))[0];

    // Resolved first, as `close_claimed_slot` resolves it, then evicted by
    // hand the way the sweep does it: claim under the registry lock, post
    // `retire`, and this time let the task run all the way out.
    let batcher = pair
        .consumer
        .core
        .batcher(lane0(pair.producer_worker))
        .unwrap();
    let (_, evicted) = pair
        .consumer
        .core
        .batchers
        .remove_if(&lane0(pair.producer_worker), |_, handle| {
            handle.try_retire(0)
        })
        .expect("an idle batcher with no egress slots is evictable");
    evicted.retire();
    eventually(|| batcher.is_closed()).await;

    pair.consumer.core.send_replies(
        &batcher,
        lane0(pair.producer_worker),
        &[peer_batcher::ReplyRecord::CloseSlot {
            slot,
            reason: protocol::CloseReason::UnknownSlot,
        }],
    );

    // The producer learned, and through a batcher the refusal resolved.
    eventually(|| tx.is_disconnected()).await;
    let replacement = pair
        .consumer
        .core
        .batchers
        .get(&lane0(pair.producer_worker))
        .expect("the refused reply resolved a fresh batcher for the peer");
    assert!(
        !Arc::ptr_eq(replacement.value(), &batcher),
        "the registered batcher is the replacement, not the retired one"
    );
}

/// A batcher recreated after eviction does not reuse the slot id of the
/// batcher it replaces, so a late grant for the old stream cannot reach the
/// new one.
///
/// A `CreditUpdate` names its slot by id alone. When a new batcher started
/// every slot index at generation 0 again, its first stream had the id of
/// the evicted batcher's first stream, and a late grant for the old stream
/// gave the new stream credit the consumer never gave it. The id check below
/// is what fails on that build. The grant is then sent by hand, after the new
/// stream opens, and the new stream must still run to its end.
#[tokio::test(flavor = "multi_thread")]
async fn a_late_grant_for_an_evicted_batchers_stream_does_not_reach_the_next_one() {
    const CREDIT: u32 = 4;
    let pair = mux_pair(MuxConfig {
        initial_credit: CREDIT,
        ..test_config()
    })
    .await;
    let at_consumer = lane0(pair.producer_worker);
    let at_producer = lane0(pair.consumer_worker);

    // The first stream runs to its end.
    let rx = pair.bind(1, 1).await;
    let tx = pair
        .producer
        .connect(pair.consumer_worker, 1, 1, None)
        .await
        .expect("connect")
        .tx;
    eventually(|| pair.consumer.live_ingress_slots(at_consumer) == 1).await;
    let old = pair.consumer.live_slot_ids(at_consumer)[0];
    tx.send_async(cached_finalized().clone())
        .await
        .expect("send terminal");
    assert_eq!(rx.recv().await, *cached_finalized());
    eventually(|| pair.consumer.live_ingress_slots(at_consumer) == 0).await;

    // The sweep's eviction, by hand, once the producer's batcher is idle.
    let mut evicted = None;
    eventually(|| {
        evicted = pair
            .producer
            .core
            .batchers
            .remove_if(&at_producer, |_, handle| handle.try_retire(0))
            .map(|(_, handle)| handle);
        evicted.is_some()
    })
    .await;
    let evicted = evicted.expect("evicted");
    evicted.retire();
    eventually(|| evicted.is_closed()).await;

    // The next stream spawns a new batcher.
    let rx = pair.bind(2, 2).await;
    let tx = pair
        .producer
        .connect(pair.consumer_worker, 2, 2, None)
        .await
        .expect("connect")
        .tx;
    eventually(|| pair.consumer.live_ingress_slots(at_consumer) == 1).await;
    let new = pair.consumer.live_slot_ids(at_consumer)[0];
    assert!(
        pair.producer
            .core
            .batchers
            .get(&at_producer)
            .is_some_and(|entry| !Arc::ptr_eq(entry.value(), &evicted)),
        "the second stream runs on a new batcher"
    );
    assert_ne!(
        new, old,
        "the new batcher reused the evicted batcher's slot id"
    );

    // The consumer's late grant for the first stream.
    let batcher = pair.consumer.core.batcher(at_consumer).unwrap();
    pair.consumer.core.send_replies(
        &batcher,
        at_consumer,
        &[peer_batcher::ReplyRecord::credit(old, CREDIT, 1)],
    );

    // Twice the window: the new stream still runs on the credit the consumer
    // gave it, and every record arrives.
    let producer = tokio::spawn(async move {
        for n in 0..2 * CREDIT {
            tx.send_async(item(n)).await.expect("send item");
        }
        tx.send_async(cached_finalized().clone())
            .await
            .expect("send terminal");
    });
    for n in 0..2 * CREDIT {
        assert_eq!(rx.recv().await, item(n), "frame {n} of the new stream");
    }
    assert_eq!(rx.recv().await, *cached_finalized());
    producer.await.expect("producer task");
    pair.assert_no_reader_stall();
}

/// A `close_claimed_slot` from a thread with no runtime still closes the slot
/// and tells the sender, through the runtime the mux was built on.
///
/// `PreBind::drop` and `AnchorEntry::drop` can run wherever a `StreamAnchor`
/// happens to be dropped. The close may have to spawn a batcher task, so it
/// used to do nothing without a runtime, on the premise that the sender would
/// learn on its next record; a parked or dead sender sends none. The rule that
/// premise protected still holds -- never retire a slot without a way to post
/// the close, or the sender is stranded with neither a proactive close nor a
/// reactive one -- but a mux built on a runtime always has that way.
///
/// Control: the sender's end retires, so the close was posted, not only taken
/// out of the table.
#[tokio::test(flavor = "multi_thread")]
async fn close_claimed_slot_off_runtime_closes_through_the_mux_runtime() {
    let pair = mux_pair(test_config()).await;

    let rx = pair.consumer.bind(1, 1).await.expect("bind").rx;
    let tx = pair
        .producer
        .connect(pair.consumer_worker, 1, 1, None)
        .await
        .expect("connect")
        .tx;
    tx.send_async(item(0)).await.expect("send item");
    assert_eq!(recv(&rx).await, item(0));

    let ids = pair.consumer.live_slot_ids(lane0(pair.producer_worker));
    assert_eq!(ids.len(), 1, "one stream, one receive-side slot");
    let slot = ids[0];

    let consumer = Arc::clone(&pair.consumer);
    let peer = lane0(pair.producer_worker);
    // A bare OS thread carries no tokio context.
    std::thread::spawn(move || consumer.close_claimed_slot(peer, slot))
        .join()
        .expect("close_claimed_slot must not panic off a runtime");

    assert_eq!(
        pair.consumer
            .live_ingress_slots(lane0(pair.producer_worker)),
        0
    );
    // The producer's inlet closes once its slot retires on the close.
    tokio::time::timeout(RECV_TIMEOUT, async {
        while !tx.is_disconnected() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the close must reach the sender");
}

/// A pre-bind refused for a key mismatch gives the anchor its unattached timer
/// back.
///
/// `prebind_anchor` cancels that timer on purpose: the timer measures "no
/// sender attached", and a pre-bound anchor has a slot bound and fed with a
/// sender on its way to it. A key mismatch takes the pre-bind away again — the
/// sender has been told the attach failed, so the `OpenSlot` that would have
/// claimed it never comes — and the anchor is plainly unattached once more.
/// Without a re-arm it is unattached with nothing left to reap it, and the
/// entry, its frame channel and its place in `velo_streaming_active_anchors`
/// outlive the request for the life of the process.
///
/// The mismatch is not a contrived shape: a worker running with
/// `MuxConfig::enabled = false` — the per-node rollback — advertises exactly
/// this, so the refusal is the rollback's own path.
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_prebind_gives_the_unattached_timer_back() {
    /// Long enough that no plausible scheduling delay lets it fire between
    /// `create_anchor` and `prebind_anchor`, short enough to wait out twice.
    const UNATTACHED: Duration = Duration::from_secs(2);

    let node = prebinding_node(test_config(), Some(UNATTACHED)).await;
    let anchor = node.manager.create_anchor::<u32>();
    let handle = anchor.handle();
    let (_, local_id) = handle.unpack();
    node.manager.prebind_anchor(handle).expect("ticket");

    let request = crate::streaming::control::AnchorAttachRequest {
        handle,
        session_id: 1,
        stream_cancel_handle: crate::streaming::control::StreamCancelHandle::pack(
            WorkerId::from_u64(7),
            1,
        ),
        supported_transport_keys: vec![velo_ext::TransportKey::new(
            crate::streaming::tcp_transport::TCP_STREAM_KEY,
        )],
        lane_key: None,
    };
    assert!(
        matches!(
            node.manager.adopt_prebind(local_id, &request),
            crate::streaming::anchor::PrebindAdoption::Refused(_)
        ),
        "a sender that cannot open the pre-bound key must be refused"
    );

    eventually(|| !node.manager.registry.contains_key(&local_id)).await;
    assert_eq!(
        node.mux.pending_binds(),
        0,
        "the refusal released the bind, and the reaped anchor left nothing behind"
    );
}

/// Adoption is the one transition from "no sender yet" to "a sender exists",
/// and the pre-bind's stream watchdog has to learn it immediately -- not only once the
/// adopting sender's own `OpenSlot` lands.
///
/// An older worker (or one whose envelope carried no ticket) can still attach
/// the ordinary way onto a slot this node already pre-bound. `adopt_prebind`
/// answers it `Ok` on the pre-bind's own terms, but the adopting sender has
/// not yet opened that slot -- nothing has claimed the pre-bind's drain --
/// which is exactly the window a sender that dies right after attaching (a
/// worker crash before its first record) sits in. If the watchdog still believes
/// no sender exists, that death is invisible to the heartbeat watchdog and
/// waits for the mux's configured accept window instead of the usual
/// `DETECTION_MULTIPLIER * heartbeat_interval`.
#[tokio::test(flavor = "multi_thread")]
async fn an_adopted_prebind_is_reaped_on_heartbeat_silence_before_its_open_slot() {
    let heartbeat = Duration::from_millis(50);
    let node = prebinding_node(test_config(), None).await;
    let anchor = node.manager.create_anchor_with_config::<u32>(AnchorConfig {
        heartbeat_interval: Some(heartbeat),
        ..Default::default()
    });
    let handle = anchor.handle();
    let (_, local_id) = handle.unpack();
    node.manager
        .prebind_anchor(handle)
        .expect("a mux is installed, so a ticket is minted");

    let request = crate::streaming::control::AnchorAttachRequest {
        handle,
        session_id: 1,
        stream_cancel_handle: crate::streaming::control::StreamCancelHandle::pack(
            WorkerId::from_u64(7),
            1,
        ),
        supported_transport_keys: vec![velo_ext::TransportKey::new(MESSENGER_MUX_KEY)],
        lane_key: None,
    };
    assert!(
        matches!(
            node.manager.adopt_prebind(local_id, &request),
            crate::streaming::anchor::PrebindAdoption::Adopted(_)
        ),
        "the pre-bind's own key is offered, so this attach adopts it"
    );

    // The adopting sender has not opened its slot yet -- nothing has claimed
    // the pre-bind's drain -- so the watchdog is still deciding purely on
    // `WatchdogContext::prebound`, which adoption must have cleared.
    eventually(|| !node.manager.registry.contains_key(&local_id)).await;

    drop(anchor);
}

/// End-to-end version of the reap-on-reclaim fix (`control::reap_unclaimed`,
/// run by the stream watchdog or the consumer), driven through the real
/// `AnchorManager` / mux stack rather than a synthetic fixture: at a heartbeat interval the watchdog alone cannot
/// beat the 60 s accept window this test sets with (`>= 20 s` -- `DETECTION_MULTIPLIER`
/// is 3, so the watchdog's earliest fire from a fresh window is `3 *
/// heartbeat`), an adopted pre-bind whose sender never delivers its
/// `OpenSlot` must still be reaped once the accept window closes, and the
/// consumer must see `SenderDropped` rather than wedge on `Poll::Pending`
/// forever.
///
/// The sibling above uses a 50 ms heartbeat, so its watchdog always wins the
/// race against the accept window and this path never runs there -- this test
/// is the one that actually exercises the accept window as the reaper.
#[tokio::test]
async fn an_adopted_prebind_with_a_slow_heartbeat_is_reaped_by_the_accept_window() {
    tokio::time::pause();
    let heartbeat = Duration::from_secs(25);
    let node = prebinding_node_with_window(test_config(), None, Duration::from_secs(60)).await;
    let mut anchor = node.manager.create_anchor_with_config::<u32>(AnchorConfig {
        heartbeat_interval: Some(heartbeat),
        ..Default::default()
    });
    let handle = anchor.handle();
    let (_, local_id) = handle.unpack();
    node.manager
        .prebind_anchor(handle)
        .expect("a mux is installed, so a ticket is minted");

    let request = crate::streaming::control::AnchorAttachRequest {
        handle,
        session_id: 1,
        stream_cancel_handle: crate::streaming::control::StreamCancelHandle::pack(
            WorkerId::from_u64(7),
            1,
        ),
        supported_transport_keys: vec![velo_ext::TransportKey::new(MESSENGER_MUX_KEY)],
        lane_key: None,
    };
    assert!(
        matches!(
            node.manager.adopt_prebind(local_id, &request),
            crate::streaming::anchor::PrebindAdoption::Adopted(_)
        ),
        "the pre-bind's own key is offered, so this attach adopts it"
    );

    // The watchdog alone would not fire until 25 s * (0 + DETECTION_MULTIPLIER)
    // = 75 s from adoption -- after the 60 s accept window set above, not before.
    // Advance well past both so whichever fires first has already run.
    tokio::time::sleep(Duration::from_secs(65)).await;

    assert!(
        !node.manager.registry.contains_key(&local_id),
        "the accept window closing an unclaimed bind must reap the entry \
         even though the watchdog has not yet reached its own threshold"
    );

    let next = tokio::time::timeout(Duration::from_millis(50), anchor.next())
        .await
        .expect("the watchdog already exited on the accept window; the consumer must not block");
    assert!(
        matches!(next, Some(Err(crate::StreamError::SenderDropped))),
        "expected SenderDropped, got {next:?}"
    );
}

/// An unclaimed pre-bind lives out its configured accept window and no longer.
///
/// The window is a deadline the credit sweep expires rather than a timer task
/// per bind, so both edges are pinned here: just short of the window the bind
/// and its anchor are still there, and one sweep interval past it both are
/// gone and the consumer sees `SenderDropped`.
#[tokio::test]
async fn an_unclaimed_prebind_closes_at_its_accept_window_and_not_before() {
    tokio::time::pause();
    let config = test_config();
    let sweep = config.credit_sweep_interval;
    let node = prebinding_node(config, None).await;
    let mut anchor = node.manager.create_anchor::<u32>();
    let handle = anchor.handle();
    let (_, local_id) = handle.unpack();
    node.manager
        .prebind_anchor(handle)
        .expect("a mux is installed, so a ticket is minted");

    tokio::time::sleep(
        crate::streaming::ReservationConfig::default().prebind_timeout - Duration::from_millis(500),
    )
    .await;
    assert!(
        node.manager.registry.contains_key(&local_id),
        "the accept window has not closed yet, so the pre-bound anchor must still be registered"
    );

    tokio::time::sleep(Duration::from_millis(500) + sweep * 2).await;
    assert!(
        !node.manager.registry.contains_key(&local_id),
        "one sweep past the window, the unclaimed bind must be expired and its anchor reaped"
    );
    let next = tokio::time::timeout(Duration::from_millis(50), anchor.next())
        .await
        .expect("the bind is closed; the consumer must not block");
    assert!(
        matches!(next, Some(Err(crate::StreamError::SenderDropped))),
        "expected SenderDropped, got {next:?}"
    );
}

/// Arming an unattached timeout on a pre-bound anchor stores it without
/// starting it.
///
/// Same reason `prebind_anchor` cancels the one already running: the anchor is
/// spoken for. Starting a reaper here would remove a stream that is about to
/// run, and under zero-RTT nothing would ever cancel it — there is no attach.
/// The duration is still stored, which is what lets a later release re-arm it.
#[tokio::test(flavor = "multi_thread")]
async fn set_timeout_on_a_pre_bound_anchor_arms_nothing() {
    const UNATTACHED: Duration = Duration::from_millis(50);

    let node = prebinding_node(test_config(), None).await;
    let anchor = node.manager.create_anchor::<u32>();
    let handle = anchor.handle();
    let (_, local_id) = handle.unpack();
    node.manager.prebind_anchor(handle).expect("ticket");

    anchor.set_timeout(Some(UNATTACHED));
    tokio::time::sleep(UNATTACHED * 6).await;

    assert!(
        node.manager.registry.contains_key(&local_id),
        "a pre-bound anchor has a slot waiting for a sender; nothing may reap it"
    );
    assert_eq!(
        node.manager
            .registry
            .get(&local_id)
            .expect("entry")
            .unattached_timeout,
        Some(UNATTACHED),
        "the duration is stored even while it is not running, so a released \
         pre-bind has something to re-arm"
    );
}

/// A pre-bound slot opens holding exactly what its ticket quoted.
///
/// The two numbers are read from different places — the ticket from
/// `NegotiatedLimits`, the slot from `MuxConfig` — and agree only because
/// `MessengerMuxTransport::new` normalises the config from the same limits. The
/// run in `mux_credit.rs` proves the sender and the buffer agree; nothing there
/// compares the ticket with what `IngressSlot::new` was actually handed, so a
/// change that gave `open_slot` its own budget source would split them
/// silently.
///
/// `slot_byte_budget: 0` is the field where they can differ: zero on the wire
/// means *use the default*, so a ticket built by copying the config field would
/// quote a zero the slot never opens at.
#[tokio::test(flavor = "multi_thread")]
async fn a_prebound_slot_opens_on_the_terms_its_ticket_quotes() {
    let config = MuxConfig {
        // Distinctive, so the assertion cannot pass on a shared default.
        initial_credit: 5,
        slot_byte_budget: 0,
        ..test_config()
    };
    let pair = mux_pair(config).await;
    let manager = AnchorManagerBuilder::default()
        .worker_id(pair.consumer_worker)
        .transport(
            Arc::clone(&pair.consumer) as Arc<dyn crate::streaming::transport::FrameTransport>
        )
        .build()
        .expect("anchor manager");
    manager
        .install_mux(Arc::clone(&pair.consumer))
        .expect("install mux");

    let anchor = manager.create_anchor::<u32>();
    let (_, local_id) = anchor.handle().unpack();
    let ticket = manager.prebind_anchor(anchor.handle()).expect("ticket");

    let tx = pair
        .producer
        .connect(
            pair.consumer_worker,
            local_id,
            ticket.routing_session_id,
            None,
        )
        .await
        .expect("connect")
        .tx;
    tx.send_async(item(0)).await.expect("send item");
    eventually(|| {
        pair.consumer
            .live_ingress_slots(lane0(pair.producer_worker))
            == 1
    })
    .await;

    let id = pair.consumer.live_slot_ids(lane0(pair.producer_worker))[0];
    let (credit, byte_budget) = pair
        .consumer
        .slot_open_terms(lane0(pair.producer_worker), id)
        .expect("the claimed slot is live");
    assert_eq!(
        ticket.initial_credit, credit,
        "the sender opens holding what the ticket quoted; the slot must have reserved the same"
    );
    assert_eq!(
        u64::from(ticket.slot_byte_budget),
        byte_budget,
        "a configured zero resolves to the default in both reads, or neither"
    );

    drop(anchor);
}

/// Finding: `open_anchor_stream` has no same-worker guard, unlike its twin
/// `attach_stream_anchor`. `prebind_anchor` only mints for a handle this node
/// owns, but says nothing about which worker ends up opening it -- so a
/// ticket that is opened on the node that minted it (a single-process
/// application, or a test) took the network path instead of failing fast or
/// taking the co-located one.
///
/// Confirmed by running it before this guard existed: `open_anchor_stream`
/// returned `Ok(sender)`, and the very first `send` on that sender failed
/// with `ChannelClosed` -- a caller cannot tell the two apart from the
/// `Ok(sender)` alone, and has already lost the item it tried to send. The
/// fix is not "take the co-located path": zero-RTT deliberately never sets
/// `attachment` for a claimed slot (see `docs/src/concepts/batched-streaming.md`),
/// so there is no existing claim representation a co-located write could
/// reuse without making `attachment` mean two different things depending on
/// where the producer happened to land. Same-worker ticket open is not
/// supported -- every zero-RTT test pairs two nodes, and the README
/// example mints on one and opens on the other -- so the fix is to fail
/// immediately with a clear error instead of a confusing deferred one.
#[tokio::test(flavor = "multi_thread")]
async fn open_anchor_stream_on_the_minting_worker_fails_fast() {
    let node = prebinding_node(test_config(), None).await;
    let anchor = node.manager.create_anchor::<u32>();
    let handle = anchor.handle();
    let ticket = node.manager.prebind_anchor(handle).expect("ticket");

    let err = tokio::time::timeout(
        Duration::from_secs(3),
        node.manager.open_anchor_stream::<u32>(handle, ticket),
    )
    .await
    .expect("must fail immediately, not hang")
    .expect_err("a ticket opened on the worker that minted it must be refused");

    assert!(
        matches!(err, crate::AttachError::TransportError(_)),
        "expected TransportError naming the misuse, got {err:?}"
    );
    assert!(
        err.to_string().contains("attach_stream_anchor"),
        "the error must point at the co-located path a same-worker sender \
         should use instead, got: {err}"
    );

    drop(anchor);
}

/// The drain wake lane never refuses a wake.
///
/// A drain that newly lists its slot is the only one that posts its peer, so
/// a refused wake leaves that listing with no visit coming: every later drain
/// of the slot finds it already listed and rides the visit that never comes,
/// and a peer whose sender is parked out of credit sends no batch to rescue
/// it. The credit then waits for the periodic walk. The lane's occupancy is
/// bounded without a capacity -- a post needs the peer's `pending` flag to go
/// from down to up, and only a visit or the tick takes it down -- so there is
/// no burst it needs to shed.
#[test]
fn the_drain_wake_lane_never_refuses_a_wake() {
    let (tx, _rx) = drain_wake_lane();
    for peer in 0..100_000u64 {
        assert!(
            tx.try_send(lane0(WorkerId::from_u64(peer))).is_ok(),
            "wake {peer} refused"
        );
    }
}

/// A consumer that never polls holds its sender to the credit window.
///
/// The mux issues credit against the `C + 1` slot buffer. A reader pump that
/// moves records out of that buffer into the anchor's own channel counts each
/// move as a drain, so the sender earns the anchor channel's 256 records of
/// credit on top of `C` while nobody is reading: `C + 1 + 256` records of one
/// stream sit in the consumer's memory, and a slow HTTP client costs that much
/// before its sender feels it. With the consumer reading the slot buffer
/// itself, a drain means the application took the record, so the window is
/// the only thing a stalled consumer can be owed.
///
/// Control: once the consumer reads, every record arrives in order.
#[tokio::test(flavor = "multi_thread")]
async fn a_consumer_that_never_polls_holds_its_sender_to_the_window() {
    const CREDIT: u32 = 8;
    const SENT: u32 = 300;
    let config = MuxConfig {
        initial_credit: CREDIT,
        ..test_config()
    };
    let pair = mux_pair(config).await;
    let manager = AnchorManagerBuilder::default()
        .worker_id(pair.consumer_worker)
        .transport(
            Arc::clone(&pair.consumer) as Arc<dyn crate::streaming::transport::FrameTransport>
        )
        .build()
        .expect("anchor manager");
    manager
        .install_mux(Arc::clone(&pair.consumer))
        .expect("install mux");

    let mut anchor = manager.create_anchor::<u32>();
    let (_, local_id) = anchor.handle().unpack();
    let ticket = manager.prebind_anchor(anchor.handle()).expect("ticket");
    let tx = pair
        .producer
        .connect(
            pair.consumer_worker,
            local_id,
            ticket.routing_session_id,
            None,
        )
        .await
        .expect("connect")
        .tx;
    let producer = tokio::spawn(async move {
        for n in 0..SENT {
            tx.send_async(item(n)).await.expect("send item");
        }
        tx
    });

    let received = || {
        pair.snapshot().histogram_sum_sum(
            "velo_streaming_mux_records_per_batch",
            &[("direction", "received")],
        )
    };
    // Let the credit loop settle: the sweep runs every millisecond here, so
    // anything the consumer side can be owed has been granted and sent by now.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let stalled = received();
    // The window, plus the slot's `OpenSlot` record riding in the same count.
    assert!(
        (f64::from(CREDIT)..=f64::from(CREDIT + 2)).contains(&stalled),
        "nobody polled the anchor, yet the consumer node accepted {stalled} records \
         against a window of {CREDIT}"
    );

    for n in 0..SENT {
        let frame = tokio::time::timeout(RECV_TIMEOUT, anchor.next())
            .await
            .expect("timed out waiting for a record")
            .expect("stream ended early")
            .expect("record decodes");
        assert!(
            matches!(frame, StreamFrame::Item(v) if v == n),
            "record {n} out of order"
        );
    }
    drop(producer.await.expect("producer"));
    pair.assert_no_reader_stall();
}

/// A consumer on the watchdog's test path, with a mux installed.
///
/// With `adopt`, an attach adopts the pre-bind before the sender opens its
/// slot, which consumes the `PreBind`: the stream then has no `PreBind` to
/// close its slot when it ends, exactly like an ordinary attach.
///
/// The sender has not connected yet. Also returns the session id it connects
/// with, and the bind's drain signal.
async fn watched_anchor_unconnected<T: serde::de::DeserializeOwned>(
    config: MuxConfig,
    heartbeat: Duration,
    adopt: bool,
) -> (
    Pair,
    AnchorManager,
    crate::streaming::anchor::StreamAnchor<T>,
    u64,
    u64,
    Arc<ingress::DrainSignal>,
) {
    let pair = mux_pair(config).await;
    let manager = AnchorManagerBuilder::default()
        .worker_id(pair.consumer_worker)
        .transport(
            Arc::clone(&pair.consumer) as Arc<dyn crate::streaming::transport::FrameTransport>
        )
        .build()
        .expect("anchor manager");
    manager
        .install_mux(Arc::clone(&pair.consumer))
        .expect("install mux");
    let anchor = manager.create_anchor_with_config::<T>(AnchorConfig {
        heartbeat_interval: Some(heartbeat),
        ..Default::default()
    });
    let (_, local_id) = anchor.handle().unpack();
    let ticket = manager.prebind_anchor(anchor.handle()).expect("ticket");
    // Taken before the adopt: until then the bind is pre-bound and unclaimed,
    // so its watchdog cannot fire and remove the entry.
    let drain = manager
        .registry
        .get(&local_id)
        .and_then(|entry| entry.feed.current())
        .map(|feed| Arc::clone(&feed.drain))
        .expect("the pre-bind installs a feed");
    if adopt {
        let request = crate::streaming::control::AnchorAttachRequest {
            handle: anchor.handle(),
            session_id: 1,
            stream_cancel_handle: crate::streaming::control::StreamCancelHandle::pack(
                pair.producer_worker,
                1,
            ),
            supported_transport_keys: vec![velo_ext::TransportKey::new(MESSENGER_MUX_KEY)],
            lane_key: None,
        };
        assert!(
            matches!(
                manager.adopt_prebind(local_id, &request),
                crate::streaming::anchor::PrebindAdoption::Adopted(_)
            ),
            "the pre-bind's own key is offered, so this attach adopts it"
        );
    }
    (
        pair,
        manager,
        anchor,
        local_id,
        ticket.routing_session_id,
        drain,
    )
}

/// [`watched_anchor_unconnected`], with the sender connected.
async fn watched_anchor<T: serde::de::DeserializeOwned>(
    config: MuxConfig,
    heartbeat: Duration,
    adopt: bool,
) -> (
    Pair,
    AnchorManager,
    crate::streaming::anchor::StreamAnchor<T>,
    u64,
    flume::Sender<Vec<u8>>,
) {
    let (pair, manager, anchor, local_id, session_id, _) =
        watched_anchor_unconnected::<T>(config, heartbeat, adopt).await;
    let tx = pair
        .producer
        .connect(pair.consumer_worker, local_id, session_id, None)
        .await
        .expect("connect")
        .tx;
    (pair, manager, anchor, local_id, tx)
}

/// The watchdog does not blame a sender for silence its consumer caused.
///
/// Heartbeats spend data credit, so a sender whose consumer stopped reading
/// runs out of credit and then cannot send the heartbeats that prove it is
/// alive. That silence is the consumer's, so the watchdog leaves a sender
/// that holds no credit alone, however long it stays quiet. The records are
/// all still there when the consumer comes back.
///
/// Control: once credit goes back to the sender, the same silence is the
/// sender's, and the watchdog reaps the anchor.
///
/// No credit goes back until the test returns it. The test used to read the
/// window with credit flowing back on a 1 ms sweep, so the first reads made
/// the sender "silent with credit", and on a loaded host the watchdog fired
/// three windows later, before the last read: `SenderDropped`. The sweep now
/// runs only by hand, and the peer's drain wake is raised before any read, so
/// no doorbell visit runs either (the same setup as
/// `a_busy_tick_returns_credit_no_doorbell_asked_for`). The control returns
/// the credit with one sweep.
///
/// The watchdog is held until the records are in the buffer. Between its
/// attach and its sends the sender holds credit, so a stall of three 50 ms
/// windows there let the watchdog fire, which is correct, and the test
/// failed on its own send: `SendError`. It is released before the silence,
/// so both checks run with a live watchdog.
#[tokio::test(flavor = "multi_thread")]
async fn the_watchdog_does_not_fire_while_its_sender_is_parked() {
    const CREDIT: u32 = 8;
    let heartbeat = Duration::from_millis(50);
    let config = MuxConfig {
        initial_credit: CREDIT,
        ..manual_tick_config()
    };
    let (pair, manager, mut anchor, local_id, session_id, drain) =
        watched_anchor_unconnected::<u32>(config, heartbeat, false).await;
    // The sweep task's first tick would return credit too.
    eventually(|| {
        pair.consumer
            .core
            .ticks
            .load(std::sync::atomic::Ordering::Acquire)
            > 0
    })
    .await;
    pair.consumer
        .core
        .ingress
        .pending_wake(lane0(pair.producer_worker))
        .store(true, std::sync::atomic::Ordering::Release);
    drain.hold_watchdog(true);
    let tx = pair
        .producer
        .connect(pair.consumer_worker, local_id, session_id, None)
        .await
        .expect("connect")
        .tx;
    for n in 0..CREDIT {
        tx.send_async(item(n)).await.expect("send item");
    }
    eventually(|| drain.arrivals() == u64::from(CREDIT)).await;
    drain.hold_watchdog(false);

    // Twenty windows of silence, with the whole window unread.
    tokio::time::sleep(heartbeat * 20).await;
    assert!(
        manager.registry.contains_key(&local_id),
        "the sender holds no credit, so the silence is the consumer's"
    );
    for n in 0..CREDIT {
        let frame = tokio::time::timeout(RECV_TIMEOUT, anchor.next())
            .await
            .expect("timed out waiting for a record")
            .expect("stream ended early")
            .expect("record decodes");
        assert!(matches!(frame, StreamFrame::Item(v) if v == n));
    }
    tokio::time::sleep(heartbeat * 5).await;
    assert!(
        manager.registry.contains_key(&local_id),
        "reading the window returned no credit, so the sender is still parked"
    );

    // Return the credit: the sender holds it now, and it is still silent.
    pair.consumer.core.sweep();
    eventually(|| !manager.registry.contains_key(&local_id)).await;
    drop(tx);
}

/// A silent sender that still holds credit is reaped, even with records
/// waiting unread.
///
/// A sender with credit left can heartbeat, so if nothing arrives for the
/// detection window it is gone, whether or not its consumer has read what it
/// sent. The watchdog used to treat any unread record as proof of life, so a
/// dead worker behind a slow client -- an HTTP reader that is connected but
/// behind -- kept its anchor, slot and peer batcher until the client drained.
///
/// The watchdog is held until the records are in the buffer. On a loaded host
/// the sender used to stall for three 50 ms windows between its attach and
/// its sends: the watchdog then fired before the records arrived, which is
/// correct, and the test failed on a send or on waiting to see the slot live,
/// a state the watchdog ends by itself.
#[tokio::test(flavor = "multi_thread")]
async fn a_silent_sender_with_credit_is_reaped_while_records_wait_unread() {
    let heartbeat = Duration::from_millis(50);
    let (pair, manager, anchor, local_id, session_id, drain) =
        watched_anchor_unconnected::<u32>(test_config(), heartbeat, false).await;
    drain.hold_watchdog(true);
    let tx = pair
        .producer
        .connect(pair.consumer_worker, local_id, session_id, None)
        .await
        .expect("connect")
        .tx;
    for n in 0..3 {
        tx.send_async(item(n)).await.expect("send item");
    }
    eventually(|| drain.arrivals() == 3).await;
    assert_eq!(
        pair.consumer
            .live_ingress_slots(lane0(pair.producer_worker)),
        1
    );

    // Nobody reads, and the sender sends nothing more.
    drain.hold_watchdog(false);
    eventually(|| !manager.registry.contains_key(&local_id)).await;
    // The records the dead sender left in the buffer are not delivered: the
    // consumer's next frame is the end of the stream.
    let mut anchor = anchor;
    let next = tokio::time::timeout(RECV_TIMEOUT, anchor.next())
        .await
        .expect("the reaped stream must end, not hang");
    assert!(
        matches!(next, Some(Err(crate::StreamError::SenderDropped))),
        "expected SenderDropped before any buffered record, got {next:?}"
    );
    drop((anchor, tx));
}

/// A sender starved by the slot's byte budget is not reaped.
///
/// The consumer node stops granting credit while the slot buffer holds its
/// byte budget, so a consumer that read part of a window of large records can
/// leave its sender with no credit and fewer than `C` records buffered. That
/// sender cannot heartbeat either, and the silence is still the consumer's. A
/// watchdog that looked only at the record count would reap it.
///
/// The watchdog is held until the window is read, then the test waits for it
/// to judge more windows than a firing needs. The test used to let it run
/// from the attach: a sender that stalled for three 50 ms windows before its
/// last send held credit and was silent, so it was rightly reaped, and the
/// test failed on a send or on waiting for the window to arrive.
#[tokio::test(flavor = "multi_thread")]
async fn a_sender_starved_by_the_byte_budget_is_not_reaped() {
    const CREDIT: u32 = 8;
    const RECORD: usize = 600;
    let heartbeat = Duration::from_millis(50);
    let config = MuxConfig {
        initial_credit: CREDIT,
        slot_byte_budget: 1024,
        ..test_config()
    };
    let (pair, manager, mut anchor, local_id, session_id, drain) =
        watched_anchor_unconnected::<Vec<u8>>(config, heartbeat, false).await;
    drain.hold_watchdog(true);
    let tx = pair
        .producer
        .connect(pair.consumer_worker, local_id, session_id, None)
        .await
        .expect("connect")
        .tx;
    let big =
        |n: u32| rmp_serde::to_vec(&StreamFrame::Item(vec![n as u8; RECORD])).expect("encode item");
    for n in 0..CREDIT {
        tx.send_async(big(n)).await.expect("send item");
    }
    // All of them, not just the slot: a read while the window is still
    // arriving finds the buffer under the byte budget and grants credit back,
    // and a sender that holds credit and sends nothing is rightly reaped.
    eventually(|| drain.arrivals() == u64::from(CREDIT)).await;
    // Read all but two. Two large records still hold the byte budget, so the
    // credit this read earns is withheld.
    for _ in 0..CREDIT - 2 {
        tokio::time::timeout(RECV_TIMEOUT, anchor.next())
            .await
            .expect("timed out waiting for a record")
            .expect("stream ended early")
            .expect("record decodes");
    }

    drain.hold_watchdog(false);
    let judged = drain.watchdog_windows();
    // A window is counted before it is judged, and the first one after the
    // release can only refresh what the watchdog has seen, if an arrival
    // landed after the last held window. So a firing can come at window
    // `DETECTION_MULTIPLIER + 1`; counting the window after it shows that one
    // was judged.
    eventually(|| {
        drain.watchdog_windows()
            > judged + u64::from(crate::streaming::control::DETECTION_MULTIPLIER) + 1
    })
    .await;
    assert!(
        manager.registry.contains_key(&local_id),
        "the byte budget withholds the sender's credit, so the silence is the consumer's"
    );
    drop(tx);
}

/// Retiring a mux bind's pump withdraws the feed its consumer reads.
///
/// Cancelling the pump token used to cut the data path, because the pump was
/// the path. With the consumer reading the slot buffer itself, the token only
/// stops the watchdog, so the feed has to come out too. A co-located attach
/// over a pre-bind is the case that matters: it cancels the pump and releases
/// the pre-bind, and a remote `OpenSlot` can still claim that bind in the gap
/// and deliver into it -- a `Dropped` from the release included. A consumer
/// still reading the old feed would take that as its own stream ending, under
/// a co-located sender that is writing to the anchor channel.
///
/// The consumer has read once first, so it holds the feed itself: clearing the
/// cell is not enough, the withdrawal has to reach its cached copy.
#[tokio::test(flavor = "multi_thread")]
async fn a_retired_pump_withdraws_its_feed() {
    let heartbeat = Duration::from_secs(60);
    let (_pair, manager, mut anchor, local_id, tx) =
        watched_anchor::<u32>(test_config(), heartbeat, false).await;
    // The consumer reads once, so it holds the pre-bind's feed for itself,
    // not only through the cell.
    tx.send_async(item(0)).await.expect("send item");
    let first = tokio::time::timeout(RECV_TIMEOUT, anchor.next())
        .await
        .expect("timed out waiting for the first record")
        .expect("stream ended early")
        .expect("record decodes");
    assert!(matches!(first, StreamFrame::Item(0)));

    // What a co-located attach over the pre-bind, or a detach, does to the
    // stream serving the anchor.
    let _ = manager
        .registry
        .get_mut(&local_id)
        .expect("entry")
        .retire_pump();
    // Whatever reaches the retired buffer now -- a late record, or the
    // `Dropped` a release can deliver -- belongs to the old stream.
    tx.send_async(item(99))
        .await
        .expect("send into the retired slot");
    let next = tokio::time::timeout(Duration::from_millis(300), anchor.next()).await;
    assert!(
        next.is_err(),
        "the consumer must not read the retired pre-bind's buffer, got {next:?}"
    );
    assert!(
        manager.registry.contains_key(&local_id),
        "retiring the watchdog leaves the anchor for whatever attaches next"
    );
    drop(tx);
}

/// A consumer that ends the stream on its own side closes its slot at once,
/// even while the application still holds the anchor and the sender sends
/// nothing more.
///
/// A record the consumer cannot decode ends the stream on the consumer side
/// only. If the consumer kept its feed's receiver clones, the slot would
/// accept later deliveries, the sender would fill its window and park, and a
/// parked sender sends nothing a delivery could fail on. So ending the stream
/// closes the slot through the mux and tells the sender (`SlotRelease`). The
/// pre-bind is adopted first, so no `PreBind` is left to close the slot on the
/// way out, and the sender sends only the bad record, so no later delivery
/// retires the slot either: the close has to come from the consumer.
#[tokio::test(flavor = "multi_thread")]
async fn an_ended_consumer_releases_its_slot_while_the_anchor_is_held() {
    // Far longer than the test, so the watchdog is not what closes the slot.
    let heartbeat = Duration::from_secs(60);
    let (pair, _manager, mut anchor, _local_id, tx) =
        watched_anchor::<u32>(test_config(), heartbeat, true).await;
    // 0xc1 is the one byte MessagePack never assigns, so this cannot decode.
    tx.send_async(vec![0xc1])
        .await
        .expect("send the bad record");
    let ended = tokio::time::timeout(RECV_TIMEOUT, anchor.next())
        .await
        .expect("timed out waiting for the bad record");
    assert!(
        matches!(
            ended,
            Some(Err(crate::StreamError::DeserializationError(_)))
        ),
        "expected DeserializationError, got {ended:?}"
    );

    eventually(|| {
        pair.consumer
            .live_ingress_slots(lane0(pair.producer_worker))
            == 0
    })
    .await;
    drop((anchor, tx));
}

/// A watchdog firing closes its slot and tells the sender.
///
/// The watchdog removes the anchor, which withdraws the feed before the
/// consumer can close the slot itself, and the sender it judged dead sends
/// nothing a delivery could fail on. With no `PreBind` (adopted here, as on an
/// ordinary attach), the watchdog has to close the slot, or the slot and its
/// peer batcher stay live.
///
/// After the adopt, the watchdog counts silent windows from the start, so on
/// a loaded host it can fire before the test sends anything, or before the
/// `OpenSlot` arrives. The test used to fail there on a send and on waiting to
/// see the slot live, both short-lived states. It now waits only for facts
/// that stay true: the anchor is gone, the sender has learned its stream
/// ended, and no slot is live. That holds in both orders: a firing after the
/// open closes the slot, and an `OpenSlot` that arrives after the firing is
/// refused.
#[tokio::test(flavor = "multi_thread")]
async fn a_watchdog_firing_closes_its_slot() {
    let heartbeat = Duration::from_millis(50);
    let (pair, manager, anchor, local_id, session_id, _) =
        watched_anchor_unconnected::<u32>(test_config(), heartbeat, true).await;
    let tx = pair
        .producer
        .connect(pair.consumer_worker, local_id, session_id, None)
        .await
        .expect("connect")
        .tx;
    for n in 0..3 {
        // Fails only once the watchdog has ended the stream.
        if tx.send_async(item(n)).await.is_err() {
            break;
        }
    }
    eventually(|| !manager.registry.contains_key(&local_id)).await;
    eventually(|| tx.is_disconnected()).await;
    eventually(|| {
        pair.consumer
            .live_ingress_slots(lane0(pair.producer_worker))
            == 0
    })
    .await;
    drop((anchor, tx));
}

/// Cancelling a stream closes its slot and tells the sender.
///
/// A frontend's most common mid-stream end is its client going away, which
/// drops the anchor and cancels it through its controller. The cancel removes
/// the anchor, but a slot with no `PreBind` (adopted here, as on an ordinary
/// attach) and a sender that sends nothing more would otherwise stay live, with
/// its peer batcher.
#[tokio::test(flavor = "multi_thread")]
async fn cancelling_a_stream_closes_its_slot() {
    let heartbeat = Duration::from_secs(60);
    let (pair, _manager, anchor, _local_id, tx) =
        watched_anchor::<u32>(test_config(), heartbeat, true).await;
    tx.send_async(item(0)).await.expect("send item");
    eventually(|| {
        pair.consumer
            .live_ingress_slots(lane0(pair.producer_worker))
            == 1
    })
    .await;

    anchor.controller().cancel();
    eventually(|| {
        pair.consumer
            .live_ingress_slots(lane0(pair.producer_worker))
            == 0
    })
    .await;
    drop((anchor, tx));
}

/// An anchor dropped on a thread with no runtime still closes its slot.
///
/// A drop can land anywhere the application keeps its anchor, including a
/// plain OS thread. Closing the slot may have to spawn a batcher task, so with
/// no runtime under the drop the close used to be skipped, on the premise that
/// the peer learns on its next record -- which a parked or dead sender never
/// sends. The mux enters the runtime it was built on instead.
#[tokio::test(flavor = "multi_thread")]
async fn an_anchor_dropped_off_runtime_still_closes_its_slot() {
    let heartbeat = Duration::from_secs(60);
    let (pair, _manager, anchor, _local_id, tx) =
        watched_anchor::<u32>(test_config(), heartbeat, true).await;
    tx.send_async(item(0)).await.expect("send item");
    eventually(|| {
        pair.consumer
            .live_ingress_slots(lane0(pair.producer_worker))
            == 1
    })
    .await;

    std::thread::spawn(move || drop(anchor))
        .join()
        .expect("drop on a plain thread");
    eventually(|| {
        pair.consumer
            .live_ingress_slots(lane0(pair.producer_worker))
            == 0
    })
    .await;
    drop(tx);
}

/// An ordinary end takes no ingress lock, on either attach path.
///
/// A stream that ends on its sender's terminal has its slot retired by that
/// terminal, so the close every removal posts finds nothing. Posting it anyway
/// takes the peer's ingress lock -- the lock batch processing holds -- once per
/// request. The zero-RTT path posts from two places, the anchor entry and its
/// `PreBind`, so both have to see the slot already gone.
#[tokio::test(flavor = "multi_thread")]
async fn an_ordinary_end_takes_no_ingress_lock() {
    for adopt in [false, true] {
        let heartbeat = Duration::from_secs(60);
        let (pair, manager, mut anchor, local_id, tx) =
            watched_anchor::<u32>(test_config(), heartbeat, adopt).await;
        tx.send_async(item(0)).await.expect("send item");
        tx.send_async(cached_finalized().clone())
            .await
            .expect("send the terminal");
        for expected in [StreamFrame::Item(0), StreamFrame::Finalized] {
            let frame = tokio::time::timeout(RECV_TIMEOUT, anchor.next())
                .await
                .expect("timed out waiting for a frame")
                .expect("stream ended early")
                .expect("frame decodes");
            assert_eq!(format!("{frame:?}"), format!("{expected:?}"));
        }
        assert!(!manager.registry.contains_key(&local_id));
        drop((anchor, tx));
        assert_eq!(
            pair.consumer.consumer_gone_calls(),
            0,
            "adopt={adopt}: the terminal retired the slot, so no close may take the lock"
        );
    }
}

/// A re-attach over the mux does not overtake what the previous sender sent.
///
/// A co-located sender writes into the anchor channel, and its detach queues
/// `Detached` there. A remote sender that attaches next is read from a mux
/// feed, which the consumer polls ahead of the anchor channel. If the new feed
/// were read at once, the new stream's records would overtake the old tail and
/// its `Detached`, and that late `Detached` would then clear the new stream's
/// attachment. The consumer reads what the anchor channel already holds first.
#[tokio::test(flavor = "multi_thread")]
async fn a_reattach_over_the_mux_does_not_overtake_the_detached_tail() {
    let pair = mux_pair(test_config()).await;
    let manager = AnchorManagerBuilder::default()
        .worker_id(pair.consumer_worker)
        .transport(
            Arc::clone(&pair.consumer) as Arc<dyn crate::streaming::transport::FrameTransport>
        )
        .build()
        .expect("anchor manager");
    manager
        .install_mux(Arc::clone(&pair.consumer))
        .expect("install mux");
    let mut anchor = manager.create_anchor::<u32>();
    let (_, local_id) = anchor.handle().unpack();

    let first = manager
        .attach_stream_anchor::<u32>(anchor.handle())
        .await
        .expect("co-located attach");
    first.send(0).await.expect("send");
    first.send(1).await.expect("send");
    first.detach().expect("detach");

    // The second sender attaches over the mux before the consumer has read
    // anything the first one sent.
    let ticket = manager.prebind_anchor(anchor.handle()).expect("ticket");
    let tx = pair
        .producer
        .connect(
            pair.consumer_worker,
            local_id,
            ticket.routing_session_id,
            None,
        )
        .await
        .expect("connect")
        .tx;
    tx.send_async(item(100)).await.expect("send");
    eventually(|| {
        pair.consumer
            .live_ingress_slots(lane0(pair.producer_worker))
            == 1
    })
    .await;

    let mut seen = Vec::new();
    for _ in 0..4 {
        let frame = tokio::time::timeout(RECV_TIMEOUT, anchor.next())
            .await
            .expect("timed out waiting for a frame")
            .expect("stream ended early")
            .expect("frame decodes");
        seen.push(format!("{frame:?}"));
    }
    assert_eq!(
        seen,
        ["Item(0)", "Item(1)", "Detached", "Item(100)"],
        "the old sender's tail and its Detached come before the new stream"
    );
    drop(tx);
}

/// A stale `Detached` does not tear down a pre-bind installed while it was
/// being read.
///
/// Whether a `Detached` off the anchor channel is an earlier stream's is a
/// question about the anchor as it stands, not about what the consumer cached
/// at the top of its poll: an attach or a pre-bind can land between the read
/// and the handling. Judged on the cache, the old `Detached` released the new
/// pre-bind -- its ticket already handed out -- and the new stream died
/// before it started.
#[tokio::test(flavor = "multi_thread")]
async fn a_stale_detached_spares_a_prebind_installed_mid_poll() {
    let pair = mux_pair(test_config()).await;
    let manager = Arc::new(
        AnchorManagerBuilder::default()
            .worker_id(pair.consumer_worker)
            .transport(
                Arc::clone(&pair.consumer) as Arc<dyn crate::streaming::transport::FrameTransport>
            )
            .build()
            .expect("anchor manager"),
    );
    manager
        .install_mux(Arc::clone(&pair.consumer))
        .expect("install mux");
    let mut anchor = manager.create_anchor::<u32>();
    let handle = anchor.handle();
    let (_, local_id) = handle.unpack();

    let first = manager
        .attach_stream_anchor::<u32>(handle)
        .await
        .expect("co-located attach");
    first.send(0).await.expect("send");
    first.detach().expect("detach");

    // After the second frame (the `Detached`) is read and before it is
    // handled, a new sender's pre-bind lands.
    let frames = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let hook_manager = Arc::clone(&manager);
    let hook_frames = Arc::clone(&frames);
    anchor.after_frame_hook = Some(Box::new(move || {
        if hook_frames.fetch_add(1, std::sync::atomic::Ordering::Relaxed) == 1 {
            hook_manager.prebind_anchor(handle).expect("ticket");
        }
    }));

    for expected in ["Item(0)", "Detached"] {
        let frame = tokio::time::timeout(RECV_TIMEOUT, anchor.next())
            .await
            .expect("timed out waiting for a frame")
            .expect("stream ended early")
            .expect("frame decodes");
        assert_eq!(format!("{frame:?}"), expected);
    }
    assert!(
        manager
            .registry
            .get(&local_id)
            .is_some_and(|entry| entry.prebind.is_some()),
        "the new pre-bind must survive the earlier stream's Detached"
    );
    assert_eq!(
        pair.consumer.pending_binds(),
        1,
        "and its bind must stay bound"
    );
}

/// Dropping an anchor before any sender opened its slot gives the bind back.
///
/// The bind would otherwise wait out the accept window, one per request
/// a frontend abandoned before its worker got to it.
#[tokio::test(flavor = "multi_thread")]
async fn dropping_an_anchor_before_its_sender_opens_releases_the_bind() {
    let pair = mux_pair(test_config()).await;
    let manager = AnchorManagerBuilder::default()
        .worker_id(pair.consumer_worker)
        .transport(
            Arc::clone(&pair.consumer) as Arc<dyn crate::streaming::transport::FrameTransport>
        )
        .build()
        .expect("anchor manager");
    manager
        .install_mux(Arc::clone(&pair.consumer))
        .expect("install mux");
    let anchor = manager.create_anchor::<u32>();
    let (_, local_id) = anchor.handle().unpack();
    manager.prebind_anchor(anchor.handle()).expect("ticket");
    let request = crate::streaming::control::AnchorAttachRequest {
        handle: anchor.handle(),
        session_id: 1,
        stream_cancel_handle: crate::streaming::control::StreamCancelHandle::pack(
            pair.producer_worker,
            1,
        ),
        supported_transport_keys: vec![velo_ext::TransportKey::new(MESSENGER_MUX_KEY)],
        lane_key: None,
    };
    assert!(matches!(
        manager.adopt_prebind(local_id, &request),
        crate::streaming::anchor::PrebindAdoption::Adopted(_)
    ));
    assert_eq!(pair.consumer.pending_binds(), 1);

    drop(anchor);
    eventually(|| pair.consumer.pending_binds() == 0).await;
}

/// An anchor leaving the registry takes its feed out of the cell.
///
/// The cell is where a consumer that has not read yet would find the feed, so
/// a removed entry has to clear it. This anchor never polls, so it proves the
/// cell is cleared, not that a consumer's own receiver clones are let go of;
/// that is the ended-consumer tests' job.
#[tokio::test(flavor = "multi_thread")]
async fn a_removed_anchor_withdraws_its_feed() {
    let node = prebinding_node(test_config(), None).await;
    let anchor = node.manager.create_anchor::<u32>();
    let handle = anchor.handle();
    let (_, local_id) = handle.unpack();
    node.manager.prebind_anchor(handle).expect("ticket");
    let cell = Arc::clone(&node.manager.registry.get(&local_id).expect("entry").feed);
    assert!(cell.current().is_some());

    anchor.controller().cancel();
    assert!(!node.manager.registry.contains_key(&local_id));
    assert!(
        cell.current().is_none(),
        "the removed entry must withdraw its feed"
    );
    drop(anchor);
}

/// A pre-bind pauses the unattached timer, and the entry says so: `expires`
/// is `None` while the anchor is pre-bound. See
/// `anchor::tests::a_local_attach_clears_the_unattached_deadline`.
#[tokio::test]
async fn a_prebind_clears_the_unattached_deadline() {
    tokio::time::pause();
    let node = prebinding_node(test_config(), Some(Duration::from_secs(120))).await;
    let anchor = node.manager.create_anchor::<u32>();
    let id = anchor.handle().unpack().1;
    assert!(node.manager.registry.get(&id).unwrap().expires.is_some());
    node.manager
        .prebind_anchor(anchor.handle())
        .expect("ticket");
    assert_eq!(node.manager.registry.get(&id).unwrap().expires, None);
    drop(anchor);
    node.mux.shutdown().await;
}

#[tokio::test]
async fn reservation_renewal_extends_one_deadline_without_reallocating_slots() {
    tokio::time::pause();
    let node = prebinding_node_with_window(test_config(), None, Duration::from_secs(3)).await;
    let anchor = node.manager.create_anchor::<u32>();
    let handle = anchor.handle();
    let ticket = node.manager.prebind_anchor(handle).expect("ticket");
    let reservation = crate::streaming::AnchorReservation::new(handle, Some(&ticket));
    for _ in 0..5 {
        tokio::time::sleep(Duration::from_secs(2)).await;
        node.manager.renew_reservations_local(&[reservation]);
        assert_eq!(node.mux.core.bind_deadlines.heap().len(), 1);
        assert_eq!(node.manager.active_anchor_count(), 1);
    }
    tokio::time::sleep(Duration::from_secs(4)).await;
    node.mux.core.expire_binds(tokio::time::Instant::now());
    tokio::task::yield_now().await;
    node.manager.renew_reservations_local(&[reservation]);
    assert_eq!(node.manager.active_anchor_count(), 0);
    node.mux.shutdown().await;
}

#[tokio::test]
async fn a_reservation_for_another_session_does_not_renew_the_bind() {
    tokio::time::pause();
    let node = prebinding_node_with_window(test_config(), None, Duration::from_secs(3)).await;
    let anchor = node.manager.create_anchor::<u32>();
    let handle = anchor.handle();
    let ticket = node.manager.prebind_anchor(handle).expect("ticket");
    let mut stale = ticket.clone();
    stale.routing_session_id += 1;
    tokio::time::sleep(Duration::from_secs(2)).await;
    node.manager
        .renew_reservations_local(&[crate::streaming::AnchorReservation::new(
            handle,
            Some(&stale),
        )]);
    tokio::time::sleep(Duration::from_secs(2)).await;
    node.mux.core.expire_binds(tokio::time::Instant::now());
    tokio::task::yield_now().await;
    assert_eq!(node.manager.active_anchor_count(), 0);
    node.mux.shutdown().await;
}

/// A prepared-slot lifetime keeps its full precision. Stored in whole
/// milliseconds, 1.5 ms became 1 ms, so a bind expired before the lifetime the
/// caller configured, and a renewal cadence that fit the configured lifetime
/// arrived too late.
#[tokio::test]
async fn a_sub_millisecond_reservation_lifetime_is_not_truncated() {
    tokio::time::pause();
    let node = prebinding_node_with_window(test_config(), None, Duration::from_micros(1500)).await;
    let anchor = node.manager.create_anchor::<u32>();
    node.manager
        .prebind_anchor(anchor.handle())
        .expect("ticket");
    tokio::time::advance(Duration::from_micros(1200)).await;
    node.mux.core.expire_binds(tokio::time::Instant::now());
    tokio::task::yield_now().await;
    assert_eq!(
        node.manager.active_anchor_count(),
        1,
        "1.2 ms into a 1.5 ms lifetime the bind is still live"
    );
    node.mux.shutdown().await;
}

/// A huge prepared-slot lifetime means "never" and must not panic on
/// `Instant + Duration` overflow, at bind or at renewal.
#[tokio::test]
async fn an_oversized_reservation_lifetime_does_not_panic() {
    tokio::time::pause();
    let node = prebinding_node_with_window(test_config(), None, Duration::MAX).await;
    let anchor = node.manager.create_anchor::<u32>();
    let handle = anchor.handle();
    let ticket = node.manager.prebind_anchor(handle).expect("ticket");
    node.manager
        .renew_reservations_local(&[crate::streaming::AnchorReservation::new(
            handle,
            Some(&ticket),
        )]);
    tokio::time::advance(Duration::from_secs(3600)).await;
    node.mux.core.expire_binds(tokio::time::Instant::now());
    tokio::task::yield_now().await;
    assert_eq!(node.manager.active_anchor_count(), 1);
    node.mux.shutdown().await;
}

/// A ticket reservation keeps its anchor after the pre-bind is released.
///
/// A refused adoption (or a detach) gives the pre-bind back and resumes the
/// anchor's unattached timer. The holder's request is still open and the
/// anchor still waits for a sender, so renewing with the ticket must extend
/// that timer; a no-op here let the anchor expire under a holder whose every
/// renewal returned `Ok`.
#[tokio::test]
async fn a_ticket_reservation_renews_the_anchor_after_its_prebind_is_released() {
    const UNATTACHED: Duration = Duration::from_secs(2);
    let node = prebinding_node(test_config(), Some(UNATTACHED)).await;
    let anchor = node.manager.create_anchor::<u32>();
    let handle = anchor.handle();
    let (_, local_id) = handle.unpack();
    let ticket = node.manager.prebind_anchor(handle).expect("ticket");
    let reservation = crate::streaming::AnchorReservation::new(handle, Some(&ticket));
    let request = crate::streaming::control::AnchorAttachRequest {
        handle,
        session_id: 1,
        stream_cancel_handle: crate::streaming::control::StreamCancelHandle::pack(
            WorkerId::from_u64(7),
            1,
        ),
        supported_transport_keys: vec![velo_ext::TransportKey::new(
            crate::streaming::tcp_transport::TCP_STREAM_KEY,
        )],
        lane_key: None,
    };
    assert!(matches!(
        node.manager.adopt_prebind(local_id, &request),
        crate::streaming::anchor::PrebindAdoption::Refused(_)
    ));
    tokio::time::pause();
    for _ in 0..8 {
        tokio::time::sleep(UNATTACHED / 2).await;
        node.manager.renew_reservations_local(&[reservation]);
        assert!(
            node.manager.registry.contains_key(&local_id),
            "renewal with the ticket keeps the anchor"
        );
    }
    tokio::time::sleep(UNATTACHED * 2).await;
    assert!(!node.manager.registry.contains_key(&local_id));
    drop(anchor);
    node.mux.shutdown().await;
}

/// A released bind's expiry entry leaves the queue within the recheck horizon,
/// whatever the accept window.
///
/// The queue does not remove an entry when its bind is claimed or released;
/// the sweep drops it when it comes due. Queued at the bind's own deadline, an
/// entry for a `Duration::MAX` window came due in 30 years, so every claimed
/// or released bind grew the queue for the life of the process.
#[tokio::test]
async fn a_released_bind_leaves_the_queue_within_the_recheck_horizon() {
    tokio::time::pause();
    let node = prebinding_node_with_window(test_config(), None, Duration::MAX).await;
    let released = node.manager.create_anchor::<u32>();
    node.manager
        .prebind_anchor(released.handle())
        .expect("ticket");
    let held = node.manager.create_anchor::<u32>();
    node.manager.prebind_anchor(held.handle()).expect("ticket");
    drop(released);
    eventually(|| node.mux.pending_binds() == 1).await;
    assert_eq!(node.mux.core.bind_deadlines.heap().len(), 2);

    tokio::time::advance(super::BIND_RECHECK + Duration::from_secs(1)).await;
    node.mux.core.expire_binds(tokio::time::Instant::now());
    assert_eq!(
        node.mux.core.bind_deadlines.heap().len(),
        1,
        "the released bind's entry is gone; the held one is queued again"
    );
    assert_eq!(node.mux.pending_binds(), 1, "the held bind is still open");
    drop(held);
    node.mux.shutdown().await;
}

/// The sweep sizes the queue after it requeues the binds that are still open.
///
/// It decided on the shrink first. A sweep that found thousands of held binds
/// due at once saw a nearly empty queue, gave the capacity back, and then grew
/// it again to requeue them: one shrink and one grow under the lock every bind
/// takes, each `BIND_RECHECK` for as long as the binds were held.
#[tokio::test]
async fn the_sweep_does_not_shrink_the_queue_it_is_about_to_refill() {
    const HELD: u64 = 9_000;
    tokio::time::pause();
    let node = prebinding_node_with_window(test_config(), None, Duration::MAX).await;
    let core = &node.mux.core;
    let due = tokio::time::Instant::now() + Duration::from_secs(1);
    let capacity = {
        let mut deadlines = core.bind_deadlines.heap();
        deadlines.reserve(16_384);
        for anchor in 1..=HELD {
            let (tx, _rx) = flume::bounded(1);
            core.ingress.register_bind(
                anchor,
                1,
                tx,
                Arc::new(ingress::DrainSignal::new(core.drain_tx.clone())),
                LaneReservation::uncounted(LaneIndex::ZERO),
                crate::streaming::deadline::deadline_after(Duration::MAX),
            );
            deadlines.push(std::cmp::Reverse((due, (anchor, 1))));
        }
        deadlines.capacity()
    };
    tokio::time::advance(Duration::from_secs(2)).await;
    core.expire_binds(tokio::time::Instant::now());
    let (len, after) = {
        let deadlines = core.bind_deadlines.heap();
        (deadlines.len(), deadlines.capacity())
    };
    assert_eq!(len, HELD as usize, "every held bind is queued again");
    assert_eq!(
        after, capacity,
        "the queue kept its capacity instead of shrinking and growing back"
    );
    node.mux.shutdown().await;
}

// ---------------------------------------------------------------------------
// The periodic tick's cost on an idle node
// ---------------------------------------------------------------------------

/// A sweep interval no test waits out, so the only periodic ticks are the ones
/// a test runs by hand. The sweep task's first tick is immediate, but it runs
/// when that task is first polled, which on a loaded host can be late. With
/// this interval one tick retires every idle batcher, so a test that must not
/// meet a tick it did not run waits for [`first_ticks`] first.
fn manual_tick_config() -> MuxConfig {
    MuxConfig {
        credit_sweep_interval: Duration::from_secs(3600),
        ..MuxConfig::default()
    }
}

/// Wait until each side's sweep task has run its immediate first tick, so
/// every later tick is one the test runs by hand.
async fn first_ticks(pair: &Pair) {
    for side in [&pair.consumer, &pair.producer] {
        eventually(|| side.core.ticks.load(std::sync::atomic::Ordering::Acquire) > 0).await;
    }
}

/// Heap allocations one periodic tick makes on `mux`, counted on this thread.
fn tick_allocations(mux: &MessengerMuxTransport) -> u64 {
    let mut visits = sweep::DrainVisits::new(mux.core.config.drain_visit_floor);
    let now = tokio::time::Instant::now();
    crate::test_alloc::allocations_in(|| sweep::periodic_tick(&mux.core, &mut visits, now)).1
}

/// Run one stream to its end, then tick each side until its batcher ages out:
/// the state of a node that served traffic and went idle.
async fn serve_one_stream_then_idle(pair: &Pair) {
    let rx = pair.bind(1, 1).await;
    let tx = pair
        .producer
        .connect(pair.consumer_worker, 1, 1, None)
        .await
        .expect("connect")
        .tx;
    for n in 0..8u32 {
        tx.send_async(item(n)).await.expect("send item");
    }
    tx.send_async(cached_finalized().clone())
        .await
        .expect("send terminal");
    for n in 0..8u32 {
        assert_eq!(rx.recv().await, item(n));
    }
    assert_eq!(rx.recv().await, *cached_finalized());
    drop(tx);
    eventually(|| rx.is_disconnected() && pair.live_slots() == 0.0).await;

    // Idle: the stream is gone and each side's batcher has aged out.
    for mux in [&pair.consumer, &pair.producer] {
        eventually(|| {
            mux.core.sweep();
            mux.core.batchers.is_empty()
        })
        .await;
    }
    assert!(
        !pair.consumer.core.ingress.peers().is_empty(),
        "the consumer keeps the producer's ingress table after the stream ends"
    );
}

/// Heap allocations of one periodic tick on `mux`, taken while both sides of
/// `pair` are quiet: no live slot, no batcher, and no mux task but the sweep,
/// both before and after the tick.
///
/// A retired batcher's task can still flush a control reply after the maps
/// read empty, and that reply recreates its peer's batcher. A tick that finds
/// one walks the map, which is right for a node that is not idle. So a tick
/// taken while anything is in flight is not counted, and is taken again. A
/// tick taken while quiet is returned whatever it counts.
async fn quiet_tick_allocations(pair: &Pair, mux: &MessengerMuxTransport) -> u64 {
    let quiet = || {
        pair.live_slots() == 0.0
            && [&pair.consumer, &pair.producer]
                .iter()
                .all(|side| side.core.batchers.is_empty() && side.core.tasks.len() == 1)
    };
    let deadline = tokio::time::Instant::now() + RECV_TIMEOUT;
    while tokio::time::Instant::now() < deadline {
        for side in [&pair.consumer, &pair.producer] {
            side.core.sweep();
        }
        if quiet() {
            let allocations = tick_allocations(mux);
            if quiet() {
                return allocations;
            }
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("the pair never went quiet within {RECV_TIMEOUT:?}");
}

/// An idle node's periodic tick allocates nothing, before and after traffic.
///
/// Every node ticks every `credit_sweep_interval` (200 ms by default), served
/// or not. The tick walked its two `DashMap`s (batchers and ingress tables)
/// with `iter()`, and that iterator allocates one `Arc` per shard, empty or
/// not. A map has 4 shards per CPU, rounded up to a power of two, so an idle
/// node paid 256 allocations per tick on 20 CPUs and 1,024 on 72: about 5,100
/// a second for doing nothing. A downstream allocation-count test caught it as
/// noise it could not explain.
///
/// "After traffic" is the case that matters. The ingress table of a peer is
/// never pruned, so a node that served one stream keeps a non-empty map for
/// life, and a check for an empty map alone would cover only a node that never
/// served anything.
#[tokio::test(flavor = "multi_thread")]
async fn an_idle_tick_allocates_nothing_before_and_after_traffic() {
    let cpus = std::thread::available_parallelism().map_or(1, usize::from);
    let shards = (cpus * 4).next_power_of_two();
    let pair = mux_pair(manual_tick_config()).await;

    for (side, mux) in [("consumer", &pair.consumer), ("producer", &pair.producer)] {
        assert_eq!(
            tick_allocations(mux),
            0,
            "{side} before any traffic: {cpus} CPUs, {shards} shards per map"
        );
    }

    serve_one_stream_then_idle(&pair).await;
    for (side, mux) in [("consumer", &pair.consumer), ("producer", &pair.producer)] {
        assert_eq!(
            quiet_tick_allocations(&pair, mux).await,
            0,
            "{side} idle after traffic: {cpus} CPUs, {shards} shards per map"
        );
    }
}

/// With a slot live, the periodic tick still returns its credit when no
/// doorbell rings: the case the tick is the only answer to.
///
/// The control for the idle test above: skipping the walk on an idle node must
/// not skip it on a busy one. The producer fills its window and parks, the
/// consumer drains every record with its peer's wake already up (as if a visit
/// were queued), so no doorbell visit runs and no further batch arrives to
/// reconcile on. Only the tick can hand the credit back.
#[tokio::test(flavor = "multi_thread")]
async fn a_busy_tick_returns_credit_no_doorbell_asked_for() {
    const WINDOW: u32 = 4;
    let pair = mux_pair(MuxConfig {
        initial_credit: WINDOW,
        ..manual_tick_config()
    })
    .await;
    // The sweep task's first tick is immediate, but runs whenever the task is
    // first polled. Landing after the wake below is raised, it would take the
    // wake down and let the doorbell answer the drains.
    eventually(|| {
        pair.consumer
            .core
            .ticks
            .load(std::sync::atomic::Ordering::Acquire)
            > 0
    })
    .await;
    // Raise the wake before the slot exists: every drain then finds it up and
    // posts nothing.
    pair.consumer
        .core
        .ingress
        .pending_wake(lane0(pair.producer_worker))
        .store(true, std::sync::atomic::Ordering::Release);

    let rx = pair.bind(3, 3).await;
    let tx = pair
        .producer
        .connect(pair.consumer_worker, 3, 3, None)
        .await
        .expect("connect")
        .tx;
    let producer = tokio::spawn(async move {
        for n in 0..2 * WINDOW {
            tx.send_async(item(n)).await.expect("send item");
        }
        tx
    });

    eventually(|| rx.rx.len() == WINDOW as usize).await;
    for n in 0..WINDOW {
        assert_eq!(rx.recv().await, item(n));
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        rx.rx.is_empty(),
        "credit came back without the tick: this test no longer isolates it"
    );

    pair.consumer.core.sweep();
    for n in WINDOW..2 * WINDOW {
        assert_eq!(rx.recv().await, item(n), "the tick returned no credit");
    }
    drop(producer.await.expect("producer task"));
    pair.assert_no_reader_stall();
}

/// Time one periodic tick on an idle node, before and after traffic.
///
/// `cargo test --release -p velo --all-features --lib bench_idle_tick --
/// --ignored --nocapture`. Prints one `RESULT` line per case.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "benchmark: prints ns and allocations per idle tick"]
async fn bench_idle_tick() {
    let pair = mux_pair(manual_tick_config()).await;
    report_idle_tick("fresh", &pair.consumer);
    serve_one_stream_then_idle(&pair).await;
    report_idle_tick("after_traffic", &pair.consumer);
}

fn report_idle_tick(case: &str, mux: &MessengerMuxTransport) {
    const TICKS: u32 = 100_000;
    let cpus = std::thread::available_parallelism().map_or(1, usize::from);
    let shards = (cpus * 4).next_power_of_two();
    let mut visits = sweep::DrainVisits::new(mux.core.config.drain_visit_floor);
    let now = tokio::time::Instant::now();
    for _ in 0..TICKS / 10 {
        sweep::periodic_tick(&mux.core, &mut visits, now);
    }
    let start = std::time::Instant::now();
    let ((), allocations) = crate::test_alloc::allocations_in(|| {
        for _ in 0..TICKS {
            sweep::periodic_tick(&mux.core, &mut visits, now);
        }
    });
    let elapsed = start.elapsed();
    println!(
        "RESULT,idle_tick,{case},cpus={cpus},shards={shards},ns_per_tick={:.1},allocs_per_tick={:.2}",
        elapsed.as_nanos() as f64 / f64::from(TICKS),
        allocations as f64 / f64::from(TICKS),
    );
}

/// A retired batcher can still flush a control reply after the idle fixture
/// returns, and that reply recreates its peer's batcher. The idle count must
/// wait that out rather than count a tick that walks the new batcher.
///
/// The test waits for each sweep task's first tick before it starts. That
/// tick is immediate, but it runs when the task is first polled. On a loaded
/// host the producer's first tick ran after `hooks.release()` (2 of 360 runs,
/// 8 copies and 4 busy loops on one CPU). The late reply arrived and created
/// a new producer batcher, which refused its grant because that stream had
/// ended. Then the late tick retired that batcher before the test could see
/// it: one tick retires an idle batcher under `manual_tick_config`. The reply
/// was not lost; the test waited for a batcher that had come and gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_late_reply_after_the_idle_fixture_is_not_counted_as_idle() {
    let pair = mux_pair(manual_tick_config()).await;
    first_ticks(&pair).await;
    let hooks = Arc::new(TestHooks::default());
    hooks.pause();
    assert!(pair.consumer.core.hooks.set(Arc::clone(&hooks)).is_ok());

    // A partial batch can return credit before its stream's terminal arrives.
    let receiver = pair.bind(9, 9).await;
    let sender = pair
        .producer
        .connect(pair.consumer_worker, 9, 9, None)
        .await
        .expect("connect")
        .tx;
    sender.send_async(item(0)).await.expect("send item");
    assert_eq!(receiver.recv().await, item(0));
    hooks.wait_until_parked().await;
    sender
        .send_async(cached_finalized().clone())
        .await
        .expect("send terminal");
    assert_eq!(receiver.recv().await, *cached_finalized());
    drop(sender);
    eventually(|| receiver.is_disconnected() && pair.live_slots() == 0.0).await;

    serve_one_stream_then_idle(&pair).await;
    assert!(pair.consumer.core.batchers.is_empty());
    assert!(pair.producer.core.batchers.is_empty());
    hooks.release();
    eventually(|| !pair.producer.core.batchers.is_empty()).await;
    assert_eq!(
        quiet_tick_allocations(&pair, &pair.producer).await,
        0,
        "the producer, once its recreated batcher has aged out again",
    );
}
