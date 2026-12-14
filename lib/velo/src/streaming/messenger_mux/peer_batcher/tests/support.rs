// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! The harness the batcher tests are driven through, and the fixtures too large
//! to keep beside the tests that use them.

use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Duration;

use bytes::Bytes;
use dashmap::DashMap;
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

use super::super::*;
use crate::observability::VeloMetrics;
use crate::streaming::messenger_mux::LaneIndex;
use crate::streaming::messenger_mux::flow_control::SlotCredit;
use crate::streaming::messenger_mux::ingress::IngressRegistry;
use crate::streaming::messenger_mux::protocol::{
    BatchDecoder, BatchHeader, RecordBody, RecordType,
};
use crate::streaming::messenger_mux::test_support::{StallingTransport, stalling_address};
use crate::transports::tcp::TcpTransportBuilder;
use crate::{Context, Handler};

pub(super) const RECV_TIMEOUT: Duration = Duration::from_secs(5);

// ---------------------------------------------------------------------------
// Owned mirrors of the borrowed decoder types
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct OwnedRecord {
    pub(super) slot: SlotId,
    pub(super) frame_seq: u32,
    pub(super) kind: RecordType,
    pub(super) data: Vec<u8>,
    /// The delta a `CreditUpdate` carried, so a test can assert the *value* a
    /// coalescing merge produced rather than merely that one arrived.
    pub(super) credit: u32,
}

#[derive(Debug, Clone)]
pub(super) struct OwnedBatch {
    pub(super) header: BatchHeader,
    pub(super) encoded_len: usize,
    pub(super) records: Vec<OwnedRecord>,
    /// The batch as it came off the wire, for a test that hands it on to a
    /// real ingress table.
    pub(super) payload: Bytes,
}

impl OwnedBatch {
    pub(super) fn decode(payload: &Bytes) -> Self {
        let decoder = BatchDecoder::new(payload).expect("decodable batch");
        let header = decoder.header();
        let records = decoder
            .map(|record| {
                let record = record.expect("well-formed record");
                OwnedRecord {
                    slot: record.slot,
                    frame_seq: record.frame_seq,
                    kind: record.record_type(),
                    data: match record.body {
                        RecordBody::Data(body) => body.to_vec(),
                        _ => Vec::new(),
                    },
                    credit: match record.body {
                        RecordBody::CreditUpdate { delta } => delta,
                        _ => 0,
                    },
                }
            })
            .collect();
        Self {
            header,
            encoded_len: payload.len(),
            records,
            payload: payload.clone(),
        }
    }

    pub(super) fn slots(&self) -> std::collections::BTreeSet<u32> {
        self.records.iter().map(|r| r.slot.index()).collect()
    }
}

// ---------------------------------------------------------------------------
// Harness
// ---------------------------------------------------------------------------

pub(super) struct Harness {
    pub(super) handle: Arc<BatcherHandle>,
    /// The batcher's own configuration, so [`Harness::open`] can hand a slot
    /// the byte budget the batcher was built with.
    config: MuxConfig,
    pub(super) batches: flume::Receiver<Bytes>,
    pub(super) registry: prometheus::Registry,
    pub(super) cancel: CancellationToken,
    /// The task set `cancel` belongs to, for a replacement batcher.
    tasks: crate::streaming::tasks::StreamTasks,
    /// The peer registry this batcher was spawned against, so a test can put a
    /// replacement batcher for the same peer in it — the shape `on_retire`
    /// meets when a `connect()` loses the race with the sweep.
    batchers: Arc<BatcherMap>,
    pub(super) key: PeerLane,
    /// The receive side the batcher checks credit against, so a test can
    /// admit the peer slot a grant names.
    pub(super) ingress: Arc<IngressRegistry>,
    /// The key's slot generations, which a replacement batcher shares.
    generations: Arc<SlotGenerations>,
    metrics: Arc<VeloMetrics>,
    epochs: Arc<AtomicU64>,
    // Held so the messengers outlive the batcher.
    _sender: Arc<Messenger>,
    _capture: Arc<Messenger>,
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

pub(super) async fn harness(config: MuxConfig) -> Harness {
    harness_with_hooks(config, None).await
}

/// As [`harness`], with the batcher's flush windows on a clock that stands
/// still until the test moves it.
///
/// For a test that checks what happens before a window ends. On the real
/// clock a host that stalls the test for longer than the window ends it in
/// the middle of the check (see "Put every timed decision on a clock the
/// test controls" in the coding gotchas).
pub(super) async fn harness_with_clock(
    config: MuxConfig,
) -> (Harness, Arc<super::super::test_hooks::ManualClock>) {
    let clock = super::super::test_hooks::ManualClock::new();
    let hooks = super::super::test_hooks::TestHooks::with_clock(Arc::clone(&clock));
    (
        harness_with_hooks(config, Some(Arc::new(hooks))).await,
        clock,
    )
}

/// A sender messenger and a peer capturing every `_stream_batch` payload it is
/// sent.
///
/// The far end of every egress test: a real messenger pair over loopback TCP,
/// so the assertions read wire bytes rather than an accounting mirror.
pub(super) async fn capture_pair() -> (Arc<Messenger>, Arc<Messenger>, flume::Receiver<Bytes>) {
    let sender = crate::messenger::MessengerParts::new()
        .add_transport(tcp_transport())
        .build()
        .await
        .expect("sender messenger");
    let capture = crate::messenger::MessengerParts::new()
        .add_transport(tcp_transport())
        .build()
        .await
        .expect("capture messenger");
    sender
        .register_peer(capture.peer_info())
        .expect("register capture");
    capture
        .register_peer(sender.peer_info())
        .expect("register sender");

    let (batch_tx, batches) = flume::unbounded::<Bytes>();
    let handler = Handler::am_handler_async(LaneIndex::ZERO.handler_name(), move |ctx: Context| {
        let batch_tx = batch_tx.clone();
        async move {
            let _ = batch_tx.send(ctx.payload);
            Ok(())
        }
    })
    // Same dispatch mode the mux uses, so captured order is arrival order.
    .ordered()
    .build();
    capture
        .register_streaming_handler(handler)
        .expect("register capture handler");

    // Let the TCP connections settle so the first send takes the direct path.
    tokio::time::sleep(Duration::from_millis(200)).await;
    (sender, capture, batches)
}

/// As [`harness`], with a barrier installed in the batcher's run loop.
pub(super) async fn harness_with_hooks(
    config: MuxConfig,
    hooks: Option<Arc<super::super::test_hooks::TestHooks>>,
) -> Harness {
    let (sender, capture, batches) = capture_pair().await;

    let registry = prometheus::Registry::new();
    let metrics = Arc::new(VeloMetrics::register(&registry).expect("register metrics"));
    // The batcher's cancel is its task set's token, as `MuxCore::batcher`
    // wires it, so a cancel here also reaches the task wrapper.
    let tasks = crate::streaming::tasks::StreamTasks::default();
    let cancel = tasks.cancellation_token();
    let key = PeerLane::new(capture.instance_id().worker_id(), LaneIndex::ZERO);
    let batchers: Arc<BatcherMap> = Arc::new(DashMap::new());
    let epochs = Arc::new(AtomicU64::new(1));
    let ingress = Arc::<IngressRegistry>::default();
    let generations = Arc::<SlotGenerations>::default();
    let handle = spawn(
        key,
        BatcherContext {
            tasks: tasks.clone(),
            messenger: Arc::clone(&sender),
            config: config.clone(),
            metrics: Some(metrics.bind_mux()),
            epochs: Arc::clone(&epochs),
            batchers: Arc::clone(&batchers),
            ingress: Arc::clone(&ingress),
            generations: Arc::clone(&generations),
            hooks,
        },
    );

    Harness {
        handle,
        config,
        batches,
        registry,
        cancel,
        tasks,
        batchers,
        key,
        ingress,
        generations,
        metrics,
        epochs,
        _sender: sender,
        _capture: capture,
    }
}

impl Harness {
    /// Open a slot and return its producer-side inlet plus the id the batcher
    /// allocated, read back off the `OpenSlot` record it eagerly flushed.
    pub(super) async fn open(
        &self,
        anchor_id: u64,
        session_id: u64,
    ) -> (flume::Sender<Vec<u8>>, SlotId) {
        let (inlet, (slot, _)) = self.open_with_header(anchor_id, session_id).await;
        (inlet, slot)
    }

    /// As [`Self::open`], but also yields the header of the eager `OpenSlot`
    /// batch, which is where the epoch and batch sequence are observable.
    pub(super) async fn open_with_header(
        &self,
        anchor_id: u64,
        session_id: u64,
    ) -> (flume::Sender<Vec<u8>>, (SlotId, BatchHeader)) {
        // Deep enough that a test can queue more than one batch's worth on a
        // parked slot before granting credit.
        self.open_with_inlet(anchor_id, session_id, 512).await
    }

    /// As [`Self::open`], but with the slot already holding `credit`.
    ///
    /// The starved open below is what most of these tests want, because they
    /// are about withholding. The flush-policy tests are the opposite case:
    /// they need records to reach the *staged batch*, and a slot with no credit
    /// never gets one there — every record goes to the withheld queue instead
    /// and the test would assert on a batch that was never going to exist.
    pub(super) async fn open_credited(
        &self,
        anchor_id: u64,
        session_id: u64,
        credit: u32,
    ) -> (flume::Sender<Vec<u8>>, SlotId) {
        let (inlet, batch) = self
            .open_credited_batch(anchor_id, session_id, credit)
            .await;
        (inlet, batch.records[0].slot)
    }

    /// As [`Self::open_credited`], returning the `OpenSlot` batch itself.
    pub(super) async fn open_credited_batch(
        &self,
        anchor_id: u64,
        session_id: u64,
        credit: u32,
    ) -> (flume::Sender<Vec<u8>>, OwnedBatch) {
        self.open_inner(anchor_id, session_id, 512, SlotCredit::new(credit), None)
            .await
    }

    /// As [`Self::open_credited`], with the slot holding a producer's
    /// lifecycle, as the attach path opens one. The returned flag is the
    /// producer's side of it, where the stream's retirement shows.
    pub(super) async fn open_watched(
        &self,
        anchor_id: u64,
        session_id: u64,
        credit: u32,
    ) -> (
        flume::Sender<Vec<u8>>,
        SlotId,
        crate::streaming::control::SenderClosed,
    ) {
        let (lifecycle, closed) = watched_lifecycle();
        let (inlet, batch) = self
            .open_inner(
                anchor_id,
                session_id,
                512,
                SlotCredit::new(credit),
                Some(lifecycle),
            )
            .await;
        (inlet, batch.records[0].slot, closed)
    }

    /// As [`Self::open_with_header`], with a caller-chosen inlet depth — the
    /// knob that decides how soon a producer meets a full channel.
    pub(super) async fn open_with_inlet(
        &self,
        anchor_id: u64,
        session_id: u64,
        depth: usize,
    ) -> (flume::Sender<Vec<u8>>, (SlotId, BatchHeader)) {
        let (inlet, batch) = self
            .open_inner(anchor_id, session_id, depth, SlotCredit::new(0), None)
            .await;
        (inlet, (batch.records[0].slot, batch.header))
    }

    async fn open_inner(
        &self,
        anchor_id: u64,
        session_id: u64,
        depth: usize,
        credit: SlotCredit,
        lifecycle: Option<crate::streaming::control::SenderEntry>,
    ) -> (flume::Sender<Vec<u8>>, OwnedBatch) {
        let (inlet_tx, inlet_rx) = flume::bounded::<Vec<u8>>(depth);
        let (ack_tx, ack_rx) = tokio::sync::oneshot::channel();
        self.handle
            .open_slot(OpenSlotRequest {
                anchor_id,
                session_id,
                inlet: inlet_rx,
                lifecycle,
                // The default is deliberately starved. On the attach path a
                // slot opens holding the window its peer advertised, but most
                // arms below are about what the batcher does once a slot has
                // none — withholding, fairness between a parked slot and a
                // flowing one, the reserved terminal — and opening at zero is
                // how a test reaches that state without first spending a
                // window. [`Harness::open_credited`] is for the tests that
                // need the other case.
                credit,
                slot_byte_budget: self.config.slot_byte_budget,
                ack: ack_tx,
            })
            .await
            .expect("queue OpenSlot");
        ack_rx
            .await
            .expect("ack delivered")
            .expect("slot allocated");

        let batch = self.next_batch().await;
        assert_eq!(batch.records.len(), 1, "OpenSlot is flushed on its own");
        assert_eq!(batch.records[0].kind, RecordType::OpenSlot);
        (inlet_tx, batch)
    }

    pub(super) async fn next_batch(&self) -> OwnedBatch {
        let payload = tokio::time::timeout(RECV_TIMEOUT, self.batches.recv_async())
            .await
            .expect("timed out waiting for a batch")
            .expect("capture channel closed");
        OwnedBatch::decode(&payload)
    }

    pub(super) fn try_next_batch(&self) -> Option<OwnedBatch> {
        self.batches.try_recv().ok().map(|p| OwnedBatch::decode(&p))
    }

    pub(super) fn grant(&self, slot: SlotId, delta: u32) {
        self.handle.grant(slot, delta);
    }

    pub(super) fn snapshot(&self) -> crate::observability::test_helpers::MetricSnapshot {
        crate::observability::test_helpers::MetricSnapshot::from_registry(&self.registry)
    }

    /// Records the batcher has pulled from inlets and parked.
    pub(super) fn withheld(&self) -> f64 {
        self.snapshot()
            .gauge("velo_streaming_mux_withheld_records", &[])
    }

    /// Wait until exactly `count` records are parked.
    ///
    /// A positive fact to wait for, unlike "no batch has arrived yet" — which
    /// is true before the batcher has run at all and so proves nothing.
    pub(super) async fn await_withheld(&self, count: usize) {
        eventually(|| (self.withheld() - count as f64).abs() < f64::EPSILON).await;
    }

    /// Records packed into a batch the writer has open but has not written.
    pub(super) fn staged(&self) -> f64 {
        self.snapshot()
            .gauge("velo_streaming_mux_staged_records", &[])
    }

    /// Wait until exactly `count` records are staged.
    ///
    /// The positive fact the manual-policy tests need. "The inlet is empty"
    /// would not do: it proves the batcher *pulled* the records, which is also
    /// true when it withheld them, and staging is the thing being asserted.
    pub(super) async fn await_staged(&self, count: usize) {
        eventually(|| (self.staged() - count as f64).abs() < f64::EPSILON).await;
    }

    /// An application flush, as `Velo::flush_batch` delivers it.
    pub(super) fn flush_batch(&self) {
        self.handle.kick_flush();
    }

    /// Put a second batcher for the same peer in the registry, as a
    /// `connect()` that lost the race with the sweep does.
    ///
    /// This is the shape `on_retire` meets on its `Occupied` arm: it stops
    /// while it still holds live slots, so its final drain can still reach
    /// `epoch_death`. The returned handle is where a reply the retiring
    /// batcher refuses has to end up.
    pub(super) fn install_replacement(&self) -> Arc<BatcherHandle> {
        let handle = spawn(
            self.key,
            BatcherContext {
                tasks: self.tasks.clone(),
                messenger: Arc::clone(&self._sender),
                config: self.config.clone(),
                metrics: Some(self.metrics.bind_mux()),
                epochs: Arc::clone(&self.epochs),
                batchers: Arc::clone(&self.batchers),
                ingress: Arc::clone(&self.ingress),
                generations: Arc::clone(&self.generations),
                hooks: None,
            },
        );
        self.batchers.insert(self.key, Arc::clone(&handle));
        handle
    }
}

impl Drop for Harness {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

/// A producer's lifecycle for a slot, and the flag the producer keeps of it.
pub(super) fn watched_lifecycle() -> (
    crate::streaming::control::SenderEntry,
    crate::streaming::control::SenderClosed,
) {
    let cancel_token = CancellationToken::new();
    let closed = crate::streaming::control::SenderClosed::default();
    let entry = crate::streaming::control::SenderEntry {
        stop_token: cancel_token.child_token(),
        cancel_token,
        closed: closed.clone(),
    };
    (entry, closed)
}

/// The stream's retirement, as `StreamSender::retired` polls it.
pub(super) fn retired(
    closed: &crate::streaming::control::SenderClosed,
) -> impl std::future::Future<Output = crate::streaming::Retirement> + '_ {
    crate::streaming::Retired::new(closed.clone())
}

pub(super) fn item(n: u32) -> Vec<u8> {
    rmp_serde::to_vec(&crate::streaming::frame::StreamFrame::Item(n)).expect("encode item")
}

/// How many of `item(0)`, `item(1)`, ... a slot withholds before its queue
/// reaches `cap` bytes and the inlet pauses. The record that reaches the cap is
/// withheld too.
pub(super) fn records_to_fill(cap: usize) -> usize {
    let mut bytes = 0;
    let mut n = 0;
    while bytes < cap {
        bytes += item(n).len();
        n += 1;
    }
    n as usize
}

/// Wait until `predicate` holds, polling the batcher's observable state.
pub(super) async fn eventually(mut predicate: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + RECV_TIMEOUT;
    while tokio::time::Instant::now() < deadline {
        if predicate() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("condition never held within {RECV_TIMEOUT:?}");
}

// ---------------------------------------------------------------------------
// A batcher whose peer never takes a second frame
// ---------------------------------------------------------------------------

/// A batcher over a [`StallingTransport`], plus the wire nobody drains.
///
/// The congested peer, made deterministic: the gate holds exactly one frame, so
/// the first send lands and every send after it parks until a test takes that
/// one out. Separate from [`Harness`] because there is no capture messenger and
/// no far end at all — the admission gate is the whole of the peer.
pub(super) struct StalledHarness {
    pub(super) handle: Arc<BatcherHandle>,
    /// The peer itself, so a test can read what was *offered* to it and what
    /// admission refused to take — the only positive facts about a parked
    /// batcher that no metric on this side can supply.
    pub(super) transport: Arc<StallingTransport>,
    /// The batcher's own configuration, so [`StalledHarness::open`] hands a slot
    /// the byte budget the batcher was built with.
    config: MuxConfig,
    /// Frames the gate has admitted. Draining one place lets the next in.
    pub(super) wire: flume::Receiver<(Bytes, Bytes)>,
    pub(super) registry: prometheus::Registry,
    pub(super) cancel: CancellationToken,
    // Held so the messenger outlives the batcher.
    _sender: Arc<Messenger>,
}

pub(super) async fn stalled_harness(config: MuxConfig) -> StalledHarness {
    stalled_harness_with_hooks(config, None).await
}

pub(super) async fn stalled_harness_with_hooks(
    config: MuxConfig,
    hooks: Option<Arc<super::super::test_hooks::TestHooks>>,
) -> StalledHarness {
    let (transport, wire) = StallingTransport::new(tokio::runtime::Handle::current());
    let sender = crate::messenger::MessengerParts::new()
        .add_transport(Arc::clone(&transport) as Arc<dyn velo_ext::Transport>)
        .build()
        .await
        .expect("sender messenger");
    // A peer id the transport accepts. Nothing ever reads the far end; the
    // gate is the only thing under test.
    let peer_instance = velo_ext::InstanceId::new_v4();
    sender
        .register_peer(velo_ext::PeerInfo::new(peer_instance, stalling_address()))
        .expect("register peer");

    let registry = prometheus::Registry::new();
    let metrics = Arc::new(VeloMetrics::register(&registry).expect("register metrics"));
    let tasks = crate::streaming::tasks::StreamTasks::default();
    let cancel = tasks.cancellation_token();
    let handle = spawn(
        PeerLane::new(peer_instance.worker_id(), LaneIndex::ZERO),
        BatcherContext {
            tasks: tasks.clone(),
            messenger: Arc::clone(&sender),
            config: config.clone(),
            metrics: Some(metrics.bind_mux()),
            epochs: Arc::new(AtomicU64::new(1)),
            batchers: Arc::new(DashMap::new()),
            ingress: Arc::default(),
            generations: Arc::default(),
            hooks,
        },
    );

    StalledHarness {
        handle,
        transport,
        config,
        wire,
        registry,
        cancel,
        _sender: sender,
    }
}

impl StalledHarness {
    /// Queue an `OpenSlot` and hand back the producer inlet and the ack channel.
    ///
    /// The ack is deliberately **not** awaited here: whether it arrives before
    /// the `OpenSlot` is admitted is the property these tests are about, so a
    /// helper that waited for it would decide the question it is used to ask.
    pub(super) async fn open(
        &self,
        anchor_id: u64,
        session_id: u64,
        credit: u32,
    ) -> (
        flume::Sender<Vec<u8>>,
        oneshot::Receiver<Result<(), OpenRejected>>,
    ) {
        self.open_with(anchor_id, session_id, credit, None).await
    }

    /// As [`Self::open`], with the slot holding a producer's lifecycle, as the
    /// attach path opens one. The returned flag is the producer's side of it,
    /// where the stream's retirement shows.
    pub(super) async fn open_watched(
        &self,
        anchor_id: u64,
        session_id: u64,
        credit: u32,
    ) -> (
        flume::Sender<Vec<u8>>,
        oneshot::Receiver<Result<(), OpenRejected>>,
        crate::streaming::control::SenderClosed,
    ) {
        let (lifecycle, closed) = watched_lifecycle();
        let (inlet, ack) = self
            .open_with(anchor_id, session_id, credit, Some(lifecycle))
            .await;
        (inlet, ack, closed)
    }

    async fn open_with(
        &self,
        anchor_id: u64,
        session_id: u64,
        credit: u32,
        lifecycle: Option<crate::streaming::control::SenderEntry>,
    ) -> (
        flume::Sender<Vec<u8>>,
        oneshot::Receiver<Result<(), OpenRejected>>,
    ) {
        // Deep enough that a producer never meets a full channel while the
        // batcher is parked on admission and therefore not draining it.
        let (inlet_tx, inlet_rx) = flume::bounded::<Vec<u8>>(512);
        let (ack_tx, ack_rx) = oneshot::channel();
        self.handle
            .open_slot(OpenSlotRequest {
                anchor_id,
                session_id,
                inlet: inlet_rx,
                lifecycle,
                credit: SlotCredit::new(credit),
                slot_byte_budget: self.config.slot_byte_budget,
                ack: ack_tx,
            })
            .await
            .expect("queue OpenSlot");
        (inlet_tx, ack_rx)
    }

    /// Take one admitted frame off the gate, freeing its place.
    pub(super) async fn next_wire_batch(&self) -> OwnedBatch {
        let (_, payload) = tokio::time::timeout(RECV_TIMEOUT, self.wire.recv_async())
            .await
            .expect("timed out waiting for an admitted frame")
            .expect("wire closed");
        OwnedBatch::decode(&payload)
    }

    /// Drop the receiver behind the gate, so a frame parked in it fails to
    /// admit instead of merely waiting.
    ///
    /// `StallingTransport`'s gate is a bounded(1) `flume` channel over `wire`;
    /// dropping this end disconnects it, and the gate's driver task resolves
    /// every queued ticket `Err(AdmissionError::ChannelClosed)` rather than
    /// leaving it parked. That is the one way this fixture can produce a real
    /// failed admission rather than an admission a test injects by calling
    /// `singleton_resolved` directly.
    pub(super) fn disconnect_wire(&mut self) {
        let (_tx, unused) = flume::bounded(0);
        drop(std::mem::replace(&mut self.wire, unused));
    }

    pub(super) fn snapshot(&self) -> crate::observability::test_helpers::MetricSnapshot {
        crate::observability::test_helpers::MetricSnapshot::from_registry(&self.registry)
    }

    /// Records packed into a batch the writer has open but has not written.
    pub(super) fn staged(&self) -> f64 {
        self.snapshot()
            .gauge("velo_streaming_mux_staged_records", &[])
    }

    /// Wait until exactly `count` records are parked — for want of credit, or
    /// behind a fence.
    ///
    /// A positive fact, unlike "nothing has reached the wire yet", which is
    /// true before the batcher has run at all and so proves nothing.
    pub(super) async fn await_withheld(&self, count: usize) {
        eventually(|| {
            let withheld = self
                .snapshot()
                .gauge("velo_streaming_mux_withheld_records", &[]);
            (withheld - count as f64).abs() < f64::EPSILON
        })
        .await;
    }
}

impl Drop for StalledHarness {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

/// A messenger without a stager can send a singleton up to its transport's
/// frame limit. Adding the mux's refusal header must not lose that record.
///
/// The record is 16 MiB over TCP. A lost record never arrives, so the wait is
/// only a guard against a hang. It used to be 2 s, and a host that stopped
/// the test process for longer failed the test with the record on its way.
#[tokio::test(flavor = "multi_thread")]
async fn a_singleton_at_the_eager_frame_limit_reaches_its_peer() {
    let harness = harness(MuxConfig::default()).await;
    let (inlet, id) = harness.open_credited(1, 1, 2).await;
    let budget = harness._sender.effective_eager_payload(
        harness._capture.instance_id(),
        crate::transports::choice::Route::Primary,
        LaneIndex::ZERO.handler_name(),
        None,
    );
    let frame_len = budget - BATCH_HEADER_LEN - record_encoded_len(0).unwrap();
    let mut item = crate::streaming::ByteItemBuilder::with_capacity(frame_len);
    item.buffer().resize(frame_len, 7);
    let frame = item.finish().expect("valid byte item").into_vec();

    let mut control = BatchEncoder::new(1, 1, LaneIndex::ZERO);
    control.push_data(id, 1, &frame).expect("control record");
    let control = control.finish().freeze();
    assert_eq!(control.len(), budget);
    harness
        ._sender
        .am_send_streaming(LaneIndex::ZERO.handler_name())
        .unwrap()
        .raw_payload(control)
        .worker(harness.key.peer)
        .send()
        .await
        .expect("the same record fits without the refusal header");
    let control = harness.next_batch().await;
    assert_eq!(control.records[0].data, frame);

    inlet.send(frame.clone()).expect("queue singleton");
    let payload = tokio::time::timeout(RECV_TIMEOUT, harness.batches.recv_async())
        .await
        .expect("a singleton that fits the eager frame limit must reach its peer")
        .expect("capture channel");
    let received = OwnedBatch::decode(&payload);
    assert_eq!(received.records[0].data, frame);
}

/// An inline singleton carries no refusal headers. Its producer uses at most
/// seven allocations after warm-up, regardless of the routing session's width.
#[tokio::test]
async fn an_inline_singleton_allocates_no_refusal_headers() {
    use futures::FutureExt;

    let (sender, capture, batches) = capture_pair().await;
    let key = PeerLane::new(capture.instance_id().worker_id(), LaneIndex::ZERO);
    let config = MuxConfig::default();
    let tasks = crate::streaming::tasks::StreamTasks::default();
    let control = Arc::new(ControlInbox::new(None));
    let (opens, _open_rx) = flume::bounded(1);
    let handle = Arc::new(BatcherHandle {
        opens,
        control: Arc::clone(&control),
        live_slots: AtomicUsize::new(1),
        idle_ticks: AtomicU32::new(0),
        retired: AtomicBool::new(false),
    });
    let mut batcher = Batcher {
        tasks: tasks.clone(),
        key,
        metrics: None,
        handle,
        epochs: Arc::new(AtomicU64::new(2)),
        batchers: Arc::default(),
        ingress: Arc::default(),
        cancel: tasks.cancellation_token(),
        control,
        gate: FlushGate::new(config.flush_policy, config.reply_linger, None),
        writer: BatchWriter::new(Arc::clone(&sender), key, config.clone(), None, 1),
        slots: EgressSlots::default(),
        streams: SelectAll::new(),
        stopping: false,
        teardown_complete: false,
        async_open_ack: false,
        staged_credit: Vec::new(),
        retire_on_flush: Vec::new(),
        hooks: None,
    };
    let (_inlet, rx) = flume::bounded(1);
    let (id, stream) = batcher
        .slots
        .allocate(rx, SlotCredit::new(32), config.slot_byte_budget)
        .expect("slot");
    batcher.streams.push(stream);
    let mut item = crate::streaming::ByteItemBuilder::with_capacity(128 * 1024);
    item.buffer().resize(128 * 1024, 7);
    let frame = item.finish().unwrap().into_vec();
    assert!(frame.len() > config.max_batch_bytes);
    assert!(
        sender.effective_eager_payload(
            capture.instance_id(),
            crate::transports::choice::Route::Primary,
            key.lane.handler_name(),
            None
        ) > frame.len() + 64
    );

    let mut counts = Vec::new();
    for session in [1, u64::MAX, 1, u64::MAX, 1, u64::MAX] {
        let slot = batcher.slots.get_mut(id.index()).unwrap();
        slot.session_id = session;
        slot.unfence();
        let bytes = frame.clone();
        let (done, allocations) = crate::test_alloc::allocations_in(|| {
            batcher.on_frame(id.index(), bytes).now_or_never()
        });
        assert!(
            done.is_some(),
            "an eager singleton does not await admission"
        );
        let payload = tokio::time::timeout(RECV_TIMEOUT, batches.recv_async())
            .await
            .expect("inline batch arrives")
            .expect("capture");
        assert_eq!(OwnedBatch::decode(&payload).records[0].data, frame);
        while tasks.len() != 0 {
            tokio::task::yield_now().await;
        }
        counts.push(allocations);
    }
    batcher.teardown_complete = true;
    eprintln!("inline singleton allocations: {counts:?}");
    assert!(
        counts[2..].iter().all(|&count| count <= 7),
        "an inline singleton exceeds its allocation budget of 7: {counts:?}"
    );
}
