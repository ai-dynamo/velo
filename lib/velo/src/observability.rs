// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#![deny(missing_docs)]

//! Shared observability support for Velo.
//!
//! `VeloMetrics` registers Prometheus collectors into a caller-provided
//! [`prometheus::Registry`]. The crate does not expose or serve metrics on its
//! own; hosts remain responsible for gathering and exporting them.

#[cfg(feature = "distributed-tracing")]
use std::collections::HashMap;
use std::sync::OnceLock;
use std::time::Duration;

use prometheus::{
    Counter, CounterVec, Gauge, GaugeVec, Histogram, HistogramOpts, HistogramVec, Opts, Registry,
    exponential_buckets,
};
use velo_ext::MessageType;

#[cfg(feature = "distributed-tracing")]
use opentelemetry::propagation::{Extractor, Injector};
#[cfg(feature = "distributed-tracing")]
use tracing_opentelemetry::OpenTelemetrySpanExt;

fn register_collector<T>(registry: &Registry, collector: T) -> Result<T, prometheus::Error>
where
    T: prometheus::core::Collector + Clone + 'static,
{
    registry.register(Box::new(collector.clone()))?;
    Ok(collector)
}

/// Counts that are cheap to read when scraped and costly to keep current.
/// `None` means the source is gone for good and can be dropped.
type CountSource = Box<dyn Fn() -> Option<usize> + Send + Sync>;

/// `velo_streaming_active_anchors`, computed when it is scraped.
///
/// The count is the size of the anchor registries, and a `DashMap`'s `len`
/// takes a read lock on every shard. Setting the gauge on every create and
/// retire paid that on every request, twice at least, for a number nobody
/// reads between scrapes (0.4 to 0.5 percent of a frontend's CPU).
#[derive(Clone)]
struct ActiveAnchorsGauge {
    gauge: Gauge,
    sources: std::sync::Arc<parking_lot::Mutex<Vec<CountSource>>>,
}

impl prometheus::core::Collector for ActiveAnchorsGauge {
    fn desc(&self) -> Vec<&prometheus::core::Desc> {
        self.gauge.desc()
    }

    fn collect(&self) -> Vec<prometheus::proto::MetricFamily> {
        let mut count = 0;
        // A process that rebuilds its managers against one registry would
        // otherwise keep every dead manager's source, and pay for it on
        // every scrape.
        self.sources.lock().retain(|source| match source() {
            Some(n) => {
                count += n;
                true
            }
            None => false,
        });
        self.gauge.set(count as f64);
        self.gauge.collect()
    }
}

const TRANSPORT_DIRECTIONS: [&str; 2] = ["inbound", "outbound"];
const TRANSPORT_MESSAGE_TYPES: [&str; 5] = ["message", "response", "ack", "event", "shutting_down"];
const HANDLER_RESPONSE_TYPES: [&str; 3] = ["fire_and_forget", "ack_nack", "unary"];
const HANDLER_OUTCOMES: [&str; 2] = ["success", "error"];

/// Bucket edges for `velo_streaming_anchor_attach_rtt_seconds`.
///
/// Placed by hand rather than taken from the house recipe
/// `exponential_buckets(0.0005, 2.0, 16)`, whose top edges fall at 0.256,
/// 0.512, 1.024 and 2.048 s. The effect this histogram exists to size — an
/// attach round trip queued behind a busy receiver's ingest backlog — lands
/// between those edges, so a percentile read off them is accurate only to a
/// factor of two, which is the same factor as the effect. These resolve the
/// 0.1-2 s band instead, while keeping enough short edges to show that a
/// healthy attach is sub-millisecond.
const ATTACH_RTT_BUCKETS: &[f64] = &[
    0.001, 0.005, 0.02, 0.05, 0.1, 0.2, 0.35, 0.5, 0.75, 1.0, 1.5, 2.0, 3.0, 5.0, 10.0,
];

/// Bucket edges shared by `velo_transport_egress_queue_wait_seconds` and
/// `velo_transport_write_duration_seconds`.
///
/// Off the house recipe for the same reason as [`ATTACH_RTT_BUCKETS`]: an
/// egress queue deep enough to matter sits in the 0.1-1 s band, where
/// `exponential_buckets(0.0005, 2.0, 16)` has edges only at 0.128, 0.256, 0.512
/// and 1.024, so a percentile read there is good to a factor of two — the same
/// factor as the effect.
///
/// The two histograms share one ladder deliberately. Neither answers anything
/// alone; the reading is their *difference*. A long queue wait with short
/// writes is a starved or oversubscribed writer, and a long queue wait with
/// long writes is a slow wire or a slow receiver. Comparing two distributions
/// binned differently is comparing nothing.
const EGRESS_BUCKETS: &[f64] = &[
    0.0005, 0.002, 0.005, 0.01, 0.02, 0.05, 0.1, 0.2, 0.35, 0.5, 0.75, 1.0, 1.5, 2.0, 3.0, 5.0,
];

// ---------------------------------------------------------------------------
// Type-safe label enums
// ---------------------------------------------------------------------------

// `Direction` and `TransportRejection` are defined in `velo-ext` so external
// transport implementors can name them without depending on the runtime.
pub use velo_ext::observability::{Direction, TransportRejection};

#[inline]
fn direction_index(d: Direction) -> usize {
    match d {
        Direction::Inbound => 0,
        Direction::Outbound => 1,
    }
}

/// Which registration path produced an RDMA registration.
///
/// Gated with the `ucx` feature because it is the only backend that can emit
/// one today; the series simply does not exist in a build without it.
#[cfg(all(target_os = "linux", feature = "ucx"))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RdmaRegistrationKind {
    /// The arena velo maps and registers at build, in `rendezvous::rdma`.
    Arena,
}

#[cfg(all(target_os = "linux", feature = "ucx"))]
impl RdmaRegistrationKind {
    fn as_str(self) -> &'static str {
        match self {
            RdmaRegistrationKind::Arena => "arena",
        }
    }
}

/// Which path a rendezvous `get` took, and what decided it.
///
/// This is the series that proves the RDMA path is actually being chosen, which
/// is the one operational question a fast path nobody can see cannot answer.
/// Every fallback is deliberate and every one of them has a *name*, so
/// "rendezvous is slow" resolves to a reason rather than to a guess: whether the
/// consumer never offered, whether the owner had nothing pinned, whether the
/// payload was under the threshold, whether the kill switch is on, or whether
/// something actually went wrong.
///
/// It counts decisions, not transfers. Both sides record, at different points:
///
/// - The owner records at staging ([`KillSwitch`](Self::KillSwitch),
///   [`NotConfigured`](Self::NotConfigured),
///   [`PoolExhausted`](Self::PoolExhausted)) and when it answers an acquire
///   ([`NotPinned`](Self::NotPinned), [`BelowMin`](Self::BelowMin),
///   [`Draining`](Self::Draining), [`Ok`](Self::Ok) as it sends the
///   descriptor, before the GET runs).
/// - The consumer records when it decides whether to offer
///   ([`NotConfigured`](Self::NotConfigured), [`KillSwitch`](Self::KillSwitch),
///   [`PoolExhausted`](Self::PoolExhausted), [`NoOffer`](Self::NoOffer),
///   [`NoNativeGet`](Self::NoNativeGet)) and when it pulls
///   ([`DecodeError`](Self::DecodeError), [`PoolExhausted`](Self::PoolExhausted),
///   [`GetFailed`](Self::GetFailed), and [`Ok`](Self::Ok) after the GET
///   completes).
///
/// So one transfer can count more than once. With the kill switch on, a
/// nonempty slot staged through the pinned path counts `kill_switch` at staging
/// and again at each acquire. The owner's
/// `no_offer` also counts the chunked re-acquire after a failed GET. Read one
/// instance's series as what *that* instance decided.
///
/// Gated with the RDMA path itself: on a build without it there is no decision
/// to record, and a series that is always zero is worse than absent.
#[cfg(all(target_os = "linux", feature = "ucx"))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RdmaPathReason {
    /// The RDMA path was taken. The only reason with `path="rdma"`.
    Ok,
    /// The consumer advertised no backend it could pull with — it has no RDMA
    /// context, no UCX endpoint to this owner, or its kill switch is on.
    NoOffer,
    /// The owner's slot is plain heap bytes.
    NotPinned,
    /// The payload is below `rdma_min_bytes`, where a round trip plus a GET
    /// costs more than the chunks it saves.
    BelowMin,
    /// The owner's rendezvous RDMA path is switched off.
    KillSwitch,
    /// The consumer could not decode the owner's descriptor.
    DecodeError,
    /// The arena had no room: the owner staged on the heap, or the consumer
    /// had no registered destination to GET into.
    PoolExhausted,
    /// The GET itself failed and the consumer re-acquired chunked.
    GetFailed,
    /// A GET to this owner was refused before, because no native GET reaches
    /// it: a tcp-only lane, where velo does not use UCX's software GET. The
    /// consumer offered nothing.
    NoNativeGet,
    /// The registered-bytes budget refused a registration. The arena is
    /// charged at build, so a staging or a read does not meet this today.
    Budget,
    /// This instance has no RDMA arena: no UCX transport was installed
    /// through `VeloBuilder::add_ucx_transport`, the arena size is zero, or
    /// the arena could not be mapped.
    ///
    /// A deployment fact rather than a decision, and the one decline that used
    /// to be silent: an instance configured without the RDMA path emitted
    /// nothing, so `velo_rendezvous_rdma_path_total` was empty and
    /// indistinguishable from an instance that was never asked. Naming it means
    /// "why is nothing using RDMA" has an answer on every node.
    NotConfigured,
    /// The owner is draining. Teardown destroys its UCX worker, and a GET
    /// still running then fails, so the pull is served chunked instead.
    Draining,
    /// The route the owner's answer takes cannot carry the arena's place
    /// and metadata after its header, so the owner offered chunks.
    RouteTooSmall,
}

#[cfg(all(target_os = "linux", feature = "ucx"))]
impl RdmaPathReason {
    /// Which path this reason ended on.
    pub(crate) fn path(self) -> &'static str {
        match self {
            Self::Ok => "rdma",
            _ => "chunked",
        }
    }

    /// Prometheus label value.
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::NoOffer => "no_offer",
            Self::NotPinned => "not_pinned",
            Self::BelowMin => "below_min",
            Self::KillSwitch => "kill_switch",
            Self::DecodeError => "decode_error",
            Self::PoolExhausted => "pool_exhausted",
            Self::GetFailed => "get_failed",
            Self::NoNativeGet => "no_native_get",
            Self::Budget => "budget",
            Self::NotConfigured => "not_configured",
            Self::Draining => "draining",
            Self::RouteTooSmall => "route_too_small",
        }
    }
}

/// Messenger handler outcome.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum HandlerOutcome {
    /// Handler completed successfully.
    Success,
    /// Handler returned an error.
    Error,
}

impl HandlerOutcome {
    /// Prometheus label value.
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Success => "success",
            Self::Error => "error",
        }
    }

    fn index(self) -> usize {
        match self {
            Self::Success => 0,
            Self::Error => 1,
        }
    }
}

/// Handler response type (mirrors velo-messenger's `ResponseType`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum HandlerResponseType {
    /// Fire-and-forget message: no response expected.
    FireAndForget,
    /// Ack/Nack response.
    AckNack,
    /// Unary request-response.
    Unary,
}

impl HandlerResponseType {
    /// Prometheus label value.
    #[allow(dead_code)]
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::FireAndForget => "fire_and_forget",
            Self::AckNack => "ack_nack",
            Self::Unary => "unary",
        }
    }

    fn index(self) -> usize {
        match self {
            Self::FireAndForget => 0,
            Self::AckNack => 1,
            Self::Unary => 2,
        }
    }
}

// (TransportRejection re-exported from velo-ext above; impl comes from there.)

/// Messenger dispatch failure — encodes (stage, reason) pairs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DispatchFailure {
    /// Failed to decode an active message.
    DecodeActiveMessage,
    /// No handler registered for the message type.
    DispatchUnknownHandler,
    /// Failed to send ack/nack response.
    ResponseSendAckNack,
    /// Failed to send unary response.
    ResponseSendUnary,
    /// Failed to send unary error response.
    ResponseSendUnaryError,
    /// Failed to deserialize typed handler input.
    DeserializeTypedInput,
    /// Failed to serialize typed handler output.
    SerializeTypedOutput,
    /// Failed to send response after typed deserialization error.
    ResponseSendTypedDeserialize,
    /// Failed to send typed unary response.
    ResponseSendTypedUnary,
    /// An ordered handler's lane queue exceeded `max_queue_depth` under
    /// [`OverflowPolicy::Reject`](crate::OverflowPolicy::Reject) and the message
    /// was shed.
    OrderedLaneShed,
    /// An ordered handler panicked. The panic was caught so the lane survives,
    /// but the message was not handled.
    OrderedHandlerPanic,
    /// A spawned handler panicked before it could complete its response.
    HandlerPanic,
}

impl DispatchFailure {
    /// Returns the `(stage, reason)` Prometheus label values.
    pub(crate) fn as_stage_reason(self) -> (&'static str, &'static str) {
        match self {
            Self::DecodeActiveMessage => ("decode", "active_message"),
            Self::DispatchUnknownHandler => ("dispatch", "unknown_handler"),
            Self::ResponseSendAckNack => ("response_send", "ack_nack"),
            Self::ResponseSendUnary => ("response_send", "unary"),
            Self::ResponseSendUnaryError => ("response_send", "unary_error"),
            Self::DeserializeTypedInput => ("deserialize", "typed_input"),
            Self::SerializeTypedOutput => ("serialize", "typed_output"),
            Self::ResponseSendTypedDeserialize => ("response_send", "typed_deserialize"),
            Self::ResponseSendTypedUnary => ("response_send", "typed_unary"),
            Self::OrderedLaneShed => ("dispatch", "ordered_lane_shed"),
            Self::OrderedHandlerPanic => ("dispatch", "ordered_handler_panic"),
            Self::HandlerPanic => ("dispatch", "handler_panic"),
        }
    }
}

/// Client resolution path and outcome.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ClientResolution {
    /// Direct send succeeded (fast path).
    DirectSuccess,
    /// Handshake initiated.
    HandshakeAttempt,
    /// Handshake completed successfully.
    HandshakeSuccess,
    /// Handshake failed.
    HandshakeError,
    /// Discovery resolved successfully.
    DiscoverySuccess,
    /// Discovery failed.
    DiscoveryError,
    /// Message delivery failed after resolution completed successfully.
    SendError,
}

impl ClientResolution {
    /// Returns the `(path, outcome)` Prometheus label values.
    pub(crate) fn as_path_outcome(self) -> (&'static str, &'static str) {
        match self {
            Self::DirectSuccess => ("direct", "success"),
            Self::HandshakeAttempt => ("handshake", "attempt"),
            Self::HandshakeSuccess => ("handshake", "success"),
            Self::HandshakeError => ("handshake", "error"),
            Self::DiscoverySuccess => ("discovery", "success"),
            Self::DiscoveryError => ("discovery", "error"),
            Self::SendError => ("send", "error"),
        }
    }
}

/// Streaming control-plane operation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StreamingOp {
    /// Attach a sender to an anchor.
    Attach,
    /// Detach the current sender from an anchor.
    Detach,
    /// Finalize an anchor (terminal).
    Finalize,
    /// Cancel an anchor (terminal).
    Cancel,
    /// Mint a zero-RTT ticket ahead of any sender asking
    /// (`AnchorManager::prebind_anchor`). The zero-RTT counterpart to
    /// `Attach`'s handler run, on the node that mints rather than answers.
    Prebind,
    /// Open a sender on terms already known -- a minted ticket or an
    /// attach response -- and connect its transport
    /// (`AnchorManager::open_stream_sender`, the tail both remote open paths
    /// share). Recorded on the node that opens, whichever door it came in.
    Open,
}

impl StreamingOp {
    /// Prometheus label value.
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Attach => "attach",
            Self::Detach => "detach",
            Self::Finalize => "finalize",
            Self::Cancel => "cancel",
            Self::Prebind => "prebind",
            Self::Open => "open",
        }
    }
}

/// Rendezvous operation type.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RendezvousOp {
    /// Data registered (staged).
    Register,
    /// Data retrieved (get/get_into).
    Get,
    /// Read lock released without decrementing refcount.
    // The lease API has no caller now. It goes with the lease handlers.
    #[allow(dead_code)]
    Detach,
    /// Read lock released and refcount decremented.
    Release,
    /// Metadata queried.
    // The lease API has no caller now. It goes with the lease handlers.
    #[allow(dead_code)]
    Metadata,
    /// Refcount incremented.
    Ref,
}

impl RendezvousOp {
    /// Prometheus label value.
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Register => "register",
            Self::Get => "get",
            Self::Detach => "detach",
            Self::Release => "release",
            Self::Metadata => "metadata",
            Self::Ref => "ref",
        }
    }
}

/// Well-known message type label constants.
///
/// These match the values returned by `message_type_label(MessageType)` in
/// velo-transports and the pre-bound arrays in [`VeloMetrics::bind_transport`].
pub mod labels {
    /// `MessageType::Message`
    pub const MSG_MESSAGE: &str = "message";
    /// `MessageType::Response`
    pub const MSG_RESPONSE: &str = "response";
    /// `MessageType::Ack`
    pub const MSG_ACK: &str = "ack";
    /// `MessageType::Event`
    pub const MSG_EVENT: &str = "event";
    /// `MessageType::ShuttingDown`
    pub const MSG_SHUTTING_DOWN: &str = "shutting_down";
}

// `record_frame`'s only caller of this: its `message_type` stays `&str`
// because it is a required trait method and every out-of-tree implementation
// already calls it with the well-known label strings, so changing its
// signature is a breaking change (see CONTRIBUTING.md, *velo-ext API
// stability*). `record_frames_written` used to share this lookup but now
// takes `MessageType` directly and indexes without a fallback.
fn transport_message_type_index(message_type: &str) -> Option<usize> {
    match message_type {
        "message" => Some(0),
        "response" => Some(1),
        "ack" => Some(2),
        "event" => Some(3),
        "shutting_down" => Some(4),
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// GaugeGuard
// ---------------------------------------------------------------------------

/// A gauge guard that decrements the underlying gauge on drop.
#[derive(Clone, Debug)]
pub struct GaugeGuard {
    gauge: Gauge,
}

impl GaugeGuard {
    /// Increment the gauge and return a guard that decrements it on drop.
    pub fn increment(gauge: Gauge) -> Self {
        gauge.inc();
        Self { gauge }
    }
}

impl Drop for GaugeGuard {
    fn drop(&mut self) {
        self.gauge.dec();
    }
}

// ---------------------------------------------------------------------------
// TransportMetricsHandle
// ---------------------------------------------------------------------------

/// Egress-instrument children for one transport, built the first time that
/// transport actually reports one of the three egress observations.
#[derive(Clone)]
struct EgressChildren {
    frames_written: [Counter; TRANSPORT_MESSAGE_TYPES.len()],
    egress_queue_wait: Histogram,
    write_duration: Histogram,
}

/// A transport-scoped metrics handle with pre-bound child collectors.
#[derive(Clone)]
pub struct TransportMetricsHandle {
    transport_frames_total: CounterVec,
    transport_frame_bytes_total: CounterVec,
    transport_frames_written_total: CounterVec,
    transport_egress_queue_wait_seconds: HistogramVec,
    transport_write_duration_seconds: HistogramVec,
    transport: String,
    accepted_frames: [[Counter; TRANSPORT_MESSAGE_TYPES.len()]; TRANSPORT_DIRECTIONS.len()],
    frame_bytes: [[Counter; TRANSPORT_MESSAGE_TYPES.len()]; TRANSPORT_DIRECTIONS.len()],
    /// Filled on the first `record_frames_written` / `record_egress_queue_wait`
    /// / `record_egress_write_duration` call, so a transport gets Prometheus
    /// children if and only if it actually publishes — by construction, with
    /// no allowlist of transport labels to keep in step with which
    /// implementations run a coalescing writer. A transport that never calls
    /// any of the three (gRPC, NATS, ZMQ, UCX; any out-of-tree implementation
    /// with no per-connection writer) leaves this empty forever, so its
    /// `frames_written_total` — the term subtracted from
    /// `frames_total{outbound,accepted}` to get queue depth — has no
    /// always-zero series to read as a permanent backlog.
    egress: OnceLock<EgressChildren>,
    registered_peers: Gauge,
    active_connections: Gauge,
    send_error: Counter,
    drain_rejected: Counter,
    decode_error: Counter,
    route_failed: Counter,
    missing_headers: Counter,
    missing_type: Counter,
    invalid_type: Counter,
    invalid_header_length: Counter,
    truncated_frame: Counter,
    drain_reply_build_failed: Counter,
    send_backpressure: Counter,
    unacknowledged_closes: Counter,
}

impl TransportMetricsHandle {
    /// Record an accepted frame using pre-bound counters whenever labels are known.
    pub fn record_frame(&self, direction: Direction, message_type: &str, bytes: usize) {
        let direction_idx = direction_index(direction);
        match transport_message_type_index(message_type) {
            Some(message_type_idx) => {
                self.accepted_frames[direction_idx][message_type_idx].inc();
                self.frame_bytes[direction_idx][message_type_idx].inc_by(bytes as f64);
            }
            None => {
                debug_assert!(false, "unknown message_type label: {message_type:?}");
                let transport = self.transport.as_str();
                self.transport_frames_total
                    .with_label_values(&[transport, direction.as_str(), message_type, "accepted"])
                    .inc();
                self.transport_frame_bytes_total
                    .with_label_values(&[transport, direction.as_str(), message_type])
                    .inc_by(bytes as f64);
            }
        }
    }

    /// The transport's egress children, built on first use.
    ///
    /// Every call site here is a real observation — a coalescing writer only
    /// calls these three methods when it has already decided (via
    /// `records_egress`, which just asks whether a handle exists at all) that
    /// something is watching — so "first call" and "first thing this
    /// transport actually publishes" are the same event.
    fn egress_children(&self) -> &EgressChildren {
        self.egress.get_or_init(|| {
            let transport = self.transport.as_str();
            EgressChildren {
                frames_written: std::array::from_fn(|message_type_idx| {
                    self.transport_frames_written_total
                        .with_label_values(&[transport, TRANSPORT_MESSAGE_TYPES[message_type_idx]])
                }),
                egress_queue_wait: self
                    .transport_egress_queue_wait_seconds
                    .with_label_values(&[transport]),
                write_duration: self
                    .transport_write_duration_seconds
                    .with_label_values(&[transport]),
            }
        })
    }

    /// Record `count` frames of one message type reaching the wire.
    ///
    /// [`MessageType`] is a closed, `#[repr(u8)]` enum, so every discriminant
    /// names a real slot in `egress_children().frames_written` — there is no
    /// unknown-label case left to fall back on the way [`Self::record_frame`]
    /// does for its `&str` parameter. `frames_written_total_covers_every_message_type`
    /// is what keeps that true if the enum ever grows.
    pub fn record_frames_written(&self, message_type: MessageType, count: u64) {
        self.egress_children().frames_written[message_type as usize].inc_by(count as f64);
    }

    /// Record how long one frame waited in front of its connection's writer.
    pub fn record_egress_queue_wait(&self, wait: Duration) {
        self.egress_children()
            .egress_queue_wait
            .observe(wait.as_secs_f64());
    }

    /// Record the wall time of one write on a connection's writer.
    pub fn record_egress_write_duration(&self, duration: Duration) {
        self.egress_children()
            .write_duration
            .observe(duration.as_secs_f64());
    }

    /// Record a transport rejection.
    pub fn record_rejection(&self, reason: TransportRejection) {
        match reason {
            TransportRejection::SendError => self.send_error.inc(),
            TransportRejection::DrainRejected => self.drain_rejected.inc(),
            TransportRejection::DecodeError => self.decode_error.inc(),
            TransportRejection::RouteFailed => self.route_failed.inc(),
            TransportRejection::MissingHeaders => self.missing_headers.inc(),
            TransportRejection::MissingType => self.missing_type.inc(),
            TransportRejection::InvalidType => self.invalid_type.inc(),
            TransportRejection::InvalidHeaderLength => self.invalid_header_length.inc(),
            TransportRejection::TruncatedFrame => self.truncated_frame.inc(),
            TransportRejection::DrainReplyBuildFailed => self.drain_reply_build_failed.inc(),
        }
    }

    /// Set the registered-peer gauge.
    pub fn set_registered_peers(&self, count: usize) {
        self.registered_peers.set(count as f64);
    }

    /// Set the active-connection gauge.
    pub fn set_active_connections(&self, count: usize) {
        self.active_connections.set(count as f64);
    }

    /// Record a send that could not enqueue synchronously on the per-target
    /// bounded channel and was queued in that target's admission gate. Fires
    /// once per `SendOutcome::Pending` a transport returns.
    pub fn record_send_backpressure(&self) {
        self.send_backpressure.inc();
    }

    /// Record one close that came before the peer acknowledged everything
    /// written, so frames written on that connection can be lost.
    pub fn record_unacknowledged_close(&self) {
        self.unacknowledged_closes.inc();
    }
}

impl velo_ext::TransportObservability for TransportMetricsHandle {
    fn record_frame(&self, direction: Direction, message_type: &str, bytes: usize) {
        TransportMetricsHandle::record_frame(self, direction, message_type, bytes);
    }

    fn record_rejection(&self, reason: TransportRejection) {
        TransportMetricsHandle::record_rejection(self, reason);
    }

    fn set_registered_peers(&self, count: usize) {
        TransportMetricsHandle::set_registered_peers(self, count);
    }

    fn set_active_connections(&self, count: usize) {
        TransportMetricsHandle::set_active_connections(self, count);
    }

    fn record_send_backpressure(&self) {
        TransportMetricsHandle::record_send_backpressure(self);
    }

    fn record_egress_queue_wait(&self, wait: Duration) {
        TransportMetricsHandle::record_egress_queue_wait(self, wait);
    }

    fn record_frames_written(&self, message_type: MessageType, count: u64) {
        TransportMetricsHandle::record_frames_written(self, message_type, count);
    }

    fn record_egress_write_duration(&self, duration: Duration) {
        TransportMetricsHandle::record_egress_write_duration(self, duration);
    }

    fn record_unacknowledged_close(&self) {
        TransportMetricsHandle::record_unacknowledged_close(self);
    }
}

// ---------------------------------------------------------------------------
// HandlerMetricsHandle
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct HandlerOutcomeMetrics {
    requests: Counter,
    duration: Histogram,
    response_bytes: Counter,
}

#[derive(Clone)]
struct HandlerResponseMetrics {
    request_bytes: Counter,
    outcomes: [HandlerOutcomeMetrics; HANDLER_OUTCOMES.len()],
}

/// A handler-scoped metrics handle with pre-bound child collectors.
#[derive(Clone)]
pub(crate) struct HandlerMetricsHandle {
    in_flight: Gauge,
    response_types: [HandlerResponseMetrics; HANDLER_RESPONSE_TYPES.len()],
}

impl HandlerMetricsHandle {
    /// Increment the in-flight gauge and return a drop guard.
    pub(crate) fn start(&self) -> GaugeGuard {
        GaugeGuard::increment(self.in_flight.clone())
    }

    /// Record handler completion data using cached child collectors.
    pub fn finish(
        &self,
        response_type: HandlerResponseType,
        outcome: HandlerOutcome,
        elapsed: Duration,
        request_bytes: usize,
        response_bytes: usize,
    ) {
        let response_metrics = &self.response_types[response_type.index()];
        let outcome_metrics = &response_metrics.outcomes[outcome.index()];

        response_metrics.request_bytes.inc_by(request_bytes as f64);
        outcome_metrics.requests.inc();
        outcome_metrics.duration.observe(elapsed.as_secs_f64());
        outcome_metrics.response_bytes.inc_by(response_bytes as f64);
    }
}

// ---------------------------------------------------------------------------
// OrderedMetricsHandle
// ---------------------------------------------------------------------------

/// A handler-scoped metrics handle for the ordered dispatch mode.
///
/// Bound once per ordered handler. All four collectors are pre-labelled, so the
/// lane hot path does no label lookup.
#[derive(Clone)]
pub(crate) struct OrderedMetricsHandle {
    lanes: Gauge,
    lane_depth: Gauge,
    lane_wait: Histogram,
    lanes_created: Counter,
}

impl OrderedMetricsHandle {
    /// A lane was spawned for a key that had none.
    pub(crate) fn lane_created(&self) {
        self.lanes.inc();
        self.lanes_created.inc();
    }

    /// A lane was reaped (idle) or torn down (router dropped).
    pub(crate) fn lane_closed(&self) {
        self.lanes.dec();
    }

    /// A message was enqueued onto a lane.
    pub(crate) fn enqueued(&self) {
        self.lane_depth.inc();
    }

    /// A message finished handling and left the queue-depth accounting.
    pub(crate) fn dequeued(&self) {
        self.lane_depth.dec();
    }

    /// Time a message spent between enqueue and the handler starting.
    pub(crate) fn observe_wait(&self, wait: Duration) {
        self.lane_wait.observe(wait.as_secs_f64());
    }
}

// ---------------------------------------------------------------------------
// MuxMetricsHandle
// ---------------------------------------------------------------------------

/// Why a mux record was thrown away before it reached a consumer.
///
/// Each variant is a distinct diagnosis, which is the point of separating them:
/// `StaleEpoch` is a healthy reconnect, `Generation` is slot reuse doing its
/// job, `UnknownSlot` is an attach that never registered, and `ClosedSlot` is
/// traffic arriving after a close. Only the last two should worry an operator.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MuxDropReason {
    /// The batch belonged to an epoch the receiver has already moved past.
    StaleEpoch,
    /// The record named a live slot index at the wrong generation.
    Generation,
    /// No `(anchor, session)` bind was registered for the record's slot.
    UnknownSlot,
    /// The slot was closed before the record arrived.
    ClosedSlot,
    /// An `OpenSlot` named a dense index a live slot still occupies.
    SlotCollision,
    /// A singleton — a rendezvous transfer, or an `OpenSlot` under
    /// `MuxConfig::async_open_ack` — failed to resolve for a slot that had
    /// already closed.
    StaleSingleton,
    /// The record's `frame_seq` was behind the slot's next expected sequence.
    Duplicate,
    /// The batch arrived on one mux lane's handler with another lane in its
    /// header, so its slot ids could not be trusted to name this lane's slots.
    LaneMismatch,
}

impl MuxDropReason {
    fn as_str(self) -> &'static str {
        match self {
            Self::StaleEpoch => "stale_epoch",
            Self::Generation => "generation",
            Self::UnknownSlot => "unknown_slot",
            Self::ClosedSlot => "closed_slot",
            Self::SlotCollision => "slot_collision",
            Self::StaleSingleton => "stale_singleton",
            Self::Duplicate => "duplicate",
            Self::LaneMismatch => "lane_mismatch",
        }
    }
}

/// Which way a `_stream_batch` was travelling.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MuxDirection {
    /// Packed and handed to the messenger by a peer batcher.
    Sent,
    /// Decoded by the `_stream_batch` handler.
    Received,
}

impl MuxDirection {
    const ALL: [Self; 2] = [Self::Sent, Self::Received];

    fn as_str(self) -> &'static str {
        match self {
            Self::Sent => "sent",
            Self::Received => "received",
        }
    }

    const fn index(self) -> usize {
        self as usize
    }
}

// `ALL[i].index() == i`, or the pre-bound children in `bind_mux` would carry
// each other's labels.
const _: () = assert!(MuxDirection::ALL[0].index() == 0 && MuxDirection::ALL[1].index() == 1);

/// The label value `velo_streaming_mux_batcher_wakes_total` files each
/// [`BatcherWake`] source under, indexed by [`BatcherWake::index`].
const MUX_WAKE_SOURCES: [&str; 5] = ["open", "control", "frame", "inlet_closed", "linger"];

/// What woke a peer batcher's task, for `velo_streaming_mux_batcher_wakes_total`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BatcherWake {
    /// An `OpenSlot` request from a producer.
    Open,
    /// Coalesced control: grants, closes, replies, kicks, a retirement, or a
    /// singleton admission result.
    Control,
    /// A producer queued a record on one of this batcher's slots.
    Frame,
    /// Every producer handle for this slot dropped, and no terminal went out
    /// ahead of it.
    InletClosed,
    /// A staged batch's window ran out — the policy's `max_linger`, or a
    /// pending credit reply's `MuxConfig::reply_linger`; the two share this
    /// variant rather than one each. Under the default `max_linger: None`,
    /// every `Linger` wake is a reply window.
    Linger,
}

impl BatcherWake {
    /// Dense index into [`MUX_WAKE_SOURCES`] and `MuxMetricsHandle`'s
    /// pre-bound `batcher_wakes` array — one select-loop wake fires this on
    /// every trip, including a bare `Frame` wake for a single queued record,
    /// so this stays a plain array index rather than a label lookup.
    ///
    /// A variant added here without a matching [`MUX_WAKE_SOURCES`] entry
    /// panics on its first [`MuxMetricsHandle::batcher_wake`] call — an
    /// out-of-bounds read of `batcher_wakes`. Grow both in the same change,
    /// same hazard as [`RecordType::count_index`](crate::streaming::messenger_mux::protocol::RecordType::count_index).
    const fn index(self) -> usize {
        match self {
            Self::Open => 0,
            Self::Control => 1,
            Self::Frame => 2,
            Self::InletClosed => 3,
            Self::Linger => 4,
        }
    }
}

/// Collectors for the `messenger-mux-v2` streaming transport.
///
/// Bound once per mux transport via [`VeloMetrics::bind_mux`] so the hot paths
/// (the per-peer batcher and the `_stream_batch` ingress lane) hold concrete
/// counters rather than looking up label values per record.
#[derive(Clone)]
pub(crate) struct MuxMetricsHandle {
    live_slots: Gauge,
    reader_stall_total: Counter,
    generation_mismatch_total: Counter,
    records_dropped_total: CounterVec,
    /// Indexed by [`MuxDirection::index`], bound once in
    /// [`VeloMetrics::bind_mux`]: a label lookup here ran on every batch in
    /// both directions.
    batches_total: [Counter; 2],
    /// Indexed like `batches_total`.
    records_per_batch: [Histogram; 2],
    credit_exhausted_total: Counter,
    rendezvous_singletons_total: Counter,
    held_records: Gauge,
    withheld_records: Gauge,
    staged_records: Gauge,
    hold_overflow_total: Counter,
    control_refused_total: Counter,
    epoch_deaths_total: Counter,
    credit_reposted_total: Counter,
    credit_lost_total: Counter,
    batch_seq_gaps_total: Counter,
    drain_visits_total: Counter,
    records_sent: [Counter; crate::streaming::messenger_mux::protocol::RECORD_TYPE_COUNT],
    batcher_wakes: [Counter; MUX_WAKE_SOURCES.len()],
}

impl MuxMetricsHandle {
    /// An outbound batch of `counts.iter().sum()` records — as
    /// [`RecordType::count_index`](crate::streaming::messenger_mux::protocol::RecordType::count_index)
    /// breaks them down — went to the peer.
    ///
    /// Deriving the total from `counts` here, rather than a separate
    /// `BatchEncoder::record_count` read, keeps
    /// `velo_streaming_mux_records_sent_total` and
    /// `velo_streaming_mux_records_per_batch{direction="sent"}` in sync by
    /// construction. A batch discarded before it gets here (an epoch death,
    /// or the task tearing down) is never counted; a batch the messenger goes
    /// on to refuse — a failed `dispatch` or `am_send_streaming` call — is
    /// counted here all the same. [`Self::batch`] stays free-standing for the
    /// `Received` side (`ingress::mod`'s inbound-batch count), which has no
    /// per-type breakdown to derive a total from.
    ///
    /// `counts[index]`'s label is already resolved — pre-bound in
    /// [`VeloMetrics::bind_mux`] the same way [`Self::batcher_wake`]'s array
    /// is — so the per-type loop below is a plain array index and an atomic
    /// add, no label lookup at any count.
    pub(crate) fn batch_sent(
        &self,
        counts: [u16; crate::streaming::messenger_mux::protocol::RECORD_TYPE_COUNT],
    ) {
        let total: usize = counts.iter().map(|&count| usize::from(count)).sum();
        self.batch(MuxDirection::Sent, total);
        for (count, counter) in counts.into_iter().zip(&self.records_sent) {
            if count > 0 {
                counter.inc_by(f64::from(count));
            }
        }
    }

    /// A batcher's task woke for `source`.
    ///
    /// Pre-bound array index, not a label lookup: this fires once per
    /// select-loop trip, and a `Frame` wake is one record by construction
    /// (`SlotStream::poll_next` yields exactly one queued item per poll), so
    /// this is on the per-record path regardless of how many records a wake's
    /// batch ends up carrying.
    pub(crate) fn batcher_wake(&self, source: BatcherWake) {
        self.batcher_wakes[source.index()].inc();
    }

    /// A slot came into existence on either side of the mux.
    pub(crate) fn slot_opened(&self) {
        self.live_slots.inc();
    }

    /// A slot was freed on either side of the mux.
    pub(crate) fn slot_closed(&self) {
        self.live_slots.dec();
    }

    /// The applier could not `try_send` into a slot buffer credit had already
    /// reserved space in. Always a bug — see `docs/src/concepts/batched-streaming.md` § "Flow control".
    pub(crate) fn reader_stall(&self) {
        self.reader_stall_total.inc();
    }

    /// A record was discarded before delivery, for `reason`.
    pub(crate) fn record_dropped(&self, reason: MuxDropReason) {
        self.records_dropped(reason, 1);
    }

    /// `count` records were discarded together, for `reason`.
    ///
    /// The counted form exists for the stale-epoch path, whose whole point is
    /// to discard a batch *by header inspection* rather than by walking it: a
    /// loop of single increments over an untrusted `record_count` would put
    /// 65 535 atomic adds on the path that was supposed to skip the work.
    pub(crate) fn records_dropped(&self, reason: MuxDropReason, count: u64) {
        if count == 0 {
            return;
        }
        if reason == MuxDropReason::Generation {
            self.generation_mismatch_total.inc_by(count as f64);
        }
        self.records_dropped_total
            .with_label_values(&[reason.as_str()])
            .inc_by(count as f64);
    }

    /// One batch of `records` crossed the wire in `direction`.
    ///
    /// Both series carry the direction, and for the same reason: a node packs
    /// batches and receives them, so a count of one that summed the other in
    /// would attribute its peers' packing to itself.
    pub(crate) fn batch(&self, direction: MuxDirection, records: usize) {
        self.batches_total[direction.index()].inc();
        self.records_per_batch[direction.index()].observe(records as f64);
    }

    /// A slot ran out of data credit and parked.
    pub(crate) fn credit_exhausted(&self) {
        self.credit_exhausted_total.inc();
    }

    /// A record too large for the eager budget went out alone in its batch.
    pub(crate) fn rendezvous_singleton(&self) {
        self.rendezvous_singletons_total.inc();
    }

    /// Adjust the ahead-of-sequence hold occupancy by `delta` records.
    pub(crate) fn held_records_delta(&self, delta: i64) {
        self.held_records.add(delta as f64);
    }

    /// Adjust the egress withheld-queue occupancy by `delta` records.
    pub(crate) fn withheld_records_delta(&self, delta: i64) {
        self.withheld_records.add(delta as f64);
    }

    /// Adjust the occupancy of the batches the writer has open by `delta`
    /// records.
    pub(crate) fn staged_records_delta(&self, delta: i64) {
        self.staged_records.add(delta as f64);
    }

    /// A batcher's coalesced control state refused a slot key: an index it
    /// never allocated, or a rejection past the reject lane's cap.
    pub(crate) fn control_refused(&self) {
        self.control_refused_total.inc();
    }

    /// A slot's ahead-of-sequence hold overflowed and the slot was closed.
    pub(crate) fn hold_overflow(&self) {
        self.hold_overflow_total.inc();
    }

    /// A peer epoch died and its live slots were failed.
    pub(crate) fn epoch_death(&self) {
        self.epoch_deaths_total.inc();
    }

    /// `delta` credit from a discarded batch went back to the control state.
    pub(crate) fn credit_reposted(&self, delta: u32) {
        self.credit_reposted_total.inc_by(f64::from(delta));
    }

    /// `delta` credit from a discarded batch had nowhere to go back to.
    pub(crate) fn credit_lost(&self, delta: u32) {
        self.credit_lost_total.inc_by(f64::from(delta));
    }

    /// `batches` batches were skipped between the expected and received
    /// `batch_seq`.
    pub(crate) fn batch_seq_gap(&self, batches: u32) {
        self.batch_seq_gaps_total.inc_by(f64::from(batches));
    }

    /// The sweep task walked one peer's slots because that peer's consumer
    /// drained. Counted per walk, not per wake: a wake held back by
    /// `MuxConfig::drain_visit_floor` lands on the walk it coalesced into.
    pub(crate) fn drain_visit(&self) {
        self.drain_visits_total.inc();
    }
}

// ---------------------------------------------------------------------------
// VeloMetrics
// ---------------------------------------------------------------------------

/// Shared Prometheus collectors for Velo.
#[derive(Clone)]
pub struct VeloMetrics {
    transport_frames_total: CounterVec,
    transport_frame_bytes_total: CounterVec,
    transport_frames_written_total: CounterVec,
    transport_egress_queue_wait_seconds: HistogramVec,
    transport_write_duration_seconds: HistogramVec,
    transport_rejections_total: CounterVec,
    transport_send_backpressure_total: CounterVec,
    transport_unacknowledged_closes_total: CounterVec,
    transport_reply_reroutes_total: CounterVec,
    transport_registered_peers: GaugeVec,
    transport_active_connections: GaugeVec,
    messenger_handler_requests_total: CounterVec,
    messenger_handler_duration_seconds: HistogramVec,
    messenger_handler_request_bytes_total: CounterVec,
    messenger_handler_response_bytes_total: CounterVec,
    messenger_handler_in_flight: GaugeVec,
    messenger_ordered_lanes: GaugeVec,
    messenger_ordered_lane_depth: GaugeVec,
    messenger_ordered_lane_wait_seconds: HistogramVec,
    messenger_ordered_lanes_created_total: CounterVec,
    messenger_dispatch_failures_total: CounterVec,
    messenger_client_resolution_total: CounterVec,
    messenger_pending_responses: Gauge,
    messenger_response_slot_exhausted_total: Counter,
    messenger_inbound_dequeued_total: Counter,
    streaming_anchor_operations_total: CounterVec,
    streaming_anchor_operation_duration_seconds: HistogramVec,
    streaming_anchor_attach_rtt_seconds: HistogramVec,
    streaming_active_anchors: ActiveAnchorsGauge,
    streaming_backpressure_total: CounterVec,
    streaming_reader_pump_backpressure_total: Counter,
    streaming_server_pump_backpressure_total: Counter,
    streaming_producer_send_backpressure_total: Counter,
    streaming_heartbeat_watchdog_firings_total: Counter,
    streaming_unclaimed_bind_reaped_total: Counter,
    streaming_egress_flushes_total: Counter,
    streaming_frames_written_total: Counter,
    // Messenger-mux metrics
    streaming_mux_live_slots: Gauge,
    streaming_mux_reader_stall_total: Counter,
    streaming_mux_generation_mismatch_total: Counter,
    streaming_mux_records_dropped_total: CounterVec,
    streaming_mux_batches_total: CounterVec,
    streaming_mux_records_per_batch: HistogramVec,
    streaming_slot_credit_exhausted_total: Counter,
    streaming_mux_rendezvous_singletons_total: Counter,
    streaming_mux_held_records: Gauge,
    streaming_mux_withheld_records: Gauge,
    streaming_mux_staged_records: Gauge,
    streaming_mux_hold_overflow_total: Counter,
    streaming_mux_control_refused_total: Counter,
    streaming_mux_epoch_deaths_total: Counter,
    streaming_mux_credit_reposted_total: Counter,
    streaming_mux_credit_lost_total: Counter,
    streaming_mux_batch_seq_gaps_total: Counter,
    streaming_mux_drain_visits_total: Counter,
    streaming_mux_records_sent_total: CounterVec,
    streaming_mux_batcher_wakes_total: CounterVec,
    // Rendezvous metrics
    rendezvous_operations_total: CounterVec,
    rendezvous_operation_duration_seconds: HistogramVec,
    rendezvous_bytes_total: CounterVec,
    rendezvous_active_slots: Gauge,
    rendezvous_chunked_leases_reaped_total: Counter,
    // RDMA registration metrics. Gated with the backend that can emit them, so
    // a build without `ucx` carries neither the fields nor the series.
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    rdma_registered_bytes: Gauge,
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    rdma_registrations_total: CounterVec,
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    rdma_live_regions: Gauge,
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    rdma_arena_bytes: GaugeVec,
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    rdma_arena_huge_page_bytes: Gauge,
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    rendezvous_rdma_path_total: CounterVec,
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    rendezvous_rdma_get_duration_seconds: Histogram,
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    rendezvous_rdma_leases_reaped_total: Counter,
}

impl VeloMetrics {
    /// Register all Velo metrics into the given registry.
    pub fn register(registry: &Registry) -> Result<Self, prometheus::Error> {
        // NOTE: transport_frames_total carries an `outcome` label that is
        // currently always "accepted". Rejections are tracked separately in
        // transport_rejections_total. The label is retained for potential
        // future use (e.g. tracking rejected frames inline).
        let transport_frames_total = register_collector(
            registry,
            CounterVec::new(
                Opts::new(
                    "velo_transport_frames_total",
                    "Transport frames observed by Velo.",
                ),
                &["transport", "direction", "message_type", "outcome"],
            )?,
        )?;
        let transport_frame_bytes_total = register_collector(
            registry,
            CounterVec::new(
                Opts::new(
                    "velo_transport_frame_bytes_total",
                    "Logical frame bytes observed by Velo transports.",
                ),
                &["transport", "direction", "message_type"],
            )?,
        )?;
        let transport_frames_written_total = register_collector(
            registry,
            CounterVec::new(
                Opts::new(
                    "velo_transport_frames_written_total",
                    "Frames a transport's per-connection writer handed to its send buffer \
                     (the kernel socket buffer for TCP and UDS, quinn's user-space buffer for \
                     QUIC), counted once the write returned. Subtract this from \
                     velo_transport_frames_total{direction=\"outbound\",outcome=\"accepted\"} on \
                     the same transport to get that transport's egress queue depth. Published \
                     only by the coalescing writer of the TCP, UDS and QUIC transports — the \
                     `transport` label is whatever TransportKey the transport was built with, \
                     not a fixed name, so select on this series' presence rather than on a \
                     transport-name pattern; see the book's Observability chapter for the \
                     identity's limits.",
                ),
                &["transport", "message_type"],
            )?,
        )?;
        let transport_egress_queue_wait_seconds = register_collector(
            registry,
            HistogramVec::new(
                HistogramOpts::new(
                    "velo_transport_egress_queue_wait_seconds",
                    "Time one outbound frame spent between the transport's send \
                     attempt and its connection's writer taking it off the send \
                     queue. Stamped before admission, so it covers the \
                     admission gate's pending queue as well as the bounded \
                     per-connection channel behind it. Observed once per frame, \
                     by the writer, at the dequeue — including a frame whose \
                     write then failed, so this count is at least \
                     velo_transport_frames_written_total and equals it only on \
                     a connection that never faulted. Published only by the \
                     coalescing writer of the TCP, UDS and QUIC transports — select \
                     on this series' presence, not on the `transport` label's \
                     value.",
                )
                .buckets(EGRESS_BUCKETS.to_vec()),
                &["transport"],
            )?,
        )?;
        let transport_write_duration_seconds = register_collector(
            registry,
            HistogramVec::new(
                HistogramOpts::new(
                    "velo_transport_write_duration_seconds",
                    "Wall time of one write on a connection's writer. One \
                     observation per write, and a write carries as many frames \
                     as the writer had queued — so this count is at most \
                     velo_transport_frames_written_total and equals it only \
                     when nothing ever coalesced. Large values mean the \
                     socket's send buffer is full and the wire or the receiver \
                     is the constraint; small values beside a large \
                     velo_transport_egress_queue_wait_seconds mean the writer \
                     is starved or the queue is simply long. Published only by \
                     the coalescing writer of the TCP, UDS and QUIC transports — \
                     select on this series' presence, not on the `transport` \
                     label's value.",
                )
                .buckets(EGRESS_BUCKETS.to_vec()),
                &["transport"],
            )?,
        )?;
        let transport_rejections_total = register_collector(
            registry,
            CounterVec::new(
                Opts::new(
                    "velo_transport_rejections_total",
                    "Transport-level rejections and drops observed by Velo.",
                ),
                &["transport", "reason"],
            )?,
        )?;
        let transport_send_backpressure_total = register_collector(
            registry,
            CounterVec::new(
                Opts::new(
                    "velo_transport_send_backpressure_total",
                    "Sends that found the bounded per-target channel full and were queued in that target's admission gate.",
                ),
                &["transport"],
            )?,
        )?;
        let transport_unacknowledged_closes_total = register_collector(
            registry,
            CounterVec::new(
                Opts::new(
                    "velo_transport_unacknowledged_closes_total",
                    "Connections a writer closed before the peer acknowledged everything written, \
                     so frames written on them can be lost. QUIC only: the writer's wait for the \
                     acknowledgement at close ran out, or the connection ended another way than a \
                     close by the peer. Counts closes, not frames, because quinn does not say how \
                     much of a stream the peer acknowledged.",
                ),
                &["transport"],
            )?,
        )?;
        let transport_reply_reroutes_total = register_collector(
            registry,
            CounterVec::new(
                Opts::new(
                    "velo_transport_reply_reroutes_total",
                    "Replies that could not go back over the transport their request came in on, \
                     because this node has the caller registered without that transport, and \
                     went over this node's primary transport for the caller instead. `wanted` is the request's \
                     transport, `used` the one the reply took. Non-zero on an edge pinned to \
                     one transport means replies leave it.",
                ),
                &["wanted", "used"],
            )?,
        )?;
        let transport_registered_peers = register_collector(
            registry,
            GaugeVec::new(
                Opts::new(
                    "velo_transport_registered_peers",
                    "Registered peer count per transport.",
                ),
                &["transport"],
            )?,
        )?;
        let transport_active_connections = register_collector(
            registry,
            GaugeVec::new(
                Opts::new(
                    "velo_transport_active_connections",
                    "Active connection count per transport.",
                ),
                &["transport"],
            )?,
        )?;
        let messenger_handler_requests_total = register_collector(
            registry,
            CounterVec::new(
                Opts::new(
                    "velo_messenger_handler_requests_total",
                    "Messenger handler requests observed by Velo.",
                ),
                &["handler", "response_type", "outcome"],
            )?,
        )?;
        let messenger_handler_duration_seconds = register_collector(
            registry,
            HistogramVec::new(
                HistogramOpts::new(
                    "velo_messenger_handler_duration_seconds",
                    "Messenger handler execution time.",
                )
                .buckets(exponential_buckets(0.0005, 2.0, 16).map_err(|e| {
                    prometheus::Error::Msg(format!("invalid messenger histogram buckets: {e}"))
                })?),
                &["handler", "response_type", "outcome"],
            )?,
        )?;
        let messenger_handler_request_bytes_total = register_collector(
            registry,
            CounterVec::new(
                Opts::new(
                    "velo_messenger_handler_request_bytes_total",
                    "Messenger handler request payload bytes.",
                ),
                &["handler", "response_type"],
            )?,
        )?;
        let messenger_handler_response_bytes_total = register_collector(
            registry,
            CounterVec::new(
                Opts::new(
                    "velo_messenger_handler_response_bytes_total",
                    "Messenger handler response payload bytes.",
                ),
                &["handler", "response_type", "outcome"],
            )?,
        )?;
        let messenger_handler_in_flight = register_collector(
            registry,
            GaugeVec::new(
                Opts::new(
                    "velo_messenger_handler_in_flight",
                    "Messenger handlers currently executing.",
                ),
                &["handler"],
            )?,
        )?;
        let messenger_ordered_lanes = register_collector(
            registry,
            GaugeVec::new(
                Opts::new(
                    "velo_messenger_ordered_lanes",
                    "Live ordering lanes held by ordered-dispatch handlers.",
                ),
                &["handler"],
            )?,
        )?;
        let messenger_ordered_lane_depth = register_collector(
            registry,
            GaugeVec::new(
                Opts::new(
                    "velo_messenger_ordered_lane_depth",
                    "Messages enqueued on ordering lanes but not yet handled.",
                ),
                &["handler"],
            )?,
        )?;
        let messenger_ordered_lane_wait_seconds = register_collector(
            registry,
            HistogramVec::new(
                HistogramOpts::new(
                    "velo_messenger_ordered_lane_wait_seconds",
                    "Time a message waited on an ordering lane before its handler started.",
                )
                .buckets(exponential_buckets(0.0005, 2.0, 16).map_err(|e| {
                    prometheus::Error::Msg(format!("invalid ordered lane histogram buckets: {e}"))
                })?),
                &["handler"],
            )?,
        )?;
        let messenger_ordered_lanes_created_total = register_collector(
            registry,
            CounterVec::new(
                Opts::new(
                    "velo_messenger_ordered_lanes_created_total",
                    "Ordering lanes created. Subtracting the live lane gauge yields lanes reaped.",
                ),
                &["handler"],
            )?,
        )?;
        let messenger_dispatch_failures_total = register_collector(
            registry,
            CounterVec::new(
                Opts::new(
                    "velo_messenger_dispatch_failures_total",
                    "Messenger dispatch and response path failures.",
                ),
                &["stage", "reason"],
            )?,
        )?;
        let messenger_client_resolution_total = register_collector(
            registry,
            CounterVec::new(
                Opts::new(
                    "velo_messenger_client_resolution_total",
                    "Messenger client routing path outcomes.",
                ),
                &["path", "outcome"],
            )?,
        )?;
        let messenger_pending_responses = register_collector(
            registry,
            Gauge::with_opts(Opts::new(
                "velo_messenger_pending_responses",
                "Pending messenger response awaiters.",
            ))?,
        )?;
        let messenger_response_slot_exhausted_total = register_collector(
            registry,
            Counter::with_opts(Opts::new(
                "velo_messenger_response_slot_exhausted_total",
                "Response slot acquisitions that hit the per-worker capacity ceiling.",
            ))?,
        )?;
        let messenger_inbound_dequeued_total = register_collector(
            registry,
            Counter::with_opts(Opts::new(
                "velo_messenger_inbound_dequeued_total",
                "Messages the dispatch loop took off the messenger's inbound \
                 queue. Subtract this from velo_transport_frames_total{direction=\"inbound\",\
                 message_type=\"message\",outcome=\"accepted\"} to get that queue's \
                 depth — there is deliberately no gauge for it, because a \
                 sampled channel length reads the wrong number under exactly \
                 the load that makes the depth interesting. Sum the frame \
                 counter across transports before subtracting: it is per \
                 transport and this one is per instance. The identity holds \
                 while the instance is live — messages abandoned when a \
                 Timeout shutdown tears the dispatch loop down are never \
                 counted here, so from teardown onward the derived depth reads \
                 high by the abandoned count.",
            ))?,
        )?;
        let streaming_anchor_operations_total = register_collector(
            registry,
            CounterVec::new(
                Opts::new(
                    "velo_streaming_anchor_operations_total",
                    "Streaming control-plane operations observed by Velo.",
                ),
                &["operation", "outcome", "transport_scheme"],
            )?,
        )?;
        let streaming_anchor_operation_duration_seconds = register_collector(
            registry,
            HistogramVec::new(
                HistogramOpts::new(
                    "velo_streaming_anchor_operation_duration_seconds",
                    "Streaming control-plane operation duration.",
                )
                .buckets(exponential_buckets(0.0005, 2.0, 16).map_err(|e| {
                    prometheus::Error::Msg(format!("invalid streaming histogram buckets: {e}"))
                })?),
                &["operation", "outcome", "transport_scheme"],
            )?,
        )?;
        let streaming_anchor_attach_rtt_seconds = register_collector(
            registry,
            HistogramVec::new(
                HistogramOpts::new(
                    "velo_streaming_anchor_attach_rtt_seconds",
                    "Wall time a remote anchor attach spent in flight, measured \
                     by the sender across the round trip to either the \
                     _anchor_attach or _mpsc_anchor_attach handler — the two \
                     attach kinds share this one series, so a subtraction \
                     against it is a population average, not a per-kind \
                     reading. Its excess over \
                     velo_streaming_anchor_operation_duration_seconds\
                     {operation=\"attach\"} on the receiver, which both \
                     handlers record into as well, bounds that receiver's \
                     ingest queueing from above; the sender's own send path, \
                     both wire legs, the receiver's handler-spawn delay and \
                     the sender task's wake latency are inside the bracket \
                     too. The two are not directly comparable on their \
                     labels: this series' transport_scheme is the sender's \
                     own advertised-vs-answered view, which folds to \
                     \"unknown\" on an ordinary mixed-deployment negotiation \
                     rather than naming the key the receiver actually used, \
                     and the two histograms live in different registries on \
                     different nodes, so a comparison must sum both labels \
                     away rather than match on them, and covers only the \
                     outcome=\"success\" population.",
                )
                .buckets(ATTACH_RTT_BUCKETS.to_vec()),
                &["outcome", "transport_scheme"],
            )?,
        )?;
        let streaming_active_anchors = register_collector(
            registry,
            ActiveAnchorsGauge {
                gauge: Gauge::with_opts(Opts::new(
                    "velo_streaming_active_anchors",
                    "Anchors currently present in the streaming registry.",
                ))?,
                sources: std::sync::Arc::default(),
            },
        )?;
        let streaming_backpressure_total = register_collector(
            registry,
            CounterVec::new(
                Opts::new(
                    "velo_streaming_backpressure_total",
                    "Streaming backpressure events observed by Velo.",
                ),
                &["transport_scheme"],
            )?,
        )?;
        let streaming_reader_pump_backpressure_total = register_collector(
            registry,
            Counter::with_opts(Opts::new(
                "velo_streaming_reader_pump_backpressure_total",
                "Reader-pump forwards that hit the per-anchor frame channel's Full \
                 branch and fell through to send_async. Leading indicator of \
                 consumer-side saturation: this channel (bounded(256)) is the first \
                 to fill in the saturation cascade. Per-stream transports only: a \
                 messenger-mux stream has no reader pump (its consumer reads the \
                 slot buffer directly), so this never moves for it; watch \
                 velo_streaming_slot_credit_exhausted_total there, which the \
                 producer's node counts.",
            ))?,
        )?;
        let streaming_server_pump_backpressure_total = register_collector(
            registry,
            Counter::with_opts(Opts::new(
                "velo_streaming_server_pump_backpressure_total",
                "Server-side stream pump forwards that hit the bind-side frame \
                 channel's Full branch (bounded(4096)) and fell through to send_async. \
                 Ticks once the per-anchor channel is saturated and the transport-level \
                 channel begins to fill.",
            ))?,
        )?;
        let streaming_producer_send_backpressure_total = register_collector(
            registry,
            Counter::with_opts(Opts::new(
                "velo_streaming_producer_send_backpressure_total",
                "StreamSender::send calls that found the connect-side channel full \
                 and waited in send_async. The channel is 4096 deep on the \
                 per-stream path and C+1 deep under the mux, where it fills when \
                 the slot reaches its byte cap or the batcher waits on admission.",
            ))?,
        )?;
        let streaming_heartbeat_watchdog_firings_total = register_collector(
            registry,
            Counter::with_opts(Opts::new(
                "velo_streaming_heartbeat_watchdog_firings_total",
                "Heartbeat-watchdog firings: a session went DETECTION_MULTIPLIER × \
                 heartbeat_deadline with no data or heartbeat frames and was \
                 force-cleaned with a Dropped sentinel. Fired by the reader pump on a \
                 per-stream transport, where it is typically the lagging indicator of \
                 the cascade surfaced by the *_backpressure_total counters above. \
                 Fired by the stream watchdog on a single-sender messenger-mux \
                 stream, and only \
                 when nothing was delivered to the slot while its sender held data \
                 credit or had records waiting behind a sequence gap, so there \
                 it means silence upstream of the consumer (a dead or stalled \
                 producer, or a backlog on its egress or the peer link), never a \
                 consumer that fell behind. An MPSC anchor's reader pump, on any \
                 transport, does not record this counter.",
            ))?,
        )?;
        let streaming_unclaimed_bind_reaped_total = register_collector(
            registry,
            Counter::with_opts(Opts::new(
                "velo_streaming_unclaimed_bind_reaped_total",
                "Reap of a mux bind, by its stream watchdog or its consumer (a \
                 zero-RTT pre-bind, an ordinary attach whose peer never sent its \
                 OpenSlot, or an attach that \
                 adopted a pre-bind) whose accept window closed with no sender \
                 having claimed it. Distinct from the heartbeat-watchdog firing \
                 above: this is the accept window catching what the watchdog \
                 either cannot see yet (no sender exists) or would catch too \
                 late (the watchdog's threshold exceeds the accept window's \
                 remaining span, at heartbeat_interval >= 20s, give or take one \
                 credit_sweep_interval, since the accept window closes on the sweep \
                 tick).",
            ))?,
        )?;
        let streaming_egress_flushes_total = register_collector(
            registry,
            Counter::with_opts(Opts::new(
                "velo_streaming_egress_flushes_total",
                "Batches handed to the socket by the per-stream egress pump. \
                 Divide velo_streaming_frames_written_total by this for the \
                 coalescing ratio: 1.0 means every frame went out on its own, \
                 higher means frames are being packed together. This counts \
                 batches, not syscalls or TCP segments — write_all may loop \
                 over several underlying writes, a frame too large to pack is \
                 written segmented and still counts as one, and segmentation \
                 is the kernel's decision. Only batches that reached the wire \
                 are counted.",
            ))?,
        )?;
        let streaming_frames_written_total = register_collector(
            registry,
            Counter::with_opts(Opts::new(
                "velo_streaming_frames_written_total",
                "Logical stream frames written to the wire. See \
                 velo_streaming_egress_flushes_total for the coalescing ratio.",
            ))?,
        )?;

        // -- Messenger-mux metrics (see docs/src/concepts/batched-streaming.md § "Observability") --
        let streaming_mux_live_slots = register_collector(
            registry,
            Gauge::new(
                "velo_streaming_mux_live_slots",
                "Slots the messenger mux currently holds state for, counting \
                 both sides: an egress slot allocated by connect() and an \
                 ingress slot created by an OpenSlot record each add one. Must \
                 return to zero once every stream has torn down — a leaked slot \
                 leaks credit and byte budget for the life of the epoch, and \
                 unlike a leaked socket it is invisible to lsof.",
            )?,
        )?;
        let streaming_mux_reader_stall_total = register_collector(
            registry,
            Counter::with_opts(Opts::new(
                "velo_streaming_mux_reader_stall_total",
                "Records the applier could not try_send into a slot buffer that \
                 credit had already reserved space in. Should always be zero: a \
                 slot never has more than C frames outstanding against a C+1-deep \
                 buffer, so a non-zero value means the credit invariant is broken. \
                 A bug, not a tuning signal.",
            ))?,
        )?;
        let streaming_mux_generation_mismatch_total = register_collector(
            registry,
            Counter::with_opts(Opts::new(
                "velo_streaming_mux_generation_mismatch_total",
                "Records dropped because the slot index was live but at a \
                 different generation. This is dense slot reuse being caught: \
                 without the generation tag these records would have been \
                 delivered into whichever stream now occupies the index.",
            ))?,
        )?;
        let streaming_mux_records_dropped_total = register_collector(
            registry,
            CounterVec::new(
                Opts::new(
                    "velo_streaming_mux_records_dropped_total",
                    "Mux records discarded before delivery, by reason. \
                     stale_epoch and generation are the protocol working as \
                     designed across a reconnect or a slot reuse; unknown_slot \
                     and closed_slot mean a sender is talking about a stream \
                     this node does not have.",
                ),
                &["reason"],
            )?,
        )?;
        let streaming_mux_batches_total = register_collector(
            registry,
            CounterVec::new(
                Opts::new(
                    "velo_streaming_mux_batches_total",
                    "_stream_batch active messages packed (sent) or decoded \
                     (received) by the mux.",
                ),
                &["direction"],
            )?,
        )?;
        let streaming_mux_records_per_batch = register_collector(
            registry,
            HistogramVec::new(
                HistogramOpts::new(
                    "velo_streaming_mux_records_per_batch",
                    "Records carried by one _stream_batch, by direction. This \
                     is the multiplexing win expressed directly: 1.0 means the \
                     mux is paying protocol overhead for nothing. Every node \
                     both sends and receives batches — credit rides back on \
                     them — so an unlabelled sum here would mix a node's \
                     packing with its peers'.",
                )
                .buckets(exponential_buckets(1.0, 2.0, 12)?),
                &["direction"],
            )?,
        )?;
        let streaming_slot_credit_exhausted_total = register_collector(
            registry,
            Counter::with_opts(Opts::new(
                "velo_streaming_slot_credit_exhausted_total",
                "Times a slot ran out of data credit and its egress parked. \
                 Per-slot starvation, not peer-wide: other slots on the same \
                 batcher keep flowing, which is the property multiplexing has to \
                 buy back after giving up one socket per stream.",
            ))?,
        )?;
        let streaming_mux_rendezvous_singletons_total = register_collector(
            registry,
            Counter::with_opts(Opts::new(
                "velo_streaming_mux_rendezvous_singletons_total",
                "Records larger than the effective eager budget, sent alone in \
                 their batch so the messenger stages them through rendezvous. \
                 Each one pays a round trip and fences its own slot until the \
                 admission resolves; a rising rate means frames are outgrowing \
                 the target's eager budget.",
            ))?,
        )?;
        let streaming_mux_held_records = register_collector(
            registry,
            Gauge::new(
                "velo_streaming_mux_held_records",
                "Records sitting in per-slot ahead-of-sequence holds, waiting \
                 for a frame_seq gap to close. Non-zero only while a rendezvous \
                 singleton is outstanding, since that is the one path that can \
                 overtake the ordered lane.",
            )?,
        )?;
        let streaming_mux_withheld_records = register_collector(
            registry,
            Gauge::new(
                "velo_streaming_mux_withheld_records",
                "Records the egress batcher has pulled from producer inlets but \
                 may not send yet — a slot out of credit, or fencing a \
                 singleton (a rendezvous transfer, or an OpenSlot under \
                 MuxConfig::async_open_ack) whose admission has not resolved. \
                 Bounded per slot by the slot byte cap: at the cap the slot \
                 stops pulling from its inlet, and the producer's send waits.",
            )?,
        )?;
        let streaming_mux_staged_records = register_collector(
            registry,
            Gauge::new(
                "velo_streaming_mux_staged_records",
                "Records packed into batches the egress batchers have open but \
                 have not written. Transient under `FlushPolicy::Auto` with \
                 `on_admission` set, where every wake that stages anything \
                 besides credit replies ends in a write and a batch holding \
                 only credit replies is held for up to `MuxConfig::reply_linger`. \
                 Under `FlushPolicy::Manual`, or `Auto { on_admission: false, \
                 max_linger: None }` — the two policies with no timer of \
                 their own — a pending credit reply still holds the whole \
                 batch it is in for that same bound, data included, so a \
                 plateau beyond it is a producer that stopped calling \
                 `flush_batch` (under `Auto { max_linger: Some(_) }` instead, \
                 the same plateau means that window's own timer stalled). \
                 Bounded by the batch clamps, so it costs latency rather than \
                 memory.",
            )?,
        )?;
        let streaming_mux_control_refused_total = register_collector(
            registry,
            Counter::with_opts(Opts::new(
                "velo_streaming_mux_control_refused_total",
                "Coalesced control entries a peer batcher refused, for either of \
                 two reasons: a grant or close named a slot index this side \
                 never allocated, or a burst of `OpenSlot`s this side never \
                 admitted filled the bounded lane that carries their \
                 rejections. Either way the peer's own accounting is not at \
                 risk: a real held-slot credit or close reply is never refused. \
                 Not counted here: an ordinary stale-generation race, where a \
                 grant or close names an index this side allocated but at a \
                 generation that is not the one currently live there — that \
                 is dropped silently rather than signalled, since it is \
                 expected traffic rather than a hostile peer.",
            ))?,
        )?;
        let streaming_mux_hold_overflow_total = register_collector(
            registry,
            Counter::with_opts(Opts::new(
                "velo_streaming_mux_hold_overflow_total",
                "Slots closed because their ahead-of-sequence hold exceeded the \
                 credit or byte budget backing it. Scoped to the one slot: the \
                 peer's ordering lane and its other slots are untouched.",
            ))?,
        )?;
        let streaming_mux_epoch_deaths_total = register_collector(
            registry,
            Counter::with_opts(Opts::new(
                "velo_streaming_mux_epoch_deaths_total",
                "Peer epochs that died, each failing every live slot beneath it \
                 exactly once. Driven by a batch send that was never admitted, \
                 which is the only ordered per-target congestion and liveness \
                 signal the mux has.",
            ))?,
        )?;
        let streaming_mux_credit_reposted_total = register_collector(
            registry,
            Counter::with_opts(Opts::new(
                "velo_streaming_mux_credit_reposted_total",
                "Ingress credit that was minted into a batch the epoch then \
                 threw away, and handed back to the control state so a later \
                 batch re-advertises it. `take_pending_grant` zeroes the \
                 slot's `ungranted` at mint time, so without this the sender's \
                 window would shrink by the delta for the life of the slot.",
            ))?,
        )?;
        let streaming_mux_credit_lost_total = register_collector(
            registry,
            Counter::with_opts(Opts::new(
                "velo_streaming_mux_credit_lost_total",
                "Ingress credit from a discarded batch that reached neither \
                 the batcher's own control state nor the batcher that took the \
                 peer over. The sender's window for that slot is short by this \
                 much until the slot closes. Expected to stay at zero.",
            ))?,
        )?;
        let streaming_mux_batch_seq_gaps_total = register_collector(
            registry,
            Counter::with_opts(Opts::new(
                "velo_streaming_mux_batch_seq_gaps_total",
                "Batches missing between the expected and received batch_seq \
                 within one epoch. Reported and moved past — the mux does not \
                 retransmit — so this is the count of batches whose records the \
                 per-slot frame_seq machinery had to recover from. A batch that \
                 arrives after its successor was already counted as missing is \
                 not counted again: the meter keeps a high-water mark, so a \
                 reordered pair costs one, never a wrapped u32.",
            ))?,
        )?;
        let streaming_mux_drain_visits_total = register_collector(
            registry,
            Counter::with_opts(Opts::new(
                "velo_streaming_mux_drain_visits_total",
                "Credit reconciles the sweep task ran on one (peer, lane) because a \
                 consumer drained, counted once per walk actually performed. \
                 Wakes deferred by MuxConfig::drain_visit_floor are not counted \
                 until the walk they coalesced into runs, and the periodic \
                 sweep's own walks are not counted at all, so this divided by \
                 elapsed time is the doorbell's real visit rate and is \
                 bounded above by 1/drain_visit_floor per (peer, lane).",
            ))?,
        )?;
        let streaming_mux_records_sent_total = register_collector(
            registry,
            CounterVec::new(
                Opts::new(
                    "velo_streaming_mux_records_sent_total",
                    "Mux records a batcher packed for its peer, by record type \
                     — this series only ever describes what a node sends, so \
                     it carries no direction label of its own. Compared with \
                     velo_streaming_mux_batches_total{direction=\"sent\"} it \
                     says what those outbound batches are made of, which is \
                     the question a batch count alone cannot answer: a rise in \
                     small batches is either data arriving one record at a \
                     time or control flushed as it comes.",
                ),
                &["record_type"],
            )?,
        )?;
        let streaming_mux_batcher_wakes_total = register_collector(
            registry,
            CounterVec::new(
                Opts::new(
                    "velo_streaming_mux_batcher_wakes_total",
                    "Wakes of the per-peer batcher tasks, by what woke them: a \
                     producer's open, coalesced control, a queued record, a \
                     departed producer, or the linger timer. This attributes \
                     what woke the task, not what it wrote: one wake can \
                     still write more than one batch (a size clamp or an \
                     oversized record flushes inline), and a batch held open \
                     only by `MuxConfig::reply_linger` writes on the first \
                     end-of-wake check after the window elapses — a `linger` \
                     wake only when the batcher was otherwise idle at the \
                     deadline, a `control` or `frame` wake when one arrives \
                     first (measured 21-30% linger on the tier-3 frontend).",
                ),
                &["source"],
            )?,
        )?;

        // -- Rendezvous metrics --
        let rendezvous_operations_total = register_collector(
            registry,
            CounterVec::new(
                Opts::new(
                    "velo_rendezvous_operations_total",
                    "Rendezvous operations observed by Velo.",
                ),
                &["operation", "outcome"],
            )?,
        )?;
        let rendezvous_operation_duration_seconds = register_collector(
            registry,
            HistogramVec::new(
                HistogramOpts::new(
                    "velo_rendezvous_operation_duration_seconds",
                    "Duration of rendezvous operations.",
                )
                .buckets(exponential_buckets(0.0005, 2.0, 20)?),
                &["operation", "outcome"],
            )?,
        )?;
        let rendezvous_bytes_total = register_collector(
            registry,
            CounterVec::new(
                Opts::new(
                    "velo_rendezvous_bytes_total",
                    "Total bytes transferred via rendezvous.",
                ),
                &["operation"],
            )?,
        )?;
        let rendezvous_active_slots = register_collector(
            registry,
            Gauge::new(
                "velo_rendezvous_active_slots",
                "Number of data slots currently staged in the rendezvous registry.",
            )?,
        )?;
        let rendezvous_chunked_leases_reaped_total = register_collector(
            registry,
            Counter::new(
                "velo_rendezvous_chunked_leases_reaped_total",
                "Chunked leases force-released after their deadline passed, because no pull \
                 renewed them and their consumer did not end them.",
            )?,
        )?;

        #[cfg(all(target_os = "linux", feature = "ucx"))]
        let rdma_registered_bytes = register_collector(
            registry,
            Gauge::new(
                "velo_rdma_registered_bytes",
                "Bytes currently registered for RDMA.",
            )?,
        )?;
        #[cfg(all(target_os = "linux", feature = "ucx"))]
        let rdma_registrations_total = register_collector(
            registry,
            CounterVec::new(
                Opts::new(
                    "velo_rdma_registrations_total",
                    "RDMA memory registrations performed by Velo.",
                ),
                &["kind"],
            )?,
        )?;
        #[cfg(all(target_os = "linux", feature = "ucx"))]
        let rdma_live_regions = register_collector(
            registry,
            Gauge::new(
                "velo_rdma_live_regions",
                "Memory regions the RDMA backend currently holds registered.",
            )?,
        )?;
        #[cfg(all(target_os = "linux", feature = "ucx"))]
        let rdma_arena_bytes = register_collector(
            registry,
            GaugeVec::new(
                Opts::new(
                    "velo_rdma_arena_bytes",
                    "Size of the RDMA arena, by the pages asked for: thp or base.",
                ),
                &["tier"],
            )?,
        )?;
        #[cfg(all(target_os = "linux", feature = "ucx"))]
        let rdma_arena_huge_page_bytes = register_collector(
            registry,
            Gauge::new(
                "velo_rdma_arena_huge_page_bytes",
                "Bytes of the RDMA arena that huge pages back, read from smaps at build.",
            )?,
        )?;
        #[cfg(all(target_os = "linux", feature = "ucx"))]
        let rendezvous_rdma_path_total = register_collector(
            registry,
            CounterVec::new(
                Opts::new(
                    "velo_rendezvous_rdma_path_total",
                    "Rendezvous path decisions, by the path chosen and the reason. Owner and consumer both record, so one transfer can count more than once.",
                ),
                &["path", "reason"],
            )?,
        )?;
        #[cfg(all(target_os = "linux", feature = "ucx"))]
        let rendezvous_rdma_get_duration_seconds = register_collector(
            registry,
            Histogram::with_opts(
                HistogramOpts::new(
                    "velo_rendezvous_rdma_get_duration_seconds",
                    "Duration of the RDMA GET inside a rendezvous get, excluding the acquire \
                     round trip.",
                )
                .buckets(exponential_buckets(0.00005, 2.0, 20)?),
            )?,
        )?;
        #[cfg(all(target_os = "linux", feature = "ucx"))]
        let rendezvous_rdma_leases_reaped_total = register_collector(
            registry,
            Counter::new(
                "velo_rendezvous_rdma_leases_reaped_total",
                "RDMA leases force-released after their deadline passed, by the owner-side RDMA \
                 reaper or by the store's sweep.",
            )?,
        )?;

        Ok(Self {
            transport_frames_total,
            transport_frame_bytes_total,
            transport_frames_written_total,
            transport_egress_queue_wait_seconds,
            transport_write_duration_seconds,
            transport_rejections_total,
            transport_send_backpressure_total,
            transport_unacknowledged_closes_total,
            transport_reply_reroutes_total,
            transport_registered_peers,
            transport_active_connections,
            messenger_handler_requests_total,
            messenger_handler_duration_seconds,
            messenger_handler_request_bytes_total,
            messenger_handler_response_bytes_total,
            messenger_handler_in_flight,
            messenger_ordered_lanes,
            messenger_ordered_lane_depth,
            messenger_ordered_lane_wait_seconds,
            messenger_ordered_lanes_created_total,
            messenger_dispatch_failures_total,
            messenger_client_resolution_total,
            messenger_pending_responses,
            messenger_inbound_dequeued_total,
            messenger_response_slot_exhausted_total,
            streaming_anchor_operations_total,
            streaming_anchor_operation_duration_seconds,
            streaming_anchor_attach_rtt_seconds,
            streaming_active_anchors,
            streaming_backpressure_total,
            streaming_reader_pump_backpressure_total,
            streaming_server_pump_backpressure_total,
            streaming_producer_send_backpressure_total,
            streaming_heartbeat_watchdog_firings_total,
            streaming_unclaimed_bind_reaped_total,
            streaming_egress_flushes_total,
            streaming_frames_written_total,
            streaming_mux_live_slots,
            streaming_mux_reader_stall_total,
            streaming_mux_generation_mismatch_total,
            streaming_mux_records_dropped_total,
            streaming_mux_batches_total,
            streaming_mux_records_per_batch,
            streaming_slot_credit_exhausted_total,
            streaming_mux_rendezvous_singletons_total,
            streaming_mux_held_records,
            streaming_mux_withheld_records,
            streaming_mux_staged_records,
            streaming_mux_hold_overflow_total,
            streaming_mux_control_refused_total,
            streaming_mux_epoch_deaths_total,
            streaming_mux_credit_reposted_total,
            streaming_mux_credit_lost_total,
            streaming_mux_batch_seq_gaps_total,
            streaming_mux_drain_visits_total,
            streaming_mux_records_sent_total,
            streaming_mux_batcher_wakes_total,
            rendezvous_operations_total,
            rendezvous_operation_duration_seconds,
            rendezvous_bytes_total,
            rendezvous_active_slots,
            rendezvous_chunked_leases_reaped_total,
            #[cfg(all(target_os = "linux", feature = "ucx"))]
            rdma_registered_bytes,
            #[cfg(all(target_os = "linux", feature = "ucx"))]
            rdma_registrations_total,
            #[cfg(all(target_os = "linux", feature = "ucx"))]
            rdma_live_regions,
            #[cfg(all(target_os = "linux", feature = "ucx"))]
            rdma_arena_bytes,
            #[cfg(all(target_os = "linux", feature = "ucx"))]
            rdma_arena_huge_page_bytes,
            #[cfg(all(target_os = "linux", feature = "ucx"))]
            rendezvous_rdma_path_total,
            #[cfg(all(target_os = "linux", feature = "ucx"))]
            rendezvous_rdma_get_duration_seconds,
            #[cfg(all(target_os = "linux", feature = "ucx"))]
            rendezvous_rdma_leases_reaped_total,
        })
    }

    /// Returns `true` when a handler should emit generic per-handler series.
    pub fn should_track_handler(handler: &str) -> bool {
        !handler.starts_with('_')
    }

    /// Bind transport collectors for a specific transport label.
    pub fn bind_transport(&self, transport: &str) -> TransportMetricsHandle {
        let transport = transport.to_string();
        let transport_label = transport.as_str();

        let accepted_frames = std::array::from_fn(|direction_idx| {
            std::array::from_fn(|message_type_idx| {
                self.transport_frames_total.with_label_values(&[
                    transport_label,
                    TRANSPORT_DIRECTIONS[direction_idx],
                    TRANSPORT_MESSAGE_TYPES[message_type_idx],
                    "accepted",
                ])
            })
        });

        let frame_bytes = std::array::from_fn(|direction_idx| {
            std::array::from_fn(|message_type_idx| {
                self.transport_frame_bytes_total.with_label_values(&[
                    transport_label,
                    TRANSPORT_DIRECTIONS[direction_idx],
                    TRANSPORT_MESSAGE_TYPES[message_type_idx],
                ])
            })
        });

        TransportMetricsHandle {
            transport_frames_total: self.transport_frames_total.clone(),
            transport_frame_bytes_total: self.transport_frame_bytes_total.clone(),
            transport_frames_written_total: self.transport_frames_written_total.clone(),
            transport_egress_queue_wait_seconds: self.transport_egress_queue_wait_seconds.clone(),
            transport_write_duration_seconds: self.transport_write_duration_seconds.clone(),
            transport: transport.clone(),
            accepted_frames,
            frame_bytes,
            egress: OnceLock::new(),
            registered_peers: self
                .transport_registered_peers
                .with_label_values(&[transport_label]),
            active_connections: self
                .transport_active_connections
                .with_label_values(&[transport_label]),
            send_error: self
                .transport_rejections_total
                .with_label_values(&[transport_label, "send_error"]),
            drain_rejected: self
                .transport_rejections_total
                .with_label_values(&[transport_label, "drain_rejected"]),
            decode_error: self
                .transport_rejections_total
                .with_label_values(&[transport_label, "decode_error"]),
            route_failed: self
                .transport_rejections_total
                .with_label_values(&[transport_label, "route_failed"]),
            missing_headers: self
                .transport_rejections_total
                .with_label_values(&[transport_label, "missing_headers"]),
            missing_type: self
                .transport_rejections_total
                .with_label_values(&[transport_label, "missing_type"]),
            invalid_type: self
                .transport_rejections_total
                .with_label_values(&[transport_label, "invalid_type"]),
            invalid_header_length: self
                .transport_rejections_total
                .with_label_values(&[transport_label, "invalid_header_length"]),
            truncated_frame: self
                .transport_rejections_total
                .with_label_values(&[transport_label, "truncated_frame"]),
            drain_reply_build_failed: self
                .transport_rejections_total
                .with_label_values(&[transport_label, "drain_reply_build_failed"]),
            send_backpressure: self
                .transport_send_backpressure_total
                .with_label_values(&[transport_label]),
            unacknowledged_closes: self
                .transport_unacknowledged_closes_total
                .with_label_values(&[transport_label]),
        }
    }

    /// Bind per-handler collectors for a specific handler label.
    pub(crate) fn bind_handler(&self, handler: &str) -> Option<HandlerMetricsHandle> {
        if !Self::should_track_handler(handler) {
            return None;
        }

        let response_types = std::array::from_fn(|response_idx| HandlerResponseMetrics {
            request_bytes: self
                .messenger_handler_request_bytes_total
                .with_label_values(&[handler, HANDLER_RESPONSE_TYPES[response_idx]]),
            outcomes: std::array::from_fn(|outcome_idx| HandlerOutcomeMetrics {
                requests: self.messenger_handler_requests_total.with_label_values(&[
                    handler,
                    HANDLER_RESPONSE_TYPES[response_idx],
                    HANDLER_OUTCOMES[outcome_idx],
                ]),
                duration: self.messenger_handler_duration_seconds.with_label_values(&[
                    handler,
                    HANDLER_RESPONSE_TYPES[response_idx],
                    HANDLER_OUTCOMES[outcome_idx],
                ]),
                response_bytes: self
                    .messenger_handler_response_bytes_total
                    .with_label_values(&[
                        handler,
                        HANDLER_RESPONSE_TYPES[response_idx],
                        HANDLER_OUTCOMES[outcome_idx],
                    ]),
            }),
        });

        Some(HandlerMetricsHandle {
            in_flight: self
                .messenger_handler_in_flight
                .with_label_values(&[handler]),
            response_types,
        })
    }

    /// Bind ordered-dispatch collectors for a specific handler label.
    ///
    /// Applies the same `_`-prefix filter as [`Self::bind_handler`], with one
    /// exception: the messenger mux's batch handlers, `_stream_batch` and
    /// `_stream_batch.1` to `_stream_batch.15`, one per mux lane. They carry
    /// every streamed record, so filtering them out leaves the lane depth and
    /// wait series dark on the one path they are worth having for, and the
    /// reason the series exist at all. Sixteen label values at most.
    ///
    /// The exception is scoped to ordered dispatch. Per-handler request,
    /// duration and byte series stay off for every `_` handler, because those
    /// are per-handler cardinality that system traffic should not add to.
    pub(crate) fn bind_ordered_dispatcher(&self, handler: &str) -> Option<OrderedMetricsHandle> {
        if !Self::should_track_handler(handler)
            && !crate::streaming::messenger_mux::is_batch_handler(handler)
        {
            return None;
        }

        Some(OrderedMetricsHandle {
            lanes: self.messenger_ordered_lanes.with_label_values(&[handler]),
            lane_depth: self
                .messenger_ordered_lane_depth
                .with_label_values(&[handler]),
            lane_wait: self
                .messenger_ordered_lane_wait_seconds
                .with_label_values(&[handler]),
            lanes_created: self
                .messenger_ordered_lanes_created_total
                .with_label_values(&[handler]),
        })
    }

    /// Bind the messenger-mux collectors into one handle.
    ///
    /// The mux takes this once at construction and clones it into the per-peer
    /// batchers and the `_stream_batch` ingress lane, so the hot paths hold
    /// concrete collectors instead of resolving label values per record.
    pub(crate) fn bind_mux(&self) -> MuxMetricsHandle {
        use crate::streaming::messenger_mux::protocol::RECORD_TYPE_LABELS;

        let records_sent = std::array::from_fn(|index| {
            self.streaming_mux_records_sent_total
                .with_label_values(&[RECORD_TYPE_LABELS[index]])
        });
        let batcher_wakes = std::array::from_fn(|index| {
            self.streaming_mux_batcher_wakes_total
                .with_label_values(&[MUX_WAKE_SOURCES[index]])
        });

        MuxMetricsHandle {
            live_slots: self.streaming_mux_live_slots.clone(),
            reader_stall_total: self.streaming_mux_reader_stall_total.clone(),
            generation_mismatch_total: self.streaming_mux_generation_mismatch_total.clone(),
            records_dropped_total: self.streaming_mux_records_dropped_total.clone(),
            batches_total: MuxDirection::ALL.map(|direction| {
                self.streaming_mux_batches_total
                    .with_label_values(&[direction.as_str()])
            }),
            records_per_batch: MuxDirection::ALL.map(|direction| {
                self.streaming_mux_records_per_batch
                    .with_label_values(&[direction.as_str()])
            }),
            credit_exhausted_total: self.streaming_slot_credit_exhausted_total.clone(),
            rendezvous_singletons_total: self.streaming_mux_rendezvous_singletons_total.clone(),
            held_records: self.streaming_mux_held_records.clone(),
            withheld_records: self.streaming_mux_withheld_records.clone(),
            staged_records: self.streaming_mux_staged_records.clone(),
            hold_overflow_total: self.streaming_mux_hold_overflow_total.clone(),
            control_refused_total: self.streaming_mux_control_refused_total.clone(),
            epoch_deaths_total: self.streaming_mux_epoch_deaths_total.clone(),
            credit_reposted_total: self.streaming_mux_credit_reposted_total.clone(),
            credit_lost_total: self.streaming_mux_credit_lost_total.clone(),
            batch_seq_gaps_total: self.streaming_mux_batch_seq_gaps_total.clone(),
            drain_visits_total: self.streaming_mux_drain_visits_total.clone(),
            records_sent,
            batcher_wakes,
        }
    }

    /// The reroute counter for one (wanted, used) pair, for the backend to
    /// bind once and keep: a reply that went over this node's primary for the
    /// caller, not over the transport its request came in on.
    pub(crate) fn reply_reroute_counter(&self, wanted: &str, used: &str) -> prometheus::Counter {
        self.transport_reply_reroutes_total
            .with_label_values(&[wanted, used])
    }

    /// Record a messenger dispatch failure.
    pub(crate) fn record_dispatch_failure(&self, failure: DispatchFailure) {
        let (stage, reason) = failure.as_stage_reason();
        self.messenger_dispatch_failures_total
            .with_label_values(&[stage, reason])
            .inc();
    }

    /// Record a client routing path outcome.
    pub(crate) fn record_client_resolution(&self, resolution: ClientResolution) {
        let (path, outcome) = resolution.as_path_outcome();
        self.messenger_client_resolution_total
            .with_label_values(&[path, outcome])
            .inc();
    }

    /// Count one more response slot held. The gauge moves by one in a single
    /// atomic step, so concurrent sends and drops cannot leave a stale value
    /// last, as setting it from a count read in a separate step could.
    pub(crate) fn inc_pending_responses(&self) {
        self.messenger_pending_responses.inc();
    }

    /// Count one response slot freed. See [`Self::inc_pending_responses`].
    pub(crate) fn dec_pending_responses(&self) {
        self.messenger_pending_responses.dec();
    }

    /// Record a response-slot acquisition that hit the per-worker capacity
    /// ceiling. Fired once per failed acquisition, whether the caller
    /// fail-fasts via `register_outcome` or falls through to the async
    /// backpressure path.
    pub(crate) fn inc_response_slot_exhausted(&self) {
        self.messenger_response_slot_exhausted_total.inc();
    }

    /// The inbound-dequeue counter itself, for the messenger's dispatch loop.
    ///
    /// Handed out rather than wrapped in a `record_*` method so the loop
    /// resolves the collector once, outside itself: it is the single consumer
    /// of `message_rx` and every message on the node passes through it.
    pub(crate) fn bind_inbound_dequeued(&self) -> Counter {
        self.messenger_inbound_dequeued_total.clone()
    }

    /// Record the wall time one remote anchor attach spent in flight.
    ///
    /// Deliberately separate from [`Self::record_streaming_operation`]: that
    /// one is stamped inside the *receiving* handler and answers "how long did
    /// the handler take", while this is stamped by the *sender* around the
    /// round trip and answers "how long did the caller wait". The gap between
    /// them is an upper bound on the receiver's ingest queueing — it also
    /// carries both wire legs, the handler-spawn delay and the sender task's
    /// own wake latency — and bounding that queueing is the only reason to
    /// carry both.
    pub(crate) fn record_attach_rtt(
        &self,
        outcome: HandlerOutcome,
        transport_scheme: &str,
        elapsed: Duration,
    ) {
        self.streaming_anchor_attach_rtt_seconds
            .with_label_values(&[outcome.as_str(), transport_scheme])
            .observe(elapsed.as_secs_f64());
    }

    /// Record a streaming control-plane operation.
    pub(crate) fn record_streaming_operation(
        &self,
        operation: StreamingOp,
        outcome: HandlerOutcome,
        transport_scheme: &str,
        elapsed: Duration,
    ) {
        self.streaming_anchor_operations_total
            .with_label_values(&[operation.as_str(), outcome.as_str(), transport_scheme])
            .inc();
        self.streaming_anchor_operation_duration_seconds
            .with_label_values(&[operation.as_str(), outcome.as_str(), transport_scheme])
            .observe(elapsed.as_secs_f64());
    }

    /// Count `source` into `velo_streaming_active_anchors` whenever it is
    /// scraped. An anchor manager adds its registries once, when it is built.
    pub(crate) fn add_active_anchor_source(
        &self,
        source: impl Fn() -> Option<usize> + Send + Sync + 'static,
    ) {
        self.streaming_active_anchors
            .sources
            .lock()
            .push(Box::new(source));
    }

    /// Record a streaming backpressure event.
    #[allow(dead_code)]
    pub(crate) fn record_streaming_backpressure(&self, transport_scheme: &str) {
        self.streaming_backpressure_total
            .with_label_values(&[transport_scheme])
            .inc();
    }

    /// Record reader-pump backpressure: the per-anchor frame channel's
    /// `try_send` returned `Full` and we fell through to `send_async`.
    /// Leading indicator of consumer-side saturation. Per-stream transports
    /// only; a mux stream has no reader pump.
    pub(crate) fn record_reader_pump_backpressure(&self) {
        self.streaming_reader_pump_backpressure_total.inc();
    }

    /// Record server-side stream pump backpressure: the bind-side frame
    /// channel's `try_send` returned `Full`. Ticks once the per-anchor
    /// channel is saturated and the transport-level channel is filling.
    pub(crate) fn record_server_pump_backpressure(&self) {
        self.streaming_server_pump_backpressure_total.inc();
    }

    /// Record producer-side send backpressure: a `StreamSender::send` saw
    /// the connect-side channel `Full` and fell through to `send_async`.
    pub(crate) fn record_producer_send_backpressure(&self) {
        self.streaming_producer_send_backpressure_total.inc();
    }

    /// Record a heartbeat-watchdog firing in the reader pump or the mux's
    /// stream watchdog.
    pub(crate) fn record_heartbeat_watchdog_firing(&self) {
        self.streaming_heartbeat_watchdog_firings_total.inc();
    }

    /// Record the stream watchdog or consumer reaping a mux bind whose accept
    /// window closed with no sender having claimed it. See
    /// [`record_heartbeat_watchdog_firing`](Self::record_heartbeat_watchdog_firing)
    /// for the sibling reaper this one is not: that one fires once a sender's
    /// silence outlasts its tolerance, this one fires when no sender ever
    /// showed up (or adopted a pre-bind and then never sent its `OpenSlot`)
    /// before the mux gave the slot back.
    pub(crate) fn record_unclaimed_bind_reaped(&self) {
        self.streaming_unclaimed_bind_reaped_total.inc();
    }

    /// Record one batch reaching the wire on the streaming egress path,
    /// carrying `frames` logical frames.
    ///
    /// `frames_written / egress_flushes` is the coalescing ratio — the direct
    /// measure of how much write coalescing is buying, and the number to check
    /// before investing in the full multiplexed protocol. See
    /// `docs/src/concepts/batched-streaming.md`.
    ///
    /// A batch is a unit of coalescing, not a syscall: a frame too large to
    /// pack is written segmented and still counts once, with `frames = 1`. Only
    /// called for batches that reached the wire, so a failed write contributes
    /// to neither counter.
    pub(crate) fn record_streaming_egress_flush(&self, frames: usize) {
        self.streaming_egress_flushes_total.inc();
        self.streaming_frames_written_total.inc_by(frames as f64);
    }

    /// Record a rendezvous operation (register, get, release, etc.).
    pub(crate) fn record_rendezvous_operation(
        &self,
        operation: RendezvousOp,
        outcome: HandlerOutcome,
        elapsed: Duration,
    ) {
        self.rendezvous_operations_total
            .with_label_values(&[operation.as_str(), outcome.as_str()])
            .inc();
        self.rendezvous_operation_duration_seconds
            .with_label_values(&[operation.as_str(), outcome.as_str()])
            .observe(elapsed.as_secs_f64());
    }

    /// Record bytes transferred via rendezvous.
    pub(crate) fn record_rendezvous_bytes(&self, operation: RendezvousOp, bytes: usize) {
        self.rendezvous_bytes_total
            .with_label_values(&[operation.as_str()])
            .inc_by(bytes as f64);
    }

    /// Set the number of active rendezvous slots.
    /// Publish the current registered-byte total.
    ///
    /// A gauge rather than a counter pair: registration is not monotonic, and
    /// the number that matters operationally is how much is pinned right now
    /// against the configured budget and against `RLIMIT_MEMLOCK`.
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    pub(crate) fn set_rdma_registered_bytes(&self, bytes: u64) {
        self.rdma_registered_bytes.set(bytes as f64);
    }

    /// Count one registration, labelled by which path produced it.
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    pub(crate) fn record_rdma_registration(&self, kind: RdmaRegistrationKind) {
        self.rdma_registrations_total
            .with_label_values(&[kind.as_str()])
            .inc();
    }

    /// Count one more staged slot. The gauge moves by one in a single atomic
    /// step, so concurrent registrations and frees cannot leave a stale value
    /// last, as setting it from a count read in a separate step could.
    pub(crate) fn inc_rendezvous_active_slots(&self) {
        self.rendezvous_active_slots.inc();
    }

    /// Count one staged slot freed. See [`Self::inc_rendezvous_active_slots`].
    pub(crate) fn dec_rendezvous_active_slots(&self) {
        self.rendezvous_active_slots.dec();
    }

    /// Count `slots` staged slots out at once, when their store is dropped.
    pub(crate) fn sub_rendezvous_active_slots(&self, slots: usize) {
        self.rendezvous_active_slots.sub(slots as f64);
    }

    /// Count chunked leases a sweep had to force-release.
    ///
    /// Non-zero means consumers stopped pulling without ending their leases:
    /// the acquire answer was lost, the `get` was cancelled before it, the
    /// consumer stopped, or it kept the lease idle. The reap is a release, so
    /// it can free the owner's data.
    pub(crate) fn record_rendezvous_chunked_leases_reaped(&self, leases: usize) {
        self.rendezvous_chunked_leases_reaped_total
            .inc_by(leases as f64);
    }

    /// Publish how many regions the backend currently holds registered.
    ///
    /// The backend's own count, not this side's bookkeeping. Sampled by the
    /// lease reaper's tick, so the gauge reads current at scrape time.
    ///
    /// Note what is *not* published beside it: the count of unpacked remote
    /// keys. That is a UCX-level concept living behind the backend seam (D12),
    /// and widening the trait to reach it would put a backend-specific idea
    /// into the interface a NIXL or libfabric provider has to implement.
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    pub(crate) fn set_rdma_live_regions(&self, regions: usize) {
        self.rdma_live_regions.set(regions as f64);
    }

    /// Count an arena in: its size under the pages it asked for, and the
    /// bytes huge pages back. Added when the arena is mapped and taken out
    /// when it closes, so instances that share this `VeloMetrics` sum their
    /// arenas.
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    pub(crate) fn add_rdma_arena(
        &self,
        tier: crate::rendezvous::rdma::memory::PageTier,
        bytes: u64,
        huge_page_bytes: u64,
    ) {
        self.rdma_arena_bytes
            .with_label_values(&[tier.as_str()])
            .add(bytes as f64);
        self.rdma_arena_huge_page_bytes.add(huge_page_bytes as f64);
    }

    /// Count a closed arena out, with the values
    /// [`add_rdma_arena`](Self::add_rdma_arena) counted in. Setting the
    /// gauges to zero instead hid the arenas of the instances still running.
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    pub(crate) fn remove_rdma_arena(
        &self,
        tier: crate::rendezvous::rdma::memory::PageTier,
        bytes: u64,
        huge_page_bytes: u64,
    ) {
        self.rdma_arena_bytes
            .with_label_values(&[tier.as_str()])
            .sub(bytes as f64);
        self.rdma_arena_huge_page_bytes.sub(huge_page_bytes as f64);
    }

    /// Count one rendezvous transfer by the path it took and what decided it.
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    pub(crate) fn record_rendezvous_rdma_path(&self, reason: RdmaPathReason) {
        self.rendezvous_rdma_path_total
            .with_label_values(&[reason.path(), reason.as_str()])
            .inc();
    }

    /// Record how long an RDMA GET took, excluding the acquire round trip.
    ///
    /// Deliberately narrower than `velo_rendezvous_operation_duration_seconds`:
    /// that one covers the whole `get`, and the question this phase has to be
    /// able to answer is what the *transfer* costs once the control plane is
    /// out of the way.
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    pub(crate) fn record_rendezvous_rdma_get(&self, duration: std::time::Duration) {
        self.rendezvous_rdma_get_duration_seconds
            .observe(duration.as_secs_f64());
    }

    /// Count leases the reaper had to force-release.
    ///
    /// Non-zero means consumers are holding RDMA leases past their deadline —
    /// crashed mid-transfer, or too slow and not renewing. Either way the owner
    /// is reclaiming slots somebody else believes they still hold, which is a
    /// fact worth alerting on rather than one to find in a log.
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    pub(crate) fn record_rendezvous_rdma_leases_reaped(&self, leases: usize) {
        self.rendezvous_rdma_leases_reaped_total
            .inc_by(leases as f64);
    }
}

// ---------------------------------------------------------------------------
// Distributed tracing (optional)
// ---------------------------------------------------------------------------

#[cfg(feature = "distributed-tracing")]
struct HeaderInjector<'a> {
    headers: &'a mut HashMap<String, String>,
}

#[cfg(feature = "distributed-tracing")]
impl Injector for HeaderInjector<'_> {
    fn set(&mut self, key: &str, value: String) {
        self.headers.insert(key.to_string(), value);
    }
}

#[cfg(feature = "distributed-tracing")]
struct HeaderExtractor<'a> {
    headers: &'a HashMap<String, String>,
}

#[cfg(feature = "distributed-tracing")]
impl Extractor for HeaderExtractor<'_> {
    fn get(&self, key: &str) -> Option<&str> {
        self.headers.get(key).map(String::as_str)
    }

    fn keys(&self) -> Vec<&str> {
        self.headers.keys().map(String::as_str).collect()
    }
}

/// Inject the current OpenTelemetry context into message headers.
#[cfg(feature = "distributed-tracing")]
pub fn inject_current_context(headers: &mut Option<HashMap<String, String>>) {
    let map = headers.get_or_insert_with(HashMap::new);
    opentelemetry::global::get_text_map_propagator(|propagator| {
        let mut injector = HeaderInjector { headers: map };
        propagator.inject_context(&opentelemetry::Context::current(), &mut injector);
    });
}

/// Apply an extracted OpenTelemetry parent context to a tracing span.
#[cfg(feature = "distributed-tracing")]
pub fn apply_remote_parent(span: &tracing::Span, headers: Option<&HashMap<String, String>>) {
    let Some(headers) = headers else {
        return;
    };

    opentelemetry::global::get_text_map_propagator(|propagator| {
        let extractor = HeaderExtractor { headers };
        let parent = propagator.extract(&extractor);
        let _ = span.set_parent(parent);
    });
}

// ---------------------------------------------------------------------------
// Test helpers (available via `features = ["test-helpers"]`)
// ---------------------------------------------------------------------------

/// Metric extraction utilities for integration tests.
///
/// Enable with `velo-observability = { ..., features = ["test-helpers"] }` in
/// `[dev-dependencies]`.
#[cfg(any(test, feature = "test-helpers"))]
#[doc(hidden)]
pub mod test_helpers {
    use prometheus::Registry;
    use prometheus::proto::MetricFamily;

    /// A snapshot of all metric families gathered from a [`Registry`].
    ///
    /// Provides typed accessors for counter, gauge, and histogram values
    /// filtered by metric name and label set.
    pub struct MetricSnapshot(Vec<MetricFamily>);

    impl MetricSnapshot {
        /// Gather all metrics from `registry` into a queryable snapshot.
        pub fn from_registry(registry: &Registry) -> Self {
            Self(registry.gather())
        }

        /// Counter value for `name` with the given label pairs, or 0.0 if absent.
        pub fn counter(&self, name: &str, labels: &[(&str, &str)]) -> f64 {
            self.find_metric(name, labels)
                .map(|m| m.get_counter().value())
                .unwrap_or(0.0)
        }

        /// Sum of every counter series of `name` whose labels are a superset of
        /// `labels`, or 0.0 if none match.
        ///
        /// [`Self::counter`] returns the *first* matching series, which is the
        /// wrong reading for a family that is partitioned by a label the caller
        /// does not want to pin — `velo_transport_frames_written_total` is per
        /// `message_type`, and the conservation identity it takes part in is a
        /// statement about the whole family.
        pub fn counter_sum(&self, name: &str, labels: &[(&str, &str)]) -> f64 {
            self.0
                .iter()
                .filter(|family| family.name() == name)
                .flat_map(|family| family.get_metric().iter())
                .filter(|metric| labels_match(metric, labels))
                .map(|metric| metric.get_counter().value())
                .sum()
        }

        /// Gauge value for `name` with the given label pairs, or 0.0 if absent.
        pub fn gauge(&self, name: &str, labels: &[(&str, &str)]) -> f64 {
            self.find_metric(name, labels)
                .map(|m| m.get_gauge().value())
                .unwrap_or(0.0)
        }

        /// Histogram sample count for `name` with the given label pairs, or 0 if absent.
        pub fn histogram_count(&self, name: &str, labels: &[(&str, &str)]) -> u64 {
            self.find_metric(name, labels)
                .map(|m| m.get_histogram().sample_count())
                .unwrap_or(0)
        }

        /// Histogram sample sum for `name` with the given label pairs, or 0.0 if absent.
        pub fn histogram_sum(&self, name: &str, labels: &[(&str, &str)]) -> f64 {
            self.find_metric(name, labels)
                .map(|m| m.get_histogram().sample_sum())
                .unwrap_or(0.0)
        }

        /// Sum of every histogram series' sample count for `name` whose labels
        /// are a superset of `labels`, or 0 if none match.
        ///
        /// [`Self::histogram_count`] returns the *first* matching series, the
        /// same trap [`Self::counter_sum`] exists to avoid for counters: a
        /// family partitioned by a label the caller leaves unpinned (for
        /// example `velo_streaming_anchor_attach_rtt_seconds`, labelled by
        /// both `outcome` and `transport_scheme`) silently reads one child's
        /// count instead of the family's.
        pub fn histogram_count_sum(&self, name: &str, labels: &[(&str, &str)]) -> u64 {
            self.0
                .iter()
                .filter(|family| family.name() == name)
                .flat_map(|family| family.get_metric().iter())
                .filter(|metric| labels_match(metric, labels))
                .map(|metric| metric.get_histogram().sample_count())
                .sum()
        }

        /// Sum of every histogram series' sample sum for `name` whose labels
        /// are a superset of `labels`, or 0.0 if none match. See
        /// [`Self::histogram_count_sum`].
        pub fn histogram_sum_sum(&self, name: &str, labels: &[(&str, &str)]) -> f64 {
            self.0
                .iter()
                .filter(|family| family.name() == name)
                .flat_map(|family| family.get_metric().iter())
                .filter(|metric| labels_match(metric, labels))
                .map(|metric| metric.get_histogram().sample_sum())
                .sum()
        }

        fn find_metric(
            &self,
            name: &str,
            labels: &[(&str, &str)],
        ) -> Option<&prometheus::proto::Metric> {
            let family = self.0.iter().find(|family| family.name() == name)?;
            family
                .get_metric()
                .iter()
                .find(|metric| labels_match(metric, labels))
        }
    }

    /// Whether `metric`'s label set contains every pair in `labels`.
    ///
    /// A subset match, so a caller can pin the labels it cares about and
    /// ignore the rest.
    fn labels_match(metric: &prometheus::proto::Metric, labels: &[(&str, &str)]) -> bool {
        let pairs = metric.get_label();
        labels
            .iter()
            .all(|(k, v)| pairs.iter().any(|lp| lp.name() == *k && lp.value() == *v))
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn metrics_register_into_registry() {
        let registry = Registry::new();
        let metrics = VeloMetrics::register(&registry).expect("register metrics");

        // Exercise transport metrics via pre-bound handle.
        let handle = metrics.bind_transport("tcp");
        handle.record_frame(Direction::Outbound, "message", 42);
        handle.record_rejection(TransportRejection::DecodeError);
        handle.set_registered_peers(3);
        handle.set_active_connections(1);

        // Exercise dispatch failure.
        metrics.record_dispatch_failure(DispatchFailure::DecodeActiveMessage);

        // Exercise client resolution.
        metrics.record_client_resolution(ClientResolution::DirectSuccess);

        // Exercise messenger gauges.
        metrics.inc_pending_responses();

        // Exercise streaming metrics.
        metrics.record_streaming_operation(
            StreamingOp::Cancel,
            HandlerOutcome::Success,
            "velo",
            Duration::from_millis(1),
        );
        metrics.add_active_anchor_source(|| Some(2));
        metrics.add_active_anchor_source(|| None);
        // A `HistogramVec` with no children collects no family at all, so the
        // name assertion below only means anything once one has been observed.
        metrics.record_attach_rtt(HandlerOutcome::Success, "tcp", Duration::from_millis(1));

        // Same reason as the line above: a `CounterVec` or `HistogramVec` with
        // no children collects no family, so the egress names below only mean
        // something once something has been observed on them.
        handle.record_frames_written(MessageType::Message, 2);
        handle.record_egress_queue_wait(Duration::from_millis(2));
        handle.record_egress_write_duration(Duration::from_micros(50));

        let names: Vec<_> = registry
            .gather()
            .into_iter()
            .map(|family| family.name().to_string())
            .collect();

        assert!(names.contains(&"velo_transport_frames_total".to_string()));
        assert!(names.contains(&"velo_transport_rejections_total".to_string()));
        assert!(names.contains(&"velo_messenger_dispatch_failures_total".to_string()));
        assert!(names.contains(&"velo_messenger_client_resolution_total".to_string()));
        assert!(names.contains(&"velo_messenger_pending_responses".to_string()));
        assert!(names.contains(&"velo_streaming_active_anchors".to_string()));
        assert_eq!(
            test_helpers::MetricSnapshot::from_registry(&registry)
                .gauge("velo_streaming_active_anchors", &[]),
            2.0,
            "the gauge sums its live sources when scraped"
        );
        assert_eq!(
            metrics.streaming_active_anchors.sources.lock().len(),
            1,
            "a gone source is dropped"
        );
        assert!(names.contains(&"velo_streaming_anchor_operations_total".to_string()));
        assert!(names.contains(&"velo_streaming_anchor_operation_duration_seconds".to_string()));
        assert!(names.contains(&"velo_messenger_inbound_dequeued_total".to_string()));
        assert!(names.contains(&"velo_streaming_anchor_attach_rtt_seconds".to_string()));
        assert!(names.contains(&"velo_transport_frames_written_total".to_string()));
        assert!(names.contains(&"velo_transport_egress_queue_wait_seconds".to_string()));
        assert!(names.contains(&"velo_transport_write_duration_seconds".to_string()));
    }

    /// A close the peer did not acknowledge lands on its own transport's
    /// series, through the trait object a transport holds, and the series is
    /// there at zero from bind, so a dashboard reads "no such close" rather
    /// than "no data".
    #[test]
    fn unacknowledged_closes_count_per_transport() {
        use super::test_helpers::MetricSnapshot;

        let registry = Registry::new();
        let metrics = VeloMetrics::register(&registry).expect("register metrics");
        let quic: std::sync::Arc<dyn velo_ext::TransportObservability> =
            std::sync::Arc::new(metrics.bind_transport("quic"));
        let _tcp = metrics.bind_transport("tcp");

        let snap = MetricSnapshot::from_registry(&registry);
        assert_eq!(
            snap.counter(
                "velo_transport_unacknowledged_closes_total",
                &[("transport", "quic")]
            ),
            0.0
        );

        quic.record_unacknowledged_close();
        quic.record_unacknowledged_close();

        let snap = MetricSnapshot::from_registry(&registry);
        assert_eq!(
            snap.counter(
                "velo_transport_unacknowledged_closes_total",
                &[("transport", "quic")]
            ),
            2.0
        );
        assert_eq!(
            snap.counter(
                "velo_transport_unacknowledged_closes_total",
                &[("transport", "tcp")]
            ),
            0.0
        );
    }

    /// The egress instruments land on the labels the depth identity subtracts
    /// on: `velo_transport_frames_written_total` is per transport *and* per
    /// message type, because the outbound frame counter it is subtracted from
    /// is too.
    #[test]
    fn egress_instruments_read_back_through_the_bound_handle() {
        use super::test_helpers::MetricSnapshot;

        let registry = Registry::new();
        let metrics = VeloMetrics::register(&registry).expect("register metrics");
        let handle = metrics.bind_transport("tcp");

        handle.record_frames_written(MessageType::Message, 3);
        handle.record_frames_written(MessageType::Response, 1);
        handle.record_egress_queue_wait(Duration::from_millis(4));
        handle.record_egress_write_duration(Duration::from_micros(120));

        let snap = MetricSnapshot::from_registry(&registry);
        assert_eq!(
            snap.counter(
                "velo_transport_frames_written_total",
                &[("transport", "tcp"), ("message_type", "message")]
            ),
            3.0
        );
        assert_eq!(
            snap.counter(
                "velo_transport_frames_written_total",
                &[("transport", "tcp"), ("message_type", "response")]
            ),
            1.0
        );
        assert_eq!(
            snap.counter_sum(
                "velo_transport_frames_written_total",
                &[("transport", "tcp")]
            ),
            4.0,
            "the family sums across message types"
        );
        assert_eq!(
            snap.histogram_count(
                "velo_transport_egress_queue_wait_seconds",
                &[("transport", "tcp")]
            ),
            1
        );
        assert!(
            (snap.histogram_sum(
                "velo_transport_egress_queue_wait_seconds",
                &[("transport", "tcp")]
            ) - 0.004)
                .abs()
                < 1e-9,
            "the wait is recorded in seconds"
        );
        assert_eq!(
            snap.histogram_count(
                "velo_transport_write_duration_seconds",
                &[("transport", "tcp")]
            ),
            1
        );
    }

    /// `TransportMetricsHandle::record_frames_written` indexes
    /// `egress_children().frames_written` by `message_type as usize` with no
    /// bounds check — the old `&str` signature had an `Option` fallback for
    /// an unrecognized label, but `MessageType` is closed, so the enum itself
    /// is supposed to make that case unrepresentable. This is what keeps that
    /// true if a future discriminant is ever added above `ShuttingDown`
    /// without widening `TRANSPORT_MESSAGE_TYPES` to match — the mirror of
    /// `tally_has_one_slot_per_message_type` in `transports::coalesce::tests`.
    ///
    /// The bounds check alone would still pass if `TRANSPORT_MESSAGE_TYPES`
    /// were merely reordered (no discriminant added or removed) — the slot
    /// would exist, just under the wrong Prometheus label, and nothing here
    /// or in `record_frames_written` itself would notice. The second
    /// assertion below closes that: it ties each slot's string back to
    /// `transports::message_type_label`, the function that already gives
    /// every discriminant its canonical label, so the two can no longer
    /// silently drift apart.
    #[test]
    fn frames_written_total_covers_every_message_type() {
        for byte in 0..=u8::MAX {
            if let Some(msg_type) = MessageType::from_u8(byte) {
                assert!(
                    (msg_type as usize) < TRANSPORT_MESSAGE_TYPES.len(),
                    "{msg_type:?} (discriminant {byte}) has no frames_written slot — \
                     widen TRANSPORT_MESSAGE_TYPES"
                );
                assert_eq!(
                    TRANSPORT_MESSAGE_TYPES[msg_type as usize],
                    crate::transports::message_type_label(msg_type),
                    "{msg_type:?}'s frames_written slot is labelled \
                     {:?}, but its canonical label is {:?} — \
                     TRANSPORT_MESSAGE_TYPES has drifted out of discriminant order",
                    TRANSPORT_MESSAGE_TYPES[msg_type as usize],
                    crate::transports::message_type_label(msg_type)
                );
            }
        }
    }

    /// The two egress histograms must share one bucket ladder. Neither answers
    /// anything alone — the reading is their difference — and two
    /// distributions binned differently cannot be subtracted. This test is what
    /// stops a later tidy-up from moving one of them onto the house recipe.
    #[test]
    fn egress_histograms_share_one_bucket_ladder() {
        let registry = Registry::new();
        let metrics = VeloMetrics::register(&registry).expect("register metrics");
        let handle = metrics.bind_transport("tcp");
        handle.record_egress_queue_wait(Duration::from_millis(1));
        handle.record_egress_write_duration(Duration::from_millis(1));

        let families = registry.gather();
        for name in [
            "velo_transport_egress_queue_wait_seconds",
            "velo_transport_write_duration_seconds",
        ] {
            let family = families
                .iter()
                .find(|f| f.name() == name)
                .unwrap_or_else(|| panic!("{name} family"));
            let edges: Vec<f64> = family.get_metric()[0]
                .get_histogram()
                .get_bucket()
                .iter()
                .map(|b| b.upper_bound())
                .collect();
            assert_eq!(edges, EGRESS_BUCKETS.to_vec(), "{name} is off the ladder");
        }
    }

    /// `bind_transport` must not pre-create the egress instruments' Prometheus
    /// children for a transport that never publishes them. gRPC has no
    /// per-connection coalescing writer, so it never calls
    /// `record_frames_written`/`record_egress_queue_wait`/
    /// `record_egress_write_duration` — an always-zero child on it would
    /// still be a real series, and `frames_written_total` is documented as
    /// the term subtracted from `frames_total{outbound,accepted}` to get
    /// queue depth: a zero denominator beside a real, growing numerator reads
    /// as a permanent backlog, not as "not instrumented".
    #[test]
    fn egress_instruments_are_not_bound_on_a_transport_that_never_publishes_them() {
        let registry = Registry::new();
        let metrics = VeloMetrics::register(&registry).expect("register metrics");
        let _grpc_handle = metrics.bind_transport("grpc");

        let has_series_for =
            |families: &[prometheus::proto::MetricFamily], name: &str, transport: &str| {
                families.iter().any(|family| {
                    family.name() == name
                        && family.get_metric().iter().any(|metric| {
                            metric
                                .get_label()
                                .iter()
                                .any(|l| l.name() == "transport" && l.value() == transport)
                        })
                })
            };

        let families = registry.gather();
        for name in [
            "velo_transport_frames_written_total",
            "velo_transport_egress_queue_wait_seconds",
            "velo_transport_write_duration_seconds",
        ] {
            assert!(
                !has_series_for(&families, name, "grpc"),
                "{name} must have no series for grpc, which never publishes it"
            );
        }

        // TCP does publish these, and calling the recorders must still
        // produce them — the lazy build must not narrow this to nothing.
        let tcp_handle = metrics.bind_transport("tcp");
        tcp_handle.record_frames_written(MessageType::Message, 1);
        tcp_handle.record_egress_queue_wait(Duration::from_millis(1));
        tcp_handle.record_egress_write_duration(Duration::from_millis(1));

        let families = registry.gather();
        for name in [
            "velo_transport_frames_written_total",
            "velo_transport_egress_queue_wait_seconds",
            "velo_transport_write_duration_seconds",
        ] {
            assert!(
                has_series_for(&families, name, "tcp"),
                "{name} must still have a series for tcp, which does publish it"
            );
        }
    }

    #[test]
    fn gauge_guard_increments_and_decrements() {
        let gauge = Gauge::new("test_gauge", "test").unwrap();
        assert_eq!(gauge.get(), 0.0);

        let guard = GaugeGuard::increment(gauge.clone());
        assert_eq!(gauge.get(), 1.0);

        drop(guard);
        assert_eq!(gauge.get(), 0.0);
    }

    #[test]
    fn bind_handler_skips_system_handlers() {
        let registry = Registry::new();
        let metrics = VeloMetrics::register(&registry).expect("register metrics");
        assert!(metrics.bind_handler("_internal").is_none());
        assert!(metrics.bind_handler("user_handler").is_some());
    }

    #[test]
    fn bind_ordered_dispatcher_skips_system_handlers() {
        let registry = Registry::new();
        let metrics = VeloMetrics::register(&registry).expect("register metrics");
        assert!(metrics.bind_ordered_dispatcher("_internal").is_none());
        assert!(metrics.bind_ordered_dispatcher("user_handler").is_some());
        // The mux's batch handlers, one per mux lane, are the one exception
        // to the `_` filter. They carry every streamed record, so with them
        // excluded the lane depth and wait histograms are dark on the path
        // an operator needs them for. Every lane's, not only lane 0's.
        for lane in crate::streaming::messenger_mux::LaneIndex::all() {
            assert!(
                metrics
                    .bind_ordered_dispatcher(lane.handler_name())
                    .is_some(),
                "mux lane {lane} must reach the ordered-dispatch collectors"
            );
            // The exception is scoped to ordered dispatch. Per-handler request,
            // duration and byte series stay off for every `_` handler, so the
            // allowlist must not widen that surface on its way past.
            assert!(
                metrics.bind_handler(lane.handler_name()).is_none(),
                "the ordered-lane allowlist must not leak into the per-handler series"
            );
        }
        // Only the batch handlers: a lookalike name is still filtered.
        assert!(
            metrics
                .bind_ordered_dispatcher("_stream_batch.16")
                .is_none()
        );
    }

    #[test]
    fn inbound_dequeue_counter_counts_every_departure() {
        use super::test_helpers::MetricSnapshot;

        let registry = Registry::new();
        let metrics = VeloMetrics::register(&registry).expect("register metrics");
        let dequeued = metrics.bind_inbound_dequeued();

        dequeued.inc();
        dequeued.inc();
        dequeued.inc();

        assert_eq!(
            MetricSnapshot::from_registry(&registry)
                .counter("velo_messenger_inbound_dequeued_total", &[]),
            3.0,
            "the handed-out collector must write into the registered family"
        );
    }

    /// The attach RTT histogram does not use the house bucket recipe, and the
    /// edges it uses instead are the point of the metric.
    ///
    /// `exponential_buckets(0.0005, 2.0, 16)` — what every other Velo histogram
    /// takes — has its top edges at 0.256, 0.512, 1.024 and 2.048 s. An attach
    /// queued behind a busy receiver's ingest backlog lands between them, so a
    /// percentile read there is good only to a factor of two: the same factor
    /// as the effect. These edges resolve that band instead, and this test is
    /// what stops a later tidy-up from folding them back into the recipe.
    #[test]
    fn attach_rtt_buckets_resolve_the_second_scale() {
        let registry = Registry::new();
        let metrics = VeloMetrics::register(&registry).expect("register metrics");
        metrics.record_attach_rtt(HandlerOutcome::Success, "tcp", Duration::from_millis(1));

        let families = registry.gather();
        let family = families
            .iter()
            .find(|f| f.name() == "velo_streaming_anchor_attach_rtt_seconds")
            .expect("attach rtt family");
        let edges: Vec<f64> = family.get_metric()[0]
            .get_histogram()
            .get_bucket()
            .iter()
            .map(|b| b.upper_bound())
            .collect();

        for edge in [0.1, 0.2, 0.35, 0.5, 0.75, 1.0, 1.5, 2.0] {
            assert!(
                edges.contains(&edge),
                "missing the {edge}s edge; the second scale is where the answer lives. \
                 got {edges:?}"
            );
        }
    }

    #[test]
    fn ordered_metrics_track_lane_lifecycle() {
        use super::test_helpers::MetricSnapshot;

        let registry = Registry::new();
        let metrics = VeloMetrics::register(&registry).expect("register metrics");
        let handle = metrics.bind_ordered_dispatcher("ordered_handler").unwrap();

        handle.lane_created();
        handle.enqueued();
        handle.observe_wait(Duration::from_millis(2));
        handle.dequeued();
        handle.lane_closed();

        let snapshot = MetricSnapshot::from_registry(&registry);
        assert_eq!(
            snapshot.gauge(
                "velo_messenger_ordered_lanes",
                &[("handler", "ordered_handler")]
            ),
            0.0,
            "a created-then-closed lane must return the gauge to zero"
        );
        assert_eq!(
            snapshot.gauge(
                "velo_messenger_ordered_lane_depth",
                &[("handler", "ordered_handler")]
            ),
            0.0,
            "a dequeued message must return the depth gauge to zero"
        );
        assert_eq!(
            snapshot.counter(
                "velo_messenger_ordered_lanes_created_total",
                &[("handler", "ordered_handler")]
            ),
            1.0
        );
    }

    #[test]
    fn handler_metrics_finish_records_all_dimensions() {
        let registry = Registry::new();
        let metrics = VeloMetrics::register(&registry).expect("register metrics");
        let handle = metrics.bind_handler("test_handler").unwrap();

        let _guard = handle.start();
        handle.finish(
            HandlerResponseType::Unary,
            HandlerOutcome::Success,
            Duration::from_millis(5),
            100,
            200,
        );

        let families = registry.gather();
        let requests = families
            .iter()
            .find(|f| f.name() == "velo_messenger_handler_requests_total")
            .expect("requests metric");
        assert!(!requests.get_metric().is_empty());
    }

    #[test]
    fn enum_label_values_match_const_arrays() {
        assert_eq!(Direction::Inbound.as_str(), TRANSPORT_DIRECTIONS[0]);
        assert_eq!(Direction::Outbound.as_str(), TRANSPORT_DIRECTIONS[1]);

        assert_eq!(
            HandlerResponseType::FireAndForget.as_str(),
            HANDLER_RESPONSE_TYPES[0]
        );
        assert_eq!(
            HandlerResponseType::AckNack.as_str(),
            HANDLER_RESPONSE_TYPES[1]
        );
        assert_eq!(
            HandlerResponseType::Unary.as_str(),
            HANDLER_RESPONSE_TYPES[2]
        );

        assert_eq!(HandlerOutcome::Success.as_str(), HANDLER_OUTCOMES[0]);
        assert_eq!(HandlerOutcome::Error.as_str(), HANDLER_OUTCOMES[1]);
    }
}
