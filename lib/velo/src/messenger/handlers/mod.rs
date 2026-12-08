// SPDX-FileCopyrightText: Copyright (c) 2024-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Clean, builder-based handler API for active message patterns.
//!
//! ## Handler Types
//!
//! ### Active Message Handlers
//! - **`am_handler()`** - Sync AM handler: `Fn(Context) -> anyhow::Result<()>`
//! - **`am_handler_async()`** - Async AM handler: `Fn(Context) -> Future<anyhow::Result<()>>`
//!
//! ### Request-Response Handlers
//! - **`unary_handler()`** - Sync unary: `Fn(Context) -> UnifiedResponse`
//! - **`unary_handler_async()`** - Async unary: `Fn(Context) -> Future<UnifiedResponse>`
//!
//! ### Typed Request-Response Handlers
//! - **`typed_unary()`** - Sync typed: `Fn(TypedContext<I>) -> anyhow::Result<O>`
//! - **`typed_unary_async()`** - Async typed: `Fn(TypedContext<I>) -> Future<anyhow::Result<O>>`
//!
//! ## Context Objects
//!
//! All context objects include:
//! - **`message_id: MessageId`** - Unique, compact identifier for this message
//! - **`msg: Arc<Messenger>`** - The messenger API for sending messages, querying handlers, etc.

mod manager;
pub(crate) use manager::HandlerManager;

use crate::observability::{DispatchFailure, HandlerOutcome, HandlerResponseType};
use anyhow::Result;
use bytes::Bytes;
use futures::future::{BoxFuture, Ready, ready};
use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};
#[cfg(feature = "distributed-tracing")]
use tracing::Instrument;
use tracing::{debug, error};
use velo_ext::{InstanceId, TransportOrigin, WorkerId};

use crate::messenger::common::events::{EventType, Outcome, encode_event_header};
use crate::messenger::common::messages::ResponseType;
use crate::messenger::common::responses::{ResponseId, encode_response_header};
use crate::messenger::server::dispatcher::{
    ActiveMessageDispatcher, ActiveMessageHandler, HandlerContext, OrderedDispatcher,
    SpawnedDispatcher,
};
use crate::transports::choice::ReplyTooLarge;
use crate::transports::{MessageType, OutboundFrame, ReplyMiss, VeloBackend, admitted};
use derive_getters::Dissolve;

// ============================================================================
// Opaque Handles
// ============================================================================

pub struct Handler {
    pub(crate) dispatcher: Arc<dyn ActiveMessageDispatcher>,
}

impl Handler {
    pub fn name(&self) -> &str {
        self.dispatcher.as_ref().name()
    }

    /// Create a synchronous active message handler
    pub fn am_handler<F>(
        name: impl Into<String>,
        f: F,
    ) -> AmHandlerBuilder<SyncExecutor<F, Context, ()>>
    where
        F: Fn(Context) -> Result<()> + Send + Sync + 'static,
    {
        am_handler(name, f)
    }

    /// Create an asynchronous active message handler
    pub fn am_handler_async<F, Fut>(
        name: impl Into<String>,
        f: F,
    ) -> AmHandlerBuilder<AsyncExecutor<F, Context, ()>>
    where
        F: Fn(Context) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        am_handler_async(name, f)
    }

    /// Create a synchronous unary (request-response) handler
    pub fn unary_handler<F>(
        name: impl Into<String>,
        f: F,
    ) -> UnaryHandlerBuilder<SyncExecutor<F, Context, Option<Bytes>>>
    where
        F: Fn(Context) -> UnifiedResponse + Send + Sync + 'static,
    {
        unary_handler(name, f)
    }

    /// Create an asynchronous unary (request-response) handler
    pub fn unary_handler_async<F, Fut>(
        name: impl Into<String>,
        f: F,
    ) -> UnaryHandlerBuilder<AsyncExecutor<F, Context, Option<Bytes>>>
    where
        F: Fn(Context) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = UnifiedResponse> + Send + 'static,
    {
        unary_handler_async(name, f)
    }

    /// Create a synchronous typed unary handler with automatic serialization
    pub fn typed_unary<I, O, F>(
        name: impl Into<String>,
        f: F,
    ) -> TypedUnaryHandlerBuilder<SyncExecutor<F, TypedContext<I>, O>, I, O>
    where
        I: serde::de::DeserializeOwned + Send + Sync + 'static,
        O: serde::Serialize + Send + Sync + 'static,
        F: Fn(TypedContext<I>) -> Result<O> + Send + Sync + 'static,
    {
        typed_unary(name, f)
    }

    /// Create an asynchronous typed unary handler with automatic serialization
    pub fn typed_unary_async<I, O, F, Fut>(
        name: impl Into<String>,
        f: F,
    ) -> TypedUnaryHandlerBuilder<AsyncExecutor<F, TypedContext<I>, O>, I, O>
    where
        I: serde::de::DeserializeOwned + Send + Sync + 'static,
        O: serde::Serialize + Send + Sync + 'static,
        F: Fn(TypedContext<I>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<O>> + Send + 'static,
    {
        typed_unary_async(name, f)
    }
}

// ============================================================================
// Type Definitions
// ============================================================================

/// Unified response type for request-response handlers.
pub type UnifiedResponse = Result<Option<Bytes>>;

/// How an ordered handler partitions inbound messages into lanes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum OrderingKey {
    /// One lane per sending instance.
    ///
    /// Messages from a single peer are handled in arrival order; messages from
    /// different peers run in parallel. This is the guarantee the transport
    /// layer actually provides — frames on one transport lane arrive in
    /// order, and the messenger sends all its traffic on transport lane 0 — so
    /// it is what [`AmHandlerBuilder::ordered`] selects.
    #[default]
    Sender,
    /// A single lane for the whole handler.
    ///
    /// Total arrival order across every peer, at the cost of all cross-peer
    /// parallelism: one slow sender blocks everyone.
    Global,
}

/// What an ordered handler does when a lane exceeds
/// [`OrderedConfig::with_max_queue_depth`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum OverflowPolicy {
    /// Log and count, but keep enqueuing. Visibility with no behaviour change.
    #[default]
    Warn,
    /// Drop the message and, for `AckNack`/`Unary`, send an error response so
    /// the caller fails fast instead of waiting for its own timeout.
    Reject,
}

/// Tuning for ordered handler dispatch.
///
/// Fields are crate-private so new options can be added without breaking
/// struct literals downstream; build with [`OrderedConfig::by_sender`] /
/// [`OrderedConfig::global`] and the consuming setters.
#[derive(Debug, Clone)]
pub struct OrderedConfig {
    pub(crate) key: OrderingKey,
    pub(crate) idle_lane_ttl: Option<Duration>,
    pub(crate) max_concurrent: Option<usize>,
    pub(crate) max_queue_depth: Option<usize>,
    pub(crate) overflow: OverflowPolicy,
}

impl Default for OrderedConfig {
    fn default() -> Self {
        Self {
            key: OrderingKey::Sender,
            // Reaping matters for churn, not steady state: ephemeral clients
            // that connect, send once, and never return would otherwise leave a
            // parked task and a channel behind forever.
            idle_lane_ttl: Some(Duration::from_secs(30)),
            max_concurrent: None,
            max_queue_depth: None,
            overflow: OverflowPolicy::Warn,
        }
    }
}

impl OrderedConfig {
    /// Per-sender lanes (the default).
    pub fn by_sender() -> Self {
        Self::default()
    }

    /// A single lane for the whole handler.
    pub fn global() -> Self {
        Self {
            key: OrderingKey::Global,
            ..Self::default()
        }
    }

    /// Set the lane partitioning key.
    pub fn with_key(mut self, key: OrderingKey) -> Self {
        self.key = key;
        self
    }

    /// How long a lane may sit idle before it reaps itself.
    ///
    /// `None` keeps lanes alive for the lifetime of the handler.
    pub fn with_idle_lane_ttl(mut self, ttl: Option<Duration>) -> Self {
        self.idle_lane_ttl = ttl;
        self
    }

    /// Cap how many lanes may be running the handler at the same instant.
    ///
    /// The permit is taken per message *inside* the lane, so per-lane ordering
    /// is unaffected: a lane that cannot get a permit parks with its queue
    /// intact. `None` (the default) means cross-lane parallelism is bounded
    /// only by the number of senders with queued work. `Some(0)` is rejected
    /// immediately because it would park every lane forever.
    pub fn with_max_concurrent(mut self, limit: Option<usize>) -> Self {
        assert!(
            limit.is_none_or(|limit| limit > 0),
            "max_concurrent must be greater than zero"
        );
        self.max_concurrent = limit;
        self
    }

    /// Soft cap on queued-but-unhandled messages, evaluated **per lane**.
    ///
    /// Per-lane, not per-handler: under [`OrderingKey::Sender`] a handler-wide
    /// cap would let one backed-up peer shed traffic from peers whose lanes are
    /// empty, defeating the isolation per-sender lanes exist to provide. Under
    /// [`OrderingKey::Global`] there is only one lane, so the two coincide.
    ///
    /// Lane channels are unbounded regardless; this only drives
    /// [`OrderedConfig::with_overflow`]. `None` (the default) disables the
    /// check. `Some(0)` is rejected immediately because it would shed or warn
    /// on every message.
    pub fn with_max_queue_depth(mut self, depth: Option<usize>) -> Self {
        assert!(
            depth.is_none_or(|depth| depth > 0),
            "max_queue_depth must be greater than zero"
        );
        self.max_queue_depth = depth;
        self
    }

    /// What to do once [`OrderedConfig::with_max_queue_depth`] is exceeded.
    pub fn with_overflow(mut self, policy: OverflowPolicy) -> Self {
        self.overflow = policy;
        self
    }
}

// ============================================================================
// Context Objects
// ============================================================================

/// Context passed to active message handlers
#[derive(Clone, Dissolve)]
pub struct Context {
    /// Unique identifier for this message (compact, human-readable)
    pub message_id: crate::messenger::common::MessageId,
    /// The message payload
    pub payload: Bytes,
    /// Optional user headers (for tracing, metadata, etc.)
    pub headers: Option<std::collections::HashMap<String, String>>,
    /// The messenger API
    pub msg: Arc<crate::Messenger>,
}

/// Context passed to typed handlers (already deserialized input)
#[derive(Clone, Dissolve)]
pub struct TypedContext<I> {
    /// Unique identifier for this message (compact, human-readable)
    pub message_id: crate::messenger::common::MessageId,
    /// The deserialized input
    pub input: I,
    /// Optional user headers (for tracing, metadata, etc.)
    pub headers: Option<std::collections::HashMap<String, String>>,
    /// The messenger API
    pub msg: Arc<crate::Messenger>,
}

/// Emits the sender-provenance accessors shared by [`Context`] and
/// [`TypedContext`].
///
/// These are methods rather than fields on purpose: both contexts derive
/// `Dissolve` and expose every field publicly, so adding one would change the
/// `.dissolve()` tuple arity *and* trip `constructible_struct_adds_field`.
macro_rules! impl_sender_accessors {
    ($ty:ident $(<$generic:ident>)?) => {
        impl $(<$generic>)? $ty $(<$generic>)? {
            /// [`WorkerId`] of the instance that sent this message.
            ///
            /// Always available: the sender mints the message id from its own
            /// response-slot arena, which bit-packs its worker id. This is the
            /// lane key used by [`OrderingKey::Sender`].
            pub fn sender_worker_id(&self) -> WorkerId {
                self.message_id.worker_id()
            }

            /// [`InstanceId`] of the sender, if known locally.
            ///
            /// Resolved from the peer registry, which is populated by the
            /// `_hello` handshake — so this can be `None` for a peer whose
            /// handshake has not landed yet. `WorkerId` is a deterministic
            /// hash of `InstanceId` -- collision-resistant, but 128 bits
            /// down to 64, so not injective -- so prefer
            /// [`sender_worker_id`](Self::sender_worker_id) when you only need
            /// a stable partition key.
            pub fn sender_instance_id(&self) -> Option<InstanceId> {
                self.msg
                    .backend()
                    .try_translate_worker_id(self.sender_worker_id())
                    .ok()
            }
        }
    };
}

impl_sender_accessors!(Context);
impl_sender_accessors!(TypedContext<I>);

// ============================================================================
// Core HandlerExecutor Trait (GAT-based, avoids async_trait)
// ============================================================================

/// Core trait for handler execution with GAT to support both sync and async
pub trait HandlerExecutor<C, T>: Send + Sync {
    type Future<'a>: Future<Output = Result<T>> + Send + 'a
    where
        Self: 'a,
        C: 'a,
        T: 'a;

    fn execute<'a>(&'a self, ctx: C) -> Self::Future<'a>
    where
        C: 'a;

    fn is_async(&self) -> bool;
}

// ============================================================================
// Sync Executor Implementation
// ============================================================================

pub struct SyncExecutor<F, C, T> {
    f: F,
    _phantom: PhantomData<fn(C) -> T>,
}

impl<F, C, T> SyncExecutor<F, C, T> {
    fn new(f: F) -> Self {
        Self {
            f,
            _phantom: PhantomData,
        }
    }
}

impl<F, C, T> HandlerExecutor<C, T> for SyncExecutor<F, C, T>
where
    F: Fn(C) -> Result<T> + Send + Sync,
    C: Send + 'static,
    T: Send + 'static,
{
    type Future<'a>
        = Ready<Result<T>>
    where
        Self: 'a,
        C: 'a,
        T: 'a;

    fn execute<'a>(&'a self, ctx: C) -> Self::Future<'a>
    where
        C: 'a,
    {
        ready((self.f)(ctx))
    }

    fn is_async(&self) -> bool {
        false
    }
}

// ============================================================================
// Async Executor Implementation
// ============================================================================

pub struct AsyncExecutor<F, C, T> {
    f: F,
    _phantom: PhantomData<fn(C) -> T>,
}

impl<F, C, T> AsyncExecutor<F, C, T> {
    fn new(f: F) -> Self {
        Self {
            f,
            _phantom: PhantomData,
        }
    }
}

impl<F, Fut, C, T> HandlerExecutor<C, T> for AsyncExecutor<F, C, T>
where
    F: Fn(C) -> Fut + Send + Sync,
    Fut: Future<Output = Result<T>> + Send + 'static,
    C: Send + 'static,
    T: Send + 'static,
{
    type Future<'a>
        = BoxFuture<'a, Result<T>>
    where
        Self: 'a,
        C: 'a,
        T: 'a;

    fn execute<'a>(&'a self, ctx: C) -> Self::Future<'a>
    where
        C: 'a,
    {
        Box::pin((self.f)(ctx))
    }

    fn is_async(&self) -> bool {
        true
    }
}

// ============================================================================
// Adapter: HandlerExecutor -> ActiveMessageHandler
// ============================================================================

struct AmExecutorAdapter<E, F> {
    executor: Arc<E>,
    name: Arc<str>,
    metrics: OnceLock<Option<crate::observability::HandlerMetricsHandle>>,
    make_input: F,
}

impl<E, F, C> ActiveMessageHandler for AmExecutorAdapter<E, F>
where
    E: HandlerExecutor<C, ()> + 'static,
    F: Fn(Context, Option<TransportOrigin>) -> C + Send + Sync,
    C: Send + 'static,
{
    fn handle(&self, ctx: HandlerContext) -> Pin<Box<dyn Future<Output = ()> + Send + 'static>> {
        let request_bytes = ctx.payload.len();
        let am_ctx = Context {
            message_id: crate::messenger::common::MessageId::new(ctx.message_id),
            payload: ctx.payload,
            headers: ctx.headers.clone(),
            msg: ctx.system.clone(),
        };
        let input = (self.make_input)(am_ctx, ctx.origin);

        let executor = self.executor.clone();
        let name = self.name.clone();
        #[cfg(feature = "distributed-tracing")]
        let span_name = name.clone();

        let backend = ctx.system.backend().clone();
        let response_id = ctx.message_id;
        let origin = ctx.origin;
        let response_type = ctx.response_type;
        let headers = ctx.headers.clone();
        #[cfg(feature = "distributed-tracing")]
        let trace_headers = headers.clone();
        let observability = ctx.system.observability();
        let handler_metrics = self
            .metrics
            .get_or_init(|| {
                ctx.system
                    .observability()
                    .as_ref()
                    .and_then(|metrics| metrics.bind_handler(&self.name))
            })
            .clone();
        let drain_guard = ctx.in_flight.clone();
        let future = async move {
            // Held for the whole invocation, response send included —
            // graceful shutdown's wait_for_drain waits on it.
            let _drain_guard = drain_guard;
            let _in_flight = handler_metrics.as_ref().map(|m| m.start());
            let started = Instant::now();
            let result = executor.execute(input).await;
            let mut outcome = HandlerOutcome::Success;
            let mut response_bytes = 0usize;

            match response_type {
                ResponseType::FireAndForget => {
                    if let Err(e) = result {
                        error!("AM handler '{}' failed: {}", name, e);
                        outcome = HandlerOutcome::Error;
                    }
                }
                ResponseType::AckNack => {
                    let failure = DispatchFailure::ResponseSendAckNack;
                    let send_result = match result {
                        Ok(()) => send_ack(backend, origin, false, response_id, failure).await,
                        Err(err) => {
                            error!("AM handler '{}' failed: {}", name, err);
                            response_bytes = err.to_string().len();
                            outcome = HandlerOutcome::Error;
                            send_nack(
                                backend,
                                origin,
                                false,
                                response_id,
                                err.to_string(),
                                failure,
                            )
                            .await
                        }
                    };
                    if let Err(e) = send_result {
                        if let Some(metrics) = observability.as_ref() {
                            metrics.record_dispatch_failure(failure);
                        }
                        debug!("Failed to send ACK/NACK response: {}", e);
                    }
                }
                ResponseType::Unary => {
                    let error_message = match result {
                        Ok(()) => {
                            format!("Unary message incorrectly routed to AM handler '{}'", name)
                        }
                        Err(ref e) => {
                            format!(
                                "Unary message incorrectly routed to AM handler '{}': {}",
                                name, e
                            )
                        }
                    };
                    error!("{}", error_message);
                    outcome = HandlerOutcome::Error;
                    response_bytes = error_message.len();
                    let failure = DispatchFailure::ResponseSendUnaryError;
                    let send_result = send_response_error(
                        backend,
                        origin,
                        false,
                        response_id,
                        headers,
                        error_message,
                        failure,
                    )
                    .await;
                    if let Err(e) = send_result {
                        if let Some(metrics) = observability.as_ref() {
                            metrics.record_dispatch_failure(failure);
                        }
                        debug!("Failed to send unary error response: {}", e);
                    }
                }
            }

            if let Some(metrics) = handler_metrics.as_ref() {
                metrics.finish(
                    handler_response_type(response_type),
                    outcome,
                    started.elapsed(),
                    request_bytes,
                    response_bytes,
                );
            }
        };

        #[cfg(feature = "distributed-tracing")]
        {
            let span = tracing::info_span!(
                "velo.messenger.handler",
                handler = %span_name,
                response_type = response_type_label(response_type),
                request_bytes
            );
            crate::observability::apply_remote_parent(&span, trace_headers.as_ref());
            Box::pin(future.instrument(span))
        }

        #[cfg(not(feature = "distributed-tracing"))]
        Box::pin(future)
    }

    fn name(&self) -> &str {
        &self.name
    }
}

struct UnaryExecutorAdapter<E> {
    executor: Arc<E>,
    name: Arc<str>,
    metrics: OnceLock<Option<crate::observability::HandlerMetricsHandle>>,
    /// Replies go over the request's arrival transport or fail without falling
    /// back to the primary.
    strict_reply: bool,
}

impl<E> UnaryExecutorAdapter<E> {
    fn new(executor: E, name: String, strict_reply: bool) -> Self {
        Self {
            executor: Arc::new(executor),
            name: Arc::from(name),
            metrics: OnceLock::new(),
            strict_reply,
        }
    }
}

impl<E> ActiveMessageHandler for UnaryExecutorAdapter<E>
where
    E: HandlerExecutor<Context, Option<Bytes>> + 'static,
{
    fn handle(&self, ctx: HandlerContext) -> Pin<Box<dyn Future<Output = ()> + Send + 'static>> {
        let request_bytes = ctx.payload.len();
        let unary_ctx = Context {
            message_id: crate::messenger::common::MessageId::new(ctx.message_id),
            payload: ctx.payload,
            headers: ctx.headers.clone(),
            msg: ctx.system.clone(),
        };

        let executor = self.executor.clone();
        let backend = ctx.system.backend().clone();
        let response_id = ctx.message_id;
        let origin = ctx.origin;
        let strict_reply =
            self.strict_reply && crate::rendezvous::protocol::is_strict(ctx.headers.as_ref());
        let response_type = ctx.response_type;
        let headers = ctx.headers.clone();
        #[cfg(feature = "distributed-tracing")]
        let trace_headers = headers.clone();
        let observability = ctx.system.observability();
        let handler_name = self.name.clone();
        #[cfg(not(feature = "distributed-tracing"))]
        let _ = &handler_name;
        #[cfg(feature = "distributed-tracing")]
        let span_handler_name = handler_name.clone();
        let handler_metrics = self
            .metrics
            .get_or_init(|| {
                ctx.system
                    .observability()
                    .as_ref()
                    .and_then(|metrics| metrics.bind_handler(&self.name))
            })
            .clone();

        let drain_guard = ctx.in_flight.clone();
        let future = async move {
            // Held for the whole invocation, response send included —
            // graceful shutdown's wait_for_drain waits on it.
            let _drain_guard = drain_guard;
            let _in_flight = handler_metrics.as_ref().map(|m| m.start());
            let started = Instant::now();
            let result = executor.execute(unary_ctx).await;
            let mut outcome = HandlerOutcome::Success;
            let mut response_bytes = 0usize;

            let failure = DispatchFailure::ResponseSendUnary;
            let send_result = match (response_type, result) {
                (ResponseType::AckNack, Ok(None)) => {
                    send_ack(backend, origin, strict_reply, response_id, failure).await
                }
                (ResponseType::AckNack, Ok(Some(_))) => {
                    // AckNack response carries no payload on wire.
                    send_ack(backend, origin, strict_reply, response_id, failure).await
                }
                (ResponseType::AckNack, Err(err)) => {
                    let error_msg = err.to_string();
                    outcome = HandlerOutcome::Error;
                    response_bytes = error_msg.len();
                    send_nack(
                        backend,
                        origin,
                        strict_reply,
                        response_id,
                        error_msg,
                        failure,
                    )
                    .await
                }
                (ResponseType::Unary, Ok(None)) => {
                    send_response_ok(
                        backend,
                        origin,
                        strict_reply,
                        response_id,
                        headers.clone(),
                        failure,
                    )
                    .await
                }
                (ResponseType::Unary, Ok(Some(bytes))) => {
                    response_bytes = bytes.len();
                    send_response(
                        backend,
                        origin,
                        strict_reply,
                        response_id,
                        headers.clone(),
                        bytes,
                        failure,
                    )
                    .await
                }
                (ResponseType::Unary, Err(err)) => {
                    let error_msg = err.to_string();
                    outcome = HandlerOutcome::Error;
                    response_bytes = error_msg.len();
                    send_response_error(
                        backend,
                        origin,
                        strict_reply,
                        response_id,
                        headers.clone(),
                        error_msg,
                        failure,
                    )
                    .await
                }
                (ResponseType::FireAndForget, _) => {
                    outcome = HandlerOutcome::Error;
                    error!("FireAndForget message incorrectly routed to unary handler");
                    Ok(())
                }
            };

            if let Err(e) = send_result {
                if let Some(metrics) = observability.as_ref() {
                    metrics.record_dispatch_failure(failure);
                }
                debug!("Failed to send response: {}", e);
            }

            if let Some(metrics) = handler_metrics.as_ref() {
                metrics.finish(
                    handler_response_type(response_type),
                    outcome,
                    started.elapsed(),
                    request_bytes,
                    response_bytes,
                );
            }
        };

        #[cfg(feature = "distributed-tracing")]
        {
            let span = tracing::info_span!(
                "velo.messenger.handler",
                handler = %span_handler_name,
                response_type = response_type_label(response_type),
                request_bytes
            );
            crate::observability::apply_remote_parent(&span, trace_headers.as_ref());
            Box::pin(future.instrument(span))
        }

        #[cfg(not(feature = "distributed-tracing"))]
        Box::pin(future)
    }

    fn name(&self) -> &str {
        &self.name
    }
}

type ReplyFailureHook<O> = Arc<dyn Fn(&O) + Send + Sync>;
type UndeliveredHook = Box<dyn FnOnce() + Send>;

struct TypedUnaryExecutorAdapter<E, I, O> {
    executor: Arc<E>,
    name: Arc<str>,
    metrics: OnceLock<Option<crate::observability::HandlerMetricsHandle>>,
    /// The handler reads its request's arrival transport
    /// ([`request_origin`](crate::transports::choice::request_origin)).
    reads_origin: bool,
    /// Replies go over the request's arrival transport or fail without falling
    /// back to the primary.
    strict_reply: bool,
    /// Invoked if the handler produced an output whose reply could not be
    /// delivered (serialization error, refused strict reply, or failed miss).
    on_reply_failed: Option<ReplyFailureHook<O>>,
    _phantom: PhantomData<fn(I) -> O>,
}

impl<E, I, O> TypedUnaryExecutorAdapter<E, I, O> {
    fn new(
        executor: E,
        name: String,
        reads_origin: bool,
        strict_reply: bool,
        on_reply_failed: Option<ReplyFailureHook<O>>,
    ) -> Self {
        Self {
            executor: Arc::new(executor),
            name: Arc::from(name),
            metrics: OnceLock::new(),
            reads_origin,
            strict_reply,
            on_reply_failed,
            _phantom: PhantomData,
        }
    }
}

impl<E, I, O> ActiveMessageHandler for TypedUnaryExecutorAdapter<E, I, O>
where
    E: HandlerExecutor<TypedContext<I>, O> + 'static,
    I: serde::de::DeserializeOwned + Send + Sync + 'static,
    O: serde::Serialize + Send + Sync + 'static,
{
    fn handle(&self, ctx: HandlerContext) -> Pin<Box<dyn Future<Output = ()> + Send + 'static>> {
        let request_bytes = ctx.payload.len();
        let payload = ctx.payload;
        let system = ctx.system.clone();
        let msg_id = crate::messenger::common::MessageId::new(ctx.message_id);
        let headers = ctx.headers.clone();
        #[cfg(feature = "distributed-tracing")]
        let trace_headers = headers.clone();
        let backend = ctx.system.backend().clone();
        let response_id = ctx.message_id;
        let origin = ctx.origin;
        let request_origin = ctx.origin;
        let reads_origin = self.reads_origin;
        let strict_reply =
            self.strict_reply && crate::rendezvous::protocol::is_strict(ctx.headers.as_ref());
        let on_reply_failed = self.on_reply_failed.clone();
        let response_type = ctx.response_type;
        let executor = self.executor.clone();
        let handler_name = self.name.clone();
        #[cfg(not(feature = "distributed-tracing"))]
        let _ = &handler_name;
        #[cfg(feature = "distributed-tracing")]
        let span_handler_name = handler_name.clone();
        let observability = ctx.system.observability();
        let handler_metrics = self
            .metrics
            .get_or_init(|| {
                ctx.system
                    .observability()
                    .as_ref()
                    .and_then(|metrics| metrics.bind_handler(&self.name))
            })
            .clone();

        let drain_guard = ctx.in_flight.clone();
        let future = async move {
            // Held for the whole invocation, response send included —
            // graceful shutdown's wait_for_drain waits on it.
            let _drain_guard = drain_guard;
            let _in_flight = handler_metrics.as_ref().map(|m| m.start());
            let started = Instant::now();
            let input: I = match if payload.is_empty() {
                serde_json::from_slice(b"null")
            } else {
                serde_json::from_slice(&payload)
            } {
                Ok(input) => input,
                Err(e) => {
                    // The reply below can wait on admission to a peer that
                    // stopped reading; holding the Messenger there would keep
                    // its final drop, and so its teardown, from running.
                    drop(system);
                    let error_msg = format!("Failed to deserialize input: {}", e);
                    let error_msg_len = error_msg.len();
                    if let Some(metrics) = observability.as_ref() {
                        metrics.record_dispatch_failure(DispatchFailure::DeserializeTypedInput);
                    }
                    let failure = DispatchFailure::ResponseSendTypedDeserialize;
                    let send_result = match response_type {
                        ResponseType::AckNack => {
                            send_nack(
                                backend,
                                origin,
                                strict_reply,
                                response_id,
                                error_msg,
                                failure,
                            )
                            .await
                        }
                        ResponseType::Unary => {
                            send_response_error(
                                backend,
                                origin,
                                strict_reply,
                                response_id,
                                headers.clone(),
                                error_msg,
                                failure,
                            )
                            .await
                        }
                        ResponseType::FireAndForget => Ok(()),
                    };
                    if let Err(send_err) = send_result {
                        if let Some(metrics) = observability.as_ref() {
                            metrics.record_dispatch_failure(failure);
                        }
                        debug!("Failed to send deserialization error: {}", send_err);
                    }
                    if let Some(metrics) = handler_metrics.as_ref() {
                        metrics.finish(
                            handler_response_type(response_type),
                            HandlerOutcome::Error,
                            started.elapsed(),
                            request_bytes,
                            error_msg_len,
                        );
                    }
                    return;
                }
            };

            let typed_ctx = TypedContext {
                message_id: msg_id,
                input,
                headers: headers.clone(),
                msg: system,
            };

            // Made inside the scope: a sync executor runs the handler when it
            // makes the future.
            let result = if reads_origin {
                crate::transports::choice::with_request_origin(request_origin, async move {
                    executor.execute(typed_ctx).await
                })
                .await
            } else {
                executor.execute(typed_ctx).await
            };
            let mut outcome = HandlerOutcome::Success;
            let mut response_bytes = 0usize;

            let failure = DispatchFailure::ResponseSendTypedUnary;
            let send_result = match (response_type, result) {
                (ResponseType::AckNack, Ok(output)) => {
                    if let Some(hook) = on_reply_failed.as_ref() {
                        hook(&output);
                    }
                    send_ack(backend, origin, strict_reply, response_id, failure).await
                }
                (ResponseType::AckNack, Err(err)) => {
                    let error_msg = err.to_string();
                    outcome = HandlerOutcome::Error;
                    response_bytes = error_msg.len();
                    send_nack(
                        backend,
                        origin,
                        strict_reply,
                        response_id,
                        error_msg,
                        failure,
                    )
                    .await
                }
                (ResponseType::Unary, Ok(output)) => match serde_json::to_vec(&output) {
                    Ok(serialized) => {
                        let bytes = Bytes::from(serialized);
                        response_bytes = bytes.len();
                        let on_undelivered: Option<UndeliveredHook> = on_reply_failed
                            .map(|hook| Box::new(move || hook(&output)) as UndeliveredHook);
                        send_response_with_hook(
                            backend,
                            origin,
                            strict_reply,
                            response_id,
                            headers.clone(),
                            bytes,
                            ReplyDelivery {
                                on_failure: Some(failure),
                                on_undelivered,
                            },
                        )
                        .await
                    }
                    Err(e) => {
                        if let Some(hook) = on_reply_failed.as_ref() {
                            hook(&output);
                        }
                        let error_msg = format!("Failed to serialize output: {}", e);
                        if let Some(metrics) = observability.as_ref() {
                            metrics.record_dispatch_failure(DispatchFailure::SerializeTypedOutput);
                        }
                        outcome = HandlerOutcome::Error;
                        response_bytes = error_msg.len();
                        send_response_error(
                            backend,
                            origin,
                            strict_reply,
                            response_id,
                            headers.clone(),
                            error_msg,
                            failure,
                        )
                        .await
                    }
                },
                (ResponseType::Unary, Err(err)) => {
                    let error_msg = err.to_string();
                    outcome = HandlerOutcome::Error;
                    response_bytes = error_msg.len();
                    send_response_error(
                        backend,
                        origin,
                        strict_reply,
                        response_id,
                        headers.clone(),
                        error_msg,
                        failure,
                    )
                    .await
                }
                (ResponseType::FireAndForget, outcome_res) => {
                    if let Ok(output) = outcome_res
                        && let Some(hook) = on_reply_failed.as_ref()
                    {
                        hook(&output);
                    }
                    outcome = HandlerOutcome::Error;
                    error!("FireAndForget message incorrectly routed to typed unary handler");
                    Ok(())
                }
            };

            if let Err(e) = send_result {
                if let Some(metrics) = observability.as_ref() {
                    metrics.record_dispatch_failure(failure);
                }
                debug!("Failed to send response: {}", e);
            }

            if let Some(metrics) = handler_metrics.as_ref() {
                metrics.finish(
                    handler_response_type(response_type),
                    outcome,
                    started.elapsed(),
                    request_bytes,
                    response_bytes,
                );
            }
        };

        #[cfg(test)]
        if self.name.as_ref().starts_with(FUTURE_SIZE_PROBE) {
            record_future_size(self.name.as_ref(), std::mem::size_of_val(&future));
        }

        #[cfg(feature = "distributed-tracing")]
        {
            let span = tracing::info_span!(
                "velo.messenger.handler",
                handler = %span_handler_name,
                response_type = response_type_label(response_type),
                request_bytes
            );
            crate::observability::apply_remote_parent(&span, trace_headers.as_ref());
            Box::pin(future.instrument(span))
        }

        #[cfg(not(feature = "distributed-tracing"))]
        Box::pin(future)
    }

    fn name(&self) -> &str {
        &self.name
    }
}

// ============================================================================
// Helper Functions for Sending Responses
// ============================================================================

struct AckErrorHandler;
impl crate::transports::TransportErrorHandler for AckErrorHandler {
    fn on_error(&self, _header: Bytes, _payload: Bytes, error: String) {
        error!("Failed to send ACK: {}", error);
    }
}

struct NackErrorHandler;
impl crate::transports::TransportErrorHandler for NackErrorHandler {
    fn on_error(&self, _header: Bytes, _payload: Bytes, error: String) {
        error!("Failed to send NACK: {}", error);
    }
}

struct ResponseErrorHandler;
impl crate::transports::TransportErrorHandler for ResponseErrorHandler {
    fn on_error(&self, _header: Bytes, _payload: Bytes, error: String) {
        error!("Failed to send response: {}", error);
    }
}

static ACK_ERROR_HANDLER: std::sync::OnceLock<Arc<dyn crate::transports::TransportErrorHandler>> =
    std::sync::OnceLock::new();
static NACK_ERROR_HANDLER: std::sync::OnceLock<Arc<dyn crate::transports::TransportErrorHandler>> =
    std::sync::OnceLock::new();
static RESPONSE_ERROR_HANDLER: std::sync::OnceLock<
    Arc<dyn crate::transports::TransportErrorHandler>,
> = std::sync::OnceLock::new();

#[inline(always)]
fn get_ack_error_handler() -> Arc<dyn crate::transports::TransportErrorHandler> {
    ACK_ERROR_HANDLER
        .get_or_init(|| Arc::new(AckErrorHandler))
        .clone()
}

#[inline(always)]
fn get_nack_error_handler() -> Arc<dyn crate::transports::TransportErrorHandler> {
    NACK_ERROR_HANDLER
        .get_or_init(|| Arc::new(NackErrorHandler))
        .clone()
}

#[inline(always)]
fn get_response_error_handler() -> Arc<dyn crate::transports::TransportErrorHandler> {
    RESPONSE_ERROR_HANDLER
        .get_or_init(|| Arc::new(ResponseErrorHandler))
        .clone()
}

/// Send one reply frame over the transport its request came in on.
///
/// A reply over that transport's frame limit is not sent: the backend
/// refuses it with [`ReplyTooLarge`] before the transport sees it. The caller
/// then gets a short error reply in its place, over the same transport, so
/// its call ends with the reason. Without it the caller would wait for a
/// reply that the transport dropped at this node. The first error is still
/// returned, so the handler counts the reply as not sent.
///
/// A worker this node's peer table forgot is found through discovery, on a
/// task of the messenger's tracker, and this returns at once. Otherwise an
/// ordered handler's lane would wait for the lookup, up to
/// [`reply_lookup_timeout`](crate::VeloBuilder::reply_lookup_timeout) for
/// each such reply. The task holds an in-flight guard, so a graceful drain
/// waits for it. When that reply fails, the task counts `on_failure`, as the
/// handler counts a failed reply, and logs it at `debug!`.
///
/// `on_error` makes the transport error handler, and is called again only
/// for the error reply.
/// Prefix for test-only typed-unary future size probes.
#[cfg(test)]
pub(crate) const FUTURE_SIZE_PROBE: &str = "future_size_probe_";

#[cfg(test)]
static FUTURE_SIZES: std::sync::LazyLock<
    parking_lot::Mutex<std::collections::HashMap<String, usize>>,
> = std::sync::LazyLock::new(|| parking_lot::Mutex::new(std::collections::HashMap::new()));

#[cfg(test)]
pub(crate) fn record_future_size(name: &str, size: usize) {
    FUTURE_SIZES.lock().insert(name.to_string(), size);
}

#[cfg(test)]
pub(crate) fn future_size(name: &str) -> Option<usize> {
    FUTURE_SIZES.lock().get(name).copied()
}

struct ReplyDelivery {
    on_failure: Option<DispatchFailure>,
    on_undelivered: Option<UndeliveredHook>,
}

#[inline]
pub(crate) async fn send_reply(
    backend: &Arc<VeloBackend>,
    origin: Option<TransportOrigin>,
    strict: bool,
    response_id: ResponseId,
    frame: OutboundFrame,
    on_error: impl Fn() -> Arc<dyn crate::transports::TransportErrorHandler>,
    on_failure: Option<DispatchFailure>,
) -> Result<()> {
    send_reply_inner(
        backend,
        origin,
        strict,
        response_id,
        frame,
        on_error,
        ReplyDelivery {
            on_failure,
            on_undelivered: None,
        },
    )
    .await
}

#[inline]
async fn send_reply_inner(
    backend: &Arc<VeloBackend>,
    origin: Option<TransportOrigin>,
    strict: bool,
    response_id: ResponseId,
    frame: OutboundFrame,
    on_error: impl Fn() -> Arc<dyn crate::transports::TransportErrorHandler>,
    delivery: ReplyDelivery,
) -> Result<()> {
    let ReplyDelivery {
        on_failure,
        on_undelivered,
    } = delivery;
    let worker = WorkerId::from_u64(response_id.worker_id());
    let message_type = frame.message_type;
    let error = match backend.try_send_reply_to_worker(worker, origin, strict, frame, on_error()) {
        Ok(Ok(outcome)) => match admitted(outcome).await {
            Ok(()) => return Ok(()),
            Err(error) => error,
        },
        Ok(Err(error)) => error,
        Err(miss) => {
            let reply = ReplyTo {
                origin,
                response_id,
                message_type,
                on_error: on_error(),
                undelivered: on_undelivered,
            };
            // Boxed, so a hit's future does not carry the miss's state.
            Box::pin(finish_reply_miss(backend, miss, reply, on_failure)).await;
            return Ok(());
        }
    };
    if let Some(hook) = on_undelivered {
        hook();
    }
    Err(replace_refused(
        backend,
        error,
        origin,
        response_id,
        message_type,
        on_error(),
    )
    .await)
}

/// What a reply that is finished elsewhere needs to replace itself with an
/// error reply.
struct ReplyTo {
    origin: Option<TransportOrigin>,
    response_id: ResponseId,
    message_type: MessageType,
    on_error: Arc<dyn crate::transports::TransportErrorHandler>,
    undelivered: Option<UndeliveredHook>,
}

/// Finish a reply that missed the table, on the messenger's tracker. A
/// backend built without a messenger has none, and finishes it here.
#[cold]
async fn finish_reply_miss(
    backend: &Arc<VeloBackend>,
    miss: ReplyMiss,
    reply: ReplyTo,
    on_failure: Option<DispatchFailure>,
) {
    // The handler still holds its own guard here, so a drain cannot see
    // zero in between.
    let in_flight = backend.shutdown_state().acquire();
    let task_backend = Arc::clone(backend);
    let task = async move {
        let _in_flight = in_flight;
        let backend = task_backend;
        let Err(error) = backend.send_reply_miss(miss).await else {
            return;
        };
        let ReplyTo {
            origin,
            response_id,
            message_type,
            on_error,
            undelivered,
        } = reply;
        if let Some(hook) = undelivered {
            hook();
        }
        let error =
            replace_refused(&backend, error, origin, response_id, message_type, on_error).await;
        if let Some(failure) = on_failure
            && let Some(metrics) = backend.observability()
        {
            metrics.record_dispatch_failure(failure);
        }
        debug!("Failed to send reply: {error}");
    };
    match backend.reply_tasks() {
        Some(tracker) => drop(tracker.spawn(task)),
        None => task.await,
    }
}

/// Return `error`, first sending a short error reply in place of a reply
/// refused as too large or refused on a strict reply route.
async fn replace_refused(
    backend: &VeloBackend,
    error: anyhow::Error,
    origin: Option<TransportOrigin>,
    response_id: ResponseId,
    message_type: MessageType,
    on_error: Arc<dyn crate::transports::TransportErrorHandler>,
) -> anyhow::Error {
    let replacement = if let Some(too_large) = error.downcast_ref::<ReplyTooLarge>() {
        Some((
            format!("Reply not sent: {too_large}"),
            Some(too_large.capacity),
        ))
    } else if let Some(
        choice @ (crate::transports::choice::TransportChoiceError::NotServedByPeer { .. }
        | crate::transports::choice::TransportChoiceError::NotInstalled { .. }),
    ) = error.downcast_ref::<crate::transports::choice::TransportChoiceError>()
    {
        Some((format!("Reply not sent: {choice}"), None))
    } else {
        None
    };
    if let Some((text, capacity)) = replacement
        && let Err(second) = send_refused_reply(
            backend,
            origin,
            response_id,
            message_type,
            text,
            capacity,
            on_error,
        )
        .await
    {
        error!("Failed to tell the caller that its reply was not sent: {second}");
    }
    error
}

/// The short error reply that takes the place of a refused reply. It echoes no
/// request headers, so its size does not depend on the request, and it uses
/// the non-strict reply route so a caller whose strict route vanished fails at
/// once. When `capacity` is given, its text is cut to the room the header
/// leaves under that limit. If the fallback transport itself refuses the text
/// with [`ReplyTooLarge`], the text is cut to that fallback transport's limit
/// and sent once more. If the bare header alone exceeds the transport limit
/// (a transport under 19 bytes), nothing more is sent.
#[cold]
async fn send_refused_reply(
    backend: &VeloBackend,
    origin: Option<TransportOrigin>,
    response_id: ResponseId,
    message_type: MessageType,
    mut text: String,
    capacity: Option<usize>,
    on_error: Arc<dyn crate::transports::TransportErrorHandler>,
) -> Result<()> {
    let header = match message_type {
        MessageType::Response => encode_response_header(response_id, Outcome::Error, None)
            .map_err(|e| anyhow::anyhow!("Failed to encode response header: {}", e))?,
        _ => encode_event_header(EventType::Ack(response_id, Outcome::Error)),
    };
    let worker = WorkerId::from_u64(response_id.worker_id());
    if let Some(capacity) = capacity {
        let room = capacity.saturating_sub(header.len());
        text.truncate(text.floor_char_boundary(room));
    }
    let first = backend
        .send_reply_to_worker(
            worker,
            origin,
            false,
            OutboundFrame {
                header: header.clone(),
                payload: Bytes::from(text.clone()),
                message_type,
            },
            Arc::clone(&on_error),
        )
        .await;
    if let Err(ref err) = first
        && let Some(ReplyTooLarge { capacity, .. }) = err.downcast_ref::<ReplyTooLarge>()
        && *capacity >= header.len()
    {
        let room = capacity.saturating_sub(header.len());
        text.truncate(text.floor_char_boundary(room));
        return backend
            .send_reply_to_worker(
                worker,
                origin,
                false,
                OutboundFrame {
                    header,
                    payload: Bytes::from(text),
                    message_type,
                },
                on_error,
            )
            .await;
    }
    first
}

async fn send_ack(
    backend: Arc<VeloBackend>,
    origin: Option<TransportOrigin>,
    strict: bool,
    response_id: ResponseId,
    on_failure: DispatchFailure,
) -> Result<()> {
    let frame = OutboundFrame {
        header: encode_event_header(EventType::Ack(response_id, Outcome::Ok)),
        payload: Bytes::new(),
        message_type: MessageType::Ack,
    };
    send_reply(
        &backend,
        origin,
        strict,
        response_id,
        frame,
        get_ack_error_handler,
        Some(on_failure),
    )
    .await
}

#[cfg(feature = "distributed-tracing")]
fn response_type_label(response_type: ResponseType) -> &'static str {
    match response_type {
        ResponseType::FireAndForget => "fire_and_forget",
        ResponseType::AckNack => "ack_nack",
        ResponseType::Unary => "unary",
    }
}

fn handler_response_type(response_type: ResponseType) -> HandlerResponseType {
    match response_type {
        ResponseType::FireAndForget => HandlerResponseType::FireAndForget,
        ResponseType::AckNack => HandlerResponseType::AckNack,
        ResponseType::Unary => HandlerResponseType::Unary,
    }
}

async fn send_nack(
    backend: Arc<VeloBackend>,
    origin: Option<TransportOrigin>,
    strict: bool,
    response_id: ResponseId,
    error_message: String,
    on_failure: DispatchFailure,
) -> Result<()> {
    let frame = OutboundFrame {
        header: encode_event_header(EventType::Ack(response_id, Outcome::Error)),
        payload: Bytes::from(error_message.into_bytes()),
        message_type: MessageType::Ack,
    };
    send_reply(
        &backend,
        origin,
        strict,
        response_id,
        frame,
        get_nack_error_handler,
        Some(on_failure),
    )
    .await
}

async fn send_response_ok(
    backend: Arc<VeloBackend>,
    origin: Option<TransportOrigin>,
    strict: bool,
    response_id: ResponseId,
    headers: Option<std::collections::HashMap<String, String>>,
    on_failure: DispatchFailure,
) -> Result<()> {
    let header = encode_response_header(response_id, Outcome::Ok, headers)
        .map_err(|e| anyhow::anyhow!("Failed to encode response header: {}", e))?;
    let frame = OutboundFrame {
        header,
        payload: Bytes::new(),
        message_type: MessageType::Response,
    };
    send_reply(
        &backend,
        origin,
        strict,
        response_id,
        frame,
        get_response_error_handler,
        Some(on_failure),
    )
    .await
}

async fn send_response(
    backend: Arc<VeloBackend>,
    origin: Option<TransportOrigin>,
    strict: bool,
    response_id: ResponseId,
    headers: Option<std::collections::HashMap<String, String>>,
    payload: Bytes,
    on_failure: DispatchFailure,
) -> Result<()> {
    send_response_with_hook(
        backend,
        origin,
        strict,
        response_id,
        headers,
        payload,
        ReplyDelivery {
            on_failure: Some(on_failure),
            on_undelivered: None,
        },
    )
    .await
}

async fn send_response_with_hook(
    backend: Arc<VeloBackend>,
    origin: Option<TransportOrigin>,
    strict: bool,
    response_id: ResponseId,
    headers: Option<std::collections::HashMap<String, String>>,
    payload: Bytes,
    delivery: ReplyDelivery,
) -> Result<()> {
    let header = match encode_response_header(response_id, Outcome::Ok, headers) {
        Ok(header) => header,
        Err(e) => {
            if let Some(hook) = delivery.on_undelivered {
                hook();
            }
            return Err(anyhow::anyhow!("Failed to encode response header: {}", e));
        }
    };
    let frame = OutboundFrame {
        header,
        payload,
        message_type: MessageType::Response,
    };
    send_reply_inner(
        &backend,
        origin,
        strict,
        response_id,
        frame,
        get_response_error_handler,
        delivery,
    )
    .await
}

async fn send_response_error(
    backend: Arc<VeloBackend>,
    origin: Option<TransportOrigin>,
    strict: bool,
    response_id: ResponseId,
    headers: Option<std::collections::HashMap<String, String>>,
    error_message: String,
    on_failure: DispatchFailure,
) -> Result<()> {
    let header = encode_response_header(response_id, Outcome::Error, headers)
        .map_err(|e| anyhow::anyhow!("Failed to encode response header: {}", e))?;
    let frame = OutboundFrame {
        header,
        payload: Bytes::from(error_message.into_bytes()),
        message_type: MessageType::Response,
    };
    send_reply(
        &backend,
        origin,
        strict,
        response_id,
        frame,
        get_response_error_handler,
        Some(on_failure),
    )
    .await
}

// ============================================================================
// Builder Structs
// ============================================================================

/// Emits the dispatch-mode selectors shared by all three handler builders.
///
/// The setters need no trait bounds, so they go in their own bare `impl` block
/// rather than being threaded through each builder's `where` clause.
macro_rules! impl_dispatch_mode_setters {
    ($ty:ident $(, $generic:ident)*) => {
        impl<E $(, $generic)*> $ty<E $(, $generic)*> {
            /// Run the handler on a task spawned per message. Default.
            pub fn spawn(mut self) -> Self {
                self.ordered = None;
                self
            }

            /// Handle messages from each sending instance in arrival order,
            /// with different senders running in parallel.
            ///
            /// Each sender gets an unbounded queue drained by one task. See
            /// [`OrderingKey::Sender`].
            ///
            /// Ordering is preserved, not created: if a peer is reachable over
            /// several transports, or a connection drops and reconnects
            /// mid-stream, arrival order was already lost upstream.
            ///
            /// Note that on a *unary* handler this serialises request/response
            /// per sender — a client issuing 100 concurrent calls will have
            /// them served one at a time.
            pub fn ordered(self) -> Self {
                self.ordered_with(OrderedConfig::by_sender())
            }

            /// Handle every message on a single lane, in total arrival order
            /// across all senders. See [`OrderingKey::Global`].
            pub fn ordered_global(self) -> Self {
                self.ordered_with(OrderedConfig::global())
            }

            /// Ordered dispatch with explicit configuration.
            pub fn ordered_with(mut self, config: OrderedConfig) -> Self {
                self.ordered = Some(config);
                self
            }

            /// Cap how many lanes may be running the handler at once.
            ///
            /// Only meaningful in ordered mode; call it after `.ordered()`.
            /// Ignored (with a warning) in any other mode. `0` is rejected
            /// immediately because it would park every lane forever.
            pub fn max_concurrent(mut self, limit: usize) -> Self {
                match self.ordered.take() {
                    Some(config) => {
                        self.ordered = Some(config.with_max_concurrent(Some(limit)));
                    }
                    None => {
                        tracing::warn!(
                            target: "crate::messenger::handlers",
                            handler = %self.name,
                            "max_concurrent() ignored: handler is not in ordered mode. \
                             Call .ordered() first."
                        );
                    }
                }
                self
            }
        }
    };
}

/// An ordering configuration selects lanes; no configuration selects one task per message.
fn make_dispatcher<H: ActiveMessageHandler + 'static>(
    adapter: H,
    ordered: Option<OrderedConfig>,
) -> Arc<dyn ActiveMessageDispatcher> {
    match ordered {
        Some(config) => Arc::new(OrderedDispatcher::new(adapter, config)),
        None => Arc::new(SpawnedDispatcher::new(adapter)),
    }
}

pub struct AmHandlerBuilder<E> {
    executor: E,
    name: String,
    ordered: Option<OrderedConfig>,
}

impl<E> AmHandlerBuilder<E>
where
    E: HandlerExecutor<Context, ()> + 'static,
{
    fn new(executor: E, name: String) -> Self {
        Self {
            executor,
            name,
            ordered: None,
        }
    }

    pub fn build(self) -> Handler {
        build_am_handler(self.executor, self.name, self.ordered, |ctx, _| ctx)
    }
}

/// A spawned system handler that sends its own reply after the handler returns.
#[cfg(feature = "services")]
pub(super) fn am_handler_async_with_origin<F, Fut>(name: &str, f: F) -> Handler
where
    F: Fn(Context, Option<TransportOrigin>) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<()>> + Send + 'static,
{
    let executor = AsyncExecutor::new(move |(ctx, origin)| f(ctx, origin));
    build_am_handler(executor, name.into(), None, |ctx, origin| (ctx, origin))
}

fn build_am_handler<E, F, C>(
    executor: E,
    name: String,
    ordered: Option<OrderedConfig>,
    make_input: F,
) -> Handler
where
    E: HandlerExecutor<C, ()> + 'static,
    F: Fn(Context, Option<TransportOrigin>) -> C + Send + Sync + 'static,
    C: Send + 'static,
{
    let adapter = AmExecutorAdapter {
        executor: Arc::new(executor),
        name: Arc::from(name),
        metrics: OnceLock::new(),
        make_input,
    };
    Handler {
        dispatcher: make_dispatcher(adapter, ordered),
    }
}

impl_dispatch_mode_setters!(AmHandlerBuilder);

pub struct UnaryHandlerBuilder<E> {
    executor: E,
    name: String,
    ordered: Option<OrderedConfig>,
    strict_reply: bool,
}

impl<E> UnaryHandlerBuilder<E>
where
    E: HandlerExecutor<Context, Option<Bytes>> + 'static,
{
    fn new(executor: E, name: String) -> Self {
        Self {
            executor,
            name,
            ordered: None,
            strict_reply: false,
        }
    }

    /// Require replies to stay on the request's arrival transport when the
    /// request carries `_rv_strict`.
    pub(crate) fn strict_reply_when_marked(mut self) -> Self {
        self.strict_reply = true;
        self
    }

    pub fn build(self) -> Handler {
        let adapter = UnaryExecutorAdapter::new(self.executor, self.name, self.strict_reply);
        let dispatcher = make_dispatcher(adapter, self.ordered);
        Handler { dispatcher }
    }
}

impl_dispatch_mode_setters!(UnaryHandlerBuilder);

pub struct TypedUnaryHandlerBuilder<E, I, O> {
    executor: E,
    name: String,
    ordered: Option<OrderedConfig>,
    reads_origin: bool,
    strict_reply: bool,
    on_reply_failed: Option<ReplyFailureHook<O>>,
    _phantom: PhantomData<fn(I) -> O>,
}

impl<E, I, O> TypedUnaryHandlerBuilder<E, I, O>
where
    E: HandlerExecutor<TypedContext<I>, O> + 'static,
    I: serde::de::DeserializeOwned + Send + Sync + 'static,
    O: serde::Serialize + Send + Sync + 'static,
{
    fn new(executor: E, name: String) -> Self {
        Self {
            executor,
            name,
            ordered: None,
            reads_origin: false,
            strict_reply: false,
            on_reply_failed: None,
            _phantom: PhantomData,
        }
    }

    /// Let the handler read the transport its request came in on, with
    /// [`request_origin`](crate::transports::choice::request_origin).
    pub(crate) fn reads_origin(mut self) -> Self {
        self.reads_origin = true;
        self
    }

    /// Require replies to stay on the request's arrival transport when the
    /// request carries `_rv_strict`.
    pub(crate) fn strict_reply_when_marked(mut self) -> Self {
        self.strict_reply = true;
        self
    }

    /// Run `hook` with the handler's output if its reply cannot be delivered.
    pub(crate) fn on_reply_failed(mut self, hook: impl Fn(&O) + Send + Sync + 'static) -> Self {
        self.on_reply_failed = Some(Arc::new(hook));
        self
    }

    pub fn build(self) -> Handler {
        let adapter = TypedUnaryExecutorAdapter::new(
            self.executor,
            self.name,
            self.reads_origin,
            self.strict_reply,
            self.on_reply_failed,
        );
        let dispatcher = make_dispatcher(adapter, self.ordered);
        Handler { dispatcher }
    }
}

impl_dispatch_mode_setters!(TypedUnaryHandlerBuilder, I, O);

// ============================================================================
// Entry Point Functions
// ============================================================================

fn am_handler<F>(name: impl Into<String>, f: F) -> AmHandlerBuilder<SyncExecutor<F, Context, ()>>
where
    F: Fn(Context) -> Result<()> + Send + Sync + 'static,
{
    let name = name.into();
    let executor = SyncExecutor::new(f);
    AmHandlerBuilder::new(executor, name)
}

fn am_handler_async<F, Fut>(
    name: impl Into<String>,
    f: F,
) -> AmHandlerBuilder<AsyncExecutor<F, Context, ()>>
where
    F: Fn(Context) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<()>> + Send + 'static,
{
    let name = name.into();
    let executor = AsyncExecutor::new(f);
    AmHandlerBuilder::new(executor, name)
}

fn unary_handler<F>(
    name: impl Into<String>,
    f: F,
) -> UnaryHandlerBuilder<SyncExecutor<F, Context, Option<Bytes>>>
where
    F: Fn(Context) -> UnifiedResponse + Send + Sync + 'static,
{
    let name = name.into();
    let executor = SyncExecutor::new(f);
    UnaryHandlerBuilder::new(executor, name)
}

fn unary_handler_async<F, Fut>(
    name: impl Into<String>,
    f: F,
) -> UnaryHandlerBuilder<AsyncExecutor<F, Context, Option<Bytes>>>
where
    F: Fn(Context) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = UnifiedResponse> + Send + 'static,
{
    let name = name.into();
    let executor = AsyncExecutor::new(f);
    UnaryHandlerBuilder::new(executor, name)
}

fn typed_unary<I, O, F>(
    name: impl Into<String>,
    f: F,
) -> TypedUnaryHandlerBuilder<SyncExecutor<F, TypedContext<I>, O>, I, O>
where
    I: serde::de::DeserializeOwned + Send + Sync + 'static,
    O: serde::Serialize + Send + Sync + 'static,
    F: Fn(TypedContext<I>) -> Result<O> + Send + Sync + 'static,
{
    let name = name.into();
    let executor = SyncExecutor::new(f);
    TypedUnaryHandlerBuilder::new(executor, name)
}

fn typed_unary_async<I, O, F, Fut>(
    name: impl Into<String>,
    f: F,
) -> TypedUnaryHandlerBuilder<AsyncExecutor<F, TypedContext<I>, O>, I, O>
where
    I: serde::de::DeserializeOwned + Send + Sync + 'static,
    O: serde::Serialize + Send + Sync + 'static,
    F: Fn(TypedContext<I>) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<O>> + Send + 'static,
{
    let name = name.into();
    let executor = AsyncExecutor::new(f);
    TypedUnaryHandlerBuilder::new(executor, name)
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use serde::{Deserialize, Serialize};

    #[derive(Serialize, Deserialize, Debug, Clone)]
    struct PingRequest {
        message: String,
    }

    #[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
    struct PingResponse {
        echo: String,
    }

    #[test]
    fn test_am_handler_builder() {
        let handler = am_handler("test_am", |_ctx| Ok(())).build();
        assert_eq!(handler.name(), "test_am");

        let handler = am_handler("test_am_spawn", |_ctx| Ok(())).spawn().build();
        assert_eq!(handler.name(), "test_am_spawn");
    }

    #[test]
    fn test_am_handler_async_builder() {
        let handler = am_handler_async("test_am_async", |_ctx| async move { Ok(()) }).build();
        assert_eq!(handler.name(), "test_am_async");
    }

    #[test]
    fn test_unary_handler_builder() {
        let handler = unary_handler("test_unary", |_ctx| Ok(None)).build();
        assert_eq!(handler.name(), "test_unary");
    }

    #[test]
    fn test_unary_handler_async_builder() {
        let handler =
            unary_handler_async("test_unary_async", |_ctx| async move { Ok(None) }).build();
        assert_eq!(handler.name(), "test_unary_async");
    }

    #[test]
    fn test_typed_unary_builder() {
        let handler = typed_unary("test_typed", |ctx: TypedContext<PingRequest>| {
            Ok(PingResponse {
                echo: ctx.input.message,
            })
        })
        .build();
        assert_eq!(handler.name(), "test_typed");
    }

    #[test]
    fn test_typed_unary_async_builder() {
        let handler = typed_unary_async(
            "test_typed_async",
            |ctx: TypedContext<PingRequest>| async move {
                Ok(PingResponse {
                    echo: ctx.input.message,
                })
            },
        )
        .build();
        assert_eq!(handler.name(), "test_typed_async");
    }

    #[test]
    fn test_ordered_dispatch_modes_build_on_every_builder() {
        // The dispatch-mode setters come from a macro, so this pins that all
        // three builders actually got them and that `build()` accepts the mode.
        let handler = am_handler("am_ordered", |_ctx| Ok(())).ordered().build();
        assert_eq!(handler.name(), "am_ordered");

        let handler = unary_handler("unary_ordered", |_ctx| Ok(None))
            .ordered_global()
            .build();
        assert_eq!(handler.name(), "unary_ordered");

        let handler = typed_unary("typed_ordered", |ctx: TypedContext<PingRequest>| {
            Ok(PingResponse {
                echo: ctx.input.message,
            })
        })
        .ordered()
        .max_concurrent(4)
        .build();
        assert_eq!(handler.name(), "typed_ordered");

        let handler = am_handler_async("am_ordered_with", |_ctx| async move { Ok(()) })
            .ordered_with(
                OrderedConfig::by_sender()
                    .with_idle_lane_ttl(None)
                    .with_max_queue_depth(Some(16))
                    .with_overflow(OverflowPolicy::Reject),
            )
            .build();
        assert_eq!(handler.name(), "am_ordered_with");
    }

    #[test]
    fn test_ordered_defaults_to_per_sender_lanes() {
        let builder = am_handler("defaults", |_ctx| Ok(())).ordered();
        let config = builder.ordered.expect("ordered config");
        assert_eq!(config.key, OrderingKey::Sender);
        assert_eq!(config.idle_lane_ttl, Some(Duration::from_secs(30)));
        assert_eq!(config.max_concurrent, None, "unbounded unless asked");
        assert_eq!(config.max_queue_depth, None, "unbounded unless asked");
        assert_eq!(config.overflow, OverflowPolicy::Warn);

        let builder = am_handler("global", |_ctx| Ok(())).ordered_global();
        assert_eq!(
            builder.ordered.expect("ordered config").key,
            OrderingKey::Global
        );
    }

    #[test]
    fn test_dispatch_mode_last_call_wins() {
        // `.ordered()` after `.spawn()` wins...
        let builder = am_handler("a", |_ctx| Ok(())).spawn().ordered();
        assert!(builder.ordered.is_some());

        // ...and `.spawn()` after `.ordered()` wins, clearing the config so a
        // stale `max_concurrent` cannot leak into a non-ordered handler.
        let builder = am_handler("b", |_ctx| Ok(()))
            .ordered()
            .max_concurrent(8)
            .spawn();
        assert!(builder.ordered.is_none());
    }

    #[test]
    fn test_max_concurrent_applies_only_in_ordered_mode() {
        let builder = am_handler("limited", |_ctx| Ok(()))
            .ordered()
            .max_concurrent(32);
        assert_eq!(
            builder.ordered.expect("ordered config").max_concurrent,
            Some(32)
        );

        // Outside ordered mode there is no lane to limit, so this warns and is
        // otherwise a no-op rather than silently switching modes.
        let builder = am_handler("unlimited", |_ctx| Ok(())).max_concurrent(32);
        assert!(builder.ordered.is_none());
    }

    #[test]
    #[should_panic(expected = "max_concurrent must be greater than zero")]
    fn test_ordered_config_rejects_zero_concurrency() {
        let _ = OrderedConfig::by_sender().with_max_concurrent(Some(0));
    }

    #[test]
    #[should_panic(expected = "max_queue_depth must be greater than zero")]
    fn test_ordered_config_rejects_zero_queue_depth() {
        // A cap of zero would shed or warn on every single message, so the
        // handler would silently never run.
        let _ = OrderedConfig::by_sender().with_max_queue_depth(Some(0));
    }
}
