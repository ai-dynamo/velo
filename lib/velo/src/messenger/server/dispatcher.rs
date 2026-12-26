// SPDX-FileCopyrightText: Copyright (c) 2024-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Message dispatcher for active message routing.

use crate::observability::{DispatchFailure, OrderedMetricsHandle};
use crate::transports::VeloBackend;
use bytes::Bytes;
use dashmap::DashMap;
use futures::FutureExt;
use futures::future::BoxFuture;
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, OnceLock, Weak};
use std::time::Instant;
use tokio::sync::Semaphore;
use tracing::{error, trace, warn};
use velo_ext::WorkerId;

use crate::Messenger;
use crate::messenger::common::events::{EventType, Outcome, encode_event_header};
use crate::messenger::common::messages::ResponseType;
use crate::messenger::common::responses::ResponseId;
use crate::messenger::handlers::{OrderedConfig, OrderingKey, OverflowPolicy};
use crate::messenger::large_payload::{RefusalHook, RefusedPayload};
use crate::messenger::server::lanes::{LaneObserver, LaneRouter, LaneRouterConfig};

/// Context passed to handlers during dispatch.
#[derive(Clone)]
pub(crate) struct HandlerContext {
    /// The response ID for correlation
    pub message_id: ResponseId,

    /// Message payload
    pub payload: Bytes,

    /// Response type (FireAndForget, AckNack, Unary)
    pub response_type: ResponseType,

    /// Optional user headers (for tracing, metadata, etc.)
    pub headers: Option<std::collections::HashMap<String, String>>,

    /// The messenger system for handler access
    pub system: Arc<Messenger>,

    /// In-flight guard for graceful-shutdown drain tracking. Acquired when
    /// the message is pulled off the inbound channel; the handler wrapper
    /// moves it into the handler future so it is held until the invocation
    /// (including its response send) completes, which is what
    /// `ShutdownState::wait_for_drain` waits on. `Arc` so the derived `Clone`
    /// counts a message once, not once per context clone.
    pub in_flight: Option<Arc<velo_ext::InFlightGuard>>,

    /// The transport the request came in on. The reply goes back over it.
    pub origin: Option<velo_ext::TransportOrigin>,
}

/// A decoded inbound message, before it is bound to the Messenger.
///
/// Dispatch takes this and a borrowed Messenger, so each dispatcher decides
/// when to take its own reference: a spawned handler takes it at once, and an
/// ordered lane only when it takes the message off its queue. A queued message
/// that held the Messenger would keep its final drop, and so its transport
/// teardown, from running while the lane waits on a reply to a stalled peer.
pub(crate) struct InboundCall {
    pub message_id: ResponseId,
    pub payload: Bytes,
    pub response_type: ResponseType,
    pub headers: Option<std::collections::HashMap<String, String>>,
    /// The payload was staged and fetched before dispatch, outside the order
    /// the messages arrived in. Its staging headers are already gone from
    /// `headers`, so this is how a dispatcher knows.
    pub staged: bool,
    /// See [`HandlerContext::in_flight`].
    pub in_flight: Option<Arc<velo_ext::InFlightGuard>>,
    /// The transport the request came in on. The reply goes back over it.
    pub origin: Option<velo_ext::TransportOrigin>,
}

impl InboundCall {
    /// Bind the message to the Messenger for its handler.
    pub(crate) fn into_context(self, system: Arc<Messenger>) -> HandlerContext {
        HandlerContext {
            message_id: self.message_id,
            payload: self.payload,
            response_type: self.response_type,
            headers: self.headers,
            system,
            in_flight: self.in_flight,
            origin: self.origin,
        }
    }
}

/// A staged message whose payload could not be fetched, waiting for its
/// handler's refusal hook.
pub(crate) struct StagedRefusal {
    pub(crate) sender: WorkerId,
    pub(crate) headers: Option<std::collections::HashMap<String, String>>,
    pub(crate) error: anyhow::Error,
    /// Held until the hook has run, so the drain waits for it.
    pub(crate) in_flight: Option<Arc<velo_ext::InFlightGuard>>,
}

/// A refusal hook bound to its refusal, ready to run.
pub(crate) type RefusalRun = Box<dyn FnOnce() + Send>;

/// Base trait for active message handlers.
pub(crate) trait ActiveMessageHandler: Send + Sync {
    /// Handle a message asynchronously
    fn handle(
        &self,
        ctx: HandlerContext,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'static>>;

    /// Get the handler name
    fn name(&self) -> &str;
}

/// Trait for dispatching messages to handlers.
pub(crate) trait ActiveMessageDispatcher: Send + Sync {
    /// Get the handler name
    fn name(&self) -> &str;

    /// Dispatch a message to the handler (non-async, kicks off handler execution)
    fn dispatch(&self, call: InboundCall, system: &Arc<Messenger>);

    /// Run the refusal hook of a staged message from `sender` in the order
    /// this dispatcher keeps for that sender. With no order to keep, it runs
    /// now.
    fn dispatch_refusal(&self, run: RefusalRun, sender: WorkerId, system: &Arc<Messenger>) {
        let _ = (sender, system);
        run();
    }

    /// The same handler, run on velo's task runtime rather than the
    /// messenger's. Chosen once, before the handler is registered, so dispatch
    /// pays nothing for the choice. For velo's own handlers and for those a
    /// caller asked for with `Handler::on_task_runtime`. No other: a runtime
    /// of velo's own can have one thread, and work there can stall velo.
    fn on_task_runtime(self: Arc<Self>) -> Arc<dyn ActiveMessageDispatcher>;
}

/// Catch both a panic in `handle()` and a panic while its future is polled.
/// Keep the admission guard until the error reply reaches its transport queue.
async fn run_handler<H: ActiveMessageHandler + 'static>(
    handler: &H,
    ctx: HandlerContext,
    failure: DispatchFailure,
) {
    let message_id = ctx.message_id;
    let response_type = ctx.response_type;
    // The backend, not the Messenger: the reply can wait on admission to a
    // peer that stopped reading, and holding the Messenger there would keep
    // its final drop, and so its transport teardown, from ever happening.
    let backend = Arc::clone(ctx.system.backend());
    let in_flight = ctx.in_flight.clone();
    let origin = ctx.origin;
    trace!(target: "crate::messenger::dispatcher", handler = %handler.name(), "Handler task started");
    let outcome = AssertUnwindSafe(async { handler.handle(ctx).await })
        .catch_unwind()
        .await;
    if let Err(panic) = outcome {
        // Read from the backend only here: a clone of the metrics handle per
        // message would cost every handler call an atomic for a panic path.
        if let Some(metrics) = backend.observability() {
            metrics.record_dispatch_failure(failure);
        }
        let reason = panic
            .downcast_ref::<&str>()
            .copied()
            .or_else(|| panic.downcast_ref::<String>().map(String::as_str))
            .unwrap_or("non-string panic payload");
        error!(
            target: "crate::messenger::dispatcher",
            handler = %handler.name(),
            message_id = %message_id,
            panic = reason,
            "Handler panicked"
        );
        fail_fast(
            &backend,
            handler.name(),
            message_id,
            origin,
            response_type,
            "handler panicked",
            in_flight,
        )
        .await;
    }
    trace!(target: "crate::messenger::dispatcher", handler = %handler.name(), "Handler task completed");
}

/// Send an error response so a waiting caller fails immediately instead of
/// hanging until its own timeout. No-op for fire-and-forget. Awaited inline,
/// so the caller's task tracking covers the reply; `in_flight` is held until
/// the reply is sent. A reply to a caller the peer table forgot finishes on
/// the messenger's tracker under its own guard; see `handlers::send_reply`.
async fn fail_fast(
    backend: &Arc<VeloBackend>,
    handler: &str,
    message_id: ResponseId,
    origin: Option<velo_ext::TransportOrigin>,
    response_type: ResponseType,
    reason: &'static str,
    in_flight: Option<Arc<velo_ext::InFlightGuard>>,
) {
    if matches!(response_type, ResponseType::FireAndForget) {
        return;
    }
    let _in_flight = in_flight;
    send_error_reply(
        backend,
        handler,
        message_id,
        origin,
        format!("Handler failed: {reason}"),
    )
    .await;
}

/// Send an error response to the caller and log a failure to do so. Admission
/// refusals are expected during shutdown, so they are not logged. A caller
/// the table missed is looked up on a task when the node has discovery, and
/// that task logs a failure at `debug!`; this function never sees it.
pub(crate) async fn send_error_reply(
    backend: &Arc<VeloBackend>,
    handler: &str,
    message_id: ResponseId,
    origin: Option<velo_ext::TransportOrigin>,
    message: String,
) {
    if let Err(e) =
        DispatcherHub::send_error_response_static(backend, message_id, origin, message).await
        && !e.is::<crate::transports::AdmissionError>()
    {
        error!(
            target: "crate::messenger::dispatcher",
            handler = %handler,
            message_id = %message_id,
            error = %e,
            "Failed to send error response"
        );
    }
}

/// Run each handler on its own task. The context keeps its drain guard.
///
/// `ON_TASK_RUNTIME` picks the runtime the task is spawned on: the
/// messenger's (application handlers), or velo's task runtime (velo's own
/// handlers). A const, not a field, so neither dispatch branches on it.
pub(crate) struct SpawnedDispatcher<H: ActiveMessageHandler, const ON_TASK_RUNTIME: bool = false> {
    handler: Arc<H>,
}

impl<H: ActiveMessageHandler> SpawnedDispatcher<H> {
    pub fn new(handler: H) -> Self {
        Self {
            handler: Arc::new(handler),
        }
    }
}

impl<H: ActiveMessageHandler + 'static, const ON_TASK_RUNTIME: bool> ActiveMessageDispatcher
    for SpawnedDispatcher<H, ON_TASK_RUNTIME>
{
    fn name(&self) -> &str {
        self.handler.name()
    }

    fn dispatch(&self, call: InboundCall, system: &Arc<Messenger>) {
        let handler = self.handler.clone();
        let ctx = call.into_context(Arc::clone(system));
        // velo's own handlers run where velo's other tasks do, so a held
        // application worker cannot stall them. From the inbound loop, which
        // is on that runtime, this is a local push.
        if ON_TASK_RUNTIME {
            system.task_runtime().spawn(async move {
                run_handler(&*handler, ctx, DispatchFailure::HandlerPanic).await;
            });
            return;
        }
        // On the messenger's runtime, not the current one: this runs on the
        // inbound loop, which may be on velo's own runtime. From a worker of
        // the messenger's runtime it is the same local push as `tokio::spawn`.
        system.runtime().spawn(async move {
            run_handler(&*handler, ctx, DispatchFailure::HandlerPanic).await;
        });
    }

    fn on_task_runtime(self: Arc<Self>) -> Arc<dyn ActiveMessageDispatcher> {
        Arc::new(SpawnedDispatcher::<H, true> {
            handler: Arc::clone(&self.handler),
        })
    }
}

/// Dispatcher implementation that serialises handler execution on per-key
/// ordering lanes.
///
/// Each lane is an unbounded channel drained by a single task, so messages
/// sharing a lane key are handled strictly in arrival order. Lanes for distinct
/// keys run concurrently, bounded by an optional semaphore.
///
/// Ordering is *preserved*, not created: this dispatcher hands messages to the
/// handler in the order they reached the messenger's receive loop. If a peer is
/// reachable over several transports, or a connection drops and reconnects
/// mid-stream, arrival order was already scrambled upstream and no dispatcher
/// can restore it.
pub(crate) struct OrderedDispatcher<H: ActiveMessageHandler> {
    handler: Arc<H>,
    config: OrderedConfig,
    /// Built on first dispatch — the runtime handle, task tracker, and metrics
    /// registry it needs are only reachable via `HandlerContext::system`, which
    /// does not exist when the handler is built.
    bound: OnceLock<BoundRouter>,
    /// Caps how many lanes may be mid-handler at once. Acquired per message
    /// *inside* the lane loop, so per-lane ordering is untouched: a lane that
    /// cannot get a permit parks with its queue intact.
    limiter: Option<Arc<Semaphore>>,
    /// The rendezvous-ordering caveat is worth saying once per handler, not
    /// once per message.
    rendezvous_warning: std::sync::Once,
    /// Likewise for load shedding: the counter carries the rate, the log line
    /// only needs to make it discoverable.
    shed_warning: std::sync::Once,
}

/// The parts of an [`OrderedDispatcher`] that need a live `Messenger`.
struct BoundRouter {
    router: Arc<LaneRouter<LaneKey, LaneItem>>,
    metrics: Option<OrderedMetricsHandle>,
}

/// The partition a message is routed to.
///
/// `None` is the single lane used by [`OrderingKey::Global`]; `Some(worker)`
/// is the per-sender lane used by [`OrderingKey::Sender`].
type LaneKey = Option<WorkerId>;

/// What every item on one ordered dispatcher's lanes shares.
struct LaneShared<H> {
    handler: Arc<H>,
    limiter: Option<Arc<Semaphore>>,
    metrics: Option<OrderedMetricsHandle>,
    messenger: Weak<Messenger>,
}

/// A message queued on an ordering lane, or the refusal of a staged one.
struct LaneItem {
    work: LaneWork,
    enqueued_at: Instant,
}

enum LaneWork {
    Call(InboundCall),
    Refusal(RefusalRun),
}

/// Bridges lane lifecycle events onto the Prometheus handle.
struct OrderedLaneObserver {
    metrics: OrderedMetricsHandle,
}

impl LaneObserver for OrderedLaneObserver {
    fn lane_created(&self) {
        self.metrics.lane_created();
    }

    fn lane_closed(&self) {
        self.metrics.lane_closed();
    }
}

impl<H: ActiveMessageHandler + 'static> OrderedDispatcher<H> {
    pub fn new(handler: H, config: OrderedConfig) -> Self {
        Self::with_handler(Arc::new(handler), config)
    }

    fn with_handler(handler: Arc<H>, config: OrderedConfig) -> Self {
        let limiter = config
            .max_concurrent
            .map(|limit| Arc::new(Semaphore::new(limit)));
        Self {
            handler,
            config,
            bound: OnceLock::new(),
            limiter,
            rendezvous_warning: std::sync::Once::new(),
            shed_warning: std::sync::Once::new(),
        }
    }

    fn lane_key(&self, call: &InboundCall) -> LaneKey {
        // The sender's worker id is bit-packed into the response id it
        // minted, so this needs no wire support. `WorkerId` is a
        // collision-resistant hash of the sender's `InstanceId`, so keying on
        // it partitions by sending instance. It is 128 bits down to 64, so a
        // collision would merge two peers onto one lane -- harmless for
        // ordering (it only over-serialises), which is why this is the lane
        // key rather than the identity handlers see.
        self.sender_lane(WorkerId::from_u64(call.message_id.worker_id()))
    }

    fn sender_lane(&self, sender: WorkerId) -> LaneKey {
        match self.config.key {
            OrderingKey::Global => None,
            OrderingKey::Sender => Some(sender),
        }
    }

    fn bind(&self, system: &Arc<Messenger>) -> BoundRouter {
        let handler_name = self.handler.name();
        let metrics = system
            .observability()
            .as_ref()
            .and_then(|m| m.bind_ordered_dispatcher(handler_name));

        // One `Arc` for everything an item needs, so taking an item off a
        // lane costs one reference count, not one per part.
        let shared = Arc::new(LaneShared {
            handler: Arc::clone(&self.handler),
            limiter: self.limiter.clone(),
            metrics: metrics.clone(),
            messenger: Arc::downgrade(system),
        });
        let consumer = Arc::new(move |item: LaneItem| {
            let shared = Arc::clone(&shared);

            Box::pin(async move {
                if let Some(metrics) = shared.metrics.as_ref() {
                    metrics.observe_wait(item.enqueued_at.elapsed());
                }

                // Held for the duration of the handler. Tokio's semaphore is
                // FIFO-fair, so a busy handler cannot starve any lane.
                let _permit = match shared.limiter.as_ref() {
                    Some(sem) => sem.acquire().await.ok(),
                    None => None,
                };

                match item.work {
                    // Upgraded only now, after the permit: a reference held
                    // while the item waited would keep the Messenger alive
                    // behind a stalled reply. Gone means the instance is being
                    // torn down, and the item, with its drain guard, drops
                    // unhandled.
                    LaneWork::Call(call) => {
                        if let Some(system) = shared.messenger.upgrade() {
                            let ctx = call.into_context(system);
                            run_handler(
                                &*shared.handler,
                                ctx,
                                DispatchFailure::OrderedHandlerPanic,
                            )
                            .await;
                        }
                    }
                    LaneWork::Refusal(run) => run_refusal(run, shared.handler.name()),
                }

                if let Some(metrics) = shared.metrics.as_ref() {
                    metrics.dequeued();
                }
            }) as BoxFuture<'static, ()>
        });

        let observer = metrics
            .clone()
            .map(|metrics| Arc::new(OrderedLaneObserver { metrics }) as Arc<dyn LaneObserver>);

        let router = Arc::new(LaneRouter::new(
            consumer,
            LaneRouterConfig {
                idle_ttl: self.config.idle_lane_ttl,
                runtime: if self.config.on_task_runtime {
                    system.task_runtime().clone()
                } else {
                    system.runtime().clone()
                },
                tracker: system.tracker().clone(),
                observer,
            },
        ));

        BoundRouter { router, metrics }
    }
}

impl<H: ActiveMessageHandler + 'static> ActiveMessageDispatcher for OrderedDispatcher<H> {
    fn name(&self) -> &str {
        self.handler.name()
    }

    fn on_task_runtime(self: Arc<Self>) -> Arc<dyn ActiveMessageDispatcher> {
        if self.config.on_task_runtime {
            return self;
        }
        // Called at registration, before any dispatch has bound the lanes.
        let mut config = self.config.clone();
        config.on_task_runtime = true;
        Arc::new(Self::with_handler(Arc::clone(&self.handler), config))
    }

    fn dispatch(&self, call: InboundCall, system: &Arc<Messenger>) {
        // One lazy init for both the router and the pre-labelled metrics, so
        // the hot path does no `with_label_values` lookups.
        let bound = self.bound.get_or_init(|| self.bind(system));
        let metrics = bound.metrics.as_ref();

        // The rendezvous path resolves large payloads in a detached task before
        // dispatching (see `create_message_handler`), so two rendezvous
        // messages from one sender can reach us out of order. Ordered mode
        // cannot restore that; warn once so it is not silently surprising.
        if call.staged {
            self.rendezvous_warning.call_once(|| {
                warn!(
                    target: "crate::messenger::dispatcher",
                    handler = %self.handler.name(),
                    "Rendezvous (large-payload) messages resolve out-of-band and are not \
                     ordered relative to each other, even on an ordered handler"
                );
            });
        }

        // `max_queue_depth` bounds a single lane, not the handler: with
        // per-sender lanes a handler-wide cap would let one backed-up peer shed
        // traffic from peers whose lanes are empty, defeating the isolation
        // `OrderingKey::Sender` exists to provide. Only `Reject` passes the cap
        // down as an admission limit; `Warn` always enqueues and inspects the
        // resulting depth.
        let capacity = match self.config.overflow {
            OverflowPolicy::Reject => self.config.max_queue_depth,
            OverflowPolicy::Warn => None,
        };

        let key = self.lane_key(&call);
        let message_id = call.message_id;
        let response_type = call.response_type;

        match bound.router.route(
            key,
            LaneItem {
                work: LaneWork::Call(call),
                enqueued_at: Instant::now(),
            },
            capacity,
        ) {
            Ok(depth_before) => {
                if let Some(metrics) = metrics {
                    metrics.enqueued();
                }
                // Edge-triggered: `depth_before == limit` is the message that
                // takes this lane over the cap. Deeper backlogs stay quiet
                // until the lane drains below the limit and crosses again, so
                // this cannot flood the receive loop the way a per-message
                // warn would.
                if let Some(limit) = self.config.max_queue_depth
                    && depth_before == limit
                {
                    warn!(
                        target: "crate::messenger::dispatcher",
                        handler = %self.handler.name(),
                        limit,
                        lane = ?key,
                        "Ordered lane exceeded max_queue_depth"
                    );
                }
            }
            Err(shed) => {
                // Every shed message is counted; the log line fires once per
                // handler so a shed storm cannot flood. `OrderedLaneShed` is
                // the signal to alert on.
                if let Some(m) = system.observability().as_ref() {
                    m.record_dispatch_failure(DispatchFailure::OrderedLaneShed);
                }
                self.shed_warning.call_once(|| {
                    warn!(
                        target: "crate::messenger::dispatcher",
                        handler = %self.handler.name(),
                        limit = self.config.max_queue_depth.unwrap_or_default(),
                        lane = ?key,
                        "Shedding messages: ordered lane is at max_queue_depth. \
                         Logged once per handler; see velo_messenger_dispatch_failures_total \
                         {{reason=\"ordered_lane_shed\"}} for the rate"
                    );
                });
                // Fire-and-forget has no caller to tell, and the shed path
                // must stay cheaper than accepting.
                if matches!(response_type, ResponseType::FireAndForget) {
                    return;
                }
                // `dispatch` is sync, so the reply needs its own task; the
                // tracker keeps it from being untracked.
                // The backend, not the Messenger, for the reason `run_handler`
                // gives.
                let LaneWork::Call(call) = shed.work else {
                    return;
                };
                let backend = Arc::clone(system.backend());
                let handler_name = self.handler.name().to_string();
                let in_flight = call.in_flight;
                let origin = call.origin;
                system.tracker().clone().spawn(async move {
                    fail_fast(
                        &backend,
                        &handler_name,
                        message_id,
                        origin,
                        response_type,
                        "ordered lane queue full",
                        in_flight,
                    )
                    .await;
                });
            }
        }
    }

    /// Queue the refusal on the sender's lane, behind the messages that
    /// arrived before the staged one. Its fetch ran on a task of its own, so
    /// a refusal run at once can overtake them. No queue cap: a refusal
    /// that was shed would leave the messages it ends waiting for good.
    fn dispatch_refusal(&self, run: RefusalRun, sender: WorkerId, system: &Arc<Messenger>) {
        let bound = self.bound.get_or_init(|| self.bind(system));
        let item = LaneItem {
            work: LaneWork::Refusal(run),
            enqueued_at: Instant::now(),
        };
        match bound.router.route(self.sender_lane(sender), item, None) {
            Ok(_) => {
                if let Some(metrics) = bound.metrics.as_ref() {
                    metrics.enqueued();
                }
            }
            // Only a cap sheds, and this route has none.
            Err(shed) => {
                if let LaneWork::Refusal(run) = shed.work {
                    run_refusal(run, self.handler.name());
                }
            }
        }
    }
}

/// Run a refusal hook. A panic in it is logged, so it cannot end the lane
/// that runs it.
fn run_refusal(run: RefusalRun, handler: &str) {
    if std::panic::catch_unwind(AssertUnwindSafe(run)).is_err() {
        error!(
            target: "crate::messenger::dispatcher",
            handler = %handler,
            "A refusal hook panicked"
        );
    }
}

/// Main message dispatcher hub that routes messages to handlers.
pub(crate) struct DispatcherHub {
    /// Handler registry shared with registration.
    /// Shared with HandlerManager so registration is immediately visible.
    handlers: Arc<DashMap<String, Arc<dyn ActiveMessageDispatcher>>>,

    /// Backend for sending messages
    backend: Arc<VeloBackend>,

    /// Messenger system reference (late-bound via OnceLock)
    system: OnceLock<Weak<Messenger>>,

    /// Notifies waiters when `system` has been set
    system_ready: tokio::sync::Notify,

    /// Hooks run when a payload staged for the named handler cannot be
    /// fetched. Written once per handler at startup, read only on a refusal.
    refusals: DashMap<String, RefusalHook>,
}

impl DispatcherHub {
    /// Create a new dispatcher hub
    pub fn new(backend: Arc<VeloBackend>) -> Self {
        Self {
            handlers: Arc::new(DashMap::new()),
            backend,
            system: OnceLock::new(),
            system_ready: tokio::sync::Notify::new(),
            refusals: DashMap::new(),
        }
    }

    /// Initialize the system reference (must be called exactly once before dispatching)
    pub fn set_system(&self, system: Arc<Messenger>) -> anyhow::Result<()> {
        self.system
            .set(Arc::downgrade(&system))
            .map_err(|_| anyhow::anyhow!("System already initialized"))?;
        self.system_ready.notify_waiters();
        Ok(())
    }

    /// Upgrade the weakly held messenger. Each call is a CAS loop, so the
    /// receive loop calls this once per burst, not per message (`BurstRef`).
    pub(crate) fn system(&self) -> Option<Arc<Messenger>> {
        self.system.get().and_then(Weak::upgrade)
    }

    /// Wait until all startup handlers have been installed.
    pub(crate) async fn wait_for_system(&self) {
        if self.system.get().is_some() {
            return;
        }
        let notified = self.system_ready.notified();
        if self.system.get().is_none() {
            notified.await;
        }
    }

    /// Get a clone of the handlers Arc for sharing with HandlerManager.
    pub(crate) fn handlers_arc(&self) -> Arc<DashMap<String, Arc<dyn ActiveMessageDispatcher>>> {
        self.handlers.clone()
    }

    /// Get a list of all registered handler names
    pub(crate) fn list_handlers(&self) -> Vec<String> {
        self.handlers
            .iter()
            .map(|entry| entry.key().clone())
            .collect()
    }

    /// Run `hook` when a payload staged for `handler_name` cannot be fetched.
    pub(crate) fn on_refused(&self, handler_name: &str, hook: RefusalHook) {
        self.refusals.insert(handler_name.to_string(), hook);
    }

    /// Tell `handler_name`'s refusal hook, if it has one, that a payload
    /// staged for it could not be fetched. The hook runs in the order the
    /// handler's dispatcher keeps for the sender: on an ordered handler,
    /// after the messages from that sender that arrived before the staged
    /// one.
    pub(crate) fn refused(&self, handler_name: &str, refusal: StagedRefusal) {
        // Cloned out so the hook does not run under the map's shard lock.
        let Some(hook) = self
            .refusals
            .get(handler_name)
            .map(|entry| Arc::clone(entry.value()))
        else {
            return;
        };
        let sender = refusal.sender;
        let run: RefusalRun = Box::new(move || {
            hook(&RefusedPayload {
                sender: refusal.sender,
                headers: refusal.headers.as_ref(),
                error: &refusal.error,
            });
            drop(refusal.in_flight);
        });
        let dispatcher = self
            .handlers
            .get(handler_name)
            .map(|entry| Arc::clone(entry.value()));
        match (dispatcher, self.system()) {
            (Some(dispatcher), Some(system)) => dispatcher.dispatch_refusal(run, sender, &system),
            // No dispatcher, so no order to keep. Without the messenger the
            // instance is being torn down.
            _ => run(),
        }
    }

    /// Dispatch a message to the appropriate handler
    pub fn dispatch_message(&self, handler_name: &str, call: InboundCall, system: &Arc<Messenger>) {
        match self.handlers.get(handler_name) {
            Some(dispatcher) => {
                dispatcher.dispatch(call, system);
            }
            None => {
                self.handle_unknown_handler(handler_name, call, system);
            }
        }
    }

    /// Handle messages for unknown handlers
    fn handle_unknown_handler(&self, handler_name: &str, ctx: InboundCall, system: &Messenger) {
        if let Some(metrics) = system.observability().as_ref() {
            metrics.record_dispatch_failure(DispatchFailure::DispatchUnknownHandler);
        }
        error!(
            target: "crate::messenger::dispatcher",
            handler = %handler_name,
            message_id = %ctx.message_id,
            "No handler registered for message"
        );

        let backend = self.backend.clone();
        let message_id = ctx.message_id;
        let handler_name = handler_name.to_string();

        match ctx.response_type {
            ResponseType::AckNack | ResponseType::Unary => {
                let error_message = format!("Handler '{}' not found", handler_name);
                tokio::spawn(async move {
                    let _in_flight = ctx.in_flight;
                    send_error_reply(
                        &backend,
                        &handler_name,
                        message_id,
                        ctx.origin,
                        error_message,
                    )
                    .await;
                });
            }
            ResponseType::FireAndForget => {
                warn!(
                    target: "crate::messenger::dispatcher",
                    handler = %handler_name,
                    "Fire-and-forget message to unknown handler, no response sent"
                );
            }
        }
    }

    /// Send an error response back to the sender (static method)
    async fn send_error_response_static(
        backend: &Arc<VeloBackend>,
        response_id: ResponseId,
        origin: Option<velo_ext::TransportOrigin>,
        error_message: String,
    ) -> anyhow::Result<()> {
        use crate::transports::MessageType;

        let header = encode_event_header(EventType::Ack(response_id, Outcome::Error));
        let payload = Bytes::from(error_message.into_bytes());

        struct DispatcherErrorHandler;
        impl crate::transports::TransportErrorHandler for DispatcherErrorHandler {
            fn on_error(&self, _header: Bytes, _payload: Bytes, error: String) {
                error!(target: "crate::messenger::dispatcher", "Failed to send error response: {}", error);
            }
        }

        static ERROR_HANDLER: std::sync::OnceLock<
            Arc<dyn crate::transports::TransportErrorHandler>,
        > = std::sync::OnceLock::new();
        // The path a handler's replies take, so that an error over the
        // transport's frame limit is replaced by a short one here too.
        crate::messenger::handlers::send_reply(
            backend,
            origin,
            false,
            response_id,
            crate::transports::OutboundFrame {
                header,
                payload,
                message_type: MessageType::Ack,
            },
            || {
                ERROR_HANDLER
                    .get_or_init(|| Arc::new(DispatcherErrorHandler))
                    .clone()
            },
            // Not a handler's reply: no counter takes a failure. The caller
            // logs one returned here; a miss finished on a task is logged
            // there, at `debug!`, and returns `Ok`.
            None,
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Handler;
    use crate::transports::tcp::TcpTransportBuilder;
    use std::time::Duration;

    struct PanickingHandler {
        name: String,
        during_construction: bool,
    }

    impl ActiveMessageHandler for PanickingHandler {
        fn handle(&self, _ctx: HandlerContext) -> BoxFuture<'static, ()> {
            assert!(
                !self.during_construction,
                "panic while constructing handler future"
            );
            Box::pin(async { panic!("panic while polling handler future") })
        }

        fn name(&self) -> &str {
            &self.name
        }
    }

    #[tokio::test]
    async fn every_dispatch_mode_replies_to_construction_and_poll_panics() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let transport = Arc::new(
            TcpTransportBuilder::new()
                .from_listener(listener)
                .unwrap()
                .build()
                .unwrap(),
        );
        let registry = prometheus::Registry::new();
        let metrics = Arc::new(crate::observability::VeloMetrics::register(&registry).unwrap());
        let messenger = crate::messenger::MessengerParts::new()
            .add_transport(transport)
            .metrics(metrics)
            .build()
            .await
            .unwrap();
        messenger.register_peer(messenger.peer_info()).unwrap();
        // The panic arm reads the metrics from the backend, not the Messenger;
        // a backend built without them would drop these counts silently.
        let panics = |reason| {
            crate::observability::test_helpers::MetricSnapshot::from_registry(&registry).counter(
                "velo_messenger_dispatch_failures_total",
                &[("stage", "dispatch"), ("reason", reason)],
            )
        };

        for mode in ["spawn", "ordered"] {
            for during_construction in [true, false] {
                let name = format!("_panic_{mode}_{during_construction}");
                let handler = PanickingHandler {
                    name: name.clone(),
                    during_construction,
                };
                let dispatcher: Arc<dyn ActiveMessageDispatcher> = match mode {
                    "spawn" => Arc::new(SpawnedDispatcher::new(handler)),
                    _ => Arc::new(OrderedDispatcher::new(handler, OrderedConfig::global())),
                };
                messenger
                    .register_streaming_handler(Handler { dispatcher })
                    .unwrap();
                let result = tokio::time::timeout(
                    Duration::from_secs(2),
                    messenger
                        .unary_streaming(&name)
                        .instance(messenger.instance_id())
                        .send(),
                )
                .await
                .expect("handler panic left its caller waiting");
                assert!(result.unwrap_err().to_string().contains("handler panicked"));
            }
        }
        assert_eq!(panics("handler_panic"), 2.0);
        assert_eq!(panics("ordered_handler_panic"), 2.0);
        messenger
            .graceful_shutdown(crate::ShutdownPolicy::WaitForever)
            .await;
        messenger.closed().await;
    }

    struct PendingHandler;

    impl ActiveMessageHandler for PendingHandler {
        fn handle(&self, _ctx: HandlerContext) -> BoxFuture<'static, ()> {
            Box::pin(std::future::pending())
        }

        fn name(&self) -> &str {
            "_pending"
        }
    }

    /// A handler task must not keep the Messenger alive. Its reply can wait
    /// on admission to a peer that stopped reading, for as long as the peer
    /// stays stopped; holding the Messenger there would keep its final drop,
    /// and so its transport teardown, from ever happening. `PendingHandler`
    /// drops its context and then waits forever, as such a reply does.
    #[tokio::test]
    async fn a_handler_task_does_not_hold_the_messenger() {
        let messenger = crate::messenger::MessengerParts::new()
            .build()
            .await
            .unwrap();
        let weak = Arc::downgrade(&messenger);
        let ctx = HandlerContext {
            message_id: ResponseId::from_u128(1),
            payload: Bytes::new(),
            response_type: ResponseType::Unary,
            headers: None,
            system: Arc::clone(&messenger),
            in_flight: None,
            origin: None,
        };
        let task = tokio::spawn(async move {
            run_handler(&PendingHandler, ctx, DispatchFailure::HandlerPanic).await;
        });
        drop(messenger);
        tokio::time::timeout(Duration::from_secs(2), async {
            while weak.upgrade().is_some() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("a waiting handler task kept the Messenger alive");
        task.abort();
    }

    /// A shed fire-and-forget message has no caller to tell, so the shed path
    /// must not start a reply task for it: shedding is the overload path, and
    /// it must stay cheaper than accepting. The runtime is single-threaded and
    /// nothing below yields, so a spawned reply task is still counted by the
    /// tracker when it is read.
    #[tokio::test(flavor = "current_thread")]
    async fn shedding_fire_and_forget_spawns_no_reply_task() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let messenger = crate::messenger::MessengerParts::new()
            .add_transport(Arc::new(
                TcpTransportBuilder::new()
                    .from_listener(listener)
                    .unwrap()
                    .build()
                    .unwrap(),
            ))
            .build()
            .await
            .unwrap();
        let dispatcher = OrderedDispatcher::new(
            PendingHandler,
            OrderedConfig::global()
                .with_max_queue_depth(Some(1))
                .with_overflow(crate::OverflowPolicy::Reject),
        );
        let call = |n: u128| InboundCall {
            message_id: ResponseId::from_u128(n),
            payload: Bytes::new(),
            response_type: ResponseType::FireAndForget,
            headers: None,
            staged: false,
            in_flight: None,
            origin: None,
        };

        dispatcher.dispatch(call(1), &messenger);
        let tasks = messenger.tracker().len();
        for n in 2..10 {
            dispatcher.dispatch(call(n), &messenger);
        }
        assert_eq!(
            messenger.tracker().len(),
            tasks,
            "a shed fire-and-forget message started a task"
        );
    }

    /// Notes "message" once the test lets it run.
    struct GatedHandler {
        seen: Arc<parking_lot::Mutex<Vec<&'static str>>>,
        gate: Arc<Semaphore>,
    }

    impl ActiveMessageHandler for GatedHandler {
        fn handle(&self, _ctx: HandlerContext) -> BoxFuture<'static, ()> {
            let (seen, gate) = (Arc::clone(&self.seen), Arc::clone(&self.gate));
            Box::pin(async move {
                let _permit = gate.acquire().await;
                seen.lock().push("message");
            })
        }

        fn name(&self) -> &str {
            "gated"
        }
    }

    /// The refusal hook of an ordered handler runs on the sender's lane,
    /// after the messages queued there before it. The staged message reached
    /// the receive loop after them, but its fetch ran on a task of its own,
    /// and a fetch refused at once finished before the lane ran them. The
    /// messenger mux then ended a stream before the items that came before
    /// the refused one, and the consumer never got them. Another sender's
    /// lane does not wait.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_refusal_waits_for_the_messages_on_its_senders_lane() {
        let registry = prometheus::Registry::new();
        let messenger = crate::messenger::MessengerParts::new()
            .metrics(Arc::new(
                crate::observability::VeloMetrics::register(&registry).unwrap(),
            ))
            .build()
            .await
            .unwrap();
        let hub = DispatcherHub::new(Arc::clone(messenger.backend()));
        hub.set_system(Arc::clone(&messenger)).unwrap();
        let seen = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let gate = Arc::new(Semaphore::new(0));
        hub.handlers_arc().insert(
            "gated".to_string(),
            Arc::new(OrderedDispatcher::new(
                GatedHandler {
                    seen: Arc::clone(&seen),
                    gate: Arc::clone(&gate),
                },
                OrderedConfig::by_sender(),
            )),
        );
        hub.on_refused(
            "gated",
            Arc::new({
                let seen = Arc::clone(&seen);
                move |refused: &RefusedPayload<'_>| {
                    seen.lock()
                        .push(if format!("{:#}", refused.error) == "first" {
                            "first sender's refusal"
                        } else {
                            "second sender's refusal"
                        });
                }
            }),
        );
        let (first, second) = (ResponseId::from_u128(1), ResponseId::from_u128(2));
        let sender = |id: ResponseId| velo_ext::WorkerId::from_u64(id.worker_id());
        assert_ne!(sender(first), sender(second));
        let refusal = |id: ResponseId, error: &str| StagedRefusal {
            sender: sender(id),
            headers: None,
            error: anyhow::anyhow!("{error}"),
            in_flight: None,
        };

        hub.dispatch_message(
            "gated",
            InboundCall {
                message_id: first,
                payload: Bytes::new(),
                response_type: ResponseType::FireAndForget,
                headers: None,
                staged: false,
                in_flight: None,
                origin: None,
            },
            &messenger,
        );
        hub.refused("gated", refusal(first, "first"));
        hub.refused("gated", refusal(second, "second"));
        let waited = tokio::time::timeout(Duration::from_secs(2), async {
            while seen.lock().is_empty() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await;
        assert!(waited.is_ok(), "the second sender's refusal waited");
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(*seen.lock(), ["second sender's refusal"]);
        let depth = || {
            crate::observability::test_helpers::MetricSnapshot::from_registry(&registry)
                .gauge("velo_messenger_ordered_lane_depth", &[("handler", "gated")])
        };
        // The gated message and the refusal behind it.
        assert_eq!(depth(), 2.0);

        gate.add_permits(1);
        let ran = tokio::time::timeout(Duration::from_secs(2), async {
            while seen.lock().len() < 3 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await;
        assert!(ran.is_ok(), "the first sender's refusal never ran");
        assert_eq!(
            *seen.lock(),
            [
                "second sender's refusal",
                "message",
                "first sender's refusal"
            ]
        );

        // A refusal leaves its lane as a message does, so the depth falls back
        // to zero. The last item counts itself out after its hook returns.
        let drained = tokio::time::timeout(Duration::from_secs(2), async {
            while depth() != 0.0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await;
        assert!(drained.is_ok(), "the lane depth stayed at {}", depth());
    }
}
