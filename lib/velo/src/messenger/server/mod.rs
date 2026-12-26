// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Active message server.

pub(crate) mod dispatcher;
pub(crate) mod lanes;
pub(crate) mod system_handlers;

pub(crate) use system_handlers::register_system_handlers;

use crate::messenger::common::{
    events::{EventType, Outcome, decode_event_header},
    messages::{decode_active_message, decode_response_id_from_request_header},
    responses::{ResponseManager, decode_response_header},
};

use std::sync::Arc;

use crate::observability::{DispatchFailure, VeloMetrics};
use crate::transports::{DataStreams, InboundMessage, ShutdownState, VeloBackend};
use bytes::Bytes;
use tokio_util::task::TaskTracker;

use dispatcher::send_error_reply;
pub(crate) use dispatcher::{DispatcherHub, InboundCall, StagedRefusal};

pub(crate) struct ActiveMessageServer {
    tracker: TaskTracker,
    hub: Arc<DispatcherHub>,
}

impl ActiveMessageServer {
    pub async fn new(
        response_manager: ResponseManager,
        data_streams: DataStreams,
        backend: Arc<VeloBackend>,
        public_tracker: TaskTracker,
        observability: Option<Arc<VeloMetrics>>,
        large_payload_resolver: Arc<
            std::sync::OnceLock<Arc<dyn crate::messenger::large_payload::LargePayloadResolver>>,
        >,
        runtime: &tokio::runtime::Handle,
    ) -> Self {
        let shutdown_state = data_streams.shutdown_state.clone();
        let teardown = shutdown_state.teardown_token().clone();
        let tracker = TaskTracker::new();
        let (message_rx, response_rx, event_rx, shutdown_rx) = data_streams.into_parts();

        // Create dispatcher hub (shareable)
        let hub = Arc::new(DispatcherHub::new(backend.clone()));

        // Spawn message handler with direct dispatch (hot path)
        // Public waits include receive loops. Internal shutdown joins only
        // these loops, so application tasks cannot extend its timeout.
        // On velo's task runtime. Handlers leave it: dispatchers spawn them on
        // the messenger's runtime.
        tracker.spawn_on(
            public_tracker.track_future(create_message_handler(
                message_rx,
                hub.clone(),
                observability.clone(),
                large_payload_resolver,
                shutdown_state,
            )),
            runtime,
        );

        tracker.spawn_on(
            public_tracker.track_future(create_response_handler(
                response_manager.clone(),
                SharedQueue::new(response_rx, &teardown),
            )),
            runtime,
        );
        tracker.spawn_on(
            public_tracker.track_future(create_ack_and_event_handler(
                response_manager.clone(),
                SharedQueue::new(event_rx, &teardown),
            )),
            runtime,
        );
        tracker.spawn_on(
            public_tracker.track_future(create_shutdown_handler(
                response_manager,
                SharedQueue::new(shutdown_rx, &teardown),
            )),
            runtime,
        );
        Self { tracker, hub }
    }

    pub(crate) async fn closed(&self) {
        self.tracker.close();
        self.tracker.wait().await;
    }

    /// Get a reference to the dispatcher hub
    pub(crate) fn hub(&self) -> &Arc<DispatcherHub> {
        &self.hub
    }
}

/// Message handler task - receives messages from backend and dispatches to handlers
/// This is the HOT PATH - optimized for low latency with direct dispatch
async fn create_message_handler(
    message_rx: flume::Receiver<InboundMessage>,
    hub: Arc<DispatcherHub>,
    observability: Option<Arc<VeloMetrics>>,
    large_payload_resolver: Arc<
        std::sync::OnceLock<Arc<dyn crate::messenger::large_payload::LargePayloadResolver>>,
    >,
    shutdown_state: ShutdownState,
) -> anyhow::Result<()> {
    // Wait for system initialization before processing messages
    tokio::select! {
        _ = hub.wait_for_system() => {},
        _ = shutdown_state.teardown_token().cancelled() => {},
    }

    // Phase 3 of graceful shutdown. `Velo::shutdown` (the backend's `drain`,
    // then `finish_shutdown`) is the only path that cancels this token
    // *behind a drain*, so under
    // `WaitForever` it can only fire once the queue is provably empty (every
    // queued message holds a guard, so `in_flight == 0` implies nothing is
    // queued). Under `Timeout` it is what stops leftover queued work from
    // dispatching into an instance that has already declared itself dead.
    //
    // It is not the only caller: the final `Messenger` drop cancels it too
    // (`shutdown_now`, no drain), and so do the TCP, UDS, QUIC, gRPC, and UCX
    // `Transport::shutdown` impls cancel this same shared token (ZMQ, NATS,
    // and the simulation transport tear down only their own private
    // machinery), so a direct `shutdown()` on one of those five on a live
    // instance ends this task — backlog abandoned, guards released, every
    // later admission answered `Disconnected` — for *all* transports, with no
    // drain and no `ShuttingDown` correlations. That is documented on
    // `Transport::shutdown` as the reason not to call it by hand.
    //
    // The check that makes it structural is the `is_cancelled()` *after* the
    // dequeue, not the select's arm order. A task woken with both a message
    // and a cancelled token pending re-polls the select from the top, so
    // whichever arm is `biased` first decides — and a check placed before the
    // park is stale by the time the wake arrives. Testing the token on the
    // message's own path to dispatch is the only placement that cannot be
    // outraced by the wake ordering; the remaining window is the instructions
    // between the check and `dispatch_message`, which is as narrow as
    // cancellation-versus-dispatch can be made.
    // `shutdown_timeout_drops_queued_work` in
    // `lib/velo/tests/drain_rejection.rs` pins it: delete the branch below
    // and the test dispatches 3 messages where it asserts 1.
    //
    // It is the *cheapest correct* placement, not a cheap one.
    // `CancellationToken::is_cancelled()` is not an atomic load — it locks the
    // token's `TreeNode` (a `Mutex<Inner>`; tokio-util 0.7.18/0.7.19 have no
    // atomic fast path in that module), so this is one uncontended mutex
    // acquire per inbound message. Measured on aarch64 (Cortex-X925, ~4 GHz,
    // pinned): ~8 ns standalone, ~6 ns marginal once the loop body carries
    // realistic work — a bigger body gives the core more to overlap the
    // lock's latency with. That is ~6% of this loop's body, and at the
    // 0.56-0.77M msg/s the fastest in-tree transport (uds) delivers
    // (pipeline mode; run-to-run spread), the whole dispatch task is 6-9%
    // of one core — so the check is ~0.4-0.5% of one core.
    // Re-measure after a tokio-util bump; revisit the design only if this
    // task ever sustains ~2M msgs/s (~20% of a core). Below that it is noise.
    //
    // Neither alternative is takeable, for different reasons. Putting the
    // teardown arm first is simply dearer — ~20 ns/message, because polling
    // a `cancelled()` future takes *two* uncontended mutex round-trips: the
    // `is_cancelled` above, plus the `Notify` waiters lock that re-polling
    // the inner `Notified` takes unconditionally once it is in the waiting
    // state. So the pinned future is polled only when the queue is empty and
    // this task is about to park; pinning still earns its keep there, since
    // rebuilding it per park would register — and on drop deregister — a
    // waker every time.
    //
    // A mirrored `AtomicBool` on `ShutdownState` is the opposite case: it
    // measures genuinely free (0.0 ns marginal — it rides the cache line
    // `in_flight` already pulls in, whereas the token's `TreeNode` is a
    // separate allocation nothing else on this path touches), and it is
    // still wrong. `teardown_token()` is `pub` in velo-ext and out-of-tree
    // transports are documented to cancel it directly, so the mirror would
    // read false for exactly those callers and dispatch the backlog anyway —
    // under `Timeout` only, with a non-empty queue only, in code no test here
    // can see. Reintroducing this bug silently is not worth 8 ns.
    let teardown = shutdown_state.teardown_token().clone();
    let mut teardown_fut = std::pin::pin!(teardown.cancelled());

    // Counts messages taken off the queue but deliberately not dispatched,
    // for the teardown log below.
    let mut abandoned = 0usize;

    // Resolved once, outside the loop. This task is the node's single consumer
    // of `message_rx`, so every inbound message pays whatever is in here; a
    // per-message label lookup would be a real cost on the hot path, and there
    // is nothing to look up.
    let inbound_dequeued = observability
        .as_ref()
        .map(|metrics| metrics.bind_inbound_dequeued());

    let mut held = BurstRef::default();

    loop {
        // Between messages, so none is in hand while other tasks run.
        if held.end_burst() {
            tokio::task::yield_now().await;
        }
        let inbound = {
            // One queue poll per message, as with a plain `recv_async`. The
            // held reference is released inside that poll when it would park,
            // so this task never parks holding the Messenger, and a busy queue
            // pays no extra lock for a separate `try_recv` first.
            let mut recv = std::pin::pin!(message_rx.recv_async());
            let recv_or_release = std::future::poll_fn(|cx| {
                let poll = recv.as_mut().poll(cx);
                if poll.is_pending() {
                    held.release();
                }
                poll
            });
            tokio::select! {
                biased;
                received = recv_or_release => match received {
                    Ok(inbound) => inbound,
                    Err(_) => break,
                },
                _ = teardown_fut.as_mut() => break,
            }
        };

        if teardown.is_cancelled() {
            // Teardown won: this message was queued before the instance
            // declared itself dead, so it is abandoned rather than dispatched.
            // Dropping it releases the in-flight guard it carried.
            drop(inbound);
            abandoned += 1;
            break;
        }

        // Counted between the abandonment check above and the decode below,
        // which is the only placement that keeps
        // `frames_total{inbound,message,accepted} - this` equal to the queue's
        // depth for as long as this instance is live: a message dropped at
        // teardown never became work, and a message that fails to decode has
        // still left the queue.
        //
        // Teardown ends the identity rather than preserving it, and that is
        // deliberate. The message abandoned on the cancelled token above, and
        // everything the post-loop sweep drops, are admitted frames that never
        // count as departures — so once the loop exits the derived depth reads
        // high by the abandoned count and stays there. The alternative,
        // counting them, would make a live queue's depth read low by however
        // much a *previous* teardown discarded, which is the reading that
        // matters.
        //
        // One writer today — this task is spawned once per instance. Sharding
        // the decode loop would make it many; the counter itself is atomic so
        // that stays correct, but it is worth knowing the assumption is being
        // broken.
        if let Some(dequeued) = &inbound_dequeued {
            dequeued.inc();
        }
        held.tick();

        // The guard was acquired by the transport at admission
        // (`TransportAdapter::admit_message`) and travelled with the frame, so
        // this message has been counted work since before it was queued.
        // Taking ownership of it *before* decoding means a decode failure
        // releases it on the spot instead of leaking it.
        let InboundMessage {
            header,
            payload,
            guard,
            origin,
            ..
        } = inbound;
        // Held until the handler future (response send included) completes, so
        // phase 2's wait_for_drain covers accepted-but-unfinished work.
        let in_flight = Some(Arc::new(guard));

        match decode_active_message(header, payload) {
            Ok(mut message) => {
                let Some(system) = held.get(|| hub.system()) else {
                    break;
                };
                #[cfg(feature = "distributed-tracing")]
                let span = {
                    let span = tracing::info_span!(
                        "velo.messenger.server_receive",
                        handler = %message.metadata.handler_name,
                        response_type = ?message.metadata.response_type,
                        request_bytes = message.payload.len()
                    );
                    crate::observability::apply_remote_parent(
                        &span,
                        message.metadata.headers.as_ref(),
                    );
                    span
                };

                #[cfg(feature = "distributed-tracing")]
                let _entered = span.enter();

                tracing::debug!(
                    target: "crate::messenger::server",
                    handler = %message.metadata.handler_name,
                    "Received active message"
                );

                // A staged payload is fetched in a task of its own before
                // dispatch. Its staging headers come out of the message here,
                // so its handler never sees them and cannot pass them on (see
                // `large_payload::take_staging`). A message that was not
                // staged pays one map lookup, and none without headers.
                let staging =
                    crate::messenger::large_payload::take_staging(&mut message.metadata.headers);

                if let Some(staging) = staging {
                    if let Some(resolver) = large_payload_resolver.get() {
                        // The receiver's own bound skips a stream batch.
                        // Dropping one loses its records with no word to the
                        // mux, and the stream watchdog already ends a stream
                        // whose sender has gone.
                        let own = resolver.fetch_timeout().filter(|_| {
                            !crate::streaming::messenger_mux::is_batch_handler(
                                &message.metadata.handler_name,
                            )
                        });
                        let fetch_bound = crate::messenger::large_payload::fetch_bound(
                            staging.budget.as_deref(),
                            own,
                        );
                        let resolver = Arc::clone(resolver);
                        let hub = hub.clone();
                        let handler_name = std::mem::take(&mut message.metadata.handler_name);
                        let message_id = message.metadata.response_id;
                        let response_type = message.metadata.response_type;
                        let headers = message.metadata.headers.take();
                        let handle_str = staging.handle;
                        let route = staging.route;
                        // The resolve waits on the payload's owner, so the
                        // task must not hold the Messenger across it: that
                        // would keep its final drop, and teardown, from ever
                        // happening. The hub upgrades it again afterwards.
                        let backend = Arc::clone(system.backend());
                        spawn_resolve(ResolveJob {
                            resolver,
                            hub,
                            handler_name,
                            message_id,
                            response_type,
                            headers,
                            handle_str,
                            route,
                            fetch_bound,
                            in_flight,
                            backend,
                            origin,
                        });
                        continue;
                    } else {
                        // No resolver installed — cannot process rendezvous payload
                        tracing::error!(
                            target: "crate::messenger::server",
                            handler = %message.metadata.handler_name,
                            "Received rendezvous message but no resolver installed"
                        );
                        if matches!(
                            message.metadata.response_type,
                            crate::messenger::common::messages::ResponseType::AckNack
                                | crate::messenger::common::messages::ResponseType::Unary
                        ) {
                            let backend = system.backend().clone();
                            let handler_name = message.metadata.handler_name.clone();
                            let message_id = message.metadata.response_id;
                            tokio::spawn(async move {
                                let _in_flight = in_flight;
                                send_error_reply(
                                    &backend,
                                    &handler_name,
                                    message_id,
                                    origin,
                                    "Rendezvous resolver not configured on receiver".to_string(),
                                )
                                .await;
                            });
                        }
                        continue;
                    }
                }

                let call = InboundCall {
                    message_id: message.metadata.response_id,
                    payload: message.payload,
                    response_type: message.metadata.response_type,
                    headers: message.metadata.headers,
                    staged: false,
                    in_flight,
                    origin,
                };

                // Direct dispatch - inline, no channel hop! The Messenger is
                // lent, not cloned: each dispatcher takes its own reference
                // when it needs one.
                hub.dispatch_message(&message.metadata.handler_name, call, system);
            }
            Err(e) => {
                if let Some(metrics) = observability.as_ref() {
                    metrics.record_dispatch_failure(DispatchFailure::DecodeActiveMessage);
                }
                tracing::error!(target: "crate::messenger::server", "Failed to decode active message: {}", e);
            }
        }
    }

    // Teardown reached with work still on the queue. Three paths get here:
    // `ShutdownPolicy::Timeout` (`WaitForever` cannot cancel the token until
    // the queue is empty), the final `Messenger` drop (`shutdown_now` cancels
    // the token with no drain), and the `break` above when the hub's
    // `Messenger` upgrade fails. Abandoning those messages is what the timeout
    // buys; abandoning their in-flight guards is not. flume frees a buffered
    // item only once *both* ends of the channel are gone, and every transport
    // holds a sender clone for the instance's lifetime, so guards left parked
    // in the buffer would pin `in_flight` above zero forever and wedge any
    // later or concurrent `wait_for_drain`.
    //
    // The sweep only has to cover what is already buffered. Anything a
    // producer admits after `message_rx` drops at the end of this function
    // releases its own guard: `admit_message` drops the guard on `SendError`
    // and reports `Disconnected` to the transport.
    while let Ok(queued) = message_rx.try_recv() {
        drop(queued);
        abandoned += 1;
    }
    if abandoned > 0 {
        tracing::warn!(
            target: "crate::messenger::server",
            abandoned,
            "Dropped inbound messages still queued at teardown; their senders \
             were admitted, so they get no ShuttingDown reply and wait out \
             their own response timeout"
        );
    }

    Ok(())
}

/// A message whose payload must be pulled from its owner before dispatch.
struct ResolveJob {
    resolver: Arc<dyn crate::messenger::large_payload::LargePayloadResolver>,
    hub: Arc<DispatcherHub>,
    handler_name: String,
    message_id: crate::messenger::common::responses::ResponseId,
    response_type: crate::messenger::common::messages::ResponseType,
    headers: Option<std::collections::HashMap<String, String>>,
    handle_str: String,
    route: Option<String>,
    /// When to give up the fetch. See [`resolve_within`].
    fetch_bound: Option<crate::messenger::large_payload::FetchBound>,
    in_flight: Option<Arc<velo_ext::InFlightGuard>>,
    backend: Arc<VeloBackend>,
    /// The transport the message came in on: an error reply goes back over
    /// it.
    origin: Option<velo_ext::TransportOrigin>,
}

/// Resolve a large payload off the receive loop, then dispatch it.
///
/// Ends at teardown, or when the fetch's bound runs out, whichever is first.
/// A fetch with no bound waits on the payload's owner for as long as the
/// owner takes, and final Messenger drop does not complete a response wait,
/// so a task that outlived teardown would keep the backend, the resolver,
/// and the message's drain guard for the life of the process.
fn spawn_resolve(job: ResolveJob) -> tokio::task::JoinHandle<()> {
    // The task borrows the teardown token through the backend it already
    // holds. A token clone would take the token tree's mutex on clone and
    // on drop, once per message.
    let backend = Arc::clone(&job.backend);
    tokio::spawn(async move {
        // Biased to the resolve: a payload that is ready wins over teardown.
        tokio::select! {
            biased;
            () = resolve_and_dispatch(job) => {}
            () = backend.shutdown_state().teardown_token().cancelled() => {}
        }
    })
}

async fn resolve_and_dispatch(job: ResolveJob) {
    let ResolveJob {
        resolver,
        hub,
        handler_name,
        message_id,
        response_type,
        headers,
        handle_str,
        route,
        fetch_bound,
        in_flight,
        backend,
        origin,
    } = job;
    let within = fetch_bound.map(|bound| bound.within);
    let Some(resolved) = resolve_within(
        resolver.resolve(&handle_str, within, route.as_deref()),
        fetch_bound,
    )
    .await
    else {
        tracing::debug!(
            target: "crate::messenger::server",
            handler = %handler_name,
            "Gave up fetching a large payload at its caller's deadline"
        );
        return;
    };
    match resolved {
        Ok(resolved_payload) => {
            // Gone: the instance is being torn down,
            // and the message dies with its guard.
            let Some(system) = hub.system() else {
                return;
            };
            let call = InboundCall {
                message_id,
                payload: resolved_payload,
                response_type,
                headers,
                staged: true,
                in_flight,
                origin,
            };
            hub.dispatch_message(&handler_name, call, &system);
        }
        Err(e) => {
            tracing::error!(
                target: "crate::messenger::server",
                handler = %handler_name,
                "Failed to resolve large payload: {e}"
            );
            let reply = format!("Failed to resolve large payload: {e}");
            hub.refused(
                &handler_name,
                StagedRefusal {
                    sender: velo_ext::WorkerId::from_u64(message_id.worker_id()),
                    headers,
                    error: e,
                    in_flight: in_flight.clone(),
                },
            );
            if matches!(
                response_type,
                crate::messenger::common::messages::ResponseType::AckNack
                    | crate::messenger::common::messages::ResponseType::Unary
            ) {
                send_error_reply(&backend, &handler_name, message_id, origin, reply).await;
            }
        }
    }
}

/// Await `resolve` until `bound` runs out.
///
/// Running out drops the fetch, and the message is not dispatched. The
/// resolver then gives up the payload's reference at its owner. When the
/// bound was the caller's own deadline this returns `None`: the caller has
/// stopped waiting, so there is nothing to tell it. When it was the
/// receiver's own, it returns the error the caller gets as its reply, so a
/// sync or unary caller with a longer timeout, or none, hears that the fetch
/// failed instead of waiting.
///
/// The resolver was given the same bound, so its own timer can end the fetch
/// first, with [`FetchTimedOut`]. That counts as the bound running out.
///
/// [`FetchTimedOut`]: crate::messenger::large_payload::FetchTimedOut
async fn resolve_within(
    resolve: impl std::future::Future<Output = anyhow::Result<Bytes>>,
    bound: Option<crate::messenger::large_payload::FetchBound>,
) -> Option<anyhow::Result<Bytes>> {
    let Some(bound) = bound else {
        return Some(resolve.await);
    };
    match tokio::time::timeout(bound.within, resolve).await {
        Ok(Err(e)) if e.is::<crate::messenger::large_payload::FetchTimedOut>() => {
            out_of_time(bound)
        }
        Ok(resolved) => Some(resolved),
        Err(_) => out_of_time(bound),
    }
}

/// What [`resolve_within`] gives when `bound` runs out.
fn out_of_time(
    bound: crate::messenger::large_payload::FetchBound,
) -> Option<anyhow::Result<Bytes>> {
    if bound.callers {
        return None;
    }
    Some(Err(anyhow::anyhow!(
        "the fetch of the staged payload did not finish within {} ms",
        bound.within.as_millis()
    )))
}

/// Creates a task that handles responses from the response channel.
async fn create_response_handler(
    response_manager: ResponseManager,
    mut queue: SharedQueue<(Bytes, Bytes)>,
) -> anyhow::Result<()> {
    while let Some((header, payload)) = queue.next().await {
        match decode_response_header(header) {
            Ok((response_id, outcome, _headers)) => match outcome {
                Outcome::Ok => {
                    response_manager.complete_outcome(response_id, Ok(Some(payload)));
                }
                Outcome::Error => {
                    let error_message =
                        String::from_utf8(payload.to_vec()).unwrap_or("unknown error".to_string());
                    response_manager.complete_outcome(response_id, Err(error_message));
                }
            },
            Err(e) => {
                tracing::error!(target: "crate::messenger::server", "Failed to decode response header: {}", e);
            }
        }
    }
    Ok(())
}

/// Creates a task that handles drain rejections from the shutdown channel.
///
/// A peer that rejects a request during its drain echoes the *request*
/// header back in a `ShuttingDown` frame; the transport delivers it on
/// `DataStreams::shutdown_stream`. The awaiter keyed by that header's
/// response id is failed immediately instead of hanging until its own
/// timeout. Fire-and-forget ids have no awaiter and miss the arena, which
/// `complete_outcome` tolerates.
async fn create_shutdown_handler(
    response_manager: ResponseManager,
    mut queue: SharedQueue<(Bytes, Bytes)>,
) -> anyhow::Result<()> {
    while let Some((header, _payload)) = queue.next().await {
        match decode_response_id_from_request_header(&header) {
            Some(response_id) => {
                tracing::debug!(
                    target: "crate::messenger::server",
                    response_id = %response_id,
                    "Completing awaiter for drain-rejected request"
                );
                response_manager.complete_outcome(
                    response_id,
                    Err("request rejected: peer is shutting down".to_string()),
                );
            }
            None => {
                tracing::warn!(
                    target: "crate::messenger::server",
                    header_len = header.len(),
                    "ShuttingDown frame did not carry a request-format header"
                );
            }
        }
    }
    Ok(())
}

/// Creates a task that handles events and acks from the event channel.
async fn create_ack_and_event_handler(
    response_manager: ResponseManager,
    mut queue: SharedQueue<(Bytes, Bytes)>,
) -> anyhow::Result<()> {
    while let Some((header, payload)) = queue.next().await {
        let event_type = decode_event_header(header);
        match event_type {
            Some(EventType::Ack(response_id, Outcome::Ok)) => {
                response_manager.complete_outcome(response_id, Ok(Some(payload)));
            }
            Some(EventType::Ack(response_id, Outcome::Error)) => {
                let error_message =
                    String::from_utf8(payload.to_vec()).unwrap_or("unknown error".to_string());
                response_manager.complete_outcome(response_id, Err(error_message));
            }
            Some(EventType::Event(raw_handle, _)) => {
                tracing::warn!(
                    target: "crate::messenger::server",
                    raw_handle,
                    "Received unsupported event frame; distributed events use active messages"
                );
            }
            None => {}
        }
    }
    Ok(())
}

/// A receive loop's queue, on a runtime the loop shares with velo's other
/// tasks.
///
/// A flume receive uses none of tokio's cooperative budget, so a loop over a
/// queue that never drains would never return to the runtime, and the
/// heartbeats, the mux and the transports on that thread would stop. This
/// yields once every [`BURST`] items that it takes without a park: at most one
/// more reschedule for that many.
struct SharedQueue<T> {
    rx: flume::Receiver<T>,
    /// Resolves when teardown begins. `None` once it has.
    teardown: Option<futures::future::BoxFuture<'static, ()>>,
    /// Items taken since the last park or yield.
    received: u32,
}

impl<T> SharedQueue<T> {
    fn new(rx: flume::Receiver<T>, teardown: &tokio_util::sync::CancellationToken) -> Self {
        Self::until(rx, teardown.clone().cancelled_owned())
    }

    fn until(rx: flume::Receiver<T>, teardown: impl Future<Output = ()> + Send + 'static) -> Self {
        Self {
            rx,
            teardown: Some(Box::pin(teardown)),
            received: 0,
        }
    }

    /// The next item, or `None` once every sender is gone, or once teardown
    /// has begun and the queue is empty.
    ///
    /// Teardown is looked at only where the queue would park: a caller waits
    /// for each reply on the queue, and nothing else completes it. A wrapper
    /// that ends the loop at teardown would end it at the yield too.
    async fn next(&mut self) -> Option<T> {
        if self.received == BURST {
            self.received = 0;
            tokio::task::yield_now().await;
        }
        let mut recv = std::pin::pin!(self.rx.recv_async());
        let item = std::future::poll_fn(|cx| {
            if let std::task::Poll::Ready(item) = recv.as_mut().poll(cx) {
                return std::task::Poll::Ready(item.ok());
            }
            self.received = 0;
            if let Some(teardown) = &mut self.teardown {
                std::task::ready!(teardown.as_mut().poll(cx));
                self.teardown = None;
            }
            // An item that came since the poll above has woken a loop that is
            // about to end.
            std::task::Poll::Ready(self.rx.try_recv().ok())
        })
        .await;
        self.received += 1;
        item
    }
}

/// How many items a receive loop takes from its queue before it lets the
/// runtime's other tasks run.
const BURST: u32 = 128;

/// A strong reference to a weakly held value, kept across a burst of work.
///
/// The hub holds the messenger weakly, so its final drop can start teardown.
/// Upgrading per message costs a CAS loop on a count that handler tasks on
/// other threads keep moving: measured 2-4x a clone under contention. So the
/// receive loop upgrades once per burst and clones per message, as a strong
/// reference would. When the queue drains to one message per park, each park
/// costs a drop, an upgrade, and a clone where a strong reference cost one
/// clone; the park and wake cost far more. The release rides on the queue
/// poll that would park, so a message that is already queued costs no extra
/// queue access.
///
/// Two bounds keep the held reference from extending the value's life: the
/// loop calls [`release`](Self::release) before it parks, and ends the burst
/// after [`BURST`] dequeues ([`end_burst`](Self::end_burst)). Without the
/// second, a peer that keeps the queue from ever draining would keep the
/// messenger alive after its owner dropped it, and teardown would never
/// start. The bound counts dequeues, not uses, so frames that fail to decode
/// count too. The loop yields at the same point, for the reason
/// [`SharedQueue`] gives.
struct BurstRef<T> {
    held: Option<Arc<T>>,
    dequeues: u32,
}

impl<T> Default for BurstRef<T> {
    fn default() -> Self {
        Self {
            held: None,
            dequeues: 0,
        }
    }
}

impl<T> BurstRef<T> {
    /// A strong reference, or `None` once `upgrade` finds the value gone.
    /// Lent, so a caller that does not keep it pays no reference count.
    fn get(&mut self, upgrade: impl FnOnce() -> Option<Arc<T>>) -> Option<&Arc<T>> {
        if self.held.is_none() {
            self.held = Some(upgrade()?);
        }
        self.held.as_ref()
    }

    /// Count one dequeue.
    fn tick(&mut self) {
        self.dequeues += 1;
    }

    /// After [`BURST`] dequeues, release the reference and return true.
    fn end_burst(&mut self) -> bool {
        let ended = self.dequeues >= BURST;
        if ended {
            self.release();
        }
        ended
    }

    fn release(&mut self) {
        self.held = None;
        self.dequeues = 0;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::messenger::common::events::{EventType, Outcome, encode_event_header};
    use crate::messenger::common::messages::{ActiveMessage, MessageMetadata};
    use crate::messenger::common::responses::{ResponseId, encode_response_header};
    use tokio::time::{Duration, timeout};

    /// A resolver that waits forever, as a pull from an owner that stopped
    /// answering does: final Messenger drop does not complete a response
    /// wait.
    struct NeverResolves;
    impl crate::messenger::large_payload::LargePayloadResolver for NeverResolves {
        fn resolve(
            &self,
            _: &str,
            _: Option<std::time::Duration>,
            _: Option<&str>,
        ) -> futures::future::BoxFuture<'_, anyhow::Result<Bytes>> {
            Box::pin(std::future::pending())
        }
    }

    /// The resolver task must end at teardown. It holds the backend, the
    /// resolver, and the message's drain guard, and its pull waits on the
    /// payload's owner with no deadline of its own, so a task that outlived
    /// teardown would keep them for the life of the process.
    #[tokio::test]
    async fn a_waiting_resolve_ends_at_teardown() {
        let messenger = crate::messenger::MessengerParts::new()
            .build()
            .await
            .unwrap();
        let backend = Arc::clone(messenger.backend());
        let resolver: Arc<dyn crate::messenger::large_payload::LargePayloadResolver> =
            Arc::new(NeverResolves);
        let resolver_alive = Arc::downgrade(&resolver);
        let task = spawn_resolve(ResolveJob {
            resolver,
            hub: Arc::new(DispatcherHub::new(Arc::clone(&backend))),
            handler_name: "large".to_string(),
            message_id: crate::messenger::common::responses::ResponseId::from_u128(1),
            response_type: crate::messenger::common::messages::ResponseType::Unary,
            headers: None,
            handle_str: "1".to_string(),
            route: None,
            fetch_bound: None,
            in_flight: None,
            backend: Arc::clone(&backend),
            origin: None,
        });
        tokio::task::yield_now().await;
        backend.shutdown_state().teardown_token().cancel();
        timeout(Duration::from_secs(2), task)
            .await
            .expect("a resolve waiting on its owner outlived teardown")
            .unwrap();
        assert!(resolver_alive.upgrade().is_none());
        drop(messenger);
    }

    /// A resolver that fails at once with what its function makes.
    struct Fails(fn() -> anyhow::Error);
    impl crate::messenger::large_payload::LargePayloadResolver for Fails {
        fn resolve(
            &self,
            _: &str,
            _: Option<std::time::Duration>,
            _: Option<&str>,
        ) -> futures::future::BoxFuture<'_, anyhow::Result<Bytes>> {
            let error = (self.0)();
            Box::pin(async move { Err(error) })
        }
    }

    /// A fire-and-forget message for `large` whose payload `resolver`
    /// fetches within `fetch_bound`.
    fn fire_job(
        resolver: Arc<dyn crate::messenger::large_payload::LargePayloadResolver>,
        hub: &Arc<DispatcherHub>,
        backend: &Arc<VeloBackend>,
        fetch_bound: Option<crate::messenger::large_payload::FetchBound>,
    ) -> ResolveJob {
        ResolveJob {
            resolver,
            hub: Arc::clone(hub),
            handler_name: "large".to_string(),
            message_id: crate::messenger::common::responses::ResponseId::from_u128(1),
            response_type: crate::messenger::common::messages::ResponseType::FireAndForget,
            headers: None,
            handle_str: "o1.token".to_string(),
            route: None,
            fetch_bound,
            in_flight: None,
            backend: Arc::clone(backend),
            origin: None,
        }
    }

    /// Every terminal resolve error reaches the handler's refusal hook, not
    /// only a refusal for size. A fire-and-forget message has no reply, and
    /// a mux stream item lost any other way waited for its stream's
    /// watchdog. The resolver's own limit running out counts as the fetch
    /// bound running out: with the caller's bound nobody is told, because
    /// the caller has stopped waiting, and with the receiver's the hook
    /// hears what the server's own timer would say.
    #[tokio::test]
    async fn every_terminal_resolve_error_reaches_the_refusal_hook() {
        use crate::messenger::large_payload::{FetchBound, FetchTimedOut, RefusedPayload};

        let messenger = crate::messenger::MessengerParts::new()
            .build()
            .await
            .unwrap();
        let backend = Arc::clone(messenger.backend());
        let hub = Arc::new(DispatcherHub::new(Arc::clone(&backend)));
        let heard = Arc::new(parking_lot::Mutex::new(Vec::<String>::new()));
        hub.on_refused(
            "large",
            Arc::new({
                let heard = Arc::clone(&heard);
                move |refused: &RefusedPayload<'_>| {
                    heard.lock().push(format!("{:#}", refused.error))
                }
            }),
        );
        let bound = |callers| {
            Some(FetchBound {
                within: Duration::from_millis(200),
                callers,
            })
        };
        let gone = Arc::new(Fails(|| anyhow::anyhow!("the owner is gone")));
        let out_of_time = Arc::new(Fails(|| FetchTimedOut.into()));

        resolve_and_dispatch(fire_job(gone, &hub, &backend, None)).await;
        resolve_and_dispatch(fire_job(out_of_time.clone(), &hub, &backend, bound(true))).await;
        resolve_and_dispatch(fire_job(out_of_time, &hub, &backend, bound(false))).await;

        assert_eq!(
            *heard.lock(),
            [
                "the owner is gone",
                "the fetch of the staged payload did not finish within 200 ms",
            ]
        );
        drop(messenger);
    }

    /// How many items each of the first three polls of a receive loop took.
    fn taken_per_poll<T, R>(
        rx: &flume::Receiver<T>,
        receive_loop: impl std::future::Future<Output = R>,
    ) -> [usize; 3] {
        let mut receive_loop = std::pin::pin!(receive_loop);
        std::array::from_fn(|_| {
            let queued = rx.len();
            let ended = futures::FutureExt::now_or_never(receive_loop.as_mut());
            assert!(ended.is_none(), "the loop ended");
            queued - rx.len()
        })
    }

    /// Each receive loop shares its runtime with the heartbeats, the mux and
    /// the transports. A queue receive uses none of tokio's cooperative
    /// budget, so the loop itself must let them run while its queue is full.
    #[tokio::test]
    async fn a_receive_loop_yields_after_each_burst() {
        const QUEUED: usize = 1024;
        let messenger = crate::messenger::MessengerParts::new()
            .build()
            .await
            .unwrap();
        let hub = Arc::new(DispatcherHub::new(Arc::clone(messenger.backend())));
        hub.set_system(Arc::clone(&messenger)).unwrap();
        let (adapter, streams) = velo_ext::transport::make_channels();
        // Neither frame decodes, and each is still work taken off its queue.
        let bad = || (Bytes::from_static(b"x"), Bytes::new());
        for _ in 0..QUEUED {
            let (header, payload) = bad();
            assert!(matches!(
                adapter.admit_message(header, payload),
                velo_ext::AdmitOutcome::Admitted
            ));
            adapter.response_stream.send(bad()).unwrap();
            adapter.event_stream.send(bad()).unwrap();
            adapter.shutdown_stream.send(bad()).unwrap();
        }
        let responses = ResponseManager::new(1);
        let teardown = streams.shutdown_state.teardown_token();
        let taken = [
            (
                "messages",
                taken_per_poll(
                    &streams.message_stream,
                    create_message_handler(
                        streams.message_stream.clone(),
                        hub,
                        None,
                        Default::default(),
                        streams.shutdown_state.clone(),
                    ),
                ),
            ),
            (
                "responses",
                taken_per_poll(
                    &streams.response_stream,
                    create_response_handler(
                        responses.clone(),
                        SharedQueue::new(streams.response_stream.clone(), teardown),
                    ),
                ),
            ),
            (
                "acks and events",
                taken_per_poll(
                    &streams.event_stream,
                    create_ack_and_event_handler(
                        responses.clone(),
                        SharedQueue::new(streams.event_stream.clone(), teardown),
                    ),
                ),
            ),
            (
                "drain rejections",
                taken_per_poll(
                    &streams.shutdown_stream,
                    create_shutdown_handler(
                        responses.clone(),
                        SharedQueue::new(streams.shutdown_stream.clone(), teardown),
                    ),
                ),
            ),
        ];
        for (queue, taken) in taken {
            assert_eq!(taken, [BURST as usize; 3], "{queue}");
        }
    }

    /// Replies that were on the queue when teardown began still complete their
    /// callers, also those past the first yield. Then the loop ends.
    #[tokio::test]
    async fn teardown_leaves_no_reply_on_the_queue() {
        const QUEUED: usize = 2 * BURST as usize + 1;
        let (tx, rx) = flume::unbounded();
        let teardown = tokio_util::sync::CancellationToken::new();
        let mut queue = SharedQueue::new(rx, &teardown);
        let taken = tokio::spawn(async move {
            let mut taken = 0;
            while queue.next().await.is_some() {
                taken += 1;
            }
            taken
        });
        // The loop parks, and next runs when all of this has happened.
        tokio::task::yield_now().await;
        for item in 0..QUEUED {
            tx.send(item).unwrap();
        }
        teardown.cancel();
        let taken = timeout(Duration::from_secs(5), taken)
            .await
            .expect("the loop outlived teardown")
            .unwrap();
        assert_eq!(taken, QUEUED);
    }

    /// Another thread can queue a reply after the loop has found its queue empty
    /// and before it sees that teardown began. That reply still completes.
    #[tokio::test]
    async fn a_reply_that_races_with_teardown_is_taken() {
        // `tx` outlives the queue: the loop ends for the teardown, and not
        // because its last sender is gone.
        let (tx, rx) = flume::unbounded();
        let late = tx.clone();
        let mut queue = SharedQueue::until(
            rx,
            std::future::poll_fn(move |_| {
                late.send(7).unwrap();
                std::task::Poll::Ready(())
            }),
        );
        let limit = Duration::from_secs(5);
        assert_eq!(timeout(limit, queue.next()).await, Ok(Some(7)));
        assert_eq!(timeout(limit, queue.next()).await, Ok(None));
        drop(tx);
    }

    /// The same through the server's own loops: a wrapper that ends one of them
    /// at teardown would end it at its first yield, with replies still queued.
    #[tokio::test]
    async fn a_server_in_teardown_completes_every_queued_reply() {
        const QUEUED: usize = 2 * BURST as usize + 1;
        let messenger = crate::messenger::MessengerParts::new()
            .build()
            .await
            .unwrap();
        let (adapter, streams) = velo_ext::transport::make_channels();
        let teardown = streams.shutdown_state.teardown_token().clone();
        let responses = ResponseManager::new(1);
        let server = ActiveMessageServer::new(
            responses.clone(),
            streams,
            Arc::clone(messenger.backend()),
            TaskTracker::new(),
            None,
            Default::default(),
            &tokio::runtime::Handle::current(),
        )
        .await;
        // The loops park, and next run when all of this has happened.
        tokio::task::yield_now().await;
        type Header = fn(ResponseId) -> Bytes;
        let queues: [(_, Header, _); 3] = [
            (
                "responses",
                |id| encode_response_header(id, Outcome::Ok, None).unwrap(),
                &adapter.response_stream,
            ),
            (
                "acks and events",
                |id| encode_event_header(EventType::Ack(id, Outcome::Ok)),
                &adapter.event_stream,
            ),
            (
                "drain rejections",
                |id| {
                    let metadata = MessageMetadata::new_unary(id, "late".to_string(), None);
                    let payload = Bytes::new();
                    ActiveMessage { metadata, payload }.encode().unwrap().0
                },
                &adapter.shutdown_stream,
            ),
        ];
        let mut waiting = Vec::new();
        for (queue, header, stream) in queues {
            for _ in 0..QUEUED {
                let reply = responses.register_outcome().unwrap();
                stream
                    .send((header(reply.response_id()), Bytes::new()))
                    .unwrap();
                waiting.push((queue, reply));
            }
        }
        teardown.cancel();
        timeout(Duration::from_secs(5), server.closed())
            .await
            .expect("a receive loop outlived teardown");
        let mut stranded = std::collections::BTreeMap::new();
        for (queue, mut reply) in waiting {
            if futures::FutureExt::now_or_never(reply.recv()).is_none() {
                *stranded.entry(queue).or_insert(0) += 1;
            }
        }
        assert!(stranded.is_empty(), "replies left: {stranded:?}");
    }

    /// A loop that parks for each item has let the runtime's other tasks run
    /// each time, so it owes no yield before the next item.
    #[tokio::test]
    async fn a_loop_that_parks_starts_a_new_burst() {
        let (tx, rx) = flume::unbounded();
        let teardown = tokio_util::sync::CancellationToken::new();
        let mut queue = SharedQueue::new(rx, &teardown);
        for item in 0..BURST {
            let mut next = std::pin::pin!(queue.next());
            assert!(futures::poll!(next.as_mut()).is_pending());
            tx.send(item).unwrap();
            assert_eq!(next.await, Some(item));
        }
        tx.send(BURST).unwrap();
        let next = futures::FutureExt::now_or_never(queue.next());
        assert_eq!(next, Some(Some(BURST)), "the loop yielded");
    }

    /// A queue that never drains must not keep the messenger alive: once its
    /// owner drops it, the loop must see it gone within one refresh, so that
    /// final drop starts teardown even under a flood.
    #[test]
    fn a_burst_that_never_ends_still_releases_the_value() {
        let owner = Arc::new(7u32);
        let weak = Arc::downgrade(&owner);
        let mut held = BurstRef::default();
        held.tick();
        assert!(held.get(|| weak.upgrade()).is_some());
        drop(owner);
        let seen = (0..=BURST)
            .map_while(|_| {
                held.end_burst();
                held.tick();
                held.get(|| weak.upgrade()).cloned()
            })
            .count();
        assert!(seen < BURST as usize, "held past one burst");
        assert!(weak.upgrade().is_none());
    }

    /// The bound counts dequeues, not uses: a flood of frames that fail to
    /// decode never asks for the messenger, and must still let it go.
    #[test]
    fn dequeues_that_never_use_the_value_still_release_it() {
        let owner = Arc::new(7u32);
        let weak = Arc::downgrade(&owner);
        let mut held = BurstRef::default();
        held.tick();
        assert!(held.get(|| weak.upgrade()).is_some());
        drop(owner);
        for _ in 0..=BURST {
            held.end_burst();
            held.tick();
        }
        assert!(weak.upgrade().is_none(), "held past one burst");
    }

    #[tokio::test]
    async fn ack_ok_completes_response() -> anyhow::Result<()> {
        let worker_id = 7;
        let response_manager = ResponseManager::new(worker_id);
        let (tx, rx) = flume::bounded(1);

        let handler = tokio::spawn(create_ack_and_event_handler(
            response_manager.clone(),
            SharedQueue::new(rx, &Default::default()),
        ));

        let mut awaiter = response_manager.register_outcome()?;
        let response_id = awaiter.response_id();

        let header = encode_event_header(EventType::Ack(response_id, Outcome::Ok));
        tx.send((header, Bytes::from("ok"))).expect("send frame");
        drop(tx);

        let result = timeout(Duration::from_millis(200), awaiter.recv()).await;
        let outcome = result.expect("timed out waiting for ack");
        assert_eq!(outcome.unwrap(), Some(Bytes::from("ok")));

        handler.await??;
        Ok(())
    }

    /// Drain rejections echo the request header, not a response-format header.
    #[tokio::test]
    async fn drain_rejection_echo_completes_awaiter() -> anyhow::Result<()> {
        use crate::messenger::common::messages::{ActiveMessage, MessageMetadata};

        let response_manager = ResponseManager::new(7);
        let (tx, rx) = flume::bounded(1);
        let handler = tokio::spawn(create_shutdown_handler(
            response_manager.clone(),
            SharedQueue::new(rx, &Default::default()),
        ));

        let mut awaiter = response_manager.register_outcome()?;
        let response_id = awaiter.response_id();

        // What the peer's listener echoes back: the request header, verbatim.
        let (header, _payload, _mt) = ActiveMessage {
            metadata: MessageMetadata::new_unary(response_id, "some_handler".to_string(), None),
            payload: Bytes::new(),
        }
        .encode()?;
        tx.send((header, Bytes::new())).expect("send frame");
        drop(tx);

        let err = timeout(Duration::from_secs(1), awaiter.recv())
            .await
            .expect("awaiter must complete promptly")
            .expect_err("drain rejection must surface as an error");
        assert!(err.contains("shutting down"), "unexpected error: {err}");

        handler.await??;
        Ok(())
    }

    /// A loopback transport whose acks and events go through an admission
    /// gate that the test holds full. A reply that waits there is still
    /// counted work.
    #[derive(Default)]
    struct GatedLoopback {
        adapter: std::sync::OnceLock<crate::transports::TransportAdapter>,
        reply_gate: parking_lot::Mutex<Option<velo_ext::AdmissionGate<()>>>,
        reply_sent: tokio::sync::Notify,
    }

    impl velo_ext::Transport for GatedLoopback {
        fn key(&self) -> velo_ext::TransportKey {
            velo_ext::TransportKey::from("loopback")
        }

        fn address(&self) -> velo_ext::WorkerAddress {
            let mut entries = std::collections::HashMap::<String, Vec<u8>>::new();
            entries.insert("loopback".to_string(), b"loopback://local".to_vec());
            velo_ext::WorkerAddress::from_encoded(rmp_serde::to_vec(&entries).unwrap())
        }

        fn register(&self, _: velo_ext::PeerInfo) -> Result<(), velo_ext::TransportError> {
            Ok(())
        }

        fn send_message(
            &self,
            _: velo_ext::InstanceId,
            header: Bytes,
            payload: Bytes,
            message_type: velo_ext::MessageType,
            _: Arc<dyn velo_ext::TransportErrorHandler>,
        ) -> velo_ext::SendOutcome {
            let adapter = self.adapter.get().expect("transport was never started");
            match message_type {
                velo_ext::MessageType::Message => {
                    let _ = adapter.admit_message(header, payload);
                }
                velo_ext::MessageType::Response => {
                    let _ = adapter.response_stream.send((header, payload));
                }
                velo_ext::MessageType::Ack | velo_ext::MessageType::Event => {
                    let _ = adapter.event_stream.send((header, payload));
                    if let Some(gate) = self.reply_gate.lock().as_ref() {
                        let outcome = gate.send(());
                        self.reply_sent.notify_one();
                        return outcome;
                    }
                }
                velo_ext::MessageType::ShuttingDown => {
                    let _ = adapter.shutdown_stream.send((header, payload));
                }
            }
            velo_ext::SendOutcome::Admitted
        }

        fn start(
            &self,
            _: velo_ext::InstanceId,
            channels: crate::transports::TransportAdapter,
            _: tokio::runtime::Handle,
        ) -> futures::future::BoxFuture<'_, anyhow::Result<()>> {
            let _ = self.adapter.set(channels);
            Box::pin(async { Ok(()) })
        }

        fn shutdown(&self) {}

        fn check_health(
            &self,
            _: velo_ext::InstanceId,
            _: std::time::Duration,
        ) -> futures::future::BoxFuture<'_, Result<(), velo_ext::HealthCheckError>> {
            Box::pin(async { Ok(()) })
        }
    }

    /// The error reply to a staged payload on a messenger with no resolver
    /// is counted work until the transport admits it, so the drain waits for
    /// it. Every `Velo` installs a resolver, so only a bare `Messenger`
    /// reaches this branch.
    #[tokio::test]
    async fn a_no_resolver_error_reply_holds_the_drain_until_admitted() {
        let transport = Arc::new(GatedLoopback::default());
        let messenger = crate::messenger::MessengerParts::new()
            .add_transport(transport.clone())
            .build()
            .await
            .unwrap();
        messenger
            .register_handler(
                crate::Handler::unary_handler("ping", |ctx| Ok(Some(ctx.payload))).build(),
            )
            .unwrap();
        messenger.register_peer(messenger.peer_info()).unwrap();
        // Warm-up: the `_hello` handshake completes before the gate fills.
        timeout(
            Duration::from_secs(5),
            messenger
                .unary("ping")
                .unwrap()
                .instance(messenger.instance_id())
                .send(),
        )
        .await
        .expect("warm-up timed out")
        .unwrap();
        let state = transport.adapter.get().unwrap().shutdown_state.clone();
        state.wait_for_drain().await;

        let (tx, rx) = flume::bounded(1);
        let gate = velo_ext::AdmissionGate::new(tx, tokio::runtime::Handle::current());
        assert!(gate.send(()).is_admitted());
        *transport.reply_gate.lock() = Some(gate);
        let mut headers = std::collections::HashMap::new();
        headers.insert("_rv".to_string(), "missing".to_string());
        let reply = tokio::spawn(
            messenger
                .unary_streaming("_missing")
                .headers(headers)
                .instance(messenger.instance_id())
                .send(),
        );
        timeout(Duration::from_secs(2), transport.reply_sent.notified())
            .await
            .expect("the error reply was not sent");
        assert_eq!(state.in_flight_count(), 1);

        let shutdown = messenger.graceful_shutdown(crate::transports::ShutdownPolicy::WaitForever);
        tokio::pin!(shutdown);
        assert!(
            timeout(Duration::from_millis(50), &mut shutdown)
                .await
                .is_err(),
            "the drain finished while the error reply waited for admission"
        );
        rx.try_recv().expect("release reply admission");
        timeout(Duration::from_secs(2), shutdown)
            .await
            .expect("the drain did not finish after the reply was admitted");
        assert_eq!(state.in_flight_count(), 0);
        let error = reply.await.unwrap().unwrap_err().to_string();
        assert!(error.contains("resolver not configured"), "{error}");
    }
}
