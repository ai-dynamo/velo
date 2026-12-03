// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Active message server.

pub(crate) mod dispatcher;
pub(crate) mod lanes;
pub(crate) mod system_handlers;

pub(crate) use system_handlers::register_system_handlers;

use crate::messenger::common::{
    events::{EventType, Outcome, decode_event_header},
    messages::{ResponseType, decode_active_message, decode_response_id_from_request_header},
    responses::{ResponseManager, decode_response_header},
};
use crate::messenger::handlers::{DeferredPayload, Fetch};

use std::sync::Arc;

use crate::observability::{DispatchFailure, VeloMetrics};
use crate::transports::{DataStreams, InboundMessage, ShutdownState, VeloBackend};
use bytes::Bytes;
use tokio_util::task::TaskTracker;

use dispatcher::Deferring;
use dispatcher::send_error_reply;
pub(crate) use dispatcher::{DispatcherHub, InboundCall};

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
        tracker.spawn(public_tracker.track_future(create_message_handler(
            message_rx,
            hub.clone(),
            observability.clone(),
            large_payload_resolver,
            shutdown_state,
        )));

        tracker.spawn(
            public_tracker.track_future(teardown.clone().run_until_cancelled_owned(
                create_response_handler(response_manager.clone(), response_rx),
            )),
        );
        tracker.spawn(
            public_tracker.track_future(teardown.clone().run_until_cancelled_owned(
                create_ack_and_event_handler(response_manager.clone(), event_rx),
            )),
        );
        tracker.spawn(
            public_tracker.track_future(
                teardown.run_until_cancelled_owned(create_shutdown_handler(
                    response_manager,
                    shutdown_rx,
                )),
            ),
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
                // dispatch, unless its handler defers it. Its staging headers
                // come out of the message here, so its handler never sees
                // them and cannot pass them on (see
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
                        let fetch = Fetch {
                            resolver: Arc::clone(resolver),
                            handle: staging.handle,
                            bound: crate::messenger::large_payload::fetch_bound(
                                staging.budget.as_deref(),
                                own,
                            ),
                            admitted: tokio::time::Instant::now(),
                        };
                        // Only a call's reply frees a payload its handler did
                        // not take, so a message without one is not deferred.
                        let defer = matches!(
                            message.metadata.response_type,
                            ResponseType::AckNack | ResponseType::Unary
                        )
                        .then(|| hub.deferring(&message.metadata.handler_name))
                        .flatten();
                        // With its length on the message, a deferred payload
                        // dispatches here, in arrival order, with no fetch.
                        if let (Some((dispatcher, setting)), Some(len)) = (&defer, staging.len) {
                            let deferred =
                                DeferredPayload::new(len, fetch, setting.clone(), &teardown);
                            let call = InboundCall {
                                message_id: message.metadata.response_id,
                                payload: Bytes::new(),
                                response_type: message.metadata.response_type,
                                headers: message.metadata.headers,
                                staged: false,
                                in_flight,
                                origin,
                                deferred: Some(Arc::new(deferred)),
                            };
                            dispatcher.dispatch(call, system);
                            continue;
                        }
                        let hub = hub.clone();
                        let handler_name = std::mem::take(&mut message.metadata.handler_name);
                        let message_id = message.metadata.response_id;
                        let response_type = message.metadata.response_type;
                        let headers = message.metadata.headers.take();
                        // The resolve waits on the payload's owner, so the
                        // task must not hold the Messenger across it: that
                        // would keep its final drop, and teardown, from ever
                        // happening. The hub upgrades it again afterwards.
                        let backend = Arc::clone(system.backend());
                        spawn_resolve(ResolveJob {
                            fetch,
                            defer,
                            hub,
                            handler_name,
                            message_id,
                            response_type,
                            headers,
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
                            ResponseType::AckNack | ResponseType::Unary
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
                    deferred: None,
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

/// A message whose payload must be pulled from its owner before dispatch,
/// or, for a handler that defers it, whose length must be asked of it.
struct ResolveJob {
    /// What to fetch, and when to give up. See [`resolve_within`].
    fetch: Fetch,
    /// Set for a handler that defers a payload its sender sent no length
    /// for (`_rv_len`): only the length is asked of the owner. See
    /// [`DispatcherHub::deferring`].
    defer: Option<Deferring>,
    hub: Arc<DispatcherHub>,
    handler_name: String,
    message_id: crate::messenger::common::responses::ResponseId,
    response_type: ResponseType,
    headers: Option<std::collections::HashMap<String, String>>,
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
        fetch,
        defer,
        hub,
        handler_name,
        message_id,
        response_type,
        headers,
        in_flight,
        backend,
        origin,
    } = job;
    let (resolved, deferring) = match defer {
        None => {
            let within = fetch.bound.map(|bound| bound.within);
            let resolve = fetch.resolver.resolve(&fetch.handle, within);
            let resolved = resolve_within(resolve, fetch.bound).await;
            (
                resolved.map(|payload| payload.map(|payload| (payload, None))),
                None,
            )
        }
        // One round trip to the owner, inside the fetch's bound.
        Some((dispatcher, setting)) => {
            let size = resolve_within(fetch.resolver.size(&fetch.handle), fetch.bound).await;
            let resolved = match size {
                Some(Ok(len)) => {
                    let teardown = backend.shutdown_state().teardown_token();
                    let deferred = DeferredPayload::new(len, fetch, setting, teardown);
                    Some(Ok((Bytes::new(), Some(Arc::new(deferred)))))
                }
                Some(Err(lookup)) => fetch_first(fetch, lookup).await,
                None => None,
            };
            (resolved, Some(dispatcher))
        }
    };
    let Some(resolved) = resolved else {
        tracing::debug!(
            target: "crate::messenger::server",
            handler = %handler_name,
            "Gave up fetching a large payload at its caller's deadline"
        );
        return;
    };
    match resolved {
        Ok((payload, deferred)) => {
            // Gone: the instance is being torn down,
            // and the message dies with its guard.
            let Some(system) = hub.system() else {
                return;
            };
            let call = InboundCall {
                message_id,
                payload,
                response_type,
                headers,
                staged: true,
                in_flight,
                origin,
                deferred,
            };
            match deferring {
                Some(dispatcher) => dispatcher.dispatch(call, &system),
                None => hub.dispatch_message(&handler_name, call, &system),
            }
        }
        Err(e) => {
            tracing::error!(
                target: "crate::messenger::server",
                handler = %handler_name,
                "Failed to resolve large payload: {e}"
            );
            if let Some(too_large) = e
                .downcast_ref::<crate::messenger::large_payload::PayloadTooLarge>()
                .copied()
            {
                hub.refused(
                    &handler_name,
                    &crate::messenger::large_payload::RefusedPayload {
                        sender: velo_ext::WorkerId::from_u64(message_id.worker_id()),
                        headers: headers.as_ref(),
                        too_large,
                    },
                );
            }
            if matches!(response_type, ResponseType::AckNack | ResponseType::Unary) {
                send_error_reply(
                    &backend,
                    &handler_name,
                    message_id,
                    origin,
                    format!("Failed to resolve large payload: {e}"),
                )
                .await;
            }
        }
    }
}

/// Fetch a deferring handler's payload before dispatch, because its length
/// could not be had. The handler then gets the bytes, as a handler that does
/// not defer does, and the fetch does not count against its
/// `max_concurrent_fetches`.
///
/// A draining owner refuses `_rv_metadata` as new work, but serves the fetch
/// (`_rv_acquire`, `_rv_pull`) of a payload it staged before the drain.
/// After any other failed lookup the fetch is tried too, and if it fails,
/// the caller gets its error. The fetch gets only what is left of the bound. With nothing left,
/// the caller gets the lookup's error, or nothing when the bound was the
/// caller's own.
#[cold]
async fn fetch_first(
    fetch: Fetch,
    lookup: anyhow::Error,
) -> Option<anyhow::Result<(Bytes, Option<Arc<DeferredPayload>>)>> {
    let bound = fetch
        .bound
        .map(|bound| crate::messenger::large_payload::FetchBound {
            within: bound.within.saturating_sub(fetch.admitted.elapsed()),
            ..bound
        });
    if let Some(bound) = bound
        && bound.within.is_zero()
    {
        return (!bound.callers).then_some(Err(lookup));
    }
    tracing::debug!(
        target: "crate::messenger::server",
        "The length of a deferred payload could not be had ({lookup}); fetching it first"
    );
    let resolve = fetch
        .resolver
        .resolve(&fetch.handle, bound.map(|bound| bound.within));
    resolve_within(resolve, bound)
        .await
        .map(|resolved| resolved.map(|payload| (payload, None)))
}

/// Await `resolve` until `bound` runs out.
///
/// Running out drops the fetch, and with it the response slot of whichever
/// call to the owner it was waiting on (`_rv_acquire` or `_rv_pull`), and the
/// message is not dispatched. When the bound was the caller's own deadline
/// this returns `None`: the caller has stopped waiting, so there is nothing
/// to tell it. When it was the receiver's own, it returns the error the
/// caller gets as its reply, so a sync or unary caller with a longer timeout,
/// or none, hears that the fetch failed instead of waiting.
///
/// The owner is not told. The resolver asked it for a lease deadline of the
/// same bound, so the owner ends a lease nobody pulls on its own.
///
/// It bounds a deferred payload's fetch, and the length asked of an owner
/// that did not send one, the same way.
pub(crate) async fn resolve_within<T>(
    resolve: impl std::future::Future<Output = anyhow::Result<T>>,
    bound: Option<crate::messenger::large_payload::FetchBound>,
) -> Option<anyhow::Result<T>> {
    let Some(bound) = bound else {
        return Some(resolve.await);
    };
    match tokio::time::timeout(bound.within, resolve).await {
        Ok(resolved) => Some(resolved),
        Err(_) if bound.callers => None,
        Err(_) => Some(Err(anyhow::anyhow!(
            "the fetch of the staged payload did not finish within {} ms",
            bound.within.as_millis()
        ))),
    }
}

/// Creates a task that handles responses from the response channel.
async fn create_response_handler(
    response_manager: ResponseManager,
    response_rx: flume::Receiver<(Bytes, Bytes)>,
) -> anyhow::Result<()> {
    while let Ok((header, payload)) = response_rx.recv_async().await {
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
    shutdown_rx: flume::Receiver<(Bytes, Bytes)>,
) -> anyhow::Result<()> {
    while let Ok((header, _payload)) = shutdown_rx.recv_async().await {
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
    event_rx: flume::Receiver<(Bytes, Bytes)>,
) -> anyhow::Result<()> {
    while let Ok((header, payload)) = event_rx.recv_async().await {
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
/// loop calls [`release`](Self::release) before it parks, and releases again
/// every [`BURST_REFRESH`] dequeues ([`tick`](Self::tick)). Without the
/// second, a peer that keeps the queue from ever draining would keep the
/// messenger alive after its owner dropped it, and teardown would never
/// start. The bound counts dequeues, not uses, so frames that fail to decode
/// count too.
struct BurstRef<T> {
    held: Option<Arc<T>>,
    dequeues: u32,
}

/// Re-upgrade after this many messages. Adds well under 1 ns per message.
const BURST_REFRESH: u32 = 128;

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

    /// Count one dequeue; release the reference every [`BURST_REFRESH`].
    fn tick(&mut self) {
        self.dequeues += 1;
        if self.dequeues > BURST_REFRESH {
            self.release();
        }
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
        ) -> futures::future::BoxFuture<'_, anyhow::Result<Bytes>> {
            Box::pin(std::future::pending())
        }

        fn size(&self, _: &str) -> futures::future::BoxFuture<'_, anyhow::Result<u64>> {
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
            fetch: Fetch {
                resolver,
                handle: "1".to_string(),
                bound: None,
                admitted: tokio::time::Instant::now(),
            },
            defer: None,
            hub: Arc::new(DispatcherHub::new(Arc::clone(&backend))),
            handler_name: "large".to_string(),
            message_id: crate::messenger::common::responses::ResponseId::from_u128(1),
            response_type: ResponseType::Unary,
            headers: None,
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
        let seen = (0..=BURST_REFRESH)
            .map_while(|_| {
                held.tick();
                held.get(|| weak.upgrade()).cloned()
            })
            .count();
        assert!(seen < BURST_REFRESH as usize, "held past one refresh");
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
        for _ in 0..=BURST_REFRESH {
            held.tick();
        }
        assert!(weak.upgrade().is_none(), "held past one refresh");
    }

    #[tokio::test]
    async fn ack_ok_completes_response() -> anyhow::Result<()> {
        let worker_id = 7;
        let response_manager = ResponseManager::new(worker_id);
        let (tx, rx) = flume::bounded(1);

        let handler = tokio::spawn(create_ack_and_event_handler(response_manager.clone(), rx));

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
        let handler = tokio::spawn(create_shutdown_handler(response_manager.clone(), rx));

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
