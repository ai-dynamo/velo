# Shutdown and drain

`Velo::shutdown(policy)` is the one call that stops an instance. It runs four phases on the messenger transports, then stops the streaming services. With `ShutdownPolicy::WaitForever`, it does not lose a request that it already accepted. With `ShutdownPolicy::Timeout(d)`, teardown drops any accepted request that is still queued when `d` expires.

```mermaid
sequenceDiagram
    participant App
    participant Velo
    participant Adapter as TransportAdapter
    participant Peer
    App->>Velo: shutdown(policy)
    Velo->>Adapter: 1. Gate: begin_drain()
    Peer->>Adapter: new request
    Adapter-->>Peer: ShuttingDown (request header echoed)
    Velo->>Velo: 2. Drain: wait until in-flight = 0 (or the timeout)
    Velo->>Velo: 3. Teardown: cancel tokens, stop transports
    Velo->>Velo: 4. Close: wait until each transport's close is on the wire
    Velo->>Velo: then stop streams: cancel anchors and senders, join listeners and loops
```

1. **Gate.** The drain flag goes up. New inbound requests are refused. Responses, acks, events, and the messages of open streams continue to flow, so in-flight work can finish.
2. **Drain.** Velo waits until no admitted request is in flight. `ShutdownPolicy::WaitForever` waits with no limit. `ShutdownPolicy::Timeout(d)` bounds the drain at `d`. Velo then stops the mux's senders and waits for the rendezvous holds of this instance. These are the reads of its anchors, and the staged payloads of large messages that no receiver has read yet. Under `Timeout(d)` that wait ends `d` after the call started, and a receiver that has not read its payload by then loses it at teardown ([known limitation](../appendix/limitations.md#sent-while-a-staged-item-is-still-held)). See [Shutdown ordering](rendezvous.md#shutdown-ordering). Joining the mux's batchers adds up to 0.5 seconds, the time a batcher stalled on a slow peer may take to send what it holds, and the close step adds the close bound of each transport (QUIC: 2.5 seconds; TCP and UDS: their teardown grace, 1 second unless the builder set it, plus 1.5 seconds). Teardown adds the time that the shutdown hooks of the transports take. A hook may block, so `d` does not bound it. The ZMQ hook takes at most about 6 seconds: up to 5 seconds for a send already under way to a peer that has gone, and up to 1 second for the frames that were queued before the stop. ZMQ reports each frame that it cannot send in that second as failed. Unless a hook blocks, the whole call takes at most `d` plus these bounds.
3. **Teardown.** Velo cancels the tokens and stops the transports. Each transport's shutdown hook runs once, on a dedicated thread, and the call waits for all of them. (A hook runs on the caller instead if the thread cannot be created, and on the building task if the build fails or is cancelled while transports start.) If a hook panics, the other hooks still run, and the call then panics: it cannot report the instance, or its RDMA memory, as released. A later shutdown call panics at once, without draining again.
4. **Close.** Velo waits for `Transport::closed()` on each transport. TCP and UDS first wait for their connection writers, for at most their teardown grace plus 0.5 seconds. At teardown, each writer finishes the write in progress and writes the frames already in its channel, until the grace has passed, and then fails the rest. The grace is 1 second unless the transport's builder set it (`teardown_flush_grace` on `TcpTransportBuilder` and `UdsTransportBuilder`). It covers only what is already queued when teardown starts ([known limitation](../appendix/limitations.md#the-teardown-grace-covers-only-what-is-already-queued)). A writer that is still dialing its connection keeps dialing until the same deadline, so the frames queued behind the dial are written too. The transport admitted those frames, and a sender can act on that at once: the messenger mux reports a stream sent when the batch that ends it is admitted. TCP and UDS do not wait for what they wrote, because the kernel delivers it after the process exits. Then they wait until their accept loop has closed its listening socket, for at most 1 second, so that no peer can connect after `shutdown` returns. The loop stops at its next poll, so the wait runs out only when nothing drives the runtime that runs it. In that case the transport logs a warning, and the socket can stay open until the loop runs. QUIC keeps written data in user space until the peer acknowledges it, so it waits up to 2 seconds for its writers to finish their streams and its connections to close. Then it closes the rest by force and waits up to 0.5 seconds more, so that each frame a writer still held is reported as failed. A frame still queued at teardown is failed ([known limitation](../appendix/limitations.md#quic-discards-queued-frames-at-teardown)). A frame that quinn accepted but the peer did not acknowledge is lost, as a frame in the kernel send buffer is lost when a TCP peer stops reading. The writer logs a warning when that can happen, and counts the close in `velo_transport_unacknowledged_closes_total`. It counts closes, not frames: quinn does not say how much of a stream the peer acknowledged, so velo cannot count the frames. The sender is not told. The exception is an application close from the peer: a peer that closes has gone, as a TCP peer that closes has, so that end is not a warning. A process can exit when `shutdown` returns.

`Messenger` has no shutdown of its own, and `Velo` has no call that runs only the four phases. See [Move off the Messenger front door](../guides/migrate-messenger-front-door.md).

`Velo` is `Clone`. If two clones call `shutdown` at the same time, the first runs the four phases and the second waits for it. Each then runs the streaming step, and the second run returns.

Do not await `shutdown` in a handler of the same instance: the handler's own message is in flight, so `WaitForever` waits for itself. Signal a task outside the handlers and let that task call it. With a dedicated runtime, that task must not be on velo's runtime, because the stop drops it.

Shutdown does not remove handlers. A handler that holds a `Velo` clone of its own instance keeps that instance alive, so its final drop never runs. A handler that needs its own instance holds a `WeakVelo` from `Velo::downgrade` and calls `upgrade` on each request.

Work that was accepted before the drain keeps flowing through it. The messenger mux sends its records and its credit as active messages, so the gate lets through the handlers that serve accepted work:

- The mux batch handlers (`_stream_batch`, and `_stream_batch.1` to `_stream_batch.15`, one for each lane), which carry the records and credit of open mux streams.
- `_stream_cancel` and `_stream_stop`, the detach, finalize and cancel handlers of SPSC anchors, and the detach and cancel handlers of MPSC anchors.
- `_anchor_renew`, which extends a reservation that this node already made. It opens no stream.
- The rendezvous handlers that serve reads of payloads staged before the drain (`_rv_attach`, `_rv_chunk`, `_rv_fill`, `_rv_renew`, `_rv_done`, `_rv_ref_drop`, `_rv_ref_renew`). A record or response too large for one message is staged, and the receiver reads it with these handlers. A draining owner answers an attach chunked, never by RDMA. `_rv_ref_add` makes a new reference, which is new work, so the gate refuses it. An anchor that an application staged itself can still be read during the drain. After the messenger drain, the rendezvous drain refuses new attaches as well.
- The event handlers `_event_trigger`, `_event_trigger_request` and `_event_subscribe`. `_event_trigger` completes an awaiter of work that this node already accepted. `_event_trigger_request` completes an event that this node already created, and it acknowledges the requester. The requester sends it fire-and-forget, so a refusal would never reach the requester's wait. `_event_subscribe` answers at once for an event that is already complete, or records one subscriber for a pending event. None of the three starts new work.

Each handler declares its exemption in the code where it is registered, so the gate cannot disagree with the code. The list above is kept by hand. An attach opens a new stream, so the gate refuses it. A detached SPSC anchor therefore waits out its unattached timeout during a drain, because no new sender can attach. A zero-RTT stream is not an attach: its first record opens the slot that `prebind_anchor` bound, during the drain as well. `prebind_anchor` does not check the drain, so a node that keeps making pre-binds while it drains keeps accepting streams.

The drain counts an exempt message while its handler runs. It does not count the stream that the message serves. This has two results:

- The drain finishes at the first moment that no message is in flight. A stream message is in flight only for microseconds, and consecutive batches are at least a credit round trip apart. An open stream, busy or quiet, therefore does not hold `shutdown` open.
- Velo then stops and joins mux sends before transport teardown. Ingress slots stay in place until full shutdown detaches their readers, so orderly shutdown does not report a false sender-drop error. The shutdown timeout bounds the drain; joining mux tasks comes after it, takes up to 0.5 seconds more for a batcher stalled on a slow peer, and needs the owning Tokio runtime to keep running.

To let open streams finish, call `begin_drain`, wait until your streams end, and then call `shutdown`. The application must wait for its streams: the messenger drain does not count their full lifetime.

## Close an instance while Tokio keeps running

Use `Velo::shutdown(policy)` when an application removes a Velo instance but keeps its Tokio runtime. After the four phases, it cancels live anchors and senders, stops the per-stream listener if the builder started one, and joins the messenger receive loops and streaming tasks. Pending remote event waits fail at teardown, and their subscription tasks stop. Local event completion remains available. Custom frame transports remain the caller's responsibility.

If the sender of a stream is on the same instance, shutdown cancels that sender. The `cancellation_token` of the sender fires, and later sends fail. The reader of the stream ends when the application drops or finalizes the sender. Shutdown does not end the reader itself. That needs a check on every read.

Call shutdown explicitly to drain and join. Final Velo drop cancels its streams and stops builder-owned streaming services. It also tells each remote producer that its stream ended, while the transports are still up: an attached producer through `_stream_cancel`, and a zero-RTT producer through its mux slot close. This is best effort. It needs the Tokio runtime to keep running, a stalled peer gets the slot close only if it admits it within 0.5 seconds, and without a retained Messenger the transport can close before the notice is written. A producer that is told nothing waits on its next send. When remote producers must be told, call `Velo::shutdown` and end their streams first. A retained `Arc<Messenger>` keeps active messaging available, but does not keep those streams alive. Final Messenger drop starts transport teardown on an owned thread. Explicit shutdown waits for this cleanup, including native transport joins, before it waits for transport close. Neither Drop path waits for work to finish or reports RDMA memory as released. See [Ownership changes in 0.19](../guides/migrate-dispatch-and-cancellation.md#runtime-ownership).

An instance built with `VeloBuilder::task_runtime(TaskRuntime::Dedicated { .. })` runs its own tasks on a runtime it built. `Velo::shutdown` stops that runtime last, after the transports have closed, and returns once its threads have exited, or after 2 seconds if one of them is blocked. Final drop stops it on a background thread, after the transports' teardown and close, so a drop inside an async task does not block or panic. A retained `Arc<Messenger>` stops working then: the drop waits at most a second for it.

Application handlers that exceed a timeout can still be running after `shutdown` returns.

The public task tracker includes receive loops, ordering lanes, replies that wait for discovery to find their caller, and tasks added by the application. `close()` allows `wait()` to finish when all tracked tasks exit; it does not cancel them. Ensure application tasks and idle ordering lanes can exit before waiting. An ordered handler with `with_idle_lane_ttl(None)` can leave a lane waiting forever while its router remains owned. Internal shutdown joins its own receive loops separately, so an application task cannot extend its timeout.

A handler panic fails its waiting caller in every dispatch mode, provided the program unwinds panics. The error reply remains counted work until the transport accepts it. An ordered lane continues with the next message.

Teardown does not interrupt a blocked TCP or UDS write, or a dial in progress, at once. The writer finishes it and writes the frames already in its channel, until the transport's teardown grace has passed (1 second unless its builder set it). At that deadline it fails the write and the frames that are left. A connection that closes alone, because its peer was unregistered or closed the socket, fails its frames at once. The connection is discarded if a write may be partial. A reported write failure does not prove that the peer received no bytes; applications must not treat it as permission to retry a non-idempotent request.

## A refused request fails fast

A transport that has a return path answers a refused request with a `MessageType::ShuttingDown` frame. The frame echoes the header of the rejected request, so the sender can find the waiting caller and fail it at once. Without the echo, the caller waits for its own timeout. The echo uses the request header, not a response header, so `ShuttingDown` frames have their own inbound stream.

gRPC has no return path on its client-side read half. There, the transport records the rejection and drops the frame.

## Admission owns the in-flight count

The rule is: **a message on the inbound queue is counted work.** `TransportAdapter::admit_message` is the only way onto the inbound queue. It takes the in-flight guard first, and then it reads the drain flag. The queued message carries the guard, and the guard is not optional.

This count starts at server admission. It does not include requests still in a client or network queue. To settle a known set of client calls before shutdown, call `begin_drain`, keep the server alive until those calls finish or reach their deadlines, then call `shutdown`.

Each caller must bound its response wait, for example with `tokio::time::timeout`. A peer disconnect does not complete every outstanding response slot. A request admitted before peer failure can therefore wait until its caller's deadline. Dropping its response awaiter releases the slot.

Two faults made this the rule:

- The consumer took the guard after it dequeued the message. A message in the queue was then invisible to the drain. The fast path of the drain does not yield, so it could finish inside the gap between enqueue and dequeue. The handler then ran after the instance had declared itself stopped.
- A transport that checked `is_draining()` before it enqueued had a check-then-act race. A request could pass the check, the drain could start and finish, and then the request was enqueued.

`is_draining()` is for reports only. Never use it to decide admission.

The admission check is a store-buffer pattern. The producer increments `in_flight` and then loads the flag. Shutdown stores the flag and then loads `in_flight`. All four accesses must be `SeqCst`. With Acquire and Release, both sides can miss the store of the other side.

A consumer that stops with messages still in its queue must drain the queue and drop the messages. `flume` keeps the buffer alive while any sender clone is alive. Guards left in the buffer hold `in_flight` above zero, and every later drain waits forever.

These tests pin the contract:

| Behavior | Test |
|---|---|
| A queued message holds the drain open | `queued_message_holds_drain` (`velo-ext`) |
| Admission refuses during drain and returns the frame | `admit_message_rejects_during_drain` |
| The drain waiter does not lose a wakeup when a guard drops at the check | `wait_for_drain_survives_guard_dropped_at_the_check` |
| The drain waiter returns at a zero, even when new work takes a guard before it runs | `wait_for_drain_returns_at_a_zero_that_new_work_follows` |
| The `ShuttingDown` echo reaches the sender over TCP, UDS and QUIC | `transport_shutdown_tests!` in `lib/velo/tests/transports/common/mod.rs` |
| TCP and UDS write the frames admitted before teardown, until the teardown deadline | `admitted_frames_are_written_across_teardown` in `lib/velo/tests/transports/common/shutdown_scenarios.rs` |
| A frame admitted while its connection was still dialing is written | `a_frame_admitted_while_dialing_survives_teardown` in the same file |
| The teardown write stops at its deadline when the peer does not read | `a_stop_that_keeps_the_queue_ends_at_its_deadline` |
| `closed()` waits for a writer blocked on its peer, until the teardown deadline | `closed_waits_for_a_writer_blocked_on_its_peer` |
| The builder's teardown grace is what the writers get, longer or shorter than the default | `the_teardown_grace_is_the_builders` |
| A per-stream TCP pump reports `Sent` once it wrote the terminal, `Discarded` when the socket goes first | `the_pump_retires_the_stream_once_it_wrote_the_terminal` |
| A writer stopped by an unregister, or by a peer that closed the socket, gives up its queued frames at once; only a stop at transport teardown writes them | `a_stop_is_teardown_only_once_the_transport_tears_down` |
| A QUIC close before the peer acknowledged the stream end is counted once; a clean close counts nothing | `a_close_the_peer_did_not_acknowledge_is_counted` and `a_clean_close_counts_no_unacknowledged_close` in `lib/velo/src/transports/quic/tests.rs` |
| The echo completes the waiting caller | `drain_rejection_echo_completes_awaiter` |

## The RDMA arena is deregistered by teardown

When the RDMA registration layer is installed, shutdown has three steps:

1. The gate closes. No new request can start. An attach to a payload staged before the drain still passes the gate, but a draining owner answers it chunked, never by RDMA.
2. The messenger drain runs, then the rendezvous drain waits for the reads of this instance's anchors. Then teardown and close run as usual. UCX teardown destroys the worker, then unmaps the arena, then cleans up the UCX context.
3. The instance closes the arena. A later `alloc_pinned_writer` gets `RdmaError::NotConfigured`, and its bytes leave the `velo_rdma_arena_bytes` and `velo_rdma_arena_huge_page_bytes` gauges. The arena's budget charge is given back, but only if the backend reports that nothing is still registered.

An RDMA GET is issued by the NIC of the peer, so it never shows in the in-flight count of this instance. The rendezvous drain waits for the attach that the GET runs under, which ends at the reader's done or at its deadline. Only after the worker is destroyed can no GET be served, so the arena stays registered until then. Its pages stay mapped until the last buffer cut from them drops, so a local reader can keep one across shutdown. That drop frees the pages even while the shut-down `Velo` lives. After an abnormal teardown, such as a progress thread that panicked, step 3 gives nothing back. See [Rendezvous and RDMA](rendezvous.md#shutdown-ordering).
