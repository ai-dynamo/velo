# Known limitations

What velo does not do yet, stated so that nobody has to find out from a
test. Each section says what happens, when, why, what to do about it, and
what would lift it. The pages of the book that touch a limitation say it in
one line and link here, so the two do not drift.

## `Sent` while a staged item is still held

**What happens.** `StreamSender::retired()` resolves `Retirement::Sent` while
the producer's node still holds an item of the stream. A shutdown under
`ShutdownPolicy::Timeout(d)` that ends before the consumer reads the item
cuts it, and the consumer reads a broken stream instead of it.

**When.** Over the messenger mux, for an item larger than the eager budget:
the smaller of the transport's frame limit and the stager's threshold
(`Velo::staging_threshold()`, 256 KiB), less the message
envelope.

**Why.** Such an item leaves the producer as a token. Its bytes stay staged
in the producer's rendezvous store until the consumer reads them. `Sent` is
reported when the batch that carries the token is admitted by the transport.
Shutdown waits for the read, but only until the item's reference ends, 60 s
after the send by default, or until the cutoff of `Timeout(d)`. See
[Shutdown ordering](../concepts/rendezvous.md#shutdown-ordering).

**Workaround.** Keep stream items under the eager budget, or wait for the
consumer's own acknowledgement before shutting down.

**Lifted by.** Not scheduled. The test
`sent_resolves_while_a_staged_item_is_still_held` in
`lib/velo/tests/streaming/retired.rs` pins the behaviour. A fix changes what
that test asserts.

## Items that overtake a staged stream item can end the stream

**What happens.** A stream over the messenger mux ends with
`StreamError::SenderDropped`, though its producer did nothing wrong. The
consumer's node closes the stream as a protocol error and counts it in
`velo_streaming_mux_hold_overflow_total`. On a consumer that runs velo 0.22,
the stream can also hang: if its terminal came before the overflow or caused
it, the consumer gets no terminal and no error, and waits for ever.

**When.** A stream item over the eager budget (256 KiB by default) is staged,
and its fetch is slow. The items behind it that arrive first add up to more
than `slot_byte_budget` (1 MiB by default), and staged items count at their
full size. One staged item over 1 MiB that is fetched before an earlier one
is enough. The same happens when the items held for all the streams from one
peer add up to more than `peer_byte_budget` (8 MiB by default). The hold
works the same way in velo 0.22.1.

**Why.** A staged item leaves the producer as a handle, and the consumer's
node fetches each one in a task of its own. Fetches finish in any order, so
later items can arrive first and wait in the reorder hold. The hold counts
every waiting item against both budgets, so that a gap that never closes
cannot keep more than that.

**Workaround.** Raise `slot_byte_budget` and `peer_byte_budget` in the
consumer's `MuxConfig`. Only the consumer's settings decide the overflow. The
sender adopts the consumer's `slot_byte_budget`, so more bytes can queue per
stream on both nodes. The slot budget also decides when the consumer stops
granting credit, so raising it changes backpressure on every stream. Or keep
stream items under the eager budget.

**Lifted by.** Not scheduled. The test
`staged_items_over_the_byte_budget_behind_a_stalled_item_end_the_stream` in
`lib/velo/tests/streaming/mux_rendezvous.rs` pins the behaviour. A fix changes
what it asserts.

## QUIC discards queued frames at teardown

**What happens.** A frame the QUIC transport admitted but had not yet written
when the transport tears down is reported as failed. A stream whose `Sent`
came just before the shutdown can lose its tail over QUIC.

**When.** At the teardown step of `Velo::shutdown`, over the `quic`
transport.

**Why.** TCP and UDS keep writing admitted frames for the teardown grace.
QUIC keeps written data in user space until the peer acknowledges it, and its
close waits for that acknowledgement, but it does not first write what is
still queued.

**Workaround.** Use TCP or UDS where the tail of a stream must survive a
shutdown that follows `Sent`.

**Lifted by.** Not scheduled.

## Per-stream TCP cannot see a consumer that dropped its anchor

**What happens.** Over per-stream TCP, a consumer that dropped its anchor
before the producer's last write still leaves the producer with
`Retirement::Sent`. Over the mux and on the same worker the same case gives
`Discarded`.

**When.** Only on the per-stream path, which a node has when it opts in
with `stream_config` or `stream_bind_addr`: a stream that rides per-stream
TCP (the mux off, or a peer without it), and a consumer that leaves while
the producer still writes.

**Why.** The consumer's pump learns of the drop only from the next frame it
tries to forward, so the producer's write succeeds, and a successful write
of the terminal is what `Sent` means on this path. Telling the producer
earlier would take a message on the wire.

**Workaround.** Watch `StreamSender::cancellation_token()`, which the
consumer's drop fires, when the difference matters.

**Lifted by.** Not scheduled.

## A gRPC server from before velo 0.21 answers `Sent` for frames nobody took

**What happens.** Over per-stream gRPC, a producer on this velo reads
`Retirement::Sent` although the consumer never got the stream.

**When.** Only on the per-stream path, which a producer's node has when it
opts in with `stream_config`: the consumer's node runs a velo from before
0.21, and its consumer left before the stream ended, or the server could not
receive a frame.

**Why.** `Sent` over gRPC means that the server ended the call cleanly, which
it does only once it has taken the whole request stream. A server from
before 0.21 ended the call cleanly in every case. A server on this velo ends
it with an error when its consumer left, when the stream ended without its
terminal, or when the server pump was dropped with the transport.

**Workaround.** Run the same velo on both nodes.

**Lifted by.** Upgrading the consumer's node.

## `MpscStreamSender` has no `retired()`

**What happens.** A producer on an MPSC stream cannot wait until its output
has left the node.

**When.** Any `MpscStreamSender`.

**Why.** The retirement is recorded for an MPSC stream too, over the mux and
the per-stream transports, but the sender exposes no future for it.

**Workaround.** None inside velo; an acknowledgement in the application's
protocol.

**Lifted by.** Not scheduled.

## The teardown grace covers only what is already queued

**What happens.** At teardown, a TCP or UDS writer keeps writing for the
transport's teardown grace (`teardown_flush_grace` on the builders, 1 s by
default), but only the frames already in its channel: at most
`channel_capacity` per connection. A frame that waits in the connection's admission gate when teardown starts is refused, and a send after teardown fails at once. A send that races the start of teardown can still be admitted and then fail; closing that needs a terminal state on the admission gate in `velo-ext`. Over the messenger mux, a refused batch retires its streams as `Discarded`.

**When.** The close step of `Velo::shutdown`.

**Why.** The grace starts after the drain. The time the work behind the
frames takes belongs to the drain, which `ShutdownPolicy::Timeout` bounds;
the policy cannot reach the writer without a new `velo-ext` trait method.

**Workaround.** Size the grace by the bytes that can be queued per connection
and the slowest peer's read rate, and give the drain its own time through
`ShutdownPolicy::Timeout`.

**Lifted by.** Not scheduled.

## Shutdown waits for a read that no longer runs

**What happens.** `Velo::shutdown` with `ShutdownPolicy::WaitForever` waits
for the holds of this instance's anchors after the messenger drain. A hold
whose reader is gone keeps the wait going until the hold's deadline: up to
30 s for a read whose reader left, and up to 60 s for a large message that
no receiver reads. Under `Timeout(d)`, both end at the cutoff.

**When.**

- A reader shuts down while one of its reads runs, or its process dies. The
  owner waits for the read's attach until its deadline, the attach timeout.
- A large message that no receiver reads: the receiver died, the message was
  lost, or a draining receiver refused it. The `ShuttingDown` echo of a
  refusal fails a waiting caller at once, but it does not drop the
  message's reference.

**Why.** The owner cannot tell a slow reader from one that left. An attach
ends at the reader's done or at its deadline, and a reader that shuts down
sends no done for a read that still runs, because its transports are gone.
The reference of a large message ends when a receiver takes it, or at its
deadline: what is left of the send's timeout, or the hand-off timeout.

**Workaround.** Finish or cancel reads before shutdown: a cancelled read
sends its done. Give large calls a `.timeout`, which bounds their reference.
Lower `VeloBuilder::rendezvous_attach_timeout` or
`VeloBuilder::rendezvous_handoff_timeout`, or shut down with
`ShutdownPolicy::Timeout(d)`.

**Lifted by.** Not scheduled. A reader that sends a done for each running
read before its transports close would lift the first case. An owner that
drops a message's reference at the `ShuttingDown` echo would lift the
refused message.

## A reply that its transport refuses is not answered

**What happens.** A responder's transport refuses a reply frame at the responder and tells only the send's error handler, which logs it. Nothing reaches the caller. A call without a `.timeout` then waits for ever.

**When.** In three cases. The transport reports no frame limit (`Transport::max_message_size` returns `None`) and then refuses a frame for its size: gRPC and ZMQ report none. Or the transport's limit falls after the responder checked the reply against it: NATS reads a new limit from the server when it reconnects, and UCX takes a peer's limit from the peer's newest registration. Or the transport has a second limit that it does not report: UCX also caps the header alone (`max_am_header`, about 8 KiB), and a reply echoes its request's headers in its header.

**Why.** The responder checks each reply against the limit that the transport reports, just before the send ([Replies follow the request](../concepts/transports.md#replies-follow-the-request)). The check and the send are two calls. A refusal after the check comes back as text through the error handler, which cannot tell a size refusal from a lost connection, and holds nothing to answer the caller with.

An `_rv_attach` whose answer is refused this way has made its attach. The attach holds the payload, and a `WaitForever` shutdown of its owner, until its deadline: the attach timeout, 30 s by default.

**Workaround.** Give calls a `.timeout`. Keep replies under the smallest frame limit of the transports that carry them.

**Lifted by.** Not scheduled. A typed size refusal from the transport to the runtime would lift all three cases: the runtime could then send the short error reply that it sends today for a reply over a reported limit.

## A task that holds its worker thread stalls velo's tasks

**What happens.** An application task wakes a parked velo task, then holds its tokio worker thread without yielding. The velo task can then not run until the thread is free. For a stream over the mux, no record and no heartbeat leaves on that peer's lane, from this stream or any other (with the default single lane, that is every mux stream to the peer). While the sender holds data credit, the consumer's watchdog then ends the stream with `Dropped` after three to four heartbeat intervals of silence, though the producer is alive. For a unary or typed call, later messages to that peer on the same connection wait for the hold. A handler that returns its response and then holds its thread delays that connection's writer the same way. A consumer that reads items and then holds its thread delays the node-wide credit sweep, so credit returns that wait for the sweep are late for every peer; a batch that arrives can still return credit on its own.

**When.** velo runs its tasks on the application's multi-thread runtime, which is the default (`TaskRuntime::Application`), and the task blocks or computes without yielding right after it calls velo: `std::thread::sleep`, a blocking call, a long encode or decode. If every worker of that runtime is held at once, velo also stops reading from its connections, because its readers and their sockets belong to that runtime, and a producer whose workers are all held for a few heartbeat intervals sends no heartbeat, so the consumer's watchdog ends its streams with `Dropped`.

**Why.** The call wakes the velo task (the peer's batcher, a connection's writer, the credit sweep) from the application's worker. tokio puts a task woken there in that worker's LIFO slot, unless it has turned the slot off for the rest of a tick after three LIFO polls in a row, and no other worker steals from the slot. tokio 1.51.0 made the slot stealable, and 1.51.2 and 1.52.2 reverted it for its cost; `disable_lifo_slot` needs `tokio_unstable`.

**Workaround.** Either of two:

1. Keep blocking work off the task that calls velo. Run it in `tokio::task::spawn_blocking`, or wrap it in `tokio::task::block_in_place`, which hands the worker's queued tasks, the LIFO slot included, to another worker before it blocks. This costs nothing in velo.
2. Build the instance with `VeloBuilder::task_runtime(TaskRuntime::Dedicated { threads: 1 })` (or `threads: 2`). velo then runs its transports, its inbound loop, the mux and the mux's batch lanes, the streams' heartbeats, watchdogs and deadline sweeps, the fetch of staged messages, the renewals of reads, and its own handlers on a runtime it builds and shuts down, and the application cannot hold that runtime's threads. A hold of every application worker then ends no stream. The application's handlers still run on the application's runtime, except one that is registered with `Handler::on_task_runtime`. A NATS transport's I/O runs where the application connected its `async_nats::Client`: connect the client on a small runtime of its own to keep it clear.

The second workaround costs time and CPU where the default kept a unary call on one worker, because each of the wakes above then crosses threads. Measured in November 2026 on one exclusive 72-core aarch64 node, over loopback TCP with the mux, with one velo thread against the default (tokio 1.54), before the heartbeats, the sweeps and velo's own handlers moved to that runtime: about 3.5 times the round trip and 4 times the CPU for a single unary caller, and about 29% more CPU per token in a paced serving shape (2 hosts, 8 engines). Under concurrency the dedicated runtime did better: 40% more records per second at 64 streams. `TaskRuntime` gives more of the numbers.

**Lifted by.** The second workaround lifts it for an instance that sets it. `lib/velo/tests/streaming/held_thread.rs` tests the first workaround. `lib/velo/tests/streaming/stall_rows.rs` holds a live test for each stall on the dedicated runtime, and an ignored demonstration of each on the default (`--ignored`): no test setup can force the stall, because another wake can reach the velo task first.

## A dedicated runtime does not bound the messages that wait for a handler

**What happens.** While every worker of the application's runtime is held, an instance built with `TaskRuntime::Dedicated` goes on reading. Each message for one of the application's handlers becomes a task on the application's runtime, and keeps its payload and its drain guard until a worker runs it. Memory grows with what the peers send. `velo_messenger_inbound_dequeued_total` counts these messages as taken, so the queue depth derived from it stays near zero.

**When.** The application holds all of its workers for longer than its peers take to send what its memory can hold. Fire-and-forget messages do it at once. A unary caller waits for its answer, so it adds one message per call in flight.

**Why.** velo spawns one task per message. On `TaskRuntime::Application` the held workers also stop the connection readers, and the transport's flow control then stops the peer. On a dedicated runtime nothing stops them. The ZMQ and UCX transports read on threads of their own, so there nothing stops them on either setting.

**Workaround.** Keep blocking work off the application's workers, as in the section above. To bound one handler, register it as ordered, with `OrderedConfig::with_max_queue_depth` and `OverflowPolicy::Reject`: a message over the depth is refused. The depth is per sender. `OrderedConfig::global()` makes it one depth for the handler.

**Lifted by.** Nothing yet. A bound needs a limit on the messages that wait for the application, and an answer for the messages over it.

## Re-registering an instance ID keeps its connections and its capabilities

**What happens.** Re-registering an existing `InstanceId` with a new endpoint updates the transport's peer map, but already-open TCP, UDS, QUIC, and gRPC connections keep their original endpoint, and ZMQ and UCX dial lazily on first use. A ZMQ socket that a send has opened keeps its endpoint as well. ZMQ replaces it only after a send on it fails, or when the peer is unregistered. The reverse happens on UCX: its worker looks the endpoint up when it takes a frame from its queue, so a frame queued before the new record arrived goes to the new record's endpoint. The node also keeps the `velo.routed-fetch/1` capability that an earlier record listed when the new record does not list it. So it still stages a named send over the threshold for that `InstanceId`.

**When.** One `InstanceId` is registered with the records of two processes. For the capability, the second is a velo release before routed-fetch support. Normal operation assigns a fresh `InstanceId` to every process, and the capabilities of a process are fixed in its build.

**Why.** In-tree transports bind an endpoint when opening a connection rather than closing live connections during `Transport::register`. A record without capabilities is what `PeerInfo::new` makes, and a caller can register one after the complete record. If it removed the capability, each named send over the threshold to that peer would fail with `WouldStage`. As a backstop, an older receiver cannot parse `<token>@<key>` in `_rv`, so it fetches nothing and answers a unary or ack/nack call with a resolve error.

**Workaround.** Unregister the `InstanceId` before you register it for another process. `unregister_peer` closes the peer's connections, and the next registration starts from its own record.

**Lifted by.** Not scheduled. Moving live connections requires changing the `Transport` contract so every transport closes them when a peer's endpoint changes.

## An older app cannot read a peer record with capabilities in compact MessagePack

**What happens.** An application built on `velo-ext` before 0.6.0 fails to decode a `PeerInfo` that carries capabilities when it arrives in compact MessagePack array form (`rmp_serde::to_vec`), reporting `LengthMismatch(2)` or `array had incorrect length, expected 2`.

**When.** An application sends a `PeerInfo` with non-empty `capabilities` as a typed item over a queue or stream (both use compact MessagePack) to a consumer built on an older `velo-ext`. Velo's own discovery paths (`NatsPeerDiscovery`, `_hello`, filesystem discovery, and `velo-hub`) write JSON or MessagePack map form (`rmp_serde::to_vec_named`), which older readers accept.

**Why.** Compact MessagePack encodes struct fields positionally; adding `capabilities` turns a non-empty record into a 3-element array while the older schema expects 2. This break is accepted in `velo-ext` 0.6.0 / `velo` 0.23.0.

**Workaround.** Upgrade both ends together, or encode `PeerInfo` in JSON or MessagePack map form (`rmp_serde::to_vec_named`).

## No RDMA rendezvous over a TCP-only lane

**What happens.** A rendezvous read from a peer that UCX reaches only over
TCP moves over the chunked path, not by RDMA GET. The first read from the
peer tries a GET. UCX refuses it and logs `No zero-copy protocol found for
get into host from host` at ERROR level, and the reader reads every byte by
chunks under the same attach (`get_failed`). Later reads from the same peer
do not offer RDMA (`no_native_get`).

**When.** UCX has no native GET to the peer: `UCX_TLS=tcp`, or two processes
on one host with no RC lane, because shared-memory lanes are not eligible
under velo's peer error handling.

**Why.** Over TCP, UCX can only emulate a GET in software, and in UCX 1.22
the emulation can abort the owner's process when the puller goes away
during the reply. A crashed puller is enough. Velo therefore turns the
emulation off. See
[Software RMA is off](../development/rdma-design.md#software-rma-is-off).

**What it costs.** Counted for one read of 1 MiB + 7 B by
`the_cost_of_a_transfer_over_a_tcp_only_lane` in
`lib/velo/tests/rendezvous_rdma.rs`, and from the UCX 1.22 source:

| | Software GET (before) | Chunked (now) |
|---|---|---|
| velo frames | 4: the attach and the done, and their answers | 10: the attach, 3 pulls of 512 KiB and the done, and their answers |
| UCX messages for the payload | 1 GET request and about 129 replies of 8 KiB (`UCX_TCP_TX_SEG_SIZE`) | the 3 chunk answers, each sent as an Active Message |
| User-space copies of each payload byte, `.bytes()` | 3: the owner packs each reply, UCX unpacks it into the reader's arena buffer, and velo copies it out | 4 or 5: the owner copies the chunk out of its anchor, UCX packs it if it uses bcopy, UCX joins the fragments of the 512 KiB message (`ucp_am_copy_data_fragment`), the receiving transport copies it into a `Bytes`, and the reader copies it into the result |

The first read from a peer also gets an arena place that it cannot use, and
its done waits for the owner's answer, because it posted a GET.

**Workaround.** Use a lane with GET in hardware, such as InfiniBand or RoCE.
A TCP-only deployment that accepts the abort risk can set
`UCX_PROTO_EMULATION_ENABLE=y` on the pullers. Every puller must have the
emulation off for an owner to be safe.

**Not protected: a system UCX older than 1.22.** The vendored UCX 1.22.0,
which the `ucx` feature builds by default, refuses the software GET. A build
that links a system UCX through ucx-rs's `UCX_DIR` can use UCX 1.17 or later,
and UCX 1.20 accepts `PROTO_EMULATION_ENABLE=n` but still emulates a GET over
tcp. There the owner abort is still possible. Velo logs one WARN at transport
start that names the UCX version it found.

**Lifted by.** A UCX release that handles both abort sites. Then the
emulation can be turned back on. The test
`software_get_aborts_an_owner_whose_puller_vanishes` in
`lib/velo/src/transports/ucx/tests.rs` fails when that happens.

## A payload larger than the arena's free room moves through bounce buffers

**What happens.** `data_anchor` and a transparent send stage a payload on the
heap when the arena has no room for it. The owner counts `pool_exhausted`. A
peer reads the payload through the owner's bounce buffers, at the cost of a
`_rv_fill` round trip and a copy on the owner for each chunk. A reader whose
arena has no room reads through its own bounce buffers, with a copy of each
byte. A side that needs a bounce buffer and has none free, or has them off,
moves the payload by chunks and counts `pool_exhausted`.

**When.** The payload is larger than `arena_bytes` (64 MiB by default), or
larger than the room that live anchors and buffers leave in the arena.

**Why.** The arena does not grow. A pool that grew by arenas and unmapped
the empty ones could unmap an arena under a late GET. See
[Memory registration](../concepts/rendezvous.md#memory-registration).

**Workaround.** Raise `VeloBuilder::rdma_arena_bytes`, within
`registered_bytes_budget` and the memlock limit. Drop anchors, and release
references, as soon as their readers are done. When many such reads run at
once, raise `rdma_bounce_reserve_bytes` or `rdma_bounce_temporary_bytes`.

**Lifted by.** A registration of its own for a large object, deregistered
only when no reader can reach it.
