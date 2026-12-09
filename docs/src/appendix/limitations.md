# Known limitations

What velo does not do yet, stated so that nobody has to find out from a
test. Each section says what happens, when, why, what to do about it, and
what would lift it. The pages of the book that touch a limitation say it in
one line and link here, so the two do not drift.

## `Sent` while a staged item is still held

**What happens.** `StreamSender::retired()` resolves `Retirement::Sent` while
the producer's node still holds an item of the stream. A graceful shutdown
right after `Sent` can cut that item, and the consumer reads a broken stream
instead of it.

**When.** Over the messenger mux, for an item larger than the eager budget:
the smaller of the transport's frame limit and the stager's threshold
(`Velo::staging_threshold()`, 256 KiB), less the message
envelope.

**Why.** Such an item leaves the producer as a handle. Its bytes stay staged
in the producer's rendezvous store until the consumer pulls them. `Sent` is
reported when the batch that carries the handle is admitted by the transport,
and the drain of `Velo::shutdown` counts requests in flight, not staged
payloads, so neither waits for the pull.

**Workaround.** Keep stream items under the eager budget, or wait for the
consumer's own acknowledgement before shutting down.

**Lifted by.** Not scheduled. The test
`sent_resolves_while_a_staged_item_is_still_held` in
`lib/velo/tests/streaming/retired.rs` pins the behaviour; a fix changes what
that test asserts.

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

## A staged payload without a deadline can stay staged

**What happens.** The sender keeps a staged payload until the sender shuts
down when nobody fetches and releases it, and nothing gives it a deadline.

**When.** The message of a send without a `.timeout` never reaches a
receiver (including a send whose `SendOutcome::Pending` admission later
fails), or the receiver stops before it releases the payload. Also a fetch
that gives up against a sender from before the `_rv_lease_ms` header, an
`_rv_acquire` reply that the transport reports as failed after it took the
frame, a consumer whose `get` is cancelled after it sent `_rv_acquire` and
before the answer arrived, or an RDMA backend GET with no timeout of its own
(which keeps renewing its lease while the GET task runs).

**Why.** Only the receiver's `release` frees a transparently staged payload.
A time-to-live comes only from a call's `.timeout`, and a chunked lease gets a
deadline only when a fetch with a bound asks for one.

**Workaround.** Give large calls a `.timeout`. It gives their payloads a
time-to-live. A fire-and-forget send has no response to time out, so a
timeout on it gives its payload no time-to-live. Send a large payload that
must not stay staged as a call with a `.timeout`.

**Lifted by.** Not scheduled. A default time-to-live for transparently staged
payloads would lift it, but it would also fail a fetch that is slower than
that time.

## A reply that its transport refuses is not answered

**What happens.** A responder's transport refuses a reply frame at the responder and tells only the send's error handler, which logs it. Nothing reaches the caller. A call without a `.timeout` then waits for ever. When the reply was the answer to an `_rv_acquire`, the lease it granted also stays, as in [A staged payload without a deadline can stay staged](#a-staged-payload-without-a-deadline-can-stay-staged): a transport error does not show whether the reply reached the consumer.

**When.** In three cases. The transport reports no frame limit (`Transport::max_message_size` returns `None`) and then refuses a frame for its size: gRPC and ZMQ report none. Or the transport's limit falls after the responder checked the reply against it: NATS reads a new limit from the server when it reconnects, and UCX takes a peer's limit from the peer's newest registration. Or the transport has a second limit that it does not report: UCX also caps the header alone (`max_am_header`, about 8 KiB), and a reply echoes its request's headers in its header.

**Why.** The responder checks each reply against the limit that the transport reports, just before the send ([Replies follow the request](../concepts/transports.md#replies-follow-the-request)). The check and the send are two calls. A refusal after the check comes back as text through the error handler, which cannot tell a size refusal from a lost connection, and holds nothing to answer the caller with.

**Workaround.** Give calls a `.timeout`. Keep replies under the smallest frame limit of the transports that carry them.

**Lifted by.** Not scheduled. A typed size refusal from the transport to the runtime would lift all three cases: the runtime could then send the short error reply that it sends today for a reply over a reported limit.

## A send's failure report: cases the route guard rules leave out

**What happens.** A send keeps its peer's route guard across the transport's
`send_message`. Its failure reports wait until the guard drops, each runs
once, and no caller value drops under the guard (rule 3 in
[Coding gotchas](../development/coding-gotchas.md#3-hold-no-lock-map-entry-or-guard-across-a-call-out)).
These cases are left out:

- **Tracing.** With `distributed-tracing`, the send enters its span under the
  guard, so a `tracing` subscriber runs there. A subscriber that sends
  through velo is outside the `tracing` layer contract. Not tested.
- **The peer-table observer.** It runs under the route entry, so it must not
  block or call back into the runtime.
- **A transport that calls the runtime itself** from `send_message`,
  `max_message_size` or `lanes`, instead of reporting through the handler it
  was given. The `Transport` docs forbid it.
- **A frame that a transport frees inside a later send without a report.**
  Its header, payload and handler drop under that send's route guard. A drop
  that registers that peer waits for the guard that its own thread holds.
  TCP, UDS, gRPC, QUIC and UCX can do this when a send drops a dead
  connection. They report the frames that wait in its admission gate. The
  connection's task fails the frames already in its channel, outside the
  send. When that task ended without doing so, because its runtime shut
  down or it panicked, the send frees those frames without a report. velo
  builds no payload that runs caller code when it drops: `Bytes::from_owner`
  is used only in tests. The `Transport` docs require a report, and
  `an_earlier_frame_the_transport_reports_in_a_later_send_drops_outside_the_route`
  shows that a report is enough. A transport could keep such a connection
  until `shutdown` or `unregister` frees it. None does: that changes five
  transports for a state that only a dead runtime or a panic leaves.
- **Several handlers that panic in one send.** Every report still runs. The
  first panic propagates after the last report. Each later panic is logged at
  `error` and dropped, because only one panic can propagate. A handler whose
  drop panics counts as a handler that panics.
- **A frame whose drop panics while its handler unwinds.** A handler owns the
  header and payload that it is given. When the handler panics, and one of
  them panics as it drops during that unwind, Rust aborts the process. The
  hold keeps only the handler itself out of that unwind, and only for a
  report that it holds. A report that a transport makes outside a send is
  not held, and runs in the transport's own frame.
- **`panic = "abort"` builds.** A panic ends the process, so the panic cases
  do not arise.
- **Three or more reports in one send.** Two reports wait on the stack, and
  the rest go to a `Vec`. It allocates when the third report arrives, and
  grows the way a `Vec` does after that. TCP can report that many when it
  fails the frames that wait in a dead connection's admission gate. That
  path already allocates an error string for each report.
- **Checked by reading, not by a test.** The other places that take a route
  guard read the route's fields or call `Transport::key` only. A route that a
  registration replaces or an unregister removes holds only transports that
  the backend keeps alive, so its drop runs no caller code. Installing the
  observer walks the peer records, not the routes.

**Why.** A send must hold the guard across `send_message`: a registration
that changes the route waits for every send that read the old one. The rules
make that guard safe for the paths a send takes. Each case above is either
outside a contract or costs more to cover than it is worth.

**Lifted by.** Not scheduled.

## A task that holds its worker thread stalls velo's tasks

**What happens.** An application task wakes a parked velo task, then holds its tokio worker thread without yielding. The velo task can then not run until the thread is free. For a stream over the mux, no record and no heartbeat leaves on that peer's lane, from this stream or any other (with the default single lane, that is every mux stream to the peer). While the sender holds data credit, the consumer's watchdog then ends the stream with `Dropped` after three to four heartbeat intervals of silence, though the producer is alive. For a unary or typed call, later messages to that peer on the same connection wait for the hold. A handler that returns its response and then holds its thread delays that connection's writer the same way. A consumer that reads items and then holds its thread delays the node-wide credit sweep, so credit returns that wait for the sweep are late for every peer; a batch that arrives can still return credit on its own.

**When.** velo runs on the application's multi-thread runtime, which is the default, and the task blocks or computes without yielding right after it calls velo: `std::thread::sleep`, a blocking call, a long encode or decode.

**Why.** The call wakes the velo task (the peer's batcher, a connection's writer, the credit sweep) from the application's worker. tokio puts a task woken there in that worker's LIFO slot, unless it has turned the slot off for the rest of a tick after three LIFO polls in a row, and no other worker steals from the slot. tokio 1.51.0 made the slot stealable, and 1.51.2 and 1.52.2 reverted it for its cost; `disable_lifo_slot` needs `tokio_unstable`.

**Workaround.** Keep blocking work off the task that calls velo. Run it in `tokio::task::spawn_blocking`, or wrap it in `tokio::task::block_in_place`, which hands the worker's queued tasks, the LIFO slot included, to another worker before it blocks.

**Lifted by.** Not scheduled. Running velo's own tasks on a runtime the application cannot hold would lift it; what that costs per message is not measured. `lib/velo/tests/streaming/held_thread.rs` tests the workaround, and shows the stall in an ignored test (`--ignored`): no test setup can force the stall, because another wake can reach the velo task first.

## Re-registering an instance ID keeps its connections and its capabilities

**What happens.** Re-registering an existing `InstanceId` with a new endpoint updates the transport's peer map, but already-open TCP, UDS, QUIC, and gRPC connections keep their original endpoint, and ZMQ and UCX dial lazily on first use. A ZMQ socket that a send has opened keeps its endpoint as well. ZMQ replaces it only after a send on it fails, or when the peer is unregistered. The reverse happens on UCX: its worker looks the endpoint up when it takes a frame from its queue, so a frame queued before the new record arrived goes to the new record's endpoint. The node also keeps the `velo.routed-fetch/1` capability that an earlier record listed when the new record does not list it. So it still stages a named send over the threshold for that `InstanceId`.

**When.** One `InstanceId` is registered with the records of two processes. For the capability, the second is a velo release before routed-fetch support. Normal operation assigns a fresh `InstanceId` to every process, and the capabilities of a process are fixed in its build.

**Why.** In-tree transports bind an endpoint when opening a connection rather than closing live connections during `Transport::register`. A record without capabilities is what `PeerInfo::new` makes, and a caller can register one after the complete record. If it removed the capability, each named send over the threshold to that peer would fail with `WouldStage`. As a backstop, an older receiver cannot parse `<handle>@<key>` in `_rv`, so it fetches nothing and answers a unary or ack/nack call with a resolve error.

**Workaround.** Unregister the `InstanceId` before you register it for another process. `unregister_peer` closes the peer's connections, and the next registration starts from its own record.

**Lifted by.** Not scheduled. Moving live connections requires changing the `Transport` contract so every transport closes them when a peer's endpoint changes.

## An older app cannot read a peer record with capabilities in compact MessagePack

**What happens.** An application built on `velo-ext` before 0.6.0 fails to decode a `PeerInfo` that carries capabilities when it arrives in compact MessagePack array form (`rmp_serde::to_vec`), reporting `LengthMismatch(2)` or `array had incorrect length, expected 2`.

**When.** An application sends a `PeerInfo` with non-empty `capabilities` as a typed item over a queue or stream (both use compact MessagePack) to a consumer built on an older `velo-ext`. Velo's own discovery paths (`NatsPeerDiscovery`, `_hello`, filesystem discovery, and `velo-hub`) write JSON or MessagePack map form (`rmp_serde::to_vec_named`), which older readers accept.

**Why.** Compact MessagePack encodes struct fields positionally; adding `capabilities` turns a non-empty record into a 3-element array while the older schema expects 2. This break is accepted in `velo-ext` 0.6.0 / `velo` 0.23.0.

**Workaround.** Upgrade both ends together, or encode `PeerInfo` in JSON or MessagePack map form (`rmp_serde::to_vec_named`).

## No RDMA rendezvous over a TCP-only lane

**What happens.** A rendezvous transfer to a peer that UCX reaches only over
TCP moves over the chunked path, not by RDMA GET. The first transfer to the
peer tries a GET. UCX refuses it and logs `No zero-copy protocol found for
get into host from host` at ERROR level, and the consumer falls back
(`get_failed`). Later transfers to the same peer do not offer RDMA
(`no_native_get`).

**When.** UCX has no native GET to the peer: `UCX_TLS=tcp`, or two processes
on one host with no RC lane, because shared-memory lanes are not eligible
under velo's peer error handling.

**Why.** Over TCP, UCX can only emulate a GET in software, and in UCX 1.22
the emulation can abort the owner's process when the puller goes away
during the reply. A crashed puller is enough. Velo therefore turns the
emulation off. See
[Software RMA is off](../development/rdma-design.md#software-rma-is-off).

**What it costs.** Counted for one transfer of 1 MiB + 7 B by
`the_cost_of_a_transfer_over_a_tcp_only_lane` in
`lib/velo/tests/rendezvous_rdma.rs`, and from the UCX 1.22 source:

| | Software GET (before) | Chunked (now) |
|---|---|---|
| velo frames | 2: acquire and its answer | 8: acquire and its answer, then 3 pulls of 512 KiB and their answers |
| UCX messages for the payload | 1 GET request and about 129 replies of 8 KiB (`UCX_TCP_TX_SEG_SIZE`) | the 3 chunk answers, each sent as an Active Message |
| User-space copies of each payload byte, `get` | 3: the owner packs each reply, UCX unpacks it into the consumer's pooled buffer, and velo copies it out | 4 or 5: the owner copies the chunk out of its pinned slot, UCX packs it if it uses bcopy, UCX joins the fragments of the 512 KiB message (`ucp_am_copy_data_fragment`), the receiving transport copies it into a `Bytes`, and the consumer copies it into the result |

The first transfer to a peer also pays one acquire with a descriptor that is
not used, and one detach.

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
