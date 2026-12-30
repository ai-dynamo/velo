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
(`RendezvousStager::with_threshold`, 256 KiB by default), less the message
envelope.

**Why.** Such an item leaves the producer as a handle. Its bytes stay staged
in the producer's rendezvous store until the consumer pulls them. `Sent` is
reported when the batch that carries the handle is admitted by the transport,
and the drain of `graceful_shutdown` counts requests in flight, not staged
payloads, so neither waits for the pull.

**Workaround.** Keep stream items under the eager budget, or wait for the
consumer's own acknowledgement before shutting down.

**Lifted by.** Not scheduled. The test
`sent_resolves_while_a_staged_item_is_still_held` in
`lib/velo/tests/streaming/retired.rs` pins the behaviour; a fix changes what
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

**When.** At the teardown step of `graceful_shutdown`, over the `quic`
transport.

**Why.** TCP and UDS keep writing admitted frames for the teardown grace.
QUIC keeps written data in user space until the peer acknowledges it, and its
close waits for that acknowledgement, but it does not first write what is
still queued.

**Workaround.** Use TCP or UDS where the tail of a stream must survive a
shutdown that follows `Sent`.

**Lifted by.** Not scheduled.

## A hand-built `AnchorManager` reports a per-stream `Sent` at enqueue

**What happens.** Over the per-stream TCP and gRPC transports of this crate,
`Sent` means that the stream's pump wrote the terminal (TCP) or that the
server took the whole stream (gRPC), but only when the `Velo` builder
installed the transport. An `AnchorManager` built by hand, with
`AnchorManagerBuilder` or `AnchorManager::new`, reports `Sent` as the
terminal enters the egress channel, while the pump still has to write it.
The same holds for a frame transport from outside velo.

**When.** A producer that builds its `AnchorManager` itself, whether or not
its node calls `stream_config` or `stream_bind_addr`, and a `FrameTransport`
implementation from another crate. The `Velo` builder installs the retiring
transports only for the per-stream transport it builds after one of those
two calls.

**Why.** `FrameTransport` is published in `velo-ext`, so the retirement does
not go through it. The `Velo` builder names the in-crate transports to the
anchor manager by key; nothing else can.

**Workaround.** Build the node with `Velo::builder()`.

**Lifted by.** [#142](https://github.com/ai-dynamo/velo/issues/142): a
defaulted method on `FrameTransport` at the next `velo-ext` release, which
also deletes the second map.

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

## A process that exits during UCX teardown can crash

**What happens.** The process segfaults, or aborts with "double free or
corruption", as it exits. The crash is in UCX's cleanup code, after the
application's own work is done.

**When.** The process uses the UCX transport, drops its `Velo` without
awaiting `Velo::shutdown`, and then exits. A client that did this crashed in
2 of 173 runs: the `throughput` example over UCX, with the client and the
server in two processes on one 20-core aarch64 host.

**Why.** When the last `Velo` handle drops, velo starts its teardown on a
background thread, `velo-teardown`. That thread stops velo's UCX progress
thread, which destroys its UCX worker. Nothing makes the process wait for
either thread. So when `main` returns, the exit handlers can free UCX state
that `ucp_worker_destroy` still uses. In the core dumps, the UCX progress
thread was in `ucp_worker_destroy` while the process ran its exit handlers.

**Workaround.** Await `Velo::shutdown` before the process exits. It returns
after the teardown thread has stopped the UCX progress thread. With that
change, the same client ran 150 times with no crash.

**Lifted by.** Not scheduled.

## The teardown grace covers only what is already queued

**What happens.** At teardown, a TCP or UDS writer keeps writing for the
transport's teardown grace (`teardown_flush_grace` on the builders, 1 s by
default), but only the frames already in its channel: at most
`channel_capacity` per connection. A frame that waits in the connection's admission gate when teardown starts is refused, and a send after teardown fails at once. A send that races the start of teardown can still be admitted and then fail; closing that needs a terminal state on the admission gate in `velo-ext`. Over the messenger mux, a refused batch retires its streams as `Discarded`.

**When.** The close step of `graceful_shutdown`.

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
receiver, or the receiver stops before it releases the payload, or its fetch
fails. Also a fetch that gives up against a sender from before the
`_rv_lease_ms` header.

**Why.** Only the receiver's `release` frees a transparently staged payload.
A time-to-live comes only from a call's `.timeout`, and a chunked lease gets a
deadline only when a fetch with a bound asks for one.

**Workaround.** Give large calls a `.timeout`. It gives their payloads a
time-to-live.

**Lifted by.** Not scheduled. A default time-to-live for transparently staged
payloads would lift it, but it would also fail a fetch that is slower than
that time.

## A task that holds its worker thread stalls velo's tasks

**What happens.** An application task wakes a parked velo task, then holds its tokio worker thread without yielding. The velo task can then not run until the thread is free. For a stream over the mux, no record and no heartbeat leaves on that peer's lane, from this stream or any other (with the default single lane, that is every mux stream to the peer). While the sender holds data credit, the consumer's watchdog then ends the stream with `Dropped` after three to four heartbeat intervals of silence, though the producer is alive. For a unary or typed call, later messages to that peer on the same connection wait for the hold. A handler that returns its response and then holds its thread delays that connection's writer the same way. A consumer that reads items and then holds its thread delays the node-wide credit sweep, so credit returns that wait for the sweep are late for every peer; a batch that arrives can still return credit on its own.

**When.** velo runs on the application's multi-thread runtime, which is the default, and the task blocks or computes without yielding right after it calls velo: `std::thread::sleep`, a blocking call, a long encode or decode.

**Why.** The call wakes the velo task (the peer's batcher, a connection's writer, the credit sweep) from the application's worker. tokio puts a task woken there in that worker's LIFO slot, unless it has turned the slot off for the rest of a tick after three LIFO polls in a row, and no other worker steals from the slot. tokio 1.51.0 made the slot stealable, and 1.51.2 and 1.52.2 reverted it for its cost; `disable_lifo_slot` needs `tokio_unstable`.

**Workaround.** Keep blocking work off the task that calls velo. Run it in `tokio::task::spawn_blocking`, or wrap it in `tokio::task::block_in_place`, which hands the worker's queued tasks, the LIFO slot included, to another worker before it blocks.

**Lifted by.** Not scheduled. Running velo's own tasks on a runtime the application cannot hold would lift it; what that costs per message is not measured. `lib/velo/tests/streaming/held_thread.rs` tests the workaround, and shows the stall in an ignored test (`--ignored`): no test setup can force the stall, because another wake can reach the velo task first.

## No rendezvous RDMA in velo 0.23

**What happens.** Every rendezvous transfer moves by chunks, on every lane.
`VeloBuilder::build` sets `RdmaRendezvousConfig::enabled` to `false`,
whatever the config says. An owner stages `register_data_pinned` data in
plain memory. A reader sends no RDMA offer, and it refuses a descriptor that
an owner sends anyway. An owner answers an offer from a velo 0.22 reader with
the chunked path. `velo_rendezvous_rdma_path_total`
counts `kill_switch` and `no_offer`, never `ok`.

**When.** Every velo 0.23 node with a UCX transport added by
`add_ucx_transport`.

**Why.** An RDMA read that outlives its lease can return another payload's
bytes as `Ok`. The owner's reaper can free a lease, and the pool can reuse
its memory, while the reader's GET still reads it. Off, a 0.23 node takes
no part in an RDMA read, as owner or as reader, whatever the other node
runs.

**Workaround.** None. The memory registration API (`register_owned`,
`register_external_memory`, `register_data_in_region`,
`alloc_pinned_writer`) still works. A slot in registered memory is read by
chunks.

**Lifted by.** velo 0.24. `no_config_turns_the_rdma_path_on` and
`an_rdma_offer_from_an_older_reader_is_answered_chunked` in
`lib/velo/tests/rendezvous_rdma.rs` test that the path stays off.
`a_reader_with_the_rdma_path_off_refuses_a_descriptor` in
`lib/velo/src/rendezvous/consumer.rs` tests the reader's refusal.

## No RDMA rendezvous over a TCP-only lane

This entry applies where the RDMA path is on, as in velo 0.22. In velo 0.23
no transfer tries a GET, and every transfer moves by chunks: see
[No rendezvous RDMA in velo 0.23](#no-rendezvous-rdma-in-velo-023).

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
emulation off for an owner to be safe. In velo 0.23 neither one turns the
RDMA path on.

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

## A read over UCX waits forever for a chunk larger than `eager_max`

**What happens.** A chunked read never finishes. The owner answers a pull
with a chunk that UCX refuses to send, and the owner only logs the refusal.
The reader waits for that reply with no time limit. The receiver of a
transparently staged message reads it the same way.

**When.** The owner runs velo 0.22 or older, and the pair's `eager_max` (the
smaller of the two nodes' values) is below 512 KiB plus the reply header. A
velo 0.23 owner sizes each chunk to fit one reply. It refuses an acquire when
`eager_max` leaves less than 160 bytes after the reply header.

A velo 0.23 reader also meets this on a pinned slot. With RDMA hardware, two
nodes on velo 0.22 or older can read a pinned slot by an RDMA GET, which sends
no chunks. A velo 0.23 reader never asks for a GET, so it reads that slot by
chunks.

**Why.** An owner on velo 0.22 or older always sends 512 KiB chunks, and it
only logs a reply that UCX refused. Over NATS, a `max_payload` below 512 KiB
plus the headers has the same effect.

**Workaround.** Keep `eager_max` at its 1 MiB default on every node while a
node on velo 0.22 or older can send large messages or register data. The
pair's limit is the smaller of the two values, so one node with a lower value
is enough to cause this.

**Lifted by.** Velo 0.23 on the owner, for an `eager_max` that leaves 160
bytes after the reply header. `a_chunked_read_fits_a_small_eager_limit` and
`a_staged_message_fits_a_small_eager_limit` in
`lib/velo/tests/rendezvous_rdma.rs` read 1 MiB over UCX with `eager_max` at
256 KiB. Smaller limits are not scheduled.

## A reply larger than one frame is not sent

**What happens.** A unary or typed-unary call whose reply is larger than its
transport carries in one frame fails. The handler's node does not send the
reply. It sends a short error in its place, and the call fails with
`Reply not sent: a reply of <n> bytes is over the <limit>-byte frame limit of
transport <key>`. A handler that fails with an error text that large fails
the call the same way, on a sync call too. Over gRPC, the reply is lost
instead, and the call waits for ever or until its `.timeout`.

**When.** The reply's header and payload are larger than the frame limit of
the transport that carries the reply. Over UCX the limit is `eager_max`: the
smaller of the two nodes' values, 1 MiB by default. Over TCP, UDS and QUIC it
is 16 MiB. Over NATS it is the server's `max_payload`, less the NATS header.
Over gRPC it is tonic's default decode limit, which velo does not set. ZMQ
reports no limit.
Measured with the echo of `examples/examples/throughput.rs`: a 17 MB reply
over TCP, UDS and QUIC, and a 1 MiB reply over UCX, failed their calls within
a second. Callers on velo 0.22.1 and 0.21.0 got the same error over TCP and
UCX. A reply that filled the limit exactly arrived over TCP and UCX, and one
byte more failed. Over gRPC a 3 MB reply arrived, and a 5 MB reply was lost.
NATS and ZMQ were not measured.

**Why.** A reply always travels in one frame. Only a request or a message
over 256 KiB is staged and fetched by its receiver. The gRPC and ZMQ
transports report no frame limit, so the handler's node cannot check a reply
against one. UCX also limits the header alone (`max_am_header`), and the check
does not cover that: a reply that echoes request headers over that limit is
lost, and the caller waits. A handler on velo 0.22 or older sends no error in place of a
reply that its transport refused, and its caller waits.

**Workaround.** Keep each reply under the limits above. For example, send
large results to the caller as a message, which is staged when it is over
256 KiB. Over UCX, a larger `eager_max` (at most 16 MiB) raises the limit.
Over gRPC or ZMQ, or with a handler on velo 0.22 or older, set `.timeout` on
a call whose reply can be large.

**Lifted by.** Not scheduled. The tests in `lib/velo/tests/reply_limit.rs`
check the error reply over a transport that reports a 64 KiB limit.
