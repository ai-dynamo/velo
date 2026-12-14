# Batched streaming

The messenger mux packs records for streams to the same peer on the same route and lane into `_stream_batch` active messages. Its transport key is `messenger-mux-v2`. The mux is on by default and is negotiated per attach. Senders do not change: `StreamSender::send` stages a record, and the layer below it decides when to write.

This chapter describes how the mux works. The [Tune batched streaming](../guides/tune-batched-streaming.md) guide tells you how to configure it. The [Batched streaming design](../development/batched-streaming-design.md) chapter records why it works this way and which alternatives were rejected.

## Choose a stream's transport

A single-producer stream uses each node's primary transport by default. To require one transport, resolve it on the consumer and set it on the anchor.

```rust,ignore
use velo::streaming::AnchorConfig;

let anchor = consumer.create_anchor_with_config::<u32>(AnchorConfig {
    route: Some(consumer.transport_route("quic")?),
    ..Default::default()
});
let handle = anchor.handle();
let ticket = consumer.prebind_anchor(handle).expect("a fresh mux anchor");
// Carry the handle and ticket to the producer in the application request.
let sender = producer.open_anchor_stream::<u32>(handle, ticket).await?;
```

The handle stays 128 bits. A ticket carries the transport name, so the two nodes can install their transports in different orders. With just the handle, call `producer.attach_anchor(handle)` as usual. The attach request and reply use the ordinary messenger path because the producer learns the route from the reply. The same rule applies when attach takes up an unused ticket.

The mux sends the open, data, heartbeats, credit, close, cancel and stop on the required transport. A staged item is [fetched over that transport](rendezvous.md#which-transport-carries-the-chunks). If the producer lacks the transport or the peer does not serve it, the open fails with `AttachError::TransportChoice` before the first batch. A producer whose peer lacks routed fetch can still send small items. A large item returns `SendError::TransportChoice` with a boxed `TransportChoiceError::WouldStage` and leaves the stream open.

Both nodes need the mux and the named transport. A route from another node cannot be used to bind an anchor. A named stream cannot fall back to another transport. [Rendezvous cleanup](rendezvous.md#which-transport-carries-the-chunks) retains its own rules for payload-free messages when a route goes away. Same-worker attaches still use a local channel. Many-producer anchors keep their existing routing.

## Why one connection per stream does not scale

Without the mux, a velo stream owns a connection. The consumer creates a `StreamAnchor`, the producer attaches to its `StreamAnchorHandle`, and `FrameTransport::connect` returns a channel over a dedicated TCP connection. This design is correct for a few long-lived bulk streams. Each stream gets its own socket, its own kernel buffers and its own failure domain.

LLM serving has a different shape. A decode engine holds X requests in flight and emits one token per request on each forward pass. The X anchors belong to a small set of Y frontends. In a typical disaggregated deployment X is 256 to 1,024 and Y is 4 to 16. Each forward pass therefore makes X writes and X TCP segments, where Y writes carry the same payload.

Each remote stream on the per-stream path costs the following:

| Resource | Cost per stream |
|---|---|
| Sockets | 1 socket, 2 file descriptors (one per side) |
| Socket buffers | 1 MiB send and 1 MiB receive requested at each end (Linux doubles the request) |
| Channel slots | 4,096 on the connect side, 4,096 on the bind side |
| Tokio tasks | 4: heartbeat, egress pump, accept pump, reader pump |
| Setup latency | 1 active-message round trip plus 1 TCP dial round trip |

Per token, the stream pays one `rmp_serde` allocation, one channel hop, one `encode_frame` and, because `TCP_NODELAY` is set, one syscall and one TCP segment.

This cost is a ceiling, not a slope. Each remote stream holds one socket, with one file descriptor in each of the two processes. Across both ends, 1,024 concurrent remote streams need 2,048 descriptors, about 4 GiB of requested socket buffer and about 4,096 tasks. Each process holds one descriptor per stream. At the default `ulimit -n` of 1,024, a process stops below 1,024 concurrent remote streams, less the descriptors that it uses for other things.

The rate of new streams is a limit too. On a cluster (2026-09-23, two Grace nodes on 200G Ethernet, 512 mock workers in 8 processes, concurrency 8,192), a response plane that opened about 2,500 streams per second on the per-stream path failed 80% to 92% of its requests. The workers could not get a local port (`Cannot assign requested address`). The mux carried the same load with no errors. For this reason the mux is the default.

### Per-stream coalescing cannot reach the forward-pass shape

The per-stream egress pump packs every frame already queued on its stream into one write. The test `lib/velo/tests/streaming/tcp_batching.rs` measures this on TCP loopback. The ratio is `velo_streaming_frames_written_total` divided by `velo_streaming_egress_flushes_total`.

| Workload | Frames | Egress flushes | Ratio |
|---|---|---|---|
| One stream, 20,000 frames back to back | 20,001 | 21 | 952 : 1 |
| 32 streams, 1 frame per stream per pass | 3,232 | 3,232 | 1.00 : 1 |

A forward pass puts one frame on each of X different streams. Each pump wakes with exactly one frame, so per-stream coalescing does nothing. The frames are on the wrong axis. Only bucketing by destination worker reaches them. The test `forward_pass_shape_does_not_coalesce_per_stream` asserts this limitation, so it fails if per-stream coalescing is ever mistaken for a solution.

## Design overview

The mux has four mechanisms:

1. **Multiplexing.** Each stream gets a slot on its chosen Messenger route and lane. Streaming owns no sockets.
2. **Batching.** Many records go into one active message and one `write_all`.
3. **Flow control.** Per-slot credit keeps one slow consumer from stalling the shared ordering lane of its peer.
4. **Flush policy.** A policy decides when the batcher writes.

The upper 64 bits of `StreamAnchorHandle` identify the destination worker. The producer combines that `WorkerId` with the route and lane from the ticket or attach reply to find the batcher.

```mermaid
flowchart LR
    subgraph Producer node
        S1[StreamSender] --> I1[slot inlet C+1]
        S2[StreamSender] --> I2[slot inlet C+1]
        I1 --> B[PeerBatcher per peer, route and lane]
        I2 --> B
    end
    B -->|_stream_batch active message| M[Messenger transport]
    subgraph Consumer node
        M --> L[ordered lane for this sender]
        L --> H[ingress handle_batch]
        H --> Q1[slot buffer C+1]
        H --> Q2[slot buffer C+1]
        Q1 -->|read directly| C1[StreamAnchor]
        Q2 -->|read directly| C2[StreamAnchor]
        H -.->|CreditUpdate replies| RB[PeerBatcher back to producer]
    end
```

## Protocol

### Riding the Messenger

`MessengerMuxTransport` implements the streaming `FrameTransport` contract. It has no dial, no listener, no acceptor and no connection manager. The sender's identity arrives in the active-message envelope, so credit has a return route without a handshake.

Egress is one `PeerBatcher` per remote instance, route and [lane](#lanes). The batcher is created on the first send to that peer on that lane, and evicted when it is idle with no live slots. A node that talks to Y peers on one route and lane holds Y batchers, whatever its stream count. The per-stream design is O(X) in tasks and sockets. With the mux, sockets and batchers are O(Y). Each stream still has its own stream watchdog on the consumer, so consumer tasks stay O(X). On the producer, one task per `AnchorManager` sends the heartbeats of all streams. The watchdog wakes once per heartbeat window, not once per record.

The cost of this design is that streaming no longer owns its wire. It shares queues, framing and backpressure with control traffic. Stream order is no longer a TCP guarantee. It is a protocol obligation, and every record carries a per-slot sequence number for this reason.

### Frame envelope

A batch is the payload of one `_stream_batch` active message. The Messenger frames the active message, so the batch carries only its own header:

```text
_stream_batch payload:
  [16 B batch header][record_count x record]

batch header:
  [u8 mux_version = 2][u8 flags][u16 record_count][u64 peer_epoch][u32 batch_seq]

record:
  [u8 record_type][u32 slot][u32 frame_seq][u32 len][len bytes body]

record_type: 0 = Data, 1 = OpenSlot, 2 = CloseSlot, 3 = CreditUpdate, 4 = SlotHeartbeat, 5 = LifecycleSlot
```

Every multi-byte field is big-endian, in the header and in each record. The low four bits of `flags` carry the [lane](#lanes) of the batch. Bit 4 marks a named route. For a named route the receiver sends replies on the transport that delivered the batch. Otherwise it uses its own primary. Transport indices are local and never cross the wire. Bits 5 to 7 stay zero. An ordinary lane-0 batch still writes zero.

The sender bumps `peer_epoch` each time it re-establishes its view of the peer. `batch_seq` advances within an epoch and is compared modulo 2^32. Together they let ingress discard a stale epoch's batches by header inspection, and they meter gaps. `frame_seq` is per slot and is the authority on stream order.

Each record header is 13 bytes. On a 40-byte token that is about 33% overhead, against 9 bytes on a dedicated connection. The two sequence numbers pay for ordering that a private TCP connection gave for free.

Record bodies:

- **`Data`** carries the `rmp_serde`-encoded `StreamFrame` bytes, identical to the per-stream path. `is_terminal_sentinel()` works unchanged on a record body, so terminal detection has one code path.
- **`OpenSlot`** carries `[u64 anchor_id][u64 session_id]`. This is the 16-byte attach handshake, moved into a record. The anchor id is random, so a peer cannot guess the pair. See [Streaming](streaming.md).
- **`CloseSlot`** carries `[u8 reason]`: `0` terminal sent, `1` peer gone, `2` unknown slot, `3` protocol error.
- **`CreditUpdate`** carries `[u32 delta]` from receiver to sender.
- **`LifecycleSlot`** carries the 64-bit session identity from `OpenSlot` and a one-byte action (0 = stop, 1 = cancel). Stop leaves the slot open for remaining output. Cancel takes precedence for the same session. Both the queued signal and the live producer check session identity, so a delayed signal cannot target a reused slot even if its compact generation has wrapped. Early stop is retained by the pre-bind until `OpenSlot` claims it.
- **`SlotHeartbeat`** has no body. The decoder accepts it, but no sender emits it. See [Heartbeats](#heartbeats).

`CloseSlot` travels in both directions and has no direction bit. The reason carries the direction. `TerminalSent` and `PeerGone` travel from slot owner to receiver. `UnknownSlot` and `ProtocolError` travel from receiver to slot owner. Both sides can hold a slot at the same dense index, and the reason tells them apart.

### Lanes

A lane is one ordered channel of batches from a sender to a peer. Order holds within one peer, route and lane. Each slot stays on one lane for its whole life, so the order of each stream holds.

The mux keeps up to 16 lanes per route to a peer. Mux lane k rides transport lane k. The lane count comes from `Transport::lanes(peer)`, capped at 16. A QUIC or TCP transport built with `lanes(8)` gives 8 mux lanes. The default of one lane is the behavior from before lanes.

Each lane has its own batch handler, ordered per sender. Lane 0 keeps the name `_stream_batch`, so a peer from before lanes sends and receives on it. Lanes 1 to 15 use `_stream_batch.1` to `_stream_batch.15`. Every node registers all 16 handlers when it is built. At that time the lane counts of its peers are not known, and they can be different for each peer and each transport.

The sender keeps a batcher and the receiver keeps an epoch, `batch_seq` and slot table per (peer, route, lane). Naming the primary explicitly creates a separate batcher because the peer's primary can change. Slot ids are unique only within one batcher, so a table shared by two lanes would let one lane retire the slots of the other. Replies (credit, closes, stops) go back on the lane that the batch arrived on.

The receiver of a stream names its lane, in the attach response or in the `StreamOpenTicket`. The sender uses that lane modulo the lanes its own transport keeps to the receiver. A sender with one lane always uses lane 0. Any lane is correct for any stream, because every node takes batches on every lane. Only the spread changes.

The receiver chooses the lane once, when it binds the slot:

- **With a key.** `Velo::attach_anchor_keyed(handle, key)`, `Velo::attach_mpsc_anchor_keyed(handle, key)` and `Velo::prebind_anchor_keyed(handle, key)` take a `u64` key. The receiver puts the stream on lane `hash(key) % lanes`. The hash is splitmix64, fixed in the code, so one key gives one lane index in every build, on every receiver with the same lane count. The key is a placement hint, not an ordering guarantee. Streams with one key on the same route to one receiver share a lane, but the mux never orders the records of one stream against the records of another.
- **Without a key, on attach.** `attach_anchor` and `attach_mpsc_anchor` put the stream on the lane with the least load from that sender. The load of a lane is its live slots plus the binds that the receiver answered and no `OpenSlot` has claimed yet. The unclaimed binds count because an `OpenSlot` arrives only with the first batch of the sender. Without them, attaches answered at the same time all go to lane 0.
- **Without a key, on pre-bind.** `prebind_anchor` does not know the sender. It puts the stream on the lane with the least load on this node. The load of a lane is its live slots from every peer, plus the pre-binds on it that are not yet claimed, released or expired. The live slots count because a frontend's tickets are claimed within milliseconds and the streams then live for seconds. If only unclaimed pre-binds counted, almost every choice would see all lanes empty, and almost every stream would go to lane 0.

Ties go to the lowest lane. `lanes` is the mux lane count of the transport to the sender. A pre-bind uses the named transport's lane count when given a route. Otherwise it uses the most lanes that any installed transport keeps. Each named route and the default route count their own load. A busy one-lane TCP route therefore leaves both lanes of a two-lane QUIC route available. Every transport in velo returns the same lane count for all peers.

A stream counts on the lane that the receiver chose, from the bind until its slot closes. That is not always the lane that its batches arrive on. A sender with fewer lanes sends lane k on lane k modulo its own count. If the load counted on the arrival lane, the lanes above the count of the sender would never get load, and every unkeyed stream would go to the first of them.

A receiver whose transport keeps one lane names lane 0 for every stream, with a key or without one. A default deployment therefore sends the same bytes as before lanes.

The new fields are last in each message, default to zero when absent, and are not sent when zero. A lane-0 ticket or attach message is therefore the same bytes as before lanes, in JSON and in MessagePack. A ticket that names another lane has one more field, which a worker from before lanes refuses under positional MessagePack. Upgrade the workers before the node that mints the tickets.

The batch header repeats the lane. Ingress drops a batch whose header lane is not the lane of its handler, and counts its records as `lane_mismatch` in `velo_streaming_mux_records_dropped_total`. The slot ids of such a batch belong to another batcher, so applying them could feed or retire the wrong streams.

Across two nodes over QUIC, 64 streams of 16 KiB items moved about 750 MiB/s on 1 lane and 5,300 MiB/s on 8 lanes. The setup and the full table are in [QUIC performance](../operations/quic-performance.md#streams-over-lanes).

Each (peer, route, lane) table takes the whole range of 65,536 slot indices. The sender picks the lane that a stream rides, so one table can hold every stream of a peer: a sender with one lane puts all its streams on lane 0. All the tables of one peer share one byte budget, `peer_byte_budget`. The bound for each peer is therefore the same at any lane count on either side, and it does not depend on when each table was made.

### The batch size cap

The mux uses the smaller of two limits.

- `MuxConfig::max_batch_bytes`, 60 KiB by default.
- The effective eager budget of the batcher's transport. This is the smaller of `Transport::max_message_size(target)` (where the transport reports one) and the rendezvous staging threshold, less the envelope overhead. It is the largest payload the Messenger carries inline to that peer.

The cap keeps a packed batch eager. An individual record above the cap goes in a batch of its own. Above the staging threshold it takes the rendezvous path while other slots continue in eager batches. An inline record that exceeds the transport's frame limit fails admission. [Ordering](#ordering-is-per-slot) describes how the slot stays in order.

### Slots

```text
SlotId = (u24 index, u8 generation), packed into a u32, scoped by the sender's peer epoch

  bits 31..8 : index        bits 7..0 : generation
```

The index sits in the high bits so that the raw `u32` sorts by index. A dense index makes demux a `Vec` lookup instead of a hash. A 60 KiB batch holds about 1,100 records, so this lookup is on the hot path.

The generation is a correctness requirement. Without it, a stale record for a reused index goes to the stream that now holds that index. Request A's tokens then appear in request B's response, silently. Ingress drops a record whose generation does not match the current occupant and meters it in `velo_streaming_mux_generation_mismatch_total`.

The epoch scopes the whole table above the generation. Ingress discards batches from an old epoch as a whole, so a `u8` generation is enough for records.

Replies have no such scope. A `CreditUpdate` or `CloseSlot` names the receiver's own slot by id alone, with no epoch. So a generation also outlives the sender. Every batcher for one (peer, route, lane) takes generations from one shared table, and a slot takes its generation when it opens. Without the table, a batcher that the sweep evicted and the next stream recreated starts again at generation 0. A late grant for the old stream then gives the new stream credit that the peer never gave. When the new stream spends it, the peer ends that stream with `ProtocolError` and counts it in `velo_streaming_mux_credit_overspend_total`.

### Ordering is per slot

The mux registers each lane's batch handler (`_stream_batch`, `_stream_batch.1`, ...) with ordered per-sender dispatch. One task handles the batches from one peer on one lane, in arrival order. The general reordering problem does not arise, and no reorder window is necessary.

One exception exists. A rendezvous payload resolves in a detached task before dispatch, so an oversized record is not ordered against the eager batches around it. Two mechanisms bound this:

1. **The egress fence.** A slot has at most one fenced singleton outstanding. While the fence is up, the batcher withholds the later records of that slot until the staged send is admitted. This includes the slot's `CloseSlot`, because a close must not overtake the record in front of it. Only the resolution of that singleton lifts its own fence. A rendezvous record always fences its slot, even when the transport admits it synchronously, because the receiver resolves it outside the ordered lane.
2. **The ingress hold.** Ingress keeps a record that arrives ahead of its `frame_seq` in a per-slot hold, and applies it when the gap closes. Credit admission and the slot and peer byte budgets bound the hold. A record past the slot's credit closes that slot with `ProtocolError` and meters `velo_streaming_mux_credit_overspend_total`, wherever it arrives. A hold past a byte budget closes the slot the same way and meters `velo_streaming_mux_hold_overflow_total`. The consumer sees `Dropped`. Other slots and the lane continue.

The fence lifts when the rendezvous send is admitted, not when the receiver has the record. The slot's terminal and `CloseSlot` then go in an eager batch, and the sender frees the slot index. Its free list is last in, first out, so the next stream it opens on that lane takes that index at once. That `OpenSlot` can reach ingress while the old slot still waits for its rendezvous record, with its terminal in the hold and its close deferred behind it. Ingress has the close, so the sender is done with the old slot. Ingress moves it aside, kept by its full slot id, and opens the new slot at the index. The old slot then ends as it would have in the table.

An `OpenSlot` over a slot whose close has not arrived is still a protocol error. Ingress rejects the new slot with `ProtocolError`, leaves the old one alone, and counts `slot_collision` in `velo_streaming_mux_records_dropped_total`. One legitimate case stays a collision: a terminal larger than the eager limit (a `TransportError` with a very large message) goes through rendezvous together with its `CloseSlot`, so ingress has no close to see.

The generation in a slot id has 8 bits. After 256 streams on one index, the sender can open a slot with the id of an old slot that still waits aside. A record names its slot by id alone, so ingress cannot tell the records of the two streams apart. It rejects the new slot as a collision and fails the old one, so that neither stream gets the other's records.

Two other designs were rejected. The sender could keep an index until the receiver acknowledges the close, but that adds a record to every stream. The lane could wait for each rendezvous record before it handles later batches, but then every stream from the peer on that lane waits behind one large transfer.

### A record refused for its size

A receiver built with `VeloBuilder::staged_payload_max` refuses a staged batch that states more bytes than that, before it allocates them ([Rendezvous](rendezvous.md#the-receivers-limit)). It never reads the batch, so it cannot learn from the batch which slot the record was for. Each singleton batch that the messenger stages therefore names its stream in a header, `_mux_slot`: the sender's epoch, the slot's full id, and the routing session the slot was opened with, as `<epoch>:<slot>:<session>`. An inline singleton cannot be refused, so it carries no header: it may already be at the transport's frame limit. On a refusal, ingress finds that slot in the table for the peer, route and lane the batch came from, gives its consumer a `TransportError` that names both sizes as the terminal, retires the slot, and tells the sender to cancel that stream with `LifecycleSlot`, which names the session. A `CloseSlot` would name only the slot id, and a late one could end a later stream that reuses the id. The producer's next send fails. Other slots are not touched.

The slot ends at once. It does not wait for records ahead of the refused one that are still on their way, because the stream has already failed. A terminal that overtook the refused record waits in the hold and is dropped with the slot, so the error is delivered even when that terminal has already spent the slot's terminal reserve: the consumer always ends with the error, never with nothing. All three are checked under the table's lock. A resolve can outlive its stream, and a slot id alone does not name one lifetime: a replaced batcher reuses ids, and within one epoch a cancelled slot's index is reused and its eight-bit generation wraps. The session is the receiver's own `u64`, unique on its node and never reused, so a stale refusal finds no slot and does nothing. Without the header, the slot would keep a gap that never closes, and its consumer would wait for the stream watchdog. The id is the sender's word, but it is looked up only among that sender's own slots, so a sender can end only its own streams.

The dispatcher delivers a refusal on the sender's ordered lane after earlier arrivals. If the slot has yet to open, the bind keeps the refusal until `OpenSlot` claims it. The peer, route, lane, epoch and slot id must match. Each peer, route and lane can leave one refusal on the bind. A refusal for the same session on a different route cannot replace or block it.

Batches from one peer on one lane must not be reordered. The worker writes each `OpenSlot` in its own batch. A `Data` batch that overtakes it finds no slot and is dropped as `closed_slot`. The slot then opens with its sequence past the lost record, which silently truncates the head of the stream.

### Opening a slot

The sender writes `OpenSlot` when the stream attaches, in a flush of its own. It does not wait for the first data record. `bind()` starts an accept window of `ReservationConfig::prebind_timeout` (180 seconds by default). The window measures the time until a batch that carries the `OpenSlot` arrives. A lazy `OpenSlot` makes the window measure the time until the first token, and a queued request with a long prefill then expires.

An `OpenSlot` for an `(anchor_id, session_id)` pair that was never registered does not fail the peer. The receiver replies `CloseSlot{UnknownSlot}` and discards the records of that slot. When the accept window closes on an unclaimed bind, the stream watchdog (or the consumer, if it sees the close first) reaps the registry entry, injects `Dropped` and increments `velo_streaming_unclaimed_bind_reaped_total`.

By default, `connect` returns after the transport admits the `OpenSlot`. `MuxConfig::async_open_ack` changes this. The `OpenSlot` still goes out in a batch of its own before `connect` returns, but the acknowledgement does not wait for admission. If the transport admits the frame synchronously, per-target FIFO already orders the slot's later records behind it, and no fence goes up. Otherwise the slot is fenced until the admission resolves. A failed admission is epoch death in both modes. Measured at load, this option did not improve first-token latency. See [Response plane performance](../operations/response-plane-performance.md).

### Zero-RTT stream setup

The receiver chooses every field of the attach response without input from the sender. It can therefore bind a slot before any sender asks. `Velo::prebind_anchor` does the work of the attach handler at request registration. It binds the slot, allocates the routing session, takes the drain signal, installs the direct feed and spawns the stream watchdog. It returns a `StreamOpenTicket` with the six values an attach response carries. The application puts the ticket in the request envelope that it already sends to the worker.

The worker calls `Velo::open_anchor_stream` with the ticket. Its first batch carries an `OpenSlot`, which claims the pre-bound slot the same way an attached sender's does. No `_anchor_attach` crosses the wire. The wire format does not change: `StreamOpenTicket` is a separate type in the application's envelope. When no mux is installed, `prebind_anchor` returns `None` and the stream attaches the ordinary way.

The pre-bind has these rules:

- **An attach adopts an unclaimed pre-bind.** A sender that attaches the ordinary way receives the waiting slot and the ticket's session id. An attach against a pre-bind whose `OpenSlot` already arrived is refused. A sender that does not offer the pre-bound key is refused, and the pre-bind is released.
- **A same-worker attach releases an unclaimed pre-bind.** A same-worker sender writes into the anchor channel directly and never claims the slot.
- **A dead request gives the bind back.** `PreBind`'s `Drop` releases an unclaimed bind. Every path that kills an anchor removes its registry entry, so this needs no extra call site.
- **Cancellation posts a close.** A zero-RTT anchor never learns a `StreamCancelHandle`. When a claimed pre-bind drops, it posts `CloseSlot{UnknownSlot}` to the producer through `close_claimed_slot`. An idle producer learns of the cancel without sending another record.
- **Detach gives the slot back.** Both places that handle `Detached` release the pre-bind and resume the unattached timer.

The ticket can wait in an envelope for the full configured accept window (180 seconds by default). Heartbeat detection starts only when the `OpenSlot` that claims the bind arrives. Before that, the stream watchdog does not count a silent window as a miss.

Credit is exact by construction. `prebind` sizes its buffer from the same `NegotiatedLimits` that the ticket quotes. `open_slot` emits no `CreditUpdate` on the claim, so the sender never holds 2C credit against a C+1 buffer.

The rollback is not symmetric. Disable the mux on the minting side first, or on both sides together. A producer that disables the mux alone still advertises its default transport key. A consumer that still pre-binds refuses that attach, because the key does not match the pre-bind.

The rollout has the same asymmetry in reverse. The mux is on by default, so a consumer mints tickets as soon as it runs a version with the mux. A producer without the mux cannot open them. Upgrade the producers first, or keep the mux off on the consumers that mint tickets until every producer has it.

### Peer loss

While a batcher has live slots, it checks the health of its peer every 5 s. A failed health check, peer eviction and batcher eviction end in epoch death. A failed admission of a batch is also epoch death. The transport refused the batch, so it never reached the wire and left a `frame_seq` gap in every slot that it carried. The mux does not retransmit, so those slots cannot make progress again.

At epoch death the batcher closes every live slot of its (peer, route, lane) and starts a new epoch. The receiver retires the slots of the old epoch when the first batch of the new epoch arrives on that lane. Every retired slot that has not seen a terminal receives an injected `StreamFrame::Dropped`. The consumer sees `StreamError::SenderDropped`, the same as on the per-stream path. If a named credit batch fails admission, the consumer sees `StreamError::TransportError` on the slots that lost credit. There is no alternate return path to notify a producer waiting for credit. If no batch of the new epoch arrives, for example because the lane still refuses, the stream watchdog ends each slot.

A connection that closes after the transport admitted a batch is not epoch death. The mux does not wait for a response to a batch: the send drops its response awaiter at admission. A later failure of the send goes only to the process-wide error handler of the Messenger, which logs it. QUIC and TCP dial the lane again on the next send, and the batcher keeps its epoch. A batch that still waits for admission when the connection closes is refused (`ChannelClosed` or `ConnectionReplaced`), and that refusal is epoch death. The receiver sees the lost batches as a gap in `batch_seq`, and as a gap in `frame_seq` in each slot that they carried.

A slot with a gap cannot make progress. Its stream watchdog ends it after `DETECTION_MULTIPLIER` heartbeat windows, 15 to 20 s at the defaults. A slot whose `OpenSlot` was lost never opens. If the slot was pre-bound, its consumer waits until the configured accept window (180 seconds by default) closes the bind; an attached slot is ended by its stream watchdog, like a slot with a gap. A lost reply batch loses the credit and the cancels that it carried. The consumer's account then shows that credit as out, so its watchdog ends a slot whose grant was lost. Slots that lost nothing continue.

Each route and lane has its own batcher and epoch. A batch refused on one of them leaves the others running. A transport failure can affect every batcher that uses that transport.

## Flow control

All routes from one peer on a given lane share an ordered handler. A batch handler that awaits holds that lane, and every slot from the peer on that lane stalls behind it. Lane channels are unbounded, so a blocking handler turns backpressure into unbounded memory growth. With a blocking handler, one saturated anchor stalls every stream from that peer on its lane and fires all of their heartbeat watchdogs at once. For inference, one slow HTTP client then throttles the GPU. Ingress is therefore bounded and nonblocking, on per-slot credit.

### Credit against a mux-owned buffer

Credit is issued against a mux-owned per-slot buffer, never against the anchor's `frame_tx`. `frame_tx` has other writers: the same-worker attach path, the detach and finalize handlers, the watchdog's `Dropped` injection and M concurrent MPSC senders. Any proof of "C credits against a C-deep channel" fails when a second writer exists. `bind` returns a receiver of depth C+1. The `StreamAnchor` reads that buffer itself, before its own `frame_tx`, and counts each record it takes. No task sits between the buffer and the consumer.

The mux publishes the buffer to the anchor through a replaceable feed. Retiring the bind (detach, a released pre-bind, a same-worker attach over a pre-bind) or removing the anchor withdraws the feed. The consumer drops a withdrawn feed on its next poll, before it reads that buffer again, so records still unread there are discarded. While a feed is installed, nothing on the anchor channel can jump ahead of a record the consumer can still read.

Invariant: a slot never has more than C data records outstanding against its C+1 buffer. The ingress handler only calls `try_send` into space that credit already reserved, and it never blocks the lane. `velo_streaming_mux_reader_stall_total > 0` is a bug, not a tuning signal.

The initial credit C is negotiated. The receiver advertises `initial_credit` and `slot_byte_budget` in `AnchorAttachResponse::Ok` and in the MPSC equivalent. A slot opens already holding that window, so no round trip occurs before the first token. Continuing credit returns ride `CreditUpdate` records.

Each slot reserves one credit that only a terminal sentinel can spend. Data spends only C. One reserved credit is enough because `sent_terminal` allows at most one terminal per slot. `SenderError` is not a terminal and spends data credit. Control records (`OpenSlot`, `CloseSlot`, `CreditUpdate`) do not occupy the buffer, so data exhaustion never blocks them.

### Byte budgets

Frame credit alone bounds memory at slots × C × the maximum frame size, which is not a useful bound. The per-stream socket enforced about 1 MiB per stream for free. The mux shares one connection, so it enforces its own limits:

- `MuxConfig::slot_byte_budget`, 1 MiB per slot by default.
- `MuxConfig::peer_byte_budget`, 8 MiB per peer by default. All the routes and lanes of a peer share it.

Frame credit proves that no head-of-line blocking occurs. Byte credit bounds memory. The two grants can disagree, for example C records of 1 MiB each against a 1 MiB slot cap. The byte side wins by withholding the next grant while the slot is over its byte watermark. It does not refuse a record whose frame credit was already granted. The ingress hold is the one place where a byte reservation refuses a record, because the alternative is unbounded growth behind a gap.

### Egress: the withheld queue

The batcher pulls every slot's inlet, whether or not the slot has credit, up to the slot byte budget. A slot with no credit keeps its records in a per-slot withheld queue. The queue is FIFO, so a terminal in it still waits for the records in front of it. `finalize`, `detach` and `Drop` reach the inlet from synchronous code. When the inlet is full, the terminal waits in a task, so these calls do not block.

A producer that runs a slot's byte cap ahead of its consumer waits. The batcher stops pulling from that slot's inlet, the inlet fills, and `StreamSender::send` waits until credit returns. Other slots continue. [Stream saturation](../operations/saturation.md) describes this backpressure from the operator side.

The batcher's own control inlet is coalesced state, not a queue. Credit returns accumulate into a `u32` per slot. A close supersedes the credit of its slot, and a failed singleton supersedes a successful one. The batcher is woken, never fed. A queue is unbounded exactly when a flush parks on admission, which is when the peer is busiest returning credit.

Each control map is bounded by what the batcher allocated, not by a size cap. One map holds the control that a peer sends about this side's slots. It accepts a key only for an index that this batcher opened, at its live generation. A key for an index never allocated is refused and counted in `velo_streaming_mux_control_refused_total`. A key for a retired generation is dropped silently, because that is an ordinary close-then-reopen race. Replies that this side's ingress writes for slots it admitted are never refused. Rejections of an `OpenSlot` that ingress never admitted go on a separate reject lane, capped at 8,192 entries. A dropped rejection costs no credit, which is why a cap is safe there and nowhere else.

### Admission

Transports expose an ordered admission gate, per target and lane, as `SendOutcome::{Admitted, Pending(SendAdmission)}`. A batcher learns at the send site, in order, that its peer is congested, and parks itself instead of a runtime worker. A batcher parked on admission stops draining its inlets. The producer then waits on a full inlet. This wait is bounded by the progress of the transport, which is the same position a socket was always in.

### Credit return

Credit comes back from three paths. Two of them visit only slots that something named. The third walks the whole table as a backstop.

- **Drain signal.** When the consumer takes a record out of the slot buffer, it increments an exact count on the slot's `DrainSignal`. It then sets the slot's bit in the peer's dirty set, a lock-free bitmap. Only the drain that sets the bit posts the peer; a drain that finds the bit already set changes nothing shared. The consumer takes no lock.
- **Arrival path.** On every inbound batch, `handle_batch` reconciles the slots that the batch delivered into and the slots in the dirty set. The credit that a stream's tail waits for rides the peer's next batch, which arrives in tens of microseconds.
- **Doorbell.** The sweep task answers a peer wake by reconciling the slots in its dirty set. `MuxConfig::drain_visit_floor` (2 ms by default) limits it to one visit per slot table per interval. Two routes with four lanes each have eight tables, each with its own lock. This path covers a peer that sends no further batches.
- **Periodic tick.** Every `MuxConfig::credit_sweep_interval` (200 ms by default), the sweep walks every slot of every ingress peer. This covers a slot that nothing names: parked, with nothing arriving and nothing being taken out. The same tick evicts idle batchers. Each walk is skipped when it has nothing to visit: the slot walk while no slot is live, the eviction check while no batcher exists. So an idle node's tick allocates nothing.

The dirty set carries an index and no quantity. The quantity is the count on the slot's own `DrainSignal`, and `IngressSlot::reconcile` swaps it to zero. A redundant visit therefore finds a count of zero and grants nothing. The three paths can run concurrently without double-counting. A stale listing costs a visit, never credit.

```mermaid
sequenceDiagram
    participant P as Producer batcher
    participant I as Consumer ingress
    participant R as Consumer (StreamAnchor)
    participant S as Sweep task
    participant B as Consumer batcher
    P->>I: _stream_batch (Data records)
    I->>I: deliver into slot buffer C+1
    R->>R: take record from slot buffer
    R->>R: DrainSignal count += 1, list slot in dirty set
    R-->>S: post peer wake
    P->>I: next _stream_batch
    I->>I: reconcile touched slots and dirty-set slots
    I->>B: CreditUpdate replies
    S->>I: doorbell visit (at most once per drain_visit_floor)
    S->>I: periodic whole-table walk (every credit_sweep_interval)
    B->>P: _stream_batch (CreditUpdate records, after reply_linger)
```

Credit for a record returns when the consumer takes it, not when it enters the mux buffer. A single-sender consumer that stops polling therefore holds its sender to the credit window C: no task moves records onward and returns credit for them. An MPSC anchor still has a pump that moves records into the anchor channel, so its senders can run ahead by that channel's depth as well.

A producer that ran out of credit sends no batches, so the arrival path does not run for its slots. It waits for the doorbell floor and then for the reply linger. Per record this costs `(drain_visit_floor + reply_linger) / initial_credit`. At the defaults (2 ms, 1 ms and 32) that is about 94 µs per record.

The periodic walk does not reclaim credit for a slot whose consumer is gone, because a consumer that is gone counts no drains. The slot is closed instead: removing a single-sender anchor closes its slot and tells the sender, whichever way the stream ended. An MPSC anchor closes the slot of each sender when that sender's pump ends without a terminal, for example when the anchor is dropped. A sender parked at its byte cap then wakes with an error.

### Reply linger

A `CreditUpdate` does not write a batch of its own. `MuxConfig::reply_linger` (1 ms by default) starts when a reply with no window already running joins the batch. The window belongs to that reply. A record that joins later does not cancel it.

What ends the wait early depends on the flush policy:

- Under `Auto { on_admission: true }`, any record that is not a credit reply ends the wait. A batch that holds only replies waits out the window, or until a close, a terminal or an application flush.
- Under `Manual` and `Auto { on_admission: false }`, ordinary staging does not end the wait. Data that joins a pending reply is written with it when the window ends.
- Under every policy, opening a slot on the peer ends the wait, because `OpenSlot` has its own flush.

No policy holds a reply past its window. A reply held for good starves the peer's sender, and no application on this side knows that it owes the peer anything. `Duration::ZERO` makes each reply urgent again. `CloseSlot` replies are always urgent.

## Terminal sentinels

On the per-stream path, the egress pump writes a terminal, discards anything queued behind it and closes the socket. A frame sent after a terminal races the consumer's cleanup. The mux keeps this rule, scoped to one slot:

1. Egress sees `is_terminal_sentinel(body)` for slot S, appends the record to the current batch, marks S draining and drops the inlet receiver of S. Frames queued behind the terminal for S are discarded. Other slots continue.
2. Egress appends `CloseSlot{TerminalSent}` in the same batch, right after the terminal. Terminal and close are atomic.
3. The batcher frees the slot and releases its credit and byte budget. The next open of that index takes a new generation. The peer batcher and the peer's ordering lane continue.
4. On the receive side, the terminal spends the reserved credit. Then `CloseSlot` drops the mux-side sender. The consumer reads the terminal and then sees the buffer close, the same as a receiver does when a socket closes, and the stream watchdog exits.
5. A `CloseSlot` with any reason other than `TerminalSent`, and every epoch death, injects `Dropped` for a slot that has not delivered a terminal.

`finalize`, `detach` and `Drop` hand the terminal to the inlet without blocking a runtime worker. They call `try_send` first. On a full channel, they hand the record to a task that awaits space. The task holds a clone of the sender, so the channel stays open until the sentinel is in it. The task runs on the caller's runtime, or on the sender's own runtime when the caller has none, so no caller thread blocks. `detach` clears the attachment flag only after the sentinel is in the channel, so a re-attach cannot put records ahead of the `Detached` frame.

`velo_streaming_mux_live_slots` must return to zero at teardown. A leaked slot holds credit and byte budget for the rest of the epoch, and unlike a leaked socket it does not show in `lsof`.

### Retirement

`StreamSender::retired()` resolves when the producer's node has handed on all of the stream's output (see [Streaming](streaming.md#know-when-the-output-has-left)). Under the mux, the batcher reports it:

- When egress writes a terminal into the open batch, it moves a guard for the stream into the batch. When the batch is admitted, each guard reports `Sent`. A terminal that goes alone through rendezvous gives its guard to the task that waits for its admission.
- A guard that is dropped reports `Discarded`. A refused batch, an epoch death, a teardown, and a batcher task that is aborted all drop the guards that they hold.
- An item larger than the eager budget goes alone, as a handle the consumer pulls. Its guard reports `Sent` when that handle's batch is admitted, while the item is still staged on the producer ([known limitation](../appendix/limitations.md#sent-while-a-staged-item-is-still-held)).
- A slot that closes while it still holds its producer's lifecycle reports `Discarded`. The terminal path takes the lifecycle out of the slot first. So every other close reports the loss: the `CloseSlot{UnknownSlot}` that a consumer sends when it cancels or drops its anchor, an epoch death when the consumer's process goes away, and the teardown of the producer's node.

The state is three bits in the per-stream allocation that the sender and its slot already share (the outcome, and whether anyone waits), and a list of wakers that stays empty until a `Retired` future waits. No message crosses the wire for it. The first outcome stands. A stream that nobody watches pays one compare-exchange when it retires, and no wake.

The alternative is an acknowledgement from the consumer in the application's own protocol. It costs one more active message for each stream, a table of waiters on the producer, and a round trip before the producer knows.

Measured with the `stream_lifecycle` example ([Benchmarking](../operations/benchmarking.md#run-stream_lifecycle)): two nodes in one process over loopback TCP, 200,000 streams of four 16-byte items, 64 at once, on the example's 4 worker threads. Provisional: an Apple M5 laptop (10 cores, macOS), shared with other builds and test runs (load average 2.3 to 3.3), release build, `/usr/bin/time -l target/release/examples/stream_lifecycle --mode <mode>`. The modes ran interleaved, so contention hit each alike, and the figure is the process's instructions divided by the streams, median of nine runs (three for `ack`), with the spread of the runs. These costs are to be confirmed on dedicated hardware, and only instruction counts are compared, not wall time or tail latency.

| Mode | Instructions per stream | Spread | Producer holds the stream after `finalize`, p50 / p99 |
|---|---|---|---|
| `plain`: `retired()` not used | 123,874 | 123,638 to 124,229 | — |
| `retired`: `retired()` awaited | 124,470 | 124,443 to 124,702 | 76 µs / 195 µs |
| `ack`: consumer acknowledgement | 161,890 | 161,753 to 161,928 | 276 µs / 500 µs |

Awaiting `retired()` costs about 600 instructions per stream here, under 0.5 percent; the acknowledgement costs about 38,000, 30 percent, and a round trip. A stream that nobody watches pays one compare-exchange when it retires; this run has no build without retirement, so it does not measure that.

A second run compares a build without retirement. It ran on an idle Linux host (20 Arm cores: Cortex-X925 and Cortex-A725), release build, with the same harness and defaults. Hardware counters are not readable there, so the figure is the process's CPU time (user and system) divided by the streams, median of fifteen runs, with the builds and modes interleaved. The build without retirement is the same harness on the commit before retirement, with the `retired` mode left out.

| Path and mode | Without retirement | With retirement | Producer holds the stream after `finalize`, p50 / p99 |
|---|---|---|---|
| Mux, `plain` | 40.6 µs (38.4 to 42.9) | 39.7 µs (38.0 to 42.7) | — |
| Mux, `retired` awaited | — | 43.0 µs (42.1 to 43.7) | 277 µs / 654 µs |
| Per-stream TCP, `plain` | 269.0 µs (254.5 to 270.9) | 269.1 µs (250.0 to 272.5) | — |

A stream that nobody watches costs the same with and without retirement, on both paths: the medians differ by less than the spread of the runs. Throughput is the same too (86,000 and 87,500 streams per second on the mux; 15,160 and 15,146 per stream). Awaiting `retired()` costs about 3 µs of CPU per stream on this host.

## Heartbeats

One task per node sends the heartbeats of its remote senders. Once per heartbeat interval that the consumer advertised, it calls `try_send` with a `StreamFrame::Heartbeat` into the channel of each sender. On a full channel the heartbeat is dropped. A sender on the anchor's own worker gets no heartbeats, because no watchdog reads them there. Under the mux, a heartbeat is an ordinary `Data` record. It spends data credit and shares the peer's queues with data.

On a single-sender mux stream, the stream watchdog detects silence. It is one task per stream, and it holds no data. It wakes once per heartbeat window on its own timer, or when the mux closes the bind. A window is live if the ingress delivered anything to the slot during it, or if the sender holds no data credit and nothing waits behind a sequence gap in the reorder hold. A consumer that is behind leaves its sender without credit, by leaving its window unread or by holding the byte budget so that credit is withheld, and a sender without credit cannot send a heartbeat, so that silence is not the sender's. After `DETECTION_MULTIPLIER` dead windows (3 × 5 s at the manager default), the watchdog injects `Dropped`, removes the anchor and increments `velo_streaming_heartbeat_watchdog_firings_total`. The windows run on the watchdog's own clock, so detection lands between `DETECTION_MULTIPLIER` and `DETECTION_MULTIPLIER + 1` windows after the last arrival. Before a pre-bound slot has a sender, windows do not count. An MPSC anchor over the mux keeps its reader pump and that pump's watchdog. On any transport, an MPSC pump neither logs a firing nor counts it in `velo_streaming_heartbeat_watchdog_firings_total`.

A sender that still holds credit can heartbeat, so its silence counts even with records unread: a worker that dies behind a slow reader is detected on time. A sender that died while holding no credit is detected once its consumer reads enough to return credit to it.

On the per-stream path, the reader pump detects silence. It arms one pinned timer per stream. On each received frame, it stamps the time after the forward completes. It moves the deadline only when the deadline is within half a window. Under steady traffic the timer never fires and moves at most twice per deadline. When the timer fires with no frame inside the window, the pump counts a miss. After `DETECTION_MULTIPLIER` misses, exactly that many windows after the last frame, it injects `Dropped` and increments the same counter.

A per-stream heartbeat does not detect a hung producer, because it runs on a separate task. It detects process or host death, connection death and sustained saturation. Saturation shows because a full channel drops heartbeats. Under the mux, the health check of the batcher detects a dead peer on the sending side, and the mux learns of it through epoch death. The health check runs only while a batcher has live slots to send on. On a node that only receives, a dead producer is still the watchdog's job: its slots retire only when a batch of a new epoch arrives, or when the watchdog fires. A connection that closes after admission is different: nothing reports it to the mux, and the stream watchdog ends the slots that lost records (see [Peer loss](#peer-loss)). The other signal that a stream heartbeat carries is per-slot saturation upstream of the consumer, such as a backlog on the producer's egress. For this reason heartbeats are not in the reserved control class. A consumer that has fallen behind is not this signal: it leaves its sender without credit, and the watchdog exempts a sender that holds none.

The heartbeat task is separate, but the batcher that writes its beats can be stuck behind the producer. A producer's `send` wakes a parked batcher from the producer's worker thread, and tokio can put that task in the worker's LIFO slot, which no other worker steals. A producer that then holds its thread, with a long encode or a blocking call, stalls every stream on that peer's lane (with the default single lane, every mux stream to the peer) until it lets go, and while it holds data credit the watchdog ends its stream as if the producer had died. Run such work in `spawn_blocking` or `block_in_place`. See [Known limitations](../appendix/limitations.md#a-task-that-holds-its-worker-thread-stalls-velos-tasks).

The wire reserves `SlotHeartbeat` (record type 4) for a cheaper heartbeat. In that design, the batcher emits it only for idle slots, on one peer-level tick. Ingress decodes and applies it, but no sender emits it yet. The [Batched streaming design](../development/batched-streaming-design.md) chapter records that design.

## Flush policy

Senders stage records, and the peer batcher decides when to write. The policies differ only in who decides.

| Policy | Trigger | Added latency | Default |
|---|---|---|---|
| `Auto { on_admission: true }` | End of every wake, after the batcher takes everything already queued | None (up to `reply_linger` for a batch of only credit replies) | Yes |
| `Auto { on_admission: false, max_linger: Some(w) }` | Up to `w` after the oldest staged record | Up to `w` | No |
| ... with `on_complete: true` | Also when every live slot on the lane has a record in the batch, but not sooner than `w` after the last write that carried data | None for a lone stream whose records are more than `w` apart | No |
| ... with `at_bytes: Some(n)` | Also when the batch reaches `n` bytes | None for a batch that reaches `n` | No |
| `Manual` | `Velo::flush_batch()` | Set by the caller. A pending credit reply takes the batch out after `reply_linger`. | No |

`AutoFlush` is a struct, not more enum variants, because its conditions compose. A batcher can hold several. `on_admission` is named for its mechanism. A flush parks until the transport admits it, so "at the end of every wake" means "as soon as the peer took the last batch". The default cannot make latency worse. The batcher never waits for work that has not arrived. It only takes everything that is already queued.

### Ending the window early

A linger window runs from the oldest record in the batch. A record that is alone on its lane therefore waits the whole window for records that will not come. Dynamo's response plane runs with a 2 ms window. With one request in flight, the time from the worker's first chunk to the frontend's first token was 3.13 ms longer (\[3.12, 3.14\] ms, over 278 requests) than over Dynamo's per-request TCP path: the window, plus about 1 ms of timer rounding. That was Qwen3.8 on SGLang, with the frontend and the worker on one VR200 node. The same 3 ms showed at every single-request point measured, on TRT-LLM, vLLM and SGLang. Two optional conditions end the wait when more waiting cannot help:

- **`on_complete`.** Every live slot on the lane already has a data record in the batch. More waiting could only add a second record from one of them, and for a token stream that is a forward pass away. The batch goes at the later of its oldest record and one window after the last write that carried data. The second bound keeps a stream that sends faster than the window at one write per window. A write without data does not count: an empty flush (such as `flush_batch()` with nothing staged), an `OpenSlot`, or a batch of credit replies. Counting every write was rejected. `flush_batch()` kicks every batcher on the node, so one empty call held the next lone record on every idle lane for up to a window, and the `OpenSlot` held a stream's first record until a window after its open. On a busy lane, some slots are always idle (in prefill, or between turns), so the batch is never complete and the window applies as before. Credit replies and closes do not make a batch complete.
- **`at_bytes`.** The batch has reached about one transport segment. A longer wait then saves at most one partly filled packet per write, and adds latency. `at_bytes` only ends the wait. `max_batch_bytes` limits packing, and the staging threshold determines when a record goes through rendezvous.

The rejected alternative wrote a batch at once whenever the lane had been quiet for a window. A forward pass reaches the batcher over a fraction of a millisecond, so that rule writes the first records of a pass alone and the rest a window later: two writes per pass where the window made one. `on_complete` writes early only when the batch holds a record from every live slot, so it never writes the start of a pass alone. A pass can still be split at a window edge, as under the plain window: a complete batch that waits one window from the last write that carried data can take the first records of the next pass.

In the same deployment with a 2 ms window, worker batches averaged 1.4 to 3.1 records and 120 to 410 bytes, with a 99th percentile of 7 to 16 records. That was at 96 concurrent requests on TRT-LLM (about 38 live slots per worker) and at 1,882 on SGLang with 4 workers (135 to 720 live slots per worker). Batch sizes in bytes were measured only as averages. At 85 to 200 bytes per record, a 99th-percentile batch is about 1.4 to 2 KB, so an `at_bytes` of one 1,448-byte segment would bind at most on that tail, and one of 8,948 bytes not at all.

Two conditions write a batch under every policy:

- **A batch at a clamp goes.** The byte cap, the record cap and the eager budget each cut a batch where they bind. A full batch gains nothing by waiting.
- **Records that carry liveness go.** `OpenSlot` has its own flush on the awaited path. A `CloseSlot` or a terminal makes its batch urgent. A `CreditUpdate` goes within `reply_linger`.

A slot with no credit also cuts a batch: it adds nothing, and its records wait in the withheld queue.

### The flush API

```rust
for (sender, token) in outputs {
    sender.send(token).await?;   // stage
}
velo.flush_batch();              // one write per active route and lane to each peer
```

`flush_batch()` is synchronous and does not block. It kicks each batcher and returns. It is not a backpressure point: per-slot credit and transport admission slow a producer, the same as when nobody calls it. It takes no argument, because a producer holds `StreamSender`s and cannot know which batcher each one feeds. It is valid under every policy and never returns an error. Under `Manual` it is the write. Under `Auto` it forces a write before the batcher's own conditions. With no mux installed it does nothing.

A burst between two calls is a hint, not a frame boundary. A clamp or a liveness record can cut a wire batch inside the burst. A caller must not assume that the records it bracketed arrive in one `_stream_batch`.

The kick survives a clamp. A wake that stages 100 records can hit a clamp at record 60 and flush inline. The kick stays set, and the batcher consumes it at the end of the wake, after it writes the other 40.

### Why a call and not a guard

An earlier design used an RAII gate: `start_batch()` and `end_batch()` around a `StreamBatch` guard, reference-counted for nesting, flushing on `Drop`. The call replaces it:

- **No open state.** A gate can be held across an `.await`, which made a deadlock possible and required two rules to prevent it. A flush holds nothing and nests nothing.
- **No guard type.** One method replaces a guard, wrapper functions and a reference count.
- **It fits the loop.** A forward pass is imperative: stage the sends, flush, start the next pass.

The deadlock that the gate rules existed for cannot occur. A producer that sends C+1 frames to one slot has frames 1 to C staged and frame C+1 in the withheld queue. The flush that returns credit is one the producer makes itself, at the end of the pass.

### The failure mode of Manual

Under `Manual`, the application's own records that are staged after the last `flush_batch` wait for the next call. No timer moves them. This is what makes "one write per pass, carrying that pass" a property of the code and not of the scheduler. The usual cause is a producer that stopped calling `flush_batch`. A slot starved of credit is a second case: a grant that arrives after the flush releases withheld records into the next pass's batch. A terminal and an inlet close move on their own, so the end of the stream bounds this case.

The cost is latency, not memory, because the same clamps bound staged records. `velo_streaming_mux_staged_records` shows a plateau. A deployment that wants a safety net can configure `Auto { on_admission: false, max_linger: Some(w) }`, which is the same batching with a window.

### When an explicit flush helps

A forward pass that sends to X streams with no `.await` between the sends puts them all in the shared egress queue. The default policy then sees all of them. A producer that awaits between sends (a tokenizer, a sampling callback, anything that yields) delivers each send to the batcher alone, and the ratio falls toward 1.0. Only an explicit flush groups sends that the runtime scheduled apart.

The second reason is determinism. How many records share a batch under `Auto` depends on how the runtime scheduled the batcher against the producer. The `batched_streaming` example (three anchor hosts, two engines, loopback TCP, 20-core arm64 machine, credit window 256) shows the difference in tokens per wire write:

| Configuration | Legacy per-stream | `Auto` (5 runs) | `Manual` (5 runs) |
|---|---|---|---|
| 24 requests, max batch 8, 1 ms between passes | 0.99 to 1.00 | 2.18 to 2.19 | 2.19 every run |
| 96 requests, max batch 32, 1 ms between passes | not run | 4.67 to 5.14 | 5.38 every run |
| 24 requests, max batch 8, no gap between passes | not run | 6.61 to 7.44 | 3.47 to 4.41 |

At serving depth, `Manual` is both higher and repeatable. A batcher that writes at every wake sometimes wakes mid-pass and writes half a pass. `Auto` packs harder only when the producer outruns the batcher with no gap between passes. That surplus is throughput bought with per-token latency, which is the wrong trade for a decode engine. Use `Auto` to let the batcher do its best with what it finds. Use `Manual` to know what it will do.

## Negotiation and compatibility

The attach selects the mux. No wire magic exists. `AnchorAttachRequest` and `MpscAnchorAttachRequest` carry `supported_transport_keys` (with `#[serde(default)]`, so an older sender deserializes as advertising nothing). The attach handler intersects the sender's keys with its installed transports. It picks `messenger-mux-v2` only when both sides name it. Otherwise it selects the per-stream default if the sender offers that key, or sends an attach error. An empty offer from an older sender retains the legacy default selection.

An anchor that requires a route refuses a peer that does not offer the mux. Its attach reply or ticket qualifies the mux key with the transport name, for example `messenger-mux-v2@quic`. Older producers cannot resolve that key. An optional field could be ignored by an older producer and silently send the stream on the primary. The consumer also rejects an open on a different route. Ordinary tickets and batches keep their previous encoding.

The sender reads the answer as follows.

- A per-stream transport key selects that transport. The credit fields do not apply.
- `messenger-mux-v2` with a window, with or without a named route, opens a slot that already holds that window.
- `messenger-mux-v2` with no window (`initial_credit` zero) is refused. No shipped receiver answers this, and a node with a mux cannot advertise a zero window. A fallback to another transport reaches nothing that listens, and the stream hangs until the watchdog fires.

A node built with `stream_config` or `stream_bind_addr` registers both `messenger-mux-v2` and its per-stream transport, so it still serves peers without the mux. A node built without one, the default, or with `.mux_only()`, installs no per-stream listener and refuses peers that need one. The refusal names `stream_config` and `stream_bind_addr`. `resolve_transport` fails on an unknown key in a non-empty registry, so a receiver that answers the mux on its own breaks every older sender. SPSC and MPSC anchors both negotiate the mux.

`StreamSender::negotiated_transport()` reports `MESSENGER_MUX_KEY` for the mux on any route and the transport key for a per-stream connection. It returns `None` for a same-worker attach, which uses no transport. Compare it with the public constant `MESSENGER_MUX_KEY`.

For a node with a per-stream listener, `MuxConfig::enabled = false`, or `VELO_MESSENGER_MUX_DISABLE=1` at startup, is the rollback. The node stops advertising `messenger-mux-v2`, and the next attach negotiates the per-stream path with no code or wire change. A node without a per-stream listener has nothing to roll back to, so either setting makes its startup fail. On a default node the error names `stream_config` and `stream_bind_addr`; on a `mux_only()` node it names `mux_only`. Add one of the two calls, and remove `.mux_only()`, before using this rollback. Its peers need the same per-stream transport: with the mux off, each node offers and accepts only its own key, `tcp-stream` or `grpc-stream`. See [Zero-RTT stream setup](#zero-rtt-stream-setup) for the order when tickets are in use.

## Observability

The mux series all start with `velo_streaming_mux_`. The most important ones:

- `velo_streaming_mux_records_per_batch{direction}` and `velo_streaming_mux_batches_total{direction}` show how much batching occurs.
- `velo_streaming_mux_live_slots` returns to zero at teardown.
- `velo_streaming_mux_reader_stall_total` and `velo_streaming_mux_credit_lost_total` must stay at zero.
- `velo_streaming_slot_credit_exhausted_total` counts credit starvation on the sender.
- `velo_messenger_ordered_lane_wait_seconds{handler="_stream_batch"}` shows the ingress lane wait, one sample per batch. Lanes other than 0 report under their own handler names, `_stream_batch.1` to `_stream_batch.15`.

The [Metrics reference](../appendix/metrics.md) lists every series. [Stream saturation](../operations/saturation.md) explains how to read them under load.

### Peer loss

A batcher with live producer slots checks its selected message transport every five seconds. A failed check closes the producer slots and triggers their cancellation and stop tokens, including idle producers. The check is per peer, not per token or stream. It does not change the selected transport or permit a fallback.
