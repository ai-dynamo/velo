# Transports

A transport moves messenger frames between instances. You add transports when you build the instance. More than one transport can be active at the same time.

```rust,ignore
let node = Velo::builder()
    .add_transport(Arc::new(TcpTransportBuilder::new().build()?))
    .build()
    .await?;
```

## Available transports

| Transport | Feature | Protocol | Notes |
|---|---|---|---|
| TCP | always | Raw TCP | Default. Coalescing writer. |
| UDS | always, Unix only | Unix domain socket | Local only. Coalescing writer. |
| NATS | `nats-transport` (default) | NATS subjects | Subject scheme `velo.{id}.{type}` |
| gRPC | `grpc` (default) | HTTP/2 bidirectional stream | Reconnects with exponential backoff |
| ZMQ | `zmq` | ZMQ DEALER/ROUTER | Reconnects and queues messages |
| UCX | `ucx`, Linux only | UCX active messages over RDMA, TCP, or shared memory | Also carries RDMA rendezvous. See [Rendezvous and RDMA](rendezvous.md). |
| QUIC | `quic` | QUIC over UDP, TLS 1.3 | Pinned self-signed certificate. Coalescing writer. See [QUIC](#quic). |

The `http` feature exists, but the HTTP messenger transport is not built at this time.

## Peer routing

Velo registers each peer with every transport that the peer and the local instance both support. For each peer, Velo selects a primary transport: the first transport, in the order the builder added them, that accepted the peer's address. The peer's own order does not count. A message that names no transport goes on the primary transport. `Velo::peer_transports(instance)` lists the transports a peer is registered on, primary first. `Velo::transport_keys()` lists this node's own transports.

### Choose the transport for a send

A send can name a transport: `.transport("uds")` on an `am_send`, `am_sync`, `unary`, or `typed_unary` builder. The send then uses that transport or fails. It never falls back to another transport, so a caller that keeps an edge on one transport can rely on it. The error is `TransportChoiceError`, found with `error.downcast_ref::<TransportChoiceError>()`:

- `NotInstalled`: this node has no transport with that key.
- `PeerNotRegistered`: the instance is not registered on this node.
- `NotServedByPeer`: the peer is registered, but not on that transport. Its address has no entry for it, or the transport refused the entry.
- `ForeignRoute`: the route was made by another node.
- `WouldStage`: the payload is over the staging threshold, and either the receiver's peer record does not list `velo.routed-fetch/1` or the frame is any named `_hello` over the threshold, from the handshake or from a caller. A named `_hello` over the threshold is always refused before taking a slot, because a first-contact `_hello` carries the address the receiver would need to fetch it.
- `StagingHeader`: the send's headers carry staging metadata (`_rv`), which bypasses the sender's route check. A named send refuses caller-written staging headers whatever the size of its payload.

A refusal found before dispatch takes no response slot and sends nothing. A send that waited for a slot or a handshake checks the routed fetch again where its payload stages. If the peer was forgotten and registered again with no routed fetch during the wait, the send refuses with `WouldStage` and stages nothing. A send to a worker that discovery must find first runs the discovery, checks the route against the peer it found, and only then takes a slot. With every slot taken, a refused route still reports `NotServedByPeer` or `PeerNotRegistered`, not a full arena. A discovery that fails reports its own error, not a `TransportChoiceError`, and takes no slot either.

To send many times over one transport, resolve the key once with `Velo::transport_route(key)`, and give the `TransportRoute` it returns to `.route(route)`. A send with a route hashes nothing. It checks one bit in the peer's route, which the send reads anyway to find the primary.

```rust,ignore
let uds = node_a.transport_route("uds")?;
let reply = node_a.unary("ping")?.route(uds).raw_payload(Bytes::new()).instance(b).send().await?;
```

Everything the call sends goes over the named transport:

- **The handshake.** A call to a peer whose handlers are not known yet sends `_hello` first, over the same transport. A named `_hello` over the staging threshold is never staged and fails with `WouldStage`.
- **Staged payloads.** A named send over the staging threshold stages its payload and encodes the transport key in `_rv` as `<handle>@<key>` when the peer's record lists `velo.routed-fetch/1`. The receiver fetches the payload over that transport. See [Which transport carries the chunks](rendezvous.md#which-transport-carries-the-chunks).
- **The frame size check.** Each transport checks its own frames, so the named transport's limit applies. The staging decision compares the payload with the staging threshold only, for every send.

Two calls let a caller check an edge before it sends:

- `Velo::route_capacity(instance, route)` returns the largest frame that this node's transport says it carries to the peer, or `None` when the transport cannot say. It is this node's outbound limit on that route, not the limit at the peer's end. A unary reply is one frame and is never staged, so the peer's own limit on the same transport bounds the reply. A reply over that limit fails the call ([Replies follow the request](#replies-follow-the-request)).
- `Velo::probe_peer(instance, route, timeout)` runs the transport's health check for the peer. A route that cannot be used for the peer fails with `PeerProbeError::Choice` before any probe runs, also for an instance that is not registered. A probe that fails gives `PeerProbeError::Health`.

### Choose the transport for a stream

The consumer can set `streaming::AnchorConfig::route` to a `TransportRoute` from its own node. A remote single-producer stream then requires that transport in both directions, including credit, cancel, stop and staged fetches. A missing route fails the open or ends the stream. With `None`, each side sends on its primary. See [Choose a stream's transport](batched-streaming.md#choose-a-streams-transport) for an example and the rules for older peers.

### Replies follow the request

A reply goes back over the transport its request came in on: `Response`, `Ack`, and `Nack`, also the error replies of a failed or unknown handler. This holds for requests that name no transport too. Two nodes that added their transports in different orders therefore still keep each edge on one transport: the caller's primary carries the requests and the replies. Before velo 0.23.0, a reply went over the responder's own primary, so in that case requests and replies used different transports. The test `replies_follow_the_request_when_the_ends_disagree_on_the_primary` in `lib/velo/tests/transport_choice.rs` pins this.

A remote event owner sends the ACK or NACK for a trigger or poison request over the transport that carried the request. It sends completion notifications as separate active messages over its primary transport for each subscriber.

Each transport tags the frames it admits with its index, `TransportOrigin`, through the adapter that the runtime numbered for it with `TransportAdapter::with_origin`. The reply reads the tag and sends on the transport with that index. Two other designs were rejected. A `TransportKey` in each message costs a reference count per frame, and the reply would look the key up in a map. One set of inbound channels per transport would make the server loop wait on several receivers for every frame.

A responder can have the caller registered without the request's transport. For example, it registered an address with that entry cut out, and no `_hello` has replaced it since. The reply then goes over the responder's primary transport for the caller, and `velo_transport_reply_reroutes_total{wanted,used}` counts it. A non-zero count on an edge kept on one transport means that its replies leave it. A dropped reply would leave the caller waiting with no word of why, so the reply is sent.

A reply must fit the transport it takes. Before the send, the responder compares the reply's header and payload with the limit that transport reports (`Transport::max_message_size`). A reply over the limit is not sent. The caller gets a short error reply over the same transport, which names the transport and both sizes, so the call fails at once. The handler has run by then, and what it did stands. The handler's reply is counted in `velo_messenger_dispatch_failures_total{stage="response_send"}`. A nack whose error text is over the limit is replaced by a short nack in the same way. So are the runtime's own error replies, for example the one for an unknown handler, which carries the handler's name. The text of the short reply is cut to the room that its header leaves, so the caller is answered whenever the transport carries the bare reply header.

This holds for a request that names no transport too. When the caller's primary carries less than the responder's, a reply that fit the responder's primary before velo 0.23.0 can now be over the limit, and the call fails. Sending such a reply over the responder's primary was rejected: a caller that keeps an edge on one transport would get its data over another. Without the check, the transport refuses the frame at the responder, nothing reaches the caller, and a call with no timeout waits for ever. That is still the case when the transport itself refuses the frame: a transport that reports no limit (gRPC and ZMQ), or a limit that falls between the check and the send. See [A reply that its transport refuses is not answered](../appendix/limitations.md#a-reply-that-its-transport-refuses-is-not-answered).

Each node dials its own connection, so an edge that carries traffic both ways has two connections, one from each end. `velo_transport_active_connections` counts the connections a node dialed, not the ones it accepted.

A node can hold one NATS transport. Two would both write the literal `nats` key into the node's address. A node can hold at most 32 transports, and `build` fails with more: each peer's route keeps one bit for each transport that the peer is registered on.

`Velo::unregister_peer` undoes this. It removes the peer's routes, and then each transport drops the peer's address and closes its connections. See [Forget a peer](discovery.md#forget-a-peer). Dropping a connection's map entry does not close it: the writer task holds a sender of its own channel, so it would wait for frames forever. So TCP, UDS, QUIC, and gRPC give each connection its own cancel token, a child of the transport's token. UCX closes the endpoint on its progress thread, at the next point in the loop where closing one is safe. ZMQ closes the DEALER socket on its sender thread. NATS keeps no connection per peer.

A `WorkerAddress` is a MessagePack map from `TransportKey` to endpoint bytes. Each transport adds its own entry, and a peer reads the entries for the transports that it has.

## The transport contract

Every transport implements the `Transport` trait from `velo-ext`. The runtime relies on these rules:

- **Sends do not wait for the wire.** `send_message` takes the frame and reports when it reached the send channel for the target. Failures after that point go to a `TransportErrorHandler` callback. A handler can register or unregister peers, so the runtime holds no lock on the peer's route during the send, and a transport calls a handler with no lock of its own held.
- **A send can arrive after the peer's `unregister`.** The runtime reads the peer's route, then calls the transport, and an unregister can run between the two. The transport fails that send through its handler and keeps no state for the peer.
- **Order holds per lane.** `lanes(target)` tells how many ordered channels the transport keeps to a peer. The default is 1. `send_message_on_lane` keeps order within one lane only, and `send_message` sends on lane 0. A lane never fails over to another lane's connection, because that would reorder it. The messenger sends its own traffic on lane 0, because ordered handlers need the messages of one peer on one lane. QUIC and TCP implement lanes. The other transports keep one lane.
- **Inbound frames go to four streams**: message, response, event, and shutdown. The `TransportAdapter` routes each frame to its stream.
- **Admission owns the in-flight count.** Each inbound `MessageType::Message` goes through `TransportAdapter::admit_message`. See [Shutdown and drain](shutdown.md) for why a transport must not check `is_draining()` itself.
- **Unregister forgets a peer.** `unregister(instance_id)` drops what the transport keeps for the peer and closes its connections. The runtime calls it on every transport, also on one that never registered the peer, so it must be cheap and idempotent. The default does nothing, which is right only for a transport with no per-peer state.
- **Metrics use one handle.** The runtime gives each transport an observability handle through `set_observability`. In-tree and out-of-tree transports write the same `velo_transport_*` series.

## Coalescing writer

TCP, UDS, and QUIC use a coalescing writer. Small frames that wait in the send channel go out together in one write.

A frame above 64 KB (`COALESCE_THRESHOLD`) goes out directly, as two writes. The first write is the preamble and the header, staged in a 256 B stack buffer. The second write is the payload, with no copy. Three writes cost two extra syscalls on a `TCP_NODELAY` socket, and they put small segments on the wire before each large payload. The writer does not use `write_vectored`, because TCP can return a short write for it past about 128 KB.

These costs are for TCP and UDS. On QUIC, quinn copies each write into its own send buffer, so the payload write is not free of copies there, and the three writes cost no extra syscalls.

The reader reserves the full frame length as soon as it has parsed the preamble. Without this, the read buffer grows by doubling from 8 KB, and each step copies all the bytes received so far. On loopback, the two changes together cut the 8 MB round trip from 6.46 ms to 4.70 ms.

The writer publishes `velo_transport_frames_written_total`, `velo_transport_write_duration_seconds`, and `velo_transport_egress_queue_wait_seconds`. gRPC, NATS, ZMQ, and UCX have no such writer and do not publish these series. See [Observability](../operations/observability.md).

## Socket buffers are set before data flows

TCP sets `SO_RCVBUF` and `SO_SNDBUF` on the listening socket, so each accepted socket inherits the sizes at handshake time. The dial side sets them before its first write. The size is 2 MiB by default.

An explicit size turns off the kernel's autotuning, and Linux clamps it to `net.core.rmem_max` and `wmem_max`. With the common value of 212,992, 2 MiB becomes a locked buffer that reports 425,984 bytes (the kernel doubles the value for its own use). This caps the TCP window at about 208 KiB. `TcpTransportBuilder::socket_buffers(None)` sets no size, so the kernel autotunes the buffers up to `net.ipv4.tcp_rmem` and `tcp_wmem`. The choice is a trade-off.

The table below was measured on 2026-09-30 with the `throughput` example in its two-host mode, over one connection. The nodes were of the same type as in the [two-node table](../operations/quic-performance.md#two-nodes): Grace aarch64, 200G Ethernet at MTU 1500, `rmem_max` at 212,992. Each process had a whole node and was not pinned. Each cell sent 20,000 messages. Three reps, with the two settings interleaved.

| Traffic | Fixed 2 MiB (MiB/s) | Autotuned (MiB/s) |
|---|---|---|
| 64 KiB, pipelined one way | 2,411–2,506 | 2,618–2,660 |
| 256 KiB, pipelined one way | 2,232–2,355 | 3,359–3,387 |
| 64 KiB, request and reply, 64 in flight | 1,614–1,903 | 1,549–1,612 |
| 256 KiB, request and reply, 64 in flight | 1,892–1,920, p50 8.0 ms | 1,639–1,674, p50 9.6 ms |

The NUMA node that the processes run on also moves these numbers. The two-node table gives 3,920 MiB/s for one TCP connection, 64 KiB pipelined. In a separate run with both processes pinned to the NUMA node of the NIC, that case moved 3,220–3,910 MiB/s with the fixed size and 4,440–4,450 MiB/s with autotuning. Pinned to the other NUMA node, it moved 2,370–2,400 MiB/s with the fixed size.

On loopback, autotuning lost 10% for 64 KiB pipelined, gained 10 to 30% for 256 KiB pipelined, and doubled the p99 for 256 KiB with 64 in flight. Autotuning suits one-way bulk traffic across nodes, and 256 KiB messages on loopback. The default suits request and reply. The option applies to the TCP messenger transport only: the per-stream TCP transport keeps a fixed 1 MiB. Every example that builds its transport with `new_transport` reads `VELO_TCP_SOCKET_BUFFERS`: `auto` for autotuning, or a size in bytes.

The old code set the sizes on the accepted socket, one task spawn after `accept`. By then the peer was already sending. On Linux, `SO_RCVBUF` at that point turns off receive autotuning and clamps the buffer to `net.core.rmem_max`. The advertised window then collapses for the life of the connection. Throughput fell about 100 times, to 22.9 MB/s, and the fault was racy, so it showed up in some runs only. The `tx_budget` example measures this path and guards against the fault.

## TCP lanes

With `TcpTransportBuilder::lanes(n)`, the dialer keeps up to `n` connections to each peer, one for each lane that it sends on, dialed on the first send on that lane. The default is 1. `send_message` uses lane 0, so ordinary traffic keeps one ordered channel for each peer. Each lane has its own send channel and admission gate. If the connection of a lane closes, the next send on that lane dials a new one. A lane never uses the connection of another lane, because that can reorder its messages.

- **One connection is limited by its receiver.** On the receiving side, one reader task does the whole receive copy for a connection, and by default the fixed socket buffers cap the TCP window (see [Socket buffers](#socket-buffers-are-set-before-data-flows)). Lanes spread that work over more tasks and cores.
- **The listener needs no change.** The kernel gives each accepted connection its own socket, and the listener reads each connection on its own task. A peer can open as many lanes as it needs. Only the count on the dialing side matters.
- **The health check counts any lane.** A caller can send on any lane, so a peer can have live connections with none on lane 0. `check_health` reports such a peer as healthy.

A prototype with one connection per lane sent 64 KiB messages, pipelined, between two nodes. It used the `throughput` example on nodes of the same type as the [two-node table](../operations/quic-performance.md#two-nodes), and sent each message on the next lane in turn. The prototype was a patched build, not the code in the tree. The `throughput` example in the tree sends through the messenger, which uses lane 0 only, so it cannot repeat this measurement. Each cell has two reps. The NUMA node that the two processes run on changes the result by 1.3 to 1.6 times:

| Lanes | Pinned to the NUMA node of the NIC (MiB/s) | Pinned to the other NUMA node (MiB/s) | Not pinned (MiB/s) |
|---|---|---|---|
| 1 | 3,220–3,910 | 2,370–2,400 | 2,410–2,430 |
| 2 | | | 4,370–4,500 |
| 4 | 10,510–10,690 | 7,760–7,890 | 7,710–7,790 |
| 8 | 16,830 (one rep) | | 12,420–12,520 |

The 3,920 MiB/s for one TCP connection in the two-node table is at the top of the range for processes on the NUMA node of the NIC.

## QUIC

The QUIC transport uses [quinn](https://github.com/quinn-rs/quinn). It has the same shape as TCP: one connection for each peer, lane and direction, dialed on the first send on that lane. With the default of one lane, that is one connection for each peer and direction.

```mermaid
graph LR
    subgraph Dialer
        W[Coalescing writer] --> S["Bidirectional stream<br>(send half)"]
        R[Dialed reader] --> A1[Shutdown stream]
    end
    subgraph Listener
        E["Server endpoints<br>(one port each)"] --> F[Stream reader]
        F --> AD[admit_message and route_frame]
        F -. "ShuttingDown echo" .-> R
    end
    S --> E
```

- **One stream for each connection.** The dialer opens one bidirectional stream and writes velo frames on it with the TCP frame codec. One stream keeps the order of the messages on one connection, that is on one lane. Ordered handlers and batched streaming rely on that order. Several streams would remove head-of-line blocking after a packet loss, but they would also reorder the messages of one peer without the caller choosing it. Lanes (below) reorder only across lanes, and the caller picks the lane for each ordered flow.
- **Shutdown waits for acknowledgement.** When a writer stops, even at teardown, it finishes its stream and waits up to 1 second for the peer to acknowledge what it wrote, and then closes its connection. A writer that is blocked because the peer stopped reading is closed by force at 2 seconds instead. The dial sockets close when every writer has finished, or at the latest after 2 seconds. A QUIC close discards unacknowledged data, which TCP would still deliver after a close. `Transport::closed()` waits for this, and `Velo::shutdown` waits for `closed()`, so a process can exit when `Velo::shutdown` returns.
- **The reverse direction carries only drain echoes.** The listener writes a `ShuttingDown` frame back on the same stream when it refuses a request during drain. The dialer reads it with the same code as TCP.
- **The certificate is pinned.** Each transport makes a self-signed certificate and puts its SHA-256 fingerprint in its `WorkerAddress` entry. A dialer accepts only that certificate and checks the TLS 1.3 handshake signature. A different listener on a reused port fails the handshake.
- **Lanes are separate connections.** With `lanes(n)`, the dialer keeps up to `n` connections to each peer, one for each lane that it sends on, each from its own UDP socket. One QUIC connection does its packet and crypto work on one task, so it is bound to about one core. Lanes spread that work over more cores. `send_message` uses lane 0, so ordinary traffic keeps one ordered channel for each peer.
- **Each server socket has its own port.** `server_endpoints(n)` binds `n` UDP sockets, each on its own port, and the `WorkerAddress` entry lists the ports. A dialer sends lane `k` to socket `(offset + k) % n`, where `offset` comes from the dialer's own certificate. So the lanes of one dialer land on different sockets, and the peers are spread over the sockets too. Each socket has its own quinn endpoint driver, receive queue and buffer ceiling. The lanes of a dialer are spread evenly, so a socket can carry two lanes: 8 lanes into 4 sockets moved as much as into 8. The default is 4. Each socket costs a port, a quinn endpoint and its buffers. A peer that does not list ports is dialed on its one advertised port for every lane.
- **Dial sockets are separate.** Dials use their own sockets on ephemeral ports, one for each lane, so each lane has its own endpoint driver for its replies.
- **UDP buffers are checked.** The transport requests 8 MiB receive and 4 MiB send buffers on each socket, reads back what the kernel granted, and logs a warning when `net.core.rmem_max` or `net.core.wmem_max` clamped the request. A clamped UDP buffer shows up later as dropped datagrams, not as an error.
- **Packets are at most 6550 bytes.** quinn sends up to 10 packets in one GSO batch, and a larger packet makes the batch exceed the UDP datagram limit. The batch is then lost with no error. `max_mtu` is lowered to 6550.
- **quinn 0.11.12 is the minimum.** It pulls quinn-proto 0.11.18. Older quinn-proto can fail an ordered, lossless stream of many small chunks with `too many gaps in stream buffer`.

For the tuning settings and the measured cost against TCP, see [QUIC performance](../operations/quic-performance.md).

## Frame transports for streams

Streams without the mux use a per-stream transport, which a node opts in to. TCP is the default. gRPC is available with the `grpc` feature. See [Streaming](streaming.md).

## Add a transport

- For an in-tree transport, follow the procedure in the project `CLAUDE.md` under "Adding a new in-tree transport".
- For a transport in another crate, see [Write an out-of-tree transport](../guides/out-of-tree-transport.md).
