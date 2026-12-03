# Messaging

The messenger sends active messages. An active message names a handler on a remote instance. That handler runs when the message arrives.

## Four patterns

The patterns differ in what the caller waits for.

| Pattern | Builder | The caller waits for | Returns |
|---|---|---|---|
| Fire-and-forget | `am_send` | The transport to take the message | `()` |
| Sync | `am_sync` | The remote handler to finish (ack or nack) | `()` or the handler error |
| Unary | `unary` | The response bytes from the remote handler | `Bytes` |
| Typed unary | `typed_unary::<T>` | The response from the remote handler, deserialized | `T` |

All four builders work the same way. Get a builder from the `Velo` instance, attach a payload, name the destination instance, then call `.send().await`.

```rust,ignore
// Fire-and-forget. Delivery is best effort.
node_a.am_send("notify")?.payload(&event)?.instance(b).send().await?;

// Sync. Returns when the handler finishes.
node_a.am_sync("process")?.payload(&job)?.instance(b).send().await?;

// Unary with raw bytes.
let reply: Bytes = node_a.unary("ping")?.raw_payload(Bytes::new()).instance(b).send().await?;

// Typed unary. Payloads are JSON (serde_json).
let reply: MyResponse = node_a.typed_unary::<MyResponse>("rpc")?.payload(&req)?.instance(b).send().await?;
```

To send over one transport and no other, name it with `.transport(key)`, or with `.route(route)` from `Velo::transport_route`. See [Choose the transport for a send](transports.md#choose-the-transport-for-a-send).

A payload that is larger than the large-payload threshold does not travel in the message. The messenger stages it with [rendezvous](rendezvous.md) and sends a handle. The receiver pulls the bytes before the handler runs, unless the handler defers them ([Deferring a large payload](#deferring-a-large-payload)).

## Timeouts

velo puts no deadline on a request. A sync or unary call waits until the remote answers or the send fails. To bound the wait, set `.timeout(d)` on an `am_sync`, `unary`, or `typed_unary` builder.

```rust,ignore
use std::time::Duration;
use velo::RequestTimeout;

match node_a.unary("ping")?.timeout(Duration::from_secs(2)).instance(b).send().await {
    Ok(reply) => { /* the answer */ }
    Err(e) if e.is::<RequestTimeout>() => { /* no answer in time */ }
    Err(e) => return Err(e),
}
```

The clock starts at `send()`. It covers the wait for a response slot, discovery, the handshake, the send, and the answer. When the time runs out, the call fails with `RequestTimeout`. Every other error is a failed send or an error from the remote. Only awaiting the result is bounded, not `admitted()`.

At expiry, the call gives back its response slot, also when the caller keeps the result. A reply that arrives later is discarded. The remote can still run the handler. A call without `.timeout` makes no timer.

When the request's payload is staged, the timeout also bounds the receiver's fetch of it. At expiry the receiver gives up the fetch and its response slot, the handler does not run, and the sender frees the payload. A handler that defers the payload runs before the fetch, so for it `take_payload()` fails at expiry instead ([Deferring a large payload](#deferring-a-large-payload)). See [Transparent staging](rendezvous.md#the-fetch-has-a-deadline).

A remote that forgot the caller still answers when it has a discovery backend. Replies go through the remote's own peer table, over the transport the request came in on but not over the connection of the request. When the reply's peer is not in that table, the remote resolves it with `PeerDiscovery::discover_by_worker_id`, registers it, and sends. Each miss runs its own lookup. A send that names an instance the table does not hold resolves the same way, through `discover_by_instance_id`, unless it also names a transport: such a send fails at once with `PeerNotRegistered`. A send that names a transport and a worker the table does not hold resolves the worker first, then checks the transport.

The lookup is bounded by `VeloBuilder::reply_lookup_timeout`, 5 seconds by default. A bound too large to add to the clock, such as `Duration::MAX`, gives the lookup a 30 second bound instead. Any other bound is used as given. It applies only on a miss: a reply whose peer is still in the table is a table lookup with no timer. The bound ends a lookup that is still waiting on discovery. When it does, or when discovery cannot find the peer, the remote reads its peer table again. If a `_hello` or a `register_peer` brought the caller back meanwhile, the reply is sent. Otherwise the remote logs and counts the miss and sends nothing. It cannot reach the caller, so the caller waits for its own `.timeout`. A lookup lives in the future of the reply or send that needs it, so it ends when that future ends, and its place among the lookups comes free. A peer it registered stays in the peer table for later sends. The bound is the remote's own, not the caller's, and the caller may still be waiting. So once discovery has answered, the reply is sent, also when the answer is read after the bound or a transport registers the peer after it. The handler that owes the reply does not wait for the lookup. The reply finishes on a task of the node's tracker, so an ordered handler's lane goes on to its next message, and a graceful shutdown waits for the task. Each transport registers the found peer synchronously, and the bound does not interrupt that.

A node runs at most 64 of these lookups at once. A miss past that waits for a free place inside its own bound, and a miss that gets its place after the peer was registered asks nothing. At most 1024 misses wait; one more is refused at once, so a peer cannot make the node hold misses without limit. They bound how many run at once, not how many run in all: each miss that reaches discovery before the peer is registered asks once, so a burst of 256 misses can make 256 asks, 64 at a time. Lookups for one peer are not shared: sharing needs a table of waiters, and its cancellation and teardown rules cost more than the lookups they save. The cap does not cover discovery calls made elsewhere, such as an event subscription that resolves its owner.

A send that misses, by worker or by instance, is bounded by the call's own timeout instead. At that timeout the caller has given up, so the handler must not run for it. When the timeout passes before discovery answers, the lookup ends and the send is not made. An answer that comes after the timeout registers nothing and sends nothing. When a transport registers the peer after the timeout, the peer stays in the peer table, but the send is not made. The call resolves to `RequestTimeout`, also when the caller waited in `admitted()` first; `admitted()` itself reports the failed lookup. Only a lookup that the timeout ended reads as `RequestTimeout`; any other failed send keeps its own error, whenever it is read. The handshake that follows keeps its own timeout, as before: a send whose handshake ends after the call's timeout is still made.

Discovery is trusted. A request carries only its sender's worker id, a 64-bit hash of the instance id, so a reply that misses can only ask discovery for that worker id. The node checks that the answer has the worker id it asked for, registers that instance, and sends; an answer with another worker id is refused and nothing is sent. It checks nothing else. If discovery holds a different instance with the same worker id, that instance gets the reply and its payload, and the real caller waits for its timeout. Discovery is where this is mostly stopped: the filesystem backend and the hub's stores refuse to register an instance whose worker id another instance holds, when they can already see that earlier registration. Two registrations that race, such as two filesystem handles that register at the same moment, can both succeed. The NATS backend has no such check; there, two instances with one worker id both answer a lookup, and the first answer wins. The node itself does not defend against a collision; to do so, the request would have to carry the sender's instance id.

An event completion sent to a requester the table forgot is looked up as a reply is, within the same reply bound. The requester may still be waiting, so an answer read after the bound is used, and when the lookup fails the table is read again.

A send with no timeout still has a bound on its lookup: 30 seconds, the same as its handshake. And every lookup ends when its node tears down: the send fails then, its place comes free, and a discovery answer that comes afterwards registers no peer.

Without a discovery backend nothing changes: the miss is logged and counted, no reply is sent, and the caller waits until its own timeout. So a call to a remote that called `unregister_peer` on the caller and publishes no discovery record waits until its timeout, and without a timeout it waits for ever.

A reply over the frame limit of the transport it takes fails the call with an error. See [Replies follow the request](transports.md#replies-follow-the-request).

## Handlers

You register a handler by name. Each handler kind has a sync form and an async form.

```rust,ignore
use velo::{Context, Handler, TypedContext};

// Sync unary handler that returns raw bytes.
node.register_handler(Handler::unary_handler("ping", |_ctx: Context| Ok(Some(Bytes::from("pong")))).build())?;

// Async typed handler. The input is deserialized and the output is serialized.
node.register_handler(
    Handler::typed_unary_async("add", |ctx: TypedContext<AddRequest>| async move {
        Ok(AddResponse { sum: ctx.input.a + ctx.input.b })
    })
    .build(),
)?;

// Async fire-and-forget handler.
node.register_handler(Handler::am_handler_async("notify", |ctx: Context| async move { Ok(()) }).build())?;
```

The handler context holds the payload, the message headers, and the messenger (`ctx.msg`). A handler can use the messenger to send messages, register handlers, or wait for events. `ctx.sender_worker_id()` is always available. `ctx.sender_instance_id()` returns the `InstanceId` of the sender after its handshake is complete.

Handler names that start with `_` are reserved for system handlers.

## Deferring a large payload

A handler that refuses a large request on its size or its own load does not need the bytes. Build it with `defer_large_payload()`, and it runs before the receiver pulls them:

```rust,ignore
let handler = Handler::unary_handler_async("generate", |mut ctx: Context| async move {
    if ctx.payload_len().is_some_and(|len| len > room()) {
        anyhow::bail!("busy");
    }
    let request = ctx.take_payload().await?;
    serve(request).await
})
.defer_large_payload()
.build();
```

For a deferred payload, `ctx.payload` is empty, `ctx.payload_len()` is the size the sender declared, and `ctx.take_payload()` pulls the bytes. For a payload that travelled in the message, or one the receiver fetched before the handler ran (see below), `payload_len()` is `None` and `take_payload()` returns `ctx.payload`. The same handler code serves both.

The rules:

- **Take it before the handler returns.** The sender frees the payload when the reply arrives ([The sender frees on reply](rendezvous.md#the-sender-frees-on-reply)). A take after the handler has returned fails without asking the sender, and so does a second take. A take that is still running when the handler returns, in a task the handler spawned, ends with an error.
- **The fetch keeps the caller's deadline.** It ends at what is left of the bound the message got when the receiver took it off its queue, as a fetch before the handler does ([The fetch has a deadline](rendezvous.md#the-fetch-has-a-deadline)). Teardown ends it too. A take without a deadline asks the sender to end its lease when no pull renews it for 30 s, so a take that the handler drops does not keep the payload staged.
- **`max_concurrent_fetches(n)` caps the handler's fetches.** A take while `n` are running fails at once with `FetchLimitReached` and fetches nothing. The handler turns it into a refusal. It counts fetches, not bytes.
- **Only `am_sync` and unary calls are deferred.** A fire-and-forget message has no reply to free its payload, so the receiver pulls it before the handler runs. A typed handler deserializes its input before it runs, so it cannot defer.
- **The size is the sender's claim.** The fetch still enforces `VeloBuilder::staged_payload_max`, and a take over it fails with the error that names both sizes.

The size travels in the `_rv_len` header beside the handle. A sender leaves it out when the message's headers have no room for it under their 16 KiB limit, and an older sender does not write it. Such a message costs one `_rv_metadata` call to the sender before the handler runs. When that call fails, the receiver fetches the payload before the handler runs, as for a handler that does not defer, within what is left of the fetch's bound. A draining sender refuses `_rv_metadata` but still serves the fetch, so its payload still arrives. If the fetch fails as well, the caller gets the fetch's error. The handler that was registered when the message arrived gets it, even if its name is registered again during that call.

Before this, a saturated worker pulled each large request in full and then refused it. It could not free a payload it had not pulled, because a free needs the lease that a pull gives. A release message that needs no lease was rejected: it is a wire change, and the reply already tells the sender that the receiver is done.

## Dispatch modes

| Mode | Behavior |
|---|---|
| `.spawn()` (default) | One task for each message. Two messages from one peer can run in either order. |
| `.ordered()` | One lane for each sending instance. A lane handles its messages in arrival order. Different senders run in parallel. |
| `.ordered_global()` | One lane for all senders. This gives total order and no parallelism. |
| `.ordered_with(OrderedConfig)` | Ordered dispatch with an explicit configuration |

`.max_concurrent(n)` limits how many lanes run the handler at the same time. A lane takes the permit for each message inside the lane, so the limit does not change the order in a lane. The builder rejects `0` because it would stop every lane.

```rust,ignore
let h = Handler::typed_unary_async("bulk", bulk)
    .ordered_with(
        OrderedConfig::by_sender()
            .with_idle_lane_ttl(Some(Duration::from_secs(300)))
            .with_max_queue_depth(Some(100_000))
            .with_overflow(OverflowPolicy::Reject),
    )
    .build();
```

Ordered dispatch has these limits:

- **It keeps order. It does not create order.** If a peer uses more than one transport, or a connection drops and reconnects, the arrival order was already lost before the messenger saw the messages.
- **Large payloads are not ordered.** A rendezvous-staged message resolves before dispatch. The dispatcher logs a warning once when it sees one. A deferred payload keeps its place when its sender declares its size.
- **Lane queues have no hard bound.** `max_queue_depth` is a soft limit for each lane. It drives `OverflowPolicy`. It does not bound the channel. One slow peer cannot cause the messages of other peers to be shed.
- **A unary handler serves one request at a time for each sender.** A client that makes 100 concurrent calls gets them one after the other.
- **Idle lanes stop.** A lane with no messages for `idle_lane_ttl` (30 s by default) stops, so short-lived peers do not leak tasks.

Watch `velo_messenger_ordered_lane_depth` and `velo_messenger_ordered_lane_wait_seconds` to find a lane that falls behind. Under `OverflowPolicy::Reject`, `velo_messenger_dispatch_failures_total{reason="ordered_lane_shed"}` counts the shed messages.
