# Rendezvous and RDMA

Rendezvous moves a large payload by handle. One instance, the *owner*, stages the bytes in a `DataAnchor` and passes its `DataHandle` to readers by any means: a message field, an event, or a typed response. Each reader then reads the bytes from the owner. The reader drives every read. The owner only answers.

The bytes move on one of two paths. The **chunked path** works everywhere and pulls the payload in messages of at most 512 KiB. The **RDMA path** lets the reader's NIC read the owner's memory with UCX GETs: one GET for an anchor in the owner's arena, and one GET per chunk through [bounce buffers](#bounce-buffers) for a payload that does not fit an arena. The owner decides the path for each read, and a caller writes the same code for both.

The RDMA path needs the `ucx` feature on Linux. See [Run rendezvous over RDMA](../guides/ucx-rdma.md) for the build and the runtime setup. See [RDMA performance](../operations/rdma-performance.md) for measured numbers, and [RDMA design](../development/rdma-design.md) for why the design has this shape.

## The API

| Call | Side | Effect |
|---|---|---|
| `velo.data_anchor(bytes)` | owner | Stage the bytes. They go into the RDMA arena when it has room, with one copy. Otherwise the anchor keeps the `Bytes`, with no copy. |
| `velo.data_anchor_buf(len)`, then `buf.seal()` | owner | A buffer to write the payload into, from the arena when it has room. Its bytes start unset, so write every byte. `seal` makes it an anchor with no copy. |
| `anchor.handle()` | owner | The `DataHandle` that readers read with. It is `Copy`. |
| `anchor.hand_off(ttl)` | owner | One more reference, as an `OwnedHandle` that ends at its deadline. |
| Drop the `DataAnchor` | owner | End the owner's reference, on any thread and with no runtime. |
| `velo.get(handle)` | reader | A read that holds no reference. Another hold must keep the bytes until it attaches. |
| `velo.take(owned)` | reader | A read that gives up the reference `owned`. After a read that may have used RDMA, the owner drops it before the read returns. A read by chunks returns first, and the owner drops it after. |
| `velo.ref_handle(handle, ttl)` | reader | A new reference, as an `OwnedHandle` that ends at its deadline. |
| `velo.renew(&owned, ttl)` | reader | Move the deadline of a reference to `ttl` from now. It can move earlier. |
| `velo.release(owned)` | reader | Give up a reference without a read. |

A read runs when its caller says where the bytes go:

- `.bytes()` returns `Bytes`.
- `.pinned()` returns a `PinnedBuf` in the reader's arena, with no copy out.
- `.write_into(writer)` reads into a `PinnedWriter` from `velo.alloc_pinned_writer(len)`, and returns the writer.

Before it runs, a read takes options: `.timeout(bound)`, `.max_len(max)` and `.transport(key)`. `max_len` refuses a longer handle before any call, because the handle carries the length. A read of this instance's own handle makes no call.

A failed `get` returns a `ReadError`. A failed `take` returns a `TakeError`, whose `owned` field gives the reference back unless the owner answered `NotMine` or `NotFound`. A `take` that is dropped before it ends gives nothing back, and its reference can stay at the owner until its deadline. A failed `write_into` gives the writer back. A read that timed out after the owner granted its attach can keep it: the read then frees the writer once no GET writes it. If the read wrote the writer, it sets the writer's first bytes, as many as the payload is long, to zero before it gives the writer back. So no unconfirmed byte reaches the caller.

An `OwnedHandle` is neither `Copy` nor `Clone`, because two copies would release one reference twice. It crosses to another process only as text: `owned.into_wire()` consumes it, and `OwnedHandle::from_wire(&text)` reads it back. Dropping one sends nothing. Its deadline ends the reference.

## Holds

An anchor's bytes stay while a hold keeps them. There are three kinds:

| Hold | Made by | Deadline | Ends by |
|---|---|---|---|
| The owner's reference | `velo.data_anchor`, held by the `DataAnchor` | None | Dropping the `DataAnchor` |
| A handed-off reference | `anchor.hand_off(ttl)`, `velo.ref_handle(handle, ttl)`, or a [transparent send](#transparent-staging) | Its time to live, at most a year. `velo.renew` moves it. | A `take`, `velo.release`, or the deadline |
| An attach | Each remote `get` or `take`, inside velo | The attach timeout, 30 s by default. Renewals, chunk pulls and fills move it. | The read's `_rv_done`, or the deadline |

The rules:

- A new attach or reference needs a live reference. An anchor with no live reference is hidden: a new attach or reference gets `NotFound`, and nothing can give it a reference again.
- The owner frees the bytes when the anchor has no live reference and no live attach. A read that attached before the anchor was hidden reads to its end.
- A hold ends at its deadline. Every call compares the deadline with the clock, and the sweep only frees what has ended. So a renewal after the deadline fails even before the sweep runs, and an ended hold never comes back.
- A call reads the clock after it takes the anchor's entry. The calls on one anchor then see the time move forward in the order they hold the entry.
- A release names one hold. A second release, or a release of an unknown hold, changes nothing.
- An attach that ends at its deadline ends only itself. It never ends a reference.
- A `take` drops only its own reference. Another reader's attach keeps the bytes until that reader's done.

A read holds an attach, not a lock, and it cannot hold the bytes past a deadline once its reader stops. Before 0.23.0, a reader held a lease, and the owner reaped a lease that nobody renewed by dropping a reference. The reap could not tell whose reference it dropped, so an idle reader could free the owner's own data.

### Why a GET waits for the owner's answer

An attach ends at its deadline, and its arena range can then go to a new anchor at once. A GET that runs late reads the new anchor's bytes, and the NIC does not tell the reader. So a reader returns the bytes of a GET only after the owner answers that the attach was alive.

That answer proves that the GET read this anchor's bytes when these rules hold:

1. Hold ids never repeat. Each is a UUID v7.
2. An ended hold never comes back.
3. A GET that succeeds covers every byte at its offset, and the reader sends its done only after the GET completed.
4. Nothing frees, moves or rewrites the bytes under a live hold.
5. The GET goes to the UCX worker incarnation that granted the attach.

The owner grants the attach before the reader posts the GET, and it answers `Alive` only while the attach is live. By rule 2 the attach was then live from the grant to the done, and by rule 3 the GET ran inside that span. By rule 5 it read the granting owner's memory, and by rule 4 that memory did not change. Rule 1 makes the attach the one this reader got for this anchor. The owner decides the answer, ends the attach, drops the reference of a `take`, and records the answer while it holds the anchor's entry.

Rule 5 is needed because a peer's instance id can register again with a new UCX worker. The messenger can then still reach the old process while a GET goes to the new one, and software RMA reads the new process's bytes at the same address.

A chunk needs no such answer. Each pull checks that the attach is live and holds the anchor's bytes until the chunk has its own copy, so a chunk never reads reused memory.

Rejected: a grace period before an ended attach's range is used again. A reader can stall between any check of its clock and its GET, so no grace period is long enough.

Two ways to skip the wait are not built. They wait for a measurement of what the wait costs:

- A checksum in the data. It costs a pass over every byte at both ends.
- The reader's own clock: return the bytes when the GET completed a margin before the attach's deadline. That needs bounded clock drift, and an attach that never ends before its deadline except by its own done.

## The handle

A `DataHandle` names three things: the owner's `InstanceId`, an anchor id, and the length of the payload in bytes. The anchor id is a UUID v7, so no two anchors share one, in one process or across processes. Each request to the owner carries the handle, and the owner checks it before it touches an anchor:

1. A handle that names another instance is refused with `NotMine`, which names the instance that answered.
2. A handle whose id is not staged here, or whose length is not the staged length, is refused with `NotFound`.
3. While the owner shuts down, a new attach is refused with `ShuttingDown`. The anchor lives on, so a `take` keeps its reference.

The attach id names the read in each `_rv_chunk` and `_rv_done`, and the owner serves a chunk only for a live attach of that anchor. The reader checks the length the owner states in its answer against the handle before it reads.

Before 0.23.0, a handle held the owner's `WorkerId` and a slot id from a counter that started at 1 in each process. The owner looked up the slot id only. A request that a stale route delivered to a process that replaced the owner at the same address therefore found the replacement's own slot, and read its bytes.

The handle has two wire forms. Each starts with its version, 1:

- Serde writes `{v, owner, id, len}`. A velo 0.22 decoder expects `{hi, lo}`, and it refuses this form in JSON and in the map and array forms of MessagePack.
- `Display` writes `v1.<owner>.<id>.<len>`, with each UUID as 32 hex digits. `FromStr` reads it back. Because the text starts with a letter, the 0.22 parser (a `u128` parse) refuses it. A 0.22 handle is a bare number, and `parse` returns `ParseHandleError::Legacy` for it.

The text form of an `OwnedHandle` adds the reference id. The `_rv` header of a [transparent send](#transparent-staging) carries it.

Rejected: decode both forms in 0.23.0 and serve 0.22 handles. That keeps the slot counter that a stale route can hit, for one more release.

The owner registers eight handlers: `_rv_attach`, `_rv_renew`, `_rv_done`, `_rv_chunk`, `_rv_fill`, `_rv_ref_add`, `_rv_ref_drop` and `_rv_ref_renew`. The control plane uses JSON over ordinary messenger calls, so any transport carries it.

## One read, both paths

A remote read has three steps. `_rv_attach` makes the attach, and its answer says how the bytes move. Then the bytes move. Then `_rv_done` ends the attach.

```mermaid
sequenceDiagram
    participant R as Reader
    participant O as Owner
    participant NIC as Reader NIC
    R->>O: _rv_attach {handle, rdma offer, cached arena}
    O-->>R: grant {attach_id, deadline_ms, receipt_window_ms, len, chunk_size, place}
    loop every 30% of the deadline, until the done
        R--)O: _rv_renew {owner, attaches}
    end
    alt place is Arena
        R->>NIC: ucp_get_nbx(base + offset, len, arena key)
        NIC->>O: one-sided read of the owner's arena
        alt the GET fails
            R->>O: _rv_chunk {attach_id, index}, for every chunk
        end
        R->>O: _rv_done {attach_id, Read, drop_ref}
        O-->>R: Alive or Ended
    else place is Bounce
        loop for each chunk j, with c buffers
            R->>O: _rv_fill {attach_id, buffer j mod c, chunk j}
            O-->>R: Filled {len}
            R->>NIC: ucp_get_nbx(base + buffer offset, len, arena key)
        end
        R->>O: _rv_done {attach_id, Read, drop_ref}
        O-->>R: Alive or Ended
    else place is Chunked
        loop for each chunk
            R->>O: _rv_chunk {attach_id, index}
            O-->>R: chunk bytes
        end
        R->>O: _rv_done {attach_id, Chunks, drop_ref}
    end
```

One task per read runs the whole transfer, the attach included, and owns the destination. A caller that stops waiting frees nothing that the transfer can still write.

### The done and its answer

The done reports how the read ended:

- `Read`: a GET was posted, or may have been. The reader waits for the owner's answer before it uses the bytes, also after it read them again by chunks.
- `Chunks`: every chunk arrived, and no GET was posted. The reader returns the bytes at once, and its task sends the done after.
- `Abandoned`: the reader gave up. It uses no bytes, and a `take` keeps its reference.

The owner answers `Alive` when the attach was live, `Ended` when its deadline had passed, and `Unknown` when it has no record of the attach. After a `Read`, `Alive` returns the bytes, and a `take` drops its reference. `Ended` discards the bytes and fails the read with `ReadError::AttachLapsed`. A retry can succeed. `Unknown`, or no answer, fails it with `ReadError::Indeterminate`, and a `take` may have lost its reference all the same. A read whose runtime stops after its done was sent fails the same way. A complete `Chunks` read drops the reference of a `take` whatever the answer, because each chunk was copied under a live attach.

A done that gets no answer is sent once more, the same request. Both tries share one deadline: the receipt window, and what is left of the read's timeout while the caller waits. A pull or a GET can end after the read's timeout has passed, so no time is left for the answer. The caller then gets `ReadError::TimedOut` at once, and a `take` keeps its reference. The done still goes, as `Abandoned`, on the receipt window, so the owner ends the attach. The first try waits at most half the receipt window, and at least 100 ms, so the second reaches the owner while it still keeps the answer. The owner keeps the answer to a done of an RDMA attach for its receipt window, 30 s by default, and gives it again to the same request. Another request for the same attach gets `Unknown` and changes nothing. An attach that ended at its deadline records that, so the first done after it gets `Ended`. Only an RDMA attach leaves such a receipt, because only it can carry a GET.

Every call the reader waits on has a deadline: what is left of the read's timeout, or 30 s when the read has none. A unary call has no deadline of its own, so an owner that never answered would hold the read for good.

### Renewals

One task per instance renews every live attach, at 30% of the deadline that its grant states: 9 s of the default 30 s. So one renewal can be lost and the next still arrives in time. A chunk pull or a fill moves the deadline too.

The task renews the attaches of one owner over one route in one round. A round splits them into calls that fit the route both ways. A request fits the route's eager budget, so it is never staged. A reply fits the room that the owner stated for the attach's answers, even when it names every attach ended. No call passes 64 KiB. Each call has a deadline of one interval, and the next round of a group starts once each call of the last one is answered or timed out. A stalled owner therefore holds up only its own group. When not even one attach fits a call, the round sends nothing, and the task warns once for the group. A read by chunks then keeps its attach alive with its pulls.

A renewal answer that says an attach ended stops that read's chunk pulls. A read whose pulls stopped short sends an `Abandoned` done and waits for its answer. `Ended` or `Unknown` fails the read with `AttachLapsed`. `Alive`, or no answer, fails it with `ReadError::Transport` and the pull's error. The owner keeps no receipt for a chunked attach, so a done after the sweep ended the attach gets `Unknown`.

The task runs only while an attach is live or a call is out.

### Where these tasks run

By default they all run on the application's runtime. Under `TaskRuntime::Dedicated` they divide:

- On velo's runtime: the owner's handlers, the renewals, the fetch of a staged message, and the message that drops a reference. A message of velo's own then arrives, and a drain that waits for it ends, while the application holds every worker. A read by chunks whose caller left is not renewed: its transfer can wait for a worker before it ends the attach, and renewals would keep the attach for that long. The attach then ends at its deadline at the latest. A read over RDMA whose caller left is renewed until its transfer runs, because a GET that it posted can still be in flight. If the application holds every worker then, the owner keeps the bytes, and its shutdown waits, until a worker is free.
- On the application's runtime: the transfer of a `get` or a `take`, and the sweep. A transfer copies the bytes that the application asked for. The sweep drops payloads, whose owners can be the application's code. A late sweep only keeps memory longer, because every call compares the deadline itself.

A copy of more than 1 MiB out of the arena runs on a blocking thread of the same runtime. velo's runtime can have one thread, and its heartbeats would wait for the copy.

`lib/velo/src/rendezvous/reader/tests/application_stopped.rs` tests the first group with an application runtime that does not run.

## When the owner answers RDMA

The owner answers with an arena place or a bounce place only if every check below passes. The checks run in this order. Each refusal increments `velo_rendezvous_rdma_path_total{path="chunked", reason=...}` on the owner.

| # | Check | Reason label on refusal |
|---|---|---|
| 1 | The reader sent an RDMA offer. | `no_offer` |
| 2 | This instance has an RDMA arena: UCX was added with `add_ucx_transport`, and the arena is mapped. | `not_configured` |
| 3 | The RDMA path is on at this owner (the kill switch is off). | `kill_switch` |
| 4 | The anchor is in the arena, or the offer says `bounce` and this owner has bounce buffers on. | `not_pinned` |
| 5 | The payload is at least `rdma_min_bytes` (64 KiB by default). | `below_min` |
| 6 | The offer names the backend this owner serves (`"ucx"`). | `no_offer` |
| 7 | The owner is not draining. Teardown destroys its UCX worker, and a GET still running then fails. | `draining` |
| 8 | An anchor in the arena is in the arena of that backend. | `not_pinned` |
| 9 | An anchor on the heap gets one of the owner's bounce buffers or more. | `pool_exhausted` |
| 10 | The answer, with the place and the arena's key, fits the route that it goes back on. | `route_too_small` |

Check 7 comes after the facts about the configuration and the anchor, so `draining` counts only the attaches that the drain changed. A heap-staged anchor on a draining owner still counts as `not_pinned` when its reader offered no bounce buffers.

An arena place names the offset of the anchor in the owner's arena and the incarnation of the owner's UCX worker. The first answer to a reader also carries the arena's base, length and packed key. The reader keeps them by owner and incarnation, and names the incarnation it holds in later attaches, so the owner leaves them out. An answer that names an incarnation the reader does not hold sends the read to chunks under the same attach (`decode_error`). A bounce place carries the same incarnation and metadata (see [Bounce buffers](#bounce-buffers)).

The owner sizes the answer before it makes the attach. An answer over the route's limit would be replaced by an error that names no attach, and no reader could end that attach. So an arena answer that does not fit becomes a chunked one, and a chunked answer that does not fit is refused.

### What the reader offers

The reader builds its offer from local facts. It asks the owner nothing.

- This instance has an RDMA arena, and the arena has room for the payload now, or a bounce buffer is free. Otherwise the reader counts `pool_exhausted`. A `write_into` skips the room check, because the GET lands in the writer's own arena space.
- The kill switch on this instance is off.
- The offer says `bounce` when this instance has bounce buffers on. Only then can the owner answer with a bounce place.
- For an unnamed read, the owner is registered on the transport that owns the RDMA registry. For a named read, the named transport is that exact transport. Any other named transport records `no_offer` and pulls chunks over the named transport.
- No GET to this owner was refused before because UCX has no native GET to it, as over a TCP-only lane (`no_native_get`). See [No RDMA rendezvous over a TCP-only lane](../appendix/limitations.md#no-rdma-rendezvous-over-a-tcp-only-lane).

The GET uses this reader's own UCX endpoint to the owner. Comparing against the transport that owns the RDMA registry, rather than the literal `"ucx"` backend key, keeps a plain messaging UCX transport apart from an `add_ucx_transport` instance under a custom key. For unnamed reads, that transport does not have to be the primary transport. The expected deployment is a TCP control plane with UCX beside it. The owner checks the backend kind of an offer (check 6 above), not the transport that the attach came in on. So on nodes with more than one UCX transport, both peers must give the RDMA registry to the transport with the same key: an arena key is valid only on an endpoint to the UCX worker that made it.

An unnamed read looks up an owner it does not know through discovery before it builds its offer, so the first `get` can take the RDMA path. Without discovery, a `get` to an unknown owner fails, as any send to it does.

### Which transport carries the chunks

Every remote read pins its transport route once, before `_rv_attach`. The reader sends the attach and each pull on that route and on no other. An RDMA GET is not a messenger frame. It runs on the UCX transport that owns the RDMA registry. For a named read that is the pinned route. For an unnamed read it need not be: a read pinned to TCP still runs its GET over UCX (see [What the reader offers](#what-the-reader-offers)). Replies to the attach and the pulls are strict only for named reads, marked with `_rv_strict=1`: they go back on the arrival transport, or the owner tries a short error reply in their place, over its fallback transport and cut to fit it. If that reply cannot be sent either, nothing reaches the reader, and the call ends at its deadline. Replies for unnamed reads follow `Route::Reply` and may fall back to the owner's primary.

A done, a renewal and a reference drop carry no payload bytes, so they can leave the route. Each goes on the pinned route first. When this node no longer has the owner on that route (`NotServedByPeer`), it goes once more with no route, over the owner's primary. A hold must not depend on one route: the GET of an unnamed read can outlast its pinned route. Any other failure keeps the route. A done that gets no answer is sent again the same way, because the owner answers the same request the same way. The test `a_renewal_leaves_a_pinned_route_that_the_owner_lost` pins the move off a lost route, and `a_lost_release_is_sent_again_and_drops_only_its_reference` pins the second send of a lost done.

- **Unnamed read.** The reader pins its current primary transport for the owner, and discovers the worker first when discovery is configured. A registration change during the read does not move later pulls onto another transport. A node with QUIC alone reads, and is read from, over QUIC, and no RDMA offer is made to or by it. Two nodes beside it that each add TCP before QUIC use TCP between them, and RDMA if both have UCX. Each node uses its own order, so both must add TCP first. The test `a_quic_only_node_stages_over_quic_while_its_peers_use_rdma_between_them` in `lib/velo/tests/rendezvous_long_haul.rs` pins this.
- **Named staged read.** When a named send stages its payload, the sender encodes the transport key in `_rv` as `<token>@<key>`. The receiver parses that key, resolves it locally, and sends every call of the read on it. If the receiver lacks that transport, or does not have the owner registered on it, the read fails without falling back to the primary. A receiver advertises support by listing `velo.routed-fetch/1` in `PeerInfo.capabilities`, not in `WorkerAddress`: transports read address entries as endpoints, so a transport that accepts opaque endpoint bytes took an address marker as an endpoint and changed primary selection. A registered peer keeps the capability when a later record of it does not list it. An instance id is one running process, and the capabilities of a process are fixed in its build. So a record without the capability is an incomplete record, not a peer that lost it. A sender talking to a peer without that capability refuses with `WouldStage` before it stages anything. See [Transports](transports.md).

## A failed GET reads by chunks

When the reader cannot GET, it reads every byte again by chunks, under the same attach. It waits first until no GET can still write the destination, because a failed GET may have written part of it. Then it pulls from chunk zero and overwrites the whole result. The failures and their reason labels:

| Failure | Reason label |
|---|---|
| The reader holds no arena key for the owner's incarnation, or the place does not fit the arena. | `decode_error` |
| The reader cannot get a destination in its arena, or a bounce buffer. | `pool_exhausted` |
| A GET or a fill fails, no endpoint reaches the owner, or UCX refuses the GET because no native GET reaches the owner. | `get_failed` |

The done still reports `Read` when a GET was posted, so the reader waits for the owner's answer. This always works, because an anchor in the arena also serves chunks.

**An anchor in the arena is never RDMA-only.** Readers without UCX, readers below the threshold, and readers whose GET failed all read the same anchor by chunks. The owner does not need to know in advance which kind of reader it talks to.

## Bounce buffers

A payload that does not fit an arena still moves by GETs, through bounce buffers. A bounce buffer is a registered buffer in the arena's mapping, of `rdma_bounce_buffer_bytes` (4 MiB by default). A read moves one chunk of that size through a buffer at a time, with up to `rdma_bounce_buffers` buffers on each side (2 by default, 3 at most). Without them such a payload moves by chunks: on InfiniBand, 4 MiB took 2,816 µs by chunks and 566 µs by one GET (see [RDMA performance](../operations/rdma-performance.md#warm-pair-many-transfers-per-process-pair)).

### The owner's bounce buffers

An anchor on the heap has no address that a GET can read. When the reader's offer says `bounce` and this owner has bounce buffers on, the owner answers with a bounce place, not chunks. The place names the offsets of one buffer or more in the owner's arena, the size of each chunk, and the incarnation, and it carries the arena's metadata as an arena place does. The attach holds the buffers until it ends, so a done, the sweep and the anchor's free each give them back. The owner records `bounce_owner`. With no free bounce buffer, it answers chunks and records `pool_exhausted`.

For chunk j, with c buffers, the reader sends `_rv_fill` for buffer j mod c. The owner copies the chunk into that buffer on a blocking thread, and answers `Filled`. The reader then GETs the chunk from the buffer. A fill moves the attach's deadline, as a chunk pull does.

- The fill of chunk j goes only once the GET of chunk j - c let go of its destination. At teardown a GET can answer before it ends, so its answer is not enough.
- The owner writes a buffer only for a chunk past every chunk that the buffer took. A fill for the chunk the buffer holds writes nothing, and a fill for an earlier chunk is refused. So a late fill never writes over a chunk that a GET can still read.

These two rules keep rule 4 of [Why a GET waits for the owner's answer](#why-a-get-waits-for-the-owners-answer): a buffer holds chunk j from the answer to its fill until the next fill of that buffer, which comes after the GET of chunk j. The done reports `Read`, and the reader uses the bytes only after the owner answers `Alive`.

A fill that fails or gets no answer makes the reader read every chunk under the same attach (`get_failed`), as a failed GET does. A lost fill is not sent again. A fill that answers that the attach ended stops the read, and the done's answer names the failure.

### The reader's bounce buffers

A reader whose arena has no room for the payload GETs chunk j into its own bounce buffer j mod c. A copy then appends each chunk to the result, in order and on a blocking thread, so the result is never set to zero first. The GET of chunk j goes only once the copy out of chunk j - c ended. The reader records `bounce_reader` for an arena place, and `bounce_both` for a bounce place. With no free bounce buffer, it reads by chunks and records `pool_exhausted`.

### One mapping, one key

The bounce buffers are cut from the arena's own suballocator, so a peer reads them with the arena's base and key.

- **Reserve buffers** are cut when the arena is mapped, and kept for bounce buffers alone. The mapping grows by the reserve, `rdma_bounce_reserve_bytes`: one transfer's buffers, 8 MiB, by default. So anchors keep the room they asked for.
- **Temporary buffers** are cut from the arena's free room while every reserve buffer is held, up to `rdma_bounce_temporary_bytes` at one time: a quarter of the arena by default. A released one goes back to the suballocator.

Rejected: a mapping of its own for the bounce buffers. It needs a second registration, and a second key in each answer.

`rdma_bounce_buffers(0)` turns bounce buffers off. The instance then keeps no reserve, offers none as a reader, and answers with none as an owner.

## Staging on the owner

### `data_anchor` and `data_anchor_buf`

`data_anchor(bytes)` copies the bytes into the RDMA arena when the arena can take them. It returns a `DataAnchor`, not a `Result`. If the arena cannot take the bytes, the anchor keeps the `Bytes` with no copy, and the owner records why:

- The arena has no room: `pool_exhausted`.
- The instance has no arena: `not_configured`. An instance with no UCX transport records nothing.
- The kill switch is on: `kill_switch`.

`data_anchor_buf(len)` gives a buffer to write into: arena space when the arena has room, and heap memory otherwise. Its bytes start unset, and arena space can hold what an earlier buffer wrote, so write every byte. `seal` makes it an anchor with no copy. Sealing moves the buffer into the store, so no `&mut` to the bytes survives it. Zero-length data always goes to plain memory, because a GET has nothing to transfer.

Velo does not stage memory that the caller registered. The caller kept write access to it, so its bytes could change while a peer read them. Rejected: keep `register_data_in_region` and `RegionGuard` beside the arena. A caller with its own buffer copies it in with `data_anchor`, or writes it into a `data_anchor_buf`.

### Transparent staging

The messenger stages any payload above 256 KiB through rendezvous and replaces it in the frame with a token: the text form of the `OwnedHandle` that it hands off. The receiver runs a `take` of that reference before the handler runs, so handler code never sees the difference.

The sender stages the payload with `data_anchor`, hands off one reference, and drops the anchor, so the hand-off is the only hold. The reference ends at what is left of the call's timeout, or at the hand-off timeout, 60 s by default, when the call has none. A payload that no receiver reads is freed then. When the receiver's attach lapsed, it reads once more within the same bound, because a `take` keeps its reference after `AttachLapsed`.

The stager runs inside the synchronous `send_message`. The arena is mapped and registered at build, so the stager cuts from it with no registration, from the first send. A send never maps memory, because mapping is an `ibv_reg_mr` whose cost is linear in size. When the arena has no room, the payload stays on the heap, and a reader reads it through the owner's [bounce buffers](#bounce-buffers), or by chunks when none is free.

#### The fetch has a deadline

The receiver fetches the payload with its own calls to the sender. Each call holds one of the receiver's response slots, and the request keeps its drain guard, until the fetch ends. A fetch with no deadline ends only when the sender answers. So a sender that stops answering took one slot from the receiver for each staged request, after its own caller had given up.

The fetch now ends at the first of two bounds:

- **The caller's.** A sync or unary call with `.timeout` sends what is left of it with the token, in the `_rv_budget_ms` header, rounded up from nanoseconds to whole milliseconds. The receiver starts the bound when it takes the message off its queue, so it does not end before the caller's own timer. How much later it ends depends on transit, queueing and scheduling, which nothing bounds. When it runs out, the receiver drops the fetch and sends no reply: the caller has its `RequestTimeout` already, and a reply that raced the caller's timer would replace that with a different error.
- **The receiver's.** `VeloBuilder::staged_fetch_timeout` bounds every fetch on this instance. It covers what carries no bound: fire-and-forget sends, calls without a timeout, and senders from before the header. When it runs out, a sync or unary caller gets an error reply that says the fetch did not finish in time. It does not apply to the items of a stream. A stream item over the threshold is a fire-and-forget batch, so a dropped fetch lost the item with no word to the stream. Its consumer got `SenderDropped` from the stream watchdog about 15 s later, while the producer was still attached.

The bound is a duration and not an instant, because the two nodes do not share a clock. It is its own header because a receiver from before it reads the `_rv` value as a bare number. Such a receiver ignores the new header.

#### The staging headers belong to the send that staged

The receiver takes `_rv` and `_rv_budget_ms` out of a staged message before its handler runs, so a handler never sees them. A handler that passes its headers on in a send of its own therefore passes neither. A forwarded token made the next receiver fetch a payload that was not its message's, and a forwarded budget made it give up at another call's deadline. For a named staged send, the fetch route rides inside `_rv` as `<token>@<key>` instead of a separate header, because a separate header name could collide with an application header.

A staged send writes both headers itself after the tracing propagator and removes any stale `_rv_budget_ms`, so the ones on the wire are its own. A budget without a token means nothing to a receiver, so an eager send needs no such care. An encoder that owned the budget key was rejected: it compared every header key of every send with `_rv_budget_ms`, and it left a forwarded `_rv` in place.

#### What a fetch that gives up leaves behind

A receiver that gives up a fetch, at an error or at its bound, sends a drop of the reference from a background task. If that drop is lost, the reference ends at its deadline: the caller's timeout, or the hand-off timeout. An attach that the receiver made ends at its done, or at the attach timeout. So nothing that a sender stages outlives the larger of those deadlines.

### The receiver's limit

`VeloBuilder::staged_payload_max` sets the largest payload a node takes by a transparent send. The handle carries the payload's length, so the receiver checks it before any call to the sender and before it allocates anything, on both paths. The reader also checks that the length the owner states in its attach answer matches the handle.

A payload over the limit is refused:

- The receiver drops the reference, so the sender frees the staged copy.
- A request that expects a reply fails with an error that names both sizes. Its handler never runs.
- A stream item on the messenger mux ends its own stream with a `TransportError` that names both sizes, and the producer is told to stop ([Batched streaming](batched-streaming.md#a-record-refused-for-its-size)). Other streams from the same peer go on.
- Any other fire-and-forget message is lost, and the refusal is logged.

The limit does not bound a payload under the staging threshold. Such a payload travels inline, in one transport frame, and the frame limit bounds it.

## Reading on the reader

- `.bytes()` GETs into an arena buffer on the reader, then copies into `Bytes`, so the arena space returns at once. When the arena has no room, it GETs through the reader's [bounce buffers](#the-readers-bounce-buffers).
- `.pinned()` returns the arena buffer itself. On the chunked path it copies the chunks into an arena buffer, so the return type is the same on both paths. It cuts the buffer before any call: an instance with no arena refuses the read with `ReadError::Destination`, and an arena with no room refuses it with `ReadError::ArenaFull`.
- `.write_into(writer)` GETs straight into the caller's `PinnedWriter`. It refuses, before any call, a writer from another instance's arena and a writer shorter than the payload.

The read's task owns the destination. If the caller drops the read, the task keeps the destination until no GET can still write it, and then sends a done that reports `Abandoned`. Without this, a dropped read would return the arena space while the NIC still wrote into it. A read's outcome is decided at one point, just before its done is sent. A caller that leaves before that point gets an abandoned done, which keeps the reference of a `take`. After that point the done stands, because the owner may already have acted on it.

## Deadlines and the sweep

An attach lives for the attach timeout, 30 s by default, set with `VeloBuilder::rendezvous_attach_timeout`. A timeout under 1 s rises to 1 s, because the reader renews at 30% of it, and a shorter one would renew faster than a round trip on a loaded host. A grant states the deadline in milliseconds from the answer, rounded down, so a reader never counts on more time than it has.

A reference lives for the time to live it was given, at most a year. A longer one is cut to a year, so a caller that asks for "forever" gets a year, not a refusal from a clock that cannot add the time.

A sweep in the store ends what passed its deadline and evicts old receipts, every 100 ms. It runs only while a deadline or a receipt is pending, so an idle instance arms no timer. Each hold is also filed in a wheel of 10 ms time buckets, at the bucket of its deadline. A sweep takes every bucket that is due, whole, and reads only the holds in them. A renewal writes the new deadline into the anchor and leaves the wheel alone, so a renewal and a pull cost no wheel work. A sweep that meets a renewed hold files it again at its new deadline. A reference renewed to an earlier deadline gets a new key, and the sweep drops the old one. The wheel files a hold at most 60 s ahead, so the key of a reference released early stays at most 60 s, not for the rest of a time to live that can be a year. A sweep that read every deadline was rejected: with a 30 s deadline and a 100 ms sweep, it read each live hold 300 times per deadline.

A sweep that ends an attach counts it on `velo_rendezvous_attaches_expired_total` and logs one warning for the sweep: "rendezvous: ended attaches past their deadline; their readers neither renewed nor ended them". A reader that dies with many attaches has them ended together, and a warning for each would give one line per attach.

## Version skew

The handle changed form in 0.23.0, and no fallback covers that change. Upgrade 0.22 and 0.23 peers together. Across those two versions, each side refuses the other's handle:

- A 0.22 peer cannot decode a 0.23 token. It refuses a 0.23 large send with "invalid rendezvous handle".
- A 0.23 peer refuses a 0.22 handle. Its serde form does not decode, and its text form gives `ParseHandleError::Legacy`.

The 0.23 handlers have new names, so a 0.22 peer cannot attach to a 0.23 owner, and a 0.23 reader cannot read from a 0.22 owner.

Within 0.23, every field added to the wire types is `#[serde(default)]`, and its default means what the protocol did before the field existed:

- `RvAttachRequest::rdma` (the offer). An attach without it is answered chunked.
- `RvAttachRequest::cached_arena`. An attach without it gets the owner's arena metadata again.
- `RdmaOffer::bounce`. An offer without it gets no bounce place.

A default that means "the new behavior" makes an old peer's silence look like consent.

## Memory registration

### The arena

Velo sets `UCX_RCACHE_ENABLE=n` and `UCX_MEM_EVENTS=n` by default, so UCX installs no malloc hooks in the process. With those settings, every `ucp_mem_map` is a fresh `ibv_reg_mr` whose cost is linear in size, and UCX caches nothing. Pre-registered memory is therefore required, not an optimization.

- Each instance maps one arena at build, of `arena_bytes` (64 MiB by default), and registers it once: one `ucp_mem_map` and one packed key. `VeloBuilder::rdma_arena_bytes` sets the size. Zero maps no arena and turns RDMA staging off.
- The arena does not grow, and nothing unmaps it before teardown. A request that it has no room for is refused with `RdmaError::ArenaFull`. Staging then goes to the heap, and the read goes through [bounce buffers](#bounce-buffers).
- Inside the arena, `offset-allocator` hands out 4 KiB granules in O(1). It counts granules in a `u32`, so an arena can be at most 16 TiB.
- The suballocator rounds a request up to a size class, and the classes are 7% to 12.5% apart. So one payload needs a free range up to 12.5% larger than itself. An arena whose size is a power of two, as the default is, holds one payload as large as the arena. A 100 MiB arena holds one payload of at most 96 MiB.
- The suballocator node pool is sized to the granule count, about 32 bytes per granule (0.8% of the arena). A smaller node pool makes a fragmented arena report "full" while it still has room.
- The free token (the private `Allocation` inside a `PinnedBuf`) and an arena place are different values. A peer that knows a range and the arena's key can read it. It cannot free it, and knowing it does not keep it alive.

A stable registration keeps the arena's key valid while the UCX worker runs. A late GET then reads mapped memory, not a deregistered range, which on InfiniBand aborts the process (see [RDMA design](../development/rdma-design.md#a-stale-rkey-aborts-the-process-on-infiniband)). The owner's answer to the done tells the reader whether that memory was still its anchor's. Rejected: a pool that grows by arenas and unmaps empty ones after an idle time. Each unmap could come under a late GET.

The reader keeps the owner's packed key by owner and worker incarnation, and drops the entry when the owner is registered again or unregistered. An answer that arrives after such a change keeps nothing: the reader keeps an answer only if the entry still holds the incarnation its attach named, and it reads the owner's registration again after the insert. Each GET unpacks the key on its endpoint and destroys it when the GET completes, so no unpacked key outlives its operation. The UCX backend bounds a packed key at 1024 bytes, at map time and again before unpack. Before any pointer reaches `ucp_ep_rkey_unpack`, which has no length parameter, the backend also walks the two stages of the UCX 1.22 packed-key format. It refuses a blob unless UCX's own parse ends inside the blob, and it refuses an out-of-range `mem_type`. This pre-parse checks framing only. A stale key with perfect framing passes it.

`registered_bytes_budget` (1 GiB by default) caps registered bytes. The arena is charged against it at build, at the size that UCX reports it pinned. An arena larger than the budget is not mapped: velo warns, and the instance stages on the heap. The reserve of bounce buffers is part of the arena's mapping, so it is charged with the arena. A budget that holds the arena but not the reserve maps the arena alone, and bounce buffers then come only from its free room.

### Huge pages

An arena of one huge page or more asks for transparent huge pages (THP). Registration costs less with them: on B200, registering 8 MiB takes 36.5 µs with THP and 250.9 µs with 4 KiB pages (see [RDMA design](../development/rdma-design.md)). Velo maps the arena in these steps, before it registers it:

1. Read the THP size `H` from `/sys/kernel/mm/transparent_hugepage/hpage_pmd_size`, and the THP mode. Use base pages when THP is off or the arena is smaller than `H`.
2. Round the length up to `H`, and align the mapping to `H`.
3. Call `madvise(MADV_HUGEPAGE)`.
4. Fault every page in with `MADV_POPULATE_WRITE`, `H` bytes at a time. A later first touch got huge pages for only a small part of a large range.
5. Name the mapping `velo-rdma-arena-<n>`, so `/proc/self/smaps` shows it as its own entry.
6. Read its `AnonHugePages`. If they fall short, call `MADV_COLLAPSE` and read again. If they still fall short, warn once.

`velo_rdma_arena_bytes{tier}` reports the arena's size by the pages asked for, `thp` or `base`. `velo_rdma_arena_huge_page_bytes` reports the bytes that huge pages back. Instances that share one `VeloMetrics` add their arenas to both gauges, and each takes its own out when it shuts down.

Velo does not use explicit hugetlb pages. It runs inside apps that reserve them for their own pools, and a default that took them would starve the app.

### Pages outlive their registration

Teardown owns the deregistration. The UCX worker holds a reference to the arena's pages from the map, and lets it go only after a confirmed unmap. Each `PinnedBuf` cut from the arena holds one too. So the pages are unmapped after the registration ends and after the last buffer drops, whichever comes last. A local reader can keep a `PinnedBuf` across shutdown and read it.

### Registered means remotely writable

UCP has no enforced protection field. Any holder of a region's key can **write** the region, not only read it. The GET-only shape of the rendezvous protocol is a convention, not an enforcement. The arena is its own mapping, so no other allocation shares its pages.

Registering memory is therefore a trust decision about the peers that this instance talks to. Key material only goes to peers that this instance already talks to.

## Lifecycle pressure

Nothing evicts the arena. A timer that evicts a registration while a peer still holds its key creates a stale key. On InfiniBand, a stale key aborts the process. No surveyed system (UCX rcache, libfabric, MPICH, NCCL) evicts registrations on a timer.

One timer exists, on an object that no peer can hold a reference to.

### Endpoint idle reaper

`UcxTransportBuilder::ep_idle_timeout(Some(d))` closes UCX endpoints that nothing used for `d`. It is **off by default and experimental.** Values below 500 ms rise to 500 ms, which is about 35 times the 14 ms that the first RDMA GET on a fresh two-process pair over CX-7 InfiniBand took, wireup included.

- "Used" means both directions. Our sends, GETs, pings, and eager wireup stamp the endpoint. Every frame the peer sends us stamps it too, of any kind. Each frame header starts with the sender's 8-byte incarnation, and the receiver stamps the endpoint to the peer with that incarnation. The receive callback passes senders to the main loop through 8 slots, one per sender. If more than 8 different peers send frames between two drains of those slots, the main loop stamps every endpoint instead, so no sender's stamp is lost. On a worker that hears from many peers at once, idle endpoints can therefore stay open longer.
- Why a tag and not UCX's reply endpoint: UCX tells the receive callback which endpoint a frame came from only when the sender sets the REPLY flag. Velo sets that flag on Messages and pings only. A stamp that used it missed Responses, Events, Acks, Pongs, and ShuttingDown echoes, so a peer that streamed Responses back to us had our endpoint reaped under the stream. Setting the flag on every frame was rejected: after a reap, the peer's REPLY-flagged frames are lost (see below), so with the flag the next Response to a new request was lost too (3 of 3 in a probe). Without the flag, Responses kept arriving.
- An endpoint is idle only when no send posted on it is in flight and none has completed for the timeout. The reaper counts the sends in flight on each endpoint, and an asynchronous completion of the last one restarts the idle clock. A send that completes inline, while it is posted, records no completion time. The stamp taken when it was posted stands in for it. Replies on the endpoint that UCX hands the receive callback (Pongs and ShuttingDown echoes) are not counted. The inbound frame that caused each reply refreshes the endpoint in the same loop pass, before the reaper scans.
- The reaper never closes an endpoint while an RDMA operation to that peer is outstanding. When the operation completes, the idle clock starts again, as it does when a send completes.
- The scan runs every half timeout, and at least once per second. On an idle worker a due scan runs at most 100 ms late (the progress thread's park timeout). An endpoint closes between one timeout and one timeout plus one scan period plus 100 ms after its last use. A long pass on a busy worker delays the close further.
- The progress thread reads the reaper's clock a few times per pass, not once per use: at the start of the pass, after `ucp_worker_progress` returns, and after each `ucp_ep_create`. An inbound frame is stamped after it arrives, which keeps the endpoint open a little longer. A send can be stamped up to one command drain before it is posted, which can shorten the timeout by that much. A send whose asynchronous completion empties its endpoint's count also reads the clock once, in `stamp_ep_drained`, to record when it completed. With the reaper off, the progress thread does not read the reaper's clock per pass, and a send pays only two `None` checks, plus one clock read per `ucp_ep_create`.
- Idle time starts when `ucp_ep_create` returns, not before the call. In the in-process test harness over TCP on a GB200 node, with several UCX workers per process, one `ucp_ep_create` call took 110 to 150 ms. Across 31 creates in one process during the parallel UCX tests, the median was 630 ms, which is longer than the floor. The cause is not isolated. An endpoint with no send on it, such as an eager one, has only this stamp to keep it open.
- A first send between fresh workers also waits while the peer sets up its own endpoint back to us. With the CPUs oversubscribed, a fresh pair's first frame took 360 to 420 ms. With many UCX workers in one process, the peer's progress loop that contained that step took 526 to 573 ms. The count of sends in flight keeps the endpoint open for that time. The count costs no measurable time per send: on a GB200 node, in a release build with 6 alternating runs, the reaper-on send cost moved +1% to +3%, inside a noise floor of at least ±6%.
- Setup is not idle time. An endpoint is set up once a frame from its peer has arrived. Until then the peer may still be creating its own endpoint back to us: under load (48 copies of the UCX tests at once on 8 CPUs) the peer's `ucp_ep_create` took 630 to 1250 ms, longer than the 500 ms floor, and a reaper that counted that wait closed our endpoint before the peer's first frame arrived. Setup has a bound of 5 s, twice the slowest frame measured (2.25 s), so a peer that never sends to us, or that died during setup, does not hold an endpoint open forever. After the bound, the endpoint closes at the next scan if it has been idle for the timeout. Velo has no connect deadline to reuse, and UCX keepalive only fails an endpoint whose peer is gone. The cost: an endpoint to a peer that never sends to us, such as one used only for RDMA reads, closes up to 5 s later. The rejected alternative was a higher floor: it would hold every idle endpoint open longer, to cover a wait that only a new endpoint has.
- The next use wires up a new endpoint with no error. The peer stays registered.

**Closing an endpoint costs the peer.** UCX pairs endpoints by remote worker. The peer's own endpoint back to us rides the same connection. After a reap, the peer's next Message to us is admitted and silently lost, with no error at either end (measured). By the mechanism inferred below, its next ping gets no Pong (not measured), so its `check_health` returns `Timeout` (or `ConnectionFailed` if keepalive fails the endpoint while the probe is waiting). Every Message the peer sends after that is lost too, until keepalive fails its endpoint: retrying does not help, and neither does a fresh endpoint on our side (measured by hand. The in-tree test asserts only the first loss). Pings are expected to be lost the same way (inferred, not measured). Its Responses and Events still arrive (measured: 8 of 8 arrived in every recorded run). Acks carry no REPLY flag either, so the same is expected, but it was not measured. The likely reason, inferred from the UCX source and a measurement but not proven: a REPLY-flagged frame carries an endpoint id for the reply path, and UCX drops a frame whose endpoint id no longer resolves. UCX keepalive (about 20 s) then declares the peer's endpoint failed, and the frame after that arrives. The cost per reaped endpoint is that the peer's Messages and pings to us are lost, silently, until keepalive (about 20 s) fails its endpoint. The first loss is a Message with no error, or a ping that times out. The disruption self-heals.

The reaper is meant for peers idle in both directions. That case still carries the cost above, whichever side speaks first, when the peer keeps its endpoint to us: if we speak first, our send arrives with no error, and the peer still loses its next Messages to us, and, by the same inferred mechanism, its pings. If the peer also runs the reaper and has closed its own endpoint, its next send creates a fresh one. That case is not measured. Send-only fan-out costs nothing, because no peer uses a path back. The reaper is unsafe for peers that this instance only health-probes. Each probe creates an endpoint, and each reap costs the peer its next Messages and pings to us, if it sends any before keepalive fails its endpoint.

**The sender tag changes the wire format.** The UCX blob version is 2. A version-1 node and a version-2 node refuse each other at `register()`, so all UCX peers must be upgraded together. See [Version compatibility](../guides/ucx-rdma.md#version-compatibility).

### Eager endpoint wireup

`UcxTransportBuilder::eager_endpoints(true)` creates the endpoint at `register()` instead of at first use. It is off by default. The first GET on a fresh peer pair costs about 14 ms of UCX wireup, against about 108 µs for a warm GET (measured on 2026-08-29, see [RDMA performance](../operations/rdma-performance.md)). Eager wireup moves that cost off the first transfer. The hint is fire-and-forget: `register()` does not wait, and a dropped hint falls back to lazy wireup.

With both knobs on, a peer that is registered but never used is wired up once and closed about one setup bound (5 s, see above), or one timeout if that is longer, after `ucp_ep_create` returns, because such a peer never sends to us. The UCX wireup itself finishes later, in the background.

## Shutdown ordering

The messenger's drain counts a read only while one of its calls runs. A read between two pulls has no call in flight, and an RDMA GET never shows in the owner's counts at all. A large message sent just before shutdown has no reader yet. So shutdown also waits for the holds of this instance's anchors, after the messenger drain:

```mermaid
sequenceDiagram
    participant App
    participant Velo
    participant RV as RendezvousManager
    participant UCX as UCX progress thread
    App->>Velo: shutdown(policy)
    Velo->>RV: set the cutoff: the start plus d, or none
    Velo->>Velo: gate, then the messenger drain
    Velo->>Velo: stop and join the stream mux
    Velo->>RV: wait for live attaches and unread sent payloads
    Velo->>RV: refuse new attaches, then wait for the ones let in
    Velo->>RV: stop the hold sweep
    Velo->>Velo: teardown and close
    UCX->>UCX: ucp_worker_destroy
    UCX->>UCX: unmap the arena, then let its pages go
    UCX->>UCX: ucp_cleanup
    Velo->>Velo: give the arena's budget charge back
```

- **The cutoff comes first.** Under `ShutdownPolicy::Timeout(d)`, the cutoff is the start of the call plus `d`. A renewal or a pull moves a deadline up to the cutoff, not past it, and every wait below ends at it. `WaitForever` sets no cutoff. Each call sets its own: a shutdown that follows a cancelled one replaces the cutoff of the first.
- **The stream mux stops before the waits.** A stream then stages nothing that the waits do not see, and a busy stream does not keep them going. Records that the mux has not sent are dropped.
- **The first wait.** Shutdown waits until no attach is live and no reference that a transparent send handed off is live. Then it waits for the handlers in flight, with the messenger's own wait, which returns at the first zero after it begins. A handler that is still running can stage a large reply or message, so the holds are read again after it. A reference that the application handed off is not waited for.
- **The second wait.** Shutdown refuses new attaches with `ShuttingDown`, then waits the same way for the attaches it let in. An attach granted while the first wait ended is in that set. After the refusal, no attach is granted, so a late grant cannot start the wait again.
- **A draining owner answers chunked** (check 7 above). A GET that still runs when the worker is destroyed fails at the reader.
- **The hold sweep stops after the waits**, because it ends lapsed holds while they run.

What the waits cost:

- A hold whose reader is gone holds `WaitForever` until its deadline: up to 30 s for a read whose reader left, and up to 60 s for a large message that no receiver reads. Finish or cancel reads before shutdown: a cancelled read sends its done ([known limitation](../appendix/limitations.md#shutdown-waits-for-a-read-that-no-longer-runs)).
- Under `Timeout(d)`, every wait ends at the cutoff. A pull that is in flight at teardown gets no answer, so the read fails at its own deadline, or after 30 s when it has none.

Rejected: freeze every deadline when a bounded shutdown starts. A read that renews would then end at its old deadline, long before the cutoff, though the shutdown allowed it that time.

- **A buffer held across shutdown stays readable.** Its pages stay mapped until it drops (see [Pages outlive their registration](#pages-outlive-their-registration)).
- **A `Velo` dropped without `shutdown` frees its arena.** Dropping the messenger starts transport teardown, and dropping the UCX transport stops its progress thread. Either one destroys the worker and deregisters the arena. It does not wait for reads.
- Rejected: unmap the arena before the worker is destroyed. See [RDMA design](../development/rdma-design.md) for why.

The tests in `lib/velo/src/rendezvous/shutdown_tests.rs` pin the waits. The tests `a_buffer_held_across_shutdown_stays_readable_and_its_drop_unmaps_the_arena` and `an_instance_dropped_without_shutdown_frees_its_arena` in `rendezvous::rdma::tests` pin the arena's end. This order was checked over `UCX_TLS=tcp` only.

See [Shutdown and drain](shutdown.md) for the messenger half.

## Configuration

| Knob | Set through | Default | Effect |
|---|---|---|---|
| `DEFAULT_THRESHOLD` | constant (the `Velo` builder uses it) | 256 KiB | Messenger payloads above this go through rendezvous. |
| `staged_fetch_timeout` | `VeloBuilder` | `None` | The longest the receiver fetches a staged payload. A call's `.timeout` bounds it too. Stream items are exempt. |
| `rendezvous_attach_timeout` | `VeloBuilder` | 30 s | How long an attach lives without a renewal or a pull. Values under 1 s rise to 1 s. The reader renews at 30% of it. |
| `rendezvous_receipt_window` | `VeloBuilder` | 30 s | How long the owner keeps the answer to the done of a read that may have used RDMA. A done after it fails as indeterminate. |
| `rendezvous_handoff_timeout` | `VeloBuilder` | 60 s | The deadline of the reference that a large message hands its receiver, when the send has no timeout. |
| `DEFAULT_CHUNK_SIZE` | constant | 512 KiB | Largest chunk of the chunked path. The owner makes the chunks smaller when the transport that carries the `_rv_chunk` answers, the one the attach came in on, reports less: its capacity less the reply header. An attach whose chunked answer does not fit that transport is refused before it is made. |
| `staged_payload_max` | `VeloBuilder` | `None` | The largest payload this node takes from a peer by a transparent send. Checked before any call and before anything of its size is allocated. |
| `rdma_min_bytes` | `RdmaRendezvousConfig` | 64 KiB | Anchors below this answer chunked. |
| `enabled` | `RdmaRendezvousConfig` | `true` | The kill switch. |
| `arena_bytes` | `RdmaPoolConfig`, or `VeloBuilder::rdma_arena_bytes` | 64 MiB | Size of the arena, mapped and registered at build. Zero maps none. |
| `registered_bytes_budget` | `RdmaPoolConfig` | 1 GiB | Cap on registered bytes. An arena over it is not mapped. |
| `rdma_bounce_buffer_bytes` | `VeloBuilder` | 4 MiB | Size of each bounce buffer, and of each chunk that a read through bounce buffers moves. A power of two of at least 4 KiB. |
| `rdma_bounce_buffers` | `VeloBuilder` | 2 | Bounce buffers per transfer on each side, at most 3. Zero turns bounce buffers off. |
| `rdma_bounce_reserve_bytes` | `VeloBuilder` | 8 MiB | Reserve bounce buffers, in whole buffers. The arena's mapping grows by this much. |
| `rdma_bounce_temporary_bytes` | `VeloBuilder` | A quarter of the arena | The most bytes that temporary bounce buffers hold at one time. Zero keeps bounce buffers to the reserve. |
| `eager_max` | `UcxTransportBuilder` | 1 MiB | Largest UCX Active Message. Not related to the RDMA path. |
| `ep_idle_timeout` | `UcxTransportBuilder` | `None` | Endpoint idle reaper. Floor 500 ms. |
| `eager_endpoints` | `UcxTransportBuilder` | `false` | Wire up endpoints at `register()`. |

Pass `RdmaConfig` with `VeloBuilder::rdma_config`. It has no effect without `VeloBuilder::add_ucx_transport`. A UCX transport added with `add_transport` gives full messaging and no RDMA registry. `VeloBuilder::rdma_arena_bytes` wins over `arena_bytes`, whichever is called first.

The defaults keep the order `rdma_min_bytes <= DEFAULT_THRESHOLD < DEFAULT_CHUNK_SIZE` (64 KiB, 256 KiB, 512 KiB). A transparently staged payload is then large enough for the RDMA path from its first byte over the threshold. If `rdma_min_bytes` is above the transparent threshold, a band of payloads sits in pinned memory and never uses it.

### The kill switch

`VELO_RDMA_RENDEZVOUS_DISABLE=1` forces `RdmaRendezvousConfig::enabled` off. Velo reads it once, in `VeloBuilder::build`, so one process cannot answer half its attaches one way and half the other. Only `1`, `true`, `yes`, and `on` (any case) count. Any other value leaves the path on. A switch that fires on a typo silently costs performance, but a missed typo shows in the metric.

The switch acts on both roles. An owner with it on never answers with an arena place or a bounce place, and stages new anchors in plain memory. The arena stays mapped, so `.pinned()` and `alloc_pinned_writer` keep working. A reader with it on never sends an offer. Either side alone turns the path off, so a rollback works one node at a time. Anchors in the arena keep answering the chunked path, so no staged data becomes unreachable.

Neither the switch nor `enabled = false` gives the arena's memory back: the arena stays mapped and registered. To free it, build the instance with `VeloBuilder::rdma_arena_bytes(0)`. No arena is mapped then, and staging and reads go chunked.

## Metrics

| Series | Type | Meaning |
|---|---|---|
| `velo_rendezvous_rdma_path_total{path, reason}` | counter | Path decisions, with the reason. `reason="ok"` is the only `path="rdma"` label. `bounce_reader`, `bounce_owner` and `bounce_both` are the `path="bounce"` labels. |
| `velo_rendezvous_rdma_get_duration_seconds` | histogram | GET time, without the attach round trip. |
| `velo_rendezvous_attaches_expired_total` | counter | Attaches the owner's sweep ended at their deadline. Only the sweep counts: a lapsed attach that a late done or the anchor's free finds first is not counted, and neither is a reference that reaches its deadline. |
| `velo_rdma_registered_bytes` | gauge | Registered bytes: the arena, from build until teardown. |
| `velo_rdma_registrations_total{kind}` | counter | Registrations, `kind` = `arena`. |
| `velo_rdma_live_regions` | gauge | Arenas the backend holds registered. Each instance adds its arena when it maps it and takes it out at teardown. Instances on one `VeloMetrics` add up. |
| `velo_rdma_arena_bytes{tier}` | gauge | The arena's size, by the pages asked for: `thp` or `base`. Instances on one `VeloMetrics` add up. |
| `velo_rdma_arena_huge_page_bytes` | gauge | Bytes of the arena that huge pages back, read from smaps at build. Instances on one `VeloMetrics` add up. |

Both sides record into `path_total`, at different points:

- The owner records at staging time, when `data_anchor` stages on the heap (`kill_switch`, `not_configured`, `pool_exhausted`). It also records at each attach (`no_offer`, `not_configured`, `kill_switch`, `not_pinned`, `below_min`, `draining`, `pool_exhausted`, `route_too_small`, `ok`, `bounce_owner`).
- The reader records when it builds its offer (`not_configured`, `kill_switch`, `pool_exhausted`, `no_offer`, `no_native_get`), after a failure (`decode_error`, `pool_exhausted`, `get_failed`), when a GET completes (`ok`), and when a read through bounce buffers completes (`bounce_reader`, `bounce_owner`, `bounce_both`).

The series counts decisions, not reads. With the owner's kill switch on, one anchor adds `kill_switch` once at staging and again at each attach. The owner counts `ok` when it answers with an arena place, and `bounce_owner` when it answers with a bounce place, before any GET runs. The reader's `ok` is the proof that a GET completed.

This series is the only honest answer to "did the RDMA path run", because the chunked path also returns correct bytes. See [Metrics reference](../appendix/metrics.md).

## Not yet built

- **PUT in the other direction.** The owner writes into a reader-supplied buffer, flushes, and sends a completion message. `RdmaOffer` carries backend names but no version, so a direction flag is not additive: every current peer would ignore it and answer as before during a mixed-version window. Either a version field in the offer ships one release ahead, or the rollout accepts chunked reads everywhere in that window.
- **A goodbye message before an idle close.** It removes the Messages and pings that a peer loses after the endpoint reaper closes our endpoint to it.
- **A reader-side cache of unpacked keys.** An unpacked key would then outlive its operation. It is a safety change, not a profile-driven optimization.
- **Register-in-place for large owned buffers.** It needs an explicit API and a fence: a large object is deregistered while the worker runs, so each grant on it must wait for a done that confirms no GET can still reach it. Registering arbitrary caller `Bytes` by default is unsound: provenance is unknown and UCX pins past the caller's range.
- **Metrics:** an arena-utilization gauge, and a Prometheus series for endpoints closed by the idle reaper (the count exists only as an internal atomic).
- GPU memory, scatter-gather anchors, and an RDMA surface in `velo-ext` for out-of-tree transports.
