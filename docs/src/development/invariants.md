# Invariants

These are the rules that several parts of Velo must keep together. The code in front of you often does not show them, because the other half is in another file or on another node.

Read the section for the part you change. This page changes only when the design changes: a new rule, a rule that no longer holds, or a new item that enforces one. A bug fix does not add an entry here. Its lesson goes in the doc comment of its regression test.

Each rule names the item that enforces it. Start there.

## Locks and shared state

- **Hold no lock, `DashMap` entry or `watch` borrow across a call out.** A transport runs the error handler of a failed send inline, and the handler can call the backend. A borrow held across a caller's `Deserialize` deadlocks with a writer of the watch. The one exception: a send runs under its peer's `primary_transport` entry. `VeloBackend::unregister_peer`, `TypedExtClient::reply`.
- **To publish a decision, decide under the lock and send after it.** `watch::Sender::send_replace` waits for every borrow, and an observer can hold one while it waits for your lock. Number each decision under the lock and skip one that a later decision overtook. `State::decide_recovered`, `Shared::publish_recovered`.
- **A gauge moves by one with the change it counts.** Set from a count that was read earlier, an older value can land last and stay. `DataStore::note_slot_removed`, `ResponseManagerInner::mark_pending`.

## Peers and routes

[Transports](../concepts/transports.md#peer-routing) describes routing, and [Discovery](../concepts/discovery.md) how a peer is found.

- **The per-stream transport's peer table follows the backend's routes.** Both change under the peer's `primary_transport` entry, so a register and an unregister of one peer reach both tables in one order. Otherwise messages reach a peer whose streams fail with "not registered". So a `PeerTableObserver` must not block or call back. `VeloBackend::register_peer`, `unregister_peer`.
- **An observer is installed first, and then hears of the peers already stored.** A `_hello` can register a peer before `VeloBuilder::build` installs the observer. In the other order, a peer that arrives between the two steps is never reported. `VeloBackend::set_peer_observer`.
- **A send whose caller gave up registers no peer and sends nothing.** `timeout_at` polls the lookup before its timer, so an answer can arrive late and look in time. The lookup reads the clock again after each wait. `LookupFor::Send` in `VeloBackend::discover`.
- **A reply is sent whenever its caller has a route.** The bound on a reply's lookup is this node's own, and the caller may still wait. When discovery fails or runs out, the lookup reads the peer table again, because a `_hello` can bring the caller back meanwhile. `LookupFor::Reply` in `VeloBackend::resolve_peer`.

## Batched streams

[Batched streaming](../concepts/batched-streaming.md) describes the protocol, and [Batched streaming design](batched-streaming-design.md) the reasons.

- **The batch handler never waits.** It holds the ordering lane of its (peer, lane), so a wait stalls every stream on that lane. Credit makes this possible: a slot has at most C data records outstanding against a buffer of C+1, and the last place is for the terminal. `IngressSlot::apply_data`.
- **Credit is counted against the mux's own slot buffer.** The anchor channel has other writers, so no credit count on it can be right. `IngressSlot`.
- **Egress slots end with their epoch, and the credit in its open batch does not.** That credit belongs to the peer's slots, and the batch holds the only copy. Epoch death queues it again for the next batch, or the peer's senders wait for good. `Batcher::epoch_death`, `repost_staged_credit`.
- **An answer about a slot counts only for the session it names.** A slot index is reused at once and its 8-bit generation wraps, so a late stop can name a slot that now belongs to another stream. The inbox and the batcher both compare the session. `ControlInbox::peer_stopped`, `Batcher::on_owned_control`.
- **A terminal send never blocks a runtime thread.** The batcher that makes room in a full inlet runs on the same runtime. With as many blocked sends as workers, the runtime stops. `send_terminal` in `streaming/sender.rs`.

## Hub

[The hub](../concepts/hub.md#member-extensions) describes members, stores and authority.

- **A member joins and its reply is made in one critical section, and an update changes the state and takes its push set in one.** So each update is in the reply or in a push to the new member. The hub's registration lock does not order this, because an update route does not take it. `Members::join`, `update`, `update_global`.
- **A leaving member goes out of the push sets and the lease fence at once. Its `left` runs later.** A `left` can panic or outlast `shutdown_timeout_ms`, and a member still listed would get pushes and could write. A `left` that panics runs once more and is then dropped, so it cannot block every later hub. `Members::retire`, `clear`.
- **A commit or a removal counts only if it names the running hub.** Two stores can issue the same incarnation, so an incarnation alone can match the wrong hub's member. `Committed::hub_id`, the `hub_id` of `Extension::on_removed`.
- **An owner's write checks its lease epoch under the lock of the write.** `authorize` can return just before the owner registers again. `Members::update`.
- **A fence can show first as a failed write.** The etcd store learns of it from its watch, its keep-alive or the lock compare of its own write, whichever comes first. So after a failed remove, a stopping hub reads the continuity again, and treats a fenced store as a clean stop. Any other failure is an error, unless the entry is already gone. The stop sequence in `velo-hub/src/hub/mod.rs`.

## Shutdown

[Shutdown and drain](../concepts/shutdown.md) has the full contract.

- **A message on the inbound queue is counted work.** Admission takes the in-flight guard and then reads the drain flag. Drain sets the flag and then reads the count. All four are `SeqCst`: with acquire and release, each side can miss the other. The RDMA gate works the same way. `TransportAdapter::admit_message`, `RdmaRegistry::admit`.
- **RDMA registrations go before the transports.** A peer's network card reads the memory, so the in-flight count does not show the read. `Velo::shutdown`.
- **When we end a QUIC connection, we close it and then stop its stream readers. When the peer ends it, the readers finish.** A reader that stops on an open connection tells the dialer that frames were not read. After a peer's close, a reader can still hold frames that the peer counts as delivered. `CloseThenStop`.
- **One deadline over several blocking calls is read again before each call.** Setup between the reading and the call is otherwise spent twice, and the drain overruns. `run_sender` in the ZMQ transport.

## Rendezvous

[Rendezvous and RDMA](../concepts/rendezvous.md) describes the handle, the leases and the paths.

- **A call that takes either count of a slot to zero tries to free the slot.** The free compares both counts under the write lock of the slot's shard. If each side loads the other's count instead, both can miss the zero, and the slot leaks. Every path that ends a lease goes through one function. `DataStore::end_lease`, `release_owner_reference`, `try_free`.
- **A reaped lease does not prove that the RDMA read ended.** A peer still reading then fails or reads freed memory. So an RDMA reader renews its lease while it reads. `DataStore::force_release_lease`.

## UCX transport

[RDMA design](rdma-design.md#rma-invariants) has the rules for the progress thread, the remote keys and the regions.

- **At teardown, an endpoint with an RMA operation in flight gets a FORCE close as its first close.** Operations first get a bounded time to finish. After a flush close nothing can cancel the operation, its callback never runs, and its remote key leaks. `WorkerState::teardown`.
- **Endpoint setup is not idle time.** Setup ends with the peer's first frame, or after `EP_SETUP_BOUND`. Counted as idle, the wait for a slow peer closes the endpoint under it, and the peer's next Messages are lost without an error. `EpEntry::set_up`.
- **An endpoint is in use while either side uses it.** The peer's frames, our sends in flight and RMA operations all count, not only the time of our last send. `WorkerState::reap_idle_eps`.

## What our dependencies do

Velo relies on these, and they are easy to miss. Check them again when you raise a version.

| Dependency | Behavior |
|---|---|
| tokio `timeout`, `timeout_at` | Polls the future before the timer. A future that is ready at its first poll after the deadline returns its result, not a timeout. |
| tokio `interval` | The first tick is ready at once, but only when its task is first polled. A loaded host delays that. |
| tokio multi-thread runtime | A task woken from a worker can sit in that worker's LIFO slot, where no other worker takes it. See [Known limitations](../appendix/limitations.md#a-task-that-holds-its-worker-thread-stalls-velos-tasks). |
| tokio-util 0.7 `CancellationToken` | `cancel` wakes the waiters of the child tokens before the token's own. On a multi-thread runtime, wake order is not run order either. To order two tasks, give the second a token that the first cancels when it is done. |
| tokio `watch` | A `borrow()` inside a call's arguments lives to the end of the statement. |
| `DashMap::entry` | Write-locks the shard for a vacant entry too, until the entry is dropped. |
| quinn | An acknowledgement means that the data reached the peer's buffer, not that anyone read it. A read on a closed connection returns the buffered bytes and then the end. |
| UCX 1.22 | A close after a flush close is refused, FORCE or not. `ucp_worker_destroy` does not complete what a flush close left. |
| UCX 1.22, software RMA | The owner's process can abort when the puller goes away during a GET. Velo turns software RMA off. See [RDMA design](rdma-design.md#software-rma-is-off). |
| `tracing` | Decides once per call site, for the whole process, whether a subscriber wants it. See [Testing](testing.md#tests-that-wait-race-or-count). |
