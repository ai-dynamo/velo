# Coding gotchas

Each rule comes from a race or a flaky test, and has four parts: the rule,
the failure it prevents, how to test for it, and one test. Rules 1 to 5 are for
code, the rest for tests. Read this before you write, review, or test code.

Races hide on a quiet host. To make one show:

- **Load.** Run 8 to 48 copies of the test or its suite at once, pinned to one
  or two CPUs with `taskset`.
- **Stalls.** Pause the test process with `SIGSTOP` for 50 ms to 2 s at random
  points, then `SIGCONT`. To stall one place, add `std::thread::sleep` in a
  scratch build.
- **Mutation.** Break the code on purpose. The test must fail.

## 1. Decide from a state in the same step that changes it

**Rule.** A count or flag read apart from its change can be stale. Act under
the lock that orders the changes, make change and read one atomic step, or read
again after the call that can change it.

- Two threads each drop one of two counts, and the last to reach 0 acts.
  Decrement-then-load is the store-buffer pattern: on a weakly ordered CPU
  (aarch64) neither thread acts. Compare both counts under one lock, or make
  all four operations `SeqCst`, as the shutdown gate does
  ([Shutdown and drain](../concepts/shutdown.md)).
- Move a gauge with `inc()` and `dec()`, or set it under the lock. Set from a
  count read earlier, an older value lands last and stays:
  `velo_messenger_pending_responses`, set from `fetch_add` or `fetch_sub`, read
  1 with no awaiter left, or 2 with one slot held.
  `velo_rendezvous_active_slots`, set from `DashMap::len()`, took two frees in
  either order.
- A check holds only when it is made. Each check that finds a named send's peer
  missing returns `TransportChoiceError::PeerNotRegistered`, or the caller
  loses the type and the peer ID. A store learns that it is fenced from its
  watch, or from its own write's failed lock compare. A hub's stop skips the
  remove of its entry on a fenced store and reports Ok. When the remove itself
  finds the fence, the stop reads the fence again and reports Ok, not "the etcd
  store is fenced". A remove that fails unfenced is an error.
- A read before a slow wait is stale when the wait fails. A reply's lookup read
  the peer table once, then asked discovery for its caller. While discovery
  hung, the caller's `_hello` registered it again. The lookup ran out and
  dropped a reply that had a route, and a discovery refusal did the same. Read
  the table again before acting on the failure.

**Failure.** A rendezvous slot is freed when its reference count and its
read-lock count are both 0. Its owner and its last reader each decremented
their count and loaded the other, so the slot leaked for the life of the
process. Now in `DataStore::end_lease` the call that takes a count
to 0 calls `try_free`. Counts change under a read guard on the slot's `DashMap`
shard, and `try_free` compares both under its write lock.

Another failure: an earlier supported registration, paused after one transport
took its endpoint, published after a later downgrade had finished. It read a
downgrade count of zero and raised the flag, and a staged frame reached the
downgraded endpoint (`a_completed_downgrade_is_not_undone_by_an_earlier_registration`).
Now `VeloBackend` serializes `register_peer` per peer so registrations of one
peer run one at a time.

**Test.** Start both sides on a `std::sync::Barrier`, for a few thousand rounds,
and run the test 50 times. Read a gauge while every thread waits at the next
barrier, and compare it with the true count. For a check, change the state
before the use: unregister before `ensure_peer_ready`, then downcast the error
and check its peer ID. Or fence inside the remove with
`FaultStore::fence_next_remove`. For a reply lookup, hold discovery until the
lookup is running, register the caller with the callee, then let it fail: the
caller must get the answer
(`peer_miss_tests::a_reply_whose_lookup_ran_out_uses_a_route_that_came_back`,
`peer_miss_tests::a_refused_reply_lookup_uses_a_route_that_came_back`).

Test: `rendezvous::reclaim_tests::an_owner_and_its_last_reader_leaving_together_free_the_slot`
(`lib/velo/src/rendezvous/reclaim_tests.rs`).

## 2. Change linked state in one critical section

**Rule.** When two pieces of state must agree, change both in one critical
section, and take each later step from what it recorded.

- The per-stream transport's peer table follows the backend's routes. Change
  it, and tell the `PeerTableObserver`, under the peer's `primary_transport`
  entry, which is safe because an observer must not block or call back into
  the backend. Set a late observer first, then walk the stored peers.
  Otherwise an attach fails with "peer … not registered" while
  messages work, or a `_hello` before `VeloBuilder::build` reaches only the
  messenger.
- `Members<T>` adds a member and reads its reply under one lock (`join` runs
  `joined`), and changes state and takes the push set under it (`update`,
  `update_global`). An update route skips the hub's registration lock, so that
  lock orders nothing here.
- Retire a leaving member from every push set and lease fence in the section
  that removes it. Deliver its `left` later from a pending list, and drop the
  entry after `left` returns. Catch a panic in a `left`, go on, and retry it
  once: the next hub's `attach` delivers the list first, so a `left` that
  always panics blocks every later hub. Otherwise a first `left` that panics
  leaves the second owner a member, and a `shutdown` that outlasts
  `shutdown_timeout_ms` is dropped before any `left` runs, leaving both. Such
  members still get global pushes, and their saved leases overwrite the
  global change.
- A late commit counts only if `Committed::hub_id` names the running hub, and a
  late removal only if the hub id that `on_removed` gets does. `Members::join`
  once tagged an old registration with "the newest hub": shutdown missed it,
  and the next push went to the old epoch. A late opt-out ran
  `Members::leave`, which removed whatever member the owner had, and erased the
  replacement. Two stores can issue the same
  incarnation. The store cannot tell either: an unresolved re-registration's
  reserved row hides a real removal, and a replacement's row written before its
  member commit lets an old removal through, and an update then sees no
  members.

**Failure.** A `Members` ran `joined` and added the member in two critical
sections. An update between them skipped the new member, whose reply held the
old value.

**Test.** Force each order with a barrier, and record each step under the lock
to prove the order ran. A test transport whose `unregister` blocks on a channel
forces a stale unregister after a re-registration; one that admits a `_hello`
from its `start` forces a message before the observer exists. Hold a stopping
hub's store write or remove (`gate_next_put`, `gate_next_remove`) while a new
hub registers the peer, and check the member's epoch. Stop a two-owner hub with
a `shutdown` that never returns, and with a panicking `left`: saved leases get
409. No test can split one `update`: its closure runs inside the lock.

Test: `an_update_beside_a_registration_reaches_the_new_member`
(`lib/velo-hub/tests/members.rs`).

## 3. Hold no lock, map entry, or guard across a call out

**Rule.** Release every lock, `DashMap` entry, and watch guard of your own
before a call that can block or run another party's code. A send keeps its
peer's `primary_transport` entry (the route guard) across the transport's
`send_message`, so that a registration which changes the route waits for it.
Three rules make that guard safe:

1. No send error handler runs on a thread while that thread holds a route
   guard.
2. Each failure report runs exactly once: also when a handler panics, when
   the send panics after an earlier report was kept, and when the thread is
   exiting.
3. No caller value (a frame's header or payload, a caller's handler, a peer
   record) loses its last reference under a route guard. Its drop can run the
   caller's code, which can send or register a peer. This covers a frame from
   an earlier send that the transport gives up inside a later send only if
   the transport reports it. A frame freed without a report drops under the
   later send's guard. The
   [limitations](../appendix/limitations.md#a-sends-failure-report-cases-the-route-guard-rules-leave-out)
   chapter says when the in-tree transports do that.

The other exceptions: the per-peer `registration_locks` mutex held across
`Transport::register` (safe because `Transport::register` must not call back
to register or unregister peers, and `unregister_peer` does not take it), and
a callee that must not block or call back (rule 2). A registration drops no
peer record under that mutex: a record's drop can register the same peer.

- A transport can report a failure while a send holds the route guard: in
  `send_message`, in `max_message_size` for a reply, through an admission
  that has already failed, or for an earlier send, as TCP fails the frames
  that wait in a dead connection's admission gate when a send reaps it. So
  the whole send runs in a report hold (`with_report_hold`). Each failure
  reported on that thread waits in a list on the send's stack, and runs
  after the guard drops. The thread-local that points at the list has no
  destructor, so it still works while the thread's other thread-locals are
  torn down. Each report runs in its own `catch_unwind`. Build a
  `SendErrorHandler` once per handler: a wrapper per send is an allocation
  per message.
- The send takes copies of the frame and the handler before the guard, and
  drops them after it. A refusal hands the frame back instead of dropping it,
  and the admission bookkeeping runs after the guard too.
- A registration hands the record it replaces back to `register_peer`, which
  drops it, and its own record, after the peer's registration mutex. An
  unregister drops the removed record last, after every transport forgot the
  peer.
- Ask the transport anything else (`max_message_size`, `lanes`,
  `check_health`) after the guard drops: read the origin or clone the
  transport under it.
- Anywhere else, a handler runs at once. So call one, or anything that can
  run one, with no lock or entry of your own held: `Transport::unregister`
  fails queued sends and runs their handlers, and the backend calls it under
  no entry. Add no backend lock of its own around route writes.
- `DashMap::entry` write-locks the shard for a vacant entry too.
  `if let Entry::Occupied(entry) = entry { entry.remove(); }` keeps a vacant
  entry to the end of the scope. Drop it in every arm.
- A `tokio::sync::watch` guard from `borrow()` in `f(rx.borrow().clone())`
  lives to the end of the statement. Copy the value to a local first.
  `TypedExtClient::reply()` ran the caller's `Deserialize` under it, and
  deadlocked with the last `HubClient` drop, which writes the watch under the
  state lock.
- `send_replace` waits for every borrow to end. Decide under your lock,
  release it, then send. To keep order, number each decision and skip a stale
  send. Registration and the heartbeat handler set `HubClient::recovered()`
  under the state lock, and deadlocked an observer that held a borrow and
  called `ext_typed()`.
- A task that releases a guard when its work ends must keep polling that
  work while it waits on anything else. A `tokio::select!` arm's body runs
  alone: no other branch is polled until it returns. An RDMA GET's task
  renewed its lease in an arm's body. While a renewal waited for admission on
  a full send channel, the task did not see the GET finish, and kept the
  destination reserved and the caller waiting. Select the work against the
  whole side loop (`renew_every` in `rendezvous/consumer.rs`):
  `a_cancelled_get_releases_its_destination_while_its_renewal_waits`
  (`lib/velo/src/transports/ucx/tests.rs`).
- Such a task must also keep a panic of its side work to itself. A panic in
  a renewal's send, for example from a transport's `send_message`, unwound
  the GET's task. That dropped the destination's reservation while UCX still
  ran the GET. Catch the side work's panic where the loop calls it:
  `a_renewal_that_panics_keeps_the_destination_of_a_running_get` (same
  file).
- A log line is a call out too: it runs the subscriber, which is the
  application's code and can panic. On a path that must not unwind, run the
  line in `contain_panic`. The line for a renewal's panic ran outside it, and
  a subscriber's panic unwound the GET's task as the renewal's panic had:
  `a_subscriber_that_panics_on_a_renewals_panic_keeps_the_destination_of_a_running_get`
  (same file).
- A value that can run caller code when it drops must not drop while its
  thread unwinds. A drop that panics there aborts the process. Keep the
  value outside the `catch_unwind` closure, and drop it in a `catch_unwind`
  of its own. A held report's handler dropped inside the closure that called
  it: `a_handler_that_panics_and_panics_on_drop_does_not_abort_the_process`
  (`lib/velo/src/transports/tests.rs`).

**Failure.** A peer-table mutex around route writes deadlocked. An unregister
held it and waited for the shard that a failing send held, and the send's error
handler waited for the mutex to register a peer.

Another failure: a callback ran while its caller held a shared map's guard, and
a lock's holder waited for that map. A send's error handler ran inline and
registered peer Q, on the send's own shard, while a registration of Q ran. The
handler waited for Q's registration lock. The registration held that lock and
waited for the shard, to publish Q's route. The send held the shard until its
handler returned. A record that every transport refuses deadlocked too: it
publishes nothing, but it waits for the lock
(`a_refused_registration_can_return_to_an_inline_error_handler`). So did an
earlier send's failure that a later send reported
(`an_earlier_sends_failure_reported_by_a_later_send_waits_for_its_route`).

The report hold that fixed this covered only the transport's `send_message`,
and two paths went around it. A reply too large for its transport dropped its
payload at an early return, under the guard. The payload's destructor sent a
frame whose handler registered the same peer, and waited for the shard its
own thread held
(`a_destructor_send_from_an_oversized_reply_can_register_the_same_peer`). And
a thread-local report list was gone when a thread-local destructor sent at
thread exit, so the report ran at once, under the guard
(`a_send_at_thread_exit_delivers_its_report_outside_the_route`). The same
list dropped the reports it held when the send or a handler panicked, so their
callers waited for responses that never came.

A peer record dropped under a lock too. A registration dropped the record it
replaced, and a record that every transport refused, while it held the peer's
registration mutex. The record's drop registered the same peer, and waited for
the mutex its own thread held
(`a_replaced_peer_record_can_register_its_peer_when_it_drops`). An unregister
dropped the removed record before it told the transports. The record's drop
registered the peer again, and the unregister then removed that registration's
transport state and left its route
(`a_removed_peer_record_can_register_its_peer_when_it_drops`).

**Test.** From inside the call out, wait with a 1 s to 2 s bound for another
thread's work that needs the lock, such as registering a peer or dropping the
last client. For a vacant entry, find a peer on the same shard with
`try_get_mut`, and unregister the first peer twice. For a callback under a
map's guard, put the second peer on the guarded shard: hold the first peer's
entry, and take a candidate for which `try_get_mut` returns `Locked`. Pause the
second peer's registration inside `Transport::register`, and release it only
when the callback waits for its lock: the backend's `registration_contentions`
count has risen, which counts only a registration that found the lock held.
Cover each way a transport reports during a send. Wait on a channel each thread
sends to when it finishes, then join it, so a deadlock fails the test in time
and a panic fails it too. A drop that reports to the test can run while its
thread unwinds. It must not panic when the test has gone: ignore a closed
channel there, or the test binary aborts. Run a test whose failure is an
abort, or which needs a subscriber that panics, again in a child process
(`passed_in_child`). A runtime's drop waits for its blocking tasks, so a
deadlocked `spawn_blocking` hangs the test instead. For a task that waits on a
side effect, hold the side effect at a gate whose channel nobody reads, let
the work finish, and check that the task releases within 1 s. To check where a
caller value drops, build it from `Bytes::from_owner` with an owner whose drop
records whether `try_get_mut` finds the shard `Locked`, and check that the
owner did drop. Check it in the drop itself, not only in the handler of a send
that the drop makes: inside a report hold, that handler waits for the guard
wherever the value dropped. For a lock that the drop could need, make the drop
take it: register the record's own peer from the drop. For thread exit, set a
thread-local with a destructor before the thread's first send, and send from
that destructor.

Test: `transports::tests::unregister_does_not_block_registration_from_an_active_send_error_handler`,
`transports::tests::a_send_error_handler_can_register_a_peer_whose_registration_runs`,
and one test per path in `transports::tests::route_guard`
(`lib/velo/src/transports/tests.rs`).

## 4. Tear down in the order of what depends on what

**Rule.** At teardown, stop a part only after the parts that need it are done,
and end work that cannot finish while what it needs exists.

- `CancellationToken::cancel` (tokio-util 0.7) wakes the waiters of each
  direct child of the cancelled token before the token's own. It moves a
  child's own children up and wakes them after that child. Wake order is run
  order only on a current-thread runtime. When one task must act before
  another stops, give the second its own token, which the first cancels after
  it acts. A frame loop waits on a child token per connection for another
  reason: each poll of a waiting future locks its token's waiter list, and a
  child's list is not shared by every connection on the node.
- Stop QUIC stream readers only when this side ends the connection. A peer can
  close once its last frames are acknowledged, which means only that they
  reached this side's buffer, and a read on a closed connection returns the
  buffered bytes, then the end. So when the peer closes (`accept_bi` fails),
  let each reader finish, or frames the dialer counts as delivered are lost.
- A UCX flush close waits for a request that waits for its peer, and after the
  close nothing can cancel it: a second close, FORCE or not, is refused.
  `ucp_worker_destroy` does not purge it, so its callback never runs, and its
  rkey and its request leak. Give the operation a bounded time to finish before
  the first close, then FORCE-close: that purges requests with
  `UCS_ERR_CANCELED` and runs their callbacks while the worker exists. FORCE
  after a flush close is too late: a puller that shut down over TCP during a
  GET failed with "an unpacked rkey outlived the transport".

**Failure.** The QUIC stream readers, on a child of the node-wide teardown
token, woke before the connection task. A reader dropped its stream, the peer
got a STOP_SENDING instead of the connection close, and the dialer warned of
unread frames on every peer restart. Now the connection task closes the
connection, then cancels the readers' own token.

**Test.** On a current-thread runtime, build your own child of the teardown
token before the code under test, so the cancel reaches it last, and poll it
with a waker that blocks, and check what the peer sees. For UCX, hold the
puller's progress thread, let the owner run one pass, hold the owner, shut the
puller down, and check that its unpacked rkey count is 0. Never let the owner
run again: UCX 1.22 can call `ucs_fatal` on a GET request from a gone puller,
or fail an assertion while it discards an endpoint with queued replies. Run it
in a child process.

Test: `transports::quic::transport::tests::teardown_closes_the_connection_before_child_readers_stop_streams`
(`lib/velo/src/transports/quic/tests.rs`).

## 5. Measure a time span from the event that starts it

**Rule.** Start and read a timer at the events it bounds.

- When one deadline bounds several blocking calls, compute the time left just
  before each one. Setup between the reading and the wait is spent
  twice.
- An idle timer counts from the peer's first message, not from the end of our
  setup. Otherwise the UCX idle reaper closes A's endpoint while B's first
  frame waits for B's `ucp_ep_create`, and B's next Messages to A are lost.
  `EP_SETUP_BOUND` (5 s) ends that protection for a peer that never answers or
  died. After it, a reap still needs more than the timeout idle, with no send
  or RMA operation in flight.
- A test that waits for an operation, then its counters, starts one deadline
  before the operation and reports which wait expired: a deadline on the
  counters alone never starts if a reply is missing.
- `tokio::time::timeout_at` polls its future before its timer, so a future that
  finishes at its first poll after the deadline returns as if it were in time,
  when the thread was held or the answer came from another task. Check the
  clock again before acting on the answer. In a send's peer miss, that check
  keeps an expired send from registering its peer and having the remote run a
  handler for a caller that gave up. Without it, an expired send that met a
  full lookup queue failed as an overload, not as `RequestTimeout`. A reply's
  lookup skips the checks: its bound is the node's own, and its caller may
  still wait.

**Failure.** A stopping ZMQ sender took a send's timeout from its drain budget,
then created the socket. The send still waited the whole timeout, and the drain
overran its one-second budget.

**Test.** Hold the code between setup and wait with a per-thread test hook until
the deadline passes: the call must fail at once. Freeze A's reaper clock
(rule 10), let A send, and move the clock two timeouts with nothing from B: A
keeps the endpoint. Let B answer: idle time counts from B's frame. In a second
test, where B never sends, move the clock to the setup bound: A keeps the
endpoint. Advance one idle timeout beyond the bound so another scan runs: A
closes it. For the late poll, block the one runtime thread in discovery past
the call's timeout: the call times out and the handler never runs. In a second
test, stall the callee's handshake on its own thread: the send is still made
(`peer_miss_tests::a_lookup_answer_after_the_deadline_never_sends`,
`peer_miss_tests::a_slow_handshake_still_sends_after_the_deadline`).

Test: `transports::zmq::transport::tests::a_stopping_sender_rechecks_its_budget_after_socket_setup`
(`lib/velo/src/transports/zmq/transport.rs`).

## 6. Wait for a lasting fact that the event itself moves

**Rule.** Wait for proof that the code handled the event: a fact that stays
true once it holds, such as a counter that only grows, a set `OnceLock`, or a
closed channel. Do not read state once, or wait for a state that the code
ends by itself.

- State set after a hand-off can trail what the test sees on the far side:
  wait with `eventually` or a test hook. `send_singleton` counts
  `velo_streaming_mux_rendezvous_singletons_total` after `fire_singleton` sends
  the batch, so a read when the batch reached the capture gave 0. The consumer
  counts a slot closed in `velo_streaming_mux_live_slots` after it hands the
  reader the terminal, so a read when the reader's channel closed gave 1.
- To show that a send gave no frame to a transport, count where the frame
  leaves the sender. The receiver's inbound count rises only when the frame
  arrives. Two downgrade tests read that count when the refused send
  returned, and passed with a frame on its way. They now read
  `CappedUds::outbound_messages` before and after the send:
  `a_downgrade_in_progress_refuses_a_staged_named_send`
  (`lib/velo/tests/transport_choice/staged.rs`).
- A barrier proves an event was handled only if the event brings the loop
  there. An event dropped early, or handled in a wake past the barrier, leaves
  the loop to arrive at some later wake.
- `tokio::time::interval` ticks at once, but only at its task's first poll,
  which a loaded host delays. In the mux tests that first tick, the only
  one in an hour, retires every idle batcher. Wait for `MuxCore::ticks` (test
  builds) before you set up state that a tick changes.
- A fact that another path also moves is no proof. A lease ends by a detach
  or by the reaper, and the reaper frees the slot before it counts the reap.
  A test waited for the slot to go, then read the reap count, and passed with
  the detach removed. Count the detach where the owner takes it
  (`rendezvous_detached_leases`, `test-helpers`):
  `a_cancelled_rdma_get_renews_its_lease_while_the_get_runs`
  (`lib/velo/tests/rendezvous_rdma.rs`).

**Failure.** The mux control inbox dropped a reply for an ended session. The
batcher woke, found nothing, and returned to its select before the barrier.
Only the probe tick, every 5 s while a slot is live, brought it there, and a
delayed tick failed the test.

**Test.** Print which work reached the barrier. Wait for
`BatcherHandle::control_settled`: nothing pending, and every control drain the
batcher took is applied. Removing both session checks
(`ControlInbox::peer_stopped`, `on_owned_control`) must fail the test. Either
one alone still stops the reply. Run one tick by hand where a late tick lands.
A fired mux watchdog shows as the anchor gone, the sender's channel closed,
and no live slot. To show it did not fire, wait until it judged more windows
than a firing needs (`watchdog_windows`).

Test: `streaming::messenger_mux::peer_batcher::tests::egress::a_delayed_payload_refusal_reply_spares_a_reused_slot`
(`lib/velo/src/streaming/messenger_mux/peer_batcher/tests/egress.rs`).

## 7. Keep the test's own steps out of the state it checks

**Rule.** The test's own steps must not change what it checks, or fail because
the event has already happened. When the server can end a call, do not
`unwrap` a send on the channel that feeds it. Read the verdict from the
response.

The mux watchdog ends a stream whose sender holds credit and sends nothing for
three heartbeat windows. One test failed on its own send after the watchdog
fired. Another's first reads of a parked sender's records gave credit back, so
the watchdog correctly fired before its last read.

**Failure.** A gRPC test sent an oversized frame and then the terminal. The
server ended the call, which dropped the request body, and the terminal send
failed with `SendError`.

**Test.** Wait for `Sender::closed`, then send: the send fails every time. Wait
300 ms before the sends, or four windows after the first read. Hold credit back
until one sweep returns it.

Test: `streaming::grpc_transport::tests::a_call_the_server_ended_first_still_reads_as_an_error`
(`lib/velo/src/streaming/grpc_transport.rs`).

## 8. Force an interleaving with a gate, not with timing or wakes

**Rule.** To hold a state while the test checks something, use a gate the test
controls, and assert that the state held at the check. Do not count on slow
work, a short timeout, or an arranged wake.

- `tokio::time::timeout` polls the inner future before its timer, so an
  operation that finished while the test was descheduled returns its result.
  A GET-cancel test with a 1 ms timeout now holds the owner's progress thread,
  aborts the GET task, and asserts that the task was cancelled
  (`is_cancelled()`) and the GET is still in flight.
- Another wake (a heartbeat, a credit reply, a timer) can reach a task while
  its poll runs: tokio marks it notified, and it runs on another worker. So
  on a multi-worker runtime, arranged wakes cannot force a stall behind the
  LIFO slot. Assert the workaround. `lib/velo/tests/streaming/held_thread.rs`
  keeps the stall as an ignored test.
- A blocking wait on a tokio worker, such as a condvar in a test pause, goes in
  `tokio::task::block_in_place`. A task the paused code woke can sit in that
  worker's LIFO slot, where no other worker takes it (see "A task that holds
  its worker thread stalls velo's tasks" in
  [Limitations](../appendix/limitations.md)). A QUIC reader paused in
  `record_frame` left the sender's `stopped()` waiting for an acknowledgement.
- Hold a watchdog with `DrainSignal::hold_watchdog` (test builds) until the
  records the test needs have arrived, or in a byte-budget test have been read.
- To show that a thread waits, wait until it reaches the wait, then check for
  a while that it does not finish. A sleep and one check prove nothing: a
  thread that has not started has not finished either, so on a loaded host
  the check passes with the lock removed. A second registration of a peer has
  reached the per-peer lock when the registration contention count has risen
  by one (`Velo::registration_contentions`, `test-helpers`):
  `a_completed_downgrade_is_not_undone_by_an_earlier_registration`
  (`lib/velo/tests/transport_choice/staged.rs`). The count rises only when a
  registration finds the lock held. A count of the lock's `Arc` shows a
  clone, not a lock attempt.
- A watch for an event that must not happen makes its last check at or
  after its deadline. A `while now < end` loop makes no check when the
  thread runs late after it set `end`. A test of a cancelled GET watched the
  owner's slot for 200 ms in such a loop. With the thread held for 250 ms it
  opened its gate unchecked, and passed with a detach that the cancel had
  sent. Read the clock, check, and leave only after a check that started at
  or after `end`:
  `a_cancelled_rdma_get_keeps_the_owner_slot_until_the_get_finishes`
  (`lib/velo/tests/rendezvous_rdma.rs`).

**Failure.** The UCX reaper test sent 64 MiB over the tcp lane to keep GETs in
flight through a 10 ms idle window. Under load the transfer finished first. A
tcp-lane GET needs the owner's progress thread, which the test now holds with
the `progress_hold` seam.

**Test.** Add a `#[cfg(test)]` seam if the code has no gate, and hold it through
the check, under load. Force other interleavings under a
debugger or with a concurrent wake. On one worker thread a plain wait hangs
every time. Keep two workers in the real test, so it fails instead.

Test: `transports::ucx::transport::tests::an_endpoint_with_an_inflight_get_is_not_reaped`
(`lib/velo/src/transports/ucx/tests.rs`).

## 9. Count the event, not the time it costs

**Rule.** A unit test must not check speed, except a lower bound that proves a
wait: speed belongs in a benchmark. When a defect costs time, count the event:
lost packets, retries, timer fires. A test timeout only catches a hang, and is
long. Set the code's own timeouts long in the test, through a seam if needed,
and wait for the event, not a fixed time or a quiet spell. These fired on
stalled hosts:

- A QUIC peer's 1.5 s idle timeout, while its node stalled between a frame
  and its close.
- The 2 s close wait of `closed()`. An acknowledgement read after a stall gives
  quinn an RTT sample with the stall in it, and draining outlasts the wait.
- A 2 s rendezvous lease, with 1 s left for a renewal: the owner reaped it.
- `TCP_USER_TIMEOUT`, against a peer that never reads, when a test took over
  30 s to encode.
- A QUIC writer's 1 s wait for its last acknowledgement. It closed, warned that
  frames can be lost, and some were neither delivered nor failed. With a 30 s
  grace none failed. The test waits until each frame is delivered or failed,
  not for a 3 s quiet spell.

In the mux reply tests under `Manual`, only a reply's own window moves its
batch, because a probe wake writes a reply only when it is overdue. A close or
terminal still moves replies staged before it. A window that never started is
never overdue, so a long wait still catches a reply stuck behind a flush. Do
not assert which wake wrote the batch: after a stall, the staging wake can find
the window over.

A lower bound starts its clock before the call that starts the work. A send is
eager: the remote handler can run before `send` returns, and a preemption
between the call and the clock read steals time from the bound. A unary
handler slept 500 ms, and a test that started its clock after `send` saw less
than 500 ms on a loaded runner, though nothing was wrong.

**Failure.** QUIC large-frame tests timed 200 round trips of 64 KiB against
2 s, because a send batch over the UDP datagram limit is lost on every flight.
Under load they failed with no packet lost. They now read quinn's
`lost_packets` through the `record_dialed` seam.

**Test.** When `clamp_to_gso_batch` returns its input, the test counts about
2,500 lost packets. When `stage_reply` does not start the reply window, the
reply tests fail. To force a stall, have a thread run `kill -STOP` on the
process 10 ms after the send, and a child send `SIGCONT` 2.5 s later. For a
lower bound, put a 100 ms `std::thread::sleep` between the call and the clock
read: with the clock after the call the assertion fails, with it before it
passes (`admitted_finishes_while_a_unary_response_is_outstanding`,
`lib/velo/tests/send_results.rs`).

Test: `transports::quic::transport::tests::large_frames_round_trip_at_a_jumbo_mtu`
(`lib/velo/src/transports/quic/tests.rs`).

## 10. Put every timed decision on a clock the test controls

**Rule.** Route every time read of a timed decision (an idle reap, a watchdog,
a flush window) through one clock that a test can freeze and move, which is
`Instant::now()` in a normal build. Count wrong decisions: an outcome such as
"the endpoint is open" also depends on the peer's speed. Before a test moves
the clock, wait for work in flight that reads it.

- Tokio timers: `tokio::time::pause()` on a current-thread runtime, where the
  clock moves only when every task is idle. On the real clock, a lane fed every
  5 ms under a 100 ms idle TTL was reaped during stalls.
- The UCX idle reaper: `ReaperClock` (`transports/ucx/clock.rs`).
- The mux `FlushGate`: a `GateClock`, with no fields outside test builds,
  which tests from `harness_with_clock` move with `ManualClock::advance`.

**Failure.** On the real clock a stall ends a timer inside the check. UCX
tests that count a peer's frames as use failed under load, though each reap was
right: no frame from B had reached A for the 500 ms timeout.

**Test.** Move the clock a quarter timeout at a time, with a scan after each
move. The count `eps_reaped_while_active` must stay 0, and rise when the
inbound stamp is removed. A's send can complete after B has the frame, so B's
frame does not prove that A stamped its send. Before a move, wait for
`inflight_ops` to reach 0, then two passes (`sends_completed`). Otherwise a
completion made late by a 300 ms sleep in `send_trampoline` stamps the moved
time, and the endpoint is idle for exactly the timeout, which a reap must
exceed.

Test: `transports::ucx::transport::tests::a_peer_that_keeps_sending_responses_keeps_its_endpoint`
(`lib/velo/src/transports/ucx/tests.rs`).

## 11. Check a log line in a process of its own

**Rule.** Do not capture logs with `tracing::subscriber::set_default` in a
shared test binary. Use `tracing::subscriber::set_global_default` in a child
process (`logs_in_child` reruns the test with `--exact`) or a binary of its
own. Require an expected line from the same capture before you accept "no
warning": a per-thread capture in a shared binary can catch nothing at all,
not even the transports' start-up lines.

`tracing` decides once per call site, for the whole process, whether a
subscriber wants it. A `set_default` subscriber is seen only on its own thread.
While it is the only subscriber alive, a site first reached on a thread with no
subscriber is marked unwanted on every thread, and the test's line is dropped.

**Failure.** A QUIC test failed with "nothing warned" although its writer
reached the `warn!`, because another test reached it first.

**Test.** Hold the `set_default` subscriber, and reach the call site first from
a thread with no subscriber: the old test fails every time. If that thread
reaches the site before `set_default`, it passes. Change the warning's text:
the fixed test must fail.

Test: `transports::quic::transport::tests::a_forced_close_warns_of_frames_the_peer_did_not_read`
(`lib/velo/src/transports/quic/tests.rs`).

## 12. A dead peer holds its port for the whole test

**Rule.** A test whose peer never answers holds that peer's port to the end.
A port bound and closed for a "dead" address is free for another test in a full
`--lib` run.

- For a connect that succeeds with no protocol reply, such as a ZMQ handshake,
  keep a `TcpListener` bound and never accept. The kernel completes the
  connect into its backlog, and no ZMTP greeting comes back.
- For a connect that fails, keep a socket bound that never listens
  (`tokio::net::TcpSocket::bind`, no `listen`), without `SO_REUSEADDR` or
  `SO_REUSEPORT`, in a named variable. The kernel refuses the connect. If
  another listener takes a freed port instead, a TCP writer's connect succeeds,
  and its test hangs.
- To check that a socket closed, read `/proc/self/fd` (skip where missing). Do
  not connect to the freed port, where `closed_releases_running_listener` can
  find another test's listener.

**Failure.** Another test's ZMQ ROUTER took the ZMQ drain test's freed port,
and the "dead" peer got every frame.

**Test.** Bind a ZMQ ROUTER to the ZMQ test's freed port before the drain, or a
listener to the TCP test's before the connect: each old test fails every time.
With the port held, that bind fails with `EADDRINUSE`.

Test: `transports::tcp::transport::tests::test_writer_task_drains_on_connect_failure`
(`lib/velo/src/transports/tcp/tests.rs`).

## 13. Show which failure you got

**Rule.** A test that expects a failure checks which one. Read a crash's signal
before guessing its cause.

- velo leaves UCX's software RMA off, so a GET over TCP is refused. A test that
  needs one sets `UcxTransportBuilder::allow_software_rma(true)`, and matches
  `RmaError::NoNativeGet` for a refusal or `RmaError::Ucx` or
  `RmaError::ShuttingDown` for a cancel. Without the opt-in, tests of a GET in
  flight passed because the GET was refused. The opt-in brings back the UCX
  1.22 owner abort (rule 4).
- `signal: 11, SIGSEGV` alone is not a stack overflow. Rust reports one as
  SIGABRT with `thread '<name>' has overflowed its stack`: its SIGSEGV handler
  knows the guard page of each thread it starts (test threads, `std::thread`s,
  tokio workers), and stack probes make a large frame, such as 256 KiB, touch
  it. This holds in debug and `-C instrument-coverage` (Coverage job) builds,
  unless SIGSEGV had a handler or was ignored when Rust started. Look at native
  code, `unsafe`, and the host. A memory limit gives SIGKILL (exit 137).

**Failure.** A bare SIGSEGV in a CI Coverage run looked like a stack overflow,
but `RUST_MIN_STACK` at 64 KiB or 128 KiB gave SIGABRT and the message every
time.

**Test.** Rerun the binary from a test, overflow a 64 KiB stack in the child,
and check for SIGABRT and the message. With `trap '' SEGV`, it must fail with a
bare SIGSEGV.

Test: `crash_report_tests::a_stack_overflow_aborts_with_a_message_not_a_bare_sigsegv`
(`lib/velo/src/crash_report_tests.rs`).

## 14. Under `pipefail`, give `grep` a here-string

**Rule.** In bash with `set -o pipefail`, do not pipe a variable into `grep -q`
or `grep -m`, as in `echo "$out" | grep -q`. Use `grep -q X <<<"$out"`.

**Failure.** `grep -q` exits at its first match and closes the pipe. An `echo`
with output left gets SIGPIPE, the pipeline exits 141, and the check fails
although the text is there. bash writes `echo` one line per `write()`, so any
size can fail. `scripts/check-semver.sh` could skip a changed crate this way.

**Test.** On output larger than the pipe buffer, the pipe form fails nearly
every time. Search the scripts for it, with any options.

Test: `(pipe) a here-string check survives output a pipe check fails on`
(`scripts/check-semver.test.sh`).
