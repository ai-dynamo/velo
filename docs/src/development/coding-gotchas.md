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
- A check made before a map entry is taken does not cover the insert. A send
  can reach a transport after `unregister` of its peer (rule 3). ZMQ made the
  peer's admission gate again for such a send. NATS and UCX checked the
  registration and made their state in a second step, so an `unregister`
  between the two left a gate, or a connection with its task. Nothing removes
  the state of a peer that is not registered. Check the registration under
  the entry of the state (`peer_state::for_registered`). In `unregister`,
  remove the registration first and the state second.
- A read before a slow wait is stale when the wait fails. A reply's lookup read
  the peer table once, then asked discovery for its caller. While discovery
  hung, the caller's `_hello` registered it again. The lookup ran out and
  dropped a reply that had a route, and a discovery refusal did the same. Read
  the table again before acting on the failure.
- A check made before a wait is stale after it. A named send checked that the
  peer can fetch a staged payload on its route, then waited for a response
  slot. The peer was forgotten and registered again with a bare record during
  the wait, which removed the capability. The send staged anyway, and sent a
  handle that the peer could not fetch. Check where the act happens:
  `send_message` checks again where the payload stages, so the fast path, a
  slot wait, and the slow path's handshake all meet the check. To test it,
  take every slot, start the send, register the peer again, then free the
  slots
  (`transports::choice::messenger_tests::a_queued_named_send_uses_the_current_routed_fetch_capability`).
- A flag set after the change it reports is stale until it is set. The
  NIXL observer puts a new registration in the peer table, then sets
  `changed` and wakes the worker. A GET for the new registration could
  reach the worker first and meet the old connection, and the read moved
  by chunks. The GET now retires the old connection itself when no READ
  uses it. To test it, change the table and leave the flag unset
  (`rendezvous::rdma::nixl::worker::tests::a_get_for_a_new_registration_retires_the_old_connection`).
- Two timers due at the same instant fire in either order. A read and its
  pull ran out at the read's limit together. When the pull's task ran first,
  it skipped the done because the limit left no time, and answered
  `Transport`. The caller got that answer, and the owner kept the attach for
  its full timeout. Both sides must give the same answer, `TimedOut`, and the
  cleanup must not depend on the time left. To test it, poll the caller only
  after the transfer has ended
  (`rendezvous::reader::tests::over_ucx::a_read_whose_transfer_ends_at_its_deadline_times_out_and_ends_its_attach`).
- A late reply can add state for a peer that is gone. An attach answer came
  after an unregister and put the owner's arena metadata back in the reader's
  cache, where it stayed for the life of the process. The cache hears of an
  unregister under the route's entry, so a check of the registration under
  the cache's own entry takes the two locks in the other order and can
  deadlock. Insert, then read the registration again, and remove the entry
  if the peer is gone. Keep the answer only if the entry still holds what the
  request named
  (`rendezvous::reader::tests::over_ucx::an_attach_reply_after_peer_change_keeps_no_stale_arena`).
- A list of due items is stale when each item is acted on. A sweep listed
  the expired leases, then reaped each. A renewal between the two moved the
  deadline and returned true, and the lease was reaped anyway. The hold
  sweep lists only keys, and decides on each hold under its anchor's entry.
  A key whose hold a done or a release already ended does nothing. To test
  it, end the hold from a hook that runs after the sweep lists its keys and
  before it takes the entry
  (`rendezvous::store::holds::tests::a_done_after_the_sweep_listed_its_attach_is_not_ended_again`).
- A time read before a lock is stale once the lock is held. The hold calls
  read the clock, then took the anchor's entry, and a renewal batch read it
  once for all its entries. A pull after the deadline was refused with
  `Ended`. The batch then renewed the same attach from its older time, and
  the done answered `Alive`. Read the clock after the entry is taken. The
  calls on one anchor then see the time move forward in the order they hold
  the entry. To test it, move the test clock from a hook that runs right
  after the entry is taken
  (`rendezvous::store::holds::tests::a_call_that_waited_for_the_entry_uses_the_time_it_got_it`).

**Failure.** A rendezvous payload is freed when nothing holds it. Its owner
and its last reader each dropped their own count and loaded the other, so
the payload leaked for the life of the process. Now each call that ends a
hold changes it under the anchor's `DashMap` entry, then frees the anchor in
`remove_if` if no hold is left (`free_if_dead`). The check and the remove run
under the shard's write lock, so the call that runs second sees no hold.

**Test.** Start both sides on a `std::sync::Barrier`, for a few thousand rounds,
and run the test 50 times. Read a gauge while every thread waits at the next
barrier, and compare it with the true count. For a check, change the state
before the use: unregister before `ensure_peer_ready`, then downcast the error
and check its peer ID. Or fence inside the remove with
`FaultStore::fence_next_remove`. For a reply lookup, hold discovery until the
lookup is running, register the caller with the callee, then let it fail: the
caller must get the answer
(`peer_miss_tests::a_reply_whose_lookup_ran_out_uses_a_route_that_came_back`,
`peer_miss_tests::a_refused_reply_lookup_uses_a_route_that_came_back`). For a
check that must run under a map entry, try the entry from inside the check:
`try_entry` returns `None` while a guard holds the shard
(`transports::peer_state::tests::the_registration_check_runs_under_the_entry`).
Then send after an unregister, and count the state that is left
(`a_send_after_unregister_leaves_no_gate`, ZMQ).

Test: `rendezvous::owner_release_tests::the_owner_drop_and_the_last_done_together_free_the_anchor`
(`lib/velo/src/rendezvous/owner_release_tests.rs`).

## 2. Change linked state in one critical section

**Rule.** When two pieces of state must agree, change both in one critical
section, and take each later step from what it recorded.

- A mux slot id must not come back while a reply for its last stream
  can still arrive. The peer names our slot by id alone in a
  `CreditUpdate` or `CloseSlot`. A batcher recreated after eviction
  started again at generation 0. A late grant for the old stream then
  widened the new stream's window, and the consumer ended that stream
  when the producer spent it. Every batcher for a (peer, route, lane)
  now takes generations from one `SlotGenerations`, when a slot opens.
  On the receive side, number opens under the slot table lock and keep
  that number with each grant. A failed credit write then ends only the
  stream that earned it, and epoch death reposts only credit whose
  stream still holds its slot. Session numbers cannot order streams,
  because tickets can open in any order. In
  `a_late_grant_for_an_evicted_batchers_stream_does_not_reach_the_next_one`
  (`lib/velo/src/streaming/messenger_mux/tests.rs`), evict the batcher,
  open a new stream, then send the old grant. In
  `a_late_credit_failure_leaves_the_replacement_stream_open`
  (`ingress/tests.rs`) and
  `epoch_death_reposts_no_credit_for_a_stream_that_left_its_slot`
  (`peer_batcher/tests/control.rs`), open the same slot in a new epoch
  before the failure or the repost.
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
- A rendezvous read's `Decision` keeps who ended the read in an atomic and
  the destination under a lock. The transfer took the destination after the
  caller had left, and sent an attach failure, with the destination, while
  the caller left without it. Either way an unused writer was lost. Read the
  state under the destination's lock before the transfer takes it, and end
  the read in the state before the transfer answers, so the caller waits for
  that answer
  (`rendezvous::reader::tests::over_ucx::decision_keeps_the_unused_writer_when_attach_races_leave`).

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
before a call that can block or run another party's code. The exception: a
callee that must not block or call back (rule 2).

- A transport runs a send's `TransportErrorHandler` inline: in a send that
  fails at once, in a send that drops a dead connection with frames queued,
  and in `Transport::unregister` for queued sends. A handler can call back
  into the backend, for example to register a peer. So `VeloBackend` copies
  a peer's route out of `primary_transport` (`route_of`), and calls a
  transport with no entry held. Add no backend lock of its own around route
  writes, and hold no lock or entry across `Transport::register`,
  `Transport::unregister`, or a send.
- A copied route can be stale. An unregister of the peer can run whole
  between the copy and the transport's send. The transport fails that send
  and keeps no state for the peer (rule 1).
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
  whole side loop, or move the side work to a task of its own. Renewals now
  run in one renewer task for the instance (`rendezvous/reader/renewer.rs`):
  `a_cancelled_get_releases_its_destination_while_its_renewal_waits`
  (`lib/velo/src/transports/ucx/tests.rs`).
- Such a task must also keep a panic of its side work to itself. A panic in
  a renewal's send, for example from a transport's `send_message`, unwound
  the GET's task. That dropped the destination's reservation while UCX still
  ran the GET. Catch the side work's panic where the loop calls it. The
  renewer runs each call to the messenger in `contain_panic`:
  `a_renewal_that_panics_keeps_the_destination_of_a_running_get` (same
  file).
- A log line is a call out too: it runs the subscriber, which is the
  application's code and can panic. On a path that must not unwind, run the
  line in `contain_panic`. The line for a renewal's panic ran outside it, and
  a subscriber's panic unwound the GET's task as the renewal's panic had:
  `a_subscriber_that_panics_on_a_renewals_panic_keeps_the_destination_of_a_running_get`
  (same file).

**Failure.** A peer-table mutex around route writes deadlocked. An unregister
held it and waited for the shard that a failing send held, and the send's error
handler waited for the mutex to register a peer.

Another failure: a send held its peer's route entry across the transport's
send. An unregister of the peer waited until the send's error handler
returned. A handler that registered a peer on the same shard waited for the
entry that its own thread held.

**Test.** From inside the call out, wait with a 1 s to 2 s bound for another
thread's work that needs the lock, such as registering a peer or dropping the
last client. For a vacant entry, find a peer on the same shard with
`try_get_mut`, and unregister the first peer twice. To show that a call out
runs under no entry, look from inside the callee: `try_get_mut` returns
`Locked` for a shard that any guard holds, also a guard of the calling
thread. Check that each callee ran, or a path that the test never took
passes it. For a task that waits on a side effect, hold the side effect at a
gate whose channel nobody reads, let the work finish, and check that the task
releases within 1 s. Run a test that needs a subscriber that panics again in
a child process (`run_child_test`).

Test: `transports::tests::unregister_does_not_block_registration_from_an_active_send_error_handler`
and `transports::tests::no_transport_call_runs_under_the_route`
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
- An answer at teardown can come before the work ends. The UCX worker answers
  `ShuttingDown` for a GET that UCX has not finished, and UCX can write the
  GET's destination until `ucp_worker_destroy` returns. So the worker keeps
  the caller's hold on the destination with the operation. The completion
  callback lets it go, or teardown does after the destroy. A hold let go with
  the answer would give the range to the next allocation while UCX writes it.
  A bounce read asks the owner to refill a buffer only once the GET that read
  it let go of its destination, not once it answered:
  `a_fill_waits_until_the_get_before_it_lets_go_of_its_buffer`
  (`lib/velo/src/rendezvous/reader/tests/over_ucx/owner_bounce.rs`).
- A release that returns success may not have stopped the work. NIXL
  1.6.0's `release_xfer_req` cancels the UCX request of a READ in flight
  and returns success while the NIC can still write the destination. A
  teardown that released, then deregistered, could meet that write. The
  NIXL worker waits for each READ to end, closes its connections, then
  deregisters. A test-only seam records the steps
  (`rendezvous::rdma::nixl::worker::tests::shutdown_drains_a_posted_read_before_disconnect_and_deregistration`).
- Wait for work in flight with the count's own wake, not with samples of the
  count. A sample misses the short zeros between the calls of a busy
  handler. The rendezvous drain sampled the in-flight count every 100 ms, and
  a handler busy 1 s at a time held `WaitForever` shutdown for 8 s or more.
  `ShutdownState::wait_for_drain` returns at the first zero after it begins.
  It once read the count again after its wake, and on loaded CI runners the
  next call's guard was there first, so the same test took 5.0 s and 9.0 s
  against a bound of 4.5 s. Poll the wait by hand to test it
  (`transport::tests::wait_for_drain_returns_at_a_zero_that_new_work_follows`,
  in `velo-ext`). After that wait, read the holds again, because a handler in
  flight can stage a send as it returns
  (`rendezvous::shutdown_tests::a_busy_handler_does_not_hold_the_drain_after_the_last_hold`,
  `rendezvous::shutdown_tests::a_message_sent_while_the_drain_waits_for_handlers_is_read`).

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
in a child process. For a hold, answer through teardown's own abandon code,
and check that the hold lives until the callback or the release after the
destroy (`transports::ucx::worker::rma_op_tests::the_abandon_answer_keeps_the_hold_until_ucx_is_done`).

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

- An ordered lane frees capacity after the handler returns. Waiting
  for the handler to record its item let the next admission race that
  return. In `capacity_frees_as_the_lane_drains`
  (`lib/velo/src/messenger/server/lanes.rs`), wait for the pending count
  to reach zero. To reproduce the race, pause the handler after the push.
- Take both nodes' frame counts before starting an attach. The first
  `OpenSlot` can already be in flight when attach returns. Starting then
  counted its arrival without its send and the counts never agreed.
  `a_stream_opened_by_attach_rides_the_named_transport` in
  `lib/velo/tests/transport_choice/streams.rs` warms the peers first and
  accounts for the attach request and reply in the same interval.
- Claim a matching bind before reporting a route mismatch. Closing an
  unclaimed bind lets the watchdog withdraw its feed, so a late reader
  saw `SenderDropped` instead of the transport error. In the same file,
  `an_open_that_lost_the_route_is_rejected_even_for_a_late_reader` waits
  for the producer to receive the rejection before it polls the anchor.
- State set after a hand-off can trail what the test sees on the far side:
  wait with `eventually` or a test hook. `send_singleton` counts
  `velo_streaming_mux_rendezvous_singletons_total` after `fire_singleton` sends
  the batch, so a read when the batch reached the capture gave 0. The consumer
  counts a slot closed in `velo_streaming_mux_live_slots` after it hands the
  reader the terminal, so a read when the reader's channel closed gave 1.
- A chunked read gives the caller its bytes, then sends its done. A frame
  count that stopped at the reply missed the done, one fetch short. Wait
  until the owner frees the slot, which it does when it takes the done:
  `staged::every_staged_frame_follows_the_call_route`
  (`lib/velo/tests/transport_choice/staged.rs`).
- A gauge that falls as work ends does not count the work started. A test
  waited for eight GETs in flight at once and failed when the first GET
  ended before the last was posted. Wait for the GETs in flight plus the
  GET tasks finished: `transports::ucx::transport::tests::unmap_waits_for_inflight`
  (`lib/velo/src/transports/ucx/tests.rs`).
- A barrier proves an event was handled only if the event brings the loop
  there. An event dropped early, or handled in a wake past the barrier, leaves
  the loop to arrive at some later wake.
- `tokio::time::interval` ticks at once, but only at its task's first poll,
  which a loaded host delays. In the mux tests that first tick, the only
  one in an hour, retires every idle batcher. Wait for `MuxCore::ticks` (test
  builds) before you set up state that a tick changes.
- A fact that another path also moves is no proof. A rendezvous lease ended
  by a detach or by the reaper, and the reaper freed the slot before it
  counted the reap. A test waited for the slot to go, then read the reap
  count, and passed with the detach removed. Count the event where the owner
  takes it. The hold store records each done that it answers
  (`DataStore::dones`, test builds):
  `a_take_left_with_a_get_in_flight_ends_after_the_get_lets_go`
  (`lib/velo/src/rendezvous/reader/tests.rs`).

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
- To cancel a request at a gate, poll the request until it reaches the gate,
  then drop it. Bound the whole wait. A timeout on the request alone can
  cancel it before it reaches the gate, leaving `join!` waiting forever.
  Delay the request past that timeout to test this case
  (`cancellation_fixture_handles_a_delayed_request` in
  `lib/velo-hub/tests/client.rs`).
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
- Two requests in flight at once reach their handler in either order. A test
  read the fills an owner took, `(0, 0), (1, 1), (0, 2), (1, 3)`, in the order
  the reader sent them, and failed when the fill of chunk 1 came first. Sort
  such a log before you compare it:
  `a_heap_anchor_moves_through_the_owners_bounce_buffers`
  (`lib/velo/src/rendezvous/reader/tests/over_ucx/owner_bounce.rs`).
- A watch for an event that must not happen makes its last check at or
  after its deadline. A `while now < end` loop makes no check when the
  thread runs late after it set `end`. A test of a cancelled GET watched the
  owner's slot for 200 ms in such a loop. With the thread held for 250 ms it
  opened its gate unchecked, and passed with a detach that the cancel had
  sent. Read the clock, check, and leave only after a check that started at
  or after `end`, as `wait_until` in the reader tests does:
  `a_take_left_with_a_get_in_flight_ends_after_the_get_lets_go`
  (`lib/velo/src/rendezvous/reader/tests.rs`).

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
- A 2 s rendezvous hold, with 1 s left for a renewal: the owner ended it.
- A 500 ms rendezvous hold on a CI runner, in a test that checked that the
  owner ended nothing. The test now counts the renewals that reach the
  owner. Two 1 s `SIGSTOP` stalls fail the old check every time
  (`a_renewal_leaves_a_pinned_route_that_the_owner_lost`,
  `lib/velo/tests/rendezvous_rdma.rs`).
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
  During native I/O all Tokio tasks can be idle while the UCX thread still
  works. A paused clock can then jump to the retry. In
  `a_zero_receipt_window_still_sends_the_done` (`lib/velo/src/rendezvous/reader/tests.rs`),
  a stall past the 100 ms first attempt allowed a second done. Keep a bounded
  blocking task alive through the read to prevent automatic advances. Delay
  the first reply past 100 ms and check that exactly one done reaches the owner.
- The UCX idle reaper: `ReaperClock` (`transports/ucx/clock.rs`).
- The mux `FlushGate`: a `GateClock`, with no fields outside test builds,
  which tests from `harness_with_clock` move with `ManualClock::advance`.
- Rendezvous holds: the store's `Clock` (`rendezvous/store/holds.rs`),
  `Instant::now()` plus an offset that tests move with `advance`. It still
  runs in real time. A test that needs a deadline to pass gives the hold a
  long one and moves the clock past it, at the step where it must pass. A
  short deadline passes on its own, at whatever step the host reaches then.
  `a_stopped_reaper_stays_stopped` failed about one run in five while its
  reference had a 1 ms deadline. The deadline passed before the owner let
  go, so the owner's drop freed the anchor with no sweep, and the test saw
  it gone. The test now moves the clock past the deadline after the owner
  lets go (`lib/velo/src/rendezvous/store.rs`).
- The shutdown cutoff reads the same clock. A test that held each pull
  400 ms against a 1 s budget failed when the next pull came after the
  cutoff. Another slept 600 ms of a 1 s budget, which left the rest of the
  test 400 ms. `a_bounded_shutdown_serves_a_read_until_its_cutoff` and
  `an_attach_near_the_cutoff_does_not_hold_the_drain_past_it` now hold the
  pulls at gates and move the clock past the cutoff
  (`lib/velo/src/rendezvous/shutdown_tests.rs`).
  For an unbounded drain, hold the first pull and advance the renewer.
  Wait until the owner applies the renewal before moving its clock past
  the original deadline. A stall could otherwise expire the one-second
  attach before the renewal ran. In the same file,
  `wait_forever_waits_for_a_read_that_outlives_its_attach_timeout` checks
  that the renewed attach stays live and the next pull completes.

**Failure.** On the real clock a stall ends a timer inside the check. UCX
tests that count a peer's frames as use failed under load, though each reap was
right: no frame from B had reached A for the 500 ms timeout. On the frozen
clock, a UCX test that moved the clock as soon as its GET returned waited for
an idle close that never came, in a full parallel run only.

**Test.** Move the clock a quarter timeout at a time, with a scan after each
move. The count `eps_reaped_while_active` must stay 0, and rise when the
inbound stamp is removed. A's send can complete after B has the frame, so B's
frame does not prove that A stamped its send. Before a move, wait for
`inflight_ops` to reach 0, then two passes (`sends_completed`). Otherwise a
completion made late by a 300 ms sleep in `send_trampoline` stamps the moved
time, and the endpoint is idle for exactly the timeout, which a reap must
exceed.

A GET answers its caller inside `ucp_worker_progress`, and the pass stamps the
GET's endpoint after its next clock read. So `advance_reaper_clock` waits for
two passes before it moves the clock, too. A 300 ms sleep between the progress
call and that clock read (`post_progress_stall_ms`) holds the gap open: without
the first wait, the GET is stamped at the moved time in each of three runs, and
the endpoint never closes.

Test: `transports::ucx::transport::tests::a_peer_that_keeps_sending_responses_keeps_its_endpoint`
(`lib/velo/src/transports/ucx/tests.rs`).

Test: `transports::ucx::transport::tests::a_get_is_stamped_before_the_test_moves_the_reaper_clock`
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

## 15. Keep work that ends early in its sender's order

**Rule.** When a message's work runs on a task of its own, its result goes
through the sender's ordered lane, behind the messages that came before it.
A result that is ready at once is not ready in order.

**Failure.** The messenger fetches a staged message on a task of its own.
When the fetch failed, an ordered handler's refusal hook ran at once. A
fetch refused before any call, such as a payload over the receiver's limit,
finished before the lane ran the messages queued ahead of it. The messenger
mux then ended a stream before the items that came before the refused one,
and the consumer never got them.

**Test.** Hold the handler of the first sender's message at a gate, then
refuse a staged message from each of two senders. The second sender's
refusal runs at once, and the first sender's waits for the gate. Read the
lane depth gauge as well: a refusal is counted in and out, as a message is.

Test: `messenger::server::dispatcher::tests::a_refusal_waits_for_the_messages_on_its_senders_lane`
(`lib/velo/src/messenger/server/dispatcher.rs`).
