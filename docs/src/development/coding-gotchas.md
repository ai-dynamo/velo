# Coding gotchas

Each rule here comes from a race or a flaky test. It has four parts: the rule,
the failure it prevents, how to test for it, and one test that shows it. Rules
1 to 5 are for code, and rules 6 to 14 are for tests and scripts. Read this
chapter before you write, review, or test code here.

A race seldom shows on a quiet host. To make it show:

- **Load.** Run 8 to 48 copies of the test or its suite at once, pinned to one
  or two CPUs with `taskset`.
- **Stalls.** Pause the test process with `SIGSTOP` for 50 ms to 2 s at random
  points, then `SIGCONT`. To stall one place, add `std::thread::sleep` in a
  scratch build.
- **Mutation.** Break the code on purpose. The test must fail.

## 1. Decide from a state in the same step that changes it

**Rule.** A count or a flag read apart from its change can be stale when you
act on it. Act under the lock that orders the changes, make the change and the
read one atomic step, or read the state again after the call that can change
it.

- Two threads each drop one of two counts, and the last to reach 0 acts.
  Decrement-then-load is the store-buffer pattern: on a weakly ordered CPU
  (aarch64) neither thread acts. Compare both counts under one lock, or make
  all four operations `SeqCst`, as the shutdown gate does
  ([Shutdown and drain](../concepts/shutdown.md)).
- Move a gauge with `inc()` and `dec()`, or set it under the lock. Set from a
  count read earlier, an older value lands last and stays:
  `velo_messenger_pending_responses`, set from `fetch_add` or `fetch_sub`, read
  1 with no awaiter left, and `velo_rendezvous_active_slots`, set from
  `DashMap::len()`, took two frees in either order.
- A check holds only when it is made. Each check that finds a named send's peer
  missing returns `TransportChoiceError::PeerNotRegistered`, or the caller
  loses the type and the peer ID. A store learns that it is fenced from its
  watch, or from its own write's failed lock compare. Code that skips a step on
  a fence reads the fence again after the step fails, or a hub's stop reports
  "the etcd store is fenced".

**Failure.** A rendezvous slot's owner and its last reader each decremented
their count and loaded the other. Neither freed the slot, and it leaked for the
life of the process. Now in `DataStore::end_lease` the call that takes a count
to 0 calls `try_free`. Counts change under a read guard on the slot's `DashMap`
shard, and `try_free` compares both under its write lock.

**Test.** Start both sides on a `std::sync::Barrier`, for a few thousand rounds,
and run the test 50 times. For a check, change the state before the use:
unregister before `ensure_peer_ready`, or fence inside the remove with
`FaultStore::fence_next_remove`.

Test: `rendezvous::reclaim_tests::an_owner_and_its_last_reader_leaving_together_free_the_slot`
(`lib/velo/src/rendezvous/reclaim_tests.rs`).

## 2. Change linked state in one critical section

**Rule.** When two pieces of state must agree, change both in one critical
section, and take each later step from what it recorded.

- The per-stream transport's peer table follows the backend's routes. Change
  it, and tell the observer, under the peer's `primary_transport` entry. Set a
  late observer first, then walk the stored peers. Otherwise an attach fails
  with "peer … not registered" while messages work, or a `_hello` before
  `VeloBuilder::build` reaches only the messenger.
- `Members<T>` adds a member and reads its reply under one lock (`join` runs
  `joined`), and changes state and takes the push set under it (`update`,
  `update_global`). An update route does not take the hub's registration lock,
  so that lock orders nothing here.
- Retire a leaving member from every push set and lease fence in the section
  that removes it. Deliver its `left` later from a pending list, and drop the
  entry after `left` returns, since delivery can stop at
  `shutdown_timeout_ms`. Catch a panic in a `left`, go on, and retry it once:
  the next hub's `attach` delivers the list first, so a `left` that always
  panics blocks every later hub. A member left eligible still gets global
  pushes, and its saved lease overwrites the global change.
- A late commit counts only if `Committed::hub_id` names the running hub, and a
  late removal only if the hub id that `on_removed` gets does. Not "the newest
  hub" read at the commit, and not an incarnation, which two stores can both
  issue. Not the store: an unresolved re-registration's reserved row hides a
  real removal, and a replacement's row written before its member commit lets
  an old removal through. Otherwise a stopping hub's late commit, opt-out, or
  unregistration replaces or erases the new member.

**Failure.** A `Members` ran `joined` and added the member in two critical
sections. An update between them skipped the new member, whose reply held the
old value.

**Test.** Force each order with a barrier, and record each step under the lock
to prove the order ran. Hold a stopping hub's store write or remove
(`gate_next_put`, `gate_next_remove`) while a new hub registers the peer. Stop
a two-owner hub with a `shutdown` that never returns, and with a panicking
`left`: each saved lease then gets 409. No test can split one `update`. Its
shape, a closure inside the lock, rules that out.

Test: `an_update_beside_a_registration_reaches_the_new_member`
(`lib/velo-hub/tests/members.rs`).

## 3. Hold no lock, map entry, or guard across a call out

**Rule.** Release every lock, `DashMap` entry, and watch guard before a call
that can block or run another party's code.

- A transport runs a send's `TransportErrorHandler` inline: in a send that
  fails at once, and in `Transport::unregister` for queued sends.
  `VeloBackend` holds the route's `primary_transport` shard during a send,
  and a handler can call back into the backend. So add no backend lock
  around route writes, and hold nothing across
  `Transport::register`, `Transport::unregister`, or a send.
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

**Failure.** A peer-table mutex around route writes deadlocked. An unregister
held it and waited for the shard that a failing send held, and the send's error
handler waited for the mutex to register a peer.

**Test.** From inside the call out, wait with a 1 s to 2 s bound for work on
another thread that needs the lock, such as registering a peer or dropping the
last client. For a vacant entry, find a peer on the same shard with
`try_get_mut`, and unregister the first peer twice.

Test: `transports::tests::unregister_does_not_block_registration_from_an_active_send_error_handler`
(`lib/velo/src/transports/tests.rs`).

## 4. Tear down in the order of what depends on what

**Rule.** At teardown, stop a part only after the parts that need it are done.
End work that cannot finish while what it needs still exists.

- `CancellationToken::cancel` (tokio-util 0.7) wakes each child token's waiters
  before the token's own, and a child's children after that child. When a task
  moves to a child token, such as one per connection to keep a shared lock out
  of the per-frame poll, keep the old wake order. To wake one task first, put
  the other on a child of its token. Wake order is run order only on a
  current-thread runtime. Elsewhere, make the second task wait for a token that
  the first cancels when done.
- A QUIC peer can close once its last frames are acknowledged, which means only
  that they reached this side's buffer. A read on a closed connection returns
  the buffered bytes, then the end. So when a peer closes (`accept_bi` fails),
  let each reader read to its end. Otherwise a slow reader loses frames that
  the dialer counts as delivered.
- A UCX flush close waits for a request that waits for its peer, and after the
  close nothing can cancel it: a second close, FORCE or not, is refused.
  `ucp_worker_destroy` does not purge it, so its callback never runs and what
  it frees leaks. Wait a bounded time, then FORCE-close: that purges requests
  with `UCS_ERR_CANCELED` and runs their callbacks while the worker exists.
  Otherwise a puller that shuts down over TCP during a GET fails with "an
  unpacked rkey outlived the transport".

**Failure.** The QUIC stream readers, as children of the node-wide teardown
token, woke before the connection task. A reader dropped its stream, the peer
got a STOP_SENDING instead of the connection close, and the dialer warned of
unread frames on every peer restart.

**Test.** On a current-thread runtime, build your own child token before the
code under test, so the cancel reaches it last, and poll it with a waker that
blocks. Check what the peer sees. For UCX, hold the puller's progress thread,
let the owner run one pass, hold the owner, shut the puller down, and check
that its unpacked rkey count is 0. Never let the owner run again: UCX 1.22 can
call `ucs_fatal` on a GET request from a gone puller, or fail an assertion
while it discards an endpoint with queued replies. Run it in a child process.

Test: `transports::quic::transport::tests::teardown_closes_the_connection_before_child_readers_stop_streams`
(`lib/velo/src/transports/quic/tests.rs`).

## 5. Measure a time span from the event that starts it

**Rule.** Start and read a timer at the events that it bounds.

- When one deadline bounds several blocking calls, compute the time left just
  before each call that blocks. Setup between the reading and the wait is spent
  twice.
- An idle timer starts at the peer's first message, not at the end of our
  setup, and a setup bound closes a peer that never answers or died.
  Otherwise the UCX idle reaper closes A's endpoint while B's first frame
  waits for B's `ucp_ep_create`, and B's next Messages to A are lost.
- A test that waits for an operation and then its counters starts one deadline
  before the operation, and reports which wait expired. A deadline on the
  counters alone never starts when a reply is missing.

**Failure.** A stopping ZMQ sender took a send's timeout from its drain budget,
then created the socket. The send still waited the whole timeout, and the drain
overran its one-second budget.

**Test.** Hold the code between setup and wait with a per-thread test hook until
the deadline passes: the call must fail at once. Freeze the reaper clock
(rule 10), and move it past the timeout and then past the setup bound with
nothing from the peer.

Test: `transports::zmq::transport::tests::a_stopping_sender_rechecks_its_budget_after_socket_setup`
(`lib/velo/src/transports/zmq/transport.rs`).

## 6. Wait for a lasting fact that the event itself moves

**Rule.** Wait for proof that the code handled the event: a fact that stays
true once it holds, such as a counter that only grows, a set `OnceLock`, or a
closed channel. Do not read state once, or wait to see a state that the code
ends by itself.

- State set after a hand-off can trail what the test sees on the far side.
  Wait with `eventually` or a test hook. `send_singleton` counts
  `velo_streaming_mux_rendezvous_singletons_total` after `fire_singleton` sends
  the batch. The consumer counts a slot closed in
  `velo_streaming_mux_live_slots` after it hands the reader the terminal.
- A barrier proves an event was handled only if the event brings the loop
  there. An event dropped early, or handled in a wake past the barrier, leaves
  the loop to arrive at some later wake.
- `tokio::time::interval` ticks at once, but only at its task's first poll,
  which on a loaded host is late. In the mux tests that first tick, the only
  one in an hour, retires every idle batcher. Wait for `MuxCore::ticks` (test
  builds) before you set up state that a tick changes.

**Failure.** The mux control inbox dropped a reply for an ended session. The
batcher woke, found nothing, and returned to its select before the barrier.
Only the probe tick, every 5 s while a slot is live, brought it there, and a
delayed tick failed the test.

**Test.** Print which work reached the barrier, and wait for
`BatcherHandle::control_settled`. Removing both session checks
(`ControlInbox::peer_stopped`, `on_owned_control`) must fail the test. Either
one alone still stops the reply. To show
that the mux watchdog fired, wait for the anchor to go, the sender's channel to
close, and no live slot. To show that it did not, wait for it to judge more
windows than a firing needs (`watchdog_windows`). Run one tick by hand where a
late tick lands.

Test: `streaming::messenger_mux::peer_batcher::tests::egress::a_delayed_payload_refusal_reply_spares_a_reused_slot`
(`lib/velo/src/streaming/messenger_mux/peer_batcher/tests/egress.rs`).

## 7. Keep the test's own steps out of the state it checks

**Rule.** The test's own steps must not change what it checks, or fail because
the event has already happened. A read can give credit back, and a send can
find the call ended. The mux watchdog ends a stream whose sender holds credit
and sends nothing for three heartbeat windows, so a watchdog test failed on its
own send. When the server can end a call, do not `unwrap` a send on the channel
that feeds it. Read the verdict from the response.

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
work, a short timeout, or a wake.

- `tokio::time::timeout` polls the inner future before its timer, so an
  operation that finished while the test was descheduled returns its result.
  A GET-cancel test with a 1 ms timeout now holds the owner's progress thread,
  aborts the GET task, and asserts that the GET is still in flight.
- Another wake (a heartbeat, a credit reply, a timer) can reach a task while
  its poll runs. tokio then marks it notified, and it runs on another worker.
  So no test can force a stall behind the LIFO slot. Assert the workaround, and
  keep the stall as an ignored test, as `lib/velo/tests/streaming/held_thread.rs`
  does.
- A blocking wait on a tokio worker, such as a condvar in a test pause, goes in
  `tokio::task::block_in_place`. A task the paused code woke can sit in that
  worker's LIFO slot, where no other worker takes it (see "A task that holds
  its worker thread stalls velo's tasks" in
  [Limitations](../appendix/limitations.md)). A QUIC reader paused in
  `record_frame` left the sender's `stopped()` waiting for an acknowledgement.
- Hold a watchdog with `DrainSignal::hold_watchdog` (test builds) during setup.

**Failure.** The UCX reaper test sent 64 MiB over the tcp lane to keep GETs in
flight through a 10 ms idle window, and under load the transfer finished first.
A GET on the tcp lane needs the owner's progress thread, so the test now holds
it with the `progress_hold` seam.

**Test.** If the code has no gate, add a `#[cfg(test)]` seam. Hold it, check the
state, run the check, release it, under load. Force the other interleaving under
a debugger or with a concurrent wake. Run a paused-worker test on one worker
thread: a plain wait hangs every time. Keep two in the real test, so a plain
wait fails instead of hanging.

Test: `transports::ucx::transport::tests::an_endpoint_with_an_inflight_get_is_not_reaped`
(`lib/velo/src/transports/ucx/tests.rs`).

## 9. Count the event, not the time it costs

**Rule.** A unit test must not check speed. When a defect costs time, count the
event: lost packets, retries, timer fires. A test timeout only catches a hang,
and is long. Set the code's own timeouts long in the test, through a seam if
needed, and wait for the event, not a fixed time or a quiet spell. These fired
on stalled hosts:

- A QUIC peer's 1.5 s idle timeout, while its node stalled between a frame
  and its close.
- The 2 s close wait of `closed()`. An acknowledgement read after a stall gives
  quinn an RTT sample with the stall in it, and draining outlasts the wait.
- A 2 s rendezvous lease, with 1 s left for a renewal: the owner reaped it.
- `TCP_USER_TIMEOUT`, against a peer that never reads, when a test took over
  30 s to encode.
- A QUIC writer's 1 s wait for its last acknowledgement. It closed, warned that
  frames can be lost, and some frames were neither delivered nor failed. Its
  test now waits until each frame is delivered or failed, not for a 3 s quiet
  spell.

Under `Manual`, only a reply's own window moves its batch, because a probe wake
writes a reply only when it is overdue. A window that never started is never
overdue, so a long wait still catches a reply stuck behind a flush. Do not
assert which wake wrote the batch: after a stall, the staging wake can find the
window over.

**Failure.** QUIC large-frame tests timed 200 round trips of 64 KiB against
2 s, because a send batch over the UDP datagram limit is lost on every flight.
Under load they failed with no packet lost. They now read quinn's
`lost_packets` through the `record_dialed` seam.

**Test.** When `clamp_to_gso_batch` returns its input, the test counts about
2,500 lost packets. When `stage_reply` does not start the reply window, the
reply tests fail. To force a stall, have a thread run `kill -STOP` on the
process 10 ms after the send, and a child send `SIGCONT` 2.5 s later.

Test: `transports::quic::transport::tests::large_frames_round_trip_at_a_jumbo_mtu`
(`lib/velo/src/transports/quic/tests.rs`).

## 10. Put every timed decision on a clock the test controls

**Rule.** Route every time read of a timed decision, such as an idle reap, a
watchdog, or a flush window, through one clock that a test can freeze and
move. In a normal build it is `Instant::now()`. Count wrong decisions, because
an outcome such as "the endpoint is open" also depends on the peer's speed.
Before a test moves the clock, wait for work in flight that reads it.

- Tokio timers: `tokio::time::pause()` on a current-thread runtime, where the
  clock moves only when every task is idle.
- The UCX idle reaper: `ReaperClock` (`transports/ucx/clock.rs`).
- The mux `FlushGate`: a `GateClock`, with no fields outside test builds,
  which tests from `harness_with_clock` move with `ManualClock::advance`.

**Failure.** On the real clock a stall ends the timer inside the check, and the
code decides correctly at a moment the test did not expect. UCX tests that
count a peer's frames as use failed under load, though each reap was right: no
frame from B had reached A for the 500 ms timeout.

**Test.** Move the clock a quarter timeout at a time, and wait for a scan after
each move. The count `eps_reaped_while_active` must stay 0, and rise when the
inbound stamp is removed. Before a move, wait for `inflight_ops` to reach 0,
then two passes (`sends_completed`): otherwise a send completion, made late by
a 300 ms sleep in `send_trampoline`, stamps the moved time, and the endpoint
is idle for exactly the timeout, which a reap needs to exceed.

Test: `transports::ucx::transport::tests::a_peer_that_keeps_sending_responses_keeps_its_endpoint`
(`lib/velo/src/transports/ucx/tests.rs`).

## 11. Check a log line in a process of its own

**Rule.** Do not capture logs with `tracing::subscriber::set_default` in a
shared test binary. Use `tracing::subscriber::set_global_default` in a child
process (`logs_in_child` reruns the test with `--exact`) or a binary of its
own. Assert a line that must appear before one that must not.

`tracing` decides once per call site, for the whole process, whether a
subscriber wants it. A `set_default` subscriber is seen only on its own thread.
A site first reached on a thread with no subscriber is unwanted everywhere, so
the test's line is dropped and an absence check passes for nothing. One
capture caught nothing, not even start-up lines, so its "no warning" check
meant nothing.

**Failure.** A QUIC test failed with "nothing warned" although its writer
reached the `warn!`, because another test reached it first.

**Test.** Hold the `set_default` subscriber, and reach the call site first from
a thread with no subscriber: the old test fails every time. Change the
warning's text: the fixed test must fail.

Test: `transports::quic::transport::tests::a_forced_close_warns_of_frames_the_peer_did_not_read`
(`lib/velo/src/transports/quic/tests.rs`).

## 12. A dead peer holds its port for the whole test

**Rule.** A test whose peer never answers holds that peer's port to the end. A
port bound and closed for a "dead" address is free, and another test in a full
`--lib` run can bind it.

- For a connect that succeeds with no protocol reply, such as a ZMQ handshake,
  keep a `TcpListener` bound and never accept. The kernel completes the
  connect into its backlog.
- For a connect that fails, keep a socket bound that never listens
  (`tokio::net::TcpSocket::bind`, no `listen`), without `SO_REUSEADDR` or
  `SO_REUSEPORT`, in a named variable. The kernel refuses the connect.
  Otherwise a TCP writer's connect to a freed port succeeds, and its test hangs.
- To check that a socket closed, read `/proc/self/fd` (skip where missing). Do
  not connect to the freed port: `closed_releases_running_listener` found
  another test's listener there.

**Failure.** Another test's ZMQ ROUTER took the ZMQ drain test's freed port,
and the "dead" peer got every frame.

**Test.** Bind a listener to the freed port first: the old test fails every
time. With the port held, that bind fails with `EADDRINUSE`.

Test: `transports::tcp::transport::tests::test_writer_task_drains_on_connect_failure`
(`lib/velo/src/transports/tcp/tests.rs`).

## 13. Show which failure you got

**Rule.** A test that expects a failure checks which one it got. Read a crash's
signal before you guess its cause.

- velo leaves UCX's software RMA off, so a GET over TCP is refused. A test that
  needs one sets `UcxTransportBuilder::allow_software_rma(true)`, and matches
  `RmaError::NoNativeGet` for a refusal or `RmaError::Ucx` or
  `RmaError::ShuttingDown` for a cancel. The opt-in brings back the UCX 1.22
  owner abort (rule 4).
- `signal: 11, SIGSEGV` alone is not a stack overflow. Rust reports one as
  SIGABRT with `thread '<name>' has overflowed its stack`: its SIGSEGV handler
  knows the guard page of each thread it starts (test threads, `std::thread`s,
  tokio workers), and stack probes make a large frame, such as 256 KiB, touch
  it. This holds in debug and `-C instrument-coverage` (Coverage job) builds,
  unless SIGSEGV had a handler or was ignored when Rust started. Look at native
  code, `unsafe`, and the host. A memory limit gives SIGKILL (exit 137). A
  bare SIGSEGV in CI looked like an overflow, but `RUST_MIN_STACK` at 64 KiB
  or 128 KiB gave SIGABRT every time.

**Failure.** With software RMA off, UCX tests of a GET in flight passed because
the GET was refused.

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

**Test.** Pipe output larger than the pipe buffer: the pipe form fails nearly
every time. Search the scripts for the pipe form, with any options.

Test: the two `(pipe)` cases in `scripts/check-semver.test.sh`.
