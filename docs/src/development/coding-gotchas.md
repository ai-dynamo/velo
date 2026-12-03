# Coding gotchas

Each entry is a lesson from a race or a flaky test: the rule, the failure it
prevents, how to test for it, and one test that shows it. Read this chapter
before you write, review, or test code here.

## A tokio interval's first tick runs when its task first runs

**Rule.** `tokio::time::interval` ticks at once, but only when the task that
owns it is first polled. Do not assume that tick has run because the code that
spawned the task has returned. When a test needs to know which ticks run, wait
for a counter that the tick itself moves.

On a loaded host a new task can wait a long time for its first poll. So the
"immediate" tick can land in the middle of the test, after state the test set
up on the belief that no tick would run.

**Failure.** The mux tests run the mux's sweep by hand. They set the sweep
interval to an hour, so the only tick that runs by itself is the first. At that
interval one tick retires every idle batcher. In
`a_late_reply_after_the_idle_fixture_is_not_counted_as_idle`, a late control
reply arrives at the producer after the test releases a held batcher, and
creates a new batcher there. The test waits to see that batcher. In 2 of 360
runs (8 copies and 4 busy loops on one CPU), the producer's first tick ran
only after the release. It retired the new batcher before the test saw it, and
the test waited for its full timeout. The counters showed that the reply was
not lost: the batch was sent and received, nothing was dropped, and the new
producer batcher refused the grant it carried, because that stream had ended.

**Test.** Read a counter that the tick moves, and wait for it before you set
up state that a tick would change. The mux keeps such a counter in test builds
(`MuxCore::ticks`). To show that a late tick causes the failure, run one tick
by hand at the point where the late tick landed. The test must then fail
every time.

Test: `streaming::messenger_mux::tests::a_late_reply_after_the_idle_fixture_is_not_counted_as_idle`
(`lib/velo/src/streaming/messenger_mux/tests.rs`).

## `echo "$out" | grep -q` fails under `pipefail` when grep wins the race

**Rule.** In a bash script with `set -o pipefail`, do not pipe a variable
into `grep -q` or `grep -m`. Use a here-string: `grep -q X <<<"$out"`.

**Failure.** `grep -q` exits at its first match and closes the pipe. If
`echo` still has output to write, it gets SIGPIPE, the pipeline exits 141,
and `pipefail` makes the check fail although the text is there. bash writes
`echo`'s output one line per `write()`, so this can happen at any size.
The semver self-test failed once in CI on a case whose output held the
expected line; here it failed 1 time in 100 runs on two busy CPUs, 1 time
in 2000 for one check on one busy CPU, and every time for output larger
than the pipe buffer. `scripts/check-semver.sh` used the same form to pick
the crates a change touches, so it could skip a changed crate's check
(1 to 2 times in 500, idle, for lists of 5 and 200 files).

**Test.** Run the pipe form on output larger than the pipe buffer: it fails
nearly every time, and the here-string form never does. Then search the
scripts for the pipe form, with any options.

Test: the two `(pipe)` cases in `scripts/check-semver.test.sh`.

## Two counts dropped on two threads: compare them under a lock

**Rule.** When two threads each drop one of two counters, and the last one to reach 0 must act, do not decrement your counter and then load the other one. Either check both counts under a lock that orders the two checks, or make all four operations `SeqCst`. The shutdown gate uses `SeqCst` for this reason ([Shutdown and drain](../concepts/shutdown.md)).

Decrement-then-load is the store-buffer pattern. On a weakly ordered CPU each thread can read the other's old value, so neither acts.

**Failure.** A rendezvous slot is freed when its reference count and its read-lock count are both 0. The owner drops the reference on one thread, and the last reader drops its read lock on another. With decrement-then-load, neither side freed the slot, and it stayed for the life of the process. The rule in `DataStore::end_lease` now is: whichever call takes a count to 0 calls `try_free`. Each count changes under a read guard on the slot's `DashMap` shard, and `try_free` checks both counts under that shard's write lock. So the later of the two `try_free` calls sees both zeros.

**Test.** Start both sides on a `Barrier` and repeat a few thousand times in one test, then run that test 50 times. On an aarch64 host the test below failed 2 of 21 runs with decrement-then-load, and passed 50 of 50 with the shard-lock rule.

Test: `rendezvous::reclaim_tests::an_owner_and_its_last_reader_leaving_together_free_the_slot`
(`lib/velo/src/rendezvous/reclaim_tests.rs`).

## A test cannot force a tokio scheduling outcome by arranging wakes

**Rule.** Do not assert a tokio scheduling outcome that the test arranges with wakes, such as a stall behind the LIFO slot or a task that runs on a given worker. Assert the workaround or the invariant instead.

Another wake can reach the task first: a heartbeat, a credit reply, or a timer. If the task's poll is still running at that time, tokio only marks the task notified, and the task then runs on another worker.

**Failure.** A test that asserts the stall passes hundreds of times and still fails on a loaded CI runner.

**Test.** Force the other interleaving: pause threads under a debugger, or add a concurrent wake. Then see whether the assertion still holds. Keep a demonstration of the stall as an ignored test.

Test: `block_in_place_keeps_the_stream` is the live test of the workaround, and `a_held_worker_thread_cuts_the_stream` is the ignored demonstration of the stall (`lib/velo/tests/streaming/held_thread.rs`).

## A gauge set from a count read in a separate step can go stale

**Rule.** Do not set a gauge to a count that you read in a step apart from
the change to that count. Move the gauge with `inc()` and `dec()` where the
count changes, or set it under the lock that orders the changes.

Two threads can each change the count and then set the gauge. The thread
that read the older count can set it last. The gauge then holds a value
that is not true, and keeps it until the next change, which may not come
for a long time once a burst ends. An `inc()` or `dec()` is one atomic step
on the gauge, so no older value can land last.

**Failure.** The messenger set `velo_messenger_pending_responses` from the
value that its `fetch_add` or `fetch_sub` returned. With sends and drops at
the same time, it read 1 with every awaiter dropped, or 2 with one slot
held. The rendezvous store set `velo_rendezvous_active_slots` from
`DashMap::len()` after a free, and two frees at once could set their
lengths in either order.

**Test.** Line threads up with a `std::sync::Barrier`, so that their changes
overlap. Then read the gauge while every thread waits at the next barrier,
and compare it with the true count. Run many rounds in one test, because
the window is a few instructions wide. Set from a count, both tests below
failed in under 2,000 rounds on every run.

Tests: `messenger::common::pending_gauge_tests::concurrent_drops_leave_the_gauge_at_zero`
(`lib/velo/src/messenger/common/pending_gauge_tests.rs`) and
`rendezvous::active_slots_tests::concurrent_frees_leave_the_gauge_at_zero`
(`lib/velo/src/rendezvous/active_slots_tests.rs`).

## A cancel wakes child tokens before the parent's own waiters

**Rule.** A task on a child token wakes before a task on the parent token.
When you move a task to a child token, check what other tasks stop on the same
cancel, and keep the wake order they had. If one task must wake before another,
put the second one on a child of the first one's token.

`CancellationToken::cancel` (tokio-util 0.7) wakes the waiters of each child
token before the waiters of the token itself. It moves a child's own children
up and wakes them after that child. A child token per connection removes a
lock that all connections share from the per-frame poll, so this comes up each
time a loop moves to a child token.

A wake order is not a run order. On a current-thread runtime, tasks run in the
order they woke. On a multi-thread runtime, a task that woke second can run
first. When the order must hold there too, make the second task wait for the
first one, for example on a token that the first one cancels when it is done.

**Failure.** The QUIC listener's stream readers wait on a child token. As
children of the node-wide teardown token, they woke before the connection
task. A reader dropped its stream first, and the peer got a STOP_SENDING
instead of the connection close. The dialer reads that as frames left unread,
and warns on every peer restart. The readers' tokens are now children of the
connection task's token, so the connection task wakes first, as it did when
all of them waited on the node-wide token. On a multi-thread runtime a reader
can still run first, then and now: this keeps the old order, and does not make
it certain.

**Test.** Use a current-thread runtime, where the wake order is the run
order. Hold the cancel at the point between the two wakes: build your own child token before
the code under test starts, so the cancel reaches it last, and poll it with a
waker that blocks until the test releases it. Then check what the peer sees
while the cancel is held.

Test: `transports::quic::transport::tests::teardown_closes_the_connection_before_child_readers_stop_streams`
(`lib/velo/src/transports/quic/tests.rs`).

## A peer's close does not mean its frames were read

**Rule.** When a peer closes a connection, let each reader read to its own
end. Stop readers only when this side ends the connection itself.

A QUIC peer can close as soon as it has an acknowledgement for its last
frames. The acknowledgement says the frames reached this side's buffer. It
does not say that a reader has decoded and routed them. On a closed
connection, a read returns the buffered bytes and then the end, so a reader
left alone delivers them and stops.

**Failure.** The QUIC listener's connection task stopped its stream readers
when `accept_bi` failed, which is what a peer's close looks like. A reader
that was behind lost the frames still in its buffer, and the dialer counted
them as delivered. Two delivery-count tests failed 5 runs in 50 under
parallel load: one or two frames of 256 were neither delivered nor failed.

**Test.** Pause the reader inside the routing of its first frame. Send the
rest, finish the stream, and wait for the acknowledgement. Close the
connection from the peer, and let the connection task see the close. Then
release the reader, and count the frames that arrive.

Test: `transports::quic::listener::tests::a_peer_close_preserves_acknowledged_frames`
(`lib/velo/src/transports/quic/listener.rs`).

## Two peer tables change in the order of the route

**Rule.** The per-stream transport keeps its own table of peer endpoints, and
it must agree with the backend's routes. Change the stored peer and tell the
observer while you hold that peer's `primary_transport` entry. A register and
an unregister of the same peer then reach the observer in the order they
change the route. An observer installed after the transports start is set
first, and then walks the peers already stored.

**Failure.** An unregister that ran beside a register of the same peer could
tell the stream transport last. The route stayed, the stream entry was gone,
and an attach failed with "peer … not registered" while messages worked. A
`_hello` that arrived after the transports started, but before
`VeloBuilder::build` installed the observer, reached the messenger only.

**Test.** Pause one operation inside a transport hook: a transport whose
`unregister` blocks on a channel. Run the other operation, release the first,
and compare the two tables. For the startup window, a test transport admits a
`_hello` frame from its `start`.

Tests: `transports::tests::a_delayed_unregister_does_not_erase_a_new_stream_registration`
and `transports::tests::a_hello_queued_at_startup_reaches_the_stream_table`
(`lib/velo/src/transports/tests.rs`).

## A peer can leave between two registration checks

**Rule.** Each check that finds a named send's peer missing must return
`TransportChoiceError::PeerNotRegistered`. A successful route check only
establishes that the peer was registered at that instant.

**Failure.** A named send passed the route check. Another thread removed
the peer before the handshake checked its registration. That check returned
a text error, so the caller lost the error type and the peer ID it carries.

**Test.** Check the named route, unregister the peer, then call
`ensure_peer_ready`. Downcast the named error and check the peer ID. Check
the registration message for an unnamed send too.

Test: `transports::choice::messenger_tests::a_peer_removed_between_route_and_readiness_checks_keeps_its_error_type`
(`lib/velo/src/transports/choice/messenger_tests.rs`).

## Hold no lock across a call that can run an error handler

**Rule.** A transport runs a send's `TransportErrorHandler` inline: in the send
when it fails at once, and in `Transport::unregister` when it fails the peer's
queued sends. `VeloBackend` holds the route's `primary_transport` shard while
the transport sends. A handler can call back into the backend. So add no lock
of the backend's own around route writes, and hold no lock or map entry
across `Transport::register`, `Transport::unregister`, or a send.

**Failure.** A peer-table mutex around the route writes deadlocked. An
unregister held the mutex and waited for the shard that a failing send held.
The send's error handler waited for the mutex to register another peer.

**Test.** Give the send an error handler that registers another peer from a
second thread and waits for it with a bound. Make the send fail while an
unregister of its peer runs, then check that the registration finished.

Test: `transports::tests::unregister_does_not_block_registration_from_an_active_send_error_handler`
(`lib/velo/src/transports/tests.rs`).

## A vacant DashMap entry holds its shard

**Rule.** `DashMap::entry` takes the shard's write lock for an occupied and a
vacant entry alike. `if let Entry::Occupied(entry) = entry { entry.remove(); }`
does not move a vacant entry, so its lock lives to the end of the scope. Drop
the entry in every arm before a call that can block or call back.

**Failure.** A second unregister of the same peer found the route gone and
kept the vacant entry across `Transport::unregister`. An error handler there
that registered a peer in the same shard deadlocked.

**Test.** Pick a second peer on the same shard by probing it with
`try_get_mut`. Queue a send whose error handler registers that peer, then
unregister the first peer twice, so that the second call meets a vacant entry.
Check that the handler's registration finished.

Test: `transports::tests::an_absent_route_does_not_block_a_queued_send_error_handler`
(`lib/velo/src/transports/tests.rs`).

## A count made after a hand-off can trail the thing handed off

**Rule.** When a test sees an effect on the far side of a hand-off, such as a
batch at a capture channel or a frame at a peer, it can rely only on what the
code did before the hand-off. A counter, gauge, or flag that the code sets
after the hand-off can still be pending. Wait for that state itself with
`eventually` or a test hook. Do not read it once.

**Failure.** `send_singleton` counts
`velo_streaming_mux_rendezvous_singletons_total` after `fire_singleton`
returns, which is after the batch went to the messenger. The test read the
counter as soon as the batch reached the capture. With 24 copies of the test
running at once, about 1 run in 80 read 0. Run alone, it passed 60 runs of
60.

**Test.** Find what the code does between the hand-off and the state the test
reads. Run the test in a loop with many copies at once, for example 24. One
copy on a quiet host hides the race.

The consumer side of the mux does the same with `velo_streaming_mux_live_slots`.
It hands the terminal to the reader, and only then counts the slot closed. A
test that read the gauge once, right after the reader's channel closed, read
1 when the count came 100 ms late (10 runs of 10).

Tests: `streaming::messenger_mux::peer_batcher::tests::instruments::singleton_records_are_counted_by_type`
(`lib/velo/src/streaming/messenger_mux/peer_batcher/tests/instruments.rs`) and
`streaming::messenger_mux::tests::a_stream_round_trips_and_ends_on_its_terminal`
(`lib/velo/src/streaming/messenger_mux/tests.rs`).

## Hold a state open with a gate, not with a slow operation

**Rule.** When a test needs a state to last while it checks something, such
as an operation in flight, hold that state with a gate the test controls.
Release the gate when the check is done. Do not size the work so that it
probably outlasts the check. Then assert that the state still held when the
check ran, so a gate that stops holding fails the test.

**Failure.** The UCX reaper test needs GETs in flight while a scan closes an
idle endpoint. It sent 64 MiB over the tcp lane and expected the transfer to
outlast a 10 ms idle window. With 16 copies of the test running at once,
about 1 run in 125 finished the transfer first and failed the precondition.
Over the tcp lane a GET needs the owner's progress thread, so the test now
holds that thread with the `progress_hold` seam until the scan has run.

A short timeout is the same mistake. The UCX GET-cancel test cancelled a
32 MiB GET with a 1 ms timeout and expected the GET to still be running then.
`tokio::time::timeout` polls the inner future before its timer. So if the
test thread is descheduled just after the GET is posted, the GET finishes,
and the next poll returns its result, not the timeout. This failed once in CI.
A stall forced after the first poll fails it every time. The test now holds
the owner's progress thread, aborts the GET task, and asserts that the task
was cancelled and the GET is still in flight.

**Test.** Put the gate in the code under test as a `#[cfg(test)]` seam if it
has none. Hold it, check that the state is in place, run the check, then
release it. Run the test in a loop with many copies at once, for example 16.

Tests: `transports::ucx::transport::tests::an_endpoint_with_an_inflight_get_is_not_reaped`
and `transports::ucx::transport::tests::get_cancel_still_releases_the_region`
(`lib/velo/src/transports/ucx/tests.rs`).

## Count the failure, not the time it costs

**Rule.** A unit test must not check speed. When a defect shows up as lost
time, such as a retry or a loss-probe timeout, count the event that costs the
time: lost packets, retries, timer fires. A speed check belongs in a
benchmark. Keep a timeout in a test only to catch a hang, and make it long.

**Failure.** The QUIC large-frame tests checked that 200 round trips of
64 KiB took less than 2 s, because a send batch over the UDP datagram limit
is lost on every flight. With 12 copies of the lib suite running at once,
they took 2.1 s to 9.7 s and failed in 45 of 72 copies, with no packet lost.
They now read quinn's `lost_packets` through the `record_dialed` test seam.

Two mux tests checked speed the same way. `a_credit_reply_moves_under_manual`
waited 200 ms for a reply with a 50 ms window, and
`a_singleton_at_the_eager_frame_limit_reaches_its_peer` waited 2 s for a
16 MiB record. A host that stopped the test process for longer failed them
with the record on its way. With random stops of up to 2.5 s, 12 of 640
replies took more than 200 ms, and all of them arrived. Under `Manual`
only the reply's own window moves a batch in these tests: a probe wake writes
a reply only when it is overdue, and a window that never started is never
overdue. So a reply that waits for a flush never arrives, and the long wait
still catches it. Do not count which
wake wrote the batch: after a stall, the reply window can be over at the
wake that staged the reply, and that wake writes it.

**Test.** Run the test with many copies of the suite at once. Then break the
code on purpose, for example make `clamp_to_gso_batch` return its input, and
check that the count catches it: the jumbo test then counts about 2,500 lost
packets. To make a stall certain, stop the process yourself: start a thread
that runs `kill -STOP` on the process 10 ms after the send, and a child
process that sends `SIGCONT` 2.5 s later. The old mux tests then fail, and
the new ones pass. Without the start of the reply window in `stage_reply`,
the new reply tests fail.

Tests: `transports::quic::transport::tests::large_frames_round_trip_at_a_jumbo_mtu`
(`lib/velo/src/transports/quic/tests.rs`) and
`streaming::messenger_mux::peer_batcher::tests::flush_policy::a_credit_reply_moves_under_manual`
(`lib/velo/src/streaming/messenger_mux/peer_batcher/tests/flush_policy.rs`).

## A timeout in the code under test is part of the test's clock

**Rule.** When the code under test has its own timeout, such as an idle
timeout, a lease, a shutdown grace, or `TCP_USER_TIMEOUT`, a stalled host can
make it fire before the test reaches its point. Set that timeout long in the
test, through a test seam if needed. Then wait for the event the test checks,
not for a fixed time or a quiet spell, so a passing run stays short.

**Failure.** Several tests failed on a loaded host for this reason:

- A QUIC peer with a 1.5 s idle timeout timed out while the node it watched
  was stalled between its frame and its close.
- `closed()` gave up at its 2 s close wait. An acknowledgement read after a
  stall gives quinn an RTT sample that includes the stall, and the close's
  draining period then outlasts 2 s.
- A rendezvous lease of 2 s left 1 s for a renewal, and the owner reaped it.
- The TCP stream pump test took over 30 s to encode its frames, and the
  socket's `TCP_USER_TIMEOUT` aborted the connection to a peer that never
  reads.
- A QUIC writer waits 1 s for the peer to acknowledge its last frames. With
  48 copies of a delivery-count test on one CPU, and the process paused at
  random points, that wait ran out in 190 runs of 240. The writer then closed
  the connection and warned that frames can be lost, as the shutdown chapter
  says it does, and up to 13 frames of 256 were neither delivered nor failed.
  With a 30 s grace, 0 runs of 240 failed. The count also waited for a quiet
  spell of 3 s, which a stall can make too. It now waits until every frame is
  delivered or failed.

**Test.** Make the stall happen. Block the thread at the point you suspect,
with `std::thread::sleep` in a scratch build, or pause the whole test process
with `SIGSTOP` for 50 ms to 2 s at random points and resume it with
`SIGCONT`. Many copies pinned to one or two CPUs with `taskset` also help.
Check that the old test fails and the new one passes. Then remove the
behavior the test checks, for example skip the close, and check that the new
test still fails.

Tests: `transports::quic::transport::tests::the_senders_exit_closes_its_connection`
and `transports::quic::transport::tests::frames_survive_the_runtime_ending_right_after_close`
(`lib/velo/src/transports/quic/tests.rs`).

## A test that checks a log line runs in its own process

**Rule.** Do not check a log line with `tracing::subscriber::set_default` in
the shared test process. Run the test again in a child process, alone, with a
global subscriber.

`tracing` decides once per call site, for the whole process, whether a
subscriber wants that site. A `set_default` subscriber is seen only on its own
thread. While it is the only subscriber alive, a call site first reached on
another thread asks only that thread's subscriber, which is none. The site is
then marked unwanted on every thread, and the test's own line from it is
dropped. In a check that a line is absent, the same miss makes the test pass
without checking anything.

**Failure.** `a_forced_close_warns_of_frames_the_peer_did_not_read` failed 1
time in 30 full `--lib` runs (6 at once on 4 CPUs, with random pauses), with
"nothing warned". The writer had reached its `warn!`: a print just before it
showed in the output. Another QUIC test had reached the same `warn!` first.
Run alone, the test passed 240 runs of 240.

**Test.** Hold the `set_default` subscriber. Then make a thread with no
subscriber reach the same call site first, and then run the scenario. The old
test then fails every time (10 runs of 10, each in a new process). If the other
thread reaches the site before `set_default`, it passes every time. The fixed
tests call `logs_in_child`, which runs the test again with `--exact` in a
child process. In the child, the subscriber is global. To check that the
fixed test is not empty, change the text of the warning: it must fail.

Tests: `transports::quic::transport::tests::a_forced_close_warns_of_frames_the_peer_did_not_read`
and `transports::quic::transport::tests::a_dialer_does_not_count_the_servers_shutdown_as_a_decode_error`
(`lib/velo/src/transports/quic/tests.rs`).

## Test timer logic on a paused clock

**Rule.** When a test checks what a timer does, such as an idle reap, run it
on tokio's paused clock (`tokio::time::pause()` on a current-thread runtime).
The clock then moves only when every task is idle, so the gaps the test makes
are the gaps the code sees. On the real clock, a host that stops the process
for longer than the timer's period changes the outcome.

**Failure.** `lane_is_not_reaped_while_items_keep_arriving` fed a lane every
5 ms under a 100 ms idle TTL, on the real clock. Pausing the process with
`SIGSTOP` for 50 to 300 ms at random points reaped the lane in 22 runs of 24.

**Test.** Pause the process as above. Then break the timer, for example reap
without comparing with the last item, and check that the test fails.

Test: `messenger::server::lanes::tests::lane_is_not_reaped_while_items_keep_arriving`
(`lib/velo/src/messenger/server/lanes.rs`).

## A port you closed is free for any other test to take

**Rule.** A test that needs a peer which never answers must hold that peer's
port for the whole test. Do not bind a port and close it again to make a
"dead" address: the port is free once it is closed, and in a full test run
another test can bind it at any moment. Keep a `TcpListener` bound and never
accept from it. The kernel completes the TCP connect, but no protocol
handshake ever comes back.

**Failure.** The ZMQ drain test made its dead peer by binding a port and
dropping the listener. In a full `--lib` run another test's ZMQ ROUTER took
the port, the "dead" peer received every frame, and the test failed with no
frame failed. It happened 1 time in 72 full runs (24 at once on 8 CPUs). The
same test passed every time alone.

**Test.** Bind a ZMQ ROUTER to the freed port before the drain: the old test
then fails every time. With the port held, it cannot be taken.

Test: `transports::zmq::transport::tests::a_stopping_sender_drains_within_its_budget`
(`lib/velo/src/transports/zmq/transport.rs`).

## Read what is left of a deadline just before the wait it bounds

**Rule.** When a shared deadline bounds a series of blocking calls, compute
the time left immediately before each call that blocks, not before the work
that leads up to it. Setup between the reading and the wait (creating a
socket, taking a lock, a slow allocation) is spent twice: once from the
deadline, and once more as the wait the stale reading allows.

**Failure.** A stopping ZMQ sender took each send's timeout from its drain
budget, then created the socket for the send. When creating the socket used
up the budget, the send still waited the whole earlier timeout, so the drain
ran a second past its one-second budget.

**Test.** Hold the code at the point between setup and the wait (a per-thread
test hook) until the deadline has passed, then check that the call fails at
once. With the stale reading, it waits the whole earlier timeout.

Test: `transports::zmq::transport::tests::a_stopping_sender_rechecks_its_budget_after_socket_setup`
(`lib/velo/src/transports/zmq/transport.rs`).

When a test waits for an operation and then for its frame counters, start
the deadline before the operation. The two routing tests used to time only
the counter wait. With a unary reply missing, neither reached it, even
when the long-haul stream had already ended. Each test now uses the same
deadline for both waits and reports which one expired.

Test: `a_missing_reply_times_out_before_the_frame_check` in
`lib/velo/tests/transport_choice.rs` and `lib/velo/tests/rendezvous_long_haul.rs`.

## A dead peer must hold its port: a listener or a bound socket, by what the test asserts

**Rule.** A test that needs a peer which never answers must hold that peer's
port for the whole test. Do not bind a port and close it again: the port is
free once it is closed, and in a full test run another test can bind it at
any moment. Pick the holder by what the test asserts:

- The connect must succeed, but no protocol reply may come (a ZMQ handshake,
  for example): hold a `TcpListener` and never accept from it. The kernel
  completes the connect into the listener's backlog.
- The connect must fail: hold a socket that is bound and never listens
  (`tokio::net::TcpSocket::bind`, no `listen`). The kernel refuses the
  connect, and the bind keeps every other socket off the port. Do not set
  `SO_REUSEADDR` or `SO_REUSEPORT` on it, and keep it in a named variable to
  the end of the test.

The same goes for a check that a socket is closed. Do not connect to the
port a transport has just freed: another test can have bound it. Check the
process's own file descriptors instead (`/proc/self/fd`, on Linux; where
it is missing, skip the check rather than fail).

**Failure.** `test_writer_task_drains_on_connect_failure` made its dead peer
by binding a port and dropping it. With another listener on that port, the
connect succeeded and the writer never failed: the test hung, 3 times in 3.
`closed_releases_running_listener` connected to the port its transport had
just closed. With another listener on that port, the connect succeeded and
the test failed, 3 times in 3. It once failed in a full `--lib` run. The old
forms failed 0 times in 76 full `--lib` runs here (4 at once on 4 CPUs), so
another test taking the freed port is the likely cause, not a proven one.
The new check shows that `closed` does release the socket: 100 of 100 runs,
half of them on two busy CPUs.

**Test.** Bind a listener to the freed port before the step that must not
reach a peer: the old tests then fail every time. With the port held, the
bind fails with `EADDRINUSE`, and `test_writer_task_drains_on_connect_failure`
asserts that.

Tests: `transports::tcp::transport::tests::test_writer_task_drains_on_connect_failure` and
`transports::tcp::transport::tests::closed_releases_running_listener`
(`lib/velo/src/transports/tcp/tests.rs`).

## A flush close cannot cancel a UCX operation; only a FORCE close can

**Rule.** At teardown, an endpoint that still has a UCX request waiting for
its peer must get a FORCE close, not a flush close. A flush close waits for
the request. Once the endpoint is closed, nothing can cancel the request: a
second close, FORCE or not, is refused. `ucp_worker_destroy` does not complete
it either. It deletes the endpoint without purging the requests that wait on
it, so their callbacks never run, and whatever a callback was meant to free
leaks. Give the operation a bounded time to finish first, then FORCE-close its
endpoint. The FORCE close purges the requests with `UCS_ERR_CANCELED` and runs
the callbacks while the worker still exists.

**Failure.** Over TCP a GET waits for its peer to send the data back. When
the puller shut down while a 32 MiB GET was still in flight, the flush close
waited one second, the FORCE close after it did nothing, and the worker was
destroyed with the GET still waiting. Its rkey and its request leaked, and
`shutdown_with_inflight_get` and `shutdown_resolves_parked_unmap_and_get`
failed with "an unpacked rkey outlived the transport". It happened only under
load, where a peer is slow: 8 failures in 240 runs (48 copies of the UCX test
module at once, on 8 CPUs).

**Test.** Make the peer stop answering, instead of waiting for load to make it
slow. Hold the puller's progress thread so it reads nothing, let the owner run
one whole pass so it starts to reply, then hold the owner and shut the puller
down. Then check that the puller's count of unpacked rkeys is zero. Do not
let the owner run again once the puller is gone. UCX 1.22 can abort an owner
whose puller vanished mid-GET: it calls `ucs_fatal` when it reads a GET
request from a gone puller, and it can fail an assertion while it discards
the endpoint that still holds queued replies. So run the scenario in a child
process that exits once the puller is checked. A crash in UCX then fails one
test, not the whole test binary.

Tests: `transports::ucx::transport::tests::shutdown_cancels_a_get_its_peer_stopped_answering`
and `transports::ucx::transport::tests::an_owner_survives_a_puller_that_vanishes_mid_get`
(`lib/velo/src/transports/ucx/tests.rs`).

## A refused UCX GET fails like a cancelled one

**Rule.** Over TCP, velo leaves UCX's software RMA off, so a GET there is
refused. A test whose GET must run over TCP opts in with
`UcxTransportBuilder::allow_software_rma(true)`. A test that expects a GET
to fail must also show which failure it got, not only that it failed.

**Failure.** With software RMA off and no opt-in, the UCX module had 10
tests that failed and many that still passed. `shutdown_with_inflight_get`
and `get_cancelled_by_endpoint_replacement` passed because the GET was
refused at once. They no longer tested a GET in flight at all.

**Test.** Build the nodes for an RMA test with the opt-in, and match the
error variant: `RmaError::NoNativeGet` for a refusal, `RmaError::Ucx` or
`RmaError::ShuttingDown` for a cancelled GET. The opt-in brings back the
UCX 1.22 owner abort, so a test that shuts a puller down mid-GET runs the
scenario in a child process, as the entry above says.

Test: `transports::ucx::transport::tests::a_get_over_a_tcp_only_lane_is_refused_not_emulated`
(`lib/velo/src/transports/ucx/tests.rs`).

## A test of a timeout must control the clock the timeout reads

**Rule.** When code decides something from elapsed time, such as an idle
reaper or a watchdog, a test of that decision must control the clock. Waiting
out a real timeout tests the scheduler too: on a loaded host a starved thread
lets time pass with nothing wrong, and the code then makes the correct
decision at a moment the test did not expect. Route every time read of the
decision through one clock that a test can freeze and move. In a normal build
that clock must be plain `Instant::now()`.

Then check the property itself, not only its outcome. An outcome such as "the
endpoint is still open" also depends on how fast the peer sends. A count of
the wrong decision does not.

**Failure.** The UCX idle reaper closes an endpoint that nothing has used for
its timeout (500 ms in the tests). The tests that check that a peer's frames
count as use failed 20 times in 48 copies of the UCX tests run 24 at once.
A's reaps were correct: in each failure no frame from B had reached A for
more than the timeout. B's first frame waited 630 to 1250 ms for B's
`ucp_ep_create`, and at the highest load even a ready path took 600 to
2250 ms to deliver one frame.

**Test.** `ReaperClock` (`transports/ucx/clock.rs`) is the reaper's clock. The
tests freeze it, move it a quarter timeout at a time between frames, and wait
for a scan after each move. A test-only count, `eps_reaped_while_active`,
records any reap of an endpoint whose peer sent a frame within the timeout.
A correct reaper never adds to it, at any load. To show a test is not empty,
remove the inbound stamp: the count must rise.

The mux batcher's flush windows had the same fault. Five tests checked that
nothing was written for 200 ms inside a 1 s window, or that a reply moved
within 200 ms. A stall of over 800 ms ended the window inside the check, and
the batch went for a reason the test did not expect. With 8 copies of the mux
tests on two CPUs and random pauses, 3 runs of 80 failed this way. `FlushGate`
now reads a `GateClock`. Outside test builds it has no fields and reads
`Instant::now()`. A test that uses `harness_with_clock` stops it, and moves it
with `ManualClock::advance`. A stall of 900 ms inside the check failed the old
form 10 runs of 10, and the new form passes it 10 of 10.

Tests: `transports::ucx::transport::tests::a_peer_that_keeps_sending_responses_keeps_its_endpoint`
(`lib/velo/src/transports/ucx/tests.rs`) and
`streaming::messenger_mux::peer_batcher::tests::flush_policy::on_complete_waits_for_every_live_slot`
(`lib/velo/src/streaming/messenger_mux/peer_batcher/tests/flush_policy.rs`).

## Wait for facts that stay true, and keep the test's own steps out of the state it checks

**Rule.** Do not wait to see a state that the code under test ends by itself.
Wait for a fact that stays true once it holds: a counter that only grows, a
`OnceLock` that is set, a channel that has closed. Also check that the test's
own steps do not change what it checks. A read can return credit, and a
send can fail because the event under test has already happened.
When a watchdog can end the state while the test sets it up, hold the
watchdog with a gate until the setup is done.

**Failure.** Two mux watchdog tests failed under load. The watchdog ends a
stream when its sender holds credit and sends nothing for three heartbeat
windows. `a_watchdog_firing_closes_its_slot` sent three records after the
attach. The watchdog fired before the sends, which is what the test wants,
and the send failed. `the_watchdog_does_not_fire_while_its_sender_is_parked`
read the records of a parked sender. The first reads gave credit back, so the
watchdog correctly fired before the last read.

`a_silent_sender_with_credit_is_reaped_while_records_wait_unread` and
`a_sender_starved_by_the_byte_budget_is_not_reaped` let the watchdog run from
the attach. A sender that stalled for three windows before its last send held
credit and sent nothing, so the watchdog fired, and the test failed on a send
or on a wait for the records.

**Test.** Force the delay that load causes: wait 300 ms before the sends, or
four windows after the first read. The old tests then fail every time. The
fixed tests wait for the anchor to go, the sender's channel to close, and no
live slot. They hold credit back until the test returns it with one sweep.
The other two hold the watchdog (`DrainSignal::hold_watchdog`, in test builds)
until the records they need have arrived, or in the byte-budget test have been
read. To show that a watchdog did not fire, they
wait for it to judge more windows than a firing needs (`watchdog_windows`),
not for a fixed time.

Tests: `streaming::messenger_mux::tests::a_watchdog_firing_closes_its_slot`,
`streaming::messenger_mux::tests::the_watchdog_does_not_fire_while_its_sender_is_parked`,
`streaming::messenger_mux::tests::a_silent_sender_with_credit_is_reaped_while_records_wait_unread`,
and `streaming::messenger_mux::tests::a_sender_starved_by_the_byte_budget_is_not_reaped`
(`lib/velo/src/streaming/messenger_mux/tests.rs`).

## A connection is not idle until both ends have set it up

**Rule.** A timer that closes a connection for being idle must not count the
time before the peer has answered. Our side's setup ending is not enough: the
peer may still be setting up its side, and nothing reaches us until it has.
End setup on the first message from the peer, and bound it, so a peer that
never answers, or died during setup, still loses its connection.

**Failure.** The UCX idle reaper closed an endpoint 500 ms after its last use.
A created its endpoint to B by sending to B. B's first frame back waited for
B's own `ucp_ep_create`, which took 630 to 1250 ms under load. A saw nothing
from B for longer than the timeout, closed its endpoint, and B's next
Messages to A were lost. The reaper did nothing wrong by its own rule; the
rule counted setup as idle time.

**Test.** Hold A's reaper clock. Let A send to B, move A's clock two
timeouts with nothing from B, and check that A kept the endpoint. Then let B
answer, and check that idle time counts from B's frame. A second test moves
the clock past the setup bound with no frame from B, and checks that the
endpoint is closed.

Tests: `transports::ucx::transport::tests::an_endpoint_is_not_reaped_while_its_peer_sets_up`
and `transports::ucx::transport::tests::an_endpoint_whose_peer_never_sends_is_reaped_after_the_setup_bound`
(`lib/velo/src/transports/ucx/tests.rs`).

## A bare SIGSEGV from a test binary is not a stack overflow

**Rule.** When a Rust test binary dies with `signal: 11, SIGSEGV` and prints
nothing else, do not look for a stack overflow. Rust reports an overflow on
any thread it starts as SIGABRT, with `thread '<name>' has overflowed its
stack`. Look at native code, at `unsafe`, and at the host.

Two things make this hold. Rust installs a SIGSEGV handler that knows the
guard page of each thread it starts: test threads, `std::thread`s, and tokio
workers. Stack probes make each large frame touch that guard page, so a
frame of 256 KiB cannot jump over it. Both hold in the debug build and in
the `-C instrument-coverage` build of the Coverage job. The rule breaks in
one case: if SIGSEGV already has a handler when Rust starts, or is ignored,
Rust does not install its own handler. An overflow then gives a bare SIGSEGV.

**Failure.** One CI Coverage run of the `velo` unit-test binary died with a
bare SIGSEGV in the mux tests, 6 s after it started. A stack overflow in the
instrumented build was the first suspect. In local runs, no UCX thread was
alive at that point: the `rendezvous::rdma` tests had ended, and the
`transports::ucx` tests had not started. With `RUST_MIN_STACK` at 64 KiB or 128 KiB, the binary stopped
every time with SIGABRT and the overflow message. Under a memory limit it
was killed with SIGKILL (exit 137). In 173 full runs, and 320 runs of the
mux tests alone, with 4 to 12 copies at a time, it never gave a SIGSEGV. In
the same ten minutes, three other Coverage jobs on the same runner pool were
killed with exit 137 before their tests started.

**Test.** Run the binary again from a test, overflow a 64 KiB stack in the
child, and check that the child ends with SIGABRT and the message. Run it
once with SIGSEGV ignored (`trap '' SEGV` in the shell that starts it). The
test must then fail, with a bare SIGSEGV.

Test: `crash_report_tests::a_stack_overflow_aborts_with_a_message_not_a_bare_sigsegv`
(`lib/velo/src/crash_report_tests.rs`).

## A store can learn it is fenced from the call you are making

**Rule.** When code skips a step because the store is fenced, read the fence again after that step fails. Only then decide whether to report the failure. A remote store learns of a fence in two ways: from its watch, or from its own next write, whose lock compare fails. Either can come first. A check made only before the call covers the first way, not the second.

**Failure.** A hub's stop skips the remove of its own entry when the etcd store is fenced, and reports Ok. The test revoked the hub's lock lease and stopped the hub at once. When the stop ran before the watch saw the lock go, the remove went out, its lock compare failed, and the store marked itself fenced in that same call. The stop then reported "the etcd store is fenced" as an error. This happened in 1 run of 200 with 8 copies on one CPU, and once in CI.

**Test.** Make the store's next remove report the fence and fail in one call, then stop the hub, and check that the stop reports Ok. As a control, make a remove fail with no fence, and check that the stop reports it.

Test: `a_stop_that_finds_the_store_fenced_by_its_own_remove_reports_ok` (`lib/velo-hub/tests/lifecycle.rs`), with `FaultStore::fence_next_remove`.

## A barrier proves an event was handled only if that event reaches it

**Rule.** When a test holds a loop at a barrier to check the effect of an
event, the event itself must bring the loop to the barrier. If the code can
drop the event early, or handle it in a wake that has already passed the
barrier, the loop stops there only at some later, unrelated wake. Wait for a
count that the code moves once it has handled the event instead.

**Failure.** `a_delayed_payload_refusal_reply_spares_a_reused_slot` posts a
reply that names a session that has ended. The control inbox drops it at
once. The batcher wakes, finds nothing to apply, and goes back to its select
without passing the barrier. Only the probe tick, every 5 s while a slot is
live, brought it there: 0.8 s to 4.9 s after the reply in 48 runs. The test
waited 5 s, so a probe tick that load delayed failed it: 9 runs of 160 with
8 copies on two CPUs and random pauses.

**Test.** Print which work brought the loop to the barrier: here it was
always the probe. The fixed test waits until nothing is pending and the
batcher has applied every control drain it took
(`BatcherHandle::control_settled`). To check that it still sees the defect,
remove both session checks, in `ControlInbox::peer_stopped` and in
`on_owned_control`: the test fails. With only one removed, the other one
still stops the reply.

Test: `streaming::messenger_mux::peer_batcher::tests::egress::a_delayed_payload_refusal_reply_spares_a_reused_slot`
(`lib/velo/src/streaming/messenger_mux/peer_batcher/tests/egress.rs`).


## Before a test moves its clock, wait for the work that reads it

**Rule.** When a test moves a clock by hand, first wait for the work in
flight that reads that clock, such as a completion callback that stamps a
time. Wait for a count that the work moves, then for the pass that runs it to
end. Work that runs after the move reads the moved time, so the state the
test checks starts later than the test thinks.

**Failure.** `an_endpoint_whose_peer_never_sends_is_reaped_after_the_setup_bound`
froze A's reaper clock and sent one Message from A to B. Then it moved the
clock to the 5 s setup bound and one timeout past it, and expected a reap. On
a new endpoint over the tcp lane, A's send can complete after B has the
frame. In 2 of 320 runs (16 copies on two busy CPUs), A ran the completion
after the first move and stamped the endpoint as used at 5 s. At 5.5 s the
endpoint had been idle for exactly the timeout, not more, so the reaper kept
it, as it should.

**Test.** Make the completion late: in a scratch build, sleep 300 ms at the
start of `send_trampoline`. The old test then fails 10 runs of 10. The new
test waits for `inflight_ops` to reach 0 and then for two more passes
(`sends_completed`), and passes 10 of 10.

Test: `transports::ucx::transport::tests::an_endpoint_whose_peer_never_sends_is_reaped_after_the_setup_bound`
(`lib/velo/src/transports/ucx/tests.rs`).

## A test that pauses a worker thread must wait in `block_in_place`

**Rule.** When a test pauses code on a tokio worker thread with a blocking
wait, such as a condvar, put the wait in `tokio::task::block_in_place`. A
task that the paused code woke just before can be in that worker's LIFO
slot, and no other worker takes it from there. It then waits for the pause
to end. The limitation "A task that holds its worker thread stalls velo's
tasks" in [Limitations](../appendix/limitations.md) gives the details.

**Failure.** `a_peer_close_preserves_acknowledged_frames` pauses a QUIC
stream reader in `record_frame` with a condvar wait, on a runtime with two
workers. In the stress runs of the full lib binary it failed once: the
sender's `stopped()` waited 5 s for the acknowledgement of its frames, which
never came. It did not fail in 640 runs of the test alone on two busy CPUs.

**Test.** Run the test on one worker thread. With the plain wait it hangs
every time, and with `block_in_place` it passes. The test keeps two workers,
so a plain wait fails a run instead of hanging the test runner.

Test: `transports::quic::listener::tests::a_peer_close_preserves_acknowledged_frames`
(`lib/velo/src/transports/quic/listener.rs`).

## A per-thread log capture misses events in a shared test binary

**Rule.** To assert on what velo logs, give the test a binary of its own, install the capture with `tracing::subscriber::set_global_default`, and assert one line that must appear before you assert that a line is absent. Do not capture with `tracing::subscriber::set_default` in a binary whose other tests log at the same time.

`tracing` keeps its per-callsite filter state for the whole process, and every test thread that logs shares it. A per-thread subscriber is one input to that state among the threads that log beside it.

**Failure.** A test that set a per-thread subscriber and then built two nodes captured nothing at all, not even the transports' start-up lines, in 4 of 5 runs of its module beside the other tests. Run alone, it passed. Its "no warning" check would have passed for nothing. Only the check that a debug line appears caught it.

**Test.** Run the capture test with the rest of its binary, 50 times. A check that a line is absent proves nothing until a check in the same capture shows that a line is present.

Test: `a_default_node_learns_peers_without_a_per_stream_transport`
(`lib/velo/tests/streaming/default_node_peers.rs`).

## A send to a call that the server can end must tolerate the end

**Rule.** When a test sends on a channel that feeds a call, and the server can end that call by itself, do not `unwrap` the send. Read the verdict from the response instead. To test a send that comes after the end with certainty, wait for the channel to close (`Sender::closed`) and then send.

**Failure.** `a_frame_the_server_cannot_receive_ends_the_call_with_an_error` sent an oversized frame and then the terminal. The server rejects the frame and ends the call, and that drops the request body, so the terminal send can fail. It failed with `SendError` once in 720 stressed runs, and in two of seven PRs in one CI wave. The server has to be quick for this, so a test run on a quiet host rarely sees it.

**Test.** Wait for `tx.closed()`, then send the terminal: the send fails every time. The old test with its `unwrap` failed with `SendError` in the first run of this check. With the send allowed to fail, the test passes 20 of 20 runs.

Test: `streaming::grpc_transport::tests::a_call_the_server_ended_first_still_reads_as_an_error`
(`lib/velo/src/streaming/grpc_transport.rs`).

## A timeout returns an answer that came at a late poll

**Rule.** `tokio::time::timeout_at` polls its future before its timer. A
future that finishes at its first poll after the deadline is returned as if
it were in time. This happens when the thread was held past the deadline, or
when the answer came from another task. Check the clock again before acting
on the answer. Give each boundary its own test.

**Failure.** A send with a 20 ms timeout waited on a discovery lookup that
took 120 ms on a busy thread. The answer was there at the next poll, so the
send went and the remote ran a handler for a caller that had given up. The
check sits in the lookup of a send, before it takes a place in the lookup
queue and before it registers the peer. Without the first check, an expired
send that met a full queue failed as an overload, not as `RequestTimeout`. A
reply's lookup skips these checks: its bound is the node's own, and its
caller may still be waiting.

**Test.** Use a discovery that blocks the one runtime thread past the call's
timeout: the call times out and the handler never runs. A second test stalls
the callee, on its own thread, during the handshake: that send is still made.

Test: `peer_miss_tests::a_lookup_answer_after_the_deadline_never_sends`,
`peer_miss_tests::a_slow_handshake_still_sends_after_the_deadline`
(`lib/velo/src/peer_miss_tests.rs`).

## A table read before a slow wait is stale when the wait fails

**Rule.** When code reads shared state, waits, and then fails, read the state
again before it acts on the failure. Another task can change the state during
the wait.

**Failure.** A reply missed the peer table and asked discovery for its
caller. The lookup read the table once, before discovery started. While
discovery hung, the caller's `_hello` registered it again. The lookup then
ran out, and the reply was dropped, though it had a route. The caller waited
for its own timeout. A discovery refusal had the same result.

**Test.** Use a discovery that hangs, or one that refuses when the test lets
it go. Wait until the lookup is running, register the caller with the
callee, and then let the lookup fail. The caller must get the answer.

Test: `peer_miss_tests::a_reply_whose_lookup_ran_out_uses_a_route_that_came_back`,
`peer_miss_tests::a_refused_reply_lookup_uses_a_route_that_came_back`
(`lib/velo/src/peer_miss_tests.rs`).

## Start a lower-bound clock before the call that starts the work

**Rule.** A test that asserts work took at least some time must start its
clock before the call that starts the work. A send is eager: the remote
handler can run before `send` returns. Between the call and the clock read,
the test's thread can be preempted.

**Failure.** A unary handler slept 500 ms. The test called `send` and then
started its clock, and it asserted that the answer took at least 500 ms. On
a loaded CI runner the thread lost the CPU after `send`, so the handler's
sleep was partly over before the clock started. By the test's clock the
answer took less than 500 ms, and the test failed, though nothing was
wrong.

**Test.** Put a 100 ms `std::thread::sleep` between the call and the clock
read. With the clock after the call, the assertion fails. With the clock
before it, the assertion passes.

Test: `admitted_finishes_while_a_unary_response_is_outstanding`
(`lib/velo/tests/send_results.rs`).

## Two frees of one slot can come in either order

**Rule.** When two parties each drop their hold on one staged slot, and the
owner handles their messages on different tasks, the slot must be freed in
either order, and the second drop must be one the code expects. Do not
assume that a message sent first is handled first.

**Failure.** A sender frees its staged payload when the call's reply arrives.
A receiver that pulled the payload before its handler ran sends
`_rv_release`, then replies. The owner handles `_rv_release` on a handler
task and the reply on its response task, so the reply can come first. The
slot is still freed then: the lease's read lock is its last count. But the
release finds no reference to take, and `take_one` warned whenever a count
was already 0, so every staged call whose reply came first would warn on a
run with nothing wrong. It logs that case at debug when the owner has
released its reference, and warns otherwise.

**Test.** Drive both orders on the store itself: drop the owner's reference,
then end the lease with a release, and the other way round. Check that the
slot is gone both ways. An end-to-end test cannot choose the order. No test
checks the log level.

Test: `rendezvous::store::tests::a_release_after_the_owner_freed_frees_the_slot`
(`lib/velo/src/rendezvous/store.rs`).

## A task the handler spawned can outlive the reply

**Rule.** When a reply ends a resource, end the work on it before the reply
goes out. Do not only stop new work. Check the end before the first poll of
the work, when that poll has an effect of its own.

**Failure.** A handler that defers a staged payload cloned its context into a
spawned task and returned. The hold on the payload ended, so a new
`take_payload` failed. But a take that had already started went on, and
pulled the whole payload after the caller had its reply. A `select!` that
polled the fetch before the cancellation had the second form of the bug: a
take that started just after the end still sent its acquire to the owner.

**Test.** Stall the owner's `_rv_acquire`, start a take in a spawned task,
and return from the handler of a call with no timeout. The take must fail
while the owner is still stalled. On the payload itself, a take after the end
must not reach the resolver.

Test: `a_take_still_running_when_the_handler_returns_ends`
(`lib/velo/tests/deferred_payload.rs`),
`handlers::deferred::tests::the_end_of_the_hold_or_teardown_ends_a_take`
(`lib/velo/src/messenger/handlers/deferred.rs`).

## A handler name can change hands between two lookups

**Rule.** When a message is prepared for one handler, deliver it to that
handler. Look the handler up once and keep it. Do not look the name up again
at delivery.

**Failure.** The receive loop read a handler's `defer_large_payload` setting
by name, asked the payload's owner for its length, and then dispatched by
name. A handler registered under that name during the wait did not defer. It
got an empty `ctx.payload` and read it as the request.

**Test.** Stall the owner's `_rv_metadata`, register a handler without the
setting under the same name, and let the answer through. The reply must come
from the first handler.

Test: `a_handler_registered_while_the_length_is_asked_gets_no_deferred_payload`
(`lib/velo/tests/deferred_payload.rs`).
## A drain can refuse one step of work it admitted

**Rule.** When admitted work makes more than one call to a peer, check each
call against the peer's drain gate. A drain lets through the calls that
finish work already started, and refuses the ones that start new work. A
step that uses a refused call fails on a draining peer, though its work was
admitted before the drain. Give that step a path through calls the drain lets
through.

**Failure.** A deferring handler's payload came without `_rv_len`, so the
receiver asked the owner for the length with `_rv_metadata`. The owner had
begun to drain, and the gate refuses `_rv_metadata` as the start of a new
consumer. The call failed with "peer is shutting down". A handler that does
not defer got the bytes, because its fetch uses `_rv_acquire` and `_rv_pull`,
which the drain lets through. Now a failed length lookup fetches the payload
before dispatch.

**Test.** Stage a payload by hand, so the message has no `_rv_len`. Call
`begin_drain` on the owner, then send the call. The handler must get the
bytes.

Test: `a_draining_owners_payload_without_its_length_is_fetched_first`
(`lib/velo/tests/deferred_payload.rs`).

## A watch guard borrowed in a statement lives to the end of that statement

**Rule.** Do not run caller code while you hold a `tokio::sync::watch` read guard. A guard from `borrow()` in `f(rx.borrow().clone())` lives until the end of the statement, so `f` runs under it. Copy the value into a local in one statement, then pass the local on in the next.

**Failure.** `TypedExtClient::reply()` decoded the reply with the caller's `Deserialize` in the same statement that borrowed the watch. The client writes the watch under its state lock. A decoder that waited for the last `HubClient` to drop on another thread then deadlocked: the drop held the state lock and waited for the watch's write lock, and the decoder held the read lock and waited for the drop.

**Test.** Give the reply a `Deserialize` that drops the last client on another thread and waits for that drop with a 1 s limit. With the guard held, the wait times out every time.

Test: `a_reply_decoder_can_wait_for_the_last_client_to_drop`
(`lib/velo-hub/tests/client.rs`).

## Send on a public watch only after you release your own locks

**Rule.** Do not call `send_replace` on a watch that callers can borrow while you hold a lock that a public method takes. `send_replace` waits for every borrow to end. Decide the value under the lock, release the lock, then send. If the order of the values matters, number each decision under the lock and skip a send that is older than the last one sent.

**Failure.** A successful registration cleared `HubClient::recovered()` while it held the client's state lock. An observer held a borrow of `recovered()` and called `ext_typed()`, which takes that lock. The registration waited for the borrow, and the observer waited for the lock. The heartbeat handler set the flag the same way.

**Test.** Hold a borrow of `recovered()` on a blocking thread, finish a registration, then open a typed client from that thread with a 2 s limit. With the send under the lock, the limit expires every time.

Test: `a_recovery_observer_can_open_a_typed_client_while_registration_finishes`
(`lib/velo-hub/tests/client.rs`).

## Write the reply and the member it describes in one critical section

**Rule.** When a hub extension answers a registration with its state and pushes later changes to its members, add the member and read the reply in one critical section. Change the state and take the members to push to under that same lock. `Members<T>` does both: `join` runs `joined` under the lock that adds the member, and `update` and `update_global` take the push set under the lock that changes the state. An update route does not take the hub's registration lock, so that lock does not order the two.

**Failure.** A worker that reads the state and then registers loses a change made between the two: the change pushes to the members it knows, which do not include the worker yet, and the worker's copy is already old. A `Members` that ran `joined` in one critical section and added the member in a second one has the same gap. An update that took the lock between the two pushed to everyone but the new member, whose reply held the old value. The ordering test failed 11 runs of 50 against that `Members`.

**Test.** Force each order with a barrier. Have `joined` release the update from inside its critical section, so the update runs into the held lock and must push to the new member. Then stop the registration before its store write, and release it from inside the update's critical section, so the commit runs into the held lock and its reply must carry the new value. Record each step under the lock, and check the order, so that neither direction passes because the other order ran. No test can hold a commit between the state change and the push set of one `update`. Only the shape of `update`, with its closure inside the lock, rules out that gap.

Test: `an_update_beside_a_registration_reaches_the_new_member`
(`lib/velo-hub/tests/members.rs`).

## Retire a member in the critical section that removes it, not when its `left` runs

**Rule.** Take a leaving member out of every push set and lease fence in the critical section that removes it. Run its `left` later, from a pending list. Eligibility must not wait for `left`, because delivery can stop at a timeout. Catch a panic in each `left` and go on to the next. Retry a panicked `left` once, not forever.

**Failure.** A `Members` cleared its owners at hub shutdown one at a time: remove an owner, run its `left`, then the next. A `left` that panicked left the second owner a member. An extension `shutdown` that outlasted `shutdown_timeout_ms` was dropped before any `left` ran, so both stayed members. A global update still pushed to them, and a lease saved from the stopped hub overwrote the global change: the next hub's first reply carried 7, not 1. Later, a `left` that always panicked stayed first in the pending list. The next hub's `attach` delivers that list first, so no later hub started.

**Test.** Hold two owners and stop the hub twice: once with a `shutdown` that never returns and a short `shutdown_timeout_ms`, once with a first `left` that panics. After each, check that a global update pushes to no one, that each saved lease gets 409, and that the next hub delivers every pending `left`. Check that a saved lease cannot overwrite a global change. Last, make one `left` always panic: the other `left` runs, the next hub starts, and the hub after it does not run that `left` again.

Tests: `two_owners_are_retired_when_shutdown_times_out`,
`a_panic_in_the_first_left_retires_every_owner`,
`a_left_that_always_panics_does_not_block_the_next_hub`, and
`a_saved_lease_cannot_overwrite_a_global_change`
(`lib/velo-hub/tests/members.rs`).

## Tie a registration and a removal to the hub that made them

**Rule.** When one extension instance outlives a hub, check every late commit and every late removal against the hub that runs now. A commit joins only if `Committed::hub_id` names the running hub. A removal counts only if the hub id that `on_removed` gets names the running hub. Do not read "the newest hub" at the commit. Do not trust an incarnation alone, because each hub can have its own store, and two stores can issue the same incarnation. Do not ask the store either: its contents do not show which hub a removal came from.

**Failure.** The first hub's store write was held while the hub began to stop. A new hub attached and registered the same peer. Then the old write went through. `Members::join` tagged the old registration with the newest hub, so it replaced the new member, and the first hub's shutdown did not retire it. The next push went to the old epoch. A registration that did not opt in removed the new member the same way. A held unregistration on the first hub named the same incarnation as the new member, and its removal erased it.

A fence that asked the running hub's store failed both ways. A re-registration whose write could not be resolved kept its prior row reserved, so the fence ignored the real removal, and the member stayed in every push set. A replacement wrote its new row before its member commit, so the fence let an old hub's removal through, and an update in that gap saw no members.

**Test.** Hold the first hub's store write (`gate_next_put`) or remove (`gate_next_remove`). Start its shutdown and poll it once. Attach a second hub with the same extension and register the same peer, then release the gate. Check that the member's epoch is the second hub's registration. For the store cases, fail a re-registration's write and its resolve, and hold the replacement hub before its member commit.

Tests: `a_stopping_hubs_last_commit_keeps_the_replacement_member`,
`a_stopping_hubs_last_opt_out_keeps_the_replacement_member`,
`a_stopping_hubs_last_removal_keeps_the_replacement_member`,
`a_reserved_record_is_not_a_member_after_an_unresolved_write`, and
`an_old_removal_cannot_split_the_new_hubs_replacement_commit`
(`lib/velo-hub/tests/members.rs`).
