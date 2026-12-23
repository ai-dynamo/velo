# Testing

## Commands

```bash
cargo build --all-features
cargo test --all-features --all-targets
cargo test --all-features --doc -p velo -p velo-ext -p velo-hub -p velo-hub-ext   # --all-targets leaves out doctests
cargo clippy --all-features --no-deps --all-targets -- -D warnings
cargo fmt --check
cargo machete
bash scripts/check-semver.sh
```

Always use `--all-features`. Without it, the code behind `zmq`, `grpc`, `quic`, `nats-*`, `etcd`, `ucx`, and `simulation` does not compile, and its tests do not run.

Also test the core configuration. An all-features build can hide a missing
dependency feature in a smaller build:

```bash
timeout 900 cargo test --locked -p velo --no-default-features --features test-helpers --all-targets
UCX_TLS=tcp timeout 900 cargo test --locked -p velo --no-default-features --features ucx,test-helpers --all-targets
```

The `bytes` serde feature is enabled explicitly for tests. Tests must not rely on
an unrelated transport to enable it.

Run one integration test by its name. The name is `<module>_<file>`. For example, `tests/transports/zmq_integration.rs` is `transports_zmq`:

```bash
cargo test --features zmq --test transports_zmq
```

## Put a time limit on each run

Run each suite under `timeout`: `timeout 900` for the full workspace, and `timeout 300` for one target. A test that hangs stops the whole runner, and it does not fail. The tests most likely to hang are those that change timeout and deadline code.

If the run exits with 124, suspect the newest test or the newest change. Run that test binary again with `--test-threads=1 --nocapture` and a short timeout to find the test that hangs.

## Services and system packages

| Need | For |
|---|---|
| NATS server with JetStream on `localhost:4222` | NATS transport, discovery, and queue tests |
| etcd on `localhost:2379` | etcd discovery tests |
| `cmake` | `zmq`. The build compiles libzmq from source. |
| `libibverbs-dev` and `librdmacm-dev` (headers only) | `ucx`. See below. |
| `protoc` | gRPC code generation |

The `ucx` feature builds UCX with InfiniBand support. UCX configure only warns when the rdma-core headers are missing, and then it builds a TCP-only UCX. `ucx-rs` stops the build instead, so a TCP-only build can never ship by mistake. No RDMA hardware is needed for the tests. They run with `UCX_TLS=tcp`.

CI links with `mold` (`RUSTFLAGS="-C linker=clang -C link-arg=-fuse-ld=mold"`). With all features and the bundled libzmq, the default `ld` can run out of memory on CI runners.

## CI jobs

| Job | What it runs |
|---|---|
| Formatting | `cargo fmt --check` |
| Clippy | clippy with `-D warnings`, then `cargo machete` |
| Cargo Deny | license and ban checks |
| Tests | `cargo test --locked --all-features --all-targets`, with NATS and etcd services, then the doctests of every crate but `ucx-rs`, whose generated bindings carry C code in doc comments |
| Core configuration | TCP and UCX tests with default features disabled |
| Coverage | `cargo llvm-cov` over the same set |
| Examples | builds all examples and runs the short ones, including `rendezvous_rdma_two_proc` with `UCX_TLS=tcp` |
| Soak smoke | `scripts/soak-smoke.sh` |
| Semver Check | `scripts/check-semver.sh` |
| Book | builds this book and checks its links |

## Rules for tests

- **Write the test first.** A claim about a fault is proved by a test that fails for that fault. The same test then proves the fix.
- **Prove the precondition. Do not wait for it.** A test that sleeps and hopes that a state is reached fails under load and under coverage instrumentation. Wait on an observable signal, such as a counter or a hook, that shows the state.
- **Put the hard lessons in tests.** A comment does not stop a regression. A test does. The doc comment of the test can be long, because it carries the reason forward. The lesson from a race or a flaky test goes there too, and nowhere else. The rules that the design itself needs are in [Invariants](invariants.md).
- **Count a cost, not only a result.** A performance fault passes every functional test. Count the allocations, timer arms, tasks or writes of a hot path, and fail the test when the count grows. See [Review for performance](performance-review.md).
- **Keep an ignored test honest.** If a failing test must land before its fix, mark it `#[ignore = "<finding>: <why it fails>"]`. An ignored test enforces nothing. Removing the ignore is the first step of the fix.

## Tests that wait, race or count

A race hides on a quiet host. To make it show, run 8 to 48 copies of the test at once on one or two CPUs (`taskset`), or pause the process with `SIGSTOP` for up to 2 s at random points. Then break the code on purpose: the test must fail.

- **Wait for a fact that stays true.** Use a counter that only grows, a set `OnceLock` or a closed channel. State that is set after a hand-off can trail what the test sees on the far side.
- **Force an order with a gate, and assert that the gate held at the check.** Slow work and short timeouts do not hold a state: `timeout` returns the result of work that finished while the test was stalled.
- **Count the event, not the time it costs.** Count lost packets, retries or timer fires. Speed belongs in a benchmark. A test timeout only catches a hang, so make it long.
- **Start a lower bound's clock before the call that starts the work.** A send is eager, so the remote handler can run before `send` returns.
- **Put a timed decision on a clock that the test moves.** On the real clock, a stalled host ends the timer in the middle of the check. Before you move the clock, wait for work in flight that reads it.
- **Do not let the test's own steps change what it checks.** When the server can end a call, do not `unwrap` a send on the channel that feeds it. The first tick of the mux sweep retires idle batchers, so wait for it before you set up state.
- **A blocking wait on a tokio worker goes in `block_in_place`.** Otherwise a task in that worker's LIFO slot cannot run ([known limitation](../appendix/limitations.md#a-task-that-holds-its-worker-thread-stalls-velos-tasks)).
- **Check a log line in a process of its own.** `tracing` decides once per call site, for the whole process, whether a subscriber wants it. With `set_default` in a shared test binary, another test can switch the line off.
- **Hold a dead peer's port for the whole test.** Another test can take a port that was bound and closed. For a refused connect, keep a socket bound that never listens. For a connect that gets no answer, keep a listener that never accepts.
- **Check which failure you got.** A GET that UCX refused is not a GET that was cancelled. A crash with only SIGSEGV is not a stack overflow: Rust reports that as SIGABRT with a message.

These hooks exist for such tests:

| To do this | Use | In |
|---|---|---|
| Hold or fail a hub's store call | `FaultStore`: `gate_next_put`, `gate_next_remove`, `fault_next_put`, `fence_next_remove` | `velo_hub::store::testing` |
| Freeze and move the UCX idle reaper's clock | `ReaperClock::manual` | `transports/ucx/clock.rs` |
| Hold the UCX progress thread | `progress_hold`, `pre_progress_hold` | `transports/ucx/worker.rs` |
| Run a GET over TCP | `UcxTransportBuilder::allow_software_rma` | `transports/ucx/transport.rs` |
| Read quinn's counters for a dialed connection | `QuicTransportBuilder::record_dialed` | `transports/quic/transport/builder.rs` |
| Read log lines in a child process | `logs_in_child` | `transports/quic/tests.rs` |
| Move the flush windows of a mux batcher | `harness_with_clock` | `messenger_mux/peer_batcher/tests/support.rs` |
| Hold a mux batcher at its barrier | `TestHooks::pause`, `release` | `messenger_mux/peer_batcher/test_hooks.rs` |
| Know that a batcher applied all control it was sent | `BatcherHandle::control_settled` | `messenger_mux/peer_batcher/mod.rs` |
| Hold the stream watchdog, or count the windows it judged | `DrainSignal::hold_watchdog`, `watchdog_windows` | `messenger_mux/ingress/drain.rs` |
| Wait for the first tick of the mux sweep | `MuxCore::ticks` | `messenger_mux/mod.rs` |

## Known flaky tests

`peer_batcher::tests::flush_policy::kicks_during_an_admission_park_neither_double_send_nor_reorder` sometimes fails with `left: 3.0, right: 2.0`. The test assumes the timing of a full admission gate. It fails more often under coverage instrumentation. If a PR changes no file under `lib/velo/src/streaming/` and this is the only failure, it is this flake. CI runs only on a new commit, so push a new commit to run it again.
