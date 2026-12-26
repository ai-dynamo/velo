# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Workspace layout

Two crates only, plus the documented exceptions below:

- **`lib/velo`** — the runtime. All concrete transport / discovery / streaming / messenger / queue / rendezvous / observability code lives here as modules (`velo::transports::tcp`, `velo::discovery::etcd`, `velo::streaming`, etc.). This is what application authors depend on.
- **`lib/velo-ext`** — the extension trait surface. Out-of-tree implementors of `Transport`, `PeerDiscovery`, `ServiceDiscovery`, or `TransportObservability` depend only on this crate. It must remain small, free of heavy deps (especially `prometheus`), and stable.

One documented exception: **`crates/ucx-rs`** — Rust bindings + a vendored static
build of UCX, backing the `ucx` transport feature. It is a leaf FFI crate that
exports no types shared with `velo`/`velo-ext` (so it cannot reproduce the
dual-copy semver bug class below), versions independently, and must be published
to crates.io before a `velo` release that enables the `ucx` feature can ship.

A second documented exception: **`lib/velo-hub`** — a crate for building a hub, one service that is the peer discovery for a velo application and hosts pluggable extensions. Unlike `ucx-rs` it *does* share types with `velo` (its API names `Velo`, `PeerInfo`, and axum `Router`), so moving it to another velo minor is a breaking change cargo-semver-checks cannot see. These rules make that safe:

1. `lib/velo-hub/Cargo.toml` uses `version.workspace = true` and `velo = { workspace = true }`, so a velo minor bump is always a velo-hub minor bump.
2. `[workspace.dependencies]` requires velo with a **caret** on the workspace version (`velo = { path = "lib/velo", version = "0.23.0", ... }`), not `=`. Pre-1.0 a caret on `0.Y.Z` never admits a second minor; `=` would only stop a velo patch reaching velo-hub users. `scripts/check-semver.sh` fails if the requirement's major.minor differs from `[workspace.package] version`, even under `semver:skip`.
3. velo and velo-hub publish together, from one commit.
4. velo-hub re-exports what its API exposes (`velo_hub::velo`, `velo_hub::axum`, `velo_hub::protocol`); downstream hub crates use those re-exports and depend on `velo-hub` with a caret.

velo-hub carries `publish = false` until a real port (kvbm's indexer and p2p as extensions) passes kvbm's lifecycle suite against it.

A third documented exception: **`lib/velo-hub-ext`** — the wire protocol of velo-hub, on `velo-ext` alone. It is for crates that speak the hub's wire protocol without the velo runtime. It depends on `velo-ext`, `serde`, `serde_json`, `uuid`, and `http`, and never on `velo`; CI fails if `cargo tree -p velo-hub-ext` shows `velo` or `prometheus`. It shares types with velo-hub, so the same four rules apply:

1. `lib/velo-hub-ext/Cargo.toml` uses `version.workspace = true`, so a velo minor bump is always a velo-hub-ext minor bump.
2. `[workspace.dependencies]` requires it with a **caret** on the workspace version (`velo-hub-ext = { path = "lib/velo-hub-ext", version = "0.23.0" }`), not `=`. `scripts/check-semver.sh` fails if the requirement's major.minor differs from `[workspace.package] version`, even under `semver:skip`.
3. velo, velo-hub, and velo-hub-ext publish together, from one commit.
4. velo-hub re-exports it as `velo_hub::protocol`; downstream hub crates use that re-export.

velo-hub-ext carries `publish = false` and publishes with velo-hub, once velo-hub's publish gate clears.

Anything else under `lib/` or as a workspace member is a mistake — there used to be 9 sibling crates (`velo-messenger`, `velo-transports`, `velo-streaming`, …). They were collapsed into `lib/velo/src/` because independent versioning between them silently shipped broken releases. Do not reintroduce them.

## Documentation

The documentation is an mdBook in `docs/` (`docs/book.toml`, chapters in `docs/src/`, structure modelled on `../rhino/docs`). `.github/workflows/pages.yml` publishes it to https://ai-dynamo.github.io/velo/ on each push to `main`; the `Book` job in `ci.yml` builds it and checks links on every PR. Build it locally with `bash scripts/build-book.sh`.

Rules:

- **`agent-docs/` never merges to `main`.** It holds in-progress `.md` work (plans, measurements, session notes) on a work branch only. Before a PR merges, carry the lasting parts into the book and delete `agent-docs/` from the branch.
- **The book carries only the bare necessities**: how it works, why (with the rejected alternative), measured numbers with their setup, and negative results. No detailed plans, no phase or workstream labels ("Phase 3", "W2a", "a.5"), no PR numbers, no handoff notes. History belongs in git.
- **Write the book, READMEs, and comments with the `simple-english` skill.** Comments are terse but readable: they say why, or which failure the code avoids.
- **Hard-earned lessons go into tests.** A test's doc comment can be long, because it carries the knowledge forward; a comment alone enforces nothing.
- **Races and flaky tests go into `docs/src/development/coding-gotchas.md`**: the rule, the failure, how to test for it, and one test that shows it. Read it before you code, review, or test here.
- **Every merge to `main` updates the book**, and removes `agent-docs/` from the branch.

## Build & Test

```bash
# Build (all features, including zmq)
cargo build --all-features

# Run all tests (requires NATS server on localhost:4222 for nats tests, etcd on :2379 for etcd tests)
cargo test --all-features --all-targets

# Doctests (--all-targets leaves them out; ucx-rs's generated bindings carry C code in doc comments)
cargo test --all-features --doc -p velo -p velo-ext -p velo-hub -p velo-hub-ext

# Single integration test (test names are <module>_<filename>; e.g., tests/transports/tcp_integration.rs)
cargo test --features zmq --test transports_zmq

# Clippy (must pass with zero warnings)
cargo clippy --all-features --no-deps --all-targets -- -D warnings

# Formatting
cargo fmt --check

# Unused dependency check
cargo machete
```

## Versioning & publishing — read this before bumping

The bug class that motivated the workspace collapse: a 0.1.1 "patch" of an internal crate silently bumped its dep on another internal crate from 0.1 → 0.2. Cargo treated 0.1.1 as semver-compatible with 0.1.0 and pulled both versions into downstream lockfiles, producing two distinct copies of the messenger types and a flood of E0277/E0308 errors. The protections below are not optional — they are the structural fix.

### Hard rules

1. **Only `velo` and `velo-ext` are publishable** (plus `ucx-rs` and, once its publish gate clears, `velo-hub` and `velo-hub-ext` — the documented exceptions above). Any new crate added to the workspace must have `publish = false` in its `Cargo.toml` unless there is a deliberate, documented reason to publish it. Adding a third publishable crate reopens the bug class.
2. **`velo-ext` is `=`-pinned in `[workspace.dependencies]`.** The line is:
   ```toml
   velo-ext = { path = "lib/velo-ext", version = "=0.6.0" }
   ```
   The `=` is load-bearing. Caret (the cargo default) lets a future "compatible" patch silently re-resolve downstream lockfiles. Do not relax this to a caret requirement.
3. **When `velo-ext` moves past its latest published version, `velo` must carry a bump over its own latest published version too.** The `=` pin in `[workspace.dependencies]` must track `velo-ext`'s version; cargo fails to resolve the workspace otherwise.
4. **New methods on `velo-ext` traits MUST have default implementations.** Adding a bare method is a breaking change for every external impl — and a major bump while we are pre-1.0 means a coordinated `velo` release. If a method genuinely cannot have a default, that is a deliberate breaking change requiring a `velo-ext` minor bump.
5. **Removing a public item from `velo-ext` is breaking.** Major bump. Don't do it casually.
6. **Bump against the latest published version, not against `main`.** Only versions on crates.io take part in Cargo's resolution, and the bug class above is about published versions. So `main` must carry a sufficient bump over the latest *published* version for everything merged since that publish (pre-1.0: a breaking change needs one minor bump). Several breaking PRs between two publishes all ride on that one bump: if `main` is already at 0.18.0 and crates.io has 0.17.0, a breaking PR stays at 0.18.0. After a publish, the first breaking PR bumps again. Check crates.io before bumping. Because the check is cumulative, a breaking change that reached `main` without a bump fails the next PR that touches that crate.
7. **The `semver:` CI job is the gate.** `scripts/check-semver.sh` runs `cargo semver-checks check-release` for each crate the change touches, against a baseline from crates.io: the newest non-yanked, non-pre-release version in the change's own major.minor line, or, when that line has none, the newest one below the change (a crate never published is skipped; any other index failure fails the gate). So a `release/0.23` branch checks 0.23.x against 0.23.x after 0.24.0 is out. The gate fails if a breaking change is not covered by the version bump over the baseline, if the version is below the baseline, or if it has a pre-release suffix (build metadata such as ucx-rs's `+ucx.1.22.0` is ignored). A release branch cannot take a breaking change once its next minor is published. For a PR into a release branch, CI selects the changed crates against that branch. The `semver:skip` PR label exists for true emergencies; reach for it only with explicit reviewer agreement.

### What lives in `velo-ext` (and why it must stay small)

- Trait definitions: `Transport`, `PeerDiscovery`, `ServiceDiscovery`, `TransportObservability`
- Value/error types referenced by those traits: `WorkerId`, `InstanceId`, `PeerInfo`, `WorkerAddress`, `TransportKey`, `MessageType`, `TransportError`, `HealthCheckError`, `SendOutcome`, `SendAdmission`, `AdmissionError`, `AdmissionState`, `ShutdownState`, `Direction`, `TransportRejection`, `DrainExemption`, etc.
- Channel plumbing types used in trait signatures: `TransportAdapter`, `DataStreams`, `make_channels`, `AdmissionGate`

What does **not** live in `velo-ext`:

- The frame transport trait of the per-stream transports. It is crate-private in `velo` (`streaming::transport`): stream transports are in-tree only, and a new transport implements `Transport`, whose streams ride the mux
- Concrete impls (TCP/NATS/gRPC/etc. transports, etcd/filesystem/NATS discovery)
- `prometheus`, `tonic`, `axum`, or any heavyweight dep
- The `Messenger`, `Velo`, `AnchorManager`, `RendezvousManager` runtime types

The acceptance test for the boundary: `cargo tree -p velo-ext | grep -c prometheus` must be `0`. If it isn't, you smuggled a runtime concrete back into the trait crate.

## CI Requirements

- **Always use `--all-features`** for clippy, tests, and coverage. Without it, feature-gated code (zmq, grpc, nats-transport, nats-discovery, nats-queue, etcd, simulation) is silently skipped.
- **`cmake` is required** on CI runners — `zeromq-src` (bundled with the `zmq` crate) compiles libzmq from source and needs cmake.
- **rdma-core headers are required** for `--all-features`: the `ucx` feature builds the vendored UCX with InfiniBand support and hard-fails without `libibverbs-dev librdmacm-dev` (headers only — no RDMA hardware needed; the UCX tests run over `UCX_TLS=tcp`). UCX's own configure only *warns* and silently ships a TCP-only build, which is why `ucx-rs` refuses instead.
- **`mold` linker** is used on CI for test/coverage compilation — linking all features (including the bundled libzmq C library) can OOM the default `ld` linker on GitHub runners. Set via `RUSTFLAGS="-C linker=clang -C link-arg=-fuse-ld=mold"`.
- **`rustup component add rustfmt clippy`** — the toolchain pinned in `rust-toolchain.toml` does not ship these by default on CI runners.
- **`cargo-machete`** may false-positive on feature-gated deps. Use `[package.metadata.cargo-machete] ignored` in `lib/velo/Cargo.toml` when a dep is only used behind a feature gate (e.g., `prost` for the `grpc` feature).
- **Codecov** uses `fail_ci_if_error: false` since the token may not be available on external PR runs.
- **`cargo-semver-checks`** must pass per `scripts/check-semver.sh` — this is the structural protection against the bug class above.

## Feature flags

`velo`'s top-level features (after the workspace collapse):

- Messenger transports: `http`, `nats-transport`, `grpc`, `zmq`, `ucx` (Linux only; UCX Active Messages over RDMA/tcp/shm via the in-workspace `ucx-rs` crate), `quic` (quinn; TLS 1.3 with a pinned self-signed certificate)
- Services: `services` (default; distributed events, named work queues, and filesystem discovery)
- Discovery backends: `nats-discovery`, `etcd` (both enable `services`)
- Queue backends: `nats-queue`, `queue-messenger` (both enable `services`)
- Optional subsystems: `distributed-tracing`, `simulation`, `test-helpers`
- Default: `["http", "nats-transport", "grpc", "services"]`

`nats-transport`, `nats-discovery`, and `nats-queue` select separate code paths that share `async-nats`. They do not enable each other. The discovery and queue features enable `services`; the transport feature does not.

Core builds retain discovery traits, direct peer registration, metrics, ACK/NACK messages, all streaming APIs, and full rendezvous. The `ucx` feature keeps its messaging and RDMA APIs without `services`. A `Velo` opens a per-stream listener only when the builder calls `stream_config` or `stream_bind_addr`; otherwise the messenger mux is its only stream transport, and turning the mux off fails `build`. `VeloBuilder::mux_only()` makes the mux-only choice explicit. None of this is a compile-time feature. See `docs/src/guides/migrate-services.md`.

`VeloBuilder::task_runtime` chooses where velo runs its own tasks (transports, inbound loop, mux, batch lanes, the streams' heartbeats, watchdogs and deadline sweeps, and velo's own handlers); it is also a runtime choice, not a feature. The default, `TaskRuntime::Application`, runs them on the runtime that calls `build`. `TaskRuntime::Dedicated { threads: 1 }` runs them on a runtime velo owns, named `velo-rt`; the application's handlers stay on the application's runtime. Register velo's own handlers with `Messenger::register_system_handler` or `register_drain_exempt_handler`, never `register_streaming_handler`, or they stay on the application's runtime. A handler or a task there must never wait for the application: a `watch` write waits for every borrow, so the hub client's heartbeat handler makes its write from the application's runtime. A test that freezes or pauses "the instance's runtime" must say which one it means.

## Transport layer

All transports implement the `Transport` trait (`lib/velo-ext/src/transport.rs`, re-exported as `velo::Transport`). Key patterns:

- **Fire-and-forget sends** with `TransportErrorHandler` callbacks for failures
- **Four inbound streams**: message, response, event, shutdown — routed via `TransportAdapter` flume channels. `ShuttingDown` drain rejections carry the rejected *request's* header (request format, not response format), which is why they have their own stream
- **4-phase graceful shutdown**: Gate (drain flag) → Drain (wait for in-flight) → Teardown (cancel tokens) → Close (await `Transport::closed()`; QUIC waits there for unacknowledged data; TCP/UDS wait for their writers to write the frames queued at teardown, then for their accept loop to close its listening socket)
- **`ShutdownState`** is shared between transport and adapter — `is_draining()` is a best-effort observer for reporting only; admission of inbound `MessageType::Message` frames goes through `TransportAdapter::admit_message`, which acquires the in-flight guard *first* and then re-reads the drain flag, closing the check-then-enqueue race that a bare `is_draining()` gate reopens. While draining, it refuses the frame unless the `DrainExemption` installed with `ShutdownState::set_drain_exemption` lets its header through; the messenger installs one that passes the handlers registered through `Messenger::register_drain_exempt_handler`, which serve work already accepted
- **`WorkerAddress`** uses MessagePack-encoded maps of `TransportKey` → endpoint bytes
- **Observability** flows through `Transport::set_observability(Arc<dyn TransportObservability>)` — the runtime hands each transport a pre-bound metrics handle. In-tree transports store it in `OnceLock<Arc<dyn TransportObservability>>` and call trait methods on the hot path. External transport authors get the same handle and emit into the same `velo_transport_*` Prometheus series.

### Adding a new in-tree transport

1. Create `lib/velo/src/transports/<name>/` with `mod.rs`, `transport.rs`, optionally `listener.rs`
2. Implement the `Transport` trait (from `velo_ext`). Spawn on the `rt` handle `start` receives (or from a task already on it), never with `tokio::spawn` from a send path: under `TaskRuntime::Dedicated` that handle is velo's own runtime, and `tests/streaming/stall_rows.rs` checks that the transport reads while every application worker is held
3. Route every inbound `MessageType::Message` through `TransportAdapter::admit_message` — never pre-filter on `ShutdownState::is_draining()`. Where the transport has a return path to the sender, answer `AdmitOutcome::Draining` with a `MessageType::ShuttingDown` frame echoing the rejected request's header (`transport_shutdown_tests!` asserts that echo reaches the sender for TCP, UDS and QUIC); where it does not — gRPC's client-side read half — record the rejection and drop. On the `Admitted` arm, and only that arm, call `record_frame(Direction::Inbound, "message", ...)` on the observability handle — the messenger's inbound-queue-depth reading is `frames_total{inbound,message,accepted} - inbound_dequeued_total`, so an admitted frame with no matching `record_frame` call drives that derived depth negative. Record every other inbound message type as it is routed, too, the way `transports::ingress::route_frame` does for `Response`/`Ack`/`Event`/`ShuttingDown` — `bind_transport` pre-creates a child series per direction x message_type, so a family where only `message` ever moves reads as "no responses arrived", not "responses are uninstrumented", which is a worse failure to debug than a family that is dark throughout. A transport that reads `TcpFrameCodec` frames off a byte stream gets all of this from `transports::ingress::serve_frames`, the one loop TCP, UDS and QUIC run; give it the transport's `DrainReply`
4. Feature-gate via a new feature in `lib/velo/Cargo.toml` and a `#[cfg(feature = "<name>")] pub mod <name>;` line in `lib/velo/src/transports.rs`
5. Add a test factory in `lib/velo/tests/transports/common/mod.rs`, create `lib/velo/tests/transports/<name>_integration.rs` using the `transport_integration_tests!` macro, and add a matching `[[test]]` entry in `lib/velo/Cargo.toml`
6. Update `examples/examples/ping_pong.rs` with transport selection
7. If the transport adds public types referenced by the `Transport` trait or its surrounding contract, those types belong in `velo-ext`, not `velo` (and require a coordinated `velo-ext` version bump per the rules above)

### Adding an out-of-tree transport (external authors)

External authors depend only on `velo-ext` and implement `Transport` against it. They never depend on `velo`. Their crate looks like:

```toml
[dependencies]
velo-ext = "0.6"  # exact pin tracked by velo's workspace
```

## Code Style

- Rust edition 2024 with let-chains (`if let ... && let ...`) preferred over nested `if let`
- Clippy with `-D warnings` — zero warnings policy
- No `#[allow(clippy::too_many_arguments)]` on new code — use config structs instead
- Prefer `Bytes` / `BytesMut` for message data (zero-copy slicing via `split_to().freeze()`). When converting from owned `Vec<u8>`, use `Bytes::from(vec)` (O(1) ownership transfer) not `Bytes::copy_from_slice(&vec)` (O(n) memcpy).
- Use `DashMap` for lock-free concurrent state, `flume` for bounded channels
- Use `parking_lot::Mutex` and `parking_lot::RwLock` in new code, not the `std::sync` locks. A `parking_lot` lock has no poison state, so a lock call needs no `unwrap_or_else(PoisonError::into_inner)`. Do not convert an existing `std::sync` lock in a change that has a different concern.
- For ZMQ socket options that need non-Send thread isolation, use `OnceLock` for set-once values (lock-free reads) instead of `Mutex<Option<T>>` when the value never needs to be cleared.
- The review skills' 1000-line-file threshold applies to `src` files, not test modules (`tests.rs`, `#[cfg(test)] mod tests`, `tests/*.rs`). Splitting a test file to dodge it routinely costs more than it buys — a `tests/*.rs` split needs a matching `[[test]]` entry in `lib/velo/Cargo.toml` and can break a hard-coded `--test <name>` invocation elsewhere (CI, a rig script). Note the length in review, don't split on sight.
- Before a PR that changes code run per message, frame or record (the T1 and T2 paths in `.claude/skills/perf-review/references/hot-paths.md`), run the `perf-review` skill on the diff. A functional test cannot see a perf regression. `thermonuclear-review` runs the same regression pass as its performance dimension. A hard-earned perf lesson goes into a test that counts the cost (allocations, timer arms, tasks, writes), not into a comment.
- Write "performance-sensitive" and the affected path in the commit message and the PR description of such a change. If you can show that its effect is small, give the reason and do not measure it. Example: the change adds one atomic load per stream, and the path already takes a lock per stream. Otherwise measure it in isolation, as perf-review's `references/measure.md` says. Run a full end-to-end bench only when the change cannot be isolated, or when the isolated numbers do not agree with the expected result.
