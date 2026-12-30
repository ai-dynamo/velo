# Workspace crates

The workspace has two runtime crates, two hub crates, and one FFI crate.

| Path | Crate | Published | Contents |
|---|---|---|---|
| `lib/velo` | `velo` | yes | The runtime. All transports, discovery backends, streaming, the messenger, queues, rendezvous, and metrics are modules here. |
| `lib/velo-ext` | `velo-ext` | yes | The trait surface for out-of-tree plugins, and the value types these traits use |
| `lib/velo-hub` | `velo-hub` | not yet; versions with the workspace | A hub: peer discovery for a velo application, plus hosted extensions. See [The hub](../concepts/hub.md). |
| `lib/velo-hub-ext` | `velo-hub-ext` | not yet; versions with the workspace | The wire protocol of the hub, on `velo-ext` alone. `velo-hub` re-exports it as `velo_hub::protocol`. For programs that speak the protocol without the velo runtime. |
| `crates/ucx-rs` | `ucx-rs` | yes, versioned alone | Rust bindings and a vendored static build of UCX, for the `ucx` feature |
| `examples` | `velo-examples` | no | Examples. Not a workspace member. |
| `compat/peer` | `velo-compat-peer` | no | Velo 0.22.1 as a program, for the mixed-version test. Not a workspace member. |
| `compat/peer-0.23` | `velo-compat-peer-0-23` | no | The same program on velo 0.23. Not a workspace member. |

## Why only two crates

There used to be nine crates: `velo-messenger`, `velo-transports`, `velo-streaming`, and more. Each had its own version. A 0.1.1 patch of one crate changed its dependency on another internal crate from 0.1 to 0.2. Cargo took 0.1.1 as compatible with 0.1.0, so downstream lockfiles got two copies of the messenger types. The result was a flood of E0277 and E0308 errors in downstream builds.

The fix was structural. All runtime code moved into `lib/velo/src/`. Do not add a new crate under `lib/`.

`ucx-rs` is one exception. It is a leaf FFI crate. It exports no types that `velo` or `velo-ext` share, so it cannot cause two copies of a shared type. It must be on crates.io before a `velo` release with the `ucx` feature can ship.

`velo-hub` and `velo-hub-ext` are the other exceptions. They do share types with `velo` and with each other, so they take the workspace version and require velo and each other with a caret on that version. See [Versioning](versioning.md#velo-hub). A separate trait crate for hub extensions was rejected: an extension gets a `Velo` and returns axum routes, so that crate would still depend on velo and axum, and it would be one more crate that can cause two copies of a type.

`compat/peer` and `compat/peer-0.23` stay outside the workspace because each depends on an older `velo`. As members, they would put several versions of `velo` in one lockfile, and each would link `ucx-rs`, which Cargo refuses. See [Against an older velo](testing.md#against-an-older-velo).

## What goes in `velo-ext`

- The traits: `Transport`, `PeerDiscovery`, `ServiceDiscovery`, `TransportObservability`.
- The types in their signatures: `WorkerId`, `InstanceId`, `PeerInfo`, `WorkerAddress`, `TransportKey`, `MessageType`, `TransportError`, `SendOutcome`, `ShutdownState`, `Direction`, and similar.
- The channel types in their signatures: `TransportAdapter`, `DataStreams`, `make_channels`, `AdmissionGate`.

These stay out of `velo-ext`:

- Concrete transports and discovery backends.
- `prometheus`, `tonic`, `axum`, and other heavy dependencies.
- The runtime types: `Messenger`, `Velo`, and the crate-private anchor and rendezvous managers.
- The frame transport trait of the per-stream transports. It is crate-private in `velo`. Stream transports are in-tree only: a new transport implements `Transport`, and its streams ride the mux.

The test for the boundary: `cargo tree -p velo-ext | grep -c prometheus` must print `0`.

## Module map of `velo`

| Module | Contents |
|---|---|
| `velo::messenger` | Active messages, handlers, dispatch, distributed events |
| `velo::events` | The generational event system |
| `velo::streaming` | Anchors, senders, frame transports, and the mux |
| `velo::rendezvous` | Large-payload staging and the RDMA GET path |
| `velo::transports` | TCP, UDS, QUIC, NATS, gRPC, ZMQ, UCX, and the shared ingress and writer code |
| `velo::discovery` | Filesystem, NATS, and etcd backends |
| `velo::queue` | Work queues |
| `velo::observability` | `VeloMetrics` and the Prometheus families |
| `velo::simulation` | The discrete-event simulation transport |
