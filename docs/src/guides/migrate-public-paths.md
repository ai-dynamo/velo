<!--
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0
-->

# Move to the public paths of 0.23.0

velo 0.23.0 and velo-ext 0.6.0 make three breaking changes to the public API:

- Each public item has one path. A program that names an item at a path that is gone must use the path in the map below.
- `FrameTransport` is no longer public. Stream transports are in-tree only.
- The wire messages and the internals of the anchor and rendezvous managers are no longer public. `Velo::anchor_manager()` and `Velo::rendezvous_manager()` are removed.

Two other 0.23.0 changes have their own guides: the `Messenger` front door is removed (see [Move off the Messenger front door](migrate-messenger-front-door.md)), and a `Velo` opens no per-stream listener by default (see [Services and stream transports](migrate-services.md#0230-the-per-stream-listener-is-opt-in)). velo-hub's extension changes are in [Move a hub extension to 0.23.0](migrate-hub-extensions.md).

## The path map

Where an item had several paths, the path that consumers use stays. The others are removed. A path marked "(new)" did not exist in 0.22.1: the item had only the paths in the last column.

### Streams

| Item | Path that stays | Paths removed |
|---|---|---|
| `StreamAnchor`, `StreamAnchorHandle`, `StreamController`, `StreamSender`, `StreamFrame`, `StreamError`, `AttachError`, `SendError` | `velo::X` | `velo::streaming::X`, and `velo::streaming::{anchor, frame, handle, sender}::X` |
| `StreamOpenTicket` | `velo::StreamOpenTicket` | `velo::streaming::control::StreamOpenTicket` |
| `AnchorConfig`, `AnchorReservation`, `ReservationConfig`, `ByteItemBuilder`, `ByteItemFrame`, `AnchorKind`, `Retired`, `Retirement` | `velo::streaming::X` | `velo::streaming::{anchor, frame, handle, sender}::X` |
| `MpscAnchorConfig`, `MpscFrame`, `MpscStreamAnchor`, `MpscStreamController`, `MpscStreamSender`, `SenderId` | `velo::streaming::X` | `velo::streaming::mpsc::X` and its submodules |
| `TCP_STREAM_KEY`, `GRPC_STREAM_KEY` | `velo::streaming::X` (new) | `velo::streaming::{tcp_transport, grpc_transport}::X` |
| `MAX_ITEM_BYTES` | `velo::streaming::MAX_ITEM_BYTES` | `velo::streaming::transport::MAX_ITEM_BYTES` |

`AutoFlush`, `FlushPolicy`, `MuxConfig` and `MESSENGER_MUX_KEY` keep `velo::streaming::X`, their one path.

### Messaging, events and discovery

| Item | Path that stays | Paths removed |
|---|---|---|
| `Handler`, `Context`, `TypedContext`, the handler builders, the send builders and their results, `RequestTimeout`, `OrderedConfig`, `OrderingKey`, `OverflowPolicy`, `UnifiedResponse` | `velo::X` | `velo::messenger::X` |
| `VeloEvents` | `velo::VeloEvents` | `velo::messenger::VeloEvents`, `velo::messenger::events::VeloEvents` |
| `Event`, `EventAwaiter`, `EventBackend`, `EventHandle`, `EventManager`, `EventPoison`, `EventStatus` | `velo::X` | `velo::events::X` |
| `DistributedEventFactory` | `velo::events::DistributedEventFactory` | `velo::events::factory::DistributedEventFactory` |
| `PeerDiscovery` | `velo::discovery::PeerDiscovery` | `velo::PeerDiscovery`, `velo::messenger::PeerDiscovery`, `velo::messenger::discovery::PeerDiscovery` |
| `FilesystemPeerDiscovery` and the other filesystem discovery types | `velo::discovery::X` | `velo::discovery::{filesystem, filesystem_service}::X` |

`Messenger` keeps `velo::Messenger`; `velo::messenger::Messenger` is removed. `MessageId` keeps `velo::messenger::MessageId`, the one item left in `velo::messenger`. `MessengerBuilder` is removed in 0.23.0; the [Messenger front door guide](migrate-messenger-front-door.md) covers it.

### Rendezvous, transports and metrics

| Item | Path that stays | Paths removed |
|---|---|---|
| `DataHandle` | `velo::X` | `velo::rendezvous::X`, `velo::rendezvous::handle::X` |
| `PinnedWriter` | `velo::X` | `velo::rendezvous::write::X` |
| `PinnedBuf`, `RdmaConfig`, `RdmaError`, `RdmaPoolConfig`, `RdmaRendezvousConfig` | `velo::rendezvous::rdma::X` | `velo::X` |
| `VeloMetrics` | `velo::observability::VeloMetrics` | `velo::VeloMetrics` |
| `Transport`, `ShutdownPolicy`, `AdmissionState` | `velo::X` | `velo::transports::X` |
| `InterfaceEndpoint`, `InterfaceFilter`, `parse_endpoints` and the other interface helpers | `velo::transports::utils::interfaces::X` | `velo::transports::X`, `velo::transports::utils::X` |
| The queue types (`NextOptions`, `WorkQueueBackend`, `WorkQueueError`, ...) | `velo::queue::X` | `velo::queue::{backend, error, options, receiver, sender}::X` |
| `ReceiverFuture`, `SenderFuture` | `velo::queue::X` (new) | `velo::queue::backend::X` |
| The simulation types | `velo::simulation::X` | `velo::simulation::{discovery, fabric, network, transport}::X` |
| `Transfer` | `velo::simulation::Transfer` (new) | `velo::simulation::fabric::Transfer` |

`velo::ext` is the velo-ext crate itself. A velo-ext item keeps its path under it, beside the one velo path in the map.

`DataMetadata`, `RegisterOptions`, `RendezvousWrite` and `RdmaDestination` are gone, with no path. See [Move to the rendezvous holds of 0.23.0](migrate-rendezvous-holds.md).

### No longer public

| Item | Use instead |
|---|---|
| `AnchorManager`, `AnchorManagerBuilder`, `Velo::anchor_manager()` | The anchor methods on `Velo`. See [Move off the manager accessors](migrate-manager-accessors.md). |
| `RendezvousManager`, `Velo::rendezvous_manager()`, `rendezvous::store::DataStore` | The rendezvous methods on `Velo`, such as `data_anchor`, `get` and `take`. See [Move to the rendezvous holds of 0.23.0](migrate-rendezvous-holds.md). |
| `rendezvous::transparent::DEFAULT_THRESHOLD` | `Velo::staging_threshold()` |
| `StageMode` | Nothing. Nothing public took or returned `StageMode`. |
| `TcpFrameTransport`, `GrpcFrameTransport` | `StreamConfig` with `VeloBuilder::stream_config`, or `VeloBuilder::stream_bind_addr`. Nothing public took either type. |
| `RendezvousStager`, `RendezvousResolver` | Nothing. `Velo::builder` installs large payload support. |
| The control-plane wire messages: `AnchorAttachRequest`, `AnchorAttachResponse`, the detach, finalize and cancel requests, `StreamCancelHandle`, `StreamCancelRequest`, the MPSC attach, detach and cancel messages, and the `rendezvous::protocol` requests | Nothing. velo's own tests reach a few of them through `velo::test_helpers`, behind the `test-helpers` feature. That module is not a supported API. |
| `rendezvous::{handlers, consumer}`, `rendezvous::store::{DEFAULT_CHUNK_SIZE, LeaseOutcome}`, `rendezvous::protocol::{AcquireResponse, RdmaOffer, RvHandleWire, RV_LEASE_HEADER_KEY}`, `streaming::control::{SenderRegistry, SenderEntry, SenderClosed, create_stream_cancel_handler, DETECTION_MULTIPLIER}` | Nothing. |
| `velo::streaming::FrameTransport`, `velo::ext::FrameTransport`, `velo_ext::streaming` | See below. |

## FrameTransport

velo-ext 0.6.0 has no `streaming` module. A stream rides the messenger mux, so a new transport implements the messenger `Transport` and its streams get the mux. See [Write an out-of-tree transport](out-of-tree-transport.md).

The per-stream transports stay. `StreamConfig`, `TcpConfig`, `GrpcConfig`, and `VeloBuilder::{stream_config, stream_bind_addr}` keep their signatures. The transport types, `TcpFrameTransport` and `GrpcFrameTransport`, are no longer public.

## What each consumer moves

The moves below come from the consumer trees as of 0.22.1. They cover the paths in the map. The [manager accessors guide](migrate-manager-accessors.md) covers the calls through `anchor_manager()` and `rendezvous_manager()`.

| Consumer | Moves |
|---|---|
| dynamo | `lib/runtime/src/pipeline/network/velo_response.rs`: `velo::streaming::{StreamAnchor, StreamAnchorHandle, StreamController, StreamError, StreamFrame, StreamSender}` to `velo::X`; `velo::streaming::control::StreamOpenTicket` to `velo::StreamOpenTicket`; `velo::VeloMetrics` to `velo::observability::VeloMetrics`. `AnchorConfig`, `AutoFlush`, `ByteItemBuilder`, `FlushPolicy`, `MuxConfig` and `MESSENGER_MUX_KEY` stay in `velo::streaming`. |
| dynamo-gdl | `crates/gdl-runtime/tests/{paceguard.rs, remote/setup.rs}`: `velo::streaming::control::StreamOpenTicket` to `velo::StreamOpenTicket`. `src/dist/fabric/renewal.rs`: `velo::streaming::StreamAnchorHandle` to `velo::StreamAnchorHandle`. `src/dist/fabric.rs`: `velo::PeerDiscovery` to `velo::discovery::PeerDiscovery`, `velo::VeloMetrics` to `velo::observability::VeloMetrics`, and `rendezvous::transparent::DEFAULT_THRESHOLD` to `Velo::staging_threshold()`. `tests/common/mod.rs`: `velo::VeloMetrics` to `velo::observability::VeloMetrics`. `crates/gdl-hub/src/pool/instances.rs`: `velo_hub::velo::transports::utils::parse_endpoints` to `velo_hub::velo::transports::utils::interfaces::parse_endpoints`. |
| dynamo-http-endpoints | Nothing in the map. Its `velo_hub::velo` paths stay. |
| kvbm | Nothing in the map. It keeps `velo::discovery::PeerDiscovery` and the root stream types. It implements only `PeerDiscovery` from velo-ext, which 0.6.0 does not change. |
| rhino | `crates/rhino-bootstrap/tests/velo_world.rs`: `velo::streaming::{StreamAnchorHandle, StreamFrame}` to `velo::X`. It keeps `velo::discovery::PeerDiscovery`. |
| deepseek-ultrafast | `crates/kv-transfer/src/rdma.rs`: `velo::rendezvous::store::DataStore` is gone. The owner holds its payload in a `DataAnchor` and drops it to release the payload. A test that built a handle from a store must stage its bytes with `Velo::data_anchor` and use `anchor.handle()`, because 0.23.0 removes `DataHandle::pack`. See [Move to the rendezvous handle of 0.23.0](migrate-rendezvous-handle.md) and [Move to the rendezvous holds of 0.23.0](migrate-rendezvous-holds.md). The RDMA types keep `velo::rendezvous::rdma::X`, and `PinnedWriter` keeps `velo::PinnedWriter`. 0.23.0 removes `RendezvousWrite` and `RdmaDestination`. 0.23.0 removes the caller regions (`RegionGuard`, `register_data_in_region`): see [Move to the fixed RDMA arena of 0.23.0](migrate-rdma-arena.md). |
