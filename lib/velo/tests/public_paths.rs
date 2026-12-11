// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! The public paths that velo's known consumers name.
//!
//! Each item in velo has one public path. When an item is hidden, or its path
//! moves, `cargo semver-checks` reports a breaking change, and a minor bump
//! covers it. Nothing reports a path that a consumer needs and that a later
//! change hid by mistake. This file names each path a consumer uses, so such
//! a change fails here first. The consumers: dynamo (`velo::streaming` and the
//! root stream types), dynamo-gdl (`velo::StreamOpenTicket` and its fields,
//! `Velo::staging_threshold`, and `parse_endpoints` in its hub), rhino and
//! kvbm (`velo::discovery`), and deepseek-ultrafast (the RDMA staging
//! surface). The 0.23.0 section of the migration guide lists the paths each
//! consumer moves to.
//!
//! The test only has to compile; its body checks a few values so it is not
//! empty.

#![allow(unused_imports)]

// dynamo: the stream types its response plane names.
use velo::streaming::{
    AnchorConfig, AutoFlush, ByteItemBuilder, FlushPolicy, MESSENGER_MUX_KEY, MuxConfig,
    ReservationConfig, TCP_STREAM_KEY,
};
use velo::{
    AttachError, SendError, StreamAnchor, StreamAnchorHandle, StreamController, StreamError,
    StreamFrame, StreamOpenTicket, StreamSender,
};

// rhino and kvbm: discovery.
use velo::discovery::{PeerDiscovery, ServiceDiscovery, ServiceEvent};

// deepseek-ultrafast: rendezvous and the RDMA staging surface.
#[cfg(all(target_os = "linux", feature = "ucx"))]
use velo::rendezvous::rdma::{PinnedBuf, RdmaConfig, RdmaPoolConfig, RdmaRendezvousConfig};
use velo::{AnchorBuf, DataAnchor, OwnedHandle};
use velo::{DataHandle, Get, ReadError, Take, TakeError};
#[cfg(all(target_os = "linux", feature = "ucx"))]
use velo::{PinnedWriter, WriteIntoError};

// Metrics, at its one path.
use velo::observability::VeloMetrics;

// dynamo-gdl's hub: the interface helper it parses advertised endpoints with.
use velo::transports::utils::interfaces::parse_endpoints;

/// `StreamOpenTicket` keeps its public fields: a consumer carries the ticket
/// in its own envelope and reads them.
fn ticket_fields(ticket: &StreamOpenTicket) -> (u64, u64, u32, u32, u16) {
    let _key = &ticket.streaming_transport_key;
    (
        ticket.heartbeat_interval_ms,
        ticket.routing_session_id,
        ticket.initial_credit,
        ticket.slot_byte_budget,
        ticket.lane,
    )
}

/// The `Velo` methods that replaced reaching through the removed managers.
fn velo_methods(velo: &velo::Velo) -> (usize, usize) {
    (velo.staging_threshold(), velo.active_anchor_count())
}

/// The reads that replaced the lease calls in 0.23.0, and the errors a
/// caller matches.
fn reader_methods(velo: &velo::Velo, handle: DataHandle, owned: OwnedHandle) -> (Get, Take) {
    let second = std::time::Duration::from_secs(1);
    let get = velo.get(handle).timeout(second).max_len(4).transport("tcp");
    let take = velo.take(owned).timeout(second).max_len(4);
    drop(velo.ref_handle(handle, second));
    (get, take)
}

fn read_errors(error: &ReadError, take: TakeError) -> (bool, Option<OwnedHandle>) {
    (matches!(error, ReadError::NotFound { .. }), take.owned)
}

#[cfg(all(target_os = "linux", feature = "ucx"))]
fn write_into_error(error: WriteIntoError) -> (ReadError, Option<PinnedWriter>) {
    (error.error, error.writer)
}

/// Staging in the RDMA arena, which replaced the caller's own regions in
/// 0.23.0. The arena's size is the one pool field left besides the budget.
fn owner_methods(
    velo: &velo::Velo,
    builder: velo::VeloBuilder,
) -> (DataAnchor, AnchorBuf, velo::VeloBuilder) {
    let second = std::time::Duration::from_secs(1);
    let anchor = velo.data_anchor(bytes::Bytes::new());
    let owned: OwnedHandle = anchor.hand_off(second);
    drop(velo.renew(&owned, second));
    let _ = OwnedHandle::from_wire(&owned.into_wire());
    let builder = builder
        .rendezvous_attach_timeout(second)
        .rendezvous_receipt_window(second)
        .rendezvous_handoff_timeout(second);
    (anchor, velo.data_anchor_buf(4), builder)
}

#[cfg(all(target_os = "linux", feature = "ucx"))]
fn arena_staging(builder: velo::VeloBuilder, bytes: u64) -> (velo::VeloBuilder, RdmaPoolConfig) {
    let pool = RdmaPoolConfig {
        arena_bytes: bytes,
        registered_bytes_budget: bytes,
    };
    (builder.rdma_arena_bytes(bytes), pool)
}

/// The public paths table lists only the rendezvous types that still
/// exist. Four of its rows named types that 0.23.0 removed, as paths that
/// stay.
#[test]
fn the_public_paths_table_only_keeps_surviving_rendezvous_types() {
    let book = include_str!("../../../docs/src/guides/migrate-public-paths.md");
    let table = book
        .split("### Rendezvous, transports and metrics")
        .nth(1)
        .unwrap();
    let table = table.split("## ").next().unwrap();
    assert!(table.contains("DataHandle") && table.contains("PinnedWriter"));
    let removed = [
        "DataMetadata",
        "RegisterOptions",
        "RendezvousWrite",
        "RdmaDestination",
    ];
    let mut advertised = Vec::new();
    for row in table.lines() {
        let mut cells = row.split('|').skip(1);
        let items = cells.next().unwrap_or("");
        if cells.next().map(str::trim) == Some("`velo::X`") {
            advertised.extend(removed.iter().copied().filter(|name| items.contains(name)));
        }
    }
    assert!(
        advertised.is_empty(),
        "removed exports listed as current: {advertised:?}"
    );
}

#[test]
fn consumer_paths_resolve() {
    let _ = ticket_fields as fn(&StreamOpenTicket) -> _;
    let _ = velo_methods as fn(&velo::Velo) -> _;
    let _ = reader_methods as fn(&velo::Velo, DataHandle, OwnedHandle) -> _;
    let _ = read_errors as fn(&ReadError, TakeError) -> _;
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    let _ = write_into_error as fn(WriteIntoError) -> _;
    let _ = owner_methods as fn(&velo::Velo, velo::VeloBuilder) -> _;
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    let _ = arena_staging as fn(velo::VeloBuilder, u64) -> _;

    let handle: Result<DataHandle, velo::ParseHandleError> = "7".parse();
    assert!(matches!(handle, Err(velo::ParseHandleError::Legacy(_))));
    assert_ne!(MESSENGER_MUX_KEY, TCP_STREAM_KEY);
    let _ = AnchorConfig::default();
    let _ = MuxConfig::default();
}
