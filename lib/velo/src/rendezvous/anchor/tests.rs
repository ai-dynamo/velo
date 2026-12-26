// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! The owner's API: anchors, anchor buffers, and the references handed off
//! from them.

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use velo_ext::InstanceId;

use super::*;
use crate::rendezvous::RendezvousManager;
use crate::rendezvous::handle::ParseHandleError;
use crate::rendezvous::store::{DataStore, StageMode};

/// Generous ceiling for anything that should resolve promptly.
const T: Duration = Duration::from_secs(10);

/// Bytes that differ from one offset to the next.
fn pattern(len: usize) -> Bytes {
    Bytes::from((0..len).map(|i| (i % 251) as u8).collect::<Vec<u8>>())
}

fn local() -> RendezvousManager {
    RendezvousManager::new(InstanceId::new_v4())
}

fn store(manager: &RendezvousManager) -> Arc<DataStore> {
    Arc::clone(manager.data_store())
}

/// The bytes the store keeps for `handle`, while a reference is live.
fn staged(store: &DataStore, handle: &DataHandle) -> (Bytes, StageMode) {
    let view = store.view_anchor(handle).expect("a live anchor");
    let body = view.body.to_bytes().expect("readable bytes");
    (body, view.body.stage_mode())
}

#[test]
fn an_anchor_keeps_the_bytes_it_was_given() {
    let manager = local();
    let data = pattern(1000);
    let anchor = manager.data_anchor(data.clone());
    let handle = anchor.handle();
    assert_eq!(handle.len(), 1000);
    assert_eq!(anchor.len(), 1000);
    assert_eq!(handle.owner(), manager.data_store().owner());
    let (bytes, mode) = staged(manager.data_store(), &handle);
    assert_eq!(bytes, data);
    assert_eq!(mode, StageMode::InMemory, "no arena, so on the heap");
}

/// The owner's reference ends when its `DataAnchor` drops, on any thread
/// and with no runtime.
#[test]
fn dropping_the_anchor_frees_it_when_nothing_else_holds_it() {
    let manager = local();
    let store = store(&manager);
    let anchor = manager.data_anchor(pattern(64));
    let id = anchor.handle().id();
    assert!(store.holds_anchor(id));

    std::thread::spawn(move || drop(anchor))
        .join()
        .expect("drop on a plain thread");

    assert!(!store.holds_anchor(id), "nothing else held it");
}

/// A handed-off reference keeps the anchor after its `DataAnchor` drops,
/// and ends at its deadline, before the sweep runs too.
#[test]
fn a_hand_off_outlives_its_anchor_until_its_deadline() {
    let manager = local();
    let store = store(&manager);
    let anchor = manager.data_anchor(pattern(64));
    let handle = anchor.handle();
    let owned = anchor.hand_off(Duration::from_secs(5));
    assert_eq!(owned.handle(), handle);
    drop(anchor);

    assert!(store.holds_anchor(handle.id()), "the hand-off keeps it");
    assert!(
        store.view_anchor(&handle).is_ok(),
        "a live reference admits a read"
    );

    store.clock().advance(Duration::from_secs(6));
    assert!(
        store.view_anchor(&handle).is_err(),
        "an ended reference admits nothing, before the sweep"
    );
    store.sweep_holds(store.clock().now());
    assert!(!store.holds_anchor(handle.id()), "the sweep frees it");
    assert_eq!(owned.handle(), handle);
}

/// Each hand-off is a reference of its own: dropping one leaves the other.
#[test]
fn each_hand_off_is_its_own_reference() {
    let manager = local();
    let store = store(&manager);
    let anchor = manager.data_anchor(pattern(64));
    let id = anchor.handle().id();
    let first = anchor.hand_off(T);
    let second = anchor.hand_off(T);
    assert_ne!(first.ref_id(), second.ref_id());
    drop(anchor);

    store
        .drop_ref(&first.handle(), first.ref_id())
        .expect("this instance's handle");
    assert!(store.holds_anchor(id), "the second reference keeps it");
    assert!(store.holds_ref(id, second.ref_id()));

    store
        .drop_ref(&second.handle(), second.ref_id())
        .expect("this instance's handle");
    assert!(!store.holds_anchor(id));
}

/// A buffer with no arena is on the heap, starts zeroed, and keeps what
/// was written when it is sealed.
#[test]
fn an_anchor_buffer_with_no_arena_is_sealed_with_its_bytes() {
    let manager = local();
    let data = pattern(4096);
    let mut buf = manager.data_anchor_buf(data.len());
    assert_eq!(buf.len(), data.len());
    assert!(buf.iter().all(|&b| b == 0), "a new buffer is zeroed");
    buf.copy_from_slice(&data);
    let anchor = buf.seal();

    assert_eq!(anchor.len(), data.len() as u64);
    let (bytes, mode) = staged(manager.data_store(), &anchor.handle());
    assert_eq!(bytes, data);
    assert_eq!(mode, StageMode::InMemory);
}

#[test]
fn an_empty_anchor_is_on_the_heap() {
    let manager = local();
    let anchor = manager.data_anchor(Bytes::new());
    assert!(anchor.handle().is_empty());
    let sealed = manager.data_anchor_buf(0).seal();
    assert!(sealed.handle().is_empty());
}

#[test]
fn the_wire_form_round_trips() {
    let manager = local();
    let anchor = manager.data_anchor(pattern(64));
    let owned = anchor.hand_off(T);
    let (handle, ref_id) = (owned.handle(), owned.ref_id());

    let wire = owned.into_wire();
    assert!(
        wire.starts_with(|c: char| c.is_ascii_alphabetic()),
        "a velo 0.22 receiver must not read it as a number: {wire}"
    );
    let back = OwnedHandle::from_wire(&wire).expect("its own form");
    assert_eq!((back.handle(), back.ref_id()), (handle, ref_id));
}

/// A handed-off reference and a handle each refuse the other's text, so a
/// handle cannot be passed off as a reference, and an all-digit token is a
/// velo 0.22 handle.
#[test]
fn the_wire_form_refuses_every_other_form() {
    let manager = local();
    let anchor = manager.data_anchor(pattern(64));
    let handle = anchor.handle();
    let wire = anchor.hand_off(T).into_wire();

    assert!(wire.parse::<u128>().is_err(), "the 0.22 decoder refuses it");
    assert!(matches!(
        wire.parse::<DataHandle>(),
        Err(ParseHandleError::Malformed(_))
    ));
    assert!(matches!(
        OwnedHandle::from_wire(&handle.to_string()),
        Err(ParseHandleError::Malformed(_))
    ));
    assert!(matches!(
        OwnedHandle::from_wire("12345"),
        Err(ParseHandleError::Legacy(_))
    ));

    let (prefix, rest) = wire.split_once('.').expect("dotted");
    let ref_hex = rest.rsplit('.').next().expect("a reference id");
    let malformed = [
        String::new(),
        format!("{prefix}."),
        format!("x{}", &wire[1..]),
        format!("{wire}.0"),
        wire.replacen(ref_hex, &ref_hex[1..], 1),
        wire.replacen(&format!(".{}.", handle.len()), ".+64.", 1),
        wire.to_uppercase(),
    ];
    for text in malformed {
        assert!(
            matches!(
                OwnedHandle::from_wire(&text),
                Err(ParseHandleError::Malformed(_))
            ),
            "{text:?} must be refused"
        );
    }
}

/// A local renewal moves a live reference's deadline, and an ended one is
/// refused, before the sweep runs too.
#[tokio::test]
async fn a_renewal_moves_a_live_reference_and_refuses_an_ended_one() {
    let manager = local();
    let store = store(&manager);
    let anchor = manager.data_anchor(pattern(64));
    let owned = anchor.hand_off(Duration::from_secs(5));
    drop(anchor);

    store.clock().advance(Duration::from_secs(4));
    manager
        .renew(&owned, Duration::from_secs(5))
        .await
        .expect("a live reference");
    store.clock().advance(Duration::from_secs(4));
    assert!(
        store.view_anchor(&owned.handle()).is_ok(),
        "renewed past its first deadline"
    );

    store.clock().advance(Duration::from_secs(2));
    let refused = manager.renew(&owned, Duration::from_secs(5)).await;
    assert!(refused.is_err(), "an ended reference is not renewed");
    assert!(store.view_anchor(&owned.handle()).is_err());
}

/// The builder's hold options reach the store, and an attach timeout
/// under a second is raised to one.
#[tokio::test]
async fn the_builder_sets_the_hold_timeouts_and_floors_the_attach() {
    let velo = crate::Velo::builder()
        .add_transport(tcp_transport())
        .rendezvous_attach_timeout(Duration::from_millis(1))
        .rendezvous_receipt_window(Duration::from_secs(7))
        .rendezvous_handoff_timeout(Duration::from_secs(9))
        .build()
        .await
        .expect("build velo");
    let store = velo.inner.rendezvous_manager.data_store();
    assert_eq!(store.attach_timeout(), Duration::from_secs(1));
    assert_eq!(store.receipt_window(), Duration::from_secs(7));
    assert_eq!(store.handoff_timeout(), Duration::from_secs(9));
}

/// The defaults the owner set: an attach lives 30 s without a renewal or a
/// pull, a receipt 30 s, and a staged message's reference 60 s.
#[tokio::test]
async fn the_hold_timeouts_default_to_the_plan() {
    let velo = crate::Velo::builder()
        .add_transport(tcp_transport())
        .build()
        .await
        .expect("build velo");
    let store = velo.inner.rendezvous_manager.data_store();
    assert_eq!(store.attach_timeout(), Duration::from_secs(30));
    assert_eq!(store.receipt_window(), Duration::from_secs(30));
    assert_eq!(store.handoff_timeout(), Duration::from_secs(60));
}

/// A TCP transport on a free port.
fn tcp_transport() -> Arc<crate::transports::tcp::TcpTransport> {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    Arc::new(
        crate::transports::tcp::TcpTransportBuilder::new()
            .from_listener(listener)
            .unwrap()
            .build()
            .unwrap(),
    )
}

async fn tcp_node() -> crate::Velo {
    crate::Velo::builder()
        .add_transport(tcp_transport())
        .build()
        .await
        .expect("build velo")
}

/// A reference handed off as text and renewed by another instance: the
/// renewal reaches the owner over the transport, and an ended reference is
/// refused there too.
#[tokio::test(flavor = "multi_thread")]
async fn a_remote_renewal_moves_the_owners_deadline() {
    let owner = tcp_node().await;
    let reader = tcp_node().await;
    reader.register_peer(owner.peer_info()).unwrap();
    owner.register_peer(reader.peer_info()).unwrap();

    let anchor = owner.data_anchor(pattern(64));
    let wire = anchor.hand_off(Duration::from_secs(5)).into_wire();
    drop(anchor);
    let owned = OwnedHandle::from_wire(&wire).expect("its own form");
    let store = owner.inner.rendezvous_manager.data_store();

    store.clock().advance(Duration::from_secs(4));
    tokio::time::timeout(T, reader.renew(&owned, Duration::from_secs(5)))
        .await
        .expect("an answer")
        .expect("a live reference");
    store.clock().advance(Duration::from_secs(4));
    assert!(store.view_anchor(&owned.handle()).is_ok());

    store.clock().advance(Duration::from_secs(2));
    let refused = tokio::time::timeout(T, reader.renew(&owned, Duration::from_secs(5)))
        .await
        .expect("an answer");
    assert!(refused.is_err(), "an ended reference is not renewed");
}

#[cfg(all(target_os = "linux", feature = "ucx"))]
mod over_ucx {
    use super::*;

    use prometheus::Registry;

    use crate::observability::VeloMetrics;
    use crate::observability::test_helpers::MetricSnapshot;
    use crate::rendezvous::rdma::{PinnedBuf, RdmaError};
    use crate::transports::ucx::UcxTransportBuilder;

    /// The arena: room for one buffer of this size and nothing more.
    const CUT: usize = 1 << 20;

    /// With bounce buffers off: a reserve would grow the mapping past a
    /// huge page, and the rounding would give the anchors more than `CUT`.
    async fn node() -> (crate::Velo, Registry) {
        let registry = Registry::new();
        let metrics = Arc::new(VeloMetrics::register(&registry).expect("register metrics"));
        let transport = Arc::new(
            UcxTransportBuilder::new()
                .tls("tcp")
                .allow_software_rma(true)
                .build()
                .expect("build ucx transport"),
        );
        let velo = crate::Velo::builder()
            .add_ucx_transport(transport)
            .rdma_arena_bytes(CUT as u64)
            .rdma_bounce_buffers(0)
            .metrics(metrics)
            .build()
            .await
            .expect("build velo");
        (velo, registry)
    }

    fn alloc(velo: &crate::Velo, len: usize) -> Result<PinnedBuf, RdmaError> {
        let store = velo.inner.rendezvous_manager.data_store();
        store
            .rdma()
            .expect("an rdma context")
            .registry
            .alloc_pinned(len)
    }

    /// Stagings the owner recorded for `reason`.
    fn paths(registry: &Registry, reason: &str) -> f64 {
        MetricSnapshot::from_registry(registry)
            .counter_sum("velo_rendezvous_rdma_path_total", &[("reason", reason)])
    }

    async fn shutdown(velo: crate::Velo) {
        velo.shutdown(crate::ShutdownPolicy::Timeout(T)).await;
    }

    /// An anchor in the arena holds its range, and dropping it gives the
    /// range back at once.
    #[tokio::test(flavor = "multi_thread")]
    async fn dropping_an_arena_anchor_gives_its_range_back_at_once() {
        let (velo, _registry) = node().await;
        let anchor = velo.data_anchor(pattern(CUT));
        let (bytes, mode) = staged(velo.inner.rendezvous_manager.data_store(), &anchor.handle());
        assert_eq!(mode, StageMode::Pinned);
        assert_eq!(bytes, pattern(CUT));
        assert!(
            matches!(alloc(&velo, CUT), Err(RdmaError::ArenaFull { .. })),
            "the anchor holds the arena's room"
        );

        std::thread::spawn(move || drop(anchor))
            .join()
            .expect("drop on a plain thread");

        alloc(&velo, CUT).expect("the range is free again");
        shutdown(velo).await;
    }

    /// A full arena stages an anchor on the heap, not as an error, and the
    /// owner counts why.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_full_arena_stages_an_anchor_on_the_heap_and_counts_it() {
        let (velo, registry) = node().await;
        let _full = alloc(&velo, CUT).expect("fill the arena");

        let anchor = velo.data_anchor(pattern(512 * 1024));
        let (bytes, mode) = staged(velo.inner.rendezvous_manager.data_store(), &anchor.handle());
        assert_eq!(mode, StageMode::InMemory);
        assert_eq!(bytes, pattern(512 * 1024));
        assert_eq!(paths(&registry, "pool_exhausted"), 1.0);
        drop(anchor);
        shutdown(velo).await;
    }

    /// The caller sets every byte of an anchor buffer. An arena buffer can
    /// hold what an earlier buffer wrote, so no API or book passage may
    /// promise a zeroed one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn anchor_buffer_docs_leave_initialization_to_the_caller() {
        let (velo, _registry) = node().await;
        let mut buf = velo.data_anchor_buf(CUT);
        buf.copy_from_slice(&pattern(CUT));
        let anchor = buf.seal();
        let (bytes, mode) = staged(velo.inner.rendezvous_manager.data_store(), &anchor.handle());
        assert_eq!(mode, StageMode::Pinned);
        assert_eq!(bytes, pattern(CUT));
        drop(anchor);
        shutdown(velo).await;

        let api = include_str!("../../lib.rs");
        let anchor_type = include_str!("../anchor.rs");
        let book = include_str!("../../../../../docs/src/concepts/rendezvous.md");
        let claims = [
            (
                "Velo::data_anchor_buf",
                api.contains("A zeroed buffer of `len` bytes"),
            ),
            ("AnchorBuf", anchor_type.contains("It starts zeroed.")),
            (
                "book API table",
                book.contains("A zeroed buffer to write the payload into"),
            ),
            (
                "book owner API",
                book.contains("gives a zeroed buffer to write into"),
            ),
        ];
        let promises: Vec<_> = claims
            .into_iter()
            .filter_map(|(location, promised)| promised.then_some(location))
            .collect();
        assert!(
            promises.is_empty(),
            "caller initialization is required in {promises:?}"
        );
    }

    /// An anchor buffer is cut from the arena, and sealing it stages those
    /// same bytes with no copy: the arena stays full until the anchor drops.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_anchor_buffer_is_cut_from_the_arena_and_sealed_in_place() {
        let (velo, _registry) = node().await;
        let mut buf = velo.data_anchor_buf(CUT);
        assert!(
            matches!(alloc(&velo, CUT), Err(RdmaError::ArenaFull { .. })),
            "the buffer holds the arena's room"
        );
        buf.copy_from_slice(&pattern(CUT));
        let anchor = buf.seal();

        let (bytes, mode) = staged(velo.inner.rendezvous_manager.data_store(), &anchor.handle());
        assert_eq!(mode, StageMode::Pinned);
        assert_eq!(bytes, pattern(CUT));
        assert!(
            matches!(alloc(&velo, CUT), Err(RdmaError::ArenaFull { .. })),
            "sealing moved the buffer, and took no second range"
        );
        drop(anchor);
        alloc(&velo, CUT).expect("the range is free again");
        shutdown(velo).await;
    }

    /// With the arena full, an anchor buffer is on the heap, and the owner
    /// counts why.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_full_arena_gives_an_anchor_buffer_on_the_heap() {
        let (velo, registry) = node().await;
        let _full = alloc(&velo, CUT).expect("fill the arena");

        let mut buf = velo.data_anchor_buf(4096);
        buf.copy_from_slice(&pattern(4096));
        let anchor = buf.seal();
        let (bytes, mode) = staged(velo.inner.rendezvous_manager.data_store(), &anchor.handle());
        assert_eq!(mode, StageMode::InMemory);
        assert_eq!(bytes, pattern(4096));
        assert_eq!(paths(&registry, "pool_exhausted"), 1.0);
        drop(anchor);
        shutdown(velo).await;
    }
}
