// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Dropping a [`DataAnchor`] drops the owner's reference: once, from any
//! thread, with no runtime.
//!
//! An owner that held its handle in a struct used to reach into the store
//! from that struct's `Drop`. A repeat of that sequence took a second
//! reference, which could be a reader's. The anchor value is the owner's
//! reference, so the owner can drop it only once.

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use velo_ext::InstanceId;

use super::RendezvousManager;
use super::anchor::DataAnchor;
use super::protocol::ReadOutcome;
use super::store::holds::{AttachTerms, DoneRequest, new_hold_id};
use super::store::{DataStore, SlotBody};

const PAYLOAD: &[u8] = b"payload";

fn local() -> RendezvousManager {
    RendezvousManager::new(InstanceId::new_v4())
}

fn attach_terms() -> AttachTerms {
    AttachTerms {
        id: new_hold_id(),
        timeout: Duration::from_secs(10),
        chunk_size: 4096,
        rdma: false,
    }
}

fn read_done() -> DoneRequest {
    DoneRequest {
        outcome: ReadOutcome::Read,
        drop_ref: None,
        source_quiet: true,
    }
}

#[test]
fn with_no_reader_dropping_the_anchor_frees_it_at_once() {
    let manager = local();
    let anchor = manager.data_anchor(Bytes::from_static(PAYLOAD));
    let id = anchor.handle().id();

    drop(anchor);

    assert!(
        !manager.data_store().holds_anchor(id),
        "nothing reads the anchor, so the drop frees it"
    );
}

#[test]
fn an_anchor_with_a_reader_survives_its_drop_until_the_read_ends() {
    let manager = local();
    let anchor = manager.data_anchor(Bytes::from_static(PAYLOAD));
    let handle = anchor.handle();
    let store = manager.data_store();
    let attach = attach_terms();
    store.attach(&handle, attach).unwrap();

    drop(anchor);
    assert!(
        store.holds_anchor(handle.id()),
        "the reader's attach keeps the anchor"
    );

    store.done(&handle, attach.id, read_done()).unwrap();
    assert!(
        !store.holds_anchor(handle.id()),
        "the last reader's done frees the anchor the owner let go"
    );
}

/// The owner's drop and the last reader's done can run at once on two
/// threads, and one of them must free the anchor. Each call changes its
/// hold and then frees under the shard's write lock, so the call that runs
/// second sees no hold. See "Decide from a state in the same step that
/// changes it" in `docs/src/development/coding-gotchas.md`.
#[test]
fn the_owner_drop_and_the_last_done_together_free_the_anchor() {
    use std::sync::Barrier;

    for _ in 0..2_000 {
        let store = Arc::new(DataStore::new());
        let handle = store.insert_anchor(SlotBody::InMemory(Bytes::from_static(PAYLOAD)));
        let attach = attach_terms();
        store.attach(&handle, attach).unwrap();
        let anchor = DataAnchor::new(handle, Arc::clone(&store));
        let start = Arc::new(Barrier::new(2));
        let owner = {
            let start = Arc::clone(&start);
            std::thread::spawn(move || {
                start.wait();
                drop(anchor);
            })
        };
        start.wait();
        store.done(&handle, attach.id, read_done()).unwrap();
        owner.join().unwrap();
        assert!(
            !store.holds_anchor(handle.id()),
            "neither side freed the anchor"
        );
    }
}

/// An owner keeps its anchor in a struct. That struct's `Drop` may run on a
/// thread with no tokio runtime, so dropping the anchor must not need one.
#[test]
fn dropping_the_anchor_works_outside_any_runtime() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let velo = runtime.block_on(tcp_node());
    let anchor = velo.data_anchor(Bytes::from_static(PAYLOAD));
    let id = anchor.handle().id();

    std::thread::spawn(move || {
        assert!(
            tokio::runtime::Handle::try_current().is_err(),
            "the drop must run outside any runtime"
        );
        drop(anchor);
    })
    .join()
    .unwrap();

    let freed = !velo.inner.rendezvous_manager.data_store().holds_anchor(id);
    runtime.block_on(velo.shutdown(crate::ShutdownPolicy::Timeout(Duration::from_secs(2))));
    assert!(freed, "the anchor's drop outside a runtime left it staged");
}

async fn tcp_node() -> crate::Velo {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    crate::Velo::builder()
        .add_transport(Arc::new(
            crate::transports::tcp::TcpTransportBuilder::new()
                .from_listener(listener)
                .unwrap()
                .build()
                .unwrap(),
        ))
        .build()
        .await
        .unwrap()
}
