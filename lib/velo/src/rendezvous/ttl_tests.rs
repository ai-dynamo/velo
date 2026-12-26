// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! The deadline of a reference handed off on an owner whose handlers are
//! registered after the data. The manager is built by hand, so these are
//! unit tests.

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;

use crate::rendezvous::RendezvousManager;

fn new_transport() -> Arc<crate::transports::tcp::TcpTransport> {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    Arc::new(
        crate::transports::tcp::TcpTransportBuilder::new()
            .from_listener(listener)
            .unwrap()
            .build()
            .unwrap(),
    )
}

/// Stage an anchor on a `RendezvousManager` built by hand, from outside any
/// runtime, before or after its handlers are registered. Hand off one
/// reference with a short deadline and drop the anchor, so the reference
/// alone holds the bytes. Report whether its deadline frees them. The
/// manager's handlers replace the ones the `Velo` registered.
fn reference_expires_after_handler_registration(stage_before_handlers: bool) -> bool {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let velo = runtime
        .block_on(
            crate::Velo::builder()
                .add_transport(new_transport())
                .mux_only()
                .build(),
        )
        .unwrap();
    let messenger = Arc::clone(velo.messenger());
    let manager = Arc::new(RendezvousManager::new(messenger.instance_id()));
    assert!(tokio::runtime::Handle::try_current().is_err());
    let stage = || {
        let anchor = manager.data_anchor(Bytes::from_static(b"expires"));
        // Dropping the reference sends nothing: only its deadline ends it.
        let handle = anchor.hand_off(Duration::from_millis(20)).handle();
        drop(anchor);
        handle
    };
    let handle = if stage_before_handlers {
        let handle = stage();
        manager.register_handlers(Arc::clone(&messenger)).unwrap();
        handle
    } else {
        manager.register_handlers(Arc::clone(&messenger)).unwrap();
        stage()
    };
    runtime.block_on(async {
        tokio::time::timeout(Duration::from_secs(1), async {
            while manager.data_store().holds_anchor(handle.id()) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .is_ok()
    })
}

/// Binding the owner's runtime must sweep a reference handed off before its
/// handlers.
#[test]
#[ignore = "F4: binding a runtime leaves a reference handed off before the handlers without a sweep"]
fn binding_the_owner_runtime_sweeps_data_staged_before_its_handlers() {
    assert!(
        reference_expires_after_handler_registration(true),
        "the reference stayed staged after the owner's runtime was bound"
    );
}

#[test]
fn a_standalone_owner_expires_data_staged_after_its_handlers() {
    assert!(reference_expires_after_handler_registration(false));
}
