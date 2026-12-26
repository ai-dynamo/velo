// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! A reader with a dedicated task runtime whose application runtime does not
//! run at all. That is a hold of every worker with no end, so nothing here
//! depends on how long a hold lasts.

use super::*;
use crate::{Context, Handler, ShutdownPolicy, TaskRuntime};

/// The reader is built on `application`, which only
/// [`on_application`](Self::on_application) runs. The owner and the test
/// itself use `test`.
struct Stopped {
    test: tokio::runtime::Runtime,
    application: tokio::runtime::Runtime,
    pair: Pair,
}

impl Stopped {
    fn new() -> Self {
        let test = tokio::runtime::Runtime::new().unwrap();
        let application = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let owner = test.block_on(tcp_node());
        let reader = application.block_on(async {
            crate::Velo::builder()
                .add_transport(tcp_transport())
                .task_runtime(TaskRuntime::dedicated())
                .build()
                .await
                .unwrap()
        });
        Self {
            test,
            application,
            pair: Pair::connect(owner, reader),
        }
    }

    /// Run the application for `call`, and no longer.
    fn on_application<R>(&self, call: impl Future<Output = R>) -> R {
        self.application.block_on(call)
    }
}

/// velo fetches a staged message with no help from the application. A handler
/// that needs none either answers it, and both drains end: the owner's waits
/// until the reader is done with the message.
#[test]
fn a_staged_message_is_fetched() {
    let stopped = Stopped::new();
    let Pair { owner, reader } = &stopped.pair;
    reader
        .register_handler(
            Handler::unary_handler("length", |ctx: Context| {
                Ok(Some(Bytes::from(ctx.payload.len().to_string())))
            })
            .build()
            .on_task_runtime(),
        )
        .unwrap();
    let payload = pattern(crate::rendezvous::transparent::DEFAULT_THRESHOLD * 3);
    let length = payload.len().to_string();

    stopped.test.block_on(async {
        let answer = owner
            .unary("length")
            .unwrap()
            .raw_payload(payload)
            .instance(reader.instance_id())
            .timeout(T)
            .send()
            .await
            .expect("the fetch waited for the application's runtime");
        assert_eq!(answer, length.as_bytes());
        let attaches = stopped.pair.store().attach_requests();
        assert_eq!(attaches, 1, "the message was not staged");
        for node in [owner, reader] {
            // The message's reference ends by itself after `T`.
            tokio::time::timeout(T / 2, node.shutdown(ShutdownPolicy::WaitForever))
                .await
                .expect("the drain waited for the application's runtime");
        }
    });
}

/// velo renews the attach of a read that the application started.
#[test]
fn an_attach_is_renewed() {
    let stopped = Stopped::new();
    let (ids, _renewals) = stopped.on_application(stopped.pair.renewed_attaches(1));
    stopped.pair.renew_registered();
    let store = stopped.pair.store();
    let renewed = stopped
        .test
        .block_on(wait_until(T, || store.renewals() == [ids.len()]));
    assert!(renewed, "the renewal waited for the application's runtime");
}

/// velo tells the owner that a take gave its reference up.
#[test]
fn a_reference_that_a_take_gave_up_is_dropped() {
    let stopped = Stopped::new();
    let pair = &stopped.pair;
    let handle = pair.stage(pattern(16));
    let refs = pair.hand_off(handle, 1);
    assert_eq!(pair.store().ref_count(handle.id()), 1);
    pair.reader
        .inner
        .rendezvous_manager
        .drop_ref_detached(handle, refs[0], None);
    let dropped = stopped
        .test
        .block_on(wait_until(T, || pair.store().ref_count(handle.id()) == 0));
    assert!(dropped, "the drop waited for the application's runtime");
}
