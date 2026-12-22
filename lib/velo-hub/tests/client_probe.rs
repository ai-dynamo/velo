// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! The hub's probe of a registrant on `TaskRuntime::Dedicated`: the answer
//! must not wait for the application.

mod common;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant};

use common::*;
use tokio::runtime::Runtime;
use velo_hub::Hub;
use velo_hub::client::{Extensions, HubClient};
use velo_hub::protocol::{HEARTBEAT_HANDLER, HeartbeatAck, HeartbeatRequest, HubId};
use velo_hub::velo::{TaskRuntime, Velo};

const PATIENCE: Duration = Duration::from_secs(5);
const WORKERS: usize = 2;

fn runtime() -> Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(WORKERS)
        .enable_all()
        .build()
        .expect("runtime")
}

/// A hub on its own runtime, and a registrant that the application's runtime
/// built. The test's thread is on neither.
struct Fixture {
    application: Runtime,
    hub_side: Runtime,
    hub: Hub,
    client: HubClient,
    node: Velo,
}

impl Fixture {
    fn start() -> Self {
        let hub_side = runtime();
        let application = runtime();
        let hub = hub_side.block_on(async {
            let mut config = config();
            // The test sends the probes.
            config.server.heartbeat_interval = Duration::from_secs(600);
            Hub::builder(config)
                .velo(velo_builder())
                .serve()
                .await
                .expect("start hub")
        });
        let client = HubClient::builder()
            .host("127.0.0.1")
            .public_port(hub.public_addr().port())
            .control_port(hub.control_addr().port())
            .build()
            .expect("client");
        let node = application.block_on(async {
            let node = velo_builder()
                .task_runtime(TaskRuntime::dedicated())
                .build()
                .await
                .expect("node");
            client
                .register(&node, Extensions::new())
                .await
                .expect("register");
            node
        });
        Self {
            application,
            hub_side,
            hub,
            client,
            node,
        }
    }

    /// One probe over velo, as the hub sends it. `None` when no answer comes
    /// within [`PATIENCE`].
    fn probe(&self, seq: u64, hub_id: Option<HubId>) -> Option<HeartbeatAck> {
        let hub = self.hub.velo().expect("the hub has velo");
        self.hub_side.block_on(async {
            let call = hub
                .typed_unary::<HeartbeatAck>(HEARTBEAT_HANDLER)
                .expect("handler name")
                .payload(HeartbeatRequest { seq, hub_id })
                .expect("payload")
                .instance(self.node.instance_id())
                .send();
            tokio::time::timeout(PATIENCE, call)
                .await
                .ok()
                .map(|answer| answer.expect("probe"))
        })
    }

    fn stop(self) {
        self.application.block_on(async {
            self.client.unregister().await.expect("unregister");
            self.node
                .shutdown(velo_hub::velo::ShutdownPolicy::Timeout(PATIENCE))
                .await;
        });
        self.hub_side
            .block_on(self.hub.shutdown())
            .expect("stop hub");
    }
}

#[test]
fn a_probe_is_answered_while_every_application_worker_is_held() {
    let fixture = Fixture::start();
    let held = Arc::new(AtomicUsize::new(0));
    let release = Arc::new(Barrier::new(WORKERS + 1));
    for _ in 0..WORKERS {
        let (held, release) = (Arc::clone(&held), Arc::clone(&release));
        fixture.application.spawn(async move {
            held.fetch_add(1, Ordering::SeqCst);
            release.wait();
        });
    }
    let deadline = Instant::now() + PATIENCE;
    while held.load(Ordering::SeqCst) < WORKERS {
        assert!(Instant::now() < deadline, "the holders never started");
        std::thread::sleep(Duration::from_millis(1));
    }

    let answers: Vec<_> = (1..=3).map(|seq| fixture.probe(seq, None)).collect();
    let last = fixture.client.last_hub_heartbeat().map(|(seq, _)| seq);
    // Before the asserts: a failure must not leave the workers held.
    release.wait();
    fixture.stop();

    for (seq, answer) in (1..).zip(answers) {
        let answer = answer.expect("the probe waited for the application");
        assert_eq!((answer.seq, answer.ok), (seq, true));
    }
    assert_eq!(last, Some(3));
}

/// A probe from another hub id raises `recovered()`, and that write waits for
/// every borrow of the watch. An application that keeps one must not hold
/// velo's thread.
#[test]
fn a_kept_borrow_of_recovered_does_not_hold_velos_thread() {
    let fixture = Fixture::start();
    let watch = fixture.client.recovered();
    let borrow = watch.borrow();
    assert!(!*borrow, "control: the hub did not restart");

    let restarted = fixture.probe(1, Some(HubId::new()));
    let next = fixture.probe(2, None);
    drop(borrow);
    let mut watch = watch.clone();
    let raised = fixture.application.block_on(async {
        tokio::time::timeout(PATIENCE, watch.wait_for(|restarted| *restarted))
            .await
            .is_ok_and(|seen| seen.is_ok())
    });
    fixture.stop();

    assert!(restarted.is_some(), "the probe waited for the borrow");
    assert!(next.is_some(), "the next probe waited for the borrow");
    assert!(raised, "the flag was never raised");
}
