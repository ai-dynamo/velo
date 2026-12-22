// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! The hub's probe of a registrant on `TaskRuntime::Dedicated`: the answer
//! must not wait for the application.

mod common;

use std::sync::mpsc;
use std::time::Duration;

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
    node: Velo,
}

impl Fixture {
    fn start() -> (Self, HubClient) {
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
        let fixture = Self {
            application,
            hub_side,
            hub,
            node,
        };
        (fixture, client)
    }

    /// Hold every application worker until the returned senders drop. A test
    /// that fails drops them as it unwinds, so its runtime can still end.
    #[must_use]
    fn hold_workers(&self) -> Vec<mpsc::Sender<()>> {
        let (started, starts) = mpsc::channel();
        let holds: Vec<_> = (0..WORKERS)
            .map(|_| {
                let (hold, released) = mpsc::channel();
                let started = started.clone();
                self.application.spawn(async move {
                    let _ = started.send(());
                    let _ = released.recv();
                });
                hold
            })
            .collect();
        for _ in 0..WORKERS {
            starts.recv_timeout(PATIENCE).expect("a holder started");
        }
        holds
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
        self.application.block_on(
            self.node
                .shutdown(velo_hub::velo::ShutdownPolicy::Timeout(PATIENCE)),
        );
        self.hub_side
            .block_on(self.hub.shutdown())
            .expect("stop hub");
    }
}

#[test]
fn a_probe_is_answered_while_every_application_worker_is_held() {
    let (fixture, client) = Fixture::start();
    let held = fixture.hold_workers();
    let answers: Vec<_> = (1..=3).map(|seq| fixture.probe(seq, None)).collect();
    let last = client.last_hub_heartbeat().map(|(seq, _)| seq);
    drop(held);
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
    let (fixture, client) = Fixture::start();
    let watch = client.recovered();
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

/// The write to `recovered()` waits for an application worker. Dropping the
/// client meanwhile still ends the watch, as it does with no write waiting.
#[test]
fn a_waiting_recovery_write_does_not_keep_a_dropped_clients_watch_open() {
    let (fixture, client) = Fixture::start();
    let watch = client.recovered();
    let held = fixture.hold_workers();
    let restarted = fixture.probe(1, Some(HubId::new()));
    let open = watch.has_changed();
    drop(client);
    let ended = watch.has_changed();
    drop(held);
    fixture.stop();

    assert!(restarted.is_some(), "the probe waited for the application");
    assert!(
        matches!(open, Ok(false)),
        "control: the write was not waiting: {open:?}"
    );
    assert!(ended.is_err(), "the watch outlived its client: {ended:?}");
}

/// A hub that restarted sends its id with every probe. The write to
/// `recovered()` can wait long for an application worker, so the probes that
/// follow must not each leave one more waiting.
#[test]
fn repeated_restart_probes_leave_one_recovery_write_waiting() {
    let (fixture, client) = Fixture::start();
    let mut watch = client.recovered();
    let held = fixture.hold_workers();
    let restarted = HubId::new();
    let tasks = || fixture.application.metrics().num_alive_tasks();
    let first = fixture.probe(1, Some(restarted));
    let after_one = tasks();
    let later: Vec<_> = (2..=5)
        .map(|seq| fixture.probe(seq, Some(restarted)))
        .collect();
    let after_five = tasks();
    drop(held);
    let raised = fixture.application.block_on(async {
        tokio::time::timeout(PATIENCE, watch.wait_for(|restarted| *restarted))
            .await
            .is_ok_and(|seen| seen.is_ok())
    });
    fixture.stop();

    assert!(first.is_some() && later.iter().all(Option::is_some));
    assert_eq!(after_five, after_one, "each probe left a task waiting");
    assert!(raised, "the flag was never raised");
}

/// A registration clears the flag, and the next restart raises it again.
#[test]
fn a_second_restart_raises_recovered_again() {
    let (fixture, client) = Fixture::start();
    let raised = || {
        let mut watch = client.recovered();
        fixture.application.block_on(async {
            tokio::time::timeout(PATIENCE, watch.wait_for(|restarted| *restarted))
                .await
                .is_ok_and(|seen| seen.is_ok())
        })
    };
    let first = fixture.probe(1, Some(HubId::new())).is_some() && raised();
    fixture
        .application
        .block_on(client.register(&fixture.node, Extensions::new()))
        .expect("register again");
    let cleared = !*client.recovered().borrow();
    let second = fixture.probe(2, Some(HubId::new())).is_some() && raised();
    fixture.stop();

    assert_eq!(
        [first, cleared, second],
        [true; 3],
        "[raised, cleared, raised again]"
    );
}
