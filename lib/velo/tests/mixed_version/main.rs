// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! This checkout against a released velo, in two processes.
//!
//! The other wire tests check one type at a time, some against bytes recorded
//! from velo 0.22.1. None of them runs a stream between two versions. These
//! tests put the released velo that `compat/peer` pins on one end, once as
//! Dynamo's frontend and once as its worker. Two processes, not one: both versions link
//! `ucx-rs`, and Cargo allows one such package in a binary.
//!
//! The tests that need the released velo are ignored, because they need its
//! binary:
//!
//! ```text
//! cargo build --locked --manifest-path compat/peer/Cargo.toml
//! VELO_COMPAT_PEER=$PWD/compat/peer/target/debug/velo-compat-peer \
//!     cargo test -p velo --all-features --test mixed_version -- --include-ignored
//! ```

mod scenario;

use std::future::Future;
use std::process::Stdio;
use std::time::Duration;

use prometheus::Registry;
use scenario::{Lane, run_frontend, run_worker, stop, total};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};

/// Limit on one run. Most of a run is the idle case, about four seconds.
const LIMIT: Duration = Duration::from_secs(180);

async fn limited<T>(run: impl Future<Output = T>) -> T {
    tokio::time::timeout(LIMIT, run)
        .await
        .expect("the run is stuck")
}

/// Start the released velo as `role`. It is killed if the test fails.
fn released(role: &str, lane: Lane) -> (Child, ChildStdout, ChildStdin) {
    let peer = std::env::var_os("VELO_COMPAT_PEER")
        .expect("VELO_COMPAT_PEER must name the compat/peer binary; see this file's header");
    let mut child = Command::new(peer)
        .args([role, lane.name()])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .expect("starting the released velo");
    let output = child.stdout.take().unwrap();
    let input = child.stdin.take().unwrap();
    (child, output, input)
}

/// The wire that the released velo in `compat/peer` speaks, as a
/// `velo_wire_peers` label. Velo 0.22 sends no marker.
const PEER_WIRE: &str = "none";

/// The other end really was the released velo. Needs the node still up: a node
/// that stops counts its peers out.
fn assert_peer_is_old(registry: &Registry) {
    let peers = |keep: fn(&str) -> bool| total(registry, "velo_wire_peers", |_, wire| keep(wire));
    assert_eq!(peers(|wire| wire == PEER_WIRE), 1.0);
    assert_eq!(peers(|wire| wire != PEER_WIRE), 0.0);
}

async fn new_frontend_old_worker(lane: Lane) {
    let (mut child, output, input) = released("worker", lane);
    // `input` drops when the run ends, and the worker exits at end of file.
    let (node, registry) = limited(run_frontend(lane, output, input)).await.unwrap();
    assert_peer_is_old(&registry);
    limited(stop(node)).await;
    assert!(limited(child.wait()).await.unwrap().success());
}

async fn old_frontend_new_worker(lane: Lane) {
    let (mut child, output, input) = released("frontend", lane);
    let (node, registry) = limited(run_worker(lane, output, input)).await.unwrap();
    // The frontend prints the failed cases to stderr.
    let status = limited(child.wait()).await.unwrap();
    assert!(status.success(), "the released frontend failed: {status}");
    assert_peer_is_old(&registry);
    limited(stop(node)).await;
}

/// The control: a failure here is in the scenario or in this checkout alone.
async fn new_frontend_new_worker(lane: Lane) {
    let (to_worker, from_frontend) = tokio::io::duplex(1 << 16);
    let (to_frontend, from_worker) = tokio::io::duplex(1 << 16);
    let (frontend, worker) = limited(async {
        tokio::join!(
            run_frontend(lane, from_worker, to_worker),
            run_worker(lane, from_frontend, to_frontend),
        )
    })
    .await;
    let (frontend, _) = frontend.unwrap();
    let (worker, _) = worker.unwrap();
    limited(async { tokio::join!(stop(frontend), stop(worker)) }).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tcp_new_frontend_new_worker() {
    new_frontend_new_worker(Lane::Tcp).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs the compat/peer binary; the Mixed versions CI job runs it"]
async fn tcp_new_frontend_old_worker() {
    new_frontend_old_worker(Lane::Tcp).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs the compat/peer binary; the Mixed versions CI job runs it"]
async fn tcp_old_frontend_new_worker() {
    old_frontend_new_worker(Lane::Tcp).await;
}

#[cfg(all(target_os = "linux", feature = "ucx"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ucx_new_frontend_new_worker() {
    new_frontend_new_worker(Lane::Ucx).await;
}

#[cfg(all(target_os = "linux", feature = "ucx"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs the compat/peer binary; the Mixed versions CI job runs it"]
async fn ucx_new_frontend_old_worker() {
    new_frontend_old_worker(Lane::Ucx).await;
}

#[cfg(all(target_os = "linux", feature = "ucx"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs the compat/peer binary; the Mixed versions CI job runs it"]
async fn ucx_old_frontend_new_worker() {
    old_frontend_new_worker(Lane::Ucx).await;
}
