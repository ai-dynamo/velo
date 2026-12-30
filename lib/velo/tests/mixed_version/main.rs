// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! This checkout against older versions of velo, in two processes.
//!
//! The other wire tests check one type at a time, some against bytes recorded
//! from velo 0.22.1. None of them runs a stream between two versions. These
//! tests put an older velo on one end, once as Dynamo's frontend and once as
//! its worker: 0.22 from `compat/peer`, and 0.23 from `compat/peer-0.23`. Two
//! processes, not one: each version links `ucx-rs`, and Cargo allows one such
//! package in a binary.
//!
//! The tests that need an older velo are ignored, because they need its
//! binary:
//!
//! ```text
//! cargo build --locked --manifest-path compat/peer/Cargo.toml
//! cargo build --locked --manifest-path compat/peer-0.23/Cargo.toml
//! VELO_COMPAT_PEER=$PWD/compat/peer/target/debug/velo-compat-peer \
//! VELO_COMPAT_PEER_0_23=$PWD/compat/peer-0.23/target/debug/velo-compat-peer-0-23 \
//!     cargo test -p velo --all-features --test mixed_version -- --include-ignored
//! ```

mod scenario;

/// Before velo 0.24 these were in `velo::streaming`.
mod moved {
    pub use velo::{StreamAnchor, StreamAnchorHandle, StreamError, StreamFrame, StreamSender};
}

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

/// An older velo to run against.
#[derive(Clone, Copy)]
struct Old {
    /// The environment variable that names its binary.
    binary: &'static str,
    /// The wire it speaks, as a `velo_wire_peers` label.
    wire: &'static str,
}

/// Velo 0.22 sends no marker.
const V0_22: Old = Old {
    binary: "VELO_COMPAT_PEER",
    wire: "none",
};

const V0_23: Old = Old {
    binary: "VELO_COMPAT_PEER_0_23",
    wire: "23",
};

/// Start `old` as `role`. It is killed if the test fails.
fn start(old: Old, role: &str, lane: Lane) -> (Child, ChildStdout, ChildStdin) {
    let peer = std::env::var_os(old.binary).unwrap_or_else(|| {
        panic!(
            "{} must name the older velo's binary; see this file's header",
            old.binary
        )
    });
    let mut child = Command::new(peer)
        .args([role, lane.name()])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .expect("starting the older velo");
    let output = child.stdout.take().unwrap();
    let input = child.stdin.take().unwrap();
    (child, output, input)
}

/// The other end really was `old`. Needs the node still up: a node that stops
/// counts its peers out.
fn assert_peer_is(old: Old, registry: &Registry) {
    let peers = |is_old| {
        total(registry, "velo_wire_peers", |_, wire| {
            (wire == old.wire) == is_old
        })
    };
    assert_eq!(peers(true), 1.0);
    assert_eq!(peers(false), 0.0);
}

async fn new_frontend_old_worker(old: Old, lane: Lane) {
    let (mut child, output, input) = start(old, "worker", lane);
    // `input` drops when the run ends, and the worker exits at end of file.
    let (node, registry) = limited(run_frontend(lane, output, input)).await.unwrap();
    assert_peer_is(old, &registry);
    limited(stop(node)).await;
    assert!(limited(child.wait()).await.unwrap().success());
}

async fn old_frontend_new_worker(old: Old, lane: Lane) {
    let (mut child, output, input) = start(old, "frontend", lane);
    let (node, registry) = limited(run_worker(lane, output, input)).await.unwrap();
    // The frontend prints the failed cases to stderr.
    let status = limited(child.wait()).await.unwrap();
    assert!(status.success(), "the older frontend failed: {status}");
    assert_peer_is(old, &registry);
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
#[ignore = "needs an older velo's binary; the Mixed versions CI job runs it"]
async fn tcp_new_frontend_0_22_worker() {
    new_frontend_old_worker(V0_22, Lane::Tcp).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs an older velo's binary; the Mixed versions CI job runs it"]
async fn tcp_new_frontend_0_23_worker() {
    new_frontend_old_worker(V0_23, Lane::Tcp).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs an older velo's binary; the Mixed versions CI job runs it"]
async fn tcp_0_22_frontend_new_worker() {
    old_frontend_new_worker(V0_22, Lane::Tcp).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs an older velo's binary; the Mixed versions CI job runs it"]
async fn tcp_0_23_frontend_new_worker() {
    old_frontend_new_worker(V0_23, Lane::Tcp).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tcp_default_new_frontend_new_worker() {
    new_frontend_new_worker(Lane::TcpDefault).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs an older velo's binary; the Mixed versions CI job runs it"]
async fn tcp_default_new_frontend_0_22_worker() {
    new_frontend_old_worker(V0_22, Lane::TcpDefault).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs an older velo's binary; the Mixed versions CI job runs it"]
async fn tcp_default_new_frontend_0_23_worker() {
    new_frontend_old_worker(V0_23, Lane::TcpDefault).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs an older velo's binary; the Mixed versions CI job runs it"]
async fn tcp_default_0_22_frontend_new_worker() {
    old_frontend_new_worker(V0_22, Lane::TcpDefault).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs an older velo's binary; the Mixed versions CI job runs it"]
async fn tcp_default_0_23_frontend_new_worker() {
    old_frontend_new_worker(V0_23, Lane::TcpDefault).await;
}

#[cfg(all(target_os = "linux", feature = "ucx"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ucx_new_frontend_new_worker() {
    new_frontend_new_worker(Lane::Ucx).await;
}

#[cfg(all(target_os = "linux", feature = "ucx"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs an older velo's binary; the Mixed versions CI job runs it"]
async fn ucx_new_frontend_0_22_worker() {
    new_frontend_old_worker(V0_22, Lane::Ucx).await;
}

#[cfg(all(target_os = "linux", feature = "ucx"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs an older velo's binary; the Mixed versions CI job runs it"]
async fn ucx_new_frontend_0_23_worker() {
    new_frontend_old_worker(V0_23, Lane::Ucx).await;
}

#[cfg(all(target_os = "linux", feature = "ucx"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs an older velo's binary; the Mixed versions CI job runs it"]
async fn ucx_0_22_frontend_new_worker() {
    old_frontend_new_worker(V0_22, Lane::Ucx).await;
}

#[cfg(all(target_os = "linux", feature = "ucx"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs an older velo's binary; the Mixed versions CI job runs it"]
async fn ucx_0_23_frontend_new_worker() {
    old_frontend_new_worker(V0_23, Lane::Ucx).await;
}
