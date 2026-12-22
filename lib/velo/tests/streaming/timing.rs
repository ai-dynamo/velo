// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Fake-time integration tests using tokio::time::pause() + advance().
//! TEST-09: Inactivity timeout fires after configured duration.
//! TEST-10: Heartbeat task operates under fake time; sender drop terminates stream.
//!
//! IMPORTANT: Both tests use #[tokio::test] (current_thread, the default).
//! DO NOT use #[tokio::test(flavor = "multi_thread")] — fake time is unreliable
//! in multi-thread runtimes. For the same reason velo's tasks run on the test's
//! runtime: a dedicated one has a clock of its own, which nothing here moves.

mod common;

use futures::StreamExt;
use std::sync::Arc;
use std::time::Duration;
use velo::{StreamError, TaskRuntime};

/// One node whose tasks read the test's clock.
async fn node() -> Arc<velo::Velo> {
    let node = velo::Velo::builder()
        .task_runtime(TaskRuntime::Application)
        .add_transport(common::loopback_tcp())
        .build()
        .await
        .expect("build velo");
    Arc::new(node)
}

// TEST-09: Inactivity timeout
// Anchor configured with 1s timeout; no sender attaches; stream yields None after ~1s.
#[tokio::test] // current_thread — required for fake time
async fn test_09_inactivity_timeout() {
    // Build the node on real time: its startup does socket work.
    let mgr = node().await;
    tokio::time::pause();

    let start = tokio::time::Instant::now();
    let mut anchor = mgr.create_anchor::<u32>();
    // Configure inactivity timeout of 1 second.
    anchor.set_timeout(Some(Duration::from_secs(1)));

    tokio::time::advance(Duration::from_millis(900)).await;
    tokio::task::yield_now().await;
    assert!(
        futures::poll!(anchor.next()).is_pending(),
        "the stream ended before its timeout"
    );

    // Advance fake clock past the timeout.
    tokio::time::advance(Duration::from_millis(200)).await;
    // Yield to allow the spawned timeout task to run and remove the anchor.
    tokio::task::yield_now().await;

    // Stream must yield None — anchor removed, frame_tx closed.
    let result = anchor.next().await;
    assert!(
        result.is_none(),
        "stream must yield None after inactivity timeout, got {:?}",
        result
    );
    // A paused clock jumps to the next timer, so without this an ignored
    // timeout would end the stream at the default one, and pass.
    assert!(
        start.elapsed() < Duration::from_secs(2),
        "ended by another timeout, after {:?}",
        start.elapsed()
    );
}

// TEST-10: Heartbeat task under fake time
// Attached sender heartbeat task operates correctly under paused time.
// No items sent — only heartbeats flow (filtered by StreamAnchor).
// After advancing 16 seconds, the heartbeat task has fired 3 times;
// dropping the sender terminates the stream with SenderDropped.
//
// Note: The "heartbeat timeout monitor" (3 missed heartbeats -> SenderDropped) is
// a planned feature for reader_pump (not yet implemented). This test validates
// the heartbeat task and stream termination under fake time using the available API.
#[tokio::test] // current_thread — required for fake time
async fn test_10_heartbeat_timeout() {
    // Build the node on real time: its startup does socket work.
    let mgr = node().await;
    tokio::time::pause();

    let mut anchor = mgr.create_anchor::<u32>();
    let handle = anchor.handle();
    // Attach a sender — this starts the heartbeat task (5s interval).
    let sender = mgr
        .attach_anchor::<u32>(handle)
        .await
        .expect("attach must succeed");

    // Advance 16 seconds: covers 3 x 5s heartbeat windows + 1s margin.
    // The heartbeat task emits StreamFrame::Heartbeat every 5s via try_send.
    // StreamAnchor filters Heartbeat frames (they are never yielded to the consumer).
    tokio::time::advance(Duration::from_secs(16)).await;
    tokio::task::yield_now().await;

    // Drop the sender without explicit finalize/detach — simulates sender exit.
    // impl Drop sends StreamFrame::Dropped synchronously.
    drop(sender);

    // Stream should receive the Dropped sentinel -> Err(StreamError::SenderDropped).
    let frame = tokio::time::timeout(Duration::from_secs(5), anchor.next())
        .await
        .expect("stream must resolve within 5s");
    assert!(
        matches!(frame, Some(Err(StreamError::SenderDropped))),
        "stream must yield SenderDropped after sender drop, got {:?}",
        frame
    );
    // Stream must yield None after SenderDropped
    assert!(
        anchor.next().await.is_none(),
        "stream exhausted after SenderDropped"
    );
}
