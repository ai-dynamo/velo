// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Stall the fetch of a staged payload at its owner, then let it finish.
//!
//! A payload over the staging threshold (256 KiB) does not travel in its
//! message. The sender stages it, and the receiver fetches it with an
//! `_rv_attach` call to the sender, then `_rv_chunk` calls and an `_rv_done`.
//! [`stall_fetches`] replaces the owner's `_rv_attach` with one that waits for
//! a permit, then does what the real handler does. It does the same to
//! `_rv_acquire`, which a read through the lease API sends first. So a gate,
//! not a sleep, decides how long the owner looks unresponsive, and a stalled
//! fetch that is let through completes for real, or, if its receiver gave up,
//! leaves the hold it would leave. A test can then see what each side still
//! holds.
//!
//! Included with `#[path]` by the test binaries that use it, which need the
//! `test-helpers` feature.

#![allow(dead_code)]

use std::sync::{Arc, Mutex};

use tokio::sync::{Notify, Semaphore};
use velo::test_helpers::{RvAcquireRequest, RvAttachRequest};
use velo::{DataHandle, Handler, TypedContext, Velo};

/// What a stalled owner saw, and the gate that holds it.
#[derive(Clone)]
pub struct Stall {
    /// Signalled each time a fetch reaches the owner.
    pub entered: Arc<Notify>,
    /// Each permit lets one stalled `_rv_attach` or `_rv_acquire` through.
    pub gate: Arc<Semaphore>,
    asked: Arc<Mutex<Vec<DataHandle>>>,
}

impl Stall {
    pub fn new() -> Self {
        Self {
            entered: Arc::new(Notify::new()),
            gate: Arc::new(Semaphore::new(0)),
            asked: Arc::new(Mutex::new(Vec::new())),
        }
    }

    /// The handles of the payloads that fetches asked for, in order.
    pub fn asked(&self) -> Vec<DataHandle> {
        self.asked.lock().unwrap().clone()
    }
}

/// Stall every fetch of a payload that `owner` staged until `stall.gate`
/// lets it through, then answer as the real handler does.
pub fn stall_fetches(owner: &Velo, stall: &Stall) {
    // Weak: the handler lives on the owner's messenger, and a strong handle
    // there would keep the owner alive past its last user.
    let node = owner.downgrade();
    let held = stall.clone();
    owner
        .messenger()
        .register_streaming_handler(
            Handler::typed_unary_async("_rv_attach", move |ctx: TypedContext<RvAttachRequest>| {
                let node = node.clone();
                let stall = held.clone();
                async move {
                    stall.wait(ctx.input.handle()).await?;
                    let node = node
                        .upgrade()
                        .ok_or_else(|| anyhow::anyhow!("owner dropped"))?;
                    node.serve_rv_attach(&ctx.input)
                }
            })
            .build(),
        )
        .unwrap();
    let node = owner.downgrade();
    let held = stall.clone();
    owner
        .messenger()
        .register_streaming_handler(
            Handler::typed_unary_async(
                "_rv_acquire",
                move |ctx: TypedContext<RvAcquireRequest>| {
                    let node = node.clone();
                    let stall = held.clone();
                    async move {
                        stall.wait(ctx.input.handle).await?;
                        let node = node
                            .upgrade()
                            .ok_or_else(|| anyhow::anyhow!("owner dropped"))?;
                        node.serve_rv_acquire(&ctx.input, ctx.headers.as_ref())
                    }
                },
            )
            .build(),
        )
        .unwrap();
}

impl Stall {
    /// Note a fetch of `handle`, then wait for a permit.
    async fn wait(&self, handle: DataHandle) -> anyhow::Result<()> {
        self.asked.lock().unwrap().push(handle);
        self.entered.notify_one();
        self.gate.acquire().await?.forget();
        Ok(())
    }
}

/// Whether `owner` still holds the staged payload `handle`.
pub fn still_staged(owner: &Velo, handle: DataHandle) -> bool {
    owner.staged_payload_len(handle).is_some()
}

/// Whether `owner` lets go of the staged payload `handle` within `within`.
pub async fn released_within(
    owner: &Velo,
    handle: DataHandle,
    within: std::time::Duration,
) -> bool {
    tokio::time::timeout(within, async {
        while still_staged(owner, handle) {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .is_ok()
}
