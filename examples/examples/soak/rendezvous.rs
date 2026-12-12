// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Rendezvous soak scenarios.
//!
//! - **R1** inline-path soak: small payloads, stage → hand off → take.
//! - **R2** chunked-path soak: large payloads (up to tier max), read with
//!   `get` while the owner's anchor holds them. CRC-32 verified end-to-end so
//!   transport corruption shows up as a hard failure.
//! - **R3** reference fuzz: many concurrent ref / get / release on a small
//!   anchor pool. Asserts no anchor is freed while a reference holds it.
//! - **R4** gauge accuracy under churn: `velo_rendezvous_active_slots` returns
//!   to 0 once every reference is released.
//!
//! Faults:
//! - **F1r** consumer disconnect mid-pull: drop the consumer Velo while
//!   `get()` is in flight. Owner-side cleanup must end the read's attach.
//! - **F2r** owner death between a reference and the pull: drop the owner
//!   Velo. The consumer's `get()` must end cleanly, with no panic.
//!
//! The owner frees an anchor in its `_rv_done` or `_rv_ref_drop` handler,
//! which runs after the reader's call returns, so the gauge checks wait for
//! it to settle.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use anyhow::{Result, anyhow};
use bytes::Bytes;
use tokio::task::JoinSet;
use velo::Velo;

use crate::harness::oracle::{
    Oracle, ScenarioReport, rendezvous_active_slots, settle_until, snapshot,
};
use crate::harness::{ScenarioCtx, build_pair};

/// How long a handed-off reference lives. Every scenario gives its
/// references up long before.
const TTL: Duration = Duration::from_secs(60);

pub async fn run_all(ctx: &ScenarioCtx) -> Result<Vec<ScenarioReport>> {
    let mut out = Vec::new();
    if ctx.selected("R1") {
        out.push(run_r1_inline(ctx).await?);
    }
    if ctx.selected("R2") {
        out.push(run_r2_chunked(ctx).await?);
    }
    if ctx.selected("R3") {
        out.push(run_r3_refcount(ctx).await?);
    }
    if ctx.selected("R4") {
        out.push(run_r4_gauge(ctx).await?);
    }
    if ctx.faults {
        if ctx.selected("F1r") {
            out.push(run_f1r_consumer_drop(ctx).await?);
        }
        if ctx.selected("F2r") {
            out.push(run_f2r_owner_death(ctx).await?);
        }
    }
    Ok(out)
}

fn make_payload(size: usize, tag: u32) -> Bytes {
    // Fill with a tag-keyed pattern so we can detect cross-handle bleed.
    let mut buf = Vec::with_capacity(size);
    let mut x = tag.wrapping_add(0xdead_beef);
    while buf.len() < size {
        x = x.wrapping_mul(1_103_515_245).wrapping_add(12_345);
        buf.extend_from_slice(&x.to_le_bytes());
    }
    buf.truncate(size);
    Bytes::from(buf)
}

// ---------------------------------------------------------------------------
// R1 — inline path
// ---------------------------------------------------------------------------

pub async fn run_r1_inline(ctx: &ScenarioCtx) -> Result<ScenarioReport> {
    let oracle = Oracle::arc();
    let pair = build_pair(ctx.transport, ctx.stream_transport, "soak-rv-r1").await?;
    let started = Instant::now();
    let cycles = ctx.tier.budget().rendezvous_cycles;
    let owner = pair.server.velo.clone();
    let consumer = pair.client.velo.clone();

    for i in 0..cycles {
        let payload = make_payload(64, i as u32);
        // The take's reference is the only hold once the anchor drops.
        let owned = owner.data_anchor(payload.clone()).hand_off(TTL);
        oracle.inc_sent();

        let data = consumer.take(owned).bytes().await?;
        if data != payload {
            return Err(anyhow!(
                "R1[{i}]: payload mismatch ({} vs {} bytes)",
                data.len(),
                payload.len()
            ));
        }
        oracle.inc_received();
    }

    slots_settle_to_zero(&pair.server.registry).await?;
    let note = format!("{cycles} inline cycles, anchors back to 0");

    drop(pair);
    Ok(ScenarioReport::from_oracle(
        "R1",
        started.elapsed(),
        &oracle,
        note,
    ))
}

// ---------------------------------------------------------------------------
// R2 — chunked path
// ---------------------------------------------------------------------------

pub async fn run_r2_chunked(ctx: &ScenarioCtx) -> Result<ScenarioReport> {
    let oracle = Oracle::arc();
    let pair = build_pair(ctx.transport, ctx.stream_transport, "soak-rv-r2").await?;
    let started = Instant::now();
    let owner = pair.server.velo.clone();
    let consumer = pair.client.velo.clone();

    // Cap iterations so we don't run for hours on the largest size.
    let max = ctx.tier.budget().rendezvous_max_bytes;
    let sizes: Vec<usize> = vec![64 * 1024, 1024 * 1024, max].into_iter().collect();
    let cycles_per = (ctx.tier.budget().rendezvous_cycles / sizes.len() as u64).max(1);

    for size in sizes {
        for i in 0..cycles_per {
            let payload = make_payload(size, i as u32);
            let crc_owner = crc32fast::hash(&payload);
            let anchor = owner.data_anchor(payload);
            oracle.inc_sent();

            let data = consumer.get(anchor.handle()).bytes().await?;
            let crc_consumer = crc32fast::hash(&data);
            if crc_owner != crc_consumer {
                return Err(anyhow!(
                    "R2[size={size},i={i}]: CRC mismatch owner={crc_owner:x} consumer={crc_consumer:x}"
                ));
            }
            drop(anchor);
            oracle.inc_received();
        }
    }

    drop(pair);
    Ok(ScenarioReport::from_oracle(
        "R2",
        started.elapsed(),
        &oracle,
        "chunked path CRC-verified",
    ))
}

// ---------------------------------------------------------------------------
// R3 — reference fuzz
// ---------------------------------------------------------------------------

pub async fn run_r3_refcount(ctx: &ScenarioCtx) -> Result<ScenarioReport> {
    let oracle = Oracle::arc();
    let pair = build_pair(ctx.transport, ctx.stream_transport, "soak-rv-r3").await?;
    let started = Instant::now();

    let owner = pair.server.velo.clone();
    let consumer = pair.client.velo.clone();

    // Small pool of long-lived anchors, each held only by one reference of
    // the consumer's. Each iteration: ref + get + release on one of them. A
    // get on a freed anchor fails, so every get asserts that the runtime
    // never frees an anchor while a reference holds it.
    let pool_size = 16;
    let mut handles = Vec::with_capacity(pool_size);
    let mut held = Vec::with_capacity(pool_size);
    for i in 0..pool_size {
        let anchor = owner.data_anchor(make_payload(1024, i as u32));
        let h = anchor.handle();
        held.push(consumer.ref_handle(h, TTL).await?);
        drop(anchor);
        handles.push(h);
    }

    let total_iters = ctx.tier.budget().rendezvous_cycles;
    let workers = 8usize.min(total_iters as usize).max(1);
    let per_worker = total_iters / workers as u64;
    let mut set: JoinSet<Result<()>> = JoinSet::new();
    for w in 0..workers {
        let consumer = consumer.clone();
        let handles = handles.clone();
        let oracle = Arc::clone(&oracle);
        set.spawn(async move {
            for i in 0..per_worker {
                let h = handles[((w as u64 + i) as usize) % handles.len()];
                let extra = consumer.ref_handle(h, TTL).await?;
                consumer.get(h).bytes().await?;
                consumer.release(extra).await?;
                oracle.inc_sent();
                oracle.inc_received();
            }
            anyhow::Ok(())
        });
    }
    while let Some(r) = set.join_next().await {
        r??;
    }

    // Take each anchor's last reference, so every anchor frees.
    for owned in held {
        consumer.take(owned).bytes().await?;
    }
    slots_settle_to_zero(&pair.server.registry).await?;

    drop(pair);
    Ok(ScenarioReport::from_oracle(
        "R3",
        started.elapsed(),
        &oracle,
        format!("reference fuzz across {workers} workers"),
    ))
}

/// Wait up to 5 s for the owner's `velo_rendezvous_active_slots` to read 0,
/// once every anchor has been released.
async fn slots_settle_to_zero(registry: &prometheus::Registry) -> Result<()> {
    settle_until(Duration::from_secs(5), Duration::from_millis(20), || {
        let active = rendezvous_active_slots(&snapshot(registry));
        if active == 0.0 {
            Ok(())
        } else {
            Err(anyhow!(
                "velo_rendezvous_active_slots={active} with every anchor released"
            ))
        }
    })
    .await
}

// ---------------------------------------------------------------------------
// R4 — gauge accuracy
// ---------------------------------------------------------------------------

pub async fn run_r4_gauge(ctx: &ScenarioCtx) -> Result<ScenarioReport> {
    let oracle = Oracle::arc();
    let pair = build_pair(ctx.transport, ctx.stream_transport, "soak-rv-r4").await?;
    let started = Instant::now();

    let owner = pair.server.velo.clone();
    let consumer = pair.client.velo.clone();

    // The peak is for diagnostics: a read's done frees its attach on the
    // owner after the read returns, so a sample can count anchors still in
    // flight.
    let cycles = ctx.tier.budget().rendezvous_cycles;
    let mut peak_active: f64 = 0.0;
    for i in 0..cycles {
        let owned = owner.data_anchor(make_payload(256, i as u32)).hand_off(TTL);
        consumer.get(owned.handle()).bytes().await?;
        consumer.release(owned).await?;
        oracle.inc_sent();
        oracle.inc_received();
        if i.is_multiple_of(64) {
            let snap = snapshot(&pair.server.registry);
            peak_active = peak_active.max(rendezvous_active_slots(&snap));
        }
    }
    slots_settle_to_zero(&pair.server.registry).await?;

    drop(pair);
    Ok(ScenarioReport::from_oracle(
        "R4",
        started.elapsed(),
        &oracle,
        format!("{cycles} cycles; peak gauge={peak_active}"),
    ))
}

// ---------------------------------------------------------------------------
// F1r — consumer drop mid-pull
// ---------------------------------------------------------------------------

pub async fn run_f1r_consumer_drop(ctx: &ScenarioCtx) -> Result<ScenarioReport> {
    let oracle = Oracle::arc();
    let pair = build_pair(ctx.transport, ctx.stream_transport, "soak-rv-f1r").await?;
    let started = Instant::now();

    let owner = pair.server.velo.clone();
    // Stage a large payload to force chunked path so the pull straddles
    // multiple AMs — gives us a window to drop the consumer mid-flight.
    let payload = make_payload(
        ctx.tier.budget().rendezvous_max_bytes.min(8 * 1024 * 1024),
        0,
    );
    let anchor = owner.data_anchor(payload);
    let h = anchor.handle();
    oracle.inc_sent();

    // Run pull on the consumer in a task; drop the consumer `Velo` handle mid-way.
    let consumer_velo = pair.client.velo.clone();
    let pull_task: tokio::task::JoinHandle<Result<usize>> = tokio::spawn(async move {
        let data = consumer_velo.get(h).bytes().await?;
        Ok(data.len())
    });

    // Brief wait so the AM is in flight, then drop the consumer side.
    tokio::time::sleep(Duration::from_millis(5)).await;
    drop(pair.client);

    let _ = pull_task.await;
    oracle.fault_injected.store(1, Ordering::Relaxed);

    // Owner side should clean up: active_slots drops once outstanding holds
    // end. Allow generous settle time because the cleanup path is async.
    settle_until(Duration::from_secs(20), Duration::from_millis(200), || {
        let snap = snapshot(&pair.server.registry);
        let active = rendezvous_active_slots(&snap);
        // The owner's anchor lives until it drops. We at least assert that
        // the count doesn't grow unbounded past 1.
        if active <= 1.0 {
            Ok(())
        } else {
            Err(anyhow!("active={active}"))
        }
    })
    .await?;
    // With the anchor gone, the read's attach is the only hold left, and its
    // done or its deadline (30 s by default) ends it, and the next sweep
    // frees the anchor.
    drop(anchor);
    settle_until(Duration::from_secs(45), Duration::from_millis(200), || {
        let active = rendezvous_active_slots(&snapshot(&pair.server.registry));
        if active == 0.0 {
            Ok(())
        } else {
            Err(anyhow!(
                "active={active} after the owner dropped its anchor"
            ))
        }
    })
    .await?;

    drop(pair.server);
    Ok(ScenarioReport::from_oracle(
        "F1r",
        started.elapsed(),
        &oracle,
        "consumer drop mid-pull: no leak",
    ))
}

// ---------------------------------------------------------------------------
// F2r — owner death between a reference and the pull
// ---------------------------------------------------------------------------

pub async fn run_f2r_owner_death(ctx: &ScenarioCtx) -> Result<ScenarioReport> {
    let oracle = Oracle::arc();
    let pair = build_pair(ctx.transport, ctx.stream_transport, "soak-rv-f2r").await?;
    let started = Instant::now();

    let owner = pair.server.velo.clone();
    let consumer_velo: Velo = pair.client.velo.clone();
    let payload = make_payload(64 * 1024, 7);
    let anchor = owner.data_anchor(payload);
    let h = anchor.handle();
    oracle.inc_sent();

    // Take a reference first. Dropped, it sends nothing: its deadline ends it.
    let _owned = consumer_velo.ref_handle(h, TTL).await?;

    // Drop the owner.
    drop(pair.server);

    // The contract here is "no panic, no hang" — the runtime must complete
    // the pull within budget, returning either a clean error or, in the case
    // where the rendezvous machinery has already cached the data on the
    // consumer side, an Ok with the original bytes. Both are acceptable
    // outcomes; only timeout / panic count as failure.
    let res = tokio::time::timeout(Duration::from_secs(10), consumer_velo.get(h).bytes()).await;
    let outcome = match res {
        Ok(Ok(_)) => "completed via local cache",
        Ok(Err(_)) => "errored cleanly",
        Err(_) => return Err(anyhow!("F2r: get() did not return after owner death")),
    };

    oracle.fault_injected.store(1, Ordering::Relaxed);
    drop(anchor);
    drop(pair.client);
    Ok(ScenarioReport::from_oracle(
        "F2r",
        started.elapsed(),
        &oracle,
        format!("owner death after a reference: {outcome}"),
    ))
}
