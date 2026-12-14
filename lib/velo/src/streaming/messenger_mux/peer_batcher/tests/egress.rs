// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Packing, clamps, credit, terminals, oversized records, and the
//! unconditional inlet drain.

use std::sync::Arc;
use std::time::Duration;

use super::super::test_hooks::TestHooks;
use super::super::*;
use super::support::*;
use crate::streaming::messenger_mux::protocol::{
    BATCH_HEADER_LEN, CloseReason, RECORD_HEADER_LEN, RecordType,
};
use crate::streaming::sender::cached_finalized;
use crate::transports::tcp::framing::COALESCE_THRESHOLD;

// ---------------------------------------------------------------------------
// Packing
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn one_batch_carries_records_from_several_slots() {
    let hooks = std::sync::Arc::new(super::super::test_hooks::TestHooks::default());
    let harness =
        harness_with_hooks(MuxConfig::default(), Some(std::sync::Arc::clone(&hooks))).await;

    let mut slots = Vec::new();
    for session in 0..3u64 {
        slots.push(harness.open(1, session).await);
    }

    // Queue on parked slots. Below the byte cap the inlet is drained whatever
    // the credit, so all twelve records end up in the three withheld queues and
    // the inlets are left empty — the state the grants below release in one go.
    for (inlet, _) in &slots {
        for n in 0..4u32 {
            inlet.send(item(n)).expect("queue record");
        }
    }
    harness.await_withheld(12).await;

    // One grant per slot, all applied before anything is written.
    //
    // The barrier is what makes that a fact, and not by coalescing the takes:
    // it sits after `dispatch`, so the first grant is taken and applied by the
    // select arm on its own. What the barrier stops is the *flush* — the loop
    // cannot reach one while parked, so the remaining grants land in the inbox
    // and are applied by the drain that follows the release. Without it a
    // batcher scheduled between two grants takes one, releases that slot's
    // four records and flushes them alone — three single-slot batches, and the
    // bucketing this test is about never happens.
    hooks.pause();
    harness.grant(slots[0].1, 8);
    hooks.wait_until_parked().await;
    harness.grant(slots[1].1, 8);
    harness.grant(slots[2].1, 8);
    hooks.release();

    let batch = harness.next_batch().await;
    let mut seen = std::collections::BTreeMap::<u32, usize>::new();
    for record in &batch.records {
        if record.kind == RecordType::Data {
            *seen.entry(record.slot.index()).or_default() += 1;
        }
    }

    assert_eq!(
        seen.len(),
        3,
        "the point of bucketing by destination is that one batch carries \
         several streams: {seen:?}"
    );
    assert_eq!(
        seen.values().sum::<usize>(),
        12,
        "and that batch must carry every record the grants released: {seen:?}"
    );
    assert!(
        seen.values().all(|count| *count == 4),
        "records lost or duplicated: {seen:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn the_configured_cap_bounds_every_batch() {
    // Small enough that a handful of records fills it, large enough that a
    // single record still fits eagerly.
    let cap = 128;
    let harness = harness(MuxConfig {
        max_batch_bytes: cap,
        ..MuxConfig::default()
    })
    .await;

    let (inlet, id) = harness.open(1, 1).await;
    for n in 0..12u32 {
        inlet.send(item(n)).expect("queue record");
    }
    eventually(|| harness.try_next_batch().is_none()).await;
    harness.grant(id, 32);

    let mut delivered = 0;
    while delivered < 12 {
        let batch = harness.next_batch().await;
        assert!(
            batch.encoded_len <= cap,
            "batch of {} bytes exceeds the {cap}-byte cap",
            batch.encoded_len
        );
        delivered += batch.records.len();
    }
    assert_eq!(delivered, 12);
}

/// Leave 18 bytes in a batch. Credit fits, but neither an open (29 bytes)
/// nor a lifecycle reply (22 bytes) fits the transport's remaining budget.
async fn nearly_full_batch() -> (StalledHarness, flume::Sender<Vec<u8>>) {
    let harness = stalled_harness(MuxConfig {
        max_batch_bytes: 128,
        flush_policy: crate::streaming::FlushPolicy::Manual,
        ..MuxConfig::default()
    })
    .await;
    let (inlet, ack) = harness.open(1, 1, 4).await;
    ack.await.unwrap().unwrap();
    harness.next_wire_batch().await;
    inlet
        .send(vec![0; 110 - BATCH_HEADER_LEN - RECORD_HEADER_LEN])
        .unwrap();
    eventually(|| harness.staged() == 1.0).await;
    (harness, inlet)
}

#[tokio::test]
async fn an_open_respects_the_batch_cap() {
    let (harness, _first) = nearly_full_batch().await;
    let (_second, ack) = harness.open(2, 2, 4).await;
    assert_eq!(harness.next_wire_batch().await.encoded_len, 110);
    ack.await.unwrap().unwrap();
    assert_eq!(
        harness.next_wire_batch().await.records[0].kind,
        RecordType::OpenSlot
    );
}

#[tokio::test]
async fn a_lifecycle_reply_respects_the_batch_cap() {
    let (harness, _first) = nearly_full_batch().await;
    assert!(harness.handle.reply(&[ReplyRecord::LifecycleSlot {
        slot: SlotId::from_raw(7),
        session_id: 2,
        cancel: true,
    }]));
    assert_eq!(harness.next_wire_batch().await.encoded_len, 110);
    assert_eq!(
        harness.next_wire_batch().await.records[0].kind,
        RecordType::LifecycleSlot
    );
}

/// A new eager budget can make a record oversized after a full batch was
/// admitted. The empty retry batch must not leave a sequence gap before it.
#[tokio::test(flavor = "current_thread")]
async fn a_smaller_retry_budget_keeps_batch_sequences_contiguous() {
    let harness = stalled_harness(MuxConfig {
        max_batch_bytes: 1024,
        ..MuxConfig::default()
    })
    .await;
    let (inlet, ack) = harness.open(1, 1, 4).await;
    ack.await.unwrap().unwrap();
    let frame =
        rmp_serde::to_vec(&crate::streaming::frame::StreamFrame::Item("x".repeat(800))).unwrap();
    // Both records are queued before this single-threaded runtime can poll
    // the batcher. The second cuts a batch and parks behind the unread open.
    inlet.send(frame.clone()).unwrap();
    inlet.send(frame.clone()).unwrap();
    eventually(|| harness.transport.stalled() == 1).await;
    harness.transport.report_next_message_limit(512);

    let open = harness.next_wire_batch().await;
    let first = harness.next_wire_batch().await;
    let second = harness.next_wire_batch().await;
    assert_eq!(open.header.batch_seq, 0);
    assert_eq!(first.header.batch_seq, 1);
    assert_eq!(second.header.batch_seq, 2);
    assert_eq!(first.records.len(), 1);
    assert_eq!(second.records.len(), 1);
    assert_eq!(first.records[0].data, frame);
    assert_eq!(second.records[0].data, frame);
    assert_eq!(first.records[0].frame_seq, 1);
    assert_eq!(second.records[0].frame_seq, 2);
}

/// A caller may batch beyond TCP's coalescing threshold without losing records.
#[tokio::test(flavor = "multi_thread")]
async fn the_configured_cap_can_exceed_the_tcp_coalescing_threshold() {
    const CAP: usize = 120 * 1024;
    let harness = harness(MuxConfig {
        max_batch_bytes: CAP,
        ..MuxConfig::default()
    })
    .await;

    let (inlet, id) = harness.open(1, 1).await;
    let payload = rmp_serde::to_vec(&crate::streaming::frame::StreamFrame::Item(vec![7u8; 1000]))
        .expect("encode payload");
    const RECORDS: usize = 200;
    for _ in 0..RECORDS {
        inlet.send(payload.clone()).expect("queue record");
    }
    harness.await_withheld(RECORDS).await;
    harness.grant(id, 256);

    let mut delivered = 0;
    let mut batches = 0;
    let mut largest = 0;
    while delivered < RECORDS {
        let batch = harness.next_batch().await;
        assert!(
            batch.encoded_len <= CAP,
            "batch of {} bytes is over the {CAP}-byte configured cap",
            batch.encoded_len
        );
        largest = largest.max(batch.encoded_len);
        batches += 1;
        delivered += batch.records.len();
    }
    assert_eq!(delivered, RECORDS);
    assert!(
        batches > 1,
        "200 KiB of records has to be cut into more than one batch"
    );
    assert!(
        largest > COALESCE_THRESHOLD,
        "the configured cap must allow a batch above the coalescing threshold: \
         largest was {largest} bytes"
    );
}

// ---------------------------------------------------------------------------
// The inlet is drained below the byte cap
// ---------------------------------------------------------------------------

/// Below the byte cap, a starved slot keeps draining its inlet, so a
/// synchronous send does not block.
///
/// This is the state under the cap. Above it the slot pauses and the inlet
/// fills; there `send_terminal` is the guarantee instead, because a terminal on
/// a full inlet waits in a task rather than on a thread
/// (`sender::tests::a_terminal_from_a_thread_without_a_runtime_does_not_block_it`).
#[tokio::test(flavor = "multi_thread")]
async fn a_starved_slot_keeps_draining_so_a_synchronous_terminal_never_blocks() {
    let harness = harness(MuxConfig::default()).await;
    // A shallow inlet, so a producer meets the channel's limit almost at once.
    let (inlet, (id, _)) = harness.open_with_inlet(1, 1, 4).await;

    // No credit is ever granted, so nothing this slot holds may be sent.
    const RECORDS: u32 = 32;
    for n in 0..RECORDS {
        tokio::time::timeout(RECV_TIMEOUT, inlet.send_async(item(n)))
            .await
            .expect("a starved slot must not stall its producer")
            .expect("inlet open");
    }

    // The blocking call the hazard is about. On a blocking pool so that a
    // regression stalls this test rather than the whole runtime.
    let terminal_inlet = inlet.clone();
    let sent = tokio::time::timeout(
        RECV_TIMEOUT,
        tokio::task::spawn_blocking(move || terminal_inlet.send(cached_finalized().clone())),
    )
    .await
    .expect("a synchronous terminal send must not block on a starved slot")
    .expect("blocking task");
    assert!(sent.is_ok());

    assert!(
        harness.try_next_batch().is_none(),
        "nothing may reach the wire without credit"
    );

    // Everything the producer handed over is still there, in order, and comes
    // out the moment credit does.
    harness.grant(id, 64);
    let mut records = Vec::new();
    while records.len() < RECORDS as usize + 2 {
        records.extend(harness.next_batch().await.records);
    }
    for (n, record) in records.iter().take(RECORDS as usize).enumerate() {
        assert_eq!(record.data, item(n as u32), "record {n} out of order");
    }
    assert_eq!(records[RECORDS as usize].data, *cached_finalized());
    assert_eq!(records[RECORDS as usize + 1].kind, RecordType::CloseSlot);
}

/// A starved slot stops pulling from its inlet at the byte cap, and only that
/// slot does.
///
/// The pause is the producer's backpressure. Records past the cap stay in the
/// producer's channel, so once the channel is full its `send().await` waits.
/// Nothing is dropped and the slot stays open. When credit comes, every record
/// goes out in order. An earlier design killed the slot at the cap, and that
/// also killed producers whose consumer was draining, only more slowly than
/// the producer sent.
#[tokio::test(flavor = "multi_thread")]
async fn a_starved_slot_pauses_its_inlet_at_the_byte_cap_and_leaves_the_others_alone() {
    const CAP: u32 = 256;
    const RECORDS: u32 = 64;
    let harness = harness(MuxConfig {
        slot_byte_budget: CAP,
        ..MuxConfig::default()
    })
    .await;

    let (starved_inlet, (starved, _)) = harness.open_with_inlet(1, 1, 256).await;
    let (flowing_inlet, (flowing, _)) = harness.open_with_inlet(1, 2, 256).await;
    harness.grant(flowing, 64);

    for n in 0..RECORDS {
        starved_inlet.send(item(n)).expect("queue record");
    }
    let parked = records_to_fill(CAP as usize);
    assert!(parked < RECORDS as usize, "the run must pass the cap");
    harness.await_withheld(parked).await;
    // A negative fact needs time to turn false: a slot that did not pause
    // would go on pulling from its inlet.
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        harness.withheld(),
        parked as f64,
        "the inlet paused at the cap"
    );
    assert_eq!(
        starved_inlet.len(),
        RECORDS as usize - parked,
        "the records past the cap wait in the producer's channel"
    );
    assert!(
        !starved_inlet.is_disconnected(),
        "a paused slot is not a killed one"
    );

    for n in 0..4u32 {
        flowing_inlet.send(item(100 + n)).expect("flowing send");
    }
    let mut flowing_seen = 0;
    while flowing_seen < 4 {
        for record in harness.next_batch().await.records {
            assert_ne!(
                record.slot, starved,
                "nothing leaves the starved slot without credit"
            );
            if record.slot == flowing {
                flowing_seen += 1;
            }
        }
    }

    // Credit resumes the inlet, and every record goes out in order.
    harness.grant(starved, RECORDS);
    let mut records = Vec::new();
    while records.len() < RECORDS as usize {
        records.extend(
            harness
                .next_batch()
                .await
                .records
                .into_iter()
                .filter(|record| record.slot == starved),
        );
    }
    for (n, record) in records.iter().enumerate() {
        assert_eq!(record.data, item(n as u32), "record {n} out of order");
    }
    assert_eq!(harness.withheld(), 0.0);
}

/// A producer on a full inlet behind a paused slot waits in `send`, and goes
/// on once credit comes.
///
/// The pause test above proves the batcher stops pulling. This one proves the
/// consequence a producer sees: with an inlet shallower than the run, the
/// producer's `send_async` stays pending until the grant, then completes, and
/// every record arrives in order.
#[tokio::test(flavor = "multi_thread")]
async fn a_producer_behind_a_paused_slot_waits_in_send_until_credit() {
    const CAP: u32 = 256;
    const RECORDS: u32 = 64;
    const DEPTH: usize = 4;
    let harness = harness(MuxConfig {
        slot_byte_budget: CAP,
        ..MuxConfig::default()
    })
    .await;
    let (inlet, (slot, _)) = harness.open_with_inlet(1, 1, DEPTH).await;

    let producer = tokio::spawn(async move {
        for n in 0..RECORDS {
            inlet.send_async(item(n)).await.expect("send");
        }
        inlet
    });
    let parked = records_to_fill(CAP as usize);
    harness.await_withheld(parked).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        !producer.is_finished(),
        "the producer ran to the end of its run: nothing made it wait"
    );

    harness.grant(slot, RECORDS);
    let inlet = tokio::time::timeout(RECV_TIMEOUT, producer)
        .await
        .expect("the producer never resumed after the grant")
        .expect("producer panicked");
    let mut records = Vec::new();
    while records.len() < RECORDS as usize {
        records.extend(
            harness
                .next_batch()
                .await
                .records
                .into_iter()
                .filter(|record| record.slot == slot),
        );
    }
    for (n, record) in records.iter().enumerate() {
        assert_eq!(record.data, item(n as u32), "record {n} out of order");
    }
    drop(inlet);
}

/// Closing a slot takes what it was withholding off the gauge, however the
/// slot closes: the peer closes it, or its epoch dies.
///
/// A paused slot is the common case. A producer that ran its byte cap ahead,
/// and whose consumer then went away, leaves a full queue behind.
/// `velo_streaming_mux_withheld_records` is the gauge an operator reads for
/// that state, so it must come back to zero when the slot goes.
#[tokio::test(flavor = "multi_thread")]
async fn closing_a_slot_takes_its_withheld_records_off_the_gauge() {
    const CAP: u32 = 256;
    let harness = harness(MuxConfig {
        slot_byte_budget: CAP,
        ..MuxConfig::default()
    })
    .await;

    // The peer closes a paused slot.
    let (paused_inlet, (paused, _)) = harness.open_with_inlet(1, 1, 256).await;
    for n in 0..64u32 {
        paused_inlet.send(item(n)).expect("queue record");
    }
    harness.await_withheld(records_to_fill(CAP as usize)).await;
    harness.handle.peer_closed(paused, CloseReason::PeerGone);
    eventually(|| paused_inlet.is_disconnected()).await;
    eventually(|| harness.withheld() == 0.0).await;

    // The epoch dies under a slot with records withheld.
    let (starved_inlet, (starved, _)) = harness.open_with_inlet(1, 2, 256).await;
    for n in 0..8u32 {
        starved_inlet.send(item(n)).expect("queue record");
    }
    harness.await_withheld(8).await;
    harness.handle.control.singleton_resolved(starved, false);
    eventually(|| starved_inlet.is_disconnected()).await;
    eventually(|| harness.withheld() == 0.0).await;
}

/// A producer that goes while records are still withheld owes them first.
#[tokio::test(flavor = "multi_thread")]
async fn a_departed_producer_s_withheld_records_go_before_its_close() {
    let harness = harness(MuxConfig::default()).await;
    let (inlet, (id, _)) = harness.open_with_inlet(1, 1, 64).await;

    for n in 0..4u32 {
        inlet.send(item(n)).expect("queue record");
    }
    drop(inlet);
    // The records are parked, not merely un-sent: the inlet drained even though
    // the slot has no credit, which is the property the close has to wait on.
    harness.await_withheld(4).await;
    assert!(harness.try_next_batch().is_none());

    harness.grant(id, 64);
    let mut records = Vec::new();
    while records.len() < 5 {
        records.extend(harness.next_batch().await.records);
    }
    for (n, record) in records.iter().take(4).enumerate() {
        assert_eq!(record.data, item(n as u32), "record {n} out of order");
    }
    assert_eq!(
        records[4].kind,
        RecordType::CloseSlot,
        "the close a departed producer owes waits behind what it enqueued"
    );
}

/// A terminal already in the queue closes the slot; no `PeerGone` follows it.
#[tokio::test(flavor = "multi_thread")]
async fn a_withheld_terminal_closes_the_slot_without_a_second_close() {
    let harness = harness(MuxConfig::default()).await;
    let (inlet, (id, _)) = harness.open_with_inlet(1, 1, 64).await;

    inlet.send(item(1)).expect("queue item");
    inlet
        .send(cached_finalized().clone())
        .expect("queue terminal");
    drop(inlet);
    // Both parked: the terminal is behind a predecessor, so its reserve does
    // not apply and it waits its turn.
    harness.await_withheld(2).await;
    assert!(harness.try_next_batch().is_none());

    harness.grant(id, 64);
    let mut records = Vec::new();
    while records.len() < 3 {
        records.extend(harness.next_batch().await.records);
    }
    assert_eq!(records[0].data, item(1));
    assert_eq!(records[1].data, *cached_finalized());
    assert_eq!(records[2].kind, RecordType::CloseSlot);
    assert_eq!(
        records.len(),
        3,
        "the terminal already closed the slot, so the departed inlet adds nothing"
    );
    // Nothing further: a second close would tell the consumer to inject
    // `Dropped` behind a `Finalized` it has already seen.
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(harness.try_next_batch().is_none());
}

/// A terminal at the head of the queue spends the reserve without a grant.
///
/// The reserve exists for exactly this: a consumer that has stopped draining
/// will never return credit, so a terminal that waited for one would wait
/// forever and the stream would end on the heartbeat watchdog instead of on the
/// `Finalized` its producer actually sent.
#[tokio::test(flavor = "multi_thread")]
async fn a_terminal_spends_the_reserve_when_data_credit_is_gone() {
    let harness = harness(MuxConfig::default()).await;
    let (inlet, id) = harness.open(1, 1).await;

    // Exactly one data credit, spent by the first record.
    harness.grant(id, 1);
    inlet.send(item(0)).expect("queue item");
    let first = harness.next_batch().await;
    assert_eq!(first.records[0].data, item(0));

    // No predecessors queued, no further grant coming: the terminal must go out
    // on the reserve alone.
    inlet
        .send(cached_finalized().clone())
        .expect("queue terminal");
    let mut records = Vec::new();
    while records.len() < 2 {
        records.extend(harness.next_batch().await.records);
    }
    assert_eq!(records[0].data, *cached_finalized());
    assert_eq!(
        records[1].kind,
        RecordType::CloseSlot,
        "the terminal's close still rides the same batch"
    );
    assert_eq!(harness.withheld(), 0.0, "the terminal was sent, not parked");
}

/// The reserve is for the queue *head*, so a terminal behind stuck predecessors
/// stays stuck with them.
///
/// Pinned because it is the limit of what the reserve buys and it is easy to
/// mistake for a bug. Letting the terminal past would reorder the stream — the
/// consumer would see the end before records it is owed — so the terminal waits.
/// A producer that keeps sending is paused at the byte cap. Either way the
/// stream stays open until the application drops the anchor, because the
/// stream watchdog exempts a sender that holds no credit
/// (`docs/src/operations/saturation.md`).
#[tokio::test(flavor = "multi_thread")]
async fn a_terminal_behind_starved_predecessors_waits_for_them() {
    let harness = harness(MuxConfig::default()).await;
    let (inlet, id) = harness.open(1, 1).await;

    // No credit at all: the data records cannot move, so neither can what is
    // behind them.
    for n in 0..3u32 {
        inlet.send(item(n)).expect("queue record");
    }
    inlet
        .send(cached_finalized().clone())
        .expect("queue terminal");
    harness.await_withheld(4).await;

    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        harness.try_next_batch().is_none(),
        "the terminal must not overtake records the consumer is owed"
    );
    assert_eq!(harness.withheld(), 4.0, "all four are still parked");
    assert_eq!(
        harness
            .snapshot()
            .gauge("velo_streaming_mux_live_slots", &[]),
        1.0,
        "the slot stays open: the sender is parked on its consumer, so nothing ends this stream until the application drops the anchor"
    );

    // The moment the consumer resumes, the whole queue drains in order and the
    // terminal closes the slot behind it.
    harness.grant(id, 8);
    let mut records = Vec::new();
    while records.len() < 5 {
        records.extend(harness.next_batch().await.records);
    }
    for (n, record) in records.iter().take(3).enumerate() {
        assert_eq!(record.data, item(n as u32));
    }
    assert_eq!(records[3].data, *cached_finalized());
    assert_eq!(records[4].kind, RecordType::CloseSlot);
}

/// A grant that covers only part of the queue drains only that part, in order.
///
/// The path this pins is `release_withheld`'s peek-then-pop: a record inspected
/// and found unaffordable must stay where it is. Popping it and putting it back
/// would send it to the *back* of the queue, which is a reordering the wire has
/// no way to detect.
#[tokio::test(flavor = "multi_thread")]
async fn a_partial_grant_drains_the_queue_head_and_leaves_the_rest_in_order() {
    let harness = harness(MuxConfig::default()).await;
    let (inlet, id) = harness.open_with_inlet(1, 1, 64).await;
    let id = id.0;

    const RECORDS: u32 = 8;
    for n in 0..RECORDS {
        inlet.send(item(n)).expect("queue record");
    }
    harness.await_withheld(RECORDS as usize).await;

    // Three credits against eight records: the fourth peek misses and the
    // remaining five have to stay put.
    harness.grant(id, 3);
    let mut records = Vec::new();
    while records.len() < 3 {
        records.extend(harness.next_batch().await.records);
    }
    harness.await_withheld((RECORDS - 3) as usize).await;
    assert!(
        harness.try_next_batch().is_none(),
        "a partial grant must not drain past what it paid for"
    );

    harness.grant(id, 16);
    while records.len() < RECORDS as usize {
        records.extend(harness.next_batch().await.records);
    }
    for (n, record) in records.iter().enumerate() {
        assert_eq!(
            record.data,
            item(n as u32),
            "record {n} out of order across the credit miss"
        );
    }
}

// ---------------------------------------------------------------------------
// Credit
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn a_starved_slot_is_withheld_while_the_others_keep_flowing() {
    let harness = harness(MuxConfig::default()).await;

    let (starved_inlet, starved) = harness.open(1, 1).await;
    let (flowing_inlet, flowing) = harness.open(1, 2).await;

    for n in 0..4u32 {
        starved_inlet.send(item(n)).expect("queue starved");
        flowing_inlet.send(item(100 + n)).expect("queue flowing");
    }

    // Only the second slot gets credit. The starved slot's records are pulled
    // all the same — they wait in its withheld queue, not in its inlet.
    harness.grant(flowing, 8);

    let mut flowing_records = 0;
    while flowing_records < 4 {
        let batch = harness.next_batch().await;
        for record in &batch.records {
            assert_eq!(
                record.slot, flowing,
                "a slot with no credit must not put anything on the wire"
            );
            flowing_records += 1;
        }
    }

    assert!(
        harness.try_next_batch().is_none(),
        "the starved slot has nothing admissible"
    );
    assert!(
        harness
            .snapshot()
            .counter("velo_streaming_slot_credit_exhausted_total", &[])
            > 0.0,
        "starvation is a per-slot event worth an operator's attention"
    );

    // The grant is the un-park: the withheld record and everything behind it
    // flow without the producer having done anything.
    harness.grant(starved, 8);
    let mut starved_records = 0;
    while starved_records < 4 {
        let batch = harness.next_batch().await;
        starved_records += batch
            .records
            .iter()
            .filter(|record| record.slot == starved)
            .count();
    }
}

// ---------------------------------------------------------------------------
// Terminals
// ---------------------------------------------------------------------------

/// The terminal and its `CloseSlot` cross the wire in **one** batch.
///
/// Asserted against a single [`OwnedBatch`] rather than against records
/// flattened across batches, because flattening is what makes the interesting
/// failure invisible: a terminal that ended one batch and a close that opened
/// the next would still read as adjacent, and that is precisely the split the
/// atomicity rule forbids. Batch-crossing is the whole risk; adjacency within a
/// batch was never in doubt.
#[tokio::test(flavor = "multi_thread")]
async fn a_terminal_and_its_close_ride_the_same_batch() {
    let harness = harness(MuxConfig::default()).await;
    let (inlet, id) = harness.open(1, 1).await;

    inlet.send(item(1)).expect("queue item");
    inlet
        .send(cached_finalized().clone())
        .expect("queue terminal");
    // Frames queued behind a terminal are discarded — today's semantics,
    // correctly scoped to the one slot.
    inlet.send(item(2)).expect("queue after terminal");
    harness.grant(id, 8);

    // Read batch by batch, and look inside the one that carries the close.
    let mut seen_before = Vec::new();
    let closing = loop {
        let batch = harness.next_batch().await;
        if batch
            .records
            .iter()
            .any(|r| r.kind == RecordType::CloseSlot)
        {
            break batch;
        }
        seen_before.extend(batch.records);
    };

    let close_at = closing
        .records
        .iter()
        .position(|r| r.kind == RecordType::CloseSlot)
        .expect("close present");
    assert!(
        close_at > 0,
        "the close cannot open a batch — its terminal has to be in the same one"
    );
    assert_eq!(
        closing.records[close_at - 1].data,
        *cached_finalized(),
        "the close must sit immediately behind its terminal, in this batch"
    );
    assert_eq!(closing.records[close_at].slot, id);
    assert!(
        !closing.records[close_at + 1..]
            .iter()
            .any(|r| r.slot == id && r.kind == RecordType::Data),
        "nothing queued behind the terminal may reach the wire"
    );
    assert!(
        !seen_before
            .iter()
            .any(|r: &OwnedRecord| r.data == *cached_finalized()),
        "the terminal must not have gone out in an earlier batch than its close"
    );

    eventually(|| inlet.is_disconnected()).await;
    assert_eq!(
        harness
            .snapshot()
            .gauge("velo_streaming_mux_live_slots", &[]),
        0.0,
        "a terminal frees its slot"
    );
}

/// At the cap boundary the pair moves together rather than splitting.
///
/// The invariant is "never split", not "always the first batch": a terminal that
/// would fit in the room left over, but whose close would not, has to take its
/// close with it into a fresh batch. Sized so that is exactly the choice
/// production faces — one byte short of room for the close.
#[tokio::test(flavor = "multi_thread")]
async fn a_terminal_with_no_room_for_its_close_defers_both_to_a_fresh_batch() {
    const FILLERS: usize = 2;

    let filler = item(1);
    let terminal = cached_finalized().clone();
    let filler_record = RECORD_HEADER_LEN + filler.len();
    let terminal_record = RECORD_HEADER_LEN + terminal.len();
    let close_record = RECORD_HEADER_LEN + 1;
    // Room for the fillers and the terminal, one byte short of the close.
    let cap = BATCH_HEADER_LEN + FILLERS * filler_record + terminal_record + close_record - 1;

    let harness = harness(MuxConfig {
        max_batch_bytes: cap,
        ..MuxConfig::default()
    })
    .await;
    let (inlet, id) = harness.open(1, 1).await;

    for _ in 0..FILLERS {
        inlet.send(filler.clone()).expect("queue filler");
    }
    inlet.send(terminal.clone()).expect("queue terminal");
    // Everything parked before any credit, so the batcher packs the whole queue
    // in one pass and the cut it makes is the one under test.
    harness.await_withheld(FILLERS + 1).await;
    harness.grant(id, 8);

    let first = harness.next_batch().await;
    assert_eq!(
        first.records.len(),
        FILLERS,
        "the fillers fill the batch to the boundary: {:?}",
        first.records.iter().map(|r| r.kind).collect::<Vec<_>>()
    );
    assert!(first.records.iter().all(|r| r.kind == RecordType::Data));
    assert!(
        first.records.iter().all(|r| r.data != terminal),
        "the terminal must not go out ahead of the close it is paired with, \
         even though it would have fitted"
    );
    assert!(
        first.encoded_len <= cap,
        "batch of {} bytes over the {cap}-byte cap",
        first.encoded_len
    );

    let second = harness.next_batch().await;
    assert_eq!(
        second.records.len(),
        2,
        "the pair moved to the fresh batch together: {:?}",
        second.records.iter().map(|r| r.kind).collect::<Vec<_>>()
    );
    assert_eq!(second.records[0].data, terminal);
    assert_eq!(second.records[1].kind, RecordType::CloseSlot);
    assert_eq!(second.records[1].slot, id);
}

// ---------------------------------------------------------------------------
// Oversized records
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn an_oversized_record_goes_alone_and_fences_only_its_slot() {
    let cap = 256;
    let harness = harness(MuxConfig {
        max_batch_bytes: cap,
        ..MuxConfig::default()
    })
    .await;

    let (big_inlet, big) = harness.open(1, 1).await;
    let (small_inlet, small) = harness.open(1, 2).await;
    harness.grant(big, 8);
    harness.grant(small, 8);

    let oversized = rmp_serde::to_vec(&crate::streaming::frame::StreamFrame::Item(vec![
        7u8;
        cap * 2
    ]))
    .expect("encode oversized");
    big_inlet.send(oversized.clone()).expect("queue oversized");
    for n in 0..4u32 {
        small_inlet.send(item(n)).expect("queue small");
    }

    let mut small_seen = 0;
    let mut singleton_seen = false;
    while small_seen < 4 || !singleton_seen {
        let batch = harness.next_batch().await;
        if batch.records.iter().any(|r| r.slot == big) {
            assert_eq!(
                batch.records.len(),
                1,
                "an over-budget record travels alone so the rendezvous round trip \
                 is not charged to unrelated slots"
            );
            assert_eq!(batch.records[0].data, oversized);
            singleton_seen = true;
        }
        small_seen += batch.records.iter().filter(|r| r.slot == small).count();
    }

    assert_eq!(
        harness
            .snapshot()
            .counter("velo_streaming_mux_rendezvous_singletons_total", &[]),
        1.0
    );

    // The fence lifts once the singleton's admission resolves, and the slot's
    // later records follow it in order.
    big_inlet.send(item(9)).expect("queue successor");
    let mut successor = None;
    while successor.is_none() {
        let batch = harness.next_batch().await;
        successor = batch.records.into_iter().find(|r| r.slot == big);
    }
    let successor = successor.expect("successor delivered");
    assert_eq!(successor.data, item(9));
    assert_eq!(
        successor.frame_seq, 2,
        "frame_seq carries the order proof past a resolve that is not lane-ordered"
    );
}

/// `send_singleton` fences its slot even when the transport admits the
/// rendezvous record synchronously.
///
/// `fire_singleton`'s `FenceSkip::IfAdmitted` optimization is scoped to
/// `open_detached`'s `OpenSlot` alone (`an_admitted_open_slot_is_never_fenced`,
/// `open_ack.rs`, pins that arm on `MuxConfig::async_open_ack`, where
/// `open_detached` calls `fire_singleton(.., FenceSkip::IfAdmitted, ..)`).
/// `send_singleton` always passes `FenceSkip::Never`: a rendezvous record's
/// bytes are resolved by the receiver's ordered dispatcher in a detached task
/// before dispatch, so the sender's admission order says nothing about the
/// order the receiver applies it in, and `fire_singleton` fences it
/// unconditionally regardless of how synchronously the transport admits it.
#[tokio::test(flavor = "multi_thread")]
async fn a_synchronously_admitted_rendezvous_record_still_fences_its_slot() {
    let cap = 256;
    let hooks = Arc::new(TestHooks::default());
    let harness = harness_with_hooks(
        MuxConfig {
            max_batch_bytes: cap,
            ..MuxConfig::default()
        },
        Some(Arc::clone(&hooks)),
    )
    .await;

    // `MuxConfig::default()` leaves `async_open_ack` off, so this open takes
    // `open_awaited`, which never calls `fire_singleton` at all — the fence
    // count below is a baseline of zero because nothing has fired a singleton
    // yet, not because an admitted `OpenSlot` skipped a fence. That property
    // belongs to `an_admitted_open_slot_is_never_fenced` (`open_ack.rs`),
    // which drives the harness through `open_detached` instead.
    let (inlet, id) = harness.open(1, 1).await;
    harness.grant(id, 8);
    assert_eq!(
        hooks.fenced_count(),
        0,
        "baseline: opening a slot under the awaited-ack default never calls \
         fire_singleton, so nothing has fenced yet"
    );

    let oversized = rmp_serde::to_vec(&crate::streaming::frame::StreamFrame::Item(vec![
        7u8;
        cap * 2
    ]))
    .expect("encode oversized");
    inlet.send(oversized.clone()).expect("queue oversized");

    let batch = harness.next_batch().await;
    assert_eq!(batch.records[0].data, oversized);
    assert_eq!(
        hooks.fenced_count(),
        1,
        "a rendezvous record must fence its slot regardless of whether the \
         transport admitted it synchronously; only open_detached's eager \
         OpenSlot may skip the fence on that path"
    );
}

/// The next stream reuses a slot index while the receiver still waits for
/// the old stream's rendezvous record, and it opens and delivers.
///
/// Once the rendezvous record is admitted, the sender writes the terminal and
/// its `CloseSlot` and frees the index. The free list is last in, first out,
/// so the next stream this (peer, lane) opens takes that index, however many
/// slots are live. It collides if it opens before the receiver has the
/// rendezvous record; a pair with one stream at a time, as here, is the
/// simplest way to get there. The receiver resolves the rendezvous record
/// outside the ordered lane, so the close and the reopen both reach it first.
/// The receiver rejected that reopen as a slot collision: the producer saw
/// `ChannelClosed` and the consumer waited for its accept window to expire.
///
/// This drives the real batcher and gives its batches to a real ingress
/// table in that arrival order. Holding back the rendezvous batch stands in
/// for the pull that has not finished.
#[tokio::test(flavor = "multi_thread")]
async fn a_slot_reused_behind_a_rendezvous_record_opens_on_the_receiver() {
    use crate::streaming::messenger_mux::LaneIndex;
    use crate::streaming::messenger_mux::flow_control::slot_buffer_depth;
    use crate::streaming::messenger_mux::ingress::{DrainSignal, IngressRegistry, handle_batch};
    use crate::streaming::messenger_mux::lane_choice::LaneReservation;

    let cap = 256;
    let config = MuxConfig {
        max_batch_bytes: cap,
        ..MuxConfig::default()
    };
    let harness = harness(config.clone()).await;

    let ingress = IngressRegistry::default();
    let from = PeerLane::new(velo_ext::WorkerId::from_u64(1), LaneIndex::ZERO);
    let (wake, _wakes) = flume::unbounded();
    let bind = |session: u64| {
        let (tx, rx) = flume::bounded(slot_buffer_depth(config.initial_credit));
        ingress.register_bind(
            1,
            session,
            tx,
            Arc::new(DrainSignal::new(wake.clone())),
            LaneReservation::uncounted(LaneIndex::ZERO),
            tokio::time::Instant::now() + Duration::from_secs(60),
        );
        rx
    };
    let old_rx = bind(1);
    let new_rx = bind(2);
    let apply = |batch: &OwnedBatch| handle_batch(&ingress, &config, None, from, &batch.payload);

    let (old_inlet, old_open) = harness
        .open_credited_batch(1, 1, config.initial_credit)
        .await;
    apply(&old_open);
    let oversized = rmp_serde::to_vec(&crate::streaming::frame::StreamFrame::Item(vec![
        7u8;
        cap * 2
    ]))
    .expect("encode oversized");
    old_inlet.send(oversized.clone()).expect("queue oversized");
    old_inlet
        .send(cached_finalized().clone())
        .expect("queue terminal");

    let rendezvous = harness.next_batch().await;
    assert_eq!(rendezvous.records.len(), 1);
    assert_eq!(rendezvous.records[0].data, oversized);
    let terminal = harness.next_batch().await;
    let kinds: Vec<_> = terminal.records.iter().map(|r| r.kind).collect();
    assert_eq!(kinds, [RecordType::Data, RecordType::CloseSlot]);
    apply(&terminal);

    let (new_inlet, new_open) = harness
        .open_credited_batch(1, 2, config.initial_credit)
        .await;
    assert_eq!(
        new_open.records[0].slot.index(),
        old_open.records[0].slot.index(),
        "the sender reuses the freed index at once; without that this test \
         reproduces nothing"
    );
    let outcome = apply(&new_open);
    assert_eq!(
        outcome.replies,
        vec![],
        "the reopen must not be rejected as a slot collision"
    );
    new_inlet.send(item(1)).expect("queue record");
    apply(&harness.next_batch().await);
    assert_eq!(new_rx.try_recv().ok(), Some(item(1)));

    // The rendezvous pull finishes, and the old stream ends as it should.
    apply(&rendezvous);
    assert_eq!(
        old_rx.drain().collect::<Vec<_>>(),
        vec![oversized, cached_finalized().clone()]
    );
    assert!(old_rx.is_disconnected());
    assert_eq!(
        ingress.peer_bytes_used(from.peer),
        0,
        "the hold is released"
    );
}

/// A refusal's reply can wait in transit while its producer reuses the slot id.
/// The reply must stop only the session whose payload was refused.
#[tokio::test(flavor = "multi_thread")]
async fn a_delayed_payload_refusal_reply_spares_a_reused_slot() {
    use crate::streaming::messenger_mux::flow_control::slot_buffer_depth;
    use crate::streaming::messenger_mux::ingress::{DrainSignal, IngressRegistry, handle_batch};
    use crate::streaming::messenger_mux::lane_choice::LaneReservation;
    use crate::streaming::messenger_mux::{LaneIndex, SingletonRecord};

    let config = MuxConfig::default();
    let hooks = Arc::new(TestHooks::default());
    let harness = harness_with_hooks(config.clone(), Some(Arc::clone(&hooks))).await;
    let ingress = IngressRegistry::default();
    let from = PeerLane::new(velo_ext::WorkerId::from_u64(1), LaneIndex::ZERO);
    let (wake, _wakes) = flume::unbounded();
    let bind = |session: u64| {
        let (tx, rx) = flume::bounded(slot_buffer_depth(config.initial_credit));
        ingress.register_bind(
            1,
            session,
            tx,
            Arc::new(DrainSignal::new(wake.clone())),
            LaneReservation::uncounted(LaneIndex::ZERO),
            tokio::time::Instant::now() + Duration::from_secs(60),
        );
        rx
    };
    let apply = |batch: &OwnedBatch| handle_batch(&ingress, &config, None, from, &batch.payload);
    let old_rx = bind(1);
    let (old_inlet, old_open) = harness
        .open_credited_batch(1, 1, config.initial_credit)
        .await;
    let original = old_open.records[0].slot;
    apply(&old_open);
    let oversized = rmp_serde::to_vec(&crate::StreamFrame::Item(vec![7u8; 512 * 1024]))
        .expect("oversized item");
    old_inlet.send(oversized).expect("queue oversized");
    old_inlet
        .send(cached_finalized().clone())
        .expect("queue terminal");
    let unresolved = harness.next_batch().await;
    assert_eq!(unresolved.records.len(), 1);
    apply(&harness.next_batch().await);
    let error = rmp_serde::to_vec(&crate::StreamFrame::<()>::TransportError(
        "payload over limit".into(),
    ))
    .expect("error frame");
    let reply = ingress
        .refuse_record(
            from,
            &SingletonRecord {
                epoch: old_open.header.peer_epoch,
                slot: original,
                session: 1,
            },
            error.clone(),
            None,
            config.peer_byte_budget,
        )
        .expect("the refusal owes its producer a reply");
    assert_eq!(old_rx.try_recv().ok(), Some(error));
    assert_eq!(ingress.live_slots(from), 0);

    // Keep the reply in transit while 255 other streams complete at this index.
    for session in 2..=256 {
        let rx = bind(session);
        let (inlet, open) = harness
            .open_credited_batch(1, session, config.initial_credit)
            .await;
        assert_eq!(open.records[0].slot.index(), original.index());
        assert_eq!(apply(&open).opened, 1);
        inlet
            .send(cached_finalized().clone())
            .expect("queue terminal");
        assert_eq!(apply(&harness.next_batch().await).closed, 1);
        assert_eq!(rx.try_recv().ok(), Some(cached_finalized().clone()));
    }
    let replacement_rx = bind(257);
    let (replacement, open) = harness
        .open_credited_batch(1, 257, config.initial_credit)
        .await;
    assert_eq!(open.records[0].slot, original, "the full id wrapped");
    assert_eq!(apply(&open).opened, 1);
    replacement.send(item(7)).expect("replacement sends");
    apply(&harness.next_batch().await);
    assert_eq!(replacement_rx.try_recv().ok(), Some(item(7)));

    // Applied as the producer applies each kind of reply when it arrives.
    match reply {
        ReplyRecord::CloseSlot { slot, reason } => harness.handle.peer_closed(slot, reason),
        ReplyRecord::LifecycleSlot {
            slot,
            session_id,
            cancel,
        } => harness.handle.peer_stopped(slot, session_id, cancel),
        other => panic!("unexpected refusal reply: {other:?}"),
    }
    // Wait until the batcher has applied every control entry posted so far.
    // Do not wait for the run loop's barrier. This reply names the old
    // session, so the inbox drops it, and the wake it causes finds nothing
    // to apply and skips the barrier. Only the next probe tick, up to 5 s
    // later, reaches the barrier then.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while !harness.handle.control_settled(&hooks) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the batcher never applied the reply"
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let live = harness
        .handle
        .live_slots
        .load(std::sync::atomic::Ordering::Relaxed);
    assert_eq!(
        live, 1,
        "the old session's size-refusal reply closed the replacement after slot generation wrap"
    );
}
