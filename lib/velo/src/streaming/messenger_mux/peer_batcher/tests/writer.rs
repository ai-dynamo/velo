// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Batch-sequence accounting in [`BatchWriter`].
//!
//! `batch_seq` is the receiver's only evidence that nothing was lost between two
//! batches: `note_batch_seq` meters the distance between what it expected and
//! what arrived. A sequence the writer reserves and then does not send would
//! read there as a batch that went missing, so every reserved sequence must
//! either reach the wire or be given back.
//!
//! Scope, stated plainly: this is an invariant of [`BatchWriter`], not a defect
//! the batcher can reach. Every batcher caller that meets a `None` from
//! `dispatch_singleton` fails the peer epoch immediately afterwards, and
//! `reset_epoch` restarts `batch_seq` at zero — so the refund is unobservable in
//! production today. The test drives the writer directly, which is the seam the
//! invariant lives at, and is what keeps a future caller that does *not* fail
//! the epoch honest.

use std::sync::Arc;

use super::super::writer::BatchWriter;
use super::support::{OwnedBatch, RECV_TIMEOUT, capture_pair};
use crate::observability::VeloMetrics;
use crate::observability::test_helpers::MetricSnapshot;
use crate::streaming::messenger_mux::protocol::{EncodeError, RecordType, SlotId};
use crate::streaming::messenger_mux::{LaneIndex, MuxConfig, PeerLane};

/// The epoch every batch here is stamped with. Any value; it only has to be
/// stable, so a batch from another test cannot be mistaken for one of these.
const EPOCH: u64 = 7;

/// Opens, at the order of magnitude the response plane runs at (~3k/s).
const OPENS: u32 = 1000;

/// Measure the whole synchronous send, including the eager cap lookup,
/// encoding, message builder and admission. Draining the wire ourselves
/// keeps the next send on the same fast path every time.
#[tokio::test]
async fn a_packed_primary_batch_stays_within_its_allocation_budget() {
    use crate::streaming::messenger_mux::test_support::{StallingTransport, stalling_address};
    use futures::FutureExt;

    let (transport, wire) = StallingTransport::new(tokio::runtime::Handle::current());
    let sender = crate::messenger::MessengerParts::new()
        .add_transport(transport)
        .build()
        .await
        .unwrap();
    let peer = velo_ext::InstanceId::new_v4();
    sender
        .register_peer(velo_ext::PeerInfo::new(peer, stalling_address()))
        .unwrap();
    let key = PeerLane::new(peer.worker_id(), LaneIndex::ZERO);
    let mut writer = BatchWriter::new(sender, key, MuxConfig::default(), None, EPOCH);
    for n in 0..8 {
        let (sent, allocations) = crate::test_alloc::allocations_in(|| {
            writer.ensure_batch();
            let batch = writer.encoder().unwrap();
            for id in 0..32 {
                batch.push_data(SlotId::from_raw(id), n, &[7; 32]).unwrap();
            }
            writer.flush().now_or_never()
        });
        sent.expect("synchronously admitted").unwrap();
        let (_, payload) = wire.try_recv().unwrap();
        assert_eq!(OwnedBatch::decode(&payload).records.len(), 32);
        // Five allocations once warm. The FIFO response arena can still
        // visit a new DashSet shard and allocate once on first use.
        if n >= 2 {
            assert!(
                allocations <= 6,
                "packed batch used {allocations} allocations"
            );
        }
    }
}

/// A refused encode must give its `batch_seq` back, and neither refusal arm
/// may meter a batch that was never sent.
///
/// [`BatchWriter::dispatch_singleton`] reserves the sequence before it knows
/// whether the record will encode, exactly as [`BatchWriter::flush`] does — and
/// `flush` gives the sequence back when the batch turns out to be empty. The
/// singleton path has the same duty on its encode-failure arm, asserted below
/// — see the module doc for why that is an invariant asserted here rather than
/// a gap production can currently reach. `dispatch_singleton` refunds on a
/// second arm too — `am_send_streaming` returning `Err` — but nothing here
/// drives it: `am_send_streaming`'s only implementation
/// (`AmSendBuilder::new_unchecked`) is infallible today, so that arm cannot be
/// reached without fabricating a failure production cannot produce. The
/// refund there is defensive, for whenever that stops being true.
#[tokio::test(flavor = "multi_thread")]
async fn open_slot_batch_seq_stays_contiguous_across_failures() {
    let (sender, capture, batches) = capture_pair().await;
    let key = PeerLane::new(capture.instance_id().worker_id(), LaneIndex::ZERO);
    let registry = prometheus::Registry::new();
    let metrics = VeloMetrics::register(&registry).expect("register metrics");
    let mut writer = BatchWriter::new(
        Arc::clone(&sender),
        key,
        MuxConfig::default(),
        Some(metrics.bind_mux()),
        EPOCH,
    );

    for n in 0..OPENS {
        // Every third open meets an encoder that refuses the record. Nothing
        // goes out, so the sequence it took is not a gap.
        if n % 3 == 0 {
            assert!(
                writer
                    .dispatch_singleton(|_| Err(EncodeError::BatchFull), None)
                    .is_none(),
                "a refused encode dispatches nothing"
            );
        }
        let slot = SlotId::from_raw(n);
        let fire = writer
            .dispatch_singleton(
                |encoder| encoder.push_open_slot(slot, 0, u64::from(n), 1),
                None,
            )
            .expect("the open dispatches");
        fire.await.expect("admitted");
    }

    let mut seen: Vec<u32> = Vec::with_capacity(OPENS as usize);
    for n in 0..OPENS {
        let payload = tokio::time::timeout(RECV_TIMEOUT, batches.recv_async())
            .await
            .unwrap_or_else(|_| panic!("timed out waiting for open {n}"))
            .expect("capture channel closed");
        let batch = OwnedBatch::decode(&payload);
        assert_eq!(batch.header.peer_epoch, EPOCH);
        assert_eq!(batch.records[0].kind, RecordType::OpenSlot);
        seen.push(batch.header.batch_seq);
    }

    let expected: Vec<u32> = (0..OPENS).collect();
    assert_eq!(
        seen, expected,
        "a sequence reserved by a dispatch that sent nothing must be given back, \
         or every failure reads at the peer as a batch that went missing"
    );

    let snapshot = MetricSnapshot::from_registry(&registry);
    assert_eq!(
        snapshot.counter("velo_streaming_mux_batches_total", &[("direction", "sent")]),
        f64::from(OPENS),
        "a refused encode dispatches nothing and must not meter a batch"
    );
    assert_eq!(
        snapshot.counter("velo_streaming_mux_rendezvous_singletons_total", &[]),
        0.0,
        "dispatch_singleton does not meter a rendezvous transfer itself; that \
         is `send_singleton`'s own call, one layer up, which this test never \
         reaches"
    );
}
