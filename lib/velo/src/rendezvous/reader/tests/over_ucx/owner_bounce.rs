// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! The owner's half of bounce buffers. An owner whose payload is on the
//! heap copies it, one chunk at a time, into a few registered buffers, and
//! the reader GETs each chunk from them.

use std::sync::atomic::AtomicBool;

use super::*;

use crate::rendezvous::handlers::holds::serve_attach;
use crate::rendezvous::protocol::RvAttachRequest;
use crate::rendezvous::rdma::GRANULE;

/// The bounce buffer size of these tests, so a read of a few chunks stays
/// small.
const S: usize = 64 << 10;

/// Three whole chunks and one byte.
const LEN: usize = 3 * S + 1;

/// An owner and a reader with bounce buffers of `S` bytes, each built
/// further by its own function. Returns the owner's metrics registry, then
/// the reader's.
async fn owner_bounce_pair(
    owner: impl FnOnce(crate::VeloBuilder) -> crate::VeloBuilder,
    reader: impl FnOnce(crate::VeloBuilder) -> crate::VeloBuilder,
) -> (Pair, Registry, Registry) {
    let (owner_metrics, owner_registry) = super::owner_metrics();
    let owner = ucx_node_with(Some(owner_metrics), RdmaConfig::default(), |builder| {
        owner(builder.rdma_bounce_buffer_bytes(S as u64))
    })
    .await;
    let (reader_metrics, reader_registry) = super::owner_metrics();
    let reader = ucx_node_with(Some(reader_metrics), RdmaConfig::default(), |builder| {
        reader(builder.rdma_bounce_buffer_bytes(S as u64))
    })
    .await;
    (
        Pair::connect(owner, reader),
        owner_registry,
        reader_registry,
    )
}

/// The default pair of these tests.
async fn pair() -> (Pair, Registry, Registry) {
    owner_bounce_pair(|builder| builder, |builder| builder).await
}

/// Take all of `velo`'s arena outside the reserve, in pieces of `piece`
/// bytes.
fn fill_arena(velo: &crate::Velo, piece: usize) -> Vec<PinnedBuf> {
    let registry = registry_of(velo);
    let mut taken = Vec::new();
    while let Ok(buf) = registry.alloc_pinned(piece) {
        taken.push(buf);
    }
    taken
}

/// Ask the owner for an attach on `handle` with an offer that takes
/// bounce buffers, as its handler answers one.
fn attach(pair: &Pair, handle: DataHandle, bounce: bool, draining: bool) -> AttachGrant {
    let request = RvAttachRequest {
        handle,
        rdma: Some(RdmaOffer {
            backends: vec!["ucx".to_string()],
            bounce,
        }),
        cached_arena: None,
    };
    serve_attach(pair.store(), &request, None, draining)
        .expect("an answer")
        .expect("a grant")
}

/// A grant with a bounce place on the heap anchor `handle`.
fn bounce_attach(pair: &Pair, handle: DataHandle) -> AttachGrant {
    let grant = attach(pair, handle, true, false);
    assert!(
        matches!(grant.place, Place::Bounce { .. }),
        "{:?}",
        grant.place
    );
    grant
}

/// Bytes `[i x S, (i + 1) x S)` of `data`, or what is left of it.
fn chunk(data: &Bytes, i: usize) -> Bytes {
    data.slice(i * S..((i + 1) * S).min(data.len()))
}

/// Test 2 of the plan. An owner keeps the payload on the heap, and a reader
/// with room reads it from the owner's two bounce buffers: chunk j from
/// buffer j mod 2, into its own offset of the destination. Each chunk costs
/// one fill and one copy at the owner and one GET. No chunk is pulled, and
/// the owner's buffers go back at the done.
#[tokio::test(flavor = "multi_thread")]
async fn a_heap_anchor_moves_through_the_owners_bounce_buffers() {
    let (pair, owner_paths, reader_paths) = pair().await;
    let data = pattern(LEN);
    let handle = pair.stage(data.clone());
    let nic = FakeNic::install(&pair.reader, 1, []);
    let owner = registry_of(&pair.owner);
    assert_eq!(owner.free_reserve(), 2);

    assert!(pair.read_heap(handle).await == data, "the bytes differ");
    let posted = nic.posted();
    let lens: Vec<u64> = posted.iter().map(|get| get.len).collect();
    assert_eq!(lens, [S as u64, S as u64, S as u64, 1]);
    assert_ne!(posted[0].remote_addr, posted[1].remote_addr);
    for (j, get) in posted.iter().enumerate() {
        assert_eq!(
            get.remote_addr,
            posted[j % 2].remote_addr,
            "chunk {j} came from the wrong buffer"
        );
        assert_eq!(
            get.local_offset,
            posted[0].local_offset + (j * S) as u64,
            "chunk {j} landed at the wrong offset"
        );
    }
    assert!(nic.max_open() <= 2, "{} GETs ran at once", nic.max_open());
    let store = pair.store();
    let mut fills = store.fill_requests();
    fills.sort_unstable_by_key(|&(_, chunk)| chunk);
    assert_eq!(fills, [(0, 0), (1, 1), (0, 2), (1, 3)]);
    assert_eq!(store.fill_copies(), 4);
    assert_eq!(store.chunk_requests(), 0);
    assert_eq!(store.attach_requests(), 1);
    assert_eq!(pair.dones(1).await, [(ReadOutcome::Read, Verdict::Alive)]);
    assert_eq!(paths(&owner_paths, "bounce_owner"), 1.0);
    assert_eq!(paths(&reader_paths, "bounce_owner"), 1.0);
    assert!(
        wait_until(T, || owner.free_reserve() == 2).await,
        "an owner buffer stayed out"
    );
}

/// A fill writes a buffer that a GET read, so the reader sends it only once
/// that GET let go of its buffer, not when it answered. A UCX worker that
/// shuts down answers before it is done with a GET. Here the first GET
/// answers and keeps its buffer, and the fill of chunk 2, which goes into
/// the same owner buffer, waits for it.
#[tokio::test(flavor = "multi_thread")]
async fn a_fill_waits_until_the_get_before_it_lets_go_of_its_buffer() {
    let (pair, _, _) = pair().await;
    let data = pattern(LEN);
    let handle = pair.stage(data.clone());
    let gate = Gate::new();
    let nic = FakeNic::install(&pair.reader, 1, [Step::ForwardHoldUntil(gate.clone())]);

    let read = pair.spawn_read(handle, Destination::Heap).await;
    assert!(
        wait_until(T, || nic.answers().len() == 2).await,
        "the first two GETs never answered"
    );
    assert!(
        !wait_until(Duration::from_millis(300), || {
            pair.store().fill_requests().contains(&(0, 2))
        })
        .await,
        "the fill of chunk 2 went before the GET of chunk 0 let go of its buffer"
    );

    gate.open();
    let read = read.await.expect("the read task").expect("the read");
    assert!(read.into_heap().expect("heap bytes") == data);
    assert_eq!(pair.store().fill_requests().len(), 4);
}

/// Test 4 of the plan. The reader stalls with a GET posted after its fill
/// answered. The attach passes its deadline, the sweep ends it, and its
/// buffers go back. Another transfer cuts the same ranges and writes other
/// bytes into them, and the stalled GET reads those bytes. The owner's
/// receipt answers `Ended`, so the read fails with `AttachLapsed` and never
/// returns the other bytes.
#[tokio::test(flavor = "multi_thread")]
async fn a_stalled_reader_whose_owner_buffer_was_reused_fails() {
    let (pair, _, _) = pair().await;
    let handle = pair.stage(pattern(LEN));
    let gate = Gate::new();
    let nic = FakeNic::install(
        &pair.reader,
        1,
        [Step::Forward, Step::ForwardAfter(gate.clone())],
    );
    let owner = registry_of(&pair.owner);

    let read = pair.spawn_read(handle, Destination::Heap).await;
    assert!(
        wait_until(T, || nic.posted().len() >= 2).await,
        "the second GET was never posted"
    );
    let store = pair.store();
    store
        .clock()
        .advance(store.attach_timeout() + Duration::from_secs(1));
    let _ = store.sweep_holds(store.clock().now());
    assert!(
        wait_until(T, || owner.free_reserve() == 2).await,
        "the ended attach kept its buffers"
    );
    let other: Vec<PinnedBuf> = (0..2)
        .map(|_| {
            let mut buf = owner.alloc_bounce(S).expect("a reserve buffer");
            buf.fill(0xEE);
            buf
        })
        .collect();

    gate.open();
    let failure = read.await.expect("the read task").expect_err("a lapse");
    assert!(
        matches!(failure.error, ReadError::AttachLapsed(h) if h == handle),
        "{:?}",
        failure.error
    );
    assert_eq!(
        store.dones().last().map(|done| done.1),
        Some(Verdict::Ended)
    );
    drop(other);
}

/// Test 5 of the plan, the refill rule. A buffer that took chunk 2 refuses
/// chunk 0, which comes before it, and still holds chunk 2. A fill of the
/// chunk the buffer holds answers at once and copies nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_fill_never_writes_over_a_later_chunk() {
    let (pair, _, _) = pair().await;
    let data = pattern(LEN);
    let handle = pair.stage(data.clone());
    let grant = bounce_attach(&pair, handle);
    let store = pair.store();
    let fill = |buffer, chunk| {
        store
            .fill(&handle, grant.attach_id, buffer, chunk)
            .expect("a live attach")
            .fill()
    };

    assert_eq!(fill(0, 0).await.expect("chunk 0"), S as u64);
    assert_eq!(fill(0, 2).await.expect("chunk 2"), S as u64);
    assert!(
        fill(0, 0).await.is_err(),
        "a fill of chunk 0 was served after chunk 2"
    );
    assert_eq!(
        store.bounce_bytes(&handle, grant.attach_id, 0),
        Some(chunk(&data, 2))
    );
    let copies = store.fill_copies();
    assert_eq!(fill(0, 2).await.expect("chunk 2 again"), S as u64);
    assert_eq!(
        store.fill_copies(),
        copies,
        "a fill of the chunk the buffer holds copied it again"
    );
}

/// Test 5 of the plan. A second fill of the chunk a copy is writing
/// answers only once that copy ended, and copies nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_second_fill_of_a_chunk_waits_for_its_copy() {
    let (pair, _, _) = pair().await;
    let data = pattern(LEN);
    let handle = pair.stage(data.clone());
    let grant = bounce_attach(&pair, handle);
    let store = pair.store();
    let (held, held_rx) = std::sync::mpsc::channel::<()>();
    let (release, release_rx) = std::sync::mpsc::channel::<()>();
    let release_rx = parking_lot::Mutex::new(release_rx);
    store.on_fill_copy(move |chunk| {
        if chunk == 1 {
            let _ = held.send(());
            let _ = release_rx.lock().recv();
        }
    });

    let id = grant.attach_id;
    let first = tokio::spawn(store.fill(&handle, id, 1, 1).expect("a live attach").fill());
    tokio::task::spawn_blocking(move || held_rx.recv())
        .await
        .expect("the wait")
        .expect("the copy started");
    let second = tokio::spawn(store.fill(&handle, id, 1, 1).expect("a live attach").fill());
    assert!(
        !wait_until(Duration::from_millis(300), || second.is_finished()).await,
        "a second fill answered while the first copy ran"
    );

    release.send(()).expect("the copy waits");
    assert_eq!(first.await.expect("task").expect("first"), S as u64);
    assert_eq!(second.await.expect("task").expect("second"), S as u64);
    assert_eq!(store.fill_copies(), 1);
    assert_eq!(store.bounce_bytes(&handle, id, 1), Some(chunk(&data, 1)));
}

/// Test 6 of the plan. A copy that panics leaves its buffer holding no
/// chunk, and unlocked. The next fill of that chunk copies it.
#[tokio::test(flavor = "multi_thread")]
async fn a_fill_after_a_failed_copy_copies_again() {
    let (pair, _, _) = pair().await;
    let data = pattern(LEN);
    let handle = pair.stage(data.clone());
    let grant = bounce_attach(&pair, handle);
    let store = pair.store();
    let failed = Arc::new(AtomicBool::new(false));
    let once = Arc::clone(&failed);
    store.on_fill_copy(move |_| {
        if !once.swap(true, Ordering::SeqCst) {
            panic!("an injected failure in a fill's copy");
        }
    });
    let fill = |chunk| {
        store
            .fill(&handle, grant.attach_id, 1, chunk)
            .expect("a live attach")
            .fill()
    };

    assert!(fill(1).await.is_err(), "the failed copy answered");
    assert!(failed.load(Ordering::SeqCst));
    assert_eq!(fill(1).await.expect("a second try"), S as u64);
    assert_eq!(
        store.bounce_bytes(&handle, grant.attach_id, 1),
        Some(chunk(&data, 1))
    );
}

/// Test 7 of the plan. An attach that lapsed, and that no sweep ended yet,
/// goes with its anchor when the owner drops its reference, and its
/// buffers go back.
#[tokio::test(flavor = "multi_thread")]
async fn the_owners_buffers_go_back_when_the_anchor_is_freed() {
    let (pair, _, _) = pair().await;
    let handle = pair.stage(pattern(LEN));
    let owner = registry_of(&pair.owner);
    let _grant = bounce_attach(&pair, handle);
    assert_eq!(owner.free_reserve(), 0);

    let store = pair.store();
    store
        .clock()
        .advance(store.attach_timeout() + Duration::from_secs(1));
    assert!(store.release_owner_hold(handle.id()), "the anchor stayed");
    assert_eq!(owner.free_reserve(), 2, "the freed anchor kept its buffers");
}

/// Test 7 of the plan. A done ends the attach while a fill copies into one
/// of its buffers. That buffer stays out until the copy ends, and the other
/// goes back at once.
#[tokio::test(flavor = "multi_thread")]
async fn a_fill_keeps_its_buffer_until_its_copy_ends() {
    let (pair, _, _) = pair().await;
    let handle = pair.stage(pattern(LEN));
    let grant = bounce_attach(&pair, handle);
    let owner = registry_of(&pair.owner);
    let store = pair.store();
    let (held, held_rx) = std::sync::mpsc::channel::<()>();
    let (release, release_rx) = std::sync::mpsc::channel::<()>();
    let release_rx = parking_lot::Mutex::new(release_rx);
    store.on_fill_copy(move |_| {
        let _ = held.send(());
        let _ = release_rx.lock().recv();
    });

    let fill = tokio::spawn(
        store
            .fill(&handle, grant.attach_id, 0, 0)
            .expect("a live attach")
            .fill(),
    );
    tokio::task::spawn_blocking(move || held_rx.recv())
        .await
        .expect("the wait")
        .expect("the copy started");
    let done = crate::rendezvous::store::holds::DoneRequest {
        outcome: ReadOutcome::Abandoned,
        drop_ref: None,
        source_quiet: true,
    };
    assert_eq!(
        store.done(&handle, grant.attach_id, done),
        Ok(Verdict::Alive)
    );
    assert_eq!(owner.free_reserve(), 1, "the copy's buffer went back");

    release.send(()).expect("the copy waits");
    fill.await.expect("task").expect("the fill");
    assert_eq!(owner.free_reserve(), 2, "the copy's buffer stayed out");
}

/// Test 12 of the plan. During the drain, a bounce offer for a heap anchor
/// gets chunks, as every new attach does, and cuts no buffer.
#[tokio::test(flavor = "multi_thread")]
async fn a_bounce_offer_during_the_drain_gets_chunks() {
    let (pair, owner_paths, _) = pair().await;
    let handle = pair.stage(pattern(LEN));
    let owner = registry_of(&pair.owner);

    let grant = attach(&pair, handle, true, true);
    assert_eq!(grant.place, Place::Chunked);
    assert_eq!(paths(&owner_paths, "draining"), 1.0);
    assert_eq!(owner.free_reserve(), 2);
}

/// Test 13 of the plan. An offer without `bounce`, as a reader built before
/// bounce buffers sends it, never gets a bounce place: a heap anchor goes
/// by chunks, as before.
#[tokio::test(flavor = "multi_thread")]
async fn an_offer_without_bounce_never_gets_a_bounce_place() {
    let (pair, owner_paths, _) = pair().await;
    let handle = pair.stage(pattern(LEN));
    let owner = registry_of(&pair.owner);

    let grant = attach(&pair, handle, false, false);
    assert_eq!(grant.place, Place::Chunked);
    assert_eq!(paths(&owner_paths, "not_pinned"), 1.0);
    assert_eq!(owner.free_reserve(), 2);
}

/// Test 10 of the plan. An owner with every bounce buffer held answers a
/// bounce offer with chunks, and counts why.
#[tokio::test(flavor = "multi_thread")]
async fn an_owner_with_no_bounce_buffer_answers_chunks() {
    let (pair, owner_paths, _) = owner_bounce_pair(
        |builder| builder.rdma_bounce_temporary_bytes(0),
        |builder| builder,
    )
    .await;
    let data = pattern(LEN);
    let handle = pair.stage(data.clone());
    let owner = registry_of(&pair.owner);
    let held: Vec<PinnedBuf> = std::iter::from_fn(|| owner.alloc_bounce(S)).collect();
    assert_eq!(held.len(), 2);

    assert!(pair.read_heap(handle).await == data, "the bytes differ");
    assert_eq!(paths(&owner_paths, "pool_exhausted"), 1.0);
    assert!(pair.store().fill_requests().is_empty());
    assert_eq!(pair.dones(1).await, [(ReadOutcome::Chunks, Verdict::Alive)]);
}

/// Test 3 of the plan, both halves. The owner's payload is on the heap and
/// the reader has no room for it either, so each chunk goes from an owner
/// buffer into a reader buffer, and from there to the output.
#[tokio::test(flavor = "multi_thread")]
async fn a_read_with_no_room_on_either_side_moves_through_both_sides_buffers() {
    let (pair, owner_paths, reader_paths) = pair().await;
    let data = pattern(LEN);
    let handle = pair.stage(data.clone());
    let nic = FakeNic::install(&pair.reader, 1, []);
    let _full = fill_arena(&pair.reader, GRANULE);
    let (owner, reader) = (registry_of(&pair.owner), registry_of(&pair.reader));
    assert!(!reader.could_fit(LEN as u64));

    assert!(pair.read_heap(handle).await == data, "the bytes differ");
    let posted = nic.posted();
    assert_eq!(posted.len(), 4);
    assert_ne!(posted[0].local_offset, posted[1].local_offset);
    for (j, get) in posted.iter().enumerate() {
        assert_eq!(get.remote_addr, posted[j % 2].remote_addr);
        assert_eq!(
            get.local_offset,
            posted[j % 2].local_offset,
            "chunk {j} went to the wrong reader buffer"
        );
    }
    assert_eq!(pair.store().fill_requests().len(), 4);
    assert_eq!(pair.store().chunk_requests(), 0);
    assert_eq!(pair.dones(1).await, [(ReadOutcome::Read, Verdict::Alive)]);
    assert_eq!(paths(&owner_paths, "bounce_owner"), 1.0);
    assert_eq!(paths(&reader_paths, "bounce_both"), 1.0);
    assert!(
        wait_until(T, || owner.free_reserve() == 2
            && reader.free_reserve() == 2)
        .await,
        "a buffer stayed out"
    );
}

/// Both halves cut the reader's buffers at the owner's size. A reader whose
/// reserve buffers are larger serves the owner's chunks from them. A reader
/// whose reserve buffers are smaller, and whose arena is full, cuts none,
/// and reads by chunks under the same attach.
#[tokio::test(flavor = "multi_thread")]
async fn both_halves_cut_the_readers_buffers_at_the_owners_size() {
    let data = pattern(LEN);

    let (larger, _, reader_paths) = owner_bounce_pair(
        |builder| builder,
        |builder| builder.rdma_bounce_buffer_bytes(2 * S as u64),
    )
    .await;
    let handle = larger.stage(data.clone());
    let _full = fill_arena(&larger.reader, GRANULE);
    assert!(larger.read_heap(handle).await == data, "the bytes differ");
    assert_eq!(paths(&reader_paths, "bounce_both"), 1.0);

    let (smaller, _, reader_paths) = owner_bounce_pair(
        |builder| builder,
        |builder| builder.rdma_bounce_buffer_bytes(S as u64 / 2),
    )
    .await;
    let handle = smaller.stage(data.clone());
    let _full = fill_arena(&smaller.reader, GRANULE);
    let owner = registry_of(&smaller.owner);
    assert!(smaller.read_heap(handle).await == data, "the bytes differ");
    assert_eq!(paths(&reader_paths, "pool_exhausted"), 1.0);
    assert!(smaller.store().fill_requests().is_empty());
    assert_eq!(smaller.store().chunk_requests(), 1);
    assert_eq!(
        smaller.dones(1).await,
        [(ReadOutcome::Chunks, Verdict::Alive)]
    );
    assert!(
        wait_until(T, || owner.free_reserve() == 2).await,
        "an owner buffer stayed out"
    );
}

/// Test 8 of the plan. A GET from an owner buffer fails, and the read pulls
/// every chunk from chunk 0 under the same attach, once its GETs let go of
/// the destination. GETs were posted, so the done is a read's done. The
/// owner's buffers go back at the done.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_get_from_an_owner_buffer_reads_every_chunk() {
    let (pair, _, reader_paths) = pair().await;
    let data = pattern(LEN);
    let handle = pair.stage(data.clone());
    let nic = FakeNic::install(&pair.reader, 1, [Step::Forward, Step::Fail]);
    let owner = registry_of(&pair.owner);

    assert!(pair.read_heap(handle).await == data, "the bytes differ");
    assert!(nic.answers().iter().any(|(_, answer)| answer.is_err()));
    assert_eq!(pair.store().chunk_requests(), 1);
    assert_eq!(pair.dones(1).await, [(ReadOutcome::Read, Verdict::Alive)]);
    assert_eq!(paths(&reader_paths, "get_failed"), 1.0);
    assert!(
        wait_until(T, || owner.free_reserve() == 2).await,
        "an owner buffer stayed out"
    );
}

/// Test 9 of the plan. A caller that leaves while a GET from an owner
/// buffer is held gets no answer. The read posts nothing more, keeps the
/// destination until the GET lets go, and then sends an abandoned done,
/// which gives the owner's buffers back.
#[tokio::test(flavor = "multi_thread")]
async fn a_read_whose_caller_left_gives_the_owners_buffers_back() {
    let (pair, _, _) = pair().await;
    let handle = pair.stage(pattern(LEN));
    let gate = Gate::new();
    let nic = FakeNic::install(&pair.reader, 1, [Step::ForwardAfter(gate.clone())]);
    let owner = registry_of(&pair.owner);

    let read = pair.spawn_read(handle, Destination::Heap).await;
    assert!(
        wait_until(T, || !nic.posted().is_empty()).await,
        "no GET was posted"
    );
    read.abort();
    let _ = read.await;
    assert!(
        !wait_until(Duration::from_millis(300), || !pair
            .store()
            .dones()
            .is_empty())
        .await,
        "the done left while a GET could write the destination"
    );

    gate.open();
    assert_eq!(pair.dones(1).await[0].0, ReadOutcome::Abandoned);
    assert!(
        wait_until(T, || owner.free_reserve() == 2).await,
        "an owner buffer stayed out"
    );
    assert!(
        nic.posted().len() <= 2,
        "the read posted after its caller left: {:?}",
        nic.posted()
    );
}
