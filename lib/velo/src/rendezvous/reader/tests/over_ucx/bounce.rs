// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! The reader's half of bounce buffers. A heap read whose arena has no room
//! for the payload moves it through a few small registered buffers.

use super::*;

use crate::rendezvous::rdma::GRANULE;

/// The bounce buffer size of these tests, so a read of a few segments
/// stays small.
const S: usize = 64 << 10;

/// Three whole segments and one byte.
const LEN: usize = 3 * S + 1;

/// An owner, and a reader with bounce buffers of `S` bytes that `bounce`
/// can change further. The registry holds the reader's metrics.
async fn bounce_pair(
    bounce: impl FnOnce(crate::VeloBuilder) -> crate::VeloBuilder,
) -> (Pair, Registry) {
    let owner = ucx_node(None, RdmaConfig::default()).await;
    let registry = Registry::new();
    let metrics = Arc::new(VeloMetrics::register(&registry).expect("register metrics"));
    let reader = ucx_node_with(Some(metrics), RdmaConfig::default(), |builder| {
        bounce(builder.rdma_bounce_buffer_bytes(S as u64))
    })
    .await;
    (Pair::connect(owner, reader), registry)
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

/// A heap read whose arena has no room offers RDMA all the same, because
/// two reserve buffers are free, and moves the payload through them.
/// Segment j is read into buffer j mod 2, two GETs are posted at once, no
/// chunk is pulled, and the reserve is whole again after the read.
#[tokio::test(flavor = "multi_thread")]
async fn a_read_with_no_room_moves_through_the_bounce_buffers() {
    let (pair, registry) = bounce_pair(|builder| builder).await;
    let data = pattern(LEN);
    let handle = pair.stage_pinned(&data);
    let nic = FakeNic::install(&pair.reader, 1, []);
    let _full = fill_arena(&pair.reader, GRANULE);
    let reader = registry_of(&pair.reader);
    assert!(!reader.could_fit(LEN as u64));
    assert_eq!(reader.free_reserve(), 2);

    assert!(pair.read_heap(handle).await == data, "the bytes differ");
    let posted = nic.posted();
    let lens: Vec<u64> = posted.iter().map(|get| get.len).collect();
    assert_eq!(lens, [S as u64, S as u64, S as u64, 1]);
    for (j, get) in posted.iter().enumerate() {
        assert_eq!(get.remote_addr, posted[0].remote_addr + (j * S) as u64);
        assert_eq!(
            get.local_offset,
            posted[j % 2].local_offset,
            "segment {j} went to the wrong buffer"
        );
    }
    assert_ne!(posted[0].local_offset, posted[1].local_offset);
    assert_eq!(nic.max_open(), 2, "the GETs did not run two at a time");
    assert_eq!(pair.store().chunk_requests(), 0);
    assert_eq!(pair.dones(1).await, [(ReadOutcome::Read, Verdict::Alive)]);
    assert_eq!(paths(&registry, "bounce_reader"), 1.0);
    assert!(
        wait_until(T, || reader.free_reserve() == 2).await,
        "a reserve buffer stayed out"
    );
}

/// A read runs with the bounce buffers it could cut. With a reserve of one
/// buffer and no room for a temporary one, every segment goes through that
/// buffer, one GET at a time.
#[tokio::test(flavor = "multi_thread")]
async fn a_bounce_read_runs_with_the_buffers_it_could_cut() {
    let (pair, registry) = bounce_pair(|builder| builder.rdma_bounce_reserve_bytes(S as u64)).await;
    let data = pattern(LEN);
    let handle = pair.stage_pinned(&data);
    let nic = FakeNic::install(&pair.reader, 1, []);
    let _full = fill_arena(&pair.reader, GRANULE);

    assert!(pair.read_heap(handle).await == data, "the bytes differ");
    let posted = nic.posted();
    assert_eq!(posted.len(), 4);
    assert!(
        posted
            .iter()
            .all(|get| get.local_offset == posted[0].local_offset),
        "{posted:?}"
    );
    assert_eq!(nic.max_open(), 1);
    assert_eq!(paths(&registry, "bounce_reader"), 1.0);
}

/// With the arena full and every reserve buffer held, a heap read offers no
/// RDMA and reads by chunks. A read whose buffers are taken after the owner
/// answered with an arena place reads by chunks under the same attach,
/// with no GET.
#[tokio::test(flavor = "multi_thread")]
async fn a_read_with_no_room_and_no_bounce_buffer_goes_by_chunks() {
    let (pair, registry) = bounce_pair(|builder| builder).await;
    let data = pattern(LEN);
    let handle = pair.stage_pinned(&data);
    let nic = FakeNic::install(&pair.reader, 1, []);
    let _full = fill_arena(&pair.reader, GRANULE);
    let held = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let take_reserve = {
        let (reader, held) = (registry_of(&pair.reader), Arc::clone(&held));
        move || {
            let mut held = held.lock();
            while let Some(buf) = reader.alloc_bounce(S) {
                held.push(buf);
            }
        }
    };

    take_reserve();
    assert!(pair.read_heap(handle).await == data, "held before the read");
    assert_eq!(paths(&registry, "pool_exhausted"), 1.0);
    held.lock().clear();

    pair.store().on_attach_request(move |_| take_reserve());
    assert!(
        pair.read_heap(handle).await == data,
        "held after the answer"
    );
    assert_eq!(paths(&registry, "pool_exhausted"), 2.0);
    assert!(nic.posted().is_empty(), "{:?}", nic.posted());
    assert_eq!(pair.store().attach_requests(), 2);
    assert_eq!(
        pair.dones(2).await,
        [(ReadOutcome::Chunks, Verdict::Alive); 2]
    );
}

/// A bounce GET fails, and the read pulls every chunk from chunk 0 under
/// the same attach, once the GETs it posted let go of their buffers. The
/// failed segment lies in the second chunk, so a read that went on from it
/// would pull one chunk. GETs were posted, so the done is a read's done.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_bounce_get_reads_every_chunk_from_zero() {
    let (pair, registry) = bounce_pair(|builder| builder).await;
    let len = 10 * S + 1;
    let data = pattern(len);
    let handle = pair.stage_pinned(&data);
    let failed = 9;
    let steps = (0..failed).map(|_| Step::Forward).chain([Step::Fail]);
    let nic = FakeNic::install(&pair.reader, 1, steps);
    let _full = fill_arena(&pair.reader, GRANULE);
    let reader = registry_of(&pair.reader);
    assert!((failed * S) as u64 >= u64::from(DEFAULT_CHUNK_SIZE));

    assert!(pair.read_heap(handle).await == data, "the bytes differ");
    assert!(
        nic.answers()
            .iter()
            .any(|(index, answer)| *index == failed && answer.is_err()),
        "{:?}",
        nic.answers()
    );
    assert_eq!(
        pair.store().chunk_requests(),
        (len as u64).div_ceil(u64::from(DEFAULT_CHUNK_SIZE)),
        "the read did not pull every chunk"
    );
    assert_eq!(pair.store().attach_requests(), 1);
    assert_eq!(pair.dones(1).await, [(ReadOutcome::Read, Verdict::Alive)]);
    assert_eq!(paths(&registry, "get_failed"), 1.0);
    assert_eq!(paths(&registry, "bounce_reader"), 0.0);
    assert!(
        wait_until(T, || reader.free_reserve() == 2).await,
        "a reserve buffer stayed out"
    );
}

/// A caller that leaves while a bounce GET is held gets no answer. The read
/// keeps that GET's buffer until the GET lets go, posts nothing more, and
/// then sends an abandoned done.
#[tokio::test(flavor = "multi_thread")]
async fn a_bounce_read_whose_caller_left_keeps_its_buffer_until_the_get_ends() {
    let (pair, _registry) = bounce_pair(|builder| builder).await;
    let handle = pair.stage_pinned(&pattern(LEN));
    let gate = Gate::new();
    let nic = FakeNic::install(&pair.reader, 1, [Step::ForwardAfter(gate.clone())]);
    let _full = fill_arena(&pair.reader, GRANULE);
    let reader = registry_of(&pair.reader);

    let read = pair.spawn_read(handle, Destination::Heap).await;
    assert!(
        wait_until(T, || nic.answers().len() == 1).await,
        "the second GET never answered"
    );
    read.abort();
    let _ = read.await;
    assert!(
        !wait_until(Duration::from_millis(300), || reader.free_reserve() == 2
            || !pair.store().dones().is_empty())
        .await,
        "the buffer went back, or the done left, while its GET could write it"
    );

    gate.open();
    assert!(
        wait_until(T, || reader.free_reserve() == 2).await,
        "the buffers never went back"
    );
    assert_eq!(pair.dones(1).await[0].0, ReadOutcome::Abandoned);
    assert_eq!(
        nic.posted().len(),
        2,
        "the read posted after its caller left"
    );
}

/// With no reserve, a bounce read cuts temporary buffers from the arena's
/// free room, under the limit, and gives them back to the arena after.
#[tokio::test(flavor = "multi_thread")]
async fn temporary_bounce_buffers_go_back_to_the_arena() {
    let (pair, registry) = bounce_pair(|builder| builder.rdma_bounce_reserve_bytes(0)).await;
    let data = pattern(LEN);
    let handle = pair.stage_pinned(&data);
    let nic = FakeNic::install(&pair.reader, 1, []);
    let reader = registry_of(&pair.reader);
    let mut full = fill_arena(&pair.reader, S);
    full.truncate(full.len() - 2);
    assert!(!reader.could_fit(LEN as u64));
    assert_eq!(reader.free_reserve(), 0);

    assert!(pair.read_heap(handle).await == data, "the bytes differ");
    assert_eq!(nic.posted().len(), 4);
    assert_eq!(nic.max_open(), 2);
    assert_eq!(paths(&registry, "bounce_reader"), 1.0);
    assert!(
        wait_until(T, || reader.temporary_bytes() == 0).await,
        "a temporary buffer stayed out"
    );
    let room: Vec<_> = (0..2)
        .map(|_| reader.alloc_pinned(S).expect("the room came back"))
        .collect();
    assert_eq!(room.len(), 2);
}

/// The attach lapses while a bounce GET waits, and the GET then lands
/// another anchor's bytes, as it can once the owner reused the range. The
/// owner answers `Ended`, and the read fails with `AttachLapsed`, so those
/// bytes never reach the caller.
#[tokio::test(flavor = "multi_thread")]
async fn a_bounce_read_whose_attach_lapsed_fails() {
    let (pair, _registry) = bounce_pair(|builder| builder).await;
    let (handle, addr, _) = pair.stage_pinned_at(&pattern(LEN));
    let (_, other, _) = pair.stage_pinned_at(&vec![0xC3; LEN]);
    let gate = Gate::new();
    let redirect = Redirect {
        from: addr,
        to: other,
    };
    let nic = FakeNic::install(
        &pair.reader,
        1,
        [Step::Forward, Step::ReadOtherAfter(gate.clone(), redirect)],
    );
    let _full = fill_arena(&pair.reader, GRANULE);

    let read = pair.spawn_read(handle, Destination::Heap).await;
    assert!(wait_until(T, || nic.posted().len() >= 2).await);
    let store = pair.store();
    store
        .clock()
        .advance(store.attach_timeout() + Duration::from_secs(1));
    gate.open();

    let failure = read.await.expect("the read task").expect_err("a lapse");
    assert!(
        matches!(failure.error, ReadError::AttachLapsed(h) if h == handle),
        "{:?}",
        failure.error
    );
    let dones = pair.dones(1).await;
    assert_eq!(dones.len(), 1);
    assert_eq!(dones[0].1, Verdict::Ended);
}

/// The reader's worker shuts down during a bounce read. A GET answers
/// `ShuttingDown` before UCX is done with its buffer. The read keeps that
/// buffer until the GET lets go, pulls no chunk, sends an abandoned done,
/// and fails with a transport error.
#[tokio::test(flavor = "multi_thread")]
async fn a_shutting_down_bounce_get_keeps_its_buffer_until_it_lets_go() {
    let (pair, _registry) = bounce_pair(|builder| builder).await;
    let handle = pair.stage_pinned(&pattern(LEN));
    let gate = Gate::new();
    let nic = FakeNic::install(&pair.reader, 1, [Step::ShuttingDownHoldUntil(gate.clone())]);
    let _full = fill_arena(&pair.reader, GRANULE);
    let reader = registry_of(&pair.reader);

    let read = pair.spawn_read(handle, Destination::Heap).await;
    assert!(
        wait_until(T, || nic
            .answers()
            .iter()
            .any(|(_, answer)| matches!(answer, Err(RdmaError::ShuttingDown))))
        .await
    );
    assert!(
        !wait_until(Duration::from_millis(300), || reader.free_reserve() == 2
            || !pair.store().dones().is_empty())
        .await,
        "the buffer went back, or the done left, while the GET could write it"
    );

    gate.open();
    let failure = read
        .await
        .expect("the read task")
        .expect_err("a transport error");
    assert!(
        matches!(failure.error, ReadError::Transport { handle: h, .. } if h == handle),
        "{:?}",
        failure.error
    );
    assert_eq!(pair.store().chunk_requests(), 0);
    assert_eq!(pair.dones(1).await[0].0, ReadOutcome::Abandoned);
    assert!(
        wait_until(T, || reader.free_reserve() == 2).await,
        "the buffers never went back"
    );
}
