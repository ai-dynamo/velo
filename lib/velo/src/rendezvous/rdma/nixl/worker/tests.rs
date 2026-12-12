// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

use futures::FutureExt;

use super::super::agent::TeardownStep;
use super::*;
use crate::rendezvous::rdma::RdmaBackend;
use crate::rendezvous::rdma::memory::{ArenaMemory, Layout};

fn read() -> BackendGet {
    BackendGet {
        peer: InstanceId::new_v4(),
        remote_addr: 0x1000,
        packed_key: Bytes::from_static(b"key"),
        local_region_id: 1,
        local_offset: 0,
        len: 4096,
        incarnation: 2,
        endpoint: Some(3),
    }
}

#[test]
fn the_worker_checks_both_addresses_and_the_whole_destination_before_post() {
    let req = read();
    assert_eq!(addresses(&req, 8192, 4096).unwrap(), (8192, 4096, 4096));
    for (offset, remote, len) in [
        (0, 0, 1),
        (0, 1, 0),
        (4096, 1, 1),
        (1, 1, 4096),
        (u64::MAX, 1, 1),
        (0, u64::MAX, 1),
    ] {
        let req = BackendGet {
            local_offset: offset,
            remote_addr: remote,
            len,
            ..read()
        };
        assert_eq!(addresses(&req, 8192, 4096), Err(RdmaError::OutOfRange));
    }
}

fn pages(size: usize) -> Arc<ArenaMemory> {
    Arc::new(ArenaMemory::map(Layout::of(size).unwrap()).unwrap())
}

/// A handle with no worker behind it. The test plays the worker on `rx`.
fn queue(slots: usize) -> (Handle, flume::Receiver<Command>) {
    let (tx, rx) = flume::bounded(slots);
    let handle = Handle {
        incarnation: 1,
        tx,
        flags: Arc::default(),
        stopped: CancellationToken::new(),
    };
    (handle, rx)
}

/// Peer changes come in bursts, and each used to queue its own Wake in
/// the GET queue. 128 of them filled it, and a GET then read by chunks.
#[test]
fn peer_changes_queue_at_most_one_wake() {
    let (handle, rx) = queue(WINDOW);
    for _ in 0..3 {
        handle.wake();
    }
    assert_eq!(rx.len(), 1);
    // The worker clears the flag when it takes the Wake.
    assert!(matches!(rx.try_recv(), Ok(Command::Wake)));
    handle.flags.woken.store(false, Ordering::Release);
    handle.wake();
    assert_eq!(rx.len(), 1);

    // A wake refused by a full queue leaves the flag clear, so the next
    // change can queue one once there is room.
    let (handle, rx) = queue(1);
    let (reply, _answer) = oneshot::channel();
    handle
        .tx
        .try_send(Command::Get(Read {
            req: read(),
            hold: Arc::new(()),
            reply,
        }))
        .unwrap();
    handle.wake();
    assert!(!handle.flags.woken.load(Ordering::Acquire));
    assert!(matches!(rx.try_recv(), Ok(Command::Get(_))));
    handle.wake();
    assert!(matches!(rx.try_recv(), Ok(Command::Wake)));
}

/// A GET once failed with "GET queue full" when the queue had no room, and
/// the read moved by chunks. It must wait for room, as the UCX ring does.
/// The full queue is the gate: nothing frees a slot until the test does.
#[tokio::test]
async fn a_get_waits_for_room_in_a_full_queue() {
    let (handle, rx) = queue(1);
    handle.wake();
    let hold: Keepalive = Arc::new(());
    let probe = Arc::downgrade(&hold);
    let mut get = std::pin::pin!(handle.get(read(), hold));
    assert!(get.as_mut().now_or_never().is_none());
    assert!(probe.upgrade().is_some(), "a waiting GET keeps its hold");

    assert!(matches!(rx.recv_async().await, Ok(Command::Wake)));
    assert!(get.as_mut().now_or_never().is_none());
    let Ok(Command::Get(queued)) = rx.try_recv() else {
        panic!("the GET took the free slot");
    };
    queued.reply.send(Ok(())).unwrap();
    assert_eq!(get.await, Ok(()));

    // A worker that stops drops the queue, which ends a wait for room.
    let (handle, rx) = queue(1);
    handle.wake();
    let get = handle.get(read(), Arc::new(()));
    drop(rx);
    assert_eq!(get.await, Err(RdmaError::ShuttingDown));
}

/// NIXL serializes a string as tag, native `size_t` length, bytes and `|`,
/// after the header `nixlSerDes|` (NIXL 1.6.0 `serdes.cpp`). The worker
/// reads the agent name this way before `load_remote_md` sees the metadata.
#[test]
fn the_agent_name_is_read_from_the_metadata_header() {
    fn metadata(name: &[u8], len: usize, end: &[u8]) -> Vec<u8> {
        let mut out = b"nixlSerDes|Agent".to_vec();
        out.extend_from_slice(&len.to_ne_bytes());
        out.extend_from_slice(name);
        out.extend_from_slice(end);
        out
    }
    let name = b"velo-1b1127b1-8e31-415f-b54e-3a4e153f2a17-0";
    let good = metadata(name, name.len(), b"|Conns...");
    assert_eq!(agent_name(&good), Some(&name[..]));
    for bad in [
        metadata(name, name.len(), b""),
        metadata(name, name.len(), b"Conns"),
        metadata(name, name.len() + 1, b"|"),
        metadata(name, usize::MAX, b"|"),
        good[..20].to_vec(),
        good.strip_prefix(b"nixlSerDes|").unwrap().to_vec(),
        Vec::new(),
    ] {
        assert_eq!(agent_name(&bad), None, "{bad:?}");
    }
}

/// An owner with one registered arena of `size` bytes, all `fill`.
struct Owner {
    backend: Arc<NixlBackend>,
    src: Arc<ArenaMemory>,
    key: Bytes,
}

impl Owner {
    async fn new(id: InstanceId, size: usize, fill: u8) -> Self {
        let backend = NixlBackend::new(id, None);
        let src = pages(size);
        // SAFETY: No registration or other access yet.
        unsafe { src.as_ptr().write_bytes(fill, src.len()) };
        let region = backend
            .map(src.addr(), src.len(), src.clone())
            .await
            .unwrap();
        Self {
            backend,
            src,
            key: region.packed_key,
        }
    }

    /// A GET of the whole arena into the start of the reader's.
    fn read(&self, peer: InstanceId, local_region_id: u64, endpoint: u64) -> BackendGet {
        BackendGet {
            peer,
            remote_addr: self.src.addr() as u64,
            packed_key: self.key.clone(),
            local_region_id,
            local_offset: 0,
            len: self.src.len() as u64,
            incarnation: self.backend.incarnation(),
            endpoint: Some(endpoint),
        }
    }
}

/// A reader's worker over `size` bytes, driven on the test's own thread.
fn reader(size: usize, peers: &Arc<Peers>) -> (Worker, Arc<ArenaMemory>, u64) {
    let dst = pages(size);
    let name = CString::new(format!("velo-test-reader-{}", uuid::Uuid::new_v4())).unwrap();
    let mut agent = Agent::new(&name, None).unwrap();
    let key = agent
        .register(dst.addr(), dst.len(), dst.clone(), Arc::default())
        .unwrap();
    let worker = Worker::new(agent, Arc::clone(peers), dst.addr(), dst.len());
    (worker, dst, xxh3_64(&key))
}

/// Post one READ and wait for it, as the worker's loop does.
fn finish(worker: &mut Worker, req: &BackendGet) -> Result<(), RdmaError> {
    let mut request = worker.post(req)?;
    let result = loop {
        if let Some(result) = worker.agent.poll(&mut request) {
            break result;
        }
        std::thread::yield_now();
    };
    result.and(worker.agent.release(&mut request))
}

fn register(peers: &Peers, id: InstanceId, incarnation: u64, endpoint: u64) {
    peers.registered.insert(
        id,
        Peer {
            incarnation,
            endpoint,
        },
    );
}

/// Drive the very same worker on this thread. Stop between post and poll
/// so even an immediate completion cannot make the cancellation test race.
#[tokio::test]
#[ignore = "needs libnixl_capi.so and the UCX plugin"]
async fn losing_the_caller_and_the_peer_keeps_the_read_until_completion() {
    finish_pending(false, 4096).await;
}

/// NIXL 1.6.0 cannot abort a READ. `release_xfer_req` cancels the UCX
/// request and returns success while the NIC can still write the
/// destination, so a teardown that released a posted READ and then
/// deregistered the arena could meet that write. Teardown must wait for
/// each READ to end, close every connection, then deregister. The READ is
/// 16 MiB, so it is still in flight when the stopped worker drops; the
/// order holds either way. The destination is read only after `run`
/// returns, when the agent and its progress thread are gone.
#[tokio::test]
#[ignore = "needs libnixl_capi.so and the UCX plugin"]
async fn shutdown_drains_a_posted_read_before_disconnect_and_deregistration() {
    finish_pending(true, 16 << 20).await;
}

async fn finish_pending(stopping: bool, size: usize) {
    let mut req = read();
    req.len = size as u64;
    let owner = NixlBackend::new(req.peer, None);
    let src = pages(size);
    // SAFETY: No registration or other access yet.
    unsafe { src.as_ptr().write_bytes(0x5a, src.len()) };
    let region = owner.map(src.addr(), src.len(), src.clone()).await.unwrap();
    req.incarnation = owner.incarnation();
    req.remote_addr = src.addr() as u64;

    let dst = pages(size);
    let name = CString::new(format!("velo-test-reader-{}", req.peer)).unwrap();
    let mut agent = Agent::new(&name, None).unwrap();
    let teardown = Arc::clone(&agent.teardown);
    let live = Arc::default();
    let key = agent
        .register(dst.addr(), dst.len(), dst.clone(), Arc::clone(&live))
        .unwrap();
    req.local_region_id = xxh3_64(&key);
    let peers = Arc::new(Peers::default());
    peers.registered.insert(
        req.peer,
        Peer {
            incarnation: req.incarnation,
            endpoint: 3,
        },
    );
    let mut worker = Worker::new(agent, peers, dst.addr(), dst.len());
    // Neither unrelated metadata nor a request from an earlier endpoint
    // can reach the native loader.
    assert!(matches!(worker.post(&req), Err(RdmaError::InvalidKey)));
    req.packed_key = region.packed_key;
    req.endpoint = Some(4);
    assert!(worker.post(&req).is_err());
    assert!(worker.remotes.is_empty());
    req.endpoint = Some(3);

    let (reply, answer) = oneshot::channel();
    let hold: Keepalive = Arc::new(());
    let probe = Arc::downgrade(&hold);
    let request = worker.post(&req).unwrap();
    worker.pending.push(Pending {
        request,
        read: Read { req, hold, reply },
    });
    drop(answer);
    if !stopping {
        worker.peers.registered.clear();
        assert!(worker.prune());
        assert_eq!(worker.remotes.len(), 1);
    }
    assert!(probe.upgrade().is_some());

    let (tx, rx) = flume::bounded(1);
    drop(tx);
    let flags = Flags::default();
    flags.stopping.store(stopping, Ordering::Release);
    worker.run(rx, &flags);
    assert!(probe.upgrade().is_none());
    assert_eq!(live.load(Ordering::Acquire), 0);
    assert_eq!(
        *teardown.lock(),
        [
            TeardownStep::Release(super::super::ffi::SUCCESS),
            TeardownStep::Invalidate,
            TeardownStep::Deregister,
            TeardownStep::Destroy,
        ]
    );
    // SAFETY: run drained the read and destroyed the agent before returning.
    let value = unsafe { std::slice::from_raw_parts(dst.as_ptr(), dst.len()) };
    assert!(value.iter().all(|byte| *byte == 0x5a));
    owner.shutdown().await;
    assert_eq!(owner.live_registrations(), Some(0));
}

/// A peer can hand over metadata that names another peer's agent. When
/// the rest of it failed to load, NIXL 1.6.0 dropped the named agent's
/// metadata and connection (`loadRemoteSections`), and every later GET
/// from that honest peer failed. The worker now reads the name first and
/// refuses metadata that is not the peer's own.
#[tokio::test]
#[ignore = "needs libnixl_capi.so and the UCX plugin"]
async fn a_bad_key_from_another_peer_leaves_a_connected_peer_alone() {
    let honest = InstanceId::new_v4();
    let owner = Owner::new(honest, 4096, 0x44).await;
    let peers = Arc::new(Peers::default());
    let (mut worker, dst, region) = reader(4096, &peers);
    register(&peers, honest, owner.backend.incarnation(), 1);
    let good = owner.read(honest, region, 1);
    assert_eq!(finish(&mut worker, &good), Ok(()));

    // The honest peer's own metadata, cut inside its memory section.
    let marker = b"MemSection|";
    let cut = owner
        .key
        .windows(marker.len())
        .position(|w| w == marker)
        .expect("NIXL MemSection marker")
        + marker.len();
    let forged = owner.key.slice(..cut);
    let other = InstanceId::new_v4();
    register(&peers, other, xxh3_64(&forged), 2);
    let bad = BackendGet {
        peer: other,
        packed_key: forged.clone(),
        incarnation: xxh3_64(&forged),
        ..owner.read(other, region, 2)
    };
    assert_eq!(worker.post(&bad).err(), Some(RdmaError::InvalidKey));

    // SAFETY: Each READ ended before finish returned.
    unsafe { dst.as_ptr().write_bytes(0, dst.len()) };
    assert_eq!(finish(&mut worker, &good), Ok(()));
    // SAFETY: As above.
    let value = unsafe { std::slice::from_raw_parts(dst.as_ptr(), dst.len()) };
    assert!(value.iter().all(|byte| *byte == 0x44));
    drop(worker);
    owner.backend.shutdown().await;
}

/// NIXL 1.6.0 forgets an agent's metadata even when invalidation reports
/// an error. Prune kept the remote on that error, so the peer's next
/// registration met the stale entry and every GET from it failed with
/// `InvalidKey`, for good. Here NIXL forgets the peer behind the worker's
/// back, as a failed load naming it once did.
#[tokio::test]
#[ignore = "needs libnixl_capi.so and the UCX plugin"]
async fn a_peer_nixl_already_forgot_is_pruned_and_connects_again() {
    let id = InstanceId::new_v4();
    let owner = Owner::new(id, 4096, 0x55).await;
    let peers = Arc::new(Peers::default());
    let (mut worker, _dst, region) = reader(4096, &peers);
    register(&peers, id, owner.backend.incarnation(), 1);
    assert_eq!(finish(&mut worker, &owner.read(id, region, 1)), Ok(()));
    let name = worker.remotes[&id].name.clone();
    worker.agent.invalidate(&name).unwrap();

    peers.registered.remove(&id);
    assert!(!worker.prune(), "no READ waits for this peer");
    assert!(worker.remotes.is_empty());
    register(&peers, id, owner.backend.incarnation(), 2);
    assert_eq!(finish(&mut worker, &owner.read(id, region, 2)), Ok(()));
    drop(worker);
    owner.backend.shutdown().await;
}

/// The observer puts a new registration in the table before it sets
/// `changed` and wakes the worker. A GET for the new registration that
/// came first met the old connection and failed with `InvalidKey`, so the
/// read moved by chunks. The GET must retire the old connection itself.
/// Here `changed` is never set, which holds the race open.
#[tokio::test]
#[ignore = "needs libnixl_capi.so and the UCX plugin"]
async fn a_get_for_a_new_registration_retires_the_old_connection() {
    let id = InstanceId::new_v4();
    let owner = Owner::new(id, 4096, 0x33).await;
    let peers = Arc::new(Peers::default());
    let (mut worker, _dst, region) = reader(4096, &peers);
    let teardown = Arc::clone(&worker.agent.teardown);
    register(&peers, id, owner.backend.incarnation(), 3);
    assert_eq!(finish(&mut worker, &owner.read(id, region, 3)), Ok(()));

    register(&peers, id, owner.backend.incarnation(), 4);
    assert_eq!(finish(&mut worker, &owner.read(id, region, 4)), Ok(()));
    assert!(!peers.changed.load(Ordering::Acquire));
    assert_eq!(worker.remotes[&id].peer.endpoint, 4);
    assert_eq!(
        *teardown.lock(),
        [
            TeardownStep::Release(super::super::ffi::SUCCESS),
            TeardownStep::Invalidate,
            TeardownStep::Release(super::super::ffi::SUCCESS),
        ]
    );
    drop(worker);
    owner.backend.shutdown().await;
}

/// More GETs at once than the queue holds. Each must read by RDMA: none
/// may fail because the queue was full.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs libnixl_capi.so and the UCX plugin"]
async fn a_burst_larger_than_the_queue_reads_every_get() {
    let id = InstanceId::new_v4();
    let owner = Owner::new(id, 4096, 0x7b).await;
    let advertised = owner
        .backend
        .advertise(velo_ext::PeerInfo::new(
            id,
            velo_ext::WorkerAddress::empty(),
        ))
        .unwrap();

    let reader = NixlBackend::new(InstanceId::new_v4(), None);
    let count = 2 * WINDOW + 16;
    let dst = pages(count * 4096);
    let region = reader
        .map(dst.addr(), dst.len(), dst.clone())
        .await
        .unwrap();
    crate::transports::PeerTableObserver::registered(reader.as_ref(), &advertised);
    let gets = (0..count).map(|i| {
        let req = BackendGet {
            local_offset: (i * 4096) as u64,
            endpoint: None,
            ..owner.read(id, region.backend_region_id, 0)
        };
        reader.get(req, Arc::new(()))
    });
    let results = futures::future::join_all(gets).await;
    reader.shutdown().await;
    owner.backend.shutdown().await;
    for (index, result) in results.into_iter().enumerate() {
        assert_eq!(result, Ok(()), "GET {index} of the burst");
    }
    // SAFETY: The reader's worker and agent are gone.
    let value = unsafe { std::slice::from_raw_parts(dst.as_ptr(), dst.len()) };
    assert!(value.iter().all(|byte| *byte == 0x7b));
}
