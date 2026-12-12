// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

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

fn pages() -> Arc<ArenaMemory> {
    Arc::new(ArenaMemory::map(Layout::of(4096).unwrap()).unwrap())
}

/// Drive the very same worker on this thread. Stop between post and poll
/// so even an immediate completion cannot make the cancellation test race.
#[tokio::test]
#[ignore = "needs libnixl_capi.so and the UCX plugin"]
async fn losing_the_caller_and_the_peer_keeps_the_read_until_completion() {
    let mut req = read();
    let owner = NixlBackend::new(req.peer);
    let src = pages();
    // SAFETY: No registration or other access yet.
    unsafe { src.as_ptr().write_bytes(0x5a, src.len()) };
    let region = owner.map(src.addr(), src.len(), src.clone()).await.unwrap();
    req.incarnation = owner.incarnation();
    req.remote_addr = src.addr() as u64;

    let dst = pages();
    let mut agent = Agent::new(c"velo-test-reader").unwrap();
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
    worker.peers.registered.clear();
    assert!(worker.prune());
    assert_eq!(worker.remotes.len(), 1);
    assert!(probe.upgrade().is_some());

    let (tx, rx) = flume::bounded(1);
    drop(tx);
    worker.run(rx, &AtomicBool::new(false));
    assert!(probe.upgrade().is_none());
    assert_eq!(live.load(Ordering::Acquire), 0);
    // SAFETY: run drained the read and destroyed the agent before returning.
    let value = unsafe { std::slice::from_raw_parts(dst.as_ptr(), dst.len()) };
    assert!(value.iter().all(|byte| *byte == 0x5a));
    owner.shutdown().await;
    assert_eq!(owner.live_registrations(), Some(0));
}
