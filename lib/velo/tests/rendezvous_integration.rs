// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Integration tests for `velo::rendezvous` over TCP loopback.
//!
//! Two Velo instances exercising the chunked protocol end to end:
//! `register_data` on the owner, `get`/`metadata`/`detach`/`release` on the
//! consumer, and the transparent large-payload path over the top.
//!
//! The RDMA fast path has its own suite in `rendezvous_rdma.rs`, which needs
//! the `ucx` feature. Everything here is the path that is always available, and
//! it stays correct whether or not that feature is on.

#[path = "support/staged_fetch.rs"]
mod staged_fetch;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use staged_fetch::{Stall, stall_fetches};
use velo::transports::tcp::TcpTransportBuilder;
use velo::*;

// ---------------------------------------------------------------------------
// Helper: create two connected Velo instances over TCP
// ---------------------------------------------------------------------------

fn new_tcp_transport() -> Arc<velo::transports::tcp::TcpTransport> {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    Arc::new(
        TcpTransportBuilder::new()
            .from_listener(listener)
            .unwrap()
            .build()
            .unwrap(),
    )
}

struct VeloPair {
    owner: Velo,
    consumer: Velo,
}

impl VeloPair {
    async fn new() -> Self {
        Self::with_owner(Velo::builder()).await
    }

    /// A pair whose owner is built from `owner`.
    async fn with_owner(owner: VeloBuilder) -> Self {
        let t1 = new_tcp_transport();
        let t2 = new_tcp_transport();

        let owner = owner.add_transport(t1).build().await.unwrap();

        tokio::time::sleep(Duration::from_millis(100)).await;

        let consumer = Velo::builder().add_transport(t2).build().await.unwrap();

        tokio::time::sleep(Duration::from_millis(100)).await;

        consumer.register_peer(owner.peer_info()).unwrap();
        owner.register_peer(consumer.peer_info()).unwrap();

        tokio::time::sleep(Duration::from_millis(200)).await;

        Self { owner, consumer }
    }
}

// ---------------------------------------------------------------------------
// Test: small payload (single chunk)
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn test_rendezvous_small_payload_inline() {
    let pair = VeloPair::new().await;

    // There is no inline path: every payload is pulled chunk by chunk, and a
    // 1 KiB one is a single chunk. The size is here to exercise that boundary,
    // not to select a different code path.
    let payload = Bytes::from(vec![0xAB; 1024]); // 1 KiB
    let handle = pair.owner.register_data(payload.clone());

    // Consumer pulls via get()
    let (data, lease_id) = pair.consumer.get(handle).await.unwrap();
    assert_eq!(data.len(), 1024);
    assert!(data.iter().all(|&b| b == 0xAB));

    // Release
    pair.consumer.release(handle, lease_id).await.unwrap();
}

// ---------------------------------------------------------------------------
// Test: large payload (several chunks)
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn test_rendezvous_large_payload_chunked() {
    let pair = VeloPair::new().await;

    // Several chunks at the 512 KiB default, so the reassembly offsets matter.
    let size = 1024 * 1024; // 1 MiB
    let mut payload_vec = vec![0u8; size];
    // Write a pattern so we can verify integrity
    for (i, byte) in payload_vec.iter_mut().enumerate() {
        *byte = (i % 256) as u8;
    }
    let payload = Bytes::from(payload_vec.clone());
    let handle = pair.owner.register_data(payload);

    // Consumer pulls via get()
    let (data, lease_id) = pair.consumer.get(handle).await.unwrap();
    assert_eq!(data.len(), size);
    // Verify integrity
    for (i, &byte) in data.iter().enumerate() {
        assert_eq!(byte, (i % 256) as u8, "mismatch at offset {i}");
    }

    // Release
    pair.consumer.release(handle, lease_id).await.unwrap();
}

// ---------------------------------------------------------------------------
// Test: metadata query (no lock)
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn test_rendezvous_metadata() {
    let pair = VeloPair::new().await;

    let payload = Bytes::from(vec![0u8; 4096]);
    let handle = pair.owner.register_data(payload);

    // Consumer queries metadata
    let meta = pair.consumer.metadata(handle).await.unwrap();
    assert_eq!(meta.total_len, 4096);
    assert_eq!(meta.refcount, 1);
    assert!(!meta.pinned);
}

// ---------------------------------------------------------------------------
// Test: get_into with Vec<u8>
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn test_rendezvous_get_into_vec() {
    let pair = VeloPair::new().await;

    let payload = Bytes::from(vec![0xCD; 2048]);
    let handle = pair.owner.register_data(payload);

    // Consumer queries metadata first to know size
    let meta = pair.consumer.metadata(handle).await.unwrap();
    assert_eq!(meta.total_len, 2048);

    // Pull into pre-allocated Vec
    let mut buf = vec![0u8; meta.total_len as usize];
    let lease_id = pair.consumer.get_into(handle, &mut buf).await.unwrap();
    assert!(buf.iter().all(|&b| b == 0xCD));

    pair.consumer.release(handle, lease_id).await.unwrap();
}

// ---------------------------------------------------------------------------
// Test: get_into with BytesMut
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn test_rendezvous_get_into_bytesmut() {
    let pair = VeloPair::new().await;

    let payload = Bytes::from(vec![0xEF; 512]);
    let handle = pair.owner.register_data(payload);

    let mut buf = BytesMut::with_capacity(512);
    buf.resize(512, 0);
    let lease_id = pair.consumer.get_into(handle, &mut buf).await.unwrap();
    assert!(buf.iter().all(|&b| b == 0xEF));

    pair.consumer.release(handle, lease_id).await.unwrap();
}

// ---------------------------------------------------------------------------
// Test: detach then re-get (same handle, multiple reads)
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn test_rendezvous_detach_and_reget() {
    let pair = VeloPair::new().await;

    let payload = Bytes::from(vec![0x42; 128]);
    let handle = pair.owner.register_data(payload);

    // First get
    let (data1, lease_id1) = pair.consumer.get(handle).await.unwrap();
    assert_eq!(data1.len(), 128);
    assert!(data1.iter().all(|&b| b == 0x42));

    // Detach (release lock, keep handle alive)
    pair.consumer.detach(handle, lease_id1).await.unwrap();

    // Small delay to let the detach AM propagate
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Second get (same handle, should work because we detached, not released)
    let (data2, lease_id2) = pair.consumer.get(handle).await.unwrap();
    assert_eq!(data2.len(), 128);
    assert!(data2.iter().all(|&b| b == 0x42));

    // Now release
    pair.consumer.release(handle, lease_id2).await.unwrap();
}

// ---------------------------------------------------------------------------
// Test: ref counting with multiple consumers
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn test_rendezvous_ref_counting() {
    let pair = VeloPair::new().await;

    let payload = Bytes::from(vec![0x77; 256]);
    let handle = pair.owner.register_data(payload);

    // Increment refcount for a second consumer
    pair.consumer.ref_handle(handle).await.unwrap();

    // Verify refcount is now 2
    let meta = pair.consumer.metadata(handle).await.unwrap();
    assert_eq!(meta.refcount, 2);

    // First consumer gets and releases
    let (data1, lease_id1) = pair.consumer.get(handle).await.unwrap();
    assert_eq!(data1.len(), 256);
    pair.consumer.release(handle, lease_id1).await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Handle should still be alive (refcount was 2, now 1)
    let meta = pair.consumer.metadata(handle).await.unwrap();
    assert_eq!(meta.refcount, 1);

    // Second consumer gets and releases
    let (data2, lease_id2) = pair.consumer.get(handle).await.unwrap();
    assert_eq!(data2.len(), 256);
    pair.consumer.release(handle, lease_id2).await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Handle should be freed now (refcount 0, read_lock_count 0)
    let result = pair.consumer.metadata(handle).await;
    assert!(result.is_err(), "handle should be freed after all releases");
}

// ---------------------------------------------------------------------------
// Test: local fast-path (same worker)
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn test_rendezvous_local_fast_path() {
    let pair = VeloPair::new().await;

    let payload = Bytes::from(vec![0x99; 512]);
    let handle = pair.owner.register_data(payload.clone());

    // Owner itself does the get (local fast-path, no network)
    let (data, lease_id) = pair.owner.get(handle).await.unwrap();
    assert_eq!(data, payload);

    // Local metadata
    let meta = pair.owner.metadata(handle).await.unwrap();
    assert_eq!(meta.total_len, 512);

    // Local release
    pair.owner.release(handle, lease_id).await.unwrap();
}

/// The test helper checks the whole handle, as the owner's handlers do. A
/// handle with a staged payload's id and another length or owner names no
/// payload here. The helper once looked up the id alone, so a test could
/// pass for a handle the owner refuses.
#[tokio::test(flavor = "multi_thread")]
async fn staged_payload_len_checks_the_whole_handle() {
    let pair = VeloPair::new().await;
    let handle = pair.owner.register_data(Bytes::from_static(&[1, 2, 3]));
    assert_eq!(pair.owner.staged_payload_len(handle), Some(3));

    let edited = |edit: &dyn Fn(&mut serde_json::Value)| -> DataHandle {
        let mut wire = serde_json::to_value(handle).expect("encode");
        edit(&mut wire);
        serde_json::from_value(wire).expect("decode")
    };
    let longer = edited(&|wire| wire["len"] = 4.into());
    let elsewhere = edited(&|wire| {
        wire["owner"] = serde_json::to_value(pair.consumer.instance_id()).expect("owner");
    });
    for wrong in [longer, elsewhere] {
        assert!(
            pair.owner.metadata(wrong).await.is_err(),
            "the owner refuses {wrong}"
        );
        assert_eq!(pair.owner.staged_payload_len(wrong), None, "{wrong}");
    }
}

// ---------------------------------------------------------------------------
// Test: large payload get_into (chunked path with explicit buffer)
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn test_rendezvous_large_get_into() {
    let pair = VeloPair::new().await;

    // Exactly one chunk at the 512 KiB default: the boundary where chunk_count
    // is 1 rather than 2.
    let size = 512 * 1024;
    let mut payload_vec = vec![0u8; size];
    for (i, byte) in payload_vec.iter_mut().enumerate() {
        *byte = (i % 251) as u8; // prime modulus for pattern
    }
    let payload = Bytes::from(payload_vec.clone());
    let handle = pair.owner.register_data(payload);

    // Pull into Vec via get_into
    let mut buf = vec![0u8; size];
    let lease_id = pair.consumer.get_into(handle, &mut buf).await.unwrap();

    // Verify integrity
    for (i, &byte) in buf.iter().enumerate() {
        assert_eq!(byte, (i % 251) as u8, "mismatch at offset {i}");
    }

    pair.consumer.release(handle, lease_id).await.unwrap();
}

// ===========================================================================
// Transparent large payload tests
// ===========================================================================

// ---------------------------------------------------------------------------
// Test: transparent mode with unary handler (large payload auto-staged)
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn test_transparent_large_payload_unary() {
    let pair = VeloPair::new().await;

    // Register an echo handler on the owner
    let handler = Handler::unary_handler("echo", |ctx: Context| Ok(Some(ctx.payload))).build();
    pair.owner.register_handler(handler).unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Send a payload larger than the 256 KiB threshold — should be transparently
    // staged via rendezvous, then resolved on the receiver before the handler sees it.
    let size = 512 * 1024; // 512 KiB
    let mut payload_vec = vec![0u8; size];
    for (i, byte) in payload_vec.iter_mut().enumerate() {
        *byte = (i % 199) as u8;
    }
    let payload = Bytes::from(payload_vec);

    let response: Bytes = pair
        .consumer
        .unary("echo")
        .unwrap()
        .raw_payload(payload.clone())
        .instance(pair.owner.instance_id())
        .send()
        .await
        .unwrap();

    // The handler should have received the full payload transparently
    assert_eq!(response.len(), size);
    for (i, &byte) in response.iter().enumerate() {
        assert_eq!(byte, (i % 199) as u8, "mismatch at offset {i}");
    }
}

// ---------------------------------------------------------------------------
// Test: transparent mode with typed unary (large serialized payload)
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn test_transparent_large_payload_typed_unary() {
    use serde::{Deserialize, Serialize};

    #[derive(Serialize, Deserialize, PartialEq, Debug)]
    struct BigPayload {
        data: Vec<u8>,
    }

    let pair = VeloPair::new().await;

    // Register a typed echo handler
    let handler = Handler::typed_unary(
        "typed_echo",
        |ctx: TypedContext<BigPayload>| -> anyhow::Result<BigPayload> { Ok(ctx.input) },
    )
    .build();
    pair.owner.register_handler(handler).unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Create a payload that will exceed 256 KiB when serialized
    let big = BigPayload {
        data: vec![0xBB; 300 * 1024],
    };

    let response: BigPayload = pair
        .consumer
        .typed_unary::<BigPayload>("typed_echo")
        .unwrap()
        .payload(&big)
        .unwrap()
        .instance(pair.owner.instance_id())
        .send()
        .await
        .unwrap();

    assert_eq!(response.data.len(), big.data.len());
    assert!(response.data.iter().all(|&b| b == 0xBB));
}

// ---------------------------------------------------------------------------
// Test: small payloads still go inline (no rendezvous overhead)
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn test_transparent_small_payload_stays_inline() {
    let pair = VeloPair::new().await;

    let handler = Handler::unary_handler("echo", |ctx: Context| Ok(Some(ctx.payload))).build();
    pair.owner.register_handler(handler).unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;

    // 1 KiB — well under threshold, should NOT trigger rendezvous
    let payload = Bytes::from(vec![0xAA; 1024]);

    let response: Bytes = pair
        .consumer
        .unary("echo")
        .unwrap()
        .raw_payload(payload.clone())
        .instance(pair.owner.instance_id())
        .send()
        .await
        .unwrap();

    assert_eq!(response, payload);
}

// ---------------------------------------------------------------------------
// Test: transparent mode with fire-and-forget (am_send)
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn test_transparent_large_payload_am_send() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let pair = VeloPair::new().await;

    let received_len = Arc::new(AtomicUsize::new(0));
    let received_len_clone = received_len.clone();

    // Register a handler that records the received payload length
    let handler = Handler::am_handler("big_recv", move |ctx: Context| {
        received_len_clone.store(ctx.payload.len(), Ordering::SeqCst);
        Ok(())
    })
    .build();
    pair.owner.register_handler(handler).unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Send a large fire-and-forget payload
    let size = 512 * 1024;
    let payload = Bytes::from(vec![0xCC; size]);

    pair.consumer
        .am_send("big_recv")
        .unwrap()
        .raw_payload(payload)
        .instance(pair.owner.instance_id())
        .send()
        .await
        .unwrap();

    // Wait for the AM to be processed (includes async resolve + handler dispatch)
    tokio::time::sleep(Duration::from_millis(500)).await;

    assert_eq!(received_len.load(Ordering::SeqCst), size);
}

/// A draining owner still serves `get` on a staged handle: the pull serves a
/// payload that was staged before the drain. It refuses `ref_handle` and
/// `metadata`, because those start a new consumer, and that is new work.
#[tokio::test(flavor = "multi_thread")]
async fn a_draining_owner_serves_get_but_refuses_a_new_consumer() {
    let pair = VeloPair::new().await;
    let payload = Bytes::from(vec![0x5a; 1024 * 1024]);
    let handle = pair.owner.register_data(payload);
    pair.owner.begin_drain();

    assert!(
        pair.consumer.ref_handle(handle).await.is_err(),
        "a draining owner took a new reference"
    );
    assert!(
        pair.consumer.metadata(handle).await.is_err(),
        "a draining owner answered a metadata query"
    );
    let (data, lease) = pair
        .consumer
        .get(handle)
        .await
        .expect("a draining owner refused the pull of a staged payload");
    assert_eq!(data.len(), 1024 * 1024);
    pair.consumer.release(handle, lease).await.unwrap();
}

// ---------------------------------------------------------------------------
// An owner whose chunk metadata does not fit the size it states
// ---------------------------------------------------------------------------

/// Make `owner` answer every acquire with `chunk_count` chunks of
/// `chunk_size` bytes for a payload of `total_len` bytes, and every pull with
/// `chunk`. A buggy or hostile owner states these; nothing makes them agree.
fn answer_acquires_with(
    owner: &Velo,
    total_len: u64,
    chunk_size: u32,
    chunk_count: u32,
    chunk: &'static [u8],
) {
    use velo::test_helpers::{AcquireResponse, RvAcquireRequest};
    owner
        .messenger()
        .register_streaming_handler(
            Handler::typed_unary(
                "_rv_acquire",
                move |_ctx: TypedContext<RvAcquireRequest>| {
                    Ok(AcquireResponse::Ready {
                        lease_id: 1,
                        transfer_id: 1,
                        total_len,
                        chunk_size,
                        chunk_count,
                    })
                },
            )
            .build(),
        )
        .unwrap();
    owner
        .messenger()
        .register_streaming_handler(
            Handler::unary_handler("_rv_pull", move |_ctx| Ok(Some(Bytes::from_static(chunk))))
                .build(),
        )
        .unwrap();
}

/// A `get` from an owner whose chunks do not fit the size it states fails
/// with an error. It used to index past the buffer it had sized from
/// `total_len` and panic in the caller's task: three chunks of one byte for
/// a one-byte payload put the third chunk at offset 2 of a one-byte buffer.
#[tokio::test(flavor = "multi_thread")]
async fn a_get_refuses_chunks_that_do_not_fit_the_stated_size() {
    let pair = VeloPair::new().await;
    let handle = pair.owner.register_data(Bytes::from_static(b"x"));
    for (total_len, chunk_size, chunk_count, chunk) in [
        (1, 1, 3, &b"x"[..]),
        (1, 0, 1, &b"x"[..]),
        (8, 4, 2, &b"xyz"[..]),
        (8, 4, 2, &b"xyzwv"[..]),
    ] {
        answer_acquires_with(&pair.owner, total_len, chunk_size, chunk_count, chunk);
        let got = tokio::spawn({
            let consumer = pair.consumer.clone();
            async move { consumer.get(handle).await }
        })
        .await;
        let row = format!(
            "{chunk_count} chunks of {chunk_size} for {total_len} bytes, each {} bytes",
            chunk.len()
        );
        let outcome = got.unwrap_or_else(|panic| panic!("{row}: the get panicked: {panic}"));
        assert!(outcome.is_err(), "{row}: the get succeeded");
    }
}

/// A staged request whose owner sends chunks that do not fit its payload
/// gets an error reply, and does not wait out its timeout: the receiver's
/// fetch used to panic, and nothing answered the caller.
#[tokio::test(flavor = "multi_thread")]
async fn a_staged_request_from_an_owner_with_bad_chunks_gets_an_error() {
    let pair = VeloPair::new().await;
    pair.consumer
        .register_handler(Handler::unary_handler("echo", |ctx| Ok(Some(ctx.payload))).build())
        .unwrap();
    pair.owner
        .messenger()
        .available_handlers(pair.consumer.instance_id())
        .await
        .unwrap();
    pair.owner
        .messenger()
        .register_streaming_handler(
            Handler::unary_handler("_rv_chunk", |_ctx| Ok(Some(Bytes::from_static(b"x")))).build(),
        )
        .unwrap();

    let err = pair
        .owner
        .unary("echo")
        .unwrap()
        .raw_payload(Bytes::from(vec![0x5a; 512 * 1024]))
        .timeout(Duration::from_secs(5))
        .instance(pair.consumer.instance_id())
        .send()
        .await
        .expect_err("the payload cannot be fetched");
    assert!(
        err.downcast_ref::<RequestTimeout>().is_none(),
        "the receiver never answered: {err:#}"
    );
}

// ---------------------------------------------------------------------------
// Leases that the consumer cannot end
// ---------------------------------------------------------------------------

/// The owner's chunked lease deadline in the tests whose lease nobody can
/// end. It is short so that a test does not wait long. It is safe on a slow
/// host, because no live transfer in these tests has to outlast it.
const IDLE_LEASE: Duration = Duration::from_millis(200);

/// How long a test waits for its owner to reap a lease or free a slot.
const REAP_WAIT: Duration = Duration::from_secs(10);

/// Wait until `owner` has reaped `n` leases. Fail after [`REAP_WAIT`].
async fn wait_for_reaps(owner: &Velo, n: u64) {
    let reaped = tokio::time::timeout(REAP_WAIT, async {
        while owner.rendezvous_reaped_leases() < n {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(
        reaped.is_ok(),
        "the owner reaped {} of {n} leases",
        owner.rendezvous_reaped_leases()
    );
}

/// The owner lets go of `handle`, and the slot goes, so no lease holds it.
/// The reap may already have freed the slot: a reap drops one reference,
/// and the reader of these tests holds none, so it drops the owner's
/// (`store::tests::reaping_a_readers_lease_takes_the_owners_reference`).
/// `unregister_data` then finds nothing. This check does not depend on that
/// rule.
async fn freed_once_the_owner_lets_go(owner: &Velo, handle: DataHandle) {
    let _ = owner.unregister_data(handle);
    let freed = tokio::time::timeout(REAP_WAIT, async {
        while owner.metadata(handle).await.is_ok() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(
        freed.is_ok(),
        "a lease still holds the slot after the owner let go"
    );
}

/// Make `owner` grant each lease through its real `_rv_acquire` path and then
/// answer with an error, as it does when the answer is over the limit of the
/// transport it takes. The consumer never learns the lease id. Returns the
/// count of leases granted.
fn lose_acquire_answers(owner: &Velo) -> Arc<AtomicUsize> {
    use velo::test_helpers::{AcquireResponse, RvAcquireRequest};
    let granted = Arc::new(AtomicUsize::new(0));
    let count = granted.clone();
    // Weak: the handler lives on the owner's messenger.
    let node = owner.downgrade();
    owner
        .messenger()
        .register_streaming_handler(
            Handler::typed_unary(
                "_rv_acquire",
                move |ctx: TypedContext<RvAcquireRequest>| -> anyhow::Result<AcquireResponse> {
                    let node = node
                        .upgrade()
                        .ok_or_else(|| anyhow::anyhow!("owner dropped"))?;
                    node.serve_rv_acquire(&ctx.input, ctx.headers.as_ref())?;
                    count.fetch_add(1, Ordering::SeqCst);
                    anyhow::bail!("the acquire answer is lost")
                },
            )
            .build(),
        )
        .unwrap();
    granted
}

/// An owner that grants a lease whose answer never reaches the consumer reaps
/// the lease once no pull renews it. The consumer cannot end a lease it never
/// saw. Without a deadline, the lease would hold the payload until the owner
/// shuts down.
#[tokio::test(flavor = "multi_thread")]
async fn a_lease_whose_acquire_answer_is_lost_is_reaped() {
    let pair = VeloPair::with_owner(Velo::builder().chunked_lease_timeout(IDLE_LEASE)).await;
    let granted = lose_acquire_answers(&pair.owner);
    let handle = pair.owner.register_data(Bytes::from(vec![7; 4096]));

    let error = pair
        .consumer
        .get(handle)
        .await
        .expect_err("the consumer got an answer that was lost");
    assert!(error.to_string().contains("lost"), "{error:#}");
    assert_eq!(granted.load(Ordering::SeqCst), 1);

    wait_for_reaps(&pair.owner, 1).await;
    assert_eq!(pair.owner.rendezvous_detached_leases(), 0);
    freed_once_the_owner_lets_go(&pair.owner, handle).await;
}

/// A `get` cancelled after its `_rv_acquire` left and before the answer
/// arrived cannot end its lease, because it never learned the lease id. The
/// owner reaps the lease once no pull renews it. Here the owner holds the
/// acquire until the `get` is cancelled, and then grants the lease through
/// its real path.
#[tokio::test(flavor = "multi_thread")]
async fn a_get_cancelled_before_its_acquire_answer_has_its_lease_reaped() {
    let pair = VeloPair::with_owner(Velo::builder().chunked_lease_timeout(IDLE_LEASE)).await;
    let stall = Stall::new();
    stall_fetches(&pair.owner, &stall);
    let handle = pair.owner.register_data(Bytes::from(vec![7; 4096]));

    let read = tokio::spawn({
        let consumer = pair.consumer.clone();
        async move { consumer.get(handle).await }
    });
    tokio::time::timeout(REAP_WAIT, stall.entered.notified())
        .await
        .expect("the acquire did not reach the owner");
    read.abort();
    assert!(read.await.unwrap_err().is_cancelled());
    stall.gate.add_permits(1);

    wait_for_reaps(&pair.owner, 1).await;
    assert_eq!(stall.asked().len(), 1);
    assert_eq!(pair.owner.rendezvous_detached_leases(), 0);
    freed_once_the_owner_lets_go(&pair.owner, handle).await;
}

/// A process that replaced a handle's owner at the same address can receive
/// requests for that handle over a stale route. It refuses each one with
/// `NotMine`, rather than serve an anchor of its own. Ids once counted from 1
/// in every process, so the replacement could hold a slot with the old id.
/// An id the replacement never staged, in a handle that names it, gets
/// `NotFound`.
#[tokio::test(flavor = "multi_thread")]
async fn a_replacement_owner_refuses_the_old_owners_handle() {
    let pair = VeloPair::new().await;
    let replacement = Velo::builder()
        .add_transport(new_tcp_transport())
        .build()
        .await
        .unwrap();
    pair.consumer
        .register_peer(replacement.peer_info())
        .unwrap();
    replacement
        .register_peer(pair.consumer.peer_info())
        .unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;

    let old = pair.owner.register_data(Bytes::from(vec![1u8; 4096]));
    let own = replacement.register_data(Bytes::from(vec![2u8; 4096]));

    // Each request that names a handle, sent where a stale route sends it.
    for (name, body) in [
        ("_rv_metadata", serde_json::json!({ "handle": old })),
        ("_rv_acquire", serde_json::json!({ "handle": old })),
        ("_rv_ref", serde_json::json!({ "handle": old })),
        (
            "_rv_pull",
            serde_json::json!({ "handle": old, "transfer_id": 1, "chunk_index": 0 }),
        ),
    ] {
        let answer = pair
            .consumer
            .messenger()
            .unary_streaming(name)
            .raw_payload(Bytes::from(serde_json::to_vec(&body).unwrap()))
            .instance(replacement.instance_id())
            .send()
            .await;
        let err = answer.expect_err(name);
        assert!(
            err.to_string().contains("not to this instance"),
            "{name}: {err}"
        );
    }
    let meta = replacement.metadata(own).await.unwrap();
    assert_eq!(meta.refcount, 1, "the replacement's own anchor changed");

    // An id the replacement never staged, in a handle that names it.
    let mut unknown = serde_json::to_value(own).unwrap();
    unknown["id"] = serde_json::json!(uuid::Uuid::new_v4());
    let unknown: DataHandle = serde_json::from_value(unknown).unwrap();
    let err = pair.consumer.get(unknown).await.unwrap_err();
    assert!(err.to_string().contains("not found"), "{err}");
    let err = pair.consumer.metadata(unknown).await.unwrap_err();
    assert!(err.to_string().contains("not found"), "{err}");

    // The old owner still serves its handle.
    let (data, lease) = pair.consumer.get(old).await.unwrap();
    assert_eq!(data, Bytes::from(vec![1u8; 4096]));
    pair.consumer.release(old, lease).await.unwrap();
}
