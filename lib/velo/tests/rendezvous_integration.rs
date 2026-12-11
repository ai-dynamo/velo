// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Integration tests for `velo::rendezvous` over TCP loopback.
//!
//! Two Velo instances run the chunked read end to end: `data_anchor` and
//! `hand_off` on the owner, `get`, `take`, `ref_handle` and `release` on the
//! reader, and the transparent large-payload path over the top.
//!
//! The RDMA fast path has its own suite in `rendezvous_rdma.rs`, which needs
//! the `ucx` feature. Everything here is the path that is always available, and
//! it stays correct whether or not that feature is on.

#[path = "support/staged_fetch.rs"]
mod staged_fetch;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use staged_fetch::{Stall, released_within};
use velo::test_helpers::StagedHolds;
use velo::transports::tcp::TcpTransportBuilder;
use velo::*;

/// How long a handed-off reference lives in these tests. No test runs long
/// enough for a deadline to end one.
const TTL: Duration = Duration::from_secs(60);

/// How long a test waits for its owner to end an attach or free a payload.
const END_WAIT: Duration = Duration::from_secs(10);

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

/// A take with no time left keeps its reference on the owner too. The
/// remote take times out and gives the reference back, so the same take
/// on the owner must not read the payload and drop the reference.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_expired_take_budget_keeps_the_reference_locally_too() {
    let pair = VeloPair::new().await;
    let anchor = pair.owner.data_anchor(Bytes::from_static(b"deadline"));
    let owned = anchor.hand_off(TTL);
    let handle = anchor.handle();
    drop(anchor);
    let remote = pair
        .consumer
        .take(owned)
        .timeout(Duration::ZERO)
        .bytes()
        .await
        .unwrap_err();
    assert!(matches!(remote.error, ReadError::TimedOut(h) if h == handle));

    let local = pair
        .owner
        .take(remote.owned.unwrap())
        .timeout(Duration::ZERO)
        .bytes()
        .await;
    assert!(
        matches!(local, Err(TakeError { error: ReadError::TimedOut(h), owned: Some(_), .. }) if h == handle),
        "the local take should preserve the reference after the same timeout, got {local:?}"
    );
}

/// What holds `handle` at `owner`. Panics when nothing does.
fn holds(owner: &Velo, handle: DataHandle) -> StagedHolds {
    owner
        .staged_holds(handle)
        .unwrap_or_else(|| panic!("{handle} is not staged"))
}

/// Wait until what holds `handle` at `owner` passes `check`. Fail after
/// [`END_WAIT`] with what the owner held last. A chunked read returns its
/// bytes before its done leaves, so its attach and a take's reference end a
/// little after the read returns.
async fn wait_for_holds(
    owner: &Velo,
    handle: DataHandle,
    what: &str,
    check: impl Fn(&StagedHolds) -> bool,
) {
    let deadline = tokio::time::Instant::now() + END_WAIT;
    loop {
        let held = owner.staged_holds(handle);
        if held.as_ref().is_some_and(&check) {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "{what} never became true. The owner holds {held:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Whether `owner` frees `handle` within [`END_WAIT`].
async fn freed(owner: &Velo, handle: DataHandle) -> bool {
    released_within(owner, handle, END_WAIT).await
}

// ---------------------------------------------------------------------------
// Test: small payload (single chunk)
// ---------------------------------------------------------------------------

/// A read of a 1 KiB payload. The read leaves no attach behind, and the
/// owner's anchor still holds the payload.
#[tokio::test(flavor = "multi_thread")]
async fn test_rendezvous_small_payload_inline() {
    let pair = VeloPair::new().await;

    // There is no inline path: every payload is pulled chunk by chunk, and a
    // 1 KiB one is a single chunk. The size is here to exercise that boundary,
    // not to select a different code path.
    let payload = Bytes::from(vec![0xAB; 1024]); // 1 KiB
    let anchor = pair.owner.data_anchor(payload);
    let handle = anchor.handle();

    let data = pair.consumer.get(handle).bytes().await.unwrap();
    assert_eq!(data.len(), 1024);
    assert!(data.iter().all(|&b| b == 0xAB));

    wait_for_holds(&pair.owner, handle, "the read ended its attach", |held| {
        held.attaches == 0
    })
    .await;
    assert!(holds(&pair.owner, handle).owner);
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
    let anchor = pair.owner.data_anchor(Bytes::from(payload_vec));
    let handle = anchor.handle();

    let data = pair.consumer.get(handle).bytes().await.unwrap();
    assert_eq!(data.len(), size);
    // Verify integrity
    for (i, &byte) in data.iter().enumerate() {
        assert_eq!(byte, (i % 256) as u8, "mismatch at offset {i}");
    }

    wait_for_holds(&pair.owner, handle, "the read ended its attach", |held| {
        held.attaches == 0
    })
    .await;
}

// ---------------------------------------------------------------------------
// Test: two reads on one reference
// ---------------------------------------------------------------------------

/// A `get` holds no reference. Two of them read a payload that one
/// handed-off reference keeps, and the reference outlives both. A `take`
/// then reads it a third time and gives the reference up, which frees the
/// payload.
#[tokio::test(flavor = "multi_thread")]
async fn test_rendezvous_reget_on_one_reference() {
    let pair = VeloPair::new().await;

    let anchor = pair.owner.data_anchor(Bytes::from(vec![0x42; 128]));
    let owned = anchor.hand_off(TTL);
    drop(anchor);
    let handle = owned.handle();

    for read in 1..=2 {
        let data = pair.consumer.get(handle).bytes().await.unwrap();
        assert_eq!(data.len(), 128, "read {read}");
        assert!(data.iter().all(|&b| b == 0x42), "read {read}");
    }
    let held = holds(&pair.owner, handle);
    assert_eq!(
        (held.owner, held.refs),
        (false, 1),
        "a get changed the payload's references"
    );

    let data = pair.consumer.take(owned).bytes().await.unwrap();
    assert_eq!(data.len(), 128);
    assert!(
        freed(&pair.owner, handle).await,
        "the take left the payload staged"
    );
}

// ---------------------------------------------------------------------------
// Test: ref counting with multiple consumers
// ---------------------------------------------------------------------------

/// Each handed-off reference keeps the payload until it is given up. Two
/// references are taken, and the owner drops its anchor. The payload stays
/// after the first `take`, and goes after the second.
#[tokio::test(flavor = "multi_thread")]
async fn test_rendezvous_ref_counting() {
    let pair = VeloPair::new().await;

    let anchor = pair.owner.data_anchor(Bytes::from(vec![0x77; 256]));
    let handle = anchor.handle();
    let first = pair.consumer.ref_handle(handle, TTL).await.unwrap();
    let second = pair.consumer.ref_handle(handle, TTL).await.unwrap();
    drop(anchor);
    let held = holds(&pair.owner, handle);
    assert_eq!((held.owner, held.refs), (false, 2));

    let data = pair.consumer.take(first).bytes().await.unwrap();
    assert_eq!(data.len(), 256);
    wait_for_holds(
        &pair.owner,
        handle,
        "the first take gave up its reference",
        |held| held.refs == 1 && held.attaches == 0,
    )
    .await;

    let data = pair.consumer.take(second).bytes().await.unwrap();
    assert_eq!(data.len(), 256);
    assert!(
        freed(&pair.owner, handle).await,
        "the payload outlived its last reference"
    );
}

// ---------------------------------------------------------------------------
// Test: local fast-path (same worker)
// ---------------------------------------------------------------------------

/// The owner reads its own payload with no call. A heap payload comes back
/// shared, with no copy, and the read takes no attach. A local `take` gives
/// its reference up at once.
#[tokio::test(flavor = "multi_thread")]
async fn test_rendezvous_local_fast_path() {
    let pair = VeloPair::new().await;

    let payload = Bytes::from(vec![0x99; 512]);
    let anchor = pair.owner.data_anchor(payload.clone());
    let handle = anchor.handle();

    let data = pair.owner.get(handle).bytes().await.unwrap();
    assert_eq!(data, payload);
    assert_eq!(data.as_ptr(), payload.as_ptr(), "the local read copied");
    let held = holds(&pair.owner, handle);
    assert_eq!(
        (held.len, held.owner, held.refs, held.attaches),
        (512, true, 0, 0)
    );

    let owned = anchor.hand_off(TTL);
    drop(anchor);
    let data = pair.owner.take(owned).bytes().await.unwrap();
    assert_eq!(data, payload);
    assert_eq!(
        pair.owner.staged_payload_len(handle),
        None,
        "the local take left the payload staged"
    );
}

/// A read longer than its `max_len` is refused, at the owner and elsewhere,
/// because the handle carries its length. A refused take gives its
/// reference back, and the payload stays. A local read makes no call, so
/// only the builder's check can refuse it.
#[tokio::test(flavor = "multi_thread")]
async fn a_read_over_its_limit_is_refused_and_keeps_the_reference() {
    let pair = VeloPair::new().await;
    let anchor = pair.owner.data_anchor(Bytes::from(vec![3; 64]));
    let handle = anchor.handle();
    for (side, reader) in [("local", &pair.owner), ("remote", &pair.consumer)] {
        let error = reader
            .get(handle)
            .max_len(63)
            .bytes()
            .await
            .expect_err(side);
        assert!(
            matches!(
                error,
                ReadError::TooLarge {
                    len: 64,
                    limit: 63,
                    ..
                }
            ),
            "{side}: {error}"
        );

        let owned = reader.ref_handle(handle, TTL).await.unwrap();
        let refused = reader
            .take(owned)
            .max_len(63)
            .bytes()
            .await
            .expect_err(side);
        assert!(
            matches!(refused.error, ReadError::TooLarge { .. }),
            "{side}: {refused}"
        );
        let owned = refused
            .owned
            .expect("a refused take gives its reference back");
        assert_eq!(holds(&pair.owner, handle).refs, 1, "{side}");
        reader.release(owned).await.unwrap();
        assert_eq!(holds(&pair.owner, handle).refs, 0, "{side}");
    }
    assert!(holds(&pair.owner, handle).owner);
}

/// The test helpers check the whole handle, as the owner's handlers do. A
/// handle with a staged payload's id and another length or owner names no
/// payload here. The helper once looked up the id alone, so a test could
/// pass for a handle the owner refuses.
#[tokio::test(flavor = "multi_thread")]
async fn staged_payload_len_checks_the_whole_handle() {
    let pair = VeloPair::new().await;
    let anchor = pair.owner.data_anchor(Bytes::from_static(&[1, 2, 3]));
    let handle = anchor.handle();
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
            pair.owner.get(wrong).bytes().await.is_err(),
            "the owner refuses {wrong}"
        );
        assert_eq!(pair.owner.staged_payload_len(wrong), None, "{wrong}");
        assert_eq!(pair.owner.staged_holds(wrong), None, "{wrong}");
    }
}

// ---------------------------------------------------------------------------
// Test: a payload of exactly one chunk
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn test_rendezvous_exactly_one_chunk() {
    let pair = VeloPair::new().await;

    // Exactly one chunk at the 512 KiB default: the boundary where the chunk
    // count is 1 rather than 2.
    let size = 512 * 1024;
    let mut payload_vec = vec![0u8; size];
    for (i, byte) in payload_vec.iter_mut().enumerate() {
        *byte = (i % 251) as u8; // prime modulus for pattern
    }
    let anchor = pair.owner.data_anchor(Bytes::from(payload_vec));

    let data = pair.consumer.get(anchor.handle()).bytes().await.unwrap();

    // Verify integrity
    assert_eq!(data.len(), size);
    for (i, &byte) in data.iter().enumerate() {
        assert_eq!(byte, (i % 251) as u8, "mismatch at offset {i}");
    }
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

/// The drain gate refuses a new reference on the owner too. A remote
/// `ref_handle` is refused at the owner's transport, and the same call on
/// the owner itself must be refused as well, not mint a reference.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_gate_closes_public_ref_handle_on_the_owner_too() {
    let pair = VeloPair::new().await;
    let anchor = pair.owner.data_anchor(Bytes::from_static(b"held"));
    let handle = anchor.handle();
    pair.owner.begin_drain();

    assert!(pair.consumer.ref_handle(handle, TTL).await.is_err());
    assert_eq!(holds(&pair.owner, handle).refs, 0);
    let local = pair.owner.ref_handle(handle, TTL).await;
    assert!(
        local.is_err() && holds(&pair.owner, handle).refs == 0,
        "the same public call on the owner minted a reference during the drain"
    );
}

/// The handle migration guide keeps its anchor. A handle taken from an
/// anchor that is dropped at once names bytes that are already freed, and
/// the first read gets `NotFound`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_handle_migration_keeps_staged_bytes_alive() {
    let guide = include_str!("../../../docs/src/guides/migrate-rendezvous-handle.md");
    let owner = Velo::builder()
        .add_transport(new_tcp_transport())
        .build()
        .await
        .unwrap();
    let bytes = Bytes::from_static(b"example");
    let handle = owner.data_anchor(bytes.clone()).handle();
    assert!(matches!(owner.get(handle).bytes().await, Err(ReadError::NotFound(h)) if h == handle));

    let anchor = owner.data_anchor(bytes.clone());
    assert_eq!(owner.get(anchor.handle()).bytes().await.unwrap(), bytes);
    assert!(
        !guide.contains("velo.data_anchor(bytes).handle()"),
        "the guide recommends the expression that just returned NotFound"
    );
}

/// A draining owner still serves a read of a payload staged before the
/// drain. It refuses `ref_handle`, because a new reference is new work.
#[tokio::test(flavor = "multi_thread")]
async fn a_draining_owner_serves_get_but_refuses_a_new_reference() {
    let pair = VeloPair::new().await;
    let anchor = pair.owner.data_anchor(Bytes::from(vec![0x5a; 1024 * 1024]));
    let handle = anchor.handle();
    pair.owner.begin_drain();

    assert!(
        pair.consumer.ref_handle(handle, TTL).await.is_err(),
        "a draining owner took a new reference"
    );
    assert_eq!(holds(&pair.owner, handle).refs, 0);
    let data = pair
        .consumer
        .get(handle)
        .bytes()
        .await
        .expect("a draining owner refused the read of a staged payload");
    assert_eq!(data.len(), 1024 * 1024);
}

// ---------------------------------------------------------------------------
// An owner whose chunks do not fit the size it states
// ---------------------------------------------------------------------------

/// Make `owner` grant each attach through its real path, then state `len`
/// bytes in chunks of `chunk_size` in the answer, and answer every chunk
/// pull with `chunk`. A buggy or hostile owner states these, and nothing
/// makes them agree with the handle.
fn answer_attaches_with(owner: &Velo, len: u64, chunk_size: u32, chunk: &'static [u8]) {
    use velo::test_helpers::{Answer, AttachGrant, RvAttachRequest};
    // Weak: the handler lives on the owner's messenger.
    let node = owner.downgrade();
    owner
        .messenger()
        .register_streaming_handler(
            Handler::typed_unary(
                "_rv_attach",
                move |ctx: TypedContext<RvAttachRequest>| -> anyhow::Result<Answer<AttachGrant>> {
                    let node = node
                        .upgrade()
                        .ok_or_else(|| anyhow::anyhow!("owner dropped"))?;
                    let Ok(grant) = node.serve_rv_attach(&ctx.input)? else {
                        anyhow::bail!("the owner refused the attach");
                    };
                    let mut stated = serde_json::to_value(grant)?;
                    stated["len"] = len.into();
                    stated["chunk_size"] = chunk_size.into();
                    Ok(Ok(serde_json::from_value(stated)?))
                },
            )
            .build(),
        )
        .unwrap();
    owner
        .messenger()
        .register_streaming_handler(
            Handler::unary_handler("_rv_chunk", move |_ctx| Ok(Some(Bytes::from_static(chunk))))
                .build(),
        )
        .unwrap();
}

/// A `get` from an owner whose chunks do not fit the size it states fails
/// with an error, and ends its attach. A reader once sized its buffer from
/// the size the owner stated, and indexed past it, which panicked in the
/// caller's task: three chunks of one byte for a one-byte payload put the
/// third chunk at offset 2 of a one-byte buffer.
#[tokio::test(flavor = "multi_thread")]
async fn a_get_refuses_chunks_that_do_not_fit_the_stated_size() {
    let pair = VeloPair::new().await;
    let one = pair.owner.data_anchor(Bytes::from_static(b"x"));
    let eight = pair.owner.data_anchor(Bytes::from_static(b"abcdefgh"));
    for (anchor, len, chunk_size, chunk) in [
        (&one, 3, 1, &b"x"[..]),
        (&one, 1, 0, &b"x"[..]),
        (&eight, 8, 4, &b"xyz"[..]),
        (&eight, 8, 4, &b"xyzwv"[..]),
    ] {
        answer_attaches_with(&pair.owner, len, chunk_size, chunk);
        let handle = anchor.handle();
        let got = tokio::spawn({
            let consumer = pair.consumer.clone();
            async move { consumer.get(handle).bytes().await }
        })
        .await;
        let row = format!(
            "{len} bytes in chunks of {chunk_size} for a {}-byte handle, each chunk {} bytes",
            handle.len(),
            chunk.len()
        );
        let outcome = got.unwrap_or_else(|panic| panic!("{row}: the get panicked: {panic}"));
        let error = outcome.expect_err(&row);
        assert!(
            matches!(error, ReadError::Transport { .. }),
            "{row}: {error}"
        );
        wait_for_holds(&pair.owner, handle, &row, |held| held.attaches == 0).await;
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
// Attaches that the reader cannot end
// ---------------------------------------------------------------------------

/// The owner's attach timeout in the test whose attach only its deadline can
/// end. It is short, so that the test does not wait long, and long enough
/// that the test sees the attach before the deadline ends it.
const IDLE_ATTACH: Duration = Duration::from_secs(2);

/// The owner's attach timeout in the test whose attach a done must end. It
/// is longer than [`END_WAIT`], so the deadline cannot end the attach first.
const LONG_ATTACH: Duration = Duration::from_secs(30);

/// The owner drops its anchor, and the payload goes, so no hold is left.
async fn freed_once_the_owner_lets_go(owner: &Velo, anchor: DataAnchor) {
    let handle = anchor.handle();
    drop(anchor);
    assert!(
        freed(owner, handle).await,
        "a hold still keeps the payload after the owner let go"
    );
}

/// Make `owner` grant each attach through its real `_rv_attach` path and then
/// answer with an error, as it does when the answer is over the limit of the
/// route it takes. The reader never learns the attach id. Returns the count
/// of attaches granted.
fn lose_attach_answers(owner: &Velo) -> Arc<AtomicUsize> {
    use velo::test_helpers::{Answer, AttachGrant, RvAttachRequest};
    let granted = Arc::new(AtomicUsize::new(0));
    let count = granted.clone();
    // Weak: the handler lives on the owner's messenger.
    let node = owner.downgrade();
    owner
        .messenger()
        .register_streaming_handler(
            Handler::typed_unary(
                "_rv_attach",
                move |ctx: TypedContext<RvAttachRequest>| -> anyhow::Result<Answer<AttachGrant>> {
                    let node = node
                        .upgrade()
                        .ok_or_else(|| anyhow::anyhow!("owner dropped"))?;
                    if node.serve_rv_attach(&ctx.input)?.is_ok() {
                        count.fetch_add(1, Ordering::SeqCst);
                    }
                    anyhow::bail!("the attach answer is lost")
                },
            )
            .build(),
        )
        .unwrap();
    granted
}

/// An owner that grants an attach whose answer never reaches the reader ends
/// the attach at its deadline. The reader cannot end an attach it never saw,
/// and nothing renews it. The sweep never ends a reference, so the owner's
/// anchor still holds the payload, and only the owner's drop frees it.
#[tokio::test(flavor = "multi_thread")]
async fn an_attach_whose_answer_is_lost_expires() {
    let pair = VeloPair::with_owner(Velo::builder().rendezvous_attach_timeout(IDLE_ATTACH)).await;
    let granted = lose_attach_answers(&pair.owner);
    let anchor = pair.owner.data_anchor(Bytes::from(vec![7; 4096]));
    let handle = anchor.handle();

    let error = pair
        .consumer
        .get(handle)
        .bytes()
        .await
        .expect_err("the reader got an answer that was lost");
    assert!(error.to_string().contains("lost"), "{error:#}");
    assert_eq!(granted.load(Ordering::SeqCst), 1);
    assert_eq!(
        holds(&pair.owner, handle).attaches,
        1,
        "something but the deadline ended the attach"
    );

    wait_for_holds(&pair.owner, handle, "the attach expired", |held| {
        held.attaches == 0
    })
    .await;
    assert!(
        holds(&pair.owner, handle).owner,
        "the expiry took the owner's hold"
    );
    freed_once_the_owner_lets_go(&pair.owner, anchor).await;
}

/// Stall each `_rv_attach` at `owner` until `stall.gate` gives a permit, then
/// grant it through the owner's real path. Returns the count of attaches
/// granted, which `staged_fetch::stall_fetches` does not keep.
fn stall_then_grant(owner: &Velo, stall: &Stall) -> Arc<AtomicUsize> {
    use velo::test_helpers::RvAttachRequest;
    let granted = Arc::new(AtomicUsize::new(0));
    let count = granted.clone();
    // Weak: the handler lives on the owner's messenger.
    let node = owner.downgrade();
    let (entered, gate) = (stall.entered.clone(), stall.gate.clone());
    owner
        .messenger()
        .register_streaming_handler(
            Handler::typed_unary_async("_rv_attach", move |ctx: TypedContext<RvAttachRequest>| {
                let (node, entered, gate) = (node.clone(), entered.clone(), gate.clone());
                let count = count.clone();
                async move {
                    entered.notify_one();
                    gate.acquire().await?.forget();
                    let node = node
                        .upgrade()
                        .ok_or_else(|| anyhow::anyhow!("owner dropped"))?;
                    let answer = node.serve_rv_attach(&ctx.input)?;
                    if answer.is_ok() {
                        count.fetch_add(1, Ordering::SeqCst);
                    }
                    Ok(answer)
                }
            })
            .build(),
        )
        .unwrap();
    granted
}

/// A `get` whose caller leaves before the attach's answer arrives still ends
/// the attach. The read's own task waits for the answer and sends a done,
/// because the caller cannot end an attach it never saw. Here the owner
/// holds the attach until the caller is gone, and then grants it through its
/// real path. Its deadline is past the test's wait, so only a done can end
/// it in time. The owner's hold survives.
#[tokio::test(flavor = "multi_thread")]
async fn a_get_cancelled_before_its_attach_answer_ends_the_attach() {
    let pair = VeloPair::with_owner(Velo::builder().rendezvous_attach_timeout(LONG_ATTACH)).await;
    let stall = Stall::new();
    let granted = stall_then_grant(&pair.owner, &stall);
    let anchor = pair.owner.data_anchor(Bytes::from(vec![7; 4096]));
    let handle = anchor.handle();

    let read = tokio::spawn({
        let consumer = pair.consumer.clone();
        async move { consumer.get(handle).bytes().await }
    });
    tokio::time::timeout(END_WAIT, stall.entered.notified())
        .await
        .expect("the attach did not reach the owner");
    read.abort();
    assert!(read.await.unwrap_err().is_cancelled());
    stall.gate.add_permits(1);

    let deadline = tokio::time::Instant::now() + END_WAIT;
    while granted.load(Ordering::SeqCst) == 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the owner never granted the attach"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    wait_for_holds(
        &pair.owner,
        handle,
        "the read's task ended its attach",
        |held| held.attaches == 0,
    )
    .await;
    assert!(
        holds(&pair.owner, handle).owner,
        "the done took the owner's hold"
    );
    freed_once_the_owner_lets_go(&pair.owner, anchor).await;
}

/// A process that replaced a handle's owner at the same address can receive
/// requests for that handle over a stale route. It refuses each one with
/// `NotMine`, rather than serve an anchor of its own. Ids once counted from 1
/// in every process, so the replacement could hold an anchor with the old id.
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

    let old = pair.owner.data_anchor(Bytes::from(vec![1u8; 4096]));
    let own = replacement.data_anchor(Bytes::from(vec![2u8; 4096]));
    let hold = uuid::Uuid::new_v4();
    let old_wire = serde_json::to_value(old.handle()).unwrap();
    let send = |name: &'static str, body: serde_json::Value| {
        pair.consumer
            .messenger()
            .unary_streaming(name)
            .raw_payload(Bytes::from(serde_json::to_vec(&body).unwrap()))
            .instance(replacement.instance_id())
            .send()
    };

    // Each typed request that names the handle, sent where a stale route
    // sends it. The refusal travels in the answer.
    let this = serde_json::to_value(replacement.instance_id()).unwrap();
    for (name, body) in [
        ("_rv_attach", serde_json::json!({ "handle": old_wire })),
        (
            "_rv_done",
            serde_json::json!({ "handle": old_wire, "attach_id": hold, "outcome": "Abandoned" }),
        ),
        (
            "_rv_ref_add",
            serde_json::json!({ "handle": old_wire, "ttl_ms": 1000 }),
        ),
        (
            "_rv_ref_drop",
            serde_json::json!({ "handle": old_wire, "ref_id": hold }),
        ),
        (
            "_rv_ref_renew",
            serde_json::json!({ "handle": old_wire, "ref_id": hold, "ttl_ms": 1000 }),
        ),
        (
            "_rv_renew",
            serde_json::json!({
                "owner": old_wire["owner"],
                "entries": [{ "anchor": old_wire["id"], "attach": hold }],
            }),
        ),
    ] {
        let answer = send(name, body).await.expect(name);
        let answer: serde_json::Value = serde_json::from_slice(&answer).unwrap();
        assert_eq!(answer["Err"]["NotMine"]["this"], this, "{name}: {answer}");
    }
    // A chunk answers with its bytes, so its refusal is an error reply.
    let err = send(
        "_rv_chunk",
        serde_json::json!({ "handle": old_wire, "attach_id": hold, "chunk_index": 0 }),
    )
    .await
    .expect_err("_rv_chunk");
    assert!(
        err.to_string().contains("not to this instance"),
        "_rv_chunk: {err}"
    );
    let held = holds(&replacement, own.handle());
    assert_eq!(
        (held.owner, held.refs, held.attaches),
        (true, 0, 0),
        "the replacement's own anchor changed"
    );

    // An id the replacement never staged, in a handle that names it.
    let mut unknown = serde_json::to_value(own.handle()).unwrap();
    unknown["id"] = serde_json::json!(uuid::Uuid::new_v4());
    let unknown: DataHandle = serde_json::from_value(unknown).unwrap();
    let err = pair.consumer.get(unknown).bytes().await.unwrap_err();
    assert!(matches!(err, ReadError::NotFound(_)), "{err}");
    let err = pair.consumer.ref_handle(unknown, TTL).await.unwrap_err();
    assert!(err.to_string().contains("not staged"), "{err}");

    // The old owner still serves its handle.
    let data = pair.consumer.get(old.handle()).bytes().await.unwrap();
    assert_eq!(data, Bytes::from(vec![1u8; 4096]));
}
