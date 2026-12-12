// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! The hold handlers, called without a transport. The store's own tests
//! cover the hold rules. These cover what each handler decodes, answers and
//! refuses, and how the attach answer is sized.
//!
//! What each handler answers for a handle it cannot serve:
//!
//! | Handler | Another instance's handle | No live anchor with this id and length |
//! |---|---|---|
//! | `_rv_attach` | `Err(NotMine)` | `Err(NotFound)` |
//! | `_rv_renew` | `Err(NotMine)` for the whole batch | the entry is in `ended` |
//! | `_rv_done` | `Err(NotMine)` | `Ok(Unknown)`, or the verdict of a receipt |
//! | `_rv_chunk` | an error reply | an error reply: the attach has ended |
//! | `_rv_ref_add` | `Err(NotMine)` | `Err(NotFound)` |
//! | `_rv_ref_drop` | `Err(NotMine)` | `Ok(())`: a missing reference counts as dropped |
//! | `_rv_ref_renew` | `Err(NotMine)` | `Ok(Ended)` |

use super::*;

use std::time::Duration;

use bytes::Bytes;
use velo_ext::InstanceId;

use crate::rendezvous::DataHandle;
use crate::rendezvous::handle::new_anchor_id;
use crate::rendezvous::protocol::{
    AttachGrant, Place, ReadOutcome, RefGrant, RefRenewal, Refusal, RenewAnswer, RenewEntry,
    RvAttachRequest, RvChunkRequest, RvDoneRequest, RvRefAddRequest, RvRefDropRequest,
    RvRefRenewRequest, RvRenewRequest, Verdict,
};
use crate::rendezvous::store::holds::{HoldId, new_hold_id};
use crate::rendezvous::store::{MAX_REF_TTL, SlotBody};

/// Bytes that differ from one offset to the next, so a chunk read from the
/// wrong place does not match.
fn pattern(len: usize) -> Vec<u8> {
    (0..len).map(|i| (i % 251) as u8).collect()
}

/// An anchor of `len` heap bytes that the owner holds.
fn staged(store: &DataStore, len: usize) -> DataHandle {
    store.insert_anchor(SlotBody::InMemory(Bytes::from(pattern(len))))
}

/// An attach that offers no RDMA backend.
fn attach_request(handle: DataHandle) -> RvAttachRequest {
    RvAttachRequest {
        handle,
        rdma: None,
        cached_arena: None,
    }
}

fn granted(answer: Answer<AttachGrant>) -> AttachGrant {
    answer.expect("the attach was granted")
}

fn done_request(handle: DataHandle, attach_id: HoldId, outcome: ReadOutcome) -> RvDoneRequest {
    RvDoneRequest {
        handle,
        attach_id,
        outcome,
        drop_ref: None,
        source_quiet: true,
    }
}

fn add_ref(store: &Arc<DataStore>, handle: DataHandle, ttl_ms: u64) -> Answer<RefGrant> {
    serve_ref_add(store, &RvRefAddRequest { handle, ttl_ms }, None).unwrap()
}

fn ms(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap()
}

/// The longest answer an attach with this place and chunk size can encode
/// to. The deadline is at its widest: the full attach timeout.
fn widest(store: &DataStore, handle: DataHandle, place: Place, chunk_size: u32) -> usize {
    serde_json::to_vec(&Answer::Ok(AttachGrant {
        attach_id: new_hold_id(),
        deadline_ms: ms(store.attach_timeout()),
        receipt_window_ms: ms(store.receipt_window()),
        len: handle.len(),
        chunk_size,
        place,
    }))
    .unwrap()
    .len()
}

/// Every handler refuses a handle that names another instance, even when an
/// anchor here has its id and length, and changes nothing. A stale route can
/// deliver a request to the process that replaced the handle's owner.
#[test]
fn every_handler_refuses_a_handle_for_another_instance() {
    let store = Arc::new(DataStore::new());
    let mine = staged(&store, 4096);
    let foreign = DataHandle::new(InstanceId::new_v4(), mine.id(), mine.len());
    let grant = granted(serve_attach(&store, &attach_request(mine), None, false).unwrap());
    let reference = add_ref(&store, mine, 60_000).unwrap();
    let not_mine = Refusal::NotMine {
        this: store.owner(),
    };
    let entry = RenewEntry {
        anchor: mine.id(),
        attach: grant.attach_id,
    };

    assert_eq!(
        serve_attach(&store, &attach_request(foreign), None, false).unwrap(),
        Err(not_mine)
    );
    let batch = RvRenewRequest {
        owner: foreign.owner(),
        entries: vec![entry],
    };
    assert_eq!(serve_renew(&store, &batch), Err(not_mine));
    assert_eq!(
        serve_done(
            &store,
            &done_request(foreign, grant.attach_id, ReadOutcome::Abandoned)
        ),
        Err(not_mine)
    );
    let chunk = RvChunkRequest {
        handle: foreign,
        attach_id: grant.attach_id,
        chunk_index: 0,
    };
    let err = serve_chunk(&store, &chunk).unwrap_err();
    assert!(err.to_string().contains("not to this instance"), "{err}");
    assert_eq!(add_ref(&store, foreign, 60_000), Err(not_mine));
    let drop = RvRefDropRequest {
        handle: foreign,
        ref_id: reference.ref_id,
    };
    assert_eq!(serve_ref_drop(&store, &drop), Err(not_mine));
    let renew = RvRefRenewRequest {
        handle: foreign,
        ref_id: reference.ref_id,
        ttl_ms: 60_000,
    };
    assert_eq!(serve_ref_renew(&store, &renew), Err(not_mine));

    let batch = RvRenewRequest {
        owner: store.owner(),
        entries: vec![entry],
    };
    assert_eq!(
        serve_renew(&store, &batch),
        Ok(RenewAnswer { ended: vec![] }),
        "the attach is still live"
    );
    assert_eq!(store.ref_count(mine.id()), 1, "the reference is still held");
}

/// A handle with no live anchor behind it gets each handler's answer from
/// the table in the module docs, and creates no hold. That covers an id
/// this owner never staged, a length that is not the anchor's, and an
/// anchor that an attach keeps but no reference does. A longer length could
/// read past the anchor into memory staged for another.
#[test]
fn a_handle_with_no_live_anchor_gets_each_handlers_answer() {
    let store = Arc::new(DataStore::new());
    let live = staged(&store, 4096);
    let hidden = staged(&store, 4096);
    let held = granted(serve_attach(&store, &attach_request(hidden), None, false).unwrap());
    assert!(store.release_owner_hold(hidden.id()));
    let attach_id = new_hold_id();
    let ref_id = new_hold_id();
    let counts = |store: &DataStore| {
        (
            store.anchor_count(),
            store.attach_count(live.id()),
            store.attach_count(hidden.id()),
            store.ref_count(live.id()),
        )
    };
    let before = counts(&store);

    for handle in [
        DataHandle::new(store.owner(), new_anchor_id(), live.len()),
        DataHandle::new(store.owner(), live.id(), live.len() + 1),
        DataHandle::new(store.owner(), live.id(), live.len() - 1),
        DataHandle::new(store.owner(), live.id(), 0),
        hidden,
    ] {
        assert_eq!(
            serve_attach(&store, &attach_request(handle), None, false).unwrap(),
            Err(Refusal::NotFound),
            "{handle}"
        );
        assert_eq!(add_ref(&store, handle, 60_000), Err(Refusal::NotFound));
        assert_eq!(
            serve_done(
                &store,
                &done_request(handle, attach_id, ReadOutcome::Abandoned)
            ),
            Ok(Verdict::Unknown),
            "{handle}"
        );
        let chunk = RvChunkRequest {
            handle,
            attach_id,
            chunk_index: 0,
        };
        assert!(serve_chunk(&store, &chunk).is_err(), "{handle}");
        assert_eq!(
            serve_ref_drop(&store, &RvRefDropRequest { handle, ref_id }),
            Ok(())
        );
        let renew = RvRefRenewRequest {
            handle,
            ref_id,
            ttl_ms: 60_000,
        };
        assert_eq!(serve_ref_renew(&store, &renew), Ok(RefRenewal::Ended));
        let batch = RvRenewRequest {
            owner: store.owner(),
            entries: vec![RenewEntry {
                anchor: handle.id(),
                attach: attach_id,
            }],
        };
        assert_eq!(
            serve_renew(&store, &batch),
            Ok(RenewAnswer {
                ended: vec![attach_id]
            })
        );
    }
    assert_eq!(counts(&store), before, "no hold was made or ended");
    let chunk = RvChunkRequest {
        handle: hidden,
        attach_id: held.attach_id,
        chunk_index: 0,
    };
    assert_eq!(
        serve_chunk(&store, &chunk).unwrap(),
        Bytes::from(pattern(4096)),
        "the hidden anchor's own attach still reads"
    );
}

/// Test 49, for an owner with no arena. The owner sizes the attach answer
/// with the room its reply route has after the reply header, before it
/// makes the attach. A route too small for the chunked answer is refused,
/// and nothing is made: an answer that never arrives names an attach no
/// reader can end, and it would hold the anchor until its deadline. A route
/// with exactly the room gets the chunked answer, with chunks as large as
/// the room.
#[test]
fn an_attach_answer_that_cannot_fit_its_route_makes_nothing() {
    let store = Arc::new(DataStore::new());
    let handle = staged(&store, 4096);
    // The room is the chunk size, so it is sized with a chunk size of the
    // same number of digits.
    let room = widest(&store, handle, Place::Chunked, 500);
    assert!((101..1000).contains(&room), "{room}");

    let err = serve_attach(&store, &attach_request(handle), Some(room - 1), false).unwrap_err();
    assert!(err.to_string().contains("attach answer"), "{err}");
    assert_eq!(store.attach_count(handle.id()), 0);
    assert!(!store.holds_pending(), "a refused attach filed a deadline");

    let answer = serve_attach(&store, &attach_request(handle), Some(room), false).unwrap();
    let encoded = serde_json::to_vec(&answer).unwrap().len();
    assert!(encoded <= room, "{encoded} bytes in a room of {room}");
    let grant = granted(answer);
    assert_eq!(grant.place, Place::Chunked);
    assert_eq!(grant.chunk_size as usize, room);
    assert_eq!(grant.len, handle.len());
    assert!(grant.deadline_ms <= ms(store.attach_timeout()));
    assert_eq!(grant.receipt_window_ms, ms(store.receipt_window()));
    assert_eq!(store.attach_count(handle.id()), 1);

    let unbounded = granted(serve_attach(&store, &attach_request(handle), None, false).unwrap());
    assert_eq!(unbounded.chunk_size, DEFAULT_CHUNK_SIZE);
}

/// The owner sizes a reference grant with the room its reply route has,
/// before it adds the reference, as it does an attach answer. A route too
/// small for the grant is refused and nothing is added. A route with exactly
/// the room for the widest grant gets it.
#[test]
fn a_reference_grant_that_cannot_fit_its_route_adds_nothing() {
    let store = Arc::new(DataStore::new());
    let handle = staged(&store, 1);
    let ttl = Duration::from_secs(60);
    let request = RvRefAddRequest {
        handle,
        ttl_ms: ms(ttl),
    };
    let widest = RefGrant {
        ref_id: new_hold_id(),
        deadline_ms: ms(ttl),
    };
    let room = serde_json::to_vec(&Answer::Ok(&widest)).unwrap().len();

    let err = serve_ref_add(&store, &request, Some(room - 1)).unwrap_err();
    assert!(err.to_string().contains("reference grant"), "{err}");
    assert_eq!(store.ref_count(handle.id()), 0);
    assert!(!store.holds_pending(), "a refused grant filed a deadline");

    let answer = serve_ref_add(&store, &request, Some(room)).unwrap();
    let encoded = serde_json::to_vec(&answer).unwrap().len();
    assert!(encoded <= room, "{encoded} bytes in a room of {room}");
    assert!(answer.is_ok());
    assert_eq!(store.ref_count(handle.id()), 1);
}

/// A chunk pull answers the chunk's bytes at the attach's chunk size, the
/// last one short. A chunk past the end is refused. After the done, every
/// pull is refused: the attach has ended.
#[test]
fn a_chunk_answers_its_bytes_until_the_attach_ends() {
    let store = Arc::new(DataStore::new());
    let handle = staged(&store, 4096);
    let room = widest(&store, handle, Place::Chunked, 1000).max(1000);
    let grant = granted(serve_attach(&store, &attach_request(handle), Some(room), false).unwrap());
    let size = grant.chunk_size as usize;
    let chunk = |index: u32| {
        serve_chunk(
            &store,
            &RvChunkRequest {
                handle,
                attach_id: grant.attach_id,
                chunk_index: index,
            },
        )
    };

    let mut read = Vec::new();
    let count = u32::try_from(4096_usize.div_ceil(size)).unwrap();
    for index in 0..count {
        read.extend_from_slice(&chunk(index).unwrap());
    }
    assert_eq!(read, pattern(4096));
    assert!(chunk(count).is_err(), "a chunk past the end was served");

    assert_eq!(
        serve_done(
            &store,
            &done_request(handle, grant.attach_id, ReadOutcome::Chunks)
        ),
        Ok(Verdict::Alive)
    );
    assert!(chunk(0).is_err(), "a chunk was served after the done");
}

/// A zero-length anchor is attached and read with no chunk at all. Its
/// done drops the reader's reference like any chunk-only read.
#[test]
fn a_zero_length_anchor_is_read_with_no_chunks() {
    let store = Arc::new(DataStore::new());
    let handle = staged(&store, 0);
    let reference = add_ref(&store, handle, 60_000).unwrap();
    let grant = granted(serve_attach(&store, &attach_request(handle), None, false).unwrap());
    assert_eq!((grant.len, grant.place.clone()), (0, Place::Chunked));
    assert!(grant.chunk_size > 0);
    let chunk = RvChunkRequest {
        handle,
        attach_id: grant.attach_id,
        chunk_index: 0,
    };
    assert!(serve_chunk(&store, &chunk).is_err());

    let done = RvDoneRequest {
        drop_ref: Some(reference.ref_id),
        ..done_request(handle, grant.attach_id, ReadOutcome::Chunks)
    };
    assert_eq!(serve_done(&store, &done), Ok(Verdict::Alive));
    assert_eq!(store.ref_count(handle.id()), 0);
}

/// One renewal batch renews each live attach and names every other entry:
/// a lapsed attach, an attach this owner never made, and a live attach
/// named with an anchor it is not on. A renewed attach outlives the
/// deadline it had.
#[test]
fn a_renewal_batch_renews_the_live_attaches_and_names_the_rest() {
    let store = Arc::new(DataStore::new());
    let a = staged(&store, 4096);
    let b = staged(&store, 4096);
    let lapsed = granted(serve_attach(&store, &attach_request(a), None, false).unwrap());
    store.clock().advance(store.attach_timeout());
    let live = granted(serve_attach(&store, &attach_request(a), None, false).unwrap());
    let unknown = new_hold_id();
    let entry = |anchor: DataHandle, attach: HoldId| RenewEntry {
        anchor: anchor.id(),
        attach,
    };
    let batch = RvRenewRequest {
        owner: store.owner(),
        entries: vec![
            entry(a, live.attach_id),
            entry(a, lapsed.attach_id),
            entry(a, unknown),
            entry(b, live.attach_id),
        ],
    };

    store.clock().advance(store.attach_timeout() / 2);
    let answer = serve_renew(&store, &batch).unwrap();
    assert_eq!(
        answer.ended,
        vec![lapsed.attach_id, unknown, live.attach_id],
        "the lapsed, the unknown, and the live attach on the wrong anchor"
    );
    store.clock().advance(store.attach_timeout() * 3 / 4);
    let only_live = RvRenewRequest {
        owner: store.owner(),
        entries: vec![entry(a, live.attach_id)],
    };
    assert_eq!(
        serve_renew(&store, &only_live),
        Ok(RenewAnswer { ended: vec![] }),
        "the renewal did not move the deadline"
    );
}

/// An owner built with no attach timeout grants each attach 30 s, the
/// owner's default. The reader renews at 30% of the deadline the grant
/// states, every 9 s, so a reader that misses two renewals still holds its
/// attach. The wire value is checked, because the reader sees only that.
#[test]
fn a_default_owner_grants_a_thirty_second_attach() {
    let store = Arc::new(DataStore::new());
    let handle = staged(&store, 4096);
    let grant = granted(serve_attach(&store, &attach_request(handle), None, false).unwrap());
    assert!((29_000..=30_000).contains(&grant.deadline_ms), "{grant:?}");
}

/// A reference is added with its time to live, renewed, and dropped. A
/// second drop answers Ok, and a renewal after the drop answers `Ended`. A
/// time to live too long for the clock is cut to [`MAX_REF_TTL`], not
/// refused as if the anchor were gone.
#[test]
fn a_reference_is_added_renewed_and_dropped() {
    let store = Arc::new(DataStore::new());
    let handle = staged(&store, 4096);
    let grant = add_ref(&store, handle, 60_000).unwrap();
    assert!((59_000..=60_000).contains(&grant.deadline_ms), "{grant:?}");

    let renew = RvRefRenewRequest {
        handle,
        ref_id: grant.ref_id,
        ttl_ms: 120_000,
    };
    match serve_ref_renew(&store, &renew) {
        Ok(RefRenewal::Renewed { deadline_ms }) => {
            assert!((119_000..=120_000).contains(&deadline_ms), "{deadline_ms}");
        }
        other => panic!("renewal: {other:?}"),
    }
    let drop = RvRefDropRequest {
        handle,
        ref_id: grant.ref_id,
    };
    assert_eq!(serve_ref_drop(&store, &drop), Ok(()));
    assert_eq!(serve_ref_drop(&store, &drop), Ok(()));
    assert_eq!(serve_ref_renew(&store, &renew), Ok(RefRenewal::Ended));
    assert_eq!(store.ref_count(handle.id()), 0);

    let longest = add_ref(&store, handle, u64::MAX).unwrap();
    assert!(longest.deadline_ms <= ms(MAX_REF_TTL), "{longest:?}");
    assert!(longest.deadline_ms > ms(MAX_REF_TTL) - 1_000, "{longest:?}");
}

#[cfg(all(target_os = "linux", feature = "ucx"))]
mod arena {
    use super::*;

    use crate::rendezvous::RdmaContext;
    use crate::rendezvous::descriptor::DescriptorBackend;
    use crate::rendezvous::pinned::PinnedSlot;
    use crate::rendezvous::protocol::RdmaOffer;
    use crate::rendezvous::rdma::RdmaRendezvousConfig;
    use crate::rendezvous::rdma::tests::{MOCK_INCARNATION, MockBackend, mock_registry};

    /// A store with a 4 MiB arena over the mock backend.
    async fn store_with_arena() -> (Arc<DataStore>, Arc<MockBackend>) {
        let (backend, registry) = mock_registry(4 << 20).await;
        let store = Arc::new(DataStore::new());
        let ctx = RdmaContext {
            registry: Arc::new(registry),
            config: RdmaRendezvousConfig::default(),
            backend: DescriptorBackend::Ucx,
            transport: velo_ext::TransportKey::from("ucx"),
        };
        assert!(store.set_rdma(ctx).is_ok());
        (store, backend)
    }

    /// An anchor of `len` bytes in the arena.
    fn staged_pinned(store: &DataStore, len: usize) -> DataHandle {
        let ctx = store.rdma().expect("an RDMA context");
        let mut buf = ctx.registry.alloc_pinned(len).expect("arena room");
        buf.copy_from_slice(&pattern(len));
        store.insert_anchor(SlotBody::Pinned(PinnedSlot::from_pool(buf, ctx.backend)))
    }

    fn offering(handle: DataHandle, cached_arena: Option<u64>) -> RvAttachRequest {
        RvAttachRequest {
            handle,
            rdma: Some(RdmaOffer {
                backends: vec![DescriptorBackend::Ucx.key().to_string()],
                bounce: false,
            }),
            cached_arena,
        }
    }

    /// Test 49, for an owner with an arena. The first answer to a reader
    /// carries the arena's metadata, and is the largest. A route with room
    /// for the chunked answer but not that one gets chunks under the same
    /// attach rules. A reader that holds the metadata for this incarnation
    /// gets the arena place without it, so the smaller answer fits.
    #[tokio::test]
    async fn an_arena_answer_that_cannot_fit_its_route_offers_chunks() {
        let (store, _backend) = store_with_arena().await;
        let handle = staged_pinned(&store, 128 << 10);
        let first = granted(serve_attach(&store, &offering(handle, None), None, false).unwrap());
        let Place::Arena {
            offset,
            incarnation,
            arena: Some(meta),
        } = first.place.clone()
        else {
            panic!("a cold reader got {:?}", first.place);
        };
        assert_eq!(incarnation, MOCK_INCARNATION);
        assert_eq!(meta.packed_key, Bytes::from_static(b"mock-packed-key"));
        assert!(offset + handle.len() <= meta.len, "{offset} in {meta:?}");

        let cold = Place::Arena {
            offset,
            incarnation,
            arena: Some(meta),
        };
        let warm = Place::Arena {
            offset,
            incarnation,
            arena: None,
        };
        let (chunked, warm, cold) = (
            widest(&store, handle, Place::Chunked, 500),
            widest(&store, handle, warm, 500),
            widest(&store, handle, cold, 500),
        );
        assert!(
            101 <= chunked && chunked < warm && warm < cold && cold < 1000,
            "{chunked} {warm} {cold}"
        );

        let at = |request: &RvAttachRequest, room: usize| {
            granted(serve_attach(&store, request, Some(room), false).unwrap()).place
        };
        assert_eq!(at(&offering(handle, None), cold - 1), Place::Chunked);
        assert!(matches!(
            at(&offering(handle, None), cold),
            Place::Arena { arena: Some(_), .. }
        ));
        assert!(matches!(
            at(&offering(handle, Some(incarnation)), cold - 1),
            Place::Arena { arena: None, .. }
        ));
        assert!(matches!(
            at(&offering(handle, Some(incarnation + 1)), cold),
            Place::Arena { arena: Some(_), .. }
        ));
        let attaches = store.attach_count(handle.id());
        assert!(serve_attach(&store, &offering(handle, None), Some(chunked - 1), false).is_err());
        assert_eq!(
            store.attach_count(handle.id()),
            attaches,
            "a refusal made an attach"
        );
    }

    /// A draining owner answers an attach with chunks, as it answered an
    /// acquire. Teardown destroys its UCX worker, and a GET still running
    /// then fails.
    #[tokio::test]
    async fn a_draining_owner_answers_an_attach_with_chunks() {
        let (store, _backend) = store_with_arena().await;
        let handle = staged_pinned(&store, 128 << 10);
        let grant = granted(serve_attach(&store, &offering(handle, None), None, true).unwrap());
        assert_eq!(grant.place, Place::Chunked);
    }

    /// A done after a GET answers `Alive` while the attach is live, and a
    /// retry of the same done gets the same verdict from the receipt. A
    /// different request for the same attach gets `Unknown`. A done after
    /// the attach lapsed gets `Ended`.
    #[tokio::test]
    async fn a_done_after_a_get_answers_its_verdict_and_a_retry_replays_it() {
        let (store, _backend) = store_with_arena().await;
        let handle = staged_pinned(&store, 128 << 10);
        let grant = granted(serve_attach(&store, &offering(handle, None), None, false).unwrap());
        assert!(matches!(grant.place, Place::Arena { .. }));
        let read = done_request(handle, grant.attach_id, ReadOutcome::Read);
        assert_eq!(serve_done(&store, &read), Ok(Verdict::Alive));
        assert_eq!(serve_done(&store, &read), Ok(Verdict::Alive), "the retry");
        let other = done_request(handle, grant.attach_id, ReadOutcome::Abandoned);
        assert_eq!(serve_done(&store, &other), Ok(Verdict::Unknown));

        let late = granted(serve_attach(&store, &offering(handle, None), None, false).unwrap());
        store.clock().advance(store.attach_timeout());
        let read = done_request(handle, late.attach_id, ReadOutcome::Read);
        assert_eq!(serve_done(&store, &read), Ok(Verdict::Ended));
    }
}
