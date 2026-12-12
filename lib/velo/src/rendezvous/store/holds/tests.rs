// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! The hold rules, one test each. The plan's test numbers are in the names'
//! doc comments.
//!
//! These are plain `#[test]`s with no runtime, so no background sweep runs.
//! Each test sweeps by hand, at a clock it moved itself.

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use velo_ext::InstanceId;

use super::*;
use crate::rendezvous::protocol::{ReadOutcome, Verdict};
use crate::rendezvous::store::{DataStore, SlotBody};

const ATTACH: Duration = Duration::from_secs(10);
const MS: Duration = Duration::from_millis(1);

fn store() -> Arc<DataStore> {
    Arc::new(DataStore::new())
}

fn stage(store: &DataStore, len: usize) -> DataHandle {
    store.insert_anchor(SlotBody::InMemory(Bytes::from(pattern(len))))
}

fn pattern(len: usize) -> Vec<u8> {
    (0..len).map(|i| (i % 251) as u8).collect()
}

fn terms(rdma: bool) -> AttachTerms {
    AttachTerms {
        id: new_hold_id(),
        timeout: ATTACH,
        chunk_size: 4096,
        rdma,
    }
}

fn done(outcome: ReadOutcome, drop_ref: Option<HoldId>) -> DoneRequest {
    DoneRequest {
        outcome,
        drop_ref,
        source_quiet: true,
    }
}

fn sweep(store: &DataStore) -> HoldSweep {
    store.sweep_holds(store.clock().now())
}

/// Test 10. A renewal after the attach's deadline fails before the sweep
/// runs, and it does not bring the attach back: the done that follows gets
/// `Ended`. A renewal that checked only the sweep's mark revived it, which is
/// what let a late GET pass as alive.
#[test]
fn a_renewal_after_the_deadline_fails_before_the_sweep_runs() {
    let store = store();
    let handle = stage(&store, 8192);
    let attach = terms(true);
    store.attach(&handle, attach).unwrap();

    assert!(
        store.renew_attaches([(handle.id(), attach.id)]).is_empty(),
        "a live attach renews"
    );
    store.clock().advance(ATTACH * 2);
    assert_eq!(
        store.renew_attaches([(handle.id(), attach.id)]),
        vec![attach.id],
        "a renewal after the deadline fails, with no sweep in between"
    );
    assert_eq!(
        store
            .done(&handle, attach.id, done(ReadOutcome::Read, None))
            .unwrap(),
        Verdict::Ended,
        "the failed renewal did not revive the attach"
    );
}

/// A renewal batch checks each attach at the time it takes that attach's
/// entry. The batch read the clock once, before its first entry. An attach
/// that ended while the batch ran was then renewed from the older time, after
/// a pull had already been refused with `Ended`, and its done got `Alive`.
#[test]
fn a_batch_checks_each_attach_at_its_own_time() {
    let store = store();
    let handle = stage(&store, 1);
    let first = terms(false);
    let second = terms(false);
    for attach in [first, second] {
        store.attach(&handle, attach).unwrap();
    }
    store.clock().advance(ATTACH * 3 / 4);

    let entries = [first.id, second.id].into_iter().map(|id| {
        if id == second.id {
            store.clock().advance(ATTACH / 2);
            assert!(matches!(
                store.chunk(&handle, id, 0),
                Err(ChunkRefusal::Ended { .. })
            ));
        }
        (handle.id(), id)
    });
    let ended = store.renew_attaches(entries);
    let verdict = store
        .done(&handle, second.id, done(ReadOutcome::Abandoned, None))
        .unwrap();
    assert_eq!((ended, verdict), (vec![second.id], Verdict::Ended));
}

/// Each hold call reads the clock after it takes the anchor's entry. The
/// hook runs right after the entry is taken and moves the clock past the
/// hold's deadline, as a wait for the entry would. A call that read the clock
/// before it waited added a reference to a hidden anchor, renewed an ended
/// reference, served a pull, and answered `Alive` for an ended attach.
///
/// The margins are seconds. Real time runs under the test clock, and one
/// step of a debug build took more than a millisecond: with a 1 ms margin
/// the hold had ended even at the stale time, and the test passed against
/// the stale read.
#[test]
fn a_call_that_waited_for_the_entry_uses_the_time_it_got_it() {
    let waited = |store: &DataStore| {
        store
            .entry_taken
            .set(Box::new(|store: &DataStore| {
                store.clock().advance(ATTACH / 2)
            }))
            .ok()
            .expect("one hook per store");
    };

    // The last reference ends during the wait: no new hold.
    let hidden = || {
        let store = store();
        let handle = stage(&store, 1);
        store.add_ref(&handle, new_hold_id(), ATTACH).unwrap();
        store.release_owner_hold(handle.id());
        store.clock().advance(ATTACH * 3 / 4);
        waited(&store);
        (store, handle)
    };
    let (owner, handle) = hidden();
    assert!(matches!(
        owner.add_ref(&handle, new_hold_id(), ATTACH),
        Err(HandleRefusal::NotFound { .. })
    ));
    let (owner, handle) = hidden();
    assert!(matches!(
        owner.attach(&handle, terms(false)),
        Err(HandleRefusal::NotFound { .. })
    ));
    let (owner, handle) = hidden();
    assert!(matches!(
        owner.view_anchor(&handle),
        Err(HandleRefusal::NotFound { .. })
    ));

    // The reference ends during the wait: no renewal.
    let owner = store();
    let handle = stage(&owner, 1);
    let (reference, _) = owner.add_ref(&handle, new_hold_id(), ATTACH).unwrap();
    owner.clock().advance(ATTACH * 3 / 4);
    waited(&owner);
    assert_eq!(owner.renew_ref(&handle, reference, ATTACH), Ok(None));

    // The attach ends during the wait: no pull, and the done says `Ended`.
    let lapsing = || {
        let store = store();
        let handle = stage(&store, 1);
        let attach = terms(false);
        store.attach(&handle, attach).unwrap();
        store.clock().advance(ATTACH * 3 / 4);
        waited(&store);
        (store, handle, attach)
    };
    let (owner, handle, attach) = lapsing();
    assert!(matches!(
        owner.chunk(&handle, attach.id, 0),
        Err(ChunkRefusal::Ended { .. })
    ));
    let (owner, handle, attach) = lapsing();
    assert_eq!(
        owner.done(&handle, attach.id, done(ReadOutcome::Abandoned, None)),
        Ok(Verdict::Ended)
    );
    let (owner, handle, attach) = lapsing();
    assert_eq!(
        owner.renew_attaches([(handle.id(), attach.id)]),
        vec![attach.id]
    );
}

/// Test 13. The owner commits a done, and the reply is lost. The retry gets
/// the recorded verdict and changes nothing. Another request for the same
/// attach gets `Unknown`. After the receipt window, so does the retry.
#[test]
fn a_retried_done_gets_the_recorded_verdict() {
    let store = store();
    let handle = stage(&store, 8192);
    let (r, _) = store
        .add_ref(&handle, new_hold_id(), Duration::from_secs(60))
        .unwrap();
    let attach = terms(true);
    store.attach(&handle, attach).unwrap();

    let request = done(ReadOutcome::Read, Some(r));
    assert_eq!(
        store.done(&handle, attach.id, request).unwrap(),
        Verdict::Alive
    );
    assert_eq!(
        store.ref_count(handle.id()),
        0,
        "Alive drops the named reference"
    );
    assert_eq!(
        store.done(&handle, attach.id, request).unwrap(),
        Verdict::Alive,
        "the retry replays the verdict"
    );
    assert_eq!(
        store
            .done(&handle, attach.id, done(ReadOutcome::Abandoned, None))
            .unwrap(),
        Verdict::Unknown,
        "a request that differs from the recorded one gets Unknown"
    );

    store
        .clock()
        .advance(super::super::DEFAULT_RECEIPT_WINDOW + MS);
    assert_eq!(store.evict_receipts(store.clock().now()), 1);
    assert_eq!(
        store.done(&handle, attach.id, request).unwrap(),
        Verdict::Unknown,
        "an evicted receipt answers Unknown"
    );
}

/// A done that conflicts with the committed one changes nothing. A read
/// that was abandoned kept its reference. A later `Chunks` done for the same
/// attach got `Unknown`, and it still dropped the reference it named.
#[test]
fn a_conflicting_done_changes_nothing() {
    let store = store();
    let handle = stage(&store, 1);
    let (reference, _) = store.add_ref(&handle, new_hold_id(), ATTACH * 6).unwrap();
    let attach = terms(true);
    store.attach(&handle, attach).unwrap();

    let abandoned = done(ReadOutcome::Abandoned, None);
    assert_eq!(
        store.done(&handle, attach.id, abandoned).unwrap(),
        Verdict::Alive
    );
    let conflict = done(ReadOutcome::Chunks, Some(reference));
    assert_eq!(
        store.done(&handle, attach.id, conflict).unwrap(),
        Verdict::Unknown
    );
    assert_eq!(store.ref_count(handle.id()), 1);
}

/// A receipt answers only for the anchor it was written for.
#[test]
fn a_receipt_does_not_answer_for_another_anchor() {
    let store = store();
    let first = stage(&store, 4096);
    let second = stage(&store, 4096);
    let attach = terms(true);
    store.attach(&first, attach).unwrap();
    let request = done(ReadOutcome::Read, None);
    assert_eq!(
        store.done(&first, attach.id, request).unwrap(),
        Verdict::Alive
    );
    assert_eq!(
        store.done(&second, attach.id, request).unwrap(),
        Verdict::Unknown
    );
}

/// Test 14. A second release, and a release of an id the anchor never had,
/// answer Ok and change nothing.
#[test]
fn a_second_release_and_an_unknown_release_change_nothing() {
    let store = store();
    let handle = stage(&store, 4096);
    let (r, _) = store
        .add_ref(&handle, new_hold_id(), Duration::from_secs(60))
        .unwrap();
    let (kept, _) = store
        .add_ref(&handle, new_hold_id(), Duration::from_secs(60))
        .unwrap();

    store.drop_ref(&handle, r).unwrap();
    store.drop_ref(&handle, r).unwrap();
    store.drop_ref(&handle, new_hold_id()).unwrap();
    assert_eq!(store.ref_count(handle.id()), 1, "only `r` went");
    assert!(store.renew_ref(&handle, kept, ATTACH).unwrap().is_some());
    assert_eq!(store.anchor_count(), 1);
}

/// Test 16. After the last reference ends, a new attach or reference gets
/// `NotFound`, and the anchor stays until its last attach ends.
#[test]
fn the_last_attach_frees_an_anchor_with_no_reference() {
    let store = store();
    let handle = stage(&store, 4096);
    let attach = terms(true);
    store.attach(&handle, attach).unwrap();

    assert!(store.release_owner_hold(handle.id()));
    assert!(
        !store.release_owner_hold(handle.id()),
        "one owner reference"
    );
    assert_eq!(store.anchor_count(), 1, "the attach keeps the anchor");
    assert!(matches!(
        store.attach(&handle, terms(true)),
        Err(HandleRefusal::NotFound { .. })
    ));
    assert!(matches!(
        store.add_ref(&handle, new_hold_id(), ATTACH),
        Err(HandleRefusal::NotFound { .. })
    ));
    assert!(matches!(
        store.view_anchor(&handle),
        Err(HandleRefusal::NotFound { .. })
    ));

    assert_eq!(
        store
            .done(&handle, attach.id, done(ReadOutcome::Read, None))
            .unwrap(),
        Verdict::Alive
    );
    assert_eq!(store.anchor_count(), 0, "the last attach freed it");
}

/// A second attach keeps an anchor whose owner has let go after the first
/// attach's done, and its reader can still pull. Only the last done frees
/// the anchor.
#[test]
fn a_second_attach_keeps_the_anchor_after_the_first_done() {
    let store = store();
    let handle = stage(&store, 4096);
    let first = terms(false);
    let second = terms(false);
    store.attach(&handle, first).unwrap();
    store.attach(&handle, second).unwrap();
    assert!(store.release_owner_hold(handle.id()));

    assert_eq!(
        store
            .done(&handle, first.id, done(ReadOutcome::Read, None))
            .unwrap(),
        Verdict::Alive
    );
    assert!(
        store.holds_anchor(handle.id()),
        "the second attach keeps the anchor"
    );
    let chunk = store.chunk(&handle, second.id, 0).expect("a live attach");
    assert_eq!(chunk.read().as_deref(), Some(&pattern(4096)[..]));

    assert_eq!(
        store
            .done(&handle, second.id, done(ReadOutcome::Read, None))
            .unwrap(),
        Verdict::Alive
    );
    assert!(!store.holds_anchor(handle.id()), "the last done freed it");
}

/// Test 17. The sweep ends an attach at its deadline and never ends a
/// reference for it. A reference past its deadline admits no attach, even
/// before the sweep.
#[test]
fn the_sweep_ends_an_expired_attach_and_never_a_reference() {
    let store = store();
    let handle = stage(&store, 4096);
    let (r, _) = store
        .add_ref(&handle, new_hold_id(), Duration::from_secs(60))
        .unwrap();
    store.release_owner_hold(handle.id());
    let attach = terms(true);
    store.attach(&handle, attach).unwrap();

    store.clock().advance(ATTACH + MS);
    sweep(&store);
    assert_eq!(store.anchor_count(), 1, "the reference keeps the anchor");
    assert_eq!(
        store.ref_count(handle.id()),
        1,
        "the lapsed attach took no reference"
    );
    assert_eq!(
        store
            .done(&handle, attach.id, done(ReadOutcome::Read, Some(r)))
            .unwrap(),
        Verdict::Ended,
        "the expired attach left a receipt"
    );
    assert_eq!(
        store.ref_count(handle.id()),
        1,
        "an Ended read keeps its reference"
    );

    store.clock().advance(Duration::from_secs(60));
    assert!(
        matches!(
            store.attach(&handle, terms(true)),
            Err(HandleRefusal::NotFound { .. })
        ),
        "a reference past its deadline admits no attach before the sweep"
    );
    assert!(store.renew_ref(&handle, r, ATTACH).unwrap().is_none());
    sweep(&store);
    assert_eq!(store.anchor_count(), 0);
}

/// A store that counts into a registry of its own. Its attaches live
/// `ATTACH`, set here and not taken from the default.
fn metered_store() -> (Arc<DataStore>, prometheus::Registry) {
    let registry = prometheus::Registry::new();
    let metrics = Arc::new(crate::observability::VeloMetrics::register(&registry).unwrap());
    let store = DataStore::with_metrics(InstanceId::new_v4(), Some(metrics)).with_hold_timeouts(
        crate::rendezvous::store::HoldTimeouts {
            attach: ATTACH,
            ..Default::default()
        },
    );
    (Arc::new(store), registry)
}

/// `velo_rendezvous_attaches_expired_total`.
fn attaches_expired(registry: &prometheus::Registry) -> f64 {
    crate::observability::test_helpers::MetricSnapshot::from_registry(registry)
        .counter("velo_rendezvous_attaches_expired_total", &[])
}

/// The sweep counts each attach it ends at its deadline, a chunk read's and
/// an arena read's, and logs one warning for the sweep however many it
/// ended. A reader that stops without its done leaves an attach that only
/// its deadline ends, and the owner must be able to see that without a
/// line in its log for each one.
#[test]
fn the_sweep_counts_the_attaches_it_ends_and_warns_once() {
    let (store, registry) = metered_store();
    let handle = stage(&store, 4096);
    let quiet = [terms(false), terms(true), terms(true)];
    for attach in quiet {
        store.attach(&handle, attach).unwrap();
    }

    store.clock().advance(ATTACH + MS);
    sweep(&store);
    assert_eq!(attaches_expired(&registry), 3.0);
    assert_eq!(store.reap_warnings(), 1, "one warning for the sweep");

    sweep(&store);
    assert_eq!(attaches_expired(&registry), 3.0, "an attach ends once");
    assert_eq!(
        store.reap_warnings(),
        1,
        "a sweep that ends nothing does not warn"
    );
}

/// An attach that its done ended before the deadline is not counted, and
/// neither is a reference that runs out. A sweep that ends only a reference
/// does not warn.
#[test]
fn a_done_attach_and_an_expired_reference_count_nothing() {
    let (store, registry) = metered_store();
    let handle = stage(&store, 4096);
    let read = terms(true);
    store.attach(&handle, read).unwrap();
    store
        .add_ref(&handle, new_hold_id(), ATTACH)
        .expect("a reference");
    assert_eq!(
        store
            .done(&handle, read.id, done(ReadOutcome::Read, None))
            .unwrap(),
        Verdict::Alive
    );

    store.clock().advance(ATTACH + MS);
    sweep(&store);
    assert_eq!(
        store.ref_count(handle.id()),
        0,
        "the sweep ended the reference"
    );
    assert_eq!(attaches_expired(&registry), 0.0);
    assert_eq!(store.reap_warnings(), 0);
}

/// The sweep decides on each hold it listed under the anchor's entry, not on
/// its list. Here the reader's done ends the attach after the sweep took the
/// attach's key and before the sweep took the entry. The done wrote the
/// receipt with its verdict. The sweep then finds no attach: it counts
/// nothing, does not warn, and keeps the done's receipt. A sweep that ended
/// the attach from its list would write an expiry receipt over the done's,
/// and a second done that asks for something else would commit instead of
/// getting `Unknown`.
#[test]
fn a_done_after_the_sweep_listed_its_attach_is_not_ended_again() {
    let (store, registry) = metered_store();
    let handle = stage(&store, 4096);
    let read = terms(true);
    store.attach(&handle, read).unwrap();
    store.clock().advance(ATTACH + MS);

    let first = done(ReadOutcome::Read, None);
    let verdicts = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let seen = Arc::clone(&verdicts);
    store
        .sweep_listed
        .set(Box::new(move |store: &DataStore| {
            seen.lock()
                .push(store.done(&handle, read.id, first).unwrap());
        }))
        .ok()
        .expect("one hook per store");
    sweep(&store);

    assert_eq!(
        *verdicts.lock(),
        [Verdict::Ended],
        "the done ran inside the sweep"
    );
    assert_eq!(attaches_expired(&registry), 0.0);
    assert_eq!(store.reap_warnings(), 0);
    assert_eq!(
        store.done(&handle, read.id, first).unwrap(),
        Verdict::Ended,
        "a retry gets the recorded verdict"
    );
    assert_eq!(
        store
            .done(&handle, read.id, done(ReadOutcome::Abandoned, None))
            .unwrap(),
        Verdict::Unknown,
        "another request finds the done's receipt"
    );
}

/// A reference released long before its deadline leaves no work behind. Its
/// key stayed in the wheel until the deadline it was filed at, a year here,
/// and kept the reaper of an empty store running.
#[test]
fn an_idle_store_forgets_a_released_reference() {
    let store = store();
    let handle = stage(&store, 1);
    let (reference, _) = store.add_ref(&handle, new_hold_id(), MAX_REF_TTL).unwrap();
    store.drop_ref(&handle, reference).unwrap();
    store.release_owner_hold(handle.id());
    assert_eq!((store.anchor_count(), store.receipt_count()), (0, 0));

    store.clock().advance(Duration::from_secs(24 * 3600));
    sweep(&store);
    assert_eq!(
        (store.hold_wheel.filed(), store.holds_pending()),
        (0, false),
        "an idle store has no more expiry work"
    );
}

/// A sweep takes each anchor's entry once, however many of its keys are
/// due, and looks up only the hold each key names. Every key took the entry
/// and scanned all of the anchor's holds, so 128 due attaches next to 128
/// live references took 3.41 times the instructions of 64 and 64. An anchor
/// read by many readers has a key for each attach that ended, so a busy
/// anchor paid that under its shard lock.
#[test]
fn a_sweep_takes_each_anchor_once() {
    let store = store();
    let busy = stage(&store, 1);
    for _ in 0..64 {
        store.add_ref(&busy, new_hold_id(), ATTACH * 100).unwrap();
        store.attach(&busy, terms(true)).unwrap();
    }
    let quiet = stage(&store, 1);
    for _ in 0..3 {
        store.attach(&quiet, terms(false)).unwrap();
    }
    store.clock().advance(ATTACH + MS);
    sweep(&store);
    assert_eq!(store.hold_sweep_entries(), 2, "one entry per anchor");
    assert_eq!(store.attach_count(busy.id()), 0);
    assert_eq!(store.ref_count(busy.id()), 64);
    assert_eq!(store.attach_count(quiet.id()), 0);
    assert_eq!(
        store.receipt_count(),
        64,
        "each arena attach left a receipt"
    );
}

/// Keys of released references go within the horizon, while the anchor
/// they were on lives on. Each long handoff that was used and released kept
/// its key for its whole time to live, so the wheel grew with the handoff
/// rate times the TTL.
#[test]
fn released_references_leave_no_keys_on_a_live_anchor() {
    let store = store();
    let handle = stage(&store, 1);
    for _ in 0..100 {
        let (reference, _) = store.add_ref(&handle, new_hold_id(), MAX_REF_TTL).unwrap();
        store.drop_ref(&handle, reference).unwrap();
    }
    store.clock().advance(HOLD_HORIZON + MS);
    sweep(&store);
    assert_eq!(store.hold_wheel.filed(), 0);
    assert_eq!(store.anchor_count(), 1, "the owner still holds it");
}

/// A live reference past the horizon is filed again, once, and still ends at
/// its own deadline.
#[test]
fn a_long_reference_is_filed_again_until_its_deadline() {
    let store = store();
    let handle = stage(&store, 1);
    let ttl = HOLD_HORIZON * 3;
    store.add_ref(&handle, new_hold_id(), ttl).unwrap();
    store.clock().advance(HOLD_HORIZON + MS);
    sweep(&store);
    assert_eq!(store.ref_count(handle.id()), 1);
    assert_eq!(store.hold_wheel.filed(), 1);
    store.clock().advance(ttl);
    sweep(&store);
    assert_eq!(store.ref_count(handle.id()), 0);
    assert_eq!(store.hold_wheel.filed(), 0);
}

/// A reference whose deadline moves back and forth has one key after the
/// next sweep. Each renewal to an earlier deadline filed a new key, and the
/// sweep filed every one of them again, so the keys of one reference never
/// went away while it lived.
#[test]
fn a_retimed_reference_has_one_key_after_the_next_sweep() {
    let store = store();
    let handle = stage(&store, 1);
    let (reference, _) = store
        .add_ref(&handle, new_hold_id(), HOLD_HORIZON * 8)
        .unwrap();
    for multiple in [4, 8, 4] {
        assert!(
            store
                .renew_ref(&handle, reference, HOLD_HORIZON * multiple)
                .unwrap()
                .is_some()
        );
    }
    assert_eq!(
        store.hold_wheel.filed(),
        1,
        "a renewal filed a key in the bucket of the live one"
    );
    store.clock().advance(HOLD_HORIZON + Duration::from_secs(1));
    sweep(&store);
    assert!(store.holds_ref(handle.id(), reference));
    assert_eq!(
        store.hold_wheel.filed(),
        1,
        "one live reference must be re-filed once"
    );
}

/// The key that a renewal to an earlier deadline leaves behind is dropped
/// when it comes due, not filed again. The renewal files a key before the
/// old one, and the sweep files that key again at the reference's later
/// deadline. The old key then comes due while the reference lives, and
/// filing it again too would keep two keys for one reference.
#[test]
fn a_stale_key_is_dropped_when_it_comes_due() {
    let store = store();
    let handle = stage(&store, 1);
    let (reference, _) = store
        .add_ref(&handle, new_hold_id(), HOLD_HORIZON * 8)
        .unwrap();
    store
        .renew_ref(&handle, reference, HOLD_HORIZON / 2)
        .unwrap()
        .unwrap();
    assert_eq!(store.hold_wheel.filed(), 2, "no key before the old one");
    store
        .renew_ref(&handle, reference, HOLD_HORIZON * 4)
        .unwrap()
        .unwrap();
    assert_eq!(store.hold_wheel.filed(), 2, "a later deadline filed a key");

    store.clock().advance(HOLD_HORIZON / 2 + MS);
    sweep(&store);
    assert_eq!(store.hold_wheel.filed(), 2);
    store.clock().advance(HOLD_HORIZON / 2);
    sweep(&store);
    assert!(store.holds_ref(handle.id(), reference));
    assert_eq!(store.hold_wheel.filed(), 1, "the stale key was filed again");
}

/// A reference released after the sweep filed it again leaves no key past
/// the horizon either: the sweep files a live hold no farther ahead than a
/// new one.
#[test]
fn a_reference_released_after_a_refile_leaves_no_key() {
    let store = store();
    let handle = stage(&store, 1);
    let (reference, _) = store.add_ref(&handle, new_hold_id(), MAX_REF_TTL).unwrap();
    store.clock().advance(HOLD_HORIZON + MS);
    sweep(&store);
    assert_eq!(store.hold_wheel.filed(), 1);
    store.drop_ref(&handle, reference).unwrap();
    store.clock().advance(HOLD_HORIZON + MS);
    sweep(&store);
    assert_eq!(store.hold_wheel.filed(), 0);
}

/// The owner's own reference has no deadline.
#[test]
fn the_owner_reference_has_no_deadline() {
    let store = store();
    let handle = stage(&store, 4096);
    store.clock().advance(Duration::from_secs(86_400));
    sweep(&store);
    let view = store.view_anchor(&handle).unwrap();
    assert_eq!((view.len, view.body.total_len()), (4096, 4096));
    assert!(store.attach(&handle, terms(false)).is_ok());
}

/// A pull checks the attach, moves its deadline, and refuses a lapsed attach
/// and a chunk past the end.
#[test]
fn a_chunk_pull_renews_its_attach_and_stops_at_the_deadline() {
    let store = store();
    let handle = stage(&store, 10_000);
    let attach = terms(false);
    store.attach(&handle, attach).unwrap();

    // Margins of seconds: the real clock moves too.
    store.clock().advance(ATTACH / 2);
    let hold = store.chunk(&handle, attach.id, 2).unwrap();
    assert_eq!(
        hold.read().unwrap(),
        Bytes::from(pattern(10_000)).slice(8192..)
    );
    store.clock().advance(ATTACH * 3 / 4);
    assert!(
        store.chunk(&handle, attach.id, 0).is_ok(),
        "the pull moved the deadline"
    );
    assert!(matches!(
        store.chunk(&handle, attach.id, 3),
        Err(ChunkRefusal::OutOfRange { index: 3, .. })
    ));
    store.clock().advance(ATTACH);
    assert!(matches!(
        store.chunk(&handle, attach.id, 0),
        Err(ChunkRefusal::Ended { .. })
    ));
}

/// A pull past the end is refused and moves no deadline. It renewed the
/// attach before it checked the range, so a reader that asked for a chunk
/// that does not exist kept its attach alive.
#[test]
fn a_refused_chunk_does_not_renew_the_attach() {
    let store = store();
    let handle = stage(&store, 1);
    let attach = terms(false);
    store.attach(&handle, attach).unwrap();

    store.clock().advance(ATTACH * 3 / 4);
    assert!(matches!(
        store.chunk(&handle, attach.id, 1),
        Err(ChunkRefusal::OutOfRange { .. })
    ));
    store.clock().advance(ATTACH / 2);
    assert_eq!(
        store.done(&handle, attach.id, done(ReadOutcome::Abandoned, None)),
        Ok(Verdict::Ended)
    );
}

/// Test 56, in the store. A pull validated before its attach expired keeps
/// the body after the attach expires and the anchor is freed, and copies the
/// anchor's own bytes.
#[test]
fn a_chunk_copy_keeps_its_bytes_after_the_anchor_is_freed() {
    let store = store();
    let handle = stage(&store, 4096);
    let attach = terms(false);
    store.attach(&handle, attach).unwrap();
    let hold = store.chunk(&handle, attach.id, 0).unwrap();

    store.clock().advance(ATTACH * 2);
    store.release_owner_hold(handle.id());
    sweep(&store);
    assert_eq!(store.anchor_count(), 0);
    assert_eq!(hold.read().unwrap(), Bytes::from(pattern(4096)));
}

/// Test 56, over a real arena. The range of a freed anchor is not reused
/// while a pull that was validated before the free still copies from it.
#[cfg(all(target_os = "linux", feature = "ucx"))]
#[tokio::test]
async fn a_chunk_copy_keeps_its_arena_range_until_it_has_its_bytes() {
    use crate::rendezvous::descriptor::DescriptorBackend;
    use crate::rendezvous::pinned::PinnedSlot;
    use crate::rendezvous::rdma::RdmaError;

    const ARENA: usize = 1 << 20;
    let (_backend, registry) = crate::rendezvous::rdma::tests::mock_registry(ARENA as u64).await;
    let mut buf = registry.alloc_pinned(ARENA).unwrap();
    buf.copy_from_slice(&pattern(ARENA));
    let store = store();
    let handle = store.insert_anchor(SlotBody::Pinned(PinnedSlot::from_pool(
        buf,
        DescriptorBackend::Ucx,
    )));
    let attach = AttachTerms {
        chunk_size: ARENA as u32,
        ..terms(false)
    };
    store.attach(&handle, attach).unwrap();
    let hold = store.chunk(&handle, attach.id, 0).unwrap();

    store.clock().advance(ATTACH * 2);
    store.release_owner_hold(handle.id());
    sweep(&store);
    assert_eq!(store.anchor_count(), 0);
    assert!(
        matches!(
            registry.alloc_pinned(ARENA),
            Err(RdmaError::ArenaFull { .. })
        ),
        "the range is still reserved by the pull"
    );
    assert_eq!(hold.read().unwrap(), Bytes::from(pattern(ARENA)));
    drop(hold);
    assert!(
        registry.alloc_pinned(ARENA).is_ok(),
        "the copy gave the range back"
    );
}

/// Part of test 46, in the store. A complete chunk-only read drops its
/// reference even after its attach expired, because each chunk was copied
/// under a live attach. A missing reference counts as dropped.
#[test]
fn a_complete_chunk_read_drops_its_reference_after_its_attach_expired() {
    let store = store();
    let handle = stage(&store, 4096);
    let (r, _) = store
        .add_ref(&handle, new_hold_id(), Duration::from_secs(60))
        .unwrap();
    store.release_owner_hold(handle.id());
    let attach = terms(false);
    store.attach(&handle, attach).unwrap();
    store.clock().advance(ATTACH + MS);

    store
        .done(&handle, attach.id, done(ReadOutcome::Chunks, Some(r)))
        .unwrap();
    assert_eq!(
        store.anchor_count(),
        0,
        "the reference went, and the anchor with it"
    );
    assert!(
        store
            .done(&handle, attach.id, done(ReadOutcome::Chunks, Some(r)))
            .is_ok(),
        "a repeat finds nothing and is not an error"
    );
}

/// A renewal resets a reference's deadline, earlier too, and the sweep frees
/// the anchor at the new deadline. A renewal took the later of the two
/// deadlines, so a holder could not shorten its reference. A deadline moved
/// earlier also needs a key of its own in the wheel: the sweep found only
/// the old key, and kept the bytes until the old deadline.
#[test]
fn renewing_a_reference_resets_its_ttl() {
    let store = store();
    let handle = stage(&store, 1);
    let (reference, _) = store.add_ref(&handle, new_hold_id(), ATTACH * 6).unwrap();
    store.release_owner_hold(handle.id());
    assert!(
        store
            .renew_ref(&handle, reference, ATTACH)
            .unwrap()
            .is_some()
    );
    store.clock().advance(ATTACH * 2);
    assert!(matches!(
        store.view_anchor(&handle),
        Err(HandleRefusal::NotFound { .. })
    ));
    sweep(&store);
    assert_eq!(store.anchor_count(), 0, "freed at the new deadline");
}

/// An abandoned read never drops a reference.
#[test]
fn an_abandoned_read_keeps_its_reference() {
    let store = store();
    let handle = stage(&store, 4096);
    let (r, _) = store
        .add_ref(&handle, new_hold_id(), Duration::from_secs(60))
        .unwrap();
    let attach = terms(true);
    store.attach(&handle, attach).unwrap();
    assert_eq!(
        store
            .done(&handle, attach.id, done(ReadOutcome::Abandoned, Some(r)))
            .unwrap(),
        Verdict::Alive
    );
    assert_eq!(store.ref_count(handle.id()), 1);
}

/// The first done after an expiry commits, and its answer is kept for a
/// full receipt window from that done. The answer came from the expiry's
/// record, which went one window after the sweep. A retry inside the window
/// the grant stated then got `Unknown`. The expiry's own queue entry must not
/// evict the receipt the done moved.
#[test]
fn a_late_done_keeps_its_answer_for_a_full_window() {
    let store = store();
    let handle = stage(&store, 1);
    let attach = terms(true);
    store.attach(&handle, attach).unwrap();
    store.release_owner_hold(handle.id());
    store.clock().advance(ATTACH + MS);
    sweep(&store);
    assert_eq!(store.anchor_count(), 0);

    let window = store.receipt_window();
    let request = done(ReadOutcome::Read, None);
    store.clock().advance(window * 3 / 4);
    assert_eq!(
        store.done(&handle, attach.id, request).unwrap(),
        Verdict::Ended
    );
    store.clock().advance(window / 2);
    store.evict_receipts(store.clock().now());
    assert_eq!(
        store.done(&handle, attach.id, request).unwrap(),
        Verdict::Ended
    );
}

/// Only an attach granted an arena place leaves a receipt: no other attach
/// can carry a GET.
#[test]
fn only_an_arena_attach_leaves_a_receipt() {
    let store = store();
    let handle = stage(&store, 4096);
    let chunked = terms(false);
    let arena = terms(true);
    store.attach(&handle, chunked).unwrap();
    store.attach(&handle, arena).unwrap();
    store
        .done(&handle, chunked.id, done(ReadOutcome::Chunks, None))
        .unwrap();
    assert_eq!(store.receipt_count(), 0);
    store.clock().advance(ATTACH + MS);
    sweep(&store);
    assert_eq!(
        store.receipt_count(),
        1,
        "the expired arena attach left one"
    );
}

/// A free that takes a lapsed arena attach with it leaves the receipt the
/// sweep would have left. The done after it gets `Ended`, not `Unknown`.
#[test]
fn a_free_leaves_a_receipt_for_a_lapsed_arena_attach() {
    let store = store();
    let handle = stage(&store, 4096);
    let attach = terms(true);
    store.attach(&handle, attach).unwrap();
    store.clock().advance(ATTACH + MS);

    assert!(store.release_owner_hold(handle.id()));
    assert_eq!(store.anchor_count(), 0, "no live hold is left");
    assert_eq!(
        store
            .done(&handle, attach.id, done(ReadOutcome::Read, None))
            .unwrap(),
        Verdict::Ended
    );
}

/// Every call refuses a handle that names another instance, even when an
/// anchor here has its id.
#[test]
fn every_hold_call_refuses_another_instances_handle() {
    let store = store();
    let handle = stage(&store, 4096);
    let foreign = DataHandle::new(InstanceId::new_v4(), handle.id(), handle.len());
    let not_mine = |r: Result<(), HandleRefusal>| matches!(r, Err(HandleRefusal::NotMine { .. }));
    assert!(not_mine(store.view_anchor(&foreign).map(drop)));
    assert!(not_mine(store.attach(&foreign, terms(true)).map(drop)));
    assert!(not_mine(
        store.add_ref(&foreign, new_hold_id(), ATTACH).map(drop)
    ));
    assert!(not_mine(store.drop_ref(&foreign, new_hold_id())));
    assert!(not_mine(
        store.renew_ref(&foreign, new_hold_id(), ATTACH).map(drop)
    ));
    assert!(not_mine(
        store
            .done(&foreign, new_hold_id(), done(ReadOutcome::Read, None))
            .map(drop)
    ));
    assert!(matches!(
        store.chunk(&foreign, new_hold_id(), 0),
        Err(ChunkRefusal::Handle(HandleRefusal::NotMine { .. }))
    ));
}

/// A receipt answers only for the handle its attach was for, length too. A
/// done with the anchor's id and another length replayed the committed
/// verdict.
#[test]
fn a_receipt_does_not_answer_for_another_length() {
    let store = store();
    let handle = stage(&store, 1);
    let attach = terms(true);
    store.attach(&handle, attach).unwrap();
    store.release_owner_hold(handle.id());
    let request = done(ReadOutcome::Read, None);
    assert_eq!(
        store.done(&handle, attach.id, request).unwrap(),
        Verdict::Alive
    );
    assert_eq!(store.anchor_count(), 0);
    assert_eq!(
        store.done(&handle, attach.id, request).unwrap(),
        Verdict::Alive
    );

    let longer = DataHandle::new(handle.owner(), handle.id(), handle.len() + 1);
    assert_eq!(
        store.done(&longer, attach.id, request).unwrap(),
        Verdict::Unknown
    );
}

/// A handle with the anchor's id and another length names no anchor here.
#[test]
fn a_handle_of_another_length_names_no_anchor() {
    let store = store();
    let handle = stage(&store, 4096);
    let longer = DataHandle::new(handle.owner(), handle.id(), handle.len() + 1);
    assert!(matches!(
        store.attach(&longer, terms(true)),
        Err(HandleRefusal::NotFound { .. })
    ));
}

/// From the shutdown cutoff on, no deadline moves past it, and a new attach
/// that would end as it begins is refused.
#[test]
fn no_deadline_moves_past_the_shutdown_cutoff() {
    let store = store();
    let handle = stage(&store, 4096);
    let cutoff = store.clock().now() + Duration::from_secs(2);
    store.set_cutoff(Some(cutoff));
    let attach = terms(true);
    assert_eq!(store.attach(&handle, attach).unwrap(), cutoff);
    store.clock().advance(Duration::from_secs(1));
    assert!(store.renew_attaches([(handle.id(), attach.id)]).is_empty());
    store.clock().advance(Duration::from_secs(1));
    assert_eq!(
        store.renew_attaches([(handle.id(), attach.id)]),
        vec![attach.id],
        "the renewal did not move the deadline past the cutoff"
    );
    assert!(matches!(
        store.attach(&handle, terms(true)),
        Err(HandleRefusal::ShuttingDown { .. })
    ));
}

/// Under the bounded drain, a renewal and a pull still move an attach's
/// deadline, but never past the cutoff. A read can use the whole window the
/// caller gave shutdown, and no read holds the drain past it. A drain that
/// froze each deadline at the cutoff's start ended a read that renewed on
/// time.
#[test]
fn under_the_bounded_drain_renewals_and_pulls_stop_at_the_cutoff() {
    let store = store();
    let handle = stage(&store, 1);
    let pulled = terms(false);
    let renewed = terms(false);
    for attach in [pulled, renewed] {
        store.attach(&handle, attach).unwrap();
    }
    store.set_cutoff(Some(store.clock().now() + ATTACH * 3 / 2));
    store.clock().advance(ATTACH * 3 / 4);
    assert!(store.chunk(&handle, pulled.id, 0).is_ok());
    assert!(store.renew_attaches([(handle.id(), renewed.id)]).is_empty());

    // Past each attach's first deadline, before the cutoff.
    store.clock().advance(ATTACH / 2);
    assert!(
        store
            .renew_attaches([(handle.id(), pulled.id), (handle.id(), renewed.id)])
            .is_empty(),
        "an attach renewed before its deadline ended under the drain"
    );

    // At the cutoff both end, though each was renewed within its timeout.
    store.clock().advance(ATTACH / 4);
    let verdicts = [pulled, renewed].map(|attach| {
        store
            .done(&handle, attach.id, done(ReadOutcome::Abandoned, None))
            .unwrap()
    });
    assert_eq!(verdicts, [Verdict::Ended; 2]);
}

/// Once the drain closes attaches, a new attach is refused. An attach
/// granted before the close still renews, serves pulls and gets its done.
#[test]
fn a_closed_store_refuses_a_new_attach_and_keeps_a_live_one() {
    let store = store();
    let handle = stage(&store, 4096);
    let live = terms(false);
    store.attach(&handle, live).unwrap();

    store.close_attaches();
    assert!(matches!(
        store.attach(&handle, terms(false)),
        Err(HandleRefusal::ShuttingDown { .. })
    ));
    assert!(store.renew_attaches([(handle.id(), live.id)]).is_empty());
    assert!(store.chunk(&handle, live.id, 0).is_ok());
    assert_eq!(
        store
            .done(&handle, live.id, done(ReadOutcome::Read, None))
            .unwrap(),
        Verdict::Alive
    );
}

/// The drain waits for live attaches, and for live references that sends
/// handed off. It does not wait for the owner's reference, an app's
/// reference, or a lapsed hold. It names the earliest deadline it waits
/// for, so it can wake when that hold lapses.
#[test]
fn the_drain_waits_for_live_attaches_and_sent_references_only() {
    let store = store();
    assert_eq!(store.drain_wait(store.clock().now()), DrainWait::default());

    let app = stage(&store, 1);
    store
        .add_ref(&app, new_hold_id(), ATTACH * 4)
        .expect("an app's reference");
    let sent = stage(&store, 1);
    let (_, sent_deadline) = store
        .add_sent_ref(&sent, new_hold_id(), ATTACH * 2)
        .expect("a sent reference");
    store.release_owner_hold(sent.id());
    assert_eq!(
        store.drain_wait(store.clock().now()),
        DrainWait {
            attaches: 0,
            sent_refs: 1,
            next: Some(sent_deadline),
        }
    );

    let read = terms(false);
    let read_deadline = store.attach(&app, read).unwrap();
    assert_eq!(
        store.drain_wait(store.clock().now()),
        DrainWait {
            attaches: 1,
            sent_refs: 1,
            next: Some(read_deadline),
        }
    );

    store.clock().advance(ATTACH + MS);
    assert_eq!(
        store.drain_wait(store.clock().now()),
        DrainWait {
            attaches: 0,
            sent_refs: 1,
            next: Some(sent_deadline),
        },
        "a lapsed attach does not hold the drain, though no sweep has run"
    );
    store.clock().advance(ATTACH);
    assert_eq!(store.drain_wait(store.clock().now()), DrainWait::default());
}

/// Shutdown waits for the reference a send handed off, not for the
/// application's own references on the same anchor. Once a reader takes
/// the sent reference, the drain has nothing left to wait for, though the
/// application still holds the anchor.
#[test]
fn a_read_sent_payload_leaves_no_send_for_the_drain_to_wait_for() {
    let store = store();
    let handle = stage(&store, 4);
    let (sent, _) = store.add_sent_ref(&handle, new_hold_id(), ATTACH).unwrap();
    store.release_owner_hold(handle.id());
    let (app, _) = store.add_ref(&handle, new_hold_id(), ATTACH * 4).unwrap();
    let read = terms(false);
    store.attach(&handle, read).unwrap();
    let verdict = store
        .done(&handle, read.id, done(ReadOutcome::Chunks, Some(sent)))
        .unwrap();

    assert_eq!(verdict, Verdict::Alive);
    assert!(!store.holds_ref(handle.id(), sent));
    assert!(store.holds_ref(handle.id(), app));
    assert_eq!(store.drain_wait(store.clock().now()), DrainWait::default());
}

/// The lock order holds under load: done, renewal, pulls, sweeps and
/// evictions on many threads all finish. A call that took a receipt and then
/// an anchor's entry, against one that took them the other way, would
/// deadlock here.
#[test]
fn concurrent_hold_calls_finish() {
    const THREADS: usize = 8;
    const ROUNDS: usize = 200;
    let store = store();
    let (tx, rx) = std::sync::mpsc::channel();
    for t in 0..THREADS {
        let store = Arc::clone(&store);
        let tx = tx.clone();
        std::thread::spawn(move || {
            for round in 0..ROUNDS {
                let handle = stage(&store, 4096);
                let attach = AttachTerms {
                    timeout: MS * ((round % 3) as u32 + 1),
                    ..terms(true)
                };
                if store.attach(&handle, attach).is_err() {
                    continue;
                }
                let _ = store.chunk(&handle, attach.id, 0);
                store.renew_attaches([(handle.id(), attach.id)]);
                if (t + round) % 2 == 0 {
                    store.clock().advance(MS);
                    sweep(&store);
                    store.evict_receipts(store.clock().now());
                }
                let _ = store.done(&handle, attach.id, done(ReadOutcome::Read, None));
                store.release_owner_hold(handle.id());
            }
            let _ = tx.send(());
        });
    }
    for _ in 0..THREADS {
        rx.recv_timeout(Duration::from_secs(30))
            .expect("a hold call deadlocked or stalled");
    }
}
