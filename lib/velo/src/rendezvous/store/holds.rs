// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! The holds that keep an anchor's bytes, and the receipts of ended reads.
//!
//! | Hold | Deadline | Ends by |
//! |---|---|---|
//! | The owner's reference | None | Dropping the `DataAnchor` |
//! | A handed-off reference | Its time to live | A release, a `take`, or the deadline |
//! | An attach | Short, renewed while the read runs | `_rv_done`, or the deadline |
//!
//! # A hold ends at its deadline
//!
//! Every call compares a hold's deadline with the clock. The sweep only frees
//! what has already ended. So a renewal after the deadline fails even before
//! the sweep runs, and an ended attach never comes back.
//!
//! A call reads the clock after it takes the anchor's entry. The calls on one
//! anchor then see the time move forward in the order they hold the entry. A
//! call that read the clock first, and then waited for the entry, could renew
//! a hold that an earlier call had seen end.
//!
//! # One lock
//!
//! An anchor's references and attaches live in the anchor's own map entry. A
//! done decides the verdict, ends the attach, drops the reference and writes
//! the receipt while it holds that entry. Receipts live in their own map,
//! because they outlive the anchor. The order is always the anchor's entry,
//! then the receipts. Nothing takes an anchor's entry while it holds a
//! receipt. A `DashMap` that is asked for a shard the caller already holds
//! deadlocks rather than fails.
//!
//! # Freeing
//!
//! An anchor with no live reference is hidden: a new attach or reference gets
//! `NotFound`, and no call can give it a reference again. It is freed when no
//! attach is live either. A chunk copy holds the body's `Arc`, so the exact
//! allocation stays reserved until the copy has its bytes, even when the
//! anchor is freed during the copy. An expired attach frees its range at
//! once. A GET that runs late then reads reused memory, and the done after it
//! gets `Ended`.
//!
//! # Receipts
//!
//! Only an attach granted an arena place can carry a GET, so only those
//! leave a receipt. A done records its request and its verdict, and a retry
//! of the same request gets the same verdict. Another request for the same
//! attach gets `Unknown` and changes nothing. An attach that expired records
//! that, so the first done after it gets `Ended`. That done commits, and its
//! receipt is kept a full window from it. A receipt is evicted after the
//! receipt window, and a done after that gets `Unknown`.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use uuid::Uuid;

use super::{DataStore, MAX_REF_TTL, SlotBody, ensure_reaper};
use crate::rendezvous::handle::{AnchorId, DataHandle, HandleRefusal, new_anchor_id};
use crate::rendezvous::protocol::{ReadOutcome, Verdict};

/// The id of a reference or an attach: a UUID v7, as an anchor id is, so no
/// process makes the same one.
pub(crate) type HoldId = Uuid;

/// A new reference or attach id.
pub(crate) fn new_hold_id() -> HoldId {
    new_anchor_id()
}

/// The farthest ahead the wheel files a hold. A hold that lives longer is
/// filed again when its key comes due. The key of a reference released early
/// then stays at most this long, not for the rest of a time to live that can
/// be a year, and a store left with no hold stops its reaper.
const HOLD_HORIZON: Duration = Duration::from_secs(60);

/// Where the wheel files a hold whose deadline is `deadline`, at `now`.
fn filed_at(deadline: Instant, now: Instant) -> Instant {
    now.checked_add(HOLD_HORIZON)
        .map_or(deadline, |far| deadline.min(far))
}

/// The owner's clock for holds.
///
/// `Instant::now()`, plus an offset that tests move. `tokio::time::pause`
/// does not move `Instant`, and a paused runtime moves its own clock while it
/// is idle, which makes a test over a transport flaky.
#[derive(Default)]
pub(crate) struct Clock {
    #[cfg(any(test, feature = "test-helpers"))]
    offset_nanos: std::sync::atomic::AtomicU64,
}

impl Clock {
    pub(crate) fn now(&self) -> Instant {
        let now = Instant::now();
        #[cfg(any(test, feature = "test-helpers"))]
        {
            let offset = self.offset_nanos.load(std::sync::atomic::Ordering::Relaxed);
            if offset != 0 {
                return now + Duration::from_nanos(offset);
            }
        }
        now
    }

    /// Move this clock forward by `by`.
    #[cfg(test)]
    pub(crate) fn advance(&self, by: Duration) {
        let nanos = u64::try_from(by.as_nanos()).unwrap_or(u64::MAX);
        self.offset_nanos
            .fetch_add(nanos, std::sync::atomic::Ordering::Relaxed);
    }
}

/// The shutdown cutoff, or none. Every renewal and pull reads it, so a read
/// is one atomic load: nanoseconds after `base`, with `NONE` for no cutoff.
pub(crate) struct Cutoff {
    base: Instant,
    after_base: std::sync::atomic::AtomicU64,
}

impl Cutoff {
    const NONE: u64 = u64::MAX;

    pub(crate) fn new() -> Self {
        Self {
            base: Instant::now(),
            after_base: std::sync::atomic::AtomicU64::new(Self::NONE),
        }
    }

    pub(crate) fn get(&self) -> Option<Instant> {
        match self.after_base.load(std::sync::atomic::Ordering::Acquire) {
            Self::NONE => None,
            nanos => Some(self.base + Duration::from_nanos(nanos)),
        }
    }

    fn set(&self, at: Option<Instant>) {
        let nanos = at.map_or(Self::NONE, |at| {
            let after = at.saturating_duration_since(self.base).as_nanos();
            u64::try_from(after)
                .unwrap_or(Self::NONE)
                .min(Self::NONE - 1)
        });
        self.after_base
            .store(nanos, std::sync::atomic::Ordering::Release);
    }
}

/// A hold, filed in the deadline wheel at the bucket of its deadline.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct HoldKey {
    anchor: AnchorId,
    hold: HoldId,
}

/// One read in progress.
struct Attach {
    deadline: Instant,
    /// How far a renewal or a chunk pull moves the deadline.
    timeout: Duration,
    /// The chunk size the owner chose for this attach's reply route.
    chunk_size: u32,
    /// Granted an arena or a bounce place, so a GET may read under it.
    rdma: bool,
    /// The owner's bounce buffers, for a bounce place. They go back when
    /// the attach ends.
    bounce: Option<OwnerBounce>,
}

/// What keeps one anchor's bytes. See the module docs.
pub(crate) struct Anchor {
    body: Arc<SlotBody>,
    len: u64,
    /// The owner's own reference. It has no deadline.
    owner_ref: bool,
    /// Handed-off references.
    refs: HashMap<HoldId, Ref>,
    /// Attaches, live or lapsed. A lapsed one stays until a done, the sweep
    /// or a free removes it.
    attaches: HashMap<HoldId, Attach>,
}

/// A handed-off reference.
struct Ref {
    deadline: Instant,
    /// The wheel bucket of its live key. A due key from another bucket is
    /// left from before a renewal to an earlier deadline, which filed a new
    /// key, and the sweep drops it.
    filed: u64,
    /// A transparent send handed it off. Shutdown's drain waits for it,
    /// and a reader takes it once it has the payload. Other references on
    /// the same anchor belong to the application, which shutdown does not
    /// wait for.
    sent: bool,
}

impl Anchor {
    fn has_live_ref(&self, now: Instant) -> bool {
        self.owner_ref || self.refs.values().any(|r| r.deadline > now)
    }

    /// No live reference and no live attach. Nothing can make it live again:
    /// a new reference or attach needs a live reference.
    fn is_dead(&self, now: Instant) -> bool {
        !self.has_live_ref(now) && self.attaches.values().all(|a| a.deadline <= now)
    }

    /// End `hold` if its deadline has passed at `now`. Looks at that hold
    /// only. `bucket` is the bucket of the key that came due.
    fn end_if_due(&mut self, hold: HoldId, bucket: u64, now: Instant) -> Due {
        if let Some(attach) = self.attaches.get(&hold) {
            if attach.deadline > now {
                return Due::Later(attach.deadline);
            }
            let ended = self.attaches.remove(&hold);
            return Due::AttachEnded {
                receipt: ended.as_ref().is_some_and(|attach| attach.rdma),
                bounce: ended.and_then(|attach| attach.bounce),
            };
        }
        match self.refs.get(&hold) {
            Some(r) if r.filed != bucket => Due::Stale,
            Some(r) if r.deadline > now => Due::Later(r.deadline),
            Some(_) => {
                self.refs.remove(&hold);
                Due::RefEnded
            }
            None => Due::Gone,
        }
    }

    /// Note that `hold`'s live key is now in `bucket`. An attach has only
    /// one key, so only a reference keeps the bucket.
    fn note_filed(&mut self, hold: HoldId, bucket: u64) {
        if let Some(r) = self.refs.get_mut(&hold) {
            r.filed = bucket;
        }
    }
}

/// What the sweep found for one due key.
enum Due {
    /// The hold lives on: renewed since its key was filed.
    Later(Instant),
    /// The attach ended now. An arena or a bounce attach leaves a receipt.
    /// Its bounce buffers go back after the anchor's entry is let go.
    AttachEnded {
        receipt: bool,
        bounce: Option<OwnerBounce>,
    },
    /// The reference ended now.
    RefEnded,
    /// The reference has a live key in another bucket.
    Stale,
    /// A done, a release or an earlier key already ended it.
    Gone,
}

/// What shutdown's drain still waits for. See [`DataStore::drain_wait`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct DrainWait {
    /// Attaches whose deadline has not passed.
    pub(crate) attaches: usize,
    /// References that sends handed off, whose deadline has not passed.
    pub(crate) sent_refs: usize,
    /// The earliest deadline among those holds.
    pub(crate) next: Option<Instant>,
}

impl DrainWait {
    fn note(&mut self, deadline: Instant) {
        self.next = Some(self.next.map_or(deadline, |next| next.min(deadline)));
    }
}

/// What a reader's done asked for. A retry must ask for the same thing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct DoneRequest {
    pub(crate) outcome: ReadOutcome,
    /// The handed-off reference to drop, for a `take`.
    pub(crate) drop_ref: Option<HoldId>,
    /// Every GET this reader posted under the attach has completed.
    pub(crate) source_quiet: bool,
}

/// The record of an ended attach that may have carried a GET.
#[derive(Clone, Copy, Debug)]
struct Receipt {
    /// The anchor and length of the handle the attach was for. A done that
    /// names another handle gets nothing from this record.
    anchor: AnchorId,
    len: u64,
    /// The committed done and its verdict. `None` while the record says only
    /// that the attach expired.
    done: Option<(DoneRequest, Verdict)>,
    /// When the record goes. A done after an expiry moves it.
    evict_at: Instant,
}

impl Receipt {
    fn names(&self, handle: &DataHandle) -> bool {
        self.anchor == handle.id() && self.len == handle.len()
    }
}

/// What a done found for an attach its anchor no longer holds.
enum Replay {
    /// A retry of the committed done. It changes nothing.
    Retry(Verdict),
    /// Another request for a committed attach. It changes nothing.
    Conflict,
    /// The first done after the attach expired. It commits now.
    Expired,
    /// No record: not an arena attach, or its receipt was evicted.
    Absent,
}

/// The terms of a new attach, chosen by the owner's handler.
#[derive(Clone, Copy, Debug)]
pub(crate) struct AttachTerms {
    /// The new attach's id, made before the answer is sized.
    pub(crate) id: HoldId,
    pub(crate) timeout: Duration,
    pub(crate) chunk_size: u32,
    /// The answer gives an arena or a bounce place.
    pub(crate) rdma: bool,
}

/// What holds a staged anchor, as [`Velo::staged_holds`] reports it. For
/// tests only.
///
/// [`Velo::staged_holds`]: crate::Velo::staged_holds
#[cfg(feature = "test-helpers")]
#[doc(hidden)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct StagedHolds {
    /// The anchor's length, in bytes.
    pub len: u64,
    /// The bytes sit in this instance's arena.
    pub in_arena: bool,
    /// The owner still holds its reference: its `DataAnchor` lives.
    pub owner: bool,
    /// Handed-off references, live or past their deadline.
    pub refs: usize,
    /// Attaches, live or past their deadline.
    pub attaches: usize,
}

/// An anchor a new attach may name, as the owner's handler sees it before it
/// sizes its answer.
pub(crate) struct AnchorView {
    /// The body. Holding it keeps the allocation, so an offset read from it
    /// stays valid for an attach made from this view.
    pub(crate) body: Arc<SlotBody>,
    pub(crate) len: u64,
}

/// One chunk's range, with the body held until the bytes are copied.
pub(crate) struct ChunkHold {
    body: Arc<SlotBody>,
    offset: u64,
    len: usize,
}

impl ChunkHold {
    /// Copy the chunk out. `None` when the range is outside the body.
    pub(crate) fn read(&self) -> Option<Bytes> {
        self.body.read_at(self.offset, self.len)
    }
}

/// Why the owner refused a chunk pull.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub(crate) enum ChunkRefusal {
    #[error(transparent)]
    Handle(#[from] HandleRefusal),
    /// The attach has ended, or never existed here.
    #[error("rendezvous attach {attach} has ended")]
    Ended { attach: HoldId },
    /// The chunk starts at or past the anchor's end.
    #[error("chunk {index} is past the end of {handle}")]
    OutOfRange { handle: DataHandle, index: u32 },
}

/// What a sweep of holds ended.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct HoldSweep {
    /// Anchors freed because their last hold ended.
    pub(crate) freed: usize,
    /// Attaches ended at their deadline. A reference that ends at its
    /// deadline is not counted: that is how a hand-off nobody took ends.
    pub(crate) expired_attaches: usize,
}

/// The receipts of ended attaches, and when each is evicted.
#[derive(Default)]
pub(crate) struct Receipts {
    map: dashmap::DashMap<HoldId, Receipt>,
    /// In the order they were written. The window is fixed, so this is the
    /// order of eviction, give or take a write that raced another.
    queue: parking_lot::Mutex<VecDeque<(Instant, HoldId)>>,
}

impl DataStore {
    /// The anchor's entry for `handle`, if the handle is this instance's and
    /// the lengths match.
    fn anchor_mut(
        &self,
        handle: &DataHandle,
    ) -> Result<Option<dashmap::mapref::one::RefMut<'_, AnchorId, Anchor>>, HandleRefusal> {
        self.check_owner(handle)?;
        let anchor = self
            .anchors
            .get_mut(&handle.id())
            .filter(|anchor| anchor.len == handle.len());
        self.entry_taken();
        Ok(anchor)
    }

    /// Run the test hook that stands for a wait on the entry just taken.
    fn entry_taken(&self) {
        #[cfg(test)]
        if let Some(hook) = self.entry_taken.get() {
            hook(self);
        }
    }

    /// Refuse a handle that names another instance.
    pub(crate) fn check_owner(&self, handle: &DataHandle) -> Result<(), HandleRefusal> {
        if handle.owner() == self.owner() {
            Ok(())
        } else {
            Err(HandleRefusal::NotMine {
                handle: *handle,
                this: self.owner(),
            })
        }
    }

    /// Stage `body` as a new anchor that the owner holds, and return its
    /// handle.
    pub(crate) fn insert_anchor(&self, body: SlotBody) -> DataHandle {
        let started = Instant::now();
        let id = new_anchor_id();
        let len = body.total_len();
        // Counted in before the insert, so a free on another thread cannot
        // count the anchor out first and leave the gauge below 0.
        if let Some(m) = &self.metrics {
            m.inc_rendezvous_active_slots();
        }
        self.anchors.insert(
            id,
            Anchor {
                body: Arc::new(body),
                len,
                owner_ref: true,
                refs: HashMap::new(),
                attaches: HashMap::new(),
            },
        );
        if let Some(m) = &self.metrics {
            m.record_rendezvous_operation(
                crate::observability::RendezvousOp::Register,
                crate::observability::HandlerOutcome::Success,
                started.elapsed(),
            );
            m.record_rendezvous_bytes(
                crate::observability::RendezvousOp::Register,
                usize::try_from(len).unwrap_or(usize::MAX),
            );
        }
        DataHandle::new(self.owner(), id, len)
    }

    /// Drop the owner's reference. Returns whether this call dropped it.
    ///
    /// Synchronous and runtime-free, so a `DataAnchor` can call it from
    /// `Drop`.
    pub(crate) fn release_owner_hold(&self, id: AnchorId) -> bool {
        let dropped = match self.anchors.get_mut(&id) {
            Some(mut anchor) => std::mem::replace(&mut anchor.owner_ref, false),
            None => false,
        };
        if dropped {
            self.free_if_dead(id);
        }
        dropped
    }

    /// Add the handed-off reference `id`, which ends at `now + ttl`, with
    /// `ttl` cut to [`MAX_REF_TTL`]. Needs a live reference: a hidden anchor
    /// answers `NotFound`. The caller makes the id, so it can size the answer
    /// that carries it before the reference exists.
    pub(crate) fn add_ref(
        self: &Arc<Self>,
        handle: &DataHandle,
        id: HoldId,
        ttl: Duration,
    ) -> Result<(HoldId, Instant), HandleRefusal> {
        self.insert_ref(handle, id, ttl, false)
    }

    /// As [`add_ref`](Self::add_ref), for the reference a transparent send
    /// hands off. Shutdown's drain waits for it.
    pub(crate) fn add_sent_ref(
        self: &Arc<Self>,
        handle: &DataHandle,
        id: HoldId,
        ttl: Duration,
    ) -> Result<(HoldId, Instant), HandleRefusal> {
        self.insert_ref(handle, id, ttl, true)
    }

    fn insert_ref(
        self: &Arc<Self>,
        handle: &DataHandle,
        id: HoldId,
        ttl: Duration,
        sent: bool,
    ) -> Result<(HoldId, Instant), HandleRefusal> {
        let not_found = HandleRefusal::NotFound { handle: *handle };
        let (deadline, at) = {
            let mut anchor = self.anchor_mut(handle)?.ok_or(not_found)?;
            let now = self.clock.now();
            if !anchor.has_live_ref(now) {
                return Err(not_found);
            }
            let deadline = now.checked_add(ttl.min(MAX_REF_TTL)).ok_or(not_found)?;
            let (at, filed) = self.key_at(deadline, now);
            anchor.refs.insert(
                id,
                Ref {
                    deadline,
                    filed,
                    sent,
                },
            );
            (deadline, at)
        };
        self.file_hold(handle.id(), id, at);
        Ok((id, deadline))
    }

    /// Drop a handed-off reference. A second drop, or an id this anchor does
    /// not hold, changes nothing and is not an error.
    pub(crate) fn drop_ref(
        &self,
        handle: &DataHandle,
        ref_id: HoldId,
    ) -> Result<(), HandleRefusal> {
        let dropped = match self.anchor_mut(handle)? {
            Some(mut anchor) => anchor.refs.remove(&ref_id).is_some(),
            None => false,
        };
        if dropped {
            self.free_if_dead(handle.id());
        }
        Ok(())
    }

    /// Move a live reference's deadline to `now + ttl`, with `ttl` cut to
    /// [`MAX_REF_TTL`]. The deadline can move earlier: a renewal resets it.
    /// `None` when the reference has ended, even if the sweep has not run
    /// yet.
    pub(crate) fn renew_ref(
        self: &Arc<Self>,
        handle: &DataHandle,
        ref_id: HoldId,
        ttl: Duration,
    ) -> Result<Option<Instant>, HandleRefusal> {
        let (renewed, new_key) = {
            let Some(mut anchor) = self.anchor_mut(handle)? else {
                return Ok(None);
            };
            let now = self.clock.now();
            let Some(r) = anchor.refs.get_mut(&ref_id) else {
                return Ok(None);
            };
            if r.deadline <= now {
                return Ok(None);
            }
            let Some(target) = now.checked_add(ttl.min(MAX_REF_TTL)) else {
                return Ok(Some(r.deadline));
            };
            r.deadline = target;
            // The sweep looks at a hold no earlier than its key. A key due
            // before the live one needs a key of its own, and the old key
            // turns stale. A later deadline keeps the key it has.
            let (at, bucket) = self.key_at(target, now);
            let new_key = (bucket < r.filed).then(|| {
                r.filed = bucket;
                at
            });
            (target, new_key)
        };
        if let Some(at) = new_key {
            self.file_hold(handle.id(), ref_id, at);
        }
        Ok(Some(renewed))
    }

    /// The anchor `handle` names, for a new attach. `NotFound` when it is
    /// gone, hidden, or of another length.
    pub(crate) fn view_anchor(&self, handle: &DataHandle) -> Result<AnchorView, HandleRefusal> {
        self.check_owner(handle)?;
        let anchor = self.anchors.get(&handle.id());
        self.entry_taken();
        let now = self.clock.now();
        match anchor {
            Some(anchor) if anchor.len == handle.len() && anchor.has_live_ref(now) => {
                Ok(AnchorView {
                    body: Arc::clone(&anchor.body),
                    len: anchor.len,
                })
            }
            _ => Err(HandleRefusal::NotFound { handle: *handle }),
        }
    }

    /// As [`attach_owning`](Self::attach_owning), with no bounce buffers.
    #[cfg(test)]
    pub(crate) fn attach(
        self: &Arc<Self>,
        handle: &DataHandle,
        terms: AttachTerms,
    ) -> Result<Instant, HandleRefusal> {
        self.attach_owning(handle, terms, None)
    }

    /// Start an attach on the anchor `handle` names. Returns its deadline.
    /// `NotFound` when the anchor has no live reference. The attach owns
    /// `bounce` until it ends. A refused attach gives the buffers back.
    pub(crate) fn attach_owning(
        self: &Arc<Self>,
        handle: &DataHandle,
        terms: AttachTerms,
        bounce: Option<OwnerBounce>,
    ) -> Result<Instant, HandleRefusal> {
        let not_found = HandleRefusal::NotFound { handle: *handle };
        let (deadline, at) = {
            let mut anchor = self.anchor_mut(handle)?.ok_or(not_found)?;
            let now = self.clock.now();
            if !anchor.has_live_ref(now) {
                return Err(not_found);
            }
            // Read under the entry: the drain closes attaches, then reads
            // every entry, so it sees this attach or this attach sees the
            // close.
            let shutting_down = HandleRefusal::ShuttingDown { handle: *handle };
            if self
                .attaches_closed
                .load(std::sync::atomic::Ordering::Acquire)
            {
                return Err(shutting_down);
            }
            // Past the shutdown cutoff, an attach would end as it began.
            let deadline = self.bound(now.checked_add(terms.timeout).ok_or(not_found)?);
            if deadline <= now {
                return Err(shutting_down);
            }
            anchor.attaches.insert(
                terms.id,
                Attach {
                    deadline,
                    timeout: terms.timeout,
                    chunk_size: terms.chunk_size,
                    rdma: terms.rdma,
                    bounce,
                },
            );
            (deadline, filed_at(deadline, now))
        };
        self.file_hold(handle.id(), terms.id, at);
        Ok(deadline)
    }

    /// Renew each live attach in `entries`. Returns the ids that are not
    /// live: ended, lapsed, or unknown here.
    pub(crate) fn renew_attaches(
        &self,
        entries: impl IntoIterator<Item = (AnchorId, HoldId)>,
    ) -> Vec<HoldId> {
        let mut ended = Vec::new();
        for (anchor_id, attach_id) in entries {
            let renewed = self
                .anchors
                .get_mut(&anchor_id)
                .and_then(|mut anchor| {
                    self.entry_taken();
                    let now = self.clock.now();
                    let attach = anchor.attaches.get_mut(&attach_id)?;
                    if attach.deadline <= now {
                        return None;
                    }
                    self.extend(attach, now);
                    Some(())
                })
                .is_some();
            if !renewed {
                ended.push(attach_id);
            }
        }
        ended
    }

    /// Serve chunk `index` of a live attach: check the attach and the range,
    /// move the deadline out, and hold the body for the copy. A refused pull
    /// moves no deadline.
    pub(crate) fn chunk(
        &self,
        handle: &DataHandle,
        attach_id: HoldId,
        index: u32,
    ) -> Result<ChunkHold, ChunkRefusal> {
        let ended = ChunkRefusal::Ended { attach: attach_id };
        let mut anchor = self.anchor_mut(handle)?.ok_or(ended)?;
        let now = self.clock.now();
        let len = anchor.len;
        let body = Arc::clone(&anchor.body);
        let attach = anchor.attaches.get_mut(&attach_id).ok_or(ended)?;
        if attach.deadline <= now {
            return Err(ended);
        }
        let size = u64::from(attach.chunk_size);
        let offset = u64::from(index)
            .checked_mul(size)
            .filter(|&offset| offset < len)
            .ok_or(ChunkRefusal::OutOfRange {
                handle: *handle,
                index,
            })?;
        self.extend(attach, now);
        let chunk = size.min(len - offset);
        Ok(ChunkHold {
            body,
            offset,
            len: usize::try_from(chunk).unwrap_or(usize::MAX),
        })
    }

    /// End an attach and decide its verdict, as an `_rv_done` asks.
    ///
    /// A known attach answers `Alive` when it was live and `Ended` when its
    /// deadline had passed. A `Read` that is `Alive` drops `drop_ref`. A
    /// complete chunk-only read drops it whatever the verdict, because each
    /// chunk was copied under a live attach. An abandoned read drops nothing.
    /// A missing reference counts as dropped.
    ///
    /// A retry of a recorded request gets the recorded verdict and changes
    /// nothing. Another request for a recorded attach gets `Unknown`, and
    /// changes nothing either.
    pub(crate) fn done(
        &self,
        handle: &DataHandle,
        attach_id: HoldId,
        request: DoneRequest,
    ) -> Result<Verdict, HandleRefusal> {
        let anchor_id = handle.id();
        let mut held = false;
        // Given back after the anchor's entry is let go, so the arena's
        // locks never nest under it.
        let mut _released = None;
        let verdict = match self.anchor_mut(handle)? {
            Some(mut anchor) => {
                let now = self.clock.now();
                let (verdict, commits) = match anchor.attaches.remove(&attach_id) {
                    Some(attach) => {
                        let verdict = if attach.deadline > now {
                            Verdict::Alive
                        } else {
                            Verdict::Ended
                        };
                        if attach.rdma {
                            self.record_receipt(attach_id, handle, Some((request, verdict)), now);
                        }
                        _released = attach.bounce;
                        (verdict, true)
                    }
                    None => self.replay(handle, attach_id, request, now),
                };
                let drop = commits
                    && match request.outcome {
                        ReadOutcome::Read => verdict == Verdict::Alive,
                        ReadOutcome::Chunks => true,
                        ReadOutcome::Abandoned => false,
                    };
                if drop && let Some(ref_id) = request.drop_ref {
                    anchor.refs.remove(&ref_id);
                }
                held = true;
                verdict
            }
            // The anchor is gone, and its references with it.
            None => self.replay(handle, attach_id, request, self.clock.now()).0,
        };
        if held {
            self.free_if_dead(anchor_id);
        }
        Ok(verdict)
    }

    /// The verdict for a done whose attach this anchor no longer holds, and
    /// whether the done commits: only a done that commits may drop its
    /// reference. A retry or a conflicting request changes nothing. The
    /// first done after an expiry commits, and its receipt is kept for a full
    /// window from now. A done with no record commits, so a complete chunk
    /// read drops its reference after its receipt is gone.
    fn replay(
        &self,
        handle: &DataHandle,
        attach_id: HoldId,
        request: DoneRequest,
        now: Instant,
    ) -> (Verdict, bool) {
        let found = match self.receipts.map.get_mut(&attach_id) {
            None => Replay::Absent,
            Some(receipt) if !receipt.names(handle) => Replay::Conflict,
            Some(mut receipt) => match receipt.done {
                Some((recorded, verdict)) if recorded == request => Replay::Retry(verdict),
                Some(_) => Replay::Conflict,
                // In the same step that read it, so two dones that race
                // cannot both commit.
                None => {
                    receipt.done = Some((request, Verdict::Ended));
                    receipt.evict_at = self.evict_at(now);
                    Replay::Expired
                }
            },
        };
        match found {
            Replay::Retry(verdict) => (verdict, false),
            Replay::Conflict => (Verdict::Unknown, false),
            Replay::Expired => {
                self.receipts
                    .queue
                    .lock()
                    .push_back((self.evict_at(now), attach_id));
                (Verdict::Ended, true)
            }
            Replay::Absent => (Verdict::Unknown, true),
        }
    }

    /// When a receipt written at `now` goes.
    fn evict_at(&self, now: Instant) -> Instant {
        now.checked_add(self.receipt_window).unwrap_or(now)
    }

    /// Write a receipt for the attach on `handle`: its committed done, or
    /// `None` for an expiry. Called with the anchor's entry held, or inside
    /// the free that removes it, which is the lock order the module docs
    /// give.
    fn record_receipt(
        &self,
        attach_id: HoldId,
        handle: &DataHandle,
        done: Option<(DoneRequest, Verdict)>,
        now: Instant,
    ) {
        let evict_at = self.evict_at(now);
        self.receipts.map.insert(
            attach_id,
            Receipt {
                anchor: handle.id(),
                len: handle.len(),
                done,
                evict_at,
            },
        );
        self.receipts.queue.lock().push_back((evict_at, attach_id));
    }

    /// File a hold's key in the deadline wheel at `at`, from
    /// [`filed_at`], and make sure a sweep runs.
    fn file_hold(self: &Arc<Self>, anchor: AnchorId, hold: HoldId, at: Instant) {
        self.hold_wheel.file(HoldKey { anchor, hold }, at);
        ensure_reaper(self);
    }

    /// Where the key of a hold with `deadline`, set at `now`, goes: the
    /// time, and its bucket in the wheel.
    fn key_at(&self, deadline: Instant, now: Instant) -> (Instant, u64) {
        let at = filed_at(deadline, now);
        (at, self.hold_wheel.bucket_of(at))
    }

    /// Free the anchor if nothing holds it, and return whether this call
    /// freed it. A lapsed arena attach that goes with it leaves its receipt
    /// while the entry is still held, so a done finds the attach or the
    /// receipt, never neither. A free drops the store's `Arc` of the body. A
    /// chunk copy still running keeps its own.
    fn free_if_dead(&self, id: AnchorId) -> bool {
        let freed = self
            .anchors
            .remove_if(&id, |_, anchor| {
                let now = self.clock.now();
                if !anchor.is_dead(now) {
                    return false;
                }
                let handle = DataHandle::new(self.owner(), id, anchor.len);
                for (&attach_id, attach) in &anchor.attaches {
                    if attach.rdma {
                        self.record_receipt(attach_id, &handle, None, now);
                    }
                }
                true
            })
            .is_some();
        if freed {
            self.note_slot_removed();
        }
        freed
    }

    /// Move a live attach's deadline to `now` plus its timeout, never
    /// earlier, and never past the shutdown cutoff once one is set. A read
    /// can use the whole shutdown window, and no read holds the drain past
    /// it.
    fn extend(&self, attach: &mut Attach, now: Instant) {
        if let Some(target) = now.checked_add(attach.timeout) {
            attach.deadline = attach.deadline.max(self.bound(target));
        }
    }

    /// A deadline, no later than the shutdown cutoff once one is set.
    fn bound(&self, at: Instant) -> Instant {
        match self.cutoff.get() {
            Some(cutoff) => at.min(cutoff),
            None => at,
        }
    }

    /// End every hold whose deadline has passed at `now`, and free the
    /// anchors left with no hold.
    ///
    /// Every hold has a key of its own, due no later than its deadline, so
    /// each lapsed hold is ended by its own key. A key costs one lookup, and
    /// the sweep takes each anchor's entry once. It never scans an anchor's
    /// other holds: a busy anchor has a key for each attach that ended, and a
    /// scan per key made the sweep quadratic in them.
    pub(crate) fn sweep_holds(&self, now: Instant) -> HoldSweep {
        let mut sweep = HoldSweep::default();
        let mut due: HashMap<AnchorId, Vec<(u64, HoldId)>> = HashMap::new();
        for (bucket, keys) in self.hold_wheel.take_due(now) {
            for key in keys {
                due.entry(key.anchor).or_default().push((bucket, key.hold));
            }
        }
        #[cfg(test)]
        if let Some(hook) = self.sweep_listed.get() {
            hook(self);
        }
        let mut later = Vec::new();
        // Given back after the anchor's entry is let go, so the arena's
        // locks never nest under it.
        let mut released = Vec::new();
        for (anchor_id, holds) in due {
            {
                let Some(mut anchor) = self.anchors.get_mut(&anchor_id) else {
                    continue;
                };
                #[cfg(test)]
                self.hold_sweep_entries
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let handle = DataHandle::new(self.owner(), anchor_id, anchor.len);
                for (bucket, hold) in holds {
                    match anchor.end_if_due(hold, bucket, now) {
                        Due::Later(deadline) => {
                            let (at, next) = self.key_at(deadline, now);
                            anchor.note_filed(hold, next);
                            later.push((
                                HoldKey {
                                    anchor: anchor_id,
                                    hold,
                                },
                                at,
                            ));
                        }
                        Due::AttachEnded { receipt, bounce } => {
                            sweep.expired_attaches += 1;
                            if receipt {
                                self.record_receipt(hold, &handle, None, now);
                            }
                            released.extend(bounce);
                        }
                        Due::RefEnded | Due::Stale | Due::Gone => {}
                    }
                }
            }
            released.clear();
            if self.free_if_dead(anchor_id) {
                sweep.freed += 1;
            }
        }
        self.hold_wheel.file_all(&later);
        if sweep.expired_attaches != 0 {
            self.note_expired_attaches(sweep.expired_attaches);
        }
        sweep
    }

    /// Count the attaches a sweep ended at their deadline, and log one line
    /// for the sweep: a reader that stops with many attaches has them end
    /// together.
    fn note_expired_attaches(&self, attaches: usize) {
        #[cfg(test)]
        self.reap_warnings
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        tracing::warn!(
            attaches,
            "rendezvous: ended attaches past their deadline; their readers neither renewed \
             nor ended them"
        );
        if let Some(m) = &self.metrics {
            m.record_rendezvous_attaches_expired(attaches);
        }
    }

    /// Evict the receipts whose window has passed at `now`. Returns how many.
    pub(crate) fn evict_receipts(&self, now: Instant) -> usize {
        let due: Vec<HoldId> = {
            let mut queue = self.receipts.queue.lock();
            let mut due = Vec::new();
            while let Some(&(at, id)) = queue.front() {
                if at > now {
                    break;
                }
                queue.pop_front();
                due.push(id);
            }
            due
        };
        // A receipt a later done moved has a later entry of its own.
        due.iter()
            .filter(|id| {
                self.receipts
                    .map
                    .remove_if(id, |_, receipt| receipt.evict_at <= now)
                    .is_some()
            })
            .count()
    }

    /// Whether a hold deadline or a receipt is waiting for a sweep.
    pub(crate) fn holds_pending(&self) -> bool {
        !self.hold_wheel.is_empty() || !self.receipts.queue.lock().is_empty()
    }

    /// Set the shutdown cutoff, or clear it with `None`. From here no
    /// renewal or pull moves a deadline past it, and a new attach ends by
    /// it. A later call replaces it: a shutdown that follows a cancelled one
    /// counts its budget from its own start.
    pub(crate) fn set_cutoff(&self, at: Option<Instant>) {
        self.cutoff.set(at);
    }

    /// The shutdown cutoff, if one is set.
    pub(crate) fn cutoff(&self) -> Option<Instant> {
        self.cutoff.get()
    }

    /// Refuse every new attach from here on. Attaches already granted keep
    /// their renewals, pulls and dones.
    pub(crate) fn close_attaches(&self) {
        #[cfg(test)]
        if let Some(hook) = self.closing.get() {
            hook(self);
        }
        self.attaches_closed
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Whether the drain closed attaches.
    #[cfg(test)]
    pub(crate) fn attaches_closed(&self) -> bool {
        self.attaches_closed
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Count the holds shutdown's drain waits for at `now`: live attaches,
    /// and the live references that a send handed off. One pass over
    /// the anchors, which reads each entry and changes nothing, so a lapsed
    /// hold stays for the sweep to end.
    pub(crate) fn drain_wait(&self, now: Instant) -> DrainWait {
        let mut wait = DrainWait::default();
        for anchor in self.anchors.iter() {
            for attach in anchor.attaches.values() {
                if attach.deadline > now {
                    wait.attaches += 1;
                    wait.note(attach.deadline);
                }
            }
            for r in anchor.refs.values() {
                if r.sent && r.deadline > now {
                    wait.sent_refs += 1;
                    wait.note(r.deadline);
                }
            }
        }
        wait
    }

    /// The owner's clock for holds.
    pub(crate) fn clock(&self) -> &Clock {
        &self.clock
    }

    /// How long an attach lives without a renewal or a chunk pull.
    pub(crate) fn attach_timeout(&self) -> Duration {
        self.attach_timeout
    }

    /// How long the receipt of an ended attach is kept.
    pub(crate) fn receipt_window(&self) -> Duration {
        self.receipt_window
    }

    /// The deadline of a staged message's reference when its send has none.
    pub(crate) fn handoff_timeout(&self) -> Duration {
        self.handoff_timeout
    }

    /// Anchors this store holds.
    #[cfg(test)]
    pub(crate) fn anchor_count(&self) -> usize {
        self.anchors.len()
    }

    /// The length of the anchor `handle` names, while any hold keeps its
    /// entry: the owner's, a reference's, or an attach's, even one past its
    /// deadline that no sweep has ended yet. `None` once it is freed, or
    /// when the owner would refuse `handle`.
    #[cfg(feature = "test-helpers")]
    pub(crate) fn held_anchor_len(&self, handle: &DataHandle) -> Option<u64> {
        self.check_owner(handle).ok()?;
        self.anchors
            .get(&handle.id())
            .filter(|anchor| anchor.len == handle.len())
            .map(|anchor| anchor.len)
    }

    /// What holds the anchor `handle` names, while any hold keeps it.
    /// `None` once it is freed, or when the owner would refuse `handle`.
    #[cfg(feature = "test-helpers")]
    pub(crate) fn staged_holds(&self, handle: &DataHandle) -> Option<StagedHolds> {
        self.check_owner(handle).ok()?;
        let anchor = self.anchors.get(&handle.id())?;
        if anchor.len != handle.len() {
            return None;
        }
        #[cfg(all(target_os = "linux", feature = "ucx"))]
        let in_arena = matches!(*anchor.body, SlotBody::Pinned(_));
        #[cfg(not(all(target_os = "linux", feature = "ucx")))]
        let in_arena = false;
        Some(StagedHolds {
            len: anchor.len,
            in_arena,
            owner: anchor.owner_ref,
            refs: anchor.refs.len(),
            attaches: anchor.attaches.len(),
        })
    }

    /// The lengths of every anchor this store holds, in no order.
    #[cfg(feature = "test-helpers")]
    pub(crate) fn anchor_lens(&self) -> Vec<u64> {
        self.anchors.iter().map(|anchor| anchor.len).collect()
    }

    /// Receipts this store holds.
    #[cfg(test)]
    pub(crate) fn receipt_count(&self) -> usize {
        self.receipts.map.len()
    }

    /// Handed-off references the anchor holds, live or lapsed.
    #[cfg(test)]
    pub(crate) fn ref_count(&self, id: AnchorId) -> usize {
        self.anchors.get(&id).map_or(0, |anchor| anchor.refs.len())
    }

    /// Whether the anchor is still held, hidden or not.
    #[cfg(test)]
    pub(crate) fn holds_anchor(&self, id: AnchorId) -> bool {
        self.anchors.contains_key(&id)
    }

    /// Whether the anchor holds the handed-off reference `ref_id`, live or
    /// lapsed.
    #[cfg(test)]
    pub(crate) fn holds_ref(&self, id: AnchorId, ref_id: HoldId) -> bool {
        self.anchors
            .get(&id)
            .is_some_and(|anchor| anchor.refs.contains_key(&ref_id))
    }

    /// Attaches the anchor holds, live or lapsed.
    #[cfg(test)]
    pub(crate) fn attach_count(&self, id: AnchorId) -> usize {
        self.anchors
            .get(&id)
            .map_or(0, |anchor| anchor.attaches.len())
    }
}

#[cfg(all(target_os = "linux", feature = "ucx"))]
mod bounce;
#[cfg(all(test, target_os = "linux", feature = "ucx"))]
pub(crate) use bounce::FillSeams;
#[cfg(all(target_os = "linux", feature = "ucx"))]
pub(crate) use bounce::{FillRefusal, OwnerBounce};

/// No build without the RDMA path has bounce buffers, so no attach owns
/// any.
#[cfg(not(all(target_os = "linux", feature = "ucx")))]
pub(crate) enum OwnerBounce {}

#[cfg(test)]
mod tests;
