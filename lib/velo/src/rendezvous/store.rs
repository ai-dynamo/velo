// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Data store: the owner-side registry of staged rendezvous data.
//!
//! [`DataStore`] holds the anchors this instance staged, keyed by anchor id,
//! the holds that keep each one, and the receipts of ended reads. The rules
//! the holds follow are in [`holds`].
//!
//! # One fact, one field
//!
//! An anchor's body is a [`SlotBody`], not a `Bytes` plus a mode flag plus
//! an optional registration. The three-field shape makes states
//! representable that cannot be true, pinned with no registration for one,
//! and every reader then has to decide which field to believe. The enum
//! makes the mode a *consequence* of the body.
//!
//! # Pinned anchors still answer the chunked path
//!
//! Every read path here serves both bodies. A pinned anchor is host memory
//! that a peer *may* read with an RDMA GET, not memory that only an RDMA
//! reader can reach: a reader without the UCX transport, one whose GET
//! failed, and one below the RDMA size threshold all read it by chunks.
//! Bifurcating the two, a pinned body that refuses other readers, was an
//! earlier version's worst property, and this store never reintroduces it.
//!
//! # How a sweep finds the holds that are due
//!
//! A hold's deadline lives in its anchor, and its key is also filed in a
//! wheel of 10 ms time buckets, at the bucket of its deadline. A sweep takes
//! every bucket at or before now, whole, and reads only the holds in them.
//! A renewal writes the new deadline into the anchor and leaves the wheel
//! alone. A sweep that meets a renewed hold files it again at its new
//! deadline, and drops the key of a hold that has ended. The sweep runs only
//! while a deadline or a receipt is pending: see [`ensure_reaper`].

use std::collections::BTreeMap;
#[cfg(test)]
use std::sync::atomic::AtomicU64;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use bytes::Bytes;
use dashmap::DashMap;

use velo_ext::InstanceId;

use crate::observability::VeloMetrics;
use crate::rendezvous::handle::AnchorId;

pub(crate) mod holds;

/// Default chunk size for chunked transfers (512 KiB).
pub const DEFAULT_CHUNK_SIZE: u32 = 512 * 1024;

/// How long the owner keeps the receipt of an ended attach, unless the
/// builder sets another window.
pub(crate) const DEFAULT_RECEIPT_WINDOW: Duration = Duration::from_secs(30);

/// How long an attach lives without a renewal or a chunk pull, unless the
/// builder sets another timeout.
pub(crate) const DEFAULT_ATTACH_TIMEOUT: Duration = Duration::from_secs(30);

/// The deadline of a staged message's reference when its send has none,
/// unless the builder sets another.
pub(crate) const DEFAULT_HANDOFF_TIMEOUT: Duration = Duration::from_secs(60);

/// The shortest attach timeout. The reader renews at 30% of it, so a shorter
/// one would renew faster than a round trip on a loaded host.
pub(crate) const MIN_ATTACH_TIMEOUT: Duration = Duration::from_secs(1);

/// How long an attach lives, how long its receipt is kept, and the deadline
/// of a staged message's reference when its send has none.
#[derive(Clone, Copy, Debug)]
pub(crate) struct HoldTimeouts {
    pub(crate) attach: Duration,
    pub(crate) receipt_window: Duration,
    pub(crate) handoff: Duration,
}

impl Default for HoldTimeouts {
    fn default() -> Self {
        Self {
            attach: DEFAULT_ATTACH_TIMEOUT,
            receipt_window: DEFAULT_RECEIPT_WINDOW,
            handoff: DEFAULT_HANDOFF_TIMEOUT,
        }
    }
}

/// The longest time to live a handed-off reference gets. A longer one is
/// cut to this, so a caller that asks for "forever" gets a year, not a
/// refusal from a clock that cannot add the time.
pub(crate) const MAX_REF_TTL: Duration = Duration::from_secs(365 * 24 * 3600);

/// How data is staged in memory, for a test.
///
/// Derived from [`SlotBody`] on every query rather than stored beside it, so
/// the two cannot drift.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StageMode {
    /// Plain heap bytes, served by chunks.
    InMemory,
    /// RDMA-registered memory: served by an RDMA GET to a reader that can do
    /// one, and by chunks to everybody else.
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    Pinned,
}

/// The staged payload of an anchor.
///
/// # Why the pinned variant is feature-gated rather than always present
///
/// `PinnedSlot` owns an arena allocation, which exists only when there is an
/// RDMA backend to have registered the arena. A
/// variant that could never be constructed would still force every match here
/// to carry an arm for it, and every one of those arms would be dead code
/// asserting something impossible. Gating the variant instead means the
/// non-`ucx` build's match arms are the honest ones: there is one body, and it
/// is bytes. The cost is `#[cfg]` on a handful of match arms below, which is
/// the smaller and more local price.
pub(crate) enum SlotBody {
    /// Plain heap bytes.
    InMemory(Bytes),
    /// Registered memory a peer may read directly.
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    Pinned(super::pinned::PinnedSlot),
}

impl SlotBody {
    /// Where this body is staged, for a test.
    #[cfg(test)]
    pub(crate) fn stage_mode(&self) -> StageMode {
        match self {
            Self::InMemory(_) => StageMode::InMemory,
            #[cfg(all(target_os = "linux", feature = "ucx"))]
            Self::Pinned(slot) => slot.stage_mode(),
        }
    }

    /// Staged length in bytes.
    pub(crate) fn total_len(&self) -> u64 {
        match self {
            Self::InMemory(data) => data.len() as u64,
            #[cfg(all(target_os = "linux", feature = "ucx"))]
            Self::Pinned(slot) => slot.len(),
        }
    }

    /// Copy `len` bytes from `offset` into fresh memory.
    ///
    /// `None` for a range outside the body, or for pinned memory whose
    /// registration has gone away underneath it.
    fn read_at(&self, offset: u64, len: usize) -> Option<Bytes> {
        match self {
            Self::InMemory(data) => {
                let start = usize::try_from(offset).ok()?;
                let end = start.checked_add(len)?;
                if end > data.len() {
                    return None;
                }
                // Cheap: a `Bytes` slice is a refcount bump, not a copy.
                Some(data.slice(start..end))
            }
            #[cfg(all(target_os = "linux", feature = "ucx"))]
            Self::Pinned(slot) => slot.read_at(offset, len),
        }
    }

    /// The whole body: the same `Bytes` for heap bytes, a copy of arena
    /// bytes.
    pub(crate) fn to_bytes(&self) -> Option<Bytes> {
        match self {
            Self::InMemory(data) => Some(data.clone()),
            #[cfg(all(target_os = "linux", feature = "ucx"))]
            Self::Pinned(slot) => slot.to_bytes(),
        }
    }

    /// Copy the whole body into the front of `dest`. False, and nothing
    /// copied, when `dest` is shorter than the body.
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    pub(crate) fn copy_into(&self, dest: &mut [u8]) -> bool {
        match self {
            Self::InMemory(data) => match dest.get_mut(..data.len()) {
                Some(dest) => {
                    dest.copy_from_slice(data);
                    true
                }
                None => false,
            },
            Self::Pinned(slot) => slot.copy_into(dest),
        }
    }
}

/// How much time one bucket of the deadline wheel covers.
const BUCKET_WIDTH: Duration = Duration::from_millis(10);

/// Hold keys, filed by the bucket of their deadline.
///
/// An index, not a record: the sweep reads each deadline from the anchor's
/// holds, so a key filed at an old deadline, or filed twice, or left by a
/// hold that ended, costs one lookup and never ends a hold early. A
/// reference keeps the bucket of its live key, and the sweep drops a key
/// from any other bucket, so a stale key is not filed again.
struct DeadlineWheel<K> {
    /// Bucket 0 starts here.
    epoch: Instant,
    buckets: parking_lot::Mutex<BTreeMap<u64, Vec<K>>>,
}

impl<K: Copy> DeadlineWheel<K> {
    fn new() -> Self {
        Self {
            epoch: Instant::now(),
            buckets: parking_lot::Mutex::new(BTreeMap::new()),
        }
    }

    /// The bucket `at` falls in. An instant before the epoch is bucket 0.
    fn bucket_of(&self, at: Instant) -> u64 {
        let ticks = at.saturating_duration_since(self.epoch).as_nanos() / BUCKET_WIDTH.as_nanos();
        u64::try_from(ticks).unwrap_or(u64::MAX)
    }

    fn file(&self, key: K, at: Instant) {
        let bucket = self.bucket_of(at);
        self.buckets.lock().entry(bucket).or_default().push(key);
    }

    fn file_all(&self, keys: &[(K, Instant)]) {
        if keys.is_empty() {
            return;
        }
        let mut buckets = self.buckets.lock();
        for &(key, at) in keys {
            buckets.entry(self.bucket_of(at)).or_default().push(key);
        }
    }

    /// Take every bucket at or before the one `now` falls in, in one step.
    /// A key that is not yet due is filed again by the caller, after this
    /// returns. Taking bucket by bucket while filing would take that key
    /// again, without end.
    fn take_due(&self, now: Instant) -> BTreeMap<u64, Vec<K>> {
        let due = self.bucket_of(now);
        let mut buckets = self.buckets.lock();
        // A split builds new tree nodes even when it takes nothing.
        if buckets
            .first_key_value()
            .is_none_or(|(&first, _)| first > due)
        {
            return BTreeMap::new();
        }
        match due.checked_add(1) {
            Some(next) => {
                let later = buckets.split_off(&next);
                std::mem::replace(&mut *buckets, later)
            }
            None => std::mem::take(&mut *buckets),
        }
    }

    /// Keys filed, counting a key filed twice twice.
    #[cfg(test)]
    fn filed(&self) -> usize {
        self.buckets.lock().values().map(Vec::len).sum()
    }

    fn is_empty(&self) -> bool {
        self.buckets.lock().is_empty()
    }
}

/// A test's code to run at a fixed point inside a store call.
#[cfg(test)]
type StoreHook = Box<dyn Fn(&DataStore) + Send + Sync>;

/// A done the `_rv_done` handler answered: its outcome and the verdict.
#[cfg(test)]
pub(crate) type DoneRecord = (
    crate::rendezvous::protocol::ReadOutcome,
    crate::rendezvous::protocol::Verdict,
);

/// Owner-side registry of staged rendezvous data.
///
/// Holds the anchors keyed by anchor id, the holds on them, and the receipts
/// of ended reads. Thread-safe via [`DashMap`] and atomic counters.
pub struct DataStore {
    /// The instance this store stages data for. Every handle it mints names
    /// it, and the hold calls refuse any other.
    owner: InstanceId,
    /// Whether [`ensure_reaper`]'s sweep is running, and what stops it.
    reaper: Reaper,
    /// Anchors and the holds on them. See [`holds`].
    anchors: DashMap<AnchorId, holds::Anchor>,
    /// The receipts of ended attaches that may have carried a GET.
    receipts: holds::Receipts,
    /// How long a receipt is kept.
    receipt_window: Duration,
    /// How long an attach lives without a renewal or a chunk pull.
    attach_timeout: Duration,
    /// The deadline of a staged message's reference when its send has none.
    handoff_timeout: Duration,
    /// References and attaches with a deadline, by the bucket of that
    /// deadline. Times come from `clock`.
    hold_wheel: DeadlineWheel<holds::HoldKey>,
    /// The owner's clock for holds.
    clock: holds::Clock,
    /// Set by the latest shutdown call with a bounded drain. From then on
    /// no renewal or pull moves a deadline past it, and a new attach ends
    /// by it.
    cutoff: holds::Cutoff,
    /// Set when shutdown's drain has nothing left to wait for. From then on
    /// no new attach is granted.
    attaches_closed: AtomicBool,
    /// Runs right after a hold call takes an anchor's entry, so a test can
    /// move the clock as if the call had waited for the entry.
    #[cfg(test)]
    entry_taken: std::sync::OnceLock<StoreHook>,
    /// Runs after a hold sweep took its due keys, before it takes an
    /// anchor's entry, so a test can end a hold the sweep has listed.
    #[cfg(test)]
    sweep_listed: std::sync::OnceLock<StoreHook>,
    /// Runs when shutdown's drain is about to close attaches, so a test can
    /// get an attach granted just before the close.
    #[cfg(test)]
    closing: std::sync::OnceLock<StoreHook>,
    /// Runs when shutdown's drain found no live hold, before it waits for
    /// the handlers in flight, so a test can start one there.
    #[cfg(test)]
    drain_quiet: std::sync::OnceLock<StoreHook>,
    /// Anchor entries the hold sweeps took.
    #[cfg(test)]
    hold_sweep_entries: AtomicU64,
    /// Warnings the sweeps logged about attaches they ended.
    #[cfg(test)]
    reap_warnings: AtomicU64,
    /// `_rv_attach` requests the handler served, granted or not.
    #[cfg(test)]
    attach_requests: AtomicU64,
    /// `_rv_ref_drop` requests the handler served.
    #[cfg(test)]
    ref_drop_requests: AtomicU64,
    /// Runs when the `_rv_attach` handler takes a request, so a test can act
    /// between a reader's request and its answer.
    #[cfg(test)]
    attach_taken: std::sync::OnceLock<StoreHook>,
    /// The dones the `_rv_done` handler gave a verdict, in order.
    #[cfg(test)]
    dones: parking_lot::Mutex<Vec<DoneRecord>>,
    /// Runs after the `_rv_done` handler gave a done its verdict, before it
    /// answers, so a test can hold the answer.
    #[cfg(test)]
    done_taken: std::sync::OnceLock<StoreHook>,
    /// The attaches of each `_rv_renew` request the handler took, in order.
    #[cfg(test)]
    renew_batches: parking_lot::Mutex<Vec<Vec<holds::HoldId>>>,
    /// Runs when the `_rv_done` handler takes a request, before its
    /// verdict, so a test can move the clock under it.
    #[cfg(test)]
    done_requested: std::sync::OnceLock<StoreHook>,
    /// Runs when the `_rv_renew` handler takes a request, before it renews,
    /// so a test can hold the renewal.
    #[cfg(test)]
    renew_taken: std::sync::OnceLock<StoreHook>,
    /// Runs after the `_rv_renew` handler renewed, before it answers, so a
    /// test can hold the answer.
    #[cfg(test)]
    renewed: std::sync::OnceLock<StoreHook>,
    /// `_rv_chunk` requests the handler took, served or not.
    #[cfg(test)]
    chunk_requests: AtomicU64,
    /// The buffer and the chunk of each `_rv_fill` request the handler
    /// took, served or not, in order.
    #[cfg(test)]
    fill_requests: parking_lot::Mutex<Vec<(u32, u32)>>,
    /// The fills' copies, and the hook a test runs in them.
    #[cfg(all(test, target_os = "linux", feature = "ucx"))]
    fill_seams: Arc<holds::FillSeams>,
    /// Runs after the `_rv_chunk` handler took its chunk, before it copies,
    /// so a test can act while the copy waits.
    #[cfg(test)]
    chunk_taken: std::sync::OnceLock<StoreHook>,
    /// Observability, for the decisions taken inside the handlers this store
    /// backs. `None` when the instance was built without metrics.
    metrics: Option<Arc<VeloMetrics>>,
    /// The RDMA registry and policy, once they exist.
    ///
    /// # Why this lives on the store rather than beside it
    ///
    /// The `_rv_attach` handler is a closure built at `register_handlers`
    /// time, which is *before* `VeloBuilder::build` has constructed the
    /// registry — the registry wraps an RMA endpoint on a transport that must
    /// already have started. So the handler cannot capture the context by
    /// value, and capturing the `RendezvousManager` instead would make a
    /// reference cycle through the messenger that holds the handler, which
    /// leaks the store for the life of the process.
    ///
    /// The store is the one thing the handler already holds an `Arc` to, and it
    /// is per-instance, so it is where the late-bound context goes. Set once,
    /// by `RendezvousManager::set_rdma_context`.
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    rdma: std::sync::OnceLock<super::RdmaContext>,
    #[cfg(all(
        target_os = "linux",
        feature = "ucx",
        any(test, feature = "test-helpers")
    ))]
    answer_without_offer: std::sync::atomic::AtomicBool,
}

impl DataStore {
    /// A store for a new random instance, for a test.
    pub fn new() -> Self {
        Self::for_owner(InstanceId::new_v4())
    }

    /// A store that stages data for `owner`.
    pub(crate) fn for_owner(owner: InstanceId) -> Self {
        Self {
            owner,
            reaper: Reaper::default(),
            anchors: DashMap::new(),
            receipts: holds::Receipts::default(),
            receipt_window: DEFAULT_RECEIPT_WINDOW,
            attach_timeout: DEFAULT_ATTACH_TIMEOUT,
            handoff_timeout: DEFAULT_HANDOFF_TIMEOUT,
            hold_wheel: DeadlineWheel::new(),
            clock: holds::Clock::default(),
            cutoff: holds::Cutoff::new(),
            attaches_closed: AtomicBool::new(false),
            #[cfg(test)]
            entry_taken: std::sync::OnceLock::new(),
            #[cfg(test)]
            sweep_listed: std::sync::OnceLock::new(),
            #[cfg(test)]
            closing: std::sync::OnceLock::new(),
            #[cfg(test)]
            drain_quiet: std::sync::OnceLock::new(),
            #[cfg(test)]
            hold_sweep_entries: AtomicU64::new(0),
            #[cfg(test)]
            reap_warnings: AtomicU64::new(0),
            #[cfg(test)]
            attach_requests: AtomicU64::new(0),
            #[cfg(test)]
            ref_drop_requests: AtomicU64::new(0),
            #[cfg(test)]
            attach_taken: std::sync::OnceLock::new(),
            #[cfg(test)]
            dones: parking_lot::Mutex::default(),
            #[cfg(test)]
            done_taken: std::sync::OnceLock::new(),
            #[cfg(test)]
            renew_batches: parking_lot::Mutex::default(),
            #[cfg(test)]
            renew_taken: std::sync::OnceLock::new(),
            #[cfg(test)]
            renewed: std::sync::OnceLock::new(),
            #[cfg(test)]
            done_requested: std::sync::OnceLock::new(),
            #[cfg(test)]
            chunk_requests: AtomicU64::new(0),
            #[cfg(test)]
            fill_requests: parking_lot::Mutex::default(),
            #[cfg(all(test, target_os = "linux", feature = "ucx"))]
            fill_seams: Arc::default(),
            #[cfg(test)]
            chunk_taken: std::sync::OnceLock::new(),
            metrics: None,
            #[cfg(all(target_os = "linux", feature = "ucx"))]
            rdma: std::sync::OnceLock::new(),
            #[cfg(all(
                target_os = "linux",
                feature = "ucx",
                any(test, feature = "test-helpers")
            ))]
            answer_without_offer: std::sync::atomic::AtomicBool::new(false),
        }
    }

    /// This store, with `timeouts` for its attaches and receipts.
    pub(crate) fn with_hold_timeouts(mut self, timeouts: HoldTimeouts) -> Self {
        self.attach_timeout = timeouts.attach.max(MIN_ATTACH_TIMEOUT);
        self.receipt_window = timeouts.receipt_window;
        self.handoff_timeout = timeouts.handoff;
        self
    }

    #[cfg(all(
        target_os = "linux",
        feature = "ucx",
        any(test, feature = "test-helpers")
    ))]
    pub(crate) fn arm_answer_without_offer(&self) {
        self.answer_without_offer.store(true, Ordering::SeqCst);
    }

    #[cfg(all(
        target_os = "linux",
        feature = "ucx",
        any(test, feature = "test-helpers")
    ))]
    pub(crate) fn take_answer_without_offer(&self) -> bool {
        self.answer_without_offer.swap(false, Ordering::SeqCst)
    }

    /// A store for `owner` that emits into `metrics`.
    pub(crate) fn with_metrics(owner: InstanceId, metrics: Option<Arc<VeloMetrics>>) -> Self {
        let mut store = Self::for_owner(owner);
        store.metrics = metrics;
        store
    }

    /// The instance this store stages data for.
    pub(crate) fn owner(&self) -> InstanceId {
        self.owner
    }

    /// The metrics handle, if this instance was built with one.
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    pub(crate) fn metrics(&self) -> Option<&Arc<VeloMetrics>> {
        self.metrics.as_ref()
    }

    /// Take one from `velo_rendezvous_active_slots`.
    ///
    /// Called by each call here that frees an anchor, so every path that
    /// frees one moves the gauge: a done, a reference drop, the owner's drop
    /// and the sweep. A caller that refreshed it after its own free missed
    /// the frees it did not know it caused.
    ///
    /// A step of one, not the anchor count: a count read after a free can be
    /// older than another thread's, and set last. Only the call whose remove
    /// returned the anchor gets here, so each anchor is counted out once.
    fn note_slot_removed(&self) {
        if let Some(m) = &self.metrics {
            m.dec_rendezvous_active_slots();
        }
    }

    /// Bind the RDMA registry and policy. Called once, from
    /// `RendezvousManager::set_rdma_context`.
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    pub(crate) fn set_rdma(&self, ctx: super::RdmaContext) -> Result<(), super::RdmaContext> {
        self.rdma.set(ctx)
    }

    /// The RDMA registry and policy, if this instance has them.
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    pub(crate) fn rdma(&self) -> Option<&super::RdmaContext> {
        self.rdma.get()
    }

    /// Count one path decision. A no-op without metrics.
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    pub(crate) fn record_path(&self, reason: crate::observability::RdmaPathReason) {
        if let Some(m) = &self.metrics {
            m.record_rendezvous_rdma_path(reason);
        }
    }

    /// Anchor entries the hold sweeps took.
    #[cfg(test)]
    pub(crate) fn hold_sweep_entries(&self) -> u64 {
        self.hold_sweep_entries.load(Ordering::Relaxed)
    }

    /// Warnings the sweeps have logged about attaches they ended.
    #[cfg(test)]
    pub(crate) fn reap_warnings(&self) -> u64 {
        self.reap_warnings.load(Ordering::Relaxed)
    }

    /// Count an `_rv_attach` request the handler served.
    #[cfg(test)]
    pub(crate) fn note_attach_request(&self) {
        self.attach_requests.fetch_add(1, Ordering::SeqCst);
        if let Some(hook) = self.attach_taken.get() {
            hook(self);
        }
    }

    /// Run `hook` each time the `_rv_attach` handler takes a request. Set
    /// once.
    #[cfg(test)]
    pub(crate) fn on_attach_request(&self, hook: impl Fn(&DataStore) + Send + Sync + 'static) {
        assert!(
            self.attach_taken.set(Box::new(hook)).is_ok(),
            "an attach hook is already set"
        );
    }

    /// Run the hook for a done the `_rv_done` handler took, before its
    /// verdict.
    #[cfg(test)]
    pub(crate) fn note_done_request(&self) {
        if let Some(hook) = self.done_requested.get() {
            hook(self);
        }
    }

    /// Run `hook` each time the `_rv_done` handler takes a request, before
    /// it decides the verdict. Set once.
    #[cfg(test)]
    pub(crate) fn on_done_request(&self, hook: impl Fn(&DataStore) + Send + Sync + 'static) {
        assert!(
            self.done_requested.set(Box::new(hook)).is_ok(),
            "a done request hook is already set"
        );
    }

    /// Record a done the `_rv_done` handler gave a verdict, then run the
    /// done hook.
    #[cfg(test)]
    pub(crate) fn note_done(&self, done: DoneRecord) {
        self.dones.lock().push(done);
        if let Some(hook) = self.done_taken.get() {
            hook(self);
        }
    }

    /// Run `hook` each time the `_rv_done` handler gave a done its verdict,
    /// before it answers. Set once.
    #[cfg(test)]
    pub(crate) fn on_done(&self, hook: impl Fn(&DataStore) + Send + Sync + 'static) {
        assert!(
            self.done_taken.set(Box::new(hook)).is_ok(),
            "a done hook is already set"
        );
    }

    /// The dones the `_rv_done` handler gave a verdict, in order.
    #[cfg(test)]
    pub(crate) fn dones(&self) -> Vec<DoneRecord> {
        self.dones.lock().clone()
    }

    /// Record the attaches of a `_rv_renew` request, then run the renew
    /// hook.
    #[cfg(test)]
    pub(crate) fn note_renew(&self, attaches: impl Iterator<Item = holds::HoldId>) {
        self.renew_batches.lock().push(attaches.collect());
        if let Some(hook) = self.renew_taken.get() {
            hook(self);
        }
    }

    /// Run the hook for a renewal that is done and not yet answered.
    #[cfg(test)]
    pub(crate) fn note_renewed(&self) {
        if let Some(hook) = self.renewed.get() {
            hook(self);
        }
    }

    /// Run `hook` each time the `_rv_renew` handler renewed, before it
    /// answers. Set once.
    #[cfg(test)]
    pub(crate) fn on_renewed(&self, hook: impl Fn(&DataStore) + Send + Sync + 'static) {
        assert!(
            self.renewed.set(Box::new(hook)).is_ok(),
            "a renewed hook is already set"
        );
    }

    /// The attaches of every `_rv_renew` request the handler took, in order.
    #[cfg(test)]
    pub(crate) fn renewed_ids(&self) -> Vec<holds::HoldId> {
        self.renew_batches
            .lock()
            .iter()
            .flatten()
            .copied()
            .collect()
    }

    /// Run `hook` each time the `_rv_renew` handler takes a request, before
    /// it renews. Set once.
    #[cfg(test)]
    pub(crate) fn on_renew(&self, hook: impl Fn(&DataStore) + Send + Sync + 'static) {
        assert!(
            self.renew_taken.set(Box::new(hook)).is_ok(),
            "a renew hook is already set"
        );
    }

    /// The entries of each `_rv_renew` request the handler took, in order.
    #[cfg(test)]
    pub(crate) fn renewals(&self) -> Vec<usize> {
        self.renew_batches.lock().iter().map(Vec::len).collect()
    }

    /// Count a `_rv_chunk` request the handler took.
    #[cfg(test)]
    pub(crate) fn note_chunk_request(&self) {
        self.chunk_requests.fetch_add(1, Ordering::SeqCst);
    }

    /// Run the chunk hook: the handler took its chunk and has not copied it.
    #[cfg(test)]
    pub(crate) fn note_chunk_taken(&self) {
        if let Some(hook) = self.chunk_taken.get() {
            hook(self);
        }
    }

    /// Run `hook` each time the `_rv_chunk` handler took its chunk, before
    /// it copies. Set once.
    #[cfg(test)]
    pub(crate) fn on_chunk(&self, hook: impl Fn(&DataStore) + Send + Sync + 'static) {
        assert!(
            self.chunk_taken.set(Box::new(hook)).is_ok(),
            "a chunk hook is already set"
        );
    }

    /// Run `hook` when shutdown's drain is about to close attaches. Set
    /// once.
    #[cfg(test)]
    pub(crate) fn on_closing(&self, hook: impl Fn(&DataStore) + Send + Sync + 'static) {
        assert!(
            self.closing.set(Box::new(hook)).is_ok(),
            "a closing hook is already set"
        );
    }

    /// Run `hook` each time shutdown's drain finds no live hold, before it
    /// waits for the handlers in flight. Set once.
    #[cfg(test)]
    pub(crate) fn on_drain_quiet(&self, hook: impl Fn(&DataStore) + Send + Sync + 'static) {
        assert!(
            self.drain_quiet.set(Box::new(hook)).is_ok(),
            "a drain-quiet hook is already set"
        );
    }

    /// Run the drain-quiet hook.
    #[cfg(test)]
    pub(crate) fn note_drain_quiet(&self) {
        if let Some(hook) = self.drain_quiet.get() {
            hook(self);
        }
    }

    /// `_rv_chunk` requests the handler took, served or not.
    #[cfg(test)]
    pub(crate) fn chunk_requests(&self) -> u64 {
        self.chunk_requests.load(Ordering::SeqCst)
    }

    /// Record a `_rv_fill` request the handler took.
    #[cfg(test)]
    pub(crate) fn note_fill_request(&self, buffer: u32, chunk: u32) {
        self.fill_requests.lock().push((buffer, chunk));
    }

    /// The buffer and the chunk of each `_rv_fill` request the handler
    /// took, served or not, in order.
    #[cfg(all(test, target_os = "linux", feature = "ucx"))]
    pub(crate) fn fill_requests(&self) -> Vec<(u32, u32)> {
        self.fill_requests.lock().clone()
    }

    /// `_rv_attach` requests the handler served, granted or not.
    #[cfg(test)]
    pub(crate) fn attach_requests(&self) -> u64 {
        self.attach_requests.load(Ordering::SeqCst)
    }

    /// Count an `_rv_ref_drop` request the handler served.
    #[cfg(test)]
    pub(crate) fn note_ref_drop_request(&self) {
        self.ref_drop_requests.fetch_add(1, Ordering::SeqCst);
    }

    /// `_rv_ref_drop` requests the handler served, whatever they named.
    #[cfg(test)]
    pub(crate) fn ref_drop_requests(&self) -> u64 {
        self.ref_drop_requests.load(Ordering::SeqCst)
    }

    /// End every hold whose deadline has passed at `now`, free the anchors
    /// left with no hold, and evict the receipts whose window has passed.
    /// Returns how many anchors it freed.
    pub fn sweep_expired(&self, now: Instant) -> usize {
        let freed = self.sweep_holds(now).freed;
        self.evict_receipts(now);
        freed
    }

    /// The runtime [`ensure_reaper`] starts the sweep on. Set once; a second
    /// call is ignored.
    pub(crate) fn set_runtime(&self, runtime: tokio::runtime::Handle) {
        let _ = self.reaper.runtime.set(runtime);
    }

    /// Stop the reaper, for good. Called when the instance shuts down.
    pub(crate) fn stop_reaper(&self) {
        self.reaper.stop.cancel();
    }
}

/// How often the reaper sweeps while something is pending: how long past its
/// deadline a hold can live before the sweep ends it.
const SWEEP_PERIOD: Duration = Duration::from_millis(100);

/// Whether the sweep task is running, what stops it, and where it runs.
#[derive(Default)]
struct Reaper {
    running: AtomicBool,
    stop: tokio_util::sync::CancellationToken,
    /// The instance's runtime, set by `RendezvousManager::register_handlers`.
    /// A send can stage a payload from a thread outside any runtime, and the
    /// sweep must still start for it.
    runtime: std::sync::OnceLock<tokio::runtime::Handle>,
}

/// Make sure a task sweeps `store` while a hold deadline or a receipt is
/// pending. Call it after filing either.
///
/// The task exits when nothing is pending, so an instance that has no hold
/// with a deadline and no receipt arms no timer at all. It holds the store
/// weakly, so it never keeps a dropped instance alive. It runs on the
/// instance's runtime ([`DataStore::set_runtime`]), or else on the caller's.
/// With neither, it does not start, and the deadline waits for the next call
/// that has one.
pub(crate) fn ensure_reaper(store: &Arc<DataStore>) {
    // Pairs with the fence in `sweep_while_pending`: either that sweep sees
    // the deadline just set, or this swap sees the sweep has stopped.
    std::sync::atomic::fence(Ordering::SeqCst);
    if store.reaper.running.swap(true, Ordering::AcqRel) {
        return;
    }
    let runtime = match store.reaper.runtime.get() {
        Some(runtime) => runtime.clone(),
        None => match tokio::runtime::Handle::try_current() {
            Ok(runtime) => runtime,
            Err(_) => {
                store.reaper.running.store(false, Ordering::Release);
                return;
            }
        },
    };
    let weak = Arc::downgrade(store);
    let stop = store.reaper.stop.clone();
    runtime.spawn(sweep_while_pending(weak, stop));
}

async fn sweep_while_pending(store: Weak<DataStore>, stop: tokio_util::sync::CancellationToken) {
    loop {
        tokio::select! {
            () = stop.cancelled() => return,
            () = tokio::time::sleep(SWEEP_PERIOD) => {}
        }
        let Some(store) = store.upgrade() else { return };
        // The store's clock, which a test can move.
        let freed = store.sweep_expired(store.clock().now());
        if freed != 0 {
            tracing::debug!(
                freed,
                "rendezvous: freed staged payloads past their deadline"
            );
        }
        if store.holds_pending() {
            continue;
        }
        store.reaper.running.store(false, Ordering::Release);
        // A deadline set between the check above and the store, by a caller
        // that saw the flag still up, would wait for nobody. Look once more,
        // and keep running if one did; if that caller already started a new
        // sweep, this one leaves it to that. The fence pairs with the one in
        // `ensure_reaper`: without both, this look and that caller's swap
        // can each miss the other's write.
        std::sync::atomic::fence(Ordering::SeqCst);
        if !store.holds_pending() || store.reaper.running.swap(true, Ordering::AcqRel) {
            return;
        }
    }
}

impl Default for DataStore {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for DataStore {
    /// Count the anchors still staged out of the gauge, which counts by
    /// steps of one: a node rebuilt on the same metrics would start from
    /// them. `&mut self` means no other call can change the anchors now.
    fn drop(&mut self) {
        if let Some(m) = &self.metrics {
            m.sub_rendezvous_active_slots(self.anchors.len());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A sweep with nothing due allocates nothing and takes no anchor's
    /// entry. The sweep runs every 100 ms while any deadline is pending, and
    /// splitting the wheel when no bucket was due built new tree nodes on
    /// every tick.
    #[test]
    fn a_sweep_with_nothing_due_allocates_nothing() {
        let store = Arc::new(DataStore::new());
        let handle = store.insert_anchor(SlotBody::InMemory(Bytes::from("data")));
        for i in 0..64u32 {
            let ttl = Duration::from_secs(30) + BUCKET_WIDTH * i;
            store.add_ref(&handle, holds::new_hold_id(), ttl).unwrap();
        }
        let later = store.clock().now() + Duration::from_secs(1);
        let (_, allocations) = crate::test_alloc::allocations_in(|| store.sweep_expired(later));
        assert_eq!(allocations, 0, "a sweep with nothing due allocated");
        assert_eq!(store.hold_sweep_entries(), 0, "a sweep took an entry");
        assert_eq!(store.ref_count(handle.id()), 64);
    }

    /// Poll `done` until it holds, for at most five seconds.
    async fn eventually(done: impl Fn() -> bool) -> bool {
        tokio::time::timeout(Duration::from_secs(5), async {
            while !done() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .is_ok()
    }

    /// The reaper sweeps while a deadline is pending and stops when none is,
    /// so an instance with no deadline arms no timer. A deadline filed after
    /// it stopped starts it again.
    ///
    /// Real time, not a paused clock: hold deadlines are measured on `std`'s
    /// clock, which a paused Tokio clock does not move.
    #[tokio::test]
    async fn the_reaper_runs_only_while_something_is_pending() {
        let store = Arc::new(DataStore::new());
        let hand_off = || {
            let handle = store.insert_anchor(SlotBody::InMemory(Bytes::from(vec![1u8; 16])));
            store
                .add_ref(&handle, holds::new_hold_id(), Duration::from_millis(20))
                .unwrap();
            assert!(store.release_owner_hold(handle.id()));
            handle
        };
        let first = hand_off();
        assert!(store.reaper.running.load(Ordering::Acquire));
        assert!(
            eventually(|| !store.holds_anchor(first.id())).await,
            "freed at its reference's deadline"
        );
        assert!(
            eventually(|| !store.reaper.running.load(Ordering::Acquire)).await,
            "the reaper stopped with nothing pending"
        );

        let second = hand_off();
        assert!(
            eventually(|| !store.holds_anchor(second.id())).await,
            "a second reaper ran"
        );
        assert!(eventually(|| !store.reaper.running.load(Ordering::Acquire)).await);
    }

    /// A stopped reaper does not run again, which is what shutdown needs.
    ///
    /// The reference's deadline passes on the store's clock, after the owner
    /// let go. A deadline that passes in real time can pass before the owner
    /// lets go, and the owner's release then frees the anchor with no sweep:
    /// a 1 ms reference made this test fail about one run in five.
    #[tokio::test]
    async fn a_stopped_reaper_stays_stopped() {
        let store = Arc::new(DataStore::new());
        store.stop_reaper();
        let handle = store.insert_anchor(SlotBody::InMemory(Bytes::from(vec![1u8; 16])));
        store
            .add_ref(&handle, holds::new_hold_id(), Duration::from_secs(1))
            .unwrap();
        assert!(store.release_owner_hold(handle.id()));
        store.clock().advance(Duration::from_secs(2));
        ensure_reaper(&store);
        tokio::time::sleep(SWEEP_PERIOD * 3).await;
        assert!(store.holds_anchor(handle.id()), "a stopped reaper swept");
    }
}
