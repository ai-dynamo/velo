// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Data store: the owner-side registry of staged rendezvous data.
//!
//! [`DataStore`] holds a [`DashMap`] of [`DataSlot`] entries keyed by local ID,
//! a [`DashMap`] of [`TransferState`] entries for active chunked transfers, and
//! the deadlines of the leases that carry one.
//!
//! # One fact, one field
//!
//! A slot's body is a [`SlotBody`], not a `Bytes` plus a mode flag plus an
//! optional descriptor. The three-field shape makes states representable that
//! cannot be true — pinned with no registration, in-memory with a descriptor —
//! and every reader then has to decide which field to believe. The enum makes
//! the mode a *consequence* of the body: [`StageMode`] is derived, never
//! stored, so it cannot disagree with what is actually staged.
//!
//! # Pinned slots still answer the chunked path
//!
//! Every read path here serves both bodies. A pinned slot is host memory that a
//! peer *may* read with an RDMA GET, not memory that only an RDMA consumer can
//! reach: an old consumer, a consumer without the UCX transport, one whose GET
//! failed, and one below the RDMA size threshold all pull it chunk by chunk.
//! Bifurcating the two — a pinned slot that refuses non-RDMA readers — was an
//! earlier version's worst property, and this store never reintroduces it.
//!
//! # Which leases have a deadline
//!
//! An RDMA GET is issued by the *consumer's* NIC and the owner sees nothing at
//! all, so an RDMA lease carries a deadline and a reaper force-releases it
//! (D8). A chunked lease carries one too, and each pull renews it. It is the
//! deadline the consumer asks for in its acquire, or else this store's
//! `chunked_lease_timeout`, 30 s by default. The messenger's resolver asks
//! for its fetch's bound. A consumer that gave up, stopped, or never got the
//! acquire's answer sends nothing to say so, and the lease would otherwise
//! hold the slot until the owner tears down.
//!
//! So a lease that a `get` caller holds after its last pull is reaped one
//! deadline later, and a reap drops one reference. A caller that took no
//! reference gives up the owner's, and the slot is freed under the owner
//! (`tests::reaping_a_readers_lease_takes_the_owners_reference`). A lease
//! that the store grants directly, as for a `get` of the node's own data,
//! has no deadline.
//!
//! # Time-to-live
//!
//! A slot registered with [`RegisterOptions::ttl`] is freed when its time is
//! up, with every lease on it ended, whether or not a consumer is still
//! reading. A staged message whose call has a timeout uses it: once the caller
//! has given up, the payload has no reader worth waiting for.
//!
//! Both are enforced by `ensure_reaper`, which runs only while a deadline or
//! a time-to-live is pending.
//!
//! # How a sweep finds the leases that are due
//!
//! A lease's deadline lives in `lease_deadlines`, and its id is also filed in
//! a wheel of 10 ms time buckets, at the bucket of its deadline. A sweep takes
//! every bucket at or before now, whole, and reads only the leases in them.
//! A renewal writes the new deadline into the record and leaves the wheel
//! alone, so a pull costs no more than it did. A sweep that meets a renewed
//! lease files it again at its new deadline, and drops the id of a lease that
//! has ended. Before the wheel, each sweep read every deadline.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use bytes::Bytes;
use dashmap::DashMap;

use velo_ext::InstanceId;

use crate::observability::VeloMetrics;
use crate::rendezvous::handle::{AnchorId, DataHandle, HandleRefusal, new_anchor_id};
use crate::rendezvous::protocol::DataMetadata;

pub(crate) mod holds;

/// Default chunk size for chunked transfers (512 KiB).
pub const DEFAULT_CHUNK_SIZE: u32 = 512 * 1024;

/// The deadline of a chunked lease whose consumer asks for none, unless the
/// builder sets another one.
pub(crate) const DEFAULT_CHUNKED_LEASE_TIMEOUT: Duration = Duration::from_secs(30);

/// How long the owner keeps the receipt of an ended attach, unless the
/// builder sets another window.
pub(crate) const DEFAULT_RECEIPT_WINDOW: Duration = Duration::from_secs(30);

/// How long an attach lives without a renewal or a chunk pull, unless the
/// builder sets another timeout.
pub(crate) const DEFAULT_ATTACH_TIMEOUT: Duration = Duration::from_secs(10);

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

/// How data is staged in memory.
///
/// Reporting only. Derived from [`SlotBody`] on every query rather than stored
/// beside it, so the two cannot drift.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StageMode {
    /// Plain heap bytes, served via chunked pull.
    InMemory,
    /// RDMA-registered memory: served by an RDMA GET to a consumer that can do
    /// one, and by chunked pull to everybody else.
    Pinned,
}

/// The staged payload of a [`DataSlot`].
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
    /// Reporting mode for this body.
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

/// A single slot in the data store registry.
pub(crate) struct DataSlot {
    /// The staged payload, and with it how it is staged.
    pub body: SlotBody,
    /// Reference count. Defaults to 1. Decremented by release, freed at 0.
    pub refcount: AtomicU32,
    /// Active read lock count. Prevents cleanup while transfers are in flight.
    pub read_lock_count: AtomicU32,
    /// Set once the owner has dropped the reference `register` gave it, so a
    /// second owner call cannot take a reader's reference instead.
    // The lease API has no caller now. It goes with the lease handlers.
    #[allow(dead_code)]
    pub owner_released: AtomicBool,
    /// Cached total length for metadata queries.
    pub total_len: u64,
    /// When this slot was created.
    #[allow(dead_code)]
    pub created_at: Instant,
    /// Optional time-to-live. Enforced through [`DataStore::expiring`].
    #[allow(dead_code)]
    pub ttl: Option<Duration>,
}

/// State for an active chunked transfer.
#[allow(dead_code)]
pub(crate) struct TransferState {
    /// Which DataSlot this transfer reads from.
    pub slot_local_id: AnchorId,
    /// The lease ID associated with the read lock.
    pub lease_id: u64,
    /// Size of each chunk in bytes.
    pub chunk_size: u32,
    /// Total number of chunks.
    pub chunk_count: u32,
    /// When this transfer was created.
    pub created_at: Instant,
}

/// A lease that must be renewed or it will be reaped.
#[derive(Clone, Copy, Debug)]
struct LeaseDeadline {
    /// The slot the lease holds a read lock on.
    local_id: AnchorId,
    /// When the owner stops waiting.
    expires_at: Instant,
    /// How far a renewal pushes the deadline out.
    ///
    /// Carried on the entry rather than read from config at renewal time, so
    /// the `_rv_lease_renew` handler needs nothing but the store: the lease was
    /// granted under a timeout the consumer was told about in the acquire
    /// response, and renewing it under a *different* one — a config reloaded
    /// between grant and renewal — would silently change the contract the
    /// consumer is pacing its keepalives against.
    timeout: Duration,
    /// An RDMA lease: its reap is counted on
    /// `velo_rendezvous_rdma_leases_reaped_total`, whichever sweep reaps it. A
    /// chunked lease's reap is counted on
    /// `velo_rendezvous_chunked_leases_reaped_total`.
    rdma: bool,
    /// Set, under this record's shard lock, by the sweep that found the lease
    /// due. A renewal refuses a marked lease, so a renewal that returns true
    /// is never followed by a reap at the old deadline.
    reaping: bool,
}

/// A lease a sweep found due and marked, for the reap that follows.
struct DueLease {
    lease_id: u64,
    local_id: AnchorId,
    rdma: bool,
}

/// How much time one bucket of the deadline wheel covers.
const BUCKET_WIDTH: Duration = Duration::from_millis(10);

/// Lease ids, or hold keys, filed by the bucket of their deadline.
///
/// An index, not a record: the sweep reads each deadline from its record
/// (`lease_deadlines`, or the anchor's holds), so an id filed at an old
/// deadline, or filed twice, or left by a hold that ended, costs one lookup
/// and is never reaped early.
struct DeadlineWheel<K = u64> {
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

    fn file(&self, lease_id: K, at: Instant) {
        let bucket = self.bucket_of(at);
        self.buckets
            .lock()
            .entry(bucket)
            .or_default()
            .push(lease_id);
    }

    fn file_all(&self, leases: &[(K, Instant)]) {
        if leases.is_empty() {
            return;
        }
        let mut buckets = self.buckets.lock();
        for &(lease_id, at) in leases {
            buckets
                .entry(self.bucket_of(at))
                .or_default()
                .push(lease_id);
        }
    }

    /// Take every bucket at or before the one `now` falls in, in one step.
    /// A lease that is not yet due is filed again by the caller, after this
    /// returns. Taking bucket by bucket while filing would take that lease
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

    /// Ids filed, counting an id filed twice twice.
    #[cfg(test)]
    fn filed(&self) -> usize {
        self.buckets.lock().values().map(Vec::len).sum()
    }

    fn is_empty(&self) -> bool {
        self.buckets.lock().is_empty()
    }
}

/// What [`DataStore::consume_lease`] found.
///
/// Distinguished so a caller can log the difference, and so the two failing
/// cases cannot be collapsed into one by accident: a lease held by another slot
/// is still live and still has a deadline, while an unknown one has neither.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LeaseOutcome {
    /// The lease named the expected slot, and has been consumed. The caller
    /// owns the release that follows.
    Consumed,
    /// The lease exists but holds a different slot. **Nothing was consumed**:
    /// the lease and its deadline are untouched, so the reaper still backstops
    /// it.
    Mismatch {
        /// The slot the lease actually holds.
        actual: AnchorId,
    },
    /// No such lease — never issued, or already ended.
    Unknown,
}

/// How a reader ends its lease, for [`DataStore::end_lease`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LeaseEnd {
    /// Drop the read lock only. The reader's reference, if it has one, stays.
    Detach,
    /// Drop the read lock and one reference.
    Release,
}

/// The two counts that keep a slot alive.
#[derive(Debug, Clone, Copy)]
enum Count {
    ReadLocks,
    References,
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

/// Options for registering data.
#[derive(Debug, Clone)]
// The lease API has no caller now. It goes with the lease handlers.
#[allow(dead_code)]
pub struct RegisterOptions {
    /// Optional time-to-live for the staged data. When it is up, the slot is
    /// freed and every lease on it ended, whether or not a consumer is still
    /// reading. Enforced by the instance's reaper.
    pub ttl: Option<Duration>,
}

// The lease API has no caller now. It goes with the lease handlers.
#[allow(dead_code)]
impl RegisterOptions {
    pub fn new() -> Self {
        Self { ttl: None }
    }

    pub fn ttl(mut self, ttl: Duration) -> Self {
        self.ttl = Some(ttl);
        self
    }
}

impl Default for RegisterOptions {
    fn default() -> Self {
        Self::new()
    }
}

/// Owner-side registry of staged rendezvous data.
///
/// Holds data slots keyed by anchor id and active chunked transfer state.
/// Thread-safe via [`DashMap`] and atomic counters.
pub struct DataStore {
    /// The instance this store stages data for. Every handle it mints names
    /// it, and [`check_handle`](Self::check_handle) refuses any other.
    owner: InstanceId,
    /// Active data slots.
    pub(crate) slots: DashMap<AnchorId, DataSlot>,
    /// Active chunked transfers keyed by transfer_id.
    pub(crate) transfers: DashMap<u64, TransferState>,
    /// Monotonically increasing transfer ID counter.
    next_transfer_id: AtomicU64,
    /// Monotonically increasing lease ID counter.
    next_lease_id: AtomicU64,
    /// Outstanding leases: lease_id → anchor id. Consumed on detach/release.
    active_leases: DashMap<u64, AnchorId>,
    /// Deadlines for the leases that carry one: every lease that an
    /// `_rv_acquire` granted, unless the chunked default cannot be held by
    /// `Instant`. Entries are removed by the same
    /// [`consume_lease`](Self::consume_lease) that ends the lease, so a
    /// deadline never outlives the thing it bounds.
    lease_deadlines: DashMap<u64, LeaseDeadline>,
    /// The ids of the leases in `lease_deadlines`, by the bucket of their
    /// deadline, so a sweep reads only the leases that are due.
    wheel: DeadlineWheel,
    /// The deadline of a chunked lease whose consumer asks for none.
    chunked_lease_timeout: Duration,
    /// When each slot registered with a time-to-live expires. Only those
    /// slots are here, so the reaper never walks the whole table.
    expiring: DashMap<AnchorId, Instant>,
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
    /// Set when shutdown starts its bounded drain. From then on no renewal
    /// or pull moves a deadline, and a new attach ends by it.
    cutoff: std::sync::OnceLock<Instant>,
    /// Runs inside `register_body`, between its two inserts, so a test can
    /// put a sweep in that window.
    #[cfg(test)]
    between_inserts: std::sync::OnceLock<StoreHook>,
    /// Runs right after a hold call takes an anchor's entry, so a test can
    /// move the clock as if the call had waited for the entry.
    #[cfg(test)]
    entry_taken: std::sync::OnceLock<StoreHook>,
    /// Runs inside a sweep after it marked the due leases and before it
    /// files the rest again and reaps, so a test can put a renewal or a
    /// second sweep in that window.
    #[cfg(test)]
    between_take_and_reap: std::sync::OnceLock<StoreHook>,
    /// Lease ids the sweeps took from the wheel.
    #[cfg(test)]
    wheel_reads: AtomicU64,
    /// Anchor entries the hold sweeps took.
    #[cfg(test)]
    hold_sweep_entries: AtomicU64,
    /// Warnings the sweeps logged about reaps.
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
    /// The `_rv_acquire` handler is a closure built at `register_handlers`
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
    /// Leases a consumer ended with `_rv_detach`. A test reads it to tell a
    /// detach from a reap: both free the slot, and the reaper counts its
    /// reap only after it removed the slot.
    #[cfg(feature = "test-helpers")]
    remote_detaches: AtomicU64,
    /// Leases a sweep reaped, so a test can tell a reap from a detach.
    #[cfg(feature = "test-helpers")]
    reaped_leases: AtomicU64,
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
            slots: DashMap::new(),
            transfers: DashMap::new(),
            next_transfer_id: AtomicU64::new(1),
            next_lease_id: AtomicU64::new(1),
            active_leases: DashMap::new(),
            lease_deadlines: DashMap::new(),
            wheel: DeadlineWheel::new(),
            chunked_lease_timeout: DEFAULT_CHUNKED_LEASE_TIMEOUT,
            expiring: DashMap::new(),
            reaper: Reaper::default(),
            anchors: DashMap::new(),
            receipts: holds::Receipts::default(),
            receipt_window: DEFAULT_RECEIPT_WINDOW,
            attach_timeout: DEFAULT_ATTACH_TIMEOUT,
            handoff_timeout: DEFAULT_HANDOFF_TIMEOUT,
            hold_wheel: DeadlineWheel::new(),
            clock: holds::Clock::default(),
            cutoff: std::sync::OnceLock::new(),
            #[cfg(test)]
            between_inserts: std::sync::OnceLock::new(),
            #[cfg(test)]
            entry_taken: std::sync::OnceLock::new(),
            #[cfg(test)]
            between_take_and_reap: std::sync::OnceLock::new(),
            #[cfg(test)]
            wheel_reads: AtomicU64::new(0),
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
            #[cfg(feature = "test-helpers")]
            remote_detaches: AtomicU64::new(0),
            #[cfg(feature = "test-helpers")]
            reaped_leases: AtomicU64::new(0),
        }
    }

    /// This store, with `timeout` as the deadline of a chunked lease whose
    /// consumer asks for none.
    pub(crate) fn with_chunked_lease_timeout(mut self, timeout: Duration) -> Self {
        self.chunked_lease_timeout = timeout;
        self
    }

    /// This store, with `timeouts` for its attaches and receipts.
    pub(crate) fn with_hold_timeouts(mut self, timeouts: HoldTimeouts) -> Self {
        self.attach_timeout = timeouts.attach.max(MIN_ATTACH_TIMEOUT);
        self.receipt_window = timeouts.receipt_window;
        self.handoff_timeout = timeouts.handoff;
        self
    }

    /// The deadline of a chunked lease whose consumer asks for none.
    pub(crate) fn chunked_lease_timeout(&self) -> Duration {
        self.chunked_lease_timeout
    }

    #[cfg(feature = "test-helpers")]
    pub(crate) fn note_remote_detach(&self) {
        self.remote_detaches.fetch_add(1, Ordering::SeqCst);
    }

    #[cfg(feature = "test-helpers")]
    pub(crate) fn remote_detaches(&self) -> u64 {
        self.remote_detaches.load(Ordering::SeqCst)
    }

    #[cfg(feature = "test-helpers")]
    pub(crate) fn reaped_leases(&self) -> u64 {
        self.reaped_leases.load(Ordering::SeqCst)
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

    /// The anchor `handle` names, checked before anything else reads it:
    /// first that the handle names this instance, then that an anchor here
    /// has its id and its length. A length that differs could read past the
    /// anchor into memory staged for another.
    pub(crate) fn check_handle(&self, handle: &DataHandle) -> Result<AnchorId, HandleRefusal> {
        if handle.owner() != self.owner {
            return Err(HandleRefusal::NotMine {
                handle: *handle,
                this: self.owner,
            });
        }
        match self.slots.get(&handle.id()) {
            Some(slot) if slot.total_len == handle.len() => Ok(handle.id()),
            _ => Err(HandleRefusal::NotFound { handle: *handle }),
        }
    }

    /// The metrics handle, if this instance was built with one.
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    pub(crate) fn metrics(&self) -> Option<&Arc<VeloMetrics>> {
        self.metrics.as_ref()
    }

    /// Take one from `velo_rendezvous_active_slots`.
    ///
    /// Called by each call here that removes a slot, so every path that frees
    /// one moves the gauge: the owner's call, local and remote detach and
    /// release, a `LeaseGuard` drop, and the reapers. A caller that refreshed
    /// it after its own free missed the frees it did not know it caused.
    ///
    /// A step of one, not the slot count: a count read after a free can be
    /// older than another thread's, and set last. Only the call whose remove
    /// returned the slot gets here, so each slot is counted out once.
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

    /// Register an already-built body and return its handle, with a new
    /// anchor id.
    ///
    /// The staging path, arena or plain bytes, decides the body. Everything
    /// after that is the same slot.
    // The lease API has no caller now. It goes with the lease handlers.
    #[allow(dead_code)]
    pub(crate) fn register_body(
        &self,
        body: SlotBody,
        opts: Option<RegisterOptions>,
    ) -> DataHandle {
        let local_id = new_anchor_id();
        let total_len = body.total_len();
        let ttl = opts.as_ref().and_then(|o| o.ttl);
        // Counted in before the insert, so that a free on another thread
        // cannot count the slot out first and leave the gauge below 0.
        if let Some(m) = &self.metrics {
            m.inc_rendezvous_active_slots();
        }
        self.slots.insert(
            local_id,
            DataSlot {
                body,
                refcount: AtomicU32::new(1),
                read_lock_count: AtomicU32::new(0),
                owner_released: AtomicBool::new(false),
                total_len,
                created_at: Instant::now(),
                ttl,
            },
        );
        #[cfg(test)]
        if let Some(hook) = self.between_inserts.get() {
            hook(self);
        }
        // After the slot. Listed first, a due expiry could be swept before
        // its slot existed: the sweep would drop the listing and the slot
        // would never be swept. A slot freed before it is listed leaves a
        // listing with no slot, which the sweep drops at its deadline.
        if let Some(ttl) = ttl
            && let Some(at) = Instant::now().checked_add(ttl)
        {
            self.expiring.insert(local_id, at);
        }
        DataHandle::new(self.owner, local_id, total_len)
    }

    /// Query metadata for a slot (no lock acquired).
    pub fn metadata(&self, local_id: AnchorId) -> Option<DataMetadata> {
        self.slots.get(&local_id).map(|slot| DataMetadata {
            total_len: slot.total_len,
            refcount: slot.refcount.load(Ordering::Relaxed),
            pinned: slot.body.stage_mode() == StageMode::Pinned,
        })
    }

    /// How a slot is staged, or `None` if it does not exist.
    #[cfg(any(test, all(target_os = "linux", feature = "ucx")))]
    pub fn stage_mode(&self, local_id: AnchorId) -> Option<StageMode> {
        self.slots.get(&local_id).map(|slot| slot.body.stage_mode())
    }

    /// Run `f` against a slot's pinned body, if it has one.
    ///
    /// Scoped rather than returning the body so the `DashMap` guard is released
    /// at a point the caller cannot get wrong: a descriptor built from a slot
    /// must not be held while the map shard is locked, and the read paths that
    /// copy out of pinned memory must not be reentered from inside one.
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    pub(crate) fn with_pinned<R>(
        &self,
        local_id: AnchorId,
        f: impl FnOnce(&super::pinned::PinnedSlot) -> R,
    ) -> Option<R> {
        let slot = self.slots.get(&local_id)?;
        match &slot.body {
            SlotBody::Pinned(pinned) => Some(f(pinned)),
            SlotBody::InMemory(_) => None,
        }
    }

    /// Acquire a read lock on a slot. Returns a lease ID, or None if the slot doesn't exist.
    pub fn acquire_read_lock(&self, local_id: AnchorId) -> Option<u64> {
        let slot = self.slots.get(&local_id)?;
        slot.read_lock_count.fetch_add(1, Ordering::Relaxed);
        let lease_id = self.next_lease_id.fetch_add(1, Ordering::Relaxed);
        self.active_leases.insert(lease_id, local_id);
        Some(lease_id)
    }

    /// Consume a lease **only** if it holds the slot the caller named.
    ///
    /// Each lease can be consumed once, which is what prevents a double detach
    /// or release. The `expected_local_id` check is part of the same atomic
    /// step rather than something the caller does afterwards, and that is the
    /// point of the signature:
    ///
    /// A lease id is a small integer travelling on the wire beside a handle
    /// that names a slot. A request pairing a real lease with the *wrong*
    /// handle — a confused peer, a replayed frame, a guess — must change
    /// nothing. Consuming first and checking afterwards left the slot's read
    /// lock permanently elevated (the lock is only released on the matching
    /// arm) and, worse, silently discarded the lease's reaper deadline, so the
    /// backstop that exists precisely for leases nobody ends could no longer
    /// see it. One mismatched frame turned a recoverable leak into an immortal
    /// slot.
    ///
    /// So: nothing is consumed unless it matches, the deadline survives a
    /// mismatch, and the reaper still reclaims the lease when it expires.
    ///
    /// This is also the single point where a lease's deadline is discarded, so
    /// every path that ends a lease — detach, release, and the reaper's own
    /// forced release — drops the deadline with it.
    pub fn consume_lease(&self, lease_id: u64, expected_local_id: AnchorId) -> LeaseOutcome {
        // `remove_if` decides and removes under one shard lock: a concurrent
        // detach for the same lease cannot slip between the comparison and the
        // removal, so exactly one caller can be told `Consumed`.
        if self
            .active_leases
            .remove_if(&lease_id, |_, held| *held == expected_local_id)
            .is_some()
        {
            self.lease_deadlines.remove(&lease_id);
            return LeaseOutcome::Consumed;
        }
        // Diagnosis only, and deliberately a second lookup: the lease was not
        // consumed either way, and whether it is absent or merely held by
        // another slot only changes the log line.
        match self
            .active_leases
            .get(&lease_id)
            .map(|entry| *entry.value())
        {
            Some(actual) => LeaseOutcome::Mismatch { actual },
            None => LeaseOutcome::Unknown,
        }
    }

    /// Which slot a lease holds a read lock on, without consuming it.
    ///
    /// For the one caller that must check a lease's identity but must *not* end
    /// it: `_rv_lease_renew`. Detach and release check identity as a side
    /// effect of consuming, which is not an option for a keepalive.
    pub(crate) fn lease_slot(&self, lease_id: u64) -> Option<AnchorId> {
        self.active_leases
            .get(&lease_id)
            .map(|entry| *entry.value())
    }

    /// Give a chunked lease a deadline, after which a sweep reaps it.
    ///
    /// Returns false, and sets nothing, when `Instant` cannot hold the
    /// deadline.
    pub(crate) fn set_lease_deadline(
        &self,
        lease_id: u64,
        local_id: AnchorId,
        timeout: Duration,
    ) -> bool {
        self.grant_deadline(lease_id, local_id, timeout, false, Instant::now())
    }

    /// Give an RDMA lease a deadline. As
    /// [`set_lease_deadline`](Self::set_lease_deadline), and its reap is
    /// counted on the RDMA counter.
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    pub(crate) fn set_rdma_lease_deadline(
        &self,
        lease_id: u64,
        local_id: AnchorId,
        timeout: Duration,
    ) -> bool {
        self.grant_deadline(lease_id, local_id, timeout, true, Instant::now())
    }

    /// A chunked deadline granted at `granted`, for a test that sets the
    /// clock.
    #[cfg(test)]
    pub(crate) fn set_lease_deadline_at(
        &self,
        lease_id: u64,
        local_id: AnchorId,
        timeout: Duration,
        granted: Instant,
    ) -> bool {
        self.grant_deadline(lease_id, local_id, timeout, false, granted)
    }

    /// The record first, then the wheel. A sweep that takes the bucket in
    /// between finds no id there yet, and the id filed next is taken by a
    /// later sweep, so the lease is not lost.
    fn grant_deadline(
        &self,
        lease_id: u64,
        local_id: AnchorId,
        timeout: Duration,
        rdma: bool,
        granted: Instant,
    ) -> bool {
        let Some(expires_at) = granted.checked_add(timeout) else {
            return false;
        };
        self.lease_deadlines.insert(
            lease_id,
            LeaseDeadline {
                local_id,
                expires_at,
                timeout,
                rdma,
                reaping: false,
            },
        );
        self.wheel.file(lease_id, expires_at);
        true
    }

    /// Push a lease's deadline out by the timeout it was granted under.
    ///
    /// Returns whether it did. False for a lease with no deadline, and for one
    /// a sweep has already marked for its reap. A renewal for a lease that
    /// has already been released or reaped is not an error — the keepalive is
    /// fire-and-forget and races the release it is renewing past by
    /// construction — so the caller logs at most a debug line.
    ///
    /// The record only: the lease stays filed at its old bucket, and the
    /// sweep that takes that bucket files it again.
    pub(crate) fn renew_lease(&self, lease_id: u64) -> bool {
        self.renew_lease_at(lease_id, Instant::now())
    }

    /// [`renew_lease`](Self::renew_lease) at `now`. A deadline never moves
    /// earlier, so a lease is never filed after its own deadline.
    pub(crate) fn renew_lease_at(&self, lease_id: u64, now: Instant) -> bool {
        let Some(mut entry) = self.lease_deadlines.get_mut(&lease_id) else {
            return false;
        };
        if entry.reaping {
            return false;
        }
        if let Some(at) = now.checked_add(entry.timeout) {
            entry.expires_at = entry.expires_at.max(at);
        }
        true
    }

    /// Take the leases whose deadline has passed at `now`, marked for their
    /// reap, and the leases taken that are not due yet, with their deadline.
    ///
    /// Each record is read and marked under its shard lock, which is dropped
    /// before the next. The reap that follows removes from
    /// `lease_deadlines`, and a `DashMap` that is asked for a shard it already
    /// holds deadlocks rather than fails.
    fn take_due_leases(&self, now: Instant) -> (Vec<DueLease>, Vec<(u64, Instant)>) {
        let mut due = Vec::new();
        let mut later = Vec::new();
        for lease_id in self.wheel.take_due(now).into_values().flatten() {
            #[cfg(test)]
            self.wheel_reads.fetch_add(1, Ordering::Relaxed);
            // No record: the lease ended, and this id was left behind.
            let Some(mut record) = self.lease_deadlines.get_mut(&lease_id) else {
                continue;
            };
            // Marked: another sweep, or this id's second filing, has it.
            if record.reaping {
                continue;
            }
            if record.expires_at > now {
                later.push((lease_id, record.expires_at));
                continue;
            }
            record.reaping = true;
            due.push(DueLease {
                lease_id,
                local_id: record.local_id,
                rdma: record.rdma,
            });
        }
        (due, later)
    }

    /// End every lease whose deadline has passed at `now`. Returns how many
    /// it ended. A call that ends leases logs one warning, with the counts by
    /// kind.
    ///
    /// The store's sweep and the RDMA reaper both call this. Each takes the
    /// buckets that are due when it runs, so a bucket goes to one of them,
    /// and each files again every lease it took and did not reap. A lease
    /// filed again into a bucket the other one has already taken waits for
    /// the next sweep: it is reaped one sweep later, and it is not lost.
    pub(crate) fn reap_expired_leases(&self, now: Instant) -> usize {
        let (due, later) = self.take_due_leases(now);
        #[cfg(test)]
        if let Some(hook) = self.between_take_and_reap.get() {
            hook(self);
        }
        self.wheel.file_all(&later);
        let mut chunked_reaped = 0;
        let mut rdma_reaped = 0;
        for lease in due {
            if !self.force_release_lease(lease.lease_id, lease.local_id) {
                continue;
            }
            if lease.rdma {
                rdma_reaped += 1;
            } else {
                chunked_reaped += 1;
            }
            tracing::debug!(
                lease = lease.lease_id,
                slot = %lease.local_id,
                rdma = lease.rdma,
                "rendezvous: force-released a lease past its deadline"
            );
        }
        let reaped = chunked_reaped + rdma_reaped;
        // One line for the sweep: a consumer that dies with many leases has
        // them reaped together.
        if reaped != 0 {
            #[cfg(test)]
            self.reap_warnings.fetch_add(1, Ordering::Relaxed);
            tracing::warn!(
                chunked = chunked_reaped,
                rdma = rdma_reaped,
                "rendezvous: force-released leases past their deadline; their consumers \
                 neither renewed nor ended them"
            );
        }
        if chunked_reaped != 0
            && let Some(m) = &self.metrics
        {
            m.record_rendezvous_chunked_leases_reaped(chunked_reaped);
        }
        #[cfg(all(target_os = "linux", feature = "ucx"))]
        if rdma_reaped != 0
            && let Some(m) = &self.metrics
        {
            m.record_rendezvous_rdma_leases_reaped(rdma_reaped);
        }
        #[cfg(feature = "test-helpers")]
        self.reaped_leases
            .fetch_add(reaped as u64, Ordering::SeqCst);
        reaped
    }

    /// Leases currently carrying a deadline.
    #[cfg(test)]
    pub(crate) fn deadline_count(&self) -> usize {
        self.lease_deadlines.len()
    }

    /// The timeout a lease's deadline was granted under, if it has one.
    #[cfg(test)]
    pub(crate) fn lease_timeout(&self, lease_id: u64) -> Option<Duration> {
        self.lease_deadlines.get(&lease_id).map(|d| d.timeout)
    }

    /// Lease ids filed in the wheel, a stale id or a second filing included.
    #[cfg(test)]
    pub(crate) fn filed_count(&self) -> usize {
        self.wheel.filed()
    }

    /// Lease ids the sweeps have taken from the wheel so far.
    #[cfg(test)]
    pub(crate) fn wheel_reads(&self) -> u64 {
        self.wheel_reads.load(Ordering::Relaxed)
    }

    /// Anchor entries the hold sweeps took.
    #[cfg(test)]
    pub(crate) fn hold_sweep_entries(&self) -> u64 {
        self.hold_sweep_entries.load(Ordering::Relaxed)
    }

    /// Warnings the sweeps have logged about reaps so far.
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
    #[cfg_attr(
        not(all(target_os = "linux", feature = "ucx")),
        expect(dead_code, reason = "only the RDMA reader's tests use it")
    )]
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

    /// `_rv_chunk` requests the handler took, served or not.
    #[cfg(test)]
    pub(crate) fn chunk_requests(&self) -> u64 {
        self.chunk_requests.load(Ordering::SeqCst)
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

    /// End a lease the consumer never ended itself.
    ///
    /// Full release semantics, not a detach: a consumer that vanished
    /// mid-transfer also never sent `_rv_release`, so its refcount contribution
    /// would leak with the read lock and the slot would be immortal. That
    /// compounding leak is what the reaper exists to prevent (D8).
    ///
    /// The reap cannot tell whose reference it drops. A reader that took no
    /// reference, as a `get` takes none, gives up the owner's, so the owner's
    /// data can be freed while the owner still holds its handle.
    ///
    /// Returns whether it ended the lease: `false` if a detach or release that
    /// raced the reaper had already ended it.
    ///
    /// When it did not end the lease, it drops the lease's deadline. The sweep
    /// marked the record, so it would refuse every renewal, it is filed
    /// nowhere, and it would keep the sweep running for the life of the
    /// process. A lease that is already gone can still have one: ending a
    /// lease drops its deadline, but the `_rv_acquire` handler sets it after
    /// creating the transfer, and a slot whose time-to-live runs out in
    /// between ends the lease first. A deadline that names another slot than
    /// its lease is set by no caller.
    pub(crate) fn force_release_lease(&self, lease_id: u64, local_id: AnchorId) -> bool {
        match self.end_lease(lease_id, local_id, LeaseEnd::Release) {
            LeaseOutcome::Consumed => true,
            LeaseOutcome::Unknown | LeaseOutcome::Mismatch { .. } => {
                self.lease_deadlines.remove(&lease_id);
                false
            }
        }
    }

    /// End a reader's lease: consume it, drop its read lock and transfers,
    /// drop its reference too for [`LeaseEnd::Release`], and free the slot if
    /// nothing is left on it.
    ///
    /// Every path that ends a lease comes here: local and remote detach and
    /// release, a `LeaseGuard` drop, and the reaper. The free must not depend
    /// on which counter this call took to zero. An owner may drop its
    /// reference while a reader holds a lease, so the reference count is
    /// already 0 when the last reader leaves. A path that freed only when it
    /// took the reference count to zero itself, or that looked at nothing on
    /// a detach, left that slot for the life of the process, and an RDMA slot
    /// kept its region's in-flight guard with it.
    ///
    /// The rule: whichever call takes a count to zero calls
    /// [`try_free`](Self::try_free), which checks both counts as it removes
    /// the slot. Each count changes under a read guard on the slot's shard and
    /// `try_free` takes that shard's write lock, so of two calls that each take
    /// one count to zero, the later `try_free` sees both zeros. Comparing
    /// relaxed loads of the other count instead can miss on a weakly ordered
    /// CPU: each side can read the other's old value.
    ///
    /// A reaped lease does not prove that the reader's RDMA GET finished.
    /// Freeing the slot then follows the lease-expiry contract the reaper
    /// already has (see `RendezvousManager::shutdown` and the RDMA design
    /// chapter of the book): a peer still reading has its GET fail or read
    /// freed memory. This call does not wait for a GET in flight.
    ///
    /// Returns what [`consume_lease`](Self::consume_lease) found. Nothing is
    /// changed unless that is [`LeaseOutcome::Consumed`].
    pub(crate) fn end_lease(
        &self,
        lease_id: u64,
        local_id: AnchorId,
        end: LeaseEnd,
    ) -> LeaseOutcome {
        let outcome = self.consume_lease(lease_id, local_id);
        if outcome != LeaseOutcome::Consumed {
            return outcome;
        }
        let mut last = matches!(self.take_one(local_id, Count::ReadLocks), Some((0, _)));
        self.remove_transfers_by_lease(lease_id);
        if end == LeaseEnd::Release {
            last |= matches!(self.take_one(local_id, Count::References), Some((0, _)));
        }
        if last {
            self.try_free(local_id);
        }
        outcome
    }

    /// Take one from a slot's read locks or references.
    ///
    /// Returns what is left of that count and the other count's value, read
    /// under the same shard guard. `None` if the slot is gone, or the count
    /// was already zero (logged, not underflowed).
    fn take_one(&self, local_id: AnchorId, count: Count) -> Option<(u32, u32)> {
        let slot = self.slots.get(&local_id)?;
        let (this, other) = match count {
            Count::ReadLocks => (&slot.read_lock_count, &slot.refcount),
            Count::References => (&slot.refcount, &slot.read_lock_count),
        };
        match this.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |v| v.checked_sub(1)) {
            Ok(prev) => Some((prev - 1, other.load(Ordering::Relaxed))),
            Err(_) => {
                tracing::warn!("rendezvous: {count:?} already 0 for slot {local_id}");
                None
            }
        }
    }

    /// Increment the reference count for a slot.
    pub fn ref_increment(&self, local_id: AnchorId) -> bool {
        if let Some(slot) = self.slots.get(&local_id) {
            slot.refcount.fetch_add(1, Ordering::Relaxed);
            true
        } else {
            false
        }
    }

    /// Drop the reference the owner got from `register`, once.
    ///
    /// Returns true if this call dropped it. A second call, a call for a slot
    /// that is gone, or a call after the count was taken to 0 some other way
    /// changes nothing and returns false. The flag is what keeps a repeat
    /// call from taking a reference that `ref_increment` gave a reader.
    ///
    /// Frees the slot now if no reader holds a lease. Otherwise the call that
    /// ends the last lease frees it ([`end_lease`](Self::end_lease)). As
    /// there, a call that takes its count to 0 always goes to `try_free`,
    /// which compares both counts under the shard's write lock.
    ///
    /// Synchronous and runtime-free, so an owner can call it from `Drop`.
    // The lease API has no caller now. It goes with the lease handlers.
    #[allow(dead_code)]
    pub(crate) fn release_owner_reference(&self, local_id: AnchorId) -> bool {
        {
            let Some(slot) = self.slots.get(&local_id) else {
                return false;
            };
            if slot.owner_released.swap(true, Ordering::Relaxed) {
                return false;
            }
        }
        match self.take_one(local_id, Count::References) {
            Some((0, _)) => {
                self.try_free(local_id);
                true
            }
            Some(_) => true,
            None => false,
        }
    }

    /// Try to free a slot if both refcount and read_lock_count are zero.
    pub fn try_free(&self, local_id: AnchorId) {
        // Use entry API to avoid TOCTOU: only remove if both counters are zero.
        let freed = self.slots.remove_if(&local_id, |_, slot| {
            slot.refcount.load(Ordering::Relaxed) == 0
                && slot.read_lock_count.load(Ordering::Relaxed) == 0
        });
        let Some((_, slot)) = freed else {
            return;
        };
        if slot.ttl.is_some() {
            self.expiring.remove(&local_id);
        }
        self.note_slot_removed();
    }

    /// Get the data bytes for a slot (for inline responses or local fast-path).
    ///
    /// Free for an in-memory slot (a refcount bump) and a copy for a pinned
    /// one, because the caller gets bytes it may hold indefinitely and pinned
    /// staging cannot promise to outlive them.
    // The lease API has no caller now. It goes with the lease handlers.
    #[allow(dead_code)]
    pub fn get_data(&self, local_id: AnchorId) -> Option<Bytes> {
        self.slots
            .get(&local_id)
            .and_then(|slot| slot.body.to_bytes())
    }

    /// Get the total length of data in a slot.
    pub fn get_total_len(&self, local_id: AnchorId) -> Option<u64> {
        self.slots.get(&local_id).map(|slot| slot.total_len)
    }

    /// Create a new chunked transfer for a slot.
    /// Returns (transfer_id, chunk_size, chunk_count).
    pub fn create_transfer(
        &self,
        local_id: AnchorId,
        lease_id: u64,
        max_chunk_size: u32,
    ) -> Option<(u64, u32, u32)> {
        let slot = self.slots.get(&local_id)?;
        let total_len = slot.total_len;
        let chunk_size = max_chunk_size.min(DEFAULT_CHUNK_SIZE);
        let chunk_count = total_len.div_ceil(chunk_size as u64) as u32;

        let transfer_id = self.next_transfer_id.fetch_add(1, Ordering::Relaxed);
        self.transfers.insert(
            transfer_id,
            TransferState {
                slot_local_id: local_id,
                lease_id,
                chunk_size,
                chunk_count,
                created_at: Instant::now(),
            },
        );

        Some((transfer_id, chunk_size, chunk_count))
    }

    /// Get a specific chunk from an active transfer.
    ///
    /// Serves both bodies. A pinned slot answers here exactly as an in-memory
    /// one does — see the module docs for why that is not optional.
    pub fn get_chunk(&self, transfer_id: u64, chunk_index: u32) -> Option<Bytes> {
        let transfer = self.transfers.get(&transfer_id)?;
        let slot = self.slots.get(&transfer.slot_local_id)?;

        let offset = chunk_index as u64 * transfer.chunk_size as u64;
        if offset >= slot.total_len {
            return None;
        }
        let end = (offset + transfer.chunk_size as u64).min(slot.total_len);

        slot.body.read_at(offset, (end - offset) as usize)
    }

    /// Serve one chunk of `anchor` to a consumer, and renew its lease's
    /// deadline if the lease has one: a consumer that is still pulling is
    /// still reading.
    ///
    /// `None` for a transfer that reads another anchor. Transfer ids count
    /// from 1 in every process, so a pull that a stale route delivered to
    /// another process can name a live transfer there.
    pub(crate) fn pull_chunk(
        &self,
        anchor: AnchorId,
        transfer_id: u64,
        chunk_index: u32,
    ) -> Option<Bytes> {
        let lease_id = {
            let transfer = self.transfers.get(&transfer_id)?;
            if transfer.slot_local_id != anchor {
                return None;
            }
            transfer.lease_id
        };
        let chunk = self.get_chunk(transfer_id, chunk_index)?;
        self.renew_lease(lease_id);
        Some(chunk)
    }

    /// Remove all transfers associated with a given lease ID.
    pub fn remove_transfers_by_lease(&self, lease_id: u64) {
        self.transfers.retain(|_, state| state.lease_id != lease_id);
    }

    /// End what is past its time at `now`: leases past their deadline, and
    /// slots past their time-to-live.
    ///
    /// Returns `(leases, slots)`, the leases force-released and the slots
    /// freed by expiry. A slot that a lease's release frees counts as a lease.
    pub fn sweep_expired(&self, now: Instant) -> (usize, usize) {
        let leases = self.reap_expired_leases(now);
        // Holds read their own clock, which a test can move.
        let held_now = self.clock.now();
        let holds = self.sweep_holds(held_now);
        self.evict_receipts(held_now);
        // Collected first: freeing a slot touches the maps this iterator
        // would be holding a shard of.
        let due: Vec<AnchorId> = self
            .expiring
            .iter()
            .filter(|entry| *entry.value() <= now)
            .map(|entry| *entry.key())
            .collect();
        let mut slots = holds.freed;
        for local_id in due {
            if self.expire_slot(local_id) {
                slots += 1;
            }
        }
        (leases, slots)
    }

    /// Free a slot whose time-to-live is up, and end every lease on it.
    ///
    /// The leases go with it, deadlines and transfers included, so that a
    /// lease granted to a consumer that has since given up holds nothing. A
    /// consumer still reading gets "chunk not found", and its later release
    /// finds no lease, which is a no-op.
    fn expire_slot(&self, local_id: AnchorId) -> bool {
        self.expiring.remove(&local_id);
        if self.slots.remove(&local_id).is_none() {
            return false;
        }
        self.note_slot_removed();
        let mut ended = Vec::new();
        self.active_leases.retain(|lease_id, held| {
            if *held == local_id {
                ended.push(*lease_id);
                false
            } else {
                true
            }
        });
        for lease_id in ended {
            self.lease_deadlines.remove(&lease_id);
            self.remove_transfers_by_lease(lease_id);
        }
        true
    }

    /// Whether a lease deadline or a time-to-live is pending.
    fn has_pending_expiry(&self) -> bool {
        !self.lease_deadlines.is_empty() || !self.expiring.is_empty() || self.holds_pending()
    }

    /// The runtime [`ensure_reaper`] starts the sweep on. Set once; a second
    /// call is ignored.
    pub(crate) fn set_runtime(&self, runtime: tokio::runtime::Handle) {
        let _ = self.reaper.runtime.set(runtime);
    }

    /// Stop the reaper, for good. Called when the instance shuts down.
    #[cfg_attr(not(all(target_os = "linux", feature = "ucx")), allow(dead_code))]
    pub(crate) fn stop_reaper(&self) {
        self.reaper.stop.cancel();
    }
}

/// How often the reaper sweeps while something is pending: how long past its
/// deadline a lease or a slot can live.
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

/// Make sure a task sweeps `store` while a lease deadline or a time-to-live
/// is pending. Call it after setting either.
///
/// The task exits when nothing is pending, so an instance that has no lease
/// with a deadline and no time-to-live arms no timer at all. It holds the
/// store weakly, so it never keeps a dropped instance alive. It runs on the
/// instance's runtime ([`DataStore::set_runtime`]), or else on the caller's.
/// With neither, it does not start, and the deadline waits for the next call
/// that has one.
///
/// In a UCX build with RDMA configured, the RDMA reaper sweeps the same
/// deadlines. See [`DataStore::reap_expired_leases`] for why the two can
/// share them.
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
        let (leases, slots) = store.sweep_expired(Instant::now());
        if leases + slots != 0 {
            tracing::debug!(
                leases,
                slots,
                "rendezvous: ended staged payloads past their deadline"
            );
        }
        if store.has_pending_expiry() {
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
        if !store.has_pending_expiry() || store.reaper.running.swap(true, Ordering::AcqRel) {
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
    /// Count the slots still staged out of the gauge, which counts by steps
    /// of one: a node rebuilt on the same metrics would start from them.
    /// `&mut self` means no other call can change the slots now.
    fn drop(&mut self) {
        if let Some(m) = &self.metrics {
            m.sub_rendezvous_active_slots(self.slots.len() + self.anchors.len());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_register_and_get() {
        let store = DataStore::new();
        let data = Bytes::from(vec![1u8, 2, 3, 4]);
        let handle = store.register_body(SlotBody::InMemory(data.clone()), None);
        assert_eq!(handle.owner(), store.owner());
        assert_eq!(handle.len(), 4);
        assert_eq!(handle.id().get_version_num(), 7);
        assert_eq!(store.get_data(handle.id()).unwrap(), data);
    }

    #[test]
    fn test_metadata() {
        let store = DataStore::new();
        let data = Bytes::from(vec![0u8; 1024]);
        let id = store.register_body(SlotBody::InMemory(data), None).id();
        let meta = store.metadata(id).unwrap();
        assert_eq!(meta.total_len, 1024);
        assert_eq!(meta.refcount, 1);
        assert!(!meta.pinned);
        assert_eq!(store.stage_mode(id), Some(StageMode::InMemory));
    }

    #[test]
    fn test_ref_counting() {
        let store = DataStore::new();
        let id = store
            .register_body(SlotBody::InMemory(Bytes::from("hello")), None)
            .id();

        // Initial refcount is 1
        assert_eq!(store.metadata(id).unwrap().refcount, 1);

        // Increment
        assert!(store.ref_increment(id));
        assert_eq!(store.metadata(id).unwrap().refcount, 2);

        // The owner drops its reference once: a repeat changes nothing, so it
        // cannot take the reference the increment gave a reader.
        assert!(store.release_owner_reference(id));
        assert!(!store.release_owner_reference(id));
        assert_eq!(store.metadata(id).unwrap().refcount, 1);

        // The reader's release drops the last reference and frees the slot.
        let lease = store.acquire_read_lock(id).unwrap();
        assert_eq!(
            store.end_lease(lease, id, LeaseEnd::Release),
            LeaseOutcome::Consumed
        );
        assert!(store.metadata(id).is_none());
    }

    #[test]
    fn test_read_lock_prevents_free() {
        let store = DataStore::new();
        let id = store
            .register_body(SlotBody::InMemory(Bytes::from("data")), None)
            .id();

        let lease = store.acquire_read_lock(id).unwrap();

        // The owner's reference goes, but the read lock keeps the slot.
        assert!(store.release_owner_reference(id));
        assert_eq!(store.metadata(id).unwrap().refcount, 0);

        // The reader's detach drops the last read lock and frees it.
        assert_eq!(
            store.end_lease(lease, id, LeaseEnd::Detach),
            LeaseOutcome::Consumed
        );
        assert!(store.metadata(id).is_none());
    }

    #[test]
    fn test_chunked_transfer() {
        let store = DataStore::new();
        let data = Bytes::from(vec![0xAA; 2000]);
        let id = store.register_body(SlotBody::InMemory(data), None).id();
        let lease_id = store.acquire_read_lock(id).unwrap();

        let (transfer_id, chunk_size, chunk_count) =
            store.create_transfer(id, lease_id, 1024).unwrap();
        assert_eq!(chunk_size, 1024);
        assert_eq!(chunk_count, 2);

        // Get chunk 0
        let chunk0 = store.get_chunk(transfer_id, 0).unwrap();
        assert_eq!(chunk0.len(), 1024);
        assert!(chunk0.iter().all(|&b| b == 0xAA));

        // Get chunk 1 (partial)
        let chunk1 = store.get_chunk(transfer_id, 1).unwrap();
        assert_eq!(chunk1.len(), 976); // 2000 - 1024
        assert!(chunk1.iter().all(|&b| b == 0xAA));

        // Chunk 2 doesn't exist
        assert!(store.get_chunk(transfer_id, 2).is_none());

        // Ending the lease's transfers removes this one.
        store.remove_transfers_by_lease(lease_id);
        assert!(store.transfers.get(&transfer_id).is_none());
    }

    /// A lease that the store grants directly has no deadline, and no sweep
    /// reaps it, however long it is held after its last pull. A `get` of the
    /// node's own data takes such a lease. A remote lease gets its deadline
    /// from the `_rv_acquire` handler.
    #[test]
    fn a_lease_the_store_grants_directly_has_no_deadline() {
        let store = DataStore::new();
        let id = store
            .register_body(SlotBody::InMemory(Bytes::from(vec![7u8; 4096])), None)
            .id();
        let lease = store.acquire_read_lock(id).unwrap();
        let (transfer, _, _) = store.create_transfer(id, lease, 4096).unwrap();
        assert!(store.pull_chunk(id, transfer, 0).is_some());

        assert_eq!(store.deadline_count(), 0);
        assert_eq!(
            store.sweep_expired(Instant::now() + Duration::from_secs(3600)),
            (0, 0),
            "a lease with no deadline must never be reaped"
        );
        assert_eq!(store.lease_slot(lease), Some(id));
        assert!(!store.renew_lease(lease));
    }

    /// A renewal moves the deadline and leaves the lease filed at its old
    /// bucket. The sweep that takes that bucket files the lease again at its
    /// new deadline, and a later sweep reaps it there, not before.
    #[test]
    fn a_renewed_lease_is_filed_again_and_reaped_at_its_new_deadline() {
        let store = DataStore::new();
        let id = store
            .register_body(SlotBody::InMemory(Bytes::from("data")), None)
            .id();
        let lease = store.acquire_read_lock(id).unwrap();
        let t0 = Instant::now();
        assert!(store.set_lease_deadline_at(lease, id, Duration::from_secs(1), t0));
        assert_eq!(
            store.sweep_expired(t0 + Duration::from_millis(500)),
            (0, 0),
            "a fresh deadline is not due"
        );

        assert!(store.renew_lease_at(lease, t0 + Duration::from_millis(900)));
        assert_eq!(
            store.sweep_expired(t0 + Duration::from_millis(1500)),
            (0, 0),
            "the renewal moved the deadline to t0 + 1.9 s"
        );
        assert_eq!(store.filed_count(), 1, "the sweep filed the lease again");
        assert_eq!(
            store.sweep_expired(t0 + Duration::from_millis(1800)),
            (0, 0),
            "reaped before its new deadline"
        );
        assert_eq!(
            store.sweep_expired(t0 + Duration::from_millis(1900)),
            (1, 0),
            "reaped at its new deadline"
        );
        assert_eq!(store.lease_slot(lease), None);
        assert_eq!((store.deadline_count(), store.filed_count()), (0, 0));
    }

    /// A sweep reads the leases in the buckets that are due, and no others.
    /// A scan of every deadline on each sweep read each live lease about 300
    /// times per 30 s deadline.
    #[test]
    fn a_sweep_reads_only_the_leases_that_are_due() {
        let store = DataStore::new();
        let id = store
            .register_body(SlotBody::InMemory(Bytes::from("data")), None)
            .id();
        let t0 = Instant::now();
        for _ in 0..100 {
            let lease = store.acquire_read_lock(id).unwrap();
            assert!(store.set_lease_deadline_at(lease, id, Duration::from_secs(30), t0));
        }
        let soon = store.acquire_read_lock(id).unwrap();
        assert!(store.set_lease_deadline_at(soon, id, Duration::from_secs(1), t0));

        let before = store.wheel_reads();
        assert_eq!(store.sweep_expired(t0 + Duration::from_secs(2)), (1, 0));
        assert_eq!(
            store.wheel_reads() - before,
            1,
            "the sweep read leases that were not due"
        );
        assert_eq!(store.lease_slot(soon), None);
        assert_eq!(store.filed_count(), 100);
    }

    /// A lease that ends leaves its id in its bucket. The sweep that takes
    /// the bucket drops the id, so ended leases do not pile up.
    #[test]
    fn an_ended_lease_leaves_the_wheel_when_its_bucket_is_due() {
        let store = DataStore::new();
        let id = store
            .register_body(SlotBody::InMemory(Bytes::from("data")), None)
            .id();
        let lease = store.acquire_read_lock(id).unwrap();
        let t0 = Instant::now();
        assert!(store.set_lease_deadline_at(lease, id, Duration::from_secs(1), t0));
        assert_eq!(
            store.end_lease(lease, id, LeaseEnd::Detach),
            LeaseOutcome::Consumed
        );
        assert_eq!((store.deadline_count(), store.filed_count()), (0, 1));

        assert_eq!(store.sweep_expired(t0 + Duration::from_secs(2)), (0, 0));
        assert_eq!(
            store.filed_count(),
            0,
            "the sweep kept the id of an ended lease"
        );
    }

    /// A lease given a deadline twice is filed twice, and reaped once.
    #[test]
    fn a_lease_filed_twice_is_reaped_once() {
        let store = DataStore::new();
        let id = store
            .register_body(SlotBody::InMemory(Bytes::from("data")), None)
            .id();
        let lease = store.acquire_read_lock(id).unwrap();
        let t0 = Instant::now();
        assert!(store.set_lease_deadline_at(lease, id, Duration::from_secs(1), t0));
        assert!(store.set_lease_deadline_at(lease, id, Duration::from_secs(2), t0));
        assert_eq!(store.filed_count(), 2);

        assert_eq!(
            store.sweep_expired(t0 + Duration::from_millis(1500)),
            (0, 0),
            "the second deadline replaced the first"
        );
        assert_eq!(store.sweep_expired(t0 + Duration::from_secs(3)), (1, 0));
        assert_eq!((store.deadline_count(), store.filed_count()), (0, 0));
    }

    /// A renewal that arrives after the sweep found the lease due is refused,
    /// and the lease is reaped. A renewal that returned true and was then
    /// reaped at the old deadline told the consumer its lease was safe: the
    /// sweep listed the expired leases first and reaped them after, and a
    /// renewal in between pushed the deadline and was ignored.
    #[test]
    fn a_renewal_after_the_sweep_found_the_lease_due_is_refused() {
        let store = DataStore::new();
        let id = store
            .register_body(SlotBody::InMemory(Bytes::from("data")), None)
            .id();
        let lease = store.acquire_read_lock(id).unwrap();
        let t0 = Instant::now();
        assert!(store.set_lease_deadline_at(lease, id, Duration::from_secs(1), t0));
        let renewed = Arc::new(parking_lot::Mutex::new(None));
        let seen = Arc::clone(&renewed);
        let _ = store
            .between_take_and_reap
            .set(Box::new(move |store: &DataStore| {
                let accepted = store.renew_lease_at(lease, t0 + Duration::from_millis(1100));
                seen.lock().get_or_insert(accepted);
            }));

        let (reaped, _) = store.sweep_expired(t0 + Duration::from_millis(1050));
        let accepted = renewed.lock().expect("the hook ran");
        assert!(
            !(accepted && reaped == 1),
            "a renewal the owner accepted was reaped at the old deadline"
        );
        assert!(!accepted, "the renewal after the mark was accepted");
        assert_eq!(reaped, 1);
        assert_eq!(store.lease_slot(lease), None);
    }

    /// Two sweeps run at once, the store's and the RDMA reaper's. A lease the
    /// first one takes and files again is out of the wheel while the second
    /// one runs, so the second one cannot see it. It must come back, and be
    /// reaped at its own deadline by a later sweep, not be lost.
    #[test]
    fn a_lease_one_sweep_holds_is_not_lost_to_another() {
        let store = DataStore::new();
        let id = store
            .register_body(SlotBody::InMemory(Bytes::from("data")), None)
            .id();
        let lease = store.acquire_read_lock(id).unwrap();
        let t0 = Instant::now();
        assert!(store.set_lease_deadline_at(lease, id, Duration::from_secs(1), t0));
        assert!(store.renew_lease_at(lease, t0 + Duration::from_millis(900)));

        let fired = AtomicBool::new(false);
        let inner = Arc::new(parking_lot::Mutex::new(None));
        let seen = Arc::clone(&inner);
        let _ = store
            .between_take_and_reap
            .set(Box::new(move |store: &DataStore| {
                if fired.swap(true, Ordering::Relaxed) {
                    return;
                }
                let swept = store.sweep_expired(t0 + Duration::from_millis(2500));
                *seen.lock() = Some(swept);
            }));

        assert_eq!(
            store.sweep_expired(t0 + Duration::from_millis(1500)),
            (0, 0),
            "the renewed lease is not due at 1.5 s"
        );
        assert_eq!(
            *inner.lock(),
            Some((0, 0)),
            "the second sweep saw a lease the first one held"
        );
        assert_eq!(store.filed_count(), 1, "the first sweep lost the lease");
        assert_eq!(store.lease_slot(lease), Some(id));
        assert_eq!(
            store.sweep_expired(t0 + Duration::from_millis(1800)),
            (0, 0),
            "reaped before its new deadline"
        );
        assert_eq!(
            store.sweep_expired(t0 + Duration::from_millis(2500)),
            (1, 0),
            "not reaped after its new deadline"
        );
    }

    /// A deadline whose record names another slot than its lease holds is
    /// dropped by the sweep that marks it. Kept, it was marked and filed
    /// nowhere: it refused every renewal and kept the sweep running for good.
    #[test]
    fn a_deadline_that_names_the_wrong_slot_is_dropped() {
        let store = DataStore::new();
        let mine = store
            .register_body(SlotBody::InMemory(Bytes::from("mine")), None)
            .id();
        let theirs = store
            .register_body(SlotBody::InMemory(Bytes::from("theirs")), None)
            .id();
        let lease = store.acquire_read_lock(mine).unwrap();
        let t0 = Instant::now();
        assert!(store.set_lease_deadline_at(lease, theirs, Duration::from_secs(1), t0));

        assert_eq!(store.sweep_expired(t0 + Duration::from_secs(2)), (0, 0));
        assert_eq!(store.deadline_count(), 0);
        assert!(!store.has_pending_expiry());
        assert_eq!(store.lease_slot(lease), Some(mine), "no lease was ended");
    }

    /// Whichever sweep reaps an RDMA lease counts it on
    /// `velo_rendezvous_rdma_leases_reaped_total`, and a chunked lease is not
    /// counted there. The store's own sweep reaped RDMA leases without the
    /// count, and the RDMA reaper counted the chunked leases it reaped.
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    #[test]
    fn only_an_rdma_lease_counts_as_an_rdma_reap() {
        use crate::observability::test_helpers::MetricSnapshot;
        let registry = prometheus::Registry::new();
        let metrics = Arc::new(VeloMetrics::register(&registry).unwrap());
        let store = DataStore::with_metrics(InstanceId::new_v4(), Some(metrics));
        let id = store
            .register_body(SlotBody::InMemory(Bytes::from("data")), None)
            .id();
        let rdma = store.acquire_read_lock(id).unwrap();
        let chunked = store.acquire_read_lock(id).unwrap();
        assert!(store.set_rdma_lease_deadline(rdma, id, Duration::from_secs(1)));
        assert!(store.set_lease_deadline(chunked, id, Duration::from_secs(1)));

        assert_eq!(
            store.sweep_expired(Instant::now() + Duration::from_secs(2)),
            (2, 0)
        );
        let snapshot = MetricSnapshot::from_registry(&registry);
        assert_eq!(
            snapshot.counter("velo_rendezvous_rdma_leases_reaped_total", &[]),
            1.0
        );
        assert_eq!(
            snapshot.counter("velo_rendezvous_chunked_leases_reaped_total", &[]),
            1.0
        );
        assert_eq!(
            store.reap_warnings(),
            1,
            "a sweep warns once for both kinds"
        );
    }

    /// A sweep logs one warning for all the leases it reaps, with the counts
    /// by kind, and each lease at debug. A consumer that dies with many leases
    /// has them reaped together, and a warning for each lease gave the owner's
    /// log one line per lease.
    #[test]
    fn a_sweep_warns_once_however_many_leases_it_reaps() {
        let store = DataStore::new();
        let id = store
            .register_body(SlotBody::InMemory(Bytes::from("data")), None)
            .id();
        assert!(store.ref_increment(id));
        assert!(store.ref_increment(id));
        for _ in 0..3 {
            let lease = store.acquire_read_lock(id).unwrap();
            assert!(store.set_lease_deadline(lease, id, Duration::from_secs(1)));
        }

        let later = Instant::now() + Duration::from_secs(2);
        assert_eq!(store.sweep_expired(later), (3, 0));
        assert_eq!(store.reap_warnings(), 1);
        assert_eq!(store.sweep_expired(later), (0, 0));
        assert_eq!(
            store.reap_warnings(),
            1,
            "a sweep that reaps nothing does not warn"
        );
    }

    /// A reaped chunked lease is counted on
    /// `velo_rendezvous_chunked_leases_reaped_total`, once. The reap can free
    /// the owner's data, and it was counted nowhere.
    #[test]
    fn a_reaped_chunked_lease_is_counted() {
        use crate::observability::test_helpers::MetricSnapshot;
        let registry = prometheus::Registry::new();
        let metrics = Arc::new(VeloMetrics::register(&registry).unwrap());
        let store = DataStore::with_metrics(InstanceId::new_v4(), Some(metrics));
        let id = store
            .register_body(SlotBody::InMemory(Bytes::from("data")), None)
            .id();
        let lease = store.acquire_read_lock(id).unwrap();
        assert!(store.set_lease_deadline(lease, id, Duration::from_secs(1)));

        let later = Instant::now() + Duration::from_secs(2);
        assert_eq!(store.sweep_expired(later), (1, 0));
        assert_eq!(store.sweep_expired(later), (0, 0));
        assert_eq!(
            MetricSnapshot::from_registry(&registry)
                .counter("velo_rendezvous_chunked_leases_reaped_total", &[]),
            1.0
        );
    }

    /// A sweep with nothing due allocates nothing. The RDMA reaper ticks for
    /// the life of the process, and splitting the wheel when no bucket was
    /// due built new tree nodes on every tick.
    #[test]
    fn a_sweep_with_nothing_due_allocates_nothing() {
        let store = DataStore::new();
        let id = store
            .register_body(SlotBody::InMemory(Bytes::from("data")), None)
            .id();
        let t0 = Instant::now();
        for i in 0..64u32 {
            let lease = store.acquire_read_lock(id).unwrap();
            let timeout = Duration::from_secs(30) + BUCKET_WIDTH * i;
            assert!(store.set_lease_deadline_at(lease, id, timeout, t0));
        }
        let (reaped, allocations) = crate::test_alloc::allocations_in(|| {
            store.reap_expired_leases(t0 + Duration::from_secs(1))
        });
        assert_eq!(reaped, 0);
        assert_eq!(allocations, 0, "a sweep with nothing due allocated");
        assert_eq!(store.filed_count(), 64);
    }

    /// A deadline that `Instant` cannot hold is not set, rather than
    /// panicking in the handler that grants it.
    #[test]
    fn a_deadline_past_what_instant_holds_is_not_set() {
        let store = DataStore::new();
        let id = store
            .register_body(SlotBody::InMemory(Bytes::from("data")), None)
            .id();
        let lease = store.acquire_read_lock(id).unwrap();
        assert!(!store.set_lease_deadline(lease, id, Duration::MAX));
        assert_eq!((store.deadline_count(), store.filed_count()), (0, 0));
    }

    /// Ending a lease drops its deadline, so the reaper cannot resurrect a
    /// lease id that a detach or release already consumed.
    #[test]
    fn consuming_a_lease_drops_its_deadline() {
        let store = DataStore::new();
        let id = store
            .register_body(SlotBody::InMemory(Bytes::from("data")), None)
            .id();
        let lease = store.acquire_read_lock(id).unwrap();
        store.set_lease_deadline(lease, id, Duration::from_secs(30));
        assert_eq!(store.deadline_count(), 1);

        assert_eq!(store.consume_lease(lease, id), LeaseOutcome::Consumed);
        assert_eq!(store.deadline_count(), 0);
        assert!(!store.renew_lease(lease));
    }

    /// A detach or release that names the right lease and the wrong slot must
    /// change nothing at all.
    ///
    /// The dangerous half is the deadline. Consuming first and checking the
    /// handle afterwards discarded it, which blinded the reaper to the one kind
    /// of lease it exists for; the read lock was then elevated forever and the
    /// slot became immortal. So the assertion is not only "the lease survived"
    /// but "the reaper can still reclaim it".
    #[test]
    fn a_mismatched_lease_is_not_consumed_and_stays_reapable() {
        let store = DataStore::new();
        let mine = store
            .register_body(SlotBody::InMemory(Bytes::from(vec![0u8; 4096])), None)
            .id();
        let theirs = store
            .register_body(SlotBody::InMemory(Bytes::from(vec![1u8; 4096])), None)
            .id();
        let lease = store.acquire_read_lock(mine).unwrap();
        store.set_lease_deadline(lease, mine, Duration::from_millis(0));

        assert_eq!(
            store.consume_lease(lease, theirs),
            LeaseOutcome::Mismatch { actual: mine },
            "a lease held by another slot must not be consumed"
        );
        assert_eq!(
            store.deadline_count(),
            1,
            "the mismatch discarded the deadline, blinding the reaper"
        );
        assert_eq!(
            store.lease_slot(lease),
            Some(mine),
            "the lease must survive"
        );

        // The backstop still works, which is the property the whole fix is for.
        assert_eq!(
            store.sweep_expired(Instant::now() + Duration::from_secs(1)),
            (1, 0)
        );
        assert_eq!(store.lease_slot(lease), None);
        assert!(
            store.metadata(mine).is_none(),
            "the reaper must free the slot"
        );

        // And an unknown lease is distinguishable from a mismatched one.
        assert_eq!(store.consume_lease(lease, mine), LeaseOutcome::Unknown);
        assert_eq!(store.consume_lease(9_999, mine), LeaseOutcome::Unknown);
    }

    /// A forced release is a release, not a detach: the refcount the vanished
    /// consumer was holding goes with the read lock, so the slot can be freed.
    #[test]
    fn force_release_frees_a_transparent_style_slot() {
        let store = DataStore::new();
        let id = store
            .register_body(SlotBody::InMemory(Bytes::from(vec![0u8; 4096])), None)
            .id();
        let lease = store.acquire_read_lock(id).unwrap();
        let (transfer_id, _, _) = store.create_transfer(id, lease, 1024).unwrap();
        store.set_lease_deadline(lease, id, Duration::from_millis(0));

        assert!(store.force_release_lease(lease, id));
        assert!(store.metadata(id).is_none(), "the slot must be freed");
        assert!(store.get_chunk(transfer_id, 0).is_none());
        assert_eq!(store.deadline_count(), 0);
        assert!(
            !store.force_release_lease(lease, id),
            "a lease is force-released at most once"
        );
    }

    /// A chunked lease with a deadline lives while its consumer pulls, and is
    /// reaped once the pulls stop. This is the lease of a fetch that gave up
    /// at its bound without a word: without the deadline, it held the slot
    /// until the owner tore down.
    #[test]
    fn a_chunked_lease_deadline_is_renewed_by_pulls_and_reaped_without_them() {
        let store = DataStore::new();
        let id = store
            .register_body(SlotBody::InMemory(Bytes::from(vec![7u8; 4096])), None)
            .id();
        let lease = store.acquire_read_lock(id).unwrap();
        let (transfer, _, _) = store.create_transfer(id, lease, 1024).unwrap();
        let granted = Instant::now();
        store.set_lease_deadline(lease, id, Duration::from_millis(100));

        // A pull at least 60 ms after the grant pushes the deadline past
        // granted + 160 ms, so a sweep at granted + 130 ms, which would reap
        // the lease as granted, finds nothing due.
        std::thread::sleep(Duration::from_millis(60));
        assert!(store.pull_chunk(id, transfer, 0).is_some());
        assert_eq!(
            store.sweep_expired(granted + Duration::from_millis(130)),
            (0, 0),
            "a pull renews the deadline"
        );

        let (leases, slots) = store.sweep_expired(Instant::now() + Duration::from_secs(1));
        assert_eq!((leases, slots), (1, 0));
        assert!(
            store.metadata(id).is_none(),
            "the reaped lease freed the slot"
        );
        assert!(
            store.get_chunk(transfer, 1).is_none(),
            "its transfer is gone"
        );
        assert!(!store.has_pending_expiry());
    }

    /// A reap ends a lease as a release: it drops the read lock and one
    /// reference. A reader's `get` takes no reference, so the reap of its
    /// idle lease drops the owner's reference from `register`, and the slot
    /// is freed under the owner. The owner's own release then finds nothing.
    ///
    /// This pins the reap rule, which is the same for RDMA and chunked
    /// leases. It flips if a reap ever takes only the reference that its
    /// reader holds.
    #[test]
    fn reaping_a_readers_lease_takes_the_owners_reference() {
        let store = DataStore::new();
        let id = store
            .register_body(SlotBody::InMemory(Bytes::from(vec![7u8; 4096])), None)
            .id();
        let lease = store.acquire_read_lock(id).unwrap();
        let (transfer, _, _) = store.create_transfer(id, lease, 4096).unwrap();
        assert!(store.set_lease_deadline(lease, id, Duration::from_secs(1)));
        assert!(store.pull_chunk(id, transfer, 0).is_some());

        let (leases, _) = store.sweep_expired(Instant::now() + Duration::from_secs(2));
        assert_eq!(leases, 1, "the idle lease is reaped");
        assert_eq!(store.lease_slot(lease), None);
        assert!(
            store.metadata(id).is_none(),
            "the reap took the owner's reference and freed the slot"
        );
        assert!(!store.release_owner_reference(id));
    }

    /// A reader that took a reference with `_rv_ref` and then vanished holds
    /// that reference and a lease. The reap of the lease takes the reference
    /// back too, so the slot does not outlive the owner's release. A reap that
    /// ended the lease as a detach would leave the reference, and the slot
    /// would stay until the owner shuts down.
    #[test]
    fn reaping_a_vanished_referencing_readers_lease_takes_its_reference() {
        let store = DataStore::new();
        let id = store
            .register_body(SlotBody::InMemory(Bytes::from(vec![7u8; 4096])), None)
            .id();
        assert!(store.ref_increment(id));
        let lease = store.acquire_read_lock(id).unwrap();
        let (transfer, _, _) = store.create_transfer(id, lease, 4096).unwrap();
        assert!(store.set_lease_deadline(lease, id, Duration::from_secs(1)));
        assert!(store.pull_chunk(id, transfer, 0).is_some());

        let (leases, _) = store.sweep_expired(Instant::now() + Duration::from_secs(2));
        assert_eq!(leases, 1, "the idle lease is reaped");
        assert!(store.release_owner_reference(id));
        assert!(
            store.metadata(id).is_none(),
            "the reap left the vanished reader's reference, so the slot leaked"
        );
    }

    /// A slot past its time-to-live is freed with every lease on it, deadlines
    /// and transfers included, whether or not anyone fetched it. The late
    /// release of a lease it ended is a no-op.
    #[test]
    fn a_slot_past_its_time_to_live_is_freed_with_every_lease_on_it() {
        let store = DataStore::new();
        let ttl = RegisterOptions::new().ttl(Duration::from_millis(100));
        let unread = store
            .register_body(
                SlotBody::InMemory(Bytes::from(vec![1u8; 4096])),
                Some(ttl.clone()),
            )
            .id();
        let read = store
            .register_body(SlotBody::InMemory(Bytes::from(vec![2u8; 4096])), Some(ttl))
            .id();
        let kept = store
            .register_body(SlotBody::InMemory(Bytes::from(vec![3u8; 4096])), None)
            .id();
        let lease = store.acquire_read_lock(read).unwrap();
        let (transfer, _, _) = store.create_transfer(read, lease, 1024).unwrap();
        store.set_lease_deadline(lease, read, Duration::from_secs(3600));

        assert_eq!(store.sweep_expired(Instant::now()), (0, 0), "not yet due");
        let due = Instant::now() + Duration::from_millis(200);
        assert_eq!(store.sweep_expired(due), (0, 2));
        assert!(store.metadata(unread).is_none());
        assert!(store.metadata(read).is_none());
        assert!(store.metadata(kept).is_some(), "a slot without a ttl stays");
        assert_eq!(store.lease_slot(lease), None, "the lease on it ended");
        assert_eq!(store.deadline_count(), 0, "with its deadline");
        assert!(store.get_chunk(transfer, 0).is_none(), "and its transfer");
        assert_eq!(store.consume_lease(lease, read), LeaseOutcome::Unknown);
        assert!(!store.has_pending_expiry());
    }

    /// A slot freed by its release, before its time-to-live, leaves nothing
    /// for the reaper to look at, so the reaper can stop.
    #[test]
    fn a_slot_released_before_its_time_to_live_leaves_no_expiry_behind() {
        let store = DataStore::new();
        let ttl = RegisterOptions::new().ttl(Duration::from_secs(3600));
        let id = store
            .register_body(SlotBody::InMemory(Bytes::from(vec![1u8; 4096])), Some(ttl))
            .id();
        assert!(store.has_pending_expiry());
        let lease = store.acquire_read_lock(id).unwrap();
        assert!(store.release_owner_reference(id));
        assert_eq!(
            store.end_lease(lease, id, LeaseEnd::Detach),
            LeaseOutcome::Consumed
        );
        assert!(store.metadata(id).is_none());
        assert!(!store.has_pending_expiry());

        let removed = store
            .register_body(
                SlotBody::InMemory(Bytes::from(vec![1u8; 16])),
                Some(RegisterOptions::new().ttl(Duration::from_secs(3600))),
            )
            .id();
        assert!(store.release_owner_reference(removed));
        assert!(store.metadata(removed).is_none());
        assert!(!store.has_pending_expiry());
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

    /// The reaper sweeps while something is pending and stops when nothing
    /// is, so an instance with no deadline and no time-to-live arms no timer.
    /// A deadline set after it stopped starts it again.
    ///
    /// Real time, not a paused clock: expiry is measured on `std`'s clock,
    /// which a paused Tokio clock does not move.
    #[tokio::test]
    async fn the_reaper_runs_only_while_something_is_pending() {
        let store = Arc::new(DataStore::new());
        let ttl = || Some(RegisterOptions::new().ttl(Duration::from_millis(20)));
        let first = store
            .register_body(SlotBody::InMemory(Bytes::from(vec![1u8; 16])), ttl())
            .id();
        ensure_reaper(&store);
        assert!(store.reaper.running.load(Ordering::Acquire));
        assert!(
            eventually(|| store.metadata(first).is_none()).await,
            "reaped at its ttl"
        );
        assert!(
            eventually(|| !store.reaper.running.load(Ordering::Acquire)).await,
            "the reaper stopped with nothing pending"
        );

        let second = store
            .register_body(SlotBody::InMemory(Bytes::from(vec![2u8; 16])), ttl())
            .id();
        ensure_reaper(&store);
        assert!(
            eventually(|| store.metadata(second).is_none()).await,
            "a second reaper ran"
        );
        assert!(eventually(|| !store.reaper.running.load(Ordering::Acquire)).await);
    }

    /// A stopped reaper does not run again, which is what shutdown needs.
    #[tokio::test]
    async fn a_stopped_reaper_stays_stopped() {
        let store = Arc::new(DataStore::new());
        let id = store
            .register_body(
                SlotBody::InMemory(Bytes::from(vec![1u8; 16])),
                Some(RegisterOptions::new().ttl(Duration::from_millis(1))),
            )
            .id();
        store.stop_reaper();
        ensure_reaper(&store);
        tokio::time::sleep(SWEEP_PERIOD * 3).await;
        assert!(store.metadata(id).is_some(), "a stopped reaper reaped");
    }

    /// A sweep that runs while a slot with a time-to-live is registered
    /// cannot leave that slot unlisted.
    ///
    /// Registration lists the expiry and inserts the slot in two steps. A
    /// sweep between them found a due listing with no slot behind it and
    /// dropped the listing, and the slot that arrived next was never swept.
    /// The payload of a call whose deadline had passed by the time it was
    /// staged then stayed staged until the sender shut down.
    #[test]
    fn a_sweep_during_registration_cannot_unlist_the_slot() {
        let store = DataStore::new();
        let later = Instant::now() + Duration::from_secs(3600);
        let _ = store
            .between_inserts
            .set(Box::new(move |store: &DataStore| {
                store.sweep_expired(later);
            }));
        let id = store
            .register_body(
                SlotBody::InMemory(Bytes::from(vec![1u8; 16])),
                Some(RegisterOptions::new().ttl(Duration::ZERO)),
            )
            .id();
        assert_eq!(
            store.sweep_expired(later),
            (0, 1),
            "the sweep during registration unlisted the slot"
        );
        assert!(store.metadata(id).is_none());
        assert!(!store.has_pending_expiry());
    }

    /// A deadline set for a lease that its slot's time-to-live already ended
    /// is dropped by the next sweep that finds it due, and the sweep can stop.
    ///
    /// The `_rv_acquire` handler takes the lease, creates the transfer, and
    /// only then sets the deadline. When the slot expires between the
    /// transfer and the deadline, `expire_slot` ends the lease first, and
    /// the deadline set after it names a lease that is gone. The sweep left
    /// such a deadline in place for good, so it never stopped: ten wakes a
    /// second until the owner shut down. This replays the handler's steps
    /// with the expiry between them.
    #[test]
    fn a_deadline_for_a_lease_that_expiry_ended_is_dropped() {
        let store = DataStore::new();
        let id = store
            .register_body(
                SlotBody::InMemory(Bytes::from(vec![1u8; 4096])),
                Some(RegisterOptions::new().ttl(Duration::ZERO)),
            )
            .id();
        let lease = store.acquire_read_lock(id).unwrap();
        store.create_transfer(id, lease, 1024).unwrap();
        assert_eq!(
            store.sweep_expired(Instant::now()),
            (0, 1),
            "the slot expires"
        );
        store.set_lease_deadline(lease, id, Duration::ZERO);
        assert!(store.has_pending_expiry());

        let later = Instant::now() + Duration::from_secs(1);
        assert_eq!(
            store.sweep_expired(later),
            (0, 0),
            "a lease that is gone is not counted as reaped"
        );
        assert!(
            !store.has_pending_expiry(),
            "the deadline of a lease that is gone keeps the sweep running"
        );
    }
}
