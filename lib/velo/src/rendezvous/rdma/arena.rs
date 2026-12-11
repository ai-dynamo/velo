// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! The arena: one registration, many cheap suballocations.
//!
//! Velo runs UCX with `UCX_RCACHE_ENABLE=n` and `UCX_MEM_EVENTS=n`, so every
//! `ucp_mem_map` is a fresh `ibv_reg_mr` whose cost grows with the size
//! registered. So each instance maps and registers one [`Arena`] when it is
//! built, and suballocates inside it in 4 KiB [`GRANULE`]s with
//! `offset-allocator` (MIT, no `unsafe`, O(1) alloc and free). That crate
//! hands out *offsets*, never memory: a bug in it gives a wrong offset, never
//! a bad pointer.
//!
//! # The arena does not grow, and it is never unmapped early
//!
//! A full arena refuses, and the caller stages on the heap, where reads go
//! chunked. A range is reused as soon as its last holder lets go. The arena
//! stays registered until the UCX worker is destroyed at teardown, so a GET
//! that arrives late reads mapped memory. The worker owns the deregistration,
//! after it has destroyed the worker and before it cleans up the context,
//! which also covers an instance dropped without `shutdown`.
//!
//! # A remote descriptor is not a free token
//!
//! The free token is the private `offset_allocator::Allocation` inside a
//! [`PinnedBuf`]: returning it makes the space reusable. A [`RemoteRef`]
//! (address, length, packed key, generation) only says where some bytes are.
//! A peer holding one can read the range. It cannot free it, and holding one
//! does not keep it alive.
//!
//! # Registered means remotely writable
//!
//! UCP carries no enforceable protection field, so any holder of the arena's
//! key can write to it, not only read it. The GET-only protocol above is a
//! convention, not an enforcement. The safety of a [`PinnedBuf`] therefore
//! rests on the trust domain, the peers this instance talks to, and not on the
//! borrow checker, which cannot see the NIC.
//!
//! A GET destination is borrowed with `&mut` (see `rdma_destination` in
//! `rendezvous::write`), so the borrow checker keeps local readers out while
//! the NIC fills it.

use std::ops::{Deref, DerefMut};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use bytes::Bytes;
use offset_allocator::{Allocation, Allocator};
use parking_lot::Mutex;

use super::backend::{RdmaBackend, RdmaError};
use super::memory::{ArenaMemory, Layout, PageTier};

/// Suballocation unit, the base page size UCX registers at on most hosts.
pub(crate) const GRANULE: usize = 4096;

/// Sizing for the arena and the registered-bytes budget.
#[derive(Debug, Clone)]
pub struct RdmaPoolConfig {
    /// Size of the one arena this instance maps and registers when it is
    /// built. Every pinned staging and every RDMA destination comes from it.
    ///
    /// Velo rounds it up to the transparent huge page size (2 MiB on most
    /// hosts) when it is at least one huge page. The arena is resident from
    /// build: 64 MiB by default.
    ///
    /// Zero maps no arena. Anchors then stage on the heap and reads go
    /// chunked. [`Velo::alloc_pinned_writer`](crate::Velo::alloc_pinned_writer)
    /// fails with [`RdmaError::NotConfigured`], and
    /// [`Get::pinned`](crate::Get::pinned) of another instance's handle fails
    /// with [`ReadError::Destination`](crate::ReadError::Destination).
    ///
    /// The suballocator rounds a request up to a size class, and the classes
    /// are 7% to 12.5% apart. So one payload needs a free range up to 12.5%
    /// larger than itself. An arena whose size is a power of two holds one
    /// payload as large as the arena.
    ///
    /// The suballocator keeps about 32 bytes of metadata per 4 KiB granule
    /// (a node and a free-list entry), about 0.8% of the arena.
    pub arena_bytes: u64,
    /// Ceiling on registered bytes. The arena counts against it, so an arena
    /// larger than this is not mapped.
    ///
    /// The axis is what is registered with the backend, because that is what
    /// the NIC and `RLIMIT_MEMLOCK` see.
    pub registered_bytes_budget: u64,
}

impl Default for RdmaPoolConfig {
    fn default() -> Self {
        Self {
            arena_bytes: 64 << 20,
            registered_bytes_budget: 1 << 30,
        }
    }
}

/// Where some registered bytes are, as a peer would address them.
///
/// Not `Serialize`: the wire descriptor belongs to `rendezvous::descriptor`.
#[derive(Debug, Clone)]
pub(crate) struct RemoteRef {
    /// Absolute address in this process's address space.
    pub addr: u64,
    /// Length of the described range.
    pub len: u64,
    /// The backend's packed key covering `addr`.
    pub packed_key: Bytes,
    /// Generation of the registration behind `addr`.
    pub generation: u64,
}

/// Where a whole arena is in this process, and the key that reads it.
#[derive(Debug, Clone)]
pub(crate) struct ArenaRegion {
    pub base: u64,
    pub len: u64,
    pub packed_key: Bytes,
}

// ---------------------------------------------------------------------------
// Arena
// ---------------------------------------------------------------------------

/// One backend registration plus the suballocator over it.
pub(crate) struct Arena {
    /// The pages. The worker holds another reference until it has
    /// deregistered them.
    memory: Arc<ArenaMemory>,
    /// Packed key covering the whole arena. Every [`RemoteRef`] cut from it
    /// carries a clone (a reference count, not a copy).
    packed_key: Bytes,
    /// Id for a GET into the arena.
    backend_region_id: u64,
    /// Process-wide registration number, carried in each descriptor.
    generation: u64,
    /// Bytes charged against the budget: the backend's effective range.
    charged: u64,
    /// Arena length in [`GRANULE`]s, the unit the suballocator works in.
    granules: u32,
    free: Mutex<Allocator<u32>>,
    /// Live suballocations, held by a caller, by an in-flight transfer, or
    /// both.
    live: AtomicUsize,
    /// Suballocations an in-flight transfer is still writing into.
    in_flight: AtomicUsize,
}

impl Arena {
    /// Map `bytes`, register them, and build the arena around them.
    ///
    /// The budget is charged before the map, with the length the map will
    /// take. The backend gets a reference to the pages and keeps it until it
    /// has deregistered them.
    pub(crate) async fn map(
        backend: &Arc<dyn RdmaBackend>,
        budget: &Arc<Budget>,
        bytes: u64,
    ) -> Result<Arc<Self>, RdmaError> {
        static GENERATIONS: AtomicU64 = AtomicU64::new(1);

        let requested = usize::try_from(bytes).map_err(|_| RdmaError::OutOfRange)?;
        // One read of the THP policy sizes the budget charge, the
        // suballocator and the mapping. See `Layout`.
        let layout = Layout::of(requested).ok_or(RdmaError::OutOfRange)?;
        let len = layout.len();
        // Before anything is mapped: the suballocator counts granules in a
        // `u32`, so it cannot describe an arena above 16 TiB.
        let granules = u32::try_from(len / GRANULE).map_err(|_| RdmaError::OutOfRange)?;
        // `offset-allocator` keeps a node for each free region as well as for
        // each allocation, and refuses once its free list is down to its last
        // node. So one buffer in every granule needs two nodes more than the
        // granule count. It panics on a count at or above `u32::MAX - 1`.
        let max_allocs = granules
            .checked_add(2)
            .filter(|&n| n < u32::MAX - 1)
            .ok_or(RdmaError::OutOfRange)?;
        let mut reservation = budget.try_reserve(len as u64)?;
        let memory = tokio::task::spawn_blocking(move || ArenaMemory::map(layout))
            .await
            .map_err(|e| RdmaError::Backend(format!("mapping the arena panicked: {e}")))?
            .map_err(|e| RdmaError::Backend(format!("mapping a {len} B arena failed: {e}")))?;
        // The suballocator hands out offsets up to `len`, and `PinnedBuf`
        // makes slices from them, so a shorter mapping must never be used.
        if memory.len() != len {
            return Err(RdmaError::Backend(format!(
                "mapped {} B for a {len} B layout",
                memory.len()
            )));
        }
        let memory = Arc::new(memory);
        let keepalive: super::backend::Keepalive = memory.clone();
        let region = backend.map(memory.addr(), memory.len(), keepalive).await?;
        reservation.raise_to(region.effective_len.max(len as u64));
        let arena = Arc::new(Self {
            memory,
            packed_key: region.packed_key,
            backend_region_id: region.backend_region_id,
            generation: GENERATIONS.fetch_add(1, Ordering::Relaxed),
            charged: reservation.bytes(),
            granules,
            free: Mutex::new(Allocator::with_max_allocs(granules, max_allocs)),
            live: AtomicUsize::new(0),
            in_flight: AtomicUsize::new(0),
        });
        reservation.commit();
        tracing::debug!(
            bytes = arena.len(),
            tier = arena.tier().as_str(),
            huge_page_bytes = arena.huge_page_bytes(),
            generation = arena.generation,
            "rdma: mapped the arena"
        );
        Ok(arena)
    }

    fn base(&self) -> *mut u8 {
        self.memory.as_ptr()
    }

    /// Arena length in bytes, as mapped.
    pub(crate) fn len(&self) -> usize {
        self.memory.len()
    }

    /// Bytes charged against the budget for this arena.
    pub(crate) fn charged(&self) -> u64 {
        self.charged
    }

    /// Process-wide registration number. No other arena in this process
    /// has it.
    pub(crate) fn generation(&self) -> u64 {
        self.generation
    }

    /// Which pages back the arena.
    pub(crate) fn tier(&self) -> PageTier {
        self.memory.tier()
    }

    /// Bytes of the arena huge pages back, from smaps at build.
    pub(crate) fn huge_page_bytes(&self) -> u64 {
        self.memory.huge_page_bytes()
    }

    /// Live suballocations, whoever holds them.
    #[cfg(test)]
    pub(crate) fn live(&self) -> usize {
        self.live.load(Ordering::Acquire)
    }

    /// Suballocations an in-flight transfer is still writing into.
    #[cfg(any(test, feature = "test-helpers"))]
    pub(crate) fn in_flight(&self) -> usize {
        self.in_flight.load(Ordering::Acquire)
    }

    /// Whether a request of `len` bytes would fit now.
    ///
    /// A hint for a reader deciding whether to offer RDMA. Another caller can
    /// take the space before the allocation, and the size bins make the answer
    /// approximate both ways: the largest free region is rounded down to its
    /// bin, and `allocate` rounds a request up to its bin. A wrong yes costs
    /// the reader one fallback to chunks after the descriptor.
    pub(crate) fn could_fit(&self, len: u64) -> bool {
        let Ok(granules) = u32::try_from(len.div_ceil(GRANULE as u64)) else {
            return false;
        };
        granules != 0 && self.free.lock().storage_report().largest_free_region >= granules
    }

    /// Cut `len` bytes out of the arena, or `None` when it has no room.
    pub(crate) fn try_alloc(self: &Arc<Self>, len: usize) -> Option<PinnedBuf> {
        let granules = u32::try_from(len.div_ceil(GRANULE)).ok()?;
        if granules == 0 || granules > self.granules {
            return None;
        }
        let allocation = self.free.lock().allocate(granules)?;
        self.live.fetch_add(1, Ordering::AcqRel);
        Some(PinnedBuf {
            inner: Arc::new(Suballoc {
                offset: allocation.offset as usize * GRANULE,
                len,
                allocation,
                arena: Arc::clone(self),
            }),
        })
    }

    /// Return a suballocation's space. The arena stays registered.
    fn release(&self, allocation: Allocation<u32>) {
        self.free.lock().free(allocation);
        self.live.fetch_sub(1, Ordering::AcqRel);
    }

    /// A probe that fails once the pages are unmapped.
    #[cfg(test)]
    pub(crate) fn memory_probe(&self) -> std::sync::Weak<ArenaMemory> {
        Arc::downgrade(&self.memory)
    }
}

// ---------------------------------------------------------------------------
// PinnedBuf
// ---------------------------------------------------------------------------

/// A reserved range inside the [`Arena`], and the free token that returns it.
///
/// Shared behind an `Arc`, so an in-flight transfer into the range can hold
/// it apart from whoever asked for it. It has no way to read or write the
/// bytes, so holding one is a reservation and nothing more.
pub(crate) struct Suballoc {
    arena: Arc<Arena>,
    /// The free token. Private, and the only thing that returns the space.
    allocation: Allocation<u32>,
    /// Byte offset of this range within the arena.
    offset: usize,
    /// Exactly what the caller asked for. The suballocator rounds up to a
    /// size bin, and the extra bytes are never exposed.
    len: usize,
}

impl Drop for Suballoc {
    /// Return the space when the last holder lets go: the caller's
    /// [`PinnedBuf`] and any [`TransferHold`] a transfer took.
    fn drop(&mut self) {
        self.arena.release(self.allocation);
    }
}

/// Keeps a suballocation out of the free list while a transfer into it may
/// still be running.
///
/// UCX cannot recall a submitted GET. A cancelled `get_pinned` drops its
/// `PinnedBuf`, and without this hold the next allocation could get the same
/// granules while the NIC still writes into them.
///
/// It has no accessors, so it cannot read or write the range, which keeps
/// [`PinnedBuf`]'s `Deref` pair sound while a hold is outstanding.
///
/// The transfer hands it to the backend with the GET. The UCX worker keeps it
/// until UCX completes the GET, or until the worker is destroyed, and a
/// `ShuttingDown` answer can come before either. So it survives the caller
/// cancelling and an early answer. Before the GET reaches the worker, it is
/// in the transfer's task, and a task dropped there has posted nothing.
pub(crate) struct TransferHold(Arc<Suballoc>);

impl Drop for TransferHold {
    fn drop(&mut self) {
        self.0.arena.in_flight.fetch_sub(1, Ordering::AcqRel);
    }
}

/// An owned, registered byte range cut from the instance's RDMA arena.
///
/// Derefs to its bytes. Dropping it returns the space to the arena. If a
/// transfer into the range is still running, the space comes back when that
/// transfer ends instead.
///
/// # This is registered memory
///
/// Obtained from [`Get::pinned`](crate::Get::pinned) or
/// [`Velo::alloc_pinned_writer`](crate::Velo::alloc_pinned_writer). The arena
/// is registered for RMA, so any peer holding its key can *write* these bytes
/// at any moment. UCP carries no enforceable protection field, so the
/// GET-only protocol is a convention. Reading through the `Deref` is safe
/// because key material reaches only peers this instance already talks to,
/// not because of anything Rust can check.
///
/// It stays readable after [`Velo::shutdown`](crate::Velo::shutdown): the
/// pages are unmapped only when the last buffer and the worker have let go.
///
/// Holding one keeps its space out of the arena. Drop it as soon as the bytes
/// have been used, or copy them out.
pub struct PinnedBuf {
    inner: Arc<Suballoc>,
}

impl PinnedBuf {
    /// How a peer would address these bytes.
    pub(crate) fn remote(&self) -> RemoteRef {
        RemoteRef {
            addr: self.addr(),
            len: self.inner.len as u64,
            packed_key: self.inner.arena.packed_key.clone(),
            generation: self.inner.arena.generation,
        }
    }

    /// Absolute address of the first byte.
    pub(crate) fn addr(&self) -> u64 {
        self.inner.arena.base() as u64 + self.inner.offset as u64
    }

    /// Offset of this range inside the arena, for a GET into it.
    pub(crate) fn arena_offset(&self) -> u64 {
        self.inner.offset as u64
    }

    /// Backend region id of the arena.
    pub(crate) fn backend_region_id(&self) -> u64 {
        self.inner.arena.backend_region_id
    }

    /// Process-wide generation of the arena.
    pub(crate) fn generation(&self) -> u64 {
        self.inner.arena.generation
    }

    /// The whole arena this range is cut from, as a peer addresses it.
    pub(crate) fn arena_region(&self) -> ArenaRegion {
        let arena = &self.inner.arena;
        ArenaRegion {
            base: arena.base() as u64,
            len: arena.len() as u64,
            packed_key: arena.packed_key.clone(),
        }
    }

    /// Reserve this range for a transfer that may outlive the buffer.
    ///
    /// Give it to the backend with the GET: the backend lets it go when the
    /// transfer can no longer write the range, not when the caller stops
    /// waiting. See [`TransferHold`].
    pub(crate) fn hold(&self) -> TransferHold {
        self.inner.arena.in_flight.fetch_add(1, Ordering::AcqRel);
        TransferHold(Arc::clone(&self.inner))
    }

    /// Length in bytes, exactly as requested.
    pub fn len(&self) -> usize {
        self.inner.len
    }

    /// Whether the range is empty. Never true: the arena refuses a zero
    /// length.
    pub fn is_empty(&self) -> bool {
        self.inner.len == 0
    }
}

impl std::fmt::Debug for PinnedBuf {
    /// Never prints the bytes: a `PinnedBuf` is routinely megabytes.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PinnedBuf")
            .field("addr", &self.addr())
            .field("len", &self.inner.len)
            .field("generation", &self.inner.arena.generation)
            .finish()
    }
}

impl Deref for PinnedBuf {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        // SAFETY: `offset .. offset + len` lies inside the arena's mapping,
        // because `try_alloc` sized the request in granules against the
        // arena's own granule count. The `Arc` keeps the arena, and with it
        // the mapping, alive. The suballocator hands out ranges that do not
        // overlap, so no other `PinnedBuf` aliases these bytes in this
        // process. A `TransferHold` on the same `Suballoc` has no accessor, so
        // it adds no Rust alias.
        //
        // A peer holding the arena's key can still write here at any moment.
        // That is a race the Rust abstract machine cannot describe, and the
        // module admits it as the trust-domain assumption.
        unsafe {
            std::slice::from_raw_parts(
                self.inner.arena.base().add(self.inner.offset),
                self.inner.len,
            )
        }
    }
}

impl DerefMut for PinnedBuf {
    fn deref_mut(&mut self) -> &mut [u8] {
        // SAFETY: as for `Deref`. `&mut self` proves this is the only
        // `PinnedBuf` for the range. A `TransferHold` may exist but cannot
        // produce a reference. Remote writers are outside what `&mut` proves:
        // the trust domain covers them.
        unsafe {
            std::slice::from_raw_parts_mut(
                self.inner.arena.base().add(self.inner.offset),
                self.inner.len,
            )
        }
    }
}

// ---------------------------------------------------------------------------
// Budget
// ---------------------------------------------------------------------------

/// Registered-bytes accounting. The axis is what the backend has pinned, for
/// the reason on the config field it reads.
pub(crate) struct Budget {
    registered: AtomicU64,
    limit: u64,
    metrics: Option<Arc<crate::observability::VeloMetrics>>,
}

impl Budget {
    pub(crate) fn new(limit: u64, metrics: Option<Arc<crate::observability::VeloMetrics>>) -> Self {
        Self {
            registered: AtomicU64::new(0),
            limit,
            metrics,
        }
    }

    /// Claim `bytes` against the budget, or refuse.
    ///
    /// A compare-exchange loop: two claims that each read an under-budget
    /// total and then both added would overshoot the ceiling.
    ///
    /// The [`Reservation`] gives the bytes back unless it is committed, so a
    /// registration cancelled at its `await` returns its claim.
    pub(crate) fn try_reserve(self: &Arc<Self>, bytes: u64) -> Result<Reservation, RdmaError> {
        let mut current = self.registered.load(Ordering::Acquire);
        loop {
            let exceeded = || RdmaError::BudgetExceeded {
                requested: bytes,
                registered: current,
                budget: self.limit,
            };
            let next = current.checked_add(bytes).ok_or_else(exceeded)?;
            if next > self.limit {
                return Err(exceeded());
            }
            match self.registered.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    self.publish(next);
                    return Ok(Reservation {
                        budget: Arc::clone(self),
                        bytes,
                        committed: false,
                    });
                }
                Err(observed) => current = observed,
            }
        }
    }

    /// Give `bytes` back after a confirmed deregistration.
    ///
    /// Saturating: a release of more than was claimed would otherwise wrap
    /// the counter near `u64::MAX` and refuse every later claim.
    pub(crate) fn release(&self, bytes: u64) {
        let next = self
            .registered
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |current| {
                Some(current.saturating_sub(bytes))
            })
            .unwrap_or(0);
        self.publish(next.saturating_sub(bytes));
    }

    /// Add `bytes` to the total whether or not it fits.
    ///
    /// For reconciliation only: the backend has already pinned the pages, and
    /// unmapping a live registration over a page-rounding delta would be
    /// worse than a total briefly over the ceiling. Returns whether the total
    /// stayed within the ceiling.
    pub(crate) fn charge(&self, bytes: u64) -> bool {
        let next = self
            .registered
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |current| {
                Some(current.saturating_add(bytes))
            })
            .unwrap_or(0)
            .saturating_add(bytes);
        self.publish(next);
        next <= self.limit
    }

    /// Bytes currently registered.
    pub(crate) fn registered(&self) -> u64 {
        self.registered.load(Ordering::Acquire)
    }

    fn publish(&self, bytes: u64) {
        if let Some(m) = &self.metrics {
            m.set_rdma_registered_bytes(bytes);
        }
    }
}

/// A claim on the budget that is given back unless committed.
///
/// A registration claims budget, then awaits the backend. If that future is
/// dropped, no error arm runs, and a manual release would leak the claim. The
/// guard releases on the drop that cancellation performs.
#[must_use = "an uncommitted Reservation releases its claim when dropped"]
pub(crate) struct Reservation {
    budget: Arc<Budget>,
    bytes: u64,
    committed: bool,
}

impl Reservation {
    /// The bytes are registered. The matching release now belongs to the
    /// deregistration.
    pub(crate) fn commit(mut self) {
        self.committed = true;
    }

    /// How many bytes this claim covers.
    pub(crate) fn bytes(&self) -> u64 {
        self.bytes
    }

    /// Raise this claim to `bytes`, the size the backend reports it pinned.
    ///
    /// Raises only: call sites pass `reported.max(local_estimate)`, so a
    /// backend that under-reports cannot shrink a claim below what this side
    /// believes is pinned. A raise past the ceiling is accepted with a
    /// warning, as [`Budget::charge`] explains.
    pub(crate) fn raise_to(&mut self, bytes: u64) {
        debug_assert!(
            bytes >= self.bytes,
            "raise_to must never shrink a claim: {} to {bytes}",
            self.bytes
        );
        let Some(extra) = bytes.checked_sub(self.bytes).filter(|e| *e != 0) else {
            return;
        };
        if !self.budget.charge(extra) {
            tracing::warn!(
                extra,
                registered = self.budget.registered(),
                budget = self.budget.limit,
                "rdma: the backend pinned more than the registered-bytes budget allows; \
                 accepting the overshoot rather than unmapping a live registration"
            );
        }
        self.bytes = bytes;
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        if !self.committed {
            self.budget.release(self.bytes);
        }
    }
}
