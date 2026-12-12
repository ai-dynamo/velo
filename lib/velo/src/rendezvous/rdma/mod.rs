//! RDMA memory registration for `velo::rendezvous`.
//!
//! Each instance with a UCX transport maps one [`arena`] when it is built,
//! registers it once, and cuts [`PinnedBuf`]s out of it. Pinned staging and
//! RDMA destinations both come from it. A full arena refuses, and the caller
//! stages on the heap, where reads go chunked.
//!
//! Everything is programmed against [`RdmaBackend`] (D12), so a later NIXL or
//! libfabric provider is another impl. The module is `pub(crate)` except the
//! configuration, [`PinnedBuf`] and [`RdmaError`], and nothing here touches
//! `velo-ext` (D10).
//!
//! # Teardown owns the deregistration
//!
//! The registry never deregisters the arena. The backend holds a reference to
//! its pages and deregisters them at teardown, after it has destroyed the UCX
//! worker and before it cleans up the UCX context. A peer's NIC issues the
//! RDMA GET, so no counter on this side can see it end. A destroyed worker
//! serves no GET. The same teardown runs for an instance dropped without
//! `shutdown`. The pages are unmapped when the last local user and the
//! backend have let go.

pub(crate) mod arena;
pub(crate) mod backend;
pub(crate) mod memory;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::observability::VeloMetrics;

pub use arena::{PinnedBuf, RdmaPoolConfig};
pub use backend::RdmaError;

pub(crate) use arena::{Arena, Budget, TransferHold};
pub(crate) use backend::{BackendGet, Keepalive, RdmaBackend, UcxBackend};

/// Tuning for the whole registration layer.
#[derive(Debug, Clone, Default)]
pub struct RdmaConfig {
    /// Arena size and the registered-bytes budget.
    pub pool: RdmaPoolConfig,
    /// How `velo::rendezvous` uses the registration layer.
    pub rendezvous: RdmaRendezvousConfig,
}

/// How the rendezvous protocol uses RDMA (D11's remaining knobs).
#[derive(Debug, Clone)]
pub struct RdmaRendezvousConfig {
    /// Whether this instance uses the RDMA transfer path at all.
    ///
    /// The **kill switch**, and it acts on both roles: an owner with it off
    /// never grants an RDMA read and stages new anchors in plain memory
    /// instead; a reader with it off never advertises an offer, so any owner
    /// it talks to answers chunked. Either side alone is enough to take the
    /// path out, which is what makes a rollout reversible one node at a time.
    ///
    /// `VELO_RDMA_RENDEZVOUS_DISABLE=1` in the environment forces this off at
    /// `VeloBuilder::build`, whatever the config says — production rollback
    /// without a rebuild, which is the reason D6 asked for it.
    ///
    /// Switching it off changes *how* data moves and never *whether* it does:
    /// pinned anchors keep answering the chunked path, so nothing staged
    /// before the switch becomes unreachable after it.
    pub enabled: bool,
    /// Below this many bytes, a pinned anchor is still served chunked.
    ///
    /// The attach round trip is the same either way, so the comparison is one
    /// RDMA GET against `ceil(len / chunk_size)` chunk round trips. At 64 KiB
    /// that is one chunk, and a GET does not pay for its extra machinery.
    ///
    /// D11's ordering invariant is `rdma_min_bytes <= transparent threshold <
    /// chunk_size`, which keeps a transparently staged payload RDMA-eligible
    /// from its first byte over the staging threshold. The defaults satisfy it
    /// (64 KiB, 256 KiB, 512 KiB); raising this above the transparent threshold
    /// would leave a band of payloads staged in pinned memory that never uses
    /// it.
    pub rdma_min_bytes: u64,
}

impl Default for RdmaRendezvousConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            rdma_min_bytes: 64 << 10,
        }
    }
}

/// The path reason to count when [`RdmaRegistry::alloc_pinned`] refuses.
pub(crate) fn refusal_reason(e: &RdmaError) -> crate::observability::RdmaPathReason {
    use crate::observability::RdmaPathReason;
    match e {
        RdmaError::NotConfigured => RdmaPathReason::NotConfigured,
        RdmaError::BudgetExceeded { .. } => RdmaPathReason::Budget,
        _ => RdmaPathReason::PoolExhausted,
    }
}

/// Owns the arena for one velo instance.
///
/// Built by `VeloBuilder::build` once the transports have started, and hung
/// off [`Velo`](crate::Velo) and the rendezvous store.
pub(crate) struct RdmaRegistry {
    backend: Arc<dyn RdmaBackend>,
    budget: Arc<Budget>,
    /// `None` when the arena size is zero, the arena failed to map, or
    /// teardown closed it. A buffer cut from it holds its own reference.
    arena: parking_lot::RwLock<Option<Arc<Arena>>>,
    /// The arena's budget charge, given back once after teardown.
    charge: u64,
    /// Set once the arena's budget charge has been given back after teardown.
    released: AtomicBool,
    /// Set while the arena is counted in `velo_rdma_live_regions`. A flag of
    /// its own, not `charge != 0`: the region is counted whether or not the
    /// arena took a charge, and taken out once.
    region_counted: AtomicBool,
    metrics: Option<Arc<VeloMetrics>>,
}

impl RdmaRegistry {
    /// Build a registry over `backend`, and map and register its arena.
    ///
    /// Never fails. An arena that cannot be mapped or registered is left out
    /// with a warning, and the instance stages on the heap and reads chunked.
    pub(crate) async fn new(
        backend: Arc<dyn RdmaBackend>,
        cfg: &RdmaPoolConfig,
        metrics: Option<Arc<VeloMetrics>>,
    ) -> Self {
        let budget = Arc::new(Budget::new(cfg.registered_bytes_budget, metrics.clone()));
        let arena = match cfg.arena_bytes {
            0 => None,
            bytes => match Arena::map(&backend, &budget, bytes).await {
                Ok(arena) => Some(arena),
                Err(e) => {
                    tracing::warn!(
                        bytes,
                        error = %e,
                        "rdma: the arena was not mapped; this instance stages on the heap and \
                         reads chunked"
                    );
                    None
                }
            },
        };
        let mut region_counted = false;
        if let (Some(arena), Some(m)) = (&arena, &metrics) {
            m.record_rdma_registration(crate::observability::RdmaRegistrationKind::Arena);
            m.add_rdma_arena(arena.tier(), arena.len() as u64, arena.huge_page_bytes());
            m.add_rdma_live_region();
            region_counted = true;
        }
        Self {
            backend,
            budget,
            charge: arena.as_ref().map_or(0, |arena| arena.charged()),
            arena: parking_lot::RwLock::new(arena),
            released: AtomicBool::new(false),
            region_counted: AtomicBool::new(region_counted),
            metrics,
        }
    }

    /// Cut `len` registered bytes out of the arena.
    ///
    /// # Errors
    ///
    /// [`RdmaError::NotConfigured`] without an arena or after teardown,
    /// [`RdmaError::OutOfRange`] for a zero length, and
    /// [`RdmaError::ArenaFull`] when no free range is large enough.
    pub(crate) fn alloc_pinned(&self, len: usize) -> Result<PinnedBuf, RdmaError> {
        let arena = self.arena.read();
        let arena = arena.as_ref().ok_or(RdmaError::NotConfigured)?;
        if len == 0 {
            return Err(RdmaError::OutOfRange);
        }
        arena.try_alloc(len).ok_or(RdmaError::ArenaFull {
            requested: len as u64,
            arena_bytes: arena.len() as u64,
        })
    }

    /// Whether this instance has an arena.
    pub(crate) fn has_arena(&self) -> bool {
        self.arena.read().is_some()
    }

    /// Whether `buf` was cut from this instance's arena.
    ///
    /// Region ids are local to a transport, and every instance maps its
    /// arena at build, so a buffer cut from another instance's arena can
    /// name a region here by accident.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn owns_buf(&self, buf: &PinnedBuf) -> bool {
        self.arena
            .read()
            .as_ref()
            .is_some_and(|arena| arena.generation() == buf.generation())
    }

    /// Whether `len` bytes would fit in the arena now. A hint: see
    /// [`Arena::could_fit`].
    pub(crate) fn could_fit(&self, len: u64) -> bool {
        self.arena.read().as_ref().is_some_and(|a| a.could_fit(len))
    }

    /// The backend, for a reader that posts the GETs of one read itself.
    pub(crate) fn backend(&self) -> Arc<dyn RdmaBackend> {
        Arc::clone(&self.backend)
    }

    /// Whether the backend knows a GET to `peer` is refused. See
    /// [`RdmaBackend::refuses_get`].
    pub(crate) fn refuses_get(&self, peer: velo_ext::InstanceId) -> bool {
        self.backend.refuses_get(peer)
    }

    /// Close the arena after transport teardown, and give its budget charge
    /// back once the backend has deregistered it.
    ///
    /// Called by `Velo::shutdown` after the transports are torn down. The
    /// registry lets its reference to the arena go at once, so the last
    /// buffer cut from it frees the pages, and a later allocation gets
    /// `NotConfigured`. The worker holds its own reference until its unmap
    /// succeeds. The charge, and the arena's count in
    /// `velo_rdma_live_regions`, go back only when the backend reports no
    /// registration left, so a teardown that could not confirm the
    /// deregistration keeps both.
    pub(crate) fn note_teardown(&self) {
        let closed = self.arena.write().take();
        if let (Some(arena), Some(m)) = (&closed, &self.metrics) {
            m.remove_rdma_arena(arena.tier(), arena.len() as u64, arena.huge_page_bytes());
        }
        drop(closed);
        if self.backend.live_registrations() == Some(0) {
            self.uncount_region();
            if self.charge != 0 && !self.released.swap(true, Ordering::AcqRel) {
                self.budget.release(self.charge);
            }
        }
    }

    /// Take the arena out of `velo_rdma_live_regions`, once.
    fn uncount_region(&self) {
        if self.region_counted.swap(false, Ordering::AcqRel)
            && let Some(m) = &self.metrics
        {
            m.remove_rdma_live_region();
        }
    }

    /// Bytes registered with the backend, as charged against the budget.
    pub(crate) fn registered_bytes(&self) -> u64 {
        self.budget.registered()
    }

    /// Transfers still writing into the arena.
    #[cfg(any(test, feature = "test-helpers"))]
    pub(crate) fn in_flight_transfers(&self) -> usize {
        self.arena.read().as_ref().map_or(0, |a| a.in_flight())
    }

    /// The arena, for tests that observe it directly.
    #[cfg(test)]
    pub(crate) fn arena(&self) -> Option<Arc<Arena>> {
        self.arena.read().clone()
    }

    /// Wire discriminator of the backend, matched against the backends a
    /// reader offers in its attach.
    pub(crate) fn backend_key(&self) -> &str {
        self.backend.key()
    }

    /// The incarnation of the backend's worker.
    pub(crate) fn incarnation(&self) -> u64 {
        self.backend.incarnation()
    }
}

impl Drop for RdmaRegistry {
    /// An instance dropped without `shutdown` never closed its arena. Its
    /// bytes and its region must leave the gauges, which other instances on
    /// the same `VeloMetrics` share.
    fn drop(&mut self) {
        if let (Some(arena), Some(m)) = (self.arena.get_mut().as_ref(), &self.metrics) {
            m.remove_rdma_arena(arena.tier(), arena.len() as u64, arena.huge_page_bytes());
        }
        self.uncount_region();
    }
}

// The tests live beside their siblings as `rdma/tests.rs`.
#[cfg(test)]
#[path = "tests.rs"]
pub(crate) mod tests;
