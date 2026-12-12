// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! RDMA memory registration for `velo::rendezvous`.
//!
//! A provider registers one host arena per instance. Pinned staging,
//! destinations and bounce buffers share it. Without space for a bounce
//! buffer a transfer can still use chunks over the messenger.
//!
//! The internal `RdmaBackend` trait gives both providers the same
//! contract. A UCX transport owns its worker. NIXL owns a separate agent
//! and relies on an ordinary messenger transport for control messages.
//! A build with direct UCX excludes the NIXL implementation.
//!
//! # Teardown owns the deregistration
//!
//! Each provider holds the arena's pages through deregistration, even
//! when the instance drops without `shutdown`. The pages stay mapped until
//! the provider and the last local [`PinnedBuf`] have let go.

pub(crate) mod arena;
pub(crate) mod backend;
pub(crate) mod memory;
// A build that links UCX directly must never load a second copy via NIXL.
#[cfg(not(feature = "ucx"))]
pub(crate) mod nixl;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::observability::VeloMetrics;

pub use arena::{PinnedBuf, RdmaPoolConfig};
pub use backend::RdmaError;

pub(crate) use arena::{Arena, Budget, GRANULE, ReserveSpec, TransferHold};
#[cfg(feature = "ucx")]
pub(crate) use backend::UcxBackend;
pub(crate) use backend::{BackendGet, Keepalive, RdmaBackend};

/// How long `Velo::shutdown` waits for the backend to confirm teardown.
/// A NIXL teardown waits for each READ in flight, and a READ to a peer
/// that stopped answering ends only when UCX detects the failure. Over
/// loopback, a NIXL teardown took under 1 ms, or 17 ms with a 16 MiB READ
/// to wait for.
pub(crate) const TEARDOWN_WAIT: std::time::Duration = std::time::Duration::from_secs(5);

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

/// The builder's `rdma_bounce_*` settings, not yet checked. `None` takes
/// the default.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct BounceSettings {
    pub(crate) buffer_bytes: Option<u64>,
    pub(crate) buffers: Option<usize>,
    pub(crate) reserve_bytes: Option<u64>,
    pub(crate) temporary_bytes: Option<u64>,
}

/// Bounce buffers: the registered buffers that a payload too large for an
/// arena passes through, one chunk at a time. See the arena's module docs
/// for the reserve and the temporary buffers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct BounceConfig {
    /// The size of each bounce buffer, and so of each chunk a bounce read
    /// moves.
    pub(crate) buffer_bytes: u64,
    /// Bounce buffers per transfer on each side. Zero turns them off.
    pub(crate) buffers: usize,
    /// Bytes of reserve buffers. The arena's mapping grows by this much.
    pub(crate) reserve_bytes: u64,
    /// The most bytes temporary buffers hold at one time. `None` is a
    /// quarter of the arena.
    pub(crate) temporary_bytes: Option<u64>,
}

impl BounceConfig {
    /// 4 MiB. Inferred, not measured: the InfiniBand sweep decides it.
    pub(crate) const DEFAULT_BUFFER_BYTES: u64 = 4 << 20;
    pub(crate) const DEFAULT_BUFFERS: usize = 2;
    pub(crate) const MAX_BUFFERS: usize = 3;

    /// Bounce buffers off: no reserve and no temporary buffers.
    pub(crate) const OFF: Self = Self {
        buffer_bytes: Self::DEFAULT_BUFFER_BYTES,
        buffers: 0,
        reserve_bytes: 0,
        temporary_bytes: Some(0),
    };

    /// Check a builder's settings. An unset one takes its default: two
    /// buffers of 4 MiB, a reserve of one transfer's buffers, and temporary
    /// buffers up to a quarter of the arena.
    ///
    /// # Errors
    ///
    /// A buffer size that is not a power of two of at least one 4 KiB
    /// granule, more than [`MAX_BUFFERS`](Self::MAX_BUFFERS) buffers, or a
    /// default reserve past `u64`.
    pub(crate) fn from_settings(settings: BounceSettings) -> anyhow::Result<Self> {
        let BounceSettings {
            buffer_bytes,
            buffers,
            reserve_bytes,
            temporary_bytes,
        } = settings;
        let buffer_bytes = buffer_bytes.unwrap_or(Self::DEFAULT_BUFFER_BYTES);
        anyhow::ensure!(
            buffer_bytes.is_power_of_two() && buffer_bytes >= GRANULE as u64,
            "rdma_bounce_buffer_bytes({buffer_bytes}): a bounce buffer is a power of two of at \
             least {GRANULE} bytes"
        );
        let buffers = buffers.unwrap_or(Self::DEFAULT_BUFFERS);
        anyhow::ensure!(
            buffers <= Self::MAX_BUFFERS,
            "rdma_bounce_buffers({buffers}): a transfer uses at most {} bounce buffers",
            Self::MAX_BUFFERS
        );
        if buffers == 0 {
            return Ok(Self::OFF);
        }
        let reserve_bytes = match reserve_bytes {
            Some(bytes) => bytes,
            None => buffer_bytes.checked_mul(buffers as u64).ok_or_else(|| {
                anyhow::anyhow!("{buffers} bounce buffers of {buffer_bytes} bytes pass u64")
            })?,
        };
        Ok(Self {
            buffer_bytes,
            buffers,
            reserve_bytes,
            temporary_bytes,
        })
    }

    /// Whether bounce buffers are on.
    pub(crate) fn enabled(&self) -> bool {
        self.buffers != 0
    }

    /// The reserve, in whole buffers.
    pub(crate) fn reserve(&self) -> ReserveSpec {
        ReserveSpec {
            buffer_bytes: usize::try_from(self.buffer_bytes).unwrap_or(usize::MAX),
            buffers: usize::try_from(self.reserve_bytes / self.buffer_bytes).unwrap_or(usize::MAX),
        }
    }

    /// The most bytes temporary buffers hold at one time, beside an arena
    /// of `arena_bytes`.
    pub(crate) fn temporary_limit(&self, arena_bytes: u64) -> u64 {
        self.temporary_bytes.unwrap_or(arena_bytes / 4)
    }
}

impl Default for BounceConfig {
    fn default() -> Self {
        Self {
            buffer_bytes: Self::DEFAULT_BUFFER_BYTES,
            buffers: Self::DEFAULT_BUFFERS,
            reserve_bytes: Self::DEFAULT_BUFFER_BYTES * Self::DEFAULT_BUFFERS as u64,
            temporary_bytes: None,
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
    /// Bounce buffers, as built. Off when there is no arena.
    bounce: BounceConfig,
    /// The most bytes temporary bounce buffers hold at one time.
    temporary_limit: usize,
    /// Set once the arena's budget charge has been given back after teardown.
    released: AtomicBool,
    /// Set while the arena is counted in `velo_rdma_live_regions`. A flag of
    /// its own, not `charge != 0`: the region is counted whether or not the
    /// arena took a charge, and taken out once.
    region_counted: AtomicBool,
    metrics: Option<Arc<VeloMetrics>>,
}

impl RdmaRegistry {
    /// Build a registry over `backend`, and map and register its arena with
    /// the reserve `bounce` asks for.
    ///
    /// Never fails. An arena that cannot be mapped or registered is left out
    /// with a warning, and the instance stages on the heap and reads chunked.
    pub(crate) async fn new(
        backend: Arc<dyn RdmaBackend>,
        cfg: &RdmaPoolConfig,
        bounce: BounceConfig,
        metrics: Option<Arc<VeloMetrics>>,
    ) -> Self {
        let budget = Arc::new(Budget::new(cfg.registered_bytes_budget, metrics.clone()));
        let (arena, bounce) = match cfg.arena_bytes {
            0 => (None, BounceConfig::OFF),
            bytes => Self::map_arena(&backend, &budget, bytes, bounce).await,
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
            bounce,
            temporary_limit: usize::try_from(bounce.temporary_limit(cfg.arena_bytes))
                .unwrap_or(usize::MAX),
            arena: parking_lot::RwLock::new(arena),
            released: AtomicBool::new(false),
            region_counted: AtomicBool::new(region_counted),
            metrics,
        }
    }

    /// Map the arena with the reserve `bounce` asks for, and return the
    /// bounce buffers as built. A budget that holds the arena but not its
    /// reserve maps the arena alone, because without it every read that
    /// does not fit goes by chunks.
    async fn map_arena(
        backend: &Arc<dyn RdmaBackend>,
        budget: &Arc<Budget>,
        bytes: u64,
        bounce: BounceConfig,
    ) -> (Option<Arc<Arena>>, BounceConfig) {
        let mapped = match Arena::map(backend, budget, bytes, bounce.reserve()).await {
            Err(RdmaError::BudgetExceeded { .. }) if bounce.reserve().buffers > 0 => {
                let alone = BounceConfig {
                    reserve_bytes: 0,
                    ..bounce
                };
                let mapped = Arena::map(backend, budget, bytes, alone.reserve()).await;
                if mapped.is_ok() {
                    tracing::warn!(
                        bytes,
                        reserve_bytes = bounce.reserve_bytes,
                        "rdma: the registered-bytes budget holds the arena but not its bounce \
                         reserve; bounce buffers come only from the arena's free room"
                    );
                }
                mapped.map(|arena| (arena, alone))
            }
            mapped => mapped.map(|arena| (arena, bounce)),
        };
        match mapped {
            Ok((arena, bounce)) => (Some(arena), bounce),
            Err(e) => {
                tracing::warn!(
                    bytes,
                    error = %e,
                    "rdma: the arena was not mapped; this instance stages on the heap and \
                     reads chunked"
                );
                (None, BounceConfig::OFF)
            }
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
            arena_bytes: arena.anchor_bytes() as u64,
        })
    }

    /// Take a bounce buffer of `len` bytes: a reserve buffer when one is
    /// free and large enough, or else a temporary one while temporary
    /// buffers stay under their limit. `None` when bounce buffers are off or
    /// neither has room.
    pub(crate) fn alloc_bounce(&self, len: usize) -> Option<PinnedBuf> {
        if !self.bounce.enabled() {
            return None;
        }
        let arena = self.arena.read();
        let arena = arena.as_ref()?;
        arena
            .try_alloc_reserve(len)
            .or_else(|| arena.try_alloc_temporary(len, self.temporary_limit))
    }

    /// Bounce buffers, as built.
    pub(crate) fn bounce(&self) -> BounceConfig {
        self.bounce
    }

    /// Reserve buffers no transfer holds.
    #[cfg(test)]
    pub(crate) fn free_reserve(&self) -> usize {
        self.arena
            .read()
            .as_ref()
            .map_or(0, |arena| arena.free_reserve())
    }

    /// Bytes that temporary bounce buffers hold.
    #[cfg(test)]
    pub(crate) fn temporary_bytes(&self) -> usize {
        self.arena
            .read()
            .as_ref()
            .map_or(0, |arena| arena.temporary_bytes())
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

    /// Whether a read of `len` bytes could cut at least one bounce buffer
    /// now. A hint, as [`could_fit`](Self::could_fit) is.
    pub(crate) fn could_bounce(&self, len: u64) -> bool {
        if !self.bounce.enabled() {
            return false;
        }
        let each = self.bounce.buffer_bytes.min(len);
        self.arena
            .read()
            .as_ref()
            .is_some_and(|arena| arena.could_bounce(each, self.temporary_limit))
    }

    /// Cut the bounce buffers of a read of `len` bytes: one for each
    /// segment of the buffer size, up to the configured count, each as long
    /// as a segment. Fewer, or none, when the reserve and the temporary
    /// limit run out.
    pub(crate) fn bounce_buffers(&self, len: u64) -> Vec<PinnedBuf> {
        self.bounce_buffers_of(len, self.bounce.buffer_bytes, self.bounce.buffers)
    }

    /// As [`bounce_buffers`](Self::bounce_buffers), for segments of `size`
    /// bytes and at most `most` buffers: a read through both sides' buffers
    /// cuts its own at the owner's size. Never more buffers than this
    /// instance's configured count.
    pub(crate) fn bounce_buffers_of(&self, len: u64, size: u64, most: usize) -> Vec<PinnedBuf> {
        if !self.bounce.enabled() || len == 0 || size == 0 {
            return Vec::new();
        }
        let count = len.div_ceil(size).min(self.bounce.buffers.min(most) as u64);
        let Ok(each) = usize::try_from(size.min(len)) else {
            return Vec::new();
        };
        (0..count).map_while(|_| self.alloc_bounce(each)).collect()
    }

    /// The backend, for a reader that posts the GETs of one read itself.
    pub(crate) fn backend(&self) -> Arc<dyn RdmaBackend> {
        Arc::clone(&self.backend)
    }

    pub(crate) fn has_peer(&self, peer: velo_ext::InstanceId) -> bool {
        self.backend.has_peer(peer)
    }

    /// Whether the backend knows a GET to `peer` is refused. See
    /// [`RdmaBackend::refuses_get`].
    pub(crate) fn refuses_get(&self, peer: velo_ext::InstanceId) -> bool {
        self.backend.refuses_get(peer)
    }

    /// Stop the backend, then close the arena with
    /// [`note_teardown`](Self::note_teardown). After [`TEARDOWN_WAIT`] the
    /// arena closes anyway and keeps its charge. The task that waits for
    /// the backend gives the charge back when the backend finishes.
    pub(crate) async fn shutdown(self: &Arc<Self>) {
        let registry = Arc::clone(self);
        let mut stopped = tokio::spawn(async move {
            registry.backend.shutdown().await;
            registry.note_teardown();
        });
        match tokio::time::timeout(TEARDOWN_WAIT, &mut stopped).await {
            Ok(Ok(())) => return,
            Ok(Err(error)) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
            Ok(Err(_)) => {}
            Err(_) => tracing::warn!(
                wait = ?TEARDOWN_WAIT,
                "rdma: the backend has not confirmed its teardown, so the arena keeps its charge"
            ),
        }
        self.note_teardown();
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
