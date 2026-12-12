// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Tests for the RDMA registration layer.
//!
//! Two harnesses:
//!
//! * [`MockBackend`]: an in-process [`RdmaBackend`] that mints ids and keys and
//!   holds each keepalive until [`MockBackend::teardown`], as the UCX worker
//!   does. The arena and the budget are velo logic, so they are tested
//!   against it, fast and with failures UCX will not produce on demand.
//! * A real `UcxTransport` over
//!   `UCX_TLS=tcp`, the lane CI runs without RDMA hardware. These check the
//!   wiring and the teardown order against the progress thread's own counts.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use bytes::Bytes;
use futures::future::BoxFuture;
#[cfg(feature = "ucx")]
use velo_ext::{ShutdownPolicy, Transport};

#[cfg(feature = "ucx")]
use super::RdmaConfig;
use super::arena::{Budget, GRANULE, RdmaPoolConfig};
#[cfg(feature = "ucx")]
use super::backend::UcxBackend;
use super::backend::{BackendGet, BackendRegion, Keepalive, RdmaBackend, RdmaError};
use super::memory::ArenaMemory;
use super::{BounceConfig, BounceSettings, RdmaRegistry};
#[cfg(feature = "ucx")]
use crate::transports::ucx::TeardownStep;

/// Generous ceiling for anything that should resolve promptly.
const T: Duration = Duration::from_secs(10);

/// An arena small enough to fill in a test.
const SMALL_ARENA: u64 = 64 * GRANULE as u64;

/// What the end of a UCX teardown must look like.
#[cfg(feature = "ucx")]
const TEARDOWN_ORDER: [TeardownStep; 3] = [
    TeardownStep::WorkerDestroyed,
    TeardownStep::RegionUnmapped,
    TeardownStep::ContextCleaned,
];

/// The worker incarnation [`MockBackend`] reports.
pub(crate) const MOCK_INCARNATION: u64 = 0x1ca7;

/// An [`RdmaBackend`] that registers nothing and keeps each keepalive until
/// [`teardown`](Self::teardown).
pub(crate) struct MockBackend {
    next_id: AtomicU64,
    held: parking_lot::Mutex<Vec<(u64, Keepalive)>>,
    maps: AtomicU64,
    /// When set, `map` fails after it has seen the keepalive.
    refuse_map: AtomicBool,
    /// Extra bytes added to every reported `effective_len`, for a backend
    /// that pinned more than this side estimated.
    extra_effective: AtomicU64,
    /// The last keepalive `map` saw, for a test of a refused map.
    last_keepalive: parking_lot::Mutex<Option<Weak<dyn std::any::Any + Send + Sync>>>,
    /// When set, `get` answers `ShuttingDown` at once and keeps the GET's
    /// hold until [`quiesce`](Self::quiesce), as a worker does that answers
    /// at teardown before UCX has finished.
    answer_before_quiet: AtomicBool,
    /// Holds of the GETs answered early.
    unquiet: parking_lot::Mutex<Vec<Keepalive>>,
    stopped: parking_lot::Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
}

impl MockBackend {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            next_id: AtomicU64::new(1),
            held: parking_lot::Mutex::new(Vec::new()),
            maps: AtomicU64::new(0),
            refuse_map: AtomicBool::new(false),
            extra_effective: AtomicU64::new(0),
            last_keepalive: parking_lot::Mutex::new(None),
            answer_before_quiet: AtomicBool::new(false),
            unquiet: parking_lot::Mutex::new(Vec::new()),
            stopped: parking_lot::Mutex::new(None),
        })
    }

    /// The GETs answered early can no longer write their destinations.
    fn quiesce(&self) {
        self.unquiet.lock().clear();
    }

    /// Registrations the backend holds.
    fn live(&self) -> usize {
        self.held.lock().len()
    }

    fn maps(&self) -> u64 {
        self.maps.load(Ordering::SeqCst)
    }

    /// Deregister everything and let each keepalive go, as worker teardown
    /// does after it destroys the worker.
    fn teardown(&self) {
        self.held.lock().clear();
    }
}

impl RdmaBackend for MockBackend {
    fn key(&self) -> &str {
        "mock"
    }

    fn map(
        &self,
        _ptr: usize,
        len: usize,
        keepalive: Keepalive,
    ) -> BoxFuture<'_, Result<BackendRegion, RdmaError>> {
        Box::pin(async move {
            self.maps.fetch_add(1, Ordering::SeqCst);
            *self.last_keepalive.lock() = Some(Arc::downgrade(&keepalive));
            if self.refuse_map.load(Ordering::SeqCst) {
                return Err(RdmaError::Backend("refused by the test".into()));
            }
            let id = self.next_id.fetch_add(1, Ordering::SeqCst);
            self.held.lock().push((id, keepalive));
            Ok(BackendRegion {
                backend_region_id: id,
                effective_len: len as u64 + self.extra_effective.load(Ordering::SeqCst),
                packed_key: Bytes::from_static(b"mock-packed-key"),
            })
        })
    }

    fn get(&self, _req: BackendGet, hold: Keepalive) -> BoxFuture<'_, Result<(), RdmaError>> {
        Box::pin(async move {
            if self.answer_before_quiet.load(Ordering::SeqCst) {
                self.unquiet.lock().push(hold);
                return Err(RdmaError::ShuttingDown);
            }
            Ok(())
        })
    }

    fn endpoint(
        &self,
        _peer: velo_ext::InstanceId,
        _incarnation: u64,
    ) -> BoxFuture<'_, Result<u64, RdmaError>> {
        Box::pin(async { Ok(1) })
    }

    fn live_registrations(&self) -> Option<usize> {
        Some(self.live())
    }

    fn shutdown(&self) -> BoxFuture<'_, ()> {
        let stopped = self.stopped.lock().take();
        Box::pin(async move {
            if let Some(stopped) = stopped {
                stopped.await.unwrap();
            }
        })
    }

    fn incarnation(&self) -> u64 {
        MOCK_INCARNATION
    }
}

/// A registry over a mock backend, with an arena of `arena_bytes`.
pub(crate) async fn mock_registry(arena_bytes: u64) -> (Arc<MockBackend>, RdmaRegistry) {
    let backend = MockBackend::new();
    let registry = mock_registry_over(&backend, arena_bytes, 1 << 30).await;
    (backend, registry)
}

/// With no reserve: these tests are about the anchors' part, and a reserve
/// would change the mapping's length and its pages.
async fn mock_registry_over(
    backend: &Arc<MockBackend>,
    arena_bytes: u64,
    registered_bytes_budget: u64,
) -> RdmaRegistry {
    RdmaRegistry::new(
        Arc::clone(backend) as Arc<dyn RdmaBackend>,
        &RdmaPoolConfig {
            arena_bytes,
            registered_bytes_budget,
        },
        BounceConfig::OFF,
        None,
    )
    .await
}

/// Bounce buffers on, with `reserve` reserve buffers of `buffer` bytes, and
/// temporary buffers up to `temporary` bytes.
fn bouncing(buffer: usize, reserve: usize, temporary: usize) -> BounceSettings {
    BounceSettings {
        buffer_bytes: Some(buffer as u64),
        buffers: Some(2),
        reserve_bytes: Some((buffer * reserve) as u64),
        temporary_bytes: Some(temporary as u64),
    }
}

/// A registry over a mock backend with an arena of `arena_bytes`, and the
/// bounce buffers `settings` asks for.
async fn mock_registry_bouncing(
    arena_bytes: u64,
    settings: BounceSettings,
) -> (Arc<MockBackend>, RdmaRegistry) {
    mock_registry_bouncing_within(arena_bytes, 1 << 30, settings).await
}

/// As [`mock_registry_bouncing`], under a budget of
/// `registered_bytes_budget`.
async fn mock_registry_bouncing_within(
    arena_bytes: u64,
    registered_bytes_budget: u64,
    settings: BounceSettings,
) -> (Arc<MockBackend>, RdmaRegistry) {
    let backend = MockBackend::new();
    let bounce = BounceConfig::from_settings(settings).expect("bounce");
    let registry = RdmaRegistry::new(
        Arc::clone(&backend) as Arc<dyn RdmaBackend>,
        &RdmaPoolConfig {
            arena_bytes,
            registered_bytes_budget,
        },
        bounce,
        None,
    )
    .await;
    (backend, registry)
}

/// A registry over `backend`, with an arena of `SMALL_ARENA`, that counts
/// into `metrics`.
async fn metered_registry(
    backend: &Arc<MockBackend>,
    metrics: Arc<crate::observability::VeloMetrics>,
) -> RdmaRegistry {
    RdmaRegistry::new(
        Arc::clone(backend) as Arc<dyn RdmaBackend>,
        &RdmaPoolConfig {
            arena_bytes: SMALL_ARENA,
            registered_bytes_budget: 1 << 30,
        },
        BounceConfig::OFF,
        Some(metrics),
    )
    .await
}

/// `velo_rdma_live_regions`.
fn live_regions(registry: &prometheus::Registry) -> f64 {
    crate::observability::test_helpers::MetricSnapshot::from_registry(registry)
        .gauge("velo_rdma_live_regions", &[])
}

/// A probe that fails once the arena's pages are unmapped.
fn pages(registry: &RdmaRegistry) -> Weak<ArenaMemory> {
    registry.arena().expect("an arena").memory_probe()
}

async fn wait_until(budget: Duration, mut cond: impl FnMut() -> bool) -> bool {
    let deadline = tokio::time::Instant::now() + budget;
    while tokio::time::Instant::now() < deadline {
        if cond() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    cond()
}

// ---------------------------------------------------------------------------
// The arena
// ---------------------------------------------------------------------------

/// A round trip through the arena: the buffer is writable, lies inside the
/// arena, and describes itself consistently. Returning it never touches the
/// backend.
#[tokio::test]
async fn alloc_roundtrip() {
    let (backend, registry) = mock_registry(SMALL_ARENA).await;
    let arena = registry.arena().expect("arena");

    let mut buf = registry.alloc_pinned(4000).expect("alloc");
    assert_eq!(buf.len(), 4000, "the exact requested length is handed out");
    buf.fill(0xAB);
    assert!(buf.iter().all(|b| *b == 0xAB));

    let remote = buf.remote();
    assert_eq!(remote.addr, buf.addr());
    assert_eq!(remote.len, 4000);
    assert_eq!(&buf.arena_region().packed_key[..], b"mock-packed-key");
    let base = pages(&registry).upgrade().unwrap().addr() as u64;
    assert!(buf.addr() >= base && buf.addr() + 4000 <= base + arena.len() as u64);

    assert_eq!(backend.maps(), 1, "one arena, one registration");
    assert_eq!(arena.live(), 1);
    drop(buf);
    assert_eq!(arena.live(), 0);
    assert_eq!(backend.live(), 1, "the arena stays registered");
}

/// A sub-granule request still takes a whole granule, and the reported
/// length stays the requested one.
#[tokio::test]
async fn alloc_rounds_to_granules() {
    let (_backend, registry) = mock_registry(SMALL_ARENA).await;
    let a = registry.alloc_pinned(1).expect("alloc a");
    let b = registry.alloc_pinned(1).expect("alloc b");
    assert_eq!((a.len(), b.len()), (1, 1));
    let gap = b.addr().abs_diff(a.addr());
    assert!(
        gap >= GRANULE as u64,
        "two live buffers shared a granule: {gap} bytes apart"
    );
}

/// A zero length is refused rather than producing a buffer that names no
/// bytes.
#[tokio::test]
async fn alloc_refuses_zero_length() {
    let (_backend, registry) = mock_registry(SMALL_ARENA).await;
    assert_eq!(registry.alloc_pinned(0).err(), Some(RdmaError::OutOfRange));
}

/// The default arena is 64 MiB. A transfer that does not fit goes chunked,
/// which took 3.1x the time of RDMA at 1 MiB and 5.0x at 4 MiB on the
/// InfiniBand pair in rdma-performance.md. So the size decides which transfers
/// are fast. Time both paths on InfiniBand before you change it.
#[test]
fn the_default_arena_is_64_mib() {
    assert_eq!(RdmaPoolConfig::default().arena_bytes, 64 << 20);
}

/// One payload can take a whole power-of-two arena, but not always the whole
/// of an arena of another size.
///
/// `offset-allocator` rounds a request up to a size class, and files a free
/// range under the class at or below its size. The classes near 1 MiB are
/// 1 MiB and 1,152 KiB. So an arena of 17 x 64 KiB (1,088 KiB) holds one
/// payload of 1 MiB, but refuses one granule more while 64 KiB is still free.
/// That size is a multiple of 64 KiB and under one huge page, so the arena maps
/// at exactly this size on hosts with 4 KiB or 64 KiB pages.
#[tokio::test]
async fn one_payload_fills_a_power_of_two_arena_but_not_any_other_size() {
    {
        let (_backend, registry) = mock_registry(SMALL_ARENA).await;
        assert!(
            registry.alloc_pinned(SMALL_ARENA as usize).is_ok(),
            "a power-of-two arena refused one payload of its own size"
        );
    }

    let (_backend, registry) = mock_registry(17 * 64 * 1024).await;
    let one_granule_more = (1 << 20) + GRANULE;
    assert!(!registry.could_fit(one_granule_more as u64));
    assert!(matches!(
        registry.alloc_pinned(one_granule_more),
        Err(RdmaError::ArenaFull { .. })
    ));
    assert!(registry.could_fit(1 << 20));
    registry
        .alloc_pinned(1 << 20)
        .expect("1 MiB is a size class");
}

/// The arena does not grow: once full it refuses with `ArenaFull`, and space
/// a dropped buffer gives back is reused with no new registration.
///
/// `offset-allocator` rounds a request up to a size bin, so capacity is not
/// the sum of the requested lengths, and the test fills until refused rather
/// than counting.
#[tokio::test]
async fn a_full_arena_refuses_and_reuses_what_comes_back() {
    let (backend, registry) = mock_registry(SMALL_ARENA).await;

    let mut held = Vec::new();
    let refusal = loop {
        match registry.alloc_pinned(4 * GRANULE) {
            Ok(buf) => held.push(buf),
            Err(e) => break e,
        }
        assert!(held.len() <= 16, "the arena never filled up");
    };
    assert!(!held.is_empty(), "nothing could be allocated at all");
    assert_eq!(
        refusal,
        RdmaError::ArenaFull {
            requested: 4 * GRANULE as u64,
            arena_bytes: SMALL_ARENA,
        }
    );
    assert!(!registry.could_fit(4 * GRANULE as u64));

    held.pop();
    assert!(registry.could_fit(4 * GRANULE as u64));
    assert!(
        registry.alloc_pinned(4 * GRANULE).is_ok(),
        "space a dropped buffer returned was not reusable"
    );
    assert_eq!(backend.maps(), 1, "reuse registered something new");
}

/// A GET answered before its transfer is done keeps its destination
/// reserved until the backend lets the hold go (test 22, the backend half).
///
/// At teardown the UCX worker answers `ShuttingDown` before UCX has finished
/// a GET, and UCX can still write the destination after that answer. The
/// reader hands the hold to the backend with the GET. If anything above the
/// backend dropped it on the answer, the next allocation would get the range
/// while it may still be written.
#[tokio::test]
async fn a_get_answered_before_its_transfer_is_done_keeps_its_destination() {
    let (backend, registry) = mock_registry(SMALL_ARENA).await;
    let buf = registry
        .alloc_pinned(SMALL_ARENA as usize)
        .expect("one buffer fills the arena");
    backend.answer_before_quiet.store(true, Ordering::SeqCst);

    let answer = registry
        .backend()
        .get(
            BackendGet {
                peer: velo_ext::InstanceId::new_v4(),
                remote_addr: 0x1000,
                packed_key: Bytes::from_static(b"mock-packed-key"),
                local_region_id: buf.backend_region_id(),
                local_offset: buf.arena_offset(),
                len: SMALL_ARENA,
                incarnation: MOCK_INCARNATION,
                endpoint: None,
            },
            Arc::new(buf.hold()),
        )
        .await;
    assert_eq!(answer, Err(RdmaError::ShuttingDown));
    drop(buf);
    assert!(
        matches!(
            registry.alloc_pinned(SMALL_ARENA as usize),
            Err(RdmaError::ArenaFull { .. })
        ),
        "the destination went back to the arena while the backend could still write it"
    );

    backend.quiesce();
    assert!(
        registry.alloc_pinned(SMALL_ARENA as usize).is_ok(),
        "the destination never came back after the backend let go"
    );
}

/// Every granule of an arena can be held at once, and an arena of one
/// granule builds.
///
/// `offset-allocator` keeps a node for each free region as well as for each
/// allocation, and refuses once its free list is down to its last node. With
/// one node per granule, two granules were out of reach, and an arena of one
/// granule panicked at build.
#[tokio::test]
async fn every_granule_can_be_held_at_once() {
    for bytes in [GRANULE, 2 * GRANULE, 16 * GRANULE] {
        let (_backend, registry) = mock_registry(bytes as u64).await;
        let granules = registry.arena().expect("arena").len() / GRANULE;
        let held: Vec<_> = (0..granules)
            .map(|i| {
                registry
                    .alloc_pinned(GRANULE)
                    .unwrap_or_else(|e| panic!("granule {i} of {granules}: {e}"))
            })
            .collect();
        assert!(
            matches!(
                registry.alloc_pinned(GRANULE),
                Err(RdmaError::ArenaFull { .. })
            ),
            "an arena of {granules} granules holds {granules} buffers and no more"
        );
        drop(held);
    }
}

/// A transfer's hold keeps the space reserved after its buffer is dropped,
/// so a cancelled GET cannot land in memory the arena handed to somebody
/// else.
#[tokio::test]
async fn a_hold_outliving_its_buffer_keeps_the_space() {
    let (_backend, registry) = mock_registry(SMALL_ARENA).await;
    let arena = registry.arena().expect("arena");

    let buf = registry.alloc_pinned(GRANULE).expect("alloc");
    let hold = buf.hold();
    drop(buf);
    assert_eq!(arena.live(), 1, "the hold must keep the suballocation");
    assert_eq!(registry.in_flight_transfers(), 1);
    drop(hold);
    assert_eq!(arena.live(), 0);
    assert_eq!(registry.in_flight_transfers(), 0);
}

/// Concurrent allocation and release: no range is handed out twice and none
/// is lost.
///
/// Each task writes its own byte across its buffer and reads it back after
/// a yield, so two overlapping buffers show as a mismatch. A count could not
/// see an offset bug in the suballocator.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_alloc_and_free() {
    const TASKS: usize = 16;
    const ROUNDS: usize = 24;

    let (backend, registry) = mock_registry(1024 * GRANULE as u64).await;
    let registry = Arc::new(registry);
    let mut tasks = Vec::new();
    for task in 0..TASKS {
        let registry = Arc::clone(&registry);
        tasks.push(tokio::spawn(async move {
            let tag = (task % 251) as u8;
            for round in 0..ROUNDS {
                let len = GRANULE * (1 + (round % 3));
                let mut buf = registry.alloc_pinned(len).expect("concurrent alloc");
                buf.fill(tag);
                tokio::task::yield_now().await;
                assert!(
                    buf.iter().all(|b| *b == tag),
                    "another allocation wrote into this range: task {task}, round {round}"
                );
            }
        }));
    }
    for task in tasks {
        task.await.expect("task panicked");
    }
    assert_eq!(
        registry.arena().unwrap().live(),
        0,
        "a suballocation leaked"
    );
    assert_eq!(backend.maps(), 1);
}

/// An arena size of zero maps nothing, and each call that must hand out
/// registered memory says why.
#[tokio::test]
async fn a_zero_arena_maps_nothing() {
    let (backend, registry) = mock_registry(0).await;
    assert!(!registry.has_arena());
    assert!(!registry.could_fit(1));
    assert_eq!(backend.maps(), 0);
    assert_eq!(registry.registered_bytes(), 0);
    assert_eq!(
        registry.alloc_pinned(GRANULE).err(),
        Some(RdmaError::NotConfigured)
    );
}

/// An arena larger than the registered-bytes budget is not mapped, and the
/// budget keeps no claim for it.
#[tokio::test]
async fn an_arena_over_the_budget_is_not_mapped() {
    let backend = MockBackend::new();
    let registry = mock_registry_over(&backend, SMALL_ARENA, SMALL_ARENA / 2).await;
    assert!(!registry.has_arena());
    assert_eq!(backend.maps(), 0, "the budget must refuse before the map");
    assert_eq!(registry.registered_bytes(), 0);
}

/// A map the backend refuses leaves no arena, gives the claim back, and
/// unmaps the pages: nothing pinned them.
#[tokio::test]
async fn a_refused_map_leaves_no_arena_and_frees_the_pages() {
    let backend = MockBackend::new();
    backend.refuse_map.store(true, Ordering::SeqCst);
    let registry = mock_registry_over(&backend, SMALL_ARENA, 1 << 30).await;
    assert!(!registry.has_arena());
    assert_eq!(registry.registered_bytes(), 0);
    let keepalive = backend.last_keepalive.lock().clone().expect("map ran");
    assert!(
        keepalive.upgrade().is_none(),
        "the pages of a refused map must be unmapped"
    );
}

/// Model a native READ that does not complete before the close deadline.
/// Returning from shutdown must leave the arena unavailable but charged.
#[tokio::test(start_paused = true)]
async fn a_slow_provider_keeps_the_charge_until_it_confirms_teardown() {
    let (backend, registry) = mock_registry(SMALL_ARENA).await;
    let registry = Arc::new(registry);
    let (finish, stopped) = tokio::sync::oneshot::channel();
    *backend.stopped.lock() = Some(stopped);
    tokio::time::timeout(T, registry.shutdown())
        .await
        .expect("worker completion must not hold shutdown forever");
    assert!(!registry.has_arena());
    assert_eq!(registry.registered_bytes(), SMALL_ARENA);
    assert_eq!(backend.live(), 1);
    backend.teardown();
    finish.send(()).expect("the worker still has a waiter");
    tokio::time::timeout(T, async {
        while registry.registered_bytes() != 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the charge survived deregistration");
}

/// The arena is charged against the budget at build, and the charge comes
/// back only once the backend reports no registration, and only once.
#[tokio::test]
async fn the_arena_charge_comes_back_after_teardown_once() {
    let (backend, registry) = mock_registry(SMALL_ARENA).await;
    assert_eq!(registry.registered_bytes(), SMALL_ARENA);

    registry.note_teardown();
    assert_eq!(
        registry.registered_bytes(),
        SMALL_ARENA,
        "the backend still holds the arena, so the charge must stay"
    );

    backend.teardown();
    registry.note_teardown();
    assert_eq!(registry.registered_bytes(), 0);
    registry.note_teardown();
    assert_eq!(registry.registered_bytes(), 0, "released twice");
}

/// The region gauge counts the arena in when it maps, and out once the
/// backend holds no registration, the rule the budget charge follows. A
/// teardown that could not confirm the deregistration, as after a failed
/// unmap, keeps it counted, and a second teardown takes nothing more out.
///
/// A gauge set from a sample of one instance's backend is wrong: it reads
/// 0 until the first sample, and an instance that closes hides the arenas
/// of every other instance on the same `VeloMetrics`.
#[tokio::test]
async fn the_region_gauge_counts_the_arena_until_the_backend_lets_it_go() {
    let registry = prometheus::Registry::new();
    let metrics = Arc::new(crate::observability::VeloMetrics::register(&registry).unwrap());
    let backend = MockBackend::new();
    let rdma = metered_registry(&backend, metrics).await;
    assert_eq!(live_regions(&registry), 1.0, "the mapped arena is counted");

    rdma.note_teardown();
    assert_eq!(
        live_regions(&registry),
        1.0,
        "the backend still holds the arena"
    );

    backend.teardown();
    rdma.note_teardown();
    assert_eq!(live_regions(&registry), 0.0);
    rdma.note_teardown();
    assert_eq!(live_regions(&registry), 0.0, "taken out twice");
}

/// A registry dropped while its arena is still counted takes it out, as it
/// takes out the arena's bytes. A registry whose teardown already took the
/// arena out takes nothing more at its drop.
#[tokio::test]
async fn a_dropped_registry_takes_its_arena_out_of_the_region_gauge_once() {
    let registry = prometheus::Registry::new();
    let metrics = Arc::new(crate::observability::VeloMetrics::register(&registry).unwrap());
    let holding = MockBackend::new();
    let released = MockBackend::new();
    let first = metered_registry(&holding, Arc::clone(&metrics)).await;
    let second = metered_registry(&released, metrics).await;
    assert_eq!(live_regions(&registry), 2.0);

    first.note_teardown();
    drop(first);
    assert_eq!(
        live_regions(&registry),
        1.0,
        "the drop takes out what the teardown could not"
    );

    released.teardown();
    second.note_teardown();
    assert_eq!(live_regions(&registry), 0.0);
    drop(second);
    assert_eq!(live_regions(&registry), 0.0, "taken out again at the drop");
}

/// The pages outlive the registry until the backend lets its keepalive go,
/// and then until the last buffer cut from them drops.
///
/// The backend's keepalive is what keeps memory registered with a NIC
/// mapped. The buffer's reference is what keeps a local reader's bytes valid
/// after shutdown.
#[tokio::test]
async fn the_pages_live_until_the_backend_and_the_last_buffer_let_go() {
    let (backend, registry) = mock_registry(SMALL_ARENA).await;
    let probe = pages(&registry);
    let mut buf = registry.alloc_pinned(GRANULE).expect("alloc");
    buf.fill(0x5A);

    drop(registry);
    assert!(
        probe.upgrade().is_some(),
        "the backend still holds the arena"
    );
    backend.teardown();
    assert!(
        probe.upgrade().is_some(),
        "the buffer still holds the arena"
    );
    assert!(buf.iter().all(|b| *b == 0x5A), "the buffer's bytes changed");
    drop(buf);
    assert!(probe.upgrade().is_none(), "the pages were never unmapped");
}

// ---------------------------------------------------------------------------
// The budget
// ---------------------------------------------------------------------------

/// `Budget::charge` adds unconditionally and reports whether it stayed within
/// the ceiling.
///
/// It is the one place the budget may exceed its limit: the pages are pinned
/// by the time it runs, so refusing would mean unmapping a live registration
/// over a rounding delta.
#[test]
fn budget_charge_reports_whether_it_stayed_within_the_ceiling() {
    let budget = Arc::new(Budget::new(1000, None));

    assert!(budget.charge(400), "400 of 1000 is within the ceiling");
    assert_eq!(budget.registered(), 400);
    assert!(
        budget.charge(600),
        "exactly at the ceiling is still within it"
    );
    assert_eq!(budget.registered(), 1000);
    assert!(
        !budget.charge(1),
        "past the ceiling must report the overshoot"
    );
    assert_eq!(budget.registered(), 1001);

    // Saturating, so an over-release cannot wrap into a permanent refusal.
    budget.release(u64::MAX);
    assert_eq!(budget.registered(), 0);
}

/// A backend that pinned more than this side estimated tops the claim up,
/// and the full claim comes back after teardown.
#[tokio::test]
async fn a_backend_that_pins_more_than_estimated_tops_up_the_claim() {
    let backend = MockBackend::new();
    backend
        .extra_effective
        .store(2 * GRANULE as u64, Ordering::SeqCst);
    let registry = mock_registry_over(&backend, SMALL_ARENA, 1 << 30).await;
    assert_eq!(
        registry.registered_bytes(),
        SMALL_ARENA + 2 * GRANULE as u64,
        "the claim must match what the backend says it pinned"
    );
    backend.teardown();
    registry.note_teardown();
    assert_eq!(
        registry.registered_bytes(),
        0,
        "the top-up was not released, and the budget is skewed for good"
    );
}

// ---------------------------------------------------------------------------
// Over UCX
// ---------------------------------------------------------------------------

/// A UCX transport over tcp. Software RMA lets a GET run over tcp.
#[cfg(feature = "ucx")]
fn ucx_transport() -> Arc<crate::transports::ucx::UcxTransport> {
    Arc::new(
        crate::transports::ucx::UcxTransportBuilder::new()
            .tls("tcp")
            .allow_software_rma(true)
            .build()
            .expect("build ucx transport"),
    )
}

/// A velo instance whose only transport is `transport`, with a small arena.
#[cfg(feature = "ucx")]
async fn ucx_velo(transport: &Arc<crate::transports::ucx::UcxTransport>) -> crate::Velo {
    ucx_velo_with(transport, None).await
}

#[cfg(feature = "ucx")]
async fn ucx_velo_with(
    transport: &Arc<crate::transports::ucx::UcxTransport>,
    metrics: Option<Arc<crate::observability::VeloMetrics>>,
) -> crate::Velo {
    ucx_velo_sized(transport, metrics, SMALL_ARENA).await
}

/// With bounce buffers off, so the mapping is the arena alone: these tests
/// count its bytes and its pages.
#[cfg(feature = "ucx")]
async fn ucx_velo_sized(
    transport: &Arc<crate::transports::ucx::UcxTransport>,
    metrics: Option<Arc<crate::observability::VeloMetrics>>,
    arena_bytes: u64,
) -> crate::Velo {
    let mut builder = crate::Velo::builder()
        .add_ucx_transport(Arc::clone(transport))
        .rdma_arena_bytes(arena_bytes)
        .rdma_bounce_buffers(0);
    if let Some(metrics) = metrics {
        builder = builder.metrics(metrics);
    }
    builder.build().await.expect("build velo")
}

/// GETs that completed over RDMA, from `velo_rendezvous_rdma_path_total`.
fn rdma_gets(registry: &prometheus::Registry) -> f64 {
    registry
        .gather()
        .iter()
        .filter(|family| family.name() == "velo_rendezvous_rdma_path_total")
        .flat_map(|family| family.get_metric())
        .filter(|metric| {
            metric
                .get_label()
                .iter()
                .any(|pair| pair.name() == "reason" && pair.value() == "ok")
        })
        .map(|metric| metric.get_counter().value())
        .sum()
}

/// `velo_rdma_arena_huge_page_bytes`.
fn huge_page_bytes(registry: &prometheus::Registry) -> f64 {
    registry
        .gather()
        .iter()
        .filter(|family| family.name() == "velo_rdma_arena_huge_page_bytes")
        .flat_map(|family| family.get_metric())
        .map(|metric| metric.get_gauge().value())
        .sum()
}

/// `velo_rdma_arena_bytes`, summed over its tiers.
fn arena_bytes(registry: &prometheus::Registry) -> f64 {
    registry
        .gather()
        .iter()
        .filter(|family| family.name() == "velo_rdma_arena_bytes")
        .flat_map(|family| family.get_metric())
        .map(|metric| metric.get_gauge().value())
        .sum()
}

/// The arena gauge reads zero once shutdown closes the arena.
///
/// The gauge was set at build and never cleared. A scrape after shutdown,
/// or from a later instance on the same `VeloMetrics`, reported an arena
/// that no longer existed.
#[cfg(feature = "ucx")]
#[tokio::test(flavor = "multi_thread")]
async fn the_arena_gauge_reads_zero_after_shutdown() {
    let registry = prometheus::Registry::new();
    let metrics =
        Arc::new(crate::observability::VeloMetrics::register(&registry).expect("register metrics"));
    let transport = ucx_transport();
    let velo = ucx_velo_with(&transport, Some(metrics)).await;
    assert_eq!(arena_bytes(&registry), SMALL_ARENA as f64);

    velo.shutdown(ShutdownPolicy::Timeout(T)).await;
    assert_eq!(
        arena_bytes(&registry),
        0.0,
        "a closed arena still reads as mapped"
    );
}

/// Instances that share one `VeloMetrics` sum their arenas in its gauges,
/// and closing one takes out only its own. Closing set the gauges to zero,
/// so a scrape missed the arena of every instance still running. The two
/// arenas differ in size, so a close that set the gauges to the other
/// instance's values would fail too. The region gauge counts each arena
/// as one region: 2, then 1, then 0.
///
/// An arena below one huge page gets none, so the huge-page gauge moves
/// only when the arenas are one and two huge pages. Where THP is off, or
/// its huge page is above 2 MiB, the arenas stay small and that gauge
/// reads zero throughout. `the_arena_gauges_add_and_remove_each_arena`
/// checks its sums on every host.
#[cfg(feature = "ucx")]
#[tokio::test(flavor = "multi_thread")]
async fn closing_an_instance_keeps_the_live_arena_gauges() {
    let unit = super::memory::huge_page_size()
        .filter(|h| *h <= 2 << 20)
        .map_or(SMALL_ARENA, |h| h as u64);
    let registry = prometheus::Registry::new();
    let metrics = Arc::new(crate::observability::VeloMetrics::register(&registry).unwrap());
    let first = ucx_velo_sized(&ucx_transport(), Some(metrics.clone()), unit).await;
    let huge_first = huge_page_bytes(&registry);
    let second = ucx_velo_sized(&ucx_transport(), Some(metrics), 2 * unit).await;
    let huge_both = huge_page_bytes(&registry);
    assert_eq!(arena_bytes(&registry), 3.0 * unit as f64);
    assert_eq!(live_regions(&registry), 2.0);

    first.shutdown(ShutdownPolicy::Timeout(T)).await;
    let charged = second.rdma_registered_bytes();
    let (bytes, huge, regions) = (
        arena_bytes(&registry),
        huge_page_bytes(&registry),
        live_regions(&registry),
    );
    second.shutdown(ShutdownPolicy::Timeout(T)).await;
    assert_eq!(charged, 2 * unit);
    assert_eq!(bytes, 2.0 * unit as f64);
    assert_eq!(huge, huge_both - huge_first);
    assert_eq!(regions, 1.0, "the close hid the other instance's arena");
    assert_eq!(
        (
            arena_bytes(&registry),
            huge_page_bytes(&registry),
            live_regions(&registry)
        ),
        (0.0, 0.0, 0.0)
    );
}

/// Each arena adds its bytes to the gauges and takes out the same bytes,
/// on both gauges and across both tiers. The huge-page counts here are
/// fixed, so this checks the sums on a host that gives a test arena no
/// huge pages, where the instance tests cannot see that gauge move.
#[test]
fn the_arena_gauges_add_and_remove_each_arena() {
    use super::memory::PageTier;
    const MIB: u64 = 1 << 20;
    let registry = prometheus::Registry::new();
    let metrics = crate::observability::VeloMetrics::register(&registry).unwrap();
    let gauges = || (arena_bytes(&registry), huge_page_bytes(&registry));

    metrics.add_rdma_arena(PageTier::Thp, 4 * MIB, 4 * MIB);
    metrics.add_rdma_arena(PageTier::Thp, 8 * MIB, 6 * MIB);
    metrics.add_rdma_arena(PageTier::Base, MIB, 0);
    assert_eq!(gauges(), ((13 * MIB) as f64, (10 * MIB) as f64));

    metrics.remove_rdma_arena(PageTier::Thp, 4 * MIB, 4 * MIB);
    assert_eq!(gauges(), ((9 * MIB) as f64, (6 * MIB) as f64));

    metrics.remove_rdma_arena(PageTier::Base, MIB, 0);
    assert_eq!(gauges(), ((8 * MIB) as f64, (6 * MIB) as f64));

    metrics.remove_rdma_arena(PageTier::Thp, 8 * MIB, 6 * MIB);
    assert_eq!(gauges(), (0.0, 0.0));
}

/// A probe on `velo`'s arena pages.
fn velo_pages(velo: &crate::Velo) -> Weak<ArenaMemory> {
    pages(velo.rdma().expect("registry"))
}

/// The arena is one UCX registration, made at build, and allocations from it
/// register nothing more. Checked against the progress thread's own count.
#[cfg(feature = "ucx")]
#[tokio::test(flavor = "multi_thread")]
async fn the_ucx_arena_is_one_registration() {
    use velo_ext::InstanceId;

    let transport = ucx_transport();
    let (adapter, _streams) = crate::transports::make_channels();
    tokio::time::timeout(
        T,
        transport.start(
            InstanceId::new_v4(),
            adapter,
            tokio::runtime::Handle::current(),
        ),
    )
    .await
    .expect("ucx startup must not hang")
    .expect("start ucx transport");
    let registry = RdmaRegistry::new(
        UcxBackend::new(transport.rdma_endpoint()),
        &RdmaConfig {
            pool: RdmaPoolConfig {
                arena_bytes: SMALL_ARENA,
                ..RdmaPoolConfig::default()
            },
            ..RdmaConfig::default()
        }
        .pool,
        BounceConfig::OFF,
        None,
    )
    .await;
    assert_eq!(registry.backend_key(), "ucx");
    assert_eq!(transport.live_regions(), 1);

    let bufs: Vec<_> = (0..8)
        .map(|_| registry.alloc_pinned(GRANULE).expect("alloc"))
        .collect();
    assert_eq!(transport.live_regions(), 1);
    drop(bufs);

    transport.shutdown();
    assert_eq!(transport.live_regions(), 0);
    assert_eq!(registry.backend().live_registrations(), Some(0));
}

/// Test 7. Teardown destroys the UCX worker before it deregisters the arena,
/// and a buffer held across shutdown stays readable. Its drop is what unmaps
/// the pages, while the shut-down instance still lives, and that instance
/// hands out no new buffer.
///
/// A peer's NIC issues a GET, so no count on the owner can see it end. Only
/// after `ucp_worker_destroy` can no GET be served, so the arena must stay
/// registered until then. The seam records the order. The pages must also
/// outlive the registration, because a local reader may still hold a buffer.
/// The registry kept its own reference to the arena after teardown, so the
/// pages stayed mapped until the instance dropped, and a new writer could
/// be cut from deregistered pages. The test once dropped the instance first,
/// which hid that reference.
#[cfg(feature = "ucx")]
#[tokio::test(flavor = "multi_thread")]
async fn a_buffer_held_across_shutdown_stays_readable_and_its_drop_unmaps_the_arena() {
    const LEN: usize = 16 * GRANULE;
    let transport = ucx_transport();
    let velo = ucx_velo(&transport).await;
    let probe = velo_pages(&velo);
    assert_eq!(transport.live_regions(), 1);
    assert_eq!(velo.rdma_registered_bytes(), SMALL_ARENA);

    let mut buf = velo.rdma().unwrap().alloc_pinned(LEN).expect("alloc");
    for (i, b) in buf.iter_mut().enumerate() {
        *b = (i % 251) as u8;
    }

    velo.shutdown(ShutdownPolicy::Timeout(T)).await;

    assert_eq!(transport.teardown_log(), TEARDOWN_ORDER);
    assert_eq!(transport.live_regions(), 0);
    assert_eq!(
        velo.rdma_registered_bytes(),
        0,
        "teardown deregistered the arena, so its charge must come back"
    );
    assert!(
        buf.iter().enumerate().all(|(i, b)| *b == (i % 251) as u8),
        "a buffer held across shutdown lost its bytes"
    );
    assert!(
        matches!(
            velo.alloc_pinned_writer(GRANULE).await,
            Err(RdmaError::NotConfigured)
        ),
        "a shut-down instance hands out no new buffer"
    );
    assert!(
        probe.upgrade().is_some(),
        "the buffer still holds the pages"
    );
    drop(buf);
    assert!(
        wait_until(T, || probe.upgrade().is_none()).await,
        "the last buffer dropped, but the pages stayed mapped while the instance lived"
    );
    drop(velo);
    drop(transport);
}

/// Test 8. An instance dropped without `shutdown` frees its arena, every
/// time.
///
/// Dropping the messenger starts transport teardown, and dropping the UCX
/// transport stops its progress thread. Either one destroys the worker,
/// deregisters the arena and lets the worker's keepalive go. A reference
/// cycle from the arena, the registry or a task back to the instance would
/// keep the pages, 64 MiB per instance by default, mapped for the life of
/// the process. The test fails when both stops are removed, and when the
/// registry leaks one reference to the arena.
#[cfg(feature = "ucx")]
#[tokio::test(flavor = "multi_thread")]
async fn an_instance_dropped_without_shutdown_frees_its_arena() {
    for round in 0..4 {
        let transport = ucx_transport();
        let velo = ucx_velo(&transport).await;
        let probe = velo_pages(&velo);
        drop(velo);
        drop(transport);
        assert!(
            wait_until(T, || probe.upgrade().is_none()).await,
            "round {round}: the arena outlived its dropped instance"
        );
    }
}

/// An owner whose arena served a GET and a reader whose arena took it,
/// both dropped without `shutdown`, free both arenas.
#[cfg_attr(
    not(feature = "ucx"),
    ignore = "needs libnixl_capi.so and the UCX plugin"
)]
#[tokio::test(flavor = "multi_thread")]
async fn instances_dropped_without_shutdown_after_a_get_free_their_arenas() {
    const LEN: usize = 32 * GRANULE;
    let registry = prometheus::Registry::new();
    let metrics = crate::observability::VeloMetrics::register(&registry).expect("metrics");
    #[cfg(feature = "ucx")]
    let (owner, reader) = (
        ucx_velo(&ucx_transport()).await,
        ucx_velo_with(&ucx_transport(), Some(Arc::new(metrics))).await,
    );
    #[cfg(not(feature = "ucx"))]
    let (owner, reader) = {
        let node = || {
            let tcp = crate::transports::tcp::TcpTransportBuilder::new()
                .from_listener(std::net::TcpListener::bind("127.0.0.1:0").unwrap())
                .unwrap()
                .build()
                .unwrap();
            crate::Velo::builder()
                .add_transport(Arc::new(tcp))
                .nixl_rdma()
                .rdma_arena_bytes(SMALL_ARENA)
                .rdma_bounce_buffers(0)
        };
        (
            node().build().await.unwrap(),
            node().metrics(Arc::new(metrics)).build().await.unwrap(),
        )
    };
    reader.register_peer(owner.peer_info()).unwrap();
    owner.register_peer(reader.peer_info()).unwrap();
    reader
        .wait_for_handler(owner.instance_id(), "_rv_attach")
        .await
        .unwrap();

    let anchor = owner.data_anchor(bytes::Bytes::from(vec![7u8; LEN]));
    let buf = reader.get(anchor.handle()).pinned().await.expect("pinned");
    assert!(buf.iter().all(|b| *b == 7));
    assert_eq!(
        rdma_gets(&registry),
        1.0,
        "the read did not go over RDMA, so this test checks nothing"
    );
    drop(buf);
    drop(anchor);

    let probes = [velo_pages(&owner), velo_pages(&reader)];
    drop(owner);
    drop(reader);
    for (who, probe) in ["owner", "reader"].iter().zip(&probes) {
        assert!(
            wait_until(T, || probe.upgrade().is_none()).await,
            "the {who}'s arena outlived its dropped instance"
        );
    }
}

/// Concurrent shutdowns through clones are serialised: every caller returns,
/// the arena is deregistered, and its charge comes back once.
#[cfg(feature = "ucx")]
#[tokio::test(flavor = "multi_thread")]
async fn concurrent_shutdowns_are_serialised() {
    const CALLERS: usize = 8;

    let transport = ucx_transport();
    let velo = ucx_velo(&transport).await;
    assert_eq!(transport.live_regions(), 1);

    let mut callers = Vec::new();
    for _ in 0..CALLERS {
        let velo = crate::Velo::clone(&velo);
        callers.push(tokio::spawn(async move {
            velo.shutdown(ShutdownPolicy::Timeout(T)).await
        }));
    }
    for caller in callers {
        tokio::time::timeout(T, caller)
            .await
            .expect("every shutdown caller must return; a serialised one must not deadlock")
            .expect("task panicked");
    }
    assert_eq!(transport.teardown_log(), TEARDOWN_ORDER);
    assert_eq!(transport.live_regions(), 0);
    assert_eq!(transport.live_rkeys(), 0);
    assert_eq!(velo.rdma_registered_bytes(), 0);
}

/// Without a UCX transport there is no arena, and the calls that must hand
/// out registered memory say so.
#[cfg(feature = "ucx")]
#[tokio::test]
async fn velo_without_a_ucx_transport_has_no_arena() {
    let velo = crate::Velo::builder()
        .add_transport(Arc::new(
            crate::transports::tcp::TcpTransportBuilder::new()
                .from_listener(std::net::TcpListener::bind("127.0.0.1:0").unwrap())
                .unwrap()
                .build()
                .unwrap(),
        ))
        .build()
        .await
        .expect("build velo");
    assert!(velo.rdma().is_none());
    assert_eq!(
        velo.alloc_pinned_writer(GRANULE).await.err(),
        Some(RdmaError::NotConfigured)
    );
    assert_eq!(velo.rdma_registered_bytes(), 0);
    velo.shutdown(ShutdownPolicy::Timeout(T)).await;
}

/// Test 11: no anchor is cut from a reserve buffer. The anchors get at
/// least the bytes asked for, an arena filled with them until it refuses
/// leaves every reserve buffer free, and a reserve buffer that comes back is
/// taken again, at the same offset.
#[tokio::test]
async fn no_anchor_is_cut_from_a_reserve_buffer() {
    let buffer = 16 * GRANULE;
    let (_backend, registry) = mock_registry_bouncing(SMALL_ARENA, bouncing(buffer, 2, 0)).await;
    let arena = registry.arena().expect("arena");
    assert!(arena.anchor_bytes() as u64 >= SMALL_ARENA);

    let mut anchors = Vec::new();
    while let Ok(buf) = registry.alloc_pinned(GRANULE) {
        anchors.push(buf);
        assert!(
            anchors.len() <= arena.len() / GRANULE,
            "the arena never filled up"
        );
    }
    assert_eq!(anchors.len() * GRANULE, arena.anchor_bytes());
    assert_eq!(registry.free_reserve(), 2);

    let a = registry.alloc_bounce(buffer).expect("a reserve buffer");
    let b = registry
        .alloc_bounce(buffer)
        .expect("the other reserve buffer");
    for buf in [&a, &b] {
        let (start, end) = (buf.arena_offset(), buf.arena_offset() + buffer as u64);
        assert!(
            end <= arena.len() as u64,
            "a reserve buffer ends past the mapping"
        );
        assert!(
            anchors.iter().all(
                |anchor| anchor.arena_offset() + anchor.len() as u64 <= start
                    || anchor.arena_offset() >= end
            ),
            "an anchor overlaps a reserve buffer"
        );
    }
    assert!(a.arena_offset().abs_diff(b.arena_offset()) >= buffer as u64);
    assert!(
        registry.alloc_bounce(buffer).is_none(),
        "the reserve is held and temporary buffers are off"
    );
    let offset = a.arena_offset();
    drop(a);
    let again = registry
        .alloc_bounce(buffer)
        .expect("the reserve buffer came back");
    assert_eq!(again.arena_offset(), offset);
}

/// While every reserve buffer is held, a bounce buffer is a temporary one,
/// cut from the arena's free space. It goes back to the suballocator, not to
/// the reserve, so an anchor can take its bytes again. A buffer larger than
/// a reserve buffer is always temporary.
#[tokio::test]
async fn a_temporary_buffer_is_cut_while_the_reserve_is_held() {
    let buffer = 16 * GRANULE;
    let (_backend, registry) =
        mock_registry_bouncing(SMALL_ARENA, bouncing(buffer, 1, SMALL_ARENA as usize)).await;
    let reserved = registry.alloc_bounce(buffer).expect("the reserve buffer");
    assert_eq!(registry.temporary_bytes(), 0);
    let temporary = registry.alloc_bounce(buffer).expect("a temporary buffer");
    assert_eq!(registry.temporary_bytes(), buffer);
    assert!(
        registry.alloc_pinned(SMALL_ARENA as usize).is_err(),
        "the temporary buffer took no bytes from the arena"
    );
    drop(temporary);
    assert_eq!(registry.temporary_bytes(), 0);
    assert_eq!(
        registry.free_reserve(),
        0,
        "a temporary buffer went to the reserve"
    );
    let whole = registry
        .alloc_pinned(SMALL_ARENA as usize)
        .expect("the temporary buffer's bytes came back to the arena");
    drop((whole, reserved));

    let large = registry
        .alloc_bounce(2 * buffer)
        .expect("a temporary buffer");
    assert_eq!(
        registry.temporary_bytes(),
        2 * buffer,
        "a buffer larger than a reserve buffer took one"
    );
    assert_eq!(registry.free_reserve(), 1);
    drop(large);
}

/// Temporary buffers stop at their limit while the arena still has room,
/// and a released one makes room for the next. A limit of zero keeps bounce
/// buffers to the reserve.
#[tokio::test]
async fn temporary_buffers_stop_at_their_limit() {
    let buffer = 4 * GRANULE;
    let (_backend, registry) =
        mock_registry_bouncing(SMALL_ARENA, bouncing(buffer, 0, 2 * buffer)).await;
    let a = registry.alloc_bounce(buffer).expect("a temporary buffer");
    let b = registry
        .alloc_bounce(buffer)
        .expect("a second temporary buffer");
    assert!(
        registry.alloc_bounce(buffer).is_none(),
        "a third passed the limit"
    );
    assert!(registry.could_fit(buffer as u64), "the arena had room");
    drop(a);
    let c = registry
        .alloc_bounce(buffer)
        .expect("the limit had room again");
    assert_eq!(registry.temporary_bytes(), 2 * buffer);
    drop((b, c));
    assert_eq!(registry.temporary_bytes(), 0);

    let (_backend, reserve_only) =
        mock_registry_bouncing(SMALL_ARENA, bouncing(buffer, 1, 0)).await;
    let held = reserve_only
        .alloc_bounce(buffer)
        .expect("the reserve buffer");
    assert!(
        reserve_only.alloc_bounce(buffer).is_none(),
        "a limit of zero cut a temporary buffer"
    );
    drop(held);
}

/// Test 11: an arena of zero maps nothing, so it keeps no reserve, and
/// bounce buffers are off.
#[tokio::test]
async fn a_zero_arena_keeps_no_reserve() {
    let (backend, registry) = mock_registry_bouncing(0, bouncing(16 * GRANULE, 2, 1 << 20)).await;
    assert_eq!(backend.maps(), 0);
    assert_eq!(registry.registered_bytes(), 0);
    assert!(!registry.bounce().enabled());
    assert!(registry.alloc_bounce(GRANULE).is_none());
}

/// The reserve is part of the arena's one mapping and one registration. The
/// budget is charged for the whole mapping, and the arena's region covers
/// it, so one base and one key reach every reserve buffer.
#[tokio::test]
async fn the_reserve_shares_the_arena_registration_and_charge() {
    let buffer = 16 * GRANULE;
    let (backend, registry) = mock_registry_bouncing(SMALL_ARENA, bouncing(buffer, 2, 0)).await;
    assert_eq!(backend.maps(), 1, "the reserve was registered apart");
    let arena = registry.arena().expect("arena");
    assert!(arena.len() as u64 >= SMALL_ARENA + 2 * buffer as u64);
    assert_eq!(registry.registered_bytes(), arena.len() as u64);
    let buf = registry.alloc_bounce(buffer).expect("a reserve buffer");
    assert_eq!(buf.arena_region().len, arena.len() as u64);
}

/// A budget that holds the arena but not its reserve still maps the arena.
/// A budget sized to the arena was enough before the reserve existed, and
/// without the arena every read that does not fit goes by chunks. The
/// reserve is left out, and bounce buffers come from the arena's free room
/// under the temporary limit.
#[tokio::test]
async fn a_budget_short_of_the_reserve_maps_the_arena_alone() {
    let buffer = 16 * GRANULE;
    let (backend, registry) =
        mock_registry_bouncing_within(SMALL_ARENA, SMALL_ARENA, bouncing(buffer, 2, buffer)).await;
    assert_eq!(backend.maps(), 1, "the arena was not mapped");
    assert_eq!(registry.registered_bytes(), SMALL_ARENA);
    assert_eq!(registry.free_reserve(), 0);
    assert_eq!(registry.bounce().reserve().buffers, 0);
    assert!(registry.bounce().enabled());
    let temporary = registry.alloc_bounce(buffer).expect("a temporary buffer");
    assert_eq!(registry.temporary_bytes(), buffer);
    assert!(
        registry.alloc_bounce(buffer).is_none(),
        "the temporary limit holds one buffer"
    );
    drop(temporary);
    assert_eq!(registry.temporary_bytes(), 0);
}

/// Bounce buffers off keep no reserve and cut no temporary buffer: the
/// mapping is the arena alone.
#[tokio::test]
async fn bounce_buffers_off_keep_no_reserve() {
    let off = BounceSettings {
        buffers: Some(0),
        ..bouncing(16 * GRANULE, 2, 1 << 20)
    };
    let (_backend, registry) = mock_registry_bouncing(SMALL_ARENA, off).await;
    assert_eq!(registry.registered_bytes(), SMALL_ARENA);
    assert_eq!(registry.free_reserve(), 0);
    assert!(!registry.bounce().enabled());
    assert!(registry.alloc_bounce(GRANULE).is_none());
}

/// The bounce defaults are two buffers of 4 MiB, a reserve of both, and
/// temporary buffers up to a quarter of the arena. A reserve rounds down to
/// whole buffers, and bounce buffers off keep none of either.
#[test]
fn the_bounce_settings_take_their_defaults_and_round_the_reserve() {
    let defaults = BounceConfig::from_settings(BounceSettings::default()).expect("defaults");
    assert_eq!(defaults, BounceConfig::default());
    assert_eq!(
        (
            defaults.buffer_bytes,
            defaults.buffers,
            defaults.reserve_bytes
        ),
        (4 << 20, 2, 8 << 20)
    );
    assert_eq!(defaults.reserve().buffers, 2);
    assert_eq!(defaults.temporary_limit(64 << 20), 16 << 20);

    let partial = BounceConfig::from_settings(BounceSettings {
        buffer_bytes: Some(1 << 20),
        buffers: Some(3),
        reserve_bytes: Some(5 << 19),
        temporary_bytes: Some(0),
    })
    .unwrap();
    assert_eq!(
        partial.reserve().buffers,
        2,
        "2.5 buffers of reserve keep 2"
    );
    assert_eq!(partial.temporary_limit(64 << 20), 0);

    let off = BounceConfig::from_settings(BounceSettings {
        buffers: Some(0),
        reserve_bytes: Some(8 << 20),
        temporary_bytes: Some(8 << 20),
        ..BounceSettings::default()
    })
    .unwrap();
    assert!(!off.enabled());
    assert_eq!(off.reserve().buffers, 0);
    assert_eq!(off.temporary_limit(64 << 20), 0);
}

/// A buffer size that is not a power of two, one below a granule, more than
/// three buffers, and a default reserve past `u64` are refused.
#[test]
fn bounce_settings_out_of_range_are_refused() {
    let with = |buffer_bytes: Option<u64>, buffers: Option<usize>| {
        BounceConfig::from_settings(BounceSettings {
            buffer_bytes,
            buffers,
            ..BounceSettings::default()
        })
    };
    assert!(with(Some(3 << 20), None).is_err());
    assert!(with(Some(2048), None).is_err());
    assert!(with(None, Some(4)).is_err());
    assert!(with(Some(1 << 63), Some(3)).is_err());
}

/// `build` refuses a bounce setting out of range before any transport
/// starts.
#[cfg(feature = "ucx")]
#[tokio::test(flavor = "multi_thread")]
async fn build_refuses_bounce_settings_out_of_range() {
    let refused = crate::Velo::builder()
        .add_ucx_transport(ucx_transport())
        .rdma_bounce_buffers(4)
        .build()
        .await;
    let error = refused.err().expect("four bounce buffers were accepted");
    assert!(
        error.to_string().contains("rdma_bounce_buffers(4)"),
        "{error:#}"
    );
}

/// By default an instance maps a reserve of two 4 MiB bounce buffers with
/// its arena, the anchors keep the bytes asked for, and the arena gauge
/// counts the whole mapping.
#[cfg(feature = "ucx")]
#[tokio::test(flavor = "multi_thread")]
async fn a_default_instance_maps_a_reserve_of_two_buffers() {
    let registry = prometheus::Registry::new();
    let metrics =
        Arc::new(crate::observability::VeloMetrics::register(&registry).expect("register metrics"));
    let velo = crate::Velo::builder()
        .add_ucx_transport(ucx_transport())
        .rdma_arena_bytes(SMALL_ARENA)
        .metrics(metrics)
        .build()
        .await
        .expect("build velo");
    let rdma = velo.inner.rdma.as_ref().expect("an RDMA registry");
    assert_eq!(rdma.bounce(), BounceConfig::default());
    assert_eq!(rdma.free_reserve(), 2);
    let arena = rdma.arena().expect("arena");
    assert!(arena.anchor_bytes() as u64 >= SMALL_ARENA);
    assert!(arena.len() as u64 >= SMALL_ARENA + (8 << 20));
    assert_eq!(arena_bytes(&registry), arena.len() as f64);
    velo.shutdown(ShutdownPolicy::Timeout(T)).await;
}
