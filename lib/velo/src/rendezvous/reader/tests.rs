// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! The reader and the hold handlers over real transports, with an owner and
//! a reader instance. The owner stages anchors straight into its store: the
//! public API that stages and reads them comes with the swap.

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use serde::Serialize;
use serde::de::DeserializeOwned;

use super::*;
use crate::rendezvous::handle::new_anchor_id;
use crate::rendezvous::handlers::holds::{CHUNK, REF_ADD, REF_DROP, REF_RENEW, RENEW};
use crate::rendezvous::protocol::{
    RdmaOffer, RefGrant, RefRenewal, RenewAnswer, RenewEntry, RvChunkRequest, RvRefAddRequest,
    RvRefDropRequest, RvRefRenewRequest, RvRenewRequest,
};
use crate::rendezvous::store::{DEFAULT_CHUNK_SIZE, DataStore, SlotBody};

/// Generous ceiling for anything that should resolve promptly.
const T: Duration = Duration::from_secs(10);

/// Bytes that differ from one offset to the next, so a chunk written at the
/// wrong place does not match.
fn pattern(len: usize) -> Bytes {
    Bytes::from((0..len).map(|i| (i % 251) as u8).collect::<Vec<u8>>())
}

/// Poll `cond` until it holds or `budget` runs out. The last check starts
/// at or after the deadline, so a thread that runs late cannot leave
/// without one: a test that waits for an event that must not happen
/// relies on that.
async fn wait_until(budget: Duration, mut cond: impl FnMut() -> bool) -> bool {
    let deadline = tokio::time::Instant::now() + budget;
    loop {
        let now = tokio::time::Instant::now();
        if cond() {
            return true;
        }
        if now >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

async fn tcp_node() -> crate::Velo {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    crate::Velo::builder()
        .add_transport(Arc::new(
            crate::transports::tcp::TcpTransportBuilder::new()
                .from_listener(listener)
                .unwrap()
                .build()
                .unwrap(),
        ))
        .build()
        .await
        .unwrap()
}

/// An owner and a reader that know each other.
struct Pair {
    owner: crate::Velo,
    reader: crate::Velo,
}

impl Pair {
    fn connect(owner: crate::Velo, reader: crate::Velo) -> Self {
        reader.register_peer(owner.peer_info()).unwrap();
        owner.register_peer(reader.peer_info()).unwrap();
        Self { owner, reader }
    }

    /// The owner's store.
    fn store(&self) -> &Arc<DataStore> {
        self.owner.inner.rendezvous_manager.data_store()
    }

    /// Stage `data` on the owner's heap, as an anchor the owner holds.
    fn stage(&self, data: Bytes) -> DataHandle {
        self.store().insert_anchor(SlotBody::InMemory(data))
    }

    async fn spec(&self, handle: DataHandle) -> ReadSpec {
        let route = self
            .reader
            .inner
            .rendezvous_manager
            .transfer_route(handle.owner().worker_id(), None)
            .await
            .expect("a route to the owner");
        ReadSpec {
            handle,
            drop_ref: None,
            route,
            timeout: Some(T),
            max_len: u64::MAX,
        }
    }

    async fn read_spec(
        &self,
        spec: ReadSpec,
        dest: Destination,
    ) -> Result<ReadOutput, ReadFailure> {
        read(&self.reader.inner.rendezvous_manager, spec, dest).await
    }

    async fn read(&self, handle: DataHandle, dest: Destination) -> Result<ReadOutput, ReadFailure> {
        let spec = self.spec(handle).await;
        self.read_spec(spec, dest).await
    }

    /// One typed call from the reader to the owner.
    async fn call<R>(&self, handler: &str, payload: &impl Serialize) -> anyhow::Result<R>
    where
        R: DeserializeOwned + Send + 'static,
    {
        TypedUnaryBuilder::<R>::new_unchecked(Arc::clone(self.reader.messenger().client()), handler)
            .payload(payload)?
            .worker(self.owner.instance_id().worker_id())
            .timeout(T)
            .send()
            .await
    }

    async fn attach(&self, handle: DataHandle, rdma: Option<RdmaOffer>) -> AttachGrant {
        let request = RvAttachRequest {
            handle,
            rdma,
            cached_arena: None,
        };
        self.call::<Answer<AttachGrant>>(ATTACH, &request)
            .await
            .expect("the attach call")
            .expect("an attach")
    }

    async fn done(&self, handle: DataHandle, grant: &AttachGrant, outcome: ReadOutcome) -> Verdict {
        let request = RvDoneRequest {
            handle,
            attach_id: grant.attach_id,
            outcome,
            drop_ref: None,
            source_quiet: true,
        };
        self.call::<Answer<Verdict>>(DONE, &request)
            .await
            .expect("the done call")
            .expect("a verdict")
    }

    async fn pull(
        &self,
        handle: DataHandle,
        attach_id: HoldId,
        chunk_index: u32,
    ) -> anyhow::Result<Bytes> {
        let request = RvChunkRequest {
            handle,
            attach_id,
            chunk_index,
        };
        crate::UnaryBuilder::new_unchecked(Arc::clone(self.reader.messenger().client()), CHUNK)
            .raw_payload(Bytes::from(serde_json::to_vec(&request)?))
            .worker(self.owner.instance_id().worker_id())
            .timeout(T)
            .send()
            .await
    }
}

async fn tcp_pair() -> Pair {
    Pair::connect(tcp_node().await, tcp_node().await)
}

/// A peer with no RDMA path is read by chunks under one attach, and the
/// done ends that attach without dropping the owner's reference. Half of
/// test 23: the other half, a GET the lane refuses, needs the RDMA path.
#[tokio::test(flavor = "multi_thread")]
async fn a_peer_without_rdma_is_read_by_chunks_under_one_attach() {
    let pair = tcp_pair().await;
    let len = 2 * DEFAULT_CHUNK_SIZE as usize + 1000;
    let data = pattern(len);
    let handle = pair.stage(data.clone());

    let bytes = pair
        .read(handle, Destination::Heap)
        .await
        .expect("the read")
        .into_heap()
        .expect("heap bytes");
    assert!(bytes == data, "the bytes differ from the anchor's");
    assert_eq!(pair.store().attach_requests(), 1);
    // The done leaves after the caller has its bytes.
    assert!(
        wait_until(T, || pair.store().attach_count(handle.id()) == 0).await,
        "the done never ended the attach"
    );
    assert_eq!(
        pair.store().anchor_count(),
        1,
        "the owner's reference keeps the anchor"
    );
}

/// The seven hold handlers answer over a real messenger. Then the drain
/// refuses a new reference, and still serves an attach and its done.
#[tokio::test(flavor = "multi_thread")]
async fn the_hold_handlers_answer_over_a_messenger_and_the_drain_refuses_a_new_reference() {
    let pair = tcp_pair().await;
    let data = pattern(1000);
    let handle = pair.stage(data.clone());

    let grant = pair.attach(handle, None).await;
    assert_eq!(grant.place, Place::Chunked);
    assert_eq!(grant.len, 1000);
    let chunk = pair
        .pull(handle, grant.attach_id, 0)
        .await
        .expect("chunk 0");
    assert!(chunk == data, "chunk 0 differs from the anchor");
    let renewal = RvRenewRequest {
        owner: pair.owner.instance_id(),
        entries: vec![RenewEntry {
            anchor: handle.id(),
            attach: grant.attach_id,
        }],
    };
    let renewed = pair
        .call::<Answer<RenewAnswer>>(RENEW, &renewal)
        .await
        .expect("the renew call")
        .expect("a renewal");
    assert!(renewed.ended.is_empty(), "a live attach was not renewed");

    let reference = pair
        .call::<Answer<RefGrant>>(
            REF_ADD,
            &RvRefAddRequest {
                handle,
                ttl_ms: 60_000,
            },
        )
        .await
        .expect("the ref_add call")
        .expect("a reference");
    assert_eq!(pair.store().ref_count(handle.id()), 1);
    let renewed = pair
        .call::<Answer<RefRenewal>>(
            REF_RENEW,
            &RvRefRenewRequest {
                handle,
                ref_id: reference.ref_id,
                ttl_ms: 60_000,
            },
        )
        .await
        .expect("the ref_renew call")
        .expect("an answer");
    assert!(matches!(renewed, RefRenewal::Renewed { .. }), "{renewed:?}");
    pair.call::<Answer<()>>(
        REF_DROP,
        &RvRefDropRequest {
            handle,
            ref_id: reference.ref_id,
        },
    )
    .await
    .expect("the ref_drop call")
    .expect("dropped");
    assert_eq!(pair.store().ref_count(handle.id()), 0);
    assert_eq!(
        pair.done(handle, &grant, ReadOutcome::Chunks).await,
        Verdict::Alive
    );

    pair.owner.begin_drain();
    let refused = pair
        .call::<Answer<RefGrant>>(
            REF_ADD,
            &RvRefAddRequest {
                handle,
                ttl_ms: 60_000,
            },
        )
        .await;
    assert!(
        refused.is_err(),
        "the drain let a new reference through: {refused:?}"
    );
    let grant = pair.attach(handle, None).await;
    assert_eq!(
        pair.done(handle, &grant, ReadOutcome::Abandoned).await,
        Verdict::Alive
    );
}

/// A handle longer than the read's limit is refused before the attach,
/// because the handle carries its length.
#[tokio::test(flavor = "multi_thread")]
async fn a_handle_longer_than_the_limit_is_refused_before_the_attach() {
    let pair = tcp_pair().await;
    let handle = pair.stage(pattern(1000));
    let mut spec = pair.spec(handle).await;
    spec.max_len = 999;

    let failure = pair
        .read_spec(spec, Destination::Heap)
        .await
        .expect_err("over the limit");
    assert!(
        matches!(
            failure.error,
            ReadError::TooLarge {
                len: 1000,
                limit: 999,
                ..
            }
        ),
        "{:?}",
        failure.error
    );
    assert_eq!(pair.store().attach_requests(), 0);
}

/// A handle with another length, or an id the owner never staged, is not
/// found.
#[tokio::test(flavor = "multi_thread")]
async fn a_handle_the_owner_does_not_hold_is_not_found() {
    let pair = tcp_pair().await;
    let staged = pair.stage(pattern(1000));
    let longer = DataHandle::new(staged.owner(), staged.id(), 1001);
    let unknown = DataHandle::new(staged.owner(), new_anchor_id(), 1000);

    for handle in [longer, unknown] {
        let failure = pair
            .read(handle, Destination::Heap)
            .await
            .expect_err("not staged");
        assert!(
            matches!(failure.error, ReadError::NotFound(h) if h == handle),
            "{:?}",
            failure.error
        );
    }
}

#[cfg(all(target_os = "linux", feature = "ucx"))]
mod over_ucx {
    use super::*;

    use std::collections::VecDeque;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use futures::future::BoxFuture;
    use prometheus::Registry;
    use tokio::sync::watch;
    use tokio::task::JoinHandle;

    use crate::observability::VeloMetrics;
    use crate::observability::test_helpers::MetricSnapshot;
    use crate::rendezvous::ReaderSeam;
    use crate::rendezvous::pinned::PinnedSlot;
    use crate::rendezvous::protocol::ArenaMeta;
    use crate::rendezvous::rdma::backend::BackendRegion;
    use crate::rendezvous::rdma::{
        BackendGet, Keepalive, PinnedBuf, RdmaBackend, RdmaConfig, RdmaError, RdmaRendezvousConfig,
    };

    /// The arena of each instance: room for a few anchors and buffers.
    const ARENA: u64 = 4 << 20;

    fn ucx_transport() -> Arc<crate::transports::ucx::UcxTransport> {
        Arc::new(
            crate::transports::ucx::UcxTransportBuilder::new()
                .tls("tcp")
                .allow_software_rma(true)
                .build()
                .expect("build ucx transport"),
        )
    }

    async fn ucx_node(metrics: Option<Arc<VeloMetrics>>, config: RdmaConfig) -> crate::Velo {
        let mut builder = crate::Velo::builder()
            .add_ucx_transport(ucx_transport())
            .rdma_config(config)
            .rdma_arena_bytes(ARENA);
        if let Some(metrics) = metrics {
            builder = builder.metrics(metrics);
        }
        builder.build().await.expect("build velo")
    }

    /// Two UCX instances, and the registry the owner's metrics go to.
    async fn ucx_pair() -> (Pair, Registry) {
        ucx_pair_with(RdmaConfig::default()).await
    }

    /// Two UCX instances, the reader built with `reader`.
    async fn ucx_pair_with(reader: RdmaConfig) -> (Pair, Registry) {
        let registry = Registry::new();
        let metrics = Arc::new(VeloMetrics::register(&registry).expect("register metrics"));
        let owner = ucx_node(Some(metrics), RdmaConfig::default()).await;
        let pair = Pair::connect(owner, ucx_node(None, reader).await);
        (pair, registry)
    }

    /// Arena paths the owner answered with, from `velo_rendezvous_rdma_path_total`.
    fn arena_answers(registry: &Registry) -> f64 {
        MetricSnapshot::from_registry(registry)
            .counter_sum("velo_rendezvous_rdma_path_total", &[("reason", "ok")])
    }

    fn offer() -> RdmaOffer {
        RdmaOffer {
            backends: vec!["ucx".to_string()],
        }
    }

    fn registry_of(velo: &crate::Velo) -> Arc<crate::rendezvous::rdma::RdmaRegistry> {
        Arc::clone(velo.rdma().expect("an rdma registry"))
    }

    impl Pair {
        /// Stage `data` in the owner's arena.
        fn stage_pinned(&self, data: &[u8]) -> DataHandle {
            self.stage_pinned_at(data).0
        }

        /// Stage `data` in the owner's arena. Also returns the address of
        /// its first byte and the arena's metadata.
        fn stage_pinned_at(&self, data: &[u8]) -> (DataHandle, u64, ArenaMeta) {
            let ctx = self.store().rdma().expect("an rdma context");
            let mut buf = ctx
                .registry
                .alloc_pinned(data.len())
                .expect("room in the owner's arena");
            buf.copy_from_slice(data);
            let addr = buf.addr();
            let slot = PinnedSlot::from_pool(buf, ctx.backend);
            let meta = slot.arena_meta();
            let handle = self.store().insert_anchor(SlotBody::Pinned(slot));
            (handle, addr, meta)
        }

        /// Start a read of `handle` on its own task, so the test can act
        /// while it runs.
        async fn spawn_read(
            &self,
            handle: DataHandle,
            dest: Destination,
        ) -> JoinHandle<Result<ReadOutput, ReadFailure>> {
            let spec = self.spec(handle).await;
            let reader = self.reader.clone();
            tokio::spawn(async move { read(&reader.inner.rendezvous_manager, spec, dest).await })
        }

        async fn read_heap(&self, handle: DataHandle) -> Bytes {
            self.read(handle, Destination::Heap)
                .await
                .expect("the read")
                .into_heap()
                .expect("heap bytes")
        }

        /// The reader's cache of arena metadata.
        fn cache(&self) -> &Arc<ArenaCache> {
            self.reader.inner.rendezvous_manager.arena_cache()
        }

        /// The owner's worker incarnation, which its arena places name.
        fn owner_incarnation(&self) -> u64 {
            registry_of(&self.owner).incarnation()
        }

        /// Wait for `count` dones at the owner, and return them. A read by
        /// chunks answers its caller before its done is answered.
        async fn dones(&self, count: usize) -> Vec<crate::rendezvous::store::DoneRecord> {
            assert!(
                wait_until(T, || self.store().dones().len() >= count).await,
                "the owner answered {:?}, not {count} dones",
                self.store().dones()
            );
            self.store().dones()
        }
    }

    /// A writer of `len` bytes from `velo`'s arena, every byte `fill`.
    fn writer(velo: &crate::Velo, len: usize, fill: u8) -> PinnedBuf {
        let mut buf = registry_of(velo)
            .alloc_pinned(len)
            .expect("room in the arena");
        buf.fill(fill);
        buf
    }

    /// A gate a fake GET waits at until the test opens it.
    #[derive(Clone)]
    struct Gate(Arc<watch::Sender<bool>>);

    impl Gate {
        fn new() -> Self {
            Self(Arc::new(watch::channel(false).0))
        }

        fn open(&self) {
            self.0.send_replace(true);
        }

        async fn wait(&self) {
            let mut open = self.0.subscribe();
            // The sender lives in `self`, so the wait cannot fail.
            let _ = open.wait_for(|open| *open).await;
        }
    }

    /// Moves a GET's source from one anchor to the same offset of another.
    #[derive(Clone, Copy)]
    struct Redirect {
        from: u64,
        to: u64,
    }

    impl Redirect {
        fn apply(self, get: &BackendGet) -> BackendGet {
            BackendGet {
                remote_addr: get.remote_addr - self.from + self.to,
                ..get.clone()
            }
        }
    }

    /// What the fake NIC does with one GET. The GETs of a read take the
    /// steps in the order they were posted, and `Forward` when none is left.
    enum Step {
        /// Pass the GET to the real backend.
        Forward,
        /// Wait at the gate, then pass the GET on.
        ForwardAfter(Gate),
        /// Pass the GET on, then open the gate.
        ForwardThenOpen(Gate),
        /// Pass the GET on and answer, but keep the destination until the
        /// gate opens, as UCX can before it is done with it.
        ForwardHoldUntil(Gate),
        /// Wait at the gate, then read another anchor's bytes instead.
        ReadOtherAfter(Gate, Redirect),
        /// Read the first half of the segment from another anchor, then fail.
        ReadHalfOtherAndFail(Redirect),
        /// Answer at once. When the gate opens, read another anchor's bytes
        /// into the segment, then let the destination go.
        AnswerThenReadOtherAfter(Gate, Redirect),
        /// Answer `ShuttingDown` at once, and keep the destination until the
        /// gate opens.
        ShuttingDownHoldUntil(Gate),
    }

    /// A NIC the test scripts, in place of the reader's GETs. It passes the
    /// GETs to the real backend, and can hold, reorder or fail them, or read
    /// other bytes into the destination, as a NIC can. Every byte it writes
    /// goes through the real backend.
    struct FakeNic {
        real: Arc<dyn RdmaBackend>,
        steps: parking_lot::Mutex<VecDeque<Step>>,
        /// Every GET the reader posted, in order.
        posted: parking_lot::Mutex<Vec<BackendGet>>,
        /// Each GET's answer, by its place in `posted`, in answer order.
        answers: parking_lot::Mutex<Vec<(usize, Result<(), RdmaError>)>>,
        endpoint_calls: AtomicUsize,
        /// Name a connection that is not the peer's in each `endpoint` answer.
        stale_endpoint: bool,
    }

    impl FakeNic {
        /// Put a fake in place of `reader`'s GETs, which split each read
        /// into `segments`.
        fn install(
            reader: &crate::Velo,
            segments: u64,
            steps: impl IntoIterator<Item = Step>,
        ) -> Arc<Self> {
            Self::install_with(reader, segments, steps.into_iter().collect(), false)
        }

        /// As `install`, but each `endpoint` answer names a connection that
        /// is not the peer's: it changed after the read asked for it.
        fn install_stale(reader: &crate::Velo, segments: u64) -> Arc<Self> {
            Self::install_with(reader, segments, VecDeque::new(), true)
        }

        fn install_with(
            reader: &crate::Velo,
            segments: u64,
            steps: VecDeque<Step>,
            stale_endpoint: bool,
        ) -> Arc<Self> {
            let nic = Arc::new(Self {
                real: registry_of(reader).backend(),
                steps: parking_lot::Mutex::new(steps),
                posted: parking_lot::Mutex::default(),
                answers: parking_lot::Mutex::default(),
                endpoint_calls: AtomicUsize::new(0),
                stale_endpoint,
            });
            reader.inner.rendezvous_manager.set_reader_seam(ReaderSeam {
                backend: Some(Arc::clone(&nic) as Arc<dyn RdmaBackend>),
                segments: Some(segments),
            });
            nic
        }

        fn posted(&self) -> Vec<BackendGet> {
            self.posted.lock().clone()
        }

        fn answers(&self) -> Vec<(usize, Result<(), RdmaError>)> {
            self.answers.lock().clone()
        }

        fn endpoint_calls(&self) -> usize {
            self.endpoint_calls.load(Ordering::SeqCst)
        }

        async fn run(&self, step: Step, get: BackendGet, hold: Keepalive) -> Result<(), RdmaError> {
            match step {
                Step::Forward => self.real.get(get, hold).await,
                Step::ForwardAfter(gate) => {
                    gate.wait().await;
                    self.real.get(get, hold).await
                }
                Step::ForwardThenOpen(gate) => {
                    let answer = self.real.get(get, hold).await;
                    gate.open();
                    answer
                }
                Step::ForwardHoldUntil(gate) => {
                    let answer = self.real.get(get, Arc::clone(&hold)).await;
                    tokio::spawn(async move {
                        gate.wait().await;
                        drop(hold);
                    });
                    answer
                }
                Step::ReadOtherAfter(gate, redirect) => {
                    gate.wait().await;
                    self.real.get(redirect.apply(&get), hold).await
                }
                Step::ReadHalfOtherAndFail(redirect) => {
                    let half = BackendGet {
                        len: get.len / 2,
                        ..redirect.apply(&get)
                    };
                    self.real.get(half, hold).await?;
                    Err(RdmaError::Backend(
                        "the fake NIC failed the GET".to_string(),
                    ))
                }
                Step::AnswerThenReadOtherAfter(gate, redirect) => {
                    let real = Arc::clone(&self.real);
                    tokio::spawn(async move {
                        gate.wait().await;
                        let _ = real.get(redirect.apply(&get), hold).await;
                    });
                    Ok(())
                }
                Step::ShuttingDownHoldUntil(gate) => {
                    tokio::spawn(async move {
                        gate.wait().await;
                        drop(hold);
                    });
                    Err(RdmaError::ShuttingDown)
                }
            }
        }
    }

    impl RdmaBackend for FakeNic {
        fn key(&self) -> &str {
            self.real.key()
        }

        fn map(
            &self,
            ptr: usize,
            len: usize,
            keepalive: Keepalive,
        ) -> BoxFuture<'_, Result<BackendRegion, RdmaError>> {
            self.real.map(ptr, len, keepalive)
        }

        fn get(&self, get: BackendGet, hold: Keepalive) -> BoxFuture<'_, Result<(), RdmaError>> {
            let index = {
                let mut posted = self.posted.lock();
                posted.push(get.clone());
                posted.len() - 1
            };
            let step = self.steps.lock().pop_front().unwrap_or(Step::Forward);
            Box::pin(async move {
                let answer = self.run(step, get, hold).await;
                self.answers.lock().push((index, answer.clone()));
                answer
            })
        }

        fn endpoint(
            &self,
            peer: InstanceId,
            incarnation: u64,
        ) -> BoxFuture<'_, Result<u64, RdmaError>> {
            self.endpoint_calls.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move {
                let endpoint = self.real.endpoint(peer, incarnation).await?;
                Ok(if self.stale_endpoint {
                    endpoint.wrapping_add(1)
                } else {
                    endpoint
                })
            })
        }

        fn incarnation(&self) -> u64 {
            self.real.incarnation()
        }
    }

    /// An owner that gives an arena place to an attach that offered no RDMA
    /// is read by chunks under that same attach. Without the fault, the same
    /// attach gets chunks. The reader's kill switch is on, so it offers
    /// nothing.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_arena_place_for_an_attach_that_offered_nothing_is_read_by_chunks() {
        let off = RdmaConfig {
            rendezvous: RdmaRendezvousConfig {
                enabled: false,
                ..RdmaRendezvousConfig::default()
            },
            ..RdmaConfig::default()
        };
        let (pair, registry) = ucx_pair_with(off).await;
        let data = pattern(256 << 10);
        let handle = pair.stage_pinned(&data);

        let control = pair.attach(handle, None).await;
        assert_eq!(control.place, Place::Chunked);
        pair.done(handle, &control, ReadOutcome::Abandoned).await;
        assert_eq!(arena_answers(&registry), 0.0);

        pair.store().arm_answer_without_offer();
        let requests = pair.store().attach_requests();
        let bytes = pair
            .read(handle, Destination::Heap)
            .await
            .expect("the read")
            .into_heap()
            .expect("heap bytes");
        assert!(bytes == data, "the bytes differ from the anchor's");
        assert_eq!(
            arena_answers(&registry),
            1.0,
            "the owner gave no arena place"
        );
        assert_eq!(
            pair.store().attach_requests(),
            requests + 1,
            "the read attached again"
        );
    }

    /// A draining owner answers an attach that offers RDMA with chunks.
    /// Before the drain, the same attach gets an arena place.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_draining_owner_answers_an_offer_with_chunks() {
        let (pair, _registry) = ucx_pair().await;
        let handle = pair.stage_pinned(&pattern(256 << 10));

        let before = pair.attach(handle, Some(offer())).await;
        assert!(
            matches!(before.place, Place::Arena { .. }),
            "{:?}",
            before.place
        );
        pair.done(handle, &before, ReadOutcome::Abandoned).await;

        pair.owner.begin_drain();
        let during = pair.attach(handle, Some(offer())).await;
        assert_eq!(during.place, Place::Chunked);
        pair.done(handle, &during, ReadOutcome::Abandoned).await;
    }

    /// A pinned read with no room in the reader's arena fails before the
    /// attach.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_pinned_read_with_no_room_fails_before_the_attach() {
        let (pair, _registry) = ucx_pair().await;
        let len = 64 << 10;
        let handle = pair.stage(pattern(len));
        let reader = registry_of(&pair.reader);
        let mut taken = Vec::new();
        while let Ok(buf) = reader.alloc_pinned(len) {
            taken.push(buf);
        }

        let failure = pair
            .read(handle, Destination::Arena)
            .await
            .expect_err("no room");
        assert!(
            matches!(failure.error, ReadError::ArenaFull { requested } if requested == len as u64),
            "{:?}",
            failure.error
        );
        assert_eq!(pair.store().attach_requests(), 0);
    }

    /// A writer cut from another instance's arena, or one shorter than the
    /// handle, is refused before the attach and comes back to the caller.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_writer_from_another_instance_or_too_short_is_refused_before_the_attach() {
        let (pair, _registry) = ucx_pair().await;
        let len = 64 << 10;
        let handle = pair.stage(pattern(len));
        let foreign = registry_of(&pair.owner).alloc_pinned(len).unwrap();
        let short = registry_of(&pair.reader).alloc_pinned(len - 1).unwrap();

        for (buf, reason) in [
            (foreign, "the writer is not from this instance's arena"),
            (short, "the writer is shorter than the handle"),
        ] {
            let failure = pair
                .read(handle, Destination::Writer(PinnedWriter::new(buf)))
                .await
                .expect_err("refused");
            assert!(
                matches!(failure.error, ReadError::Destination { reason: r, .. } if r == reason),
                "{:?}",
                failure.error
            );
            assert!(failure.writer.is_some(), "the writer did not come back");
        }
        assert_eq!(pair.store().attach_requests(), 0);
    }

    /// A read by chunks fills a writer longer than the handle and leaves the
    /// rest of it as it was.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_read_by_chunks_fills_a_writer_and_leaves_its_tail() {
        let (pair, _registry) = ucx_pair().await;
        let len = DEFAULT_CHUNK_SIZE as usize + 1000;
        let data = pattern(len);
        let handle = pair.stage(data.clone());
        let mut buf = registry_of(&pair.reader).alloc_pinned(len + 4096).unwrap();
        buf.fill(0xEE);

        let output = pair
            .read(handle, Destination::Writer(PinnedWriter::new(buf)))
            .await
            .expect("the read");
        let ReadOutput::Writer(writer) = output else {
            panic!("expected the writer back, got {output:?}");
        };
        assert!(
            writer[..len] == data[..],
            "the bytes differ from the anchor's"
        );
        assert!(
            writer[len..].iter().all(|&b| b == 0xEE),
            "the read wrote past the handle's length"
        );
    }

    /// A pinned read by chunks returns a buffer from this instance's arena.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_pinned_read_by_chunks_returns_a_buffer_from_this_arena() {
        let (pair, _registry) = ucx_pair().await;
        let data = pattern(100_000);
        let handle = pair.stage(data.clone());

        let output = pair
            .read(handle, Destination::Arena)
            .await
            .expect("the read");
        let ReadOutput::Arena(buf) = output else {
            panic!("expected an arena buffer, got {output:?}");
        };
        assert!(buf[..] == data[..], "the bytes differ from the anchor's");
        assert!(registry_of(&pair.reader).owns_buf(&buf));
    }

    /// A pinned anchor is read by one GET under one attach, into each
    /// destination. A heap read lands in this instance's arena and is copied
    /// out. A read of one segment asks for no endpoint.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_pinned_anchor_is_read_by_one_get_into_each_destination() {
        let (pair, registry) = ucx_pair().await;
        let len = 256 << 10;
        let data = pattern(len);
        let handle = pair.stage_pinned(&data);
        let nic = FakeNic::install(&pair.reader, 1, []);

        assert!(pair.read_heap(handle).await == data, "the heap read");
        let output = pair
            .read(handle, Destination::Arena)
            .await
            .expect("the pinned read");
        let ReadOutput::Arena(pinned) = output else {
            panic!("expected an arena buffer, got {output:?}");
        };
        assert!(pinned[..] == data[..], "the pinned read");
        let dest = PinnedWriter::new(writer(&pair.reader, len + 4096, 0xEE));
        let output = pair
            .read(handle, Destination::Writer(dest))
            .await
            .expect("the writer read");
        let ReadOutput::Writer(written) = output else {
            panic!("expected the writer back, got {output:?}");
        };
        assert!(written[..len] == data[..], "the writer read");
        assert!(
            written[len..].iter().all(|&b| b == 0xEE),
            "the read wrote past the handle's length"
        );

        assert_eq!(arena_answers(&registry), 3.0);
        assert_eq!(pair.store().attach_requests(), 3);
        let posted = nic.posted();
        assert_eq!(posted.len(), 3, "{posted:?}");
        assert!(
            posted
                .iter()
                .all(|get| get.len == len as u64 && get.endpoint.is_none()),
            "{posted:?}"
        );
        assert_eq!(nic.endpoint_calls(), 0);
        assert_eq!(
            pair.store().dones(),
            [(ReadOutcome::Read, Verdict::Alive); 3]
        );
    }

    /// Test 9. The attach lapses while the GET runs, and the GET then lands
    /// another anchor's bytes, as it can once the owner reused the range.
    /// The owner answers the done `Ended`, and the read fails with
    /// `AttachLapsed`. A reader that ignored the verdict would return the
    /// other anchor's bytes.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_read_whose_attach_lapsed_during_the_get_fails() {
        let (pair, _registry) = ucx_pair().await;
        let len = 256 << 10;
        let (handle, addr, _) = pair.stage_pinned_at(&pattern(len));
        let (_, other, _) = pair.stage_pinned_at(&vec![0xC3; len]);
        let gate = Gate::new();
        let redirect = Redirect {
            from: addr,
            to: other,
        };
        let nic = FakeNic::install(
            &pair.reader,
            1,
            [Step::ReadOtherAfter(gate.clone(), redirect)],
        );

        let read = pair.spawn_read(handle, Destination::Heap).await;
        assert!(wait_until(T, || nic.posted().len() == 1).await);
        let store = pair.store();
        store
            .clock()
            .advance(store.attach_timeout() + Duration::from_secs(1));
        gate.open();

        let failure = read.await.expect("the read task").expect_err("a lapse");
        assert!(
            matches!(failure.error, ReadError::AttachLapsed(h) if h == handle),
            "{:?}",
            failure.error
        );
        assert_eq!(store.dones(), [(ReadOutcome::Read, Verdict::Ended)]);
    }

    /// Test 11. The done leaves only after every GET let go of the
    /// destination. One GET answers but keeps the destination, as UCX can
    /// before it is done with it, and no done reaches the owner until it
    /// lets go.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_done_waits_until_every_get_lets_go_of_the_destination() {
        let (pair, _registry) = ucx_pair().await;
        let data = pattern(300_001);
        let handle = pair.stage_pinned(&data);
        let gate = Gate::new();
        let nic = FakeNic::install(
            &pair.reader,
            2,
            [Step::Forward, Step::ForwardHoldUntil(gate.clone())],
        );

        let read = pair.spawn_read(handle, Destination::Heap).await;
        assert!(wait_until(T, || nic.answers().len() == 2).await);
        assert!(
            !wait_until(Duration::from_millis(300), || !pair
                .store()
                .dones()
                .is_empty())
            .await,
            "the done left while a GET still held the destination"
        );
        gate.open();

        let output = read.await.expect("the read task").expect("the read");
        assert!(output.into_heap().expect("heap bytes") == data);
        assert_eq!(pair.store().dones(), [(ReadOutcome::Read, Verdict::Alive)]);
    }

    /// Test 18. A cached arena too short for the place the owner answers is
    /// refused before any GET is posted, and the read goes by chunks under
    /// the same attach.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_place_past_the_cached_arena_end_is_read_by_chunks() {
        let (pair, registry) = ucx_pair().await;
        let data = pattern(256 << 10);
        let (handle, _, meta) = pair.stage_pinned_at(&data);
        let nic = FakeNic::install(&pair.reader, 1, []);
        let short = ArenaMeta { len: 4096, ..meta };
        pair.cache()
            .put(handle.owner(), pair.owner_incarnation(), short);

        assert!(pair.read_heap(handle).await == data);
        assert!(nic.posted().is_empty(), "{:?}", nic.posted());
        assert_eq!(
            arena_answers(&registry),
            1.0,
            "the owner gave no arena place"
        );
        assert_eq!(pair.store().attach_requests(), 1, "the read attached again");
        assert_eq!(pair.dones(1).await, [(ReadOutcome::Chunks, Verdict::Alive)]);
    }

    /// Test 22, a caller that leaves. The writer stays out of the arena
    /// until the GET lets go of it, and the done after it is abandoned.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_writer_whose_caller_left_is_held_until_the_get_ends() {
        let (pair, _registry) = ucx_pair().await;
        let len = 256 << 10;
        let handle = pair.stage_pinned(&pattern(len));
        let gate = Gate::new();
        let nic = FakeNic::install(&pair.reader, 1, [Step::ForwardAfter(gate.clone())]);
        let arena = registry_of(&pair.reader).arena().expect("an arena");
        let dest = PinnedWriter::new(writer(&pair.reader, len, 0xEE));
        let live = arena.live();

        let read = pair.spawn_read(handle, Destination::Writer(dest)).await;
        assert!(wait_until(T, || nic.posted().len() == 1).await);
        read.abort();
        let _ = read.await;
        assert!(
            !wait_until(Duration::from_millis(300), || arena.live() < live
                || !pair.store().dones().is_empty())
            .await,
            "the writer went back, or the done left, while the GET could write it"
        );
        assert_eq!(arena.in_flight(), 1);

        gate.open();
        assert!(
            wait_until(T, || arena.live() == live - 1).await,
            "the writer never went back"
        );
        assert_eq!(arena.in_flight(), 0);
        assert_eq!(pair.dones(1).await[0].0, ReadOutcome::Abandoned);
    }

    /// Test 22, a worker that shuts down. The GET answers `ShuttingDown`
    /// before UCX is done with the writer. The read keeps the writer until
    /// the GET lets go, puts no chunk into it, and sends an abandoned done.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_shutting_down_answer_waits_for_the_get_and_reads_no_chunk() {
        let (pair, _registry) = ucx_pair().await;
        let len = 256 << 10;
        let handle = pair.stage_pinned(&pattern(len));
        let gate = Gate::new();
        let nic = FakeNic::install(&pair.reader, 1, [Step::ShuttingDownHoldUntil(gate.clone())]);
        let dest = PinnedWriter::new(writer(&pair.reader, len, 0xEE));

        let mut read = pair.spawn_read(handle, Destination::Writer(dest)).await;
        assert!(wait_until(T, || nic.answers().len() == 1).await);
        assert!(
            tokio::time::timeout(Duration::from_millis(300), &mut read)
                .await
                .is_err(),
            "the read ended while the GET held the writer"
        );
        assert!(pair.store().dones().is_empty());
        gate.open();

        let failure = read.await.expect("the read task").expect_err("shutdown");
        assert!(
            matches!(
                &failure.error,
                ReadError::Transport { cause, .. }
                    if cause.downcast_ref::<RdmaError>() == Some(&RdmaError::ShuttingDown)
            ),
            "{:?}",
            failure.error
        );
        let back = failure.writer.expect("the writer came back");
        assert!(
            back.iter().all(|&b| b == 0xEE),
            "a chunk went into the writer"
        );
        assert_eq!(pair.dones(1).await[0].0, ReadOutcome::Abandoned);
    }

    /// Test 23, the rest. A heap read whose arena is full before the read
    /// offers nothing. One whose arena fills after the owner answered with
    /// an arena place cannot cut its landing buffer. Both complete by chunks
    /// under one attach, with no GET.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_read_with_the_arena_full_completes_by_chunks_under_one_attach() {
        let (pair, registry) = ucx_pair().await;
        let len = 256 << 10;
        let data = pattern(len);
        let handle = pair.stage_pinned(&data);
        let nic = FakeNic::install(&pair.reader, 1, []);
        let taken = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let fill = {
            let reader = registry_of(&pair.reader);
            let taken = Arc::clone(&taken);
            move || {
                let mut taken = taken.lock();
                while let Ok(buf) = reader.alloc_pinned(len) {
                    taken.push(buf);
                }
            }
        };

        fill();
        assert!(pair.read_heap(handle).await == data, "full before the read");
        assert_eq!(arena_answers(&registry), 0.0);
        assert_eq!(pair.store().attach_requests(), 1);
        taken.lock().clear();

        pair.store().on_attach_request(move |_| fill());
        assert!(
            pair.read_heap(handle).await == data,
            "full after the answer"
        );
        assert_eq!(
            arena_answers(&registry),
            1.0,
            "the owner gave no arena place"
        );
        assert_eq!(pair.store().attach_requests(), 2);
        assert!(nic.posted().is_empty(), "{:?}", nic.posted());
        assert_eq!(
            pair.dones(2).await,
            [(ReadOutcome::Chunks, Verdict::Alive); 2]
        );
    }

    /// Test 42. A read of two segments, with distinct bytes in each half,
    /// whose second GET completes first, gets the anchor's bytes. Both GETs
    /// name the one endpoint the read asked for before it posted.
    #[tokio::test(flavor = "multi_thread")]
    async fn two_segments_that_complete_in_reverse_order_give_the_anchor() {
        let (pair, _registry) = ucx_pair().await;
        let data = pattern(300_001);
        let handle = pair.stage_pinned(&data);
        let gate = Gate::new();
        let nic = FakeNic::install(
            &pair.reader,
            2,
            [
                Step::ForwardAfter(gate.clone()),
                Step::ForwardThenOpen(gate),
            ],
        );

        assert!(pair.read_heap(handle).await == data);
        let order: Vec<usize> = nic.answers().iter().map(|(index, _)| *index).collect();
        assert_eq!(order, [1, 0]);
        assert_eq!(nic.endpoint_calls(), 1);
        let posted = nic.posted();
        assert!(
            posted[0].endpoint.is_some()
                && posted.iter().all(|get| get.endpoint == posted[0].endpoint),
            "{posted:?}"
        );
        assert_eq!(pair.store().dones(), [(ReadOutcome::Read, Verdict::Alive)]);
    }

    /// The connection a read of two segments asked for changed before its
    /// GETs posted. The worker refuses each GET, and the read gets every
    /// byte by chunks under the same attach.
    #[tokio::test(flavor = "multi_thread")]
    async fn segments_refused_for_a_changed_endpoint_are_read_by_chunks() {
        let (pair, _registry) = ucx_pair().await;
        let data = pattern(300_001);
        let handle = pair.stage_pinned(&data);
        let nic = FakeNic::install_stale(&pair.reader, 2);

        assert!(pair.read_heap(handle).await == data);
        assert_eq!(nic.endpoint_calls(), 1);
        let answers = nic.answers();
        assert_eq!(answers.len(), 2, "{answers:?}");
        assert!(
            answers.iter().all(
                |(_, answer)| matches!(answer, Err(RdmaError::Backend(m)) if m.contains("changed"))
            ),
            "{answers:?}"
        );
        assert_eq!(pair.store().attach_requests(), 1);
        assert_eq!(pair.store().dones(), [(ReadOutcome::Read, Verdict::Alive)]);
    }

    /// Test 43. One GET writes half its segment and fails. Its sibling
    /// answers at once but writes its segment late, then lets go. No chunk
    /// is copied until the sibling lets go. Then the chunks, with
    /// boundaries inside both segments, overwrite every byte. The writer's
    /// tail survives, and the done still waits for the owner's verdict.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_failed_get_is_read_again_by_chunks_after_its_sibling_lets_go() {
        let (pair, _registry) = ucx_pair().await;
        // Segments of 768 KiB, and chunks of 512 KiB: the chunk boundaries
        // at 512 KiB and 1 MiB fall inside the two segments.
        let len = 3 * DEFAULT_CHUNK_SIZE as usize;
        let data = pattern(len);
        let (handle, addr, _) = pair.stage_pinned_at(&data);
        let (_, garbage, _) = pair.stage_pinned_at(&vec![0xC3; len]);
        let redirect = Redirect {
            from: addr,
            to: garbage,
        };
        let gate = Gate::new();
        let nic = FakeNic::install(
            &pair.reader,
            2,
            [
                Step::ReadHalfOtherAndFail(redirect),
                Step::AnswerThenReadOtherAfter(gate.clone(), redirect),
            ],
        );
        let dest = PinnedWriter::new(writer(&pair.reader, len + 4096, 0x5A));

        let mut read = pair.spawn_read(handle, Destination::Writer(dest)).await;
        assert!(wait_until(T, || nic.answers().len() == 2).await);
        assert!(
            tokio::time::timeout(Duration::from_millis(300), &mut read)
                .await
                .is_err(),
            "the read ended while a GET held the writer"
        );
        gate.open();

        let output = read.await.expect("the read task").expect("the read");
        let ReadOutput::Writer(written) = output else {
            panic!("expected the writer back, got {output:?}");
        };
        assert!(
            written[..len] == data[..],
            "a GET's byte outlived the chunks"
        );
        assert!(
            written[len..].iter().all(|&b| b == 0x5A),
            "the read wrote past the handle's length"
        );
        assert_eq!(pair.store().dones(), [(ReadOutcome::Read, Verdict::Alive)]);
    }

    /// Test 48. The reader's cache holds another incarnation of the owner.
    /// The owner sends its own arena, and the read uses it, never the cached
    /// key or base. Then the entry an answer relies on is replaced between
    /// the owner's check and the reader's lookup: the read goes by chunks,
    /// with no GET.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_cached_arena_of_another_incarnation_is_never_read() {
        let (pair, _registry) = ucx_pair().await;
        let data = pattern(256 << 10);
        let (handle, _, meta) = pair.stage_pinned_at(&data);
        let nic = FakeNic::install(&pair.reader, 1, []);
        let owner = handle.owner();
        let incarnation = pair.owner_incarnation();
        let stale = ArenaMeta {
            base: 0x1000,
            len: 1 << 40,
            packed_key: Bytes::from_static(b"another incarnation's key"),
            ..meta.clone()
        };
        let cache = Arc::clone(pair.cache());

        cache.put(owner, incarnation + 1, stale.clone());
        assert!(pair.read_heap(handle).await == data);
        let posted = nic.posted();
        assert_eq!(posted.len(), 1, "{posted:?}");
        assert_eq!(posted[0].packed_key, meta.packed_key);
        assert!((meta.base..meta.base + meta.len).contains(&posted[0].remote_addr));
        assert_eq!(cache.incarnation(owner), Some(incarnation));

        let replace = Arc::clone(&cache);
        pair.store()
            .on_attach_request(move |_| replace.put(owner, incarnation + 1, stale.clone()));
        assert!(pair.read_heap(handle).await == data);
        assert_eq!(nic.posted().len(), 1, "{:?}", nic.posted());
        assert_eq!(pair.store().attach_requests(), 2);
        assert_eq!(
            pair.dones(2).await,
            [
                (ReadOutcome::Read, Verdict::Alive),
                (ReadOutcome::Chunks, Verdict::Alive)
            ]
        );
    }

    /// `build` passes the peer table's notices to the reader's arena cache.
    /// An unregister of the owner drops its entry, and so does a register,
    /// which may be a restarted process under the same id.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_register_or_unregister_of_the_owner_drops_its_cached_arena() {
        let (pair, _registry) = ucx_pair().await;
        let data = pattern(256 << 10);
        let handle = pair.stage_pinned(&data);
        let owner = handle.owner();
        let incarnation = Some(pair.owner_incarnation());

        assert!(pair.read_heap(handle).await == data);
        assert_eq!(pair.cache().incarnation(owner), incarnation);
        pair.reader.unregister_peer(owner);
        assert_eq!(pair.cache().incarnation(owner), None, "after an unregister");

        pair.reader
            .register_peer(pair.owner.peer_info())
            .expect("register the owner again");
        assert!(pair.read_heap(handle).await == data);
        assert_eq!(pair.cache().incarnation(owner), incarnation);
        pair.reader
            .register_peer(pair.owner.peer_info())
            .expect("register the owner again");
        assert_eq!(pair.cache().incarnation(owner), None, "after a register");
    }
}
