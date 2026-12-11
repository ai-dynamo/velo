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

/// Poll `cond` until it holds or `budget` runs out.
async fn wait_until(budget: Duration, mut cond: impl FnMut() -> bool) -> bool {
    let deadline = tokio::time::Instant::now() + budget;
    loop {
        if cond() {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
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

    use prometheus::Registry;

    use crate::observability::VeloMetrics;
    use crate::observability::test_helpers::MetricSnapshot;
    use crate::rendezvous::pinned::PinnedSlot;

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

    async fn ucx_node(metrics: Option<Arc<VeloMetrics>>) -> crate::Velo {
        let mut builder = crate::Velo::builder()
            .add_ucx_transport(ucx_transport())
            .rdma_arena_bytes(ARENA);
        if let Some(metrics) = metrics {
            builder = builder.metrics(metrics);
        }
        builder.build().await.expect("build velo")
    }

    /// Two UCX instances, and the registry the owner's metrics go to.
    async fn ucx_pair() -> (Pair, Registry) {
        let registry = Registry::new();
        let metrics = Arc::new(VeloMetrics::register(&registry).expect("register metrics"));
        let pair = Pair::connect(ucx_node(Some(metrics)).await, ucx_node(None).await);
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
            let ctx = self.store().rdma().expect("an rdma context");
            let mut buf = ctx
                .registry
                .alloc_pinned(data.len())
                .expect("room in the owner's arena");
            buf.copy_from_slice(data);
            self.store()
                .insert_anchor(SlotBody::Pinned(PinnedSlot::from_pool(buf, ctx.backend)))
        }
    }

    /// An owner that gives an arena place to an attach that offered no RDMA
    /// is read by chunks under that same attach. Without the fault, the same
    /// attach gets chunks.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_arena_place_for_an_attach_that_offered_nothing_is_read_by_chunks() {
        let (pair, registry) = ucx_pair().await;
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
}
