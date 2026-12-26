// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! The reader and the hold handlers over real transports, with an owner and
//! a reader instance. The owner stages anchors straight into its store: the
//! public API that stages and reads them comes with the swap.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use futures::future::BoxFuture;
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

/// The time to live of a reference a test hands off: far past every move
/// of the owner's clock.
const REF_TTL: Duration = Duration::from_secs(3600);

/// A receipt window short enough that a done's first attempt, which gets
/// half of it, times out inside a test.
const SHORT_WINDOW: Duration = Duration::from_secs(2);

/// The deadline the renewer is told for the attaches a test registers
/// itself. The renewer's clock also runs in real time, and this interval
/// is 18 minutes of it, so one advance by the deadline sends exactly one
/// round. The owner's own deadline does not change.
const REGISTERED_DEADLINE: Duration = Duration::from_secs(3600);

/// Bytes that differ from one offset to the next, so a chunk written at the
/// wrong place does not match.
fn pattern(len: usize) -> Bytes {
    Bytes::from((0..len).map(|i| (i % 251) as u8).collect::<Vec<u8>>())
}

/// [`read`] with `dest` cut or checked first, as a `get` does before its
/// lookup.
async fn read_into(
    manager: &RendezvousManager,
    spec: ReadSpec,
    dest: Destination,
) -> Result<ReadOutput, ReadFailure> {
    let dest = prepare(manager, spec.handle, dest)?;
    read(manager, spec, dest).await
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

/// A gate that a sync hook at the owner waits at until the test opens it.
/// The hook runs inside a handler on a worker of the test's runtime, so the
/// wait hands that worker's other tasks on first. A gate the test never
/// opens lets go after `T`, so a failing test does not hang.
#[derive(Clone, Default)]
struct Blocker(Arc<(parking_lot::Mutex<bool>, parking_lot::Condvar)>);

impl Blocker {
    fn open(&self) {
        *self.0.0.lock() = true;
        self.0.1.notify_all();
    }

    fn wait(&self) {
        tokio::task::block_in_place(|| {
            let mut open = self.0.0.lock();
            let _ = self.0.1.wait_while_for(&mut open, |open| !*open, T);
        });
    }
}

/// A TCP transport on a free port.
fn tcp_transport() -> Arc<crate::transports::tcp::TcpTransport> {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    Arc::new(
        crate::transports::tcp::TcpTransportBuilder::new()
            .from_listener(listener)
            .unwrap()
            .build()
            .unwrap(),
    )
}

async fn tcp_node() -> crate::Velo {
    crate::Velo::builder()
        .add_transport(tcp_transport())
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

    /// The reader's renewer.
    fn renewer(&self) -> &Arc<Renewer> {
        self.reader.inner.rendezvous_manager.renewer()
    }

    /// Move the reader's renewal clock past the renewal interval, which is
    /// 30% of the attach deadline, and by less than half that deadline.
    fn renewal_step(&self) -> Duration {
        self.store().attach_timeout() * 2 / 5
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
            fetches_message: false,
        }
    }

    async fn read_spec(
        &self,
        spec: ReadSpec,
        dest: Destination,
    ) -> Result<ReadOutput, ReadFailure> {
        read_into(&self.reader.inner.rendezvous_manager, spec, dest).await
    }

    async fn read(&self, handle: DataHandle, dest: Destination) -> Result<ReadOutput, ReadFailure> {
        let spec = self.spec(handle).await;
        self.read_spec(spec, dest).await
    }

    async fn spawn_read(
        &self,
        handle: DataHandle,
        dest: Destination,
    ) -> tokio::task::JoinHandle<Result<ReadOutput, ReadFailure>> {
        let spec = self.spec(handle).await;
        self.spawn_spec(spec, dest)
    }

    /// Start the read `spec` on its own task, so the test can act while it
    /// runs, or leave it by aborting the task.
    fn spawn_spec(
        &self,
        spec: ReadSpec,
        dest: Destination,
    ) -> tokio::task::JoinHandle<Result<ReadOutput, ReadFailure>> {
        let reader = self.reader.clone();
        tokio::spawn(async move { read_into(&reader.inner.rendezvous_manager, spec, dest).await })
    }

    /// A `take` of `ref_id`: a read of `handle`, with no time limit, that
    /// gives up the reference once the owner confirms the read.
    async fn take_spec(&self, handle: DataHandle, ref_id: HoldId) -> ReadSpec {
        ReadSpec {
            drop_ref: Some(ref_id),
            timeout: None,
            ..self.spec(handle).await
        }
    }

    /// Hand off `count` references to `handle`, each for [`REF_TTL`], then
    /// drop the owner's own reference, as a transparent send does.
    fn hand_off(&self, handle: DataHandle, count: usize) -> Vec<HoldId> {
        let store = self.store();
        let refs = (0..count)
            .map(|_| {
                let id = crate::rendezvous::store::holds::new_hold_id();
                store.add_ref(&handle, id, REF_TTL).expect("a reference").0
            })
            .collect();
        assert!(store.release_owner_hold(handle.id()));
        refs
    }

    /// Stage `count` small anchors and attach each, then register every
    /// attach with the reader's renewer, as a read does after its grant,
    /// but with [`REGISTERED_DEADLINE`]. The attaches are renewed while the
    /// returned renewals live, once for each [`Pair::renew_registered`].
    async fn renewed_attaches(&self, count: usize) -> (Vec<HoldId>, Vec<renewer::Renewal>) {
        self.renewed_attaches_on(count, false).await
    }

    /// [`Pair::renewed_attaches`], for reads on a named route when `named`.
    async fn renewed_attaches_on(
        &self,
        count: usize,
        named: bool,
    ) -> (Vec<HoldId>, Vec<renewer::Renewal>) {
        self.renewed_attaches_of(count, named, &Decision::running())
            .await
    }

    /// [`Pair::renewed_attaches_on`], for reads that end with `decision`.
    async fn renewed_attaches_of(
        &self,
        count: usize,
        named: bool,
        decision: &Arc<Decision>,
    ) -> (Vec<HoldId>, Vec<renewer::Renewal>) {
        let mut grants = Vec::with_capacity(count);
        for _ in 0..count {
            let handle = self.stage(pattern(16));
            let grant = self.attach(handle, None).await;
            let route = self.spec(handle).await.route;
            let route = if named {
                crate::rendezvous::reader::TransferRoute::named(route.route)
            } else {
                route
            };
            grants.push((handle, route, grant));
        }
        let deadline_ms = u64::try_from(REGISTERED_DEADLINE.as_millis()).expect("ms");
        let ids = grants.iter().map(|(_, _, grant)| grant.attach_id).collect();
        let renewals = grants
            .into_iter()
            .map(|(handle, route, grant)| {
                let grant = AttachGrant {
                    deadline_ms,
                    ..grant
                };
                self.renewer().register(handle, route, &grant, decision)
            })
            .collect();
        (ids, renewals)
    }

    /// Send one round of renewals for the attaches registered by
    /// [`Pair::renewed_attaches`].
    fn renew_registered(&self) {
        self.renewer().advance(REGISTERED_DEADLINE);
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

/// A transport that refuses a frame over its cap, and reports the cap
/// as its limit, once the test sets one. Counts what it refused, and
/// keeps the size of the largest frame it sent under the cap. It can also
/// lose `_rv_done` requests.
struct Capped {
    inner: Arc<dyn velo_ext::Transport>,
    /// 0 is no cap.
    cap: AtomicUsize,
    refused: AtomicUsize,
    largest: AtomicUsize,
    /// `_rv_done` requests still to lose.
    lose: AtomicUsize,
    /// `_rv_done` requests lost so far.
    lost: AtomicUsize,
}

impl Capped {
    fn new(inner: Arc<dyn velo_ext::Transport>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            cap: AtomicUsize::new(0),
            refused: AtomicUsize::new(0),
            largest: AtomicUsize::new(0),
            lose: AtomicUsize::new(0),
            lost: AtomicUsize::new(0),
        })
    }

    /// Lose the next `count` `_rv_done` requests sent through this
    /// transport. No frame goes out and no error comes back, as when a
    /// network drops them, so each call waits out its deadline.
    fn lose_dones(&self, count: usize) {
        self.lose.store(count, Ordering::SeqCst);
    }

    /// `_rv_done` requests lost so far.
    fn lost(&self) -> usize {
        self.lost.load(Ordering::SeqCst)
    }

    /// Whether to lose this frame: a request to `_rv_done` while there are
    /// dones left to lose. A response is never lost.
    fn loses(&self, header: &Bytes, message_type: velo_ext::MessageType) -> bool {
        if message_type != velo_ext::MessageType::Message {
            return false;
        }
        let names_done =
            crate::messenger::common::messages::decode_active_message(header.clone(), Bytes::new())
                .is_ok_and(|message| message.metadata.handler_name == DONE);
        let lose = names_done
            && self
                .lose
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                    left.checked_sub(1)
                })
                .is_ok();
        if lose {
            self.lost.fetch_add(1, Ordering::SeqCst);
        }
        lose
    }

    fn set_cap(&self, bytes: usize) {
        self.cap.store(bytes, Ordering::SeqCst);
    }

    fn refused(&self) -> usize {
        self.refused.load(Ordering::SeqCst)
    }

    fn largest(&self) -> usize {
        self.largest.load(Ordering::SeqCst)
    }

    /// Refuse a frame over the cap through its error handler.
    fn refuse(
        &self,
        header: &Bytes,
        payload: &Bytes,
        on_error: &Arc<dyn velo_ext::TransportErrorHandler>,
    ) -> bool {
        let cap = self.cap.load(Ordering::SeqCst);
        let size = header.len() + payload.len();
        if cap == 0 {
            return false;
        }
        if size <= cap {
            self.largest.fetch_max(size, Ordering::SeqCst);
            return false;
        }
        self.refused.fetch_add(1, Ordering::SeqCst);
        on_error.on_error(
            header.clone(),
            payload.clone(),
            format!("a frame of {size} bytes passes the {cap}-byte cap"),
        );
        true
    }
}

impl velo_ext::Transport for Capped {
    fn key(&self) -> velo_ext::TransportKey {
        self.inner.key()
    }

    fn address(&self) -> velo_ext::WorkerAddress {
        self.inner.address()
    }

    fn register(&self, peer: velo_ext::PeerInfo) -> Result<(), velo_ext::TransportError> {
        self.inner.register(peer)
    }

    fn unregister(&self, instance_id: InstanceId) {
        self.inner.unregister(instance_id)
    }

    fn send_message(
        &self,
        instance_id: InstanceId,
        header: Bytes,
        payload: Bytes,
        message_type: velo_ext::MessageType,
        on_error: Arc<dyn velo_ext::TransportErrorHandler>,
    ) -> velo_ext::SendOutcome {
        if self.loses(&header, message_type) || self.refuse(&header, &payload, &on_error) {
            return velo_ext::SendOutcome::Admitted;
        }
        self.inner
            .send_message(instance_id, header, payload, message_type, on_error)
    }

    fn lanes(&self, target: InstanceId) -> std::num::NonZeroU16 {
        self.inner.lanes(target)
    }

    fn send_message_on_lane(
        &self,
        instance_id: InstanceId,
        lane: u16,
        header: Bytes,
        payload: Bytes,
        message_type: velo_ext::MessageType,
        on_error: Arc<dyn velo_ext::TransportErrorHandler>,
    ) -> velo_ext::SendOutcome {
        if self.loses(&header, message_type) || self.refuse(&header, &payload, &on_error) {
            return velo_ext::SendOutcome::Admitted;
        }
        self.inner
            .send_message_on_lane(instance_id, lane, header, payload, message_type, on_error)
    }

    fn max_message_size(&self, target: InstanceId) -> Option<usize> {
        match self.cap.load(Ordering::SeqCst) {
            0 => self.inner.max_message_size(target),
            cap => Some(cap),
        }
    }

    fn start(
        &self,
        instance_id: InstanceId,
        adapter: velo_ext::TransportAdapter,
        runtime: tokio::runtime::Handle,
    ) -> BoxFuture<'_, anyhow::Result<()>> {
        self.inner.start(instance_id, adapter, runtime)
    }

    fn shutdown(&self) {
        self.inner.shutdown()
    }

    fn closed(&self) -> BoxFuture<'_, ()> {
        self.inner.closed()
    }

    fn set_observability(&self, observability: Arc<dyn velo_ext::TransportObservability>) {
        self.inner.set_observability(observability)
    }

    fn begin_drain(&self) {
        self.inner.begin_drain()
    }

    fn check_health(
        &self,
        instance_id: InstanceId,
        timeout: Duration,
    ) -> BoxFuture<'_, Result<(), velo_ext::HealthCheckError>> {
        self.inner.check_health(instance_id, timeout)
    }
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

/// A renewal answer that says the attach ended stops the read before its
/// next chunk pull. The first pull waits at the owner after it took its
/// chunk, while the owner's clock passes the attach's deadline and a
/// renewal brings `Ended` back. The read pulls no more chunks, and its done
/// is abandoned.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_renewal_that_says_ended_stops_the_next_chunk_pull() {
    let pair = tcp_pair().await;
    let data = pattern(2 * DEFAULT_CHUNK_SIZE as usize + 1);
    let handle = pair.stage(data);
    let store = pair.store();
    let held = Blocker::default();
    store.on_chunk({
        let held = held.clone();
        move |_| held.wait()
    });

    let spec = pair.spec(handle).await;
    let reader = pair.reader.clone();
    let read = tokio::spawn(async move {
        read_into(&reader.inner.rendezvous_manager, spec, Destination::Heap).await
    });
    assert!(
        wait_until(T, || store.chunk_requests() == 1).await,
        "no pull"
    );
    store
        .clock()
        .advance(store.attach_timeout() + Duration::from_secs(1));
    pair.renewer().advance(pair.renewal_step());
    assert!(
        wait_until(T, || pair.renewer().marked_ended() == 1).await,
        "no renewal brought Ended back"
    );
    held.open();

    let failure = read.await.expect("the read task").expect_err("a lapse");
    assert!(
        matches!(failure.error, ReadError::AttachLapsed(h) if h == handle),
        "{:?}",
        failure.error
    );
    assert_eq!(store.chunk_requests(), 1, "the read pulled after Ended");
    let dones = store.dones();
    assert!(
        matches!(dones[..], [(ReadOutcome::Abandoned, _)]),
        "{dones:?}"
    );
}

/// The JSON size of a renewal request of `entries` entries.
fn renew_request_len(entries: usize) -> usize {
    let request = RvRenewRequest {
        owner: InstanceId::new_v4(),
        entries: (0..entries)
            .map(|_| RenewEntry {
                anchor: new_anchor_id(),
                attach: crate::rendezvous::store::holds::new_hold_id(),
            })
            .collect(),
    };
    serde_json::to_vec(&request).expect("encode").len()
}

/// The payload a renewal from the reader to the owner can carry inline,
/// with the headers of a read on a named route when `named`.
async fn renew_budget(pair: &Pair, named: bool) -> usize {
    let owner = pair.owner.instance_id();
    let route = pair
        .reader
        .inner
        .rendezvous_manager
        .transfer_route(owner.worker_id(), None)
        .await
        .expect("a route to the owner");
    pair.reader.messenger().client().effective_eager_payload(
        owner,
        crate::transports::choice::Route::Named(route.route.origin),
        RENEW,
        crate::rendezvous::protocol::transfer_headers(named).as_ref(),
    )
}

/// The most entries a renewal request of at most `budget` bytes can carry.
fn renewals_within(budget: usize) -> usize {
    (1..)
        .take_while(|&entries| renew_request_len(entries) <= budget)
        .count()
}

/// An owner and a reader on TCP, each behind its own [`Capped`], so a test
/// can cap the request way and the reply way apart. The owner refuses a
/// staged payload over 1 KiB, so a renewal that was too large for the
/// route and staged fails its call.
async fn capped_pair(reader_threshold: usize) -> (Pair, Arc<Capped>, Arc<Capped>) {
    let owner_tcp = Capped::new(tcp_transport());
    let reader_tcp = Capped::new(tcp_transport());
    let owner = crate::Velo::builder()
        .add_transport(owner_tcp.clone())
        .staged_payload_max(1 << 10)
        .build()
        .await
        .unwrap();
    let reader = crate::Velo::builder()
        .add_transport(reader_tcp.clone())
        .staging_threshold(reader_threshold)
        .build()
        .await
        .unwrap();
    (Pair::connect(owner, reader), owner_tcp, reader_tcp)
}

/// Every attach in `ids` was renewed exactly once.
fn renewed_once(store: &DataStore, ids: &[HoldId]) {
    let renewed = store.renewed_ids();
    assert_eq!(renewed.len(), ids.len(), "{:?}", store.renewals());
    let renewed: std::collections::HashSet<HoldId> = renewed.into_iter().collect();
    assert_eq!(renewed, ids.iter().copied().collect());
}

/// Test 29. The reader stages a payload over 4 KiB, and the renewals of
/// 100 attaches need about 10 KB. They go in calls that each fit the
/// reader's inline budget, so none is staged, and the owner renews every
/// attach once. The owner refuses a staged payload over 1 KiB, so a
/// renewal that was staged would fail its call.
#[tokio::test(flavor = "multi_thread")]
async fn renewals_past_the_staging_threshold_go_in_calls_under_it() {
    const ATTACHES: usize = 100;
    let owner = crate::Velo::builder()
        .add_transport(tcp_transport())
        .staged_payload_max(1 << 10)
        .build()
        .await
        .unwrap();
    let reader = crate::Velo::builder()
        .add_transport(tcp_transport())
        .staging_threshold(4 << 10)
        .build()
        .await
        .unwrap();
    let pair = Pair::connect(owner, reader);
    let (ids, _renewals) = pair.renewed_attaches(ATTACHES).await;
    let store = pair.store();
    let budget = renew_budget(&pair, false).await;
    assert!(renew_request_len(ATTACHES) > 2 * budget);

    pair.renew_registered();
    assert!(
        wait_until(T, || store.renewed_ids().len() >= ATTACHES).await,
        "{:?}",
        store.renewals()
    );
    renewed_once(store, &ids);
    let calls = store.renewals();
    assert!(calls.len() >= 3, "{calls:?}");
    for &entries in &calls {
        assert!(renew_request_len(entries) <= budget, "{calls:?}");
    }
    assert_eq!(pair.renewer().failed(), 0, "a renewal call failed");
    let reader_store = pair.reader.inner.rendezvous_manager.data_store();
    assert_eq!(reader_store.anchor_count(), 0, "a renewal was staged");
}

/// Test 50, the request way. After the attaches, the reader's route to
/// the owner carries frames of 2 KiB at most, under a staging threshold of
/// 32 KiB. The renewals of 60 attaches go in calls that each fit: no frame
/// is refused, the fullest call is within one entry of the cap, and the
/// owner renews every attach once.
#[tokio::test(flavor = "multi_thread")]
async fn renewal_calls_fit_a_small_request_route() {
    const CAP: usize = 2 << 10;
    const ATTACHES: usize = 60;
    let (pair, owner_tcp, reader_tcp) = capped_pair(32 << 10).await;
    let (ids, _renewals) = pair.renewed_attaches(ATTACHES).await;
    reader_tcp.set_cap(CAP);

    pair.renew_registered();
    let store = pair.store();
    assert!(
        wait_until(T, || store.renewed_ids().len() >= ATTACHES).await,
        "{:?}",
        store.renewals()
    );
    renewed_once(store, &ids);
    assert!(store.renewals().len() >= 3, "{:?}", store.renewals());
    assert_eq!(reader_tcp.refused(), 0, "a request passed the cap");
    assert!(
        reader_tcp.largest() + renew_request_len(2) - renew_request_len(1) > CAP,
        "no call filled the route: {}",
        reader_tcp.largest()
    );
    assert_eq!(owner_tcp.refused(), 0);
    assert_eq!(pair.renewer().failed(), 0, "a renewal call failed");
    let reader_store = pair.reader.inner.rendezvous_manager.data_store();
    assert_eq!(reader_store.anchor_count(), 0, "a renewal was staged");
}

/// Test 50, the request way on a named route. A named read's renewals
/// carry the strict marker in their headers, and each call fits what the
/// route leaves after them. The cap is picked so that the headers decide
/// the last entry: a call sized without them takes one more entry and
/// passes the cap. The fullest call is within one entry of the cap.
#[tokio::test(flavor = "multi_thread")]
async fn named_renewal_calls_leave_room_for_their_headers() {
    const ATTACHES: usize = 60;
    let (pair, owner_tcp, reader_tcp) = capped_pair(32 << 10).await;
    let (ids, _renewals) = pair.renewed_attaches_on(ATTACHES, true).await;
    let mut cap = 2 << 10;
    loop {
        reader_tcp.set_cap(cap);
        if renewals_within(renew_budget(&pair, true).await)
            < renewals_within(renew_budget(&pair, false).await)
        {
            break;
        }
        cap += 1;
        assert!(cap < 3 << 10, "the headers never decide the last entry");
    }

    pair.renew_registered();
    let store = pair.store();
    assert!(
        wait_until(T, || store.renewed_ids().len() >= ATTACHES).await,
        "{:?}",
        store.renewals()
    );
    renewed_once(store, &ids);
    assert_eq!(reader_tcp.refused(), 0, "a request passed the cap");
    assert!(
        reader_tcp.largest() + renew_request_len(2) - renew_request_len(1) > cap,
        "no call filled the route: {}",
        reader_tcp.largest()
    );
    assert_eq!(owner_tcp.refused(), 0);
    assert_eq!(pair.renewer().failed(), 0, "a renewal call failed");
}

/// Test 50, the reply way. The owner's route back carries frames of 1 KiB
/// at most, set before the attaches, so each grant states the room that is
/// left. Every attach ends at the owner before the renewals, so each reply
/// names every attach of its call. No reply frame is refused, the fullest
/// reply is within one id of the cap, and the reader marks every attach
/// ended.
#[tokio::test(flavor = "multi_thread")]
async fn renewal_replies_fit_a_small_reply_route() {
    const CAP: usize = 1 << 10;
    const ATTACHES: usize = 60;
    let (pair, owner_tcp, reader_tcp) = capped_pair(32 << 10).await;
    owner_tcp.set_cap(CAP);
    let (ids, _renewals) = pair.renewed_attaches(ATTACHES).await;
    let store = pair.store();
    store
        .clock()
        .advance(store.attach_timeout() + Duration::from_secs(1));

    pair.renew_registered();
    assert!(
        wait_until(T, || pair.renewer().marked_ended() == ATTACHES).await,
        "{} marked ended, calls {:?}",
        pair.renewer().marked_ended(),
        store.renewals()
    );
    renewed_once(store, &ids);
    assert!(store.renewals().len() >= 3, "{:?}", store.renewals());
    assert_eq!(owner_tcp.refused(), 0, "a reply passed the cap");
    let id = serde_json::to_vec(&ids[0]).expect("encode").len() + 1;
    assert!(
        owner_tcp.largest() + id > CAP,
        "no reply filled the route: {}",
        owner_tcp.largest()
    );
    assert_eq!(reader_tcp.refused(), 0);
    assert_eq!(pair.renewer().failed(), 0, "a renewal call failed");
}

/// Test 50, a route that cannot carry one renewal. After the attaches, the
/// reader's route to the owner is capped below a call of one entry. The
/// renewer sends nothing and counts the round: no renewal reaches the
/// owner, and no frame is refused.
#[tokio::test(flavor = "multi_thread")]
async fn a_route_too_small_for_one_renewal_gets_no_call() {
    let (pair, _owner_tcp, reader_tcp) = capped_pair(32 << 10).await;
    let (_ids, _renewals) = pair.renewed_attaches(3).await;
    reader_tcp.set_cap(renew_request_len(1));

    pair.renew_registered();
    assert!(
        wait_until(T, || pair.renewer().unfit() == 1).await,
        "the round was not found unfit"
    );
    assert!(pair.store().renewals().is_empty(), "a renewal went out");
    assert_eq!(reader_tcp.refused(), 0, "a frame passed the cap");
}

/// A read by chunks whose caller left is not renewed, though its transfer has
/// not ended the attach yet: a transfer can wait for a worker of the
/// application, and the renewer does not. The renewals would keep the attach
/// at the owner, and the owner's shutdown, for as long as that wait lasts.
#[tokio::test(flavor = "multi_thread")]
async fn a_chunked_read_whose_caller_left_is_not_renewed() {
    let pair = Pair::connect(tcp_node().await, tcp_node().await);
    let left = Decision::running();
    let (_, _left) = pair.renewed_attaches_of(2, false, &left).await;
    let (ids, _stays) = pair.renewed_attaches(1).await;
    drop(LeaveOnDrop(left));

    pair.renew_registered();
    let store = pair.store();
    assert!(wait_until(T, || !store.renewals().is_empty()).await);
    assert_eq!(store.renewals(), [1]);
    renewed_once(store, &ids);
}

/// A renewal round that sends no call still leaves the task a wake. The
/// route cannot carry one renewal, so the round sends nothing, and no
/// answer comes back to wake the task. Once the route can carry a call
/// again, the next round renews the attach. With no wake, the task slept
/// until the attach lapsed at the owner.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_renewal_round_retries_after_its_route_recovers() {
    let (pair, _owner_tcp, reader_tcp) = capped_pair(32 << 10).await;
    let handle = pair.stage(pattern(16));
    let mut grant = pair.attach(handle, None).await;
    let route = pair.spec(handle).await.route;
    grant.deadline_ms = 1000;
    reader_tcp.set_cap(renew_request_len(1));
    let _renewal = pair
        .renewer()
        .register(handle, route, &grant, &Decision::running());
    assert!(wait_until(T, || pair.renewer().unfit() == 1).await);
    assert!(pair.store().renewed_ids().is_empty());

    reader_tcp.set_cap(32 << 10);
    assert!(
        wait_until(T, || pair.store().renewed_ids().contains(&grant.attach_id)).await,
        "a restored route carried no renewal in the next rounds"
    );
}

/// One reader that reads from owners A and B. Each owner holds its first
/// chunk pull, so both reads stay registered, and no renewal call times
/// out while the test runs: the call deadline is real time, and the test
/// moves only the clocks.
struct Stall {
    a: Pair,
    b: Pair,
    pulls_a: Blocker,
    pulls_b: Blocker,
    data: Bytes,
}

impl Stall {
    async fn new() -> Self {
        let reader = tcp_node().await;
        let a = Pair::connect(tcp_node().await, reader.clone());
        let b = Pair::connect(tcp_node().await, reader);
        a.renewer().set_call_deadline(T * 3);
        let (pulls_a, pulls_b) = (Blocker::default(), Blocker::default());
        for (pair, held) in [(&a, &pulls_a), (&b, &pulls_b)] {
            let held = held.clone();
            pair.store().on_chunk(move |_| held.wait());
        }
        Self {
            a,
            b,
            pulls_a,
            pulls_b,
            data: pattern(2 * DEFAULT_CHUNK_SIZE as usize),
        }
    }

    /// Start a read from each owner, and wait until both pulls are held.
    async fn reads(&self) -> [tokio::task::JoinHandle<Result<ReadOutput, ReadFailure>>; 2] {
        let mut reads = Vec::new();
        for pair in [&self.a, &self.b] {
            let handle = pair.stage(self.data.clone());
            reads.push(pair.spawn_read(handle, Destination::Heap).await);
        }
        let (a, b) = (self.a.store(), self.b.store());
        assert!(
            wait_until(T, || a.chunk_requests() == 1 && b.chunk_requests() == 1).await,
            "a pull did not start"
        );
        reads.try_into().map_err(|_| ()).expect("two reads")
    }

    /// Move the renewal clock and both owners' clocks four steps, past an
    /// attach deadline. B is renewed every step, and A only ever gets its
    /// first call, because a group's next round waits for its last.
    async fn steps(&self, a_took_it: impl Fn() -> bool) {
        let (a, b) = (self.a.store(), self.b.store());
        let step = self.a.renewal_step();
        for i in 1..=4 {
            self.a.renewer().advance(step);
            assert!(
                wait_until(T, || b.renewals().len() >= i).await,
                "B's renewal {i}"
            );
            if i == 1 {
                assert!(wait_until(T, &a_took_it).await, "A's first renewal");
            }
            assert_eq!(a.renewals().len(), 1, "a second call reached A at step {i}");
            a.clock().advance(step);
            b.clock().advance(step);
        }
        assert!(step * 4 > a.attach_timeout());
        assert!(
            !wait_until(Duration::from_millis(200), || a.renewals().len() > 1).await,
            "a second call reached A"
        );
    }

    /// Let both pulls go. B's read completes, and A's read fails
    /// `AttachLapsed`.
    async fn finish(self, reads: [tokio::task::JoinHandle<Result<ReadOutput, ReadFailure>>; 2]) {
        self.pulls_a.open();
        self.pulls_b.open();
        let [read_a, read_b] = reads;
        let failure = read_a.await.expect("A's read task").expect_err("a lapse");
        assert!(
            matches!(failure.error, ReadError::AttachLapsed(_)),
            "{:?}",
            failure.error
        );
        let output = read_b.await.expect("B's read task").expect("B's read");
        assert!(output.into_heap().expect("heap bytes") == self.data);
        // `Unknown` when A's sweep removed the attach first: a chunked
        // attach keeps no receipt.
        let dones = self.a.store().dones();
        assert!(
            matches!(
                dones[..],
                [(ReadOutcome::Abandoned, Verdict::Ended | Verdict::Unknown)]
            ),
            "{dones:?}"
        );
        // B's caller has its bytes before the done leaves.
        let b = self.b.store();
        assert!(
            wait_until(T, || !b.dones().is_empty()).await,
            "B's done never came"
        );
        assert_eq!(b.dones(), [(ReadOutcome::Chunks, Verdict::Alive)]);
        assert_eq!(self.a.renewer().spawned(), 1, "more than one renewal task");
    }
}

/// Test 51, a stall before the renewal. Owner A holds every renewal at
/// admission. B keeps its attach alive through four steps, while A's
/// attach passes its deadline. Released, A answers that its attach ended,
/// which stops A's read before its next pull.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_renewal_held_at_admission_holds_up_only_its_owner() {
    let stall = Stall::new().await;
    let held = Blocker::default();
    stall.a.store().on_renew({
        let held = held.clone();
        move |_| held.wait()
    });
    let reads = stall.reads().await;
    let a = stall.a.store();
    stall.steps(|| a.renewals().len() == 1).await;

    held.open();
    let renewer = stall.a.renewer();
    assert!(
        wait_until(T, || renewer.marked_ended() == 1).await,
        "A's Ended never came back"
    );
    let a = Arc::clone(stall.a.store());
    stall.finish(reads).await;
    assert_eq!(a.chunk_requests(), 1, "A's read pulled after Ended");
}

/// Test 51, a stall after the renewal. Owner A renews the first call and
/// holds its reply, and holds any later call at admission. B keeps its
/// attach alive through four steps, while A's attach passes the deadline
/// that renewal set. Released, the reply names nothing ended, and it
/// cannot revive the attach: A's read pulls again, A refuses the pull, and
/// the done says the attach is gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_renewal_reply_held_at_the_owner_cannot_revive_its_attach() {
    let stall = Stall::new().await;
    let (replied, admitted) = (Blocker::default(), Blocker::default());
    let renewed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    stall.a.store().on_renew({
        let admitted = admitted.clone();
        move |store| {
            if store.renewals().len() > 1 {
                admitted.wait();
            }
        }
    });
    stall.a.store().on_renewed({
        let (replied, renewed) = (replied.clone(), Arc::clone(&renewed));
        move |_| {
            if !renewed.swap(true, Ordering::SeqCst) {
                replied.wait();
            }
        }
    });
    let reads = stall.reads().await;
    stall.steps(|| renewed.load(Ordering::SeqCst)).await;

    // The reply is taken in before the group's next call goes out.
    replied.open();
    let a = Arc::clone(stall.a.store());
    assert!(
        wait_until(T, || a.renewals().len() == 2).await,
        "A's reply never came back"
    );
    assert_eq!(stall.a.renewer().marked_ended(), 0);
    stall.finish(reads).await;
    assert_eq!(a.chunk_requests(), 2, "A's read did not pull again");
    admitted.open();
}

/// An owner that keeps receipts for [`SHORT_WINDOW`], and a reader on TCP
/// behind a [`Capped`], so a test can lose its dones.
async fn lossy_pair() -> (Pair, Arc<Capped>) {
    let owner = crate::Velo::builder()
        .add_transport(tcp_transport())
        .rendezvous_receipt_window(SHORT_WINDOW)
        .build()
        .await
        .unwrap();
    let reader_tcp = Capped::new(tcp_transport());
    let reader = crate::Velo::builder()
        .add_transport(reader_tcp.clone())
        .build()
        .await
        .unwrap();
    (Pair::connect(owner, reader), reader_tcp)
}

/// A take by chunks returns before the owner drops its reference, and the
/// migration table says so. The owner holds the done, the take returns its
/// bytes, and the reference is still held until the done goes through.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_take_migration_accounts_for_an_unacknowledged_chunk_release() {
    let pair = tcp_pair().await;
    let anchor = pair.owner.data_anchor(Bytes::from_static(b"chunks"));
    let handle = anchor.handle();
    let owned = anchor.hand_off(REF_TTL);
    let reference = owned.ref_id();
    drop(anchor);
    let gate = Blocker::default();
    pair.store().on_done_request({
        let gate = gate.clone();
        move |_| gate.wait()
    });
    let data = tokio::time::timeout(T, pair.reader.take(owned).bytes())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&data[..], b"chunks");
    assert!(pair.store().holds_ref(handle.id(), reference));
    gate.open();
    assert!(wait_until(T, || !pair.store().holds_ref(handle.id(), reference)).await);

    let guide = include_str!("../../../../../docs/src/guides/migrate-rendezvous-holds.md");
    let row = guide
        .lines()
        .find(|line| line.contains("velo.take(owned).bytes().await?") && line.starts_with('|'))
        .unwrap();
    assert!(
        !row.contains("once the owner confirms") || row.to_lowercase().contains("chunk"),
        "the migration table promises owner confirmation on this chunk-only path"
    );
}

/// Test 25, a done that arrives after the attach deadline. A take by
/// chunks got every chunk, each under a live attach, so its done drops the
/// reference even though the attach ended before the done arrived. With
/// no other reference, the anchor goes long before that reference's own
/// deadline. The verdict is `Ended`, or `Unknown` when the sweep removed
/// the attach first: a chunked attach keeps no receipt.
#[tokio::test(flavor = "multi_thread")]
async fn a_late_done_for_a_complete_chunk_take_still_drops_its_reference() {
    let pair = tcp_pair().await;
    let data = pattern(2 * DEFAULT_CHUNK_SIZE as usize);
    let handle = pair.stage(data.clone());
    let refs = pair.hand_off(handle, 1);
    let store = pair.store();
    store.on_done_request(|store| {
        store
            .clock()
            .advance(store.attach_timeout() + Duration::from_secs(1));
    });

    let spec = pair.take_spec(handle, refs[0]).await;
    let output = pair
        .read_spec(spec, Destination::Heap)
        .await
        .expect("the take");
    assert!(output.into_heap().expect("heap bytes") == data);
    assert!(
        wait_until(T, || !store.dones().is_empty()).await,
        "no done reached the owner"
    );
    let dones = store.dones();
    assert!(
        matches!(
            dones[..],
            [(ReadOutcome::Chunks, Verdict::Ended | Verdict::Unknown)]
        ),
        "{dones:?}"
    );
    assert!(
        wait_until(T, || !store.holds_anchor(handle.id())).await,
        "the anchor outlived the take"
    );
    assert!(store.attach_timeout() * 2 < REF_TTL);
}

/// Test 25, a pull refused in the middle of a take. The owner's clock
/// passes the attach deadline once the first chunk is taken, so the second
/// pull is refused. The take fails `AttachLapsed` and keeps its reference,
/// so a retry can succeed.
#[tokio::test(flavor = "multi_thread")]
async fn a_chunk_take_whose_pull_is_refused_keeps_its_reference() {
    let pair = tcp_pair().await;
    let handle = pair.stage(pattern(3 * DEFAULT_CHUNK_SIZE as usize));
    let refs = pair.hand_off(handle, 1);
    let store = pair.store();
    let first = Arc::new(std::sync::atomic::AtomicBool::new(true));
    store.on_chunk({
        let first = Arc::clone(&first);
        move |store| {
            if first.swap(false, Ordering::SeqCst) {
                store
                    .clock()
                    .advance(store.attach_timeout() + Duration::from_secs(1));
            }
        }
    });

    let spec = pair.take_spec(handle, refs[0]).await;
    let failure = pair
        .read_spec(spec, Destination::Heap)
        .await
        .expect_err("a lapse");
    assert!(
        matches!(failure.error, ReadError::AttachLapsed(h) if h == handle),
        "{:?}",
        failure.error
    );
    assert_eq!(store.chunk_requests(), 2);
    let dones = store.dones();
    assert!(
        matches!(
            dones[..],
            [(ReadOutcome::Abandoned, Verdict::Ended | Verdict::Unknown)]
        ),
        "{dones:?}"
    );
    assert!(
        store.holds_ref(handle.id(), refs[0]),
        "the take gave up its reference"
    );
}

/// Test 46, a lost release. A take by chunks has its bytes before its done
/// is answered. Its first done is lost on the way, and the attach expires
/// at the owner while the reference lives. The retry, sent once the first
/// got no answer, drops exactly the take's reference, because the owner
/// drops the reference of a done that says every chunk arrived even after
/// its attach ended. The anchor's other reference stays.
#[tokio::test(flavor = "multi_thread")]
async fn a_lost_release_is_sent_again_and_drops_only_its_reference() {
    let (pair, reader_tcp) = lossy_pair().await;
    let data = pattern(2 * DEFAULT_CHUNK_SIZE as usize);
    let handle = pair.stage(data.clone());
    let refs = pair.hand_off(handle, 2);
    reader_tcp.lose_dones(1);

    let spec = pair.take_spec(handle, refs[0]).await;
    let output = pair
        .read_spec(spec, Destination::Heap)
        .await
        .expect("the take");
    assert!(output.into_heap().expect("heap bytes") == data);
    assert!(
        wait_until(T, || reader_tcp.lost() == 1).await,
        "the first done was not lost"
    );
    let store = pair.store();
    store
        .clock()
        .advance(store.attach_timeout() + Duration::from_secs(1));
    let _ = store.sweep_holds(store.clock().now());

    assert!(
        wait_until(T, || !store.dones().is_empty()).await,
        "the retry never reached the owner"
    );
    let dones = store.dones();
    assert!(
        matches!(
            dones[..],
            [(ReadOutcome::Chunks, Verdict::Ended | Verdict::Unknown)]
        ),
        "{dones:?}"
    );
    assert!(
        !store.holds_ref(handle.id(), refs[0]),
        "the take's reference stayed"
    );
    assert!(
        store.holds_ref(handle.id(), refs[1]),
        "the other reference went"
    );
}

/// Test 46, both attempts lost. The take still has its bytes, and its
/// reference ends at its own deadline, which frees the anchor.
#[tokio::test(flavor = "multi_thread")]
async fn a_release_lost_twice_leaves_the_reference_to_its_deadline() {
    let (pair, reader_tcp) = lossy_pair().await;
    let data = pattern(2 * DEFAULT_CHUNK_SIZE as usize);
    let handle = pair.stage(data.clone());
    let refs = pair.hand_off(handle, 1);
    reader_tcp.lose_dones(2);

    let spec = pair.take_spec(handle, refs[0]).await;
    let output = pair
        .read_spec(spec, Destination::Heap)
        .await
        .expect("the take");
    assert!(output.into_heap().expect("heap bytes") == data);
    assert!(
        wait_until(T, || reader_tcp.lost() == 2).await,
        "the retry was not sent"
    );
    let store = pair.store();
    assert!(store.dones().is_empty(), "{:?}", store.dones());
    assert!(store.holds_ref(handle.id(), refs[0]));

    store.clock().advance(REF_TTL + Duration::from_secs(1));
    let _ = store.sweep_holds(store.clock().now());
    assert!(
        wait_until(T, || !store.holds_anchor(handle.id())).await,
        "the anchor outlived its reference"
    );
}

mod application_stopped;

#[cfg(all(target_os = "linux", feature = "ucx"))]
mod over_ucx {
    use super::*;

    use std::collections::VecDeque;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use futures::future::BoxFuture;
    use prometheus::Registry;
    use tokio::sync::watch;

    use crate::observability::VeloMetrics;
    use crate::observability::test_helpers::MetricSnapshot;
    use crate::rendezvous::ReaderSeam;
    use crate::rendezvous::handlers::reply_header_len;
    use crate::rendezvous::pinned::PinnedSlot;
    use crate::rendezvous::protocol::ArenaMeta;
    use crate::rendezvous::rdma::backend::BackendRegion;
    use crate::rendezvous::rdma::{
        BackendGet, Keepalive, PinnedBuf, RdmaBackend, RdmaConfig, RdmaError, RdmaRendezvousConfig,
    };
    use crate::rendezvous::store::holds::new_hold_id;
    use crate::transports::address::WorkerAddressBuilder;
    use crate::transports::ucx::{UcxTransport, UcxTransportBuilder};

    /// The arena of each instance: room for a few anchors and buffers.
    const ARENA: u64 = 4 << 20;

    fn ucx_transport() -> Arc<UcxTransport> {
        ucx_transport_with(|builder| builder)
    }

    fn ucx_transport_with(
        configure: impl FnOnce(UcxTransportBuilder) -> UcxTransportBuilder,
    ) -> Arc<UcxTransport> {
        Arc::new(
            configure(
                UcxTransportBuilder::new()
                    .tls("tcp")
                    .allow_software_rma(true),
            )
            .build()
            .expect("build ucx transport"),
        )
    }

    async fn ucx_node(metrics: Option<Arc<VeloMetrics>>, config: RdmaConfig) -> crate::Velo {
        ucx_node_with(metrics, config, |builder| builder).await
    }

    /// As `ucx_node`, with the builder changed by `configure`.
    async fn ucx_node_with(
        metrics: Option<Arc<VeloMetrics>>,
        config: RdmaConfig,
        configure: impl FnOnce(crate::VeloBuilder) -> crate::VeloBuilder,
    ) -> crate::Velo {
        let mut builder = configure(
            crate::Velo::builder()
                .add_ucx_transport(ucx_transport())
                .rdma_config(config)
                .rdma_arena_bytes(ARENA),
        );
        if let Some(metrics) = metrics {
            builder = builder.metrics(metrics);
        }
        builder.build().await.expect("build velo")
    }

    /// Two UCX instances, and the registry the owner's metrics go to.
    async fn ucx_pair() -> (Pair, Registry) {
        ucx_pair_with(RdmaConfig::default()).await
    }

    /// A node whose calls go over `control`, and whose RDMA goes over
    /// `ucx`. Control is added first, so it is the primary transport.
    async fn split_node(
        control: Arc<dyn velo_ext::Transport>,
        ucx: Arc<UcxTransport>,
        metrics: Option<Arc<VeloMetrics>>,
    ) -> crate::Velo {
        let mut builder = crate::Velo::builder()
            .add_transport(control)
            .add_ucx_transport(ucx)
            .rdma_arena_bytes(ARENA);
        if let Some(metrics) = metrics {
            builder = builder.metrics(metrics);
        }
        builder.build().await.expect("build velo")
    }

    /// Metrics for an owner, and the registry they go to.
    fn owner_metrics() -> (Arc<VeloMetrics>, Registry) {
        let registry = Registry::new();
        let metrics = Arc::new(VeloMetrics::register(&registry).expect("register metrics"));
        (metrics, registry)
    }

    /// Two UCX instances, the reader built with `reader`.
    async fn ucx_pair_with(reader: RdmaConfig) -> (Pair, Registry) {
        let registry = Registry::new();
        let metrics = Arc::new(VeloMetrics::register(&registry).expect("register metrics"));
        let owner = ucx_node(Some(metrics), RdmaConfig::default()).await;
        let pair = Pair::connect(owner, ucx_node(None, reader).await);
        (pair, registry)
    }

    /// As `ucx_pair`, with bounce buffers off at the reader, so a reader
    /// whose arena is full reads by chunks.
    async fn ucx_pair_without_bounce() -> (Pair, Registry) {
        let (metrics, registry) = owner_metrics();
        let owner = ucx_node(Some(metrics), RdmaConfig::default()).await;
        let reader = ucx_node_with(None, RdmaConfig::default(), |builder| {
            builder.rdma_bounce_buffers(0)
        })
        .await;
        (Pair::connect(owner, reader), registry)
    }

    /// Arena paths the owner answered with, from `velo_rendezvous_rdma_path_total`.
    fn arena_answers(registry: &Registry) -> f64 {
        paths(registry, "ok")
    }

    /// Paths the owner recorded for `reason`.
    fn paths(registry: &Registry, reason: &str) -> f64 {
        MetricSnapshot::from_registry(registry)
            .counter_sum("velo_rendezvous_rdma_path_total", &[("reason", reason)])
    }

    fn offer() -> RdmaOffer {
        RdmaOffer {
            backends: vec!["ucx".to_string()],
            bounce: false,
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
        /// Fail at once, and write nothing.
        Fail,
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
        /// The most GETs posted and not yet answered, at any post.
        max_open: AtomicUsize,
        /// Name a connection that is not the peer's in each `endpoint` answer.
        stale_endpoint: bool,
        /// Each `endpoint` call waits at this gate, when there is one.
        endpoint_gate: parking_lot::Mutex<Option<Gate>>,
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
                max_open: AtomicUsize::new(0),
                stale_endpoint,
                endpoint_gate: parking_lot::Mutex::default(),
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

        /// The most GETs that were posted and not yet answered at once.
        fn max_open(&self) -> usize {
            self.max_open.load(Ordering::SeqCst)
        }

        /// Hold every later `endpoint` call at `gate`.
        fn hold_endpoint(&self, gate: Gate) {
            *self.endpoint_gate.lock() = Some(gate);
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
                Step::Fail => Err(RdmaError::Backend(
                    "the fake NIC failed the GET".to_string(),
                )),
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
            let open = index + 1 - self.answers.lock().len();
            self.max_open.fetch_max(open, Ordering::SeqCst);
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
            let gate = self.endpoint_gate.lock().clone();
            Box::pin(async move {
                if let Some(gate) = gate {
                    gate.wait().await;
                }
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

    /// A `get` cuts or checks its destination before it looks up the owner,
    /// so each refusal that `pinned` and `write_into` promise "before any
    /// call" comes before a call to discovery too. The discovery here fails
    /// every lookup, and no node knows the owner: a read that looked the
    /// owner up first would end with that failure instead. The refusals are
    /// a pinned read with no arena, a pinned read with no room, and a writer
    /// from another instance or shorter than the handle. Each writer comes
    /// back.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_get_refuses_its_destination_before_it_looks_up_the_owner() {
        struct FailingDiscovery;
        impl crate::discovery::PeerDiscovery for FailingDiscovery {
            fn discover_by_worker_id(
                &self,
                _: velo_ext::WorkerId,
            ) -> BoxFuture<'_, anyhow::Result<velo_ext::PeerInfo>> {
                Box::pin(async { Err(anyhow::anyhow!("discovery was asked")) })
            }
            fn discover_by_instance_id(
                &self,
                _: InstanceId,
            ) -> BoxFuture<'_, anyhow::Result<velo_ext::PeerInfo>> {
                Box::pin(async { Err(anyhow::anyhow!("discovery was asked")) })
            }
        }

        let no_arena = crate::Velo::builder()
            .add_transport(tcp_transport())
            .discovery(Arc::new(FailingDiscovery) as _)
            .build()
            .await
            .expect("build velo");
        let reader = crate::Velo::builder()
            .add_ucx_transport(ucx_transport())
            .rdma_arena_bytes(ARENA)
            .discovery(Arc::new(FailingDiscovery) as _)
            .build()
            .await
            .expect("build velo");
        let other = ucx_node(None, RdmaConfig::default()).await;
        let len = 64 << 10;
        let unknown = || DataHandle::new(InstanceId::new_v4(), new_anchor_id(), len as u64);

        let error = tokio::time::timeout(T, no_arena.get(unknown()).pinned())
            .await
            .expect("the read ended")
            .expect_err("no arena");
        assert!(
            matches!(
                error,
                ReadError::Destination {
                    reason: "this instance has no arena",
                    ..
                }
            ),
            "{error:#}"
        );

        // Cut the two writers first, then take the rest of the arena.
        let foreign = registry_of(&other).alloc_pinned(len).unwrap();
        let short = registry_of(&reader).alloc_pinned(len - 1).unwrap();
        let mut taken = Vec::new();
        while let Ok(buf) = registry_of(&reader).alloc_pinned(len) {
            taken.push(buf);
        }
        let error = tokio::time::timeout(T, reader.get(unknown()).pinned())
            .await
            .expect("the read ended")
            .expect_err("no room");
        assert!(
            matches!(error, ReadError::ArenaFull { requested } if requested == len as u64),
            "{error:#}"
        );

        for (buf, reason) in [
            (foreign, "the writer is not from this instance's arena"),
            (short, "the writer is shorter than the handle"),
        ] {
            let write = reader.get(unknown()).write_into(PinnedWriter::new(buf));
            let failure = tokio::time::timeout(T, write)
                .await
                .expect("the read ended")
                .expect_err("refused");
            assert!(
                matches!(failure.error, ReadError::Destination { reason: r, .. } if r == reason),
                "{:#}",
                failure.error
            );
            assert!(failure.writer.is_some(), "the writer did not come back");
        }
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

    /// A read that times out before its attach is granted gives its writer
    /// back. No GET can have written it, so the caller can use it again.
    /// The transfer took the writer when it started, and the caller lost
    /// it with the timeout.
    #[tokio::test(flavor = "current_thread")]
    async fn a_timeout_before_attach_returns_the_unused_writer() {
        let (pair, _registry) = ucx_pair().await;
        let handle = pair.stage(pattern(4096));
        let dest = pair.reader.alloc_pinned_writer(4096).await.unwrap();
        pair.reader
            .inner
            .rendezvous_manager
            .set_attach_delay(Duration::from_secs(60));
        tokio::time::pause();

        let read = pair
            .reader
            .get(handle)
            .timeout(Duration::from_secs(1))
            .write_into(dest);
        tokio::pin!(read);
        assert!(futures::poll!(&mut read).is_pending());
        tokio::time::advance(Duration::from_secs(2)).await;
        let failure = read.await.unwrap_err();
        assert!(matches!(failure.error, ReadError::TimedOut(h) if h == handle));
        assert_eq!(pair.store().attach_requests(), 0);
        assert!(
            failure.writer.is_some(),
            "no GET could have acquired this writer"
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

    /// A writer that comes back with an error holds none of the bytes the
    /// owner did not confirm. After `Ended` the GET's range may hold another
    /// payload's bytes, so the read sets it to zero before it gives the
    /// writer back.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_ended_verdict_zeroes_the_read_in_a_returned_writer() {
        let (pair, _registry) = ucx_pair().await;
        let data = pattern(256 << 10);
        let handle = pair.stage_pinned(&data);
        let dest = PinnedWriter::new(writer(&pair.reader, data.len(), 0x5A));
        pair.store().on_done_request(|store| {
            store
                .clock()
                .advance(store.attach_timeout() + Duration::from_secs(1));
        });

        let failure = pair.reader.get(handle).write_into(dest).await.unwrap_err();
        assert!(matches!(failure.error, ReadError::AttachLapsed(h) if h == handle));
        assert_eq!(pair.store().dones(), [(ReadOutcome::Read, Verdict::Ended)]);
        let writer = failure.writer.expect("the settled writer comes back");
        assert!(
            writer.iter().all(|&b| b == 0),
            "the failed read gave back bytes through its error"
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
    /// the GET lets go, pulls no chunk, and sends an abandoned done. The
    /// writer comes back with the read's range set to zero, because the GET
    /// may have written part of it.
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
        assert!(back.iter().all(|&b| b == 0), "the writer was not cleared");
        assert_eq!(pair.store().chunk_requests(), 0, "a chunk was pulled");
        assert_eq!(pair.dones(1).await[0].0, ReadOutcome::Abandoned);
    }

    /// A chunk read into a writer that stops partway gives the writer back
    /// with the read's range set to zero, as a read by GETs does. The first
    /// pull waits at the owner while its clock passes the attach's
    /// deadline, so the second pull is refused. The reader has bounce
    /// buffers off, so the heap anchor is read by chunks.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_chunk_read_that_stops_zeroes_its_writer() {
        let (pair, _registry) = ucx_pair_without_bounce().await;
        let len = 2 * DEFAULT_CHUNK_SIZE as usize + 1;
        let handle = pair.stage(pattern(len));
        let store = pair.store();
        let held = Blocker::default();
        store.on_chunk({
            let held = held.clone();
            move |_| held.wait()
        });
        let dest = PinnedWriter::new(writer(&pair.reader, len, 0x5A));

        let read = pair.spawn_read(handle, Destination::Writer(dest)).await;
        assert!(
            wait_until(T, || store.chunk_requests() == 1).await,
            "no pull"
        );
        store
            .clock()
            .advance(store.attach_timeout() + Duration::from_secs(1));
        held.open();

        let failure = read.await.expect("the read task").expect_err("a lapse");
        assert_eq!(store.chunk_requests(), 2, "{:?}", failure.error);
        let back = failure.writer.expect("the writer came back");
        assert!(
            back.iter().all(|&b| b == 0),
            "the writer kept part of the read"
        );
    }

    /// Test 23, the rest. A heap read whose arena is full before the read
    /// offers nothing. One whose arena fills after the owner answered with
    /// an arena place cannot cut its landing buffer. Both complete by chunks
    /// under one attach, with no GET.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_read_with_the_arena_full_completes_by_chunks_under_one_attach() {
        let (pair, registry) = ucx_pair_without_bounce().await;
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

    /// Test 19, the reader half. The reader registers the owner's id again
    /// with the owner's TCP address and another worker's UCX address, as it
    /// would see a restarted owner, while control still reaches the owner
    /// over TCP. The owner answers an arena place under its own incarnation.
    /// The reader's worker refuses the GET before it posts, and the read
    /// goes by chunks under the same attach.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_read_from_an_owner_registered_under_another_incarnation_goes_by_chunks() {
        let (metrics, registry) = owner_metrics();
        let reader_ucx = ucx_transport();
        let owner = split_node(tcp_transport(), ucx_transport(), Some(metrics)).await;
        let reader = split_node(tcp_transport(), Arc::clone(&reader_ucx), None).await;
        let pair = Pair::connect(owner, reader);
        let decoy = ucx_node(None, RdmaConfig::default()).await;
        let data = pattern(256 << 10);
        let handle = pair.stage_pinned(&data);
        let nic = FakeNic::install(&pair.reader, 1, []);

        assert!(pair.read_heap(handle).await == data, "the read before");
        assert!(nic.answers()[0].1.is_ok(), "{:?}", nic.answers());

        let owner_info = pair.owner.peer_info();
        let ucx_key = velo_ext::Transport::key(&*reader_ucx);
        let mut address = WorkerAddressBuilder::new();
        for key in owner_info
            .worker_address()
            .available_transports()
            .expect("the owner's transports")
        {
            let from = if key == ucx_key {
                decoy.peer_info()
            } else {
                owner_info.clone()
            };
            let entry = from
                .worker_address()
                .get_entry(&key)
                .expect("an address")
                .expect("an entry for the transport");
            address
                .add_entry(key.as_str(), entry)
                .expect("add the entry");
        }
        let restarted = owner_info.with_worker_address(address.build().expect("an address"));
        pair.reader
            .register_peer(restarted)
            .expect("register the owner again");

        assert!(pair.read_heap(handle).await == data, "the read after");
        let answers = nic.answers();
        assert_eq!(answers.len(), 2, "{answers:?}");
        assert!(
            matches!(&answers[1].1, Err(RdmaError::Backend(m))
                if m.contains("not registered under the incarnation")),
            "{answers:?}"
        );
        // The register retired the endpoint to the owner, and the refused
        // GET made none toward the decoy.
        assert!(
            wait_until(T, || reader_ucx.eps_open() == 0).await,
            "{} endpoints open",
            reader_ucx.eps_open()
        );
        assert_eq!(arena_answers(&registry), 2.0);
        assert_eq!(pair.store().attach_requests(), 2);
        assert_eq!(
            pair.dones(2).await,
            [(ReadOutcome::Read, Verdict::Alive); 2]
        );
    }

    /// Test 20. Two reads of two segments, with an idle close of the
    /// reader's endpoint between them, both succeed: the second read makes a
    /// new endpoint. Each GET unpacks its key once and destroys it once.
    #[tokio::test(flavor = "multi_thread")]
    async fn reads_on_either_side_of_an_idle_close_both_succeed() {
        const IDLE: Duration = Duration::from_secs(2);
        let reader_ucx = ucx_transport_with(|builder| builder.ep_idle_timeout(Some(IDLE)));
        let owner = split_node(tcp_transport(), ucx_transport(), None).await;
        let reader = split_node(tcp_transport(), Arc::clone(&reader_ucx), None).await;
        reader_ucx.freeze_reaper_clock();
        let pair = Pair::connect(owner, reader);
        let data = pattern(300_001);
        let handle = pair.stage_pinned(&data);
        let nic = FakeNic::install(&pair.reader, 2, []);

        assert!(pair.read_heap(handle).await == data, "the first read");
        assert_eq!(reader_ucx.eps_open(), 1);
        let closed = reader_ucx.eps_closed_idle();
        reader_ucx.advance_reaper_clock(IDLE * 2).await;
        assert!(
            wait_until(T, || reader_ucx.eps_closed_idle() > closed).await,
            "the endpoint was never closed idle"
        );
        assert_eq!(reader_ucx.eps_open(), 0);

        assert!(pair.read_heap(handle).await == data, "the second read");
        assert_eq!(nic.endpoint_calls(), 2);
        let posted = nic.posted();
        assert_eq!(posted.len(), 4, "{posted:?}");
        assert_ne!(
            posted[0].endpoint, posted[2].endpoint,
            "the second read went over the closed endpoint"
        );
        assert!(nic.answers().iter().all(|(_, answer)| answer.is_ok()));
        assert!(
            wait_until(T, || reader_ucx.rkey_counts() == (4, 4)).await,
            "unpacked and destroyed: {:?}",
            reader_ucx.rkey_counts()
        );
    }

    /// Test 49, the transport half. The owner's reply route is capped
    /// between the size of an arena answer that carries the arena and the
    /// size of a chunked answer. The owner answers by chunks the size of the
    /// room: each chunk's reply fills the route, and none passes it. The
    /// control, the same read before the cap, gets an arena place.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_reply_route_too_small_for_the_arena_answer_is_read_by_chunks() {
        let (metrics, registry) = owner_metrics();
        let capped = Capped::new(tcp_transport());
        let owner = split_node(
            Arc::clone(&capped) as Arc<dyn velo_ext::Transport>,
            ucx_transport(),
            Some(metrics),
        )
        .await;
        let reader = split_node(tcp_transport(), ucx_transport(), None).await;
        let pair = Pair::connect(owner, reader);
        let len = 64 << 10;
        let data = pattern(len);
        let (handle, addr, meta) = pair.stage_pinned_at(&data);

        assert!(
            pair.read_heap(handle).await == data,
            "the read before the cap"
        );
        assert_eq!(arena_answers(&registry), 1.0);

        // The answers as the owner sizes them, with a three-digit chunk size.
        let store = pair.store();
        let millis = |d: Duration| u64::try_from(d.as_millis()).unwrap_or(u64::MAX);
        let answer_len = |place: Place| {
            let grant = AttachGrant {
                attach_id: new_hold_id(),
                deadline_ms: millis(store.attach_timeout()),
                receipt_window_ms: millis(store.receipt_window()),
                len: len as u64,
                chunk_size: 999,
                place,
            };
            serde_json::to_vec(&Answer::<&AttachGrant>::Ok(&grant))
                .expect("encode the answer")
                .len()
        };
        let chunked = answer_len(Place::Chunked);
        let arena = answer_len(Place::Arena {
            offset: addr - meta.base,
            incarnation: pair.owner_incarnation(),
            arena: Some(meta),
        });
        let room = (chunked + arena) / 2;
        assert!(
            chunked + 32 < room && room + 32 < arena,
            "chunked {chunked}, arena {arena}"
        );
        // The reader asks for the arena again.
        pair.cache().forget(handle.owner());
        let cap = room + reply_header_len(None).expect("a header length");
        capped.set_cap(cap);

        let grant = pair.attach(handle, Some(offer())).await;
        assert_eq!(grant.place, Place::Chunked);
        pair.done(handle, &grant, ReadOutcome::Abandoned).await;

        assert!(
            pair.read_heap(handle).await == data,
            "the read under the cap"
        );
        assert_eq!(capped.refused(), 0, "a reply passed the cap");
        assert_eq!(capped.largest(), cap, "no chunk filled the route");
        assert_eq!(arena_answers(&registry), 1.0);
        assert_eq!(paths(&registry, "route_too_small"), 2.0);
    }

    /// Test 30. One renewal task serves many reads at once, and one call
    /// renews them all. The GETs wait at a gate, so the reads overlap: a
    /// task that left between two reads and came back for the next would
    /// count twice. Once the last read ends the task leaves, and the next
    /// read starts a new one.
    #[tokio::test(flavor = "multi_thread")]
    async fn one_renewal_task_serves_many_reads() {
        const READS: usize = 6;
        let (pair, _registry) = ucx_pair().await;
        let gate = Gate::new();
        let nic = FakeNic::install(
            &pair.reader,
            1,
            (0..READS).map(|_| Step::ForwardAfter(gate.clone())),
        );
        let data: Vec<Bytes> = (0..READS).map(|i| pattern((64 << 10) + i)).collect();
        let mut reads = Vec::new();
        for bytes in &data {
            let handle = pair.stage_pinned(bytes);
            reads.push(pair.spawn_read(handle, Destination::Heap).await);
        }
        let renewer = pair.renewer();
        assert!(wait_until(T, || nic.posted().len() == READS).await);
        assert_eq!(renewer.live(), READS);
        assert_eq!(renewer.spawned(), 1);

        renewer.advance(pair.renewal_step());
        assert!(
            wait_until(T, || pair.store().renewals().contains(&READS)).await,
            "{:?}",
            pair.store().renewals()
        );
        gate.open();
        for (read, bytes) in reads.into_iter().zip(&data) {
            let output = read.await.expect("the read task").expect("the read");
            assert!(output.into_heap().expect("heap bytes") == *bytes);
        }
        assert_eq!(renewer.live(), 0);
        assert!(
            wait_until(T, || !renewer.running()).await,
            "the task stayed with nothing to renew"
        );

        let handle = pair.stage_pinned(&data[0]);
        assert!(pair.read_heap(handle).await == data[0]);
        assert_eq!(renewer.spawned(), 2);
    }

    /// Test 31. A read held past several attach deadlines completes with
    /// `Alive` while its renewals run. Both clocks move in steps longer than
    /// the renewal interval and shorter than half the deadline. Each step
    /// waits until its renewal reached the owner before the owner's clock
    /// moves: a renewal late on a loaded host is waited for, not lost.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_read_held_past_several_attach_deadlines_completes() {
        let (pair, _registry) = ucx_pair().await;
        let data = pattern(256 << 10);
        let handle = pair.stage_pinned(&data);
        let gate = Gate::new();
        let nic = FakeNic::install(&pair.reader, 1, [Step::ForwardAfter(gate.clone())]);
        let read = pair.spawn_read(handle, Destination::Heap).await;
        assert!(wait_until(T, || nic.posted().len() == 1).await);

        let store = pair.store();
        let step = pair.renewal_step();
        let steps = 8;
        assert!(step * steps > store.attach_timeout() * 3);
        for renewals in 1..=steps as usize {
            pair.renewer().advance(step);
            assert!(
                wait_until(T, || store.renewals().len() >= renewals).await,
                "renewal {renewals} never reached the owner"
            );
            store.clock().advance(step);
        }
        gate.open();

        let output = read.await.expect("the read task").expect("the read");
        assert!(output.into_heap().expect("heap bytes") == data);
        assert_eq!(store.dones(), [(ReadOutcome::Read, Verdict::Alive)]);
    }

    /// Test 12. A renewal answer `Ended` that arrives after the read marked
    /// its attach finishing does not fail the read: the done's `Alive`
    /// decides. Hooks at the owner force the order. The renewal leaves while
    /// the attach is live and waits at the owner until the done has
    /// committed, so it answers `Ended`. The done's answer waits until the
    /// reader has taken in that `Ended`, and the reader ignores it.
    ///
    /// Two handlers wait in sync hooks at once, so the runtime has workers
    /// to spare.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_late_renewal_ended_does_not_fail_a_confirmed_read() {
        let (pair, _registry) = ucx_pair().await;
        let data = pattern(256 << 10);
        let handle = pair.stage_pinned(&data);
        let get = Gate::new();
        let nic = FakeNic::install(&pair.reader, 1, [Step::ForwardAfter(get.clone())]);
        let store = pair.store();
        let renewal_held = Blocker::default();
        let done_held = Blocker::default();
        store.on_renew({
            let held = renewal_held.clone();
            move |_| held.wait()
        });
        store.on_done({
            let held = done_held.clone();
            move |_| held.wait()
        });

        let read = pair.spawn_read(handle, Destination::Heap).await;
        assert!(wait_until(T, || nic.posted().len() == 1).await);
        let renewer = pair.renewer();
        renewer.advance(pair.renewal_step());
        assert!(
            wait_until(T, || store.renewals().len() == 1).await,
            "no renewal reached the owner"
        );
        get.open();
        assert!(
            wait_until(T, || store.dones().len() == 1).await,
            "no done committed"
        );
        renewal_held.open();
        assert!(
            wait_until(T, || renewer.ignored() == 1).await,
            "the reader never took in the late Ended"
        );
        done_held.open();

        let output = read.await.expect("the read task").expect("the read");
        assert!(output.into_heap().expect("heap bytes") == data);
        assert_eq!(store.dones(), [(ReadOutcome::Read, Verdict::Alive)]);
        assert_eq!(renewer.marked_ended(), 0);
    }

    /// Two UCX instances. The owner keeps receipts for `receipt_window`.
    async fn ucx_pair_window(receipt_window: Duration) -> Pair {
        let owner = crate::Velo::builder()
            .add_ucx_transport(ucx_transport())
            .rdma_arena_bytes(ARENA)
            .rendezvous_receipt_window(receipt_window)
            .build()
            .await
            .expect("build velo");
        Pair::connect(owner, ucx_node(None, RdmaConfig::default()).await)
    }

    /// A hook that holds the owner's first done reply at `replies`, and
    /// lets every later one go.
    fn hold_first_reply(replies: &Blocker) -> impl Fn(&DataStore) + Send + Sync + 'static {
        let replies = replies.clone();
        let seen = AtomicUsize::new(0);
        move |_| {
            if seen.fetch_add(1, Ordering::SeqCst) == 0 {
                replies.wait();
            }
        }
    }

    /// Test 45, a lost verdict replayed. The owner commits the take's done
    /// and holds its first reply until the retry is answered. The retry, the
    /// same request inside the receipt window, gets the verdict the owner
    /// committed, and the take returns its bytes. The owner dropped the
    /// take's reference once, and the other reference stays. A renewal held
    /// at the owner from before the done gets `Ended` once let go, and the
    /// renewer ignores it. Its call deadline is set long, so it cannot time
    /// out while it is held.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_lost_verdict_is_replayed_to_the_retry() {
        let pair = ucx_pair_window(SHORT_WINDOW).await;
        let data = pattern(64 << 10);
        let handle = pair.stage_pinned(&data);
        let refs = pair.hand_off(handle, 2);
        let get = Gate::new();
        let nic = FakeNic::install(&pair.reader, 1, [Step::ForwardAfter(get.clone())]);
        let renewer = pair.renewer();
        renewer.set_call_deadline(T * 3);
        let store = pair.store();
        let (renewals, replies) = (Blocker::default(), Blocker::default());
        store.on_renew({
            let renewals = renewals.clone();
            move |_| renewals.wait()
        });
        store.on_done(hold_first_reply(&replies));

        let read = pair.spawn_spec(pair.take_spec(handle, refs[0]).await, Destination::Heap);
        assert!(wait_until(T, || nic.posted().len() == 1).await, "no GET");
        renewer.advance(pair.renewal_step());
        assert!(
            wait_until(T, || store.renewals().len() == 1).await,
            "no renewal reached the owner"
        );
        get.open();

        let output = read.await.expect("the read task").expect("the take");
        assert!(output.into_heap().expect("heap bytes") == data);
        assert_eq!(store.dones(), [(ReadOutcome::Read, Verdict::Alive); 2]);
        assert!(
            !store.holds_ref(handle.id(), refs[0]),
            "the take's reference stayed"
        );
        assert!(
            store.holds_ref(handle.id(), refs[1]),
            "the other reference went"
        );

        renewals.open();
        assert!(
            wait_until(T, || renewer.ignored() == 1).await,
            "the reader never took in the late Ended"
        );
        assert_eq!(renewer.marked_ended(), 0);
        assert_eq!(renewer.failed(), 0);
        replies.open();
    }

    /// A lost done reply is retried inside a short receipt window. The
    /// owner keeps the verdict for 500 ms and holds its first reply. The
    /// first attempt waits half the window, so the retry still finds the
    /// verdict and the read returns its bytes. A first attempt of 1 s sent
    /// the retry after the receipt was gone, and the read failed though the
    /// owner had confirmed it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_lost_done_reply_is_retried_inside_a_short_receipt_window() {
        let pair = ucx_pair_window(Duration::from_millis(500)).await;
        let data = pattern(256 << 10);
        let handle = pair.stage_pinned(&data);
        let gate = Blocker::default();
        pair.store().on_done(hold_first_reply(&gate));

        let result = pair.reader.get(handle).bytes().await;
        gate.open();
        assert_eq!(
            pair.store().dones(),
            [(ReadOutcome::Read, Verdict::Alive); 2]
        );
        assert!(result.unwrap() == data);
    }

    /// An owner with no receipt window still gets the done. Half of a zero
    /// window is no wait at all, and a first attempt of zero would skip the
    /// done, so the read would fail with no verdict.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_zero_receipt_window_still_sends_the_done() {
        let pair = ucx_pair_window(Duration::ZERO).await;
        let data = pattern(256 << 10);
        let handle = pair.stage_pinned(&data);

        let result = pair.reader.get(handle).bytes().await;
        assert_eq!(pair.store().dones(), [(ReadOutcome::Read, Verdict::Alive)]);
        assert!(result.unwrap() == data);
    }

    /// Test 45, a receipt evicted before the retry. While the owner holds
    /// the first reply, its clock passes the receipt window and the receipt
    /// is evicted. The retry gets `Unknown`, and the take fails
    /// `Indeterminate`: its reference may be gone, and here it is.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_retry_after_the_receipt_is_evicted_is_indeterminate() {
        let pair = ucx_pair_window(SHORT_WINDOW).await;
        let handle = pair.stage_pinned(&pattern(64 << 10));
        let refs = pair.hand_off(handle, 2);
        let store = pair.store();
        let replies = Blocker::default();
        let hold = hold_first_reply(&replies);
        let evicted = std::sync::atomic::AtomicBool::new(false);
        store.on_done(move |store| {
            if !evicted.swap(true, Ordering::SeqCst) {
                store
                    .clock()
                    .advance(store.receipt_window() + Duration::from_secs(1));
                assert_eq!(store.evict_receipts(store.clock().now()), 1);
            }
            hold(store);
        });

        let spec = pair.take_spec(handle, refs[0]).await;
        let failure = pair
            .read_spec(spec, Destination::Heap)
            .await
            .expect_err("no verdict");
        assert!(
            matches!(failure.error, ReadError::Indeterminate(h) if h == handle),
            "{:?}",
            failure.error
        );
        assert_eq!(
            store.dones(),
            [
                (ReadOutcome::Read, Verdict::Alive),
                (ReadOutcome::Read, Verdict::Unknown)
            ]
        );
        assert!(!store.holds_ref(handle.id(), refs[0]));
        assert!(store.holds_ref(handle.id(), refs[1]));
        replies.open();
    }

    /// The reader's runtime stops while the owner holds its answer to the
    /// done of a take. The owner dropped the reference, and the take says
    /// that it may have.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_take_whose_runtime_stops_after_its_done_is_indeterminate() {
        let owner = ucx_node(None, RdmaConfig::default()).await;
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let reader = runtime
            .spawn(ucx_node(None, RdmaConfig::default()))
            .await
            .expect("a reader");
        let pair = Pair::connect(owner, reader);
        let handle = pair.stage_pinned(&pattern(64 << 10));
        let refs = pair.hand_off(handle, 1);
        let store = pair.store();
        let replies = Blocker::default();
        store.on_done(hold_first_reply(&replies));

        let take = pair.spawn_spec(pair.take_spec(handle, refs[0]).await, Destination::Heap);
        assert!(
            wait_until(T, || store.dones() == [(ReadOutcome::Read, Verdict::Alive)]).await,
            "no done"
        );
        runtime.shutdown_background();
        let failure = take.await.expect("the read task").expect_err("no verdict");
        assert!(
            matches!(failure.error, ReadError::Indeterminate(h) if h == handle),
            "{:?}",
            failure.error
        );
        assert!(!store.holds_ref(handle.id(), refs[0]));
        replies.open();
    }

    /// Test 45, no answer to either attempt. The owner holds both replies.
    /// The take fails `Indeterminate` once the one deadline of its two
    /// attempts has passed, which is the receipt window, and not much later.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_done_with_no_answer_is_indeterminate_at_its_deadline() {
        const WINDOW: Duration = Duration::from_secs(3);
        let pair = ucx_pair_window(WINDOW).await;
        let handle = pair.stage_pinned(&pattern(64 << 10));
        let refs = pair.hand_off(handle, 1);
        let store = pair.store();
        let replies = Blocker::default();
        store.on_done({
            let replies = replies.clone();
            move |_| replies.wait()
        });

        let spec = pair.take_spec(handle, refs[0]).await;
        let started = std::time::Instant::now();
        let failure = pair
            .read_spec(spec, Destination::Heap)
            .await
            .expect_err("no verdict");
        let took = started.elapsed();
        assert!(
            matches!(failure.error, ReadError::Indeterminate(h) if h == handle),
            "{:?}",
            failure.error
        );
        assert_eq!(
            store.dones(),
            [(ReadOutcome::Read, Verdict::Alive); 2],
            "the retry was not sent"
        );
        assert!(took >= WINDOW, "{took:?}");
        assert!(took < WINDOW + Duration::from_millis(1500), "{took:?}");
        replies.open();
    }

    /// Test 45 with a time limit shorter than the receipt window. Both
    /// attempts fit inside the read's limit, so a take whose done gets no
    /// answer fails when its limit passes, not at the window's end.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_done_with_no_answer_ends_inside_the_reads_limit() {
        let pair = ucx_pair_window(Duration::from_secs(8)).await;
        let handle = pair.stage_pinned(&pattern(64 << 10));
        let refs = pair.hand_off(handle, 1);
        let store = pair.store();
        let replies = Blocker::default();
        store.on_done({
            let replies = replies.clone();
            move |_| replies.wait()
        });

        let spec = ReadSpec {
            timeout: Some(Duration::from_millis(1500)),
            ..pair.take_spec(handle, refs[0]).await
        };
        let started = std::time::Instant::now();
        let failure = pair
            .read_spec(spec, Destination::Heap)
            .await
            .expect_err("no verdict");
        let took = started.elapsed();
        assert!(
            matches!(failure.error, ReadError::Indeterminate(h) if h == handle),
            "{:?}",
            failure.error
        );
        assert_eq!(store.dones().len(), 2, "the retry was not sent");
        assert!(took < Duration::from_secs(3), "{took:?}");
        replies.open();
    }

    /// Test 47, a take that the caller leaves after its grant and before
    /// any post. A read of two segments asks for its endpoint first, and
    /// the caller leaves while that call is held. No GET is posted, one
    /// abandoned done goes out, the renewer lets the attach go, and the
    /// take keeps its reference.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_take_left_before_its_gets_keeps_its_reference() {
        let (pair, _registry) = ucx_pair().await;
        let handle = pair.stage_pinned(&pattern(64 << 10));
        let refs = pair.hand_off(handle, 1);
        let endpoint = Gate::new();
        let nic = FakeNic::install(&pair.reader, 2, []);
        nic.hold_endpoint(endpoint.clone());

        let read = pair.spawn_spec(pair.take_spec(handle, refs[0]).await, Destination::Heap);
        assert!(
            wait_until(T, || nic.endpoint_calls() == 1).await,
            "no endpoint call"
        );
        read.abort();
        assert!(read.await.is_err_and(|e| e.is_cancelled()));
        endpoint.open();

        assert_eq!(
            pair.dones(1).await,
            [(ReadOutcome::Abandoned, Verdict::Alive)]
        );
        assert!(
            nic.posted().is_empty(),
            "a GET went out after the caller left"
        );
        assert!(
            wait_until(T, || pair.renewer().live() == 0).await,
            "the renewer kept the attach"
        );
        assert!(pair.store().holds_ref(handle.id(), refs[0]));
    }

    /// Test 47, a take that the caller leaves with a segment in flight. The
    /// first of two segments completes, and the second is held when the
    /// caller leaves. The attach is still renewed while that GET can write.
    /// Only once it lets go does one abandoned done go out, and then the
    /// renewer holds nothing. The take keeps its reference, and a later
    /// take that the owner confirms frees the anchor.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_take_left_with_a_get_in_flight_ends_after_the_get_lets_go() {
        let (pair, _registry) = ucx_pair().await;
        let data = pattern(64 << 10);
        let handle = pair.stage_pinned(&data);
        let refs = pair.hand_off(handle, 1);
        let get = Gate::new();
        let nic = FakeNic::install(
            &pair.reader,
            2,
            [Step::Forward, Step::ForwardAfter(get.clone())],
        );

        let read = pair.spawn_spec(pair.take_spec(handle, refs[0]).await, Destination::Heap);
        assert!(
            wait_until(T, || nic.posted().len() == 2 && nic.answers().len() == 1).await,
            "the first segment did not complete alone"
        );
        read.abort();
        assert!(read.await.is_err_and(|e| e.is_cancelled()));

        let store = pair.store();
        pair.renewer().advance(pair.renewal_step());
        assert!(
            wait_until(T, || store.renewals().len() == 1).await,
            "the attach was not renewed while its GET was held"
        );
        assert!(
            !wait_until(Duration::from_millis(200), || !store.dones().is_empty()).await,
            "the done left before the GET let go"
        );
        get.open();
        assert_eq!(
            pair.dones(1).await,
            [(ReadOutcome::Abandoned, Verdict::Alive)]
        );
        assert!(
            wait_until(T, || pair.renewer().live() == 0).await,
            "the renewer kept the attach"
        );
        assert!(store.holds_ref(handle.id(), refs[0]));

        let spec = pair.take_spec(handle, refs[0]).await;
        let output = pair
            .read_spec(spec, Destination::Heap)
            .await
            .expect("the second take");
        assert!(output.into_heap().expect("heap bytes") == data);
        assert!(
            wait_until(T, || !store.holds_anchor(handle.id())).await,
            "the anchor outlived the confirmed take"
        );
    }

    /// Test 47, a take that the caller leaves after its done was submitted.
    /// The owner holds the reply, the caller leaves, and the reply then
    /// goes out. The done stands as submitted: the owner records only that
    /// `Read` done, no abandoned one follows, and the reference is dropped.
    /// The receipt window is the default, so the held reply is answered
    /// inside the first attempt and no retry goes out.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_take_left_after_its_done_keeps_the_submitted_outcome() {
        let (pair, _registry) = ucx_pair().await;
        let handle = pair.stage_pinned(&pattern(64 << 10));
        let refs = pair.hand_off(handle, 1);
        let store = pair.store();
        let replies = Blocker::default();
        store.on_done({
            let replies = replies.clone();
            move |_| replies.wait()
        });

        let read = pair.spawn_spec(pair.take_spec(handle, refs[0]).await, Destination::Heap);
        assert!(
            wait_until(T, || !store.dones().is_empty()).await,
            "no done reached the owner"
        );
        read.abort();
        assert!(read.await.is_err_and(|e| e.is_cancelled()));
        replies.open();

        assert!(
            !wait_until(Duration::from_millis(300), || store.dones().len() > 1).await,
            "a second done: {:?}",
            store.dones()
        );
        assert_eq!(store.dones(), [(ReadOutcome::Read, Verdict::Alive)]);
        assert!(!store.holds_ref(handle.id(), refs[0]));
        assert!(
            wait_until(T, || !store.holds_anchor(handle.id())).await,
            "the anchor outlived the take"
        );
    }

    /// A pull or a GET that ends at or after the read's limit leaves no time
    /// for the done's verdict. The read still ends its attach at the owner,
    /// reports `TimedOut`, and a take keeps its reference. The caller's
    /// task is not polled until the transfer has finished, which is the
    /// order where the transfer answers first. Before, the done was skipped:
    /// the owner kept the attach for its full timeout, a chunked read
    /// reported `Transport`, and a take reported `Indeterminate`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_read_whose_transfer_ends_at_its_deadline_times_out_and_ends_its_attach() {
        const BUDGET: Duration = Duration::from_secs(1);
        let (pair, _registry) = ucx_pair().await;
        let store = pair.store();

        // Chunked: the owner holds the pull, so the pull's call runs out at
        // the read's limit.
        let held_chunk = Blocker::default();
        store.on_chunk({
            let held = held_chunk.clone();
            move |_| held.wait()
        });
        let chunked = pair.stage(pattern(4096));
        let chunk_err = {
            let read = pair.reader.get(chunked).timeout(BUDGET).bytes();
            tokio::pin!(read);
            tokio::select! {
                res = &mut read => panic!("completed while the pull was held: {res:?}"),
                ok = wait_until(T, || store.chunk_requests() == 1) => assert!(ok, "no pull"),
            }
            // The renewal ends when the transfer ends its attach.
            assert!(
                wait_until(T, || pair.renewer().live() == 0).await,
                "the pull never ran out"
            );
            held_chunk.open();
            read.await.expect_err("the read timed out")
        };
        let chunk_attach_ended = wait_until(T, || store.attach_count(chunked.id()) == 0).await;

        // RDMA: the GET ends after the read's limit.
        let pinned = pair.stage_pinned(&pattern(64 << 10));
        let ref_id = pair.hand_off(pinned, 1)[0];
        let owned = crate::OwnedHandle::new(pinned, ref_id);
        let get = Gate::new();
        let nic = FakeNic::install(&pair.reader, 1, [Step::ForwardAfter(get.clone())]);
        let rdma_failure = {
            let take = pair.reader.take(owned).timeout(BUDGET).bytes();
            tokio::pin!(take);
            tokio::select! {
                res = &mut take => panic!("completed while the GET was held: {res:?}"),
                ok = wait_until(T, || nic.posted().len() == 1) => assert!(ok, "no GET"),
            }
            // Past the read's limit: the take started before the GET.
            tokio::time::sleep(BUDGET + Duration::from_millis(100)).await;
            get.open();
            assert!(
                wait_until(T, || pair.renewer().live() == 0).await,
                "the transfer never ended its attach"
            );
            take.await.expect_err("the take timed out")
        };
        let rdma_attach_ended = wait_until(T, || store.attach_count(pinned.id()) == 0).await;

        assert!(
            matches!(chunk_err, ReadError::TimedOut(h) if h == chunked)
                && chunk_attach_ended
                && matches!(rdma_failure.error, ReadError::TimedOut(h) if h == pinned)
                && rdma_attach_ended
                && store.holds_ref(pinned.id(), ref_id),
            "chunk_err={chunk_err:?}, chunk_attach_ended={chunk_attach_ended}, \
             rdma_err={:?}, rdma_attach_ended={rdma_attach_ended}, ref held={}, dones={:?}",
            rdma_failure.error,
            store.holds_ref(pinned.id(), ref_id),
            store.dones()
        );
    }

    /// An attach answer that arrives after the owner changed keeps nothing
    /// stale in the arena cache. After an unregister it leaves no entry: an
    /// owner that restarts comes back under a new id, so such an entry would
    /// stay for the life of the process. After a register of a new worker,
    /// an older answer does not replace the newer incarnation's metadata.
    /// The answer is kept only if the entry still holds what the attach
    /// named, and the registration is read again after the insert.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_attach_reply_after_peer_change_keeps_no_stale_arena() {
        let owner = split_node(tcp_transport(), ucx_transport(), None).await;
        let reader = split_node(tcp_transport(), ucx_transport(), None).await;
        let pair = Pair::connect(owner, reader);
        let owner_id = pair.owner.instance_id();
        let (handle, _, meta) = pair.stage_pinned_at(&pattern(64 << 10));

        let (held, held2) = (Blocker::default(), Blocker::default());
        pair.store().on_attach_request({
            let (held, held2) = (held.clone(), held2.clone());
            let seen = AtomicUsize::new(0);
            move |_| match seen.fetch_add(1, Ordering::SeqCst) {
                0 => held.wait(),
                1 => held2.wait(),
                _ => {}
            }
        });

        // 1. Unregister while `_rv_attach` is in flight: the late reply must
        //    not leave an entry in `ArenaCache` for an unregistered peer.
        let read = pair.spawn_read(handle, Destination::Heap).await;
        assert!(
            wait_until(T, || pair.store().attach_requests() == 1).await,
            "the attach did not reach the owner"
        );
        pair.reader.unregister_peer(owner_id);
        assert_eq!(pair.cache().incarnation(owner_id), None);
        held.open();
        let result = read.await.expect("the read task");
        assert!(
            result.is_err(),
            "read succeeded after unregister: {result:?}"
        );
        let after_unregister = pair.cache().incarnation(owner_id);

        // 2. Re-register with a new worker incarnation while an older
        //    incarnation's `_rv_attach` is in flight: the stale reply must not
        //    clobber the newer incarnation's cached arena.
        pair.reader.register_peer(pair.owner.peer_info()).unwrap();
        let stale_read = pair.spawn_read(handle, Destination::Heap).await;
        assert!(
            wait_until(T, || pair.store().attach_requests() == 2).await,
            "the second attach did not reach the owner"
        );
        let replacement = split_node(tcp_transport(), ucx_transport(), None).await;
        let new_inc = registry_of(&replacement).incarnation();
        assert_ne!(new_inc, pair.owner_incarnation());
        let restarted =
            velo_ext::PeerInfo::new(owner_id, replacement.peer_info().worker_address().clone())
                .with_capabilities(replacement.peer_info().capabilities().clone());
        pair.reader.register_peer(restarted).unwrap();
        pair.cache().put(owner_id, new_inc, meta);
        assert_eq!(pair.cache().incarnation(owner_id), Some(new_inc));
        held2.open();
        let _ = stale_read.await.expect("the stale read task");
        let after_reregister = pair.cache().incarnation(owner_id);

        assert!(
            after_unregister.is_none() && after_reregister == Some(new_inc),
            "after_unregister={after_unregister:?} (expected None), \
             after_reregister={after_reregister:?} (expected Some({new_inc}))"
        );
    }

    /// A writer that no GET touched comes back to the caller, whichever
    /// side ends the read first. Two orders lost it. The attach failed and
    /// the transfer sent its failure, with the writer, while the caller's
    /// timer fired: the caller left and answered without it. Or the caller
    /// left, and the grant came before the caller took the writer back: the
    /// transfer took it and dropped it. Each step here is the one that
    /// `reader::read` or `Transfer::run` takes, in the order that lost it.
    #[tokio::test(flavor = "current_thread")]
    async fn decision_keeps_the_unused_writer_when_attach_races_leave() {
        let node = ucx_node(None, RdmaConfig::default()).await;
        let handle = DataHandle::new(
            node.instance_id(),
            crate::rendezvous::handle::new_anchor_id(),
            4096,
        );
        async fn decision(node: &crate::Velo, handle: DataHandle) -> Decision {
            let writer = node.alloc_pinned_writer(4096).await.unwrap();
            let Prepared(buffer) = prepare(
                &node.inner.rendezvous_manager,
                handle,
                Destination::Writer(writer),
            )
            .unwrap();
            Decision::holding(buffer)
        }

        // The attach fails, then the caller's timer fires. The caller
        // answers from the transfer's failure when it cannot leave.
        let first = decision(&node, handle).await;
        let sent = first.answer_failure(ReadError::TimedOut(handle));
        let caller_got = if first.leave() {
            first.fail(ReadError::TimedOut(handle))
        } else {
            sent.expect("the transfer answered")
        };

        // The caller leaves, then the grant comes.
        let second = decision(&node, handle).await;
        assert!(second.leave());
        let taken = second.take_for_transfer();
        let caller_got_back = second.fail(ReadError::TimedOut(handle));

        assert!(
            caller_got.writer.is_some() && taken.is_none() && caller_got_back.writer.is_some(),
            "first: writer back {}; second: transfer took it {}, writer back {}",
            caller_got.writer.is_some(),
            taken.is_some(),
            caller_got_back.writer.is_some(),
        );
    }

    mod bounce;
    mod owner_bounce;
}
