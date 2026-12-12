// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Shutdown's rendezvous drain, with an owner and a reader over TCP.
//!
//! The messenger's drain counts a handler only while it runs. A read between
//! two pulls has no handler running, and a large message sent just before
//! shutdown has no reader yet. These tests check that the owner waits for
//! both, and that a bounded shutdown stops waiting at its cutoff.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::StreamExt;

use crate::rendezvous::store::{DEFAULT_CHUNK_SIZE, DataStore};
use crate::rendezvous::transparent::DEFAULT_THRESHOLD;
use crate::{Handler, ShutdownPolicy, Velo};

/// A bound for waits that end at once unless something is wrong.
const T: Duration = Duration::from_secs(10);

/// The size of one pull.
const CHUNK: usize = DEFAULT_CHUNK_SIZE as usize;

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

async fn node(attach_timeout: Option<Duration>) -> Velo {
    let mut builder = Velo::builder().add_transport(tcp_transport());
    if let Some(timeout) = attach_timeout {
        builder = builder.rendezvous_attach_timeout(timeout);
    }
    builder.build().await.unwrap()
}

/// An owner, with `attach_timeout` when given, and a reader that know each
/// other.
async fn pair(attach_timeout: Option<Duration>) -> (Velo, Velo) {
    let owner = node(attach_timeout).await;
    let reader = node(None).await;
    reader.register_peer(owner.peer_info()).unwrap();
    owner.register_peer(reader.peer_info()).unwrap();
    (owner, reader)
}

fn store(velo: &Velo) -> &Arc<DataStore> {
    velo.inner.rendezvous_manager.data_store()
}

/// Bytes that differ from one offset to the next.
fn pattern(len: usize) -> Bytes {
    Bytes::from((0..len).map(|i| (i % 251) as u8).collect::<Vec<u8>>())
}

/// Poll `cond` until it holds or `budget` runs out. The last check starts
/// at or after the deadline.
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
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Make a store hook take `ms` milliseconds. The hook runs inside a handler
/// on a worker of the test's runtime, so the worker hands its other tasks
/// on first.
fn stall(ms: u64) -> impl Fn(&DataStore) + Send + Sync + 'static {
    move |_| {
        tokio::task::block_in_place(|| std::thread::sleep(Duration::from_millis(ms)));
    }
}

/// Start `owner`'s shutdown on its own task, which yields how long the
/// shutdown took.
fn shut_down(owner: &Velo, policy: ShutdownPolicy) -> tokio::task::JoinHandle<Duration> {
    let owner = owner.clone();
    tokio::spawn(async move {
        let started = Instant::now();
        owner.shutdown(policy).await;
        started.elapsed()
    })
}

/// A gate that a store hook waits at until the test opens it, or for [`T`]
/// at most, so a failing test does not hang. `reached` says a hook came to
/// it.
#[derive(Clone, Default)]
struct Gate {
    open: Arc<(parking_lot::Mutex<bool>, parking_lot::Condvar)>,
    reached: Arc<AtomicBool>,
}

impl Gate {
    fn wait(&self) {
        self.reached.store(true, Ordering::SeqCst);
        tokio::task::block_in_place(|| {
            let mut open = self.open.0.lock();
            let _ = self.open.1.wait_while_for(&mut open, |open| !*open, T);
        });
    }

    fn open(&self) {
        *self.open.0.lock() = true;
        self.open.1.notify_all();
    }

    fn reached(&self) -> bool {
        self.reached.load(Ordering::SeqCst)
    }

    /// A store hook that waits at this gate.
    fn hook(&self) -> impl Fn(&DataStore) + Send + Sync + 'static {
        let gate = self.clone();
        move |_| gate.wait()
    }
}

/// A large message that an instance sends just before it shuts down is
/// read before teardown.
///
/// The send stages the payload, hands the receiver a reference, and
/// returns. No handler is running, so the messenger's drain ended at once,
/// and the receiver's attach came to a sender that was gone. The drain now
/// waits for each reference a send handed off, until a reader takes it or
/// it lapses. The receiver here waits 1 s before it asks for the attach,
/// longer than the rest of the shutdown takes, so the test does not pass by
/// a race.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_large_message_sent_before_shutdown_is_read_before_teardown() {
    let (sender, receiver) = pair(None).await;
    let (tx, rx) = flume::unbounded();
    receiver
        .register_handler(
            Handler::am_handler("sink", move |ctx: crate::Context| {
                let _ = tx.send(ctx.payload.clone());
                Ok(())
            })
            .build(),
        )
        .unwrap();
    tokio::time::timeout(T, sender.wait_for_handler(receiver.instance_id(), "sink"))
        .await
        .expect("the receiver's handler came up")
        .unwrap();
    receiver
        .inner
        .rendezvous_manager
        .set_attach_delay(Duration::from_secs(1));

    let payload = pattern(DEFAULT_THRESHOLD * 2);
    sender
        .am_send("sink")
        .unwrap()
        .raw_payload(payload.clone())
        .instance(receiver.instance_id())
        .send()
        .await
        .unwrap();
    let shutdown = shut_down(&sender, ShutdownPolicy::WaitForever);

    let got = tokio::time::timeout(T, rx.recv_async())
        .await
        .expect("the receiver never got the message")
        .unwrap();
    assert!(got == payload, "the message's bytes differ");
    let took = tokio::time::timeout(T, shutdown)
        .await
        .expect("the shutdown did not end after the read")
        .unwrap();
    assert!(
        took >= Duration::from_secs(1),
        "the shutdown took {took:?}, less than the receiver waited"
    );
    receiver.shutdown(ShutdownPolicy::WaitForever).await;
}

/// A handler that the gate lets through, kept busy, does not hold the drain
/// once the last hold ends.
///
/// The busy handler is in flight for 1 s at a time, with a gap of one round
/// trip between calls. The hold here is a message that the receiver reads
/// after 1 s. A drain that sampled the in-flight count every 100 ms after
/// the hold ended failed this test 3 of 3 times: twice it held shutdown past
/// 10 s, and once for 8 s. The drain now waits with the messenger's own
/// wait, which returns at the first zero after it begins. A wait that read
/// the count again after its wake took 5.0 s and 9.0 s on loaded CI
/// runners, because the next call's guard came first.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_busy_handler_does_not_hold_the_drain_after_the_last_hold() {
    let (sender, receiver) = pair(None).await;
    sender
        .messenger()
        .register_drain_exempt_handler(
            Handler::unary_handler_async("_busy", |_ctx| async {
                tokio::time::sleep(Duration::from_secs(1)).await;
                Ok(Some(Bytes::new()))
            })
            .build(),
        )
        .unwrap();
    let (tx, rx) = flume::unbounded();
    receiver
        .register_handler(
            Handler::am_handler("sink", move |ctx: crate::Context| {
                let _ = tx.send(ctx.payload.clone());
                Ok(())
            })
            .build(),
        )
        .unwrap();
    tokio::time::timeout(T, sender.wait_for_handler(receiver.instance_id(), "sink"))
        .await
        .expect("the receiver's handler came up")
        .unwrap();
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let busy = tokio::spawn({
        let (client, to, calls) = (
            Arc::clone(receiver.messenger().client()),
            sender.instance_id(),
            Arc::clone(&calls),
        );
        async move {
            while crate::UnaryBuilder::new_unchecked(Arc::clone(&client), "_busy")
                .raw_payload(Bytes::new())
                .instance(to)
                .send()
                .await
                .is_ok()
            {
                calls.fetch_add(1, Ordering::SeqCst);
            }
        }
    });
    assert!(
        wait_until(T, || calls.load(Ordering::SeqCst) >= 1).await,
        "the busy handler never answered"
    );
    receiver
        .inner
        .rendezvous_manager
        .set_attach_delay(Duration::from_secs(1));
    let payload = pattern(DEFAULT_THRESHOLD * 2);
    sender
        .am_send("sink")
        .unwrap()
        .raw_payload(payload.clone())
        .instance(receiver.instance_id())
        .send()
        .await
        .unwrap();

    let took = tokio::time::timeout(T, shut_down(&sender, ShutdownPolicy::WaitForever))
        .await
        .expect("the shutdown did not end")
        .unwrap();
    let got = tokio::time::timeout(T, rx.recv_async())
        .await
        .expect("the receiver never got the message")
        .unwrap();
    assert!(got == payload, "the message's bytes differ");
    assert!(
        took < Duration::from_millis(4500),
        "the shutdown took {took:?}: the busy handler held it after the read"
    );
    busy.abort();
    receiver.shutdown(ShutdownPolicy::WaitForever).await;
}

/// A large message that a handler sends while the drain waits for the
/// handlers in flight is read before teardown.
///
/// The drain finds no live hold, then waits for the handlers in flight. One
/// of them sends a large message as it returns, so the drain reads the
/// holds again after the wait, finds the message's reference, and waits for
/// the receiver to take it. The drain-quiet hook holds the drain until that
/// handler runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_message_sent_while_the_drain_waits_for_handlers_is_read() {
    let (sender, receiver) = pair(None).await;
    let (quiet, release) = (Gate::default(), Gate::default());
    let payload = pattern(DEFAULT_THRESHOLD * 2);
    sender
        .messenger()
        .register_drain_exempt_handler(
            Handler::unary_handler_async("_forward", {
                let (client, to) = (
                    Arc::clone(sender.messenger().client()),
                    receiver.instance_id(),
                );
                let (release, payload) = (release.clone(), payload.clone());
                move |_ctx| {
                    let (client, release, payload) =
                        (Arc::clone(&client), release.clone(), payload.clone());
                    async move {
                        release.wait();
                        crate::AmSendBuilder::new_unchecked(client, "sink")
                            .raw_payload(payload)
                            .instance(to)
                            .send()
                            .await?;
                        Ok(Some(Bytes::new()))
                    }
                }
            })
            .build(),
        )
        .unwrap();
    let (tx, rx) = flume::unbounded();
    receiver
        .register_handler(
            Handler::am_handler("sink", move |ctx: crate::Context| {
                let _ = tx.send(ctx.payload.clone());
                Ok(())
            })
            .build(),
        )
        .unwrap();
    tokio::time::timeout(T, sender.wait_for_handler(receiver.instance_id(), "sink"))
        .await
        .expect("the receiver's handler came up")
        .unwrap();
    receiver
        .inner
        .rendezvous_manager
        .set_attach_delay(Duration::from_secs(1));
    store(&sender).on_drain_quiet(quiet.hook());

    let shutdown = shut_down(&sender, ShutdownPolicy::WaitForever);
    assert!(
        wait_until(T, || quiet.reached()).await,
        "the drain never found itself without holds"
    );
    let forward = tokio::spawn({
        let (client, to) = (
            Arc::clone(receiver.messenger().client()),
            sender.instance_id(),
        );
        async move {
            crate::UnaryBuilder::new_unchecked(client, "_forward")
                .raw_payload(Bytes::new())
                .instance(to)
                .send()
                .await
        }
    });
    assert!(
        wait_until(T, || release.reached()).await,
        "the handler never ran"
    );
    quiet.open();
    release.open();

    let got = tokio::time::timeout(T, rx.recv_async())
        .await
        .expect("the receiver never got the message")
        .unwrap();
    assert!(got == payload, "the message's bytes differ");
    tokio::time::timeout(T, shutdown)
        .await
        .expect("the shutdown did not end after the read")
        .unwrap();
    let _ = forward.await;
    receiver.shutdown(ShutdownPolicy::WaitForever).await;
}

/// A shutdown that follows a cancelled one counts its budget from its own
/// start. The first call's cutoff is ten minutes out, and the retry's is
/// now, so the retry does not wait for the pending send.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_retried_shutdown_keeps_its_own_drain_budget() {
    let owner = node(None).await;
    let anchor = owner.data_anchor(Bytes::from_static(b"pending send"));
    let sent = anchor.hand_off_for_send(Duration::from_secs(600));
    let first = shut_down(&owner, ShutdownPolicy::Timeout(Duration::from_secs(600)));
    assert!(wait_until(T, || store(&owner).cutoff().is_some()).await);
    first.abort();
    assert!(first.await.unwrap_err().is_cancelled());
    assert_eq!(
        store(&owner)
            .drain_wait(store(&owner).clock().now())
            .sent_refs,
        1
    );

    let retry = shut_down(&owner, ShutdownPolicy::Timeout(Duration::ZERO));
    let completed = wait_until(T, || retry.is_finished()).await;
    // Release the outstanding send so the failing case can also shut down cleanly.
    owner.release(sent).await.unwrap();
    tokio::time::timeout(T, retry).await.unwrap().unwrap();
    assert!(completed, "the zero-budget retry waited for the handoff");
}

/// A `WaitForever` shutdown that follows a cancelled bounded one clears
/// the first call's cutoff. With that cutoff kept, renewals stop moving
/// deadlines and the drain stops waiting at a time this call never set.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_wait_forever_retry_clears_the_cancelled_cutoff() {
    let owner = node(None).await;
    let anchor = owner.data_anchor(Bytes::from_static(b"pending send"));
    let sent = anchor.hand_off_for_send(Duration::from_secs(600));
    let first = shut_down(&owner, ShutdownPolicy::Timeout(Duration::from_secs(600)));
    assert!(wait_until(T, || store(&owner).cutoff().is_some()).await);
    first.abort();
    assert!(first.await.unwrap_err().is_cancelled());

    let retry = shut_down(&owner, ShutdownPolicy::WaitForever);
    let cleared = wait_until(T, || store(&owner).cutoff().is_none()).await;
    owner.release(sent).await.unwrap();
    tokio::time::timeout(T, retry).await.unwrap().unwrap();
    assert!(cleared, "the retry kept the cancelled call's cutoff");
}

/// A take that the owner refuses because it shuts down keeps its reference.
/// The owner still holds it, and its drain can wait for it, so the caller
/// must still be able to release it. A `NotFound` here read as "the
/// reference is gone" and dropped the only token.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_take_refused_by_shutdown_keeps_its_live_reference() {
    let (owner, reader) = pair(None).await;
    let anchor = owner.data_anchor(Bytes::from_static(b"held"));
    let handle = anchor.handle();
    let owned = anchor.hand_off(Duration::from_secs(600));
    let id = owned.ref_id();
    drop(anchor);

    let gate = Gate::default();
    store(&owner).on_drain_quiet({
        let gate = gate.clone();
        move |store| {
            if store.attaches_closed() {
                gate.wait();
            }
        }
    });
    let shutdown = shut_down(&owner, ShutdownPolicy::WaitForever);
    assert!(wait_until(T, || gate.reached()).await);
    let failure = reader.take(owned).timeout(T).bytes().await.unwrap_err();
    let still_held = store(&owner).holds_ref(handle.id(), id);
    gate.open();
    tokio::time::timeout(T, shutdown).await.unwrap().unwrap();

    assert!(still_held, "refusing admission must preserve the handoff");
    assert!(
        failure.owned.is_some(),
        "the owner still holds this reference but the reader lost it on {:?}",
        failure.error
    );
}

/// A handler in flight does not hold a bounded drain past its cutoff.
///
/// The drain finds no live hold and waits for the handlers in flight, and
/// one of them takes 5 s. The shutdown has 1 s, so it ends at the cutoff,
/// and the handler finishes after it. The drain-quiet hook holds the drain
/// until that handler runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_handler_in_flight_does_not_hold_a_bounded_drain_past_its_cutoff() {
    const BUDGET: Duration = Duration::from_secs(1);
    let (owner, reader) = pair(None).await;
    let running = Arc::new(AtomicBool::new(false));
    owner
        .messenger()
        .register_drain_exempt_handler(
            Handler::unary_handler_async("_slow", {
                let running = Arc::clone(&running);
                move |_ctx| {
                    running.store(true, Ordering::SeqCst);
                    async {
                        tokio::time::sleep(Duration::from_secs(5)).await;
                        Ok(Some(Bytes::new()))
                    }
                }
            })
            .build(),
        )
        .unwrap();
    let quiet = Gate::default();
    store(&owner).on_drain_quiet(quiet.hook());

    let shutdown = shut_down(&owner, ShutdownPolicy::Timeout(BUDGET));
    assert!(
        wait_until(T, || quiet.reached()).await,
        "the drain never found itself without holds"
    );
    let slow = tokio::spawn({
        let (client, to) = (Arc::clone(reader.messenger().client()), owner.instance_id());
        async move {
            crate::UnaryBuilder::new_unchecked(client, "_slow")
                .raw_payload(Bytes::new())
                .instance(to)
                .send()
                .await
        }
    });
    assert!(
        wait_until(T, || running.load(Ordering::SeqCst)).await,
        "the slow handler never ran"
    );
    quiet.open();

    let took = tokio::time::timeout(T, shutdown)
        .await
        .expect("the shutdown did not end")
        .unwrap();
    assert!(
        took < BUDGET + Duration::from_secs(2),
        "the shutdown took {took:?}: a handler held it past its cutoff"
    );
    slow.abort();
    reader.shutdown(ShutdownPolicy::WaitForever).await;
}

/// `WaitForever` waits for a read in progress, here one that outlives its
/// attach timeout and stays live on its renewals.
///
/// Hold the first pull through a renewal during shutdown. Move the owner
/// past the original deadline only after it has renewed the attach. On a
/// stalled host a one-second deadline could pass before the renewer ran.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn wait_forever_waits_for_a_read_that_outlives_its_attach_timeout() {
    let (owner, reader) = pair(Some(Duration::from_secs(60))).await;
    let data = pattern(CHUNK * 2);
    let anchor = owner.data_anchor(data.clone());
    let handle = anchor.handle();
    let store = store(&owner);
    let (pulling, renewed) = (Gate::default(), Gate::default());
    store.on_chunk(pulling.hook());
    store.on_renewed(renewed.hook());

    let read = tokio::spawn({
        let reader = reader.clone();
        async move { reader.get(handle).bytes().await }
    });
    assert!(
        wait_until(T, || pulling.reached()).await,
        "the read never pulled"
    );
    let shutdown = shut_down(&owner, ShutdownPolicy::WaitForever);
    let state = owner.messenger().backend().shutdown_state();
    assert!(wait_until(T, || state.is_draining()).await);

    // The first step leaves time to renew. The second requires the new
    // deadline. Counting a renewal request would race its application.
    let step = store.attach_timeout() * 2 / 3;
    store.clock().advance(step);
    reader.inner.rendezvous_manager.renewer().advance(step);
    assert!(
        wait_until(T, || renewed.reached()).await,
        "the owner never processed the renewal"
    );
    renewed.open();
    store.clock().advance(step);
    assert_eq!(store.drain_wait(store.clock().now()).attaches, 1);
    pulling.open();

    let bytes = tokio::time::timeout(T, read)
        .await
        .expect("the read did not end")
        .unwrap()
        .expect("the owner tore down under a read in progress");
    assert!(bytes == data, "the read's bytes differ");
    assert_eq!(store.chunk_requests(), 2);
    tokio::time::timeout(T, shutdown)
        .await
        .expect("the shutdown did not end after the read")
        .unwrap();
    drop(anchor);
    reader.shutdown(ShutdownPolicy::WaitForever).await;
}

/// `Timeout(d)` serves a read in progress until its cutoff, then tears
/// down. The read fails, and its caller gets no bytes.
///
/// A pull held for a fixed time races a cutoff on the wall clock: on a
/// loaded host the next pull comes after the cutoff. So gates and the
/// store's clock order each step:
///
/// - The first pull is held while the shutdown starts. The cutoff is set
///   while that pull is in flight, so it comes before the messenger drain
///   ends, and one budget bounds both drains.
/// - The owner takes the next pull, so it serves the read after its
///   shutdown started. That pull is held, so the read is still in
///   progress, and the shutdown must not return.
/// - The test moves the store's clock past the cutoff, and the shutdown
///   returns. The held pull gets no answer, so the read fails at its own
///   deadline, 8 s here.
///
/// The budget stays short. The next pull can be admitted before the
/// messenger drain sees the first one end. That drain then waits out the
/// budget on the wall clock, and the test still ends within `T`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bounded_shutdown_serves_a_read_until_its_cutoff() {
    const BUDGET: Duration = Duration::from_secs(5);
    let (owner, reader) = pair(None).await;
    let anchor = owner.data_anchor(pattern(CHUNK * 10));
    let handle = anchor.handle();
    let (first, next) = (Gate::default(), Gate::default());
    store(&owner).on_chunk({
        let (first, next) = (first.clone(), next.clone());
        let pulls = AtomicUsize::new(0);
        move |_| match pulls.fetch_add(1, Ordering::SeqCst) {
            0 => first.wait(),
            1 => next.wait(),
            _ => {}
        }
    });

    let read = tokio::spawn({
        let reader = reader.clone();
        async move {
            reader
                .get(handle)
                .timeout(Duration::from_secs(8))
                .bytes()
                .await
        }
    });
    assert!(
        wait_until(T, || first.reached()).await,
        "the read never pulled"
    );
    let pulled = store(&owner).chunk_requests();
    let began = store(&owner).clock().now();
    let shutdown = shut_down(&owner, ShutdownPolicy::Timeout(BUDGET));
    assert!(
        wait_until(T, || store(&owner).cutoff().is_some()).await,
        "no cutoff while the first pull was in flight: it was not set first"
    );
    // A cutoff set after the messenger drain comes a whole budget late:
    // that drain waits out its budget for the held pull.
    let cutoff = store(&owner).cutoff().unwrap();
    assert!(
        cutoff >= began + BUDGET && cutoff < began + BUDGET * 3 / 2,
        "the cutoff came {:?} after the shutdown began: it was not set first",
        cutoff.saturating_duration_since(began)
    );

    first.open();
    assert!(
        wait_until(T, || next.reached()).await,
        "the owner served no pull after its shutdown started"
    );
    assert!(store(&owner).chunk_requests() > pulled);
    // Nothing ends the drain before the cutoff while the read holds its
    // attach, so the shutdown is still running some polls later.
    let mut shutdown = shutdown;
    assert!(
        tokio::time::timeout(super::DRAIN_POLL * 3, &mut shutdown)
            .await
            .is_err(),
        "the shutdown returned before its cutoff, with a read in progress"
    );

    store(&owner).clock().advance(BUDGET);
    tokio::time::timeout(T, shutdown)
        .await
        .expect("the shutdown did not end at its cutoff")
        .unwrap();
    next.open();
    let read = tokio::time::timeout(T, read).await.unwrap().unwrap();
    assert!(read.is_err(), "a read the cutoff cut short returned bytes");
    drop(anchor);
    reader.shutdown(ShutdownPolicy::WaitForever).await;
}

/// An attach granted as the drain closes attaches gets its pulls and its
/// done before teardown.
///
/// The done ends the attach and only then answers, so a drain that waited
/// for no live attach alone could tear down between the two. A reader whose
/// RDMA GET read the right bytes would then get no verdict, and its read
/// would fail. The closing hook lets the attach be granted just before the
/// close, and its pull is held across the close. The done hook then holds
/// the answer, and the shutdown must not end while it is held.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_attach_granted_as_the_drain_closes_gets_its_done_answered() {
    let (owner, reader) = pair(None).await;
    let data = pattern(64 * 1024);
    let anchor = owner.data_anchor(data.clone());
    let handle = anchor.handle();
    let (closing, pulling, answering) = (Gate::default(), Gate::default(), Gate::default());
    store(&owner).on_closing(closing.hook());
    store(&owner).on_chunk(pulling.hook());
    store(&owner).on_done(answering.hook());

    let shutdown = shut_down(&owner, ShutdownPolicy::WaitForever);
    assert!(
        wait_until(T, || closing.reached()).await,
        "the drain never came to its close"
    );
    let read = tokio::spawn({
        let reader = reader.clone();
        async move { reader.get(handle).bytes().await }
    });
    assert!(
        wait_until(T, || pulling.reached()).await,
        "the read was not granted its attach before the close"
    );
    closing.open();
    let store = store(&owner);
    assert!(
        wait_until(T, || store.attaches_closed()).await,
        "the drain did not close attaches"
    );
    pulling.open();

    assert!(
        wait_until(T, || answering.reached()).await,
        "the done never came"
    );
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(
        !shutdown.is_finished(),
        "the shutdown ended while a done's answer was held"
    );
    answering.open();

    let bytes = tokio::time::timeout(T, read)
        .await
        .expect("the read did not end")
        .unwrap()
        .expect("the read failed");
    assert!(bytes == data, "the read's bytes differ");
    tokio::time::timeout(T, shutdown).await.unwrap().unwrap();
    drop(anchor);
    reader.shutdown(ShutdownPolicy::WaitForever).await;
}

/// An attach granted during a bounded shutdown ends at the cutoff, so it does
/// not hold the drain past it, and a read cannot start after the shutdown.
///
/// A reference that a send handed off, and that no reader takes, keeps the
/// drain open until the cutoff. So the drain can end only at the cutoff. The
/// read's first pull is held, so its attach is live at the cutoff. The
/// store's clock moves past the cutoff. A sleep of 600 ms into a 1 s budget
/// on the wall clock raced the cutoff: a host stalled for 400 ms refused the
/// attach.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_attach_near_the_cutoff_does_not_hold_the_drain_past_it() {
    const BUDGET: Duration = Duration::from_secs(5);
    let (owner, reader) = pair(None).await;
    let unread = owner
        .data_anchor(pattern(1024))
        .hand_off_for_send(Duration::from_secs(60));
    let anchor = owner.data_anchor(pattern(CHUNK * 4));
    let handle = anchor.handle();
    let pull = Gate::default();
    store(&owner).on_chunk(pull.hook());

    let mut shutdown = shut_down(&owner, ShutdownPolicy::Timeout(BUDGET));
    let store = store(&owner);
    assert!(
        wait_until(T, || store.cutoff().is_some()).await,
        "a bounded shutdown sets a cutoff"
    );
    let read = tokio::spawn({
        let reader = reader.clone();
        async move {
            reader
                .get(handle)
                .timeout(Duration::from_secs(8))
                .bytes()
                .await
        }
    });
    assert!(
        wait_until(T, || pull.reached()).await,
        "the read never pulled"
    );
    let cutoff = store.cutoff().unwrap();
    let wait = store.drain_wait(store.clock().now());
    assert_eq!((wait.attaches, wait.sent_refs), (1, 1));
    assert!(
        wait.next.is_some_and(|next| next <= cutoff),
        "the attach outlives the cutoff"
    );
    assert!(
        tokio::time::timeout(super::DRAIN_POLL * 3, &mut shutdown)
            .await
            .is_err(),
        "the shutdown returned before its cutoff"
    );

    store.clock().advance(BUDGET);
    pull.open();
    tokio::time::timeout(T, shutdown)
        .await
        .expect("the shutdown did not end at its cutoff")
        .unwrap();
    let read = tokio::time::timeout(T, read).await.unwrap().unwrap();
    assert!(read.is_err(), "a read the cutoff cut short returned bytes");
    let late = tokio::time::timeout(
        T,
        reader.get(handle).timeout(Duration::from_secs(2)).bytes(),
    )
    .await
    .expect("the late read did not end");
    assert!(late.is_err(), "a read started after the shutdown");
    drop((anchor, unread));
    reader.shutdown(ShutdownPolicy::WaitForever).await;
}

/// Test 52. A staged record that a mux stream sends after its producer
/// began to drain is read by chunks, with renewals running.
///
/// The gate refuses new requests but lets the hold handlers through, so the
/// consumer attaches, renews and pulls. The attach timeout is 1 s and each
/// pull waits 700 ms at the producer, so the second pull comes after the
/// first renewal, which the reader sends at 300 ms.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_record_staged_after_its_producer_began_to_drain_is_read() {
    let (producer, consumer) = pair(Some(Duration::from_secs(1))).await;
    for (from, to) in [(&producer, &consumer), (&consumer, &producer)] {
        tokio::time::timeout(T, from.wait_for_handler(to.instance_id(), "_anchor_attach"))
            .await
            .expect("the peer's control plane came up")
            .unwrap();
    }
    store(&producer).on_chunk(stall(700));
    let mut anchor = consumer.create_anchor::<Vec<u8>>();
    let tx = producer
        .attach_anchor::<Vec<u8>>(anchor.handle())
        .await
        .expect("attach the stream");
    producer.begin_drain();

    let record = vec![7u8; CHUNK * 2];
    tx.send(record.clone())
        .await
        .expect("send the staged record");
    match tokio::time::timeout(T, anchor.next()).await {
        Ok(Some(Ok(crate::StreamFrame::Item(item)))) => {
            assert!(item == record, "the record's bytes differ")
        }
        other => panic!("expected the record, got {other:?}"),
    }
    let store = store(&producer);
    // The encoded record is a few bytes over two chunks.
    assert!(
        store.chunk_requests() >= 2,
        "the record was not read by chunks"
    );
    assert!(
        !store.renewals().is_empty(),
        "no renewal reached the producer"
    );
    drop(tx);
    producer.shutdown(ShutdownPolicy::WaitForever).await;
    consumer.shutdown(ShutdownPolicy::WaitForever).await;
}

/// A stream that keeps sending staged records does not hold shutdown.
///
/// Each staged record hands the reader a reference that the drain waits
/// for. If the mux still sent during the drain, a busy stream would keep a
/// reference live at each scan, and a `WaitForever` shutdown would end
/// only when the stream stopped. Shutdown stops the mux before the drain,
/// so the drain waits only for the records sent before that. The reader
/// here waits 500 ms before each attach, and the stream sends a record
/// every 100 ms. With the mux stopped after the drain, this test failed:
/// the shutdown did not end in 4 s.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_busy_stream_does_not_hold_the_drain() {
    let (producer, consumer) = pair(None).await;
    for (from, to) in [(&producer, &consumer), (&consumer, &producer)] {
        tokio::time::timeout(T, from.wait_for_handler(to.instance_id(), "_anchor_attach"))
            .await
            .expect("the peer's control plane came up")
            .unwrap();
    }
    consumer
        .inner
        .rendezvous_manager
        .set_attach_delay(Duration::from_millis(500));
    let mut anchor = consumer.create_anchor::<Vec<u8>>();
    let tx = producer
        .attach_anchor::<Vec<u8>>(anchor.handle())
        .await
        .expect("attach the stream");
    let items = Arc::new(AtomicUsize::new(0));
    let read = tokio::spawn({
        let items = Arc::clone(&items);
        async move {
            while let Some(Ok(crate::StreamFrame::Item(_))) = anchor.next().await {
                items.fetch_add(1, Ordering::SeqCst);
            }
        }
    });

    let record = vec![7u8; CHUNK * 2];
    tx.send(record.clone())
        .await
        .expect("send the first staged record");
    // The send returns once the mux has the record. Shutdown drops what the
    // mux has not sent, so wait until the record is staged.
    let staged = store(&producer);
    assert!(
        wait_until(T, || staged.drain_wait(staged.clock().now()).sent_refs >= 1).await,
        "the first record was never staged"
    );
    let shutdown = shut_down(&producer, ShutdownPolicy::WaitForever);
    let send = tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_millis(100)).await;
            if tx.send(record.clone()).await.is_err() {
                break;
            }
        }
    });

    let took = tokio::time::timeout(Duration::from_secs(4), shutdown).await;
    send.abort();
    let took = took
        .expect("the shutdown did not end while the stream kept sending")
        .unwrap();
    assert!(
        took < Duration::from_secs(3),
        "the shutdown took {took:?}: the drain waited for records sent after it began"
    );
    // The consumer hears of no end to the stream: the producer's mux is
    // gone. So count what it read, and stop reading.
    assert!(
        wait_until(T, || items.load(Ordering::SeqCst) >= 1).await,
        "the record sent before shutdown was not read"
    );
    read.abort();
    consumer.shutdown(ShutdownPolicy::WaitForever).await;
}
