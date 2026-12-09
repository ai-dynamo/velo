// SPDX-FileCopyrightText: Copyright (c) 2024-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Tests for the `VeloBackend` transport orchestrator.

use super::*;
use bytes::Bytes;
use futures::future::BoxFuture;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

/// Mock transport for testing VeloBackend logic without real networking.
struct MockTransport {
    key: TransportKey,
    address: WorkerAddress,
    accept_register: bool,
    started: AtomicBool,
    fail_start: bool,
    pending_start: bool,
    start_completed: AtomicBool,
    drained: AtomicBool,
    /// How many times `begin_drain` ran: phase 1 of each shutdown attempt.
    drain_calls: AtomicUsize,
    shut_down: AtomicBool,
    /// How many times `shutdown` ran. Counted, not asserted in the hook:
    /// the hook runs inside a `catch_unwind`, so a panic there is only logged.
    shutdown_calls: AtomicUsize,
    shutdown_complete: AtomicBool,
    shutdown_block: Option<(flume::Sender<()>, flume::Receiver<()>)>,
    shutdown_panics: bool,
    /// Set by `closed()`, after a delay, so a test can tell whether graceful
    /// shutdown waited for it.
    closed: Arc<AtomicBool>,
    send_count: AtomicUsize,
    /// The lane of the last send, as the backend handed it over.
    last_lane: AtomicUsize,
    /// When true, `start` builds a one-slot channel that nobody drains and
    /// routes sends through a gate over it, so every send past the first
    /// reports `Pending`. Lets tests exercise the backend's queued path.
    saturating: bool,
    /// The saturating mode's gate and its receiver. The receiver is kept alive
    /// so the channel stays open, and draining it releases queued admissions.
    queue: OnceLock<(AdmissionGate<()>, flume::Receiver<()>)>,
    /// Every peer `unregister` was called with, in order.
    unregistered: std::sync::Mutex<Vec<InstanceId>>,
}

impl MockTransport {
    fn new(key: &str, accept_register: bool) -> Arc<Self> {
        let mut builder = WorkerAddressBuilder::new();
        builder
            .add_entry(key, format!("mock://{}", key).into_bytes())
            .unwrap();
        let address = builder.build().unwrap();

        Arc::new(Self {
            key: TransportKey::from(key),
            address,
            accept_register,
            started: AtomicBool::new(false),
            fail_start: false,
            pending_start: false,
            start_completed: AtomicBool::new(false),
            drained: AtomicBool::new(false),
            drain_calls: AtomicUsize::new(0),
            shut_down: AtomicBool::new(false),
            shutdown_complete: AtomicBool::new(false),
            shutdown_block: None,
            shutdown_panics: false,
            shutdown_calls: AtomicUsize::new(0),
            closed: Arc::new(AtomicBool::new(false)),
            send_count: AtomicUsize::new(0),
            last_lane: AtomicUsize::new(usize::MAX),
            saturating: false,
            queue: OnceLock::new(),
            unregistered: Default::default(),
        })
    }

    fn new_saturating(key: &str) -> Arc<Self> {
        let mut builder = WorkerAddressBuilder::new();
        builder
            .add_entry(key, format!("mock://{}", key).into_bytes())
            .unwrap();
        let address = builder.build().unwrap();

        Arc::new(Self {
            key: TransportKey::from(key),
            address,
            accept_register: true,
            started: AtomicBool::new(false),
            fail_start: false,
            pending_start: false,
            start_completed: AtomicBool::new(false),
            drained: AtomicBool::new(false),
            drain_calls: AtomicUsize::new(0),
            shut_down: AtomicBool::new(false),
            shutdown_complete: AtomicBool::new(false),
            shutdown_block: None,
            shutdown_panics: false,
            shutdown_calls: AtomicUsize::new(0),
            closed: Arc::new(AtomicBool::new(false)),
            send_count: AtomicUsize::new(0),
            last_lane: AtomicUsize::new(usize::MAX),
            saturating: true,
            queue: OnceLock::new(),
            unregistered: Default::default(),
        })
    }

    /// Take one frame off the saturating queue, releasing the next admission.
    fn drain_one(&self) {
        let (_, rx) = self.queue.get().expect("saturating transport not started");
        rx.try_recv().expect("nothing queued to drain");
    }

    /// Fail every queued admission, as a dying connection's epoch would.
    fn fail_all(&self) {
        let (gate, _) = self.queue.get().expect("saturating transport not started");
        gate.fail_all(velo_ext::AdmissionError::ConnectionReplaced);
    }
}

impl Transport for MockTransport {
    fn key(&self) -> TransportKey {
        self.key.clone()
    }
    fn address(&self) -> WorkerAddress {
        self.address.clone()
    }
    fn register(&self, _peer_info: PeerInfo) -> Result<(), TransportError> {
        if self.accept_register {
            Ok(())
        } else {
            Err(TransportError::NoEndpoint)
        }
    }
    fn unregister(&self, instance_id: InstanceId) {
        self.unregistered.lock().unwrap().push(instance_id);
    }
    fn lanes(&self, _target: InstanceId) -> std::num::NonZeroU16 {
        std::num::NonZeroU16::new(4).unwrap()
    }
    fn send_message_on_lane(
        &self,
        instance_id: InstanceId,
        lane: u16,
        header: Bytes,
        payload: Bytes,
        message_type: MessageType,
        on_error: Arc<dyn TransportErrorHandler>,
    ) -> SendOutcome {
        self.last_lane.store(usize::from(lane), Ordering::Relaxed);
        self.send_message(instance_id, header, payload, message_type, on_error)
    }
    fn send_message(
        &self,
        _instance_id: InstanceId,
        _header: Bytes,
        _payload: Bytes,
        _message_type: MessageType,
        _on_error: Arc<dyn TransportErrorHandler>,
    ) -> SendOutcome {
        self.send_count.fetch_add(1, Ordering::Relaxed);
        match self.queue.get() {
            Some((gate, _)) => gate.send(()),
            None => SendOutcome::Admitted,
        }
    }
    fn start(
        &self,
        _instance_id: InstanceId,
        _channels: TransportAdapter,
        rt: tokio::runtime::Handle,
    ) -> BoxFuture<'_, anyhow::Result<()>> {
        self.started.store(true, Ordering::Relaxed);
        if self.saturating {
            let (tx, rx) = flume::bounded(1);
            let _ = self.queue.set((AdmissionGate::new(tx, rt), rx));
        }
        Box::pin(async {
            anyhow::ensure!(!self.fail_start, "mock startup failure");
            if self.pending_start {
                std::future::pending::<()>().await;
            }
            self.start_completed.store(true, Ordering::Relaxed);
            Ok(())
        })
    }
    fn shutdown(&self) {
        self.shutdown_calls.fetch_add(1, Ordering::Relaxed);
        assert!(self.start_completed.load(Ordering::Relaxed));
        assert!(self.drained.load(Ordering::Relaxed));
        assert!(
            !self.shut_down.swap(true, Ordering::Relaxed),
            "transport shutdown called twice"
        );
        if let Some((entered, release)) = &self.shutdown_block {
            entered.send(()).unwrap();
            release.recv_timeout(Duration::from_secs(10)).unwrap();
        }
        assert!(!self.shutdown_panics, "mock teardown failure");
        self.shutdown_complete.store(true, Ordering::Release);
    }
    fn closed(&self) -> futures::future::BoxFuture<'_, ()> {
        assert!(self.start_completed.load(Ordering::Relaxed));
        assert!(self.shutdown_complete.load(Ordering::Acquire));
        let closed = self.closed.clone();
        Box::pin(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            closed.store(true, Ordering::Relaxed);
        })
    }
    fn begin_drain(&self) {
        self.drained.store(true, Ordering::Relaxed);
        self.drain_calls.fetch_add(1, Ordering::Relaxed);
    }
    fn check_health(
        &self,
        _instance_id: InstanceId,
        _timeout: Duration,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<(), transport::HealthCheckError>> + Send + '_>,
    > {
        Box::pin(async { Ok(()) })
    }
}

struct NoopErrorHandler;
impl TransportErrorHandler for NoopErrorHandler {
    fn on_error(&self, _header: Bytes, _payload: Bytes, _error: String) {}
}

/// Counts `on_error` calls so a test can prove backend bookkeeping ran.
#[derive(Default)]
struct CountingErrorHandler {
    calls: AtomicUsize,
}
impl TransportErrorHandler for CountingErrorHandler {
    fn on_error(&self, _header: Bytes, _payload: Bytes, _error: String) {
        self.calls.fetch_add(1, Ordering::Relaxed);
    }
}

/// Helper: build a PeerInfo with entries for specified transport keys.
fn make_peer_info(keys: &[&str]) -> PeerInfo {
    let instance_id = InstanceId::new_v4();
    let mut builder = WorkerAddressBuilder::new();
    for key in keys {
        builder
            .add_entry(*key, format!("mock://{}", key).into_bytes())
            .unwrap();
    }
    let address = builder.build().unwrap();
    PeerInfo::new(instance_id, address)
}

#[tokio::test]
async fn test_new_single_transport() {
    let t = MockTransport::new("tcp", true);
    let (backend, _streams) = VeloBackend::new(vec![t.clone() as Arc<dyn Transport>], None)
        .await
        .unwrap();

    assert!(t.started.load(Ordering::Relaxed));
    // instance_id should be a valid v4 UUID (non-zero)
    assert!(!backend.instance_id().as_bytes().iter().all(|&b| b == 0));
    assert_eq!(backend.available_transports().len(), 1);
}

#[tokio::test]
async fn test_new_multiple_transports() {
    let t1 = MockTransport::new("tcp", true);
    let t2 = MockTransport::new("http", true);
    let (backend, _streams) = VeloBackend::new(
        vec![
            t1.clone() as Arc<dyn Transport>,
            t2.clone() as Arc<dyn Transport>,
        ],
        None,
    )
    .await
    .unwrap();

    assert!(t1.started.load(Ordering::Relaxed));
    assert!(t2.started.load(Ordering::Relaxed));
    assert_eq!(backend.available_transports().len(), 2);
}

#[tokio::test]
async fn test_register_peer_selects_primary_by_priority() {
    let t1 = MockTransport::new("tcp", true);
    let t2 = MockTransport::new("http", true);
    let (backend, _streams) = VeloBackend::new(
        vec![
            t1.clone() as Arc<dyn Transport>,
            t2.clone() as Arc<dyn Transport>,
        ],
        None,
    )
    .await
    .unwrap();

    let peer = make_peer_info(&["tcp", "http"]);
    let peer_id = peer.instance_id();
    backend.register_peer(peer).unwrap();

    assert!(backend.is_registered(peer_id));
    // Primary should be "tcp" (first in priority)
    let primary = backend.primary_transport.get(&peer_id).unwrap();
    assert_eq!(primary.value().primary.key(), TransportKey::from("tcp"));
}

#[tokio::test]
async fn test_register_peer_no_compatible_transports() {
    // Transport rejects all registrations
    let t = MockTransport::new("tcp", false);
    let (backend, _streams) = VeloBackend::new(vec![t as Arc<dyn Transport>], None)
        .await
        .unwrap();

    let peer = make_peer_info(&["tcp"]);
    let result = backend.register_peer(peer);
    assert!(matches!(
        result,
        Err(VeloBackendError::NoCompatibleTransports)
    ));
}

#[tokio::test]
async fn test_register_peer_stores_worker_mapping() {
    let t = MockTransport::new("tcp", true);
    let (backend, _streams) = VeloBackend::new(vec![t as Arc<dyn Transport>], None)
        .await
        .unwrap();

    let peer = make_peer_info(&["tcp"]);
    let peer_id = peer.instance_id();
    let worker_id = peer_id.worker_id();
    backend.register_peer(peer).unwrap();

    let resolved = backend.try_translate_worker_id(worker_id).unwrap();
    assert_eq!(resolved, peer_id);
}

/// The backend reports the primary transport's lanes, and hands a send's
/// lane to it. `send_message` is lane 0.
#[tokio::test]
async fn a_send_on_a_lane_reaches_the_transport_on_that_lane() {
    let t = MockTransport::new("tcp", true);
    let (backend, _streams) = VeloBackend::new(vec![t.clone() as Arc<dyn Transport>], None)
        .await
        .unwrap();
    let peer = make_peer_info(&["tcp"]);
    let peer_id = peer.instance_id();
    backend.register_peer(peer).unwrap();

    assert_eq!(backend.lanes(peer_id).unwrap().get(), 4);
    backend
        .send_message_on_lane(
            peer_id,
            3,
            Bytes::from_static(&[1]),
            Bytes::new(),
            MessageType::Message,
            Arc::new(NoopErrorHandler),
        )
        .unwrap();
    assert_eq!(t.last_lane.load(Ordering::Relaxed), 3);
    for _ in 0..3 {
        backend
            .send_message(
                peer_id,
                Bytes::from_static(&[1]),
                Bytes::new(),
                MessageType::Message,
                Arc::new(NoopErrorHandler),
            )
            .unwrap();
        assert_eq!(
            t.last_lane.load(Ordering::Relaxed),
            0,
            "send_message is lane 0"
        );
    }
    assert!(backend.lanes(InstanceId::new_v4()).is_err());
}

#[tokio::test]
async fn test_send_message_routes_to_primary() {
    let t = MockTransport::new("tcp", true);
    let (backend, _streams) = VeloBackend::new(vec![t.clone() as Arc<dyn Transport>], None)
        .await
        .unwrap();

    let peer = make_peer_info(&["tcp"]);
    let peer_id = peer.instance_id();
    backend.register_peer(peer).unwrap();

    let outcome = backend
        .send_message(
            peer_id,
            Bytes::from_static(&[1]),
            Bytes::from_static(&[2]),
            MessageType::Message,
            Arc::new(NoopErrorHandler),
        )
        .unwrap();

    assert!(
        matches!(outcome, SendOutcome::Admitted),
        "a transport with room reports Admitted"
    );
    assert_eq!(t.send_count.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn test_send_message_pending_admission() {
    // A saturated per-target channel should surface SendOutcome::Pending, and
    // the admission must resolve once the channel has room again.
    let t = MockTransport::new_saturating("tcp");
    let (backend, _streams) = VeloBackend::new(vec![t.clone() as Arc<dyn Transport>], None)
        .await
        .unwrap();

    let peer = make_peer_info(&["tcp"]);
    let peer_id = peer.instance_id();
    backend.register_peer(peer).unwrap();

    let send = || {
        backend
            .send_message(
                peer_id,
                Bytes::from_static(&[1]),
                Bytes::from_static(&[2]),
                MessageType::Message,
                Arc::new(NoopErrorHandler),
            )
            .unwrap()
    };

    assert!(send().is_admitted(), "the first send fills the one slot");

    let admission = match send() {
        SendOutcome::Pending(admission) => admission,
        SendOutcome::Admitted => panic!("a full channel must not report Admitted"),
    };
    assert_eq!(admission.state(), AdmissionState::Pending);

    t.drain_one();
    tokio::time::timeout(Duration::from_secs(5), admission)
        .await
        .expect("admission should resolve once the channel drains")
        .expect("the frame should be admitted, not failed");
}

#[tokio::test]
async fn test_consumer_hook_does_not_suppress_backend_bookkeeping() {
    // The backend installs its metric/error hook on a Pending admission before
    // handing it to the caller. Hooks used to be a last-wins slot, so a caller
    // attaching its own observer silently disabled the backend's error
    // reporting. This pins the additive contract end to end.
    let t = MockTransport::new_saturating("tcp");
    let (backend, _streams) = VeloBackend::new(vec![t.clone() as Arc<dyn Transport>], None)
        .await
        .unwrap();

    let peer = make_peer_info(&["tcp"]);
    let peer_id = peer.instance_id();
    backend.register_peer(peer).unwrap();

    let handler = Arc::new(CountingErrorHandler::default());
    let send = || {
        backend
            .send_message(
                peer_id,
                Bytes::from_static(&[1]),
                Bytes::from_static(&[2]),
                MessageType::Message,
                handler.clone(),
            )
            .unwrap()
    };

    assert!(send().is_admitted(), "the first send fills the one slot");
    let admission = match send() {
        SendOutcome::Pending(admission) => admission,
        SendOutcome::Admitted => panic!("a full channel must not report Admitted"),
    };

    // The caller's observer joins the backend's hook rather than replacing it.
    let observed = Arc::new(AtomicBool::new(false));
    let observer = Arc::clone(&observed);
    let admission = admission.on_resolved(move |result| {
        assert!(result.is_err(), "this admission is about to be failed");
        observer.store(true, Ordering::Relaxed);
    });

    t.fail_all();
    tokio::time::timeout(Duration::from_secs(5), admission)
        .await
        .expect("admission should resolve on epoch failure")
        .expect_err("a failed epoch must fail the admission");

    assert!(
        observed.load(Ordering::Relaxed),
        "the caller's observer must run"
    );
    assert_eq!(
        handler.calls.load(Ordering::Relaxed),
        1,
        "the backend's on_error must still run for the failed frame"
    );
}

/// `unregister_peer` drops the peer's routes and worker mapping, and asks
/// every transport to forget it, also one that refused it at registration:
/// that transport is not in the routes, but it can still hold the peer from
/// an earlier registration that it accepted. Other peers keep their routes,
/// and a second call changes nothing.
#[tokio::test]
async fn unregister_peer_drops_routes_and_tells_every_transport() {
    let tcp = MockTransport::new("tcp", true);
    let refuses = MockTransport::new("http", false);
    let (backend, _streams) = VeloBackend::new(
        vec![
            tcp.clone() as Arc<dyn Transport>,
            refuses.clone() as Arc<dyn Transport>,
        ],
        None,
    )
    .await
    .unwrap();

    let gone = make_peer_info(&["tcp", "http"]);
    let stays = make_peer_info(&["tcp", "http"]);
    let (gone_id, stays_id) = (gone.instance_id(), stays.instance_id());
    backend.register_peer(gone).unwrap();
    backend.register_peer(stays).unwrap();

    backend.unregister_peer(gone_id);
    assert!(!backend.is_registered(gone_id));
    assert!(backend.alternative_transport_keys(gone_id).is_none());
    assert!(
        backend
            .try_translate_worker_id(gone_id.worker_id())
            .is_err()
    );
    for transport in [&tcp, &refuses] {
        assert_eq!(*transport.unregistered.lock().unwrap(), vec![gone_id]);
    }
    let send = |target| {
        backend.send_message(
            target,
            Bytes::new(),
            Bytes::new(),
            MessageType::Message,
            Arc::new(NoopErrorHandler),
        )
    };
    let err = send(gone_id).unwrap_err();
    assert!(matches!(
        err.downcast_ref::<VeloBackendError>(),
        Some(VeloBackendError::InstanceNotRegistered(id)) if *id == gone_id
    ));

    assert!(backend.is_registered(stays_id));
    assert_eq!(
        backend
            .try_translate_worker_id(stays_id.worker_id())
            .unwrap(),
        stays_id
    );
    assert!(send(stays_id).is_ok());

    backend.unregister_peer(gone_id);
    assert!(backend.is_registered(stays_id));
}

#[tokio::test]
async fn test_send_message_unregistered_peer() {
    let t = MockTransport::new("tcp", true);
    let (backend, _streams) = VeloBackend::new(vec![t as Arc<dyn Transport>], None)
        .await
        .unwrap();

    let result = backend.send_message(
        InstanceId::new_v4(),
        Bytes::new(),
        Bytes::new(),
        MessageType::Message,
        Arc::new(NoopErrorHandler),
    );
    assert!(result.is_err());
}

#[tokio::test]
async fn test_try_translate_worker_id_not_found() {
    let t = MockTransport::new("tcp", true);
    let (backend, _streams) = VeloBackend::new(vec![t as Arc<dyn Transport>], None)
        .await
        .unwrap();

    let result = backend.try_translate_worker_id(InstanceId::new_v4().worker_id());
    assert!(matches!(
        result,
        Err(VeloBackendError::WorkerNotRegistered(_))
    ));
}

#[tokio::test]
async fn failed_start_closes_all_transports_already_started() {
    let first = MockTransport::new("first", true);
    let mut failing = MockTransport::new("failing", true);
    Arc::get_mut(&mut failing).unwrap().fail_start = true;
    let result = VeloBackend::new(
        vec![
            first.clone() as Arc<dyn Transport>,
            failing.clone() as Arc<dyn Transport>,
        ],
        None,
    )
    .await;
    assert!(result.is_err());
    assert!(first.shut_down.load(Ordering::Relaxed));
    assert!(first.closed.load(Ordering::Relaxed));
    assert!(failing.started.load(Ordering::Relaxed));
    assert!(!failing.shut_down.load(Ordering::Relaxed));
    assert!(!failing.closed.load(Ordering::Relaxed));
}

#[tokio::test]
async fn test_graceful_shutdown_calls_all_transports() {
    let t1 = MockTransport::new("tcp", true);
    let t2 = MockTransport::new("http", true);
    let (backend, _streams) = VeloBackend::new(
        vec![
            t1.clone() as Arc<dyn Transport>,
            t2.clone() as Arc<dyn Transport>,
        ],
        None,
    )
    .await
    .unwrap();

    backend
        .graceful_shutdown(ShutdownPolicy::Timeout(Duration::from_millis(100)))
        .await;

    assert!(t1.drained.load(Ordering::Relaxed));
    assert!(t2.drained.load(Ordering::Relaxed));
    assert!(t1.shut_down.load(Ordering::Relaxed));
    assert!(t2.shut_down.load(Ordering::Relaxed));
    // Graceful shutdown returns only after each transport's close finished on
    // the wire; a QUIC transport relies on this to deliver its tail.
    assert!(
        t1.closed.load(Ordering::Relaxed),
        "graceful_shutdown did not await closed()"
    );
    assert!(
        t2.closed.load(Ordering::Relaxed),
        "graceful_shutdown did not await closed()"
    );
    assert!(backend.shutdown_state().is_draining());
    assert!(backend.shutdown_state().teardown_token().is_cancelled());
}

#[tokio::test]
async fn final_messenger_drop_stops_transports_once_after_any_teardown_path() {
    for prior_shutdown in ["none", "graceful", "token"] {
        let transport = MockTransport::new("mock", true);
        let messenger = crate::messenger::MessengerParts::new()
            .add_transport(transport.clone())
            .build()
            .await
            .unwrap();
        match prior_shutdown {
            "graceful" => {
                messenger
                    .graceful_shutdown(ShutdownPolicy::WaitForever)
                    .await
            }
            "token" => messenger
                .backend()
                .shutdown_state()
                .teardown_token()
                .cancel(),
            _ => {}
        }
        let backend = messenger.backend().clone();
        drop(messenger);
        backend
            .teardown
            .get()
            .expect("drop did not request teardown")
            .clone()
            .await
            .unwrap();
        assert_eq!(
            transport.shutdown_calls.load(Ordering::Relaxed),
            1,
            "{prior_shutdown}"
        );
    }
}

/// A cancelled waiter must not interrupt hooks or let another caller skip them.
#[tokio::test]
async fn concurrent_shutdown_waits_for_hooks_after_first_waiter_is_cancelled() {
    let mut transport = MockTransport::new("mock", true);
    let (entered_tx, entered) = flume::bounded(1);
    let (release, release_rx) = flume::bounded(1);
    Arc::get_mut(&mut transport).unwrap().shutdown_block = Some((entered_tx, release_rx));
    let messenger = crate::messenger::MessengerParts::new()
        .add_transport(transport.clone())
        .build()
        .await
        .unwrap();
    let first_owner = messenger.clone();
    let first = tokio::spawn(async move {
        first_owner
            .graceful_shutdown(ShutdownPolicy::WaitForever)
            .await;
    });
    tokio::time::timeout(Duration::from_secs(2), entered.recv_async())
        .await
        .unwrap()
        .unwrap();
    let mut second = Box::pin(messenger.graceful_shutdown(ShutdownPolicy::WaitForever));
    assert!(futures::poll!(second.as_mut()).is_pending());
    first.abort();
    assert!(first.await.unwrap_err().is_cancelled());
    assert!(futures::poll!(second.as_mut()).is_pending());
    assert!(!transport.closed.load(Ordering::Relaxed));
    release.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(2), second)
        .await
        .unwrap();
    assert!(transport.closed.load(Ordering::Relaxed));
}

/// Drop must return while the hook is still blocked, even on one Tokio thread.
#[tokio::test]
async fn final_drop_does_not_join_a_blocked_shutdown_hook() {
    let mut transport = MockTransport::new("mock", true);
    let (entered_tx, entered) = flume::bounded(1);
    let (release, release_rx) = flume::bounded(1);
    Arc::get_mut(&mut transport).unwrap().shutdown_block = Some((entered_tx, release_rx));
    let messenger = crate::messenger::MessengerParts::new()
        .add_transport(transport.clone())
        .build()
        .await
        .unwrap();
    let backend = messenger.backend().clone();
    drop(messenger);
    tokio::time::timeout(Duration::from_secs(2), entered.recv_async())
        .await
        .unwrap()
        .unwrap();
    assert!(!transport.shutdown_complete.load(Ordering::Acquire));
    release.send(()).unwrap();
    backend.request_teardown().await.unwrap();
}

#[test]
fn final_drop_runs_hooks_outside_tokio_and_after_runtime_shutdown() {
    for stop_runtime in [false, true] {
        let mut transport = MockTransport::new("mock", true);
        let (entered_tx, entered) = flume::bounded(1);
        let (release, release_rx) = flume::bounded(1);
        Arc::get_mut(&mut transport).unwrap().shutdown_block = Some((entered_tx, release_rx));
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let messenger = runtime
            .block_on(
                crate::messenger::MessengerParts::new()
                    .add_transport(transport.clone())
                    .build(),
            )
            .unwrap();
        let backend = messenger.backend().clone();
        let runtime = if stop_runtime {
            drop(runtime);
            None
        } else {
            Some(runtime)
        };
        drop(messenger);
        entered.recv_timeout(Duration::from_secs(2)).unwrap();
        assert!(!transport.shutdown_complete.load(Ordering::Acquire));
        release.send(()).unwrap();
        futures::executor::block_on(backend.request_teardown()).unwrap();
        drop(runtime);
    }
}

/// A finished teardown failure must be visible however the task that asks is
/// doing. Reading it by polling the completion asked Tokio's cooperative
/// budget for permission, so a task that had spent its budget saw no failure,
/// and a retry drained again.
#[tokio::test]
async fn a_teardown_failure_is_seen_with_the_coop_budget_spent() {
    use futures::FutureExt;
    // Each ready oneshot poll spends one unit of the task's budget.
    fn spend_coop_budget() {
        for _ in 0..1024 {
            let (tx, rx) = tokio::sync::oneshot::channel::<()>();
            let _ = tx.send(());
            let _ = rx.now_or_never();
        }
    }
    let mut transport = MockTransport::new("mock", true);
    Arc::get_mut(&mut transport).unwrap().shutdown_panics = true;
    let messenger = crate::messenger::MessengerParts::new()
        .add_transport(transport.clone())
        .build()
        .await
        .unwrap();
    let backend = Arc::clone(messenger.backend());
    // Started with no waiter, so nothing else ever polls the completion.
    backend.shutdown_now();
    let seen = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            spend_coop_budget();
            if backend.teardown_failure().is_some() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await;
    assert!(
        seen.is_ok(),
        "a finished teardown failure was hidden from a task that spent its budget"
    );
}

#[tokio::test]
async fn failed_teardown_never_reports_successful_shutdown() {
    use futures::FutureExt;
    let mut transport = MockTransport::new("mock", true);
    Arc::get_mut(&mut transport).unwrap().shutdown_panics = true;
    let messenger = crate::messenger::MessengerParts::new()
        .add_transport(transport.clone())
        .build()
        .await
        .unwrap();
    let mut drains = Vec::new();
    for _ in 0..2 {
        let result =
            std::panic::AssertUnwindSafe(messenger.graceful_shutdown(ShutdownPolicy::WaitForever))
                .catch_unwind()
                .await;
        assert!(result.is_err());
        assert!(!transport.closed.load(Ordering::Relaxed));
        drains.push(transport.drain_calls.load(Ordering::Relaxed));
    }
    // A retry fails at once: the failed teardown is final, so draining again
    // would only spend the caller's budget.
    assert_eq!(drains[0], drains[1], "the retry ran the drain again");
}

/// A panicking hook must not skip the hooks after it. Teardown runs once, so a
/// skipped hook would never run: its threads and registered memory would stay
/// for the life of the process. Both hooks panic here, so the result does not
/// depend on the order in which the backend's map visits them.
#[tokio::test]
async fn a_failed_hook_does_not_skip_the_other_hooks() {
    let mut first = MockTransport::new("mock_a", true);
    Arc::get_mut(&mut first).unwrap().shutdown_panics = true;
    let mut second = MockTransport::new("mock_b", true);
    Arc::get_mut(&mut second).unwrap().shutdown_panics = true;
    let messenger = crate::messenger::MessengerParts::new()
        .add_transport(first.clone())
        .add_transport(second.clone())
        .build()
        .await
        .unwrap();
    let backend = messenger.backend().clone();
    drop(messenger);
    assert!(backend.request_teardown().await.is_err());
    assert!(first.shut_down.load(Ordering::Relaxed));
    assert!(second.shut_down.load(Ordering::Relaxed));
}

/// A failed build stops the transports that started. If one of their hooks
/// panicked, its `closed` may wait on state the hook never set up, so the
/// build must return its error without waiting for it.
#[tokio::test]
async fn failed_build_with_a_panicking_hook_returns_without_closing() {
    let mut started = MockTransport::new("started", true);
    Arc::get_mut(&mut started).unwrap().shutdown_panics = true;
    let mut failing = MockTransport::new("failing", true);
    Arc::get_mut(&mut failing).unwrap().fail_start = true;
    let result = tokio::time::timeout(
        Duration::from_secs(2),
        VeloBackend::new(vec![started.clone(), failing.clone()], None),
    )
    .await
    .expect("a failed build waited on a transport whose hook failed");
    assert!(result.is_err());
    assert!(started.shut_down.load(Ordering::Relaxed));
}

/// A node with the mux off and no stream config has no remote stream
/// transport, so `build` refuses it. It must refuse before it starts a
/// transport: a started transport has bound its listener and spawned its
/// tasks, and a failed build would have to tear them down again.
#[tokio::test]
async fn a_disabled_mux_without_a_stream_config_fails_before_a_transport_starts() {
    let transport = MockTransport::new("mock", true);
    let result = crate::Velo::builder()
        .add_transport(transport.clone())
        .messenger_mux(crate::streaming::MuxConfig {
            enabled: false,
            ..Default::default()
        })
        .unwrap()
        .build()
        .await;
    let error = result
        .err()
        .expect("a node with no stream transport was built");
    assert!(error.to_string().contains("stream_config"), "{error}");
    assert!(
        !transport.started.load(Ordering::Relaxed),
        "the build started a transport before it refused the mode"
    );
}

/// Two clones that call `shutdown` together run its messenger half once:
/// one runs it, the other waits on the shared lock and returns when it is
/// done. A later call runs nothing either. Each run drains the transport, so
/// the mock's drain count tells one run from two; a node shut down once
/// gives the count for one run.
#[tokio::test]
async fn concurrent_shutdowns_through_two_clones_drain_once() {
    async fn node() -> (crate::Velo, Arc<MockTransport>) {
        let transport = MockTransport::new("mock", true);
        let velo = crate::Velo::builder()
            .add_transport(transport.clone())
            .build()
            .await
            .unwrap();
        (velo, transport)
    }
    let bound = Duration::from_secs(10);
    let (once, once_transport) = node().await;
    tokio::time::timeout(bound, once.shutdown(ShutdownPolicy::WaitForever))
        .await
        .expect("a shutdown did not return");
    let one_run = once_transport.drain_calls.load(Ordering::Relaxed);
    assert!(one_run > 0, "a shutdown did not drain the transport");

    let (velo, transport) = node().await;
    let clone = velo.clone();
    tokio::time::timeout(bound, async {
        tokio::join!(
            velo.shutdown(ShutdownPolicy::WaitForever),
            clone.shutdown(ShutdownPolicy::WaitForever),
        )
    })
    .await
    .expect("two concurrent shutdowns did not both return");
    assert_eq!(
        transport.drain_calls.load(Ordering::Relaxed),
        one_run,
        "both clones ran the shutdown sequence"
    );
    tokio::time::timeout(bound, clone.shutdown(ShutdownPolicy::WaitForever))
        .await
        .expect("a later shutdown did not return");
    assert_eq!(
        transport.drain_calls.load(Ordering::Relaxed),
        one_run,
        "a later shutdown ran the sequence again"
    );
}

/// A retry after a failed teardown must fail at once. Teardown ran once and
/// failed for good, so running the drain and the RDMA sweep again only spends
/// their budget (30 s by default for the sweep) before the same panic.
#[tokio::test]
async fn velo_shutdown_retry_after_a_failed_hook_skips_the_drain() {
    use futures::FutureExt;
    let mut transport = MockTransport::new("mock", true);
    Arc::get_mut(&mut transport).unwrap().shutdown_panics = true;
    let velo = crate::Velo::builder()
        .add_transport(transport.clone())
        .build()
        .await
        .unwrap();
    let first = std::panic::AssertUnwindSafe(velo.shutdown(ShutdownPolicy::WaitForever))
        .catch_unwind()
        .await;
    assert!(first.is_err());
    let drains = transport.drain_calls.load(Ordering::Relaxed);
    let retry = std::panic::AssertUnwindSafe(velo.shutdown(ShutdownPolicy::WaitForever))
        .catch_unwind()
        .await;
    assert!(retry.is_err(), "a retry reported a failed teardown as done");
    assert_eq!(
        transport.drain_calls.load(Ordering::Relaxed),
        drains,
        "the retry ran the drain again"
    );
}

/// The same, when the first attempt was cut off while the hooks ran: no
/// waiter saw the failure, so the retry must look at the finished teardown
/// itself, not at what an earlier waiter observed.
#[tokio::test]
async fn velo_shutdown_retry_sees_a_failure_no_waiter_observed() {
    use futures::FutureExt;
    let mut transport = MockTransport::new("mock", true);
    let (entered_tx, entered) = flume::bounded(1);
    let (release, release_rx) = flume::bounded(1);
    {
        let mock = Arc::get_mut(&mut transport).unwrap();
        mock.shutdown_panics = true;
        mock.shutdown_block = Some((entered_tx, release_rx));
    }
    let velo = crate::Velo::builder()
        .add_transport(transport.clone())
        .build()
        .await
        .unwrap();
    {
        let first = velo.shutdown(ShutdownPolicy::WaitForever);
        tokio::pin!(first);
        tokio::select! {
            _ = &mut first => panic!("shutdown finished while its hook was blocked"),
            _ = entered.recv_async() => {}
        }
    }
    release.send(()).unwrap();
    // The hook now panics on the teardown thread. Wait for that result without
    // waiting on the completion, which would be a waiter observing it.
    let backend = velo.messenger().backend().clone();
    tokio::time::timeout(Duration::from_secs(5), async {
        while backend.teardown_failure().is_none() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the teardown thread never finished");
    let drains = transport.drain_calls.load(Ordering::Relaxed);
    let retry = std::panic::AssertUnwindSafe(velo.shutdown(ShutdownPolicy::WaitForever))
        .catch_unwind()
        .await;
    assert!(retry.is_err());
    assert_eq!(
        transport.drain_calls.load(Ordering::Relaxed),
        drains,
        "the retry ran the drain again"
    );
}

#[tokio::test]
async fn test_peer_info_roundtrip() {
    let t = MockTransport::new("tcp", true);
    let (backend, _streams) = VeloBackend::new(vec![t as Arc<dyn Transport>], None)
        .await
        .unwrap();

    let info = backend.peer_info();
    assert_eq!(info.instance_id(), backend.instance_id());
}

#[tokio::test]
async fn cancelled_start_stops_only_completed_transports() {
    let ready = MockTransport::new("ready", true);
    let mut pending = MockTransport::new("pending", true);
    Arc::get_mut(&mut pending).unwrap().pending_start = true;
    let mut build = Box::pin(VeloBackend::new(vec![ready.clone(), pending.clone()], None));
    assert!(futures::poll!(build.as_mut()).is_pending());
    assert!(ready.started.load(Ordering::Relaxed));
    assert!(pending.started.load(Ordering::Relaxed));
    assert!(!ready.shut_down.load(Ordering::Relaxed));
    assert!(!pending.shut_down.load(Ordering::Relaxed));
    drop(build);
    assert!(ready.shut_down.load(Ordering::Relaxed));
    assert!(!pending.shut_down.load(Ordering::Relaxed));
}

/// Records what the backend told it, in order.
#[derive(Default)]
struct RecordingObserver {
    events: parking_lot::Mutex<Vec<(&'static str, InstanceId)>>,
}

impl PeerTableObserver for RecordingObserver {
    fn registered(&self, peer: &PeerInfo) {
        self.events.lock().push(("registered", peer.instance_id()));
    }

    fn unregistered(&self, instance_id: InstanceId) {
        self.events.lock().push(("unregistered", instance_id));
    }
}

/// The backend's peer table is the one every registration path goes
/// through, so it is where the stream transport's table is kept in step.
/// The observer hears of a peer only once a messenger transport accepted it,
/// so a refused peer is not half-registered, and it hears of every
/// unregister, which is idempotent there as it is here. Only one observer
/// can be installed, and it first hears of the peers registered before it.
#[tokio::test]
async fn the_peer_table_observer_follows_registration() {
    let accepting = MockTransport::new("tcp", true);
    let (backend, _streams) = VeloBackend::new(vec![accepting as Arc<dyn Transport>], None)
        .await
        .unwrap();
    let early = make_peer_info(&["tcp"]);
    let early_id = early.instance_id();
    backend.register_peer(early).unwrap();
    let observer = Arc::new(RecordingObserver::default());
    backend
        .set_peer_observer(Arc::clone(&observer) as Arc<dyn PeerTableObserver>)
        .unwrap();
    assert!(
        backend
            .set_peer_observer(Arc::new(RecordingObserver::default()))
            .is_err()
    );

    let peer = make_peer_info(&["tcp"]);
    let id = peer.instance_id();
    backend.register_peer(peer).unwrap();
    backend.unregister_peer(id);
    backend.unregister_peer(id);
    assert_eq!(
        *observer.events.lock(),
        [
            ("registered", early_id),
            ("registered", id),
            ("unregistered", id),
            ("unregistered", id)
        ]
    );

    let refusing = MockTransport::new("tcp", false);
    let (backend, _streams) = VeloBackend::new(vec![refusing as Arc<dyn Transport>], None)
        .await
        .unwrap();
    let observer = Arc::new(RecordingObserver::default());
    backend
        .set_peer_observer(Arc::clone(&observer) as Arc<dyn PeerTableObserver>)
        .unwrap();
    assert!(backend.register_peer(make_peer_info(&["tcp"])).is_err());
    assert!(observer.events.lock().is_empty());
}

/// Register and unregister may finish in either order, but their final
/// messenger and stream tables must agree.
#[tokio::test]
async fn a_delayed_unregister_does_not_erase_a_new_stream_registration() {
    struct PausedUnregister {
        inner: Arc<MockTransport>,
        entered: flume::Sender<()>,
        release: flume::Receiver<()>,
    }

    impl Transport for PausedUnregister {
        fn key(&self) -> TransportKey {
            self.inner.key()
        }

        fn address(&self) -> WorkerAddress {
            self.inner.address()
        }

        fn register(&self, peer: PeerInfo) -> Result<(), TransportError> {
            self.inner.register(peer)
        }

        fn unregister(&self, peer: InstanceId) {
            self.inner.unregister(peer);
            self.entered.send(()).unwrap();
            self.release.recv_timeout(Duration::from_secs(5)).unwrap();
        }

        fn send_message(
            &self,
            target: InstanceId,
            header: Bytes,
            payload: Bytes,
            kind: MessageType,
            on_error: Arc<dyn TransportErrorHandler>,
        ) -> SendOutcome {
            self.inner
                .send_message(target, header, payload, kind, on_error)
        }

        fn start(
            &self,
            id: InstanceId,
            adapter: TransportAdapter,
            runtime: tokio::runtime::Handle,
        ) -> BoxFuture<'_, anyhow::Result<()>> {
            self.inner.start(id, adapter, runtime)
        }

        fn shutdown(&self) {
            self.inner.shutdown();
        }

        fn begin_drain(&self) {
            self.inner.begin_drain();
        }

        fn closed(&self) -> BoxFuture<'_, ()> {
            self.inner.closed()
        }

        fn check_health(
            &self,
            id: InstanceId,
            timeout: Duration,
        ) -> BoxFuture<'_, Result<(), HealthCheckError>> {
            self.inner.check_health(id, timeout)
        }
    }

    let (entered_tx, entered_rx) = flume::bounded(1);
    let (release_tx, release_rx) = flume::bounded(1);
    let transport = Arc::new(PausedUnregister {
        inner: MockTransport::new("tcp", true),
        entered: entered_tx,
        release: release_rx,
    });
    let (backend, _streams) = VeloBackend::new(vec![transport], None).await.unwrap();
    let backend = Arc::new(backend);
    let stream = crate::streaming::TcpFrameTransport::new(std::net::Ipv4Addr::LOCALHOST.into())
        .await
        .unwrap();
    let remote = crate::streaming::TcpFrameTransport::new(std::net::Ipv4Addr::LOCALHOST.into())
        .await
        .unwrap();
    let erased: Arc<dyn crate::streaming::FrameTransport> = stream.clone();
    backend
        .set_peer_observer(Arc::new(
            crate::streaming::peer_table::StreamPeerTable::new(Arc::downgrade(&erased)),
        ))
        .unwrap();
    let peer =
        crate::streaming::peer_table::complete_peer_info(make_peer_info(&["tcp"]), remote.as_ref());
    let id = peer.instance_id();
    backend.register_peer(peer.clone()).unwrap();
    assert!(stream.knows_peer(id.worker_id()));

    let unregistering = Arc::clone(&backend);
    let unregister = std::thread::spawn(move || unregistering.unregister_peer(id));
    tokio::time::timeout(Duration::from_secs(5), entered_rx.recv_async())
        .await
        .unwrap()
        .unwrap();
    let registering = Arc::clone(&backend);
    let (registered_tx, registered_rx) = flume::bounded(1);
    let register = std::thread::spawn(move || {
        registering.register_peer(peer).unwrap();
        registered_tx.send(()).unwrap();
    });
    // A serialized implementation can finish registering after the release.
    // The deadline releases unregister in that case without assuming an order.
    let _ = tokio::time::timeout(Duration::from_secs(1), registered_rx.recv_async()).await;
    release_tx.send(()).unwrap();
    unregister.join().unwrap();
    register.join().unwrap();

    let messenger_knows = backend.is_registered(id);
    let stream_knows = stream.knows_peer(id.worker_id());
    let connect_error = if messenger_knows {
        let bound = crate::streaming::FrameTransport::bind(remote.as_ref(), 1, 1)
            .await
            .unwrap();
        let connected = erased.connect(id.worker_id(), 1, 1, None).await;
        let error = connected.as_ref().err().map(|error| format!("{error:#}"));
        drop(connected);
        drop(bound);
        error
    } else {
        None
    };
    stream.shutdown().await;
    remote.shutdown().await;
    backend.graceful_shutdown(ShutdownPolicy::WaitForever).await;
    assert_eq!(
        stream_knows, messenger_knows,
        "the delayed unregister erases the re-registered peer's stream route; connect error: {connect_error:?}"
    );
    assert!(connect_error.is_none(), "{connect_error:?}");
}

/// A transport can queue `_hello` as soon as it starts. A successful
/// handshake must leave its stream endpoint registered after the build.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_hello_queued_at_startup_reaches_the_stream_table() {
    struct QueuedHello {
        inner: Arc<MockTransport>,
        header: Bytes,
        payload: Bytes,
        answered: flume::Sender<()>,
    }

    impl Transport for QueuedHello {
        fn key(&self) -> TransportKey {
            self.inner.key()
        }

        fn address(&self) -> WorkerAddress {
            self.inner.address()
        }

        fn register(&self, peer: PeerInfo) -> Result<(), TransportError> {
            self.inner.register(peer)
        }

        fn send_message(
            &self,
            target: InstanceId,
            header: Bytes,
            payload: Bytes,
            kind: MessageType,
            on_error: Arc<dyn TransportErrorHandler>,
        ) -> SendOutcome {
            if matches!(kind, MessageType::Response) {
                serde_json::from_slice::<crate::messenger::server::system_handlers::HandlersResponse>(
                    &payload,
                )
                .unwrap();
                self.answered.send(()).unwrap();
            }
            self.inner
                .send_message(target, header, payload, kind, on_error)
        }

        fn start(
            &self,
            id: InstanceId,
            adapter: TransportAdapter,
            runtime: tokio::runtime::Handle,
        ) -> BoxFuture<'_, anyhow::Result<()>> {
            Box::pin(async move {
                self.inner.start(id, adapter.clone(), runtime).await?;
                assert!(matches!(
                    adapter.admit_message(self.header.clone(), self.payload.clone()),
                    AdmitOutcome::Admitted
                ));
                Ok(())
            })
        }

        fn shutdown(&self) {
            self.inner.shutdown();
        }

        fn begin_drain(&self) {
            self.inner.begin_drain();
        }

        fn closed(&self) -> BoxFuture<'_, ()> {
            self.inner.closed()
        }

        fn check_health(
            &self,
            id: InstanceId,
            timeout: Duration,
        ) -> BoxFuture<'_, Result<(), HealthCheckError>> {
            self.inner.check_health(id, timeout)
        }
    }

    let remote = crate::streaming::TcpFrameTransport::new(std::net::Ipv4Addr::LOCALHOST.into())
        .await
        .unwrap();
    let peer =
        crate::streaming::peer_table::complete_peer_info(make_peer_info(&["tcp"]), remote.as_ref());
    let id = peer.instance_id();
    let responses = crate::messenger::common::responses::ResponseManager::with_capacity(
        id.worker_id().as_u64(),
        1,
        None,
    );
    let response = responses.register_outcome().unwrap();
    let message = crate::messenger::common::messages::ActiveMessage {
        metadata: crate::messenger::common::messages::MessageMetadata::new_unary(
            response.response_id(),
            "_hello".to_string(),
            None,
        ),
        payload: Bytes::from(
            serde_json::to_vec(&crate::messenger::server::system_handlers::HelloRequest {
                peer_info: peer,
            })
            .unwrap(),
        ),
    };
    let (header, payload, _) = message.encode().unwrap();
    for attempt in 0..100 {
        let (answered_tx, answered_rx) = flume::bounded(1);
        let transport = Arc::new(QueuedHello {
            inner: MockTransport::new("tcp", true),
            header: header.clone(),
            payload: payload.clone(),
            answered: answered_tx,
        });
        let node = crate::Velo::builder()
            .add_transport(transport)
            .stream_bind_addr(std::net::Ipv4Addr::LOCALHOST.into())
            .build()
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), answered_rx.recv_async())
            .await
            .unwrap()
            .unwrap();
        let messenger_knows = node.messenger().backend().is_registered(id);
        let Some(crate::OwnedStreamTransport::Tcp(stream)) = &node.inner.stream_owner.transport
        else {
            unreachable!();
        };
        let stream_knows = stream.knows_peer(id.worker_id());
        let connect_error = if stream_knows {
            None
        } else {
            Some(
                crate::streaming::FrameTransport::connect(
                    stream.as_ref(),
                    id.worker_id(),
                    1,
                    1,
                    None,
                )
                .await
                .unwrap_err()
                .to_string(),
            )
        };
        node.shutdown(ShutdownPolicy::WaitForever).await;
        if !stream_knows {
            remote.shutdown().await;
        }
        assert!(messenger_knows);
        assert!(
            stream_knows,
            "startup _hello missed the stream table on attempt {attempt}; connect error: {connect_error:?}"
        );
    }
    remote.shutdown().await;
}

/// A failed send's error handler can register another peer without entering the failed gate.
#[tokio::test]
async fn unregister_allows_send_error_handlers_to_register_another_peer() {
    struct RegisterOnError {
        backend: Arc<VeloBackend>,
        peer: PeerInfo,
        completed: AtomicUsize,
        workers: parking_lot::Mutex<Vec<std::thread::JoinHandle<()>>>,
    }

    impl TransportErrorHandler for RegisterOnError {
        fn on_error(&self, _: Bytes, _: Bytes, _: String) {
            let backend = Arc::clone(&self.backend);
            let peer = self.peer.clone();
            let (entered_tx, entered_rx) = flume::bounded(1);
            let (done_tx, done_rx) = flume::bounded(1);
            self.workers.lock().push(std::thread::spawn(move || {
                entered_tx.send(()).unwrap();
                backend.register_peer(peer).unwrap();
                let _ = done_tx.send(());
            }));
            entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            // Bound a re-entrant registration so the test can release unregister and join the worker.
            if done_rx.recv_timeout(Duration::from_secs(1)).is_ok() {
                self.completed.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let tcp = Arc::new(
        crate::transports::tcp::TcpTransportBuilder::new()
            .from_listener(listener)
            .unwrap()
            .channel_capacity(1)
            .build()
            .unwrap(),
    );
    let (backend, _streams) = VeloBackend::new(vec![tcp.clone()], None).await.unwrap();
    let backend = Arc::new(backend);
    let peer = PeerInfo::new(InstanceId::new_v4(), tcp.address());
    let id = peer.instance_id();
    backend.register_peer(peer).unwrap();
    let alternate = PeerInfo::new(InstanceId::new_v4(), tcp.address());
    let alternate_id = alternate.instance_id();
    let errors = Arc::new(RegisterOnError {
        backend: Arc::clone(&backend),
        peer: alternate,
        completed: AtomicUsize::new(0),
        workers: Default::default(),
    });
    errors.on_error(Bytes::new(), Bytes::new(), "control".into());
    assert_eq!(errors.completed.load(Ordering::Relaxed), 1);

    // No yield on this runtime: the writer and gate driver cannot drain the one-slot channel yet.
    assert!(
        backend
            .send_message(
                id,
                Bytes::new(),
                Bytes::new(),
                MessageType::Message,
                Arc::new(NoopErrorHandler)
            )
            .unwrap()
            .is_admitted()
    );
    let pending = backend
        .send_message(
            id,
            Bytes::new(),
            Bytes::new(),
            MessageType::Message,
            errors.clone(),
        )
        .unwrap()
        .into_pending()
        .expect("the second send must wait in the gate");
    assert_eq!(pending.state(), AdmissionState::Pending);
    backend.unregister_peer(id);
    for worker in std::mem::take(&mut *errors.workers.lock()) {
        worker.join().unwrap();
    }
    assert_eq!(pending.state(), AdmissionState::Failed);
    assert!(backend.is_registered(alternate_id));
    backend.graceful_shutdown(ShutdownPolicy::WaitForever).await;
    assert_eq!(
        errors.completed.load(Ordering::Relaxed),
        2,
        "the send error handler's registration blocks until unregister releases the peer-table lock"
    );
}

/// How [`InlineFailTransport`] reports a failed send.
#[derive(Clone, Copy)]
enum InlineReport {
    /// `send_message` calls the send's error handler.
    InSend,
    /// `send_message` returns an admission that has already failed, so the
    /// backend's admission hook calls the handler while the send still runs.
    AdmissionHook,
    /// The transport keeps the first send and fails it from inside the next
    /// `send_message`, as TCP fails the frames of a dead connection when a
    /// send reaps it.
    LaterSend,
}

/// What the send's error handler registers.
#[derive(Clone, Copy)]
enum HandlerRecord {
    /// A record with routed fetch and no endpoint. Every transport refuses
    /// it, so its registration publishes no route and, without the
    /// registration lock, never needed the route shard.
    Refused,
    /// The record whose registration the test paused.
    Paused,
}

/// A send that [`InlineFailTransport`] keeps, to fail later.
type KeptSend = (Bytes, Bytes, Arc<dyn TransportErrorHandler>);

/// A transport whose sends fail, and whose next registration can pause
/// inside `register`.
struct InlineFailTransport {
    key: TransportKey,
    report: InlineReport,
    on_register: parking_lot::Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// The first send, for [`InlineReport::LaterSend`].
    kept: parking_lot::Mutex<Option<KeptSend>>,
    /// A gate whose channel is closed, so each admission fails before
    /// `send_message` returns it, for [`InlineReport::AdmissionHook`].
    closed: AdmissionGate<()>,
}

impl InlineFailTransport {
    fn new(report: InlineReport) -> Arc<Self> {
        let (tx, rx) = flume::bounded(1);
        drop(rx);
        Arc::new(Self {
            key: TransportKey::from("fail"),
            report,
            on_register: parking_lot::Mutex::new(None),
            kept: parking_lot::Mutex::new(None),
            closed: AdmissionGate::new(tx, tokio::runtime::Handle::current()),
        })
    }
}

impl Transport for InlineFailTransport {
    fn key(&self) -> TransportKey {
        self.key.clone()
    }

    fn address(&self) -> WorkerAddress {
        let mut b = WorkerAddressBuilder::new();
        b.add_entry(self.key.as_str(), Bytes::from_static(b"fail://local"))
            .unwrap();
        b.build().unwrap()
    }

    fn register(&self, peer: PeerInfo) -> Result<(), TransportError> {
        if peer
            .worker_address()
            .get_entry(self.key.as_str())
            .unwrap()
            .is_none()
        {
            return Err(TransportError::NoEndpoint);
        }
        let hook = self.on_register.lock().take();
        if let Some(hook) = hook {
            hook();
        }
        Ok(())
    }

    fn send_message(
        &self,
        _target: InstanceId,
        header: Bytes,
        payload: Bytes,
        _message_type: MessageType,
        on_error: Arc<dyn TransportErrorHandler>,
    ) -> SendOutcome {
        match self.report {
            InlineReport::InSend => {
                on_error.on_error(header, payload, "inline failure".to_string());
                SendOutcome::Admitted
            }
            InlineReport::AdmissionHook => self.closed.send(()),
            InlineReport::LaterSend => {
                let kept = self.kept.lock().take();
                match kept {
                    Some((header, payload, earlier)) => {
                        earlier.on_error(header, payload, "failed by a later send".to_string());
                    }
                    None => *self.kept.lock() = Some((header, payload, on_error)),
                }
                SendOutcome::Admitted
            }
        }
    }

    fn start(
        &self,
        _instance_id: InstanceId,
        _channels: TransportAdapter,
        _rt: tokio::runtime::Handle,
    ) -> BoxFuture<'_, anyhow::Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn shutdown(&self) {}

    fn check_health(
        &self,
        _instance_id: InstanceId,
        _timeout: Duration,
    ) -> BoxFuture<'_, Result<(), HealthCheckError>> {
        Box::pin(async { Ok(()) })
    }
}

/// Registers a peer from a send's error handler, and reports the result.
struct RegisterFromHandler {
    backend: Arc<VeloBackend>,
    peer: PeerInfo,
    entered: flume::Sender<()>,
    registered: flume::Sender<Result<(), VeloBackendError>>,
}

impl TransportErrorHandler for RegisterFromHandler {
    fn on_error(&self, _: Bytes, _: Bytes, _: String) {
        self.entered.send(()).unwrap();
        let _ = self
            .registered
            .send(self.backend.register_peer(self.peer.clone()));
    }
}

/// A new peer on `peer`'s `primary_transport` shard, or on another shard.
fn peer_beside(
    backend: &VeloBackend,
    peer: InstanceId,
    same_shard: bool,
    address: WorkerAddress,
) -> PeerInfo {
    let _held = backend.primary_transport.get(&peer).unwrap();
    loop {
        let candidate = InstanceId::new_v4();
        let locked = matches!(
            backend.primary_transport.try_get_mut(&candidate),
            dashmap::try_result::TryResult::Locked
        );
        if locked == same_shard {
            return PeerInfo::new(candidate, address);
        }
    }
}

/// A send to P fails, and its error handler registers Q while a registration
/// of Q is paused inside the transport. The handler must reach Q's
/// registration lock and wait there; when the paused registration goes on,
/// both registrations and the send finish within 2 s.
///
/// A send holds P's route shard while its transport runs. With Q on that
/// shard, the paused registration needs the shard to publish Q's route, and
/// the handler waits for Q's lock. A handler that ran while the send held
/// the shard would wait for a registration that waits for the send. So the
/// backend holds every failure reported on the sending thread until the
/// send drops its route, whichever send the failure belongs to.
///
/// The test checks both layers of the result, that each thread finished in
/// time and then what it returned, so a thread that panicked fails it. It
/// releases the paused registration only after the handler has queued on
/// Q's lock: the backend's contention count has then risen by one. It
/// counts only a registration that found the lock held, so it rises only
/// once the handler has tried Q's lock while the paused registration holds
/// it.
async fn error_handler_registers_during_a_registration(
    report: InlineReport,
    record: HandlerRecord,
    same_shard: bool,
) {
    let transport = InlineFailTransport::new(report);
    let (backend, _streams) = VeloBackend::new(vec![transport.clone()], None)
        .await
        .unwrap();
    let backend = Arc::new(backend);
    let peer_p = PeerInfo::new(InstanceId::new_v4(), transport.address());
    let p = peer_p.instance_id();
    backend.register_peer(peer_p).unwrap();
    let peer_q = peer_beside(&backend, p, same_shard, transport.address());
    let q = peer_q.instance_id();

    let (entered_tx, entered) = flume::unbounded();
    let (registered_tx, registered) = flume::unbounded();
    let handler = Arc::new(RegisterFromHandler {
        backend: Arc::clone(&backend),
        peer: match record {
            HandlerRecord::Refused => PeerInfo::new(q, WorkerAddress::empty())
                .with_capabilities([choice::ROUTED_FETCH].into_iter().collect()),
            HandlerRecord::Paused => peer_q.clone(),
        },
        entered: entered_tx,
        registered: registered_tx,
    });
    let send_handler: Arc<dyn TransportErrorHandler> = if matches!(report, InlineReport::LaterSend)
    {
        // Kept by the transport, and failed by the send below.
        backend
            .send_message(
                p,
                Bytes::from_static(b"h"),
                Bytes::from_static(b"p"),
                MessageType::Message,
                handler,
            )
            .unwrap();
        Arc::new(NoopErrorHandler)
    } else {
        handler
    };

    let (paused_tx, paused) = flume::bounded(1);
    let (release, release_rx) = flume::bounded::<()>(1);
    *transport.on_register.lock() = Some(Box::new(move || {
        paused_tx.send(()).unwrap();
        release_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    }));
    // Each thread says when it finished. A thread that panics drops its
    // sender without a word.
    let (finished_tx, finished) = flume::unbounded::<()>();
    let registering = {
        let backend = Arc::clone(&backend);
        let peer_q = peer_q.clone();
        let finished = finished_tx.clone();
        std::thread::spawn(move || {
            let registered = backend.register_peer(peer_q);
            finished.send(()).unwrap();
            registered
        })
    };
    paused
        .recv_timeout(Duration::from_secs(5))
        .expect("the registration of Q never reached the transport");

    // The paused registration took Q's lock without contention. The
    // handler's registration of Q is the one that finds it held.
    let contentions = backend.registration_contentions();
    let sending = {
        let backend = Arc::clone(&backend);
        std::thread::spawn(move || {
            let sent = backend
                .send_message(
                    p,
                    Bytes::from_static(b"h"),
                    Bytes::from_static(b"p"),
                    MessageType::Message,
                    send_handler,
                )
                .map(drop);
            finished_tx.send(()).unwrap();
            sent
        })
    };

    entered
        .recv_timeout(Duration::from_secs(2))
        .expect("the send's error handler never ran");
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while backend.registration_contentions() == contentions {
        assert!(
            std::time::Instant::now() < deadline,
            "the error handler never found the registration lock of Q held"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    release.send(()).unwrap();

    // First layer: both threads finish in time. Not a join on a runtime
    // task: a runtime drop waits for its blocking tasks, so a deadlock would
    // hang the test instead of failing it.
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    for _ in 0..2 {
        match finished.recv_deadline(deadline) {
            Ok(()) => {}
            Err(flume::RecvTimeoutError::Timeout) => {
                panic!("the send's error handler and the registration of Q wait on each other")
            }
            Err(flume::RecvTimeoutError::Disconnected) => {
                panic!("the send or the registration of Q ended without finishing")
            }
        }
    }
    // Second layer: what each thread returned.
    registering
        .join()
        .expect("the registration of Q panicked")
        .expect("the registration of Q failed");
    sending
        .join()
        .expect("the send panicked")
        .expect("the send failed");
    let handled = registered
        .try_recv()
        .expect("the error handler never finished its registration");
    match record {
        HandlerRecord::Refused => assert!(
            matches!(handled, Err(VeloBackendError::NoCompatibleTransports)),
            "the refused record was registered: {handled:?}"
        ),
        HandlerRecord::Paused => handled.expect("the error handler's registration of Q failed"),
    }
    assert!(backend.is_registered(q));
    assert_eq!(backend.registration_locks_len(), 0);
}

/// A refused registration in a send's inline error handler returns while
/// another registration of that peer runs, with the peer on the send's own
/// route shard. It failed before the backend held inline reports: the
/// handler waited for the lock, and the running registration for the shard.
#[tokio::test]
async fn a_refused_registration_can_return_to_an_inline_error_handler() {
    error_handler_registers_during_a_registration(
        InlineReport::InSend,
        HandlerRecord::Refused,
        true,
    )
    .await;
}

/// A send's inline error handler can register a peer on the send's own
/// route shard. Before the backend held inline reports, the handler's
/// registration waited for the shard its own thread held.
#[tokio::test]
async fn an_inline_error_handler_can_register_a_peer_on_the_sends_shard() {
    error_handler_registers_during_a_registration(
        InlineReport::InSend,
        HandlerRecord::Paused,
        true,
    )
    .await;
}

/// The backend's admission hook can report a failure while the send still
/// holds its route: the transport returned an admission that already
/// failed. That report waits for the send to drop the route too.
#[tokio::test]
async fn an_admission_failure_reported_during_a_send_waits_for_its_route() {
    error_handler_registers_during_a_registration(
        InlineReport::AdmissionHook,
        HandlerRecord::Refused,
        true,
    )
    .await;
}

/// An earlier send's failure, reported from inside a later send, waits for
/// the later send to drop its route. Holding reports per handler, until its
/// own send returned, would run this one at once, under the later send's
/// route.
#[tokio::test]
async fn an_earlier_sends_failure_reported_by_a_later_send_waits_for_its_route() {
    error_handler_registers_during_a_registration(
        InlineReport::LaterSend,
        HandlerRecord::Refused,
        true,
    )
    .await;
}

/// A send's error handler can register another peer, on another route
/// shard, whose registration is already running: the handler waits for the
/// peer's registration lock without deadlocking.
#[tokio::test]
async fn a_send_error_handler_can_register_a_peer_whose_registration_runs() {
    error_handler_registers_during_a_registration(
        InlineReport::InSend,
        HandlerRecord::Paused,
        false,
    )
    .await;
}

/// The allocations of one admitted send, on a backend with or without
/// metrics. The caller builds its [`SendErrorHandler`] once.
async fn send_allocations(metrics: Option<Arc<VeloMetrics>>) -> u64 {
    let transport = MockTransport::new("tcp", true);
    let (backend, _streams) = VeloBackend::new(vec![transport.clone()], metrics)
        .await
        .unwrap();
    let peer = make_peer_info(&["tcp"]);
    let target = peer.instance_id();
    backend.register_peer(peer).unwrap();
    let handler = SendErrorHandler::new(Arc::new(NoopErrorHandler));
    let send = || {
        backend
            .send_routed(
                target,
                Route::Primary,
                0,
                OutboundFrame {
                    header: Bytes::from_static(b"h"),
                    payload: Bytes::from_static(b"p"),
                    message_type: MessageType::Message,
                },
                handler.clone(),
            )
            .unwrap()
    };
    // A first send warms the path.
    send();
    // Another test can install a global subscriber. That turns the send's
    // span on, and a span allocates.
    let (outcome, allocations) =
        tracing::subscriber::with_default(tracing::subscriber::NoSubscriber::default(), || {
            crate::test_alloc::allocations_in(send)
        });
    assert!(matches!(outcome, SendOutcome::Admitted));
    allocations
}

/// A send with no metrics allocates nothing. The caller's
/// [`SendErrorHandler`] holds the send's reports itself, so the backend wraps
/// nothing per send. A wrapper built per send would be an allocation per
/// message on the send path.
#[tokio::test]
async fn a_send_without_metrics_allocates_nothing() {
    assert_eq!(
        send_allocations(None).await,
        0,
        "a send without metrics allocated"
    );
}

/// With metrics, a send allocates one handler, which counts the failures
/// that its transport reports.
#[tokio::test]
async fn a_send_with_metrics_allocates_only_its_counting_handler() {
    let registry = prometheus::Registry::new();
    let metrics = Arc::new(VeloMetrics::register(&registry).unwrap());
    assert_eq!(
        send_allocations(Some(metrics)).await,
        1,
        "a send with metrics allocated more than its counting handler"
    );
}

/// A send that fails inline runs its error handler after it drops the peer's
/// route. So an unregister of that peer finishes while the handler runs, and
/// the handler can still register another peer. Before the backend held
/// inline reports, the unregister waited for the route until the handler
/// returned.
#[tokio::test]
async fn unregister_does_not_block_registration_from_an_active_send_error_handler() {
    struct RegisterOnError {
        backend: Arc<VeloBackend>,
        peer: PeerInfo,
        pause: AtomicBool,
        entered: flume::Sender<()>,
        release: flume::Receiver<()>,
        completed: AtomicUsize,
        errors: parking_lot::Mutex<Vec<String>>,
        workers: parking_lot::Mutex<Vec<std::thread::JoinHandle<()>>>,
    }

    impl TransportErrorHandler for RegisterOnError {
        fn on_error(&self, _: Bytes, _: Bytes, error: String) {
            self.errors.lock().push(error);
            if self.pause.load(Ordering::Relaxed) {
                self.entered.send(()).unwrap();
                self.release.recv_timeout(Duration::from_secs(5)).unwrap();
            }
            let backend = Arc::clone(&self.backend);
            let peer = self.peer.clone();
            let (done_tx, done_rx) = flume::bounded(1);
            self.workers.lock().push(std::thread::spawn(move || {
                backend.register_peer(peer).unwrap();
                let _ = done_tx.send(());
            }));
            // Bound the callback so the test releases the send and joins every worker.
            if done_rx.recv_timeout(Duration::from_secs(1)).is_ok() {
                self.completed.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let tcp = Arc::new(
        crate::transports::tcp::TcpTransportBuilder::new()
            .from_listener(listener)
            .unwrap()
            .build()
            .unwrap(),
    );
    let (backend, _streams) = VeloBackend::new(vec![tcp.clone()], None).await.unwrap();
    let backend = Arc::new(backend);
    let peer = PeerInfo::new(InstanceId::new_v4(), tcp.address());
    let id = peer.instance_id();
    backend.register_peer(peer).unwrap();

    // A different route shard keeps the control independent of the send's read lock.
    let alternate = {
        let _held = backend.primary_transport.get(&id).unwrap();
        loop {
            let candidate = InstanceId::new_v4();
            if matches!(
                backend.primary_transport.try_get_mut(&candidate),
                dashmap::try_result::TryResult::Absent
            ) {
                break PeerInfo::new(candidate, tcp.address());
            }
        }
    };
    let alternate_id = alternate.instance_id();
    let (entered_tx, entered_rx) = flume::bounded(1);
    let (release_tx, release_rx) = flume::bounded(1);
    let errors = Arc::new(RegisterOnError {
        backend: Arc::clone(&backend),
        peer: alternate,
        pause: AtomicBool::new(false),
        entered: entered_tx,
        release: release_rx,
        completed: AtomicUsize::new(0),
        errors: Default::default(),
        workers: Default::default(),
    });
    errors.on_error(Bytes::new(), Bytes::new(), "control".into());
    assert_eq!(errors.completed.load(Ordering::Relaxed), 1);
    errors.pause.store(true, Ordering::Relaxed);

    // A send during teardown fails inline, while the backend still has the peer's route.
    tcp.shutdown();
    let sending_backend = Arc::clone(&backend);
    let sending_errors = Arc::clone(&errors);
    let sending = std::thread::spawn(move || {
        sending_backend
            .send_message(
                id,
                Bytes::new(),
                Bytes::new(),
                MessageType::Message,
                sending_errors,
            )
            .unwrap();
    });
    entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    let unregistering_backend = Arc::clone(&backend);
    let unregistering = std::thread::spawn(move || unregistering_backend.unregister_peer(id));

    // The handler is paused, and the send has dropped the route.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !unregistering.is_finished() {
        assert!(
            std::time::Instant::now() < deadline,
            "unregister waited for the route of a send whose error handler was running"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    release_tx.send(()).unwrap();
    sending.join().unwrap();
    unregistering.join().unwrap();
    for worker in std::mem::take(&mut *errors.workers.lock()) {
        worker.join().unwrap();
    }
    assert!(errors.errors.lock()[1].contains("transport shut down"));
    assert!(backend.is_registered(alternate_id));
    backend.graceful_shutdown(ShutdownPolicy::WaitForever).await;
    assert_eq!(
        errors.completed.load(Ordering::Relaxed),
        2,
        "the send error handler could not register another peer after the unregister"
    );
}

/// Two unregister calls can overlap while TCP still holds queued sends.
#[tokio::test]
async fn an_absent_route_does_not_block_a_queued_send_error_handler() {
    struct PausedUnregister {
        inner: Arc<crate::transports::tcp::TcpTransport>,
        first: AtomicBool,
        entered: flume::Sender<()>,
        release: flume::Receiver<()>,
    }

    impl Transport for PausedUnregister {
        fn key(&self) -> TransportKey {
            self.inner.key()
        }

        fn address(&self) -> WorkerAddress {
            self.inner.address()
        }

        fn register(&self, peer: PeerInfo) -> Result<(), TransportError> {
            self.inner.register(peer)
        }

        fn unregister(&self, peer: InstanceId) {
            if self.first.swap(false, Ordering::Relaxed) {
                self.entered.send(()).unwrap();
                self.release.recv_timeout(Duration::from_secs(5)).unwrap();
            }
            self.inner.unregister(peer);
        }

        fn send_message(
            &self,
            target: InstanceId,
            header: Bytes,
            payload: Bytes,
            kind: MessageType,
            on_error: Arc<dyn TransportErrorHandler>,
        ) -> SendOutcome {
            self.inner
                .send_message(target, header, payload, kind, on_error)
        }

        fn start(
            &self,
            id: InstanceId,
            adapter: TransportAdapter,
            runtime: tokio::runtime::Handle,
        ) -> BoxFuture<'_, anyhow::Result<()>> {
            self.inner.start(id, adapter, runtime)
        }

        fn shutdown(&self) {
            self.inner.shutdown();
        }

        fn begin_drain(&self) {
            self.inner.begin_drain();
        }

        fn closed(&self) -> BoxFuture<'_, ()> {
            self.inner.closed()
        }

        fn check_health(
            &self,
            id: InstanceId,
            timeout: Duration,
        ) -> BoxFuture<'_, Result<(), HealthCheckError>> {
            self.inner.check_health(id, timeout)
        }
    }

    struct RegisterOnError {
        backend: Arc<VeloBackend>,
        peer: PeerInfo,
        removed: InstanceId,
        completed: AtomicUsize,
        route_locked: AtomicBool,
        workers: parking_lot::Mutex<Vec<std::thread::JoinHandle<()>>>,
    }

    impl TransportErrorHandler for RegisterOnError {
        fn on_error(&self, _: Bytes, _: Bytes, _: String) {
            self.route_locked.store(
                matches!(
                    self.backend.primary_transport.try_get_mut(&self.removed),
                    dashmap::try_result::TryResult::Locked
                ),
                Ordering::Relaxed,
            );
            let backend = Arc::clone(&self.backend);
            let peer = self.peer.clone();
            let (entered_tx, entered_rx) = flume::bounded(1);
            let (done_tx, done_rx) = flume::bounded(1);
            self.workers.lock().push(std::thread::spawn(move || {
                entered_tx.send(()).unwrap();
                backend.register_peer(peer).unwrap();
                let _ = done_tx.send(());
            }));
            entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            // Bound the callback so unregister returns and every worker can be joined.
            if done_rx.recv_timeout(Duration::from_secs(1)).is_ok() {
                self.completed.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let tcp = Arc::new(
        crate::transports::tcp::TcpTransportBuilder::new()
            .from_listener(listener)
            .unwrap()
            .channel_capacity(1)
            .build()
            .unwrap(),
    );
    let (entered_tx, entered_rx) = flume::bounded(1);
    let (release_tx, release_rx) = flume::bounded(1);
    let transport = Arc::new(PausedUnregister {
        inner: tcp,
        first: AtomicBool::new(true),
        entered: entered_tx,
        release: release_rx,
    });
    let (backend, _streams) = VeloBackend::new(vec![transport.clone()], None)
        .await
        .unwrap();
    let backend = Arc::new(backend);
    let peer = PeerInfo::new(InstanceId::new_v4(), transport.address());
    let id = peer.instance_id();
    backend.register_peer(peer).unwrap();

    // No send holds a route during the callbacks below. Pick a peer on the removed route's shard.
    let alternate = {
        let _held = backend.primary_transport.get(&id).unwrap();
        loop {
            let candidate = InstanceId::new_v4();
            if matches!(
                backend.primary_transport.try_get_mut(&candidate),
                dashmap::try_result::TryResult::Locked
            ) {
                break PeerInfo::new(candidate, transport.address());
            }
        }
    };
    let alternate_id = alternate.instance_id();
    let errors = Arc::new(RegisterOnError {
        backend: Arc::clone(&backend),
        peer: alternate,
        removed: id,
        completed: AtomicUsize::new(0),
        route_locked: AtomicBool::new(false),
        workers: Default::default(),
    });
    errors.on_error(Bytes::new(), Bytes::new(), "control".into());
    assert_eq!(errors.completed.load(Ordering::Relaxed), 1);
    assert!(!errors.route_locked.load(Ordering::Relaxed));

    // No runtime yield: the writer cannot drain the one-slot channel before unregister.
    assert!(
        backend
            .send_message(
                id,
                Bytes::new(),
                Bytes::new(),
                MessageType::Message,
                Arc::new(NoopErrorHandler),
            )
            .unwrap()
            .is_admitted()
    );
    let pending = backend
        .send_message(
            id,
            Bytes::new(),
            Bytes::new(),
            MessageType::Message,
            errors.clone(),
        )
        .unwrap()
        .into_pending()
        .expect("the second send waits in the gate");
    assert_eq!(pending.state(), AdmissionState::Pending);

    let unregistering_backend = Arc::clone(&backend);
    let unregistering = std::thread::spawn(move || unregistering_backend.unregister_peer(id));
    entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    assert!(!backend.is_registered(id));
    // The first call removed the route but has not failed the TCP queue yet.
    backend.unregister_peer(id);
    release_tx.send(()).unwrap();
    unregistering.join().unwrap();
    for worker in std::mem::take(&mut *errors.workers.lock()) {
        worker.join().unwrap();
    }
    assert_eq!(pending.state(), AdmissionState::Failed);
    assert!(backend.is_registered(alternate_id));
    backend.graceful_shutdown(ShutdownPolicy::WaitForever).await;
    assert_eq!(
        errors.completed.load(Ordering::Relaxed),
        2,
        "the second unregister keeps its vacant route guard across TCP's error callback; route locked in callback: {}",
        errors.route_locked.load(Ordering::Relaxed),
    );
}

/// A subscriber that panics on each event whose message contains `text`, and
/// counts those events first. A subscriber is the application's code, so a
/// log line can panic. A test sets it as the global subscriber of a child
/// process (gotcha 11), and checks the count: a test whose line never came
/// would prove nothing.
pub(crate) struct PanicsOn {
    pub(crate) text: &'static str,
    pub(crate) seen: Arc<AtomicUsize>,
}

impl tracing::Subscriber for PanicsOn {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        struct Message(String);
        impl tracing::field::Visit for Message {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                if field.name() == "message" {
                    self.0 = format!("{value:?}");
                }
            }
        }
        let mut message = Message(String::new());
        event.record(&mut message);
        if message.0.contains(self.text) {
            self.seen.fetch_add(1, Ordering::SeqCst);
            panic!("the subscriber panics");
        }
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

/// A send's failure reports and caller values, against the route guards it
/// takes.
///
/// The rules these tests hold the backend to:
///
/// - No send error handler runs on a thread while that thread holds a route
///   guard (a guard on `primary_transport`).
/// - Each report is delivered exactly once, also when a handler panics, when
///   the send panics after an earlier report was kept, and when the thread is
///   exiting.
/// - No caller value (a frame's header or payload, a caller's handler, a peer
///   record) loses its last reference under a route guard. Its drop can run
///   the caller's code, which can send or register a peer.
/// - No transport method runs under a route guard outside the report hold,
///   except `Transport::key`.
/// - A send without metrics that carries up to two reports allocates nothing.
///
/// Each fix before these rules covered one path, and the next review found
/// another, so each path where a guard is held has a test here.
mod route_guard {
    use super::*;
    use std::panic::{AssertUnwindSafe, catch_unwind};

    /// What a [`TestTransport`] does in each call a test varies.
    struct Hooks {
        /// `send_message`: gets the frame, returns the send's outcome.
        send: Box<dyn Fn(KeptSend) -> SendOutcome + Send + Sync>,
        /// `max_message_size`.
        capacity: Box<dyn Fn() -> Option<usize> + Send + Sync>,
        /// `lanes` and `check_health`.
        query: Box<dyn Fn() + Send + Sync>,
        /// `register` and `unregister`: gets the call's name.
        peer: Box<dyn Fn(&'static str) + Send + Sync>,
    }

    impl Default for Hooks {
        fn default() -> Self {
            Self {
                send: Box::new(|frame| {
                    fail(frame);
                    SendOutcome::Admitted
                }),
                capacity: Box::new(|| Some(1)),
                query: Box::new(|| {}),
                peer: Box::new(|_| {}),
            }
        }
    }

    /// Runs a test's [`Hooks`]. It holds no lock of its own while it reports
    /// a failure.
    struct TestTransport {
        key: TransportKey,
        hooks: Hooks,
    }

    impl Transport for TestTransport {
        fn key(&self) -> TransportKey {
            self.key.clone()
        }
        fn address(&self) -> WorkerAddress {
            make_peer_info(&["guard"]).worker_address().clone()
        }
        fn register(&self, _: PeerInfo) -> Result<(), TransportError> {
            (self.hooks.peer)("register");
            Ok(())
        }
        fn unregister(&self, _: InstanceId) {
            (self.hooks.peer)("unregister");
        }
        fn send_message(
            &self,
            _: InstanceId,
            h: Bytes,
            p: Bytes,
            _: MessageType,
            cb: Arc<dyn TransportErrorHandler>,
        ) -> SendOutcome {
            (self.hooks.send)((h, p, cb))
        }
        fn lanes(&self, _: InstanceId) -> std::num::NonZeroU16 {
            (self.hooks.query)();
            std::num::NonZeroU16::MIN
        }
        fn max_message_size(&self, _: InstanceId) -> Option<usize> {
            (self.hooks.capacity)()
        }
        fn start(
            &self,
            _: InstanceId,
            _: TransportAdapter,
            _: tokio::runtime::Handle,
        ) -> BoxFuture<'_, anyhow::Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn shutdown(&self) {}
        fn check_health(
            &self,
            _: InstanceId,
            _: Duration,
        ) -> BoxFuture<'_, Result<(), HealthCheckError>> {
            (self.hooks.query)();
            Box::pin(async { Ok(()) })
        }
    }

    /// A backend on one [`TestTransport`], and a peer registered on it.
    async fn backend_with(hooks: Hooks) -> (Arc<VeloBackend>, InstanceId) {
        let transport = TestTransport {
            key: TransportKey::from("guard"),
            hooks,
        };
        let (b, _streams) = VeloBackend::new(vec![Arc::new(transport)], None)
            .await
            .unwrap();
        let peer = make_peer_info(&["guard"]);
        let id = peer.instance_id();
        b.register_peer(peer).unwrap();
        (Arc::new(b), id)
    }

    /// A backend whose transport gives each frame to `send` and admits it.
    async fn backend(
        send: impl Fn(KeptSend) + Send + Sync + 'static,
    ) -> (Arc<VeloBackend>, InstanceId) {
        backend_with(Hooks {
            send: Box::new(move |frame| {
                send(frame);
                SendOutcome::Admitted
            }),
            ..Hooks::default()
        })
        .await
    }

    async fn backend_with_capacity(
        send: impl Fn(KeptSend) + Send + Sync + 'static,
        capacity: impl Fn() -> Option<usize> + Send + Sync + 'static,
    ) -> (Arc<VeloBackend>, InstanceId) {
        backend_with(Hooks {
            send: Box::new(move |frame| {
                send(frame);
                SendOutcome::Admitted
            }),
            capacity: Box::new(capacity),
            ..Hooks::default()
        })
        .await
    }

    /// Hooks whose transport keeps each frame, and fails the kept frame from
    /// `max_message_size` (`capacity`) or from `lanes` and `check_health`
    /// (`query`): checking a replaced connection reveals that its queued frame
    /// failed.
    fn keep_and_fail_from(capacity: bool, query: bool) -> Hooks {
        let kept = Arc::new(parking_lot::Mutex::new(None::<KeptSend>));
        let keep = Arc::clone(&kept);
        let fail_kept = Arc::new(move || {
            let frame = kept.lock().take();
            if let Some(frame) = frame {
                fail(frame);
            }
        });
        let from_capacity = Arc::clone(&fail_kept);
        Hooks {
            send: Box::new(move |frame| {
                *keep.lock() = Some(frame);
                SendOutcome::Admitted
            }),
            capacity: Box::new(move || {
                if capacity {
                    from_capacity();
                }
                Some(10)
            }),
            query: Box::new(move || {
                if query {
                    fail_kept();
                }
            }),
            ..Hooks::default()
        }
    }

    fn fail((h, p, cb): KeptSend) {
        cb.on_error(h, p, "undelivered".into());
    }

    fn send(b: &VeloBackend, id: InstanceId, handler: Arc<dyn TransportErrorHandler>) {
        drop(
            b.send_message(
                id,
                Bytes::new(),
                Bytes::new(),
                MessageType::Message,
                handler,
            )
            .unwrap(),
        );
    }

    struct Callback(Box<dyn Fn() + Send + Sync>);
    impl TransportErrorHandler for Callback {
        fn on_error(&self, _: Bytes, _: Bytes, _: String) {
            (self.0)()
        }
    }
    fn callback(f: impl Fn() + Send + Sync + 'static) -> Arc<dyn TransportErrorHandler> {
        Arc::new(Callback(Box::new(f)))
    }

    /// `id`'s route is in the table, and no guard holds its shard.
    fn route_is_free(b: &VeloBackend, id: InstanceId) -> bool {
        matches!(
            b.primary_transport.try_get_mut(&id),
            dashmap::try_result::TryResult::Present(_)
        )
    }

    /// No guard holds `id`'s shard, whether or not its route is there.
    fn shard_is_free(b: &VeloBackend, id: InstanceId) -> bool {
        !matches!(
            b.primary_transport.try_get_mut(&id),
            dashmap::try_result::TryResult::Locked
        )
    }

    /// Says, when it drops, whether `id`'s shard was free. A test checks that
    /// each of its probes ran: a probe that never dropped proves nothing.
    struct Probe {
        what: &'static str,
        backend: std::sync::Weak<VeloBackend>,
        id: InstanceId,
        seen: flume::Sender<(&'static str, bool)>,
    }

    impl Drop for Probe {
        fn drop(&mut self) {
            // No backend, no guard on its routes.
            let free = self
                .backend
                .upgrade()
                .is_none_or(|b| shard_is_free(&b, self.id));
            let _ = self.seen.send((self.what, free));
        }
    }

    /// A caller's handler whose last drop runs its probe.
    struct ProbedHandler {
        _probe: Probe,
    }

    impl TransportErrorHandler for ProbedHandler {
        fn on_error(&self, _: Bytes, _: Bytes, _: String) {}
    }

    /// Caller values that each own a [`Probe`] for `id`'s shard.
    struct Probes {
        backend: std::sync::Weak<VeloBackend>,
        id: InstanceId,
        tx: flume::Sender<(&'static str, bool)>,
        rx: flume::Receiver<(&'static str, bool)>,
    }

    impl Probes {
        fn new(b: &Arc<VeloBackend>, id: InstanceId) -> Self {
            let (tx, rx) = flume::unbounded();
            Self {
                backend: Arc::downgrade(b),
                id,
                tx,
                rx,
            }
        }

        fn probe(&self, what: &'static str) -> Probe {
            Probe {
                what,
                backend: self.backend.clone(),
                id: self.id,
                seen: self.tx.clone(),
            }
        }

        /// Bytes of `content` whose last reference runs a probe when it drops.
        fn bytes(&self, what: &'static str, content: Bytes) -> Bytes {
            struct Owner {
                content: Bytes,
                _probe: Probe,
            }
            impl AsRef<[u8]> for Owner {
                fn as_ref(&self) -> &[u8] {
                    &self.content
                }
            }
            Bytes::from_owner(Owner {
                content,
                _probe: self.probe(what),
            })
        }

        /// A frame whose header and payload each own a probe.
        fn frame(&self) -> OutboundFrame {
            OutboundFrame {
                header: self.bytes("header", Bytes::from_static(b"header")),
                payload: self.bytes("payload", Bytes::from_static(b"payload")),
                message_type: MessageType::Message,
            }
        }

        /// A caller's handler that owns a probe. The test keeps no copy, so
        /// the backend's drop is the last.
        fn handler(&self) -> SendErrorHandler {
            SendErrorHandler::new(Arc::new(ProbedHandler {
                _probe: self.probe("handler"),
            }))
        }

        /// The probes that have run since the last call, sorted by name.
        fn seen(&self) -> Vec<(&'static str, bool)> {
            let mut seen: Vec<_> = self.rx.try_iter().collect();
            seen.sort();
            seen
        }
    }

    /// A record of `id` whose address bytes run `on_drop` when their last
    /// reference drops.
    fn record_that_runs(
        id: InstanceId,
        encoded: Bytes,
        on_drop: impl FnOnce() + Send + 'static,
    ) -> PeerInfo {
        struct Owner<F: FnOnce()> {
            encoded: Bytes,
            on_drop: Option<F>,
        }
        impl<F: FnOnce()> AsRef<[u8]> for Owner<F> {
            fn as_ref(&self) -> &[u8] {
                &self.encoded
            }
        }
        impl<F: FnOnce()> Drop for Owner<F> {
            fn drop(&mut self) {
                (self.on_drop.take().unwrap())()
            }
        }
        PeerInfo::new(
            id,
            WorkerAddress::from_encoded(Bytes::from_owner(Owner {
                encoded,
                on_drop: Some(on_drop),
            })),
        )
    }

    /// A panic payload whose drop panics, unless its thread unwinds already.
    struct Bomb;
    impl Drop for Bomb {
        fn drop(&mut self) {
            if !std::thread::panicking() {
                panic!("the payload's drop panics");
            }
        }
    }

    /// A panic payload whose drop panics with a [`Bomb`].
    struct BombOfBombs;
    impl Drop for BombOfBombs {
        fn drop(&mut self) {
            if !std::thread::panicking() {
                std::panic::panic_any(Bomb);
            }
        }
    }

    struct OnDrop<T: FnOnce()>(Option<T>);
    impl<T: FnOnce()> Drop for OnDrop<T> {
        fn drop(&mut self) {
            (self.0.take().unwrap())()
        }
    }
    impl<T: FnOnce()> AsRef<[u8]> for OnDrop<T> {
        fn as_ref(&self) -> &[u8] {
            b"too large"
        }
    }

    /// Marks the child process that [`passed_in_child`] starts.
    const CHILD: &str = "VELO_ROUTE_GUARD_TEST_CHILD";

    /// Runs the test `name` of this module again, alone, in a child process.
    /// Returns true in the parent once the child has passed: the test is
    /// done. Returns false in the child, where the test runs its body.
    ///
    /// For a body that can abort the process, or that sets the process's
    /// global subscriber: either would reach every other test of this binary.
    fn passed_in_child(name: &str) -> bool {
        if std::env::var_os(CHILD).is_some() {
            return false;
        }
        let test = format!("transports::tests::route_guard::{name}");
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", &test, "--nocapture", "--test-threads=1"])
            .env(CHILD, "1")
            .output()
            .expect("run the test in a child process");
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            output.status.success(),
            "{name} failed in its child process ({}):\n{stdout}\n{stderr}",
            output.status
        );
        assert!(
            stdout.contains("1 passed"),
            "the child process ran no test named {test}:\n{stdout}"
        );
        true
    }

    /// An admitted send that also reports an earlier frame's failure
    /// allocates nothing, with metrics off. A thread-local `Vec` for the held
    /// reports allocated on the first push of each send, so every such send
    /// paid one allocation; TCP reports a dead connection's queued frames from
    /// the next send.
    #[tokio::test]
    async fn an_admitted_send_that_reports_an_earlier_failure_allocates_nothing() {
        let kept = parking_lot::Mutex::new(None);
        let (b, id) = backend(move |frame| {
            let earlier = kept.lock().take();
            if let Some((h, p, cb)) = earlier {
                let cb: Arc<dyn TransportErrorHandler> = cb;
                cb.on_error(h, p, String::new());
            } else {
                *kept.lock() = Some(frame);
            }
        })
        .await;
        let calls = Arc::new(CountingErrorHandler::default());
        let cb = SendErrorHandler::new(calls.clone());
        let go = || {
            b.send_routed(
                id,
                Route::Primary,
                0,
                OutboundFrame {
                    header: Bytes::new(),
                    payload: Bytes::new(),
                    message_type: MessageType::Message,
                },
                cb.clone(),
            )
            .unwrap()
        };
        tracing::subscriber::with_default(tracing::subscriber::NoSubscriber::default(), || {
            drop(go());
            drop(go()); // warm both paths
            let (_, plain) = crate::test_alloc::allocations_in(go);
            let (own, reporting) = crate::test_alloc::allocations_in(go);
            assert!(matches!(own, SendOutcome::Admitted));
            assert_eq!(calls.calls.load(Ordering::SeqCst), 2);
            assert_eq!(plain, 0);
            assert_eq!(
                reporting, plain,
                "extra allocations to report the earlier frame"
            );
        });
    }

    /// A send that carries two reports, an earlier frame's and its own,
    /// allocates nothing, with metrics off. The held list keeps two reports
    /// in place; only a third goes to the heap.
    #[tokio::test]
    async fn a_send_that_carries_two_reports_allocates_nothing() {
        let kept = parking_lot::Mutex::new(None::<KeptSend>);
        let (b, id) = backend(move |frame| {
            let earlier = kept.lock().take();
            match earlier {
                Some((h, p, cb)) => {
                    cb.on_error(h, p, String::new());
                    let (h, p, cb) = frame;
                    cb.on_error(h, p, String::new());
                }
                None => *kept.lock() = Some(frame),
            }
        })
        .await;
        let calls = Arc::new(CountingErrorHandler::default());
        let cb = SendErrorHandler::new(calls.clone());
        let go = || {
            b.send_routed(
                id,
                Route::Primary,
                0,
                OutboundFrame {
                    header: Bytes::new(),
                    payload: Bytes::new(),
                    message_type: MessageType::Message,
                },
                cb.clone(),
            )
            .unwrap()
        };
        tracing::subscriber::with_default(tracing::subscriber::NoSubscriber::default(), || {
            drop(go());
            drop(go()); // warm both paths
            let (_, plain) = crate::test_alloc::allocations_in(go);
            let (own, reporting) = crate::test_alloc::allocations_in(go);
            assert!(matches!(own, SendOutcome::Admitted));
            assert_eq!(
                calls.calls.load(Ordering::SeqCst),
                4,
                "each report is delivered once"
            );
            assert_eq!(plain, 0, "a plain send allocated");
            assert_eq!(reporting, 0, "a send that carries two reports allocated");
        });
    }

    /// A reply's capacity query can report an earlier frame's failure, and
    /// that report waits until the reply's route is free. The query ran
    /// before the report hold opened, under the reply's route guard, so the
    /// handler ran with the shard held.
    #[tokio::test]
    async fn a_capacity_query_report_waits_for_the_route() {
        let kept = Arc::new(parking_lot::Mutex::new(None));
        let queued = kept.clone();
        let (b, id) = backend_with_capacity(
            move |frame| {
                *queued.lock() = Some(frame);
            },
            move || {
                // Checking a replaced connection reveals that its queued frame failed.
                let frame = kept.lock().take();
                if let Some(frame) = frame {
                    fail(frame);
                }
                Some(10)
            },
        )
        .await;
        let (tx, rx) = flume::bounded(1);
        let c = b.clone();
        send(
            &b,
            id,
            callback(move || tx.send(route_is_free(&c, id)).unwrap()),
        );
        drop(
            b.send_routed(
                id,
                Route::Reply(None),
                0,
                OutboundFrame {
                    header: Bytes::new(),
                    payload: Bytes::new(),
                    message_type: MessageType::Response,
                },
                SendErrorHandler::new(Arc::new(NoopErrorHandler)),
            )
            .unwrap(),
        );
        assert!(
            rx.try_recv().expect("the earlier frame was never reported"),
            "reply capacity query ran an earlier handler under the shard"
        );
    }

    /// A reply too large for its transport is refused, and its payload drops
    /// after the reply's route is free. Its drop can run caller code: here it
    /// checks the shard, then sends a frame whose handler checks the route.
    /// The payload dropped at the early return, under the route guard. The
    /// drop checks the shard itself, because the handler cannot tell: the
    /// reply's report hold keeps the handler until the guard is gone, wherever
    /// the payload dropped.
    #[tokio::test]
    async fn an_oversized_reply_drops_its_payload_outside_the_route() {
        let (b, id) = backend(fail).await;
        let (tx, rx) = flume::bounded(2);
        let (c, reported) = (b.clone(), tx.clone());
        let cb = callback(move || reported.send(("report", route_is_free(&c, id))).unwrap());
        let c = b.clone();
        let owner = OnDrop(Some(move || {
            tx.send(("drop", shard_is_free(&c, id))).unwrap();
            send(&c, id, cb)
        }));
        let outcome = b.send_routed(
            id,
            Route::Reply(None),
            0,
            OutboundFrame {
                header: Bytes::new(),
                payload: Bytes::from_owner(owner),
                message_type: MessageType::Response,
            },
            SendErrorHandler::new(Arc::new(NoopErrorHandler)),
        );
        assert!(outcome.is_err());
        assert_eq!(
            rx.try_iter().collect::<Vec<_>>(),
            [("drop", true), ("report", true)],
            "(event, the rejected reply's shard free); a missing event never ran"
        );
    }

    /// The same drop as above, with a handler that registers the reply's own
    /// peer. A registration needs that shard's write guard, so a handler run
    /// under the reply's guard waits for its own thread forever. The test
    /// bounds each wait at 2 s.
    #[tokio::test]
    async fn a_destructor_send_from_an_oversized_reply_can_register_the_same_peer() {
        let (b, id) = backend(fail).await;
        let (tx, rx) = flume::bounded(1);
        let (done, finished) = flume::bounded(1);
        let c = b.clone();
        let cb = callback(move || {
            tx.send(()).unwrap();
            c.register_peer(PeerInfo::new(
                id,
                make_peer_info(&["guard"]).worker_address().clone(),
            ))
            .unwrap();
        });
        let worker = std::thread::spawn(move || {
            let c = b.clone();
            let owner = OnDrop(Some(move || send(&c, id, cb)));
            let reply = b.send_routed(
                id,
                Route::Reply(None),
                0,
                OutboundFrame {
                    header: Bytes::new(),
                    payload: Bytes::from_owner(owner),
                    message_type: MessageType::Response,
                },
                SendErrorHandler::new(Arc::new(NoopErrorHandler)),
            );
            done.send(reply.is_err()).unwrap();
        });
        rx.recv_timeout(Duration::from_secs(2))
            .expect("callback did not start");
        assert!(
            finished
                .recv_timeout(Duration::from_secs(2))
                .expect("nested registration stuck")
        );
        worker.join().unwrap();
    }

    /// Each route the backend refuses under the route guard drops the frame
    /// and the caller's handler after the guard: a named route the peer is not
    /// on, the same for a staged named route, a staged route to a peer that
    /// cannot fetch on it, and a strict reply the peer is not on. The frame
    /// was a local of the guarded function and dropped at its early return,
    /// under the guard.
    #[tokio::test]
    async fn every_refused_route_drops_its_frame_outside_the_route() {
        // The peer is on "a" only: "b" refuses every record.
        let (b, _streams) = VeloBackend::new(
            vec![
                MockTransport::new("a", true),
                MockTransport::new("b", false),
            ],
            None,
        )
        .await
        .unwrap();
        let b = Arc::new(b);
        let peer = make_peer_info(&["a", "b"]);
        let id = peer.instance_id();
        b.register_peer(peer).unwrap();
        let (served, unserved) = (TransportOrigin::new(0), TransportOrigin::new(1));
        let probes = Probes::new(&b, id);
        let mut found = Vec::new();
        for (case, route) in [
            ("named", Route::Named(unserved)),
            ("staged", Route::NamedStaged(unserved)),
            ("staged without routed fetch", Route::NamedStaged(served)),
            ("strict reply", Route::StrictReply(unserved)),
        ] {
            let error = match b.send_routed(id, route, 0, probes.frame(), probes.handler()) {
                Ok(_) => panic!("{case}: the route was not refused"),
                Err(error) => error,
            };
            let refused_as_expected = match case {
                "staged without routed fetch" => {
                    error.downcast_ref::<choice::RoutedFetchRefused>().is_some()
                }
                _ => matches!(
                    error.downcast_ref::<TransportChoiceError>(),
                    Some(TransportChoiceError::NotServedByPeer { .. })
                ),
            };
            assert!(refused_as_expected, "{case}: refused with {error:#}");
            for (what, free) in probes.seen() {
                found.push((case, what, free));
            }
        }
        let expected: Vec<_> = found
            .iter()
            .map(|(case, what, _)| (*case, *what, true))
            .collect();
        assert_eq!(found.len(), 12, "a probe never ran: {found:?}");
        assert_eq!(found, expected, "(route, value, shard free when dropped)");
    }

    /// A transport that drops its copy of an admitted frame at once leaves the
    /// backend's copy as the last one, and the backend drops that copy after
    /// the route guard. It dropped it in the admission bookkeeping, under the
    /// guard.
    #[tokio::test]
    async fn an_admitted_frame_the_transport_drops_is_freed_outside_the_route() {
        let (b, id) = backend(drop).await;
        let probes = Probes::new(&b, id);
        let sent = b
            .send_routed(id, Route::Primary, 0, probes.frame(), probes.handler())
            .unwrap();
        assert!(matches!(sent, SendOutcome::Admitted));
        assert_eq!(
            probes.seen(),
            [("handler", true), ("header", true), ("payload", true)],
            "(value, shard free when dropped); a missing value never dropped"
        );
    }

    /// An admission that resolved `Ok` before the backend adds its
    /// bookkeeping hook runs that hook at once, on the sending thread. The
    /// hook's copies of the frame and of the handler are then the last ones,
    /// when the channel's reader has already taken the frame, and they drop
    /// after the route guard. The hook ran under the guard, so they dropped
    /// there.
    ///
    /// The transport forces that order with gates, not timing: its channel
    /// is full, so the frame waits in the gate; it frees the channel so the
    /// gate's driver admits the frame; it adds hooks until one runs inline,
    /// which proves the ticket resolved and ran its hooks; then it takes the
    /// frame back off the channel and drops it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_admission_resolved_before_its_hook_drops_its_frame_outside_the_route() {
        let (tx, rx) = flume::bounded::<KeptSend>(1);
        let gate = AdmissionGate::new(tx, tokio::runtime::Handle::current());
        // Fill the one slot, so the next frame waits in the gate.
        assert!(
            gate.send((Bytes::new(), Bytes::new(), Arc::new(NoopErrorHandler)))
                .is_admitted()
        );
        let (b, id) = backend_with(Hooks {
            send: Box::new(move |frame| {
                let Some(mut admission) = gate.send(frame).into_pending() else {
                    panic!("the frame did not wait in the gate");
                };
                drop(rx.try_recv().expect("the filler is on the channel"));
                let me = std::thread::current().id();
                let deadline = std::time::Instant::now() + Duration::from_secs(5);
                loop {
                    let inline = Arc::new(AtomicBool::new(false));
                    let ran = Arc::clone(&inline);
                    admission = admission.on_resolved(move |result| {
                        assert!(result.is_ok());
                        ran.store(std::thread::current().id() == me, Ordering::SeqCst);
                    });
                    if inline.load(Ordering::SeqCst) {
                        break;
                    }
                    assert!(
                        std::time::Instant::now() < deadline,
                        "the gate's driver never admitted the frame"
                    );
                    std::thread::yield_now();
                }
                drop(rx.try_recv().expect("the admitted frame is on the channel"));
                SendOutcome::Pending(admission)
            }),
            ..Hooks::default()
        })
        .await;
        let probes = Probes::new(&b, id);
        let sent = b
            .send_routed(id, Route::Primary, 0, probes.frame(), probes.handler())
            .unwrap();
        let admission = sent
            .into_pending()
            .expect("the send returned its admission");
        assert_eq!(admission.state(), AdmissionState::Admitted);
        drop(admission);
        assert_eq!(
            probes.seen(),
            [("handler", true), ("header", true), ("payload", true)],
            "(value, shard free when dropped); a missing value never dropped"
        );
    }

    /// An admission that failed before the send returned it hands its frame to
    /// the caller's handler, and every copy of the frame and the handler drops
    /// after the route guard. The handler's report keeps the frame until it
    /// runs, so this held before the backend's bookkeeping moved after the
    /// guard too; it pins that.
    #[tokio::test]
    async fn a_failed_pending_admission_drops_its_frame_outside_the_route() {
        // A gate whose channel is closed, so each admission fails before
        // `send_message` returns it.
        let (tx, rx) = flume::bounded(1);
        drop(rx);
        let closed = AdmissionGate::new(tx, tokio::runtime::Handle::current());
        let (b, id) = backend_with(Hooks {
            send: Box::new(move |frame| {
                drop(frame);
                closed.send(())
            }),
            ..Hooks::default()
        })
        .await;
        let probes = Probes::new(&b, id);
        let sent = b
            .send_routed(id, Route::Primary, 0, probes.frame(), probes.handler())
            .unwrap();
        let admission = sent
            .into_pending()
            .expect("a closed gate returns a pending admission");
        assert_eq!(admission.state(), AdmissionState::Failed);
        drop(admission);
        assert_eq!(
            probes.seen(),
            [("handler", true), ("header", true), ("payload", true)],
            "(value, shard free when dropped); a missing value never dropped"
        );
    }

    /// A failed admission counts one `send_error` rejection and runs the
    /// caller's handler once, with metrics on. The backend counts it as it
    /// reports the failure. The wrapper that counts the transport's own
    /// reports is not in that path, so the failure is not counted twice.
    #[tokio::test]
    async fn a_failed_admission_counts_one_rejection() {
        let registry = prometheus::Registry::new();
        let metrics = Arc::new(VeloMetrics::register(&registry).unwrap());
        // A gate whose channel is closed, so each admission fails before
        // `send_message` returns it.
        let (tx, rx) = flume::bounded(1);
        drop(rx);
        let closed = AdmissionGate::new(tx, tokio::runtime::Handle::current());
        let transport = TestTransport {
            key: TransportKey::from("guard"),
            hooks: Hooks {
                send: Box::new(move |frame| {
                    drop(frame);
                    closed.send(())
                }),
                ..Hooks::default()
            },
        };
        let (b, _streams) = VeloBackend::new(vec![Arc::new(transport)], Some(metrics))
            .await
            .unwrap();
        let peer = make_peer_info(&["guard"]);
        let id = peer.instance_id();
        b.register_peer(peer).unwrap();
        let calls = Arc::new(CountingErrorHandler::default());
        let sent = b
            .send_routed(
                id,
                Route::Primary,
                0,
                OutboundFrame {
                    header: Bytes::new(),
                    payload: Bytes::new(),
                    message_type: MessageType::Message,
                },
                SendErrorHandler::new(calls.clone()),
            )
            .unwrap();
        let admission = sent
            .into_pending()
            .expect("a closed gate returns a pending admission");
        assert_eq!(admission.state(), AdmissionState::Failed);
        assert_eq!(
            calls.calls.load(Ordering::SeqCst),
            1,
            "the handler runs once"
        );
        assert_eq!(
            crate::observability::test_helpers::MetricSnapshot::from_registry(&registry).counter(
                "velo_transport_rejections_total",
                &[("transport", "guard"), ("reason", "send_error")],
            ),
            1.0,
            "one failed admission, one rejection"
        );
    }

    /// A handler that sends while reports are being delivered gets its own
    /// send's report too: both run once, each with the shard free.
    #[tokio::test]
    async fn a_send_from_a_handler_delivers_both_reports_once_outside_the_route() {
        let (b, id) = backend(fail).await;
        let (tx, rx) = flume::unbounded();
        let c = b.clone();
        let tx2 = tx.clone();
        let child = callback(move || tx2.send((2, route_is_free(&c, id))).unwrap());
        let c = b.clone();
        let parent = callback(move || {
            tx.send((1, route_is_free(&c, id))).unwrap();
            send(&c, id, child.clone());
        });
        send(&b, id, parent);
        assert_eq!(
            rx.try_iter().collect::<Vec<_>>(),
            vec![(1, true), (2, true)]
        );
    }

    /// A handler that panics while reports are delivered does not lose the
    /// reports behind it. Here two handlers panic and a third counts: every
    /// report is delivered, and the first panic is the one that propagates.
    /// The held list was dropped as the first panic unwound, so the handlers
    /// behind it never ran, and their callers waited for responses that no
    /// report would complete.
    #[tokio::test]
    async fn a_panicking_handler_does_not_lose_the_other_reports() {
        let waiting = parking_lot::Mutex::new(Vec::new());
        let (b, id) = backend(move |frame| {
            let mut queue = waiting.lock();
            if queue.len() < 3 {
                queue.push(frame);
                return;
            }
            let previous = std::mem::take(&mut *queue);
            drop(queue);
            for frame in previous {
                // A transport may isolate each report so that one handler
                // cannot strand another caller. A held report panics later.
                let _ = catch_unwind(AssertUnwindSafe(|| fail(frame)));
            }
        })
        .await;
        let second_ran = Arc::new(AtomicUsize::new(0));
        let third = Arc::new(CountingErrorHandler::default());
        send(&b, id, callback(|| panic!("first handler panics")));
        let ran = second_ran.clone();
        send(
            &b,
            id,
            callback(move || {
                ran.fetch_add(1, Ordering::SeqCst);
                panic!("second handler panics")
            }),
        );
        send(&b, id, third.clone());
        let panic = catch_unwind(AssertUnwindSafe(|| {
            send(&b, id, Arc::new(NoopErrorHandler))
        }))
        .expect_err("the handlers' panic did not propagate");
        assert!(route_is_free(&b, id));
        assert_eq!(
            second_ran.load(Ordering::SeqCst),
            1,
            "a report behind a panicking handler was lost"
        );
        assert_eq!(
            third.calls.load(Ordering::SeqCst),
            1,
            "a report behind two panicking handlers was lost"
        );
        assert_eq!(
            panic.downcast_ref::<&str>(),
            Some(&"first handler panics"),
            "the first panic must propagate"
        );
    }

    /// A send that panics after the transport reported an earlier frame's
    /// failure still delivers that report, once, with the route free. The
    /// held list was dropped as the send unwound.
    #[tokio::test]
    async fn an_earlier_report_is_delivered_when_a_later_send_panics() {
        let kept = parking_lot::Mutex::new(None);
        let (b, id) = backend(move |frame| {
            let previous = kept.lock().replace(frame);
            if let Some(previous) = previous {
                fail(previous);
                panic!("later transport unwinds after reporting earlier frame");
            }
        })
        .await;
        let first = Arc::new(CountingErrorHandler::default());
        send(&b, id, first.clone());
        let later = catch_unwind(AssertUnwindSafe(|| {
            send(&b, id, Arc::new(NoopErrorHandler))
        }));
        assert!(later.is_err());
        assert!(route_is_free(&b, id));
        assert_eq!(
            first.calls.load(Ordering::SeqCst),
            1,
            "earlier failure lost"
        );
    }

    /// A send that panics after it kept a report whose handler panics too.
    /// The send's panic is the one that propagates, also when the handler's
    /// payload panics as it drops. The hold dropped that payload outside a
    /// `catch_unwind`, so the payload's panic replaced the send's.
    #[tokio::test]
    async fn a_dropped_handler_panic_that_panics_on_drop_does_not_replace_the_sends_panic() {
        let kept = parking_lot::Mutex::new(None);
        let (b, id) = backend(move |frame| {
            let previous = kept.lock().replace(frame);
            if let Some(previous) = previous {
                fail(previous);
                panic!("the send panics");
            }
        })
        .await;
        let (tx, rx) = flume::unbounded();
        send(
            &b,
            id,
            callback(move || {
                tx.send(()).unwrap();
                std::panic::panic_any(Bomb)
            }),
        );
        let panic = catch_unwind(AssertUnwindSafe(|| {
            send(&b, id, Arc::new(NoopErrorHandler))
        }))
        .expect_err("a panic must propagate");
        assert_eq!(
            panic.downcast_ref::<&str>(),
            Some(&"the send panics"),
            "the send's panic propagates, not the dropped payload's"
        );
        assert_eq!(rx.try_iter().count(), 1, "the earlier report runs once");
        assert!(route_is_free(&b, id));
        assert_no_hold_is_left_open("a dropped handler panic panics on drop");
    }

    /// A send from a thread-local destructor, as the thread exits, holds its
    /// report until its route is free. A thread-local list with a destructor
    /// was gone by then, so the report ran at once, under the guard.
    #[tokio::test]
    async fn a_send_at_thread_exit_delivers_its_report_outside_the_route() {
        type AtExit = OnDrop<Box<dyn FnOnce()>>;
        thread_local! {
            static EXIT_SEND: std::cell::RefCell<Option<AtExit>> = const { std::cell::RefCell::new(None) };
        }
        let (b, id) = backend(fail).await;
        let (tx, rx) = flume::bounded(1);
        let c = b.clone();
        let cb = callback(move || tx.send(route_is_free(&c, id)).unwrap());
        std::thread::spawn(move || {
            // The user's flush-at-exit guard is installed before this thread's
            // first send. Drop order then tears down later thread-locals first.
            let c = b.clone();
            EXIT_SEND.with(|slot| {
                *slot.borrow_mut() = Some(OnDrop(Some(Box::new(move || send(&c, id, cb)))));
            });
            send(&b, id, Arc::new(NoopErrorHandler));
        })
        .join()
        .unwrap();
        assert!(
            rx.try_recv().expect("the exit send never reported"),
            "thread exit handler has the send's shard"
        );
    }

    /// A task that sends, moves to another worker thread, and sends again
    /// gets each report once, on the thread that sent it, with the route
    /// free. A send holds its reports only inside one synchronous call, never
    /// across an `.await`.
    #[tokio::test]
    async fn a_task_that_moves_threads_delivers_each_report_once() {
        use std::future::{Future, poll_fn};
        use std::task::{Context, Poll};

        let (b, id) = backend(fail).await;
        let (tx, rx) = flume::unbounded();
        let c = b.clone();
        let cb = callback(move || {
            tx.send((std::thread::current().id(), route_is_free(&c, id)))
                .unwrap();
        });
        let mut move_once = true;
        let task = Box::pin(async move {
            send(&b, id, cb.clone());
            poll_fn(|cx| {
                if std::mem::take(&mut move_once) {
                    cx.waker().wake_by_ref();
                    Poll::Pending
                } else {
                    Poll::Ready(())
                }
            })
            .await;
            send(&b, id, cb);
        });
        let task = std::thread::spawn(move || {
            let mut task = task;
            let mut cx = Context::from_waker(futures::task::noop_waker_ref());
            assert!(task.as_mut().poll(&mut cx).is_pending());
            task
        })
        .join()
        .unwrap();
        std::thread::spawn(move || {
            let mut task = task;
            let mut cx = Context::from_waker(futures::task::noop_waker_ref());
            assert!(task.as_mut().poll(&mut cx).is_ready());
        })
        .join()
        .unwrap();
        let reported: Vec<_> = rx.try_iter().collect();
        assert_eq!(reported.len(), 2);
        assert_ne!(reported[0].0, reported[1].0);
        assert!(reported.iter().all(|r| r.1));
    }

    /// `VeloBackend::lanes` asks the transport after it drops the route
    /// guard, so a report the transport makes there runs with the shard free.
    #[tokio::test]
    async fn a_lanes_query_runs_outside_the_route() {
        let (b, id) = backend_with(keep_and_fail_from(false, true)).await;
        let (tx, rx) = flume::unbounded();
        let c = b.clone();
        send(
            &b,
            id,
            callback(move || tx.send(route_is_free(&c, id)).unwrap()),
        );
        assert_eq!(b.lanes(id).unwrap(), std::num::NonZeroU16::MIN);
        assert_eq!(
            rx.try_iter().collect::<Vec<_>>(),
            [true],
            "the lanes query ran the earlier frame's handler under its route"
        );
    }

    /// A peer record that a registration replaces, or an unregister removes,
    /// drops after the route entry. A record can own caller code: here its
    /// address bytes run a probe when they drop. The record dropped where
    /// `peers` gave it back, under the route's write entry.
    #[tokio::test]
    async fn a_replaced_peer_record_is_dropped_outside_the_route() {
        let (b, id) = backend(fail).await;
        let probes = Probes::new(&b, id);
        let encoded = make_peer_info(&["guard"]).worker_address().to_bytes();
        let record = |what| {
            PeerInfo::new(
                id,
                WorkerAddress::from_encoded(probes.bytes(what, encoded.clone())),
            )
        };
        b.register_peer(record("replaced")).unwrap();
        b.register_peer(PeerInfo::new(
            id,
            WorkerAddress::from_encoded(encoded.clone()),
        ))
        .unwrap();
        b.register_peer(record("removed")).unwrap();
        b.unregister_peer(id);
        assert_eq!(
            probes.seen(),
            [("removed", true), ("replaced", true)],
            "(record, shard free when dropped); a missing record never dropped"
        );
    }

    /// A peer record whose drop registers the record's own peer. A
    /// registration drops two records: the one it replaces, and its own when
    /// every transport refuses it or one panics. Each drops after the
    /// registration gave up the peer's registration lock. Each dropped inside
    /// the lock, and the registration from its drop waited for the lock that
    /// its own thread held. The three tests below bound that wait at 2 s.
    /// This one replaces the record.
    #[tokio::test]
    async fn a_replaced_peer_record_can_register_its_peer_when_it_drops() {
        let (b, id) = backend(fail).await;
        let encoded = make_peer_info(&["guard"]).worker_address().to_bytes();
        let plain = PeerInfo::new(id, WorkerAddress::from_encoded(encoded.clone()));
        let (done, finished) = flume::bounded(1);
        let (c, again) = (b.clone(), plain.clone());
        b.register_peer(record_that_runs(id, encoded, move || {
            done.send(c.register_peer(again).is_ok()).unwrap()
        }))
        .unwrap();
        let c = b.clone();
        let outer = std::thread::spawn(move || c.register_peer(plain).is_ok());
        assert!(
            finished
                .recv_timeout(Duration::from_secs(2))
                .expect("the record's registration waits for its own thread"),
            "the record's registration"
        );
        assert!(outer.join().unwrap(), "the registration that replaced it");
        assert!(b.is_registered(id));
        assert_eq!(b.registration_locks_len(), 0, "a lock entry stayed");
    }

    /// Every transport refuses the record, so the registration drops it.
    #[tokio::test]
    async fn a_refused_peer_record_can_register_its_peer_when_it_drops() {
        let (b, _streams) = VeloBackend::new(vec![MockTransport::new("b", false)], None)
            .await
            .unwrap();
        let b = Arc::new(b);
        let refused = make_peer_info(&["b"]);
        let (id, encoded) = (refused.instance_id(), refused.worker_address().to_bytes());
        let (done, finished) = flume::bounded(1);
        let c = b.clone();
        let record = record_that_runs(id, encoded, move || {
            done.send(c.register_peer(refused).is_err()).unwrap()
        });
        let c = b.clone();
        let outer = std::thread::spawn(move || c.register_peer(record).is_err());
        assert!(
            finished
                .recv_timeout(Duration::from_secs(2))
                .expect("the record's registration waits for its own thread"),
            "the record's registration is refused too"
        );
        assert!(outer.join().unwrap(), "the registration that was refused");
        assert_eq!(b.registration_locks_len(), 0, "a lock entry stayed");
    }

    /// A transport panics in `register`, so the registration drops the
    /// record as it unwinds.
    #[tokio::test]
    async fn a_peer_record_can_register_its_peer_when_its_registration_unwinds() {
        let transport = InlineFailTransport::new(InlineReport::InSend);
        let (b, _streams) = VeloBackend::new(vec![transport.clone()], None)
            .await
            .unwrap();
        let b = Arc::new(b);
        *transport.on_register.lock() = Some(Box::new(|| panic!("register panics")));
        let id = InstanceId::new_v4();
        let encoded = transport.address().to_bytes();
        let again = PeerInfo::new(id, WorkerAddress::from_encoded(encoded.clone()));
        let (done, finished) = flume::bounded(1);
        let c = b.clone();
        let record = record_that_runs(id, encoded, move || {
            // This drop runs while the thread unwinds, so a panic here aborts
            // the test binary. A test that timed out has dropped the receiver.
            let _ = done.send(c.register_peer(again).is_ok());
        });
        let c = b.clone();
        let outer = std::thread::spawn(move || {
            catch_unwind(AssertUnwindSafe(|| c.register_peer(record))).is_err()
        });
        assert!(
            finished
                .recv_timeout(Duration::from_secs(2))
                .expect("the record's registration waits for its own thread"),
            "the record's registration"
        );
        assert!(
            outer.join().unwrap(),
            "the transport's panic must propagate"
        );
        assert!(b.is_registered(id));
    }

    /// A registration that unwinds removes the peer's lock entry, as one
    /// that returns does. The entry stayed: one for each peer whose
    /// registration panicked, until that peer registered again. The test
    /// above cannot show it, because its record registers the peer again, and
    /// that registration removes the entry.
    #[tokio::test]
    async fn a_registration_that_unwinds_leaves_no_lock_entry() {
        let transport = InlineFailTransport::new(InlineReport::InSend);
        let (b, _streams) = VeloBackend::new(vec![transport.clone()], None)
            .await
            .unwrap();
        *transport.on_register.lock() = Some(Box::new(|| panic!("register panics")));
        let peer = PeerInfo::new(InstanceId::new_v4(), transport.address());
        let unwound = catch_unwind(AssertUnwindSafe(|| b.register_peer(peer)));
        assert!(unwound.is_err(), "the transport's panic must propagate");
        assert_eq!(b.registration_locks_len(), 0, "a lock entry stayed");
    }

    /// An unregister drops the removed record after every transport forgot
    /// the peer. A record's drop can register the same peer. The record
    /// dropped before the transports were told, so the unregister took the
    /// worker entry and the transport state of the new registration, and left
    /// its route: a send passed the route to a transport that no longer knew
    /// the peer.
    #[tokio::test]
    async fn a_removed_peer_record_can_register_its_peer_when_it_drops() {
        let calls = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let log = calls.clone();
        let (b, id) = backend_with(Hooks {
            peer: Box::new(move |call| log.lock().push(call)),
            ..Hooks::default()
        })
        .await;
        let encoded = make_peer_info(&["guard"]).worker_address().to_bytes();
        let again = PeerInfo::new(id, WorkerAddress::from_encoded(encoded.clone()));
        let c = b.clone();
        b.register_peer(record_that_runs(id, encoded, move || {
            c.register_peer(again).unwrap()
        }))
        .unwrap();
        calls.lock().clear();
        // On a thread of its own, with a bound: a record that drops under the
        // route's entry registers its peer there, and waits for ever for the
        // shard that its own thread holds.
        let (done, finished) = flume::bounded(1);
        let c = b.clone();
        let unregister = std::thread::spawn(move || {
            c.unregister_peer(id);
            let _ = done.send(());
        });
        if let Err(flume::RecvTimeoutError::Timeout) = finished.recv_timeout(Duration::from_secs(2))
        {
            panic!("the unregister waits: its removed record dropped under the route's entry");
        }
        unregister.join().expect("the unregister panicked");
        assert_eq!(
            *calls.lock(),
            ["unregister", "register"],
            "the transport's calls for the peer, in order"
        );
        assert!(b.is_registered(id), "the route of the drop's registration");
        assert_eq!(
            b.try_translate_worker_id(id.worker_id()).ok(),
            Some(id),
            "the worker entry of the drop's registration"
        );
    }

    /// `route_capacity` and `reply_capacity` ask the transport after they
    /// drop the route guard, so a report the transport makes there runs with
    /// the shard free.
    #[tokio::test]
    async fn the_route_and_reply_capacity_queries_run_outside_the_route() {
        let (b, id) = backend_with(keep_and_fail_from(true, false)).await;
        let (tx, rx) = flume::unbounded();
        let handler = |query: &'static str| {
            let c = b.clone();
            let tx = tx.clone();
            callback(move || tx.send((query, route_is_free(&c, id))).unwrap())
        };
        send(&b, id, handler("route"));
        let route = b.transport_route(&TransportKey::from("guard")).unwrap();
        assert_eq!(b.route_capacity(id, route).unwrap(), Some(10));
        send(&b, id, handler("reply"));
        let (_, capacity) = b.reply_capacity(id.worker_id(), None, false).unwrap();
        assert_eq!(capacity, Some(10));
        assert_eq!(
            rx.try_iter().collect::<Vec<_>>(),
            [("route", true), ("reply", true)],
            "(query, route free when its report ran)"
        );
    }

    /// `VeloBackend::max_message_size` on the primary route, which the
    /// messenger reads to size each send, asks the transport after it drops
    /// the route guard. It asked under the guard, outside any report hold, so
    /// a report the transport made there ran with the shard held.
    #[tokio::test]
    async fn the_send_capacity_query_runs_outside_the_route() {
        let (b, id) = backend_with(keep_and_fail_from(true, false)).await;
        let (tx, rx) = flume::unbounded();
        let handler = |route: &'static str| {
            let c = b.clone();
            let tx = tx.clone();
            callback(move || tx.send((route, route_is_free(&c, id))).unwrap())
        };
        send(&b, id, handler("primary"));
        assert_eq!(b.max_message_size(id, Route::Primary), Some(10));
        send(&b, id, handler("reply"));
        assert_eq!(b.max_message_size(id, Route::Reply(None)), Some(10));
        assert_eq!(
            rx.try_iter().collect::<Vec<_>>(),
            [("primary", true), ("reply", true)],
            "(route, route free when its report ran)"
        );
    }

    /// `check_peer_health` and `probe_peer` ask the transport after they drop
    /// the route guard, so a report the transport makes there runs with the
    /// shard free.
    #[tokio::test]
    async fn a_health_probe_runs_outside_the_route() {
        let (b, id) = backend_with(keep_and_fail_from(false, true)).await;
        let (tx, rx) = flume::unbounded();
        let handler = |probe: &'static str| {
            let c = b.clone();
            let tx = tx.clone();
            callback(move || tx.send((probe, route_is_free(&c, id))).unwrap())
        };
        send(&b, id, handler("health"));
        b.check_peer_health(id, Duration::from_secs(1))
            .await
            .unwrap();
        send(&b, id, handler("probe"));
        let route = b.transport_route(&TransportKey::from("guard")).unwrap();
        b.probe_peer(id, route, Duration::from_secs(1))
            .await
            .unwrap();
        assert_eq!(
            rx.try_iter().collect::<Vec<_>>(),
            [("health", true), ("probe", true)],
            "(probe, route free when its report ran)"
        );
    }

    /// A caller's handler that says whether the shard was free when it
    /// ran, and owns a drop probe.
    struct Reporting {
        ran: flume::Sender<(&'static str, bool)>,
        backend: std::sync::Weak<VeloBackend>,
        id: InstanceId,
        _probe: Probe,
    }

    impl TransportErrorHandler for Reporting {
        fn on_error(&self, _: Bytes, _: Bytes, _: String) {
            let free = self
                .backend
                .upgrade()
                .is_none_or(|b| shard_is_free(&b, self.id));
            let _ = self.ran.send(("report", free));
        }
    }

    fn plain_frame() -> OutboundFrame {
        OutboundFrame {
            header: Bytes::new(),
            payload: Bytes::new(),
            message_type: MessageType::Message,
        }
    }

    /// A report made outside any send runs at once: the thread's hold
    /// slot is empty.
    fn assert_no_hold_is_left_open(case: &str) {
        let probe = Arc::new(CountingErrorHandler::default());
        SendErrorHandler::new(probe.clone())
            .0
            .on_error(Bytes::new(), Bytes::new(), String::new());
        assert_eq!(
            probe.calls.load(Ordering::SeqCst),
            1,
            "{case}: a hold was left open on this thread"
        );
    }

    /// A later send fails an earlier send's pending admission, as TCP's
    /// reap of a dead connection does (`gate.fail_all`). The earlier
    /// frame's report runs once with the shard free, and its frame and
    /// handler drop with the shard free.
    async fn a_later_send_fails_an_earlier_pending_admission(metrics: Option<Arc<VeloMetrics>>) {
        let (tx, rx) = flume::bounded::<KeptSend>(1);
        let gate = AdmissionGate::new(tx, tokio::runtime::Handle::current());
        // Fill the one slot, so the next frame waits in the gate.
        assert!(
            gate.send((Bytes::new(), Bytes::new(), Arc::new(NoopErrorHandler)))
                .is_admitted()
        );
        let sends = AtomicUsize::new(0);
        let transport = TestTransport {
            key: TransportKey::from("guard"),
            hooks: Hooks {
                send: Box::new(move |frame| {
                    // The channel stays open and full.
                    let _open = &rx;
                    if sends.fetch_add(1, Ordering::SeqCst) == 0 {
                        gate.send(frame)
                    } else {
                        gate.fail_all(AdmissionError::ConnectionReplaced);
                        drop(frame);
                        SendOutcome::Admitted
                    }
                }),
                ..Hooks::default()
            },
        };
        let (b, _streams) = VeloBackend::new(vec![Arc::new(transport)], metrics)
            .await
            .unwrap();
        let b = Arc::new(b);
        let peer = make_peer_info(&["guard"]);
        let id = peer.instance_id();
        b.register_peer(peer).unwrap();

        let probes = Probes::new(&b, id);
        let (ran_tx, ran) = flume::unbounded();
        let handler = SendErrorHandler::new(Arc::new(Reporting {
            ran: ran_tx,
            backend: Arc::downgrade(&b),
            id,
            _probe: probes.probe("handler"),
        }));
        let first = b
            .send_routed(id, Route::Primary, 0, probes.frame(), handler)
            .unwrap();
        let admission = first.into_pending().expect("the frame waits in the gate");
        assert_eq!(admission.state(), AdmissionState::Pending);
        drop(admission);
        assert!(probes.seen().is_empty(), "the queued frame dropped early");

        let second = b
            .send_routed(
                id,
                Route::Primary,
                0,
                plain_frame(),
                SendErrorHandler::new(Arc::new(NoopErrorHandler)),
            )
            .unwrap();
        assert!(matches!(second, SendOutcome::Admitted));
        assert_eq!(
            ran.try_iter().collect::<Vec<_>>(),
            [("report", true)],
            "the earlier frame's report: once, with the shard free"
        );
        assert_eq!(
            probes.seen(),
            [("handler", true), ("header", true), ("payload", true)],
            "(value, shard free when dropped)"
        );
        assert_no_hold_is_left_open("later send fails earlier admission");
    }

    #[tokio::test]
    async fn a_later_send_that_fails_an_earlier_pending_admission_keeps_it_past_the_route() {
        a_later_send_fails_an_earlier_pending_admission(None).await;
    }

    /// The same, with metrics on: the failed admission counts one rejection.
    #[tokio::test]
    async fn a_later_send_that_fails_an_earlier_pending_admission_counts_one_rejection() {
        let registry = prometheus::Registry::new();
        let metrics = Arc::new(VeloMetrics::register(&registry).unwrap());
        a_later_send_fails_an_earlier_pending_admission(Some(metrics)).await;
        assert_eq!(
            crate::observability::test_helpers::MetricSnapshot::from_registry(&registry).counter(
                "velo_transport_rejections_total",
                &[("transport", "guard"), ("reason", "send_error")],
            ),
            1.0,
            "one failed admission, one rejection"
        );
    }

    /// With metrics on, a transport that drops its copies at once still
    /// leaves the backend's copies as the last ones, past the guard.
    #[tokio::test]
    async fn with_metrics_an_admitted_frame_the_transport_drops_is_freed_outside_the_route() {
        let registry = prometheus::Registry::new();
        let metrics = Arc::new(VeloMetrics::register(&registry).unwrap());
        let transport = TestTransport {
            key: TransportKey::from("guard"),
            hooks: Hooks {
                send: Box::new(|frame| {
                    drop(frame);
                    SendOutcome::Admitted
                }),
                ..Hooks::default()
            },
        };
        let (b, _streams) = VeloBackend::new(vec![Arc::new(transport)], Some(metrics))
            .await
            .unwrap();
        let b = Arc::new(b);
        let peer = make_peer_info(&["guard"]);
        let id = peer.instance_id();
        b.register_peer(peer).unwrap();
        let probes = Probes::new(&b, id);
        for route in [Route::Primary, Route::Reply(None)] {
            // Within the test transport's capacity of 1.
            let frame = OutboundFrame {
                header: probes.bytes("header", Bytes::new()),
                payload: probes.bytes("payload", Bytes::from_static(b"p")),
                message_type: MessageType::Message,
            };
            let sent = b
                .send_routed(id, route, 0, frame, probes.handler())
                .unwrap();
            assert!(matches!(sent, SendOutcome::Admitted));
            assert_eq!(
                probes.seen(),
                [("handler", true), ("header", true), ("payload", true)],
                "{route:?}: (value, shard free when dropped)"
            );
        }
    }

    /// Every arrangement of kept reports, panicking handlers and a
    /// panicking send: each report runs once, in order, with the route
    /// free; the send's panic propagates before a handler's, and the
    /// first handler's before a later one's; no hold stays open.
    #[tokio::test]
    async fn every_report_runs_once_whatever_panics() {
        let mut cases = 0usize;
        for n in 0..=7usize {
            let masks: Vec<u32> = if n <= 3 {
                (0..(1u32 << n)).collect()
            } else {
                let all = (1u32 << n) - 1;
                vec![
                    0,
                    1,
                    1 << (n - 1),
                    all,
                    0b101 & all,
                    1 << 2,
                    (1 << 2) | (1 << (n - 1)),
                ]
            };
            for mask in masks {
                for send_panics in [false, true] {
                    cases += 1;
                    let case = format!("n={n} mask={mask:#b} send_panics={send_panics}");
                    let kept = parking_lot::Mutex::new(Vec::new());
                    let (b, id) = backend(move |frame| {
                        let mut queue = kept.lock();
                        if queue.len() < n {
                            queue.push(frame);
                            return;
                        }
                        let previous = std::mem::take(&mut *queue);
                        drop(queue);
                        for frame in previous {
                            fail(frame);
                        }
                        drop(frame);
                        if send_panics {
                            panic!("send panics");
                        }
                    })
                    .await;
                    let (tx, rx) = flume::unbounded();
                    for i in 0..n {
                        let c = b.clone();
                        let tx = tx.clone();
                        send(
                            &b,
                            id,
                            callback(move || {
                                tx.send((i, route_is_free(&c, id))).unwrap();
                                if mask & (1 << i) != 0 {
                                    std::panic::panic_any(i);
                                }
                            }),
                        );
                    }
                    assert!(
                        rx.try_recv().is_err(),
                        "{case}: a kept frame was reported early"
                    );
                    let outcome = catch_unwind(AssertUnwindSafe(|| {
                        send(&b, id, Arc::new(NoopErrorHandler))
                    }));
                    let ran: Vec<_> = rx.try_iter().collect();
                    let expected: Vec<_> = (0..n).map(|i| (i, true)).collect();
                    assert_eq!(
                        ran, expected,
                        "{case}: (report, route free), once each, in order"
                    );
                    match outcome {
                        Ok(()) => assert!(
                            !send_panics && mask == 0,
                            "{case}: a panic did not propagate"
                        ),
                        Err(panic) if send_panics => assert_eq!(
                            panic.downcast_ref::<&str>(),
                            Some(&"send panics"),
                            "{case}: the send's panic must propagate"
                        ),
                        Err(panic) => assert_eq!(
                            panic.downcast_ref::<usize>(),
                            Some(&(mask.trailing_zeros() as usize)),
                            "{case}: the first handler's panic must propagate"
                        ),
                    }
                    assert!(route_is_free(&b, id), "{case}: the route stayed locked");
                    assert_no_hold_is_left_open(&case);
                }
            }
        }
        assert!(cases >= 60, "{cases} cases");
    }

    /// A later handler's panic payload whose own drop panics. `deliver`
    /// drops that payload in a `catch_unwind` of its own. Dropped outside
    /// one, its panic left the delivery loop, and the reports behind it
    /// never ran.
    #[tokio::test]
    async fn a_panic_payload_that_panics_on_drop_does_not_lose_the_reports_behind_it() {
        reports_run_behind_a_payload_that_panics_on_drop(false).await;
    }

    /// The same, when the drop's own panic carries a payload whose drop
    /// panics too. `catch_unwind` hands that second payload back, and
    /// `deliver` leaks it. Dropped there, outside any `catch_unwind`, its
    /// panic left the delivery loop as the first one did.
    #[tokio::test]
    async fn a_panic_payload_whose_drop_panics_twice_does_not_lose_the_reports_behind_it() {
        reports_run_behind_a_payload_that_panics_on_drop(true).await;
    }

    async fn reports_run_behind_a_payload_that_panics_on_drop(twice: bool) {
        let n = 4;
        let kept = parking_lot::Mutex::new(Vec::new());
        let (b, id) = backend(move |frame| {
            let mut queue = kept.lock();
            if queue.len() < n {
                queue.push(frame);
                return;
            }
            let previous = std::mem::take(&mut *queue);
            drop(queue);
            for frame in previous {
                fail(frame);
            }
            drop(frame);
        })
        .await;
        let (tx, rx) = flume::unbounded();
        for i in 0..n {
            let tx = tx.clone();
            send(
                &b,
                id,
                callback(move || {
                    tx.send(i).unwrap();
                    match i {
                        0 => panic!("the first handler panics"),
                        1 if twice => std::panic::panic_any(BombOfBombs),
                        1 => std::panic::panic_any(Bomb),
                        _ => {}
                    }
                }),
            );
        }
        let outcome = catch_unwind(AssertUnwindSafe(|| {
            send(&b, id, Arc::new(NoopErrorHandler))
        }));
        let panic = outcome.expect_err("a panic must propagate");
        assert_eq!(
            panic.downcast_ref::<&str>(),
            Some(&"the first handler panics"),
            "the first handler's panic must propagate, not one from the cleanup"
        );
        assert_eq!(
            rx.try_iter().collect::<Vec<_>>(),
            [0, 1, 2, 3],
            "every report runs once"
        );
        assert_no_hold_is_left_open("payload drop panics");
    }

    /// A backend whose transport keeps the first `n` frames. The send after
    /// them fails all `n` inside its `send_message`, in order, so that send's
    /// hold delivers their reports. That send then panics, if `send_panics`.
    async fn backend_that_keeps(n: usize, send_panics: bool) -> (Arc<VeloBackend>, InstanceId) {
        let kept = parking_lot::Mutex::new(Vec::new());
        backend(move |frame| {
            let mut queue = kept.lock();
            if queue.len() < n {
                queue.push(frame);
                return;
            }
            let previous = std::mem::take(&mut *queue);
            drop(queue);
            for frame in previous {
                fail(frame);
            }
            drop(frame);
            if send_panics {
                panic!("send panics");
            }
        })
        .await
    }

    /// A handler that panics in `on_error`, and whose drop panics too. The
    /// held report owns its last reference. The call ran in a closure that
    /// owned the handler, so the handler dropped while the thread unwound
    /// from the handler's own panic. A drop that panics there aborts the
    /// process, and no report behind it runs. The handler now stays outside
    /// the call, and `deliver` catches its drop on its own.
    ///
    /// The test runs in a child process, because the failure is an abort.
    #[tokio::test]
    async fn a_handler_that_panics_and_panics_on_drop_does_not_abort_the_process() {
        if passed_in_child("a_handler_that_panics_and_panics_on_drop_does_not_abort_the_process") {
            return;
        }
        struct PanicsTwice(flume::Sender<usize>);
        impl TransportErrorHandler for PanicsTwice {
            fn on_error(&self, _: Bytes, _: Bytes, _: String) {
                self.0.send(0).unwrap();
                panic!("the first handler panics");
            }
        }
        impl Drop for PanicsTwice {
            fn drop(&mut self) {
                panic!("the handler's drop panics");
            }
        }
        let n = 3;
        let (b, id) = backend_that_keeps(n, false).await;
        let (tx, rx) = flume::unbounded();
        // The test keeps no copy of this handler: the report's is the last.
        send(&b, id, Arc::new(PanicsTwice(tx.clone())));
        for i in 1..n {
            let tx = tx.clone();
            send(&b, id, callback(move || tx.send(i).unwrap()));
        }
        let outcome = catch_unwind(AssertUnwindSafe(|| {
            send(&b, id, Arc::new(NoopErrorHandler))
        }));
        let panic = outcome.expect_err("the handler's panic must propagate");
        assert_eq!(
            panic.downcast_ref::<&str>(),
            Some(&"the first handler panics"),
            "the call's panic must propagate, not the drop's"
        );
        assert_eq!(
            rx.try_iter().collect::<Vec<_>>(),
            [0, 1, 2],
            "every report runs once"
        );
        assert_no_hold_is_left_open("handler drop panics");
    }

    /// The log line for a handler's panic that is dropped, with a subscriber
    /// that panics on it. A subscriber is the application's code. The line
    /// ran outside any `catch_unwind`, so the subscriber's panic left the
    /// delivery loop: the reports behind it never ran, and it replaced the
    /// panic that was to propagate. The test runs in a child process, which
    /// sets the process's global subscriber (gotcha 11).
    #[tokio::test]
    async fn a_subscriber_that_panics_on_a_dropped_handler_panic_loses_no_report() {
        if passed_in_child("a_subscriber_that_panics_on_a_dropped_handler_panic_loses_no_report") {
            return;
        }
        let seen = Arc::new(AtomicUsize::new(0));
        tracing::subscriber::set_global_default(PanicsOn {
            text: "this one is dropped",
            seen: seen.clone(),
        })
        .expect("the child process sets the only global subscriber");
        // Handlers 0 and 1 panic. Without a panic of the send, the hold
        // drops the panic of handler 1. With one, it drops both.
        for (send_panics, dropped, survivor) in [
            (false, 1, "the first handler panics"),
            (true, 2, "send panics"),
        ] {
            let case = format!("send_panics={send_panics}");
            let n = 4;
            let (b, id) = backend_that_keeps(n, send_panics).await;
            let (tx, rx) = flume::unbounded();
            for i in 0..n {
                let tx = tx.clone();
                send(
                    &b,
                    id,
                    callback(move || {
                        tx.send(i).unwrap();
                        match i {
                            0 => panic!("the first handler panics"),
                            1 => std::panic::panic_any(i),
                            _ => {}
                        }
                    }),
                );
            }
            seen.store(0, Ordering::SeqCst);
            let outcome = catch_unwind(AssertUnwindSafe(|| {
                send(&b, id, Arc::new(NoopErrorHandler))
            }));
            let panic = outcome.expect_err("a panic must propagate");
            assert_eq!(
                seen.load(Ordering::SeqCst),
                dropped,
                "{case}: lines for a dropped panic that reached the subscriber"
            );
            assert_eq!(
                panic.downcast_ref::<&str>(),
                Some(&survivor),
                "{case}: the subscriber's panic must not replace this one"
            );
            assert_eq!(
                rx.try_iter().collect::<Vec<_>>(),
                [0, 1, 2, 3],
                "{case}: every report runs once"
            );
            assert_no_hold_is_left_open(&case);
        }
    }

    /// A nested send whose transport reports its frame and then panics. It
    /// runs from a payload destructor inside an outer send's hold, after
    /// the outer send kept an earlier frame's report. The panic crosses
    /// the nested hold, which catches nothing. The outer hold still
    /// delivers both reports once, and leaves no hold open.
    #[tokio::test]
    async fn a_nested_send_that_panics_does_not_lose_the_outer_reports() {
        let kept = parking_lot::Mutex::new(None::<KeptSend>);
        let sends = AtomicUsize::new(0);
        let (b, id) = backend(move |frame| match sends.fetch_add(1, Ordering::SeqCst) {
            // The earlier send: keep its frame.
            0 => *kept.lock() = Some(frame),
            // The outer send: report the earlier frame, and drop this
            // one, so the backend's copy of its payload is the last.
            1 => {
                let earlier = kept.lock().take().unwrap();
                fail(earlier);
                drop(frame);
            }
            // The nested send, from the payload's destructor.
            _ => {
                fail(frame);
                panic!("nested transport panics");
            }
        })
        .await;
        let (tx, rx) = flume::unbounded();
        let report = |name: &'static str| {
            let c = b.clone();
            let tx = tx.clone();
            callback(move || tx.send((name, route_is_free(&c, id))).unwrap())
        };
        send(&b, id, report("earlier"));
        assert!(rx.try_recv().is_err(), "the kept frame was reported early");

        let c = b.clone();
        let nested_handler = report("nested");
        let owner = OnDrop(Some(move || send(&c, id, nested_handler)));
        let outcome = catch_unwind(AssertUnwindSafe(|| {
            b.send_routed(
                id,
                Route::Primary,
                0,
                OutboundFrame {
                    header: Bytes::new(),
                    payload: Bytes::from_owner(owner),
                    message_type: MessageType::Message,
                },
                SendErrorHandler::new(Arc::new(NoopErrorHandler)),
            )
            .map(drop)
        }));
        let panic = outcome.expect_err("the nested send's panic must propagate");
        assert_eq!(
            panic.downcast_ref::<&str>(),
            Some(&"nested transport panics")
        );
        assert_eq!(
            rx.try_iter().collect::<Vec<_>>(),
            [("earlier", true), ("nested", true)],
            "(report, route free), once each"
        );
        assert!(route_is_free(&b, id));
        assert_no_hold_is_left_open("nested send panics");
    }

    /// Three reports in one send allocate once: the third goes to the
    /// overflow `Vec`. The limitations chapter states this cost.
    #[tokio::test]
    async fn a_send_that_carries_three_reports_allocates_once() {
        // An array, so the transport itself allocates nothing.
        let kept = parking_lot::Mutex::new([None, None]);
        let (b, id) = backend(move |frame: KeptSend| {
            let mut queue = kept.lock();
            for slot in queue.iter_mut() {
                if slot.is_none() {
                    *slot = Some(frame);
                    return;
                }
            }
            let previous = std::mem::take(&mut *queue);
            drop(queue);
            for (h, p, cb) in previous.into_iter().flatten() {
                cb.on_error(h, p, String::new());
            }
            let (h, p, cb) = frame;
            cb.on_error(h, p, String::new());
        })
        .await;
        let calls = Arc::new(CountingErrorHandler::default());
        let cb = SendErrorHandler::new(calls.clone());
        let go = || {
            b.send_routed(id, Route::Primary, 0, plain_frame(), cb.clone())
                .unwrap()
        };
        tracing::subscriber::with_default(tracing::subscriber::NoSubscriber::default(), || {
            for _ in 0..3 {
                drop(go()); // warm: keep, keep, report three
            }
            let (_, keep1) = crate::test_alloc::allocations_in(go);
            let (_, keep2) = crate::test_alloc::allocations_in(go);
            let (_, three) = crate::test_alloc::allocations_in(go);
            assert_eq!(calls.calls.load(Ordering::SeqCst), 6);
            assert_eq!((keep1, keep2, three), (0, 0, 1));
        });
    }

    /// A transport that gives up an earlier send's frame inside a later
    /// send reports it through that frame's handler, as the `Transport`
    /// docs require. The hold then keeps the frame, and every value drops
    /// with the shard free. A frame freed without a report drops under the
    /// later send's route instead. The limitations chapter says when the
    /// in-tree transports do that.
    #[tokio::test]
    async fn an_earlier_frame_the_transport_reports_in_a_later_send_drops_outside_the_route() {
        let kept = parking_lot::Mutex::new(None::<KeptSend>);
        let (b, id) = backend(move |frame| {
            let earlier = kept.lock().replace(frame);
            if let Some(earlier) = earlier {
                fail(earlier);
            }
        })
        .await;
        let probes = Probes::new(&b, id);
        let sent = b
            .send_routed(id, Route::Primary, 0, probes.frame(), probes.handler())
            .unwrap();
        assert!(matches!(sent, SendOutcome::Admitted));
        assert!(probes.seen().is_empty(), "the kept frame dropped early");
        send(&b, id, Arc::new(NoopErrorHandler));
        assert_eq!(
            probes.seen(),
            [("handler", true), ("header", true), ("payload", true)],
            "(value, shard free when dropped)"
        );
    }
}
