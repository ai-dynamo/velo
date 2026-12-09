// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

use super::{DEADLINE, Kind, node, transport};
use bytes::Bytes;
use futures::future::BoxFuture;
use parking_lot::Mutex;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::Notify;
use velo::Velo;
use velo::ext::{
    HealthCheckError, InstanceId, MessageType, PeerInfo, SendOutcome, Transport, TransportAdapter,
    TransportError, TransportErrorHandler, TransportKey, TransportObservability, WorkerAddress,
};

type Hook = Box<dyn FnOnce() + Send>;

pub(super) struct CappedUds {
    pub(super) inner: Arc<dyn Transport>,
    pub(super) capacity: AtomicUsize,
    pub(super) rejected_bytes: AtomicUsize,
    pub(super) rejected: Notify,
    pub(super) capture_report: std::sync::atomic::AtomicBool,
    pub(super) report: Mutex<Option<Hook>>,
    pub(super) before_response: Mutex<Option<Hook>>,
    pub(super) on_max_message_size: Mutex<Option<Hook>>,
    pub(super) before_message: Mutex<Option<(usize, Hook)>>,
    pub(super) after_register: Mutex<Option<Hook>>,
    pub(super) hold_chunk: Mutex<Option<Hook>>,
    pub(super) hold_first_response: Mutex<Option<Hook>>,
    /// Fail the admission of the first `Message` frame whose header holds
    /// these bytes, such as a handler name. The number counts every such
    /// frame that the runtime gave this transport.
    pub(super) refuse_first: Mutex<Option<(&'static [u8], usize)>>,
    outbound_messages: AtomicUsize,
}

impl CappedUds {
    pub(super) fn new(inner: Arc<dyn Transport>, capacity: usize) -> Arc<Self> {
        Arc::new(Self {
            inner,
            capacity: AtomicUsize::new(capacity),
            rejected_bytes: AtomicUsize::new(0),
            rejected: Notify::new(),
            capture_report: std::sync::atomic::AtomicBool::new(false),
            report: Mutex::new(None),
            before_response: Mutex::new(None),
            on_max_message_size: Mutex::new(None),
            before_message: Mutex::new(None),
            after_register: Mutex::new(None),
            hold_chunk: Mutex::new(None),
            hold_first_response: Mutex::new(None),
            refuse_first: Mutex::new(None),
            outbound_messages: AtomicUsize::new(0),
        })
    }

    /// How many `Message` frames the runtime gave this transport to send.
    pub(super) fn outbound_messages(&self) -> usize {
        self.outbound_messages.load(Ordering::Relaxed)
    }
}

impl Transport for CappedUds {
    fn key(&self) -> TransportKey {
        self.inner.key()
    }

    fn address(&self) -> WorkerAddress {
        self.inner.address()
    }

    fn register(&self, peer: PeerInfo) -> Result<(), TransportError> {
        self.inner.register(peer)?;
        let hook = self.after_register.lock().take();
        if let Some(hook) = hook {
            hook();
        }
        Ok(())
    }

    fn unregister(&self, instance_id: InstanceId) {
        self.inner.unregister(instance_id)
    }

    fn set_observability(&self, observability: Arc<dyn TransportObservability>) {
        self.inner.set_observability(observability)
    }

    fn begin_drain(&self) {
        self.inner.begin_drain()
    }

    fn max_message_size(&self, _: InstanceId) -> Option<usize> {
        let action = self.on_max_message_size.lock().take();
        if let Some(action) = action {
            action();
        }
        Some(self.capacity.load(Ordering::Relaxed))
    }

    fn send_message(
        &self,
        instance: InstanceId,
        header: Bytes,
        payload: Bytes,
        message_type: MessageType,
        on_error: Arc<dyn TransportErrorHandler>,
    ) -> SendOutcome {
        let size = header.len() + payload.len();
        let capacity = self.capacity.load(Ordering::Relaxed);
        if size > capacity {
            self.rejected_bytes.store(size, Ordering::Relaxed);
            self.rejected.notify_one();
            on_error.on_error(
                header,
                payload,
                format!("frame of {size} exceeds {capacity}"),
            );
            return SendOutcome::Admitted;
        }
        if message_type == MessageType::Response {
            let hook = self.hold_first_response.lock().take();
            if let Some(hook) = hook {
                hook();
            }
            if payload.len() > 1024 {
                let hook = self.hold_chunk.lock().take();
                if let Some(hook) = hook {
                    hook();
                }
            }
        }
        if message_type == MessageType::Response {
            if self.capture_report.swap(false, Ordering::SeqCst) {
                let (h, p, cb) = (header.clone(), payload.clone(), on_error.clone());
                *self.report.lock() = Some(Box::new(move || {
                    cb.on_error(h, p, "partial batch write".into())
                }));
            }
            let action = self.before_response.lock().take();
            if let Some(action) = action {
                action();
            }
        }
        if message_type == MessageType::Message {
            let n = self.outbound_messages.fetch_add(1, Ordering::Relaxed) + 1;
            let action = {
                let mut guard = self.before_message.lock();
                if guard.as_ref().is_some_and(|(at, _)| *at == n) {
                    guard.take().map(|(_, f)| f)
                } else {
                    None
                }
            };
            if let Some(action) = action {
                action();
            }
            let refused = self
                .refuse_first
                .lock()
                .as_mut()
                .is_some_and(|(name, seen)| {
                    let hit = header.windows(name.len()).any(|part| part == *name);
                    *seen += usize::from(hit);
                    hit && *seen == 1
                });
            if refused {
                // A full gate whose receiver goes away: the admission fails.
                let (tx, rx) = flume::bounded::<()>(1);
                tx.try_send(()).unwrap();
                let gate = velo::ext::AdmissionGate::new(tx, tokio::runtime::Handle::current());
                let outcome = gate.send(());
                drop(rx);
                return outcome;
            }
        }
        self.inner
            .send_message(instance, header, payload, message_type, on_error)
    }

    fn start(
        &self,
        instance: InstanceId,
        adapter: TransportAdapter,
        runtime: tokio::runtime::Handle,
    ) -> BoxFuture<'_, anyhow::Result<()>> {
        self.inner.start(instance, adapter, runtime)
    }

    fn shutdown(&self) {
        self.inner.shutdown();
    }

    fn closed(&self) -> BoxFuture<'_, ()> {
        self.inner.closed()
    }

    fn check_health(
        &self,
        instance: InstanceId,
        timeout: Duration,
    ) -> BoxFuture<'_, Result<(), HealthCheckError>> {
        self.inner.check_health(instance, timeout)
    }
}

/// An ordinary `get` whose consumer and owner added their transports in
/// different orders. The consumer pulls over its primary, UDS, and the
/// owner's replies follow each pull back over UDS, which is capped at
/// 128 KiB. The owner must size its chunks for the transport the replies
/// take, not for its own primary.
#[tokio::test]
async fn an_unnamed_get_sizes_chunks_for_the_consumers_primary() {
    let dir = tempfile::tempdir().unwrap();
    let consumer = node(&dir, &[Kind::Uds, Kind::Tcp]).await;
    let narrow = 128 * 1024;
    let cap = CappedUds::new(transport(Kind::Uds, &dir), narrow);
    let owner = Velo::builder()
        .mux_only()
        .add_transport(transport(Kind::Tcp, &dir))
        .add_transport(cap.clone())
        .build()
        .await
        .unwrap();
    owner.register_peer(consumer.velo.peer_info()).unwrap();
    consumer.velo.register_peer(owner.peer_info()).unwrap();

    let data = Bytes::from(vec![1; 300 * 1024]);
    let handle = owner.register_data(data.clone());
    let (fetched, _) = tokio::select! {
        fetched = tokio::time::timeout(DEADLINE, consumer.velo.get(handle)) => {
            fetched.unwrap().unwrap()
        }
        _ = cap.rejected.notified() => {
            let size = cap.rejected_bytes.load(Ordering::Relaxed);
            panic!("get tried to send a {size}-byte frame over a {narrow}-byte reply route");
        }
    };
    assert!(fetched == data);
}

/// A unary call whose reply is over the limit of the transport it must take.
/// The caller added UDS first, so its request goes over UDS, and the reply
/// follows it. The responder's UDS carries 64 KiB, and its own primary, TCP,
/// would have carried the reply.
///
/// The call has no timeout. It must end with an error that names the
/// transport and its limit, not wait for a reply that the responder's
/// transport dropped. The reply does not move to TCP, and the oversized
/// frame is never offered to the transport.
#[tokio::test]
async fn a_reply_over_the_request_transports_limit_fails_the_call() {
    let dir = tempfile::tempdir().unwrap();
    let caller = node(&dir, &[Kind::Uds, Kind::Tcp]).await;
    let narrow = 64 * 1024;
    let cap = CappedUds::new(transport(Kind::Uds, &dir), narrow);
    let responder = Velo::builder()
        .mux_only()
        .add_transport(transport(Kind::Tcp, &dir))
        .add_transport(cap.clone())
        .build()
        .await
        .unwrap();
    responder
        .register_handler(
            velo::Handler::unary_handler("big", move |_| {
                Ok(Some(Bytes::from(vec![7; narrow + 1])))
            })
            .build(),
        )
        .unwrap();
    responder.register_peer(caller.velo.peer_info()).unwrap();
    caller.velo.register_peer(responder.peer_info()).unwrap();

    let call = caller
        .velo
        .unary("big")
        .unwrap()
        .raw_payload(Bytes::new())
        .instance(responder.instance_id())
        .send();
    let error = tokio::select! {
        result = tokio::time::timeout(DEADLINE, call) => result
            .expect("the caller got no answer to its call")
            .expect_err("a reply over the limit arrived"),
        _ = cap.rejected.notified() => {
            let size = cap.rejected_bytes.load(Ordering::Relaxed);
            panic!("a {size}-byte reply was offered to a {narrow}-byte transport");
        }
    };
    let text = error.to_string();
    assert!(
        text.contains("uds") && text.contains(&narrow.to_string()),
        "the error names the transport and its limit: {text}"
    );
}
