// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! A reply larger than its transport carries in one frame.
//!
//! A reply is never staged: it travels in one frame. A transport refuses a
//! frame over its limit, and it reports the refusal only at the node that
//! sends. So a caller with no `.timeout` waited for ever for a reply that the
//! responder's transport dropped. The responder now checks each reply
//! against the limit before the send, and answers with a short error in its
//! place.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use futures::future::BoxFuture;
use tokio::sync::Notify;
use velo::ext::{
    HealthCheckError, InstanceId, MessageType, PeerInfo, SendOutcome, Transport, TransportAdapter,
    TransportError, TransportErrorHandler, TransportKey, WorkerAddress,
};
use velo::transports::tcp::{TcpTransport, TcpTransportBuilder};
use velo::{Handler, Velo};

/// How long a call may take before the test calls it hung. Generous, so a
/// loaded runner does not flake: the point is that the call ends.
const DEADLINE: Duration = Duration::from_secs(10);

/// The frame limit of the responder's transport.
const NARROW: usize = 64 * 1024;

fn tcp() -> Arc<TcpTransport> {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    Arc::new(
        TcpTransportBuilder::new()
            .from_listener(listener)
            .unwrap()
            .build()
            .unwrap(),
    )
}

/// TCP that carries at most [`NARROW`] bytes in one frame. It refuses a
/// larger frame the way a real transport does: it calls the error handler at
/// this node, and the peer never hears of it. It also records the refusal,
/// so a test can fail at once when an oversized frame is offered, and the
/// header size of the last reply it carried.
struct Capped {
    inner: Arc<TcpTransport>,
    refused_bytes: AtomicUsize,
    refused: Notify,
    response_header: AtomicUsize,
}

impl Transport for Capped {
    fn key(&self) -> TransportKey {
        self.inner.key()
    }

    fn address(&self) -> WorkerAddress {
        self.inner.address()
    }

    fn register(&self, peer: PeerInfo) -> Result<(), TransportError> {
        self.inner.register(peer)
    }

    fn max_message_size(&self, _: InstanceId) -> Option<usize> {
        Some(NARROW)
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
        if size > NARROW {
            self.refused_bytes.store(size, Ordering::Relaxed);
            self.refused.notify_one();
            on_error.on_error(header, payload, format!("frame of {size} exceeds {NARROW}"));
            return SendOutcome::Admitted;
        }
        if message_type == MessageType::Response {
            self.response_header.store(header.len(), Ordering::Relaxed);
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

/// A caller on plain TCP and a responder on [`Capped`], registered with each
/// other. The responder's handlers are registered before the pair connects.
async fn pair(handlers: Vec<Handler>) -> (Velo, Velo, Arc<Capped>) {
    let capped = Arc::new(Capped {
        inner: tcp(),
        refused_bytes: AtomicUsize::new(0),
        refused: Notify::new(),
        response_header: AtomicUsize::new(0),
    });
    let responder = Velo::builder()
        .add_transport(capped.clone())
        .build()
        .await
        .unwrap();
    for handler in handlers {
        responder.register_handler(handler).unwrap();
    }
    let caller = Velo::builder().add_transport(tcp()).build().await.unwrap();
    responder.register_peer(caller.peer_info()).unwrap();
    caller.register_peer(responder.peer_info()).unwrap();
    (caller, responder, capped)
}

/// Wait for `call` to fail, and return its error text. Panics if the call
/// succeeds, does not end within [`DEADLINE`], or if the responder offered an
/// oversized frame to its transport.
async fn call_error<T: std::fmt::Debug>(
    call: impl std::future::Future<Output = anyhow::Result<T>>,
    capped: &Capped,
) -> String {
    tokio::select! {
        result = tokio::time::timeout(DEADLINE, call) => result
            .expect("the caller got no answer to its call")
            .expect_err("a reply over the limit arrived")
            .to_string(),
        _ = capped.refused.notified() => {
            let size = capped.refused_bytes.load(Ordering::Relaxed);
            panic!("a {size}-byte reply was offered to a {NARROW}-byte transport");
        }
    }
}

/// A unary call whose reply is over the responder's frame limit. The call has
/// no timeout. It must end with an error that names the transport and its
/// limit, and the oversized frame must never reach the transport.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reply_over_its_transports_limit_fails_the_call() {
    let big = Handler::unary_handler("big", |_| Ok(Some(Bytes::from(vec![7; NARROW + 1])))).build();
    let (caller, responder, capped) = pair(vec![big]).await;

    let call = caller
        .unary("big")
        .unwrap()
        .raw_payload(Bytes::new())
        .instance(responder.instance_id())
        .send();
    let text = call_error(call, &capped).await;
    assert!(
        text.contains("Reply not sent")
            && text.contains("tcp")
            && text.contains(&NARROW.to_string()),
        "the error names the transport and its limit: {text}"
    );
}

/// A handler's error text has no bound. A nack, or a unary error reply, over
/// the frame limit is replaced by a short error, so the caller is answered
/// too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_error_reply_over_its_transports_limit_fails_the_call() {
    let long = "e".repeat(NARROW + 1);
    let nack = {
        let long = long.clone();
        Handler::am_handler("long_nack", move |_| Err(anyhow::anyhow!("{long}"))).build()
    };
    let error =
        Handler::unary_handler("long_error", move |_| Err(anyhow::anyhow!("{long}"))).build();
    let (caller, responder, capped) = pair(vec![nack, error]).await;
    let target = responder.instance_id();

    let text = call_error(
        caller.am_sync("long_nack").unwrap().instance(target).send(),
        &capped,
    )
    .await;
    assert!(text.contains("Reply not sent"), "{text}");
    assert!(
        text.len() < NARROW,
        "the nack is short: {} bytes",
        text.len()
    );

    let text = call_error(
        caller
            .unary("long_error")
            .unwrap()
            .raw_payload(Bytes::new())
            .instance(target)
            .send(),
        &capped,
    )
    .await;
    assert!(text.contains("Reply not sent"), "{text}");
    assert!(
        text.len() < NARROW,
        "the error is short: {} bytes",
        text.len()
    );
}

/// The limit counts the reply's header and payload together, and a reply
/// that fills the frame exactly is sent. Only a reply over the limit is
/// refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_limit_counts_the_reply_header() {
    let probe = Handler::unary_handler("probe", |_| Ok(Some(Bytes::new()))).build();
    let fill = Handler::unary_handler("fill", |ctx| {
        let len = u32::from_le_bytes(ctx.payload[..4].try_into().unwrap()) as usize;
        Ok(Some(Bytes::from(vec![7; len])))
    })
    .build();
    let (caller, responder, capped) = pair(vec![probe, fill]).await;
    let target = responder.instance_id();
    let fill = |len: usize| {
        caller
            .unary("fill")
            .unwrap()
            .raw_payload(Bytes::copy_from_slice(&(len as u32).to_le_bytes()))
            .instance(target)
            .send()
    };

    // Every reply to this caller has a header of the same size: the
    // response id, the outcome, and the request's headers, which are the
    // same on each call.
    tokio::time::timeout(
        DEADLINE,
        caller
            .unary("probe")
            .unwrap()
            .raw_payload(Bytes::new())
            .instance(target)
            .send(),
    )
    .await
    .expect("the caller got no answer to its call")
    .unwrap();
    let header = capped.response_header.load(Ordering::Relaxed);
    assert!(
        header > 0,
        "the probe's reply went over the capped transport"
    );

    let reply = tokio::time::timeout(DEADLINE, fill(NARROW - header))
        .await
        .expect("the caller got no answer to its call")
        .expect("a reply that fills the frame failed");
    assert_eq!(reply.len() + header, NARROW);

    let text = call_error(fill(NARROW - header + 1), &capped).await;
    assert!(text.contains("Reply not sent"), "{text}");
}
