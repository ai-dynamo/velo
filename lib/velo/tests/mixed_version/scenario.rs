// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! A response stream between a frontend and a worker, driven the way Dynamo
//! drives velo.
//!
//! Three crates compile this file: the `mixed_version` test, against this
//! checkout, and `compat/peer` and `compat/peer-0.23`, each against the velo it
//! pins. So it uses only API that all three versions have. A name whose path
//! changed comes from `crate::moved`, which each crate defines for its velo.
//!
//! The two sides talk over a control link of JSON lines, which stands in for
//! Dynamo's request plane. The frontend's address crosses it and the worker's
//! does not: the frontend learns the worker only from its `_hello`, so a broken
//! hello fails the run. The worker stays up until the link closes, because the
//! frontend pulls a staged item after the worker has finalized.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail, ensure};
use bytes::Bytes;
use futures::StreamExt;
use futures::future::try_join_all;
use prometheus::Registry;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader, Lines};
use velo::observability::VeloMetrics;
use velo::streaming::{AnchorConfig, AutoFlush, FlushPolicy, MESSENGER_MUX_KEY, MuxConfig};
use velo::transports::tcp::TcpTransportBuilder;
use velo::{PeerInfo, ShutdownPolicy, Velo, WorkerAddress};

use crate::moved::{StreamAnchor, StreamAnchorHandle, StreamError, StreamFrame, StreamSender};

/// Limit on each wait. Loopback answers in milliseconds.
const WAIT: Duration = Duration::from_secs(15);
/// Dynamo's response heartbeat. Only the `idle` case sets it: three missed ones
/// end a stream, and a loaded host can stall the others for that long.
const HEARTBEAT: Duration = Duration::from_secs(1);
/// Heartbeats that a consumer misses before it ends the stream.
const MISSED_HEARTBEATS: u32 = 3;
/// Dynamo's response credit window.
const CREDIT: u32 = 32;
/// Marks a control line. UCX also writes its log to stdout.
const MARK: &str = "@velo ";
/// A streaming key no release has.
const LATER_KEY: &str = "messenger-mux-v99";

/// Streams that `many-streams` keeps open at once.
const STREAMS: usize = 16;

/// Every case, in the order the frontend runs them.
const CASES: [&str; 13] = [
    "items",
    "credit",
    "idle",
    "soft-error",
    "dropped",
    "stop",
    "cancel",
    "attach",
    "attach-then-detach",
    "ticket-with-later-fields",
    "attach-offers-later-key",
    "ticket-with-only-a-later-key",
    "many-streams",
];

/// The transport that must carry the traffic.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lane {
    Tcp,
    /// TCP on nodes that do not call `mux_only()`, as an application on the
    /// default builder has. Before velo 0.24 such a node also opened a stream
    /// listener, and it must still agree on the mux with one that does not.
    TcpDefault,
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    Ucx,
}

impl Lane {
    pub fn name(self) -> &'static str {
        match self {
            Lane::Tcp => "tcp",
            Lane::TcpDefault => "tcp-default",
            #[cfg(all(target_os = "linux", feature = "ucx"))]
            Lane::Ucx => "ucx",
        }
    }

    /// The `transport` label of the frames.
    fn transport(self) -> &'static str {
        match self {
            Lane::TcpDefault => "tcp",
            lane => lane.name(),
        }
    }
}

/// Item sizes for `case`. An item over 256 KiB is staged; the others go inline.
///
/// No stream has two staged items. When one over 1 MiB is fetched before an
/// earlier one, the stream stalls, in velo 0.22.1 too: "Items that overtake a
/// staged stream item can end the stream" in the book's known limitations.
fn sizes(case: &str) -> Vec<usize> {
    match case {
        "items" => vec![100, 4096, 200_000, 3 << 20, 10],
        "attach" | "ticket-with-later-fields" => vec![100, 1 << 20, 10],
        // More items than the window, so the worker needs credit back.
        "credit" => vec![64; 200],
        "many-streams" => vec![64, 64, 300_000, 64, 64, 64, 64, 64],
        _ => vec![10, 10],
    }
}

/// One end of the control link.
struct Link<R, W> {
    lines: Lines<BufReader<R>>,
    output: W,
}

impl<R: AsyncRead + Unpin, W: AsyncWrite + Unpin> Link<R, W> {
    fn new(input: R, output: W) -> Self {
        Self {
            lines: BufReader::new(input).lines(),
            output,
        }
    }

    async fn send(&mut self, message: Value) -> Result<()> {
        // The leading newline ends any partial line a log has left on stdout.
        let line = format!("\n{MARK}{message}\n");
        self.output.write_all(line.as_bytes()).await?;
        Ok(self.output.flush().await?)
    }

    /// The next message, or `None` once the other side has closed the link.
    async fn next(&mut self) -> Result<Option<Value>> {
        while let Some(line) = self.lines.next_line().await? {
            if let Some(message) = line.strip_prefix(MARK) {
                return Ok(Some(serde_json::from_str(message)?));
            }
        }
        Ok(None)
    }

    /// The worker's answer for `case`. Skips a late answer for an earlier one.
    async fn answer(&mut self, case: &str) -> Result<()> {
        let answer = async {
            loop {
                let message = self.next().await?.context("the worker closed the link")?;
                if message["case"] == case {
                    return match message["error"].as_str() {
                        Some(error) => Err(anyhow!("worker: {error}")),
                        None => Ok(()),
                    };
                }
            }
        };
        // Longer than one wait: the worker may itself be reporting a timeout.
        tokio::time::timeout(WAIT * 2, answer)
            .await
            .context("no answer from the worker")?
    }
}

/// A node built as Dynamo 1.8 builds its response service: UCX first, so it is
/// preferred, and TCP always.
async fn node(lane: Lane) -> Result<(Arc<Velo>, Registry)> {
    let registry = Registry::new();
    let builder = Velo::builder()
        .metrics(Arc::new(VeloMetrics::register(&registry)?))
        .messenger_mux(MuxConfig {
            enabled: true,
            initial_credit: CREDIT,
            flush_policy: FlushPolicy::Auto(AutoFlush {
                on_admission: false,
                max_linger: Some(Duration::from_millis(2)),
                ..Default::default()
            }),
            ..Default::default()
        })?;
    let builder = match lane {
        Lane::Tcp => builder.mux_only(),
        Lane::TcpDefault => builder,
        #[cfg(all(target_os = "linux", feature = "ucx"))]
        Lane::Ucx => {
            let ucx = velo::transports::ucx::UcxTransportBuilder::new().tls("tcp");
            builder.mux_only().add_transport(Arc::new(ucx.build()?))
        }
    };
    let tcp = TcpTransportBuilder::new()
        .bind_addr("127.0.0.1:0".parse()?)
        .lanes(4)
        .build()?;
    let node = builder.add_transport(Arc::new(tcp)).build().await?;
    Ok((Arc::new(node), registry))
}

/// Run every case as the frontend. Returns the node, still up, and its metrics.
pub async fn run_frontend(
    lane: Lane,
    input: impl AsyncRead + Unpin,
    output: impl AsyncWrite + Unpin,
) -> Result<(Arc<Velo>, Registry)> {
    let (node, registry) = node(lane).await?;
    let mut link = Link::new(input, output);
    link.send(json!({
        "case": "hello",
        "peer": node.instance_id(),
        "address": node.peer_info().worker_address().as_bytes(),
    }))
    .await?;
    link.answer("hello").await.context("hello")?;

    let mut failures = Vec::new();
    for case in CASES {
        let done = match case {
            "many-streams" => frontend_many(&node, &mut link, lane).await,
            _ => frontend_case(&node, &mut link, case).await,
        };
        if let Err(error) = done {
            failures.push(format!("{case}: {error:#}"));
        }
    }
    link.send(json!({"case": "path"})).await?;
    if let Err(error) = link.answer("path").await {
        failures.push(format!("path: {error:#}"));
    }
    if let Err(error) = check_path(&registry, lane) {
        failures.push(format!("path: frontend: {error:#}"));
    }
    ensure!(failures.is_empty(), "{}", failures.join("\n"));
    Ok((node, registry))
}

/// Stop `node` before its process exits. Otherwise its teardown thread can
/// still be in UCX when the exit handlers run, and the process crashes.
pub async fn stop(node: Arc<Velo>) {
    node.shutdown(ShutdownPolicy::Timeout(WAIT)).await;
}

/// Serve the frontend until it closes the link. Returns the node, still up, and
/// its metrics.
///
/// A failed case goes back to the frontend, which reports it.
pub async fn run_worker(
    lane: Lane,
    input: impl AsyncRead + Unpin,
    output: impl AsyncWrite + Unpin,
) -> Result<(Arc<Velo>, Registry)> {
    let (node, registry) = node(lane).await?;
    let mut link = Link::new(input, output);
    while let Some(message) = link.next().await? {
        let case = message["case"].as_str().context("no case")?;
        let done = match case {
            "hello" => hello(&node, &message).await,
            "path" => check_path(&registry, lane).and_then(|()| check_staged(&registry)),
            "many-streams" => worker_many(&node, &message).await,
            _ => worker_case(&node, case, &message).await,
        };
        let error = done.err().map(|error| format!("{error:#}"));
        link.send(json!({"case": case, "error": error})).await?;
    }
    Ok((node, registry))
}

async fn frontend_case<R: AsyncRead + Unpin, W: AsyncWrite + Unpin>(
    node: &Velo,
    link: &mut Link<R, W>,
    case: &str,
) -> Result<()> {
    let heartbeat = (case == "idle").then_some(HEARTBEAT);
    let (mut anchor, mut ticket) = anchor(node, !case.starts_with("attach"), heartbeat)?;
    match case {
        "ticket-with-later-fields" => {
            ticket["stream_frame"] = json!([1, 2]);
            ticket["offers"] = json!([{"streaming_transport_key": LATER_KEY}]);
        }
        "ticket-with-only-a-later-key" => ticket["streaming_transport_key"] = json!(LATER_KEY),
        _ => {}
    }
    let request = json!({"case": case, "anchor": anchor.handle(), "ticket": ticket});
    link.send(request).await?;
    let (read, answer) = tokio::join!(read_case(&mut anchor, case), link.answer(case));
    match (read, answer) {
        (Err(read), Err(answer)) => bail!("frontend: {read:#}; {answer:#}"),
        (read, answer) => read.context("frontend").and(answer),
    }
}

/// An anchor, and its ticket when `prebind` is set.
fn anchor(
    node: &Velo,
    prebind: bool,
    heartbeat_interval: Option<Duration>,
) -> Result<(StreamAnchor<Bytes>, Value)> {
    let anchor = node.create_anchor_with_config::<Bytes>(AnchorConfig {
        heartbeat_interval,
        ..Default::default()
    });
    if !prebind {
        return Ok((anchor, Value::Null));
    }
    let ticket = node.prebind_anchor(anchor.handle()).context("no ticket")?;
    let ticket = serde_json::to_value(ticket)?;
    ensure!(ticket["streaming_transport_key"] == MESSENGER_MUX_KEY);
    Ok((anchor, ticket))
}

/// Many streams at once, half of them opened by ticket and half by attach.
///
/// A stream takes the least loaded lane, and a tie goes to lane 0. So a stream
/// that runs alone is always on lane 0, and only this case uses the others.
async fn frontend_many<R: AsyncRead + Unpin, W: AsyncWrite + Unpin>(
    node: &Velo,
    link: &mut Link<R, W>,
    lane: Lane,
) -> Result<()> {
    let case = "many-streams";
    let mut anchors = Vec::new();
    let mut streams = Vec::new();
    for stream in 0..STREAMS {
        let (anchor, ticket) = anchor(node, stream % 2 == 0, None)?;
        streams.push(json!({"anchor": anchor.handle(), "ticket": ticket}));
        anchors.push(anchor);
    }
    let mut lanes = streams.iter().map(|stream| &stream["ticket"]["lane"]);
    ensure!(
        lane != Lane::Tcp || lanes.any(|lane| lane.as_u64() > Some(0)),
        "every ticket is on lane 0"
    );
    link.send(json!({"case": case, "streams": streams})).await?;
    let reads = anchors
        .iter_mut()
        .enumerate()
        .map(async |(stream, anchor)| {
            for (index, size) in sizes(case).into_iter().enumerate() {
                let read = item(anchor, stream + index, size).await;
                read.with_context(|| format!("stream {stream}"))?;
            }
            finalized(anchor).await
        });
    let (read, answer) = tokio::join!(try_join_all(reads), link.answer(case));
    read.context("frontend").and(answer)
}

/// Open every stream, then send on all of them at once.
async fn worker_many(node: &Velo, message: &Value) -> Result<()> {
    let streams = message["streams"].as_array().context("no streams")?;
    let opens = streams.iter().map(async |stream| {
        let anchor = serde_json::from_value(stream["anchor"].clone())?;
        open(node, anchor, &stream["ticket"]).await
    });
    let senders = try_join_all(opens).await?;
    let sends = senders
        .into_iter()
        .enumerate()
        .map(async |(stream, sender)| {
            for (index, size) in sizes("many-streams").into_iter().enumerate() {
                // The stream number is in the contents, so a record that arrives
                // on the wrong stream fails.
                let sent = sender.send_bytes(payload(stream + index, size));
                tokio::time::timeout(WAIT, sent)
                    .await
                    .with_context(|| format!("stream {stream}: send {index} is stuck"))??;
            }
            anyhow::Ok(sender.finalize()?)
        });
    try_join_all(sends).await?;
    Ok(())
}

/// What the frontend must see for `case`.
async fn read_case(anchor: &mut StreamAnchor<Bytes>, case: &str) -> Result<()> {
    let sizes = sizes(case);
    match case {
        "attach-offers-later-key" | "ticket-with-only-a-later-key" => return Ok(()),
        "cancel" => {
            item(anchor, 0, sizes[0]).await?;
            anchor.controller().cancel();
            return Ok(());
        }
        "dropped" => {
            item(anchor, 0, sizes[0]).await?;
            let end = next(anchor).await?;
            ensure!(
                matches!(end, Some(Err(StreamError::SenderDropped))),
                "expected SenderDropped, got {end:?}"
            );
            return Ok(());
        }
        "attach-then-detach" => {
            item(anchor, 0, sizes[0]).await?;
            let end = next(anchor).await?;
            ensure!(
                matches!(end, Some(Ok(StreamFrame::Detached))),
                "expected Detached, got {end:?}"
            );
            return Ok(());
        }
        _ => {}
    }
    for (index, size) in sizes.into_iter().enumerate() {
        if case == "soft-error" && index == 1 {
            let error = next(anchor).await?;
            ensure!(
                matches!(&error, Some(Err(StreamError::SenderError(text))) if text == "soft"),
                "expected the soft error, got {error:?}"
            );
        }
        if case == "stop" && index == 1 {
            anchor.controller().request_stop();
        }
        item(anchor, index, size).await?;
    }
    finalized(anchor).await
}

async fn finalized(anchor: &mut StreamAnchor<Bytes>) -> Result<()> {
    let end = next(anchor).await.context("the end")?;
    ensure!(
        matches!(end, Some(Ok(StreamFrame::Finalized))),
        "expected Finalized, got {end:?}"
    );
    Ok(())
}

type Next = Option<Result<StreamFrame<Bytes>, StreamError>>;

async fn next(anchor: &mut StreamAnchor<Bytes>) -> Result<Next> {
    tokio::time::timeout(WAIT, anchor.next())
        .await
        .context("no frame in time")
}

async fn item(anchor: &mut StreamAnchor<Bytes>, index: usize, size: usize) -> Result<()> {
    let frame = next(anchor).await;
    match frame.with_context(|| format!("item {index}"))? {
        Some(Ok(StreamFrame::Item(bytes))) => ensure!(
            bytes == payload(index, size),
            "item {index}: {} bytes, or wrong contents; expected {size} bytes",
            bytes.len()
        ),
        Some(Ok(_)) => bail!("item {index}: a frame that is not an item"),
        Some(Err(error)) => bail!("item {index}: {error}"),
        None => bail!("item {index}: the stream ended"),
    }
    Ok(())
}

fn payload(index: usize, size: usize) -> Bytes {
    Bytes::from(vec![index as u8; size])
}

/// Register the frontend and wait for its handler list, as Dynamo's worker does
/// before its first response. This is the `_hello` round trip.
async fn hello(node: &Velo, message: &Value) -> Result<()> {
    let peer = serde_json::from_value(message["peer"].clone())?;
    let address: Vec<u8> = serde_json::from_value(message["address"].clone())?;
    node.register_peer(PeerInfo::new(peer, WorkerAddress::from_encoded(address)))?;
    tokio::time::timeout(WAIT, node.wait_for_handler(peer, "_stream_stop"))
        .await
        .context("no hello in time")?
}

async fn worker_case(node: &Velo, case: &str, message: &Value) -> Result<()> {
    let anchor: StreamAnchorHandle = serde_json::from_value(message["anchor"].clone())?;
    match case {
        "attach-offers-later-key" => return attach_with_a_later_offer(node, anchor).await,
        "ticket-with-only-a-later-key" => {
            let refusal = open(node, anchor, &message["ticket"]).await;
            let error = refusal.err().context("opened a stream it cannot speak")?;
            let text = format!("{error:#}");
            ensure!(
                text.contains(LATER_KEY),
                "refused for another reason: {text}"
            );
            return Ok(());
        }
        _ => {}
    }
    let sender = open(node, anchor, &message["ticket"]).await?;
    for (index, size) in sizes(case).into_iter().enumerate() {
        if index == 1 {
            match case {
                // The frontend counts its first window as live, because item 0
                // came in it. One interval more than that, or the case passes
                // with no heartbeats at all.
                "idle" => {
                    tokio::time::sleep(HEARTBEAT * (MISSED_HEARTBEATS + 2)).await;
                }
                "soft-error" => sender.send_err("soft").await?,
                "dropped" => return Ok(()),
                "attach-then-detach" => return sender.detach().map(drop).map_err(Into::into),
                "stop" => signal(sender.stop_token(), "stop").await?,
                "cancel" => return signal(sender.cancellation_token(), "cancel").await,
                _ => {}
            }
        }
        let sent = sender.send_bytes(payload(index, size));
        tokio::time::timeout(WAIT, sent)
            .await
            .with_context(|| format!("send {index} is stuck"))??;
    }
    if case == "stop" {
        ensure!(
            !sender.cancellation_token().is_cancelled(),
            "a stop arrived as a cancel"
        );
    }
    sender.finalize()?;
    Ok(())
}

async fn signal(token: tokio_util::sync::CancellationToken, name: &str) -> Result<()> {
    tokio::time::timeout(WAIT, token.cancelled())
        .await
        .with_context(|| format!("no {name} in time"))
}

/// Open by `ticket`, or by an attach round trip when there is none.
async fn open(
    node: &Velo,
    anchor: StreamAnchorHandle,
    ticket: &Value,
) -> Result<StreamSender<Bytes>> {
    let opened = async {
        match ticket {
            Value::Null => anyhow::Ok(node.attach_anchor::<Bytes>(anchor).await?),
            ticket => {
                let ticket = serde_json::from_value(ticket.clone())?;
                Ok(node.open_anchor_stream::<Bytes>(anchor, ticket).await?)
            }
        }
    };
    tokio::time::timeout(WAIT, opened)
        .await
        .context("no answer to the open")?
}

/// The attach a later release would send: it lists a newer key first. The
/// anchor must pick the key it knows.
async fn attach_with_a_later_offer(node: &Velo, anchor: StreamAnchorHandle) -> Result<()> {
    let own = node.instance_id().worker_id().as_u64();
    let request = json!({
        "handle": anchor,
        "session_id": 1,
        "stream_cancel_handle": {"hi": own, "lo": 1},
        "supported_transport_keys": [LATER_KEY, MESSENGER_MUX_KEY],
        "stream_frame": [1, 2],
    });
    let sent = node
        .messenger()
        .typed_unary_streaming::<Value>("_anchor_attach")
        .payload(&request)?
        .worker(anchor.unpack().0)
        .send();
    let answer = tokio::time::timeout(WAIT, sent)
        .await
        .context("no answer to the attach")??;
    ensure!(
        answer["Ok"]["streaming_transport_key"] == MESSENGER_MUX_KEY,
        "answered {answer}"
    );
    Ok(())
}

/// Sum of the series of the counter or gauge `name` whose labels `keep`
/// accepts, each as a name and a value.
pub fn total(registry: &Registry, name: &str, keep: impl Fn(&str, &str) -> bool) -> f64 {
    let families = registry.gather();
    let series = families
        .iter()
        .filter(|family| family.name() == name)
        .flat_map(|family| family.get_metric());
    series
        .filter(|metric| {
            let mut labels = metric.get_label().iter();
            labels.all(|label| keep(label.name(), label.value()))
        })
        .map(|metric| metric.get_counter().value() + metric.get_gauge().value())
        .sum()
}

/// `lane` carried every frame, in both directions.
///
/// A UCX run that fell back to TCP would pass every case and prove nothing.
fn check_path(registry: &Registry, lane: Lane) -> Result<()> {
    for direction in ["outbound", "inbound"] {
        // Frames still arrive between the two sums, so do not compare them.
        let frames = |own: bool| {
            total(
                registry,
                "velo_transport_frames_total",
                |label, value| match label {
                    "transport" => (value == lane.transport()) == own,
                    "direction" => value == direction,
                    _ => true,
                },
            )
        };
        let (own, other) = (frames(true), frames(false));
        ensure!(
            own > 0.0 && other == 0.0,
            "{} carried {own} {direction} frames, and other transports {other}",
            lane.name()
        );
    }
    Ok(())
}

/// The large items were staged, so the pull path ran.
fn check_staged(registry: &Registry) -> Result<()> {
    let name = "velo_streaming_mux_rendezvous_singletons_total";
    ensure!(
        total(registry, name, |_, _| true) > 0.0,
        "no item was staged"
    );
    Ok(())
}
