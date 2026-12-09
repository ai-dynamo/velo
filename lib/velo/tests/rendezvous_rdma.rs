// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! The rendezvous RDMA path, end to end over `UCX_TLS=tcp`.
//!
//! Same code path as an RDMA lane with no hardware requirement, so this runs on
//! stock CI runners. It cannot see everything a real RDMA lane can, but it can
//! see every decision the rendezvous path makes: which path an acquire takes,
//! what happens when a descriptor is malformed, what happens when the GET
//! fails, and what the owner does about a consumer that never comes back.
//!
//! # Assertions are on the path metric, not on timing
//!
//! "The data arrived" is true on both paths and therefore proves nothing about
//! which one ran. Every test here asserts on
//! `velo_rendezvous_rdma_path_total{path,reason}`, which is the series the
//! implementation emits at each decision point — so a test that says "this took
//! the RDMA path" fails if the fallback silently took over, which is exactly
//! the regression a correctness-only assertion would miss.
//!
//! Waits are on counters and handler availability, never on sleeps. Where a
//! condition can only become true in the background — the reaper — the wait is
//! a bounded poll that reports what it actually saw when it gives up, so a
//! regression reads as a failed assertion rather than as a timeout to debug.
//!
//! # What is covered elsewhere, and why
//!
//! * **The `VELO_RDMA_RENDEZVOUS_DISABLE` kill switch.** The environment is
//!   process-global and `cargo test` runs these in parallel, so a test that set
//!   the variable would switch the path off for every other test building a
//!   `Velo` at that moment — it would fail its neighbours, not itself. The rule
//!   it applies is unit-tested exhaustively in `lib.rs`
//!   (`the_kill_switches_read_only_affirmatives`), the field it writes is
//!   exercised here through [`RdmaRendezvousConfig::enabled`], and the two
//!   together are the same statement without the harness hazard.
//! * **Descriptor framing.** `rendezvous::descriptor`'s own tests walk every
//!   truncation, trailing byte and lying length. Here the question is only what
//!   velo *does* when a descriptor will not decode.
//! * **Wire skew.** `rendezvous::protocol`'s tests round-trip against the
//!   pre-phase struct shapes in both directions. The end-to-end half — an
//!   acquire with no `rdma` key at all — is
//!   `an_acquire_without_the_offer_field_is_answered_chunked` below.
//! * **An anchor over a released region.** `rdma::tests` drives the copy gate
//!   and the refusal directly. There is deliberately no *normal* path that
//!   leaves an anchor alive over a released region any more — shutdown drops
//!   pinned slots before the sweep — so reaching that state end to end would
//!   mean staging something the runtime is designed to prevent.

#![cfg(all(target_os = "linux", feature = "ucx", feature = "test-helpers"))]

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use prometheus::Registry;
use velo::observability::VeloMetrics;
use velo::rendezvous::rdma::{
    Deregistered, RdmaConfig, RdmaError, RdmaPoolConfig, RdmaRendezvousConfig,
};
use velo::rendezvous::{RdmaGetGate, RdmaTestHook};
use velo::test_helpers::AcquireResponse;
use velo::transports::ucx::UcxTransportBuilder;
use velo::*;

/// Generous ceiling for anything that should resolve promptly.
const T: Duration = Duration::from_secs(20);

// ---------------------------------------------------------------------------
// Harness
// ---------------------------------------------------------------------------

/// One velo instance with a UCX transport and its own metrics registry.
struct Node {
    velo: Velo,
    registry: Registry,
}

/// A UCX transport over the tcp lane that can GET.
///
/// Velo leaves UCX's software RMA off, so over tcp a GET is refused (see
/// `a_tcp_only_lane_moves_the_payload_chunked`). These tests are about the RDMA
/// path, and CI has no RDMA hardware, so they turn it back on. The known risk:
/// in UCX 1.22 an owner serving a software GET aborts when its puller goes away
/// during the reply, so a test here that shuts a puller down mid-GET can abort
/// the binary under load.
fn ucx_with_software_get() -> UcxTransportBuilder {
    UcxTransportBuilder::new()
        .tls("tcp")
        .allow_software_rma(true)
}

impl Node {
    async fn start(config: Option<RdmaConfig>) -> Self {
        let transport = Arc::new(
            ucx_with_software_get()
                .build()
                .expect("build ucx transport"),
        );
        let registry = Registry::new();
        let metrics = Arc::new(VeloMetrics::register(&registry).expect("register metrics"));
        let mut builder = Velo::builder()
            .metrics(metrics)
            .add_ucx_transport(transport);
        if let Some(config) = config {
            builder = builder.rdma_config(config);
        }
        let velo = builder.build().await.expect("build velo");
        Self { velo, registry }
    }

    /// A node on UCX's defaults for RMA: over a tcp-only lane a GET is
    /// refused, never emulated in software.
    async fn start_tcp_only() -> Self {
        let transport = Arc::new(
            UcxTransportBuilder::new()
                .tls("tcp")
                .build()
                .expect("build ucx transport"),
        );
        let registry = Registry::new();
        let metrics = Arc::new(VeloMetrics::register(&registry).expect("register metrics"));
        let velo = Velo::builder()
            .metrics(metrics)
            .add_ucx_transport(transport)
            .build()
            .await
            .expect("build velo");
        Self { velo, registry }
    }

    /// A node whose UCX transport was added with `add_transport` rather than
    /// `add_ucx_transport`.
    ///
    /// The documented messaging-only configuration, and the faithful stand-in
    /// for a consumer that predates the RDMA path: the transports match, the
    /// control plane works, and there is no registry, so no offer is ever made.
    async fn start_without_rdma() -> Self {
        let transport = Arc::new(
            UcxTransportBuilder::new()
                .tls("tcp")
                .build()
                .expect("build ucx transport"),
        );
        let registry = Registry::new();
        let metrics = Arc::new(VeloMetrics::register(&registry).expect("register metrics"));
        let velo = Velo::builder()
            .metrics(metrics)
            .add_transport(transport)
            .build()
            .await
            .expect("build velo");
        Self { velo, registry }
    }

    /// A node with a TCP transport registered *first* and UCX beside it.
    ///
    /// Transport priority follows registration order, so TCP becomes the
    /// primary and UCX an alternative — which is the deployment the eligibility
    /// rule was written for, and the only way to reach the
    /// `alternative_transport_keys` branch of it.
    async fn start_split() -> Self {
        Self::start_split_with(None).await
    }

    async fn start_split_with(rdma_config: Option<RdmaConfig>) -> Self {
        let tcp = Arc::new(
            velo::transports::tcp::TcpTransportBuilder::new()
                .from_listener(std::net::TcpListener::bind("127.0.0.1:0").expect("bind"))
                .expect("listener")
                .build()
                .expect("build tcp transport"),
        );
        let ucx = Arc::new(
            ucx_with_software_get()
                .build()
                .expect("build ucx transport"),
        );
        let registry = Registry::new();
        let metrics = Arc::new(VeloMetrics::register(&registry).expect("register metrics"));
        let mut builder = Velo::builder()
            .metrics(metrics)
            .add_transport(tcp)
            .add_ucx_transport(ucx);
        if let Some(config) = rdma_config {
            builder = builder.rdma_config(config);
        }
        let velo = builder.build().await.expect("build velo");
        Self { velo, registry }
    }

    /// Sum of `velo_rendezvous_rdma_path_total` for one reason label.
    fn path_count(&self, reason: &str) -> u64 {
        counter_with_label(
            &self.registry,
            "velo_rendezvous_rdma_path_total",
            "reason",
            reason,
        )
    }

    /// Value of a bare counter.
    fn counter(&self, name: &str) -> u64 {
        self.registry
            .gather()
            .iter()
            .filter(|family| family.name() == name)
            .flat_map(|family| family.get_metric())
            .map(|m| m.get_counter().value() as u64)
            .sum()
    }

    /// Value of a bare gauge.
    fn gauge(&self, name: &str) -> u64 {
        self.registry
            .gather()
            .iter()
            .filter(|family| family.name() == name)
            .flat_map(|family| family.get_metric())
            .map(|m| m.get_gauge().value() as u64)
            .sum()
    }

    /// Number of observations in a histogram.
    fn histogram_count(&self, name: &str) -> u64 {
        self.registry
            .gather()
            .iter()
            .filter(|family| family.name() == name)
            .flat_map(|family| family.get_metric())
            .map(|m| m.get_histogram().get_sample_count())
            .sum()
    }
}

fn counter_with_label(registry: &Registry, name: &str, label: &str, value: &str) -> u64 {
    registry
        .gather()
        .iter()
        .filter(|family| family.name() == name)
        .flat_map(|family| family.get_metric())
        .filter(|metric| {
            metric
                .get_label()
                .iter()
                .any(|pair| pair.name() == label && pair.value() == value)
        })
        .map(|metric| metric.get_counter().value() as u64)
        .sum()
}

/// Two connected instances, both with the RDMA path available.
struct Pair {
    owner: Node,
    consumer: Node,
}

impl Pair {
    async fn new() -> Self {
        Self::with_configs(None, None).await
    }

    async fn with_configs(owner: Option<RdmaConfig>, consumer: Option<RdmaConfig>) -> Self {
        let owner = Node::start(owner).await;
        let consumer = Node::start(consumer).await;
        connect(&owner, &consumer).await;
        Self { owner, consumer }
    }

    /// Both nodes on UCX's defaults for RMA, so no GET can run over the tcp
    /// lane.
    async fn tcp_only() -> Self {
        let owner = Node::start_tcp_only().await;
        let consumer = Node::start_tcp_only().await;
        connect(&owner, &consumer).await;
        Self { owner, consumer }
    }

    /// A capable owner and a consumer with no registry at all.
    async fn with_incapable_consumer() -> Self {
        let owner = Node::start(None).await;
        let consumer = Node::start_without_rdma().await;
        connect(&owner, &consumer).await;
        Self { owner, consumer }
    }

    /// Both nodes with a TCP control plane and UCX registered beside it.
    async fn with_split_transports() -> Self {
        let owner = Node::start_split().await;
        let consumer = Node::start_split().await;
        connect(&owner, &consumer).await;
        Self { owner, consumer }
    }
}

/// Poll `condition` until it holds, or panic with what was actually observed.
///
/// Not a sleep-sync: it cannot pass early by luck, and on failure it reports
/// the state rather than only that time ran out — the difference between a
/// failed assertion and a debugging session.
async fn wait_until<C, F, D>(what: &str, mut condition: C, mut describe: D)
where
    C: FnMut() -> F,
    F: std::future::Future<Output = bool>,
    D: FnMut() -> String,
{
    let deadline = std::time::Instant::now() + T;
    while std::time::Instant::now() < deadline {
        if condition().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("{what} never became true; observed: {}", describe());
}

/// Arm a fault hook on `velo`'s rendezvous manager. The hook is test-only.
fn arm_rdma_hook(velo: &Velo, hook: RdmaTestHook) {
    velo.arm_rdma_hook(hook);
}

/// Whether the owner has freed a slot. Local, so it reflects the owner's own
/// state rather than a round trip that might race with it.
async fn slot_is_gone(node: &Node, handle: DataHandle) -> bool {
    node.velo.metadata(handle).await.is_err()
}

/// Register each side with the other and wait until the control plane is
/// usable. Deterministic: `wait_for_handler` resolves on the handler list
/// actually arriving, so there is nothing to sleep for.
async fn connect(owner: &Node, consumer: &Node) {
    consumer
        .velo
        .register_peer(owner.velo.peer_info())
        .expect("consumer registers owner");
    owner
        .velo
        .register_peer(consumer.velo.peer_info())
        .expect("owner registers consumer");

    tokio::time::timeout(
        T,
        consumer
            .velo
            .wait_for_handler(owner.velo.instance_id(), "_rv_acquire"),
    )
    .await
    .expect("owner handler list did not arrive")
    .expect("wait_for_handler");
    tokio::time::timeout(
        T,
        owner
            .velo
            .wait_for_handler(consumer.velo.instance_id(), "_rv_acquire"),
    )
    .await
    .expect("consumer handler list did not arrive")
    .expect("wait_for_handler");
    // The keepalive rides the same list; waiting for it explicitly keeps the
    // renewal test from racing the handler-list broadcast.
    tokio::time::timeout(
        T,
        consumer
            .velo
            .wait_for_handler(owner.velo.instance_id(), "_rv_lease_renew"),
    )
    .await
    .expect("owner keepalive handler did not arrive")
    .expect("wait_for_handler");
}

/// A payload whose every byte depends on its offset, so a transfer that lands
/// shifted, short, or duplicated fails rather than passing on a lucky pattern.
///
/// Two coprime periods (251 and 257), neither of them a factor of the 512 KiB
/// chunk size. An arithmetic pattern like `i * 31 + i / 256` looks
/// position-dependent but repeats every 512 KiB *exactly*, so a block landing
/// one chunk out is byte-identical and the check passes on a coincidence rather
/// than on the transfer being right.
fn pattern(len: usize) -> Vec<u8> {
    (0..len)
        .map(|i| ((i % 251) ^ ((i / 251) % 257)) as u8)
        .collect()
}

fn assert_pattern(data: &[u8], expected_len: usize) {
    assert_eq!(data.len(), expected_len, "wrong length");
    let expected = pattern(expected_len);
    assert!(
        data == expected,
        "payload mismatch: first differing byte at {:?}",
        data.iter().zip(expected.iter()).position(|(a, b)| a != b)
    );
}

async fn shutdown(pair: Pair) {
    pair.consumer
        .velo
        .shutdown(ShutdownPolicy::Timeout(T))
        .await;
    pair.owner.velo.shutdown(ShutdownPolicy::Timeout(T)).await;
}

// ---------------------------------------------------------------------------
// 1. The fast path, at several sizes
// ---------------------------------------------------------------------------

/// A pinned owner and an offering consumer take the RDMA path, and the bytes
/// arrive intact at the threshold, well past it, and at a size that is not a
/// multiple of the 4 KiB suballocation granule or of the chunk size.
#[tokio::test(flavor = "multi_thread")]
async fn pinned_owner_and_offering_consumer_take_the_rdma_path() {
    let pair = Pair::new().await;

    for len in [64 * 1024, 1024 * 1024, 300 * 1024 + 7] {
        let before_owner = pair.owner.path_count("ok");
        let before_consumer = pair.consumer.path_count("ok");

        let payload = pattern(len);
        let handle = pair.owner.velo.register_data_pinned(&payload).await;
        assert!(
            pair.consumer
                .velo
                .metadata(handle)
                .await
                .expect("metadata")
                .pinned,
            "the owner staged {len} B in plain memory"
        );

        let (data, lease) = pair.consumer.velo.get(handle).await.expect("get");
        assert_pattern(&data, len);
        pair.consumer
            .velo
            .release(handle, lease)
            .await
            .expect("release");

        assert_eq!(
            pair.owner.path_count("ok"),
            before_owner + 1,
            "the owner did not answer {len} B with a descriptor"
        );
        assert_eq!(
            pair.consumer.path_count("ok"),
            before_consumer + 1,
            "the consumer did not complete an RDMA GET for {len} B"
        );
    }

    assert!(
        pair.consumer
            .histogram_count("velo_rendezvous_rdma_get_duration_seconds")
            >= 3,
        "the GET duration histogram was not observed"
    );
    shutdown(pair).await;
}

/// A transfer over a tcp-only lane completes over the chunked path, with no
/// help from the caller.
///
/// Over tcp UCX has no GET in hardware. It can only emulate one in software,
/// and UCX 1.22 can abort the owner's process in that code when the puller
/// goes away, so velo does not use it. The first GET to the owner is refused,
/// and the consumer falls back to the chunked path by itself. The consumer
/// then remembers the refusal for that owner and stops offering RDMA to it, so
/// a later transfer costs only the chunked path: no descriptor, no refused
/// GET, no fallback.
#[tokio::test(flavor = "multi_thread")]
async fn a_tcp_only_lane_moves_the_payload_chunked() {
    let pair = Pair::tcp_only().await;
    let len = 1024 * 1024 + 7;

    let first = pair.owner.velo.register_data_pinned(&pattern(len)).await;
    let (data, lease) = pair.consumer.velo.get(first).await.expect("first get");
    assert_pattern(&data, len);
    pair.consumer
        .velo
        .release(first, lease)
        .await
        .expect("release");
    assert_eq!(
        pair.consumer.path_count("ok"),
        0,
        "a GET ran over the tcp lane"
    );
    assert_eq!(
        pair.consumer.path_count("get_failed"),
        1,
        "the refused GET did not fall back to the chunked path by itself"
    );

    let second = pair.owner.velo.register_data_pinned(&pattern(len)).await;
    let (data, lease) = pair.consumer.velo.get(second).await.expect("second get");
    assert_pattern(&data, len);
    pair.consumer
        .velo
        .release(second, lease)
        .await
        .expect("release");
    assert_eq!(
        pair.consumer.path_count("no_native_get"),
        1,
        "the consumer offered RDMA again to an owner it cannot GET from"
    );
    assert_eq!(pair.consumer.path_count("get_failed"), 1);
    assert_eq!(pair.consumer.path_count("ok"), 0);
    assert_eq!(
        pair.owner.path_count("ok"),
        1,
        "the owner answered the second acquire with a descriptor"
    );
    shutdown(pair).await;
}

/// Outbound frames this node's transports sent, and their bytes.
fn outbound_frames(node: &Node) -> (u64, u64) {
    let sum = |name: &str| -> u64 {
        node.registry
            .gather()
            .iter()
            .filter(|family| family.name() == name)
            .flat_map(|family| family.get_metric())
            .filter(|metric| {
                metric
                    .get_label()
                    .iter()
                    .any(|pair| pair.name() == "direction" && pair.value() == "outbound")
            })
            .map(|metric| metric.get_counter().value() as u64)
            .sum()
    };
    (
        sum("velo_transport_frames_total"),
        sum("velo_transport_frame_bytes_total"),
    )
}

/// What one transfer costs in velo frames, on the RDMA path over tcp (software
/// GET on) and on the chunked path a tcp-only lane takes now.
///
/// Counts, not timing. Each pair first moves one payload so the endpoints and
/// the consumer's refusal record are in place; the second transfer is the one
/// counted. The UCX messages of a software GET are not velo frames, so they
/// are not in these counts; the book's limitations derive them.
#[tokio::test(flavor = "multi_thread")]
async fn the_cost_of_a_transfer_over_a_tcp_only_lane() {
    let len = 1024 * 1024 + 7;

    async fn counted(pair: &Pair, len: usize) -> ((u64, u64), (u64, u64)) {
        let warm = pair.owner.velo.register_data_pinned(&pattern(len)).await;
        let (_, lease) = pair.consumer.velo.get(warm).await.expect("warm-up get");
        pair.consumer
            .velo
            .release(warm, lease)
            .await
            .expect("release");

        let handle = pair.owner.velo.register_data_pinned(&pattern(len)).await;
        let (c0, o0) = (
            outbound_frames(&pair.consumer),
            outbound_frames(&pair.owner),
        );
        let (data, lease) = pair.consumer.velo.get(handle).await.expect("get");
        assert_pattern(&data, len);
        let (c1, o1) = (
            outbound_frames(&pair.consumer),
            outbound_frames(&pair.owner),
        );
        pair.consumer
            .velo
            .release(handle, lease)
            .await
            .expect("release");
        ((c1.0 - c0.0, c1.1 - c0.1), (o1.0 - o0.0, o1.1 - o0.1))
    }

    let rdma = Pair::new().await;
    let (rdma_consumer, rdma_owner) = counted(&rdma, len).await;
    assert_eq!(rdma.consumer.path_count("ok"), 2, "the GET did not run");
    shutdown(rdma).await;

    let chunked = Pair::tcp_only().await;
    let (chunked_consumer, chunked_owner) = counted(&chunked, len).await;
    assert_eq!(chunked.consumer.path_count("no_native_get"), 1);
    shutdown(chunked).await;

    println!(
        "software GET: consumer sent {} frames ({} B), owner sent {} frames ({} B)",
        rdma_consumer.0, rdma_consumer.1, rdma_owner.0, rdma_owner.1
    );
    println!(
        "chunked:      consumer sent {} frames ({} B), owner sent {} frames ({} B)",
        chunked_consumer.0, chunked_consumer.1, chunked_owner.0, chunked_owner.1
    );
    // The acquire and its answer; the payload rides the GET.
    assert_eq!((rdma_consumer.0, rdma_owner.0), (1, 1));
    // The acquire and its answer, then one pull and its 512 KiB answer per
    // chunk: three chunks for 1 MiB + 7 B.
    let chunks = len.div_ceil(512 * 1024) as u64;
    assert_eq!(chunks, 3);
    assert_eq!(
        (chunked_consumer.0, chunked_owner.0),
        (1 + chunks, 1 + chunks)
    );
    assert!(
        chunked_owner.1 >= len as u64,
        "the payload rides the owner's frames"
    );
    assert!(rdma_owner.1 < 1024, "the payload rode a velo frame");
}

// ---------------------------------------------------------------------------
// 2. External regions: the raw-pointer chunked path, and the refusal
// ---------------------------------------------------------------------------

/// An anchor inside caller-registered memory serves the chunked path.
///
/// This is the read path with no `&[u8]` anywhere in it: the registration
/// contract forbids any Rust reference into a registered range, so `get_chunk`
/// copies out through a raw pointer. The range deliberately starts at an offset
/// that is neither granule- nor chunk-aligned and spans several chunks, because
/// the offset arithmetic in that copy is where an off-by-one would live.
#[tokio::test(flavor = "multi_thread")]
async fn an_external_region_anchor_serves_the_chunked_path() {
    let pair = Pair::with_incapable_consumer().await;

    const REGION: usize = 2 * 1024 * 1024;
    const START: u64 = 1_237; // not a multiple of 4096, of 512 KiB, or even of 2
    const LEN: u64 = 1_300 * 1024 + 11;

    let backing = pattern(REGION);
    let guard = pair
        .owner
        .velo
        .register_owned(backing.clone().into_boxed_slice())
        .await
        .map_err(|e| e.cause)
        .expect("register the caller's memory");

    let handle = pair
        .owner
        .velo
        .register_data_in_region(&guard, START..START + LEN)
        .expect("stage an anchor inside the region");

    let meta = pair.consumer.velo.metadata(handle).await.expect("metadata");
    assert!(meta.pinned, "an external anchor is a pinned slot");
    assert_eq!(meta.total_len, LEN);

    let (data, lease) = pair.consumer.velo.get(handle).await.expect("get");
    assert_eq!(data.len(), LEN as usize);
    assert_eq!(
        &data[..],
        &backing[START as usize..(START + LEN) as usize],
        "the raw-pointer chunked read returned the wrong bytes"
    );
    assert_eq!(
        pair.owner.path_count("no_offer"),
        1,
        "a consumer with no registry must not have been offered the RDMA path"
    );
    assert_eq!(pair.owner.path_count("ok"), 0);

    pair.consumer
        .velo
        .release(handle, lease)
        .await
        .expect("release");
    wait_until(
        "the released anchor frees its slot",
        || slot_is_gone(&pair.owner, handle),
        || "the slot is still staged".to_string(),
    )
    .await;
    // With the anchor gone, nothing holds the region's in-flight count up, so
    // the drain finishes rather than timing out.
    assert_eq!(
        guard
            .unregister(T)
            .await
            .expect("unregister after the anchor was released"),
        Deregistered::Drained,
        "the anchor's in-flight guard outlived the slot that held it"
    );

    shutdown(pair).await;
}

/// Give `handle` back as its owner, on a plain thread with no tokio runtime,
/// the way an owner's `Drop` would.
fn unregister_outside_any_runtime(velo: &Velo, handle: DataHandle) -> bool {
    let velo = velo.clone();
    std::thread::spawn(move || {
        assert!(tokio::runtime::Handle::try_current().is_err());
        velo.unregister_data(handle)
    })
    .join()
    .expect("the owner's thread")
}

/// An anchor staged in a caller's region holds the region's in-flight count
/// until its slot is freed. The owner's `unregister_data` frees it, so the
/// region's drain finishes at once instead of running out its timeout.
#[tokio::test(flavor = "multi_thread")]
async fn the_owner_call_lets_a_region_unregister_without_waiting() {
    let node = Node::start(None).await;
    let guard = node
        .velo
        .register_owned(pattern(512 * 1024).into_boxed_slice())
        .await
        .map_err(|e| e.cause)
        .expect("register the caller's memory");
    let handle = node
        .velo
        .register_data_in_region(&guard, 0..512 * 1024)
        .expect("stage an anchor inside the region");

    assert!(unregister_outside_any_runtime(&node.velo, handle));

    assert!(
        slot_is_gone(&node, handle).await,
        "no reader, so freed at once"
    );
    assert_eq!(
        guard.unregister(T).await.expect("unregister"),
        Deregistered::Drained,
        "the owner's call left the anchor's in-flight guard on the region"
    );
    node.velo
        .shutdown(ShutdownPolicy::Timeout(Duration::from_secs(10)))
        .await;
}

/// With a reader attached, the owner's call keeps the slot, and the reader's
/// detach frees it and its hold on the region.
#[tokio::test(flavor = "multi_thread")]
async fn a_region_anchor_given_back_while_read_is_freed_by_the_last_reader() {
    let pair = Pair::with_incapable_consumer().await;
    let guard = pair
        .owner
        .velo
        .register_owned(pattern(512 * 1024).into_boxed_slice())
        .await
        .map_err(|e| e.cause)
        .expect("register the caller's memory");
    let handle = pair
        .owner
        .velo
        .register_data_in_region(&guard, 0..512 * 1024)
        .expect("stage an anchor inside the region");
    let (_, lease) = pair.consumer.velo.get(handle).await.expect("get");

    assert!(unregister_outside_any_runtime(&pair.owner.velo, handle));
    assert!(
        !slot_is_gone(&pair.owner, handle).await,
        "the reader's lease keeps the slot"
    );

    pair.consumer
        .velo
        .detach(handle, lease)
        .await
        .expect("detach");
    wait_until(
        "the last reader's detach frees the slot",
        || slot_is_gone(&pair.owner, handle),
        || "the slot is still staged".to_string(),
    )
    .await;
    assert_eq!(
        guard.unregister(T).await.expect("unregister"),
        Deregistered::Drained,
        "the freed anchor's in-flight guard outlived its slot"
    );

    shutdown(pair).await;
}

/// `register_data_in_region` refuses a range it cannot honour, and refuses it
/// *before* taking an in-flight guard nothing would ever release.
#[tokio::test(flavor = "multi_thread")]
async fn register_data_in_region_checks_its_range() {
    let node = Node::start(None).await;
    let guard = node
        .velo
        .register_owned(vec![7u8; 64 * 1024].into_boxed_slice())
        .await
        .map_err(|e| e.cause)
        .expect("register");

    for range in [
        0..0,                 // empty at the start
        1024..1024,           // empty, elsewhere
        64 * 1024..65 * 1024, // wholly past the end
        60 * 1024..70 * 1024, // straddling the end
        0..u64::MAX,          // absurd
        // Inverted, built rather than written so clippy does not object to a
        // literal empty range. Refused by the same subtraction check that
        // catches the empty ones, not by a panic.
        std::ops::Range {
            start: 4096,
            end: 1024,
        },
    ] {
        assert_eq!(
            node.velo
                .register_data_in_region(&guard, range.clone())
                .err(),
            Some(RdmaError::OutOfRange),
            "range {range:?} should have been refused"
        );
    }

    // Nothing was staged, so nothing holds the region open.
    assert_eq!(
        guard.unregister(T).await.expect("unregister"),
        Deregistered::Drained,
        "a refused staging must not have taken an in-flight guard"
    );
    node.velo.shutdown(ShutdownPolicy::Timeout(T)).await;
}

/// The RDMA path is taken when UCX is registered but **not** primary.
///
/// The eligibility rule accepts a peer reachable over UCX whether or not UCX is
/// the transport the messenger chose — a control plane on TCP with UCX beside
/// it is the expected deployment, and it is the two-process example's shape.
/// Every other test here builds UCX-only nodes, which means the
/// `alternative_transport_keys` half of that rule was never executed.
///
/// The primary is asserted, not assumed. Transport priority follows
/// registration order today; if that changes, this test would quietly migrate
/// back onto the primary branch and cover nothing new, so it fails loudly
/// instead.
#[tokio::test(flavor = "multi_thread")]
async fn the_rdma_path_is_taken_when_ucx_is_registered_but_not_primary() {
    let pair = Pair::with_split_transports().await;

    let primary = pair
        .consumer
        .velo
        .primary_transport_key(pair.owner.velo.instance_id())
        .expect("the owner is registered");
    assert_ne!(
        primary, "ucx",
        "this test only covers the alternative-transport branch while UCX is not primary; \
         transport priority changed underneath it"
    );

    let payload = pattern(512 * 1024);
    let handle = pair.owner.velo.register_data_pinned(&payload).await;

    let (data, lease) = pair.consumer.velo.get(handle).await.expect("get");
    assert_pattern(&data, payload.len());
    pair.consumer.velo.release(handle, lease).await.unwrap();

    assert_eq!(
        pair.consumer.path_count("ok"),
        1,
        "the consumer did not offer, or did not complete, an RDMA transfer over a \
         non-primary UCX endpoint"
    );
    assert_eq!(pair.owner.path_count("ok"), 1);
    shutdown(pair).await;
}

// ---------------------------------------------------------------------------
// 3. Every reason the owner declines
// ---------------------------------------------------------------------------

/// A heap-staged slot is served chunked however capable the consumer is, and
/// the owner says why.
#[tokio::test(flavor = "multi_thread")]
async fn a_heap_staged_slot_is_answered_chunked() {
    let pair = Pair::new().await;

    let payload = pattern(1024 * 1024);
    let handle = pair.owner.velo.register_data(Bytes::from(payload.clone()));
    assert!(!pair.consumer.velo.metadata(handle).await.unwrap().pinned);

    let (data, lease) = pair.consumer.velo.get(handle).await.expect("get");
    assert_pattern(&data, payload.len());
    pair.consumer.velo.release(handle, lease).await.unwrap();

    assert_eq!(pair.owner.path_count("not_pinned"), 1);
    assert_eq!(pair.owner.path_count("ok"), 0);
    assert_eq!(pair.consumer.path_count("ok"), 0);
    shutdown(pair).await;
}

/// A pinned slot under `rdma_min_bytes` is served chunked: at that size the
/// GET replaces a single `_rv_pull` and does not pay for itself.
#[tokio::test(flavor = "multi_thread")]
async fn a_pinned_slot_below_the_threshold_is_answered_chunked() {
    let pair = Pair::new().await;

    let payload = pattern(8 * 1024); // well under the 64 KiB default
    let handle = pair.owner.velo.register_data_pinned(&payload).await;
    assert!(
        pair.consumer.velo.metadata(handle).await.unwrap().pinned,
        "the owner should still have pinned it — the threshold is a transfer \
         decision, not a staging one"
    );

    let (data, lease) = pair.consumer.velo.get(handle).await.expect("get");
    assert_pattern(&data, payload.len());
    pair.consumer.velo.release(handle, lease).await.unwrap();

    assert_eq!(pair.owner.path_count("below_min"), 1);
    assert_eq!(pair.owner.path_count("ok"), 0);
    shutdown(pair).await;
}

/// Either side's kill switch alone takes the path out, which is what makes a
/// rollout reversible one node at a time.
#[tokio::test(flavor = "multi_thread")]
async fn either_kill_switch_alone_forces_the_chunked_path() {
    let off = || RdmaConfig {
        rendezvous: RdmaRendezvousConfig {
            enabled: false,
            ..RdmaRendezvousConfig::default()
        },
        ..RdmaConfig::default()
    };

    // Owner switched off: it has a pinned slot and a willing consumer, and
    // still answers chunked.
    let pair = Pair::with_configs(Some(off()), None).await;
    let payload = pattern(256 * 1024);
    let handle = pair.owner.velo.register_data_pinned(&payload).await;
    assert!(
        !pair.consumer.velo.metadata(handle).await.unwrap().pinned,
        "a switched-off owner should not spend pinned memory on a slot only the \
         chunked path will serve"
    );
    let (data, lease) = pair.consumer.velo.get(handle).await.expect("get");
    assert_pattern(&data, payload.len());
    pair.consumer.velo.release(handle, lease).await.unwrap();
    // Two decisions, both recorded: the staging refused to spend pinned memory
    // on a slot only the chunked path would serve, and the acquire refused to
    // answer with a descriptor. Counting them separately is the point — an
    // operator reading the series wants to see the switch acting at both, not
    // that something somewhere declined once.
    assert_eq!(
        pair.owner.path_count("kill_switch"),
        2,
        "expected the staging decision and the acquire decision"
    );
    assert_eq!(pair.owner.path_count("ok"), 0);
    assert_eq!(pair.consumer.path_count("ok"), 0);
    shutdown(pair).await;

    // Consumer switched off: the owner has a pinned slot and would serve it,
    // but the acquire carries no offer.
    let pair = Pair::with_configs(None, Some(off())).await;
    let handle = pair.owner.velo.register_data_pinned(&payload).await;
    assert!(pair.consumer.velo.metadata(handle).await.unwrap().pinned);
    let (data, lease) = pair.consumer.velo.get(handle).await.expect("get");
    assert_pattern(&data, payload.len());
    pair.consumer.velo.release(handle, lease).await.unwrap();
    assert_eq!(pair.consumer.path_count("kill_switch"), 1);
    assert_eq!(pair.owner.path_count("no_offer"), 1);
    assert_eq!(pair.owner.path_count("ok"), 0);
    shutdown(pair).await;
}

/// A pinned slot answers an acquire that has no `rdma` key at all — the shape
/// a consumer built before this phase puts on the wire.
///
/// Hand-crafted JSON rather than a struct with the field set to `None`: the
/// claim being tested is that a *missing* field defaults to "no offer", and a
/// struct that serialises `"rdma":null` would not test it.
#[tokio::test(flavor = "multi_thread")]
async fn an_acquire_without_the_offer_field_is_answered_chunked() {
    let pair = Pair::new().await;

    let payload = pattern(512 * 1024);
    let handle = pair.owner.velo.register_data_pinned(&payload).await;
    assert!(pair.consumer.velo.metadata(handle).await.unwrap().pinned);

    let raw = handle.as_u128();
    let old_wire = format!(
        r#"{{"handle":{{"hi":{},"lo":{}}}}}"#,
        (raw >> 64) as u64,
        raw as u64
    );
    assert!(!old_wire.contains("rdma"), "the point of the test");

    // The streaming builder rather than `Velo::unary`: the public convenience
    // path refuses underscore-prefixed system handlers, and this test has to
    // put bytes on the wire that no current velo client would compose.
    let bytes: Bytes = pair
        .consumer
        .velo
        .messenger()
        .unary_streaming("_rv_acquire")
        .raw_payload(Bytes::from(old_wire))
        .instance(pair.owner.velo.instance_id())
        .send()
        .await
        .expect("an old-shaped acquire must still be answered");
    let response: AcquireResponse =
        serde_json::from_slice(&bytes).expect("the response is still an AcquireResponse");

    let lease = match response {
        AcquireResponse::Ready {
            lease_id,
            total_len,
            ..
        } => {
            assert_eq!(total_len, payload.len() as u64);
            lease_id
        }
        AcquireResponse::Rdma { .. } => {
            panic!("an acquire carrying no offer must never be answered with a descriptor")
        }
    };
    assert_eq!(pair.owner.path_count("no_offer"), 1);
    assert_eq!(pair.owner.path_count("ok"), 0);

    pair.consumer.velo.detach(handle, lease).await.unwrap();
    shutdown(pair).await;
}

/// A sub-millisecond lease timeout never puts `0` on the wire.
///
/// Zero is the "no deadline" encoding, so an owner that armed a deadline and
/// then reported zero would get a consumer that starts no renewal ticker — and
/// a reaper that force-releases the lease, and frees the pool slice, while the
/// peer's NIC is still reading from it. Silent wrong data out of a config field
/// nothing validated.
///
/// Read off the wire rather than inferred, because the wire value is the whole
/// claim: the owner's deadline and the milliseconds it reports must come from
/// one number.
///
/// # Two handles, and nothing touched twice
///
/// A one-millisecond lease is reaped almost at once — the reaper's floor is ten
/// milliseconds, so it force-releases on its very next tick, and a force-release
/// is a *full* release that takes the slot's last reference with it. That is the
/// configuration behaving as asked (see `RdmaRendezvousConfig::lease_timeout` on
/// why a timeout this short is defined rather than sensible), but it means any
/// slot this test acquires against may be gone moments later.
///
/// So the ordinary transfer runs first, against its own handle, and the
/// wire-probing acquire runs second against a handle nothing reads again.
/// Sharing one handle made the follow-up racy — it flaked roughly one run in
/// fifteen — for a reason that had nothing to do with what is under test.
#[tokio::test(flavor = "multi_thread")]
async fn a_sub_millisecond_lease_timeout_is_clamped_before_it_reaches_the_wire() {
    let pair = Pair::with_configs(
        Some(RdmaConfig {
            rendezvous: RdmaRendezvousConfig {
                lease_timeout: Duration::from_micros(300),
                ..RdmaRendezvousConfig::default()
            },
            ..RdmaConfig::default()
        }),
        None,
    )
    .await;

    let payload = pattern(512 * 1024);

    // First, against its own handle: the path still works under the clamped
    // config, rather than the clamp having quietly disabled it.
    let transferred = pair.owner.velo.register_data_pinned(&payload).await;
    let (data, lease) = pair.consumer.velo.get(transferred).await.expect("get");
    assert_pattern(&data, payload.len());
    assert_eq!(pair.consumer.path_count("ok"), 1);
    let _ = pair.consumer.velo.release(transferred, lease).await;

    // Second, the wire probe, against a handle nothing reads again — the lease
    // it takes out is reaped within a tick or two.
    let handle = pair.owner.velo.register_data_pinned(&payload).await;
    let raw = handle.as_u128();
    let acquire = format!(
        r#"{{"handle":{{"hi":{},"lo":{}}},"rdma":{{"backends":["ucx"]}}}}"#,
        (raw >> 64) as u64,
        raw as u64
    );
    let bytes: Bytes = pair
        .consumer
        .velo
        .messenger()
        .unary_streaming("_rv_acquire")
        .raw_payload(Bytes::from(acquire))
        .instance(pair.owner.velo.instance_id())
        .send()
        .await
        .expect("acquire");
    let response: AcquireResponse = serde_json::from_slice(&bytes).expect("AcquireResponse");

    match response {
        AcquireResponse::Rdma {
            lease_id,
            lease_timeout_ms,
            ..
        } => {
            assert!(
                lease_timeout_ms >= 1,
                "a deadline the consumer is told is absent means no renewal ticker, and a \
                 reaper that frees the source under a live GET"
            );
            pair.consumer.velo.detach(handle, lease_id).await.unwrap();
        }
        AcquireResponse::Ready { .. } => panic!("expected the RDMA path for a pinned slot"),
    }

    shutdown(pair).await;
}

// ---------------------------------------------------------------------------
// 4. The fallbacks
// ---------------------------------------------------------------------------

/// A descriptor the consumer cannot account for byte-for-byte is not used.
///
/// Each malformation is a separate acquire, so the counts say which one was
/// seen. The owner's side of the story is the same every time: it answered
/// `ok`, then answered the no-offer re-acquire.
#[tokio::test(flavor = "multi_thread")]
async fn a_malformed_descriptor_falls_back_to_chunked() {
    let pair = Pair::new().await;
    let payload = pattern(512 * 1024);

    for (n, hook) in [
        RdmaTestHook::UnknownBackend,
        RdmaTestHook::TruncateDescriptor,
        RdmaTestHook::TrailingByte,
        RdmaTestHook::LyingKeyLength,
    ]
    .into_iter()
    .enumerate()
    {
        let handle = pair.owner.velo.register_data_pinned(&payload).await;
        arm_rdma_hook(&pair.consumer.velo, hook.clone());

        let (data, lease) = pair
            .consumer
            .velo
            .get(handle)
            .await
            .unwrap_or_else(|e| panic!("{hook:?} must fall back, not fail: {e}"));
        assert_pattern(&data, payload.len());
        pair.consumer.velo.release(handle, lease).await.unwrap();

        let seen = n as u64 + 1;
        assert_eq!(
            pair.consumer.path_count("decode_error"),
            seen,
            "{hook:?} was not recorded as a decode failure"
        );
        assert_eq!(
            pair.consumer.path_count("ok"),
            0,
            "{hook:?} should not have completed an RDMA transfer"
        );
        assert_eq!(
            pair.owner.path_count("ok"),
            seen,
            "{hook:?}: the owner did answer with a descriptor"
        );
        assert_eq!(
            pair.owner.path_count("no_offer"),
            seen,
            "{hook:?}: the fallback re-acquire must carry no offer, exactly once"
        );
    }

    shutdown(pair).await;
}

/// A failed GET detaches, re-acquires chunked, and does that **once**.
///
/// The retry bound is the assertion that matters: the fallback acquire carries
/// no offer, so a second descriptor cannot arrive, and the owner's counts prove
/// exactly two acquires happened rather than a loop.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_get_falls_back_chunked_exactly_once() {
    let pair = Pair::new().await;

    let payload = pattern(768 * 1024);
    let handle = pair.owner.velo.register_data_pinned(&payload).await;
    arm_rdma_hook(&pair.consumer.velo, RdmaTestHook::FailGet);

    let (data, lease) = pair
        .consumer
        .velo
        .get(handle)
        .await
        .expect("a failed GET must fall back, not surface");
    assert_pattern(&data, payload.len());
    pair.consumer.velo.release(handle, lease).await.unwrap();

    assert_eq!(pair.consumer.path_count("get_failed"), 1);
    assert_eq!(pair.consumer.path_count("ok"), 0);
    assert_eq!(
        pair.owner.path_count("ok"),
        1,
        "the owner answered exactly one descriptor"
    );
    assert_eq!(
        pair.owner.path_count("no_offer"),
        1,
        "exactly one no-offer re-acquire: more would be a retry loop"
    );

    // And the next transfer is unaffected — the hook was one-shot.
    let handle = pair.owner.velo.register_data_pinned(&payload).await;
    let (data, lease) = pair.consumer.velo.get(handle).await.expect("get");
    assert_pattern(&data, payload.len());
    pair.consumer.velo.release(handle, lease).await.unwrap();
    assert_eq!(pair.consumer.path_count("ok"), 1);
    assert_eq!(pair.consumer.path_count("get_failed"), 1);

    shutdown(pair).await;
}

/// Pool pressure stages in plain memory rather than failing the staging call.
#[tokio::test(flavor = "multi_thread")]
async fn a_spent_budget_stages_in_plain_memory() {
    let node = Node::start(Some(RdmaConfig {
        pool: RdmaPoolConfig {
            // Smaller than a single arena, so the very first pooled staging is
            // refused by the budget rather than by fragmentation.
            registered_bytes_budget: 4096,
            ..RdmaPoolConfig::default()
        },
        ..RdmaConfig::default()
    }))
    .await;

    let payload = pattern(512 * 1024);
    let handle = node.velo.register_data_pinned(&payload).await;

    assert!(
        !node.velo.metadata(handle).await.unwrap().pinned,
        "a refused pool allocation must stage in plain memory"
    );
    assert_eq!(node.path_count("budget"), 1);
    assert_eq!(node.velo.rdma_registered_bytes(), 0);

    // And the data is still readable, which is the whole point of the fallback.
    let (data, lease) = node.velo.get(handle).await.expect("get");
    assert_pattern(&data, payload.len());
    node.velo.release(handle, lease).await.unwrap();

    node.velo.shutdown(ShutdownPolicy::Timeout(T)).await;
}

/// A `get` that fails after taking the lease still gives the lease back.
///
/// The failure here is the *documented* one: `get_pinned` needs a registry to
/// allocate a destination from, and an instance without a UCX transport answers
/// `NotConfigured`. Before the lease guard that meant every single call on such
/// an instance stranded a read lock — and a local lease carries no deadline, so
/// the reaper could never reclaim it and the slot was immortal.
///
/// The assertion is indirect on purpose: a leaked read lock is invisible in
/// metadata, and shows up only as a slot that a full release cannot free. That
/// is exactly the shape of the bug, so it is the shape of the test.
#[tokio::test(flavor = "multi_thread")]
async fn a_get_that_fails_after_taking_the_lease_returns_it() {
    let node = Node::start_without_rdma().await;

    let payload = pattern(8 * 1024);
    let handle = node.velo.register_data(Bytes::from(payload.clone()));

    for _ in 0..3 {
        let err = node
            .velo
            .get_pinned(handle)
            .await
            .expect_err("no registry, so there is nowhere to put the bytes");
        assert!(
            err.to_string().contains("no rdma backend configured"),
            "expected NotConfigured; got: {err}"
        );
    }

    // One full get + release takes the last reference and the last read lock.
    // A lease stranded above would still be holding one, and the slot would
    // survive.
    let (data, lease) = node.velo.get(handle).await.expect("get");
    assert_eq!(&data[..], &payload[..]);
    node.velo.release(handle, lease).await.expect("release");
    assert!(
        node.velo.metadata(handle).await.is_err(),
        "a failed get_pinned stranded its read lock, so the slot cannot be freed"
    );

    node.velo.shutdown(ShutdownPolicy::Timeout(T)).await;
}

/// The same, for the lease the *fallback* takes out.
///
/// A failed GET detaches its lease and re-acquires a fresh one; the copy into
/// the caller's destination happens after that, and a destination too small to
/// take the payload fails there. The fresh lease is the one at risk, and it is
/// as deadline-free as any other chunked lease.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_write_after_the_fallback_returns_its_fresh_lease() {
    let pair = Pair::new().await;

    let payload = pattern(512 * 1024);
    let handle = pair.owner.velo.register_data_pinned(&payload).await;
    arm_rdma_hook(&pair.consumer.velo, RdmaTestHook::FailGet);

    let mut too_small = [0u8; 64];
    let mut dest: &mut [u8] = &mut too_small;
    let err = pair
        .consumer
        .velo
        .get_into(handle, &mut dest)
        .await
        .expect_err("a 64-byte destination cannot take 512 KiB");
    assert!(
        err.to_string().contains("out of bounds"),
        "expected the destination to refuse; got: {err}"
    );
    assert_eq!(
        pair.consumer.path_count("get_failed"),
        1,
        "the fallback should have run before the write failed"
    );

    // The owner must be holding nothing: one full get + release frees the slot.
    let (data, lease) = pair.consumer.velo.get(handle).await.expect("get");
    assert_pattern(&data, payload.len());
    pair.consumer
        .velo
        .release(handle, lease)
        .await
        .expect("release");
    wait_until(
        "the slot is freed, so no lease was stranded by the failed write",
        || slot_is_gone(&pair.owner, handle),
        || "the slot is still staged, so a read lock outlived its get".to_string(),
    )
    .await;

    shutdown(pair).await;
}

// ---------------------------------------------------------------------------
// 5. Leases: the reaper and the keepalive
// ---------------------------------------------------------------------------

/// A consumer that takes an RDMA lease and never comes back has its lease
/// force-released, and the slot goes with it.
///
/// This is the leak that shipped without a lease deadline: the owner cannot
/// see an RDMA GET finish, so a crashed consumer's read lock *and* its
/// reference are held forever and the slot is immortal.
#[tokio::test(flavor = "multi_thread")]
async fn the_reaper_force_releases_an_abandoned_lease() {
    let pair = Pair::with_configs(
        Some(RdmaConfig {
            rendezvous: RdmaRendezvousConfig {
                lease_timeout: Duration::from_millis(300),
                ..RdmaRendezvousConfig::default()
            },
            ..RdmaConfig::default()
        }),
        None,
    )
    .await;

    let payload = pattern(512 * 1024);
    let handle = pair.owner.velo.register_data_pinned(&payload).await;

    let (data, _abandoned_lease) = pair.consumer.velo.get(handle).await.expect("get");
    assert_pattern(&data, payload.len());
    assert_eq!(
        pair.consumer.path_count("ok"),
        1,
        "this must be an RDMA lease"
    );

    wait_until(
        "the abandoned lease is reaped and its slot freed",
        || slot_is_gone(&pair.owner, handle),
        || {
            format!(
                "slot still staged; reaped={}",
                pair.owner
                    .counter("velo_rendezvous_rdma_leases_reaped_total")
            )
        },
    )
    .await;

    assert!(
        pair.owner
            .counter("velo_rendezvous_rdma_leases_reaped_total")
            >= 1,
        "the slot went away without the reaper being credited for it"
    );
    // The reaper's tick is also what samples the live-region gauge, so a run
    // that reaped something has necessarily published one.
    assert!(
        pair.owner.gauge("velo_rdma_live_regions") >= 1,
        "the reaper tick did not sample the backend's region count"
    );
    shutdown(pair).await;
}

/// A transfer that outlives its lease deadline several times over survives,
/// because the consumer renews while it runs.
///
/// The delay is injected: over `UCX_TLS=tcp` on loopback there is no honest way
/// to make a GET slow, and the condition the ticker exists for is precisely a
/// transfer that takes longer than half a deadline.
///
/// # The deliberate exception to the no-sleep rule
///
/// This test and the arena-shutdown one are the only two here that depend on
/// real time, and it is unavoidable: what is under test *is* a cadence. The
/// consumer renews every half lease, so the slack between a renewal and its
/// deadline is half the lease. The five-second lease leaves 2.5 s for
/// scheduling and renewal delivery. A two-second lease left 1 s, and pausing
/// the process for 1 to 2 s at random points got the lease reaped in 16 runs
/// of 16: after the pause the owner's reaper ran before the late renewal
/// arrived. The fifteen-second transfer still spans six renewal intervals and
/// three lease periods. Without renewal, the reaper has ten seconds to free
/// the slot before the transfer ends. A longer transfer alone would not add
/// slack between a renewal and its deadline.
#[tokio::test(flavor = "multi_thread")]
async fn lease_renewal_carries_a_slow_transfer_past_several_deadlines() {
    const TRANSFER_DELAY: Duration = Duration::from_secs(15);

    let pair = Pair::with_configs(
        Some(RdmaConfig {
            rendezvous: RdmaRendezvousConfig {
                lease_timeout: Duration::from_secs(5),
                ..RdmaRendezvousConfig::default()
            },
            ..RdmaConfig::default()
        }),
        None,
    )
    .await;

    let payload = pattern(512 * 1024);
    let handle = pair.owner.velo.register_data_pinned(&payload).await;
    arm_rdma_hook(&pair.consumer.velo, RdmaTestHook::SlowGet(TRANSFER_DELAY));

    let started = std::time::Instant::now();
    let (data, lease) = pair.consumer.velo.get(handle).await.expect("get");
    assert!(
        started.elapsed() >= TRANSFER_DELAY,
        "the delay was not applied, so nothing was tested"
    );
    assert_pattern(&data, payload.len());
    assert_eq!(
        pair.consumer.path_count("ok"),
        1,
        "the slow transfer should have completed on the RDMA path"
    );
    assert_eq!(
        pair.owner
            .counter("velo_rendezvous_rdma_leases_reaped_total"),
        0,
        "a renewed lease must not be reaped, however long the transfer takes"
    );
    assert!(
        pair.owner.velo.metadata(handle).await.is_ok(),
        "the slot was freed under a live transfer"
    );

    pair.consumer.velo.release(handle, lease).await.unwrap();
    shutdown(pair).await;
}

// ---------------------------------------------------------------------------
// 6. Zero-copy destinations
// ---------------------------------------------------------------------------

/// `get_pinned` hands back the registered buffer the NIC wrote into.
#[tokio::test(flavor = "multi_thread")]
async fn get_pinned_returns_the_bytes_without_a_copy_out() {
    let pair = Pair::new().await;

    let payload = pattern(512 * 1024);
    let handle = pair.owner.velo.register_data_pinned(&payload).await;

    let (buf, lease) = pair
        .consumer
        .velo
        .get_pinned(handle)
        .await
        .expect("get_pinned");
    assert_eq!(buf.len(), payload.len());
    assert_eq!(&buf[..], &payload[..]);
    assert_eq!(pair.consumer.path_count("ok"), 1);

    pair.consumer.velo.release(handle, lease).await.unwrap();
    drop(buf);
    shutdown(pair).await;
}

/// `get_into` a [`PinnedWriter`] lands the transfer in the caller's own
/// registered memory, with no copy at any point.
#[tokio::test(flavor = "multi_thread")]
async fn get_into_a_pinned_writer_takes_the_zero_copy_path() {
    let pair = Pair::new().await;

    let payload = pattern(768 * 1024);
    let handle = pair.owner.velo.register_data_pinned(&payload).await;

    let mut dest = pair
        .consumer
        .velo
        .alloc_pinned_writer(payload.len())
        .await
        .expect("a registered destination");
    let lease = pair
        .consumer
        .velo
        .get_into(handle, &mut dest)
        .await
        .expect("get_into");

    assert_eq!(dest.as_slice(), &payload[..]);
    assert_eq!(pair.consumer.path_count("ok"), 1);

    // An ordinary destination still works, taking the copy-once branch. Sized
    // at zero on purpose: `write_chunk` is what decides whether a destination
    // can take the bytes, and a growable one answers by resizing — a
    // `capacity()` check here would have sent this down the chunked fallback
    // over a number that says nothing about whether the write would succeed.
    let mut plain: Vec<u8> = Vec::new();
    let lease2 = pair
        .consumer
        .velo
        .get_into(handle, &mut plain)
        .await
        .expect("get_into a Vec");
    assert_eq!(plain, payload);
    assert_eq!(
        pair.consumer.path_count("ok"),
        2,
        "an ordinary destination should still ride the RDMA path, with one copy"
    );

    pair.consumer.velo.detach(handle, lease).await.unwrap();
    pair.consumer.velo.release(handle, lease2).await.unwrap();
    shutdown(pair).await;
}

/// A cancelled transfer keeps its destination reserved until the NIC is done
/// with it.
///
/// UCX cannot recall a submitted RMA operation, so dropping the future
/// abandons the notification and nothing else — the write is still landing. If
/// the destination's granules went back to the pool at that moment, the next
/// allocation would be handed memory a cancelled transfer is about to
/// overwrite, and the corruption would appear in somebody else's buffer with
/// nothing to connect it to the cancellation.
///
/// The pool is sized so exactly one of these allocations fits, which turns
/// "the space is still reserved" into an observable: the retry has to fail
/// while the abandoned transfer is running, and succeed once it is not.
///
/// The caller is dropped only once the transfer is seen to hold its
/// destination, never after a fixed wait. Before that point there is nothing
/// to keep: a timeout that fires during the acquire round trip, or while the
/// pool is still cutting the buffer, cancels a transfer that never reserved
/// anything, and the allocation then succeeds for an honest reason. On a slow
/// CI runner a 60 ms timeout lost that race, and the test reported a
/// use-after-release that had not happened. The signal is the in-flight
/// count: the hold that raises it is taken right after the allocation, and
/// moves into the detached transfer task with no `await` in between, so a drop
/// after it is seen can only land once the task owns the reservation.
///
/// `SlowGet` sleeps inside that task before the GET is issued, so the drop
/// lands before the NIC is asked to write. The hold covers that window and
/// the write itself alike: it is released only after the backend returns.
#[tokio::test(flavor = "multi_thread")]
async fn a_cancelled_transfer_does_not_release_its_destination() {
    const ARENA: u64 = 1 << 20;
    const CUT: usize = 768 * 1024;

    let tight = RdmaConfig {
        pool: RdmaPoolConfig {
            initial_arena_bytes: ARENA,
            max_arena_bytes: ARENA,
            dedicated_arena_min: 64 << 20,
            registered_bytes_budget: ARENA + (ARENA / 2),
            ..RdmaPoolConfig::default()
        },
        ..RdmaConfig::default()
    };
    let pair = Pair::with_configs(None, Some(tight)).await;

    let payload = pattern(CUT);
    let handle = pair.owner.velo.register_data_pinned(&payload).await;
    arm_rdma_hook(
        &pair.consumer.velo,
        RdmaTestHook::SlowGet(Duration::from_millis(700)),
    );

    // Dropped while the transfer is still running, and only once it holds its
    // destination.
    let consumer = pair.consumer.velo.clone();
    let getter = tokio::spawn(async move { consumer.get_pinned(handle).await });
    wait_until(
        "the transfer holds its destination",
        || async { pair.consumer.velo.rdma_in_flight_transfers() > 0 },
        || {
            format!(
                "in_flight={}",
                pair.consumer.velo.rdma_in_flight_transfers()
            )
        },
    )
    .await;
    getter.abort();
    // Wait for the abort to land. Until it does, the caller's own `PinnedBuf`
    // is still alive and would refuse the allocation below by itself, which
    // would prove nothing about the transfer.
    let cancelled = getter.await;
    assert!(
        cancelled.as_ref().is_err_and(|e| e.is_cancelled()),
        "the transfer finished too fast to cancel; got {cancelled:?}"
    );

    // The abandoned transfer still owns the destination, and the pool has room
    // for exactly one, so this cannot be satisfied yet.
    let refused = pair.consumer.velo.alloc_pinned_writer(CUT).await;
    assert!(
        matches!(refused, Err(RdmaError::BudgetExceeded { .. })),
        "the cancelled transfer released its destination while the NIC was still \
         writing into it; got {refused:?}"
    );

    // ... and once it finishes, the space comes back on its own.
    wait_until(
        "the abandoned transfer releases its destination when the backend is done",
        || async { pair.consumer.velo.alloc_pinned_writer(CUT).await.is_ok() },
        || "the space never came back".to_string(),
    )
    .await;

    shutdown(pair).await;
}

/// Cancelling a `get_pinned` future while an RDMA GET is in flight must not
/// detach the owner's lease until the GET has finished (cancel before drop):
/// the owner's pinned slot stays live while `rdma_in_flight_transfers() > 0`,
/// and is freed once the GET completes and drops its lease guard.
///
/// The GET waits at a gate, and the test opens the gate after its check. A
/// GET that only waits a fixed time can end before the check: with a 700 ms
/// delay, a test thread that ran 550 ms late found the GET finished and the
/// slot freed, and the test failed though nothing was wrong.
#[tokio::test(flavor = "multi_thread")]
async fn a_cancelled_rdma_get_keeps_the_owner_slot_until_the_get_finishes() {
    let pair = Pair::new().await;
    let payload = pattern(512 * 1024);
    let handle = pair.owner.velo.register_data_pinned(&payload).await;
    let gate = RdmaGetGate::default();
    arm_rdma_hook(&pair.consumer.velo, RdmaTestHook::HoldGet(gate.clone()));

    let consumer = pair.consumer.velo.clone();
    let getter = tokio::spawn(async move { consumer.get_pinned(handle).await });
    wait_until(
        "the RDMA GET is in flight",
        || async { pair.consumer.velo.rdma_in_flight_transfers() > 0 },
        || {
            format!(
                "in_flight={}",
                pair.consumer.velo.rdma_in_flight_transfers()
            )
        },
    )
    .await;

    getter.abort();
    assert!(getter.await.unwrap_err().is_cancelled());

    // Owner drops its own reference while the GET is still held.
    assert!(pair.owner.velo.unregister_data(handle));
    // A detach that the cancel sent frees the slot well inside this time.
    // The clock is read before each check, so the last check starts at or
    // after `end`, however late this thread runs.
    let end = tokio::time::Instant::now() + Duration::from_millis(200);
    loop {
        let waited = tokio::time::Instant::now() >= end;
        let running = pair.consumer.velo.rdma_in_flight_transfers() > 0;
        let freed_early = slot_is_gone(&pair.owner, handle).await;
        assert!(
            running && !freed_early,
            "owner freed pinned slot while RDMA GET was still running (running={running}, freed_early={freed_early})"
        );
        if waited {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // Once the GET finishes, the lease guard drops and the owner frees the slot.
    gate.open();
    wait_until(
        "the owner frees the slot after the cancelled GET completes",
        || async {
            pair.consumer.velo.rdma_in_flight_transfers() == 0
                && pair.owner.velo.metadata(handle).await.is_err()
        },
        || {
            format!(
                "in_flight={}",
                pair.consumer.velo.rdma_in_flight_transfers()
            )
        },
    )
    .await;

    shutdown(pair).await;
}

/// Shutdown waits for a live transfer before unmapping the arena under it.
///
/// The arena counterpart of `reads_refuse_once_the_region_behind_them_is_gone`.
/// An external region gets a bounded in-flight drain before its unmap; arenas
/// used to warn and unmap regardless, which hands the NIC a deregistered range
/// while it is still writing.
///
/// The wait is observed as elapsed time, and this is one of the two tests that
/// looks at a clock. The injected delay is the only way to hold a transfer open
/// across a shutdown over `UCX_TLS=tcp`, and the assertion is a *lower* bound
/// against a deliberately long delay, so it cannot pass by being fast.
///
/// The *precondition* is not timed, though, and must not be: cancelling the
/// caller after a fixed wait races the acquire round trip, and a cancelled
/// future looks the same whether the transfer had started or had never been
/// posted at all. A run that loses that race abandons nothing, leaves shutdown
/// with nothing to drain, and fails here claiming shutdown did not wait. So the
/// transfer is observed in flight — the same counter shutdown drains on —
/// before the caller is dropped.
#[tokio::test(flavor = "multi_thread")]
async fn shutdown_waits_for_a_live_transfer_before_unmapping_its_arena() {
    let pair = Pair::new().await;

    let payload = pattern(512 * 1024);
    let handle = pair.owner.velo.register_data_pinned(&payload).await;
    arm_rdma_hook(
        &pair.consumer.velo,
        RdmaTestHook::SlowGet(Duration::from_millis(900)),
    );

    // Abandoned while the transfer is running: the detached task still holds
    // its destination inside the consumer's arena.
    let consumer = pair.consumer.velo.clone();
    let getter = tokio::spawn(async move { consumer.get_pinned(handle).await });
    wait_until(
        "the transfer reached the backend",
        || async { pair.consumer.velo.rdma_in_flight_transfers() > 0 },
        || {
            format!(
                "in_flight={}",
                pair.consumer.velo.rdma_in_flight_transfers()
            )
        },
    )
    .await;
    getter.abort();

    let started = std::time::Instant::now();
    pair.consumer
        .velo
        .shutdown(ShutdownPolicy::Timeout(Duration::from_secs(10)))
        .await;
    let waited = started.elapsed();

    assert!(
        waited >= Duration::from_millis(500),
        "shutdown unmapped the arena after {waited:?}, without waiting for the transfer \
         still writing into it"
    );
    assert_eq!(
        pair.consumer.velo.rdma_registered_bytes(),
        0,
        "the arena should still have been unmapped once the transfer was done"
    );

    pair.owner.velo.shutdown(ShutdownPolicy::Timeout(T)).await;
}

/// A staged anchor does not starve the shutdown sweep.
///
/// An anchor inside a caller's region holds an in-flight guard, and the
/// region's drain waits on it — so a slot left staged would consume the whole
/// budget on a drain that can never finish, and every unmap behind it would get
/// nothing. Dropping pinned slots before the sweep is what makes the drains
/// finish normally instead.
#[tokio::test(flavor = "multi_thread")]
async fn a_staged_anchor_does_not_starve_the_shutdown_sweep() {
    let node = Node::start(None).await;

    let guard = node
        .velo
        .register_owned(pattern(512 * 1024).into_boxed_slice())
        .await
        .map_err(|e| e.cause)
        .expect("register");
    let watch = guard.watch();
    let _anchor = node
        .velo
        .register_data_in_region(&guard, 0..512 * 1024)
        .expect("stage an anchor");
    // A second, pooled slot, so both kinds of pinned staging are in the way.
    let _pooled = node.velo.register_data_pinned(&pattern(256 * 1024)).await;

    let started = std::time::Instant::now();
    node.velo
        .shutdown(ShutdownPolicy::Timeout(Duration::from_secs(10)))
        .await;
    let took = started.elapsed();

    assert!(
        took < Duration::from_secs(5),
        "the sweep spent {took:?} draining a region an abandoned anchor was holding open"
    );
    assert!(watch.is_deregistered());
    assert_eq!(node.velo.rdma_registered_bytes(), 0);
    drop(guard);
}

/// Dropping a pooled buffer really does return its space.
///
/// Sized so the arena has room for exactly one of these at a time and the
/// budget has room for exactly one arena: a second live allocation has to grow
/// the pool, which the budget refuses. The same allocation after a drop must
/// therefore come out of the space the first one gave back — nothing else could
/// satisfy it.
#[tokio::test(flavor = "multi_thread")]
async fn dropping_a_pinned_buffer_returns_its_pool_space() {
    const ARENA: u64 = 1 << 20;
    const CUT: usize = 768 * 1024;

    let node = Node::start(Some(RdmaConfig {
        pool: RdmaPoolConfig {
            initial_arena_bytes: ARENA,
            max_arena_bytes: ARENA,
            dedicated_arena_min: 64 << 20,
            // Room for one arena and not two, with slack for the page rounding
            // the backend may add to the first.
            registered_bytes_budget: ARENA + (ARENA / 2),
            ..RdmaPoolConfig::default()
        },
        ..RdmaConfig::default()
    }))
    .await;

    let first = node
        .velo
        .alloc_pinned_writer(CUT)
        .await
        .expect("the first allocation maps an arena and fits inside it");
    assert!(node.velo.rdma_registered_bytes() >= ARENA);

    let refused = node.velo.alloc_pinned_writer(CUT).await;
    assert!(
        matches!(refused, Err(RdmaError::BudgetExceeded { .. })),
        "a second live allocation needs a second arena, which the budget must \
         refuse; got {refused:?}"
    );

    drop(first);
    node.velo
        .alloc_pinned_writer(CUT)
        .await
        .expect("the space the dropped buffer gave back must be reusable");

    node.velo.shutdown(ShutdownPolicy::Timeout(T)).await;
}

// ---------------------------------------------------------------------------
// 7. Transparent mode
// ---------------------------------------------------------------------------

/// A transparently staged payload rides the RDMA path once the pool is warm.
///
/// The warm-up is the honest part: the transparent stager runs inside the
/// messenger's synchronous send and never maps an arena, so a process whose
/// only staging is transparent stays on the chunked path. One explicit
/// `register_data_pinned` is what maps the arena the stager then cuts from.
#[tokio::test(flavor = "multi_thread")]
async fn transparent_staging_rides_the_rdma_path_once_the_pool_is_warm() {
    let pair = Pair::new().await;

    // `pair.owner` hosts the handler; `pair.consumer` sends, and is therefore
    // the *rendezvous owner* of the transparently staged payload.
    let handler = Handler::unary_handler("len", |ctx: Context| {
        Ok(Some(Bytes::from(ctx.payload.len().to_string())))
    })
    .build();
    pair.owner.velo.register_handler(handler).unwrap();
    tokio::time::timeout(
        T,
        pair.consumer
            .velo
            .wait_for_handler(pair.owner.velo.instance_id(), "len"),
    )
    .await
    .expect("handler list")
    .expect("wait_for_handler");

    // Warm the sender's pool. Without this the synchronous stager has no mapped
    // arena to cut from and stages in plain memory — which is correct, and is
    // why this line is here rather than hidden in the harness.
    let warm = pair
        .consumer
        .velo
        .register_data_pinned(&pattern(4096))
        .await;
    assert!(pair.consumer.velo.metadata(warm).await.unwrap().pinned);

    let size = 512 * 1024; // over the 256 KiB transparent threshold
    let payload = Bytes::from(pattern(size));
    let response: Bytes = pair
        .consumer
        .velo
        .unary("len")
        .unwrap()
        .raw_payload(payload)
        .instance(pair.owner.velo.instance_id())
        .send()
        .await
        .expect("unary");
    assert_eq!(response, Bytes::from(size.to_string()));

    assert_eq!(
        pair.consumer.path_count("ok"),
        1,
        "the sender staged the payload in plain memory instead of the pool"
    );
    assert_eq!(
        pair.owner.path_count("ok"),
        1,
        "the receiver resolved the payload over the chunked path"
    );
    shutdown(pair).await;
}

/// A draining owner answers a pinned slot chunked, never by RDMA. The shutdown
/// sweep that follows the drain frees pinned memory, so a descriptor handed
/// out during the drain can name memory that a peer's NIC is still reading
/// when the sweep frees it. The pull itself is served, because the payload
/// was staged before the drain.
#[tokio::test(flavor = "multi_thread")]
async fn a_draining_owner_answers_chunked() {
    let pair = Pair::new().await;
    let payload = pattern(1024 * 1024);
    let handle = pair.owner.velo.register_data_pinned(&payload).await;
    pair.owner.velo.begin_drain();

    let (data, lease) = pair.consumer.velo.get(handle).await.expect("get");
    assert_pattern(&data, payload.len());
    pair.consumer.velo.release(handle, lease).await.unwrap();

    assert_eq!(pair.owner.path_count("draining"), 1);
    assert_eq!(pair.owner.path_count("ok"), 0);
    assert_eq!(pair.consumer.path_count("ok"), 0);
    shutdown(pair).await;
}

/// `draining` counts only the acquires the drain changed. A heap-staged slot
/// is chunked whether or not the owner drains, so a draining owner still
/// records `not_pinned` for it. Counting it as `draining` would hide the
/// staging fact behind a transient one, the same disagreement the
/// `not_configured` label exists to avoid.
#[tokio::test(flavor = "multi_thread")]
async fn a_draining_owner_still_records_a_heap_staged_slot_as_not_pinned() {
    let pair = Pair::new().await;
    let payload = pattern(1024 * 1024);
    let handle = pair.owner.velo.register_data(Bytes::from(payload.clone()));
    // Read before the drain: `_rv_metadata` starts a new consumer, so the gate
    // refuses it.
    assert!(!pair.consumer.velo.metadata(handle).await.unwrap().pinned);
    pair.owner.velo.begin_drain();

    let (data, lease) = pair.consumer.velo.get(handle).await.expect("get");
    assert_pattern(&data, payload.len());
    pair.consumer.velo.release(handle, lease).await.unwrap();

    assert_eq!(
        pair.owner.path_count("not_pinned"),
        1,
        "the heap-staged slot was not counted as not_pinned"
    );
    assert_eq!(
        pair.owner.path_count("draining"),
        0,
        "the drain was counted for a slot it did not change"
    );
    assert_eq!(pair.owner.path_count("ok"), 0);
    shutdown(pair).await;
}

/// A staged payload is fetched by RDMA only when its send named no transport,
/// or named UCX. A send named on TCP is fetched over TCP, chunked, even with
/// UCX beside it, so that a caller who keeps an edge on TCP keeps its bytes
/// there. The unnamed send in the middle is the control: the same pair takes
/// the RDMA path when nothing pins it.
#[tokio::test(flavor = "multi_thread")]
async fn a_staged_payload_named_on_another_transport_is_not_fetched_by_rdma() {
    let pair = Pair::with_split_transports().await;
    let receiver = pair.consumer.velo.instance_id();
    pair.consumer
        .velo
        .register_handler(
            Handler::unary_handler("len", |ctx| {
                Ok(Some(Bytes::from(ctx.payload.len().to_le_bytes().to_vec())))
            })
            .build(),
        )
        .unwrap();
    tokio::time::timeout(T, pair.owner.velo.wait_for_handler(receiver, "len"))
        .await
        .unwrap()
        .unwrap();
    let warm = pair.owner.velo.register_data_pinned(&pattern(4096)).await;
    assert!(pair.owner.velo.metadata(warm).await.unwrap().pinned);
    let len = 600 * 1024;
    let call = |key: Option<&str>| {
        let mut builder = pair
            .owner
            .velo
            .unary("len")
            .unwrap()
            .raw_payload(Bytes::from(pattern(len)))
            .instance(receiver)
            .timeout(T);
        if let Some(key) = key {
            builder = builder.transport(key);
        }
        builder.send()
    };

    let reply = call(Some("tcp")).await.unwrap();
    assert_eq!(&reply[..], &len.to_le_bytes());
    assert_eq!(
        pair.consumer.path_count("ok"),
        0,
        "a TCP-named fetch used RDMA"
    );
    assert_eq!(pair.consumer.path_count("no_offer"), 1);

    let reply = call(None).await.unwrap();
    assert_eq!(&reply[..], &len.to_le_bytes());
    assert_eq!(
        pair.consumer.path_count("ok"),
        1,
        "an unnamed fetch may use RDMA"
    );

    let reply = call(Some("ucx")).await.unwrap();
    assert_eq!(&reply[..], &len.to_le_bytes());
    assert_eq!(
        pair.consumer.path_count("ok"),
        2,
        "a UCX-named fetch may use RDMA"
    );
    shutdown(pair).await;
}

/// When two UCX transports exist on a node (`ucx` for messaging only and
/// `ucx-rma` registered via `add_ucx_transport`), a named fetch uses RDMA only
/// when it names `ucx-rma`.
#[tokio::test(flavor = "multi_thread")]
async fn a_named_fetch_uses_rdma_only_on_the_transport_that_owns_it() {
    async fn node() -> Node {
        let messenger = Arc::new(UcxTransportBuilder::new().tls("tcp").build().unwrap());
        let rma = Arc::new(
            ucx_with_software_get()
                .key("ucx-rma".into())
                .build()
                .unwrap(),
        );
        let registry = Registry::new();
        let velo = Velo::builder()
            .mux_only()
            .metrics(Arc::new(VeloMetrics::register(&registry).unwrap()))
            .add_transport(messenger)
            .add_ucx_transport(rma)
            .build()
            .await
            .unwrap();
        Node { velo, registry }
    }

    let pair = Pair {
        owner: node().await,
        consumer: node().await,
    };
    pair.owner
        .velo
        .register_peer(pair.consumer.velo.peer_info())
        .unwrap();
    pair.consumer
        .velo
        .register_peer(pair.owner.velo.peer_info())
        .unwrap();
    let receiver = pair.consumer.velo.instance_id();
    pair.consumer
        .velo
        .register_handler(
            Handler::unary_handler("len", |ctx| {
                Ok(Some(Bytes::from(ctx.payload.len().to_le_bytes().to_vec())))
            })
            .build(),
        )
        .unwrap();
    let warm = pair.owner.velo.register_data_pinned(&pattern(4096)).await;
    assert!(pair.owner.velo.metadata(warm).await.unwrap().pinned);

    let len = 600 * 1024;
    let mut gets = Vec::new();
    for key in ["ucx", "ucx-rma"] {
        let before = pair.consumer.path_count("ok");
        let reply = pair
            .owner
            .velo
            .unary("len")
            .unwrap()
            .raw_payload(Bytes::from(pattern(len)))
            .transport(key)
            .instance(receiver)
            .timeout(T)
            .send()
            .await
            .unwrap();
        assert_eq!(&reply[..], &len.to_le_bytes());
        gets.push(pair.consumer.path_count("ok") - before);
    }
    shutdown(pair).await;
    assert_eq!(gets, [0, 1], "only ucx-rma has an RDMA registry");
}

/// Even if a nonconforming owner answers an offerless acquire with an RDMA
/// descriptor, the consumer must not run a GET; it detaches that lease and
/// fetches chunks over the named transport instead.
#[tokio::test(flavor = "multi_thread")]
async fn an_rdma_answer_to_an_acquire_without_an_offer_is_not_fetched_by_rdma() {
    let pair = Pair::with_split_transports().await;
    let receiver = pair.consumer.velo.instance_id();
    pair.consumer
        .velo
        .register_handler(
            Handler::unary_handler("len", |ctx| {
                Ok(Some(Bytes::from(ctx.payload.len().to_le_bytes().to_vec())))
            })
            .build(),
        )
        .unwrap();
    tokio::time::timeout(T, pair.owner.velo.wait_for_handler(receiver, "len"))
        .await
        .unwrap()
        .unwrap();
    let warm = pair.owner.velo.register_data_pinned(&pattern(4096)).await;
    assert!(pair.owner.velo.metadata(warm).await.unwrap().pinned);

    pair.owner
        .velo
        .arm_rdma_hook(RdmaTestHook::AnswerWithoutOffer);
    let before = pair.consumer.path_count("ok");
    let detached = pair.owner.velo.rendezvous_detached_leases();
    let len = 600 * 1024;
    let reply = pair
        .owner
        .velo
        .unary("len")
        .unwrap()
        .raw_payload(Bytes::from(pattern(len)))
        .transport("tcp")
        .instance(receiver)
        .timeout(T)
        .send()
        .await
        .unwrap();
    assert_eq!(&reply[..], &len.to_le_bytes());
    assert_eq!(
        pair.consumer.path_count("ok") - before,
        0,
        "consumer ran an RDMA GET despite making no offer"
    );
    // The owner counts the detach as it takes it. The slot count below cannot
    // show the detach: the staged slot's time-to-live is this call's `T`, and
    // its expiry frees the slot with the lease still on it, inside that wait.
    wait_until(
        "the owner took the detach of the lease it gave without an offer",
        || async { pair.owner.velo.rendezvous_detached_leases() == detached + 1 },
        || {
            format!(
                "detached={}",
                pair.owner.velo.rendezvous_detached_leases() - detached
            )
        },
    )
    .await;
    let active_slots = || -> u64 {
        pair.owner
            .registry
            .gather()
            .into_iter()
            .find(|f| f.name() == "velo_rendezvous_active_slots")
            .and_then(|f| f.get_metric().first().map(|m| m.get_gauge().value() as u64))
            .unwrap_or(0)
    };
    // Drop the warm slot so active_slots must return to 0 once the staged slot
    // and its unsolicited RDMA lease are both released.
    assert!(pair.owner.velo.unregister_data(warm));
    wait_until(
        "owner active_slots reaches 0",
        || async { active_slots() == 0 },
        || format!("active_slots={}", active_slots()),
    )
    .await;
    shutdown(pair).await;
}

/// Invariant I4: `_rv_lease_renew` keepalives during a slow RDMA GET on a
/// named UCX route stay on UCX and never go over the TCP primary.
#[tokio::test(flavor = "multi_thread")]
async fn a_named_fetch_renews_its_lease_on_the_named_transport() {
    let owner_cfg = RdmaConfig {
        rendezvous: RdmaRendezvousConfig {
            lease_timeout: Duration::from_secs(2),
            ..Default::default()
        },
        ..Default::default()
    };
    let owner = Node::start_split_with(Some(owner_cfg)).await;
    let consumer = Node::start_split().await;
    connect(&owner, &consumer).await;
    let pair = Pair { owner, consumer };
    let receiver = pair.consumer.velo.instance_id();
    pair.consumer
        .velo
        .register_handler(
            Handler::unary_handler("len", |ctx| {
                Ok(Some(Bytes::from(ctx.payload.len().to_le_bytes().to_vec())))
            })
            .build(),
        )
        .unwrap();
    tokio::time::timeout(T, pair.owner.velo.wait_for_handler(receiver, "len"))
        .await
        .unwrap()
        .unwrap();
    let warm = pair.owner.velo.register_data_pinned(&pattern(4096)).await;
    assert!(pair.owner.velo.metadata(warm).await.unwrap().pinned);

    let outbound_messages = |transport: &str| -> u64 {
        pair.consumer
            .registry
            .gather()
            .into_iter()
            .filter(|f| f.name() == "velo_transport_frames_total")
            .flat_map(|f| f.get_metric().to_vec())
            .filter(|m| {
                [
                    ("transport", transport),
                    ("direction", "outbound"),
                    ("message_type", "message"),
                ]
                .into_iter()
                .all(|(name, value)| {
                    m.get_label()
                        .iter()
                        .any(|label| label.name() == name && label.value() == value)
                })
            })
            .map(|m| m.get_counter().value() as u64)
            .sum()
    };

    pair.consumer
        .velo
        .arm_rdma_hook(RdmaTestHook::SlowGet(Duration::from_secs(5)));
    let before_tcp = outbound_messages("tcp");
    let before_ucx = outbound_messages("ucx");
    let before_ok = pair.consumer.path_count("ok");
    let len = 600 * 1024;
    let reply = pair
        .owner
        .velo
        .unary("len")
        .unwrap()
        .raw_payload(Bytes::from(pattern(len)))
        .transport("ucx")
        .instance(receiver)
        .timeout(Duration::from_secs(30))
        .send()
        .await
        .unwrap();
    assert_eq!(&reply[..], &len.to_le_bytes());
    assert_eq!(
        outbound_messages("tcp") - before_tcp,
        0,
        "lease renewals left the named UCX route onto TCP"
    );
    assert_eq!(pair.consumer.path_count("ok") - before_ok, 1);
    let messages = outbound_messages("ucx") - before_ucx;
    assert!(
        messages > 2,
        "expected an acquire, release, and at least one renewal on UCX, saw {messages} messages"
    );
    shutdown(pair).await;
}

/// Invariant I3: cancelling a slow RDMA GET must keep renewing the lease from
/// the spawned GET task until the GET finishes, so the owner never reaps the
/// lease while the NIC is still reading. After the GET completes, the guard
/// detaches the lease so `unregister_data` frees the slot with 0 leases reaped.
///
/// The owner counts the detach as it takes it. A reap frees the slot too, and
/// the reaper counts its reap only after it removed the slot. So a test that
/// waited for the slot to go and then read the reap count passed with the
/// guard's detach removed, when the reaper was slow to count.
#[tokio::test(flavor = "multi_thread")]
async fn a_cancelled_rdma_get_renews_its_lease_while_the_get_runs() {
    let pair = Pair::with_configs(
        Some(RdmaConfig {
            rendezvous: RdmaRendezvousConfig {
                lease_timeout: Duration::from_millis(500),
                ..Default::default()
            },
            ..Default::default()
        }),
        None,
    )
    .await;
    let payload = pattern(512 * 1024);
    let handle = pair.owner.velo.register_data_pinned(&payload).await;
    arm_rdma_hook(
        &pair.consumer.velo,
        RdmaTestHook::SlowGet(Duration::from_secs(4)),
    );
    let detached = pair.owner.velo.rendezvous_detached_leases();

    let consumer = pair.consumer.velo.clone();
    let getter = tokio::spawn(async move { consumer.get_pinned(handle).await });
    wait_until(
        "the RDMA GET is in flight",
        || async { pair.consumer.velo.rdma_in_flight_transfers() > 0 },
        || {
            format!(
                "in_flight={}",
                pair.consumer.velo.rdma_in_flight_transfers()
            )
        },
    )
    .await;

    getter.abort();
    assert!(getter.await.unwrap_err().is_cancelled());

    // Keep the owner's reference throughout the GET so the source stays registered.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let running = pair.consumer.velo.rdma_in_flight_transfers();
    let reaped_mid = pair
        .owner
        .counter("velo_rendezvous_rdma_leases_reaped_total");
    wait_until(
        "GET finished",
        || async { pair.consumer.velo.rdma_in_flight_transfers() == 0 },
        || format!("active={}", pair.consumer.velo.rdma_in_flight_transfers()),
    )
    .await;
    wait_until(
        "the owner took the cancelled GET's detach",
        || async { pair.owner.velo.rendezvous_detached_leases() == detached + 1 },
        || {
            format!(
                "detached={}, reaped={}",
                pair.owner.velo.rendezvous_detached_leases() - detached,
                pair.owner
                    .counter("velo_rendezvous_rdma_leases_reaped_total")
            )
        },
    )
    .await;

    // Now drop the owner's reference; the guard detached the lease, so the
    // slot frees with zero leases reaped.
    assert!(pair.owner.velo.unregister_data(handle));
    wait_until(
        "owner freed the slot after the cancelled GET detached its lease",
        || async { pair.owner.velo.metadata(handle).await.is_err() },
        || "slot still present".to_string(),
    )
    .await;
    let reaped_end = pair
        .owner
        .counter("velo_rendezvous_rdma_leases_reaped_total");
    shutdown(pair).await;
    assert!(running > 0, "test did not hold GET open");
    assert_eq!(
        reaped_mid, 0,
        "lease reaped with {running} GET still in flight"
    );
    assert_eq!(
        reaped_end, 0,
        "lease was reaped instead of detached by the guard"
    );
}

/// Control for `a_cancelled_rdma_get_renews_its_lease_while_the_get_runs`:
/// a live caller waiting on a 4 s GET with a 500 ms lease renews throughout.
#[tokio::test(flavor = "multi_thread")]
async fn a_waiting_caller_renews_its_lease_while_the_get_runs() {
    let pair = Pair::with_configs(
        Some(RdmaConfig {
            rendezvous: RdmaRendezvousConfig {
                lease_timeout: Duration::from_millis(500),
                ..Default::default()
            },
            ..Default::default()
        }),
        None,
    )
    .await;
    let payload = pattern(512 * 1024);
    let handle = pair.owner.velo.register_data_pinned(&payload).await;
    arm_rdma_hook(
        &pair.consumer.velo,
        RdmaTestHook::SlowGet(Duration::from_secs(4)),
    );

    let consumer = pair.consumer.velo.clone();
    let getter = tokio::spawn(async move { consumer.get_pinned(handle).await });
    wait_until(
        "the RDMA GET is in flight",
        || async { pair.consumer.velo.rdma_in_flight_transfers() > 0 },
        || {
            format!(
                "in_flight={}",
                pair.consumer.velo.rdma_in_flight_transfers()
            )
        },
    )
    .await;

    // Keep the owner's reference throughout so the source always stays registered.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let running = pair.consumer.velo.rdma_in_flight_transfers();
    let reaped = pair
        .owner
        .counter("velo_rendezvous_rdma_leases_reaped_total");
    wait_until(
        "GET finished",
        || async { pair.consumer.velo.rdma_in_flight_transfers() == 0 },
        || format!("active={}", pair.consumer.velo.rdma_in_flight_transfers()),
    )
    .await;
    let (_, lease) = getter.await.unwrap().unwrap();
    pair.consumer.velo.release(handle, lease).await.unwrap();
    shutdown(pair).await;
    assert!(running > 0, "test did not hold GET open");
    assert_eq!(reaped, 0, "lease reaped with {running} GET still in flight");
}

/// A lease renewal leaves its pinned route when the owner is no longer on it.
///
/// An unnamed GET pins the consumer's primary, TCP, and reads over UCX. The
/// consumer then registers the owner again with its UCX endpoint alone. UCX
/// keeps the endpoint that the GET uses, and TCP no longer serves the owner.
/// A renewal that stayed on TCP was refused before it was sent. The owner
/// reaped the lease after one timeout, with the GET still running, and a
/// reaped lease lets the owner free the slot that the GET reads.
///
/// While the GET waits at its gate, the consumer sends the owner nothing but
/// renewals. So the test waits for five `Message` frames on the owner's UCX
/// transport: they span two lease timeouts. It waits for a reap too, so a
/// build without the retry fails at once.
#[tokio::test(flavor = "multi_thread")]
async fn a_lease_renewal_leaves_a_pinned_route_that_the_owner_lost() {
    let owner = Node::start_split_with(Some(RdmaConfig {
        rendezvous: RdmaRendezvousConfig {
            lease_timeout: Duration::from_millis(500),
            ..Default::default()
        },
        ..Default::default()
    }))
    .await;
    let consumer = Node::start_split().await;
    connect(&owner, &consumer).await;
    let pair = Pair { owner, consumer };
    let owner_id = pair.owner.velo.instance_id();
    let payload = pattern(512 * 1024);
    let handle = pair.owner.velo.register_data_pinned(&payload).await;
    let gate = RdmaGetGate::default();
    arm_rdma_hook(&pair.consumer.velo, RdmaTestHook::HoldGet(gate.clone()));

    let consumer = pair.consumer.velo.clone();
    let getter = tokio::spawn(async move { consumer.get_pinned(handle).await });
    wait_until(
        "the RDMA GET is in flight",
        || async { pair.consumer.velo.rdma_in_flight_transfers() > 0 },
        || {
            format!(
                "in_flight={}",
                pair.consumer.velo.rdma_in_flight_transfers()
            )
        },
    )
    .await;

    let renewals_over_ucx = || -> u64 {
        pair.owner
            .registry
            .gather()
            .iter()
            .filter(|family| family.name() == "velo_transport_frames_total")
            .flat_map(|family| family.get_metric())
            .filter(|metric| {
                [
                    ("transport", "ucx"),
                    ("direction", "inbound"),
                    ("message_type", "message"),
                ]
                .into_iter()
                .all(|(name, value)| {
                    metric
                        .get_label()
                        .iter()
                        .any(|label| label.name() == name && label.value() == value)
                })
            })
            .map(|metric| metric.get_counter().value() as u64)
            .sum()
    };
    let reaped = || {
        pair.owner
            .counter("velo_rendezvous_rdma_leases_reaped_total")
    };

    // The owner again, with its UCX endpoint alone.
    let record = pair.owner.velo.peer_info();
    let ucx = record.worker_address().get_entry("ucx").unwrap().unwrap();
    let ucx_alone = WorkerAddress::from_encoded(Bytes::from(
        rmp_serde::to_vec(&std::collections::BTreeMap::from([("ucx", ucx)])).unwrap(),
    ));
    let before = renewals_over_ucx();
    pair.consumer
        .velo
        .register_peer(record.with_worker_address(ucx_alone))
        .unwrap();
    let routes = pair.consumer.velo.peer_transports(owner_id).unwrap();
    assert_eq!(
        routes.iter().map(|key| key.as_str()).collect::<Vec<_>>(),
        ["ucx"],
        "the owner must be on UCX alone for this test"
    );

    wait_until(
        "five renewals reach the owner over UCX, or the owner reaps the lease",
        || async { renewals_over_ucx() >= before + 5 || reaped() > 0 },
        || {
            format!(
                "renewals={}, reaped={}",
                renewals_over_ucx() - before,
                reaped()
            )
        },
    )
    .await;
    let running = pair.consumer.velo.rdma_in_flight_transfers();
    let reaped_mid = reaped();

    gate.open();
    let (data, lease) = tokio::time::timeout(T, getter)
        .await
        .expect("the GET did not finish")
        .unwrap()
        .unwrap();
    assert_pattern(&data, payload.len());
    pair.consumer.velo.release(handle, lease).await.unwrap();
    shutdown(pair).await;
    assert!(running > 0, "test did not hold GET open");
    assert_eq!(
        reaped_mid, 0,
        "the owner reaped the lease of a GET that was still running"
    );
}
