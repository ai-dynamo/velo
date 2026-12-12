// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! The rendezvous RDMA path, end to end over `UCX_TLS=tcp`.
//!
//! Same code path as an RDMA lane with no hardware requirement, so this runs on
//! stock CI runners. It cannot see everything a real RDMA lane can, but it can
//! see every decision the read path makes: which path an attach takes, what
//! happens when a GET fails, and which hold keeps the bytes while a read runs.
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
//! * **Bad arena metadata.** `rendezvous::reader`'s tests read a place past
//!   the end of the cached arena and an arena of another incarnation. Each
//!   reads by chunks under the same attach.
//! * **The hold rules.** `rendezvous::store::holds`'s tests check each rule
//!   at the store: references, attaches, the sweep and receipts.
//!   `rendezvous::reader`'s tests check the reader's retries, renewals and
//!   cancellation against a fake NIC.
//! * **Wire skew.** The end-to-end half, an attach with no `rdma` key at
//!   all, is `an_attach_without_the_offer_field_is_answered_chunked` below.
//! * **The arena's teardown order.** `rdma::tests` checks it against the UCX
//!   progress thread's own log: the worker is destroyed before the arena is
//!   deregistered, and the pages stay mapped while a buffer cut from them
//!   lives.

#![cfg(all(target_os = "linux", feature = "ucx", feature = "test-helpers"))]

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use prometheus::Registry;
use velo::observability::VeloMetrics;
use velo::rendezvous::rdma::{RdmaConfig, RdmaError, RdmaPoolConfig, RdmaRendezvousConfig};
use velo::rendezvous::{RdmaGetGate, RdmaTestHook};
use velo::test_helpers::StagedHolds;
use velo::transports::ucx::UcxTransportBuilder;
use velo::*;

/// Generous ceiling for anything that should resolve promptly.
const T: Duration = Duration::from_secs(20);

/// The arena each node maps unless its test sizes one. The default, 64 MiB,
/// populated for every node of every test running in parallel, is memory the
/// tests do not need.
const TEST_ARENA: u64 = 8 << 20;

/// `config`, or the default, on a [`TEST_ARENA`] unless the test sized the
/// arena itself.
fn sized(config: Option<RdmaConfig>) -> RdmaConfig {
    let mut config = config.unwrap_or_default();
    if config.pool.arena_bytes == RdmaPoolConfig::default().arena_bytes {
        config.pool.arena_bytes = TEST_ARENA;
    }
    config
}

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
        Self::start_on(Velo::builder(), config).await
    }

    /// A node whose arena has room for one [`CUT`] and not two.
    async fn start_one_cut() -> Self {
        Self::start_on(
            Velo::builder().rdma_bounce_buffers(0),
            Some(one_cut_arena()),
        )
        .await
    }

    /// [`Node::start`], from `builder`.
    async fn start_on(builder: velo::VeloBuilder, config: Option<RdmaConfig>) -> Self {
        let transport = Arc::new(
            ucx_with_software_get()
                .build()
                .expect("build ucx transport"),
        );
        let registry = Registry::new();
        let metrics = Arc::new(VeloMetrics::register(&registry).expect("register metrics"));
        let velo = builder
            .metrics(metrics)
            .add_ucx_transport(transport)
            .rdma_config(sized(config))
            .build()
            .await
            .expect("build velo");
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
            .rdma_config(sized(None))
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
        Self::start_split_on(Velo::builder(), rdma_config).await
    }

    /// [`Node::start_split_with`], from `builder`.
    async fn start_split_on(builder: velo::VeloBuilder, rdma_config: Option<RdmaConfig>) -> Self {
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
        let velo = builder
            .metrics(metrics)
            .add_transport(tcp)
            .add_ucx_transport(ucx)
            .rdma_config(sized(rdma_config))
            .build()
            .await
            .expect("build velo");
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

    /// An owner whose arena has room for one [`CUT`] and not two.
    async fn with_one_cut_owner() -> Self {
        let owner = Node::start_one_cut().await;
        let consumer = Node::start(None).await;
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

/// Whether the owner has freed an anchor. Local, so it reflects the owner's
/// own state rather than a round trip that might race with it.
async fn slot_is_gone(node: &Node, handle: DataHandle) -> bool {
    node.velo.staged_payload_len(handle).is_none()
}

/// What holds `handle` at its owner `node`.
fn holds(node: &Node, handle: DataHandle) -> StagedHolds {
    node.velo
        .staged_holds(handle)
        .unwrap_or_else(|| panic!("{handle} is not staged"))
}

/// Whether `node` holds `handle` with this many attaches.
fn attaches(node: &Node, handle: DataHandle, count: usize) -> bool {
    node.velo
        .staged_holds(handle)
        .is_some_and(|held| held.attaches == count)
}

/// Stage `payload` on `node`. A node with RDMA on and room in its arena
/// stages it there.
fn stage(node: &Node, payload: &[u8]) -> DataAnchor {
    node.velo.data_anchor(Bytes::copy_from_slice(payload))
}

/// Drop `anchor` on a plain thread with no tokio runtime, the way an owner's
/// `Drop` would.
fn drop_outside_any_runtime(anchor: DataAnchor) {
    std::thread::spawn(move || {
        assert!(tokio::runtime::Handle::try_current().is_err());
        drop(anchor);
    })
    .join()
    .expect("the owner's thread");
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
            .wait_for_handler(owner.velo.instance_id(), "_rv_attach"),
    )
    .await
    .expect("owner handler list did not arrive")
    .expect("wait_for_handler");
    tokio::time::timeout(
        T,
        owner
            .velo
            .wait_for_handler(consumer.velo.instance_id(), "_rv_attach"),
    )
    .await
    .expect("consumer handler list did not arrive")
    .expect("wait_for_handler");
    // The renewal rides the same list. Waiting for it keeps a renewal test
    // from racing the handler-list broadcast.
    tokio::time::timeout(
        T,
        consumer
            .velo
            .wait_for_handler(owner.velo.instance_id(), "_rv_renew"),
    )
    .await
    .expect("owner renewal handler did not arrive")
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

/// An owner with the bytes in its arena and an offering consumer take the
/// RDMA path, and the bytes arrive intact at the threshold, well past it, and
/// at a size that is not a multiple of the 4 KiB suballocation granule or of
/// the chunk size.
#[tokio::test(flavor = "multi_thread")]
async fn pinned_owner_and_offering_consumer_take_the_rdma_path() {
    let pair = Pair::new().await;

    for len in [64 * 1024, 1024 * 1024, 300 * 1024 + 7] {
        let before_owner = pair.owner.path_count("ok");
        let before_consumer = pair.consumer.path_count("ok");

        let anchor = stage(&pair.owner, &pattern(len));
        let handle = anchor.handle();
        assert!(
            holds(&pair.owner, handle).in_arena,
            "the owner staged {len} B in plain memory"
        );

        let data = pair.consumer.velo.get(handle).bytes().await.expect("get");
        assert_pattern(&data, len);

        assert_eq!(
            pair.owner.path_count("ok"),
            before_owner + 1,
            "the owner did not answer {len} B with an arena place"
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

/// Test 23, a TCP-only peer. Its first read completes by chunks under one
/// attach, with no help from the caller.
///
/// Over tcp UCX has no GET in hardware. It can only emulate one in software,
/// and UCX 1.22 can abort the owner's process in that code when the puller
/// goes away, so velo does not use it. The first GET to the owner is refused,
/// and the consumer reads every byte by chunks under the attach it has. The
/// consumer then remembers the refusal for that owner and stops offering RDMA
/// to it, so a later read costs only the chunked path: no arena place, no
/// refused GET.
#[tokio::test(flavor = "multi_thread")]
async fn a_tcp_only_lane_moves_the_payload_chunked() {
    let pair = Pair::tcp_only().await;
    let len: usize = 1024 * 1024 + 7;
    let chunks = len.div_ceil(512 * 1024) as u64;

    let first = stage(&pair.owner, &pattern(len));
    let sent = outbound_frames(&pair.consumer);
    let data = pair
        .consumer
        .velo
        .get(first.handle())
        .bytes()
        .await
        .expect("first read");
    assert_pattern(&data, len);
    assert_eq!(
        pair.consumer.path_count("ok"),
        0,
        "a GET ran over the tcp lane"
    );
    assert_eq!(
        pair.consumer.path_count("get_failed"),
        1,
        "the refused GET did not fall back to chunks by itself"
    );
    assert_eq!(
        pair.owner.path_count("ok"),
        1,
        "the owner gave no arena place"
    );
    // The read waits for its done after a failed GET, so every call is out.
    assert_eq!(
        outbound_frames(&pair.consumer).0 - sent.0,
        1 + chunks + 1,
        "one attach, the pulls and one done: a second attach would show here"
    );

    let second = stage(&pair.owner, &pattern(len));
    let data = pair
        .consumer
        .velo
        .get(second.handle())
        .bytes()
        .await
        .expect("second read");
    assert_pattern(&data, len);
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
        "the owner gave the second attach an arena place"
    );
    assert_eq!(pair.owner.path_count("no_offer"), 1);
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

/// Wait until `node` has sent `frames` frames since `since`, and return the
/// frames and bytes it sent. A chunked read gives the caller its bytes before
/// its done leaves, so a count taken at once can miss the done.
async fn frames_after(node: &Node, since: (u64, u64), frames: u64) -> (u64, u64) {
    wait_until(
        "every call of the read and its answer went out",
        || async { outbound_frames(node).0 - since.0 >= frames },
        || format!("{} frames", outbound_frames(node).0 - since.0),
    )
    .await;
    let now = outbound_frames(node);
    (now.0 - since.0, now.1 - since.1)
}

/// `Message` frames that this node's `transport` took in.
fn inbound_messages(node: &Node, transport: &str) -> u64 {
    node.registry
        .gather()
        .iter()
        .filter(|family| family.name() == "velo_transport_frames_total")
        .flat_map(|family| family.get_metric())
        .filter(|metric| {
            [
                ("transport", transport),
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
}

/// What one read costs in velo frames, on the RDMA path over tcp (software
/// GET on) and on the chunked path a tcp-only lane takes now.
///
/// Counts, not timing. Each pair first reads one payload so the endpoints,
/// the cached arena and the consumer's refusal record are in place. The
/// second read is the one counted. The UCX messages of a software GET are not
/// velo frames, so they are not in these counts. The book's limitations
/// derive them.
#[tokio::test(flavor = "multi_thread")]
async fn the_cost_of_a_transfer_over_a_tcp_only_lane() {
    let len = 1024 * 1024 + 7;

    async fn counted(pair: &Pair, len: usize, frames: u64) -> ((u64, u64), (u64, u64)) {
        let mut cost = ((0, 0), (0, 0));
        for _ in 0..2 {
            let anchor = stage(&pair.owner, &pattern(len));
            let (c0, o0) = (
                outbound_frames(&pair.consumer),
                outbound_frames(&pair.owner),
            );
            let data = pair
                .consumer
                .velo
                .get(anchor.handle())
                .bytes()
                .await
                .expect("get");
            assert_pattern(&data, len);
            // Every call has one answer, so the owner sends as many frames.
            cost = (
                frames_after(&pair.consumer, c0, frames).await,
                frames_after(&pair.owner, o0, frames).await,
            );
        }
        cost
    }

    // The attach and the done, and their answers. The payload rides the GET.
    let rdma = Pair::new().await;
    let (rdma_consumer, rdma_owner) = counted(&rdma, len, 2).await;
    assert_eq!(rdma.consumer.path_count("ok"), 2, "the GET did not run");
    shutdown(rdma).await;

    // The attach, one pull and its 512 KiB answer per chunk, then the done:
    // three chunks for 1 MiB + 7 B.
    let chunks = len.div_ceil(512 * 1024) as u64;
    assert_eq!(chunks, 3);
    let chunked = Pair::tcp_only().await;
    let (chunked_consumer, chunked_owner) = counted(&chunked, len, 1 + chunks + 1).await;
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
    assert_eq!((rdma_consumer.0, rdma_owner.0), (2, 2));
    assert_eq!(
        (chunked_consumer.0, chunked_owner.0),
        (1 + chunks + 1, 1 + chunks + 1)
    );
    assert!(
        chunked_owner.1 >= len as u64,
        "the payload rides the owner's frames"
    );
    assert!(rdma_owner.1 < 1024, "the payload rode a velo frame");
}

// ---------------------------------------------------------------------------
// 2. Anchors in the arena: the chunked read, and the space they give back
// ---------------------------------------------------------------------------

/// An anchor in the arena serves the chunked path to a consumer that offers
/// no RDMA.
///
/// The length spans several chunks and is a multiple of neither a chunk nor a
/// granule, because the offset arithmetic of the last chunk is where an
/// off-by-one would live.
#[tokio::test(flavor = "multi_thread")]
async fn a_pinned_slot_serves_the_chunked_path() {
    let pair = Pair::with_incapable_consumer().await;

    const LEN: usize = 1_300 * 1024 + 11;
    let payload = pattern(LEN);
    let anchor = stage(&pair.owner, &payload);
    let handle = anchor.handle();
    let held = holds(&pair.owner, handle);
    assert!(held.in_arena, "the anchor was staged in the arena");
    assert_eq!(held.len, LEN as u64);

    let data = pair.consumer.velo.get(handle).bytes().await.expect("get");
    assert_eq!(
        &data[..],
        &payload[..],
        "the chunked read returned the wrong bytes"
    );
    assert_eq!(
        pair.owner.path_count("no_offer"),
        1,
        "a consumer with no registry must not have been offered the RDMA path"
    );
    assert_eq!(pair.owner.path_count("ok"), 0);

    drop(anchor);
    wait_until(
        "the dropped anchor is freed once the read's done arrives",
        || slot_is_gone(&pair.owner, handle),
        || format!("{:?}", pair.owner.velo.staged_holds(handle)),
    )
    .await;
    shutdown(pair).await;
}

/// An arena with room for one [`CUT`] and not two. Below a huge page, so it
/// is mapped at exactly this size when its node keeps no bounce buffers. A
/// reserve would grow the mapping past a huge page, and the rounding would
/// make room for a second cut.
const ONE_CUT_ARENA: u64 = 1 << 20;

/// More than half of [`ONE_CUT_ARENA`].
const CUT: usize = 768 * 1024;

/// A config whose arena has room for one [`CUT`] and not two, on a node
/// from [`Node::start_one_cut`].
fn one_cut_arena() -> RdmaConfig {
    RdmaConfig {
        pool: RdmaPoolConfig {
            arena_bytes: ONE_CUT_ARENA,
            ..RdmaPoolConfig::default()
        },
        ..RdmaConfig::default()
    }
}

/// Dropping a `DataAnchor` that no read holds frees it at once, and its
/// arena space with it, also on a thread with no runtime.
///
/// The arena does not grow, so an allocation as large as the anchor is
/// refused while the anchor lives, and fits once it is freed.
#[tokio::test(flavor = "multi_thread")]
async fn the_owner_call_gives_the_arena_space_back_at_once() {
    let node = Node::start_one_cut().await;
    let anchor = stage(&node, &pattern(CUT));
    let handle = anchor.handle();
    assert!(holds(&node, handle).in_arena);
    let refused = node.velo.alloc_pinned_writer(CUT).await;
    assert!(
        matches!(refused, Err(RdmaError::ArenaFull { .. })),
        "the anchor must hold its arena space; got {refused:?}"
    );

    drop_outside_any_runtime(anchor);

    assert!(
        slot_is_gone(&node, handle).await,
        "no reader, so freed at once"
    );
    node.velo
        .alloc_pinned_writer(CUT)
        .await
        .expect("the freed anchor's space must be reusable");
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
    let anchor = stage(&pair.owner, &payload);

    let data = pair
        .consumer
        .velo
        .get(anchor.handle())
        .bytes()
        .await
        .expect("get");
    assert_pattern(&data, payload.len());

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

/// An anchor in the arena under `rdma_min_bytes` is served chunked: at that
/// size the GET replaces a single `_rv_chunk` and does not pay for itself.
#[tokio::test(flavor = "multi_thread")]
async fn a_pinned_slot_below_the_threshold_is_answered_chunked() {
    let pair = Pair::new().await;

    let payload = pattern(8 * 1024); // well under the 64 KiB default
    let anchor = stage(&pair.owner, &payload);
    assert!(
        holds(&pair.owner, anchor.handle()).in_arena,
        "the owner should still stage it in the arena: the threshold is a read \
         decision, not a staging one"
    );

    let data = pair
        .consumer
        .velo
        .get(anchor.handle())
        .bytes()
        .await
        .expect("get");
    assert_pattern(&data, payload.len());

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

    // Owner switched off: it has an arena and a willing consumer, and still
    // answers chunked.
    let pair = Pair::with_configs(Some(off()), None).await;
    let payload = pattern(256 * 1024);
    let anchor = stage(&pair.owner, &payload);
    assert!(
        !holds(&pair.owner, anchor.handle()).in_arena,
        "a switched-off owner should not spend arena space on bytes only the \
         chunked path will serve"
    );
    let data = pair
        .consumer
        .velo
        .get(anchor.handle())
        .bytes()
        .await
        .expect("get");
    assert_pattern(&data, payload.len());
    // Two decisions, both recorded: the staging refused to spend arena space
    // on bytes only the chunked path would serve, and the attach refused an
    // arena place. Counting them apart is the point: an operator reading the
    // series wants to see the switch act at both.
    assert_eq!(
        pair.owner.path_count("kill_switch"),
        2,
        "expected the staging decision and the attach decision"
    );
    assert_eq!(pair.owner.path_count("ok"), 0);
    assert_eq!(pair.consumer.path_count("ok"), 0);
    shutdown(pair).await;

    // Consumer switched off: the owner has the bytes in its arena and would
    // serve them, but the attach carries no offer.
    let pair = Pair::with_configs(None, Some(off())).await;
    let anchor = stage(&pair.owner, &payload);
    assert!(holds(&pair.owner, anchor.handle()).in_arena);
    let data = pair
        .consumer
        .velo
        .get(anchor.handle())
        .bytes()
        .await
        .expect("get");
    assert_pattern(&data, payload.len());
    assert_eq!(pair.consumer.path_count("kill_switch"), 1);
    assert_eq!(pair.owner.path_count("no_offer"), 1);
    assert_eq!(pair.owner.path_count("ok"), 0);
    shutdown(pair).await;
}

/// An anchor in the arena answers an attach that has no `rdma` key at all
/// with chunks.
///
/// Hand-crafted JSON rather than a struct with the field set to `None`: the
/// claim being tested is that a *missing* field defaults to "no offer", and a
/// struct that serialises `"rdma":null` would not test it. The probe sends no
/// done, so its attach stays live, and a live attach holds a bounded drain to
/// its cutoff. The owner shuts down with a short budget.
#[tokio::test(flavor = "multi_thread")]
async fn an_attach_without_the_offer_field_is_answered_chunked() {
    let pair = Pair::new().await;

    let payload = pattern(512 * 1024);
    let anchor = stage(&pair.owner, &payload);
    assert!(holds(&pair.owner, anchor.handle()).in_arena);

    let old_wire = format!(
        r#"{{"handle":{}}}"#,
        serde_json::to_string(&anchor.handle()).expect("handle")
    );
    assert!(!old_wire.contains("rdma"), "the point of the test");

    // The streaming builder rather than `Velo::unary`: the public convenience
    // path refuses underscore-prefixed system handlers, and this test has to
    // put bytes on the wire that no current velo client would compose.
    let bytes: Bytes = pair
        .consumer
        .velo
        .messenger()
        .unary_streaming("_rv_attach")
        .raw_payload(Bytes::from(old_wire))
        .instance(pair.owner.velo.instance_id())
        .send()
        .await
        .expect("an attach with no offer field must still be answered");
    let answer: serde_json::Value = serde_json::from_slice(&bytes).expect("an answer");
    let grant = &answer["Ok"];
    assert_eq!(
        grant["len"].as_u64(),
        Some(payload.len() as u64),
        "{answer}"
    );
    assert_eq!(
        grant["place"], "Chunked",
        "an attach carrying no offer must never get an arena place: {answer}"
    );
    assert_eq!(pair.owner.path_count("no_offer"), 1);
    assert_eq!(pair.owner.path_count("ok"), 0);
    pair.consumer
        .velo
        .shutdown(ShutdownPolicy::Timeout(T))
        .await;
    pair.owner
        .velo
        .shutdown(ShutdownPolicy::Timeout(Duration::from_millis(200)))
        .await;
}

/// An attach timeout under the 1 s floor reaches the wire as the floor.
///
/// A reader renews at a share of the deadline it is told. Told nothing, or
/// nearly nothing, it would renew too late, and the owner would end the
/// attach while a GET still read its bytes. The owner raises the timeout as
/// it builds, and the deadline in the grant comes from the same number.
///
/// Read off the wire rather than inferred, because the wire value is the
/// whole claim. The ordinary read runs first, against its own anchor, so the
/// raised timeout has not quietly turned the path off.
#[tokio::test(flavor = "multi_thread")]
async fn a_sub_millisecond_attach_timeout_is_clamped_before_it_reaches_the_wire() {
    let owner = Node::start_on(
        Velo::builder().rendezvous_attach_timeout(Duration::from_micros(300)),
        None,
    )
    .await;
    let consumer = Node::start(None).await;
    connect(&owner, &consumer).await;
    let pair = Pair { owner, consumer };
    let payload = pattern(512 * 1024);

    let transferred = stage(&pair.owner, &payload);
    let data = pair
        .consumer
        .velo
        .get(transferred.handle())
        .bytes()
        .await
        .expect("get");
    assert_pattern(&data, payload.len());
    assert_eq!(pair.consumer.path_count("ok"), 1);

    let probed = stage(&pair.owner, &payload);
    let attach = format!(
        r#"{{"handle":{},"rdma":{{"backends":["ucx"]}}}}"#,
        serde_json::to_string(&probed.handle()).expect("handle")
    );
    let bytes: Bytes = pair
        .consumer
        .velo
        .messenger()
        .unary_streaming("_rv_attach")
        .raw_payload(Bytes::from(attach))
        .instance(pair.owner.velo.instance_id())
        .send()
        .await
        .expect("attach");
    let answer: serde_json::Value = serde_json::from_slice(&bytes).expect("an answer");
    assert!(
        answer["Ok"]["place"].get("Arena").is_some(),
        "expected an arena place for an anchor in the arena: {answer}"
    );
    let deadline_ms = answer["Ok"]["deadline_ms"]
        .as_u64()
        .unwrap_or_else(|| panic!("a grant with a deadline: {answer}"));
    assert!(
        (500..=1000).contains(&deadline_ms),
        "a 300 µs attach timeout must reach the wire as the 1 s floor, rounded \
         down; the grant says {deadline_ms} ms"
    );
    shutdown(pair).await;
}

// ---------------------------------------------------------------------------
// 4. The fallbacks
// ---------------------------------------------------------------------------

/// A failed GET reads every byte by chunks under the same attach.
///
/// One attach is the assertion that matters: the owner gave one arena place
/// and never answered an attach without an offer, and the consumer sent one
/// attach, the pulls and one done. A second attach would be a retry loop in
/// the making.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_get_falls_back_chunked_exactly_once() {
    let pair = Pair::new().await;

    let payload = pattern(768 * 1024);
    let anchor = stage(&pair.owner, &payload);
    arm_rdma_hook(&pair.consumer.velo, RdmaTestHook::FailGet);
    let sent = outbound_frames(&pair.consumer);

    let data = pair
        .consumer
        .velo
        .get(anchor.handle())
        .bytes()
        .await
        .expect("a failed GET must fall back, not surface");
    assert_pattern(&data, payload.len());

    assert_eq!(pair.consumer.path_count("get_failed"), 1);
    assert_eq!(pair.consumer.path_count("ok"), 0);
    assert_eq!(
        pair.owner.path_count("ok"),
        1,
        "the owner gave exactly one arena place"
    );
    assert_eq!(
        pair.owner.path_count("no_offer"),
        0,
        "the chunks must come under the same attach, not a second one"
    );
    // The read waits for its done after a failed GET, so every call is out:
    // the attach, two pulls for 768 KiB, and the done.
    assert_eq!(outbound_frames(&pair.consumer).0 - sent.0, 1 + 2 + 1);

    // And the next read is unaffected: the hook was one-shot.
    let anchor = stage(&pair.owner, &payload);
    let data = pair
        .consumer
        .velo
        .get(anchor.handle())
        .bytes()
        .await
        .expect("get");
    assert_pattern(&data, payload.len());
    assert_eq!(pair.consumer.path_count("ok"), 1);
    assert_eq!(pair.consumer.path_count("get_failed"), 1);

    shutdown(pair).await;
}

/// A full arena stages on the heap rather than failing the staging call, and
/// the payload is read chunked.
///
/// The arena does not grow. A caller holds all its room, so the owner counts
/// the staging as `pool_exhausted` and answers the read as `not_pinned`.
#[tokio::test(flavor = "multi_thread")]
async fn a_full_arena_stages_on_the_heap_and_is_read_chunked() {
    let pair = Pair::with_one_cut_owner().await;
    let _full = pair
        .owner
        .velo
        .alloc_pinned_writer(CUT)
        .await
        .expect("fill the arena");

    let payload = pattern(512 * 1024);
    let anchor = stage(&pair.owner, &payload);
    assert!(
        !holds(&pair.owner, anchor.handle()).in_arena,
        "a full arena must stage in plain memory"
    );
    assert_eq!(pair.owner.path_count("pool_exhausted"), 1);

    let data = pair
        .consumer
        .velo
        .get(anchor.handle())
        .bytes()
        .await
        .expect("get");
    assert_pattern(&data, payload.len());
    assert_eq!(pair.owner.path_count("not_pinned"), 1);
    assert_eq!(pair.consumer.path_count("ok"), 0);
    shutdown(pair).await;
}

// ---------------------------------------------------------------------------
// 6. Zero-copy destinations
// ---------------------------------------------------------------------------

/// `.pinned()` hands back the registered buffer the NIC wrote into.
#[tokio::test(flavor = "multi_thread")]
async fn a_pinned_read_returns_the_bytes_without_a_copy_out() {
    let pair = Pair::new().await;

    let payload = pattern(512 * 1024);
    let anchor = stage(&pair.owner, &payload);

    let buf = pair
        .consumer
        .velo
        .get(anchor.handle())
        .pinned()
        .await
        .expect("pinned");
    assert_eq!(buf.len(), payload.len());
    assert_eq!(&buf[..], &payload[..]);
    assert_eq!(pair.consumer.path_count("ok"), 1);

    drop(buf);
    shutdown(pair).await;
}

/// A remote `.pinned()` on an instance with no arena is refused with
/// `Destination` before any call to the owner. It once read the payload
/// chunked first and then failed with a message a caller could not match.
#[tokio::test(flavor = "multi_thread")]
async fn a_remote_pinned_read_without_an_arena_is_refused_before_any_call() {
    let pair = Pair::with_incapable_consumer().await;
    let anchor = stage(&pair.owner, &pattern(4096));
    let calls = inbound_messages(&pair.owner, "ucx");

    let err = pair
        .consumer
        .velo
        .get(anchor.handle())
        .pinned()
        .await
        .expect_err("the consumer has no arena");
    assert!(matches!(err, ReadError::Destination { .. }), "{err:#}");
    assert_eq!(
        inbound_messages(&pair.owner, "ucx"),
        calls,
        "the refused read called the owner"
    );
    shutdown(pair).await;
}

/// `write_into` a [`PinnedWriter`] lands the read in the caller's own
/// registered memory, with no copy at any point.
#[tokio::test(flavor = "multi_thread")]
async fn write_into_a_pinned_writer_takes_the_zero_copy_path() {
    let pair = Pair::new().await;

    let payload = pattern(768 * 1024);
    let anchor = stage(&pair.owner, &payload);

    let dest = pair
        .consumer
        .velo
        .alloc_pinned_writer(payload.len())
        .await
        .expect("a registered destination");
    let dest = pair
        .consumer
        .velo
        .get(anchor.handle())
        .write_into(dest)
        .await
        .expect("write_into");

    assert_eq!(dest.as_slice(), &payload[..]);
    assert_eq!(pair.consumer.path_count("ok"), 1);

    // A heap read still rides the RDMA path: the GET lands in an arena
    // buffer, and the bytes are copied out once.
    let plain = pair
        .consumer
        .velo
        .get(anchor.handle())
        .bytes()
        .await
        .expect("bytes");
    assert_eq!(&plain[..], &payload[..]);
    assert_eq!(
        pair.consumer.path_count("ok"),
        2,
        "a heap read should still ride the RDMA path, with one copy"
    );
    shutdown(pair).await;
}

/// Test 21. `write_into` refuses, before any call to the owner, a writer
/// from another instance's arena and a writer shorter than the handle. Each
/// refusal gives the writer back, and so does a read over its `max_len`.
///
/// Region ids are numbered per instance, so the first buffers of two
/// instances in one process have the same region id and offset. A GET into
/// a foreign writer's coordinates would land in this instance's own first
/// buffer, which holds 0xEE here. The short writer ends on a granule
/// boundary with a buffer of 0xAB after it, so a GET past its end would show
/// there.
#[tokio::test(flavor = "multi_thread")]
async fn write_into_refuses_a_writer_it_cannot_fill_before_any_call() {
    let pair = Pair::new().await;
    let other = Node::start(None).await;
    let len = 68 * 1024;
    let payload = pattern(len);
    let anchor = stage(&pair.owner, &payload);
    let handle = anchor.handle();

    let alloc = |node: &Node, len: usize| {
        let velo = node.velo.clone();
        async move {
            velo.alloc_pinned_writer(len)
                .await
                .expect("a writer from the arena")
        }
    };
    // First in each arena, so both sit at offset 0 of the same region id.
    let mut first = alloc(&pair.consumer, len).await.into_inner();
    first.fill(0xEE);
    let foreign = alloc(&other, len).await;
    let short = alloc(&pair.consumer, 64 * 1024).await;
    let mut sentinel = alloc(&pair.consumer, 4096).await.into_inner();
    sentinel.fill(0xAB);
    let calls = inbound_messages(&pair.owner, "ucx");

    let err = pair
        .consumer
        .velo
        .get(handle)
        .write_into(foreign)
        .await
        .expect_err("a writer from another instance");
    assert!(matches!(err.error, ReadError::Destination { .. }), "{err}");
    let foreign = err.writer.expect("the refusal gives the writer back");

    let err = pair
        .consumer
        .velo
        .get(handle)
        .write_into(short)
        .await
        .expect_err("a writer shorter than the handle");
    assert!(matches!(err.error, ReadError::Destination { .. }), "{err}");
    let short = err.writer.expect("the refusal gives the writer back");

    let fits = alloc(&pair.consumer, len).await;
    let err = pair
        .consumer
        .velo
        .get(handle)
        .max_len(len as u64 - 1)
        .write_into(fits)
        .await
        .expect_err("a read over its max_len");
    assert!(matches!(err.error, ReadError::TooLarge { .. }), "{err}");
    let fits = err.writer.expect("the refusal gives the writer back");

    assert_eq!(
        inbound_messages(&pair.owner, "ucx"),
        calls,
        "a refused read called the owner"
    );
    assert!(
        first.iter().all(|&b| b == 0xEE),
        "a GET landed in the first buffer"
    );
    assert!(
        sentinel.iter().all(|&b| b == 0xAB),
        "a GET ran past the short writer"
    );

    // The control: a writer from this arena that fits takes the read.
    let fits = pair
        .consumer
        .velo
        .get(handle)
        .write_into(fits)
        .await
        .expect("a writer that fits");
    assert_eq!(fits.as_slice(), &payload[..]);
    assert_eq!(pair.consumer.path_count("ok"), 1);

    drop((first, foreign, short, sentinel, fits));
    other.velo.shutdown(ShutdownPolicy::Timeout(T)).await;
    shutdown(pair).await;
}

/// A read still running at shutdown ends, and shutdown deregisters the arena
/// without waiting for it.
///
/// Teardown destroys the UCX worker before it deregisters the arena, so a GET
/// posted after that fails rather than reaching a destroyed worker, and the
/// read's buffer stays mapped until the read ends. `rdma::tests` checks that
/// order against the progress thread's own log. This test checks the outcome
/// end to end: shutdown returns, the arena is deregistered, and the read
/// ends.
///
/// The read waits before its GET for longer than the shutdown takes. It is
/// seen attached before the shutdown starts, so the shutdown cannot pass by
/// running before the read began.
#[tokio::test(flavor = "multi_thread")]
async fn a_transfer_alive_across_shutdown_ends_cleanly() {
    let pair = Pair::new().await;

    let payload = pattern(512 * 1024);
    let anchor = stage(&pair.owner, &payload);
    let handle = anchor.handle();
    arm_rdma_hook(
        &pair.consumer.velo,
        RdmaTestHook::SlowGet(Duration::from_millis(900)),
    );

    let consumer = pair.consumer.velo.clone();
    let read = tokio::spawn(async move { consumer.get(handle).pinned().await });
    wait_until(
        "the read attached",
        || async { attaches(&pair.owner, handle, 1) },
        || format!("{:?}", pair.owner.velo.staged_holds(handle)),
    )
    .await;

    pair.consumer
        .velo
        .shutdown(ShutdownPolicy::Timeout(Duration::from_secs(10)))
        .await;
    assert_eq!(
        pair.consumer.velo.rdma_registered_bytes(),
        0,
        "teardown must deregister the arena"
    );
    let ended = tokio::time::timeout(T, read)
        .await
        .expect("the read did not end after shutdown")
        .expect("the read's task panicked");
    match ended {
        Ok(buf) => assert_pattern(&buf, payload.len()),
        Err(err) => assert!(matches!(err, ReadError::Transport { .. }), "{err:#}"),
    }

    // The consumer left without its done, so the read's attach stays live,
    // and it would hold a bounded drain to its cutoff.
    pair.owner
        .velo
        .shutdown(ShutdownPolicy::Timeout(Duration::from_millis(200)))
        .await;
}

/// An anchor in the arena does not hold up shutdown, and the arena is
/// deregistered under it.
///
/// The anchor keeps its pages mapped until the store lets it go.
/// Deregistration does not wait for that, because teardown destroys the
/// worker first, so no GET can reach the anchor after it.
#[tokio::test(flavor = "multi_thread")]
async fn a_staged_pinned_slot_does_not_hold_up_shutdown() {
    let node = Node::start(None).await;
    let anchor = stage(&node, &pattern(256 * 1024));
    assert!(holds(&node, anchor.handle()).in_arena);

    let started = std::time::Instant::now();
    node.velo
        .shutdown(ShutdownPolicy::Timeout(Duration::from_secs(10)))
        .await;
    let took = started.elapsed();

    assert!(
        took < Duration::from_secs(5),
        "shutdown spent {took:?} waiting on a staged anchor"
    );
    assert_eq!(node.velo.rdma_registered_bytes(), 0);
    drop(anchor);
}

/// Dropping a pinned buffer returns its arena space.
///
/// The arena has room for one of these at a time and does not grow, so a
/// second live allocation is refused. The same allocation after a drop must
/// come out of the space the first one gave back: nothing else could satisfy
/// it.
#[tokio::test(flavor = "multi_thread")]
async fn dropping_a_pinned_buffer_returns_its_arena_space() {
    let node = Node::start_one_cut().await;
    assert!(
        node.velo.rdma_registered_bytes() >= ONE_CUT_ARENA,
        "the arena is charged at build"
    );

    let first = node
        .velo
        .alloc_pinned_writer(CUT)
        .await
        .expect("the first allocation fits");
    let refused = node.velo.alloc_pinned_writer(CUT).await;
    assert!(
        matches!(refused, Err(RdmaError::ArenaFull { .. })),
        "a second live allocation does not fit, and the arena must not grow; got {refused:?}"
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

/// A transparently staged payload rides the RDMA path from the first send.
///
/// The arena is mapped and registered at build, so the synchronous stager
/// inside the messenger's send cuts from it at once, with no warm-up.
#[tokio::test(flavor = "multi_thread")]
async fn transparent_staging_rides_the_rdma_path_from_the_first_send() {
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
        "the sender staged the payload in plain memory instead of the arena"
    );
    assert_eq!(
        pair.owner.path_count("ok"),
        1,
        "the receiver resolved the payload over the chunked path"
    );
    shutdown(pair).await;
}

/// A draining owner answers an anchor in its arena with chunks, never by
/// RDMA. Teardown destroys the owner's UCX worker, and a GET still running
/// then fails, so a draining owner serves chunks. The pulls are served,
/// because the anchor was staged before the drain.
#[tokio::test(flavor = "multi_thread")]
async fn a_draining_owner_answers_chunked() {
    let pair = Pair::new().await;
    let payload = pattern(1024 * 1024);
    let anchor = stage(&pair.owner, &payload);
    pair.owner.velo.begin_drain();

    let data = pair
        .consumer
        .velo
        .get(anchor.handle())
        .bytes()
        .await
        .expect("get");
    assert_pattern(&data, payload.len());

    assert_eq!(pair.owner.path_count("draining"), 1);
    assert_eq!(pair.owner.path_count("ok"), 0);
    assert_eq!(pair.consumer.path_count("ok"), 0);
    shutdown(pair).await;
}

/// `draining` counts only the attaches the drain changed. An anchor on the
/// heap is chunked whether or not the owner drains, so a draining owner still
/// records `not_pinned` for it. Counting it as `draining` would hide the
/// staging fact behind a passing one, the same disagreement the
/// `not_configured` label exists to avoid. A full arena puts the anchor on
/// the heap.
#[tokio::test(flavor = "multi_thread")]
async fn a_draining_owner_still_records_a_heap_staged_slot_as_not_pinned() {
    let pair = Pair::with_one_cut_owner().await;
    let _full = pair
        .owner
        .velo
        .alloc_pinned_writer(CUT)
        .await
        .expect("fill the arena");
    let payload = pattern(512 * 1024);
    let anchor = stage(&pair.owner, &payload);
    assert!(!holds(&pair.owner, anchor.handle()).in_arena);
    pair.owner.velo.begin_drain();

    let data = pair
        .consumer
        .velo
        .get(anchor.handle())
        .bytes()
        .await
        .expect("get");
    assert_pattern(&data, payload.len());

    assert_eq!(
        pair.owner.path_count("not_pinned"),
        1,
        "the heap anchor was not counted as not_pinned"
    );
    assert_eq!(
        pair.owner.path_count("draining"),
        0,
        "the drain was counted for an anchor it did not change"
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
            .rdma_arena_bytes(TEST_ARENA)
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

/// Even if a nonconforming owner answers an attach without an offer with an
/// arena place, the reader must not run a GET. It reads by chunks over the
/// named transport, under the same attach, and its done drops the
/// reference. The call's timeout is far past the wait, so a free inside the
/// wait is the done's, not the hand-off deadline's.
#[tokio::test(flavor = "multi_thread")]
async fn an_arena_place_for_an_attach_without_an_offer_is_read_by_chunks() {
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

    pair.owner
        .velo
        .arm_rdma_hook(RdmaTestHook::AnswerWithoutOffer);
    let before = pair.consumer.path_count("ok");
    let len = 600 * 1024;
    let reply = pair
        .owner
        .velo
        .unary("len")
        .unwrap()
        .raw_payload(Bytes::from(pattern(len)))
        .transport("tcp")
        .instance(receiver)
        .timeout(Duration::from_secs(3600))
        .send()
        .await
        .unwrap();
    assert_eq!(&reply[..], &len.to_le_bytes());
    assert_eq!(
        pair.consumer.path_count("ok") - before,
        0,
        "consumer ran an RDMA GET despite making no offer"
    );
    let active_slots = || -> u64 {
        pair.owner
            .registry
            .gather()
            .into_iter()
            .find(|f| f.name() == "velo_rendezvous_active_slots")
            .and_then(|f| f.get_metric().first().map(|m| m.get_gauge().value() as u64))
            .unwrap_or(0)
    };
    wait_until(
        "owner active_slots reaches 0",
        || async { active_slots() == 0 },
        || format!("active_slots={}", active_slots()),
    )
    .await;
    shutdown(pair).await;
}

/// The renewals of a slow RDMA GET on a named UCX route stay on UCX and
/// never go over the TCP primary. The owner's attaches live 2 s, so the
/// reader renews them several times while the GET waits 5 s.
#[tokio::test(flavor = "multi_thread")]
async fn a_named_fetch_renews_its_attach_on_the_named_transport() {
    let owner = Node::start_split_on(
        Velo::builder().rendezvous_attach_timeout(Duration::from_secs(2)),
        None,
    )
    .await;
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
        "renewals left the named UCX route onto TCP"
    );
    assert_eq!(pair.consumer.path_count("ok") - before_ok, 1);
    let messages = outbound_messages("ucx") - before_ucx;
    assert!(
        messages > 2,
        "expected an attach, a done, and at least one renewal on UCX, saw {messages} messages"
    );
    shutdown(pair).await;
}

/// A renewal leaves its pinned route when the owner is no longer on it.
///
/// An unnamed read pins the consumer's primary, TCP, and GETs over UCX. The
/// consumer then registers the owner again with its UCX endpoint alone. UCX
/// keeps the endpoint that the GET uses, and TCP no longer serves the owner.
/// A renewal that stayed on TCP failed before it was sent, the owner ended
/// the attach after one timeout, and the read failed though its bytes were
/// good. A renewal or a done whose route no longer serves the owner goes once
/// more with no route.
///
/// While the GET waits at its gate, the consumer sends the owner nothing but
/// renewals. The owner's attaches live 1 s, the floor, so the reader renews
/// about every 300 ms. The test waits for five `Message` frames on the
/// owner's UCX transport, which span more than one attach timeout. A build
/// without the fallback sends none, and the wait fails.
#[tokio::test(flavor = "multi_thread")]
async fn a_renewal_leaves_a_pinned_route_that_the_owner_lost() {
    let owner = Node::start_split_on(
        Velo::builder().rendezvous_attach_timeout(Duration::from_secs(1)),
        None,
    )
    .await;
    let consumer = Node::start_split().await;
    connect(&owner, &consumer).await;
    let pair = Pair { owner, consumer };
    let owner_id = pair.owner.velo.instance_id();
    let payload = pattern(512 * 1024);
    let anchor = stage(&pair.owner, &payload);
    let handle = anchor.handle();
    let gate = RdmaGetGate::default();
    arm_rdma_hook(&pair.consumer.velo, RdmaTestHook::HoldGet(gate.clone()));

    let consumer = pair.consumer.velo.clone();
    let read = tokio::spawn(async move { consumer.get(handle).bytes().await });
    wait_until(
        "the read attached",
        || async { attaches(&pair.owner, handle, 1) },
        || format!("{:?}", pair.owner.velo.staged_holds(handle)),
    )
    .await;

    let renewals_over_ucx = || inbound_messages(&pair.owner, "ucx");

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
        "five renewals reach the owner over UCX",
        || async { renewals_over_ucx() >= before + 5 },
        || format!("renewals={}", renewals_over_ucx() - before),
    )
    .await;

    gate.open();
    let data = tokio::time::timeout(T, read)
        .await
        .expect("the read did not finish")
        .unwrap()
        .expect("the read completes with its attach alive");
    assert_pattern(&data, payload.len());
    assert_eq!(pair.consumer.path_count("ok"), 1);
    shutdown(pair).await;
}

/// A handle whose length is not the anchor's is refused, and no GET is
/// posted. The owner checks the length before it answers with an arena
/// place, so a reader that overstated it could not read past the anchor into
/// memory staged for another. The wrong handle is made the way a peer would
/// make it: by editing the serde form.
#[tokio::test(flavor = "multi_thread")]
async fn a_handle_with_the_wrong_length_is_refused_before_any_get() {
    let pair = Pair::new().await;
    let payload = pattern(512 * 1024);
    let anchor = stage(&pair.owner, &payload);
    let handle = anchor.handle();
    assert!(holds(&pair.owner, handle).in_arena);
    let places = pair.owner.path_count("ok");
    let gets = pair.consumer.path_count("ok") + pair.consumer.path_count("get_failed");

    for len in [handle.len() - 1, handle.len() + 1, 0, u64::MAX] {
        let mut wire = serde_json::to_value(handle).expect("handle");
        wire["len"] = serde_json::json!(len);
        let wrong: DataHandle = serde_json::from_value(wire).expect("handle");
        let err = pair.consumer.velo.get(wrong).bytes().await.unwrap_err();
        assert!(matches!(err, ReadError::NotFound(_)), "len {len}: {err}");
    }
    assert_eq!(
        pair.owner.path_count("ok"),
        places,
        "the owner answered a wrong length with an arena place"
    );
    assert_eq!(
        pair.consumer.path_count("ok") + pair.consumer.path_count("get_failed"),
        gets,
        "the consumer posted a GET for a wrong length"
    );

    let data = pair.consumer.velo.get(handle).bytes().await.expect("get");
    assert_pattern(&data, payload.len());
    shutdown(pair).await;
}

/// Test 15. One reader's `take` leaves another reader's attach intact, and
/// that read completes with `Alive`. Once the owner and every reference let
/// go, the attach alone keeps the bytes and their arena space, and the
/// read's done frees both.
///
/// Reader A's GET waits at a gate on A's own node, so A holds its attach
/// while reader B, on a third node, takes the only reference. The owner's
/// arena has room for one payload, so a second allocation shows whether the
/// space is still held.
#[tokio::test(flavor = "multi_thread")]
async fn a_take_leaves_another_readers_attach_to_complete() {
    let pair = Pair::with_one_cut_owner().await;
    let taker = Node::start(None).await;
    connect(&pair.owner, &taker).await;
    let anchor = stage(&pair.owner, &pattern(CUT));
    let handle = anchor.handle();
    assert!(holds(&pair.owner, handle).in_arena);
    let owned = anchor.hand_off(T);
    drop_outside_any_runtime(anchor);

    let gate = RdmaGetGate::default();
    arm_rdma_hook(&pair.consumer.velo, RdmaTestHook::HoldGet(gate.clone()));
    let reader = pair.consumer.velo.clone();
    let read = tokio::spawn(async move { reader.get(handle).bytes().await });
    wait_until(
        "reader A attached",
        || async { attaches(&pair.owner, handle, 1) },
        || format!("{:?}", pair.owner.velo.staged_holds(handle)),
    )
    .await;

    let data = taker
        .velo
        .take(owned)
        .bytes()
        .await
        .expect("reader B's take");
    assert_pattern(&data, CUT);
    // B's read waited for its done, which dropped the reference.
    let held = holds(&pair.owner, handle);
    assert_eq!(
        (held.owner, held.refs, held.attaches),
        (false, 0, 1),
        "B's take must leave A's attach and nothing else"
    );
    let refused = pair.owner.velo.alloc_pinned_writer(CUT).await;
    assert!(
        matches!(refused, Err(RdmaError::ArenaFull { .. })),
        "A's attach must keep the arena space; got {refused:?}"
    );

    gate.open();
    let data = tokio::time::timeout(T, read)
        .await
        .expect("reader A did not finish")
        .unwrap()
        .expect("A's read completes with its attach alive");
    assert_pattern(&data, CUT);
    assert_eq!(pair.consumer.path_count("ok"), 1, "A's read did not GET");
    wait_until(
        "A's done frees the anchor",
        || slot_is_gone(&pair.owner, handle),
        || format!("{:?}", pair.owner.velo.staged_holds(handle)),
    )
    .await;
    pair.owner
        .velo
        .alloc_pinned_writer(CUT)
        .await
        .expect("the freed anchor's space must be reusable");
    taker.velo.shutdown(ShutdownPolicy::Timeout(T)).await;
    shutdown(pair).await;
}

/// A named read on the UCX transport, to an owner the reader has not
/// registered yet, takes the RDMA path when discovery is configured, as an
/// unnamed read does. The read discovers the owner before it builds its
/// RDMA offer. Before, only the attach discovered it, so the offer found no
/// owner, counted `no_offer`, and the first read went by chunks.
#[tokio::test(flavor = "multi_thread")]
async fn a_named_ucx_read_discovers_its_owner_before_the_rdma_offer() {
    struct Lookup(PeerInfo);
    impl velo::discovery::PeerDiscovery for Lookup {
        fn discover_by_worker_id(
            &self,
            _: velo::WorkerId,
        ) -> futures::future::BoxFuture<'_, anyhow::Result<PeerInfo>> {
            let info = self.0.clone();
            Box::pin(async move { Ok(info) })
        }
        fn discover_by_instance_id(
            &self,
            _: velo::InstanceId,
        ) -> futures::future::BoxFuture<'_, anyhow::Result<PeerInfo>> {
            let info = self.0.clone();
            Box::pin(async move { Ok(info) })
        }
    }

    let owner = Node::start_split().await;
    let payload = pattern(512 * 1024);
    let anchor = stage(&owner, &payload);
    let handle = anchor.handle();

    let unnamed = Node::start_split_on(
        Velo::builder().discovery(Arc::new(Lookup(owner.velo.peer_info()))),
        None,
    )
    .await;
    owner.velo.register_peer(unnamed.velo.peer_info()).unwrap();
    let got = unnamed.velo.get(handle).bytes().await.expect("unnamed get");
    assert_pattern(&got, payload.len());
    assert_eq!(unnamed.path_count("ok"), 1, "unnamed control must use RDMA");

    let named = Node::start_split_on(
        Velo::builder().discovery(Arc::new(Lookup(owner.velo.peer_info()))),
        None,
    )
    .await;
    owner.velo.register_peer(named.velo.peer_info()).unwrap();
    let got = named
        .velo
        .get(handle)
        .transport("ucx")
        .bytes()
        .await
        .expect("named ucx get");
    assert_pattern(&got, payload.len());
    let (ok, no_offer) = (named.path_count("ok"), named.path_count("no_offer"));

    drop(anchor);
    unnamed.velo.shutdown(ShutdownPolicy::Timeout(T)).await;
    named.velo.shutdown(ShutdownPolicy::Timeout(T)).await;
    owner.velo.shutdown(ShutdownPolicy::Timeout(T)).await;
    assert_eq!(
        (ok, no_offer),
        (1, 0),
        "named UCX read missed RDMA on first contact: ok={ok}, no_offer={no_offer}"
    );
}
