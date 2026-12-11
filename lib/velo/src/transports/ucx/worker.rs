// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! The UCX progress thread.
//!
//! One dedicated OS thread owns the `ucp_context` and a single
//! `UCS_THREAD_MODE_SINGLE` worker (lock-free even in an `--enable-mt` build;
//! the price is that every `ucp_*` call on the worker must happen on this
//! thread — enforced here by construction: the raw handles never leave
//! [`worker_main`]). Work arrives over a bounded command ring fed by the
//! per-peer [`AdmissionGate`](crate::transports::transport::AdmissionGate)s;
//! completions leave through UCX callbacks that resolve directly into velo's
//! channels, which wake tokio tasks from any thread.
//!
//! ## Ownership discipline (the async-ucx issue #1 fix)
//!
//! Every posted operation is **completion-owned**: exactly one
//! [`Arc<OpState>`] rides `ucp_request_param_t.user_data` into UCX, and the
//! send trampoline reclaims and drops it when the operation completes. The
//! buffers therefore live precisely as long as UCX may touch them, no future
//! owns them, and cancellation is not a concept the data path needs.
//! `ucp_am_send_nbx` has three mutually exclusive exits and exactly one of
//! them drops the Arc:
//!
//! 1. `NULL` — completed inline; the callback is *ignored even if set*, so the
//!    poster reclaims the Arc.
//! 2. request pointer — the trampoline fires exactly once, reclaims the Arc,
//!    and frees the request.
//! 3. error pointer — no callback; the poster reclaims and reports.
//!
//! Which exit a given send takes is non-monotonic in size and differs across
//! UCX versions — all three paths are always live.
//!
//! ## Wakeup protocol
//!
//! The loop drains the ring, progresses the worker to quiescence, then spins
//! for a short window before arming the worker and parking in `poll(2)` on
//! the wakeup fd. Submitters ring the [`Doorbell`] only when the loop is
//! parked (`armed == true`), because `ucp_worker_signal` costs ~1-3 µs while
//! a ring push costs ~100 ns. The park has a bounded timeout as a lost-wakeup
//! backstop.
//!
//! ## RMA ordering invariants
//!
//! The RMA path ([`super::rma`]) adds four rules that the rest of this module
//! is written to preserve. All UCX line references are to 1.22.0, the version
//! `ucx-rs` vendors.
//!
//! **No completion callback may enqueue onto the ring.** This thread is the
//! ring's only consumer and the ring is bounded, so a callback that blocks on a
//! full ring deadlocks the process. RMA completions therefore resolve a
//! `oneshot` (never blocks, safe from any thread) and hand the main-loop work
//! they generate — the region's in-flight decrement and the op's registry
//! removal — over through [`WorkerState::rma_completions`], mirroring the
//! `err_events` precedent that exists for exactly this handoff.
//!
//! **An unpacked `ucp_rkey_h` dies inside its operation's completion callback.**
//! UCX's documented rule is "destroy the rkey before the endpoint it was
//! unpacked on". The callback is the tightest point that satisfies it, and two
//! source facts make it safe rather than merely convenient:
//!
//! * `ucp_rkey_destroy` (`ucp_rkey.c:1134`) dereferences **no endpoint**. It
//!   releases each transport key through its `uct_component_h` — a context-level
//!   object — and returns the descriptor to `worker->rkey_mp`. The endpoint is
//!   not involved at all, so "before the endpoint" is satisfied by any call at
//!   all, and what actually has to outlive the rkey is the *worker*.
//! * On the close path the endpoint is alive anyway:
//!   `ucp_ep_close_nbx(FORCE)` → `ucp_ep_discard_lanes` →
//!   `ucp_worker_discard_tl_uct_ep` takes `ucp_ep_refcount_add(ucp_ep, discard)`
//!   (`ucp_worker.c:3775`), and `ucp_ep_delete` only deallocates at refcount
//!   zero, which is after the purge that drives these callbacks with
//!   `UCS_ERR_CANCELED`.
//!
//! The worker-lifetime requirement holds even on the one path where a callback
//! fires from *inside* `ucp_worker_destroy`: a FORCE close whose lane discard
//! has not finished is completed by `ucp_worker_discard_uct_ep_cleanup`, and
//! its completion purges the endpoint's requests, well before
//! `ucp_worker_destroy_mpools` tears down `rkey_mp` (`ucp_worker.c:2129`). So
//! the rkey outlives no endpoint and precedes no mpool, whichever path
//! completes it.
//!
//! What `ucp_worker_destroy` does **not** do is complete a GET on an endpoint
//! that was only flush-closed. Once a GET has a request id (over tcp, once its
//! request has gone to the owner), it waits in the endpoint's `proto_reqs`
//! list. Only `ucp_ep_reqs_purge` empties that list, and only a FORCE close or
//! an endpoint failure calls it. `ucp_worker_destroy_eps` purges the lanes'
//! pending queues and then deletes the endpoint, so such a GET's callback never
//! runs: its rkey, its request and its `RmaOpState` leak. That is why teardown
//! FORCE-closes every endpoint whose peer still has an RMA operation in flight
//! (see "What teardown does with an RMA operation in flight" below).
//!
//! **A parked unmap gates its region.** `Cmd::UnmapRegion` for a region with
//! operations in flight parks its reply in the region entry; from that moment
//! new `Cmd::RmaGet`s against the region are refused, and the reply resolves
//! from [`WorkerState::drain_rma_completions`] once the last operation lands.
//! Repeat unmaps attach as additional waiters rather than being refused, so a
//! caller that cancels and retries cannot be told a live, DMA-active region does
//! not exist. That drain runs on every pass, ungated by the ring being empty —
//! an awaited GET followed immediately by an unmap parks the unmap by
//! construction, and gating the drain would hold it there for as long as the
//! ring stayed busy. Teardown is the exception: there a parked unmap waits
//! until the worker is destroyed (see "Regions outlive the worker" below).
//!
//! **Every RMA reply resolves, including at teardown.** Unlike a frame send,
//! whose failure path is a fire-and-forget `on_error` callback, an RMA operation
//! has a caller `await`ing a `oneshot`. Teardown's in-flight drain is bounded
//! and may expire with operations outstanding, and `ucp_worker_destroy` does not
//! run user completion callbacks for them — so the senders would go to the grave
//! inside UCX's request bookkeeping and the callers would await forever.
//! [`WorkerState::rma_ops`] therefore keeps an `Arc` of every posted operation,
//! and teardown takes the reply out of each survivor and answers
//! `ShuttingDown`. The reply lives behind a `take`-able slot, which is what
//! makes double-resolution impossible if the callback later fires anyway.
//!
//! ## Software RMA is off
//!
//! Over a lane with no RMA in hardware, such as tcp, UCX emulates a GET: the
//! owner's progress thread serves the read. In UCX 1.22 the owner's process
//! aborts if the puller goes away during the reply (`ucs_fatal` in
//! `ucp_request_try_send`, or an assertion in `uct_tcp_ep_pending_purge`), and
//! a crashed puller reaches both. So [`init_ucx`] sets
//! `PROTO_EMULATION_ENABLE=n` unless the environment sets it, or a test asked
//! for software RMA.
//!
//! UCX selects the GET protocol per endpoint, so a GET still runs in hardware
//! where a lane can do it. Where none can, `ucp_proto_reconfig_progress`
//! aborts the request with `UCS_ERR_CANCELED` and leaves the endpoint up.
//! [`RmaOpState::refused`] tells that from a FORCE close and from a failed RC
//! queue pair, answers [`RmaError::NoNativeGet`], and records the peer's
//! incarnation in [`WorkerShared::no_native_get`]. The rendezvous consumer
//! reads that record and stops offering RDMA to the peer. The record lapses
//! when the peer's endpoint fails or the peer is unregistered.
//!
//! ## The idle-endpoint reaper (D9)
//!
//! [`UcxConfig::ep_idle_timeout`](super::transport::UcxConfig::ep_idle_timeout)
//! turns on a periodic scan that closes endpoints nothing has used for a while.
//! **Off by default**, per D9: closing an endpoint is
//! visible to the peer, and the ~14 ms of lazy wireup the next use pays back is
//! a real cost to trade against idle NIC resources. D9 also draws the line this
//! reaper sits on — memory registrations are evicted by *byte budget*, never by
//! a timer, because timer-evicting a registration whose key a peer still
//! holds is the stale-rkey hazard; endpoints are where an inactivity
//! timer is legitimate, because an endpoint is not something a peer holds a
//! reference to.
//!
//! Three rules, and they are the same three the rest of this module already
//! obeys:
//!
//! **It closes only where the other reapers close.** `reap_idle_eps` runs last
//! inside the `observed_empty` block of the loop, after `close_parked`,
//! `revalidate_eps` and `reap_failed_eps`. That placement is the use-after-free
//! guard, not a stylistic choice: `Cmd::PongTo` and `Cmd::ShuttingDownTo` carry
//! raw `ucp_ep_h` pointers, so an endpoint may be freed only once the ring has
//! been observed empty. Running last also means it only ever sees endpoints the
//! earlier passes decided to keep.
//!
//! **"In use" means idle in both directions, plus every operation in
//! flight.** An endpoint is idle only when no send posted on it is in flight,
//! no entry in [`WorkerState::rma_ops`] names its peer, and nothing has used it
//! for the timeout. Four sites record a use:
//!
//! * [`WorkerState::ensure_ep`], for everything **we** initiate — frame sends,
//!   ping probes, RMA GETs, eager wireup. Every path that resolves an endpoint
//!   by peer (`Send`, `Ping`, `EnsureEp`, `prepare_get`) goes through it, so
//!   there is one place that can forget to record a use. Replies are the
//!   exception: `PongTo` and `ShuttingDownTo` post on the endpoint the recv
//!   callback handed us, with `ep_sends: None`, add no stamp, and rely on the
//!   inbound stamp (see the reply paragraph below).
//! * [`WorkerState::stamp_inbound_use`], for every frame the **peer** sends.
//!   Each frame starts with the sender's incarnation (see [`SENDER_TAG_LEN`]),
//!   and the stamp goes to the endpoint whose peer blob carries that
//!   incarnation. Without it "idle" would mean "we have not sent", and a peer
//!   that only ever sends to us would have its endpoint reaped out from under
//!   its own traffic — repeatedly, since after each reap its Messages and
//!   pings to us are lost, silently, until keepalive (~20 s) fails its
//!   endpoint (see below). UCX's `reply_ep` cannot carry this: UCX sets it
//!   only for frames sent with `UCP_AM_SEND_FLAG_REPLY`, which velo sets on
//!   Messages and pings only, so a peer streaming Responses or Events back to
//!   us would go unseen. The receive callback hands senders to the main loop through
//!   [`SenderSightings`], which holds each sender once per pass; a pass with
//!   more distinct senders than it holds stamps every endpoint rather than
//!   lose one.
//! * [`OpState::stamp_ep_drained`], called from `send_trampoline` when the
//!   last send in flight on the endpoint completes. The endpoint's [`EpSends`]
//!   counts sends posted on it and not yet completed, and the reaper skips an
//!   endpoint while that count is not zero. The completion time then restarts
//!   the idle clock. Without that, a send slower than the timeout would be
//!   reaped the instant it completed.
//! * [`WorkerState::drain_rma_completions`], when an RMA operation completes.
//!   Its registry entry kept the endpoint open while it was outstanding, and
//!   the completion restarts the idle clock, for the same reason as a send's.
//!
//! The registry check is deliberately conservative in one direction: an
//! operation posted on a superseded endpoint still names its peer, so the
//! reaper declines to close the replacement while it is outstanding.
//!
//! **Why sends in flight are counted.** An admission stamp alone does not make
//! an endpoint busy for as long as its send takes. A first send between fresh
//! workers waits while the peer sets up its own endpoint back to us, inside the
//! peer's `ucp_worker_progress`. With many UCX workers in one process (parallel
//! UCX-module runs) the peer's progress loop that contained that step took
//! 526-573 ms, past the 500 ms floor, and a reaper that read only the stamp
//! FORCE-closed the endpoint under the send, losing the frame. The count
//! follows `post_am`'s three exits: taken before the post, released on the
//! inline and synchronous-failure exits, and released in `send_trampoline` for
//! the asynchronous one. Only that last release reads the clock, and only when
//! the count falls to zero. The count exists only with the reaper on, so with
//! the reaper off (the default) a send pays only two `None` checks, plus one
//! clock read per `ucp_ep_create`. A send that never completes holds its
//! endpoint open until UCX fails the endpoint, which is the conservative
//! direction.
//!
//! The per-send cost is below what can be measured. `bench_am_send` (in the
//! tests) on a GB200 node, release build, 6 runs of each, alternating between
//! the code without the count and with it: with the reaper on, the burst cost
//! and the round-trip p50 and p99 moved +1.0% to +2.9%. With the reaper off,
//! where the change adds only two `None` checks, the same runs moved -5.8% to
//! -21.5%. The noise of this benchmark is therefore at least ±6%.
//!
//! Replies posted on a reply endpoint (`Cmd::PongTo`, `Cmd::ShuttingDownTo`)
//! carry no count, because they do not go through `ensure_ep`. UCX can hand
//! the receive callback the very endpoint we own to that peer (it did in every
//! measurement over the tcp lane), so such a reply can ride an endpoint the
//! reaper tracks without counting on it. The window is covered anyway: the
//! inbound frame that caused the reply stamps our endpoint to its sender, by
//! incarnation, in `stamp_inbound_use` in the same pass, before the scan, with
//! the clock read after the progress loop. The reply is posted in the flush
//! drain just after that read, so the endpoint cannot be closed until one
//! timeout, less the length of that drain, after the reply is posted. If the
//! reply endpoint is not one we own, the reaper never closes it. Either way
//! nothing depends on which pointer UCX hands out.
//!
//! **Endpoint creation is not idle time.** `last_used` is stamped from
//! [`WorkerState::now`], and `ensure_ep` advances that clock after
//! `ucp_ep_create`. The call was measured at 630 ms (median of 31 creates in
//! one process), past the floor. An endpoint with no send on it, such as an
//! eager one, has only this stamp to keep it open.
//!
//! **Setup is not idle time.** An endpoint is set up once a frame from its
//! peer has arrived, not when our own `ucp_ep_create` returns. The peer's
//! first frame to us waits for the peer's own `ucp_ep_create`, and under load
//! that took 630-1250 ms, past the 500 ms floor: a reaper that counted that
//! wait as idle time closed the endpoint before the peer could answer, and the
//! peer's next Messages were lost. So the scan skips an endpoint whose peer
//! has not sent since it was created ([`EpEntry::set_up`]).
//!
//! Setup has a bound, [`EP_SETUP_BOUND`], so a peer that never sends to us,
//! or that died during setup, does not hold an endpoint open forever. After
//! the bound the endpoint is judged on its last use like any other, so an
//! endpoint already idle for the timeout is closed at the next scan. velo has
//! no connect or wireup deadline of its own to reuse, and UCX keepalive is not
//! one: it fails an endpoint whose peer has gone, which the failed-endpoint
//! reaper then closes, but it does nothing for a live peer that does not
//! send. The bound costs only that: an endpoint to a peer that never sends to
//! us, such as one used only for GETs, is closed up to one bound later than
//! its idle timeout alone would close it.
//!
//! **When a use is stamped.** With the reaper on, [`WorkerState::now`] is read
//! at the top of each loop pass, again after the progress loop, and after each
//! `ucp_ep_create`. A command in either drain is stamped with the read taken
//! before that drain began, or with a later read if a `ucp_ep_create` earlier
//! in the same drain advanced the clock. Either way its stamp is early by at
//! most the time the drain spent on earlier commands (at most `DRAIN_BUDGET`
//! commands in the first drain, `channel_capacity + DRAIN_BUDGET` in the flush
//! drain). An inbound frame, `EpSends::drained_at`, and an RMA completion that
//! ran inside the progress loop are late, never early.
//! The scan closes an endpoint when the scan clock is more than one timeout
//! past [`EpEntry::last_activity`] (the later of the stamp and `drained_at`),
//! no send is in flight on it, and no RMA operation names its peer. The scan
//! runs once a scan period, and on an idle worker a due scan runs at most one
//! [`PARK_MS`] late. A long pass on a busy worker delays it further.
//!
//! **FORCE, like every other close from the main loop.** `close_ep_raw` frees
//! the leaked `ErrArg` the moment the close is issued, a discipline established
//! for FORCE closes (UCX will not call the handler after a FORCE close is
//! issued). A flush-mode close would need teardown Phase A's deferred free
//! instead, and would hang on exactly the peer an idle endpoint is most likely
//! to belong to — one that has gone away. A candidate has no RMA operation and
//! no counted send in flight; the one thing FORCE can still cancel is an
//! uncounted reply (see the reply paragraph above).
//!
//! **What the peer pays.** Closing an endpoint is not a local act. UCX pairs
//! endpoints by remote worker, so velo's REPLY-flagged Active Messages cause a
//! matching endpoint to exist on the peer, and the peer's own `ucp_ep_create`
//! back to us is matched onto *that* connection rather than building a fresh
//! one. After a reap the peer's next REPLY-flagged frame to us is dropped. Its
//! next Message is admitted and silently lost (measured). By the same inferred
//! mechanism, its next ping gets no Pong, so its `check_health` returns
//! `Timeout` (or `ConnectionFailed` if keepalive fails the endpoint while the
//! probe is waiting). Its Responses and Events still arrive (measured: 8 of 8
//! arrived in every recorded run). Acks carry no REPLY flag either, so the same
//! is expected, but it was not measured. Why: per the UCX source, a
//! REPLY-flagged frame carries an endpoint id for the reply path, and a frame
//! whose endpoint id no longer resolves is dropped. That is inferred from the
//! source and a measurement, not proven. UCX keepalive (~20 s by default) then
//! declares the peer's endpoint failed, and the frame after that takes velo's
//! existing failed-connection path and arrives. So after each reap the peer's
//! Messages and pings to us are lost, silently, until keepalive (~20 s) fails
//! its endpoint; the first loss is a Message with no error, or a ping that
//! times out. Re-sending does not help (measured by hand;
//! `reaping_disrupts_the_peers_path_back` asserts only that the first frame
//! does not arrive). The disruption lasts up to a keepalive interval per reaped
//! endpoint and heals itself. Both close modes were measured by hand and behave
//! identically, so FORCE is kept for the reasons above.
//! `reaping_disrupts_the_peers_path_back` pins the FORCE case. The
//! operator-facing version is on
//! [`UcxTransportBuilder::ep_idle_timeout`](super::transport::UcxTransportBuilder::ep_idle_timeout).
//! This is the concrete cost D9 deferred ("connection-pool policy revisited
//! later") and the sharpest reason the knob is off.
//!
//! Recreation on *our* side is transparent and needs no extra machinery: the peer stays in
//! `WorkerShared::peers` with its incarnation intact, so the next `ensure_ep`
//! finds no entry and creates a fresh endpoint from the stored blob. The
//! submit-side `ConnHandle`/`AdmissionGate` is deliberately left alone — unlike
//! `reap_failed_connection`, an idle close is not a failure, and frames queued
//! behind a gate belong to a connection that is still perfectly good. They reach
//! the ring later and wire an endpoint up again on the way.
//!
//! ## Regions outlive the worker
//!
//! Teardown unmaps no region before `ucp_worker_destroy`. A peer's GET reads
//! a region through the owner's NIC, so the owner's counters never see it,
//! and an unmap while the worker runs can pull memory out from under that
//! GET. Once the worker is destroyed, no GET can be served. So teardown
//! destroys the worker, then unmaps every region through the context, which
//! is still alive, then calls `ucp_cleanup`. Each region's
//! [`RegionKeepalive`] is dropped only after its unmap succeeds, so the memory
//! under it lives at least that long. Over tcp,
//! `a_region_unmaps_after_its_worker_is_destroyed` shows that UCX accepts the
//! late unmap, and `teardown_unmaps_a_region_after_the_worker_and_lets_its_memory_go`
//! checks the order. On InfiniBand the order is not checked yet.
//!
//! ## What teardown does with an RMA operation in flight
//!
//! Teardown first gives RMA operations a bounded time ([`RMA_DRAIN`]) to finish while
//! every endpoint is still open, so a GET that is only slow still answers
//! `Ok`. An endpoint whose peer still has an operation after that is
//! FORCE-closed, not flush-closed. A flush close would wait for the operation,
//! and nothing could cancel it afterwards: a FORCE close of an endpoint
//! already closed is refused at the `UCP_EP_FLAG_CLOSED` guard
//! (`ucp_ep.c:2221`) and returns `UCS_ERR_NOT_CONNECTED`, with no second
//! discard and no purge. The FORCE close discards the lanes and then purges
//! `proto_reqs` with `UCS_ERR_CANCELED`, so the callback runs: the caller is
//! answered `RmaError::Ucx`, and the rkey is destroyed while the worker exists.
//!
//! The purge runs when the lane discard completes, which takes progress. The
//! in-flight drain below gives it that. Over tcp the discard completes at once
//! (`shutdown_cancels_a_get_its_peer_stopped_answering`). A discard that does
//! not complete within that drain is completed inside `ucp_worker_destroy`,
//! while the destination is still registered. The caller is answered either
//! way, by `abandon_rma_ops`. The caller's hold on the destination outlives
//! that answer: the callback lets it go, or teardown does once
//! `ucp_worker_destroy` has returned.
//!
//! The owner of the memory is the other half, and velo cannot protect it. Over
//! tcp a GET is emulated in software: the owner serves the request by sending
//! the data back. If the puller goes away in the middle, UCX 1.22 can abort
//! the owner's process: `ucp_request_try_send` calls `ucs_fatal` when the
//! owner reads the request only after the puller is gone
//! (`an_owner_survives_a_puller_that_vanishes_mid_get`, ignored for that
//! reason), and `uct_tcp_ep_pending_purge` fails an assertion when UCX
//! discards the failed endpoint with replies still queued on it. A puller that
//! crashes reaches both too.

use std::collections::HashMap;
use std::mem::MaybeUninit;
use std::os::raw::{c_int, c_void};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use bytes::Bytes;
use dashmap::DashMap;
use tracing::{debug, warn};
use ucx_rs::{decode_status_ptr, status_string, sys};
use velo_ext::{AdmitOutcome, InstanceId, MessageType, TransportAdapter, TransportErrorHandler};

use super::address::{AM_ID_BASE, AM_KIND_COUNT, AM_KIND_PING, AM_KIND_PONG, UcxEndpoint};
use super::clock::ReaperClock;
use super::ring::{CommandReceiver, CommandSender};
use super::rma::{
    MAX_PACKED_RKEY, MappedRegion, RKEY_UNPACK_PAD, RmaError, RmaGetRequest, validate_packed_rkey,
};
use super::transport::UcxConfig;

/// One message staged for the progress thread.
pub(crate) struct SendTask {
    pub peer: InstanceId,
    pub permit: Option<tokio::sync::OwnedSemaphorePermit>,
    pub msg_type: MessageType,
    pub header: Bytes,
    pub payload: Bytes,
    pub on_error: Arc<dyn TransportErrorHandler>,
}

impl SendTask {
    pub(crate) fn fail(self, why: impl Into<String>) {
        self.on_error
            .on_error(self.header, self.payload, why.into());
    }
}

/// Commands accepted by the progress thread.
pub(crate) enum Cmd {
    Send(SendTask),
    /// Health probe: send a ping AM carrying `token`; the pong resolves the
    /// matching entry in [`WorkerShared::pending_pings`].
    Ping {
        peer: InstanceId,
        token: u64,
    },
    /// Reply to a ping received from `reply_ep` (a raw `ucp_ep_h` owned by
    /// this worker, provided by UCX for the REPLY-flagged inbound AM).
    PongTo {
        reply_ep: usize,
        token: u64,
    },
    /// Echo a request header back as `ShuttingDown` while draining.
    ShuttingDownTo {
        reply_ep: usize,
        header: Bytes,
    },
    /// Register `[ptr, ptr + len)` for RMA under `region_id` and pack a remote
    /// key for it. `region_id` is minted by the submitter so the reply needs no
    /// correlation table.
    MapRegion {
        ptr: usize,
        len: usize,
        region_id: u64,
        /// Held by the progress thread until the region is unmapped. See
        /// [`RegionKeepalive`].
        keepalive: RegionKeepalive,
        reply: tokio::sync::oneshot::Sender<Result<MappedRegion, RmaError>>,
    },
    /// Deregister a region once it has no local RMA operation left.
    UnmapRegion {
        region_id: u64,
        reply: tokio::sync::oneshot::Sender<Result<(), RmaError>>,
    },
    /// Pull remote memory into a previously mapped local region. Boxed:
    /// the ring's slot is as big as its largest command, and every frame
    /// send pays for the slot.
    RmaGet(Box<RmaGetCmd>),
    /// Answer the generation of the endpoint to `peer`, made now if there is
    /// none. See [`RdmaEndpoint::endpoint`](super::rma::RdmaEndpoint::endpoint).
    RmaEndpoint {
        peer: InstanceId,
        incarnation: u64,
        reply: tokio::sync::oneshot::Sender<Result<u64, RmaError>>,
    },
    /// Wire an endpoint up now rather than at first use
    /// ([`UcxConfig::eager_endpoints`](super::transport::UcxConfig::eager_endpoints)).
    ///
    /// Deliberately reply-less. There is nothing for a caller to do with the
    /// outcome: a failure here is retried transparently by the next real use,
    /// and `register()` — the only submitter — is synchronous and cannot await
    /// one anyway. It is a hint, and the progress thread is free to drop it.
    EnsureEp {
        peer: InstanceId,
    },
    Shutdown,
}

impl Cmd {
    /// Answer a command that will never be executed because the progress thread
    /// is going away. Every reply channel must be resolved rather than dropped:
    /// a dropped `oneshot` reaches the caller as `ChannelClosed`, which is a
    /// worse diagnosis than the truth.
    pub(crate) fn refuse_for_shutdown(self) {
        match self {
            Cmd::Send(task) => task.fail("ucx transport shutting down"),
            Cmd::MapRegion { reply, .. } => {
                let _ = reply.send(Err(RmaError::ShuttingDown));
            }
            Cmd::UnmapRegion { reply, .. } => {
                let _ = reply.send(Err(RmaError::ShuttingDown));
            }
            Cmd::RmaGet(cmd) => {
                // Nothing was posted, so the hold goes before the answer.
                let RmaGetCmd { hold, reply, .. } = *cmd;
                drop(hold);
                let _ = reply.send(Err(RmaError::ShuttingDown));
            }
            Cmd::RmaEndpoint { reply, .. } => {
                let _ = reply.send(Err(RmaError::ShuttingDown));
            }
            Cmd::Ping { .. }
            | Cmd::PongTo { .. }
            | Cmd::ShuttingDownTo { .. }
            | Cmd::EnsureEp { .. }
            | Cmd::Shutdown => {}
        }
    }
}

/// A GET on its way to the progress thread.
pub(crate) struct RmaGetCmd {
    pub req: RmaGetRequest,
    /// The caller's hold on the destination. See
    /// [`RdmaEndpoint::get`](super::rma::RdmaEndpoint::get).
    pub hold: RegionKeepalive,
    pub reply: tokio::sync::oneshot::Sender<Result<(), RmaError>>,
}

/// Wakes the parked progress thread. See the module docs for the protocol.
pub(crate) struct Doorbell {
    /// True while the progress thread is (about to be) parked on the wakeup
    /// fd. Submitters that observe `false` skip the signal entirely.
    armed: AtomicBool,
    /// The raw `ucp_worker_h` as usize, or 0 once the worker is being
    /// destroyed. `ucp_worker_signal` is documented safe from any thread; the
    /// mutex exists only to make "signal" and "destroy" mutually exclusive.
    worker: Mutex<usize>,
}

impl Doorbell {
    pub fn new() -> Self {
        Self {
            armed: AtomicBool::new(false),
            worker: Mutex::new(0),
        }
    }

    /// Called by submitters after pushing to the ring.
    pub fn ring(&self) {
        if self.armed.swap(false, Ordering::AcqRel) {
            let guard = self.worker.lock().unwrap_or_else(|e| e.into_inner());
            let raw = *guard;
            if raw != 0 {
                // SAFETY: non-zero means worker_main has not reached destroy;
                // destroy zeroes this field under the same mutex first.
                unsafe { sys::ucp_worker_signal(raw as sys::ucp_worker_h) };
            }
        }
    }

    /// Signal regardless of the armed flag. Used for shutdown, where a lost
    /// wakeup means a hung `join()`; a spurious signal to a non-parked worker
    /// is harmless (the next `ucp_worker_arm` returns BUSY and the loop
    /// continues).
    pub fn ring_force(&self) {
        self.armed.store(false, Ordering::Release);
        let guard = self.worker.lock().unwrap_or_else(|e| e.into_inner());
        let raw = *guard;
        if raw != 0 {
            // SAFETY: as in `ring` — the handle is zeroed under this mutex
            // before the worker is destroyed.
            unsafe { sys::ucp_worker_signal(raw as sys::ucp_worker_h) };
        }
    }

    fn arm(&self) {
        self.armed.store(true, Ordering::Release);
    }

    fn disarm(&self) {
        self.armed.store(false, Ordering::Release);
    }

    fn install(&self, worker: sys::ucp_worker_h) {
        *self.worker.lock().unwrap_or_else(|e| e.into_inner()) = worker as usize;
    }

    fn retire(&self) {
        *self.worker.lock().unwrap_or_else(|e| e.into_inner()) = 0;
    }
}

/// State shared between the transport (any thread) and the progress thread.
pub(crate) struct WorkerShared {
    pub ring_tx: CommandSender,
    pub doorbell: Arc<Doorbell>,
    /// Peers registered via `Transport::register`, keyed by instance.
    pub peers: Arc<DashMap<InstanceId, UcxEndpoint>>,
    /// Outstanding health probes, resolved by the pong recv trampoline.
    pub pending_pings: Arc<DashMap<u64, tokio::sync::oneshot::Sender<()>>>,
    /// Peers whose endpoint hit a transport-level error; consulted by
    /// `check_health` and cleared when a fresh endpoint is established.
    pub failed_peers: Arc<DashMap<InstanceId, ()>>,
    /// Peers this worker cannot GET from without software emulation, with the
    /// incarnation whose endpoint refused the GET.
    ///
    /// Written by [`RmaOpState::complete`] when UCX refuses a GET for want of
    /// a native protocol (see "Software RMA is off" in the module docs). Read
    /// by the rendezvous consumer, which then does not offer RDMA to that
    /// peer. The incarnation makes the entry lapse when the peer re-registers:
    /// a new process may be reachable over a lane that has GET in hardware.
    pub no_native_get: Arc<DashMap<InstanceId, u64>>,
    /// Operations posted with a request outstanding (exit 2). Drained before
    /// worker destruction.
    pub inflight_ops: Arc<AtomicUsize>,
    /// Set by `shutdown()`. The ring alone cannot carry the exit signal: the
    /// progress thread itself holds ring senders (via this struct and the AM
    /// recv contexts), so `Disconnected` is unreachable, and a full ring can
    /// drop a `try_send(Cmd::Shutdown)`.
    pub shutdown_requested: Arc<AtomicBool>,
    /// Bumped by every `register()` and `unregister()`. The progress thread
    /// revalidates its cached endpoints against the peers map when this
    /// moves, so a re-registered peer (new incarnation) gets a fresh endpoint
    /// instead of AMs on the stale one, and an unregistered peer's endpoint
    /// is closed.
    pub reg_epoch: Arc<AtomicU64>,
    /// Regions currently held by `ucp_mem_map`. Maintained by the progress
    /// thread only; readable from anywhere as a gauge. The
    /// `rdma_registered_bytes` metric reads from here, and the tests assert it
    /// returns to zero — a non-zero value after every region has been accounted
    /// for is a leaked registration, the failure this whole module guards.
    pub live_regions: Arc<AtomicUsize>,
    /// Unpacked `ucp_rkey_h`s not yet destroyed. Same discipline: incremented
    /// after `ucp_ep_rkey_unpack`, decremented at the single `ucp_rkey_destroy`
    /// call site, asserted back to zero by the tests. Signed because a negative
    /// value would mean a double destroy, which is worth seeing rather than
    /// wrapping.
    pub live_rkeys: Arc<AtomicI64>,
    /// Endpoints the progress thread has created and not yet issued a close
    /// for.
    ///
    /// Counts **endpoints, not peers**: `ensure_ep`'s replacement path parks the
    /// superseded endpoint instead of closing it inside a ring drain, so one
    /// re-registered peer transiently shows two. Maintained on the progress
    /// thread; readable from anywhere as a gauge, and what the idle reaper's
    /// tests observe.
    pub eps_open: Arc<AtomicUsize>,
    /// Inbound frames whose sender matched an endpoint this worker owns, so the
    /// idle reaper's freshness stamp was refreshed by traffic *from* the peer.
    /// `an_inbound_frame_refreshes_the_endpoint_to_its_sender` reads it.
    pub eps_stamped_inbound: Arc<AtomicU64>,
    /// Inbound frames whose sender matched no endpoint this worker owns:
    /// routine for a peer we have never sent to.
    pub eps_inbound_unmatched: Arc<AtomicU64>,
    /// Endpoints closed by the idle reaper, cumulative.
    ///
    /// # Why this is not a Prometheus series
    ///
    /// A transport's only metrics surface is `TransportObservability`, which
    /// lives in `velo-ext` and is closed to this phase — a new trait method is a
    /// coordinated breaking change for every out-of-tree implementor. The other
    /// route, `VeloMetrics`, is not reachable from here either: nothing hands a
    /// transport one, and the seams that could carry it (`velo-ext`, or the
    /// `RdmaBackend` trait D12 keeps backend-agnostic) are both places a
    /// UCX-specific endpoint count has no business appearing. That is the same
    /// argument `VeloMetrics::add_rdma_live_region` already makes for the
    /// unpacked-rkey count. So: a counter, a `debug!` per close, and no series.
    pub eps_closed_idle: Arc<AtomicU64>,
    /// Sender incarnations observed by the AM recv trampoline, awaiting the
    /// main loop's freshness stamps.
    pub senders: Arc<SenderSightings>,
    /// This worker's incarnation, as published in its blob. Every frame it
    /// sends starts with it, so the receiver knows which endpoint to stamp.
    pub incarnation: u64,
    /// Written once by `Transport::set_observability`, read by both the
    /// transport (any thread) and the AM receive callback.
    ///
    /// It lives here rather than on `UcxTransport` because the receive
    /// callback runs on the progress thread and reaches only this struct — and
    /// because a `OnceLock` read is a plain atomic load, which is what makes it
    /// usable there at all. A `Mutex` would put a lock on the AM callback path.
    /// The runtime always calls `set_observability` before `start()` (see
    /// `Transport::set_observability`'s rustdoc in `velo-ext`), but that
    /// guarantee does not reach this callback: the progress thread is not one
    /// the runtime otherwise synchronizes with, so the callback reads the
    /// slot per frame rather than capture the handle once at `start()`.
    pub metrics: OnceLock<Arc<dyn velo_ext::TransportObservability>>,
    /// The idle reaper's clock. No fields in a normal build; see
    /// [`ReaperClock`].
    pub reaper_clock: ReaperClock,
    /// Test seam: while set, the receive callback records when each sender's
    /// last frame arrived, in `last_inbound`, on the reaper's clock.
    #[cfg(test)]
    pub track_inbound: AtomicBool,
    /// Test seam: when each sender's last frame arrived, by incarnation.
    #[cfg(test)]
    pub last_inbound: parking_lot::Mutex<HashMap<u64, Instant>>,
    /// Test seam: idle reaps of an endpoint whose peer sent a frame within
    /// the timeout. The reaper must never do this, at any load; see
    /// [`WorkerState::reap_idle_eps`].
    #[cfg(test)]
    pub eps_reaped_while_active: AtomicU64,
    /// Test seam: sleep this long after each `ucp_ep_create`, so a test can
    /// make endpoint creation slower than the idle timeout on demand.
    #[cfg(test)]
    pub ep_create_delay_ms: AtomicU64,
    /// Test seam: at the top of its next pass, the progress loop clears this
    /// cell and then sleeps once for the value it held (see
    /// [`take_test_delay`] for why the order matters). A peer that stops
    /// progressing is what holds a first send in flight: the sender waits for
    /// the peer's half of the wireup.
    #[cfg(test)]
    pub progress_stall_ms: AtomicU64,
    /// Test seam: while set, the progress loop waits after it reads the pass
    /// clock and before `ucp_worker_progress`. A frame that waits in the
    /// socket meanwhile is received in that pass, after the test has moved the
    /// reaper's clock: the stand-in for a long progress loop.
    #[cfg(test)]
    pub pre_progress_hold: AtomicBool,
    /// Test seam: `true` while the progress loop waits on `pre_progress_hold`.
    #[cfg(test)]
    pub pre_progress_held: AtomicBool,
    /// Test seam: while not zero, each pass sleeps this many milliseconds
    /// after `ucp_worker_progress` and before it reads the pass clock again.
    /// A GET answered in that progress call waits that long for its endpoint
    /// stamp.
    #[cfg(test)]
    pub post_progress_stall_ms: AtomicU64,
    /// Test seam: the setup bound the reaper uses, in milliseconds; starts at
    /// [`EP_SETUP_BOUND`]. A reaper test whose subject is not setup sets it to
    /// zero, so an endpoint counts as set up as soon as it is created.
    #[cfg(test)]
    pub ep_setup_bound_ms: AtomicU64,
    /// Test seam: passes of the progress loop that reached the reaper. A test
    /// that moves the reaper's clock waits for two more, so one pass has read
    /// the new time and scanned with it.
    #[cfg(test)]
    pub passes: AtomicU64,
    /// Test seam: commands the progress loop has handled. Once it moves past
    /// a send's command, that send has been posted.
    #[cfg(test)]
    pub cmds_handled: AtomicU64,
    /// Test seam: while set, the progress loop waits at the top of its pass
    /// and takes no command. Unlike `progress_stall_ms`, the wait lasts until
    /// the test clears the flag, so a test that must act while the thread
    /// cannot answer does not race a timer.
    #[cfg(test)]
    pub progress_hold: AtomicBool,
    /// Test seam: `true` while the progress loop waits on `progress_hold`.
    #[cfg(test)]
    pub progress_held: AtomicBool,
    /// Test seam: map replies delivered to a caller still waiting for them.
    /// A test that needs the reply sent, not only the region mapped, waits on
    /// this: the region exists a moment before its reply goes out.
    #[cfg(test)]
    pub map_replies_delivered: AtomicU64,
    /// Test seam: passes the progress loop has begun, counted after the
    /// `progress_hold` wait. A test that releases the hold and needs one whole
    /// pass to have run, its progress loop included, waits for this to move
    /// by two.
    #[cfg(test)]
    pub progress_passes: AtomicU64,
    /// Test seam: the order of the last teardown steps.
    #[cfg(test)]
    pub teardown_log: parking_lot::Mutex<Vec<TeardownStep>>,
    /// Test seam: while set, each region unmap runs and then reports a UCX
    /// error, as a failed `ucp_mem_unmap` would.
    #[cfg(test)]
    pub fail_unmaps: AtomicBool,
    /// Test seam: cumulative `ucp_ep_rkey_unpack` and `ucp_rkey_destroy`
    /// calls. `live_rkeys` is their difference, which cannot tell two
    /// unpacks and two destroys from none.
    #[cfg(test)]
    pub rkey_counts: Arc<RkeyCounts>,
}

/// Test seam: see [`WorkerShared::rkey_counts`].
#[cfg(test)]
#[derive(Default)]
pub(crate) struct RkeyCounts {
    pub unpacked: AtomicU64,
    pub destroyed: AtomicU64,
}

/// Test seam: one step of the end of teardown, in [`WorkerShared::teardown_log`].
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TeardownStep {
    WorkerDestroyed,
    RegionUnmapped,
    RegionUnmapFailed,
    ContextCleaned,
}

/// What the progress thread reports back once UCX is initialised.
pub(crate) struct StartupOut {
    /// The packed local worker address.
    pub worker_addr: Vec<u8>,
    /// `ucp_worker_attr.max_am_header` — the hard cap on velo header bytes.
    pub max_am_header: usize,
}

/// Everything [`worker_main`] needs, assembled by `UcxTransport::start`.
pub(crate) struct WorkerArgs {
    pub config: UcxConfig,
    /// Leave UCX's software RMA emulation on. See "Software RMA is off" in the
    /// module docs.
    pub software_rma: bool,
    pub ring_rx: CommandReceiver,
    pub shared: Arc<WorkerShared>,
    pub adapter: TransportAdapter,
    pub startup: tokio::sync::oneshot::Sender<anyhow::Result<StartupOut>>,
}

// ---------------------------------------------------------------------------
// Completion-owned operation state
// ---------------------------------------------------------------------------

enum OpKind {
    /// A velo frame: failure reports through `on_error` with the original
    /// buffers, per the `Transport` contract.
    Frame {
        _permit: Option<tokio::sync::OwnedSemaphorePermit>,
        header: Bytes,
        payload: Bytes,
        on_error: Arc<dyn TransportErrorHandler>,
    },
    /// Control traffic (ping/pong/shutting-down echo): buffers are retained
    /// for UCX's benefit only; failures are logged, not reported.
    Control { _hold: Bytes },
}

struct OpState {
    kind: OpKind,
    inflight: Arc<AtomicUsize>,
    /// The send count of the endpoint this op was posted on, when the idle
    /// reaper is on and the endpoint is one we own. `None` otherwise.
    ep_sends: Option<Arc<EpSends>>,
}

/// Sends in flight on one endpoint, and when the last of them completed.
///
/// The idle reaper reads both. An endpoint with a send in flight is not idle,
/// and the moment its last send completes asynchronously counts as a use. A
/// send that completes inline, inside `post_am`, records no completion time:
/// the `ensure_ep` stamp from the same drain stands in for it. Without the
/// second part, a send slower than the timeout would be reaped the instant it
/// completed.
///
/// Shared by the endpoint's [`EpEntry`] and each [`OpState`] posted on it,
/// because a FORCE close drops the entry while its sends still complete. Only
/// the progress thread touches it, so every access is `Relaxed`.
struct EpSends {
    /// Sends posted on the endpoint and not yet completed.
    inflight: AtomicUsize,
    /// When `inflight` last fell to zero from an asynchronous completion, as
    /// nanoseconds after `born`. Zero means never.
    drained_at_ns: AtomicU64,
    born: Instant,
    clock: ReaperClock,
}

impl EpSends {
    fn new(born: Instant, clock: ReaperClock) -> Self {
        Self {
            inflight: AtomicUsize::new(0),
            drained_at_ns: AtomicU64::new(0),
            born,
            clock,
        }
    }

    /// When the last send in flight completed, if one ever did asynchronously.
    fn drained_at(&self) -> Option<Instant> {
        match self.drained_at_ns.load(Ordering::Relaxed) {
            0 => None,
            ns => Some(self.born + Duration::from_nanos(ns)),
        }
    }
}

impl OpState {
    /// Count this op against its endpoint. Called before the post.
    fn begin_ep_send(&self) {
        if let Some(sends) = &self.ep_sends {
            sends.inflight.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Release the count taken by [`Self::begin_ep_send`]. Returns whether
    /// that left the endpoint with no send in flight.
    fn end_ep_send(&self) -> bool {
        self.ep_sends
            .as_ref()
            .is_some_and(|sends| sends.inflight.fetch_sub(1, Ordering::Relaxed) == 1)
    }

    /// Record now as the time the endpoint's last send in flight completed.
    ///
    /// Only `send_trampoline` calls this. An op that completes inside `post_am`
    /// skips it: `ensure_ep` stamped `last_used` in the same drain, at most
    /// that drain's length earlier (see "When a use is stamped" in the module
    /// docs), which is close enough that a clock read per inline completion is
    /// not worth its cost.
    fn stamp_ep_drained(&self) {
        if let Some(sends) = &self.ep_sends {
            // `max(1)`: zero means "never".
            let ns = (sends
                .clock
                .now()
                .saturating_duration_since(sends.born)
                .as_nanos() as u64)
                .max(1);
            sends.drained_at_ns.store(ns, Ordering::Relaxed);
        }
    }

    fn complete(self: Arc<Self>, status: sys::ucs_status_t) {
        if status != sys::ucs_status_t_UCS_OK
            && let Some(state) = Arc::into_inner(self)
        {
            match state.kind {
                OpKind::Frame {
                    _permit,
                    header,
                    payload,
                    on_error,
                } => {
                    on_error.on_error(
                        header,
                        payload,
                        format!("ucx send failed: {}", status_string(status)),
                    );
                }
                OpKind::Control { .. } => {
                    debug!("ucx control send failed: {}", status_string(status));
                }
            }
        }
        // status == UCS_OK: dropping the Arc releases the buffers.
    }
}

/// The `ucp_send_nbx_callback_t` for every posted operation (exit 2).
///
/// SAFETY contract: `user_data` is `Arc::into_raw(Arc<OpState>)` placed there
/// by [`post_am`], and this trampoline is the only consumer. Runs on the
/// progress thread during `ucp_worker_progress`; a panic must not unwind into
/// C, hence `catch_unwind`.
unsafe extern "C" fn send_trampoline(
    request: *mut c_void,
    status: sys::ucs_status_t,
    user_data: *mut c_void,
) {
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        // SAFETY: see contract above — exactly one reclaim per posted op.
        let state = unsafe { Arc::from_raw(user_data as *const OpState) };
        state.inflight.fetch_sub(1, Ordering::AcqRel);
        if state.end_ep_send() {
            state.stamp_ep_drained();
        }
        state.complete(status);
    }));
    if !request.is_null() {
        // SAFETY: `request` is the library-allocated request handle for this
        // completed operation; freeing it inside the completion callback is
        // the documented pattern.
        unsafe { sys::ucp_request_free(request) };
    }
}

/// What one completed RMA operation hands to the main loop: the region whose
/// in-flight count it was holding, and its entry in [`WorkerState::rma_ops`].
type RmaCompletion = (u64, u64);

/// The callback-to-main-loop queue of [`RmaCompletion`]s.
type RmaCompletions = Vec<RmaCompletion>;

/// Completion-owned state of one posted `ucp_get_nbx`.
///
/// Rides `user_data` as `Arc::into_raw`, exactly like [`OpState`]. Unlike a
/// frame send it owns two extra things: the single-use `ucp_rkey_h` unpacked
/// immediately before the post, and the caller's reply channel.
///
/// Two `Arc`s exist while the operation is live — one leaked into `user_data`,
/// one in [`WorkerState::rma_ops`] so teardown can find a survivor whose
/// callback will never run. The reply is therefore behind a `take`-able slot
/// rather than owned outright: whichever of the two resolves it first wins, and
/// the other finds `None`. That is what makes double-resolution unrepresentable.
struct RmaOpState {
    /// The unpacked `ucp_rkey_h` as `usize`. Raw handles are not `Send`, and
    /// this one never leaves the progress thread — the `usize` records that.
    ///
    /// The slot is `take`-able, but not because a double-destroy is reachable.
    /// It isn't: `complete` runs exactly once (see its doc for why), so a plain
    /// field would be correct. The `Option` is free insurance that costs one
    /// branch — if the exactly-once contract were ever violated the second
    /// caller finds `None` and destroys nothing — and it keeps this field
    /// symmetric with `reply`, whose take *is* load-bearing (the teardown
    /// registry gives it a second legitimate resolver).
    rkey: Mutex<Option<usize>>,
    /// Peer this operation was posted to.
    ///
    /// Read only by the idle reaper, which refuses to close an endpoint while
    /// the registry names its peer. Deliberately the peer and not the raw
    /// `ucp_ep_h`: an endpoint superseded mid-operation would leave a dangling
    /// handle to compare against, whereas the peer is stable and errs toward
    /// keeping an endpoint that might be in use.
    peer: InstanceId,
    /// The incarnation of the peer the endpoint was created for. Recorded in
    /// [`WorkerShared::no_native_get`] if UCX refuses the GET.
    incarnation: u64,
    /// The caller's hold on the destination, kept until UCX can no longer
    /// write it: taken in [`complete`](Self::complete), or by
    /// [`release_holds`] once the worker is destroyed. An abandoned operation
    /// is answered before then, so the answer alone must never let it go.
    hold: parking_lot::Mutex<Option<RegionKeepalive>>,
    /// Set when velo retires the endpoint this operation was posted on. A GET
    /// that velo's own FORCE close cancelled is not a refusal.
    ep_retired: Arc<AtomicBool>,
    /// Set by `shutdown()`. Teardown cancels operations too.
    shutdown_requested: Arc<AtomicBool>,
    /// Peers whose endpoint failed. A failed RC queue pair flushes its GETs
    /// with `CANCELED` too.
    failed_peers: Arc<DashMap<InstanceId, ()>>,
    /// Where a refusal is recorded.
    no_native_get: Arc<DashMap<InstanceId, u64>>,
    /// Registered peers, read to drop a record that an unregister raced.
    peers: Arc<DashMap<InstanceId, UcxEndpoint>>,
    /// Region whose in-flight count this operation holds.
    region_id: u64,
    /// Identifies this operation in [`WorkerState::rma_ops`].
    op_id: u64,
    reply: Mutex<Option<tokio::sync::oneshot::Sender<Result<(), RmaError>>>>,
    /// The worker-wide count teardown drains.
    inflight: Arc<AtomicUsize>,
    /// Decremented at the single `ucp_rkey_destroy` call site below.
    live_rkeys: Arc<AtomicI64>,
    /// Test seam: cumulative unpacks and destroys.
    #[cfg(test)]
    rkey_counts: Arc<RkeyCounts>,
    /// Handoff to the main loop; see the module docs.
    rma_completions: Arc<Mutex<RmaCompletions>>,
}

impl RmaOpState {
    /// Runs **exactly once** per posted operation, on the progress thread.
    ///
    /// This is the `ucp_get_nbx` counterpart of the AM-send three-exit contract
    /// in the module docs, and it is just as absolute. A posted GET takes one of
    /// three mutually exclusive exits:
    ///
    /// * accepted (`ucp_get_nbx` returned a request pointer) — the callback
    ///   fires exactly once and drives this via [`rma_trampoline`]; the
    ///   `Ok(None)`/`Err` arms in [`WorkerState::post_get`] are *not* taken;
    /// * completed inline (`NULL`, suppressed here by `FLAG_NO_IMM_CMPL` but
    ///   kept as a defensive arm) — the callback never fires and `post_get`
    ///   drives this directly;
    /// * failed synchronously (error pointer) — no callback, and `post_get`
    ///   drives this directly.
    ///
    /// The callback and the two poster arms are exit-exclusive by UCX's own
    /// contract, so `complete` is reached once. That is what makes the whole
    /// state sound: the single `Arc::from_raw` reclaim, the one `inflight`
    /// decrement, and the unconditional `rma_completions.push` below all assume
    /// it. A genuine double-completion would double-free the `RmaOpState` `Arc`
    /// and double-decrement a region's in-flight count (releasing a parked unmap
    /// under a live op) long before the `take` below mattered — so the `take` is
    /// insurance, not the thing keeping this correct.
    fn complete(&self, status: sys::ucs_status_t) {
        if let Some(rkey) = self.rkey.lock().unwrap_or_else(|e| e.into_inner()).take() {
            // SAFETY: `rkey` was produced by `ucp_ep_rkey_unpack` for this
            // operation, and `complete` runs exactly once (see above), so this is
            // the one and only destroy. `ucp_rkey_destroy` dereferences no
            // endpoint and returns the descriptor to the worker's mpool, both of
            // which outlive this call — see the module docs for the source facts.
            unsafe { sys::ucp_rkey_destroy(rkey as sys::ucp_rkey_h) };
            self.live_rkeys.fetch_sub(1, Ordering::Relaxed);
            #[cfg(test)]
            self.rkey_counts.destroyed.fetch_add(1, Ordering::Relaxed);
        }
        // UCX is done with the destination. The hold goes before the answer,
        // so a caller that frees its buffer on the answer finds the range free.
        // Dropping it runs no UCX call and pushes nothing onto the ring.
        self.release_hold();
        self.resolve(if status == sys::ucs_status_t_UCS_OK {
            Ok(())
        } else if self.refused(status) {
            // Recorded before the caller hears of it, so a caller that falls
            // back and tries again already finds the peer marked.
            self.record_refusal();
            Err(RmaError::NoNativeGet)
        } else {
            Err(RmaError::Ucx {
                status_name: status_string(status),
            })
        });
        self.rma_completions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push((self.region_id, self.op_id));
    }

    /// Whether `status` is UCX refusing the GET because no native protocol
    /// reaches the peer.
    ///
    /// With software RMA off, `ucp_proto_reconfig_progress` (`proto_reconfig.c`)
    /// aborts such a GET with `UCS_ERR_CANCELED` and leaves the endpoint up.
    /// Two other sources of `CANCELED` exist:
    ///
    /// * A FORCE close. Velo issues every FORCE close itself, and it marks the
    ///   endpoint retired, or it is shutting down, before the close.
    /// * A failed RC queue pair, which flushes its outstanding GETs with
    ///   `IBV_WC_WR_FLUSH_ERR` (`uct_ib_wc_to_ucs_status`). UCX purges them
    ///   before or after the endpoint's error handler runs. Before: the peer
    ///   is in `failed_peers` here. After: [`WorkerState::reap_failed_eps`]
    ///   drops the record this took.
    fn refused(&self, status: sys::ucs_status_t) -> bool {
        status == sys::ucs_status_t_UCS_ERR_CANCELED
            && !self.ep_retired.load(Ordering::Acquire)
            && !self.shutdown_requested.load(Ordering::Acquire)
            && !self.failed_peers.contains_key(&self.peer)
    }

    /// Record that the peer refused a GET, unless it is no longer registered
    /// as the incarnation the GET went to.
    ///
    /// Insert first, then check: `unregister` removes the peer and then the
    /// record. If the insert lands after that removal, this check sees the
    /// peer gone and takes the record out again. Either way no record outlives
    /// its peer.
    fn record_refusal(&self) {
        self.no_native_get.insert(self.peer, self.incarnation);
        let registered = self
            .peers
            .get(&self.peer)
            .is_some_and(|blob| blob.incarnation == self.incarnation);
        if !registered {
            self.no_native_get.remove_if(&self.peer, |_, incarnation| {
                *incarnation == self.incarnation
            });
        }
    }

    /// Answer the caller, at most once. Also used by teardown for operations
    /// whose completion callback will never run. It leaves the hold alone.
    fn resolve(&self, result: Result<(), RmaError>) {
        if let Some(reply) = self.reply.lock().unwrap_or_else(|e| e.into_inner()).take() {
            let _ = reply.send(result);
        }
    }

    /// Let the caller's hold on the destination go, at most once.
    fn release_hold(&self) {
        drop(self.hold.lock().take());
    }
}

/// The `ucp_send_nbx_callback_t` for RMA operations.
///
/// SAFETY contract: `user_data` is `Arc::into_raw(Arc<RmaOpState>)` placed
/// there by [`WorkerState::post_get`], and this trampoline is the only
/// consumer. Runs on the progress thread during `ucp_worker_progress`; a panic
/// must not unwind into C, hence `catch_unwind`.
unsafe extern "C" fn rma_trampoline(
    request: *mut c_void,
    status: sys::ucs_status_t,
    user_data: *mut c_void,
) {
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        // SAFETY: see contract above — exactly one reclaim per posted op. The
        // registry in `WorkerState::rma_ops` holds the *other* Arc; dropping
        // this one here is what balances the `Arc::into_raw` at post time.
        let state = unsafe { Arc::from_raw(user_data as *const RmaOpState) };
        state.inflight.fetch_sub(1, Ordering::AcqRel);
        state.complete(status);
    }));
    if !request.is_null() {
        // SAFETY: `request` is the library-allocated request handle for this
        // completed operation; freeing it inside the completion callback is
        // the documented pattern.
        unsafe { sys::ucp_request_free(request) };
    }
}

// ---------------------------------------------------------------------------
// Inbound: AM recv trampoline
// ---------------------------------------------------------------------------

/// Shared context for all AM recv handlers.
struct RecvShared {
    adapter: TransportAdapter,
    /// Whether to record sender sightings at all — true only when the
    /// idle reaper is configured, which is the only reader of what they
    /// produce.
    ///
    /// Set once at worker start and never mutated, so this costs a predictable
    /// branch on a struct the callback has already dereferenced. Without it,
    /// every process that never enables the reaper would still pay two atomics
    /// per REPLY-flagged inbound frame to fill a ring nothing drains.
    stamp_inbound: bool,
    /// The state the transport side shares with the progress thread. The
    /// callback reads `ring_tx`, `pending_pings`, `senders` and `metrics`
    /// through it, so there is one copy of each and nothing to keep in step.
    worker: Arc<WorkerShared>,
}

/// Bytes at the front of every frame's header that carry the sender's
/// incarnation.
///
/// The idle reaper's inbound stamp needs to know which peer sent a frame, and
/// UCX says so (through `reply_ep`) only for frames sent with
/// `UCP_AM_SEND_FLAG_REPLY`. Velo's own headers do not say either: a
/// Response's id names the requester. The incarnation is 8 bytes and already
/// sits in every `EpEntry`, so matching it costs no lookup table.
pub(crate) const SENDER_TAG_LEN: usize = 8;

/// How many sender sightings the recv trampoline can hand over between two
/// drains.
///
/// The loop drains this only in `stamp_inbound_use`, which runs in a pass that
/// observed the command ring empty, and any number of frames can arrive
/// between two such passes. So the ring holds each sender once (see [`SenderSightings::record`]),
/// and a pass that saw more distinct senders than this reports the overflow
/// instead of dropping sightings. Losing one is not harmless: it can be the
/// last frame a peer sends before it goes quiet, or the ping whose pong rides
/// our endpoint uncounted.
pub(super) const SENDER_SLOTS: usize = 8;

/// Sender incarnations seen by the AM recv trampoline, on their way to the main
/// loop's [`EpEntry::last_used`] stamps.
///
/// This is the [`WorkerState::rma_completions`] discipline in its cheapest form.
/// A recv callback runs inside `ucp_worker_progress` and may not touch the ring
/// or reach `WorkerState`, so what it can do is publish a value the loop picks
/// up — and unlike an RMA completion, which happens once per transfer, this
/// happens once per *inbound frame*. That rules out a mutex and a `Vec`: it is
/// a fixed ring of atomics, at most eight loads plus one `fetch_add` and one
/// `store` per frame, no allocation and no lock.
///
/// A slot holds a sender's incarnation as `usize` (every target UCX builds on
/// is 64-bit). The main loop compares it against the incarnation each endpoint
/// was created from and stamps on equality. Incarnations are random, so a
/// false match needs a 64-bit collision, and it would only refresh a stamp —
/// the conservative direction.
pub(crate) struct SenderSightings {
    slots: [AtomicUsize; SENDER_SLOTS],
    /// Monotonic count of sightings recorded. The main loop compares it against
    /// what it last saw, so an idle worker pays one atomic load per pass instead
    /// of eight swaps.
    recorded: AtomicUsize,
}

impl SenderSightings {
    pub(crate) fn new() -> Self {
        Self {
            slots: [const { AtomicUsize::new(0) }; SENDER_SLOTS],
            recorded: AtomicUsize::new(0),
        }
    }

    /// Publish one sighting. Runs on the progress thread inside an AM callback.
    ///
    /// A sender already in the ring is not recorded again. Without that, a
    /// burst of frames from one peer in one pass overwrote every other peer's
    /// sighting. With it, only more than [`SENDER_SLOTS`] *distinct* senders
    /// in one pass can overflow the ring, and `drain_into` reports that.
    pub(super) fn record(&self, sender: usize) {
        // Relaxed is enough: the recorder and the drainer are the same thread
        // (the progress thread), and the atomics exist only to make the ring
        // shareable.
        if self
            .slots
            .iter()
            .any(|slot| slot.load(Ordering::Relaxed) == sender)
        {
            return;
        }
        let seq = self.recorded.fetch_add(1, Ordering::Relaxed);
        self.slots[seq % SENDER_SLOTS].store(sender, Ordering::Release);
    }

    /// Take everything published since the last call. Progress thread only.
    ///
    /// Returns `true` when more distinct senders were recorded than the ring
    /// holds, so some sightings were overwritten and `out` is incomplete.
    pub(super) fn drain_into(&self, seen: &mut usize, out: &mut Vec<usize>) -> bool {
        let recorded = self.recorded.load(Ordering::Acquire);
        if recorded == *seen {
            return false;
        }
        let overflowed = recorded.wrapping_sub(*seen) > SENDER_SLOTS;
        *seen = recorded;
        for slot in &self.slots {
            let sender = slot.swap(0, Ordering::AcqRel);
            if sender != 0 {
                out.push(sender);
            }
        }
        overflowed
    }
}

/// Per-handler argument: the shared context plus which AM kind this id is.
struct RecvArg {
    shared: Arc<RecvShared>,
    kind: u8,
}

fn record_rejection(shared: &WorkerShared, reason: velo_ext::TransportRejection) {
    if let Some(metrics) = shared.metrics.get() {
        metrics.record_rejection(reason);
    }
}

/// The `ucp_am_recv_callback_t` registered for each of velo's AM ids.
///
/// v1 copies both header and payload out of UCX's buffers inside the callback
/// and always returns `UCS_OK` (never taking descriptor ownership): shutdown
/// then never has to wait on descriptors held by downstream consumers, and a
/// slow consumer cannot starve UCX's receive pool. A rendezvous-mode receive
/// can only mean a non-velo sender or version skew — every velo send pins
/// `UCP_AM_SEND_FLAG_EAGER` — and is refused with an error status, which
/// completes the *sender* with that status instead of silently dropping.
unsafe extern "C" fn recv_trampoline(
    arg: *mut c_void,
    header: *const c_void,
    header_length: usize,
    data: *mut c_void,
    length: usize,
    param: *const sys::ucp_am_recv_param_t,
) -> sys::ucs_status_t {
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        // SAFETY: `arg` is the leaked `RecvArg` this handler was registered
        // with; it lives for the worker's lifetime.
        let ra = unsafe { &*(arg as *const RecvArg) };
        // SAFETY: `param` is valid for the duration of the callback.
        let p = unsafe { &*param };

        if p.recv_attr & sys::ucp_am_recv_attr_t_UCP_AM_RECV_ATTR_FLAG_RNDV as u64 != 0 {
            // Protocol violation (velo pins EAGER). Refusing with an error
            // completes the sender's request with this status.
            record_rejection(&ra.shared.worker, velo_ext::TransportRejection::DecodeError);
            warn!("ucx: rejecting rendezvous-mode AM (kind {})", ra.kind);
            return sys::ucs_status_t_UCS_ERR_UNSUPPORTED;
        }

        // Every velo frame starts with its sender's incarnation. A shorter
        // header is not from velo (or is from a peer on another blob
        // version, which `register` refuses), so it is dropped.
        if header_length < SENDER_TAG_LEN {
            record_rejection(&ra.shared.worker, velo_ext::TransportRejection::DecodeError);
            warn!("ucx: dropping AM without a sender tag (kind {})", ra.kind);
            return sys::ucs_status_t_UCS_OK;
        }
        // SAFETY: header is valid for header_length bytes for the duration of
        // the callback; we copy before returning.
        let raw_header = unsafe { std::slice::from_raw_parts(header as *const u8, header_length) };
        let (tag, header) = raw_header.split_at(SENDER_TAG_LEN);

        // Inbound traffic is use of an endpoint, whatever kind of frame it
        // is. Recorded here rather than in the per-kind arms below so the hot
        // path is one branch and two relaxed atomics regardless of what
        // arrived.
        if ra.shared.stamp_inbound {
            let sender = u64::from_le_bytes(tag.try_into().unwrap());
            ra.shared.worker.senders.record(sender as usize);
        }
        // Kept apart from the sighting above on purpose: the check it feeds
        // must still see a frame that the sighting path misses.
        #[cfg(test)]
        if ra.shared.worker.track_inbound.load(Ordering::Relaxed) {
            let sender = u64::from_le_bytes(tag.try_into().unwrap());
            let now = ra.shared.worker.reaper_clock.now();
            ra.shared.worker.last_inbound.lock().insert(sender, now);
        }

        let header = if header.is_empty() {
            Bytes::new()
        } else {
            Bytes::copy_from_slice(header)
        };
        // SAFETY: data is valid for length bytes for the duration of the
        // callback; we copy before returning.
        let payload = if length == 0 {
            Bytes::new()
        } else {
            Bytes::copy_from_slice(unsafe { std::slice::from_raw_parts(data as *const u8, length) })
        };

        match ra.kind {
            AM_KIND_PING => {
                if header.len() >= 8 && !p.reply_ep.is_null() {
                    let token = u64::from_le_bytes(header[..8].try_into().unwrap());
                    if ra
                        .shared
                        .worker
                        .ring_tx
                        .try_send(Cmd::PongTo {
                            reply_ep: p.reply_ep as usize,
                            token,
                        })
                        .is_err()
                    {
                        record_rejection(
                            &ra.shared.worker,
                            velo_ext::TransportRejection::SendError,
                        );
                    }
                }
            }
            AM_KIND_PONG => {
                if header.len() >= 8 {
                    let token = u64::from_le_bytes(header[..8].try_into().unwrap());
                    if let Some((_, tx)) = ra.shared.worker.pending_pings.remove(&token) {
                        let _ = tx.send(());
                    }
                }
            }
            kind => {
                let adapter = &ra.shared.adapter;
                // Taken before any arm below moves the two buffers into a
                // stream.
                let frame_bytes = header.len() + payload.len();
                // Every inbound type is recorded, not just `Message`, and that
                // is the whole point: `bind_transport` pre-creates a child for
                // every direction x message_type at zero, so a family where
                // only `message` ever moves does not read as "responses are not
                // instrumented" — it reads as "no responses arrived". The
                // shared exit path in `transports::ingress` records all four
                // for TCP and UDS; this is the same contract on the AM
                // callback.
                let record = |message_type: MessageType| {
                    if let Some(metrics) = ra.shared.worker.metrics.get() {
                        metrics.record_frame(
                            crate::observability::Direction::Inbound,
                            crate::transports::message_type_label(message_type),
                            frame_bytes,
                        );
                    }
                };
                match MessageType::from_u8(kind) {
                    Some(MessageType::Message) => {
                        // The drain gate: `admit_message` acquires the
                        // in-flight guard before it re-reads the draining flag
                        // and ships the guard with the frame, so a queued
                        // message is work `wait_for_drain` can see. Sync, so
                        // it is callable from this AM callback.
                        match adapter.admit_message(header, payload) {
                            AdmitOutcome::Admitted => {
                                // Every other transport records this, and the
                                // messenger's inbound-queue depth is derived as
                                // accepted minus dequeued — so a transport that
                                // admits silently makes that difference read
                                // negative, which surfaces as a healthy zero.
                                // Recorded only on `Admitted`, matching
                                // `ingress::route_frame`: a drain-rejected
                                // message is a rejection, not inbound traffic.
                                record(MessageType::Message);
                            }
                            AdmitOutcome::Draining { header, .. } => {
                                record_rejection(
                                    &ra.shared.worker,
                                    velo_ext::TransportRejection::DrainRejected,
                                );
                                // Echo the header back as ShuttingDown, like the
                                // TCP listener's per-frame drain gate.
                                if !p.reply_ep.is_null()
                                    && ra
                                        .shared
                                        .worker
                                        .ring_tx
                                        .try_send(Cmd::ShuttingDownTo {
                                            reply_ep: p.reply_ep as usize,
                                            header,
                                        })
                                        .is_err()
                                {
                                    // Best-effort: a full ring drops the echo and
                                    // the requester waits out its own timeout.
                                    record_rejection(
                                        &ra.shared.worker,
                                        velo_ext::TransportRejection::SendError,
                                    );
                                    debug!("ucx: drain echo dropped (ring full or closed)");
                                }
                            }
                            AdmitOutcome::Disconnected { .. } => {
                                record_rejection(
                                    &ra.shared.worker,
                                    velo_ext::TransportRejection::RouteFailed,
                                );
                                debug!("ucx: inbound Message dropped (receiver gone)");
                            }
                        }
                    }
                    Some(MessageType::Response) => {
                        record(MessageType::Response);
                        if adapter.response_stream.send((header, payload)).is_err() {
                            record_rejection(
                                &ra.shared.worker,
                                velo_ext::TransportRejection::RouteFailed,
                            );
                        }
                    }
                    Some(MessageType::ShuttingDown) => {
                        record(MessageType::ShuttingDown);
                        if adapter.shutdown_stream.send((header, payload)).is_err() {
                            record_rejection(
                                &ra.shared.worker,
                                velo_ext::TransportRejection::RouteFailed,
                            );
                        }
                    }
                    Some(event @ (MessageType::Ack | MessageType::Event)) => {
                        record(event);
                        if adapter.event_stream.send((header, payload)).is_err() {
                            record_rejection(
                                &ra.shared.worker,
                                velo_ext::TransportRejection::RouteFailed,
                            );
                        }
                    }
                    None => {
                        record_rejection(
                            &ra.shared.worker,
                            velo_ext::TransportRejection::DecodeError,
                        );
                        warn!("ucx: inbound AM with unknown kind {kind}");
                    }
                }
            }
        }
        sys::ucs_status_t_UCS_OK
    }));
    result.unwrap_or_else(|_| {
        warn!("ucx: panic in AM recv handler (message dropped)");
        sys::ucs_status_t_UCS_OK
    })
}

// ---------------------------------------------------------------------------
// Endpoint error handler
// ---------------------------------------------------------------------------

struct ErrArg {
    peer: InstanceId,
    failed: Arc<DashMap<InstanceId, ()>>,
    err_events: Arc<Mutex<Vec<InstanceId>>>,
}

/// `ucp_err_handler_cb_t`: fires on the progress thread when an endpoint hits
/// a transport-level error (requires `UCP_ERR_HANDLING_MODE_PEER`). The ep is
/// unusable after return; actual teardown happens in the main loop, not here.
unsafe extern "C" fn err_trampoline(
    arg: *mut c_void,
    _ep: sys::ucp_ep_h,
    status: sys::ucs_status_t,
) {
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        // SAFETY: `arg` is the leaked per-ep `ErrArg`, freed when the ep
        // entry is destroyed.
        let ea = unsafe { &*(arg as *const ErrArg) };
        warn!(
            "ucx: endpoint to {} failed: {}",
            ea.peer,
            status_string(status)
        );
        ea.failed.insert(ea.peer, ());
        ea.err_events
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(ea.peer);
    }));
}

// ---------------------------------------------------------------------------
// The progress thread
// ---------------------------------------------------------------------------

struct EpEntry {
    ep: sys::ucp_ep_h,
    /// Leaked `ErrArg` reclaimed when the entry is destroyed.
    err_arg: *mut ErrArg,
    /// The peer incarnation this endpoint was created from; compared against
    /// the peers map after re-registrations.
    incarnation: u64,
    /// Names this endpoint among every endpoint the worker has made, so a
    /// read's segment can tell that its endpoint was replaced. Never reused.
    generation: u64,
    /// When [`WorkerState::ensure_ep`] last handed this endpoint out, or
    /// [`WorkerState::stamp_inbound_use`] last saw a frame from its peer, or
    /// an RMA operation to that peer completed, whichever is latest.
    ///
    /// A plain `Instant`, not an atomic: `EpEntry` never leaves the progress
    /// thread. It is sampled from [`WorkerState::now`] rather than read from
    /// the clock, so stamping costs a copy and no syscall on the send path.
    /// With the reaper on, that clock is read twice a pass plus once per
    /// `ucp_ep_create`, so a stamp for a command can precede the command by up
    /// to the length of the drain it ran in. The module docs ("When a use is
    /// stamped") give the details.
    last_used: Instant,
    /// Sends in flight on this endpoint. `Some` only with the idle reaper on,
    /// which is the only reader, so with the reaper off (the default) a send
    /// pays only two `None` checks, plus one clock read per `ucp_ep_create`.
    sends: Option<Arc<EpSends>>,
    /// When `ensure_ep` created this endpoint.
    born: Instant,
    /// Whether a frame from the peer has arrived since this endpoint was
    /// created. Until one has, the endpoint is still being set up (see
    /// [`EpEntry::set_up`]).
    peer_sent: bool,
    /// Set just before velo closes this endpoint, so a GET the close cancels
    /// is not taken for UCX refusing it (see [`RmaOpState::refused`]).
    retired: Arc<AtomicBool>,
}

impl EpEntry {
    /// The latest use the reaper knows of: the last stamp, or the completion
    /// of the last send in flight, whichever is later.
    fn last_activity(&self) -> Instant {
        match self.sends.as_ref().and_then(|s| s.drained_at()) {
            Some(drained) => drained.max(self.last_used),
            None => self.last_used,
        }
    }

    /// Whether a send posted on this endpoint has not completed yet.
    fn has_send_in_flight(&self) -> bool {
        self.sends
            .as_ref()
            .is_some_and(|s| s.inflight.load(Ordering::Relaxed) != 0)
    }

    /// Whether setup has ended, so idle time may count against the endpoint.
    ///
    /// Setup ends with the first frame from the peer, or `bound`
    /// ([`EP_SETUP_BOUND`]) after creation, whichever comes first. The module
    /// docs ("Setup is not idle time") say why.
    fn set_up(&self, now: Instant, bound: Duration) -> bool {
        self.peer_sent || now.saturating_duration_since(self.born) > bound
    }
}

/// One `ucp_mem_map`ed region, owned by the progress thread.
struct RegionEntry {
    memh: sys::ucp_mem_h,
    /// The range the submitter asked for. This — not the effective range — is
    /// what a caller-supplied offset may address, so a caller can never name a
    /// byte UCX pinned but the process does not own.
    requested_addr: u64,
    requested_len: u64,
    /// What `ucp_mem_query` reports UCX actually pinned; contains the requested
    /// range and may extend past it in both directions.
    effective_addr: u64,
    effective_len: u64,
    /// Local RMA operations posted against this region and not yet completed.
    /// Plain `usize`: only the progress thread ever reads or writes it.
    inflight: usize,
    /// Callers waiting for `inflight` to reach zero so the region can be
    /// unmapped. A non-empty list also refuses new GETs into the region.
    ///
    /// A list rather than a single slot because a cancelled `unmap_region`
    /// leaves the unmap in progress with nobody listening: a retry must attach
    /// to it, not be told the still-mapped, still-DMA-active region does not
    /// exist. All waiters resolve with the same outcome.
    pending_unmap: Vec<tokio::sync::oneshot::Sender<Result<(), RmaError>>>,
    /// The memory under the region, held until `ucp_mem_unmap` succeeds.
    keepalive: Keepalive,
}

/// Keeps the memory under a region alive while UCX may still reach it.
///
/// The submitter passes a reference to whatever owns the pages. The progress
/// thread drops it only after `ucp_mem_unmap` succeeds, so memory that the
/// keepalive owns outlives its registration: a buffer, a slot or a task that
/// still holds the same memory keeps it after the unmap, and the last
/// reference frees it.
pub(crate) type RegionKeepalive = Arc<dyn std::any::Any + Send + Sync>;

/// A [`RegionKeepalive`] that leaks unless [`release`](Self::release) runs.
///
/// A failed unmap, a panic that unwinds `WorkerState`, or an entry dropped any
/// other way must not free memory that UCX may still have registered.
pub(super) struct Keepalive(Option<RegionKeepalive>);

impl Keepalive {
    pub(super) fn new(keepalive: RegionKeepalive) -> Self {
        Self(Some(keepalive))
    }

    /// Let the memory go: UCX no longer has it registered.
    fn release(mut self) {
        drop(self.0.take());
    }
}

impl Drop for Keepalive {
    fn drop(&mut self) {
        if let Some(keepalive) = self.0.take() {
            // Leaked before the log line: a subscriber that panics would
            // otherwise drop the last reference as it unwinds.
            std::mem::forget(keepalive);
            warn!("ucx: a region left the worker without a confirmed unmap; leaking its memory");
        }
    }
}

/// A validated GET, one `ucp_get_nbx` away from being posted.
struct PreparedGet {
    ep: sys::ucp_ep_h,
    /// Unpacked for this operation only; destroyed at its completion.
    rkey: sys::ucp_rkey_h,
    memh: sys::ucp_mem_h,
    local_addr: u64,
    remote_addr: u64,
    len: usize,
    region_id: u64,
    /// Carried through so the posted operation can name its peer for the idle
    /// reaper's in-flight check.
    peer: InstanceId,
    /// The endpoint's incarnation and retired flag; see [`RmaOpState`].
    incarnation: u64,
    ep_retired: Arc<AtomicBool>,
}

struct WorkerState {
    context: sys::ucp_context_h,
    worker: sys::ucp_worker_h,
    efd: c_int,
    eps: HashMap<InstanceId, EpEntry>,
    err_events: Arc<Mutex<Vec<InstanceId>>>,
    /// Locally registered regions, keyed by the id the submitter minted.
    regions: HashMap<u64, RegionEntry>,
    /// Every posted RMA operation that has not completed, so teardown can
    /// answer the callers of operations UCX will never complete. Entries are
    /// removed by [`WorkerState::drain_rma_completions`].
    rma_ops: HashMap<u64, Arc<RmaOpState>>,
    /// Mints [`RmaOpState::op_id`]. Progress-thread-local.
    next_op_id: u64,
    /// Mints [`EpEntry::generation`].
    next_ep_generation: u64,
    /// Completions pushed by [`rma_trampoline`] and applied by
    /// [`WorkerState::drain_rma_completions`]. See the module docs: a
    /// completion callback must never touch the ring, and it cannot reach
    /// `WorkerState`, so this shared vector is the handoff — the same shape as
    /// `err_events`.
    rma_completions: Arc<Mutex<RmaCompletions>>,
    /// Last observed value of `WorkerShared::reg_epoch`.
    seen_reg_epoch: u64,
    shared: Arc<WorkerShared>,
    config: UcxConfig,
    /// Retained so the AM handler `arg` pointers stay valid for the worker's
    /// lifetime: UCX holds raw pointers into these allocations, and `Arc`
    /// gives each `RecvArg` the stable heap address that requires.
    _recv_args: Vec<Arc<RecvArg>>,
    /// Endpoints superseded mid-drain (see `ensure_ep`), closed at the next
    /// safe point by `close_parked`.
    parked_for_close: Vec<EpEntry>,
    /// Set when teardown starts. From then on no region is unmapped until
    /// `ucp_worker_destroy` has returned.
    tearing_down: bool,
    /// Close requests from FORCE-mode endpoint closes that did not complete
    /// inline. They are polled (and freed) from the main loop instead of
    /// being waited on with a nested `ucp_worker_progress` — see
    /// `close_ep_raw` for why that matters.
    pending_closes: Vec<sys::ucs_status_ptr_t>,
    /// Coarse clock for the idle reaper. With the reaper on, it is read at the
    /// top of each loop pass, again after the progress loop, and after each
    /// endpoint creation. With the reaper off, only the creation read runs, so
    /// the value is stale. `ensure_ep` still copies it into `last_used`, but
    /// nothing uses it then.
    ///
    /// Two `Instant::now()` per pass instead of one per endpoint use: the send
    /// path stamps [`EpEntry::last_used`] from this, and an idle timeout is a
    /// seconds-scale quantity that has nothing to gain from a per-command clock
    /// read. The read after the progress loop exists because one progress loop
    /// (`ucp_worker_progress` run to quiescence) can outlast the timeout under
    /// load. `ensure_ep` reads the clock again after `ucp_ep_create`, which can
    /// take longer than the timeout itself.
    now: Instant,
    /// Earliest time [`WorkerState::reap_idle_eps`] will scan again. See
    /// [`ep_scan_period`].
    next_ep_scan: Instant,
    /// Sightings already taken from [`WorkerShared::senders`].
    seen_senders: usize,
    /// Reusable buffer for one pass's sightings, so draining them allocates
    /// nothing.
    sender_scratch: Vec<usize>,
    /// Reused by `post_am` to build each frame's wire header.
    am_header: Vec<u8>,
}

/// How often the idle reaper scans, given the configured timeout.
///
/// Half the timeout, capped at one second, so an endpoint is closed between one
/// timeout and one timeout plus one scan period after its last use (plus up to
/// one [`PARK_MS`] on an idle worker). The ceiling keeps a generous
/// production timeout from costing more than one scan a second; the floor
/// keeps a tiny test-sized timeout from turning the scan into a spin on every
/// loop pass.
pub(super) fn ep_scan_period(timeout: Duration) -> Duration {
    (timeout / 2).clamp(Duration::from_millis(10), Duration::from_secs(1))
}

/// How long an endpoint may wait for its peer's first frame before idle time
/// counts against it. See the module docs ("Setup is not idle time").
///
/// Sized from the slowest setup measured: under load (48 copies of the UCX
/// tests at once on 8 CPUs, host load about 300) a peer's `ucp_ep_create` took
/// 630-1250 ms, and one frame took up to 2250 ms to arrive. Five seconds is
/// twice the slowest frame. A longer bound only keeps an endpoint to a silent
/// peer open longer; a shorter one brings back the reap during setup.
pub(super) const EP_SETUP_BOUND: Duration = Duration::from_secs(5);

/// Backstop park timeout: a lost doorbell costs at most this much latency.
///
/// It also bounds how late a due scan can run on an idle worker, which the
/// reaper tests use to size their margins.
pub(super) const PARK_MS: c_int = 100;

/// How long teardown waits for RMA operations to finish on open endpoints
/// before it FORCE-closes the endpoints they still use. See `teardown`.
const RMA_DRAIN: Duration = Duration::from_secs(1);

/// Entry point of the dedicated progress thread.
pub(crate) fn worker_main(args: WorkerArgs) {
    let WorkerArgs {
        config,
        software_rma,
        ring_rx,
        shared,
        adapter,
        startup,
    } = args;

    let state = match unsafe { init_ucx(&config, software_rma, &shared, &adapter) } {
        Ok((state, out)) => {
            let _ = startup.send(Ok(out));
            state
        }
        Err(e) => {
            let _ = startup.send(Err(e));
            return;
        }
    };

    run_loop(state, ring_rx);
}

/// Own partial initialization until WorkerState takes the worker and context.
/// Receive callback arguments remain alive until after worker destruction.
struct NativeInit {
    config: *mut sys::ucp_config_t,
    context: sys::ucp_context_h,
    worker: sys::ucp_worker_h,
    recv_args: Vec<Arc<RecvArg>>,
}

impl Drop for NativeInit {
    fn drop(&mut self) {
        // SAFETY: initialization owns these handles and runs on this thread.
        unsafe {
            if !self.worker.is_null() {
                sys::ucp_worker_destroy(self.worker);
            }
            if !self.context.is_null() {
                sys::ucp_cleanup(self.context);
            }
            if !self.config.is_null() {
                sys::ucp_config_release(self.config);
            }
        }
    }
}

/// The oldest UCX release whose software GET obeys `PROTO_EMULATION_ENABLE=n`.
///
/// The vendored 1.22.0 does (`get_am.c` reads the flag). A system UCX linked
/// with ucx-rs's `UCX_DIR` can be as old as 1.17, and 1.20 accepts the
/// setting but still emulates a GET over tcp.
const SOFTWARE_RMA_SWITCH_FLOOR: (u32, u32) = (1, 22);

/// Whether software RMA was asked to be off: by velo's default, or by the
/// environment, which wins.
///
/// The spellings are the ones UCX 1.22 itself reads as off: `n` and `no` in
/// any case, `off` in lower case only, and `0`. UCX rejects any other value
/// (`OFF`, `false`, a leading space) and the transport fails to start, so
/// treating such a value as off would only misreport the warning.
/// `documented_off_spellings_are_accepted_by_ucx` checks this list against
/// UCX's own parser.
fn software_rma_requested_off(software_rma: bool, env_switch: Option<&str>) -> bool {
    match env_switch {
        Some(value) => {
            value.eq_ignore_ascii_case("n")
                || value.eq_ignore_ascii_case("no")
                || value == "off"
                || value == "0"
        }
        None => !software_rma,
    }
}

/// Whether UCX `major.minor` turns software RMA off when asked.
fn software_rma_switch_applies(major: u32, minor: u32) -> bool {
    (major, minor) >= SOFTWARE_RMA_SWITCH_FLOOR
}

/// Warn, once per process, that this UCX ignores the switch.
fn warn_software_rma_still_on(major: u32, minor: u32, release: u32) {
    static WARNED: std::sync::Once = std::sync::Once::new();
    WARNED.call_once(|| {
        let (floor_major, floor_minor) = SOFTWARE_RMA_SWITCH_FLOOR;
        warn!(
            "ucx: UCX {major}.{minor}.{release} ignores PROTO_EMULATION_ENABLE=n \
             (it needs {floor_major}.{floor_minor} or later), so a GET over a tcp-only \
             lane is still emulated in software, and a puller that goes away during \
             one can abort the owner's process"
        );
    });
}

fn config_value(name: &str, value: &str) -> anyhow::Result<std::ffi::CString> {
    std::ffi::CString::new(value)
        .map_err(|_| anyhow::anyhow!("UCX {name} value contains a NUL byte"))
}

/// All UCX object creation, in one place. Runs once, on the progress thread.
unsafe fn init_ucx(
    config: &UcxConfig,
    software_rma: bool,
    shared: &Arc<WorkerShared>,
    adapter: &TransportAdapter,
) -> anyhow::Result<(WorkerState, StartupOut)> {
    unsafe {
        // -- context ---------------------------------------------------------
        let mut ucp_cfg: *mut sys::ucp_config_t = std::ptr::null_mut();
        let st = sys::ucp_config_read(std::ptr::null(), std::ptr::null(), &mut ucp_cfg);
        anyhow::ensure!(
            st == sys::ucs_status_t_UCS_OK,
            "ucp_config_read: {}",
            status_string(st)
        );
        let mut native = NativeInit {
            config: ucp_cfg,
            context: std::ptr::null_mut(),
            worker: std::ptr::null_mut(),
            recv_args: Vec::with_capacity(AM_KIND_COUNT as usize),
        };
        // Operator-set UCX_* env always wins; these are velo's defaults.
        // MEM_EVENTS/RCACHE control UCM's process-global malloc/mmap hooks —
        // the messaging path never uses the registration cache, so keep the
        // hooks out of the process unless the operator asks for them.
        for (key, value) in [("RCACHE_ENABLE", "n"), ("MEM_EVENTS", "n")] {
            if std::env::var_os(format!("UCX_{key}")).is_none() {
                let k = std::ffi::CString::new(key).unwrap();
                let v = std::ffi::CString::new(value).unwrap();
                let _ = sys::ucp_config_modify(ucp_cfg, k.as_ptr(), v.as_ptr());
            }
        }
        // Software RMA is off: see the module docs. The environment wins here
        // too, so `UCX_PROTO_EMULATION_ENABLE=y` turns it back on for a
        // deployment that accepts the risk.
        let env_switch = std::env::var("UCX_PROTO_EMULATION_ENABLE").ok();
        if !software_rma && env_switch.is_none() {
            let k = std::ffi::CString::new("PROTO_EMULATION_ENABLE").unwrap();
            let v = std::ffi::CString::new("n").unwrap();
            let st = sys::ucp_config_modify(ucp_cfg, k.as_ptr(), v.as_ptr());
            anyhow::ensure!(
                st == sys::ucs_status_t_UCS_OK,
                "ucp_config_modify(PROTO_EMULATION_ENABLE=n): {}",
                status_string(st)
            );
        }
        if software_rma_requested_off(software_rma, env_switch.as_deref()) {
            let (mut major, mut minor, mut release) = (0, 0, 0);
            sys::ucp_get_version(&mut major, &mut minor, &mut release);
            if !software_rma_switch_applies(major, minor) {
                warn_software_rma_still_on(major, minor, release);
            }
        }
        if let Some(tls) = &config.tls
            && std::env::var_os("UCX_TLS").is_none()
        {
            let k = std::ffi::CString::new("TLS").unwrap();
            let v = config_value("TLS", tls)?;
            let st = sys::ucp_config_modify(ucp_cfg, k.as_ptr(), v.as_ptr());
            anyhow::ensure!(
                st == sys::ucs_status_t_UCS_OK,
                "ucp_config_modify(TLS={tls}): {}",
                status_string(st)
            );
        }
        if let Some(devices) = &config.net_devices
            && std::env::var_os("UCX_NET_DEVICES").is_none()
        {
            let k = std::ffi::CString::new("NET_DEVICES").unwrap();
            let v = config_value("NET_DEVICES", devices)?;
            let st = sys::ucp_config_modify(ucp_cfg, k.as_ptr(), v.as_ptr());
            anyhow::ensure!(
                st == sys::ucs_status_t_UCS_OK,
                "ucp_config_modify(NET_DEVICES={devices}): {}",
                status_string(st)
            );
        }

        let mut params: sys::ucp_params_t = MaybeUninit::zeroed().assume_init();
        params.field_mask = (sys::ucp_params_field_UCP_PARAM_FIELD_FEATURES
            | sys::ucp_params_field_UCP_PARAM_FIELD_MT_WORKERS_SHARED)
            as u64;
        // RMA is requested so the rendezvous GET path shares this
        // context; WAKEUP is mandatory for the efd/arm/signal protocol.
        params.features = (sys::ucp_feature_UCP_FEATURE_AM
            | sys::ucp_feature_UCP_FEATURE_RMA
            | sys::ucp_feature_UCP_FEATURE_WAKEUP) as u64;
        params.mt_workers_shared = 1;

        let mut context: sys::ucp_context_h = std::ptr::null_mut();
        let st = sys::ucp_init_version(
            sys::UCP_API_MAJOR,
            sys::UCP_API_MINOR,
            &params,
            ucp_cfg,
            &mut context,
        );
        sys::ucp_config_release(ucp_cfg);
        native.config = std::ptr::null_mut();
        anyhow::ensure!(
            st == sys::ucs_status_t_UCS_OK,
            "ucp_init: {} (if this is InvalidParam with no UCX log output, a \
             constructor reference is missing — see ucx-rs)",
            status_string(st)
        );

        native.context = context;

        // -- worker ----------------------------------------------------------
        let mut wparams: sys::ucp_worker_params_t = MaybeUninit::zeroed().assume_init();
        wparams.field_mask = sys::ucp_worker_params_field_UCP_WORKER_PARAM_FIELD_THREAD_MODE as u64;
        wparams.thread_mode = sys::ucs_thread_mode_t_UCS_THREAD_MODE_SINGLE;

        let mut worker: sys::ucp_worker_h = std::ptr::null_mut();
        let st = sys::ucp_worker_create(context, &wparams, &mut worker);
        if st != sys::ucs_status_t_UCS_OK {
            anyhow::bail!("ucp_worker_create: {}", status_string(st));
        }

        native.worker = worker;

        // -- AM handlers -----------------------------------------------------
        let recv_shared = Arc::new(RecvShared {
            adapter: adapter.clone(),
            worker: Arc::clone(shared),
            stamp_inbound: config.ep_idle_timeout.is_some(),
        });
        for kind in 0..AM_KIND_COUNT {
            let arg = Arc::new(RecvArg {
                shared: Arc::clone(&recv_shared),
                kind,
            });
            let mut hp: sys::ucp_am_handler_param_t = MaybeUninit::zeroed().assume_init();
            hp.field_mask = (sys::ucp_am_handler_param_field_UCP_AM_HANDLER_PARAM_FIELD_ID
                | sys::ucp_am_handler_param_field_UCP_AM_HANDLER_PARAM_FIELD_CB
                | sys::ucp_am_handler_param_field_UCP_AM_HANDLER_PARAM_FIELD_ARG)
                as u64;
            hp.id = (AM_ID_BASE as u32) + kind as u32;
            hp.cb = Some(recv_trampoline);
            hp.arg = Arc::as_ptr(&arg) as *mut c_void;
            native.recv_args.push(arg);
            let st = sys::ucp_worker_set_am_recv_handler(worker, &hp);
            if st != sys::ucs_status_t_UCS_OK {
                anyhow::bail!("set_am_recv_handler(kind {kind}): {}", status_string(st));
            }
        }

        // -- address + limits ------------------------------------------------
        let mut attr: sys::ucp_worker_attr_t = MaybeUninit::zeroed().assume_init();
        attr.field_mask = (sys::ucp_worker_attr_field_UCP_WORKER_ATTR_FIELD_ADDRESS
            | sys::ucp_worker_attr_field_UCP_WORKER_ATTR_FIELD_MAX_AM_HEADER)
            as u64;
        let st = sys::ucp_worker_query(worker, &mut attr);
        if st != sys::ucs_status_t_UCS_OK {
            anyhow::bail!("ucp_worker_query: {}", status_string(st));
        }
        let worker_addr =
            std::slice::from_raw_parts(attr.address as *const u8, attr.address_length).to_vec();
        sys::ucp_worker_release_address(worker, attr.address);
        // The sender tag rides in UCX's header, so velo's share is smaller.
        let max_am_header = attr.max_am_header.saturating_sub(SENDER_TAG_LEN);

        let mut efd: c_int = -1;
        let st = sys::ucp_worker_get_efd(worker, &mut efd);
        if st != sys::ucs_status_t_UCS_OK {
            anyhow::bail!("ucp_worker_get_efd: {}", status_string(st));
        }

        shared.doorbell.install(worker);
        native.worker = std::ptr::null_mut();
        native.context = std::ptr::null_mut();

        Ok((
            WorkerState {
                context,
                worker,
                efd,
                eps: HashMap::new(),
                err_events: Arc::new(Mutex::new(Vec::new())),
                regions: HashMap::new(),
                rma_ops: HashMap::new(),
                next_op_id: 1,
                next_ep_generation: 1,
                rma_completions: Arc::new(Mutex::new(Vec::new())),
                seen_reg_epoch: shared.reg_epoch.load(Ordering::Acquire),
                shared: Arc::clone(shared),
                config: config.clone(),
                _recv_args: std::mem::take(&mut native.recv_args),
                parked_for_close: Vec::new(),
                tearing_down: false,
                pending_closes: Vec::new(),
                now: shared.reaper_clock.now(),
                next_ep_scan: shared.reaper_clock.now(),
                seen_senders: 0,
                sender_scratch: Vec::with_capacity(SENDER_SLOTS),
                am_header: Vec::new(),
            },
            StartupOut {
                worker_addr,
                max_am_header,
            },
        ))
    }
}

/// Drain up to `budget` commands. Returns `(observed_empty, keep_running)`.
fn drain_ring(
    state: &mut WorkerState,
    ring_rx: &mut CommandReceiver,
    budget: usize,
    last_activity: &mut Instant,
) -> (bool, bool) {
    let mut drained = 0;
    while drained < budget {
        match ring_rx.try_recv() {
            Ok(cmd) => {
                drained += 1;
                *last_activity = Instant::now();
                // A panicking user `on_error` handler must not unwind past the
                // loop and skip teardown.
                let cont = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    state.handle_cmd(cmd)
                }))
                .unwrap_or_else(|_| {
                    warn!("ucx: panic while handling a command (continuing)");
                    true
                });
                #[cfg(test)]
                state.shared.cmds_handled.fetch_add(1, Ordering::Release);
                if !cont {
                    return (false, false);
                }
            }
            Err(tokio::sync::mpsc::error::TryRecvError::Empty) => return (true, true),
            Err(tokio::sync::mpsc::error::TryRecvError::Disconnected) => return (true, false),
        }
    }
    (false, true)
}

/// Test seam: clear `cell`, then sleep once for the milliseconds it held.
///
/// The order is load-bearing. A test that sees the cell read zero knows the
/// progress thread has taken the value and is in, or entering, the sleep, with
/// no progress call left before it.
/// `an_rma_get_slower_than_the_timeout_restarts_the_idle_clock` relies on that
/// to post its GET while the owner is stalled.
///
/// A load first, so the benchmarks in the test build pay no read-modify-write
/// per pass.
#[cfg(test)]
fn take_test_delay(cell: &AtomicU64) {
    if cell.load(Ordering::Relaxed) != 0 {
        let ms = cell.swap(0, Ordering::Relaxed);
        std::thread::sleep(Duration::from_millis(ms));
    }
}

/// Test seam: wait while `hold` is set, with `held` raised meanwhile; see
/// `progress_hold` and `pre_progress_hold`.
#[cfg(test)]
fn wait_while_held(hold: &AtomicBool, held: &AtomicBool) {
    if hold.load(Ordering::Acquire) {
        held.store(true, Ordering::Release);
        while hold.load(Ordering::Acquire) {
            std::thread::sleep(Duration::from_micros(100));
        }
        held.store(false, Ordering::Release);
    }
}

fn run_loop(mut state: WorkerState, mut ring_rx: CommandReceiver) {
    const DRAIN_BUDGET: usize = 64;

    let spin_window = Duration::from_micros(state.config.spin_us);
    // Only the idle reaper reads `state.now`, so a worker without it skips the
    // two clock reads per pass.
    let reaper_on = state.config.ep_idle_timeout.is_some();
    // Post-progress drain bound: enough to empty a full ring plus a burst of
    // racing submitters, without risking an unbounded loop under saturation.
    let flush_budget = state.config.channel_capacity + DRAIN_BUDGET;
    let mut last_activity = Instant::now();

    'outer: loop {
        if state.shared.shutdown_requested.load(Ordering::Acquire) {
            break 'outer;
        }
        #[cfg(test)]
        take_test_delay(&state.shared.progress_stall_ms);
        #[cfg(test)]
        wait_while_held(&state.shared.progress_hold, &state.shared.progress_held);
        #[cfg(test)]
        state.shared.progress_passes.fetch_add(1, Ordering::Relaxed);
        // The reaper's clock. It is read here, again after the progress loop,
        // and after each `ucp_ep_create`, and only moves forward. The two
        // per-pass reads run only with the reaper on. Every
        // `EpEntry::last_used` stamp comes from it, and the scan at the end of
        // the pass reads it too. The one exception is `EpSends::drained_at`, a
        // real clock read in `send_trampoline`, which can be later than this
        // value. The scan's `saturating_duration_since` reads that as zero idle
        // time, which is correct.
        if reaper_on {
            state.now = state.shared.reaper_clock.now();
        }

        // -- drain the ring --------------------------------------------------
        let (_, keep_running) =
            drain_ring(&mut state, &mut ring_rx, DRAIN_BUDGET, &mut last_activity);
        if !keep_running {
            break 'outer;
        }

        #[cfg(test)]
        wait_while_held(
            &state.shared.pre_progress_hold,
            &state.shared.pre_progress_held,
        );

        // -- progress to quiescence -----------------------------------------
        // SAFETY: worker owned by this thread.
        while unsafe { sys::ucp_worker_progress(state.worker) } != 0 {
            last_activity = Instant::now();
        }
        #[cfg(test)]
        {
            let ms = state.shared.post_progress_stall_ms.load(Ordering::Relaxed);
            if ms != 0 {
                std::thread::sleep(Duration::from_millis(ms));
            }
        }
        // Read the clock again: one progress loop was measured at 526-573 ms
        // under load. Without this, the flush drain and `stamp_inbound_use`
        // below would stamp a frame received late in that loop with the time
        // the pass began, and the next scan could close the endpoint the frame
        // just used. The clock only moves forward, and a later stamp errs
        // toward keeping an endpoint open.
        if reaper_on {
            state.now = state.shared.reaper_clock.now();
        }

        // -- flush, then reap -------------------------------------------------
        // ORDERING INVARIANT (use-after-free guard): `Cmd::PongTo` and
        // `Cmd::ShuttingDownTo` carry raw `ucp_ep_h` pointers captured by the
        // recv trampoline, i.e. they are enqueued ONLY from AM callbacks,
        // which run ONLY inside `ucp_worker_progress` on this thread. The four
        // paths that free endpoints (`close_parked`, `revalidate_eps`,
        // `reap_failed_eps`, `reap_idle_eps`) therefore run only (a) after the
        // ring has been drained to empty following the progress call above,
        // and (b) via FORCE closes that
        // never call `ucp_worker_progress` themselves (`close_ep_raw` defers
        // any close request to `poll_pending_closes`). Together these make
        // "a reply command exists for an endpoint that has been freed"
        // unreachable. If the ring cannot be emptied (sustained saturation),
        // closing is postponed; a stale-but-unclosed endpoint stays valid and
        // merely fails posts, which is safe.
        let (observed_empty, keep_running) =
            drain_ring(&mut state, &mut ring_rx, flush_budget, &mut last_activity);
        if !keep_running {
            break 'outer;
        }
        // Deliberately NOT gated on `observed_empty` — see the RMA ordering
        // invariants in the module docs.
        state.drain_rma_completions();
        if observed_empty {
            // All four paths that free endpoints; all are only safe here (see
            // above).
            state.close_parked();
            state.revalidate_eps();
            state.reap_failed_eps();
            // Immediately before the reaper, so a frame that arrived during
            // this very pass counts as use. The AM callbacks that publish these
            // sightings ran inside the `ucp_worker_progress` above.
            state.stamp_inbound_use();
            // Last, deliberately: it should only ever consider endpoints the
            // three passes above have decided to keep, and it runs immediately
            // after `drain_rma_completions` so the in-flight registry it
            // consults is as fresh as this thread can make it.
            state.reap_idle_eps();
            #[cfg(test)]
            state.shared.passes.fetch_add(1, Ordering::Release);
        }
        state.poll_pending_closes();

        if !ring_rx.is_empty() {
            continue;
        }

        // -- adaptive spin ----------------------------------------------------
        if last_activity.elapsed() < spin_window {
            std::hint::spin_loop();
            continue;
        }

        // -- arm + park -------------------------------------------------------
        state.shared.doorbell.arm();
        if !ring_rx.is_empty() {
            state.shared.doorbell.disarm();
            continue;
        }
        // SAFETY: worker owned by this thread.
        let st = unsafe { sys::ucp_worker_arm(state.worker) };
        if st == sys::ucs_status_t_UCS_ERR_BUSY {
            state.shared.doorbell.disarm();
            continue;
        }
        if st != sys::ucs_status_t_UCS_OK {
            warn!("ucx: ucp_worker_arm: {}", status_string(st));
            state.shared.doorbell.disarm();
            continue;
        }
        let mut pfd = nix::libc::pollfd {
            fd: state.efd,
            events: nix::libc::POLLIN,
            revents: 0,
        };
        // SAFETY: plain poll(2) on a valid fd; EINTR treated as a wakeup.
        unsafe { nix::libc::poll(&mut pfd, 1, PARK_MS) };
        state.shared.doorbell.disarm();
        last_activity = Instant::now();
    }

    state.teardown(ring_rx);
}

impl WorkerState {
    /// Returns false when the loop should exit.
    fn handle_cmd(&mut self, cmd: Cmd) -> bool {
        match cmd {
            Cmd::Send(task) => {
                match self.ensure_ep(task.peer) {
                    Ok((ep, ep_sends)) => {
                        let kind = task.msg_type.as_u8();
                        // Message-type frames carry the REPLY flag so the
                        // receiver's drain gate can echo ShuttingDown without
                        // having registered us.
                        let reply = matches!(task.msg_type, MessageType::Message);
                        let op = Arc::new(OpState {
                            kind: OpKind::Frame {
                                _permit: task.permit,
                                header: task.header.clone(),
                                payload: task.payload.clone(),
                                on_error: task.on_error,
                            },
                            inflight: Arc::clone(&self.shared.inflight_ops),
                            ep_sends,
                        });
                        self.post_am(ep, kind, task.header, task.payload, reply, op);
                    }
                    Err(e) => task.fail(format!("ucx endpoint unavailable: {e}")),
                }
            }
            Cmd::Ping { peer, token } => {
                match self.ensure_ep(peer) {
                    Ok((ep, ep_sends)) => {
                        let header = Bytes::copy_from_slice(&token.to_le_bytes());
                        let op = Arc::new(OpState {
                            kind: OpKind::Control {
                                _hold: header.clone(),
                            },
                            inflight: Arc::clone(&self.shared.inflight_ops),
                            ep_sends,
                        });
                        self.post_am(ep, AM_KIND_PING, header, Bytes::new(), true, op);
                    }
                    Err(_) => {
                        // No endpoint can be created for this peer: drop the
                        // pending entry, which closes the oneshot and makes
                        // `check_health` resolve immediately with
                        // `ConnectionFailed` instead of waiting out its
                        // deadline.
                        self.shared.pending_pings.remove(&token);
                    }
                }
            }
            Cmd::PongTo { reply_ep, token } => {
                let header = Bytes::copy_from_slice(&token.to_le_bytes());
                let op = Arc::new(OpState {
                    kind: OpKind::Control {
                        _hold: header.clone(),
                    },
                    inflight: Arc::clone(&self.shared.inflight_ops),
                    // A reply endpoint UCX handed the recv callback. It is not
                    // looked up in `eps`, so it carries no send count.
                    ep_sends: None,
                });
                self.post_am(
                    reply_ep as sys::ucp_ep_h,
                    AM_KIND_PONG,
                    header,
                    Bytes::new(),
                    false,
                    op,
                );
            }
            Cmd::ShuttingDownTo { reply_ep, header } => {
                let op = Arc::new(OpState {
                    kind: OpKind::Control {
                        _hold: header.clone(),
                    },
                    inflight: Arc::clone(&self.shared.inflight_ops),
                    // A reply endpoint UCX handed the recv callback. It is not
                    // looked up in `eps`, so it carries no send count.
                    ep_sends: None,
                });
                self.post_am(
                    reply_ep as sys::ucp_ep_h,
                    MessageType::ShuttingDown.as_u8(),
                    header,
                    Bytes::new(),
                    false,
                    op,
                );
            }
            Cmd::MapRegion {
                ptr,
                len,
                region_id,
                keepalive,
                reply,
            } => {
                // `send` hands the value back when the receiver is already gone,
                // which is the only signal that the caller's future was dropped.
                // The region id died with it, so nobody can ever unmap this —
                // roll it back here rather than pin the caller's memory forever.
                let sent = reply.send(self.map_region(ptr, len, region_id, keepalive));
                #[cfg(test)]
                if sent.is_ok() {
                    self.shared
                        .map_replies_delivered
                        .fetch_add(1, Ordering::Release);
                }
                if let Err(Ok(orphan)) = sent {
                    debug!(
                        "ucx: rolling back region {} (map_region caller went away)",
                        orphan.region_id
                    );
                    if let Some(entry) = self.regions.remove(&orphan.region_id) {
                        let _ = self.unmap_entry(entry);
                    }
                }
            }
            Cmd::UnmapRegion { region_id, reply } => self.unmap_region(region_id, reply),
            Cmd::RmaGet(cmd) => self.rma_get(*cmd),
            Cmd::RmaEndpoint {
                peer,
                incarnation,
                reply,
            } => {
                let _ = reply.send(self.rma_endpoint(peer, incarnation));
            }
            Cmd::EnsureEp { peer } => {
                // Fire-and-forget wireup. A failure is not reported anywhere:
                // the peer may not be reachable yet, or may have been
                // deregistered between the push and here, and the next real use
                // retries from scratch either way.
                if let Err(e) = self.ensure_ep(peer) {
                    debug!("ucx: eager endpoint to {peer} not established: {e}");
                }
            }
            Cmd::Shutdown => return false,
        }
        true
    }

    /// Post one AM. Consumes `op` per the three-exit discipline (module docs).
    ///
    /// The header on the wire is this worker's incarnation followed by
    /// `header`. It is built in a reused buffer: `UCP_AM_SEND_FLAG_COPY_HEADER`
    /// makes UCX copy the header before the call returns, so the buffer is
    /// free again at once and no send allocates.
    fn post_am(
        &mut self,
        ep: sys::ucp_ep_h,
        kind: u8,
        header: Bytes,
        payload: Bytes,
        reply: bool,
        op: Arc<OpState>,
    ) {
        self.shared.inflight_ops.fetch_add(1, Ordering::AcqRel);
        op.begin_ep_send();
        let user_data = Arc::into_raw(op) as *mut c_void;

        // SAFETY: header/payload are owned by the OpState referenced from
        // user_data; they outlive the operation by construction.
        let mut param: sys::ucp_request_param_t = unsafe { MaybeUninit::zeroed().assume_init() };
        param.op_attr_mask = sys::ucp_op_attr_t_UCP_OP_ATTR_FIELD_CALLBACK
            | sys::ucp_op_attr_t_UCP_OP_ATTR_FIELD_USER_DATA
            | sys::ucp_op_attr_t_UCP_OP_ATTR_FIELD_FLAGS;
        param.flags = sys::ucp_send_am_flags_UCP_AM_SEND_FLAG_EAGER
            | sys::ucp_send_am_flags_UCP_AM_SEND_FLAG_COPY_HEADER
            | if reply {
                sys::ucp_send_am_flags_UCP_AM_SEND_FLAG_REPLY
            } else {
                0
            };
        param.cb.send = Some(send_trampoline);
        param.user_data = user_data;

        self.am_header.clear();
        self.am_header
            .extend_from_slice(&self.shared.incarnation.to_le_bytes());
        self.am_header.extend_from_slice(&header);

        // SAFETY: ep is a live endpoint on this worker; buffers per above.
        let ptr = unsafe {
            sys::ucp_am_send_nbx(
                ep,
                (AM_ID_BASE as u32) + kind as u32,
                self.am_header.as_ptr() as *const c_void,
                self.am_header.len(),
                payload.as_ptr() as *const c_void,
                payload.len(),
                &param,
            )
        };

        match decode_status_ptr(ptr) {
            Ok(Some(_request)) => {
                // Exit 2: the trampoline owns the Arc and frees the request.
            }
            Ok(None) => {
                // Exit 1: completed inline; the callback is ignored even
                // though it was set — reclaim and drop.
                // SAFETY: reclaiming the Arc we leaked above; UCX will not
                // touch user_data for an inline-completed op.
                let state = unsafe { Arc::from_raw(user_data as *const OpState) };
                state.inflight.fetch_sub(1, Ordering::AcqRel);
                state.end_ep_send();
                drop(state);
            }
            Err(status) => {
                // Exit 3: failed synchronously; no callback. `complete` runs
                // a user error handler — guard against unwinding.
                // SAFETY: as above.
                let state = unsafe { Arc::from_raw(user_data as *const OpState) };
                state.inflight.fetch_sub(1, Ordering::AcqRel);
                state.end_ep_send();
                let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    state.complete(status)
                }));
            }
        }
    }

    /// The endpoint to `peer`, created if there is none, with its send count
    /// (see [`EpSends`]) for an op about to be posted on it.
    fn ensure_ep(
        &mut self,
        peer: InstanceId,
    ) -> anyhow::Result<(sys::ucp_ep_h, Option<Arc<EpSends>>)> {
        let blob = self
            .shared
            .peers
            .get(&peer)
            .map(|e| e.value().clone())
            .ok_or_else(|| anyhow::anyhow!("peer {peer} not registered"))?;
        if let Some(entry) = self.eps.get_mut(&peer) {
            if entry.incarnation == blob.incarnation {
                // The freshness stamp for every path that resolves an
                // endpoint by peer — `Cmd::Send`, `Cmd::Ping`, `Cmd::EnsureEp`,
                // and `prepare_get`'s RMA lookup — so there is exactly one
                // place that can forget to record a use. Replies
                // (`Cmd::PongTo`, `Cmd::ShuttingDownTo`) do not come here; they
                // rely on the inbound stamp (see the module docs).
                entry.last_used = self.now;
                return Ok((entry.ep, entry.sends.clone()));
            }
            // The peer was re-registered with a new incarnation. Sends must
            // switch to a fresh endpoint NOW (the old incarnation may still be
            // reachable), but the old endpoint cannot be closed here: we are
            // inside a ring drain, and closing frees memory that a queued
            // reply command may still reference. Park it for the next safe
            // point (`close_parked`, run only after the ring is observed
            // empty).
            if let Some(old) = self.eps.remove(&peer) {
                debug!("ucx: peer {peer} re-registered; replacing endpoint");
                self.parked_for_close.push(old);
            }
        }

        let err_arg = Box::into_raw(Box::new(ErrArg {
            peer,
            failed: Arc::clone(&self.shared.failed_peers),
            err_events: Arc::clone(&self.err_events),
        }));

        // SAFETY: worker owned by this thread; the address bytes live across
        // the call (ucp_ep_create copies what it needs).
        let ep = unsafe {
            let mut params: sys::ucp_ep_params_t = MaybeUninit::zeroed().assume_init();
            params.field_mask = (sys::ucp_ep_params_field_UCP_EP_PARAM_FIELD_REMOTE_ADDRESS
                | sys::ucp_ep_params_field_UCP_EP_PARAM_FIELD_ERR_HANDLING_MODE
                | sys::ucp_ep_params_field_UCP_EP_PARAM_FIELD_ERR_HANDLER)
                as u64;
            params.address = blob.worker_addr.as_ptr() as *const sys::ucp_address_t;
            params.err_mode = sys::ucp_err_handling_mode_t_UCP_ERR_HANDLING_MODE_PEER;
            params.err_handler = sys::ucp_err_handler_t {
                cb: Some(err_trampoline),
                arg: err_arg as *mut c_void,
            };

            let mut ep: sys::ucp_ep_h = std::ptr::null_mut();
            let st = sys::ucp_ep_create(self.worker, &params, &mut ep);
            if st != sys::ucs_status_t_UCS_OK {
                drop(Box::from_raw(err_arg));
                anyhow::bail!("ucp_ep_create: {}", status_string(st));
            }
            ep
        };

        #[cfg(test)]
        {
            let ms = self.shared.ep_create_delay_ms.load(Ordering::Relaxed);
            if ms != 0 {
                std::thread::sleep(Duration::from_millis(ms));
            }
        }
        // `ucp_ep_create` can outlast the idle timeout: across 31 creates in
        // one process during the parallel UCX tests, the median was 630 ms. A
        // stamp from the clock read before the call would make the endpoint
        // older than the timeout at birth. A send in flight holds its endpoint
        // open by itself, but an endpoint with no send on it, such as an eager
        // one, has only this stamp. Advancing the pass clock, rather than
        // stamping this entry alone, keeps every later stamp in the pass and
        // the scan that ends it on one clock. It also makes endpoints stamped
        // earlier in this pass read as older by the time the create took,
        // which is their true age in wall-clock time.
        self.now = self.shared.reaper_clock.now();

        self.shared.failed_peers.remove(&peer);
        self.shared.eps_open.fetch_add(1, Ordering::Relaxed);
        let generation = self.next_ep_generation;
        self.next_ep_generation += 1;
        let sends = self
            .config
            .ep_idle_timeout
            .map(|_| Arc::new(EpSends::new(self.now, self.shared.reaper_clock.clone())));
        self.eps.insert(
            peer,
            EpEntry {
                ep,
                err_arg,
                incarnation: blob.incarnation,
                generation,
                last_used: self.now,
                sends: sends.clone(),
                born: self.now,
                peer_sent: false,
                retired: Arc::new(AtomicBool::new(false)),
            },
        );
        debug!("ucx: created endpoint to {peer}");
        Ok((ep, sends))
    }

    /// Close endpoints that `ensure_ep` replaced mid-drain.
    fn close_parked(&mut self) {
        for entry in std::mem::take(&mut self.parked_for_close) {
            self.close_ep(entry, true);
        }
    }

    /// Drop cached endpoints whose peer was re-registered with a different
    /// incarnation (or deregistered) since the endpoint was created. Runs on
    /// the cheap path only when `reg_epoch` moved.
    fn revalidate_eps(&mut self) {
        let epoch = self.shared.reg_epoch.load(Ordering::Acquire);
        if epoch == self.seen_reg_epoch {
            return;
        }
        self.seen_reg_epoch = epoch;
        let stale: Vec<InstanceId> = self
            .eps
            .iter()
            .filter(|(peer, entry)| match self.shared.peers.get(peer) {
                Some(blob) => blob.value().incarnation != entry.incarnation,
                None => true,
            })
            .map(|(peer, _)| *peer)
            .collect();
        for peer in stale {
            if let Some(entry) = self.eps.remove(&peer) {
                debug!("ucx: dropping stale endpoint to re-registered or unregistered peer {peer}");
                // The old incarnation is gone (or replaced); FORCE completes
                // its in-flight ops with CANCELED, driving our callbacks.
                self.close_ep(entry, true);
                // The endpoint's error handler can mark an unregistered
                // peer failed until the close above. No handler runs after
                // it, so clearing here leaves no entry behind.
                if !self.shared.peers.contains_key(&peer) {
                    self.shared.failed_peers.remove(&peer);
                }
            }
        }
    }

    /// Destroy endpoints whose error handler fired since the last pass.
    fn reap_failed_eps(&mut self) {
        let peers: Vec<InstanceId> = {
            let mut guard = self.err_events.lock().unwrap_or_else(|e| e.into_inner());
            std::mem::take(&mut *guard)
        };
        for peer in peers {
            // A GET the failure flushed can look like a refusal (see
            // `RmaOpState::refused`), so the record is not trusted past a
            // failure. A peer that really has no native GET is refused again
            // on its next GET, at the cost of one more fallback.
            self.shared.no_native_get.remove(&peer);
            if let Some(entry) = self.eps.remove(&peer) {
                // The ep already failed: FORCE-close is the only close that
                // cannot block on the dead peer.
                self.close_ep(entry, true);
            }
        }
    }

    /// Refresh [`EpEntry::last_used`] for endpoints to peers an inbound frame
    /// came from, matched by the sender's incarnation.
    ///
    /// The other half of "idle" — without it, idle would mean "we have not
    /// *sent*", and a peer that only ever sends to us would have its endpoint
    /// reaped underneath its own traffic.
    ///
    /// Runs only with the reaper configured: the stamps it writes are read by
    /// nothing else, and the match below is linear in the endpoints this worker
    /// holds open — few by construction in the deployments the reaper is for,
    /// but not a cost to impose on every default-configured process.
    fn stamp_inbound_use(&mut self) {
        if self.config.ep_idle_timeout.is_none() {
            return;
        }
        self.sender_scratch.clear();
        let overflowed = self
            .shared
            .senders
            .drain_into(&mut self.seen_senders, &mut self.sender_scratch);
        let now = self.now;
        if overflowed {
            // More distinct peers sent to us in this pass than the ring holds,
            // so some of their sightings are gone. Stamping every endpoint
            // cannot miss one of them. It keeps an idle endpoint open one
            // timeout longer, which only costs an idle endpoint's resources;
            // missing a stamp can cost a peer a frame.
            for entry in self.eps.values_mut() {
                entry.last_used = now;
            }
            return;
        }
        if self.sender_scratch.is_empty() {
            return;
        }
        let (mut stamped, mut unmatched) = (0u64, 0u64);
        for &seen in &self.sender_scratch {
            let mut hit = false;
            for entry in self.eps.values_mut() {
                if entry.incarnation as usize == seen {
                    entry.last_used = now;
                    // Only an exact sighting ends setup. The overflow path
                    // above stamps every endpoint without knowing which peers
                    // sent, so it leaves setup alone.
                    entry.peer_sent = true;
                    hit = true;
                }
            }
            // Unmatched is ordinary, not an anomaly: a peer we have never sent
            // to has no endpoint here to stamp.
            if hit {
                stamped += 1;
            } else {
                unmatched += 1;
            }
        }
        if stamped != 0 {
            self.shared
                .eps_stamped_inbound
                .fetch_add(stamped, Ordering::Relaxed);
        }
        if unmatched != 0 {
            self.shared
                .eps_inbound_unmatched
                .fetch_add(unmatched, Ordering::Relaxed);
        }
    }

    /// Close endpoints nothing has used for `ep_idle_timeout` (D9).
    ///
    /// See the module docs for the three rules this obeys — where it may run,
    /// what "in use" means, and why the close is FORCE. Disabled unless the
    /// timeout is configured, which is the default.
    fn reap_idle_eps(&mut self) {
        let Some(timeout) = self.config.ep_idle_timeout else {
            return;
        };
        if self.now < self.next_ep_scan {
            return;
        }
        self.next_ep_scan = self.now + ep_scan_period(timeout);
        if self.eps.is_empty() {
            return;
        }

        #[cfg(not(test))]
        let setup_bound = EP_SETUP_BOUND;
        #[cfg(test)]
        let setup_bound =
            Duration::from_millis(self.shared.ep_setup_bound_ms.load(Ordering::Relaxed));
        // Collected before anything is removed: `close_ep` takes `&mut self`,
        // and the map cannot be iterated across that.
        let idle: Vec<InstanceId> = self
            .eps
            .iter()
            .filter(|(peer, entry)| {
                self.now.saturating_duration_since(entry.last_activity()) > timeout
                    // An endpoint still being set up is not idle: its peer's
                    // first frame may be waiting on the peer's own endpoint
                    // creation.
                    && entry.set_up(self.now, setup_bound)
                    // A send in flight is a use: closing now would cancel it.
                    && !entry.has_send_in_flight()
                    // The in-flight exclusion for RMA. `rma_ops` holds every
                    // posted RMA operation that has not completed, and
                    // `drain_rma_completions` has just run, so this is the
                    // freshest answer available on this thread. Scanning it is
                    // O(outstanding ops) — a handful — once per scan period.
                    && !self.rma_ops.values().any(|op| op.peer == **peer)
            })
            .map(|(peer, _)| *peer)
            .collect();

        for peer in idle {
            if let Some(entry) = self.eps.remove(&peer) {
                // Test check: a reap of an endpoint whose peer sent a frame
                // within the timeout. It can never fire for a correct
                // reaper, at any load. A frame is received inside
                // `ucp_worker_progress`, and its time is read there. The pass
                // clock is read after the progress loop, so it is no earlier,
                // and `stamp_inbound_use` writes that clock to the endpoint
                // before this scan. Nothing between the clock read and this
                // scan runs an AM callback: the flush drain, the RMA drain and
                // the three close passes never call `ucp_worker_progress`. So
                // `last_used` is no earlier than the frame, and a reap needs
                // `now - last_used > timeout`.
                #[cfg(test)]
                if let Some(seen) = self
                    .shared
                    .last_inbound
                    .lock()
                    .get(&entry.incarnation)
                    .copied()
                    && self.now.saturating_duration_since(seen) <= timeout
                {
                    self.shared
                        .eps_reaped_while_active
                        .fetch_add(1, Ordering::Relaxed);
                }
                debug!("ucx: closing endpoint to {peer} after {timeout:?} idle");
                // NOTED RISK, for whoever changes close timing next. Every close
                // that existed before this one was reactive — a peer failed, or
                // was re-registered — so this is the first site that FORCE-closes
                // the endpoint of a peer that is alive and well. Two things make
                // that safe here. First, the reply commands carrying raw
                // `ucp_ep_h` values (`Cmd::PongTo`, `Cmd::ShuttingDownTo`) are
                // enqueued only from AM callbacks, and this block runs only
                // after the ring has been observed empty, so no such command
                // can name a closed endpoint. Second, a reply those commands
                // posted may ride this very endpoint without a send count (UCX
                // can hand the callback our own endpoint). The inbound frame
                // that caused it stamped this endpoint by the sender's
                // incarnation in `stamp_inbound_use`, earlier in this same
                // pass, so the scan cannot pick it for another timeout. A
                // future change that closes endpoints from anywhere else, or
                // before `stamp_inbound_use` in the pass, must re-establish
                // both rather than assume they still hold.
                self.close_ep(entry, true);
                self.shared.eps_closed_idle.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    /// Close one endpoint. `force` completes outstanding ops with CANCELED
    /// (driving our completion callbacks) instead of flushing to the peer.
    fn close_ep(&mut self, entry: EpEntry, force: bool) {
        self.close_ep_raw(entry, force)
    }

    /// Close one endpoint WITHOUT progressing the worker.
    ///
    /// This must not call `ucp_worker_progress`: progress runs AM callbacks,
    /// which can enqueue reply commands holding raw endpoint pointers, and a
    /// subsequent close in the same pass could then free one of those
    /// endpoints before the command is consumed (the use-after-free class
    /// the loop ordering exists to prevent). A close request that does not
    /// complete inline is parked in `pending_closes` and reaped by the main
    /// loop; the request does not reference the endpoint after close.
    fn close_ep_raw(&mut self, entry: EpEntry, force: bool) {
        // One of the three sites that retire an endpoint; the other two are in
        // teardown's Phase A, which issues its own `ucp_ep_close_nbx` rather
        // than coming through here. Every `EpEntry` passes through exactly one
        // of them, which is what keeps `eps_open` from drifting.
        self.shared.eps_open.fetch_sub(1, Ordering::Relaxed);
        entry.retired.store(true, Ordering::Release);
        // SAFETY: worker/ep owned by this thread; err_arg was leaked at
        // creation and UCX will not call the handler after close is issued.
        unsafe {
            let mut param: sys::ucp_request_param_t = MaybeUninit::zeroed().assume_init();
            if force {
                param.op_attr_mask = sys::ucp_op_attr_t_UCP_OP_ATTR_FIELD_FLAGS;
                param.flags = sys::ucp_ep_close_flags_t_UCP_EP_CLOSE_FLAG_FORCE;
            }
            let ptr = sys::ucp_ep_close_nbx(entry.ep, &param);
            if let Ok(Some(request)) = decode_status_ptr(ptr) {
                self.pending_closes.push(request);
            }
            drop(Box::from_raw(entry.err_arg));
        }
    }

    /// Free deferred close requests that have completed. Called from the main
    /// loop after progress; never blocks.
    fn poll_pending_closes(&mut self) {
        if self.pending_closes.is_empty() {
            return;
        }
        self.pending_closes.retain(|req| {
            // SAFETY: each entry is a live request handle owned by this thread
            // until freed here.
            let st = unsafe { sys::ucp_request_check_status(*req) };
            if st == sys::ucs_status_t_UCS_INPROGRESS {
                true
            } else {
                unsafe { sys::ucp_request_free(*req) };
                false
            }
        });
    }

    // -- RMA ---------------------------------------------------------------

    /// `ucp_mem_map` caller memory in place, then query the range UCX actually
    /// pinned and pack a remote key for it.
    ///
    /// `keepalive` is held from the map until a confirmed unmap. Before the
    /// map succeeds nothing is registered, so an early return drops it.
    fn map_region(
        &mut self,
        ptr: usize,
        len: usize,
        region_id: u64,
        keepalive: RegionKeepalive,
    ) -> Result<MappedRegion, RmaError> {
        if self.shared.shutdown_requested.load(Ordering::Acquire) {
            return Err(RmaError::ShuttingDown);
        }
        if ptr == 0 || len == 0 || ptr.checked_add(len).is_none() {
            return Err(RmaError::OutOfRange);
        }

        // SAFETY: the context is owned by this thread. ADDRESS|LENGTH without
        // ALLOCATE registers the caller's pages in place; NONBLOCK is omitted
        // so the mapping is complete when the call returns.
        let memh = unsafe {
            let mut params: sys::ucp_mem_map_params_t = MaybeUninit::zeroed().assume_init();
            params.field_mask = (sys::ucp_mem_map_params_field_UCP_MEM_MAP_PARAM_FIELD_ADDRESS
                | sys::ucp_mem_map_params_field_UCP_MEM_MAP_PARAM_FIELD_LENGTH)
                as u64;
            params.address = ptr as *mut c_void;
            params.length = len;
            let mut memh: sys::ucp_mem_h = std::ptr::null_mut();
            let st = sys::ucp_mem_map(self.context, &params, &mut memh);
            if st != sys::ucs_status_t_UCS_OK {
                return Err(RmaError::Ucx {
                    status_name: status_string(st),
                });
            }
            memh
        };
        // Registered from here: the memory may go only after an unmap succeeds.
        let keepalive = Keepalive::new(keepalive);

        let (requested_addr, requested_len) = (ptr as u64, len as u64);
        match self.describe_region(memh, requested_addr, requested_len, region_id) {
            Ok(region) => {
                self.regions.insert(
                    region_id,
                    RegionEntry {
                        memh,
                        requested_addr,
                        requested_len,
                        effective_addr: region.effective_addr,
                        effective_len: region.effective_len,
                        inflight: 0,
                        pending_unmap: Vec::new(),
                        keepalive,
                    },
                );
                self.shared.live_regions.fetch_add(1, Ordering::Relaxed);
                Ok(region)
            }
            Err(e) => {
                // SAFETY: `memh` was just produced by `ucp_mem_map` on this
                // context and is not referenced by any region entry, so nothing
                // can be using it.
                let st = unsafe { sys::ucp_mem_unmap(self.context, memh) };
                if st == sys::ucs_status_t_UCS_OK {
                    keepalive.release();
                }
                Err(e)
            }
        }
    }

    /// Second half of [`Self::map_region`]: query and pack. Split out so every
    /// failure between the map and the record unmaps `memh` exactly once.
    fn describe_region(
        &self,
        memh: sys::ucp_mem_h,
        requested_addr: u64,
        requested_len: u64,
        region_id: u64,
    ) -> Result<MappedRegion, RmaError> {
        // SAFETY: `memh` is a live handle from `ucp_mem_map` on this thread's
        // context; `attr` is fully initialised before the call.
        let (effective_addr, effective_len) = unsafe {
            let mut attr: sys::ucp_mem_attr_t = MaybeUninit::zeroed().assume_init();
            attr.field_mask = (sys::ucp_mem_attr_field_UCP_MEM_ATTR_FIELD_ADDRESS
                | sys::ucp_mem_attr_field_UCP_MEM_ATTR_FIELD_LENGTH)
                as u64;
            let st = sys::ucp_mem_query(memh, &mut attr);
            if st != sys::ucs_status_t_UCS_OK {
                return Err(RmaError::Ucx {
                    status_name: status_string(st),
                });
            }
            (attr.address as u64, attr.length as u64)
        };

        // UCX rounds the pinned range outward, so it must contain the request.
        // If it ever does not, every offset computation below is built on a lie
        // — refuse rather than register the region.
        let requested_end = requested_addr + requested_len;
        let effective_end = effective_addr
            .checked_add(effective_len)
            .ok_or(RmaError::OutOfRange)?;
        if effective_addr > requested_addr || effective_end < requested_end {
            warn!(
                "ucx: ucp_mem_query reported [{effective_addr:#x}, {effective_end:#x}) which does \
                 not contain the mapped range [{requested_addr:#x}, {requested_end:#x})"
            );
            return Err(RmaError::OutOfRange);
        }

        // `ucp_rkey_pack` is the only working packer: `ucp_memh_pack` without
        // `UCP_MEMH_PACK_FLAG_EXPORT` aborts the process via `ucs_fatal` (see
        // the ucx-rs consumer invariants). The buffer is copied out and released
        // immediately, so nothing UCX-allocated escapes this thread.
        // SAFETY: context and memh are owned by this thread; `buf`/`size` are
        // written by UCX and only read for `size` bytes when the call succeeds.
        let packed_rkey = unsafe {
            let mut buf: *mut c_void = std::ptr::null_mut();
            let mut size: usize = 0;
            let st = sys::ucp_rkey_pack(self.context, memh, &mut buf, &mut size);
            if st != sys::ucs_status_t_UCS_OK {
                return Err(RmaError::Ucx {
                    status_name: status_string(st),
                });
            }
            let packed = if buf.is_null() || size == 0 {
                Bytes::new()
            } else {
                Bytes::copy_from_slice(std::slice::from_raw_parts(buf as *const u8, size))
            };
            if !buf.is_null() {
                sys::ucp_rkey_buffer_release(buf);
            }
            packed
        };
        validate_packed_rkey(&packed_rkey)?;

        Ok(MappedRegion {
            region_id,
            effective_addr,
            effective_len,
            packed_rkey,
        })
    }

    /// Unmap now if the region is idle, otherwise attach the caller to the
    /// waiters already queued behind its last operation.
    ///
    /// Idempotent: an id naming no region answers `Ok(())`. "Nothing is mapped
    /// under this id" is the state the caller asked for, and reporting it as an
    /// error would make a retry after a cancelled unmap indistinguishable from a
    /// use-after-free bug.
    fn unmap_region(
        &mut self,
        region_id: u64,
        reply: tokio::sync::oneshot::Sender<Result<(), RmaError>>,
    ) {
        let Some(entry) = self.regions.get_mut(&region_id) else {
            let _ = reply.send(Ok(()));
            return;
        };
        entry.pending_unmap.push(reply);
        if entry.inflight > 0 {
            return;
        }
        let entry = self
            .regions
            .remove(&region_id)
            .expect("looked up immediately above");
        self.finish_unmap(entry);
    }

    /// Unmap an entry already out of `self.regions` and tell every waiter.
    fn finish_unmap(&self, mut entry: RegionEntry) {
        let waiters = std::mem::take(&mut entry.pending_unmap);
        let result = self.unmap_entry(entry);
        for waiter in waiters {
            let _ = waiter.send(result.clone());
        }
    }

    /// `ucp_mem_unmap` one region entry that is already out of `self.regions`.
    ///
    /// The entry's keepalive is released, and the region stops counting as
    /// registered, only when the unmap succeeds. A failed unmap leaks the
    /// keepalive, with the memory under it, and keeps the region counted, so
    /// the registry keeps the arena's budget charge.
    fn unmap_entry(&self, entry: RegionEntry) -> Result<(), RmaError> {
        // SAFETY: `memh` came from `ucp_mem_map` on this thread's context and
        // the entry has been removed from `self.regions`, so no further
        // operation can be posted against it.
        let st = unsafe { sys::ucp_mem_unmap(self.context, entry.memh) };
        #[cfg(test)]
        let st = if self.shared.fail_unmaps.load(Ordering::Relaxed) {
            sys::ucs_status_t_UCS_ERR_IO_ERROR
        } else {
            st
        };
        if st != sys::ucs_status_t_UCS_OK {
            // UCX may still have the region registered, so it stays counted
            // and the keepalive leaks with its memory as `entry` drops.
            return Err(RmaError::Ucx {
                status_name: status_string(st),
            });
        }
        self.shared.live_regions.fetch_sub(1, Ordering::Relaxed);
        entry.keepalive.release();
        Ok(())
    }

    /// The generation of the endpoint to `peer`, made if there is none. See
    /// [`RdmaEndpoint::endpoint`](super::rma::RdmaEndpoint::endpoint).
    fn rma_endpoint(&mut self, peer: InstanceId, incarnation: u64) -> Result<u64, RmaError> {
        if self.shared.shutdown_requested.load(Ordering::Acquire) {
            return Err(RmaError::ShuttingDown);
        }
        let registered = self
            .shared
            .peers
            .get(&peer)
            .map(|blob| blob.incarnation)
            .ok_or(RmaError::PeerNotRegistered(peer))?;
        // Before `ensure_ep`, as in `prepare_get`.
        if registered != incarnation {
            return Err(RmaError::PeerChanged(peer));
        }
        self.ensure_ep(peer)
            .map_err(|e| RmaError::EndpointUnavailable(e.to_string()))?;
        let entry = self
            .eps
            .get(&peer)
            .ok_or_else(|| RmaError::EndpointUnavailable("no endpoint".into()))?;
        // Only a registration between the two reads reaches this, as in
        // `prepare_get`.
        if entry.incarnation != incarnation {
            return Err(RmaError::PeerChanged(peer));
        }
        Ok(entry.generation)
    }

    /// Validate a GET, unpack its rkey and post it, or answer the caller.
    ///
    /// A GET that is not posted lets its hold go before the answer, so a
    /// caller that hears the answer finds its destination free.
    fn rma_get(&mut self, cmd: RmaGetCmd) {
        let RmaGetCmd { req, hold, reply } = cmd;
        match self.prepare_get(&req) {
            Err(e) => {
                drop(hold);
                let _ = reply.send(Err(e));
            }
            // Zero-length: UCX treats it as a no-op, so answer without posting.
            Ok(None) => {
                drop(hold);
                let _ = reply.send(Ok(()));
            }
            Ok(Some(prepared)) => self.post_get(prepared, hold, reply),
        }
    }

    /// Re-check everything the submitter checked, then unpack the rkey.
    ///
    /// Returns `Ok(None)` for a zero-length GET. The submit-side checks in
    /// [`RdmaEndpoint`](super::rma::RdmaEndpoint) exist to save a ring slot;
    /// these are the ones that guard UCX.
    fn prepare_get(&mut self, req: &RmaGetRequest) -> Result<Option<PreparedGet>, RmaError> {
        if self.shared.shutdown_requested.load(Ordering::Acquire) {
            return Err(RmaError::ShuttingDown);
        }
        let (memh, requested_addr, requested_len, effective_addr, effective_len, unmapping) = {
            let entry = self
                .regions
                .get(&req.local_region)
                .ok_or(RmaError::RegionNotFound)?;
            (
                entry.memh,
                entry.requested_addr,
                entry.requested_len,
                entry.effective_addr,
                entry.effective_len,
                !entry.pending_unmap.is_empty(),
            )
        };
        if unmapping {
            return Err(RmaError::RegionNotFound);
        }
        let end = req
            .local_offset
            .checked_add(req.len)
            .ok_or(RmaError::OutOfRange)?;
        if end > requested_len {
            return Err(RmaError::OutOfRange);
        }
        // The requested-range check above is what keeps a caller inside memory
        // the process owns; this one keeps the pointer inside what UCX pinned.
        //
        // Unreachable while `describe_region`'s containment check holds — the
        // requested range is a subset of the effective one, so anything that
        // passed above passes here — and therefore not covered by a test. It
        // stays because the map-time check is the only thing making it
        // unreachable: if `ucp_mem_query` ever reported a range it does not
        // pin, this is what stops a pointer built on that going to UCX. The
        // checked arithmetic is there for the same reason.
        let local_addr = requested_addr
            .checked_add(req.local_offset)
            .ok_or(RmaError::OutOfRange)?;
        let local_end = local_addr
            .checked_add(req.len)
            .ok_or(RmaError::OutOfRange)?;
        let effective_end = effective_addr
            .checked_add(effective_len)
            .ok_or(RmaError::OutOfRange)?;
        if local_addr < effective_addr || local_end > effective_end {
            return Err(RmaError::OutOfRange);
        }
        let registered = self
            .shared
            .peers
            .get(&req.peer)
            .map(|blob| blob.incarnation)
            .ok_or(RmaError::PeerNotRegistered(req.peer))?;
        if req.len == 0 {
            return Ok(None);
        }
        // Before `ensure_ep`, which for another incarnation would make an
        // endpoint only for the GET to be refused.
        if req.incarnation != registered {
            return Err(RmaError::PeerChanged(req.peer));
        }
        validate_packed_rkey(&req.packed_rkey)?;

        let ep = match req.endpoint {
            // A read of one segment may wire an endpoint.
            None => {
                self.ensure_ep(req.peer)
                    .map_err(|e| RmaError::EndpointUnavailable(e.to_string()))?
                    .0
            }
            // A segment of a longer read goes over its read's endpoint or
            // not at all. It makes no endpoint of its own.
            Some(generation) => {
                let now = self.now;
                let entry = self
                    .eps
                    .get_mut(&req.peer)
                    .filter(|entry| entry.generation == generation)
                    .ok_or(RmaError::EndpointChanged(req.peer))?;
                // The stamp `ensure_ep` gives every other use.
                entry.last_used = now;
                entry.ep
            }
        };
        let (incarnation, ep_retired) = {
            let entry = self
                .eps
                .get(&req.peer)
                .ok_or_else(|| RmaError::EndpointUnavailable("no endpoint".into()))?;
            (entry.incarnation, Arc::clone(&entry.retired))
        };
        // The check above read the peers map, which `register` writes from
        // any thread. This one reads the endpoint the GET goes over. Only a
        // registration that lands between the two reaches it, so no test
        // does.
        if req.incarnation != incarnation {
            return Err(RmaError::PeerChanged(req.peer));
        }

        // Two distinct over-reads, contained two different ways.
        //
        // The framing walk (stage 1 + stage 2) is contained by
        // `preparse_packed_rkey` above: it has proved every position UCX reads
        // to *drive* the walk lands inside `packed_rkey`. But UCX also reads
        // per-entry transport-key content past what the framing declares —
        // `uct_ib_rkey_unpack` reads a full `u64` regardless of the entry's
        // `len` byte — so a short IB entry sends the read up to 8 bytes past its
        // own content. That over-read is bounded by `RKEY_UNPACK_PAD`, not by the
        // pre-parse: an entry can begin no later than offset `MAX_PACKED_RKEY`,
        // and the buffer is `MAX_PACKED_RKEY + 512` long. So the blob is copied
        // into a padded buffer before it is unpacked.
        //
        // The `0xFF` filler is stage-2 defense-in-depth only. If the framing
        // walk ever escaped the pre-parse (it should not), stage 2 sets
        // `buffer_end = UINTPTR_MAX` and stops on the first `0xFF`
        // (`UCS_SYS_DEVICE_ID_UNKNOWN`, `ucp_rkey.c:820`), so `0xFF` fill
        // terminates it within one stride of the padding. It does NOT help a
        // runaway stage-1 walk — there `0xFF` is strictly worse than zero, since
        // each phantom entry then declares a 255-byte length (a ~16 KiB overrun
        // versus ~64 bytes with zero fill). The pre-parse is the sole stage-1
        // containment; the filler is only ever reached once stage 1 has already
        // completed within the blob.
        let mut unpack_buf = [0xFFu8; MAX_PACKED_RKEY + RKEY_UNPACK_PAD];
        unpack_buf[..req.packed_rkey.len()].copy_from_slice(&req.packed_rkey);

        // SAFETY: `ep` is live on this worker; the blob has passed
        // `preparse_packed_rkey`, so UCX's framing walk terminates within the
        // first `packed_rkey.len()` bytes, and any fixed-width transport-key
        // over-read past a short entry stays inside the `RKEY_UNPACK_PAD` tail of
        // this buffer.
        let rkey = unsafe {
            let mut rkey: sys::ucp_rkey_h = std::ptr::null_mut();
            let st = sys::ucp_ep_rkey_unpack(ep, unpack_buf.as_ptr() as *const c_void, &mut rkey);
            if st != sys::ucs_status_t_UCS_OK {
                return Err(RmaError::Ucx {
                    status_name: status_string(st),
                });
            }
            rkey
        };
        self.shared.live_rkeys.fetch_add(1, Ordering::Relaxed);
        #[cfg(test)]
        self.shared
            .rkey_counts
            .unpacked
            .fetch_add(1, Ordering::Relaxed);

        Ok(Some(PreparedGet {
            ep,
            rkey,
            memh,
            local_addr,
            remote_addr: req.remote_addr,
            len: req.len as usize,
            region_id: req.local_region,
            peer: req.peer,
            incarnation,
            ep_retired,
        }))
    }

    /// Post one `ucp_get_nbx`. Consumes `prepared`, `hold` and `reply`.
    ///
    /// The `RmaOpState` is fully built *before* the post because the completion
    /// callback may fire from inside `ucp_get_nbx` on this same thread.
    fn post_get(
        &mut self,
        prepared: PreparedGet,
        hold: RegionKeepalive,
        reply: tokio::sync::oneshot::Sender<Result<(), RmaError>>,
    ) {
        self.shared.inflight_ops.fetch_add(1, Ordering::AcqRel);
        if let Some(entry) = self.regions.get_mut(&prepared.region_id) {
            entry.inflight += 1;
        }
        let op_id = self.next_op_id;
        self.next_op_id += 1;
        let op = Arc::new(RmaOpState {
            rkey: Mutex::new(Some(prepared.rkey as usize)),
            peer: prepared.peer,
            incarnation: prepared.incarnation,
            hold: parking_lot::Mutex::new(Some(hold)),
            ep_retired: prepared.ep_retired,
            shutdown_requested: Arc::clone(&self.shared.shutdown_requested),
            failed_peers: Arc::clone(&self.shared.failed_peers),
            no_native_get: Arc::clone(&self.shared.no_native_get),
            peers: Arc::clone(&self.shared.peers),
            region_id: prepared.region_id,
            op_id,
            reply: Mutex::new(Some(reply)),
            inflight: Arc::clone(&self.shared.inflight_ops),
            live_rkeys: Arc::clone(&self.shared.live_rkeys),
            #[cfg(test)]
            rkey_counts: Arc::clone(&self.shared.rkey_counts),
            rma_completions: Arc::clone(&self.rma_completions),
        });
        // Registered before the post, not after: the completion callback can
        // fire from inside `ucp_get_nbx`, and "an operation UCX knows about has
        // a registry entry" has to hold at every instant in between.
        self.rma_ops.insert(op_id, Arc::clone(&op));
        let user_data = Arc::into_raw(op) as *mut c_void;

        // SAFETY: zeroed `ucp_request_param_t` is a valid "nothing set" value;
        // every field consulted is named in `op_attr_mask` below.
        let mut param: sys::ucp_request_param_t = unsafe { MaybeUninit::zeroed().assume_init() };
        // FLAG_NO_IMM_CMPL collapses the usual three-exit reclaim discipline to
        // one: the callback always fires, so the state is reclaimed there.
        param.op_attr_mask = sys::ucp_op_attr_t_UCP_OP_ATTR_FIELD_CALLBACK
            | sys::ucp_op_attr_t_UCP_OP_ATTR_FIELD_USER_DATA
            | sys::ucp_op_attr_t_UCP_OP_ATTR_FIELD_MEMH
            | sys::ucp_op_attr_t_UCP_OP_ATTR_FLAG_NO_IMM_CMPL;
        param.cb.send = Some(rma_trampoline);
        param.user_data = user_data;
        param.memh = prepared.memh;

        // SAFETY: `ep` and `rkey` are live on this worker, the destination is
        // inside the region `memh` covers (bounds-checked in `prepare_get`), and
        // the region cannot be unmapped while `inflight > 0`.
        let ptr = unsafe {
            sys::ucp_get_nbx(
                prepared.ep,
                prepared.local_addr as *mut c_void,
                prepared.len,
                prepared.remote_addr,
                prepared.rkey,
                &param,
            )
        };

        match decode_status_ptr(ptr) {
            Ok(Some(_request)) => {
                // The trampoline owns the state and frees the request.
            }
            Ok(None) => {
                // Unreachable under FLAG_NO_IMM_CMPL, and kept because the flag
                // is the only thing making it so: if a future UCX ignores it,
                // an inline completion suppresses the callback and this is the
                // path that reclaims the state.
                // SAFETY: reclaiming the Arc leaked above; UCX will not touch
                // `user_data` for an inline-completed operation.
                let state = unsafe { Arc::from_raw(user_data as *const RmaOpState) };
                state.inflight.fetch_sub(1, Ordering::AcqRel);
                state.complete(sys::ucs_status_t_UCS_OK);
            }
            Err(status) => {
                // Failed synchronously: no callback, so reclaim here.
                // SAFETY: as above.
                let state = unsafe { Arc::from_raw(user_data as *const RmaOpState) };
                state.inflight.fetch_sub(1, Ordering::AcqRel);
                state.complete(status);
            }
        }
    }

    /// Apply the region in-flight decrements handed over by [`rma_trampoline`],
    /// retire the completed operations, and resolve any unmap they release.
    fn drain_rma_completions(&mut self) {
        let completed: RmaCompletions = {
            let mut guard = self
                .rma_completions
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if guard.is_empty() {
                return;
            }
            std::mem::take(&mut *guard)
        };
        let reaper_on = self.config.ep_idle_timeout.is_some();
        for (region_id, op_id) in completed {
            // The operation has already answered its caller; teardown no longer
            // needs to know about it.
            let op = self.rma_ops.remove(&op_id);
            // The completion is a use of the endpoint, as a send's is. While
            // the operation was outstanding its registry entry kept the
            // endpoint open; without this stamp the last use on record is the
            // post, so a GET slower than the timeout would leave its endpoint
            // to be closed at the next scan. `self.now` was read after the
            // progress loop that ran the completion callback, so the stamp is
            // not early.
            if reaper_on
                && let Some(op) = op
                && let Some(entry) = self.eps.get_mut(&op.peer)
            {
                entry.last_used = self.now;
            }
            let released = match self.regions.get_mut(&region_id) {
                Some(entry) => {
                    entry.inflight = entry.inflight.saturating_sub(1);
                    entry.inflight == 0 && !entry.pending_unmap.is_empty()
                }
                None => false,
            };
            // During teardown the parked unmap waits for the worker to go.
            if released
                && !self.tearing_down
                && let Some(entry) = self.regions.remove(&region_id)
            {
                self.finish_unmap(entry);
            }
        }
    }

    /// Unmap every region, after `ucp_worker_destroy` and before `ucp_cleanup`.
    ///
    /// With the worker gone, no local operation can touch a region and no
    /// peer's GET can be served from one, so each waiter hears the unmap's own
    /// result. Deregistration needs the context, which `ucp_cleanup` frees
    /// next. A region whose unmap fails leaks its memory.
    fn unmap_regions_after_destroy(&mut self) {
        for (region_id, mut entry) in std::mem::take(&mut self.regions) {
            let waiters = std::mem::take(&mut entry.pending_unmap);
            let result = self.unmap_entry(entry);
            if let Err(e) = &result {
                warn!(
                    "ucx: unmapping region {region_id} at teardown failed: {e}; leaking its memory"
                );
            }
            #[cfg(test)]
            self.shared.teardown_log.lock().push(match result {
                Ok(()) => TeardownStep::RegionUnmapped,
                Err(_) => TeardownStep::RegionUnmapFailed,
            });
            for waiter in waiters {
                let _ = waiter.send(result.clone());
            }
        }
    }

    fn teardown(mut self, mut ring_rx: CommandReceiver) {
        debug!("ucx: progress thread tearing down");
        self.tearing_down = true;

        // Close before draining. A reserved send may still complete, and
        // blocking_recv waits for it before declaring the queue finished.
        ring_rx.close();
        while let Some(cmd) = ring_rx.blocking_recv() {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                cmd.refuse_for_shutdown();
            }));
        }
        drop(ring_rx);

        // No region is unmapped before `ucp_worker_destroy`: until the worker
        // is gone, a peer's GET can still read a region, and the owner cannot
        // see that GET. `unmap_regions_after_destroy` unmaps them all.
        self.drain_rma_completions();

        // Give RMA operations a bounded chance to finish while every endpoint
        // is still open, so a GET that is only slow still answers `Ok`. One
        // second is the budget the flush-close below used to give it, and the
        // same as each other bound here: `shutdown()`'s caller blocks on all
        // of them.
        let deadline = Instant::now() + RMA_DRAIN;
        while !self.rma_ops.is_empty() && Instant::now() < deadline {
            // SAFETY: worker owned by this thread.
            unsafe { sys::ucp_worker_progress(self.worker) };
            self.drain_rma_completions();
        }

        // Close every endpoint CONCURRENTLY under one global deadline, so
        // teardown latency is bounded by the slowest peer, not the sum. This
        // runs on `shutdown()`'s caller-blocking path.
        let entries: Vec<EpEntry> = {
            let eps = std::mem::take(&mut self.eps);
            let mut all: Vec<EpEntry> = eps.into_values().collect();
            all.append(&mut self.parked_for_close);
            all
        };
        // An RMA operation still outstanding gets a FORCE close, not a flush
        // close. A flush close waits for the operation, and once it has begun
        // nothing can cancel it: the FORCE close of Phase B is refused for an
        // endpoint already closed. A GET left like that is never completed, not
        // even by `ucp_worker_destroy`, which deletes the endpoint without
        // purging its `proto_reqs`, so its callback never runs and its rkey
        // and request leak. FORCE discards the lanes and then purges
        // `proto_reqs` with `UCS_ERR_CANCELED`, which runs the callback: the
        // caller is answered `RmaError::Ucx`, and the rkey is destroyed while
        // the worker still exists. Chosen by peer, as the idle reaper does,
        // because an operation names its peer and not its endpoint.
        let rma_peers: std::collections::HashSet<InstanceId> =
            self.rma_ops.values().map(|op| op.peer).collect();
        // Phase A: flush-mode close, all at once.
        let mut pending: Vec<(EpEntry, sys::ucs_status_ptr_t)> = Vec::new();
        for entry in entries {
            // SAFETY: `err_arg` was leaked at creation and is freed only when
            // the entry is closed, which has not happened yet.
            let peer = unsafe { (*entry.err_arg).peer };
            if rma_peers.contains(&peer) {
                debug!("ucx: force-closing endpoint to {peer} with rma op(s) in flight");
                self.close_ep_raw(entry, true);
                continue;
            }
            entry.retired.store(true, Ordering::Release);
            // SAFETY: worker/ep owned by this thread.
            let ptr = unsafe {
                let param: sys::ucp_request_param_t = MaybeUninit::zeroed().assume_init();
                sys::ucp_ep_close_nbx(entry.ep, &param)
            };
            match decode_status_ptr(ptr) {
                Ok(Some(req)) => pending.push((entry, req)),
                // Completed inline or failed: the ep is gone either way.
                _ => {
                    self.shared.eps_open.fetch_sub(1, Ordering::Relaxed);
                    // SAFETY: err_arg was leaked at creation.
                    unsafe { drop(Box::from_raw(entry.err_arg)) }
                }
            }
        }
        let deadline = Instant::now() + Duration::from_secs(1);
        while !pending.is_empty() && Instant::now() < deadline {
            // SAFETY: worker owned by this thread.
            unsafe { sys::ucp_worker_progress(self.worker) };
            // This progress loop is where a flushing endpoint's outstanding RMA
            // operations land, and their callers are answered here.
            self.drain_rma_completions();
            pending.retain(|(entry, req)| {
                // SAFETY: req is a live close request until freed here.
                let st = unsafe { sys::ucp_request_check_status(*req) };
                if st == sys::ucs_status_t_UCS_INPROGRESS {
                    true
                } else {
                    self.shared.eps_open.fetch_sub(1, Ordering::Relaxed);
                    unsafe {
                        sys::ucp_request_free(*req);
                        drop(Box::from_raw(entry.err_arg));
                    }
                    false
                }
            });
        }
        // Phase B: give up on whatever did not flush in time.
        //
        // Do not read this as "and now the outstanding operations get
        // cancelled". `ucp_ep_close_nbx` returns `UCS_ERR_NOT_CONNECTED` at its
        // `UCP_EP_FLAG_CLOSED` guard (`ucp_ep.c:2221`) for an endpoint Phase A
        // already close-initiated, so the FORCE flag buys nothing here: no
        // second discard, no `CANCELED` purge, no completion callbacks. What it
        // does is free the request and the leaked `ErrArg`. That is why an
        // endpoint with an RMA operation in flight was FORCE-closed in Phase A
        // instead of flush-closed.
        for (entry, req) in pending {
            // SAFETY: the flush-close request is abandoned; freeing it and
            // issuing the (guarded, hence no-op) force close is the documented
            // fallback.
            unsafe { sys::ucp_request_free(req) };
            self.close_ep_raw(entry, true);
        }

        // Drain in-flight operations so every OpState is dropped (and every
        // on_error fired) before the worker disappears.
        let deadline = Instant::now() + Duration::from_secs(1);
        while self.shared.inflight_ops.load(Ordering::Acquire) > 0 && Instant::now() < deadline {
            // SAFETY: worker owned by this thread.
            unsafe { sys::ucp_worker_progress(self.worker) };
            // An RMA completion answers its caller here.
            self.drain_rma_completions();
        }
        let leaked = self.shared.inflight_ops.load(Ordering::Acquire);
        if leaked > 0 {
            warn!("ucx: {leaked} operation(s) still in flight at teardown");
        }
        self.drain_rma_completions();
        // Answer the callers of any RMA operation that outlived the drain. Their
        // completion callbacks are UCX's to run or not; the `oneshot` senders
        // live inside request bookkeeping this thread is about to walk away
        // from, so nothing else will ever resolve them. Their holds stay until
        // the worker is destroyed.
        let abandoned = abandon_rma_ops(&mut self.rma_ops);
        // Deferred FORCE-close requests: give them a bounded chance to
        // complete, then free whatever remains (the worker is going away).
        let deadline = Instant::now() + Duration::from_millis(500);
        while !self.pending_closes.is_empty() && Instant::now() < deadline {
            // SAFETY: worker owned by this thread.
            unsafe { sys::ucp_worker_progress(self.worker) };
            self.poll_pending_closes();
        }
        for req in self.pending_closes.drain(..) {
            // SAFETY: abandoning an incomplete close request is the documented
            // fallback immediately before worker destruction.
            unsafe { sys::ucp_request_free(req) };
        }

        // No signal may race the destroy: retire zeroes the handle under the
        // doorbell mutex before we free it.
        self.shared.doorbell.retire();
        // SAFETY: sole owner, this thread.
        unsafe { sys::ucp_worker_destroy(self.worker) };
        #[cfg(test)]
        self.shared
            .teardown_log
            .lock()
            .push(TeardownStep::WorkerDestroyed);
        // No GET can write a destination now.
        release_holds(abandoned);
        // After the worker and before the context: the unmaps need the context.
        self.unmap_regions_after_destroy();
        // SAFETY: sole owner, this thread; the worker and every region are gone.
        unsafe { sys::ucp_cleanup(self.context) };
        #[cfg(test)]
        self.shared
            .teardown_log
            .lock()
            .push(TeardownStep::ContextCleaned);
        debug!("ucx: progress thread exited");
    }
}

/// Answer the caller of every operation whose completion callback has not run
/// yet, and return the operations.
///
/// Called once, after teardown's bounded in-flight drain has expired. An
/// operation still here was FORCE-closed in Phase A, but its lane discard
/// has not completed yet; `ucp_worker_destroy` completes it, and the caller
/// cannot be left awaiting a `oneshot` until then. Taking the reply out is
/// safe against the late callback by construction: it finds `None` and
/// stays silent.
///
/// The answer does not let the caller's hold go: UCX may still write the
/// destination. Pass the operations to [`release_holds`] once the worker is
/// destroyed.
fn abandon_rma_ops(ops: &mut HashMap<u64, Arc<RmaOpState>>) -> Vec<Arc<RmaOpState>> {
    ops.drain()
        .map(|(op_id, op)| {
            debug!("ucx: abandoning rma op {op_id} at teardown");
            op.resolve(Err(RmaError::ShuttingDown));
            op
        })
        .collect()
}

/// Let go of the holds of operations teardown answered before UCX finished
/// them.
///
/// Call it after `ucp_worker_destroy`, when no GET can write a destination. A
/// callback that ran inside the destroy already let its hold go. One that
/// never runs leaves its state, but not the hold, to UCX.
fn release_holds(abandoned: Vec<Arc<RmaOpState>>) {
    for op in abandoned {
        op.release_hold();
    }
}

/// Records the `OnceLock` slot type used by the transport for startup output.
pub(crate) type StartupSlot = OnceLock<StartupOut>;

#[cfg(test)]
mod keepalive_tests {
    use std::sync::Arc;

    use super::Keepalive;

    /// A keepalive that leaves the worker without a confirmed unmap leaks the
    /// memory under it. Freeing memory that UCX may still have registered
    /// hands a peer's GET freed pages, so the leak is the safe failure.
    #[test]
    fn a_keepalive_dropped_without_release_leaks_its_memory() {
        let memory = Arc::new([0u8; 64]);
        let held = Arc::downgrade(&memory);
        drop(Keepalive::new(memory));
        assert!(
            held.upgrade().is_some(),
            "the memory was freed without an unmap"
        );
    }

    /// A released keepalive lets the memory go.
    #[test]
    fn a_released_keepalive_frees_its_memory() {
        let memory = Arc::new([0u8; 64]);
        let held = Arc::downgrade(&memory);
        Keepalive::new(memory).release();
        assert!(held.upgrade().is_none());
    }
}

#[cfg(test)]
mod rma_op_tests {
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    use dashmap::DashMap;
    use tokio::sync::oneshot;
    use velo_ext::InstanceId;

    use super::{Cmd, RegionKeepalive, RmaOpState, SendTask, abandon_rma_ops, release_holds, sys};
    use crate::transports::ucx::rma::RmaError;

    type Answer = oneshot::Receiver<Result<(), RmaError>>;

    /// An operation as `post_get` builds it, with no key left to destroy.
    fn posted_op(
        hold: RegionKeepalive,
        reply: oneshot::Sender<Result<(), RmaError>>,
    ) -> Arc<RmaOpState> {
        Arc::new(RmaOpState {
            rkey: Mutex::new(None),
            peer: InstanceId::new_v4(),
            incarnation: 7,
            hold: parking_lot::Mutex::new(Some(hold)),
            ep_retired: Arc::new(AtomicBool::new(false)),
            shutdown_requested: Arc::new(AtomicBool::new(true)),
            failed_peers: Arc::new(DashMap::new()),
            no_native_get: Arc::new(DashMap::new()),
            peers: Arc::new(DashMap::new()),
            region_id: 1,
            op_id: 1,
            reply: Mutex::new(Some(reply)),
            inflight: Arc::new(AtomicUsize::new(0)),
            live_rkeys: Arc::new(AtomicI64::new(0)),
            rkey_counts: Arc::default(),
            rma_completions: Arc::new(Mutex::new(Vec::new())),
        })
    }

    /// One operation in the registry, its answer, and a probe on its hold.
    fn registry_of_one() -> (
        HashMap<u64, Arc<RmaOpState>>,
        Answer,
        std::sync::Weak<dyn std::any::Any + Send + Sync>,
    ) {
        let (reply, answer) = oneshot::channel();
        let hold: RegionKeepalive = Arc::new(());
        let probe = Arc::downgrade(&hold);
        (HashMap::from([(1, posted_op(hold, reply))]), answer, probe)
    }

    /// Teardown answers an operation UCX has not finished, and UCX can still
    /// write the destination after that answer. So the answer leaves the
    /// caller's hold alone. The hold goes when the late callback runs, or
    /// after the worker is destroyed if it never runs (test 22, the abandon
    /// path).
    ///
    /// Over tcp a FORCE close cancels the GET inside teardown's drain, so no
    /// transport test reaches this path.
    #[test]
    fn the_abandon_answer_keeps_the_hold_until_ucx_is_done() {
        let (mut ops, mut answer, probe) = registry_of_one();
        let abandoned = abandon_rma_ops(&mut ops);
        assert!(ops.is_empty());
        assert_eq!(answer.try_recv(), Ok(Err(RmaError::ShuttingDown)));
        assert!(
            probe.upgrade().is_some(),
            "the abandon answer let the hold go while UCX could still write"
        );
        abandoned[0].complete(sys::ucs_status_t_UCS_ERR_CANCELED);
        assert!(probe.upgrade().is_none(), "the late callback kept the hold");
        release_holds(abandoned);

        // No callback runs: the hold goes once the worker is destroyed.
        let (mut ops, _answer, probe) = registry_of_one();
        let abandoned = abandon_rma_ops(&mut ops);
        assert!(probe.upgrade().is_some());
        release_holds(abandoned);
        assert!(probe.upgrade().is_none());
    }

    /// A hold that records, as it is let go, whether the caller had its
    /// answer already.
    struct AnswerProbe {
        answer: Mutex<Answer>,
        answered_first: Arc<AtomicBool>,
    }

    impl Drop for AnswerProbe {
        fn drop(&mut self) {
            let answered = self
                .answer
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .try_recv()
                .is_ok();
            self.answered_first.store(answered, Ordering::SeqCst);
        }
    }

    /// A completed GET lets its hold go before it answers, so a caller that
    /// frees its buffer on the answer finds the range free.
    #[test]
    fn completion_lets_the_hold_go_before_it_answers() {
        let (reply, answer) = oneshot::channel();
        let answered_first = Arc::new(AtomicBool::new(true));
        let op = posted_op(
            Arc::new(AnswerProbe {
                answer: Mutex::new(answer),
                answered_first: Arc::clone(&answered_first),
            }),
            reply,
        );
        op.complete(sys::ucs_status_t_UCS_OK);
        assert!(
            !answered_first.load(Ordering::SeqCst),
            "the caller had its answer before the hold went"
        );
    }

    /// The command ring's slot is as big as its largest command, and every
    /// frame send moves a whole slot. A frame send's own task sets that size:
    /// a GET's command is boxed, and no other command is larger.
    #[test]
    fn no_command_widens_the_ring_slot_past_a_frame_send() {
        let (cmd, send) = (size_of::<Cmd>(), size_of::<SendTask>());
        assert!(
            cmd <= send,
            "a command slot is {cmd} bytes and a frame send needs only {send}"
        );
    }
}

#[cfg(test)]
mod initialization_tests {
    use super::{config_value, software_rma_requested_off, software_rma_switch_applies};

    /// velo reads an environment value as "software RMA off" exactly when UCX
    /// accepts it for `PROTO_EMULATION_ENABLE`. Every candidate here is a
    /// spelling of "off", so UCX accepting it means UCX turns emulation off.
    /// If the two disagree, velo warns (or stays silent) for a setting UCX
    /// does not apply the way velo thinks.
    #[test]
    fn documented_off_spellings_are_accepted_by_ucx() {
        use ucx_rs::sys;

        let mut config = std::ptr::null_mut();
        // SAFETY: UCX initializes this valid output pointer with an owned config.
        let status =
            unsafe { sys::ucp_config_read(std::ptr::null(), std::ptr::null(), &mut config) };
        assert_eq!(status, sys::ucs_status_t_UCS_OK);
        let candidates = [
            c"n", c"N", c"no", c"No", c"NO", c"off", c"Off", c"OFF", c"0", c"false", c" n",
        ];
        let results = candidates.map(|value| {
            // SAFETY: the config is live and both strings are NUL-terminated.
            let status = unsafe {
                sys::ucp_config_modify(config, c"PROTO_EMULATION_ENABLE".as_ptr(), value.as_ptr())
            };
            (value, status == sys::ucs_status_t_UCS_OK)
        });
        // SAFETY: this test owns the config and no context uses it.
        unsafe { sys::ucp_config_release(config) };
        for (value, ucx_accepts) in results {
            let text = value.to_str().expect("ASCII candidate");
            assert_eq!(
                software_rma_requested_off(true, Some(text)),
                ucx_accepts,
                "velo and UCX disagree on {text:?} (UCX accepts it: {ucx_accepts})"
            );
        }
    }

    /// The environment wins over velo's default, as for every `UCX_*`
    /// setting, so an operator's `n` must also lead to the version check.
    #[test]
    fn software_rma_is_requested_off_by_default_or_by_the_environment() {
        assert!(software_rma_requested_off(false, None));
        assert!(!software_rma_requested_off(true, None));
        for off in ["n", "N", "no", "NO", "off", "0"] {
            assert!(software_rma_requested_off(true, Some(off)), "{off}");
            assert!(software_rma_requested_off(false, Some(off)), "{off}");
        }
        for on in ["y", "yes", "1"] {
            assert!(!software_rma_requested_off(false, Some(on)), "{on}");
        }
        // UCX rejects these, and then the transport fails to start; velo must
        // not read them as off.
        for rejected in ["OFF", "Off", "false", " n"] {
            assert!(
                !software_rma_requested_off(true, Some(rejected)),
                "{rejected}"
            );
        }
    }

    /// The floor under which velo warns that software GET is still on. UCX
    /// 1.20 accepts `PROTO_EMULATION_ENABLE=n` and still emulates a GET over
    /// tcp; the vendored 1.22.0 refuses it. The release number plays no part.
    #[test]
    fn the_software_rma_switch_needs_ucx_1_22() {
        assert!(!software_rma_switch_applies(1, 17));
        assert!(!software_rma_switch_applies(1, 20));
        assert!(!software_rma_switch_applies(1, 21));
        assert!(software_rma_switch_applies(1, 22));
        assert!(software_rma_switch_applies(1, 23));
        assert!(software_rma_switch_applies(2, 0));
        assert!(!software_rma_switch_applies(0, 99));
    }

    #[test]
    fn configuration_strings_reject_nul_with_context() {
        for name in ["TLS", "NET_DEVICES"] {
            let error = config_value(name, "invalid\0value").unwrap_err();
            assert!(error.to_string().contains(name));
            assert!(error.to_string().contains("NUL"));
        }
        assert_eq!(config_value("TLS", "tcp").unwrap().as_bytes(), b"tcp");
    }
}
