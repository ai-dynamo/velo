// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! The one task that keeps this instance's attaches alive.
//!
//! An owner ends an attach at its deadline, and a renewal moves the deadline
//! out again. Each read registers its attach here when the owner grants it.
//! The renewer renews every live attach on an interval: 30% of the deadline
//! the grant states, so one renewal can be lost and the next still arrives
//! in time. A group is the reads on one owner over one route, and one round
//! renews the whole group.
//!
//! A renewal answer that says an attach ended tells its read to stop
//! pulling. A read leaves the renewer before it sends its done, and a later
//! answer for its attach finds nothing: from then on the done's verdict
//! decides the read.
//!
//! A read by chunks whose caller left is not renewed. Its transfer ends the
//! attach, but it can be waiting for a worker of the application, and the
//! renewer needs none. Renewals would then keep the owner's data, and its
//! shutdown, for as long as that wait lasts. A read with an arena or a bounce
//! place is renewed until its transfer ends it: a GET that it posted can
//! still run.
//!
//! # One task
//!
//! The task runs only while an attach is registered or a call is out. It
//! leaves when neither holds, and the next registration starts a new one.
//! Both decisions are made under the state lock, so no registration is left
//! without a task. A registration wakes a running task only when its attach
//! is due before the task's next planned round, because a wake makes the task
//! plan again, and a plan walks every registered attach. The task waits for
//! the calls it sent, so an answer that comes after its read left is still
//! taken in, and found to name nothing. A task that unwinds, or that its
//! runtime drops, clears its flags as it goes, so the next registration
//! replaces it. The task holds the messenger weakly, and so keeps no `Velo`
//! alive.
//!
//! # Calls
//!
//! A round splits its group into calls that fit the route both ways. A
//! request fits the route's eager budget, so it is never staged. A reply
//! fits the room the owner stated for the attach's answers, even when it
//! names every entry ended. No call passes 64 KiB either way. The calls go
//! out at once, each with a deadline of one interval, and each answer is
//! taken in when it comes. A group's next round starts once every call of
//! the last one answered or timed out, so a stalled owner holds up only its
//! own group.
//!
//! When not even one entry fits, the round sends nothing, and the renewer
//! warns once for the group. The reads go on: a read by chunks keeps its
//! attach alive with its pulls, and a read whose attach lapses learns it
//! from its done.

use std::collections::HashMap;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::time::{Duration, Instant};

use futures::FutureExt;
use futures::stream::{FuturesUnordered, StreamExt};
use tokio::sync::Notify;
use velo_ext::InstanceId;

use super::{Decision, contain_panic, drop_panic, panic_message};
use crate::TypedUnaryBuilder;
use crate::messenger::{ActiveMessageClient, Messenger};
use crate::rendezvous::handle::{AnchorId, DataHandle};
use crate::rendezvous::handlers::holds::RENEW;
use crate::rendezvous::protocol::{
    Answer, AttachGrant, Place, RenewAnswer, RenewEntry, RvRenewRequest, transfer_headers,
};
use crate::rendezvous::reader::TransferRoute;
use crate::rendezvous::store::holds::{Clock, HoldId};
use crate::transports::choice::{Route, TransportRoute};

/// The share of an attach's deadline between two renewals, in percent: 9 s
/// of the default 30 s.
const SHARE_PERCENT: u32 = 30;

/// The shortest interval. A grant near its owner's shutdown cutoff states a
/// short deadline, and a renewal then moves nothing.
const MIN_INTERVAL: Duration = Duration::from_millis(100);

/// The most bytes a renewal call carries each way, whatever the route takes.
const MAX_CALL_BYTES: usize = 64 << 10;

// The JSON sizes of a renewal call. `serde_json` encodes a typed call and
// its reply, and a UUID always encodes to 36 characters, so each entry adds
// the same bytes. A unit test pins them against the encoder.

/// A request of n >= 1 entries is `REQUEST_BASE + n * REQUEST_PER_ENTRY`
/// bytes.
const REQUEST_BASE: usize = 60;
const REQUEST_PER_ENTRY: usize = 98;
/// An answer that names n >= 1 ended attaches is `REPLY_BASE + n *
/// REPLY_PER_ID` bytes.
const REPLY_BASE: usize = 18;
const REPLY_PER_ID: usize = 39;
/// The largest refusal, `NotMine`, which an owner can send in place of any
/// answer.
const REFUSAL_LEN: usize = 67;

/// How long the renewer waits between two renewals of an attach whose grant
/// states `deadline_ms`.
fn interval(deadline_ms: u64) -> Duration {
    (Duration::from_millis(deadline_ms) * SHARE_PERCENT / 100).max(MIN_INTERVAL)
}

/// The most entries one call can carry. Its request fits `request_budget`,
/// and its reply fits `reply_room` when it names every entry ended, or when
/// it is a refusal. Both are capped at [`MAX_CALL_BYTES`]. Zero when not
/// even one entry fits.
fn batch_len(request_budget: usize, reply_room: usize) -> usize {
    let request = request_budget.min(MAX_CALL_BYTES);
    let reply = reply_room.min(MAX_CALL_BYTES);
    if reply < REFUSAL_LEN {
        return 0;
    }
    let by_request = request.saturating_sub(REQUEST_BASE) / REQUEST_PER_ENTRY;
    let by_reply = reply.saturating_sub(REPLY_BASE) / REPLY_PER_ID;
    by_request.min(by_reply)
}

/// The reads on one owner over one route. The route and the strict marker
/// are the read's own, so a renewal takes the path its attach took.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct GroupKey {
    owner: InstanceId,
    route: TransportRoute,
    named: bool,
}

struct Entry {
    anchor: AnchorId,
    /// Set when a renewal answer says the attach ended.
    ended: Arc<AtomicBool>,
    /// Says whether the caller of a read by chunks left. None for a read that
    /// can have a GET in flight.
    chunked: Option<Arc<Decision>>,
    interval: Duration,
    /// The bytes the owner's answers to this attach can carry after their
    /// header: the grant's chunk size. A renewal's reply takes the same
    /// route with the same headers, which carry no trace context in either
    /// task.
    reply_room: usize,
    /// When it is due again, by the renewer's clock.
    due: Instant,
}

impl Entry {
    /// Whether the attach still needs its renewals.
    fn wanted(&self) -> bool {
        let left = self.chunked.as_ref().is_some_and(|read| read.left());
        !self.ended.load(Ordering::Acquire) && !left
    }
}

#[derive(Default)]
struct Group {
    entries: HashMap<HoldId, Entry>,
    /// The calls of the group's round that have not answered. A round is
    /// planned with one, and launched with one for each call it sends. The
    /// next round waits until none is out.
    calls_out: usize,
    /// The last round found no call that fits, and said so.
    warned: bool,
}

#[derive(Default)]
struct State {
    groups: HashMap<GroupKey, Group>,
    /// A task runs, or is about to.
    running: bool,
    /// When the task plans again unless something wakes it, as its last
    /// plan set it. `None` when no plan set a time.
    wake_at: Option<Instant>,
}

impl State {
    /// No attach is registered.
    fn empty(&self) -> bool {
        self.groups.values().all(|group| group.entries.is_empty())
    }

    /// No attach is registered, and no call is out.
    fn idle(&self) -> bool {
        self.groups
            .values()
            .all(|group| group.entries.is_empty() && group.calls_out == 0)
    }
}

/// What a task sends with and runs on.
struct Link {
    messenger: Weak<Messenger>,
    runtime: tokio::runtime::Handle,
}

/// The attaches this instance renews, and the task that renews them.
#[derive(Default)]
pub(crate) struct Renewer {
    state: parking_lot::Mutex<State>,
    wake: Notify,
    clock: Clock,
    link: OnceLock<Link>,
    /// Tasks started.
    #[cfg(test)]
    spawned: std::sync::atomic::AtomicUsize,
    /// Wakes that registrations sent the task.
    #[cfg(test)]
    woken: std::sync::atomic::AtomicUsize,
    /// Entries a renewal answer marked ended.
    #[cfg(test)]
    marked_ended: std::sync::atomic::AtomicUsize,
    /// Attaches a renewal answer named ended after their read left.
    #[cfg(test)]
    ignored: std::sync::atomic::AtomicUsize,
    /// Rounds that sent nothing, because not even one entry fit.
    #[cfg(test)]
    unfit: std::sync::atomic::AtomicUsize,
    /// Calls that got no answer, or panicked.
    #[cfg(test)]
    failed: std::sync::atomic::AtomicUsize,
    /// The deadline of every call, in place of the interval.
    #[cfg(test)]
    call_deadline: parking_lot::Mutex<Option<Duration>>,
}

impl Renewer {
    /// The messenger the task sends with, held weakly, and the runtime it
    /// runs on. Set once, by `register_handlers`. Until then no task starts.
    pub(crate) fn set_link(&self, messenger: Weak<Messenger>, runtime: tokio::runtime::Handle) {
        let _ = self.link.set(Link { messenger, runtime });
    }

    /// Renew the attach `grant` names on `handle`, over `route`, until the
    /// returned renewal finishes or is dropped. The renewals of a chunked
    /// place also end once the caller leaves `decision`.
    pub(super) fn register(
        self: &Arc<Self>,
        handle: DataHandle,
        route: TransferRoute,
        grant: &AttachGrant,
        decision: &Arc<Decision>,
    ) -> Renewal {
        let key = GroupKey {
            owner: handle.owner(),
            route: route.route,
            named: route.named,
        };
        let ended = Arc::new(AtomicBool::new(false));
        let interval = interval(grant.deadline_ms);
        let due = self.clock.now() + interval;
        let entry = Entry {
            anchor: handle.id(),
            ended: Arc::clone(&ended),
            chunked: matches!(grant.place, Place::Chunked).then(|| Arc::clone(decision)),
            interval,
            reply_room: usize::try_from(grant.chunk_size).unwrap_or(usize::MAX),
            due,
        };
        let (start, wake) = {
            let mut state = self.state.lock();
            state
                .groups
                .entry(key)
                .or_default()
                .entries
                .insert(grant.attach_id, entry);
            let start = !std::mem::replace(&mut state.running, true);
            // A running task plans again at `wake_at`, and that plan reads
            // this entry. A wake makes it plan now, which walks every entry,
            // so wake it only for an entry due before then.
            let wake = !start && state.wake_at.is_none_or(|at| due < at);
            (start, wake)
        };
        if start {
            self.start();
        } else if wake {
            #[cfg(test)]
            self.woken.fetch_add(1, Ordering::SeqCst);
            self.wake.notify_one();
        }
        Renewal {
            renewer: Arc::clone(self),
            key,
            attach: grant.attach_id,
            ended,
        }
    }

    /// Start a task. The caller set `running`.
    fn start(self: &Arc<Self>) {
        let Some(link) = self.link.get() else {
            self.state.lock().running = false;
            return;
        };
        #[cfg(test)]
        self.spawned.fetch_add(1, Ordering::SeqCst);
        let task = Task {
            renewer: Arc::clone(self),
            messenger: link.messenger.clone(),
            left: false,
        };
        link.runtime.spawn(task.run());
    }

    /// Stop renewing the attach. A later answer for it finds nothing.
    fn remove(&self, key: GroupKey, attach: HoldId) {
        let empty = {
            let mut state = self.state.lock();
            if let Some(group) = state.groups.get_mut(&key) {
                group.entries.remove(&attach);
                if group.entries.is_empty() && group.calls_out == 0 {
                    state.groups.remove(&key);
                }
            }
            state.empty()
        };
        if empty {
            // The task leaves once its calls are back, not at its next due
            // time.
            self.wake.notify_one();
        }
    }

    /// Under the lock: leave when no attach is registered and no call is
    /// out, or plan the round of each group that is due.
    fn next(&self) -> Next {
        let mut state = self.state.lock();
        if state.idle() {
            state.groups.clear();
            state.running = false;
            state.wake_at = None;
            return Next::Leave;
        }
        let now = self.clock.now();
        let mut rounds = Vec::new();
        let mut wake_at: Option<Instant> = None;
        for (key, group) in &mut state.groups {
            if group.calls_out > 0 {
                continue;
            }
            // Asked once for each entry: a caller can leave while this plans.
            let wanted: Vec<_> = group
                .entries
                .iter_mut()
                .filter(|(_, entry)| entry.wanted())
                .collect();
            let Some(due) = wanted.iter().map(|(_, entry)| entry.due).min() else {
                continue;
            };
            if due > now {
                wake_at = Some(wake_at.map_or(due, |at| at.min(due)));
                continue;
            }
            let mut entries = Vec::with_capacity(wanted.len());
            let mut deadline = Duration::MAX;
            let mut reply_room = usize::MAX;
            for (attach, entry) in wanted {
                entries.push(RenewEntry {
                    anchor: entry.anchor,
                    attach: *attach,
                });
                entry.due = now + entry.interval;
                deadline = deadline.min(entry.interval);
                reply_room = reply_room.min(entry.reply_room);
            }
            // A round that sends no call gets no answer to wake the task,
            // so the group keeps a wake at its next due time.
            let next_due = now + deadline;
            wake_at = Some(wake_at.map_or(next_due, |at| at.min(next_due)));
            group.calls_out = 1;
            rounds.push(RoundPlan {
                key: *key,
                entries,
                deadline,
                reply_room,
            });
        }
        state.wake_at = wake_at;
        Next::Work { rounds, wake_at }
    }

    /// Split a planned round into calls that fit the route both ways, and
    /// note how many go out. A round where not even one entry fits sends
    /// nothing.
    fn launch(&self, client: &ActiveMessageClient, plan: RoundPlan) -> Vec<Call> {
        let RoundPlan {
            key,
            entries,
            deadline,
            reply_room,
        } = plan;
        #[cfg(test)]
        let deadline = self.call_deadline.lock().unwrap_or(deadline);
        let headers = transfer_headers(key.named);
        let budget = client.effective_eager_payload(
            key.owner,
            Route::Named(key.route.origin),
            RENEW,
            headers.as_ref(),
        );
        let calls: Vec<Call> = match batch_len(budget, reply_room) {
            0 => Vec::new(),
            len => entries
                .chunks(len)
                .map(|batch| Call {
                    key,
                    request: RvRenewRequest {
                        owner: key.owner,
                        entries: batch.to_vec(),
                    },
                    deadline,
                    headers: headers.clone(),
                })
                .collect(),
        };
        #[cfg(test)]
        if calls.is_empty() {
            self.unfit.fetch_add(1, Ordering::SeqCst);
        }
        if self.launched(key, calls.len()) {
            contain_panic(|| {
                tracing::warn!(
                    owner = %key.owner,
                    route = ?key.route,
                    request_budget = budget,
                    reply_room,
                    request_needs = REQUEST_BASE + REQUEST_PER_ENTRY,
                    reply_needs = REFUSAL_LEN,
                    "rendezvous: no renewal fits the route to this owner; its attaches are not \
                     renewed while that lasts"
                )
            });
        }
        calls
    }

    /// Note that a planned round of the group sent `calls` calls. Returns
    /// whether to warn that none fit: once, until a round fits again.
    fn launched(&self, key: GroupKey, calls: usize) -> bool {
        let mut state = self.state.lock();
        let Some(group) = state.groups.get_mut(&key) else {
            return false;
        };
        group.calls_out = calls;
        let unfit = calls == 0;
        let warn = unfit && !group.warned;
        group.warned = unfit;
        if group.entries.is_empty() && group.calls_out == 0 {
            state.groups.remove(&key);
        }
        warn
    }

    /// Take in a call's answer.
    fn apply(&self, done: CallDone) {
        #[cfg(test)]
        if done.failed {
            self.failed.fetch_add(1, Ordering::SeqCst);
        }
        let mut state = self.state.lock();
        let Some(group) = state.groups.get_mut(&done.key) else {
            return;
        };
        group.calls_out = group.calls_out.saturating_sub(1);
        for attach in done.ended {
            let entry = group.entries.get(&attach);
            #[cfg(test)]
            match entry {
                Some(_) => self.marked_ended.fetch_add(1, Ordering::SeqCst),
                None => self.ignored.fetch_add(1, Ordering::SeqCst),
            };
            // An attach whose read left finds nothing here.
            if let Some(entry) = entry {
                entry.ended.store(true, Ordering::Release);
            }
        }
        if group.entries.is_empty() && group.calls_out == 0 {
            state.groups.remove(&done.key);
        }
    }
}

#[cfg(test)]
impl Renewer {
    /// Move the renewal clock forward by `by`, and wake the task.
    pub(crate) fn advance(&self, by: Duration) {
        self.clock.advance(by);
        self.wake.notify_one();
    }

    /// Give every call `deadline` in place of the interval. The interval is
    /// real time, while a test moves only the clocks.
    pub(crate) fn set_call_deadline(&self, deadline: Duration) {
        *self.call_deadline.lock() = Some(deadline);
    }

    /// Tasks started so far.
    pub(crate) fn spawned(&self) -> usize {
        self.spawned.load(Ordering::SeqCst)
    }

    /// Attaches registered now.
    #[cfg_attr(
        not(all(target_os = "linux", feature = "ucx")),
        expect(dead_code, reason = "only the RDMA reader's tests use it")
    )]
    pub(crate) fn live(&self) -> usize {
        let state = self.state.lock();
        state.groups.values().map(|group| group.entries.len()).sum()
    }

    /// Whether a task runs.
    #[cfg_attr(
        not(all(target_os = "linux", feature = "ucx")),
        expect(dead_code, reason = "only the RDMA reader's tests use it")
    )]
    pub(crate) fn running(&self) -> bool {
        self.state.lock().running
    }

    /// Entries a renewal answer marked ended so far.
    pub(crate) fn marked_ended(&self) -> usize {
        self.marked_ended.load(Ordering::SeqCst)
    }

    /// Attaches a renewal answer named ended after their read left.
    #[cfg_attr(
        not(all(target_os = "linux", feature = "ucx")),
        expect(dead_code, reason = "only the RDMA reader's tests use it")
    )]
    pub(crate) fn ignored(&self) -> usize {
        self.ignored.load(Ordering::SeqCst)
    }

    /// Rounds that sent nothing so far, because not even one entry fit.
    pub(crate) fn unfit(&self) -> usize {
        self.unfit.load(Ordering::SeqCst)
    }

    /// Calls so far that got no answer, or panicked.
    pub(crate) fn failed(&self) -> usize {
        self.failed.load(Ordering::SeqCst)
    }
}

/// A read's place in the renewals.
pub(super) struct Renewal {
    renewer: Arc<Renewer>,
    key: GroupKey,
    attach: HoldId,
    ended: Arc<AtomicBool>,
}

impl Renewal {
    /// Whether a renewal answer said the attach ended.
    pub(super) fn ended(&self) -> bool {
        self.ended.load(Ordering::Acquire)
    }

    /// Leave the renewals before the done goes out. A renewal answer that
    /// comes later finds nothing.
    pub(super) fn finish(&self) {
        self.renewer.remove(self.key, self.attach);
    }
}

impl Drop for Renewal {
    fn drop(&mut self) {
        self.renewer.remove(self.key, self.attach);
    }
}

enum Next {
    Leave,
    Work {
        rounds: Vec<RoundPlan>,
        wake_at: Option<Instant>,
    },
}

/// The renewals of one group in one round.
struct RoundPlan {
    key: GroupKey,
    entries: Vec<RenewEntry>,
    /// The deadline of each call: the shortest interval among the entries.
    deadline: Duration,
    /// The least reply room among the entries.
    reply_room: usize,
}

/// One renewal call of a round.
struct Call {
    key: GroupKey,
    request: RvRenewRequest,
    deadline: Duration,
    headers: Option<HashMap<String, String>>,
}

/// What a call brought back: the attaches that ended.
struct CallDone {
    key: GroupKey,
    ended: Vec<HoldId>,
    /// The call got no answer, or panicked.
    #[cfg(test)]
    failed: bool,
}

/// The running task. Unless it left on its own, its drop clears `running`
/// and the calls it had out, so a task that unwinds, or that its runtime
/// drops, is replaced by the next registration.
struct Task {
    renewer: Arc<Renewer>,
    messenger: Weak<Messenger>,
    left: bool,
}

impl Drop for Task {
    fn drop(&mut self) {
        if !self.left {
            let mut state = self.renewer.state.lock();
            // The calls went with the task.
            state.groups.retain(|_, group| {
                group.calls_out = 0;
                !group.entries.is_empty()
            });
            state.running = false;
            state.wake_at = None;
        }
    }
}

impl Task {
    async fn run(mut self) {
        let mut calls = FuturesUnordered::new();
        loop {
            let (rounds, wake_at) = match self.renewer.next() {
                Next::Leave => {
                    self.left = true;
                    return;
                }
                Next::Work { rounds, wake_at } => (rounds, wake_at),
            };
            if !rounds.is_empty() {
                // The Messenger is dropped at once: a renewal must not keep
                // its final drop from running.
                let Some(client) = self
                    .messenger
                    .upgrade()
                    .map(|messenger| Arc::clone(messenger.client()))
                else {
                    self.leave();
                    return;
                };
                for plan in rounds {
                    for one in self.renewer.launch(&client, plan) {
                        calls.push(call(Arc::clone(&client), one));
                    }
                }
            }
            let sleep = wake_at.map(|at| at.saturating_duration_since(self.renewer.clock.now()));
            tokio::select! {
                Some(done) = calls.next(), if !calls.is_empty() => self.renewer.apply(done),
                () = self.renewer.wake.notified() => {}
                () = sleep_for(sleep) => {}
            }
        }
    }

    /// Leave with attaches still registered: the messenger is gone, so
    /// nothing can be sent.
    fn leave(&mut self) {
        let mut state = self.renewer.state.lock();
        state.groups.clear();
        state.running = false;
        state.wake_at = None;
        self.left = true;
    }
}

/// Sleep for `duration`, or forever when there is none.
async fn sleep_for(duration: Option<Duration>) {
    match duration {
        Some(duration) => tokio::time::sleep(duration).await,
        None => std::future::pending().await,
    }
}

/// Send one renewal call. No panic leaves it: a panic is logged, and the
/// call counts as one that got no answer.
async fn call(client: Arc<ActiveMessageClient>, call: Call) -> CallDone {
    let Call {
        key,
        request,
        deadline,
        headers,
    } = call;
    let send = AssertUnwindSafe(renew(client, key, &request, deadline, headers));
    let (ended, failed) = match send.catch_unwind().await {
        Ok(Ok(answer)) => {
            if let Err(refusal) = &answer {
                contain_panic(|| {
                    tracing::debug!(
                        owner = %key.owner,
                        ?refusal,
                        "rendezvous: the owner refused a renewal; its attaches have ended"
                    )
                });
            }
            (ended_by(answer, &request.entries), false)
        }
        // The deadlines stand, and the entries are due again.
        Ok(Err(e)) => {
            contain_panic(|| {
                tracing::debug!(
                    owner = %key.owner,
                    error = %e,
                    "rendezvous: a renewal got no answer"
                )
            });
            (Vec::new(), true)
        }
        Err(panic) => {
            contain_panic(|| {
                tracing::error!(
                    owner = %key.owner,
                    panic = panic_message(&*panic),
                    "rendezvous: a renewal panicked; its attaches keep their deadlines"
                )
            });
            drop_panic(panic);
            (Vec::new(), true)
        }
    };
    #[cfg(not(test))]
    let _ = failed;
    CallDone {
        key,
        ended,
        #[cfg(test)]
        failed,
    }
}

/// The attaches an answer ends: the ones it names, or every attach of the
/// call when the owner refused it.
fn ended_by(answer: Answer<RenewAnswer>, entries: &[RenewEntry]) -> Vec<HoldId> {
    match answer {
        Ok(answer) => answer.ended,
        Err(_) => entries.iter().map(|entry| entry.attach).collect(),
    }
}

/// One `_rv_renew` call, over the reads' own route and with their headers.
///
/// When this node no longer has the owner on that route, the call goes once
/// more with no route, to the owner's primary. Its reply was sized for the
/// reads' route, so it can fail there. Then the attaches can lapse, and their
/// reads fail with no bytes: the fallback can cost a read, never its bytes.
async fn renew(
    client: Arc<ActiveMessageClient>,
    key: GroupKey,
    request: &RvRenewRequest,
    deadline: Duration,
    headers: Option<HashMap<String, String>>,
) -> anyhow::Result<Answer<RenewAnswer>> {
    let send = |route: Option<TransportRoute>| -> anyhow::Result<_> {
        let mut call =
            TypedUnaryBuilder::<Answer<RenewAnswer>>::new_unchecked(Arc::clone(&client), RENEW)
                .payload(request)?
                .worker(key.owner.worker_id())
                .timeout(deadline);
        // A call with no route is not strict: no named route is left to
        // keep its reply on.
        if let Some(route) = route {
            call = call.route(route);
            if let Some(headers) = &headers {
                call = call.headers(headers.clone());
            }
        }
        Ok(call.send())
    };
    match send(Some(key.route))?.await {
        Err(e) if super::route_lost(&e) => {
            tracing::debug!(
                owner = %key.owner,
                error = %e,
                "rendezvous: the renewals' route is lost; sending the call with no route"
            );
            send(None)?.await
        }
        other => other,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rendezvous::handle::new_anchor_id;
    use crate::rendezvous::protocol::Refusal;
    use crate::rendezvous::store::holds::new_hold_id;
    use velo_ext::TransportOrigin;

    fn key() -> GroupKey {
        GroupKey {
            owner: InstanceId::new_v4(),
            route: TransportRoute {
                owner: InstanceId::new_v4(),
                origin: TransportOrigin::new(0),
            },
            named: false,
        }
    }

    /// One registered attach in `group`, due now.
    fn entry(renewer: &Renewer, group: &mut Group) {
        group.entries.insert(
            new_hold_id(),
            Entry {
                anchor: new_anchor_id(),
                ended: Arc::default(),
                chunked: None,
                interval: MIN_INTERVAL,
                reply_room: usize::MAX,
                due: renewer.clock.now(),
            },
        );
    }

    fn entries(n: usize) -> Vec<RenewEntry> {
        (0..n)
            .map(|_| RenewEntry {
                anchor: new_anchor_id(),
                attach: new_hold_id(),
            })
            .collect()
    }

    fn json_len(value: &impl serde::Serialize) -> usize {
        serde_json::to_vec(value).expect("encode").len()
    }

    /// The sizes a call is split by are the encoder's own, for any ids. A
    /// size one byte short would let a call pass its route's limit.
    #[test]
    fn the_call_sizes_match_the_encoder() {
        for n in [1, 2, 7, 668] {
            let request = RvRenewRequest {
                owner: InstanceId::new_v4(),
                entries: entries(n),
            };
            assert_eq!(
                json_len(&request),
                REQUEST_BASE + n * REQUEST_PER_ENTRY,
                "a request of {n}"
            );
            let reply: Answer<RenewAnswer> = Ok(RenewAnswer {
                ended: (0..n).map(|_| new_hold_id()).collect(),
            });
            assert_eq!(
                json_len(&reply),
                REPLY_BASE + n * REPLY_PER_ID,
                "a reply of {n}"
            );
        }
        let not_mine: Answer<RenewAnswer> = Err(Refusal::NotMine {
            this: InstanceId::new_v4(),
        });
        assert_eq!(json_len(&not_mine), REFUSAL_LEN);
        let not_found: Answer<RenewAnswer> = Err(Refusal::NotFound);
        assert!(json_len(&not_found) <= REFUSAL_LEN);
        let none: Answer<RenewAnswer> = Ok(RenewAnswer { ended: Vec::new() });
        assert!(json_len(&none) <= REFUSAL_LEN);
    }

    /// A call takes as many entries as fit both ways, and no more. Neither
    /// way passes 64 KiB, whatever the route takes. When not even one entry
    /// fits, there is no call.
    #[test]
    fn a_call_takes_what_fits_both_ways() {
        let request = |n: usize| REQUEST_BASE + n * REQUEST_PER_ENTRY;
        let reply = |n: usize| (REPLY_BASE + n * REPLY_PER_ID).max(REFUSAL_LEN);
        for budget in [request(1), request(5), request(5) + 97, 10_000, 65_000] {
            let n = batch_len(budget, usize::MAX);
            assert!(request(n) <= budget, "{budget}");
            assert!(request(n + 1) > budget, "{budget}");
        }
        for room in [reply(1), reply(2), reply(2) + 38, 4_000, 26_000] {
            let n = batch_len(usize::MAX, room);
            assert!(reply(n) <= room, "{room}");
            assert!(reply(n + 1) > room, "{room}");
        }
        assert_eq!(batch_len(request(10), reply(4)), 4);
        assert_eq!(batch_len(request(4), reply(10)), 4);

        let most = batch_len(usize::MAX, usize::MAX);
        assert!(request(most) <= MAX_CALL_BYTES && reply(most) <= MAX_CALL_BYTES);
        assert!(request(most + 1) > MAX_CALL_BYTES);

        assert_eq!(batch_len(request(1) - 1, usize::MAX), 0);
        assert_eq!(batch_len(usize::MAX, REFUSAL_LEN - 1), 0);
        assert_eq!(batch_len(0, 0), 0);
    }

    /// A refusal ends every attach of its own call. An answer ends the
    /// attaches it names.
    #[test]
    fn a_refusal_ends_every_attach_of_its_call() {
        let batch = entries(3);
        let refused = ended_by(
            Err(Refusal::NotMine {
                this: InstanceId::new_v4(),
            }),
            &batch,
        );
        let ids: Vec<HoldId> = batch.iter().map(|entry| entry.attach).collect();
        assert_eq!(refused, ids);
        let answered = ended_by(
            Ok(RenewAnswer {
                ended: vec![ids[1]],
            }),
            &batch,
        );
        assert_eq!(answered, [ids[1]]);
    }

    /// A task that never left on its own, because it unwound or its runtime
    /// dropped it, took its calls with it. Its drop clears `running` and
    /// each group's calls, or no later task would start or renew them.
    /// Groups with an attach stay, for the next task.
    #[test]
    fn a_task_dropped_before_it_left_clears_its_flags() {
        let renewer = Arc::new(Renewer::default());
        {
            let mut state = renewer.state.lock();
            state.running = true;
            let mut busy = Group {
                calls_out: 2,
                ..Group::default()
            };
            entry(&renewer, &mut busy);
            state.groups.insert(key(), busy);
            let empty = Group {
                calls_out: 1,
                ..Group::default()
            };
            state.groups.insert(key(), empty);
        }
        drop(Task {
            renewer: Arc::clone(&renewer),
            messenger: Weak::new(),
            left: false,
        });
        let state = renewer.state.lock();
        assert!(!state.running);
        assert_eq!(state.groups.len(), 1);
        assert!(state.groups.values().all(|group| group.calls_out == 0));
    }

    /// One planned round of `key`'s group, which must be due.
    fn round(renewer: &Renewer, key: GroupKey) -> RoundPlan {
        let Next::Work { mut rounds, .. } = renewer.next() else {
            panic!("the task left");
        };
        assert_eq!(rounds.len(), 1);
        let plan = rounds.pop().expect("one round");
        assert_eq!(plan.key, key);
        plan
    }

    /// No round is planned now.
    fn no_round(renewer: &Renewer) -> bool {
        matches!(renewer.next(), Next::Work { rounds, .. } if rounds.is_empty())
    }

    fn answer(key: GroupKey) -> CallDone {
        CallDone {
            key,
            ended: Vec::new(),
            failed: false,
        }
    }

    /// A caller can leave at any moment while a round is planned. The plan
    /// then sends a round with entries, or none. All entries are of one read,
    /// and its caller leaves a little later on each try, so some leave after
    /// the plan found the group due and before it took the entries.
    #[test]
    fn a_caller_can_leave_while_a_round_is_planned() {
        for pause in 0..200 {
            let renewer = Renewer::default();
            let read = Decision::running();
            let mut group = Group::default();
            for _ in 0..1000 {
                entry(&renewer, &mut group);
            }
            for entry in group.entries.values_mut() {
                entry.chunked = Some(Arc::clone(&read));
            }
            renewer.state.lock().groups.insert(key(), group);

            let start = std::sync::Barrier::new(2);
            std::thread::scope(|scope| {
                scope.spawn(|| {
                    start.wait();
                    for _ in 0..pause * 50 {
                        std::hint::spin_loop();
                    }
                    read.leave();
                });
                start.wait();
                let Next::Work { rounds, wake_at } = renewer.next() else {
                    panic!("the task left");
                };
                assert!(rounds.iter().all(|plan| !plan.entries.is_empty()));
                assert_eq!(wake_at.is_some(), !rounds.is_empty());
            });
        }
    }

    /// A group's next round waits until every call of its last one is
    /// back. A stalled owner then has one round out at a time, and no
    /// renewal of it is sent while another is still held.
    #[test]
    fn a_round_waits_for_every_call_of_the_last() {
        let renewer = Renewer::default();
        let key = key();
        let mut group = Group::default();
        entry(&renewer, &mut group);
        renewer.state.lock().groups.insert(key, group);

        let _ = round(&renewer, key);
        assert!(!renewer.launched(key, 3));
        renewer.clock.advance(MIN_INTERVAL);
        for out in (1..=3).rev() {
            assert!(no_round(&renewer), "a round went out with {out} calls out");
            renewer.apply(answer(key));
        }
        let _ = round(&renewer, key);
    }

    /// A group whose round finds no call that fits warns once, and warns
    /// again only after a round fitted. Its entries stay due each interval.
    #[test]
    fn a_group_that_fits_no_call_warns_once_while_that_lasts() {
        let renewer = Renewer::default();
        let key = key();
        let mut group = Group::default();
        entry(&renewer, &mut group);
        renewer.state.lock().groups.insert(key, group);

        let mut warned = Vec::new();
        for calls in [0, 0, 1, 0] {
            let _ = round(&renewer, key);
            warned.push(renewer.launched(key, calls));
            if calls > 0 {
                renewer.apply(answer(key));
            }
            assert!(no_round(&renewer), "a round before the interval");
            renewer.clock.advance(MIN_INTERVAL);
        }
        assert_eq!(warned, [true, false, false, true]);
    }

    /// A task whose messenger is gone cannot send, so it leaves and drops
    /// its attaches. Their reads cannot reach an owner either.
    #[tokio::test]
    async fn a_task_whose_messenger_is_gone_leaves() {
        let renewer = Arc::new(Renewer::default());
        {
            let mut state = renewer.state.lock();
            state.running = true;
            let mut group = Group::default();
            entry(&renewer, &mut group);
            state.groups.insert(key(), group);
        }
        let task = Task {
            renewer: Arc::clone(&renewer),
            messenger: Weak::new(),
            left: false,
        };
        tokio::time::timeout(Duration::from_secs(10), task.run())
            .await
            .expect("the task left");
        let state = renewer.state.lock();
        assert!(!state.running);
        assert!(state.groups.is_empty());
    }

    /// A grant from `handle`'s owner for an attach that lives `deadline_ms`.
    fn grant(handle: DataHandle, deadline_ms: u64) -> AttachGrant {
        AttachGrant {
            attach_id: new_hold_id(),
            deadline_ms,
            receipt_window_ms: 30_000,
            len: handle.len(),
            chunk_size: 512 << 10,
            place: Place::Chunked,
        }
    }

    /// A registration wakes the renewer's task only when its attach is due
    /// before the task's planned wake, or when the task has no plan yet.
    /// Every read registers, and each wake makes the task plan again, which
    /// walks every registered attach under the renewer's lock. So N reads
    /// that start together cost N walks of up to N attaches. A new attach is
    /// due one interval from now, after the attaches already waiting, so it
    /// needs no wake.
    #[test]
    fn a_registration_wakes_the_task_only_for_an_earlier_due() {
        let renewer = Arc::new(Renewer::default());
        let handle = DataHandle::new(InstanceId::new_v4(), new_anchor_id(), 1 << 20);
        let route = TransferRoute::primary(TransportRoute {
            owner: handle.owner(),
            origin: TransportOrigin::new(0),
        });
        let woken = || renewer.woken.load(Ordering::SeqCst);
        let read = Decision::running();
        // A task runs and has planned nothing, so the first attach wakes it.
        renewer.state.lock().running = true;
        let mut renewals = vec![renewer.register(handle, route, &grant(handle, 30_000), &read)];
        assert_eq!(woken(), 1);
        assert!(no_round(&renewer), "an attach was due at once");

        for _ in 0..64 {
            renewals.push(renewer.register(handle, route, &grant(handle, 30_000), &read));
        }
        assert_eq!(
            woken(),
            1,
            "an attach due after the planned wake woke the task"
        );

        // An attach with a shorter deadline is due before the planned wake.
        renewals.push(renewer.register(handle, route, &grant(handle, 1_000), &read));
        assert_eq!(woken(), 2);
    }

    #[test]
    fn the_interval_is_30_percent_of_the_deadline_and_at_least_the_floor() {
        assert_eq!(interval(30_000), Duration::from_secs(9));
        assert_eq!(interval(10_000), Duration::from_secs(3));
        assert_eq!(interval(1_000), Duration::from_millis(300));
        assert_eq!(interval(100), MIN_INTERVAL);
        assert_eq!(interval(0), MIN_INTERVAL);
        assert_eq!(
            interval(u64::MAX),
            Duration::from_millis(u64::MAX) * SHARE_PERCENT / 100
        );
    }
}
