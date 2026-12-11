// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! The one task that keeps this instance's attaches alive.
//!
//! An owner ends an attach at its deadline, and a renewal moves the deadline
//! out again. Each read registers its attach here when the owner grants it.
//! The renewer renews every live attach on an interval: 30% of the deadline
//! the grant states, so one renewal can be lost and the next still arrives
//! in time. A group is the reads on one owner over one route, and one round
//! of calls renews the whole group.
//!
//! A renewal answer that says an attach ended tells its read to stop
//! pulling. A read leaves the renewer before it sends its done, and a later
//! answer for its attach finds nothing: from then on the done's verdict
//! decides the read.
//!
//! # One task
//!
//! The task runs only while an attach is registered or a round is out. It
//! leaves when neither holds, and the next registration starts a new one.
//! Both decisions are made under the state lock, so no registration is left
//! without a task. The task waits for a round it sent, so an answer that
//! comes after its read left is still taken in, and found to name nothing.
//! A task that unwinds, or that its runtime drops, clears its flags as it
//! goes, so the next registration replaces it. The task holds the messenger
//! weakly, and so keeps no `Velo` alive.
//!
//! Each group's round runs inside the task, and each call has a deadline of
//! one interval, so a stalled owner holds up only its own group. A group's
//! next round starts only after its last one ended.

use std::collections::HashMap;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::time::{Duration, Instant};

use futures::FutureExt;
use futures::stream::{FuturesUnordered, StreamExt};
use tokio::sync::Notify;
use velo_ext::InstanceId;

use super::{contain_panic, drop_panic, panic_message};
use crate::TypedUnaryBuilder;
use crate::messenger::{ActiveMessageClient, Messenger};
use crate::rendezvous::consumer::TransferRoute;
use crate::rendezvous::handle::{AnchorId, DataHandle};
use crate::rendezvous::handlers::holds::RENEW;
use crate::rendezvous::protocol::{
    Answer, AttachGrant, RenewAnswer, RenewEntry, RvRenewRequest, transfer_headers,
};
use crate::rendezvous::store::holds::{Clock, HoldId};
use crate::transports::choice::TransportRoute;

/// The share of an attach's deadline between two renewals, in percent: 3 s
/// of the default 10 s.
const SHARE_PERCENT: u32 = 30;

/// The shortest interval. A grant near its owner's shutdown cutoff states a
/// short deadline, and a renewal then moves nothing.
const MIN_INTERVAL: Duration = Duration::from_millis(100);

/// How long the renewer waits between two renewals of an attach whose grant
/// states `deadline_ms`.
fn interval(deadline_ms: u64) -> Duration {
    (Duration::from_millis(deadline_ms) * SHARE_PERCENT / 100).max(MIN_INTERVAL)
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
    interval: Duration,
    /// When it is due again, by the renewer's clock.
    due: Instant,
}

#[derive(Default)]
struct Group {
    entries: HashMap<HoldId, Entry>,
    /// A round is out. The group's next round waits for it.
    in_flight: bool,
}

#[derive(Default)]
struct State {
    groups: HashMap<GroupKey, Group>,
    /// A task runs, or is about to.
    running: bool,
}

impl State {
    /// No attach is registered.
    fn empty(&self) -> bool {
        self.groups.values().all(|group| group.entries.is_empty())
    }

    /// No attach is registered, and no round is out.
    fn idle(&self) -> bool {
        self.groups
            .values()
            .all(|group| group.entries.is_empty() && !group.in_flight)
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
    /// Entries a renewal answer marked ended.
    #[cfg(test)]
    marked_ended: std::sync::atomic::AtomicUsize,
    /// Attaches a renewal answer named ended after their read left.
    #[cfg(test)]
    ignored: std::sync::atomic::AtomicUsize,
}

impl Renewer {
    /// The messenger the task sends with, held weakly, and the runtime it
    /// runs on. Set once, by `register_handlers`. Until then no task starts.
    pub(crate) fn set_link(&self, messenger: Weak<Messenger>, runtime: tokio::runtime::Handle) {
        let _ = self.link.set(Link { messenger, runtime });
    }

    /// Renew the attach `grant` names on `handle`, over `route`, until the
    /// returned renewal finishes or is dropped.
    pub(super) fn register(
        self: &Arc<Self>,
        handle: DataHandle,
        route: TransferRoute,
        grant: &AttachGrant,
    ) -> Renewal {
        let key = GroupKey {
            owner: handle.owner(),
            route: route.route,
            named: route.named,
        };
        let ended = Arc::new(AtomicBool::new(false));
        let interval = interval(grant.deadline_ms);
        let entry = Entry {
            anchor: handle.id(),
            ended: Arc::clone(&ended),
            interval,
            due: self.clock.now() + interval,
        };
        let start = {
            let mut state = self.state.lock();
            state
                .groups
                .entry(key)
                .or_default()
                .entries
                .insert(grant.attach_id, entry);
            !std::mem::replace(&mut state.running, true)
        };
        if start {
            self.start();
        } else {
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
                if group.entries.is_empty() && !group.in_flight {
                    state.groups.remove(&key);
                }
            }
            state.empty()
        };
        if empty {
            // The task leaves once its rounds are back, not at its next due
            // time.
            self.wake.notify_one();
        }
    }

    /// Under the lock: leave when no attach is registered and no round is
    /// out, or start the round of each group that is due.
    fn next(&self) -> Next {
        let mut state = self.state.lock();
        if state.idle() {
            state.groups.clear();
            state.running = false;
            return Next::Leave;
        }
        let now = self.clock.now();
        let mut rounds = Vec::new();
        let mut wake_at: Option<Instant> = None;
        for (key, group) in &mut state.groups {
            if group.in_flight {
                continue;
            }
            let Some(due) = group
                .entries
                .values()
                .filter(|entry| !entry.ended.load(Ordering::Acquire))
                .map(|entry| entry.due)
                .min()
            else {
                continue;
            };
            if due > now {
                wake_at = Some(wake_at.map_or(due, |at| at.min(due)));
                continue;
            }
            let mut entries = Vec::new();
            let mut deadline = Duration::MAX;
            for (attach, entry) in &mut group.entries {
                if entry.ended.load(Ordering::Acquire) {
                    continue;
                }
                entries.push(RenewEntry {
                    anchor: entry.anchor,
                    attach: *attach,
                });
                entry.due = now + entry.interval;
                deadline = deadline.min(entry.interval);
            }
            group.in_flight = true;
            rounds.push(RoundPlan {
                key: *key,
                entries,
                deadline,
            });
        }
        Next::Work { rounds, wake_at }
    }

    /// Take in a round's answer.
    fn apply(&self, done: RoundDone) {
        let mut state = self.state.lock();
        let Some(group) = state.groups.get_mut(&done.key) else {
            return;
        };
        group.in_flight = false;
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
        if group.entries.is_empty() {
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

    /// Tasks started so far.
    #[cfg_attr(
        not(all(target_os = "linux", feature = "ucx")),
        expect(dead_code, reason = "only the RDMA reader's tests use it")
    )]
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
}

/// What a round brought back: the attaches that ended.
struct RoundDone {
    key: GroupKey,
    ended: Vec<HoldId>,
}

/// The running task. Unless it left on its own, its drop clears `running`
/// and the rounds it had out, so a task that unwinds, or that its runtime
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
            // The rounds went with the task.
            state.groups.retain(|_, group| {
                group.in_flight = false;
                !group.entries.is_empty()
            });
            state.running = false;
        }
    }
}

impl Task {
    async fn run(mut self) {
        let mut rounds = FuturesUnordered::new();
        loop {
            let (due, wake_at) = match self.renewer.next() {
                Next::Leave => {
                    self.left = true;
                    return;
                }
                Next::Work { rounds, wake_at } => (rounds, wake_at),
            };
            if !due.is_empty() {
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
                for plan in due {
                    rounds.push(round(Arc::clone(&client), plan));
                }
            }
            let sleep = wake_at.map(|at| at.saturating_duration_since(self.renewer.clock.now()));
            tokio::select! {
                Some(done) = rounds.next(), if !rounds.is_empty() => self.renewer.apply(done),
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

/// Send one group's renewals. No panic leaves a round: a panic is logged,
/// and the round counts as a failed call.
async fn round(client: Arc<ActiveMessageClient>, plan: RoundPlan) -> RoundDone {
    let key = plan.key;
    let request = RvRenewRequest {
        owner: key.owner,
        entries: plan.entries,
    };
    let call = AssertUnwindSafe(renew(client, key, &request, plan.deadline));
    let ended = match call.catch_unwind().await {
        Ok(Ok(Ok(answer))) => answer.ended,
        // The owner keeps none of them.
        Ok(Ok(Err(refusal))) => {
            contain_panic(|| {
                tracing::debug!(
                    owner = %key.owner,
                    ?refusal,
                    "rendezvous: the owner refused a renewal; its attaches have ended"
                )
            });
            request.entries.iter().map(|entry| entry.attach).collect()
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
            Vec::new()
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
            Vec::new()
        }
    };
    RoundDone { key, ended }
}

/// One `_rv_renew` call, over the reads' own route and with their headers.
async fn renew(
    client: Arc<ActiveMessageClient>,
    key: GroupKey,
    request: &RvRenewRequest,
    deadline: Duration,
) -> anyhow::Result<Answer<RenewAnswer>> {
    let mut call = TypedUnaryBuilder::<Answer<RenewAnswer>>::new_unchecked(client, RENEW)
        .payload(request)?
        .worker(key.owner.worker_id())
        .route(key.route)
        .timeout(deadline);
    if let Some(headers) = transfer_headers(key.named, None) {
        call = call.headers(headers);
    }
    call.send().await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rendezvous::handle::new_anchor_id;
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
                interval: MIN_INTERVAL,
                due: renewer.clock.now(),
            },
        );
    }

    /// A task that never left on its own, because it unwound or its runtime
    /// dropped it, took its rounds with it. Its drop clears `running` and
    /// each group's round, or no later task would start or renew them.
    /// Groups with an attach stay, for the next task.
    #[test]
    fn a_task_dropped_before_it_left_clears_its_flags() {
        let renewer = Arc::new(Renewer::default());
        {
            let mut state = renewer.state.lock();
            state.running = true;
            let mut busy = Group {
                in_flight: true,
                ..Group::default()
            };
            entry(&renewer, &mut busy);
            state.groups.insert(key(), busy);
            let empty = Group {
                in_flight: true,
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
        assert!(state.groups.values().all(|group| !group.in_flight));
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

    #[test]
    fn the_interval_is_30_percent_of_the_deadline_and_at_least_the_floor() {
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
