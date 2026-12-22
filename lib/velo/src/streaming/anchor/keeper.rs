// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Renews held reservations on a timer, on velo's task runtime.

use std::collections::HashSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use dashmap::DashMap;
use futures::StreamExt;
use futures::stream::FuturesUnordered;
use tokio::time::MissedTickBehavior;
use tokio_util::sync::{CancellationToken, DropGuard};

use super::reservation::Renewal;
use super::{AnchorManager, AnchorReservation};
use crate::streaming::deadline::deadline_after;

/// Renews every reservation it holds, once per interval. Get one from
/// [`Velo::keep_reservations`](crate::Velo::keep_reservations).
///
/// It stops when it is dropped, and when the instance shuts down or drops.
/// It does not keep the instance alive.
#[must_use = "dropping the keeper stops the renewals"]
pub struct ReservationKeeper {
    held: Arc<Held>,
    _stop: DropGuard,
}

/// Ends the renewals of every keeper of one manager.
#[derive(Default)]
pub(super) struct Renewals {
    ended: CancellationToken,
    /// Held while a keeper hands a round to the transports.
    sending: parking_lot::Mutex<()>,
}

impl Renewals {
    /// Tell every keeper to stop. One that is sending finishes its round.
    pub(super) fn end(&self) {
        self.ended.cancel();
    }

    /// [`end`](Self::end), and no keeper starts a renewal after this returns.
    /// It waits for a round that is being sent, not for the keepers' tasks:
    /// those can be on a runtime that nobody drives. A renewal whose owner velo
    /// is still looking up goes on, as any call does that began before.
    pub(super) fn end_and_wait(&self) {
        self.end();
        drop(self.sending.lock());
    }

    /// Run `send`, unless the renewals have ended.
    fn send_unless_ended<R>(&self, send: impl FnOnce() -> R) -> Option<R> {
        let _sending = self.sending.lock();
        (!self.ended.is_cancelled()).then(send)
    }
}

#[derive(Default)]
struct Held {
    reservations: DashMap<u64, AnchorReservation>,
    next: AtomicU64,
}

impl ReservationKeeper {
    /// Starts the renewals on `manager`'s task runtime.
    pub(crate) fn start(manager: &Arc<AnchorManager>, interval: Duration) -> anyhow::Result<Self> {
        anyhow::ensure!(!interval.is_zero(), "renewal interval must be positive");
        let held = Arc::new(Held::default());
        // A child, so the manager's stop ends the renewals too.
        let stop = manager.renewals.ended.child_token();
        manager.task_runtime().spawn(renew_every(
            interval,
            Arc::clone(&held),
            Arc::downgrade(manager),
            stop.clone(),
        ));
        Ok(Self {
            held,
            _stop: stop.drop_guard(),
        })
    }

    /// Renew `reservation` every interval until the returned guard drops. The
    /// first renewal starts at the next round, not at once.
    pub fn hold(&self, reservation: AnchorReservation) -> HeldReservation {
        let id = self.held.next.fetch_add(1, Ordering::Relaxed);
        self.held.reservations.insert(id, reservation);
        HeldReservation {
            held: Arc::clone(&self.held),
            id,
        }
    }
}

impl std::fmt::Debug for ReservationKeeper {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReservationKeeper")
            .field("held", &self.held.reservations.len())
            .finish()
    }
}

/// Keeps one reservation renewed. Drop it once the stream is attached, or
/// when the request ends without one: a guard that outlives its request holds
/// the reserved slot. A renewal that was sent, or waits to be sent, when the
/// guard drops still reaches the reservation's owner. The owner then counts one
/// full lifetime from its arrival.
#[must_use = "dropping the guard stops the renewal"]
pub struct HeldReservation {
    held: Arc<Held>,
    id: u64,
}

impl Drop for HeldReservation {
    fn drop(&mut self) {
        self.held.reservations.remove(&self.id);
    }
}

impl std::fmt::Debug for HeldReservation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HeldReservation").finish_non_exhaustive()
    }
}

/// Sends one round of renewals per interval, and never waits for an owner.
///
/// An owner that accepts nothing gets no second renewal while the first waits
/// to be sent, because the queue in front of a peer has no bound. The first is
/// not withdrawn for a newer one either: that would go to the end of the queue,
/// and might never reach the front.
async fn renew_every(
    interval: Duration,
    held: Arc<Held>,
    manager: Weak<AnchorManager>,
    stop: CancellationToken,
) {
    let mut ticks = tokio::time::interval_at(deadline_after(interval), interval);
    // A late round renews everything held, so a missed one needs no replay.
    ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    // The owners in `sending`: a renewal to them has not left this node.
    let mut waiting = HashSet::new();
    let mut sending = FuturesUnordered::new();
    let mut answers = FuturesUnordered::new();
    loop {
        tokio::select! {
            biased;
            () = stop.cancelled() => return,
            Some((owner, sent)) = sending.next() => {
                waiting.remove(&owner);
                match sent {
                    Ok::<Renewal, _>(renewal) => answers.push(async move {
                        let answer = tokio::time::timeout(interval, renewal.answered()).await;
                        (owner, answer)
                    }),
                    Err(error) => tracing::warn!(%owner, %error, "reservation renewal failed"),
                }
            }
            Some((owner, answer)) = answers.next() => match answer {
                Ok(Ok(())) => {}
                Ok(Err(error)) => tracing::warn!(%owner, %error, "reservation renewal failed"),
                Err(_) => tracing::warn!(%owner, ?interval, "reservation renewal timed out"),
            },
            _ = ticks.tick() => {
                let batch: Vec<_> = held
                    .reservations
                    .iter()
                    .map(|entry| *entry.value())
                    .collect();
                if batch.is_empty() {
                    continue;
                }
                // Not kept past the round, so a keeper never keeps the
                // instance alive.
                let Some(manager) = manager.upgrade() else {
                    return;
                };
                let Some(round) = manager
                    .renewals
                    .send_unless_ended(|| manager.send_renewals(&batch, &waiting))
                else {
                    return;
                };
                for (owner, renewal) in round {
                    match renewal {
                        Ok(renewal) => {
                            waiting.insert(owner);
                            sending.push(async move { (owner, renewal.sent().await) });
                        }
                        Err(error) => {
                            tracing::warn!(%owner, %error, "reservation renewal failed");
                        }
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::streaming::AnchorManagerBuilder;
    use crate::streaming::anchor::StreamAnchor;
    use crate::streaming::handle::StreamAnchorHandle;
    use crate::streaming::transport::FrameTransport;

    const LIFETIME: Duration = Duration::from_secs(3);
    const INTERVAL: Duration = Duration::from_secs(2);

    /// A manager with no messenger, so its tasks run on the test's paused
    /// runtime, and one anchor that no producer attaches to.
    async fn waiting_anchor() -> (Arc<AnchorManager>, StreamAnchor<u32>, AnchorReservation) {
        let transport = crate::streaming::TcpFrameTransport::new([127, 0, 0, 1].into())
            .await
            .expect("transport");
        let manager = Arc::new(
            AnchorManagerBuilder::default()
                .worker_id(velo_ext::WorkerId::from_u64(42))
                .transport(transport as Arc<dyn FrameTransport>)
                .default_unattached_timeout(LIFETIME)
                .build()
                .expect("manager"),
        );
        let anchor = manager.create_anchor::<u32>();
        let reservation = AnchorReservation::new(anchor.handle(), None);
        (manager, anchor, reservation)
    }

    fn alive(manager: &AnchorManager, anchor: &StreamAnchor<u32>) -> bool {
        manager.registry.contains_key(&anchor.handle().unpack().1)
    }

    #[tokio::test(start_paused = true)]
    async fn a_held_reservation_lives_until_its_guard_drops() {
        let (manager, anchor, reservation) = waiting_anchor().await;
        let keeper = ReservationKeeper::start(&manager, INTERVAL).expect("keeper");
        let held = keeper.hold(reservation);
        tokio::time::sleep(LIFETIME * 10).await;
        assert!(alive(&manager, &anchor), "the renewals did not run");

        drop(held);
        tokio::time::sleep(LIFETIME * 2).await;
        assert!(!alive(&manager, &anchor), "renewed after its release");
    }

    #[tokio::test(start_paused = true)]
    async fn a_dropped_keeper_renews_nothing() {
        let (manager, anchor, reservation) = waiting_anchor().await;
        let keeper = ReservationKeeper::start(&manager, INTERVAL).expect("keeper");
        let held = keeper.hold(reservation);
        drop(keeper);
        tokio::time::sleep(LIFETIME * 2).await;
        assert!(!alive(&manager, &anchor), "renewed without a keeper");
        drop(held);
    }

    /// With no guard alive, the task holds the second reference to the held set,
    /// so one left means that it ended.
    fn task_lives(keeper: &ReservationKeeper) -> bool {
        Arc::strong_count(&keeper.held) == 2
    }

    /// Both ways to end a manager: its last drop calls `stop`, and
    /// `Velo::shutdown` calls `shutdown`.
    #[tokio::test(start_paused = true)]
    async fn the_managers_end_stops_a_live_keeper() {
        for graceful in [false, true] {
            let (manager, _anchor, _reservation) = waiting_anchor().await;
            let keeper = ReservationKeeper::start(&manager, INTERVAL).expect("keeper");
            tokio::time::sleep(INTERVAL * 2).await;
            assert!(task_lives(&keeper), "control: the keeper runs");
            if graceful {
                manager.shutdown().await;
            } else {
                manager.stop();
            }
            tokio::time::sleep(INTERVAL).await;
            assert!(!task_lives(&keeper), "outlived it, graceful: {graceful}");
        }
    }

    /// Nothing bounds the queue in front of a peer that takes no frame, so a
    /// renewal that waits there must not get company every interval. Once the
    /// peer reads again, the renewals go on. This node's own reservations are
    /// renewed all along.
    #[tokio::test(start_paused = true)]
    async fn an_owner_that_reads_nothing_has_one_renewal_waiting() {
        let (messenger, owner, transport) = crate::tests::counted_stalled_messenger().await;
        let sends = || transport.sends.load(Ordering::SeqCst);
        let frames = crate::streaming::TcpFrameTransport::new([127, 0, 0, 1].into())
            .await
            .expect("transport");
        let manager = Arc::new(
            AnchorManagerBuilder::default()
                .worker_id(messenger.instance_id().worker_id())
                .transport(frames as Arc<dyn FrameTransport>)
                .default_unattached_timeout(LIFETIME)
                .messenger(Some(messenger))
                .build()
                .expect("manager"),
        );
        let own = manager.create_anchor::<u32>();
        let remote = StreamAnchorHandle::pack(owner.worker_id(), 1);
        let keeper = ReservationKeeper::start(&manager, INTERVAL).expect("keeper");
        let _held =
            [own.handle(), remote].map(|anchor| keeper.hold(AnchorReservation::new(anchor, None)));

        tokio::time::sleep(INTERVAL * 20).await;
        assert_eq!(sends(), 2, "[one on the wire, one behind it]");

        for _ in 0..2 {
            transport.wire.recv_async().await.expect("a renewal");
        }
        tokio::time::sleep(INTERVAL * 20).await;
        assert_eq!(sends(), 4, "the renewals did not go on");
        assert!(alive(&manager, &own), "this node's own renewals stopped");
    }

    /// The transports stop right after `end_and_wait` returns, so no send may
    /// be under way then, and none may start.
    #[test]
    fn no_round_is_sent_once_the_renewals_have_ended() {
        let renewals = Renewals::default();
        let (started, starts) = std::sync::mpsc::channel();
        let sent = std::sync::atomic::AtomicBool::new(false);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                renewals.send_unless_ended(|| {
                    started.send(()).expect("the test waits");
                    std::thread::sleep(Duration::from_millis(50));
                    sent.store(true, Ordering::SeqCst);
                })
            });
            starts.recv().expect("a round");
            renewals.end_and_wait();
            assert!(sent.load(Ordering::SeqCst), "it left a round half sent");
        });
        let refused = renewals.send_unless_ended(|| panic!("a round after the end"));
        assert!(refused.is_none());
    }

    /// A keeper can wait its turn when the renewals end. Its turn comes after
    /// that, so it sends nothing.
    #[test]
    fn a_round_that_waits_when_the_renewals_end_is_not_sent() {
        let renewals = Renewals::default();
        let (started, starts) = std::sync::mpsc::channel();
        let (release, held) = std::sync::mpsc::channel();
        std::thread::scope(|scope| {
            scope.spawn(|| {
                renewals.send_unless_ended(move || {
                    started.send(()).expect("the test waits");
                    held.recv().expect("the test releases the round");
                })
            });
            starts.recv().expect("a round");
            let waits = scope.spawn(|| renewals.send_unless_ended(|| ()));
            // Time for the second round to come to the first one's lock.
            std::thread::sleep(Duration::from_millis(50));
            renewals.end();
            release.send(()).expect("the round waits");
            assert!(waits.join().expect("no panic").is_none(), "it was sent");
        });
    }

    #[tokio::test(start_paused = true)]
    async fn an_interval_past_the_end_of_the_clock_is_a_long_one() {
        let (manager, anchor, reservation) = waiting_anchor().await;
        let keeper = ReservationKeeper::start(&manager, Duration::MAX).expect("keeper");
        let held = keeper.hold(reservation);
        tokio::time::sleep(LIFETIME * 2).await;
        assert!(!alive(&manager, &anchor), "the interval was short");
        drop(held);
        assert!(task_lives(&keeper), "the renewal task panicked");
    }

    #[tokio::test]
    async fn a_zero_interval_is_refused() {
        let (manager, _anchor, _reservation) = waiting_anchor().await;
        let error = ReservationKeeper::start(&manager, Duration::ZERO).expect_err("refused");
        assert!(error.to_string().contains("must be positive"), "{error}");
    }
}
