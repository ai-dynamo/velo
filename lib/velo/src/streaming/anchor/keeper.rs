// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Renews held reservations on a timer, on velo's task runtime.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use dashmap::DashMap;
use tokio::time::MissedTickBehavior;
use tokio_util::sync::{CancellationToken, DropGuard};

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
        let stop = manager.renewals.child_token();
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
/// the reserved slot. A renewal already on its way when the guard drops can
/// still extend the reservation, by one lifetime at most.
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

async fn renew_every(
    interval: Duration,
    held: Arc<Held>,
    manager: Weak<AnchorManager>,
    stop: CancellationToken,
) {
    let mut ticks = tokio::time::interval_at(deadline_after(interval), interval);
    // A late round renews everything held, so a missed one needs no replay.
    ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            biased;
            () = stop.cancelled() => return,
            _ = ticks.tick() => {}
        }
        let batch: Vec<_> = held
            .reservations
            .iter()
            .map(|entry| *entry.value())
            .collect();
        if batch.is_empty() {
            continue;
        }
        let Some(manager) = manager.upgrade() else {
            return;
        };
        tokio::select! {
            biased;
            () = stop.cancelled() => return,
            // Bounded by the interval: an owner that does not answer must not
            // hold back the next round for the others.
            renewed = tokio::time::timeout(interval, manager.renew_reservations(&batch)) => {
                match renewed {
                    Ok(Ok(())) => {}
                    Ok(Err(error)) => tracing::warn!(%error, "reservation renewal failed"),
                    Err(_) => tracing::warn!(?interval, "reservation renewal timed out"),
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

    /// The task holds the second reference to the held set, so one left means
    /// that it ended.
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

    #[tokio::test(start_paused = true)]
    async fn an_interval_past_the_end_of_the_clock_is_a_long_one() {
        let (manager, _anchor, _reservation) = waiting_anchor().await;
        let keeper = ReservationKeeper::start(&manager, Duration::MAX).expect("keeper");
        tokio::time::sleep(INTERVAL).await;
        assert!(task_lives(&keeper), "the renewal task panicked");
    }

    #[tokio::test]
    async fn a_zero_interval_is_refused() {
        let (manager, _anchor, _reservation) = waiting_anchor().await;
        let error = ReservationKeeper::start(&manager, Duration::ZERO).expect_err("refused");
        assert!(error.to_string().contains("must be positive"), "{error}");
    }
}
