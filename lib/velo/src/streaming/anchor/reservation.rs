// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Reservation lifetimes before a producer opens its stream.

use super::*;
use anyhow::Context;
use serde::{Deserialize, Serialize};
use velo_ext::WorkerId;

pub(crate) const DEFAULT_UNATTACHED_TIMEOUT: Duration = Duration::from_secs(120);
pub(crate) const DEFAULT_PREBIND_TIMEOUT: Duration = Duration::from_secs(180);
/// Most reservations in one `_anchor_renew` message. A wire limit: the handler
/// refuses a larger batch, so a sender and its peer must agree on it.
const RENEW_BATCH: usize = 256;

/// Receiver lifetimes before a producer attaches.
#[derive(Debug, Clone, Copy)]
#[non_exhaustive]
pub struct ReservationConfig {
    /// SPSC anchors wait this long for attachment. Defaults to 120 seconds.
    /// `Duration::MAX` means they never time out.
    pub unattached_timeout: Duration,
    /// The accept window of every messenger-mux bind: a prepared slot waits
    /// this long for its `OpenSlot` or its next renewal, and an ordinary attach
    /// waits this long for its first batch. Defaults to 180 seconds.
    pub prebind_timeout: Duration,
}
impl Default for ReservationConfig {
    fn default() -> Self {
        Self {
            unattached_timeout: DEFAULT_UNATTACHED_TIMEOUT,
            prebind_timeout: DEFAULT_PREBIND_TIMEOUT,
        }
    }
}
impl ReservationConfig {
    pub(crate) fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            !self.unattached_timeout.is_zero(),
            "unattached timeout must be positive"
        );
        anyhow::ensure!(
            !self.prebind_timeout.is_zero(),
            "prebind timeout must be positive"
        );
        Ok(())
    }
}

/// A handle and, for prepared streams, the generation of its reserved slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct AnchorReservation {
    handle: StreamAnchorHandle,
    session: Option<u64>,
}
impl AnchorReservation {
    /// Capture the reservation carried with a request. No attachment occurs.
    pub fn new(
        handle: StreamAnchorHandle,
        ticket: Option<&crate::streaming::control::StreamOpenTicket>,
    ) -> Self {
        Self {
            handle,
            session: ticket.map(|ticket| ticket.routing_session_id),
        }
    }
}

/// One round's renewals to one owner: a call for each batch.
pub(super) struct Renewal(Vec<crate::TypedUnaryResult<()>>);

impl Renewal {
    /// Wait until every batch has left for its owner, or failed.
    pub(super) async fn sent(mut self) -> anyhow::Result<Self> {
        let mut outcome = Ok(());
        // Every batch, also after a failure: none may still wait to be sent
        // when this returns.
        for call in &mut self.0 {
            outcome = outcome.and(call.admitted().await);
        }
        outcome.map(|()| self)
    }

    /// Wait for the owner's answer to every batch.
    pub(super) async fn answered(self) -> anyhow::Result<()> {
        for call in self.0 {
            call.await?;
        }
        Ok(())
    }
}

/// Send one batch of at most [`RENEW_BATCH`] reservations to `owner`.
fn send_batch(
    messenger: &Arc<crate::messenger::Messenger>,
    owner: WorkerId,
    batch: &[AnchorReservation],
) -> anyhow::Result<crate::TypedUnaryResult<()>> {
    Ok(messenger
        .typed_unary_streaming::<()>("_anchor_renew")
        .payload(batch)?
        .worker(owner)
        .send())
}

impl AnchorManager {
    /// Renew held reservations, grouped by owner in batches of at most 256.
    /// Attached, cancelled, expired, or replaced reservations are no-ops.
    /// A ticket reservation whose pre-bind was released renews the anchor's
    /// unattached timer.
    /// The caller schedules renewal and bounds the call with its own deadline.
    /// Only transport failures return an error; successful delivery does not
    /// prove that a reservation still exists.
    pub async fn renew_reservations(
        &self,
        reservations: &[AnchorReservation],
    ) -> anyhow::Result<()> {
        let peers = self.renew_own(reservations);
        let Some(messenger) = self.renewal_messenger() else {
            anyhow::ensure!(peers.is_empty(), "remote renewal requires a messenger");
            return Ok(());
        };
        let mut calls = futures::stream::FuturesUnordered::new();
        for (worker, reservations) in peers {
            let messenger = Arc::clone(messenger);
            calls.push(async move {
                for batch in reservations.chunks(RENEW_BATCH) {
                    send_batch(&messenger, worker, batch)?
                        .await
                        .with_context(|| format!("renew reservations on {worker}"))?;
                }
                Ok::<_, anyhow::Error>(())
            });
        }
        use futures::StreamExt;
        let mut failure = None;
        while let Some(result) = calls.next().await {
            if let Err(error) = result {
                failure = Some(error);
            }
        }
        failure.map_or(Ok(()), Err)
    }

    /// Renew this node's own reservations now, and send the others to their
    /// owners, except to an owner in `waiting`. It waits for nothing.
    pub(super) fn send_renewals(
        &self,
        reservations: &[AnchorReservation],
        waiting: &std::collections::HashSet<WorkerId>,
    ) -> Vec<(WorkerId, anyhow::Result<Renewal>)> {
        let messenger = self.renewal_messenger();
        self.renew_own(reservations)
            .into_iter()
            .map(|(owner, reservations)| {
                if waiting.contains(&owner) {
                    let error = anyhow::anyhow!("the last renewal still waits to be sent");
                    return (owner, Err(error));
                }
                let renewal = messenger
                    .context("remote renewal requires a messenger")
                    .and_then(|messenger| {
                        reservations
                            .chunks(RENEW_BATCH)
                            .map(|batch| send_batch(messenger, owner, batch))
                            .collect()
                    });
                (owner, renewal.map(Renewal))
            })
            .collect()
    }

    /// The messenger `register_handlers` installed, as the attach paths use.
    fn renewal_messenger(&self) -> Option<&Arc<crate::messenger::Messenger>> {
        self.messenger_lock.get().or(self.messenger.as_ref())
    }

    /// Renew the reservations of this node, and group the others by owner.
    fn renew_own(
        &self,
        reservations: &[AnchorReservation],
    ) -> std::collections::HashMap<WorkerId, Vec<AnchorReservation>> {
        let mut peers = std::collections::HashMap::<_, Vec<_>>::new();
        for reservation in reservations {
            let owner = reservation.handle.unpack().0;
            if owner == self.worker_id {
                self.renew_reservations_local(std::slice::from_ref(reservation));
            } else {
                peers.entry(owner).or_default().push(*reservation);
            }
        }
        peers
    }

    pub(crate) fn renew_reservations_local(&self, reservations: &[AnchorReservation]) {
        for reservation in reservations {
            let (worker, id) = reservation.handle.unpack();
            if worker != self.worker_id {
                continue;
            }
            let Some(mut entry) = self.registry.get_mut(&id) else {
                continue;
            };
            if entry.attachment || entry.cancel_token.is_cancelled() {
                continue;
            }
            match (reservation.session, entry.prebind.as_ref()) {
                (Some(session), Some(bind)) if bind.ticket.routing_session_id == session => {
                    if let Some(mux) = bind.mux.upgrade() {
                        mux.renew_reservation(bind.anchor_id, session);
                    }
                }
                // No pre-bind: the anchor waits on its unattached timer. A
                // ticket whose pre-bind a refusal or a detach released still
                // stands for the holder's open request, so it renews the
                // timer too.
                (_, None) => {
                    if let Some(timeout) = entry.unattached_timeout
                        && let Some(expires) = entry.expires.as_mut()
                    {
                        crate::streaming::deadline::renew_if_live(expires, timeout);
                    }
                }
                _ => {}
            }
        }
    }
}

pub(crate) fn renewal_handler(manager: std::sync::Weak<AnchorManager>) -> crate::Handler {
    crate::Handler::typed_unary_async(
        "_anchor_renew",
        move |cx: crate::TypedContext<Vec<AnchorReservation>>| {
            let manager = manager.clone();
            async move {
                anyhow::ensure!(
                    cx.input.len() <= RENEW_BATCH,
                    "reservation renewal batch exceeds {RENEW_BATCH} entries"
                );
                if let Some(manager) = manager.upgrade() {
                    manager.renew_reservations_local(&cx.input);
                }
                Ok(())
            }
        },
    )
    .build()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_and_invalid_lifetimes() {
        let mut config = ReservationConfig::default();
        assert_eq!(config.unattached_timeout, Duration::from_secs(120));
        assert_eq!(config.prebind_timeout, Duration::from_secs(180));
        assert!(config.validate().is_ok());
        config.unattached_timeout = Duration::ZERO;
        assert!(config.validate().is_err());
        config.unattached_timeout = Duration::from_millis(1);
        config.prebind_timeout = Duration::ZERO;
        assert!(config.validate().is_err());
        config.prebind_timeout = Duration::from_micros(500);
        assert!(config.validate().is_ok());
    }
}
