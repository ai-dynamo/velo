// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Transparent large payload support: implements the messenger's
//! [`LargePayloadStager`] and [`LargePayloadResolver`] traits.
//!
//! A payload over [`DEFAULT_THRESHOLD`] is staged by the sender, replaced in
//! the frame by a token, and taken by the receiver before the handler is
//! called, so handler code never sees the difference.
//!
//! The sender stages the payload as an anchor, hands off one reference, and
//! drops the anchor, so the hand-off is the only hold. The token is that
//! reference's text form. Its deadline is what is left of the call's timeout,
//! or the hand-off timeout when the call has none, so a payload nobody takes
//! frees then. The receiver takes the reference: it reads the bytes, by one
//! GET where both ends have the RDMA path and by chunks otherwise, and the
//! reference goes once the owner confirms the read.

use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use bytes::Bytes;
use futures::future::BoxFuture;
use tokio::time::Instant;

use crate::messenger::large_payload::{
    FetchTimedOut, LargePayloadResolver, LargePayloadStager, PayloadTooLarge,
};
use crate::rendezvous::RendezvousManager;
use crate::rendezvous::anchor::OwnedHandle;
use crate::rendezvous::handle::DataHandle;
use crate::rendezvous::reader::TransferRoute;
use crate::rendezvous::reader::{self, Prepared, ReadError, ReadSpec};
use crate::rendezvous::store::holds::HoldId;

/// Default threshold for auto-staging large payloads (256 KiB).
///
/// Sits inside D11's ordering invariant, `rdma_min_bytes <= this <
/// DEFAULT_CHUNK_SIZE` (64 KiB, 256 KiB, 512 KiB at their defaults), so a
/// payload that crosses this threshold is already large enough for the RDMA
/// path. At the default chunk size a payload at the threshold is one pull;
/// both the threshold and the chunk size are configurable, so that is a
/// property of the defaults and not a guarantee — a smaller configured chunk
/// size costs proportionally more pulls, and payloads far above the threshold
/// take as many as their size requires.
pub(crate) const DEFAULT_THRESHOLD: usize = 256 * 1024;

/// Sender-side: stages large payloads locally via the [`RendezvousManager`].
pub(crate) struct RendezvousStager {
    manager: Arc<RendezvousManager>,
    threshold: usize,
    /// Rewrites each token before it is sent. Tests only.
    #[cfg(test)]
    rewrite: Option<fn(String) -> String>,
}

impl RendezvousStager {
    pub fn new(manager: Arc<RendezvousManager>) -> Self {
        Self {
            manager,
            threshold: DEFAULT_THRESHOLD,
            #[cfg(test)]
            rewrite: None,
        }
    }

    #[cfg(test)]
    pub fn with_threshold(mut self, threshold: usize) -> Self {
        self.threshold = threshold;
        self
    }

    /// Send `rewrite` of each token in place of the token.
    #[cfg(test)]
    pub fn with_token_rewrite(mut self, rewrite: fn(String) -> String) -> Self {
        self.rewrite = Some(rewrite);
        self
    }
}

impl LargePayloadStager for RendezvousStager {
    /// Stage the payload and return the token of its one reference.
    ///
    /// # Synchronous, and so it maps nothing
    ///
    /// This runs inside the messenger's `send_message`, which is not `async`.
    /// Where an RDMA arena exists, the payload is staged in it, so a reader
    /// can read it with one GET. The arena is mapped and registered at build,
    /// because a mapping is an `ibv_reg_mr` whose cost is linear in its size,
    /// and one here would stall the send. Where the arena has no room, the
    /// payload is staged in plain memory, and the reader reads it in chunks.
    ///
    /// # Ordering caveat (unchanged)
    ///
    /// Staging is still synchronous with respect to the send, so the token is
    /// in the headers before the frame leaves. The receiver takes it before
    /// the handler sees the payload, which is what keeps transparent mode
    /// invisible to handler code, and it is why a transparent payload has
    /// one reference and a single reader.
    fn stage(&self, payload: Bytes, ttl: Option<Duration>) -> String {
        let anchor = self.manager.data_anchor(payload);
        let ttl = ttl.unwrap_or_else(|| self.manager.handoff_timeout());
        let token = anchor.hand_off_for_send(ttl).into_wire();
        // The anchor's own reference goes, so the hand-off is the only hold.
        drop(anchor);
        #[cfg(test)]
        let token = match self.rewrite {
            Some(rewrite) => rewrite(token),
            None => token,
        };
        token
    }

    fn threshold(&self) -> usize {
        self.threshold
    }

    fn discard(&self, token: &str) {
        match OwnedHandle::from_wire(token) {
            Ok(owned) => {
                if let Err(refusal) = self.manager.drop_local_ref(&owned) {
                    tracing::trace!(token, %refusal, "a discarded token names no anchor here");
                }
            }
            Err(error) => tracing::trace!(token, %error, "a discarded token does not parse"),
        }
    }
}

/// Receiver-side: takes staged payloads via the [`RendezvousManager`].
///
/// A transparent payload has one reference, and a take gives it up once the
/// owner confirms the read.
pub(crate) struct RendezvousResolver {
    manager: Arc<RendezvousManager>,
    limit: u64,
    fetch_timeout: Option<Duration>,
}

impl RendezvousResolver {
    pub fn new(manager: Arc<RendezvousManager>) -> Self {
        Self {
            manager,
            limit: u64::MAX,
            fetch_timeout: None,
        }
    }

    /// Refuse a payload over `limit` bytes before anything of its size is
    /// allocated. The refusal drops the payload's reference at its owner.
    pub fn with_limit(mut self, limit: usize) -> Self {
        self.limit = u64::try_from(limit).unwrap_or(u64::MAX);
        self
    }

    /// Give up a fetch after `timeout`, even when the sender asked for more
    /// or set no bound. `None`, the default, sets no bound of its own. See
    /// [`VeloBuilder::staged_fetch_timeout`](crate::VeloBuilder::staged_fetch_timeout).
    pub fn with_fetch_timeout(mut self, timeout: Option<Duration>) -> Self {
        self.fetch_timeout = timeout;
        self
    }
}

impl LargePayloadResolver for RendezvousResolver {
    /// Take the hand-off the token names, within `within`. A legacy or
    /// unreadable token names no reference, so nothing goes to its owner,
    /// and the sender's deadline ends the reference.
    fn resolve(
        &self,
        token: &str,
        within: Option<Duration>,
        route: Option<&str>,
    ) -> BoxFuture<'_, Result<Bytes>> {
        let parsed = OwnedHandle::from_wire(token);
        let route = route.map(str::to_string);
        Box::pin(async move {
            let owned = parsed?;
            let started = std::time::Instant::now();
            let taken = take(&self.manager, &owned, self.limit, within, route.as_deref()).await;
            self.manager
                .record_get(started, taken.as_ref().ok().map(Bytes::len));
            taken
        })
    }

    fn fetch_timeout(&self) -> Option<Duration> {
        self.fetch_timeout
    }
}

/// Take `owned`: read its bytes, and give its reference up once the owner
/// confirms the read. One deadline, `within`, covers both attempts: a take
/// whose attach lapsed kept its reference, so it reads once more.
async fn take(
    manager: &Arc<RendezvousManager>,
    owned: &OwnedHandle,
    limit: u64,
    within: Option<Duration>,
    named: Option<&str>,
) -> Result<Bytes> {
    let handle = owned.handle();
    if manager.is_local(&handle) {
        return manager.take_local(owned);
    }
    let deadline = within.and_then(|within| Instant::now().checked_add(within));
    let mut give_up = GiveUp {
        manager: Arc::clone(manager),
        handle,
        ref_id: owned.ref_id(),
        route: None,
        armed: true,
    };
    // The token states the payload's length, so a payload over the limit is
    // refused before the lookup, which can ask discovery. The reference is
    // dropped on the named transport when the take names one.
    if handle.len() > limit {
        give_up.route = named.and_then(|key| manager.named_route(key).ok());
        return Err(PayloadTooLarge {
            len: handle.len(),
            limit,
        }
        .into());
    }
    // The lookup can ask discovery, so it ends at the take's deadline, as a
    // `get` does.
    let lookup = manager.transfer_route(handle.owner().worker_id(), named);
    let route = match deadline {
        Some(at) => tokio::time::timeout_at(at, lookup)
            .await
            .map_err(|_| FetchTimedOut)??,
        None => lookup.await?,
    };
    give_up.route = Some(route);
    let mut lapsed = false;
    loop {
        let timeout = match deadline {
            Some(at) => match at.checked_duration_since(Instant::now()) {
                Some(left) if !left.is_zero() => Some(left),
                _ => return Err(FetchTimedOut.into()),
            },
            None => None,
        };
        let spec = ReadSpec {
            handle,
            drop_ref: Some(owned.ref_id()),
            route,
            timeout,
            max_len: limit,
            fetches_message: true,
        };
        let failure = match reader::read(manager, spec, Prepared::heap()).await {
            Ok(output) => {
                give_up.armed = false;
                return output.into_heap().ok_or_else(|| {
                    anyhow::anyhow!("a read of {handle} into the heap returned another destination")
                });
            }
            Err(failure) => failure,
        };
        match failure.error {
            ReadError::AttachLapsed(_) if !lapsed => lapsed = true,
            ReadError::TooLarge { len, limit, .. } => {
                return Err(PayloadTooLarge { len, limit }.into());
            }
            ReadError::TimedOut(_) => return Err(FetchTimedOut.into()),
            error @ (ReadError::NotFound(_) | ReadError::NotMine { .. }) => {
                // The owner holds no such reference.
                give_up.armed = false;
                return Err(error.into());
            }
            error => return Err(error.into()),
        }
    }
}

/// Drops the hand-off's reference when the take ends without the bytes,
/// however it ends: an error, or its caller dropping it at the fetch bound
/// or at teardown. Code after the read may never run, because the server's
/// timer can drop the take before the read's own timer ends it.
struct GiveUp {
    manager: Arc<RendezvousManager>,
    handle: DataHandle,
    ref_id: HoldId,
    route: Option<TransferRoute>,
    armed: bool,
}

impl Drop for GiveUp {
    fn drop(&mut self) {
        if self.armed {
            self.manager
                .drop_ref_detached(self.handle, self.ref_id, self.route);
        }
    }
}

#[cfg(test)]
mod tests;
