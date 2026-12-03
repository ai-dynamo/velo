// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Resolving a peer the table missed through discovery.
//!
//! Each miss runs its own lookup, inside the caller's future and the
//! caller's bound. There is no shared lookup.

use std::fmt;
use std::sync::Arc;

use velo_ext::{InstanceId, WorkerId};

use super::VeloBackend;
use crate::messenger::PeerDiscovery;
use crate::observability::ClientResolution;

/// How long a reply waits for discovery to find the peer it answers, unless
/// the builder sets another bound. Enough for a healthy discovery backend and
/// short enough that a reply that cannot be sent does not hold its task, and
/// a graceful shutdown's drain, for long.
pub(crate) const DEFAULT_REPLY_LOOKUP_TIMEOUT: std::time::Duration =
    std::time::Duration::from_secs(5);

/// The most discovery lookups one node runs at once. Each miss runs its own
/// lookup, so a burst of misses would otherwise send a burst of requests to
/// the discovery backend. A miss past the cap waits for a permit inside its
/// own bound. 64 is far above what a healthy node needs, since a lookup is one
/// short round trip and a miss that gets its permit after the peer was
/// registered asks nothing; it is low enough that one node cannot flood a
/// shared discovery service.
pub(crate) const MAX_CONCURRENT_LOOKUPS: usize = 64;

/// The most misses that wait for one of those permits. A miss past this is
/// refused at once. 1024 holds a large burst of replies to one forgotten
/// peer, which the first lookups then answer from the table, and it bounds
/// what a peer can make this node hold: worker ids come off the wire.
pub(crate) const MAX_PENDING_LOOKUPS: usize = 1024;

/// The bound on the lookup of a miss that has no deadline of its own: a send
/// with no timeout. The same 30 s such a send's handshake has, so no lookup
/// holds its permit for ever.
pub(crate) const UNTIMED_LOOKUP_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// The peer a miss names: a reply knows the worker it answers, an `.instance`
/// send knows the instance.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PeerKey {
    Worker(WorkerId),
    Instance(InstanceId),
}

impl PeerKey {
    /// Whether `instance` is a peer this key asked for.
    pub(crate) fn names(self, instance: InstanceId) -> bool {
        match self {
            Self::Worker(worker) => instance.worker_id() == worker,
            Self::Instance(asked) => instance == asked,
        }
    }

    /// The instance the table holds a route to for `self`, if any.
    pub(crate) fn registered_in(self, backend: &VeloBackend) -> Option<InstanceId> {
        let instance = match self {
            Self::Worker(worker) => backend.try_translate_worker_id(worker).ok()?,
            Self::Instance(instance) => instance,
        };
        backend.is_registered(instance).then_some(instance)
    }
}

impl fmt::Display for PeerKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Worker(worker) => write!(f, "worker {worker}"),
            Self::Instance(instance) => write!(f, "instance {instance}"),
        }
    }
}

/// What a lookup is for, which decides what its deadline means.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LookupFor {
    /// A send. The deadline is the caller's: at it the caller has given up,
    /// so an answer read after it is refused and the handler never runs.
    Send,
    /// A reply, or another message that answers a peer, such as an event
    /// completion. The deadline is this node's own bound, and the peer may
    /// still be waiting. An answer in hand is used even when it is read after
    /// the bound, so the reply is sent whenever its peer gets registered. A
    /// failed lookup reads the table again, as the peer may be back by then.
    Reply,
}

/// A lookup that did not answer before its caller's deadline.
#[derive(Debug, thiserror::Error)]
#[error("Discovery for {0} ran out of time")]
pub(crate) struct LookupTimedOut(pub(crate) PeerKey);

impl VeloBackend {
    /// Resolve a peer the table missed through discovery, giving up at
    /// `deadline` with [`LookupTimedOut`]. With no deadline the lookup gives
    /// up after [`UNTIMED_LOOKUP_TIMEOUT`].
    ///
    /// Each miss runs its own lookup, in the caller's future: dropping the
    /// future ends the lookup, and nothing is shared or left behind. The
    /// backend's teardown ends it too, so a detached send does not hold a
    /// lookup past its node. Replies and sends both resolve here, so this is
    /// the one place a miss is counted. The caller logs it: the send paths at
    /// `error!`, a handler's reply at `debug!`, as the reply has no caller to
    /// tell, and a burst of replies to a forgotten peer would log one error
    /// each.
    pub(crate) async fn resolve_peer(
        &self,
        key: PeerKey,
        deadline: Option<tokio::time::Instant>,
        lookup_for: LookupFor,
    ) -> anyhow::Result<InstanceId> {
        let deadline =
            deadline.unwrap_or_else(|| tokio::time::Instant::now() + UNTIMED_LOOKUP_TIMEOUT);
        let mut result = tokio::select! {
            biased;
            () = self.lookup_cancel.cancelled() => Err(anyhow::anyhow!(
                "the node is shutting down; discovery for {key} was cancelled"
            )),
            found = tokio::time::timeout_at(deadline, self.discover(key, deadline, lookup_for)) => {
                found.unwrap_or_else(|_| Err(LookupTimedOut(key).into()))
            }
        };
        // A `_hello` or a `register_peer` can bring the peer back while
        // discovery is pending or refusing, after `discover` read the table.
        // A reply then still has a route, so it reads the table again.
        if lookup_for == LookupFor::Reply
            && result.is_err()
            && !self.lookup_cancel.is_cancelled()
            && let Some(instance) = key.registered_in(self)
        {
            result = Ok(instance);
        }
        if let Some(metrics) = self.observability.as_ref() {
            metrics.record_client_resolution(match result {
                Ok(_) => ClientResolution::DiscoverySuccess,
                Err(_) => ClientResolution::DiscoveryError,
            });
        }
        result
    }

    /// One lookup: wait for a permit, ask discovery, check the answer, and
    /// register the peer with the transports. The client's handler registry
    /// needs no entry: a peer it does not hold handshakes, as one with an
    /// empty entry does.
    ///
    /// `timeout_at` polls this future before its timer, so a step that ends
    /// at a late poll would pass as in time. For a send the caller has given
    /// up by then, so the deadline is read again after each wait, before
    /// anything is returned or registered. A reply skips those checks: its
    /// bound is this node's own, and dropping a reply whose peer is in hand
    /// saves nothing and leaves the caller to its timeout.
    async fn discover(
        &self,
        key: PeerKey,
        deadline: tokio::time::Instant,
        lookup_for: LookupFor,
    ) -> anyhow::Result<InstanceId> {
        let Some(discovery) = self.peer_discovery.get() else {
            anyhow::bail!("No discovery backend configured. Cannot resolve {key}");
        };
        let timed_out = || lookup_for == LookupFor::Send && tokio::time::Instant::now() >= deadline;
        let teardown = &self.lookup_cancel;
        // Before the queue is read: an expired send reads as a timeout
        // whether or not the queue is full.
        if timed_out() {
            return Err(LookupTimedOut(key).into());
        }
        let Ok(_place) = self.lookup_places.try_acquire() else {
            anyhow::bail!(
                "{} discovery lookups are running or pending; not starting one for {key}",
                MAX_CONCURRENT_LOOKUPS + MAX_PENDING_LOOKUPS
            );
        };
        let _permit = self.lookup_permits.acquire().await?;
        if timed_out() {
            return Err(LookupTimedOut(key).into());
        }
        // The table may hold the peer by now: an earlier miss of the same
        // burst, a `_hello` or a `register_peer` can land while this one
        // waits. Then discovery has nothing to add, and may hold no record.
        if let Some(instance) = key.registered_in(self) {
            return Ok(instance);
        }
        let found = match key {
            PeerKey::Worker(worker) => discovery.discover_by_worker_id(worker).await,
            PeerKey::Instance(instance) => discovery.discover_by_instance_id(instance).await,
        };
        // Before the answer is read: a refusal that comes late is a timeout.
        if timed_out() {
            return Err(LookupTimedOut(key).into());
        }
        let peer =
            found.map_err(|error| anyhow::anyhow!("Discovery failed for {key}: {error:#}"))?;
        let instance = peer.instance_id();
        // Discovery is trusted for which instance holds a worker id, but an
        // answer for another id would deliver one peer's frame to another.
        anyhow::ensure!(
            key.names(instance),
            "Discovery answered {key} with {instance}"
        );
        // No route goes into a node that is tearing down. Teardown can also
        // begin during the registration, which no lock covers; then the peer
        // is taken out again before anything is sent to it.
        anyhow::ensure!(
            !teardown.is_cancelled(),
            "the node is shutting down; not registering {instance}"
        );
        if let Err(error) = self.register_peer(peer) {
            // A refusal that comes late is a timeout too: the caller has
            // read its own timeout by then.
            if timed_out() {
                return Err(LookupTimedOut(key).into());
            }
            anyhow::bail!("Could not register discovered {instance}: {error}");
        }
        if teardown.is_cancelled() {
            self.unregister_peer(instance);
            anyhow::bail!("the node is shutting down; not registering {instance}");
        }
        // A transport can take its time to register. The peer stays, but a
        // send's caller has given up: nothing is sent for it.
        if timed_out() {
            return Err(LookupTimedOut(key).into());
        }
        Ok(instance)
    }

    /// Misses that run or wait for a lookup now.
    #[cfg(test)]
    pub(crate) fn lookups_held(&self) -> usize {
        MAX_CONCURRENT_LOOKUPS + MAX_PENDING_LOOKUPS - self.lookup_places.available_permits()
    }

    /// Whether a discovery backend is configured.
    pub(crate) fn has_peer_discovery(&self) -> bool {
        self.peer_discovery.get().is_some()
    }

    /// Install discovery, once, when the messenger is built.
    pub(crate) fn set_peer_discovery(&self, discovery: Arc<dyn PeerDiscovery>) {
        let _ = self.peer_discovery.set(discovery);
    }

    /// The bound on a reply's discovery lookup.
    pub(crate) fn reply_lookup_timeout(&self) -> std::time::Duration {
        self.reply_lookup_timeout
            .get()
            .copied()
            .unwrap_or(DEFAULT_REPLY_LOOKUP_TIMEOUT)
    }

    /// Where a handler's reply that misses the table finishes. Unset when
    /// the backend was built without a messenger; then the miss finishes in
    /// the handler.
    pub(crate) fn reply_tasks(&self) -> Option<&tokio_util::task::TaskTracker> {
        self.reply_tasks.get()
    }

    /// Set the tracker a handler's reply miss finishes on, once.
    pub(crate) fn set_reply_tasks(&self, tracker: tokio_util::task::TaskTracker) {
        let _ = self.reply_tasks.set(tracker);
    }

    /// Set the bound on a reply's discovery lookup, once.
    pub(crate) fn set_reply_lookup_timeout(&self, timeout: std::time::Duration) {
        let _ = self.reply_lookup_timeout.set(timeout);
    }
}
