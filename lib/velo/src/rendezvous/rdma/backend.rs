// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! The backend seam: what the registration layer needs from an RDMA provider.
//!
//! [`RdmaBackend`] is the whole of D12. The arena and the registry are written
//! against this trait, so a later NIXL or libfabric implementation is another
//! impl, not a reshaping of the layer. Nothing backend-specific (a
//! `ucp_mem_h`, a `ucs_memory_type_t`, a NIXL `MemType`) crosses it: what
//! [`RdmaBackend::map`] returns is an opaque id, a byte range, and a *packed*
//! key as plain [`Bytes`], which is what the wire descriptor carries.
//!
//! The trait is `pub(crate)` and lives in `velo`, not `velo-ext` (D10). It
//! returns [`BoxFuture`] rather than using RPITIT, because the registry holds
//! one as `Arc<dyn RdmaBackend>`.
//!
//! # Contract an implementation must honour
//!
//! * **`map` takes a keepalive and owns the deregistration.** The backend
//!   holds the keepalive until it has confirmed the unmap, and releases it
//!   only then. An unmap it cannot confirm leaks the keepalive, and with it
//!   the memory: a leak costs memory, and freeing pinned pages hands the NIC
//!   a dangling range.
//! * **`map` rolls back if its future is dropped.** A cancelled `map` leaves
//!   no registration behind under the id it was minting.
//! * **`get` keeps the destination region alive for the transfer's
//!   duration**, whether or not anyone still awaits the future.
//! * **`get` takes a hold on the destination and keeps it until the transfer
//!   can no longer write there.** That can be after `get` has answered: a
//!   backend may answer `ShuttingDown` before its transfer is done. A GET
//!   that ends normally lets the hold go before it answers.

use std::sync::Arc;

use bytes::Bytes;
use futures::future::BoxFuture;
use velo_ext::InstanceId;

/// What [`RdmaBackend::map`] keeps until it has deregistered the memory.
pub(crate) type Keepalive = Arc<dyn std::any::Any + Send + Sync>;

/// Why a registration-layer operation could not be performed.
///
/// Backend-agnostic by construction: the UCX-specific
/// [`RmaError`](crate::transports::ucx::rma::RmaError) is projected onto these
/// variants by [`UcxBackend`], with the original diagnosis preserved in
/// [`RdmaError::Backend`]'s string. Callers switch on the variant; humans read
/// the string.
///
/// `#[non_exhaustive]`: this enum is explicitly evolutionary. D12 admits later
/// NIXL and libfabric backends, and Phases 3 to 5 add lease, descriptor and
/// direction failures. Matching it exhaustively from outside the crate would
/// make each of those a breaking change, so callers must carry a `_` arm.
#[derive(thiserror::Error, Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum RdmaError {
    /// The transport under the registry is shutting down.
    #[error("rdma registration layer is shutting down")]
    ShuttingDown,

    /// The registered-bytes budget would be exceeded by this registration.
    #[error(
        "rdma registered-bytes budget exceeded: {requested} B requested, {registered} B registered, {budget} B budget"
    )]
    BudgetExceeded {
        /// Bytes the refused registration asked for.
        requested: u64,
        /// Bytes already registered when the request was refused.
        registered: u64,
        /// The configured ceiling.
        budget: u64,
    },

    /// The named region is not registered — never was, or has already been
    /// deregistered.
    #[error("rdma region not found")]
    RegionNotFound,

    /// A length or offset falls outside the region it names, or the request
    /// was degenerate (null pointer, zero length).
    #[error("rdma range outside the registered region")]
    OutOfRange,

    /// A packed remote key was empty, oversized, or could not be parsed within
    /// its own bytes.
    #[error("malformed packed remote key")]
    InvalidKey,

    /// The backend failed. The string names which backend-level condition it
    /// was, so a mis-ordered construction (an endpoint used before its
    /// transport started, say) is diagnosable from the message alone.
    ///
    /// Transient or environmental by nature — a caller may reasonably retry.
    /// Conditions a retry can never fix have their own variants below, so that
    /// a retry loop written against this one cannot spin forever on a
    /// configuration mistake.
    #[error("rdma backend: {0}")]
    Backend(String),

    /// This instance has no RDMA arena: the UCX transport was never installed
    /// through `VeloBuilder::add_ucx_transport`, the arena size is zero, the
    /// arena failed to map at build, or the instance has shut down.
    ///
    /// A deployment fact, not a failure. Retrying cannot change it, and a
    /// caller with a chunked fallback should take it permanently.
    #[error("no rdma arena configured for this instance")]
    NotConfigured,

    /// The arena has no free range of this size now. Space comes back as
    /// buffers and staged data are dropped.
    #[error("rdma arena full: {requested} B requested from a {arena_bytes} B arena")]
    ArenaFull {
        /// Bytes the refused allocation asked for.
        requested: u64,
        /// Size of the arena.
        arena_bytes: u64,
    },

    /// The operation did not finish inside the caller's budget.
    #[error("rdma operation timed out")]
    Timeout,
}

/// One registered range, as the backend reports it.
#[derive(Debug, Clone)]
pub(crate) struct BackendRegion {
    /// Names the registration as a GET destination. Opaque above this trait.
    pub backend_region_id: u64,
    /// Length of the pinned range; always covers the requested range.
    pub effective_len: u64,
    /// Endpoint-independent key material. Opaque bytes: it may be cached, sent
    /// on the wire, or held anywhere.
    pub packed_key: Bytes,
}

/// One remote read: `len` bytes at `remote_addr` on `peer`, landing at
/// `local_offset` inside a locally registered region.
///
/// The consumer builds these from an owner-authored wire descriptor. It
/// never computes `remote_addr` itself — that is the property that makes
/// software-emulated RMA (which validates nothing) safe over `UCX_TLS=tcp`.
#[derive(Debug, Clone)]
pub(crate) struct BackendGet {
    /// Instance to read from.
    pub peer: InstanceId,
    /// Absolute address in the peer's address space, authored by the peer.
    pub remote_addr: u64,
    /// The peer's packed key covering `remote_addr`.
    pub packed_key: Bytes,
    /// Destination region, from a previous [`RdmaBackend::map`] on this side.
    pub local_region_id: u64,
    /// Destination offset, measured from the pointer that was mapped, not
    /// from the page-rounded range the backend pinned.
    pub local_offset: u64,
    /// Bytes to read.
    pub len: u64,
    /// The owner incarnation that granted the read. The backend refuses the
    /// GET unless the peer is still that incarnation. `None` skips the check:
    /// only the lease path, which predates attaches, sends it.
    pub incarnation: Option<u64>,
    /// The connection every segment of the read goes over, as the backend
    /// named it before the read posted. The backend refuses the GET unless
    /// that connection is still the peer's. `None` lets a read of one
    /// segment use or make one.
    pub endpoint: Option<u64>,
}

/// An RDMA provider the registration layer can register memory with and pull
/// remote memory through. See the module docs for the contract.
pub(crate) trait RdmaBackend: Send + Sync {
    /// Wire-level discriminator for this backend (`"ucx"`). It goes in the
    /// descriptor and in the consumer's capability offer.
    fn key(&self) -> &str;

    /// Register `[ptr, ptr + len)` and pack a key for it. `keepalive` owns
    /// the memory, and the backend holds it until it has deregistered the
    /// range at teardown.
    fn map(
        &self,
        ptr: usize,
        len: usize,
        keepalive: Keepalive,
    ) -> BoxFuture<'_, Result<BackendRegion, RdmaError>>;

    /// Read remote memory into a locally registered region, holding `hold`
    /// until the transfer can no longer write the destination.
    fn get(&self, req: BackendGet, hold: Keepalive) -> BoxFuture<'_, Result<(), RdmaError>>;

    /// The connection to `peer`, made now if there is none. A read of more
    /// than one segment asks for it before it posts any, and names it in
    /// each [`BackendGet::endpoint`]. Refused when `peer` is registered
    /// under another incarnation.
    fn endpoint(&self, peer: InstanceId, incarnation: u64)
    -> BoxFuture<'_, Result<u64, RdmaError>>;

    /// The incarnation of this backend's worker. A reader GETs only over an
    /// endpoint to the incarnation an attach names, and caches the arena's
    /// key under it.
    fn incarnation(&self) -> u64;

    /// How many registrations this backend still holds, if it can say.
    ///
    /// The backend's own count, not the registry's bookkeeping. The registry
    /// gives the arena's budget charge back after teardown only when this
    /// reads `Some(0)`, and samples it for the `velo_rdma_live_regions`
    /// gauge. `None`, the default, keeps the charge.
    fn live_registrations(&self) -> Option<usize> {
        None
    }

    /// Whether a GET to `peer` is known to be refused, so the consumer should
    /// not offer this backend for a transfer from it.
    ///
    /// A hint, not a guarantee in either direction: `false` means "not known
    /// to be refused", and a GET that is refused anyway falls back to the
    /// chunked path. The default knows of no refusal.
    fn refuses_get(&self, _peer: InstanceId) -> bool {
        false
    }
}

/// [`RdmaBackend`] over the UCX transport's Phase-1 RMA plumbing.
///
/// Holds an [`RdmaEndpoint`], which is two `Arc`s and no UCX state — every
/// `ucp_*` handle stays on the progress thread. Constructing one before
/// [`Transport::start`](velo_ext::Transport::start) has resolved is harmless:
/// every method answers `NotStarted` until the transport marks itself started,
/// which this projects to [`RdmaError::Backend`].
pub(crate) struct UcxBackend {
    endpoint: crate::transports::ucx::rma::RdmaEndpoint,
}

impl UcxBackend {
    /// Wrap a transport's RMA endpoint.
    pub(crate) fn new(endpoint: crate::transports::ucx::rma::RdmaEndpoint) -> Arc<Self> {
        Arc::new(Self { endpoint })
    }
}

impl RdmaBackend for UcxBackend {
    fn key(&self) -> &str {
        "ucx"
    }

    fn map(
        &self,
        ptr: usize,
        len: usize,
        keepalive: Keepalive,
    ) -> BoxFuture<'_, Result<BackendRegion, RdmaError>> {
        Box::pin(async move {
            let region = self
                .endpoint
                .map_region(ptr, len, keepalive)
                .await
                .map_err(rma_error)?;
            Ok(BackendRegion {
                backend_region_id: region.region_id,
                effective_len: region.effective_len,
                packed_key: region.packed_rkey,
            })
        })
    }

    /// The progress thread's own region count.
    fn live_registrations(&self) -> Option<usize> {
        Some(self.endpoint.live_regions())
    }

    fn incarnation(&self) -> u64 {
        self.endpoint.incarnation()
    }

    /// True once UCX refused a GET to the peer's current incarnation for want
    /// of a native protocol: a tcp-only lane, with software RMA off.
    fn refuses_get(&self, peer: InstanceId) -> bool {
        self.endpoint.refuses_get(peer)
    }

    fn get(&self, req: BackendGet, hold: Keepalive) -> BoxFuture<'_, Result<(), RdmaError>> {
        Box::pin(async move {
            self.endpoint
                .get(
                    crate::transports::ucx::rma::RmaGetRequest {
                        peer: req.peer,
                        remote_addr: req.remote_addr,
                        packed_rkey: req.packed_key,
                        local_region: req.local_region_id,
                        local_offset: req.local_offset,
                        len: req.len,
                        incarnation: req.incarnation,
                        endpoint: req.endpoint,
                    },
                    hold,
                )
                .await
                .map_err(rma_error)
        })
    }

    fn endpoint(
        &self,
        peer: InstanceId,
        incarnation: u64,
    ) -> BoxFuture<'_, Result<u64, RdmaError>> {
        Box::pin(async move {
            self.endpoint
                .endpoint(peer, incarnation)
                .await
                .map_err(rma_error)
        })
    }
}

/// Project a UCX-level RMA failure onto the backend-agnostic error.
///
/// The three "the plumbing is not there" conditions — not started, no progress
/// thread, a `ucp_*` call failing — all collapse into
/// [`RdmaError::Backend`], because nothing above this trait can act on the
/// difference. The message keeps the distinction so a human can.
fn rma_error(e: crate::transports::ucx::rma::RmaError) -> RdmaError {
    use crate::transports::ucx::rma::RmaError as E;
    match e {
        E::ShuttingDown => RdmaError::ShuttingDown,
        E::OutOfRange => RdmaError::OutOfRange,
        E::RegionNotFound => RdmaError::RegionNotFound,
        E::InvalidRkey => RdmaError::InvalidKey,
        other => RdmaError::Backend(format!("ucx: {other}")),
    }
}
