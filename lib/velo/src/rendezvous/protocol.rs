// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Wire types for the rendezvous control-plane protocol.
//!
//! All types are serialized via serde_json for use with velo-messenger's
//! typed-unary and fire-and-forget active message handlers.
//!
//! # Version skew, in both directions
//!
//! Pre-1.0 velo assumes compatible-deploy windows, but the RDMA path is
//! deliberately built so a mixed window degrades to the behaviour that existed
//! before it rather than to an error. Two `#[serde(default)]` fields carry the
//! whole story, and each is safe in the direction it is not present:
//!
//! * [`RvAcquireRequest::rdma`] — a **new consumer** advertises which RDMA
//!   backends it can consume. An old owner does not know the field; serde_json
//!   ignores unknown fields, so it replies [`AcquireResponse::Ready`] and the
//!   consumer pulls chunks. An **old consumer** omits the field; it defaults to
//!   `None`, and an owner that sees no offer never answers
//!   [`AcquireResponse::Rdma`] — which is exactly right, because a consumer
//!   that did not ask could not decode the descriptor anyway.
//!
//! * [`AcquireResponse::Rdma::lease_timeout_ms`] — a **new owner** tells the
//!   consumer how long the lease survives without a keepalive. An old consumer
//!   never sees an `Rdma` response at all (it sent no offer), so the field only
//!   ever reaches a consumer that understands it. It is nonetheless
//!   `#[serde(default)]` so that the *variant* stays readable if a future owner
//!   omits it, and `0` is the documented "no deadline" encoding rather than a
//!   sentinel a reader has to know about: a consumer that gets `0` starts no
//!   renewal ticker, which is precisely the pre-deadline behaviour.
//!
//! The rule that makes both work: every field added to these types from here on
//! is `#[serde(default)]`, and every default must mean *what this protocol did
//! before the field existed*. A default that means "the new behaviour" would
//! make an old peer's silence look like consent.
//!
//! One note on how much each attribute is carrying. serde's derive already
//! treats an `Option<T>` field as absent-able, so the attribute on
//! [`RvAcquireRequest::rdma`] restates a behaviour that would hold without it —
//! it is there so the field's contract does not silently change if the type
//! ever stops being an `Option`. On `lease_timeout_ms`, which is a `u64`, the
//! attribute is the whole thing: remove it and an owner that omits the field
//! makes the response undeserializable. The tests below cover the behaviour
//! rather than the attributes, which is why the `u64` case fails when the
//! attribute goes and the `Option` case does not.
//!
//! # One header
//!
//! A consumer whose fetch has a bound sends [`RV_LEASE_HEADER_KEY`] with its
//! `_rv_acquire`, asking the owner to end a chunked lease that no pull renews
//! for that long. It is a header, not a field of [`RvAcquireRequest`], so that
//! the request type stays as it is for code that builds one. An old owner
//! ignores a header it does not know and grants a lease with no deadline. An
//! acquire without the header, from an old consumer or a new one without a
//! bound, gets the owner's own default deadline. That changes what an old
//! consumer's lease does on a new owner: a lease it holds idle past that
//! deadline is reaped.

use std::collections::HashMap;
use std::time::Duration;

use serde::{Deserialize, Serialize};

/// Header on an `_rv_acquire` call: end a chunked lease that no `_rv_pull`
/// renews within this many milliseconds, as a decimal string.
///
/// The messenger's resolver sends its fetch bound. It gives up at that bound
/// and tells the owner nothing, so without a deadline the owner would keep
/// the payload, and the read lock, until it tears down. Absent, or not a
/// number, means the owner's default deadline (`chunked_lease_timeout` on
/// its builder). A requested deadline can be longer than that default. An
/// RDMA lease has its own deadline and ignores this one.
pub const RV_LEASE_HEADER_KEY: &str = "_rv_lease_ms";

/// The lease deadline an `_rv_acquire` call asks for, from its headers.
pub(crate) fn requested_lease_timeout(
    headers: Option<&HashMap<String, String>>,
) -> Option<Duration> {
    headers?
        .get(RV_LEASE_HEADER_KEY)?
        .parse::<u64>()
        .ok()
        .map(Duration::from_millis)
}

/// The headers that ask for a lease deadline of `timeout`, rounded up to
/// whole milliseconds so the owner never ends a lease before it was asked to.
pub(crate) fn lease_timeout_headers(timeout: Duration) -> HashMap<String, String> {
    let ms = u64::try_from(timeout.as_nanos().div_ceil(1_000_000)).unwrap_or(u64::MAX);
    HashMap::from([(RV_LEASE_HEADER_KEY.to_string(), ms.to_string())])
}

/// Header key marking `_rv_acquire` and `_rv_pull` requests of a named
/// transfer so the owner replies strictly on the arrival transport.
pub(crate) const RV_STRICT_HEADER_KEY: &str = "_rv_strict";

/// Whether the request headers ask for a strict reply.
pub(crate) fn is_strict(headers: Option<&HashMap<String, String>>) -> bool {
    headers
        .and_then(|h| h.get(RV_STRICT_HEADER_KEY))
        .is_some_and(|v| v == "1")
}

/// Build the headers for a rendezvous transfer request (`_rv_acquire` or
/// `_rv_pull`): merges `lease_timeout_headers` with the strict marker when
/// `named` is true, and returns `None` when empty.
pub(crate) fn transfer_headers(
    named: bool,
    lease_timeout: Option<Duration>,
) -> Option<HashMap<String, String>> {
    let mut headers = lease_timeout.map(lease_timeout_headers).unwrap_or_default();
    if named {
        headers.insert(RV_STRICT_HEADER_KEY.to_string(), "1".to_string());
    }
    (!headers.is_empty()).then_some(headers)
}

// ---------------------------------------------------------------------------
// Metadata
// ---------------------------------------------------------------------------

/// Request payload for the `_rv_metadata` typed-unary handler.
#[derive(Debug, Serialize, Deserialize)]
pub struct RvMetadataRequest {
    /// The handle to query.
    pub handle: crate::DataHandle,
}

/// Response from `_rv_metadata`: lightweight info about staged data (no lock acquired).
#[derive(Debug, Serialize, Deserialize)]
pub struct DataMetadata {
    /// Total bytes of the staged payload.
    pub total_len: u64,
    /// Current refcount.
    pub refcount: u32,
    /// Whether the payload is staged in RDMA-registered memory.
    ///
    /// A hint about *how* it can be moved, never about whether it can be:
    /// a pinned slot answers the chunked path exactly as a heap-staged one
    /// does. `true` means an RDMA-capable consumer may get it in one GET.
    pub pinned: bool,
}

// ---------------------------------------------------------------------------
// Acquire (read lock + data transfer initiation)
// ---------------------------------------------------------------------------

/// What RDMA backends a consumer can pull with (D6, D12).
///
/// Purely a *capability advertisement*: the consumer states what it could
/// consume, and the owner decides. There is no negotiation and no handshake
/// change — the offer rides the acquire that was already happening.
///
/// The names are backend keys (`"ucx"` in v1), matched against the owner's own
/// [`RdmaBackend::key`](crate::rendezvous::rdma::RdmaBackend::key). Naming them
/// rather than numbering them keeps the offer readable in a log and keeps a
/// future provider from having to claim a number before it exists.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RdmaOffer {
    /// Backends this consumer can pull with, most preferred first. The owner
    /// serves the first one it can.
    pub backends: Vec<String>,
}

/// Request payload for the `_rv_acquire` typed-unary handler.
#[derive(Debug, Serialize, Deserialize)]
pub struct RvAcquireRequest {
    /// The handle to acquire a read lock on.
    pub handle: crate::DataHandle,
    /// RDMA backends this consumer can pull with, if any.
    ///
    /// Absent on the wire for a consumer built before the RDMA path, and
    /// `None` for one that has it switched off or has no UCX endpoint to the
    /// owner. Either way the owner answers [`AcquireResponse::Ready`]. See the
    /// module docs for the full skew story.
    #[serde(default)]
    pub rdma: Option<RdmaOffer>,
}

/// Response from `_rv_acquire`: transfer metadata with read lock.
///
/// Data is always pulled via `_rv_pull` — even for single-chunk payloads —
/// unless the owner could answer with an RDMA descriptor. This avoids
/// JSON-encoding binary data in the typed-unary response and ensures a single
/// code path for all payload sizes.
#[derive(Debug, Serialize, Deserialize)]
pub enum AcquireResponse {
    /// Data available via chunked pull (1 or more chunks).
    Ready {
        lease_id: u64,
        transfer_id: u64,
        total_len: u64,
        chunk_size: u32,
        chunk_count: u32,
    },
    /// The slot is staged in registered memory and the consumer offered a
    /// backend that can read it: here is where to read from.
    ///
    /// No transfer is created for this lease — there are no chunks to pull.
    /// The consumer issues one RDMA GET and then detaches or releases exactly
    /// as it would after a chunked pull.
    Rdma {
        lease_id: u64,
        /// A [`RdmaDescriptor`](crate::rendezvous::descriptor::RdmaDescriptor)
        /// in its fixed binary layout. Deliberately not a serde structure; see
        /// that module for why the framing has to be velo's own.
        descriptor: Vec<u8>,
        /// How long the lease survives without a `_rv_lease_renew`, in
        /// milliseconds. `0` means no deadline — the encoding an owner from
        /// before the reaper existed produces by omitting the field.
        #[serde(default)]
        lease_timeout_ms: u64,
    },
}

impl AcquireResponse {
    pub(crate) fn lease_id(&self) -> u64 {
        match *self {
            Self::Ready { lease_id, .. } | Self::Rdma { lease_id, .. } => lease_id,
        }
    }
}

// ---------------------------------------------------------------------------
// Pull (individual chunk retrieval)
// ---------------------------------------------------------------------------

/// Request payload for the `_rv_pull` unary handler.
#[derive(Debug, Serialize, Deserialize)]
pub struct RvPullRequest {
    /// The handle the transfer reads. The owner refuses a pull whose handle
    /// names another instance or another anchor than the transfer's: transfer
    /// ids count from 1 in every process.
    pub handle: crate::DataHandle,
    /// Transfer ID from the `AcquireResponse::Chunked`.
    pub transfer_id: u64,
    /// Zero-based chunk index to retrieve.
    pub chunk_index: u32,
}

// ---------------------------------------------------------------------------
// Ref / Detach / Release
// ---------------------------------------------------------------------------

/// Request payload for the `_rv_ref` fire-and-forget handler.
#[derive(Debug, Serialize, Deserialize)]
pub struct RvRefRequest {
    pub handle: crate::DataHandle,
}

/// Request payload for the `_rv_detach` fire-and-forget handler.
#[derive(Debug, Serialize, Deserialize)]
pub struct RvDetachRequest {
    pub handle: crate::DataHandle,
    pub lease_id: u64,
}

/// Request payload for the `_rv_release` fire-and-forget handler.
#[derive(Debug, Serialize, Deserialize)]
pub struct RvReleaseRequest {
    pub handle: crate::DataHandle,
    pub lease_id: u64,
}

/// Request payload for the `_rv_lease_renew` fire-and-forget handler (D8).
///
/// Pushes an RDMA lease's deadline out by the timeout it was granted under, so
/// a transfer that is merely *slow* is not mistaken for a consumer that
/// vanished. Fire-and-forget on purpose: a lost renewal is benign — the
/// standing deadline still applies and the next renewal arrives before it — and
/// making it a round trip would put a control-plane wait in the middle of a
/// transfer whose whole point is not to have one.
///
/// A renewal for a lease that has already ended is a no-op, not an error. The
/// keepalive races the release that ends the transfer by construction.
#[derive(Debug, Serialize, Deserialize)]
pub struct RvLeaseRenewRequest {
    pub handle: crate::DataHandle,
    pub lease_id: u64,
}

// ---------------------------------------------------------------------------
// Attach and done
// ---------------------------------------------------------------------------

/// How a read ended, as its `_rv_done` reports it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum ReadOutcome {
    /// A GET was posted, or may have been. The reader waits for the verdict
    /// before it uses the bytes, even after it read them again by chunks.
    Read,
    /// Every chunk arrived, and no GET was posted. Each chunk was copied
    /// under a live attach, so the bytes are good whatever the verdict.
    Chunks,
    /// The reader gave up. It uses no bytes and keeps its reference.
    Abandoned,
}

/// The owner's answer to an `_rv_done`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Verdict {
    /// The attach was live when the done arrived, so the GET read this
    /// anchor's bytes.
    Alive,
    /// The attach had ended. A GET may have read reused memory.
    Ended,
    /// The owner has no record of the attach, or the request differs from
    /// the one it recorded.
    Unknown,
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The shapes as they were before the RDMA fields, reconstructed here so
    /// the skew tests exercise a real old peer rather than a new one with a
    /// field set to `None`. The handle is the current one: a peer with the
    /// handle of velo 0.22 cannot talk to this version at all
    /// (`a_v0_22_request_is_refused`).
    ///
    /// Keeping them in the test rather than under a `#[cfg]` in the module is
    /// deliberate: they are not a supported configuration of this build, they
    /// are the other side of a deploy window, and they must stay frozen even
    /// when the live types move.
    mod old_wire {
        use serde::{Deserialize, Serialize};

        #[derive(Debug, Serialize, Deserialize)]
        pub struct RvAcquireRequest {
            pub handle: crate::DataHandle,
        }

        #[derive(Debug, Serialize, Deserialize)]
        pub enum AcquireResponse {
            Ready {
                lease_id: u64,
                transfer_id: u64,
                total_len: u64,
                chunk_size: u32,
                chunk_count: u32,
            },
            Rdma {
                lease_id: u64,
                descriptor: Vec<u8>,
            },
        }
    }

    fn handle() -> crate::DataHandle {
        crate::DataHandle::new(
            velo_ext::InstanceId::new_v4(),
            crate::rendezvous::handle::new_anchor_id(),
            42,
        )
    }

    /// A velo 0.22 peer's request names its handle as `{hi, lo}`. This
    /// version refuses it rather than guess at a handle, and a 0.22 owner
    /// refuses this version's handle the same way.
    #[test]
    fn a_v0_22_request_is_refused() {
        let old = br#"{"handle":{"hi":7,"lo":42},"rdma":{"backends":["ucx"]}}"#;
        assert!(serde_json::from_slice::<RvAcquireRequest>(old).is_err());
        assert!(
            serde_json::from_slice::<RvReleaseRequest>(
                br#"{"handle":{"hi":7,"lo":42},"lease_id":1}"#
            )
            .is_err()
        );

        #[derive(Deserialize)]
        #[allow(dead_code)]
        struct V0_22Handle {
            hi: u64,
            lo: u64,
        }
        #[derive(Deserialize)]
        #[allow(dead_code)]
        struct V0_22Acquire {
            handle: V0_22Handle,
        }
        let new = serde_json::to_vec(&RvAcquireRequest {
            handle: handle(),
            rdma: None,
        })
        .unwrap();
        assert!(serde_json::from_slice::<V0_22Acquire>(&new).is_err());
    }

    /// An old consumer's acquire has no `rdma` key at all. It must deserialize,
    /// and it must default to "no offer" — an owner that read a *missing* field
    /// as an offer would send a descriptor to a peer that cannot decode it.
    #[test]
    fn an_old_consumers_acquire_carries_no_offer() {
        let h = handle();
        let old = serde_json::to_vec(&old_wire::RvAcquireRequest { handle: h })
            .expect("serialize the old shape");
        assert!(
            !String::from_utf8_lossy(&old).contains("rdma"),
            "the old shape must not mention the field this test is about"
        );

        let new: RvAcquireRequest = serde_json::from_slice(&old).expect("deserialize");
        assert!(new.rdma.is_none());
        assert_eq!(new.handle, h);
    }

    /// A new consumer's acquire carries the offer. An old owner must still read
    /// it — serde_json ignores unknown fields — and gets exactly the request it
    /// used to get.
    #[test]
    fn an_old_owner_ignores_a_new_consumers_offer() {
        let h = handle();
        let new = serde_json::to_vec(&RvAcquireRequest {
            handle: h,
            rdma: Some(RdmaOffer {
                backends: vec!["ucx".to_string()],
            }),
        })
        .expect("serialize");

        let old: old_wire::RvAcquireRequest =
            serde_json::from_slice(&new).expect("an old owner must still parse a new acquire");
        assert_eq!(old.handle, h);
    }

    /// A lease deadline asked for in the header reads back as asked, rounded
    /// up to whole milliseconds. No header, or one that does not parse, asks
    /// for none, so a malformed header cannot fail an acquire.
    #[test]
    fn the_lease_header_asks_for_a_deadline_or_for_none() {
        let asked = lease_timeout_headers(Duration::from_micros(199_400));
        assert_eq!(
            requested_lease_timeout(Some(&asked)),
            Some(Duration::from_millis(200))
        );
        assert_eq!(requested_lease_timeout(None), None);
        assert_eq!(requested_lease_timeout(Some(&HashMap::new())), None);
        let malformed = HashMap::from([(RV_LEASE_HEADER_KEY.to_string(), "soon".to_string())]);
        assert_eq!(requested_lease_timeout(Some(&malformed)), None);
    }

    #[test]
    fn transfer_headers_combine_strict_marker_and_lease_deadline() {
        assert_eq!(transfer_headers(false, None), None);
        assert!(!is_strict(None));

        let named_only = transfer_headers(true, None).unwrap();
        assert_eq!(named_only.len(), 1);
        assert!(is_strict(Some(&named_only)));
        assert_eq!(requested_lease_timeout(Some(&named_only)), None);

        let lease_only = transfer_headers(false, Some(Duration::from_millis(250))).unwrap();
        assert_eq!(lease_only.len(), 1);
        assert!(!is_strict(Some(&lease_only)));
        assert_eq!(
            requested_lease_timeout(Some(&lease_only)),
            Some(Duration::from_millis(250))
        );

        let both = transfer_headers(true, Some(Duration::from_millis(250))).unwrap();
        assert_eq!(both.len(), 2);
        assert!(is_strict(Some(&both)));
        assert_eq!(
            requested_lease_timeout(Some(&both)),
            Some(Duration::from_millis(250))
        );
    }

    /// An explicit `null` is the same as absent: a consumer with the RDMA path
    /// compiled in but switched off sends `rdma: null`, and the owner must read
    /// that as "no offer" rather than as an empty offer it might mishandle.
    #[test]
    fn an_explicit_null_offer_is_no_offer() {
        let json = format!(
            r#"{{"handle":{},"rdma":null}}"#,
            serde_json::to_string(&handle()).unwrap()
        );
        let req: RvAcquireRequest = serde_json::from_str(&json).expect("deserialize");
        assert!(req.rdma.is_none());
    }

    /// An offer naming only backends this owner does not have is well-formed
    /// and simply unservable — it must parse, so the owner can decline it on
    /// the merits rather than failing the acquire.
    #[test]
    fn an_offer_of_unknown_backends_still_parses() {
        let json = format!(
            r#"{{"handle":{},"rdma":{{"backends":["nixl","libfabric"]}}}}"#,
            serde_json::to_string(&handle()).unwrap()
        );
        let req: RvAcquireRequest = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(
            req.rdma.expect("offer").backends,
            vec!["nixl".to_string(), "libfabric".to_string()]
        );
    }

    /// An `Rdma` response from an owner that predates lease deadlines has no
    /// `lease_timeout_ms`. It must deserialize to `0`, which is the documented
    /// "no deadline" encoding and therefore the pre-deadline behaviour.
    #[test]
    fn an_rdma_response_without_a_lease_timeout_means_no_deadline() {
        let old = serde_json::to_vec(&old_wire::AcquireResponse::Rdma {
            lease_id: 9,
            descriptor: vec![1, 2, 3],
        })
        .expect("serialize the old shape");

        let new: AcquireResponse = serde_json::from_slice(&old).expect("deserialize");
        match new {
            AcquireResponse::Rdma {
                lease_id,
                descriptor,
                lease_timeout_ms,
            } => {
                assert_eq!(lease_id, 9);
                assert_eq!(descriptor, vec![1, 2, 3]);
                assert_eq!(lease_timeout_ms, 0, "a missing timeout must mean none");
            }
            other => panic!("expected Rdma, got {other:?}"),
        }
    }

    /// And the reverse: a new owner's `Rdma` response is still readable by a
    /// reader that does not know the field.
    #[test]
    fn a_new_rdma_response_is_readable_by_an_old_consumer() {
        let new = serde_json::to_vec(&AcquireResponse::Rdma {
            lease_id: 9,
            descriptor: vec![1, 2, 3],
            lease_timeout_ms: 30_000,
        })
        .expect("serialize");

        let old: old_wire::AcquireResponse = serde_json::from_slice(&new).expect("deserialize");
        match old {
            old_wire::AcquireResponse::Rdma {
                lease_id,
                descriptor,
            } => {
                assert_eq!(lease_id, 9);
                assert_eq!(descriptor, vec![1, 2, 3]);
            }
            other => panic!("expected Rdma, got {other:?}"),
        }
    }

    /// The chunked variant is untouched by this phase, and a round trip in both
    /// directions is what says so.
    #[test]
    fn the_ready_variant_is_unchanged_in_both_directions() {
        let new = serde_json::to_vec(&AcquireResponse::Ready {
            lease_id: 1,
            transfer_id: 2,
            total_len: 3,
            chunk_size: 4,
            chunk_count: 5,
        })
        .expect("serialize");
        let old: old_wire::AcquireResponse = serde_json::from_slice(&new).expect("old reads new");
        assert!(matches!(old, old_wire::AcquireResponse::Ready { .. }));

        let old_bytes = serde_json::to_vec(&old_wire::AcquireResponse::Ready {
            lease_id: 1,
            transfer_id: 2,
            total_len: 3,
            chunk_size: 4,
            chunk_count: 5,
        })
        .expect("serialize");
        let new: AcquireResponse = serde_json::from_slice(&old_bytes).expect("new reads old");
        assert!(matches!(
            new,
            AcquireResponse::Ready {
                lease_id: 1,
                transfer_id: 2,
                total_len: 3,
                chunk_size: 4,
                chunk_count: 5,
            }
        ));
    }
}
