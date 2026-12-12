// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Wire types for the rendezvous control-plane protocol.
//!
//! All types are serialized via serde_json for use with the messenger's
//! typed-unary active message handlers.
//!
//! # Version skew
//!
//! Every field added to these types is `#[serde(default)]`, and its default
//! means what the protocol did before the field existed. An old peer's
//! silence then never reads as consent to new behaviour: an attach with no
//! [`rdma`](RvAttachRequest) offer is answered chunked, and one with no
//! `cached_arena` gets the owner's arena metadata again.
//!
//! # One header
//!
//! Each call of a named transfer carries [`RV_STRICT_HEADER_KEY`], so the
//! owner replies on the transport the call arrived on.

use std::collections::HashMap;
use std::time::Instant;

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use velo_ext::InstanceId;

use crate::rendezvous::DataHandle;
use crate::rendezvous::handle::{AnchorId, HandleRefusal};
use crate::rendezvous::store::holds::HoldId;

/// Header key marking each call of a named transfer, so the owner replies
/// strictly on the arrival transport.
pub(crate) const RV_STRICT_HEADER_KEY: &str = "_rv_strict";

/// Whether the request headers ask for a strict reply.
pub(crate) fn is_strict(headers: Option<&HashMap<String, String>>) -> bool {
    headers
        .and_then(|h| h.get(RV_STRICT_HEADER_KEY))
        .is_some_and(|v| v == "1")
}

/// The headers of a call of a rendezvous transfer: the strict marker when
/// `named` is true, and `None` otherwise.
pub(crate) fn transfer_headers(named: bool) -> Option<HashMap<String, String>> {
    named.then(|| HashMap::from([(RV_STRICT_HEADER_KEY.to_string(), "1".to_string())]))
}

// ---------------------------------------------------------------------------
// Attach and done
// ---------------------------------------------------------------------------

/// What RDMA backends a reader can GET with (D6, D12).
///
/// Purely a *capability advertisement*: the reader states what it could
/// use, and the owner decides. There is no negotiation and no handshake
/// change: the offer rides the attach that was already happening.
///
/// The names are backend keys (`"ucx"` in v1), matched against the owner's own
/// [`RdmaBackend::key`](crate::rendezvous::rdma::RdmaBackend::key). Naming them
/// rather than numbering them keeps the offer readable in a log and keeps a
/// future provider from having to claim a number before it exists.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RdmaOffer {
    /// Backends this reader can GET with, most preferred first. The owner
    /// serves the first one it can.
    pub backends: Vec<String>,
    /// The reader can read a [`Place::Bounce`]: it has bounce buffers on.
    #[serde(default)]
    pub bounce: bool,
}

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

/// Why an owner refused a request that names a handle.
///
/// It travels inside the answer. An error reply carries only text, and the
/// reader acts on which refusal it got.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Refusal {
    /// The handle names another instance. `this` is the instance that
    /// answered: a stale route reached a process that replaced the owner.
    NotMine { this: InstanceId },
    /// No live anchor here has this id and this length.
    NotFound,
    /// The owner is shutting down and admits no new attach. The anchor and
    /// its references live on, so a `take` keeps its reference.
    ShuttingDown,
}

impl From<HandleRefusal> for Refusal {
    fn from(refusal: HandleRefusal) -> Self {
        match refusal {
            HandleRefusal::NotMine { this, .. } => Self::NotMine { this },
            HandleRefusal::NotFound { .. } => Self::NotFound,
            HandleRefusal::ShuttingDown { .. } => Self::ShuttingDown,
        }
    }
}

/// An answer, or the owner's refusal. serde writes `{"Ok":...}` or
/// `{"Err":...}`.
pub type Answer<T> = Result<T, Refusal>;

/// Milliseconds from `now` until `deadline`, rounded down, so a reader never
/// counts on more time than it has. 0 means the hold ends within a
/// millisecond, or has ended.
pub(crate) fn millis_until(deadline: Instant, now: Instant) -> u64 {
    u64::try_from(deadline.saturating_duration_since(now).as_millis()).unwrap_or(u64::MAX)
}

/// Request payload for the `_rv_attach` typed-unary handler.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RvAttachRequest {
    pub(crate) handle: DataHandle,
    /// RDMA backends this reader can GET with. `None` asks for chunks.
    #[serde(default)]
    pub(crate) rdma: Option<RdmaOffer>,
    /// The incarnation of the owner's arena metadata this reader holds. The
    /// owner sends the metadata again when this is `None` or not its own.
    #[serde(default)]
    pub(crate) cached_arena: Option<u64>,
}

#[cfg(feature = "test-helpers")]
impl RvAttachRequest {
    /// The handle the attach names.
    pub fn handle(&self) -> DataHandle {
        self.handle
    }
}

/// A granted attach: the answer to an `_rv_attach`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttachGrant {
    pub(crate) attach_id: HoldId,
    /// Milliseconds after this answer when the attach ends unless renewed,
    /// from [`millis_until`].
    pub(crate) deadline_ms: u64,
    /// How long the owner keeps the receipt of this attach's done, in
    /// milliseconds, so a retry of the done gets the same verdict.
    pub(crate) receipt_window_ms: u64,
    /// The anchor's length, as the owner holds it.
    pub(crate) len: u64,
    /// The size of every `_rv_chunk` answer but the last, chosen for the
    /// route the reply took.
    pub(crate) chunk_size: u32,
    pub(crate) place: Place,
}

/// Where a reader reads an attach's bytes from.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Place {
    /// GET `[base + offset, base + offset + len)` of the owner's arena.
    Arena {
        offset: u64,
        /// The owner's RDMA worker incarnation. A GET goes only over an
        /// endpoint to this incarnation.
        incarnation: u64,
        /// The arena's metadata, when the reader holds none for this
        /// incarnation.
        arena: Option<ArenaMeta>,
    },
    /// Pull the bytes with `_rv_chunk`.
    Chunked,
    /// GET each chunk from one of the owner's bounce buffers, after an
    /// `_rv_fill` answered that the buffer holds it. Chunk i goes through
    /// buffer i mod `buffers.len()`.
    Bounce {
        /// Each buffer's offset in the owner's arena.
        buffers: Vec<u64>,
        /// The size of each chunk but the last.
        buffer_bytes: u64,
        /// The owner's RDMA worker incarnation, as for an arena place.
        incarnation: u64,
        /// The arena's metadata, when the reader holds none for this
        /// incarnation.
        arena: Option<ArenaMeta>,
    },
}

/// Where the owner's arena is and the key that reads it. It stays valid for
/// the life of the owner's RDMA worker incarnation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ArenaMeta {
    pub(crate) base: u64,
    pub(crate) len: u64,
    /// The backend's packed key for the whole arena, as hex.
    #[serde(with = "hex_bytes")]
    pub(crate) packed_key: Bytes,
    pub(crate) mem_type: MemType,
    pub(crate) device_id: u32,
}

/// The kind of memory behind an arena.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum MemType {
    /// Host memory.
    Dram,
    /// A kind this build does not know. A reader takes chunks.
    #[serde(other)]
    Other,
}

/// Request payload for the `_rv_renew` typed-unary handler: the attaches one
/// reader holds on one owner.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct RvRenewRequest {
    /// The owner the batch is for. An owner refuses a batch for another
    /// instance whole.
    pub(crate) owner: InstanceId,
    pub(crate) entries: Vec<RenewEntry>,
}

/// One attach in a renewal batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct RenewEntry {
    pub(crate) anchor: AnchorId,
    pub(crate) attach: HoldId,
}

/// The answer to an `_rv_renew`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct RenewAnswer {
    /// The attaches that are not live: ended, lapsed, or unknown here.
    pub(crate) ended: Vec<HoldId>,
}

/// Request payload for the `_rv_done` typed-unary handler. A retry sends the
/// same request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct RvDoneRequest {
    pub(crate) handle: DataHandle,
    pub(crate) attach_id: HoldId,
    pub(crate) outcome: ReadOutcome,
    /// The handed-off reference to drop, for a `take`.
    #[serde(default)]
    pub(crate) drop_ref: Option<HoldId>,
    /// Every GET the reader posted under this attach has completed.
    #[serde(default)]
    pub(crate) source_quiet: bool,
}

/// Request payload for the `_rv_chunk` unary handler. The answer is the
/// chunk's bytes. A refusal is an error reply, and a reader learns whether
/// its attach ended from the verdict of the done it sends next.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub(crate) struct RvChunkRequest {
    pub(crate) handle: DataHandle,
    pub(crate) attach_id: HoldId,
    pub(crate) chunk_index: u32,
}

/// Request payload for the `_rv_fill` typed-unary handler: copy chunk
/// `chunk_index` into bounce buffer `buffer` of the attach.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub(crate) struct RvFillRequest {
    pub(crate) handle: DataHandle,
    pub(crate) attach_id: HoldId,
    pub(crate) buffer: u32,
    pub(crate) chunk_index: u32,
}

/// The answer to an `_rv_fill`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Fill {
    /// The buffer holds the chunk in its first `len` bytes, and keeps it
    /// until a fill of a later chunk.
    Filled { len: u64 },
    /// The attach has ended. The done that follows gets its verdict.
    Ended,
}

/// Request payload for the `_rv_ref_add` typed-unary handler.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub(crate) struct RvRefAddRequest {
    pub(crate) handle: DataHandle,
    /// How long the reference lives without a renewal, in milliseconds.
    pub(crate) ttl_ms: u64,
}

/// A new handed-off reference: the answer to an `_rv_ref_add`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct RefGrant {
    pub(crate) ref_id: HoldId,
    /// Milliseconds after this answer when the reference ends, from
    /// [`millis_until`].
    pub(crate) deadline_ms: u64,
}

/// Request payload for the `_rv_ref_drop` typed-unary handler. Dropping a
/// reference twice, or one the owner does not hold, is not an error.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub(crate) struct RvRefDropRequest {
    pub(crate) handle: DataHandle,
    pub(crate) ref_id: HoldId,
}

/// Request payload for the `_rv_ref_renew` typed-unary handler.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub(crate) struct RvRefRenewRequest {
    pub(crate) handle: DataHandle,
    pub(crate) ref_id: HoldId,
    pub(crate) ttl_ms: u64,
}

/// The answer to an `_rv_ref_renew`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum RefRenewal {
    /// The reference now ends this many milliseconds after the answer.
    Renewed { deadline_ms: u64 },
    /// The reference had ended. A renewal cannot bring it back.
    Ended,
}

/// serde for bytes as a lowercase hex string. JSON writes a byte array as
/// an array of numbers, about 3.5 characters a byte. Hex is 2.
mod hex_bytes {
    use bytes::Bytes;
    use serde::{Deserialize, Deserializer, Serializer, de::Error};

    const DIGITS: &[u8; 16] = b"0123456789abcdef";

    pub(super) fn serialize<S: Serializer>(bytes: &Bytes, s: S) -> Result<S::Ok, S::Error> {
        let mut text = String::with_capacity(bytes.len() * 2);
        for &b in bytes.iter() {
            text.push(char::from(DIGITS[usize::from(b >> 4)]));
            text.push(char::from(DIGITS[usize::from(b & 0xf)]));
        }
        s.serialize_str(&text)
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Bytes, D::Error> {
        let text = <std::borrow::Cow<'de, str>>::deserialize(d)?;
        let digit = |c: u8| match c {
            b'0'..=b'9' => Ok(c - b'0'),
            b'a'..=b'f' => Ok(c - b'a' + 10),
            _ => Err(D::Error::custom(
                "a hex byte string has a digit that is not 0-9 or a-f",
            )),
        };
        let text = text.as_bytes();
        if text.len() % 2 != 0 {
            return Err(D::Error::custom("a hex byte string has an odd length"));
        }
        text.chunks_exact(2)
            .map(|pair| Ok((digit(pair[0])? << 4) | digit(pair[1])?))
            .collect::<Result<Vec<u8>, D::Error>>()
            .map(Bytes::from)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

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
        assert!(serde_json::from_slice::<RvAttachRequest>(old).is_err());

        #[derive(Deserialize)]
        #[allow(dead_code)]
        struct V0_22Handle {
            hi: u64,
            lo: u64,
        }
        #[derive(Deserialize)]
        #[allow(dead_code)]
        struct V0_22Request {
            handle: V0_22Handle,
        }
        let new = serde_json::to_vec(&RvAttachRequest {
            handle: handle(),
            rdma: None,
            cached_arena: None,
        })
        .unwrap();
        assert!(serde_json::from_slice::<V0_22Request>(&new).is_err());
    }

    /// An attach with neither optional field asks for chunks and holds no
    /// arena metadata. An owner that read a *missing* offer as an offer
    /// would grant an arena place to a reader that cannot GET.
    #[test]
    fn an_attach_without_its_optional_fields_asks_for_chunks() {
        let h = handle();
        let json = format!(r#"{{"handle":{}}}"#, serde_json::to_string(&h).unwrap());
        let attach: RvAttachRequest = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(attach.handle, h);
        assert!(attach.rdma.is_none());
        assert_eq!(attach.cached_arena, None);
    }

    /// The strict marker goes only on the calls of a named transfer.
    #[test]
    fn transfer_headers_mark_only_a_named_transfer_strict() {
        assert_eq!(transfer_headers(false), None);
        assert!(!is_strict(None));

        let named = transfer_headers(true).unwrap();
        assert_eq!(named.len(), 1);
        assert!(is_strict(Some(&named)));
    }

    /// An explicit `null` is the same as absent: a reader with the RDMA path
    /// compiled in but switched off sends `rdma: null`, and the owner must
    /// read that as "no offer" rather than as an empty offer it might
    /// mishandle.
    #[test]
    fn an_explicit_null_offer_is_no_offer() {
        let json = format!(
            r#"{{"handle":{},"rdma":null}}"#,
            serde_json::to_string(&handle()).unwrap()
        );
        let req: RvAttachRequest = serde_json::from_str(&json).expect("deserialize");
        assert!(req.rdma.is_none());
    }

    /// An offer naming only backends this owner does not have is well-formed
    /// and simply unservable. It must parse, so the owner can decline it on
    /// the merits rather than failing the attach.
    #[test]
    fn an_offer_of_unknown_backends_still_parses() {
        let json = format!(
            r#"{{"handle":{},"rdma":{{"backends":["nixl","libfabric"]}}}}"#,
            serde_json::to_string(&handle()).unwrap()
        );
        let req: RvAttachRequest = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(
            req.rdma.expect("offer").backends,
            vec!["nixl".to_string(), "libfabric".to_string()]
        );
    }

    /// A reader from before bounce buffers sends no `bounce`. Its offer
    /// reads as one without them, so the owner never answers it with a
    /// bounce place it cannot decode.
    #[test]
    fn an_offer_without_bounce_reads_as_no_bounce() {
        let json = format!(
            r#"{{"handle":{},"rdma":{{"backends":["ucx"]}}}}"#,
            serde_json::to_string(&handle()).unwrap()
        );
        let req: RvAttachRequest = serde_json::from_str(&json).expect("deserialize");
        assert!(!req.rdma.expect("offer").bounce);
    }

    /// A deadline on the wire is rounded down, never up: a reader that
    /// counted on one more millisecond than the owner gives could renew too
    /// late. Less than a millisecond, or a deadline already past, is 0.
    #[test]
    fn a_deadline_on_the_wire_is_rounded_down() {
        let now = Instant::now();
        assert_eq!(millis_until(now + Duration::from_micros(2_999), now), 2);
        assert_eq!(millis_until(now + Duration::from_micros(999), now), 0);
        assert_eq!(millis_until(now, now + Duration::from_secs(1)), 0);
        assert_eq!(millis_until(now + Duration::from_secs(10), now), 10_000);
    }

    /// A refusal is part of the answer, so a reader decodes which refusal it
    /// got. An error reply would carry only text.
    #[test]
    fn a_refusal_is_typed_in_the_answer() {
        let this = velo_ext::InstanceId::new_v4();
        for answer in [
            Answer::<RefGrant>::Err(Refusal::NotMine { this }),
            Answer::<RefGrant>::Err(Refusal::NotFound),
            Answer::<RefGrant>::Err(Refusal::ShuttingDown),
            Answer::<RefGrant>::Ok(RefGrant {
                ref_id: crate::rendezvous::store::holds::new_hold_id(),
                deadline_ms: 60_000,
            }),
        ] {
            let wire = serde_json::to_vec(&answer).unwrap();
            let back: Answer<RefGrant> = serde_json::from_slice(&wire).unwrap();
            assert_eq!(back, answer, "{}", String::from_utf8_lossy(&wire));
        }
    }

    /// The packed key goes on the wire as hex and comes back byte for byte.
    /// A string with an odd length or a digit outside 0-9 and a-f is
    /// refused, so a damaged key cannot decode to a shorter one.
    #[test]
    fn the_arena_key_round_trips_as_hex() {
        let meta = ArenaMeta {
            base: 0x7f00_0000_0000,
            len: 64 << 20,
            packed_key: Bytes::from((0..=255u8).collect::<Vec<u8>>()),
            mem_type: MemType::Dram,
            device_id: 0,
        };
        let wire = serde_json::to_string(&meta).unwrap();
        assert!(wire.contains("\"000102"), "{wire}");
        assert_eq!(serde_json::from_str::<ArenaMeta>(&wire).unwrap(), meta);

        let with_key = |key: &str| {
            format!(r#"{{"base":1,"len":2,"packed_key":"{key}","mem_type":"Dram","device_id":0}}"#)
        };
        assert!(serde_json::from_str::<ArenaMeta>(&with_key("0a1")).is_err());
        assert!(serde_json::from_str::<ArenaMeta>(&with_key("0A")).is_err());
        assert!(serde_json::from_str::<ArenaMeta>(&with_key("zz")).is_err());
        assert_eq!(
            serde_json::from_str::<ArenaMeta>(&with_key(""))
                .unwrap()
                .packed_key,
            Bytes::new()
        );
    }

    /// A memory kind from a later owner decodes as `Other`, so the reader
    /// takes chunks rather than failing the attach.
    #[test]
    fn an_unknown_memory_kind_decodes_as_other() {
        let json = r#"{"base":1,"len":2,"packed_key":"","mem_type":"Vram","device_id":3}"#;
        let meta: ArenaMeta = serde_json::from_str(json).unwrap();
        assert_eq!(meta.mem_type, MemType::Other);
    }

    /// A done from a reader that sends neither optional field drops no
    /// reference and claims no quiet source.
    #[test]
    fn a_done_without_its_optional_fields_drops_nothing() {
        let json = format!(
            r#"{{"handle":{},"attach_id":"{}","outcome":"Abandoned"}}"#,
            serde_json::to_string(&handle()).unwrap(),
            crate::rendezvous::store::holds::new_hold_id(),
        );
        let done: RvDoneRequest = serde_json::from_str(&json).unwrap();
        assert_eq!(done.drop_ref, None);
        assert!(!done.source_quiet);
    }
}
