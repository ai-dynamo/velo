// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! The wire contract, checked against bytes a velo 0.22.1 node sends.
//!
//! Every wire struct or enum that velo sends between nodes is listed in the
//! tables below, and each is checked for:
//! 1. A self-describing encoding: a MessagePack map or a JSON object, never a
//!    positional MessagePack array.
//! 2. Unknown keys: a key that a later release adds still decodes to the same
//!    value. This fails if `#[serde(deny_unknown_fields)]` or a positional-only
//!    `Deserialize` is added.
//! 3. Missing keys: the minimal 0.22.1 payload, with its optional fields left
//!    out, still decodes. A field added without `#[serde(default)]` fails.

use serde::Serialize;
use serde::de::DeserializeOwned;
use velo_ext::{InstanceId, PeerInfo, TransportKey, WorkerAddress, WorkerId};

#[cfg(feature = "services")]
use crate::messenger::events::messages::{
    EventCompletionMessage, EventSubscribeMessage, EventTriggerRequestMessage,
};
use crate::messenger::server::system_handlers::{HandlersResponse, HelloRequest};
#[cfg(feature = "queue-messenger")]
use crate::queue::backends::messenger::{QueueRpcRequest, QueueRpcResponse};
use crate::rendezvous::DataHandle;
use crate::rendezvous::protocol::{
    AcquireResponse, DataMetadata, RdmaOffer, RvAcquireRequest, RvDetachRequest, RvError,
    RvHandleWire, RvLeaseRenewRequest, RvMetadataRequest, RvPullRequest, RvRefRequest,
    RvReleaseRequest,
};
use crate::streaming::AnchorReservation;
use crate::streaming::control::{
    AnchorAbortAttachRequest, AnchorAttachRequest, AnchorAttachResponse, AnchorCancelRequest,
    AnchorDetachRequest, AnchorFinalizeRequest, StreamCancelHandle, StreamCancelRequest,
    StreamOpenTicket,
};
use crate::streaming::handle::StreamAnchorHandle;
use crate::streaming::mpsc::control::{
    MpscAnchorAttachRequest, MpscAnchorAttachResponse, MpscAnchorCancelRequest,
    MpscAnchorDetachRequest,
};
#[cfg(feature = "quic")]
use crate::transports::quic::QuicEndpointInfo;
#[cfg(all(target_os = "linux", feature = "ucx"))]
use crate::transports::ucx::address::{AM_ID_BASE, BLOB_VERSION, UcxEndpoint};
use crate::transports::utils::interfaces::InterfaceEndpoint;
use crate::transports::wire::Marker;

/// Bytes that velo 0.22.1 writes, recorded once from its own code. The
/// handles are `pack(9, 42)` and `pack(3, 11)`. The ticket is
/// [`ticket_v0_22`]. `RMP` is positional MessagePack (`rmp_serde::to_vec`),
/// `NAMED` is `rmp_serde::to_vec_named`, and `JSON` is `serde_json`.
mod v0_22_1 {
    pub(super) const HANDLE_RMP: &[u8] = b"\x92\x09\x2a";
    pub(super) const HANDLE_NAMED: &[u8] = b"\x82\xa2hi\x09\xa2lo\x2a";
    pub(super) const HANDLE_JSON: &[u8] = br#"{"hi":9,"lo":42}"#;
    pub(super) const CANCEL_RMP: &[u8] = b"\x92\x03\x0b";
    pub(super) const CANCEL_NAMED: &[u8] = b"\x82\xa2hi\x03\xa2lo\x0b";
    pub(super) const CANCEL_JSON: &[u8] = br#"{"hi":3,"lo":11}"#;
    pub(super) const TICKET_RMP: &[u8] =
        b"\x95\xb0messenger-mux-v2\xcd\x13\x88\x07\x20\xce\x00\x40\x00\x00";
    pub(super) const TICKET_NAMED: &[u8] = b"\x85\
        \xb7streaming_transport_key\xb0messenger-mux-v2\
        \xb5heartbeat_interval_ms\xcd\x13\x88\
        \xb2routing_session_id\x07\
        \xaeinitial_credit\x20\
        \xb0slot_byte_budget\xce\x00\x40\x00\x00";
    pub(super) const TICKET_JSON: &[u8] = br#"{"streaming_transport_key":"messenger-mux-v2","heartbeat_interval_ms":5000,"routing_session_id":7,"initial_credit":32,"slot_byte_budget":4194304}"#;
    /// [`sample_interface_endpoint`](super::sample_interface_endpoint), the
    /// fingerprint `[0xAB; 32]`, and the ports 7000 and 7001.
    #[cfg(feature = "quic")]
    pub(super) const QUIC_NAMED: &[u8] = b"\x83\
        \xa9endpoints\x91\x85\
        \xa4name\xa4eth0\
        \xa2ip\xa810.0.0.1\
        \xa4port\xcd\x1b\x58\
        \xaaprefix_len\x18\
        \xa9numa_node\x00\
        \xabfingerprint\xdc\x00\x20\
        \xcc\xab\xcc\xab\xcc\xab\xcc\xab\xcc\xab\xcc\xab\xcc\xab\xcc\xab\
        \xcc\xab\xcc\xab\xcc\xab\xcc\xab\xcc\xab\xcc\xab\xcc\xab\xcc\xab\
        \xcc\xab\xcc\xab\xcc\xab\xcc\xab\xcc\xab\xcc\xab\xcc\xab\xcc\xab\
        \xcc\xab\xcc\xab\xcc\xab\xcc\xab\xcc\xab\xcc\xab\xcc\xab\xcc\xab\
        \xa5ports\x92\xcd\x1b\x58\xcd\x1b\x59";
}

/// The lane-0 ticket whose 0.22.1 bytes are in [`v0_22_1`].
fn ticket_v0_22() -> StreamOpenTicket {
    StreamOpenTicket {
        streaming_transport_key: TransportKey::from("messenger-mux-v2"),
        heartbeat_interval_ms: 5_000,
        routing_session_id: 7,
        initial_credit: 32,
        slot_byte_budget: 4 << 20,
        lane: 0,
    }
}

/// A value as JSON. The tests compare two values this way, so a wire type
/// needs no `PartialEq` for its contract.
fn shown<T: Serialize + ?Sized>(value: &T) -> serde_json::Value {
    serde_json::to_value(value).expect("a wire type serializes to JSON")
}

/// Append an unknown map entry `"__velo_future_key": {"nested": 1}` to a
/// MessagePack map (`fixmap` `0x80..0x8f` or `map16` `0xde`).
fn with_unknown_msgpack_key(encoded: &[u8]) -> Vec<u8> {
    const KEY_VAL: &[u8] = b"\xb1__velo_future_key\x81\xa6nested\x01";
    assert!(!encoded.is_empty(), "empty MessagePack buffer");
    let mut out = Vec::with_capacity(encoded.len() + KEY_VAL.len() + 2);
    match encoded[0] {
        b @ 0x80..=0x8e => {
            out.push(b + 1);
            out.extend_from_slice(&encoded[1..]);
        }
        0x8f => {
            out.push(0xde);
            out.extend_from_slice(&16u16.to_be_bytes());
            out.extend_from_slice(&encoded[1..]);
        }
        0xde => {
            let count = u16::from_be_bytes([encoded[1], encoded[2]]);
            out.push(0xde);
            out.extend_from_slice(&(count + 1).to_be_bytes());
            out.extend_from_slice(&encoded[3..]);
        }
        other => panic!("expected MessagePack map header, got {other:#04x} (positional array?)"),
    }
    out.extend_from_slice(KEY_VAL);
    out
}

/// Assert that `sample` encodes as a MessagePack map, round-trips, ignores
/// unknown future keys, and still decodes `baseline` (the minimal `0.22.1`
/// shape with optional fields omitted).
fn assert_msgpack_struct_contract<T>(name: &str, sample: &T, baseline: &[u8])
where
    T: Serialize + DeserializeOwned,
{
    let _: T = super::decode_msgpack(baseline).unwrap_or_else(|e| {
        panic!("{name} rejected baseline bytes (added field missing #[serde(default)]?): {e}")
    });

    let bytes = super::encode_msgpack(sample).unwrap_or_else(|e| panic!("{name} encode: {e}"));
    assert!(
        matches!(bytes.first().copied(), Some(0x80..=0x8f | 0xde | 0xdf)),
        "{name}: encoded as {bytes:02x?}, not a MessagePack map"
    );
    let round_trip: T =
        super::decode_msgpack(&bytes).unwrap_or_else(|e| panic!("{name} round-trip: {e}"));
    assert_eq!(
        shown(&round_trip),
        shown(sample),
        "{name}: round-trip changed value"
    );

    let extended = with_unknown_msgpack_key(&bytes);
    let from_future: T = super::decode_msgpack(&extended)
        .unwrap_or_else(|e| panic!("{name} rejected unknown future key: {e}"));
    assert_eq!(
        shown(&from_future),
        shown(sample),
        "{name}: unknown future key changed decoded value"
    );
}

/// Where a later release adds a field to a JSON wire type. The JSON alone
/// cannot tell: `{"peer_info": {...}}` is a struct with one field, and
/// `{"Ok": {...}}` is an enum variant.
#[derive(Clone, Copy, Debug)]
enum Json {
    /// A struct, `{"field": ...}`. The unknown key goes in this object.
    Struct,
    /// An enum variant with named fields, `{"Variant": {"field": ...}}`. The
    /// unknown key goes in the variant's object.
    Variant,
    /// A unit variant (`"Ack"`) or a newtype variant (`{"Item": [9]}`). It has
    /// no object of fields, so only the round trip and the baseline are
    /// checked. Only the queue RPCs, behind `queue-messenger`, have it.
    #[cfg_attr(not(feature = "queue-messenger"), allow(dead_code))]
    Closed,
}

/// Add `"__velo_future_key"` where `shape` says a later release adds a field.
fn inject_unknown_json_key(value: &mut serde_json::Value, name: &str, shape: Json) {
    let shown = value.to_string();
    let fields = match shape {
        Json::Struct => value.as_object_mut(),
        Json::Variant => value
            .as_object_mut()
            .filter(|tagged| tagged.len() == 1)
            .and_then(|tagged| tagged.values_mut().next())
            .and_then(serde_json::Value::as_object_mut),
        Json::Closed => unreachable!("{name}: a closed shape has no fields to extend"),
    };
    let Some(fields) = fields else {
        panic!("{name}: {shown} is not a JSON {shape:?}");
    };
    fields.insert(
        "__velo_future_key".to_string(),
        serde_json::json!({"nested": [1, true, "v"]}),
    );
}

/// Assert that `sample` encodes as JSON, round-trips, ignores unknown future
/// keys where `shape` puts them, and still decodes `baseline_json` (the
/// minimal `0.22.1` shape with optional fields omitted).
fn assert_json_contract<T>(name: &str, shape: Json, sample: &T, baseline_json: &[u8])
where
    T: Serialize + DeserializeOwned,
{
    let _: T = super::decode_json(baseline_json).unwrap_or_else(|e| {
        panic!("{name} rejected 0.22.1 baseline JSON (added field missing #[serde(default)]?): {e}")
    });

    let bytes = super::encode_json(sample).unwrap_or_else(|e| panic!("{name} encode: {e}"));
    let round_trip: T =
        super::decode_json(&bytes).unwrap_or_else(|e| panic!("{name} round-trip: {e}"));
    assert_eq!(
        shown(&round_trip),
        shown(sample),
        "{name}: round-trip changed value"
    );

    if matches!(shape, Json::Closed) {
        return;
    }
    let mut json_val: serde_json::Value =
        serde_json::from_slice(&bytes).unwrap_or_else(|e| panic!("{name} valid json: {e}"));
    inject_unknown_json_key(&mut json_val, name, shape);
    let extended = serde_json::to_vec(&json_val).unwrap();
    let from_future: T = super::decode_json(&extended)
        .unwrap_or_else(|e| panic!("{name} rejected unknown future key: {e}"));
    assert_eq!(
        shown(&from_future),
        shown(sample),
        "{name}: unknown future key changed decoded value"
    );
}

macro_rules! check_msgpack_types {
    ($($name:ident : ($expr:expr, $base:expr)),+ $(,)?) => {{
        $( assert_msgpack_struct_contract(stringify!($name), &$expr, $base); )+
    }};
}

macro_rules! check_json_types {
    ($($name:ident : ($shape:ident, $expr:expr, $base:expr)),+ $(,)?) => {{
        $(
            let sample = $expr;
            assert_json_contract(stringify!($name), Json::$shape, &sample, $base);
            assert_keeps_v0_22_1_json(stringify!($name), &sample);
        )+
    }};
}

/// Whether `now` has every key of `before`, with the same value.
fn keeps(now: &serde_json::Value, before: &serde_json::Value) -> bool {
    match (now, before) {
        (serde_json::Value::Object(now), serde_json::Value::Object(before)) => before
            .iter()
            .all(|(key, before)| now.get(key).is_some_and(|now| keeps(now, before))),
        _ => now == before,
    }
}

/// Assert that `sample` still has every key velo 0.22.1 wrote for it, and that
/// each value 0.22.1 wrote is read back.
///
/// The minimal baseline leaves out the optional fields, so it still decodes
/// after one of them is renamed. An older node would then read `None`: it
/// would complete a poisoned event as triggered. `v0_22_1.json` has every
/// field. It was recorded with the message types' source unchanged from tag
/// `v0.22.1`. Never record it again: add a new release's file beside it.
fn assert_keeps_v0_22_1_json<T>(name: &str, sample: &T)
where
    T: Serialize + DeserializeOwned,
{
    let recorded: serde_json::Value = serde_json::from_str(include_str!("v0_22_1.json")).unwrap();
    let before = recorded
        .get(name)
        .unwrap_or_else(|| panic!("{name} has no entry in v0_22_1.json"));
    let now = serde_json::to_value(sample).unwrap();
    assert!(
        keeps(&now, before),
        "{name}: velo 0.22.1 wrote {before}, this writes {now}"
    );
    let read: T = serde_json::from_value(before.clone())
        .unwrap_or_else(|e| panic!("{name} rejected {before} from 0.22.1: {e}"));
    let read = serde_json::to_value(&read).unwrap();
    assert!(
        keeps(&read, before),
        "{name}: velo 0.22.1 wrote {before}, this reads it as {read}"
    );
}

fn sample_peer_info() -> PeerInfo {
    let mut map = std::collections::HashMap::new();
    map.insert("tcp".to_string(), b"127.0.0.1:9000".to_vec());
    let addr = WorkerAddress::from_encoded(super::encode_msgpack(&map).unwrap());
    // Fixed, because `v0_22_1.json` has it.
    let id: InstanceId = serde_json::from_str(r#""6f1c1f0e-3f5a-4b8e-9c55-0d1f2a3b4c5d""#).unwrap();
    PeerInfo::new(id, addr)
}

fn sample_interface_endpoint() -> InterfaceEndpoint {
    InterfaceEndpoint {
        name: "eth0".to_string(),
        ip: "10.0.0.1".to_string(),
        port: 7000,
        prefix_len: 24,
        numa_node: Some(0),
    }
}

#[test]
fn every_msgpack_wire_struct_is_a_named_map_and_ignores_unknown_keys() {
    #[derive(Serialize)]
    struct BareMarker {
        wire: u32,
        oldest: u32,
    }

    let ep = sample_interface_endpoint();
    let peer = sample_peer_info();
    let handle = StreamAnchorHandle::pack(WorkerId::from_u64(9), 42);
    let cancel = StreamCancelHandle::pack(WorkerId::from_u64(3), 11);
    let ticket = StreamOpenTicket {
        lane: 1,
        ..ticket_v0_22()
    };

    let bare_marker = super::encode_msgpack(&BareMarker {
        wire: 23,
        oldest: 22,
    })
    .unwrap();
    let bare_peer = rmp_serde::to_vec(&v0_22::OldPeerInfo {
        instance_id: peer.instance_id(),
        worker_address: peer.worker_address().clone(),
    })
    .unwrap();
    let bare_ep = rmp_serde::to_vec(&v0_22::OldInterfaceEndpoint {
        name: ep.name.clone(),
        ip: ep.ip.clone(),
        port: ep.port,
        prefix_len: ep.prefix_len,
        numa_node: None,
    })
    .unwrap();

    check_msgpack_types!(
        Marker: (Marker::local(), &bare_marker),
        PeerInfo: (peer, &bare_peer),
        InterfaceEndpoint: (ep.clone(), &bare_ep),
        StreamAnchorHandle: (handle, v0_22_1::HANDLE_RMP),
        StreamCancelHandle: (cancel, v0_22_1::CANCEL_RMP),
        StreamOpenTicket: (ticket, v0_22_1::TICKET_RMP),
    );

    #[cfg(feature = "quic")]
    {
        #[derive(Serialize)]
        struct BareQuic {
            endpoints: Vec<InterfaceEndpoint>,
            fingerprint: [u8; 32],
        }
        let bare_quic = super::encode_msgpack(&BareQuic {
            endpoints: vec![],
            fingerprint: [0xAB; 32],
        })
        .unwrap();
        check_msgpack_types!(
            QuicEndpointInfo: (
                QuicEndpointInfo {
                    endpoints: vec![ep],
                    fingerprint: [0xAB; 32],
                    ports: vec![7000, 7001],
                },
                &bare_quic
            ),
        );
    }

    #[cfg(all(target_os = "linux", feature = "ucx"))]
    {
        let bare_ucx = rmp_serde::to_vec(&v0_22::OldUcxEndpoint {
            v: BLOB_VERSION,
            am_id_base: AM_ID_BASE,
            eager_max: 1 << 20,
            incarnation: 0x1234_5678,
            worker_addr: vec![1, 2, 3, 4],
        })
        .unwrap();
        check_msgpack_types!(
            UcxEndpoint: (
                UcxEndpoint {
                    v: BLOB_VERSION,
                    am_id_base: AM_ID_BASE,
                    eager_max: 1 << 20,
                    incarnation: 0x1234_5678,
                    worker_addr: vec![1, 2, 3, 4],
                },
                &bare_ucx
            ),
        );
    }
}

/// The stream handles, a data handle and a lane-0 ticket decode from the bytes
/// velo 0.22.1 writes, in every encoding an application may carry them in, and
/// this release writes the same bytes.
#[test]
fn handles_and_a_lane_zero_ticket_keep_the_bytes_of_velo_0_22_1() {
    fn check<T>(name: &str, value: &T, rmp: &[u8], named: &[u8], json: &[u8])
    where
        T: Serialize + DeserializeOwned,
    {
        let decoded: T = rmp_serde::from_slice(rmp).unwrap();
        assert_eq!(
            shown(&decoded),
            shown(value),
            "{name}: positional bytes from 0.22.1"
        );
        let decoded: T = super::decode_msgpack(named).unwrap();
        assert_eq!(
            shown(&decoded),
            shown(value),
            "{name}: named bytes from 0.22.1"
        );
        let decoded: T = super::decode_json(json).unwrap();
        assert_eq!(shown(&decoded), shown(value), "{name}: JSON from 0.22.1");
        assert_eq!(rmp_serde::to_vec(value).unwrap(), rmp, "{name}: positional");
        assert_eq!(
            super::encode_msgpack(value).unwrap(),
            named,
            "{name}: named"
        );
        assert_eq!(super::encode_json(value).unwrap(), json, "{name}: JSON");
    }

    check(
        "StreamAnchorHandle",
        &StreamAnchorHandle::pack(WorkerId::from_u64(9), 42),
        v0_22_1::HANDLE_RMP,
        v0_22_1::HANDLE_NAMED,
        v0_22_1::HANDLE_JSON,
    );
    // The same two fields as a stream handle, so the same bytes.
    check(
        "DataHandle",
        &DataHandle::pack(WorkerId::from_u64(9), 42),
        v0_22_1::HANDLE_RMP,
        v0_22_1::HANDLE_NAMED,
        v0_22_1::HANDLE_JSON,
    );
    check(
        "StreamCancelHandle",
        &StreamCancelHandle::pack(WorkerId::from_u64(3), 11),
        v0_22_1::CANCEL_RMP,
        v0_22_1::CANCEL_NAMED,
        v0_22_1::CANCEL_JSON,
    );
    check(
        "StreamOpenTicket",
        &ticket_v0_22(),
        v0_22_1::TICKET_RMP,
        v0_22_1::TICKET_NAMED,
        v0_22_1::TICKET_JSON,
    );
}

/// The QUIC entry of an address keeps the bytes of velo 0.22.1. `ports` has a
/// default, so an entry with that key renamed still decodes, and the dialer
/// then sends every lane to one port. Only the bytes show the rename.
#[cfg(feature = "quic")]
#[test]
fn the_quic_entry_keeps_the_bytes_of_velo_0_22_1() {
    let info = QuicEndpointInfo {
        endpoints: vec![sample_interface_endpoint()],
        fingerprint: [0xAB; 32],
        ports: vec![7000, 7001],
    };
    assert_eq!(info.encode().unwrap(), v0_22_1::QUIC_NAMED);
    let decoded = QuicEndpointInfo::decode(v0_22_1::QUIC_NAMED).unwrap();
    assert_eq!(shown(&decoded), shown(&info));
}

#[test]
fn every_json_wire_type_round_trips_and_ignores_unknown_keys() {
    let peer = sample_peer_info();
    #[cfg(feature = "services")]
    let id = peer.instance_id();
    let stream_handle = StreamAnchorHandle::pack(WorkerId::from_u64(5), 19);
    let cancel_handle = StreamCancelHandle::pack(WorkerId::from_u64(5), 21);
    let rv_handle = RvHandleWire { hi: 7, lo: 42 };
    let hello_base = format!(
        r#"{{"peer_info":{}}}"#,
        serde_json::to_string(&peer).unwrap()
    );
    #[cfg(feature = "services")]
    let id_str = format!(r#""{id}""#);

    check_json_types!(
        HelloRequest: (Struct, HelloRequest { peer_info: peer }, hello_base.as_bytes()),
        HandlersResponse: (
            Struct,
            HandlersResponse {
                handlers: vec!["ping".to_string()],
            },
            br#"{"handlers":["ping"]}"#
        ),
        StreamCancelRequest: (
            Struct,
            StreamCancelRequest { sender_stream_id: 3 },
            br#"{"sender_stream_id":3}"#
        ),
        AnchorAttachRequest: (
            Struct,
            AnchorAttachRequest {
                handle: stream_handle,
                session_id: 1,
                stream_cancel_handle: cancel_handle,
                supported_transport_keys: vec![TransportKey::from("messenger-mux-v2")],
                lane_key: Some(4),
            },
            br#"{"handle":{"hi":5,"lo":19},"session_id":1,"stream_cancel_handle":{"hi":5,"lo":21}}"#
        ),
        AnchorAttachOk: (
            Variant,
            AnchorAttachResponse::Ok {
                streaming_transport_key: TransportKey::from("messenger-mux-v2"),
                heartbeat_interval_ms: 5_000,
                routing_session_id: 8,
                initial_credit: 32,
                slot_byte_budget: 1 << 20,
                lane: 2,
            },
            br#"{"Ok":{"streaming_transport_key":"tcp-stream"}}"#
        ),
        AnchorAttachErr: (
            Variant,
            AnchorAttachResponse::Err {
                reason: "busy".to_string(),
            },
            br#"{"Err":{"reason":"busy"}}"#
        ),
        AnchorDetachRequest: (
            Struct,
            AnchorDetachRequest { handle: stream_handle },
            br#"{"handle":{"hi":5,"lo":19}}"#
        ),
        AnchorFinalizeRequest: (
            Struct,
            AnchorFinalizeRequest { handle: stream_handle },
            br#"{"handle":{"hi":5,"lo":19}}"#
        ),
        AnchorCancelRequest: (
            Struct,
            AnchorCancelRequest { handle: stream_handle },
            br#"{"handle":{"hi":5,"lo":19}}"#
        ),
        AnchorAbortAttachRequest: (
            Struct,
            AnchorAbortAttachRequest {
                handle: stream_handle,
                stream_cancel_handle: cancel_handle,
            },
            br#"{"handle":{"hi":5,"lo":19},"stream_cancel_handle":{"hi":5,"lo":21}}"#
        ),
        AnchorReservation: (
            Struct,
            AnchorReservation::new(stream_handle, Some(&ticket_v0_22())),
            br#"{"handle":{"hi":5,"lo":19}}"#
        ),
        StreamOpenTicketJson: (
            Struct,
            StreamOpenTicket {
                streaming_transport_key: TransportKey::from("messenger-mux-v2"),
                heartbeat_interval_ms: 5_000,
                routing_session_id: 8,
                initial_credit: 32,
                slot_byte_budget: 1 << 20,
                lane: 3,
            },
            br#"{"streaming_transport_key":"messenger-mux-v2","heartbeat_interval_ms":5000,"routing_session_id":8,"initial_credit":32,"slot_byte_budget":1048576}"#
        ),
        MpscAnchorAttachRequest: (
            Struct,
            MpscAnchorAttachRequest {
                handle: StreamAnchorHandle::pack_mpsc(WorkerId::from_u64(5), 19),
                session_id: 1,
                stream_cancel_handle: cancel_handle,
                supported_transport_keys: vec![TransportKey::from("messenger-mux-v2")],
                lane_key: Some(4),
            },
            br#"{"handle":{"hi":5,"lo":19},"session_id":1,"stream_cancel_handle":{"hi":5,"lo":21}}"#
        ),
        MpscAnchorAttachOk: (
            Variant,
            MpscAnchorAttachResponse::Ok {
                streaming_transport_key: TransportKey::from("messenger-mux-v2"),
                heartbeat_interval_ms: 5_000,
                sender_id: 1,
                routing_session_id: 8,
                initial_credit: 32,
                slot_byte_budget: 1 << 20,
                lane: 3,
            },
            br#"{"Ok":{"streaming_transport_key":"tcp-stream","heartbeat_interval_ms":5000,"sender_id":1}}"#
        ),
        MpscAnchorAttachErr: (
            Variant,
            MpscAnchorAttachResponse::Err {
                reason: "full".to_string(),
            },
            br#"{"Err":{"reason":"full"}}"#
        ),
        MpscAnchorDetachRequest: (
            Struct,
            MpscAnchorDetachRequest {
                handle: stream_handle,
                sender_id: 1,
            },
            br#"{"handle":{"hi":5,"lo":19},"sender_id":1}"#
        ),
        MpscAnchorCancelRequest: (
            Struct,
            MpscAnchorCancelRequest { handle: stream_handle },
            br#"{"handle":{"hi":5,"lo":19}}"#
        ),
        RvMetadataRequest: (
            Struct,
            RvMetadataRequest { handle: rv_handle },
            br#"{"handle":{"hi":7,"lo":42}}"#
        ),
        DataMetadata: (
            Struct,
            DataMetadata {
                total_len: 4096,
                refcount: 1,
                pinned: false,
            },
            br#"{"total_len":4096,"refcount":1,"pinned":false}"#
        ),
        RdmaOffer: (
            Struct,
            RdmaOffer {
                backends: vec!["ucx".to_string()],
            },
            br#"{"backends":["ucx"]}"#
        ),
        RvAcquireRequest: (
            Struct,
            RvAcquireRequest {
                handle: rv_handle,
                rdma: Some(RdmaOffer {
                    backends: vec!["ucx".to_string()],
                }),
            },
            br#"{"handle":{"hi":7,"lo":42}}"#
        ),
        AcquireReady: (
            Variant,
            AcquireResponse::Ready {
                lease_id: 1,
                transfer_id: 2,
                total_len: 1024,
                chunk_size: 512,
                chunk_count: 2,
            },
            br#"{"Ready":{"lease_id":1,"transfer_id":2,"total_len":1024,"chunk_size":512,"chunk_count":2}}"#
        ),
        AcquireRdma: (
            Variant,
            AcquireResponse::Rdma {
                lease_id: 1,
                descriptor: vec![1, 2, 3],
                lease_timeout_ms: 30_000,
            },
            br#"{"Rdma":{"lease_id":1,"descriptor":[1,2,3]}}"#
        ),
        RvPullRequest: (
            Struct,
            RvPullRequest {
                transfer_id: 2,
                chunk_index: 0,
            },
            br#"{"transfer_id":2,"chunk_index":0}"#
        ),
        RvRefRequest: (
            Struct,
            RvRefRequest { handle: rv_handle },
            br#"{"handle":{"hi":7,"lo":42}}"#
        ),
        RvDetachRequest: (
            Struct,
            RvDetachRequest {
                handle: rv_handle,
                lease_id: 1,
            },
            br#"{"handle":{"hi":7,"lo":42},"lease_id":1}"#
        ),
        RvReleaseRequest: (
            Struct,
            RvReleaseRequest {
                handle: rv_handle,
                lease_id: 1,
            },
            br#"{"handle":{"hi":7,"lo":42},"lease_id":1}"#
        ),
        RvLeaseRenewRequest: (
            Struct,
            RvLeaseRenewRequest {
                handle: rv_handle,
                lease_id: 1,
            },
            br#"{"handle":{"hi":7,"lo":42},"lease_id":1}"#
        ),
        RvHandleWire: (Struct, rv_handle, br#"{"hi":7,"lo":42}"#),
        RvError: (
            Struct,
            RvError {
                message: "gone".to_string(),
            },
            br#"{"message":"gone"}"#
        ),
    );

    // Distributed events exist only with the `services` feature.
    #[cfg(feature = "services")]
    check_json_types!(
        EventSubscribeMessage: (
            Struct,
            EventSubscribeMessage {
                handle: 1,
                subscriber_worker: 2,
                subscriber_instance: id,
            },
            format!(r#"{{"handle":1,"subscriber_worker":2,"subscriber_instance":{id_str}}}"#).as_bytes()
        ),
        EventCompletionMessage: (
            Struct,
            EventCompletionMessage {
                handle: 1,
                poisoned: Some("fault".to_string()),
            },
            br#"{"handle":1}"#
        ),
        EventTriggerRequestMessage: (
            Struct,
            EventTriggerRequestMessage {
                handle: 1,
                requester_worker: 2,
                requester_instance: id,
                poisoned: Some("fault".to_string()),
                response_id: Some(99),
            },
            format!(r#"{{"handle":1,"requester_worker":2,"requester_instance":{id_str}}}"#).as_bytes()
        ),
    );

    // The queue RPCs exist only with the `queue-messenger` feature.
    #[cfg(feature = "queue-messenger")]
    check_json_types!(
        QueueRpcEnqueue: (
            Variant,
            QueueRpcRequest::Enqueue {
                queue: "jobs".to_string(),
                data: vec![1, 2],
                capacity: Some(16),
            },
            br#"{"Enqueue":{"queue":"jobs","data":[1,2]}}"#
        ),
        QueueRpcRecvPoll: (
            Variant,
            QueueRpcRequest::RecvPoll {
                queue: "jobs".to_string(),
                capacity: Some(16),
                poll_timeout_ms: 250,
            },
            br#"{"RecvPoll":{"queue":"jobs","poll_timeout_ms":250}}"#
        ),
        QueueRpcAck: (Closed, QueueRpcResponse::Ack, br#""Ack""#),
        QueueRpcItem: (Closed, QueueRpcResponse::Item(vec![9]), br#"{"Item":[9]}"#),
        QueueRpcEmpty: (Closed, QueueRpcResponse::Empty, br#""Empty""#),
    );
}

/// The 0.22.1 definitions of three types, copied from its source. velo 0.22.1
/// wrote them positionally with `rmp_serde::to_vec` and read them with
/// `rmp_serde::from_slice`. This release writes named maps, and both must still
/// read each other after a later release adds fields.
mod v0_22 {
    use serde::{Deserialize, Serialize};
    use velo_ext::{InstanceId, WorkerAddress};

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct OldPeerInfo {
        pub instance_id: InstanceId,
        pub worker_address: WorkerAddress,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct OldInterfaceEndpoint {
        pub name: String,
        pub ip: String,
        pub port: u16,
        pub prefix_len: u8,
        pub numa_node: Option<i32>,
    }

    #[cfg(all(target_os = "linux", feature = "ucx"))]
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct OldUcxEndpoint {
        pub v: u8,
        pub am_id_base: u16,
        pub eager_max: u32,
        pub incarnation: u64,
        #[serde(with = "serde_bytes")]
        pub worker_addr: Vec<u8>,
    }
}

#[test]
fn named_msgpack_writers_interoperate_both_ways_with_v0_22_positional_peers() {
    // 1. PeerInfo (NATS discovery)
    let peer = sample_peer_info();
    let old_peer = v0_22::OldPeerInfo {
        instance_id: peer.instance_id(),
        worker_address: peer.worker_address().clone(),
    };
    let old_peer_bytes = rmp_serde::to_vec(&old_peer).unwrap();
    assert_eq!(
        super::decode_msgpack::<PeerInfo>(&old_peer_bytes).unwrap(),
        peer
    );
    let new_peer_bytes = with_unknown_msgpack_key(&super::encode_msgpack(&peer).unwrap());
    assert_eq!(
        rmp_serde::from_slice::<v0_22::OldPeerInfo>(&new_peer_bytes).unwrap(),
        old_peer
    );

    // 2. Vec<InterfaceEndpoint>. The TCP and gRPC messenger transports write it
    // with `encode_list`. The stream transports keep the positional write.
    let ep = sample_interface_endpoint();
    let old_ep = v0_22::OldInterfaceEndpoint {
        name: ep.name.clone(),
        ip: ep.ip.clone(),
        port: ep.port,
        prefix_len: ep.prefix_len,
        numa_node: ep.numa_node,
    };
    let old_list_bytes = rmp_serde::to_vec(&vec![old_ep.clone()]).unwrap();
    assert_eq!(
        crate::transports::utils::interfaces::parse_endpoints(&old_list_bytes).unwrap(),
        vec![ep.clone()]
    );
    let new_list_bytes = InterfaceEndpoint::encode_list(std::slice::from_ref(&ep)).unwrap();
    assert_eq!(new_list_bytes[0], 0x91, "1-element array");
    let mut extended_list = vec![0x91];
    extended_list.extend_from_slice(&with_unknown_msgpack_key(&new_list_bytes[1..]));
    assert_eq!(
        rmp_serde::from_slice::<Vec<v0_22::OldInterfaceEndpoint>>(&extended_list).unwrap(),
        vec![old_ep]
    );

    // 3. UcxEndpoint (`WorkerAddress["ucx"]`)
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    {
        let ucx = UcxEndpoint {
            v: BLOB_VERSION,
            am_id_base: AM_ID_BASE,
            eager_max: 1 << 20,
            incarnation: 99,
            worker_addr: vec![10, 20, 30],
        };
        let old_ucx = v0_22::OldUcxEndpoint {
            v: ucx.v,
            am_id_base: ucx.am_id_base,
            eager_max: ucx.eager_max,
            incarnation: ucx.incarnation,
            worker_addr: ucx.worker_addr.clone(),
        };
        let old_ucx_bytes = rmp_serde::to_vec(&old_ucx).unwrap();
        assert_eq!(
            shown(&UcxEndpoint::decode(&old_ucx_bytes).unwrap()),
            shown(&ucx)
        );
        let new_ucx_bytes = with_unknown_msgpack_key(&ucx.encode().unwrap());
        assert_eq!(
            rmp_serde::from_slice::<v0_22::OldUcxEndpoint>(&new_ucx_bytes).unwrap(),
            old_ucx
        );
    }
}

#[tokio::test]
async fn transport_writers_emit_named_maps_on_the_wire() {
    use velo_ext::Transport;

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let tcp = crate::transports::tcp::TcpTransportBuilder::new()
        .from_listener(listener)
        .unwrap()
        .build()
        .unwrap();
    let raw_tcp = tcp.address().get_entry("tcp").unwrap().unwrap();
    let tcp_maps: Vec<std::collections::BTreeMap<String, serde::de::IgnoredAny>> =
        rmp_serde::from_slice(&raw_tcp).expect("TCP endpoint entry must be an array of named maps");
    assert!(!tcp_maps.is_empty());
}

/// Adding a field without `#[serde(default)]` breaks decoding a `0.22.1`
/// baseline payload, and both contract helpers reject it.
#[test]
fn the_contract_rejects_an_added_field_without_a_default() {
    #[derive(Debug, PartialEq, serde::Serialize, serde::Deserialize)]
    struct HandlersResponseWithVersion {
        handlers: Vec<String>,
        version: u32,
    }

    let from_v0_22_json = br#"{"handlers":["ping"]}"#;
    let from_v0_22_msgpack = b"\x81\xa8handlers\x91\xa4ping";
    let sample = HandlersResponseWithVersion {
        handlers: vec!["ping".to_string()],
        version: 1,
    };
    let json = std::panic::catch_unwind(|| {
        assert_json_contract("WithVersion", Json::Struct, &sample, from_v0_22_json)
    });
    let msgpack = std::panic::catch_unwind(|| {
        assert_msgpack_struct_contract("WithVersion", &sample, from_v0_22_msgpack)
    });
    assert!(
        json.is_err() && msgpack.is_err(),
        "the contract accepted a wire type that cannot decode a 0.22.1 peer's bytes \
         (json rejected: {}, msgpack rejected: {})",
        json.is_err(),
        msgpack.is_err()
    );
}

/// The JSON contract puts the unknown key in a struct's own object, so it
/// catches `deny_unknown_fields` on a struct with one field, whether that field
/// holds a list (like `HandlersResponse`) or an object (like `HelloRequest`).
#[test]
fn the_json_contract_checks_a_struct_with_one_field() {
    #[derive(serde::Serialize, serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct OneList {
        handlers: Vec<String>,
    }
    #[derive(serde::Serialize, serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct OneObject {
        handle: RvHandleWire,
    }

    let list = std::panic::catch_unwind(|| {
        assert_json_contract(
            "OneList",
            Json::Struct,
            &OneList {
                handlers: vec!["ping".to_string()],
            },
            br#"{"handlers":["ping"]}"#,
        )
    });
    let object = std::panic::catch_unwind(|| {
        assert_json_contract(
            "OneObject",
            Json::Struct,
            &OneObject {
                handle: RvHandleWire { hi: 7, lo: 42 },
            },
            br#"{"handle":{"hi":7,"lo":42}}"#,
        )
    });
    assert!(
        list.is_err() && object.is_err(),
        "the contract accepted a struct that refuses unknown keys \
         (list rejected: {}, object rejected: {})",
        list.is_err(),
        object.is_err()
    );
}
