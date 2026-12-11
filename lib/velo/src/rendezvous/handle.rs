// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! [`DataHandle`]: the owner's instance, the anchor's id, and its length.
//!
//! # Why the full instance id and a UUID
//!
//! A handle once held the owner's `WorkerId` and a local slot id from a
//! counter that starts at 1 in every process. The owner's handlers dropped
//! the worker half, so a request that a stale route delivered to a process
//! that replaced the owner at the same address found that process's slot
//! with the same id, and served its bytes. Now the owner refuses a handle
//! that names another instance before any lookup, and the id is a UUID v7
//! that no other process mints.
//!
//! # Two wire forms
//!
//! Serde writes a struct that leads with a version tag. The `_rv` header uses
//! the text form of [`Display`](std::fmt::Display), which starts with a
//! letter. A velo 0.22 peer decodes neither, and this version refuses both of
//! its forms. Peers upgrade together.

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};
use uuid::{NoContext, Timestamp, Uuid};
use velo_ext::InstanceId;

/// The id of one anchor on its owner. Never reused, in this process or in
/// any other.
pub(crate) type AnchorId = Uuid;

/// A new anchor id: a UUID v7.
///
/// `Uuid::now_v7` locks a process-wide mutex to order the ids it makes.
/// Anchor ids need uniqueness, not order, so this takes no lock.
pub(crate) fn new_anchor_id() -> AnchorId {
    Uuid::new_v7(Timestamp::now(NoContext))
}

/// The version tag of the serde form and the text form.
const WIRE_VERSION: u8 = 1;

/// The prefix of the text form. It starts with a letter, so the velo 0.22
/// decoder (`parse::<u128>()`) refuses it.
const TEXT_PREFIX: &str = "v1.";

/// A handle to data staged on one instance: the owner, the anchor's id, and
/// its length in bytes.
///
/// `Copy`, and safe to pass by any means: a message field, an event, or the
/// text of [`Display`](fmt::Display) and [`FromStr`]. The owner refuses a
/// handle that names another instance, an id it does not hold, or a length
/// that is not the anchor's.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct DataHandle {
    owner: InstanceId,
    id: AnchorId,
    len: u64,
}

impl DataHandle {
    pub(crate) fn new(owner: InstanceId, id: AnchorId, len: u64) -> Self {
        Self { owner, id, len }
    }

    /// The instance that staged the data.
    pub fn owner(&self) -> InstanceId {
        self.owner
    }

    /// The anchor's id on its owner.
    pub fn id(&self) -> Uuid {
        self.id
    }

    /// The staged length in bytes.
    pub fn len(&self) -> u64 {
        self.len
    }

    /// Whether the staged data is empty.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
}

/// The serde form. The version tag goes first: a positional decoder of the
/// velo 0.22 form (`{hi: u64, lo: u64}`) then reads the tag as `hi` and fails
/// on the instance id, rather than reading two words of it as a handle.
#[derive(Serialize, Deserialize)]
struct DataHandleWire {
    v: u8,
    owner: InstanceId,
    id: Uuid,
    len: u64,
}

impl Serialize for DataHandle {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        DataHandleWire {
            v: WIRE_VERSION,
            owner: self.owner,
            id: self.id,
            len: self.len,
        }
        .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for DataHandle {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let wire = DataHandleWire::deserialize(deserializer)?;
        if wire.v != WIRE_VERSION {
            return Err(serde::de::Error::custom(format_args!(
                "DataHandle version {} is not supported; this velo reads version {WIRE_VERSION}",
                wire.v
            )));
        }
        Ok(Self::new(wire.owner, wire.id, wire.len))
    }
}

/// The text form: `v1.<owner>.<id>.<len>`, with each UUID as 32 hex digits
/// and the length in decimal. It has no `@`, which the `_rv` header uses to
/// add a route.
impl fmt::Display for DataHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{TEXT_PREFIX}{}.{}.{}",
            self.owner.as_uuid().simple(),
            self.id.simple(),
            self.len
        )
    }
}

/// Why text did not parse as a [`DataHandle`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum ParseHandleError {
    /// A handle from velo 0.22 or older, which was a bare number. Upgrade
    /// both peers together.
    #[error(
        "rendezvous handle `{0}` is from velo 0.22 or older; upgrade the peers that exchange it together"
    )]
    Legacy(String),
    /// Text that is not a handle of any version this velo knows.
    #[error("invalid rendezvous handle `{0}`")]
    Malformed(String),
}

impl FromStr for DataHandle {
    type Err = ParseHandleError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        parse_text(text, TEXT_PREFIX, false).map(|(handle, _)| handle)
    }
}

/// The text form of a handed-off reference: the handle's fields, then the
/// reference's id, after a prefix of its own.
const OWNED_TEXT_PREFIX: &str = "o1.";

/// The text form of a handed-off reference to `handle`.
pub(crate) fn owned_text(handle: &DataHandle, ref_id: Uuid) -> String {
    format!(
        "{OWNED_TEXT_PREFIX}{}.{}.{}.{}",
        handle.owner.as_uuid().simple(),
        handle.id.simple(),
        handle.len,
        ref_id.simple()
    )
}

/// Read the text form of a handed-off reference.
pub(crate) fn parse_owned_text(text: &str) -> Result<(DataHandle, Uuid), ParseHandleError> {
    let (handle, ref_id) = parse_text(text, OWNED_TEXT_PREFIX, true)?;
    let ref_id = ref_id.ok_or_else(|| ParseHandleError::Malformed(text.to_string()))?;
    Ok((handle, ref_id))
}

/// Parse `<prefix><owner>.<id>.<len>`, with `.<ref>` after it when
/// `with_ref`. An all-digit text is a velo 0.22 handle.
fn parse_text(
    text: &str,
    prefix: &str,
    with_ref: bool,
) -> Result<(DataHandle, Option<Uuid>), ParseHandleError> {
    if !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit()) {
        return Err(ParseHandleError::Legacy(text.to_string()));
    }
    let malformed = || ParseHandleError::Malformed(text.to_string());
    let mut parts = text.strip_prefix(prefix).ok_or_else(malformed)?.split('.');
    let (Some(owner), Some(id), Some(len)) = (parts.next(), parts.next(), parts.next()) else {
        return Err(malformed());
    };
    let reference = if with_ref {
        Some(parts.next().ok_or_else(malformed)?)
    } else {
        None
    };
    if parts.next().is_some() {
        return Err(malformed());
    }
    // `Uuid::try_parse` takes four forms; the text form has one.
    let uuid = |hex: &str| {
        (hex.len() == 32)
            .then(|| Uuid::try_parse(hex).ok())
            .flatten()
            .ok_or_else(malformed)
    };
    let len = (!len.starts_with('+'))
        .then(|| len.parse::<u64>().ok())
        .flatten()
        .ok_or_else(malformed)?;
    let handle = DataHandle::new(InstanceId::from(uuid(owner)?), uuid(id)?, len);
    Ok((handle, reference.map(uuid).transpose()?))
}

/// Why an owner refused a handle.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub(crate) enum HandleRefusal {
    /// The handle names another instance. A stale route can deliver a request
    /// to a process that replaced the owner at the same address.
    #[error("rendezvous handle {handle} belongs to instance {owner}, not to this instance {this}", owner = .handle.owner())]
    NotMine {
        handle: DataHandle,
        this: InstanceId,
    },
    /// No anchor here has this id and this length.
    #[error("rendezvous handle not found: {handle}")]
    NotFound { handle: DataHandle },
    /// The owner is shutting down and admits no new attach. The anchor and
    /// its references live on until the owner ends.
    #[error("the owner of rendezvous handle {handle} is shutting down")]
    ShuttingDown { handle: DataHandle },
}

#[cfg(test)]
mod tests {
    use super::*;

    fn handle() -> DataHandle {
        DataHandle::new(InstanceId::new_v4(), new_anchor_id(), 300 * 1024)
    }

    /// velo 0.22's serde form of a handle, as it was. Frozen here: it is the
    /// other side of a deploy, not a configuration of this build.
    mod v0_22 {
        use serde::Deserialize;

        #[derive(Debug, Deserialize)]
        #[allow(dead_code)]
        pub struct DataHandleWire {
            pub hi: u64,
            pub lo: u64,
        }

        /// The 0.22 `_rv` decoder.
        pub fn parse(text: &str) -> Result<u128, std::num::ParseIntError> {
            text.parse::<u128>()
        }
    }

    #[test]
    fn serde_round_trips_in_every_format_a_message_uses() {
        let h = handle();
        let json = serde_json::to_vec(&h).unwrap();
        assert_eq!(serde_json::from_slice::<DataHandle>(&json).unwrap(), h);
        let named = rmp_serde::to_vec_named(&h).unwrap();
        assert_eq!(rmp_serde::from_slice::<DataHandle>(&named).unwrap(), h);
        let positional = rmp_serde::to_vec(&h).unwrap();
        assert_eq!(rmp_serde::from_slice::<DataHandle>(&positional).unwrap(), h);
    }

    /// The new serde form must not decode as a velo 0.22 handle in any
    /// format a user message uses. A positional format that read the first
    /// two words of the instance id as `{hi, lo}` would give a 0.22 peer a
    /// handle to some other slot: the silent class this form exists to end.
    /// Run for real, not reasoned about.
    #[test]
    fn a_v0_22_decoder_refuses_the_new_serde_form() {
        let h = handle();
        let json = serde_json::to_vec(&h).unwrap();
        assert!(serde_json::from_slice::<v0_22::DataHandleWire>(&json).is_err());
        let named = rmp_serde::to_vec_named(&h).unwrap();
        assert!(rmp_serde::from_slice::<v0_22::DataHandleWire>(&named).is_err());
        let positional = rmp_serde::to_vec(&h).unwrap();
        let old = rmp_serde::from_slice::<v0_22::DataHandleWire>(&positional);
        assert!(old.is_err(), "decoded as {old:?}");
    }

    /// And the reverse: this version refuses a 0.22 handle in each format.
    #[test]
    fn the_new_decoder_refuses_the_v0_22_serde_form() {
        #[derive(Serialize)]
        struct Old {
            hi: u64,
            lo: u64,
        }
        let old = Old { hi: 7, lo: 42 };
        let json = serde_json::to_vec(&old).unwrap();
        assert!(serde_json::from_slice::<DataHandle>(&json).is_err());
        let named = rmp_serde::to_vec_named(&old).unwrap();
        assert!(rmp_serde::from_slice::<DataHandle>(&named).is_err());
        let positional = rmp_serde::to_vec(&old).unwrap();
        assert!(rmp_serde::from_slice::<DataHandle>(&positional).is_err());
    }

    #[test]
    fn a_future_version_tag_is_refused() {
        let h = handle();
        let mut value = serde_json::to_value(h).unwrap();
        value["v"] = serde_json::json!(2);
        let err = serde_json::from_value::<DataHandle>(value).unwrap_err();
        assert!(err.to_string().contains("version 2"), "{err}");
    }

    #[test]
    fn the_text_form_round_trips_and_has_no_route_separator() {
        let h = handle();
        let text = h.to_string();
        assert!(text.starts_with("v1."), "{text}");
        assert!(!text.contains('@'), "{text}");
        assert_eq!(text.parse::<DataHandle>().unwrap(), h);
        let empty = DataHandle::new(h.owner(), h.id(), 0);
        assert_eq!(empty.to_string().parse::<DataHandle>().unwrap(), empty);
        let max = DataHandle::new(h.owner(), h.id(), u64::MAX);
        assert_eq!(max.to_string().parse::<DataHandle>().unwrap(), max);
    }

    /// The `_rv` header carries the text form. A 0.22 receiver parses it
    /// with `parse::<u128>()`, and must fail rather than read a number out
    /// of it. This version reports a 0.22 handle as a version mismatch.
    #[test]
    fn each_version_refuses_the_others_text_form() {
        let text = handle().to_string();
        assert!(v0_22::parse(&text).is_err());

        let old = (7u128 << 64 | 42).to_string();
        assert!(v0_22::parse(&old).is_ok());
        assert_eq!(
            old.parse::<DataHandle>(),
            Err(ParseHandleError::Legacy(old.clone()))
        );
    }

    #[test]
    fn malformed_text_is_refused() {
        let h = handle();
        let owner = h.owner().as_uuid().simple().to_string();
        let id = h.id().simple().to_string();
        for text in [
            String::new(),
            "v1.".to_string(),
            format!("v2.{owner}.{id}.5"),
            format!("v1.{owner}.{id}"),
            format!("v1.{owner}.{id}.5.6"),
            format!("v1.{owner}.{id}.-5"),
            format!("v1.{owner}.{id}.+5"),
            format!("v1.{owner}.{id}.18446744073709551616"),
            format!("v1.{}.{id}.5", h.owner().as_uuid().hyphenated()),
            format!("v1.{owner}.{}.5", &id[1..]),
            format!("v1.{owner}.{id}.5@tcp"),
        ] {
            assert!(
                matches!(
                    text.parse::<DataHandle>(),
                    Err(ParseHandleError::Malformed(_))
                ),
                "{text:?} parsed"
            );
        }
    }

    #[test]
    fn anchor_ids_are_v7_and_distinct() {
        let a = new_anchor_id();
        let b = new_anchor_id();
        assert_eq!(a.get_version_num(), 7);
        assert_ne!(a, b);
    }
}
