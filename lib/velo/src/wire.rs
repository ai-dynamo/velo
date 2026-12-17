// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! The codecs for velo's wire types, and the contract tests that hold those
//! types to the bytes a velo 0.22.1 node sends.
//!
//! Each wire type stays in the module that uses it. `wire::tests` lists every
//! one. The rules, enforced by `lib/velo/clippy.toml` and `wire::tests`:
//! 1. MessagePack writes go through [`encode_msgpack`] (`to_vec_named`), never
//!    positional arrays. `rmp_serde::to_vec`, `to_vec_named`, `encode::write*`
//!    and `Serializer::new` are disallowed outside tests. In this release the
//!    `streaming` module is exempt and keeps the writes of velo 0.22.1.
//! 2. Wire structs never carry `#[serde(deny_unknown_fields)]`.
//! 3. A field added to a wire struct carries `#[serde(default)]`, and the
//!    default keeps the behavior from before the field. `StreamOpenTicket`'s
//!    core fields are the exception: a missing one means a corrupt envelope,
//!    not an older peer.
//! 4. A new enum variant goes only to a peer that advertised support for it,
//!    for example in the marker's `caps` or in a request offer, because serde
//!    enums refuse unknown variants.

use serde::Serialize;
#[cfg(test)]
use serde::de::DeserializeOwned;

#[cfg(test)]
mod tests;

/// Encode `value` as a MessagePack named map, or an array of named maps for a
/// slice.
///
/// A `#[derive(Deserialize)]` reader on velo 0.22.1 decodes both positional
/// arrays and named maps with `rmp_serde::from_slice`, and ignores map keys it
/// does not know.
#[inline]
#[allow(clippy::disallowed_methods)]
pub(crate) fn encode_msgpack<T: Serialize + ?Sized>(
    value: &T,
) -> Result<Vec<u8>, rmp_serde::encode::Error> {
    rmp_serde::to_vec_named(value)
}

/// Decode `bytes` from MessagePack.
#[inline]
#[cfg(test)]
pub(crate) fn decode_msgpack<T: DeserializeOwned>(
    bytes: &[u8],
) -> Result<T, rmp_serde::decode::Error> {
    rmp_serde::from_slice(bytes)
}

/// Encode `value` as JSON bytes.
#[inline]
#[cfg(test)]
pub(crate) fn encode_json<T: Serialize + ?Sized>(value: &T) -> Result<Vec<u8>, serde_json::Error> {
    serde_json::to_vec(value)
}

/// Decode `bytes` from JSON.
#[inline]
#[cfg(test)]
pub(crate) fn decode_json<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, serde_json::Error> {
    serde_json::from_slice(bytes)
}
