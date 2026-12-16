// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! The MessagePack writer for velo's wire types.
//!
//! Each wire type stays in the module that uses it. The rules (the first is
//! enforced by `lib/velo/clippy.toml`):
//! 1. MessagePack writes go through [`encode_msgpack`] (`to_vec_named`), never
//!    positional arrays. `rmp_serde::to_vec`, `to_vec_named`, `encode::write*`
//!    and `Serializer::new` are disallowed outside tests.
//! 2. Wire structs never carry `#[serde(deny_unknown_fields)]`.
//! 3. A field added to a wire struct carries `#[serde(default)]`, and the
//!    default keeps the behavior from before the field. `StreamOpenTicket`'s
//!    core fields are the exception: a missing one means a corrupt envelope,
//!    not an older peer.
//! 4. A new enum variant goes only to a peer that advertised support for it,
//!    for example in the marker's `caps` or in a request offer, because serde
//!    enums refuse unknown variants.

use serde::Serialize;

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

