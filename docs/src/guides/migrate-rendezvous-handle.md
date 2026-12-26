<!--
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0
-->

# Move to the rendezvous handle of 0.23.0

velo 0.23.0 changes `DataHandle`. A handle names its owner's `InstanceId`, a UUID anchor id, and the length of the payload, and it has new wire forms. See [The handle](../concepts/rendezvous.md#the-handle) for why.

## Calls

| 0.22 | 0.23.0 |
|---|---|
| `DataHandle::pack(worker, id)` | None. Only the owner makes a handle: `let anchor = velo.data_anchor(bytes);`, then `anchor.handle()`. Keep `anchor` while readers need the bytes. With no reference handed off, its drop frees them. |
| `handle.worker_id()`, `handle.unpack().0` | `handle.owner()`, an `InstanceId`. `handle.owner().worker_id()` gives the `WorkerId`. |
| `handle.unpack().1` | `handle.id()`, a `Uuid`. |
| `handle.as_u128()`, `DataHandle::from_u128(raw)` | `handle.to_string()` and `text.parse::<DataHandle>()`, or serde. |
| None | `handle.len()`, the length of the staged payload. |

`parse` returns a `ParseHandleError`. Its `Legacy` variant means that the text is a 0.22 handle.

With the `test-helpers` feature, `Velo::staged_payload_len` takes the `DataHandle` instead of the anchor's id. `RvAcquireRequest` is gone, and `RvAttachRequest::handle()` returns a `DataHandle`.

## Peers

A 0.22 peer and a 0.23 peer refuse each other's handles, in serde and in text. Two peers that send each other a payload over the staging threshold exchange a handle in the `_rv` header, even if neither names a `DataHandle`. Upgrade 0.22 and 0.23 peers together. See [Version skew](../concepts/rendezvous.md#version-skew).
