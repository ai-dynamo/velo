<!--
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0
-->

# Move to the rendezvous holds of 0.23.0

velo 0.23.0 replaces leases and counted references with holds. The owner holds its payload through a `DataAnchor`. A reader holds it while a read runs, or through an `OwnedHandle` that ends at a deadline. See [Holds](../concepts/rendezvous.md#holds) for why.

## Calls

| 0.22 | 0.23.0 |
|---|---|
| `let handle = velo.register_data(bytes)` | `let anchor = velo.data_anchor(bytes)`, then `anchor.handle()`. Keep the anchor while readers need the bytes. |
| `velo.unregister_data(handle)` | Drop the `DataAnchor`. |
| `velo.register_data_with(bytes, RegisterOptions { ttl })` | `velo.data_anchor(bytes).hand_off(ttl)`. The `OwnedHandle` holds the payload until `ttl` passes or a reader takes it. |
| `velo.register_data_pinned(&bytes).await` | `velo.data_anchor(bytes)`. It copies the bytes into the RDMA arena when the arena has room. |
| None | `velo.data_anchor_buf(len)`, then write into it and call `seal()`. The bytes go into the arena with no copy. |
| `velo.metadata(handle).await?.total_len` | `handle.len()`. It sends nothing to the owner. |
| `velo.get(handle).await?`, then `velo.detach(handle, lease).await?` | `velo.get(handle).bytes().await?`. Nothing is left to end when it returns. |
| `velo.get(handle).await?`, then `velo.release(handle, lease).await?` | `velo.take(owned).bytes().await?`. It gives up the reference `owned`. After a read that may have used RDMA, the owner drops it before the read returns. A read by chunks returns first, and the owner drops it after. |
| `velo.ref_handle(handle).await?` | `velo.ref_handle(handle, ttl).await?`, which returns an `OwnedHandle`. |
| None | `velo.renew(&owned, ttl).await?` moves the deadline of a reference. `velo.release(owned).await?` gives it up without a read. |
| `velo.get_pinned(handle).await?` | `velo.get(handle).pinned().await?`, or `velo.take(owned).pinned().await?`. |
| `velo.get_into(handle, &mut dest).await?` | `velo.get(handle).write_into(writer).await?`, with a writer from `velo.alloc_pinned_writer(len)`. It returns the writer. |
| `RendezvousWrite`, `RdmaDestination`, `DataMetadata`, `RegisterOptions` | None. |

A read takes options before it runs: `.timeout(bound)`, `.max_len(max)`, and `.transport(key)`.

A read that fails returns a `ReadError`. A failed `take` returns a `TakeError`, and its `owned` field gives the reference back when the owner still holds it.

## Hand a payload to one reader

In 0.22, the owner registered the data and sent the handle, and the reader's `release` dropped the only reference. In 0.23.0, the owner hands off a reference and drops its anchor:

```rust,ignore
// Owner
let owned = velo.data_anchor(bytes).hand_off(Duration::from_secs(60));
send(owned.into_wire());

// Reader
let owned = OwnedHandle::from_wire(&text)?;
let bytes = velo.take(owned).bytes().await?;
```

A payload that no reader takes is freed at the deadline. For several readers, hand off one reference to each.

## Configuration

| 0.22 | 0.23.0 |
|---|---|
| `RdmaRendezvousConfig::lease_timeout` | `VeloBuilder::rendezvous_attach_timeout`, 30 s by default. A value under 1 s is raised to 1 s. |
| None | `VeloBuilder::rendezvous_receipt_window`, 30 s by default. |
| None | `VeloBuilder::rendezvous_handoff_timeout`, 60 s by default. |

`RdmaRendezvousConfig` keeps `enabled` and `rdma_min_bytes`. Remove `lease_timeout` from a struct literal that names it.

A reader renews its attach while its read runs. An attach that nothing renews for `rendezvous_attach_timeout` ends, and the read under it fails.

The receipt window is how long the owner keeps its answer to the done of a read that may have used RDMA. A reader that lost the answer asks again within it.

The hand-off timeout is the deadline of the reference that a large message hands to its receiver, when the send has no timeout.

## Behavior

- A reader holds the payload only while its read runs or while it holds an `OwnedHandle`. A reader that stops cannot hold the owner's memory past a deadline, and cannot free the owner's data.
- A `take` that is dropped before it ends gives nothing back. The reference stays at the owner until its deadline.
- An RDMA read returns its bytes only after the owner confirms that its attach was alive, one more round trip than in 0.22.
- `Velo::shutdown` waits for the reads of this node's anchors, and for its large messages that no receiver has read yet. Under `WaitForever`, a reader that left holds it up to 30 s, and an unread large message up to 60 s. Under `Timeout(d)`, reads can use all of `d`. See [the limitation](../appendix/limitations.md#shutdown-waits-for-a-read-that-no-longer-runs).
- `velo_rendezvous_rdma_leases_reaped_total` is removed. `velo_rendezvous_attaches_expired_total` counts the attaches that the owner's sweep ends at their deadline, and each sweep that ends one logs one warning.
- `velo_rendezvous_operations_total` has no `detach` or `metadata` operation. A `take` counts as `get`, and `release` counts only `velo.release`.
- 0.22 and 0.23 peers cannot read each other's payloads. See [Peers](migrate-rendezvous-handle.md#peers).
