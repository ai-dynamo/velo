<!--
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0
-->

# Move to the fixed RDMA arena of 0.23.0

velo 0.23.0 maps one RDMA arena per instance at build and registers it once. The arena does not grow, and nothing unmaps it before teardown. Caller regions are removed. See [Memory registration](../concepts/rendezvous.md#memory-registration) for why.

## Calls

| 0.22 | 0.23.0 |
|---|---|
| `velo.register_external_memory(ptr, len)` or `velo.register_owned(buf)`, then `velo.register_data_in_region(&guard, range)` | `velo.data_anchor_buf(len)`, then copy the bytes of the range into it and call `seal()`. The bytes are copied into the arena once. |
| `RegionGuard`, `RegionWatch`, `Deregistered`, `RegisterOwnedError` | None. |
| `RdmaError::BudgetExceeded` from `alloc_pinned_writer` when the pool could not grow | `RdmaError::ArenaFull { requested, arena_bytes }` |
| `RdmaError::NotOwned` | None. |

`register_data_in_region` took a `Range<u64>`, and a slice takes a `Range<usize>`. Convert the range and check it against the buffer:

```rust
let start = usize::try_from(range.start)?;
let end = usize::try_from(range.end)?;
let bytes = buf
    .get(start..end)
    .ok_or_else(|| anyhow::anyhow!("the range is outside the buffer"))?;
let mut staged = velo.data_anchor_buf(bytes.len());
staged.copy_from_slice(bytes);
let anchor = staged.seal();
let handle = anchor.handle();
```

`RdmaError::NotConfigured` now also means that the arena size is zero, that the arena did not map, or that the instance has shut down.

## Configuration

| 0.22 | 0.23.0 |
|---|---|
| `RdmaPoolConfig::initial_arena_bytes`, `max_arena_bytes` | `RdmaPoolConfig::arena_bytes`, 64 MiB by default, or `VeloBuilder::rdma_arena_bytes` |
| `RdmaPoolConfig::dedicated_arena_min`, `arena_reclaim_after`, `retain_arena_bytes` | None. The arena does not grow or shrink. |
| `RdmaConfig::shutdown_timeout`, `drop_dereg_timeout` | None. Teardown deregisters the arena after it destroys the UCX worker. |

`registered_bytes_budget` stays. The arena is charged against it at build, and an arena larger than the budget is not mapped.

## Behavior

- `build` maps the arena, so a transparent send takes the RDMA path from the first one. A staging call at startup to map the first arena is no longer needed.
- A transparent send that stages its payload now copies it into the arena inside `send_message`, which is synchronous. Before, a process that staged only transparent sends had no arena, and it kept the `Bytes` with no copy. On one host with the source in cache, the copy took 10 µs at 1 MiB and 2.33 ms at 64 MiB (see [Holds against leases on one host](../operations/rdma-performance.md#holds-against-leases-on-one-host)).
- Each instance faults its whole arena in at build, with its reserve of bounce buffers: 72 MiB of resident memory by default, and locked memory on an RDMA NIC. Size it with `rdma_arena_bytes`, and give a process that runs many instances a smaller arena.
- A payload that the arena has no room for is staged on the heap, and moves through bounce buffers. See [the limitation](../appendix/limitations.md#a-payload-larger-than-the-arenas-free-room-moves-through-bounce-buffers).
- Shutdown no longer copies pinned slots to the heap. A `PinnedBuf` held across shutdown stays readable until it drops.
- `velo_rdma_registrations_total` has no `external` kind. `velo_rdma_arena_bytes{tier}` and `velo_rdma_arena_huge_page_bytes` are new.
