// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Reading an attach's bytes by chunks, in order.

use std::sync::Arc;

use bytes::Bytes;

use super::{Buffer, Transfer};
use crate::UnaryBuilder;
use crate::rendezvous::handle::DataHandle;
use crate::rendezvous::handlers::holds::CHUNK;
use crate::rendezvous::protocol::{AttachGrant, RvChunkRequest};
use crate::rendezvous::store::holds::HoldId;

/// How an attach's bytes split into chunks, as its grant states them.
pub(super) struct ChunkPlan {
    handle: DataHandle,
    attach_id: HoldId,
    pub(super) len: u64,
    chunk_size: u32,
    count: u32,
}

impl ChunkPlan {
    /// Check what the owner stated. The owner refuses a handle with the
    /// wrong length, so only a broken owner states another, and a reader
    /// that trusted it would size its buffer from it.
    pub(super) fn new(handle: DataHandle, grant: &AttachGrant) -> anyhow::Result<Self> {
        if grant.len != handle.len() {
            anyhow::bail!(
                "the owner stated {} bytes for {handle}, which is {} bytes long",
                grant.len,
                handle.len()
            );
        }
        let count = match (grant.chunk_size, grant.len) {
            (_, 0) => 0,
            (0, len) => anyhow::bail!("the owner stated chunks of 0 bytes for {len} bytes"),
            (size, len) => u32::try_from(len.div_ceil(u64::from(size))).map_err(|_| {
                anyhow::anyhow!("{len} bytes in chunks of {size} bytes is too many chunks")
            })?,
        };
        Ok(Self {
            handle,
            attach_id: grant.attach_id,
            len: grant.len,
            chunk_size: grant.chunk_size,
            count,
        })
    }

    /// Where chunk `index` starts, and its length: `chunk_size`, or what is
    /// left for the last one.
    fn range(&self, index: u32) -> (u64, u64) {
        let size = u64::from(self.chunk_size);
        let offset = u64::from(index) * size;
        (offset, size.min(self.len - offset))
    }
}

/// Why the pulls stopped short.
pub(super) enum Stop {
    /// The caller left.
    Left,
    /// A pull failed, or the owner sent a chunk of the wrong length.
    Failed(anyhow::Error),
}

impl Transfer {
    /// Pull every chunk of `plan` into `buffer`, in order. Each pull moves
    /// the attach's deadline at the owner.
    pub(super) async fn pull_chunks(
        &self,
        plan: &ChunkPlan,
        buffer: &mut Buffer,
    ) -> Result<(), Stop> {
        for index in 0..plan.count {
            if self.decision.left() {
                return Err(Stop::Left);
            }
            if self.renewal.as_ref().is_some_and(|renewal| renewal.ended()) {
                return Err(Stop::Failed(anyhow::anyhow!(
                    "a renewal answered that the attach on {} ended",
                    plan.handle
                )));
            }
            let chunk = self.pull(plan, index).await.map_err(Stop::Failed)?;
            let (offset, len) = plan.range(index);
            // A short chunk would leave a gap of zeros, and a long one would
            // run past the payload.
            if chunk.len() as u64 != len {
                return Err(Stop::Failed(anyhow::anyhow!(
                    "the owner sent {} bytes for chunk {index} of {}, which is {len} bytes long",
                    chunk.len(),
                    plan.handle
                )));
            }
            buffer.write_at(offset, &chunk).map_err(Stop::Failed)?;
        }
        Ok(())
    }

    async fn pull(&self, plan: &ChunkPlan, index: u32) -> anyhow::Result<Bytes> {
        let request = RvChunkRequest {
            handle: plan.handle,
            attach_id: plan.attach_id,
            chunk_index: index,
        };
        let mut call = UnaryBuilder::new_unchecked(Arc::clone(&self.client), CHUNK)
            .raw_payload(Bytes::from(serde_json::to_vec(&request)?))
            .worker(plan.handle.owner().worker_id())
            .route(self.spec.route.route)
            .timeout(self.call_timeout());
        if let Some(headers) = &self.headers {
            call = call.headers(headers.clone());
        }
        call.send().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rendezvous::handle::new_anchor_id;
    use crate::rendezvous::protocol::Place;
    use crate::rendezvous::store::holds::new_hold_id;

    fn grant(len: u64, chunk_size: u32) -> AttachGrant {
        AttachGrant {
            attach_id: new_hold_id(),
            deadline_ms: 10_000,
            receipt_window_ms: 30_000,
            len,
            chunk_size,
            place: Place::Chunked,
        }
    }

    fn handle(len: u64) -> DataHandle {
        DataHandle::new(velo_ext::InstanceId::new_v4(), new_anchor_id(), len)
    }

    /// The last chunk is what is left, and the others are `chunk_size`.
    #[test]
    fn the_last_chunk_is_what_is_left() {
        let plan = ChunkPlan::new(handle(2500), &grant(2500, 1000)).unwrap();
        assert_eq!(plan.count, 3);
        assert_eq!(plan.range(0), (0, 1000));
        assert_eq!(plan.range(2), (2000, 500));
    }

    /// A length other than the handle's, or chunks of 0 bytes for a payload
    /// that is not empty, come from a broken owner and are refused.
    #[test]
    fn a_plan_no_conforming_owner_states_is_refused() {
        assert!(ChunkPlan::new(handle(2500), &grant(2501, 1000)).is_err());
        assert!(ChunkPlan::new(handle(2500), &grant(2500, 0)).is_err());
        let empty = ChunkPlan::new(handle(0), &grant(0, 0)).unwrap();
        assert_eq!(empty.count, 0);
    }

    /// A chunk count past `u32` is refused, not cut short.
    #[test]
    fn a_plan_of_more_chunks_than_an_index_holds_is_refused() {
        let len = (u64::from(u32::MAX) + 1) * 2;
        assert!(ChunkPlan::new(handle(len), &grant(len, 1)).is_err());
    }
}
