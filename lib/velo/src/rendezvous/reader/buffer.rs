// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! The destination of a read while its transfer owns it.

#[cfg(all(target_os = "linux", feature = "ucx"))]
use bytes::Bytes;
use bytes::BytesMut;

use super::{ReadError, ReadFailure, ReadOutput};
#[cfg(all(target_os = "linux", feature = "ucx"))]
use crate::rendezvous::rdma::PinnedBuf;
#[cfg(all(target_os = "linux", feature = "ucx"))]
use crate::rendezvous::write::PinnedWriter;

/// The longest copy out of the arena that a runtime thread makes itself. A
/// longer one leaves it: velo's own runtime can have one thread, and its
/// heartbeats wait while that thread copies.
#[cfg(all(target_os = "linux", feature = "ucx"))]
const COPY_INLINE: usize = 1024 * 1024;

/// The destination while the transfer owns it.
pub(super) enum Buffer {
    /// Sized once the owner has confirmed the length.
    Heap(BytesMut),
    /// A heap read that GETs into this instance's arena, and copies out
    /// once the owner confirms it.
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    Landing(PinnedBuf),
    /// Cut before the attach, at least the handle's length.
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    Pinned { buf: PinnedBuf, writer: bool },
}

impl Buffer {
    /// Make room for `len` bytes.
    pub(super) fn size_for(&mut self, len: u64) -> anyhow::Result<()> {
        match self {
            Self::Heap(buf) => {
                let len = usize::try_from(len)?;
                *buf = BytesMut::zeroed(len);
            }
            #[cfg(all(target_os = "linux", feature = "ucx"))]
            Self::Landing(_) | Self::Pinned { .. } => {}
        }
        Ok(())
    }

    /// Copy `data` in at `offset`.
    pub(super) fn write_at(&mut self, offset: u64, data: &[u8]) -> anyhow::Result<()> {
        let bytes: &mut [u8] = match self {
            Self::Heap(buf) => buf,
            #[cfg(all(target_os = "linux", feature = "ucx"))]
            Self::Landing(buf) | Self::Pinned { buf, .. } => buf,
        };
        let start = usize::try_from(offset)?;
        let available = bytes.len();
        let range = start
            .checked_add(data.len())
            .and_then(|end| bytes.get_mut(start..end))
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "{} bytes at {offset} do not fit a buffer of {available}",
                    data.len()
                )
            })?;
        range.copy_from_slice(data);
        Ok(())
    }

    /// What the caller gets.
    ///
    /// # Errors
    ///
    /// The runtime stopped before it made the copy.
    pub(super) async fn into_output(self) -> Result<ReadOutput, tokio::task::JoinError> {
        Ok(match self {
            Self::Heap(buf) => ReadOutput::Heap(buf.freeze()),
            // One copy out, so the arena space goes back at once.
            #[cfg(all(target_os = "linux", feature = "ucx"))]
            Self::Landing(buf) if buf.len() > COPY_INLINE => {
                let copy = tokio::task::spawn_blocking(move || Bytes::copy_from_slice(&buf));
                ReadOutput::Heap(copy.await?)
            }
            #[cfg(all(target_os = "linux", feature = "ucx"))]
            Self::Landing(buf) => ReadOutput::Heap(Bytes::copy_from_slice(&buf)),
            #[cfg(all(target_os = "linux", feature = "ucx"))]
            Self::Pinned { buf, writer: false } => ReadOutput::Arena(buf),
            #[cfg(all(target_os = "linux", feature = "ucx"))]
            Self::Pinned { buf, writer: true } => ReadOutput::Writer(PinnedWriter::new(buf)),
        })
    }

    /// A failure that gives a writer back. Call it only once no transfer can
    /// write the buffer.
    pub(super) fn fail(self, error: ReadError) -> ReadFailure {
        #[cfg(all(target_os = "linux", feature = "ucx"))]
        if let Self::Pinned { buf, writer: true } = self {
            return ReadFailure {
                error,
                writer: Some(PinnedWriter::new(buf)),
            };
        }
        error.into()
    }

    /// A failure after the read wrote the buffer. A writer comes back with
    /// its first `len` bytes set to zero: they can hold bytes the owner did
    /// not confirm, or part of the payload.
    pub(super) async fn fail_written(self, error: ReadError, len: u64) -> ReadFailure {
        #[cfg(all(target_os = "linux", feature = "ucx"))]
        if let Self::Pinned {
            mut buf,
            writer: true,
        } = self
        {
            let end = usize::try_from(len).map_or(buf.len(), |len| len.min(buf.len()));
            // A pass over the whole range, so a large writer does not hold a
            // runtime thread.
            return match tokio::task::spawn_blocking(move || {
                buf[..end].fill(0);
                buf
            })
            .await
            {
                Ok(buf) => ReadFailure {
                    error,
                    writer: Some(PinnedWriter::new(buf)),
                },
                // The task dropped the buffer, which frees it.
                Err(_) => error.into(),
            };
        }
        #[cfg(not(all(target_os = "linux", feature = "ucx")))]
        let _ = len;
        self.fail(error)
    }

    /// The arena range a GET writes, and how to make the buffer again
    /// from it. A heap buffer has no range, and comes back as it was.
    #[cfg(all(target_os = "linux", feature = "ucx"))]
    pub(super) fn into_pinned(self) -> Result<(PinnedBuf, Rebuild), BytesMut> {
        match self {
            Self::Heap(heap) => Err(heap),
            Self::Landing(buf) => Ok((buf, Self::Landing)),
            Self::Pinned { buf, writer: true } => {
                Ok((buf, |buf| Self::Pinned { buf, writer: true }))
            }
            Self::Pinned { buf, writer: false } => {
                Ok((buf, |buf| Self::Pinned { buf, writer: false }))
            }
        }
    }
}

/// Makes a buffer again from the arena range [`Buffer::into_pinned`] took.
#[cfg(all(target_os = "linux", feature = "ucx"))]
pub(super) type Rebuild = fn(PinnedBuf) -> Buffer;

#[cfg(all(test, target_os = "linux", feature = "ucx"))]
mod tests {
    use std::sync::mpsc;
    use std::time::Duration;

    use velo_ext::InstanceId;

    use super::*;
    use crate::rendezvous::handle::{DataHandle, new_anchor_id};
    use crate::rendezvous::rdma::tests::mock_registry;
    use crate::rendezvous::reader::output;

    /// A long copy out of the arena does not run on the runtime's thread. The
    /// one blocking thread is held, so such a copy cannot start, and a copy
    /// that ends has run on the runtime's thread.
    #[test]
    fn a_long_copy_leaves_the_runtime_thread() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        runtime.block_on(async {
            let (_backend, registry) = mock_registry(16 * COPY_INLINE as u64).await;
            let landed = |len| {
                let mut buf = registry.alloc_pinned(len).expect("room in the arena");
                buf.fill(7);
                Buffer::Landing(buf)
            };
            let (open, gate) = mpsc::channel::<()>();
            let held = tokio::task::spawn_blocking(move || gate.recv());

            let short = landed(COPY_INLINE).into_output().await.unwrap();
            assert!(matches!(short, ReadOutput::Heap(bytes) if bytes.len() == COPY_INLINE));

            let mut long = std::pin::pin!(landed(COPY_INLINE + 1).into_output());
            let early = tokio::time::timeout(Duration::from_millis(50), &mut long).await;
            assert!(early.is_err(), "the runtime's thread made the copy");

            open.send(()).unwrap();
            held.await.unwrap().unwrap();
            let long = long.await.unwrap();
            assert!(
                matches!(&long, ReadOutput::Heap(bytes) if bytes[..] == vec![7; COPY_INLINE + 1])
            );
        });
    }

    /// A runtime that stopped makes no copy. The owner confirmed the read
    /// before it, so a take's reference can be gone.
    #[test]
    fn a_copy_that_never_ran_is_indeterminate() {
        let test = tokio::runtime::Runtime::new().unwrap();
        let (_backend, registry) = test.block_on(mock_registry(16 * COPY_INLINE as u64));
        let buf = registry.alloc_pinned(COPY_INLINE + 1).expect("room");
        let stopped = tokio::runtime::Runtime::new().unwrap();
        let handle = stopped.handle().clone();
        stopped.shutdown_background();

        let _entered = handle.enter();
        let read = DataHandle::new(InstanceId::new_v4(), new_anchor_id(), buf.len() as u64);
        let answer = futures::executor::block_on(output(read, Buffer::Landing(buf)));
        let failure = answer.expect_err("no copy");
        assert!(
            matches!(failure.error, ReadError::Indeterminate(of) if of == read),
            "{:?}",
            failure.error
        );
    }
}
