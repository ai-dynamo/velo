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

    pub(super) fn into_output(self) -> ReadOutput {
        match self {
            Self::Heap(buf) => ReadOutput::Heap(buf.freeze()),
            // One copy out, so the arena space goes back at once.
            #[cfg(all(target_os = "linux", feature = "ucx"))]
            Self::Landing(buf) => ReadOutput::Heap(Bytes::copy_from_slice(&buf)),
            #[cfg(all(target_os = "linux", feature = "ucx"))]
            Self::Pinned { buf, writer: false } => ReadOutput::Arena(buf),
            #[cfg(all(target_os = "linux", feature = "ucx"))]
            Self::Pinned { buf, writer: true } => ReadOutput::Writer(PinnedWriter::new(buf)),
        }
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
