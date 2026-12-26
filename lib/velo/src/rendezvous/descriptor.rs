// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! The name of the RDMA provider that registered an arena.
//!
//! A reader's offer names the providers it can GET with, and an owner gives
//! an arena place only to a reader that names the provider of its arena. A
//! later NIXL or libfabric provider is a new value here, not a new protocol.

/// Which RDMA provider registered an arena.
///
/// A reader that does not know a provider leaves it out of its offer, and
/// the owner answers chunked, so no peer reads key material meant for
/// another provider.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DescriptorBackend {
    /// UCX, via `ucp_rkey_pack` / `ucp_get_nbx`.
    Ucx,
}

impl DescriptorBackend {
    /// The name this backend goes by in an [`RdmaOffer`](super::protocol::RdmaOffer)
    /// and in [`RdmaBackend::key`](super::rdma::RdmaBackend::key).
    pub(crate) fn key(self) -> &'static str {
        match self {
            Self::Ucx => "ucx",
        }
    }

    /// Match a backend name from a reader's offer, or from the registry.
    pub(crate) fn from_key(key: &str) -> Option<Self> {
        match key {
            "ucx" => Some(Self::Ucx),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backend_names_round_trip() {
        assert_eq!(
            DescriptorBackend::from_key("ucx"),
            Some(DescriptorBackend::Ucx)
        );
        assert_eq!(DescriptorBackend::from_key("nixl"), None);
        assert_eq!(DescriptorBackend::Ucx.key(), "ucx");
    }
}
