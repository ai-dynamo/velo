// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! One NIXL agent per arena. Its random name makes its metadata unique.
//! The peer address carries only a fingerprint of that metadata. The
//! attach carries the metadata itself, as the arena's opaque key.
//!
//! A connection belongs to one continuous registration of that fingerprint.
//! The worker loads its metadata on the first GET. A change of registration
//! fences later segments, even if the same owner comes back.

mod agent;
mod ffi;
mod worker;

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use dashmap::DashMap;
use futures::future::BoxFuture;
use velo_ext::{InstanceId, PeerInfo};
use xxhash_rust::xxh3::xxh3_64;

use super::backend::{BackendGet, BackendRegion, Keepalive, RdmaBackend, RdmaError};
use crate::transports::PeerTableObserver;
use crate::transports::address::WorkerAddressBuilder;

const KEY: &str = "nixl";

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
struct Peer {
    incarnation: u64,
    endpoint: u64,
}

#[derive(Default)]
struct Peers {
    registered: DashMap<InstanceId, Peer>,
    next: AtomicU64,
    changed: AtomicBool,
}

impl Peers {
    fn lookup(&self, id: InstanceId, incarnation: u64) -> Result<Peer, RdmaError> {
        self.registered
            .get(&id)
            .filter(|entry| entry.incarnation == incarnation)
            .map(|entry| *entry)
            .ok_or_else(|| {
                RdmaError::Backend(format!("nixl: no registration for {id} at {incarnation}"))
            })
    }
}

pub(crate) struct NixlBackend {
    id: InstanceId,
    peers: Arc<Peers>,
    live: Arc<AtomicUsize>,
    worker: OnceLock<worker::Handle>,
}

impl NixlBackend {
    pub(crate) fn new(id: InstanceId) -> Arc<Self> {
        Arc::new(Self {
            id,
            peers: Arc::default(),
            live: Arc::default(),
            worker: OnceLock::new(),
        })
    }

    pub(crate) fn advertise(&self, peer: PeerInfo) -> anyhow::Result<PeerInfo> {
        let mut address = WorkerAddressBuilder::new();
        address.merge(peer.worker_address())?;
        address.add_entry(
            KEY,
            Bytes::copy_from_slice(&self.incarnation().to_le_bytes()),
        )?;
        Ok(peer.with_worker_address(address.build()?))
    }

    fn retire(&self) {
        if let Some(worker) = self.worker.get() {
            // The observer holds a route entry. Never wait here for NIXL
            // or for space in the worker queue.
            self.peers.changed.store(true, Ordering::Release);
            worker.wake();
        }
    }
}

impl PeerTableObserver for NixlBackend {
    fn registered(&self, peer: &PeerInfo) {
        let id = peer.instance_id();
        let Some(incarnation) = peer
            .worker_address()
            .get_entry(KEY)
            .ok()
            .flatten()
            .and_then(|bytes| bytes.as_ref().try_into().ok())
            .map(u64::from_le_bytes)
        else {
            self.unregistered(id);
            return;
        };
        // The route entry orders peer changes. A repeated hello for the
        // same incarnation must not break a read in progress.
        if self
            .peers
            .registered
            .get(&id)
            .is_some_and(|p| p.incarnation == incarnation)
        {
            return;
        }
        let endpoint = self.peers.next.fetch_add(1, Ordering::Relaxed);
        if self
            .peers
            .registered
            .insert(
                id,
                Peer {
                    incarnation,
                    endpoint,
                },
            )
            .is_some()
        {
            self.retire();
        }
    }

    fn unregistered(&self, id: InstanceId) {
        if self.peers.registered.remove(&id).is_some() {
            self.retire();
        }
    }
}

impl RdmaBackend for NixlBackend {
    fn key(&self) -> &str {
        KEY
    }

    fn map(
        &self,
        ptr: usize,
        len: usize,
        pages: Keepalive,
    ) -> BoxFuture<'_, Result<BackendRegion, RdmaError>> {
        Box::pin(async move {
            if ptr == 0 || len == 0 || ptr.checked_add(len).is_none() {
                return Err(RdmaError::OutOfRange);
            }
            let (worker, packed_key) = worker::Handle::start(self, ptr, len, pages).await?;
            // Until this poll commits the handle, dropping the future
            // closes the queue and the worker rolls back its registration.
            self.worker
                .set(worker)
                .map_err(|_| RdmaError::Backend("nixl: arena already registered".into()))?;
            Ok(BackendRegion {
                backend_region_id: self.incarnation(),
                effective_len: len as u64,
                packed_key,
            })
        })
    }

    fn get(&self, req: BackendGet, hold: Keepalive) -> BoxFuture<'_, Result<(), RdmaError>> {
        Box::pin(async move {
            let worker = self.worker.get().ok_or(RdmaError::RegionNotFound)?;
            if req.local_region_id != worker.incarnation {
                return Err(RdmaError::RegionNotFound);
            }
            worker.get(req, hold).await
        })
    }

    fn endpoint(
        &self,
        peer: InstanceId,
        incarnation: u64,
    ) -> BoxFuture<'_, Result<u64, RdmaError>> {
        Box::pin(async move { Ok(self.peers.lookup(peer, incarnation)?.endpoint) })
    }

    fn incarnation(&self) -> u64 {
        self.worker.get().map_or(0, |w| w.incarnation)
    }

    fn has_peer(&self, peer: InstanceId) -> bool {
        self.peers.registered.contains_key(&peer)
    }

    fn live_registrations(&self) -> Option<usize> {
        Some(self.live.load(Ordering::Acquire))
    }

    fn shutdown(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            if let Some(worker) = self.worker.get() {
                worker.shutdown().await;
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn peer(id: InstanceId, bytes: &[u8]) -> PeerInfo {
        let mut address = WorkerAddressBuilder::new();
        address
            .add_entry(KEY, Bytes::copy_from_slice(bytes))
            .unwrap();
        PeerInfo::new(id, address.build().unwrap())
    }

    #[tokio::test]
    async fn an_endpoint_survives_a_duplicate_hello_but_not_a_gap_or_a_restart() {
        let backend = NixlBackend::new(InstanceId::new_v4());
        let id = InstanceId::new_v4();
        let owner = peer(id, &17u64.to_le_bytes());
        assert!(backend.endpoint(id, 17).await.is_err());
        backend.registered(&owner);
        let token = backend.endpoint(id, 17).await.unwrap();
        backend.registered(&owner);
        assert_eq!(backend.endpoint(id, 17).await.unwrap(), token);
        backend.unregistered(id);
        assert!(backend.endpoint(id, 17).await.is_err());
        backend.registered(&owner);
        assert_ne!(backend.endpoint(id, 17).await.unwrap(), token);
        backend.registered(&peer(id, &18u64.to_le_bytes()));
        assert!(backend.endpoint(id, 17).await.is_err());
        assert!(backend.endpoint(id, 18).await.is_ok());
        backend.registered(&peer(id, &[0; 7]));
        assert!(backend.endpoint(id, 18).await.is_err());
    }
}
