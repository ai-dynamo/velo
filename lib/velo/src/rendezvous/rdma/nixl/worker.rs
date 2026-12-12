// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! A bounded queue feeds one thread per agent. It sleeps when idle and
//! polls every active READ, even after the caller drops the answer.

use std::collections::HashMap;
use std::ffi::CString;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use bytes::Bytes;
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;
use velo_ext::InstanceId;

use super::agent::{Agent, Request};
use super::{BackendGet, Keepalive, NixlBackend, Peer, Peers, RdmaError, xxh3_64};

const WINDOW: usize = 128;

struct Read {
    req: BackendGet,
    hold: Keepalive,
    reply: oneshot::Sender<Result<(), RdmaError>>,
}

enum Command {
    Get(Read),
    Wake,
}

pub(super) struct Handle {
    pub incarnation: u64,
    tx: flume::Sender<Command>,
    stopping: Arc<AtomicBool>,
    stopped: CancellationToken,
}

impl Handle {
    pub async fn start(
        backend: &NixlBackend,
        base: usize,
        len: usize,
        pages: Keepalive,
    ) -> Result<(Self, Bytes), RdmaError> {
        let name = CString::new(format!("velo-{}-{}", backend.id, uuid::Uuid::new_v4())).unwrap();
        let (ready, started) = oneshot::channel();
        let (tx, rx) = flume::bounded(WINDOW);
        let stopping = Arc::new(AtomicBool::new(false));
        let stopped = CancellationToken::new();
        let guard = stopped.clone().drop_guard();
        let stop = Arc::clone(&stopping);
        let live = Arc::clone(&backend.live);
        let peers = Arc::clone(&backend.peers);
        std::thread::Builder::new()
            .name("velo-nixl".into())
            .spawn(move || {
                let _guard = guard;
                let started = Agent::new(&name).and_then(|mut agent| {
                    let key = agent.register(base, len, pages, live)?;
                    Ok((agent, key))
                });
                match started {
                    Err(error) => {
                        let _ = ready.send(Err(error));
                    }
                    Ok((agent, key)) => {
                        if ready.send(Ok(key)).is_ok() {
                            Worker::new(agent, peers, base, len).run(rx, &stop);
                        }
                    }
                }
            })
            .map_err(|e| RdmaError::Backend(format!("nixl: cannot start worker: {e}")))?;
        let key = started.await.map_err(|_| RdmaError::ShuttingDown)??;
        let handle = Self {
            incarnation: xxh3_64(&key),
            tx,
            stopping,
            stopped,
        };
        Ok((handle, key))
    }

    pub async fn get(&self, req: BackendGet, hold: Keepalive) -> Result<(), RdmaError> {
        if self.stopping.load(Ordering::Acquire) {
            return Err(RdmaError::ShuttingDown);
        }
        let (reply, answer) = oneshot::channel();
        self.tx
            .try_send(Command::Get(Read { req, hold, reply }))
            .map_err(|e| match e {
                flume::TrySendError::Full(_) => RdmaError::Backend("nixl: GET queue full".into()),
                flume::TrySendError::Disconnected(_) => RdmaError::ShuttingDown,
            })?;
        answer.await.unwrap_or(Err(RdmaError::ShuttingDown))
    }

    pub fn wake(&self) {
        // A full queue already wakes the worker.
        let _ = self.tx.try_send(Command::Wake);
    }

    pub async fn shutdown(&self) {
        self.stopping.store(true, Ordering::Release);
        self.wake();
        self.stopped.cancelled().await;
    }
}

impl Drop for Handle {
    fn drop(&mut self) {
        self.stopping.store(true, Ordering::Release);
        self.wake();
    }
}

struct Remote {
    peer: Peer,
    name: CString,
    key: Bytes,
}

struct Pending {
    request: Request,
    read: Read,
}

struct Worker {
    // Fields drop in declaration order. Drop cancels outstanding requests,
    // then the agent dies before pending can give back any destination.
    agent: Agent,
    peers: Arc<Peers>,
    remotes: HashMap<InstanceId, Remote>,
    base: usize,
    len: usize,
    pending: Vec<Pending>,
}

impl Worker {
    fn new(agent: Agent, peers: Arc<Peers>, base: usize, len: usize) -> Self {
        Self {
            agent,
            peers,
            remotes: HashMap::new(),
            base,
            len,
            pending: Vec::with_capacity(WINDOW),
        }
    }

    fn run(mut self, rx: flume::Receiver<Command>, stopping: &AtomicBool) {
        let mut retired = false;
        while !stopping.load(Ordering::Acquire) {
            if self.peers.changed.swap(false, Ordering::AcqRel) {
                retired = self.prune();
            }
            let command = if self.pending.is_empty() {
                let Ok(command) = rx.recv() else { break };
                Some(command)
            } else if self.pending.len() < WINDOW {
                rx.try_recv().ok()
            } else {
                None
            };
            if let Some(Command::Get(read)) = command {
                if stopping.load(Ordering::Acquire) {
                    break;
                }
                match self.post(&read.req) {
                    Ok(request) => self.pending.push(Pending { request, read }),
                    Err(e) => {
                        drop(read.hold);
                        let _ = read.reply.send(Err(e));
                    }
                }
            }
            let mut completed = false;
            for index in (0..self.pending.len()).rev() {
                let Some(result) = self.agent.poll(&mut self.pending[index].request) else {
                    continue;
                };
                let Pending { mut request, read } = self.pending.swap_remove(index);
                let release = self.agent.release(&mut request);
                drop(read.hold);
                let _ = read.reply.send(result.and(release));
                completed = true;
            }
            if completed && retired {
                retired = self.prune();
            }
            if !self.pending.is_empty() && !completed {
                std::thread::yield_now();
            }
        }
    }

    /// No new GET can use a retired connection. Invalidation must wait
    /// for earlier GETs or their status can no longer be polled.
    fn prune(&mut self) -> bool {
        let mut waiting = false;
        self.remotes.retain(|id, remote| {
            if self
                .peers
                .registered
                .get(id)
                .is_some_and(|peer| *peer == remote.peer)
            {
                true
            } else if self.pending.iter().any(|p| p.read.req.peer == *id) {
                waiting = true;
                true
            } else {
                self.agent.invalidate(&remote.name).is_err()
            }
        });
        waiting
    }

    fn post(&mut self, req: &BackendGet) -> Result<Request, RdmaError> {
        let (local, remote, len) = addresses(req, self.base, self.len)?;
        let peer = self.peers.lookup(req.peer, req.incarnation)?;
        if req
            .endpoint
            .is_some_and(|endpoint| endpoint != peer.endpoint)
        {
            return Err(RdmaError::Backend(
                "nixl: endpoint changed during read".into(),
            ));
        }

        let entry = self.remotes.entry(req.peer);
        let connection = match entry {
            std::collections::hash_map::Entry::Occupied(entry) => {
                let remote = entry.into_mut();
                // Segments normally share the cached Bytes. Compare the
                // contents only when another attach brought a fresh copy.
                if remote.peer != peer
                    || remote.key.len() != req.packed_key.len()
                    || (remote.key.as_ptr() != req.packed_key.as_ptr()
                        && remote.key != req.packed_key)
                {
                    return Err(RdmaError::InvalidKey);
                }
                remote
            }
            std::collections::hash_map::Entry::Vacant(entry) => {
                // Only metadata matching this registration reaches NIXL.
                if req.packed_key.is_empty() || xxh3_64(&req.packed_key) != req.incarnation {
                    return Err(RdmaError::InvalidKey);
                }
                let name = self.agent.load(&req.packed_key)?;
                if !name
                    .as_bytes()
                    .starts_with(format!("velo-{}-", req.peer).as_bytes())
                {
                    // Never invalidate an existing connection's metadata
                    // on the strength of a different peer's bad key.
                    if !self.remotes.values().any(|r| r.name == name) {
                        let _ = self.agent.invalidate(&name);
                    }
                    return Err(RdmaError::InvalidKey);
                }
                let connection = entry.insert(Remote {
                    peer,
                    name,
                    key: req.packed_key.clone(),
                });
                // A peer may have left while load_remote_md connected.
                if self.peers.lookup(req.peer, req.incarnation)? != peer {
                    return Err(RdmaError::Backend(
                        "nixl: endpoint changed during load".into(),
                    ));
                }
                connection
            }
        };
        self.agent.post(&connection.name, local, remote, len)
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        // Also runs on unwind. Losing the reply sender gives the caller
        // ShuttingDown. Holds live through agent destruction even if the
        // UCX plugin is still progressing a cancellation.
        for pending in &mut self.pending {
            if let Err(error) = self.agent.release(&mut pending.request) {
                tracing::error!(%error, "nixl: failed to release a READ at shutdown");
            }
        }
    }
}

fn addresses(
    req: &BackendGet,
    base: usize,
    size: usize,
) -> Result<(usize, usize, usize), RdmaError> {
    let offset = usize::try_from(req.local_offset).map_err(|_| RdmaError::OutOfRange)?;
    let len = usize::try_from(req.len).map_err(|_| RdmaError::OutOfRange)?;
    let remote = usize::try_from(req.remote_addr).map_err(|_| RdmaError::OutOfRange)?;
    if len == 0
        || remote == 0
        || remote.checked_add(len).is_none()
        || offset.checked_add(len).is_none_or(|end| end > size)
    {
        return Err(RdmaError::OutOfRange);
    }
    Ok((base + offset, remote, len))
}

#[cfg(test)]
mod tests;
