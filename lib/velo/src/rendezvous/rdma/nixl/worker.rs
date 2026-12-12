// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! A bounded queue feeds one thread per agent. It sleeps when idle and
//! polls every active READ, even after the caller drops the answer.
//! A full queue makes a GET wait for room, as the UCX ring does.

use std::collections::HashMap;
use std::ffi::CString;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use bytes::Bytes;
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;
use velo_ext::InstanceId;

use super::agent::{Agent, Request, agent_name};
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

#[derive(Default)]
struct Flags {
    stopping: AtomicBool,
    /// A Wake is in the queue. At most one is, so peer changes never take
    /// the slots of GETs.
    woken: AtomicBool,
}

pub(super) struct Handle {
    pub incarnation: u64,
    tx: flume::Sender<Command>,
    flags: Arc<Flags>,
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
        let flags = Arc::new(Flags::default());
        let stopped = CancellationToken::new();
        let guard = stopped.clone().drop_guard();
        let worker_flags = Arc::clone(&flags);
        let device_list = backend.device_list.clone();
        let live = Arc::clone(&backend.live);
        let peers = Arc::clone(&backend.peers);
        std::thread::Builder::new()
            .name("velo-nixl".into())
            .spawn(move || {
                let _guard = guard;
                let started = Agent::new(&name, device_list.as_deref()).and_then(|mut agent| {
                    let key = agent.register(base, len, pages, live)?;
                    Ok((agent, key))
                });
                match started {
                    Err(error) => {
                        let _ = ready.send(Err(error));
                    }
                    Ok((agent, key)) => {
                        if ready.send(Ok(key)).is_ok() {
                            Worker::new(agent, peers, base, len).run(rx, &worker_flags);
                        }
                    }
                }
            })
            .map_err(|e| RdmaError::Backend(format!("nixl: cannot start worker: {e}")))?;
        let key = started.await.map_err(|_| RdmaError::ShuttingDown)??;
        let handle = Self {
            incarnation: xxh3_64(&key),
            tx,
            flags,
            stopped,
        };
        Ok((handle, key))
    }

    pub async fn get(&self, req: BackendGet, hold: Keepalive) -> Result<(), RdmaError> {
        if self.flags.stopping.load(Ordering::Acquire) {
            return Err(RdmaError::ShuttingDown);
        }
        let (reply, answer) = oneshot::channel();
        // A GET refused for a full queue would read by chunks. The worker
        // drops the queue when it stops, which ends this wait.
        self.tx
            .send_async(Command::Get(Read { req, hold, reply }))
            .await
            .map_err(|_| RdmaError::ShuttingDown)?;
        answer.await.unwrap_or(Err(RdmaError::ShuttingDown))
    }

    /// Never waits: the peer observer calls this under a route entry.
    pub fn wake(&self) {
        // A Wake already queued reaches the worker before its next check
        // of the flags, and so does any command in a full queue.
        if !self.flags.woken.swap(true, Ordering::AcqRel)
            && self.tx.try_send(Command::Wake).is_err()
        {
            self.flags.woken.store(false, Ordering::Release);
        }
    }

    pub async fn shutdown(&self) {
        self.flags.stopping.store(true, Ordering::Release);
        self.wake();
        self.stopped.cancelled().await;
    }
}

impl Drop for Handle {
    fn drop(&mut self) {
        self.flags.stopping.store(true, Ordering::Release);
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
    // Fields drop in declaration order. Drop waits for the outstanding
    // READs, then the agent dies before pending gives back any destination.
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

    fn run(mut self, rx: flume::Receiver<Command>, flags: &Flags) {
        let mut retired = false;
        while !flags.stopping.load(Ordering::Acquire) {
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
            match command {
                Some(Command::Get(read)) => {
                    if flags.stopping.load(Ordering::Acquire) {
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
                // AcqRel: a wake skipped while this one was queued set
                // `changed` or `stopping` first. The next pass must see it.
                Some(Command::Wake) => {
                    let _ = flags.woken.swap(false, Ordering::AcqRel);
                }
                None => {}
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
        // A sender waiting for room hears ShuttingDown now, not after the
        // drain in Drop. Queued reads drop their holds unposted.
        drop(rx);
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
                retire(&self.agent, remote);
                false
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

        // The observer changes the table before it sets `changed`, so a GET
        // can name a new registration before prune has run. Retire the old
        // connection here once no READ uses it.
        if self
            .remotes
            .get(&req.peer)
            .is_some_and(|remote| remote.peer != peer)
            && !self.pending.iter().any(|p| p.read.req.peer == req.peer)
            && let Some(stale) = self.remotes.remove(&req.peer)
        {
            retire(&self.agent, &stale);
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
                // So does only this peer's own agent. When the rest of the
                // metadata fails to load, NIXL drops the named agent's
                // connection, which could be another peer's.
                let prefix = format!("velo-{}-", req.peer);
                if !agent_name(&req.packed_key)
                    .is_some_and(|name| name.starts_with(prefix.as_bytes()))
                {
                    return Err(RdmaError::InvalidKey);
                }
                let name = self.agent.load(&req.packed_key)?;
                if !name.as_bytes().starts_with(prefix.as_bytes()) {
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
        // Also runs on unwind. Release waits for each READ to end, then
        // every connection closes before the agent deregisters the arena.
        // Losing the reply sender gives the caller ShuttingDown. Holds live
        // through agent destruction.
        for pending in &mut self.pending {
            if let Err(error) = self.agent.release(&mut pending.request) {
                tracing::error!(%error, "nixl: failed to release a READ at shutdown");
            }
        }
        for remote in self.remotes.values() {
            retire(&self.agent, remote);
        }
    }
}

/// NIXL 1.6.0 forgets the agent's metadata and connection whatever status
/// it returns, so the caller forgets the remote too. Keeping it would
/// refuse every later GET from the peer.
fn retire(agent: &Agent, remote: &Remote) {
    if let Err(error) = agent.invalidate(&remote.name) {
        tracing::warn!(%error, "nixl: invalidating a retired peer failed");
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
