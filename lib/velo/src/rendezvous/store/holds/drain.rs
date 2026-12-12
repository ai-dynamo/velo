// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! The shutdown cutoff, and the holds that shutdown's drain waits for.

use std::time::{Duration, Instant};

use crate::rendezvous::store::DataStore;

/// The shutdown cutoff, or none. Every renewal and pull reads it, so a read
/// is one atomic load: nanoseconds after `base`, with `NONE` for no cutoff.
pub(crate) struct Cutoff {
    base: Instant,
    after_base: std::sync::atomic::AtomicU64,
}

impl Cutoff {
    const NONE: u64 = u64::MAX;

    pub(crate) fn new() -> Self {
        Self {
            base: Instant::now(),
            after_base: std::sync::atomic::AtomicU64::new(Self::NONE),
        }
    }

    pub(crate) fn get(&self) -> Option<Instant> {
        match self.after_base.load(std::sync::atomic::Ordering::Acquire) {
            Self::NONE => None,
            nanos => Some(self.base + Duration::from_nanos(nanos)),
        }
    }

    fn set(&self, at: Option<Instant>) {
        let nanos = at.map_or(Self::NONE, |at| {
            let after = at.saturating_duration_since(self.base).as_nanos();
            u64::try_from(after)
                .unwrap_or(Self::NONE)
                .min(Self::NONE - 1)
        });
        self.after_base
            .store(nanos, std::sync::atomic::Ordering::Release);
    }
}

/// What shutdown's drain still waits for. See [`DataStore::drain_wait`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct DrainWait {
    /// Attaches whose deadline has not passed.
    pub(crate) attaches: usize,
    /// References that sends handed off, whose deadline has not passed.
    pub(crate) sent_refs: usize,
    /// The earliest deadline among those holds.
    pub(crate) next: Option<Instant>,
}

impl DrainWait {
    fn note(&mut self, deadline: Instant) {
        self.next = Some(self.next.map_or(deadline, |next| next.min(deadline)));
    }
}

impl DataStore {
    /// Set the shutdown cutoff, or clear it with `None`. From here no
    /// renewal or pull moves a deadline past it, and a new attach ends by
    /// it. A later call replaces it: a shutdown that follows a cancelled one
    /// counts its budget from its own start.
    pub(crate) fn set_cutoff(&self, at: Option<Instant>) {
        self.cutoff.set(at);
    }

    /// The shutdown cutoff, if one is set.
    pub(crate) fn cutoff(&self) -> Option<Instant> {
        self.cutoff.get()
    }

    /// Refuse every new attach from here on. Attaches already granted keep
    /// their renewals, pulls and dones.
    pub(crate) fn close_attaches(&self) {
        #[cfg(test)]
        if let Some(hook) = self.closing.get() {
            hook(self);
        }
        self.attaches_closed
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Whether the drain closed attaches.
    #[cfg(test)]
    pub(crate) fn attaches_closed(&self) -> bool {
        self.attaches_closed
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Count the holds shutdown's drain waits for at `now`: live attaches,
    /// and the live references that a send handed off. One pass over
    /// the anchors, which reads each entry and changes nothing, so a lapsed
    /// hold stays for the sweep to end.
    pub(crate) fn drain_wait(&self, now: Instant) -> DrainWait {
        let mut wait = DrainWait::default();
        for anchor in self.anchors.iter() {
            for attach in anchor.attaches.values() {
                if attach.deadline > now {
                    wait.attaches += 1;
                    wait.note(attach.deadline);
                }
            }
            for r in anchor.refs.values() {
                if r.sent && r.deadline > now {
                    wait.sent_refs += 1;
                    wait.note(r.deadline);
                }
            }
        }
        wait
    }
}
