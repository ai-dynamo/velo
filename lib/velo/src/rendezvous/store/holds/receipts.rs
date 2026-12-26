// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! The receipts of ended attaches.
//!
//! Only an attach granted an arena place can carry a GET, so only those
//! leave a receipt. A done records its request and its verdict, and a retry
//! of the same request gets the same verdict. Another request for the same
//! attach gets `Unknown` and changes nothing. An attach that expired records
//! that, so the first done after it gets `Ended`. That done commits, and its
//! receipt is kept a full window from it. A receipt is evicted after the
//! receipt window, and a done after that gets `Unknown`.

use std::collections::VecDeque;
use std::time::Instant;

use super::{DoneRequest, HoldId};
use crate::rendezvous::handle::{AnchorId, DataHandle};
use crate::rendezvous::protocol::Verdict;
use crate::rendezvous::store::DataStore;

/// The record of an ended attach that may have carried a GET.
#[derive(Clone, Copy, Debug)]
struct Receipt {
    /// The anchor and length of the handle the attach was for. A done that
    /// names another handle gets nothing from this record.
    anchor: AnchorId,
    len: u64,
    /// The committed done and its verdict. `None` while the record says only
    /// that the attach expired.
    done: Option<(DoneRequest, Verdict)>,
    /// When the record goes. A done after an expiry moves it.
    evict_at: Instant,
}

impl Receipt {
    fn names(&self, handle: &DataHandle) -> bool {
        self.anchor == handle.id() && self.len == handle.len()
    }
}

/// What a done found for an attach its anchor no longer holds.
enum Replay {
    /// A retry of the committed done. It changes nothing.
    Retry(Verdict),
    /// Another request for a committed attach. It changes nothing.
    Conflict,
    /// The first done after the attach expired. It commits now.
    Expired,
    /// No record: not an arena attach, or its receipt was evicted.
    Absent,
}

/// The receipts of ended attaches, and when each is evicted.
#[derive(Default)]
pub(crate) struct Receipts {
    map: dashmap::DashMap<HoldId, Receipt>,
    /// In the order they were written. The window is fixed, so this is the
    /// order of eviction, give or take a write that raced another.
    queue: parking_lot::Mutex<VecDeque<(Instant, HoldId)>>,
}

impl Receipts {
    /// Whether a receipt waits for eviction.
    pub(super) fn pending(&self) -> bool {
        !self.queue.lock().is_empty()
    }
}

impl DataStore {
    /// The verdict for a done whose attach this anchor no longer holds, and
    /// whether the done commits: only a done that commits may drop its
    /// reference. A retry or a conflicting request changes nothing. The
    /// first done after an expiry commits, and its receipt is kept for a full
    /// window from now. A done with no record commits, so a complete chunk
    /// read drops its reference after its receipt is gone.
    pub(super) fn replay(
        &self,
        handle: &DataHandle,
        attach_id: HoldId,
        request: DoneRequest,
        now: Instant,
    ) -> (Verdict, bool) {
        let found = match self.receipts.map.get_mut(&attach_id) {
            None => Replay::Absent,
            Some(receipt) if !receipt.names(handle) => Replay::Conflict,
            Some(mut receipt) => match receipt.done {
                Some((recorded, verdict)) if recorded == request => Replay::Retry(verdict),
                Some(_) => Replay::Conflict,
                // In the same step that read it, so two dones that race
                // cannot both commit.
                None => {
                    receipt.done = Some((request, Verdict::Ended));
                    receipt.evict_at = self.evict_at(now);
                    Replay::Expired
                }
            },
        };
        match found {
            Replay::Retry(verdict) => (verdict, false),
            Replay::Conflict => (Verdict::Unknown, false),
            Replay::Expired => {
                self.receipts
                    .queue
                    .lock()
                    .push_back((self.evict_at(now), attach_id));
                (Verdict::Ended, true)
            }
            Replay::Absent => (Verdict::Unknown, true),
        }
    }

    /// When a receipt written at `now` goes.
    fn evict_at(&self, now: Instant) -> Instant {
        now.checked_add(self.receipt_window).unwrap_or(now)
    }

    /// Write a receipt for the attach on `handle`: its committed done, or
    /// `None` for an expiry. Called with the anchor's entry held, or inside
    /// the free that removes it. That is the lock order the [`holds`](super)
    /// docs give.
    pub(super) fn record_receipt(
        &self,
        attach_id: HoldId,
        handle: &DataHandle,
        done: Option<(DoneRequest, Verdict)>,
        now: Instant,
    ) {
        let evict_at = self.evict_at(now);
        self.receipts.map.insert(
            attach_id,
            Receipt {
                anchor: handle.id(),
                len: handle.len(),
                done,
                evict_at,
            },
        );
        self.receipts.queue.lock().push_back((evict_at, attach_id));
    }

    /// Evict the receipts whose window has passed at `now`. Returns how many.
    pub(crate) fn evict_receipts(&self, now: Instant) -> usize {
        let due: Vec<HoldId> = {
            let mut queue = self.receipts.queue.lock();
            let mut due = Vec::new();
            while let Some(&(at, id)) = queue.front() {
                if at > now {
                    break;
                }
                queue.pop_front();
                due.push(id);
            }
            due
        };
        // A receipt a later done moved has a later entry of its own.
        due.iter()
            .filter(|id| {
                self.receipts
                    .map
                    .remove_if(id, |_, receipt| receipt.evict_at <= now)
                    .is_some()
            })
            .count()
    }

    /// Receipts this store holds.
    #[cfg(test)]
    pub(crate) fn receipt_count(&self) -> usize {
        self.receipts.map.len()
    }
}
