// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Receive-side per-slot state: the mux-owned buffer, its credit account, and
//! the ahead-of-sequence hold.
//!
//! Everything here is synchronous and non-blocking, because the `_stream_batch`
//! handler runs on the peer's ordering lane and holds it for the duration. An
//! `await` into an anchor channel would stall every slot from that peer behind
//! one slow consumer — head-of-line blocking with a worse failure mode than a
//! socket's, since lane channels are unbounded and blocking converts
//! backpressure into unbounded memory growth.
//!
//! > **Invariant.** A slot never has more than `C` records outstanding against a
//! > `C + 1`-deep buffer, so [`IngressSlot::apply_data`] only `try_send`s into
//! > space credit already reserved. `velo_streaming_mux_reader_stall_total > 0`
//! > is a bug, not a tuning signal.
//!
//! Credit is issued against *this* buffer and never against the anchor's
//! `frame_tx`, which has writers other than the mux — the local same-worker
//! attach path, detach and finalize, the watchdog's `Dropped` injection, and
//! decisively M concurrent MPSC senders. A mux-fed consumer reads this buffer
//! directly, ahead of `frame_tx`. Any "C credits against a C-deep
//! channel" proof collapses the moment a second writer exists.

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;

use super::super::flow_control::{
    ByteBudget, CreditClass, SharedByteBudget, SlotCreditAccount, try_reserve_pair,
};
use super::super::lane_choice::LaneReservation;
use super::super::protocol::{CloseReason, RecordType, SlotId};
use super::{Arrival, DrainSignal};
use crate::streaming::sender::{cached_dropped, cached_heartbeat, is_terminal_sentinel};

/// What applying a record did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Applied {
    /// Handed to the consumer (possibly along with records the arrival released
    /// from the hold).
    Delivered,
    /// Parked ahead of its sequence, waiting for the gap to close.
    Held,
    /// Behind the slot's sequence: already seen, and dropped.
    Duplicate,
    /// `try_send` failed on space credit had already reserved. Always a bug;
    /// metered as such, then treated as a protocol fault so the slot does not
    /// silently swallow records.
    ReaderStall,
    /// The slot must be closed with this reason. Scoped to this slot — the
    /// lane and the peer's other slots are untouched.
    Fault(CloseReason),
}

/// A live slot's two lane counts, on the lane the consumer placed it on.
///
/// Held by the slot and never read, so whichever path retires it (a close, an
/// epoch retired, shutdown) gives both back when it drops, and none can
/// forget to.
pub(super) struct LiveCounts {
    /// On the slot's placed lane, summed over every peer. An unkeyed pre-bind
    /// reads it, because it does not know its peer.
    _node: LaneReservation,
    /// On the slot's (peer, placed lane). An unkeyed attach from that peer
    /// reads it, so the choice takes no slot table's mutex.
    _peer: LaneReservation,
}

impl LiveCounts {
    pub(super) fn new(node: LaneReservation, peer: LaneReservation) -> Self {
        Self {
            _node: node,
            _peer: peer,
        }
    }
}

/// One receive-side slot.
pub(super) struct IngressSlot {
    pub(super) session_id: u64,
    /// Index and generation this slot answers to.
    pub(super) id: SlotId,
    /// This slot's counts on its lane, for placing unkeyed streams.
    _live: LiveCounts,
    /// The mux-owned `C + 1`-deep buffer handed to the anchor by `bind`.
    frame_tx: flume::Sender<Vec<u8>>,
    /// The signal this slot's consumer counts its drains on (the
    /// `StreamAnchor` reading the buffer directly, or an MPSC anchor's pump),
    /// and the stream watchdog reads arrivals and the close from. Shared with
    /// those, and with no other slot: `bind` creates one per bind and
    /// `open_slot` removes the bind as it claims it, so one signal reaches at
    /// most one slot.
    drain: Arc<DrainSignal>,
    account: SlotCreditAccount,
    /// Encoded sizes of the records currently sitting in `frame_tx`, oldest
    /// first. One entry per record that *entered* the channel — a record
    /// parked in the hold has none until its release puts it there. Popped as
    /// the consumer reports them drained, which is how byte occupancy stays exact
    /// without a per-slot drain task.
    sizes: VecDeque<u32>,
    buffered_bytes: u64,
    /// Occupancy above which credit stops being advertised.
    byte_watermark: u64,
    next_seq: u32,
    hold: BTreeMap<u32, Held>,
    hold_bytes: ByteBudget,
    /// Whether this slot is already on the peer's reconcile list for the pass
    /// being run.
    ///
    /// A flag rather than a pass stamp because its meaning is scoped to one
    /// critical section: the list is drained before the peer's mutex is
    /// released, so "set" can only mean "already listed for the pass in
    /// flight". A missed clear (the lock's own poison-is-ignored policy means a
    /// panic mid-critical-section can leave one behind) is not a correctness
    /// problem either way: the stale list entry it leaves is exactly what
    /// visits and clears the flag on the next pass, so it self-heals in one
    /// pass, and `retire_epoch` clears the whole list on the epoch-change
    /// path. That is why a stamp is not worth four more bytes per slot — not
    /// that the miss is unreachable.
    touched: bool,
    /// A `CloseSlot` that arrived ahead of records still in the hold.
    ///
    /// `CloseSlot{TerminalSent}` is position-ordered behind its terminal, and
    /// that terminal can be sitting in the hold — a rendezvous singleton
    /// resolves outside the ordered lane, so eager successors overtake it.
    /// Applying the close on arrival would drop the mux-side sender early and
    /// hand the consumer `Dropped` where it should have seen `Finalized`.
    pending_close: Option<(u32, CloseReason)>,
    /// A terminal of this node's own is in the buffer: an error
    /// ([`Self::inject_error`]) or a `Dropped`. Nothing goes after it.
    own_terminal: bool,
}

/// A record parked ahead of its sequence, and the bytes it reserved from the
/// slot and peer budgets.
struct Held {
    body: Vec<u8>,
    reserved: usize,
}

/// Why a record could not be handed to the consumer.
enum DeliverFault {
    /// The peer overspent the credit it was granted.
    Overspend,
    /// The `C + 1` buffer was full. Breaks the invariant; always a bug.
    ReaderStall,
    /// The anchor side dropped its receiver.
    ConsumerGone,
}

impl Drop for IngressSlot {
    /// The slot is retiring, so the buffer it wrote is closed for good.
    fn drop(&mut self) {
        self.drain.close();
    }
}

impl IngressSlot {
    /// Open a slot against the buffer `bind` created, granting `initial_credit`.
    pub(super) fn new(
        id: SlotId,
        live: LiveCounts,
        frame_tx: flume::Sender<Vec<u8>>,
        drain: Arc<DrainSignal>,
        initial_credit: u32,
        slot_byte_budget: u32,
        first_seq: u32,
    ) -> Self {
        Self {
            session_id: 0,
            id,
            _live: live,
            frame_tx,
            drain,
            account: SlotCreditAccount::new(initial_credit),
            sizes: VecDeque::new(),
            buffered_bytes: 0,
            byte_watermark: u64::from(slot_byte_budget),
            next_seq: first_seq,
            hold: BTreeMap::new(),
            hold_bytes: ByteBudget::new(u64::from(slot_byte_budget)),
            touched: false,
            pending_close: None,
            own_terminal: false,
        }
    }

    /// The lane the consumer placed this slot on, where its load counts.
    #[cfg(test)]
    pub(super) fn placed_lane(&self) -> super::super::LaneIndex {
        self._live._node.lane()
    }

    /// Records currently parked ahead of sequence.
    pub(super) fn held(&self) -> usize {
        self.hold.len()
    }

    /// The window this slot opened holding: data credit, then byte watermark.
    ///
    /// The one read that says what `IngressSlot::new` was actually handed. A
    /// ticket quotes those two numbers to a sender long before this slot
    /// exists, and the only thing keeping the two reads equal is the config
    /// normalisation between them.
    #[cfg(test)]
    pub(super) fn open_terms(&self) -> (u32, u64) {
        (self.account.limit(), self.byte_watermark)
    }

    /// Put this slot on the pass's reconcile list, reporting whether the
    /// caller now owes the list an entry.
    pub(super) fn mark_touched(&mut self) -> bool {
        !std::mem::replace(&mut self.touched, true)
    }

    /// Called by the pass that has consumed this slot's list entry.
    pub(super) fn clear_touched(&mut self) {
        self.touched = false;
    }

    /// Apply a `Data` or `SlotHeartbeat` record.
    ///
    /// `frame_seq` is compared with plain ordering rather than modulo: it is
    /// per slot, `docs/src/concepts/batched-streaming.md` calls `u32` unreachable there, and the egress
    /// counter saturates instead of wrapping — so a value below `next_seq` is a
    /// duplicate and never a wrap.
    pub(super) fn apply_data(
        &mut self,
        frame_seq: u32,
        body: Vec<u8>,
        peer_bytes: &SharedByteBudget,
        arrival: Arrival,
    ) -> Applied {
        if frame_seq < self.next_seq {
            return Applied::Duplicate;
        }
        if frame_seq > self.next_seq {
            return self.park(frame_seq, body, peer_bytes, arrival);
        }

        let class = classify(&body);
        if let Err(fault) = self.admit(class) {
            return fault_reason(&fault);
        }
        if let Err(fault) = self.deliver(body) {
            return fault_reason(&fault);
        }
        self.next_seq = self.next_seq.saturating_add(1);
        self.release_hold(peer_bytes)
    }

    /// Apply a `CloseSlot` sent by the slot's owner.
    ///
    /// Returns `true` when the close takes effect now; `false` when it has been
    /// deferred behind records still in the hold.
    pub(super) fn apply_close(&mut self, frame_seq: u32, reason: CloseReason) -> bool {
        if frame_seq > self.next_seq {
            self.pending_close = Some((frame_seq, reason));
            return false;
        }
        true
    }

    /// Whether this slot's sender has closed it, with the close deferred
    /// behind records still on their way. The sender may already have reused
    /// the index.
    pub(super) fn close_pending(&self) -> bool {
        self.pending_close.is_some()
    }

    /// The close deferred behind the hold, if the hold has since drained past
    /// its sequence.
    pub(super) fn due_close(&mut self) -> Option<CloseReason> {
        let (seq, reason) = self.pending_close?;
        (seq <= self.next_seq).then(|| {
            self.pending_close = None;
            reason
        })
    }

    /// Account for the records the consumer reports drained and report the
    /// credit now waiting to be advertised.
    ///
    /// The count is the consumer's own, taken with
    /// [`DrainSignal::take_drained`](super::DrainSignal::take_drained), after
    /// the pass already took the slot's listing out of the peer's dirty set, so
    /// a drain racing this pass lists the slot again rather than losing its
    /// record; that method's doc has the interleaving. Nothing here reads
    /// `frame_tx.len()`. Inferring the drain from occupancy needed that read,
    /// which takes the slot channel's lock, and it was only ever right because
    /// the mux was the channel's sole writer — a fact the ledger had no way to
    /// check.
    ///
    /// `sizes` can be shorter than the count, and the pop is bounded by it
    /// rather than by the count for that reason. The one producer of a channel
    /// entry with no `sizes` entry is `inject_dropped`, whose caller drops the
    /// slot immediately after, so no live slot reaches it; the guard is here
    /// because the alternative to a bound is an underflow, not because a path
    /// leads to it. `SlotCreditAccount::release` clamps the credit half the
    /// same way.
    pub(super) fn reconcile(&mut self) {
        let drained = self.drain.take_drained();
        if drained == 0 {
            return;
        }
        for _ in 0..drained {
            let Some(size) = self.sizes.pop_front() else {
                break;
            };
            self.buffered_bytes = self.buffered_bytes.saturating_sub(u64::from(size));
        }
        self.account.release(drained);
        self.publish_credit();
    }

    /// Credit to advertise back to the sender, if any.
    ///
    /// Withheld while the slot is over its byte watermark. Frame credit gives
    /// the no-head-of-line-blocking proof and byte credit the memory bound;
    /// where the two grants disagree — `C` records of a megabyte each against a
    /// one-megabyte slot cap — it is the byte side that has to win, and it wins
    /// by throttling the next grant rather than by refusing a record whose
    /// frame credit was already given.
    pub(super) fn take_grant(&mut self) -> Option<u32> {
        if self.buffered_bytes >= self.byte_watermark {
            return None;
        }
        let grant = self.account.take_pending_grant();
        self.publish_credit();
        grant
    }

    /// Tell the drain signal whether the sender is parked on its consumer, for
    /// the stream watchdog: a sender without credit cannot heartbeat.
    ///
    /// Not while records wait in the reorder hold. Credit spent into the hold
    /// comes back only once the gap closes and the consumer reads them, so a
    /// gap that never closes would leave the sender "parked" for good and the
    /// stuck stream exempt from the watchdog.
    fn publish_credit(&self) {
        self.drain
            .set_sender_parked(!self.account.peer_holds_credit() && self.hold.is_empty());
    }

    /// Inject the `Dropped` sentinel a consumer sees when its sender dies.
    ///
    /// Deliberately `Dropped` and not `TransportError`: this reproduces
    /// `pump_frames`' existing behaviour and keeps the consumer-visible
    /// `StreamError::SenderDropped` byte-identical. `TransportError` stays
    /// reserved for protocol violations.
    ///
    /// Spends the terminal reserve, which is also the guard against a second
    /// one: a slot that already delivered a terminal has none left, so a close
    /// arriving behind a `Finalized` cannot append a spurious `Dropped`.
    ///
    /// A terminal that waits in the hold has spent the reserve too, and it is
    /// dropped with the slot. The `Dropped` is sent then as well, as
    /// [`Self::inject_error`] sends its error, so the consumer does not wait
    /// for a terminal that never comes. The buffer has room: a terminal in
    /// the hold takes none of it. Nothing is sent after this node's own
    /// terminal.
    pub(super) fn inject_dropped(&mut self) -> bool {
        if self.own_terminal
            || (self.account.admit(CreditClass::Terminal).is_err() && !self.terminal_held())
        {
            return false;
        }
        self.own_terminal = true;
        self.frame_tx.try_send(cached_dropped().clone()).is_ok()
    }

    /// Whether the slot's terminal waits in the hold. Read only on a close.
    fn terminal_held(&self) -> bool {
        self.hold
            .values()
            .any(|held| is_terminal_sentinel(&held.body))
    }

    /// Inject a `TransportError` frame as this slot's terminal: the record
    /// this node refused, unread, for its size. The caller retires the slot
    /// next.
    ///
    /// Always sent, even when the terminal reserve is spent. A terminal that
    /// overtook the refused record waits in the hold and has spent the reserve
    /// there, and it is dropped with the slot; without this frame the consumer
    /// would get no terminal at all, and its anchor would wait. The buffer has
    /// room: it is `C + 1` deep, and a terminal in the hold takes none of it.
    /// The reserve is spent here when it is still free, and the error counts
    /// as this node's own terminal, so the close that follows appends no
    /// `Dropped` behind it.
    pub(super) fn inject_error(&mut self, frame: Vec<u8>) -> bool {
        let _ = self.account.admit(CreditClass::Terminal);
        self.own_terminal = true;
        self.frame_tx.try_send(frame).is_ok()
    }

    /// Bytes this slot has reserved from the peer budget, for release on close.
    pub(super) fn hold_bytes_used(&self) -> u64 {
        self.hold_bytes.used()
    }

    /// Park a record ahead of its sequence.
    ///
    /// A record that came on its lane reserves its size from the slot and peer
    /// budgets. A record this node fetched reserves nothing: fetches finish in
    /// any order, so it is early by design, and credit bounds it as it bounds
    /// the buffer (`docs/src/concepts/batched-streaming.md`).
    fn park(
        &mut self,
        frame_seq: u32,
        body: Vec<u8>,
        peer_bytes: &SharedByteBudget,
        arrival: Arrival,
    ) -> Applied {
        let class = classify(&body);
        if let Err(fault) = self.admit(class) {
            return fault_reason(&fault);
        }
        let reserved = match arrival {
            Arrival::Lane => body.len(),
            Arrival::Fetched => 0,
        };
        if try_reserve_pair(peer_bytes, &mut self.hold_bytes, reserved).is_err() {
            return Applied::Fault(CloseReason::ProtocolError);
        }
        self.hold.insert(frame_seq, Held { body, reserved });
        self.publish_credit();
        Applied::Held
    }

    fn release_hold(&mut self, peer_bytes: &SharedByteBudget) -> Applied {
        while let Some(held) = self.hold.remove(&self.next_seq) {
            let delivered = self.deliver(held.body);
            super::super::flow_control::release_pair(
                peer_bytes,
                &mut self.hold_bytes,
                held.reserved,
            );
            if let Err(fault) = delivered {
                return fault_reason(&fault);
            }
            self.next_seq = self.next_seq.saturating_add(1);
        }
        self.publish_credit();
        Applied::Delivered
    }

    fn admit(&mut self, class: CreditClass) -> Result<(), DeliverFault> {
        self.account
            .admit(class)
            .map_err(|_| DeliverFault::Overspend)?;
        self.publish_credit();
        Ok(())
    }

    /// Hand one record to the consumer. Never blocks — see the module docs.
    fn deliver(&mut self, body: Vec<u8>) -> Result<(), DeliverFault> {
        let len = body.len() as u32;
        match self.frame_tx.try_send(body) {
            Ok(()) => {
                self.sizes.push_back(len);
                self.buffered_bytes = self.buffered_bytes.saturating_add(u64::from(len));
                // Counted on delivery, not on arrival at the slot: a record
                // parked behind a gap proves nothing the consumer can use, and
                // a gap that never closes must not look like a live stream.
                self.drain.note_arrival();
                Ok(())
            }
            Err(flume::TrySendError::Full(_)) => Err(DeliverFault::ReaderStall),
            Err(flume::TrySendError::Disconnected(_)) => Err(DeliverFault::ConsumerGone),
        }
    }
}

/// A record's credit class, from bytes the sender encoded.
///
/// `is_terminal_sentinel` works unchanged on record bodies — that is the whole
/// reason `Data` carries the existing `rmp_serde` encoding byte-for-byte — so
/// terminal handling gains no new code path and no new place to diverge.
fn classify(body: &[u8]) -> CreditClass {
    CreditClass::of(RecordType::Data, is_terminal_sentinel(body))
}

fn fault_reason(fault: &DeliverFault) -> Applied {
    match fault {
        // The peer spent credit it was not granted, or sent a second terminal.
        DeliverFault::Overspend => Applied::Fault(CloseReason::ProtocolError),
        DeliverFault::ReaderStall => Applied::ReaderStall,
        // The consumer went away. Nothing is wrong with the peer; this side
        // simply has nowhere left to put the records, which is the same answer
        // it gives for a slot it never had a binding for.
        DeliverFault::ConsumerGone => Applied::Fault(CloseReason::UnknownSlot),
    }
}

/// The bytes a `SlotHeartbeat` record turns into on the way to the consumer.
///
/// A heartbeat is a `Data`-class record on purpose: dropping one under
/// saturation *is* the per-slot saturation signal the stream watchdog's
/// `DETECTION_MULTIPLIER` watches for, and the batcher's peer health check
/// cannot see it. The watchdog also ends a slot behind a batch that a
/// connection close lost after admission, which nothing reports to the mux:
/// the records after the gap wait in the hold. The watchdog charges only a
/// window with no arrivals from a sender that still held data credit, so the
/// saturation it sees is upstream of the consumer (the producer's egress or
/// the peer link), not a consumer that has fallen behind: that consumer leaves
/// its sender without credit, and the watchdog exempts it.
pub(super) fn heartbeat_frame() -> Vec<u8> {
    cached_heartbeat().clone()
}
