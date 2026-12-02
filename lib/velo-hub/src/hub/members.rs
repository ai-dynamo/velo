// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Member extensions: a set of members, and state that the hub pushes to
//! them.
//!
//! [`Members<T>`] keeps the member set and the extension's state under one
//! lock. Its commit-side call adds the member and makes the reply in one
//! critical section, and [`Members::update`] (or
//! [`Members::update_global`]) changes the state and takes the members to
//! push to in one critical section. So an update that runs
//! beside a registration either runs before the commit, and the reply
//! carries the new state, or it sees the new member and pushes to it. The
//! only way to change the state returns who to push to, so no extension can
//! forget that half.
//!
//! [`MemberExtension`] is the short form of [`Extension`] for an extension
//! that only keeps members. A blanket impl makes every `MemberExtension` an
//! `Extension`, and does the fencing that each extension must otherwise
//! write by hand.

use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;

use axum::Router;
use velo::InstanceId;

use super::context::{AttachContext, StartContext};
use super::extension::{Committed, Extension, RegistrationView, Rejection, Txn};
use super::{Authorized, HubError};
use crate::protocol::{ErrorCode, ExtensionProtocol, RegistrationEpoch};
use crate::store::{Incarnation, Removal};

/// One member: the registration that joined.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Member {
    /// The member's instance.
    pub id: InstanceId,
    /// The store incarnation of the registration that joined.
    pub incarnation: Incarnation,
    /// The epoch of the registration that joined. An owner-scoped write
    /// applies only under this epoch.
    pub epoch: RegistrationEpoch,
}

/// What [`Members::update`] and [`Members::update_global`] return: the
/// update's own result, and the members to push the new state to.
#[derive(Debug)]
pub struct Update<R> {
    /// What the update closure returned.
    pub value: R,
    /// Every member at the moment the state changed, sorted by id. A member
    /// that joins later got the new state in its reply.
    pub push_to: Vec<Member>,
}

/// A member set and the state its members share, under one lock.
///
/// Use it alone in a hand-written [`Extension`], or through
/// [`MemberExtension`], which calls it from each hook for you.
///
/// # Rules
///
/// - Call [`join`](Self::join) from `commit` and make the reply inside its
///   closure. A reply made outside it can miss an update.
/// - Change the state only through [`update`](Self::update) or
///   [`update_global`](Self::update_global), and push the new state to the
///   members it returns, after it returns.
/// - Call [`retire`](Self::retire) first in `shutdown`, and
///   [`clear`](Self::clear) last in it and first in `attach`, the first
///   hook a hub runs. A hub that stopped holds no registrations, and
///   neither does a new one. Retiring takes every member out of the push
///   sets and the lease fence at once, so no write or push sees it, even if
///   the hub drops `shutdown` at its timeout. `left` runs later, from a
///   pending list.
/// - The lock is a plain mutex. A closure passed to any method must not
///   call back into the same `Members`, or it deadlocks. It must not block
///   either: `commit` calls [`join`](Self::join) under the hub-wide
///   registration lock.
pub struct Members<T> {
    table: parking_lot::Mutex<Table<T>>,
}

struct Table<T> {
    state: T,
    members: HashMap<InstanceId, Member>,
    /// Retired members whose `left` has not returned yet, sorted by id.
    /// No push set or lease fence sees them.
    retired: Vec<Member>,
}

impl<T: Default> Default for Members<T> {
    fn default() -> Self {
        Self::new(T::default())
    }
}

impl<T> Members<T> {
    /// No members, and `state`.
    pub fn new(state: T) -> Self {
        Self {
            table: parking_lot::Mutex::new(Table {
                state,
                members: HashMap::new(),
                retired: Vec::new(),
            }),
        }
    }

    /// Add the owner of `registration` as a member, then run `join` in the
    /// same critical section. `join` gets the state and the member this
    /// registration replaces, if the owner was one. Its result is
    /// typically the reply.
    pub fn join<R>(
        &self,
        registration: &Committed<'_>,
        join: impl FnOnce(&mut T, Option<Member>) -> R,
    ) -> R {
        let mut table = self.table.lock();
        let Table { state, members, .. } = &mut *table;
        let previous = members.insert(
            registration.owner,
            Member {
                id: registration.owner,
                incarnation: registration.incarnation,
                epoch: registration.epoch,
            },
        );
        join(state, previous)
    }

    /// Remove `owner`, whatever registration it joined with, and run
    /// `leave` in the same critical section if it was a member. For a
    /// registration of the owner that does not opt in. Returns whether it
    /// was a member.
    pub fn leave(&self, owner: InstanceId, leave: impl FnOnce(&mut T, Member)) -> bool {
        let mut table = self.table.lock();
        let Table { state, members, .. } = &mut *table;
        match members.remove(&owner) {
            Some(member) => {
                leave(state, member);
                true
            }
            None => false,
        }
    }

    /// Remove the member that `removal` names, and run `leave` in the same
    /// critical section, if the member joined with `removal.incarnation` or
    /// an older one. A removal that names an older incarnation than the one
    /// that joined, or that comes a second time, does nothing. Returns
    /// whether it removed the member.
    pub fn remove(&self, removal: Removal, leave: impl FnOnce(&mut T, Member)) -> bool {
        let mut table = self.table.lock();
        let Table { state, members, .. } = &mut *table;
        // A member that joined with a later incarnation registered again
        // after this removal's registration: the removal is stale.
        match members.get(&removal.id) {
            Some(member) if member.incarnation <= removal.incarnation => {
                let member = *member;
                members.remove(&removal.id);
                leave(state, member);
                true
            }
            _ => false,
        }
    }

    /// Retire every member, in one critical section: no push set from
    /// [`update`](Self::update) or [`update_global`](Self::update_global)
    /// includes it from then on, and no lease of it writes. Their `leave`
    /// waits in a pending list for [`clear`](Self::clear). See the rules
    /// above for when to call it.
    pub fn retire(&self) {
        let mut table = self.table.lock();
        let Table {
            members, retired, ..
        } = &mut *table;
        retired.extend(members.drain().map(|(_, member)| member));
        retired.sort_by_key(|member| member.id.as_u128());
    }

    /// [`Retire`](Self::retire) every member, then run `leave` for each
    /// retired member, one at a time, in the same critical section.
    ///
    /// A member leaves the pending list only after its `leave` returns. So
    /// if a `leave` panics, that member and the rest stay pending, still
    /// retired, and the next `clear` runs `leave` for them, again for the
    /// one that panicked. Delivery is best-effort; retiring is not.
    pub fn clear(&self, mut leave: impl FnMut(&mut T, Member)) {
        self.retire();
        let mut table = self.table.lock();
        let Table { state, retired, .. } = &mut *table;
        while let Some(&member) = retired.first() {
            leave(state, member);
            retired.remove(0);
        }
    }

    /// An owner-scoped write: change the state with `update`, and take the
    /// members to push to, in one critical section.
    ///
    /// It applies only if `auth.owner` is a member and `auth.lease.epoch`
    /// is the epoch it joined with, checked in that same critical section.
    /// Otherwise it answers 409 `conflict` and runs nothing: a route that
    /// authorized before the owner registered again holds stale authority.
    /// (A 409, not a 401 or a 404, so the client keeps its registration.)
    pub fn update<R>(
        &self,
        auth: &Authorized,
        update: impl FnOnce(&mut T) -> R,
    ) -> Result<Update<R>, HubError> {
        let mut table = self.table.lock();
        let Table { state, members, .. } = &mut *table;
        // The fence: the lease must be the registration that joined, read
        // under the lock of the write, not before it.
        if members
            .get(&auth.owner)
            .is_none_or(|member| member.epoch != auth.lease.epoch)
        {
            return Err(HubError::new(
                ErrorCode::Conflict,
                format!(
                    "{} is not a member under this registration; it registered again, \
                     left, or never opted in",
                    auth.owner
                ),
            ));
        }
        let value = update(state);
        let push_to = members.values().copied().collect();
        drop(table);
        Ok(Update {
            value,
            push_to: sorted(push_to),
        })
    }

    /// A write by a writer that is not a member, such as an operator's
    /// route or a change the hub makes itself: change the state with
    /// `update`, and take the members to push to, in one critical section.
    ///
    /// No lease fences it, because no member owns it. An owner-scoped
    /// write must use [`update`](Self::update): a stale lease would pass
    /// here.
    pub fn update_global<R>(&self, update: impl FnOnce(&mut T) -> R) -> Update<R> {
        let mut table = self.table.lock();
        let Table { state, members, .. } = &mut *table;
        let value = update(state);
        let push_to = members.values().copied().collect();
        drop(table);
        Update {
            value,
            push_to: sorted(push_to),
        }
    }

    /// Read the state and the members in one critical section.
    pub fn read<R>(&self, read: impl FnOnce(&T, &MemberSet<'_>) -> R) -> R {
        let table = self.table.lock();
        read(
            &table.state,
            &MemberSet {
                members: &table.members,
            },
        )
    }

    /// The members, sorted by id.
    pub fn members(&self) -> Vec<Member> {
        let members = self.table.lock().members.values().copied().collect();
        sorted(members)
    }

    /// `owner`'s membership, if it is a member.
    pub fn member(&self, owner: InstanceId) -> Option<Member> {
        self.table.lock().members.get(&owner).copied()
    }
}

fn sorted(mut members: Vec<Member>) -> Vec<Member> {
    members.sort_by_key(|member| member.id.as_u128());
    members
}

/// The members, as [`Members::read`] sees them.
pub struct MemberSet<'a> {
    members: &'a HashMap<InstanceId, Member>,
}

impl MemberSet<'_> {
    /// `owner`'s membership, if it is a member.
    pub fn get(&self, owner: InstanceId) -> Option<Member> {
        self.members.get(&owner).copied()
    }

    /// How many members there are.
    pub fn len(&self) -> usize {
        self.members.len()
    }

    /// Whether there are none.
    pub fn is_empty(&self) -> bool {
        self.members.is_empty()
    }

    /// The members, in no order.
    pub fn iter(&self) -> impl Iterator<Item = Member> + '_ {
        self.members.values().copied()
    }
}

/// The payload type of member extension `E`.
type Registration<E> = <<E as MemberExtension>::Protocol as ExtensionProtocol>::Registration;

/// The reply type of member extension `E`.
type Reply<E> = <<E as MemberExtension>::Protocol as ExtensionProtocol>::Reply;

/// An extension that keeps a set of members and shares state with them.
///
/// Every `MemberExtension` is an [`Extension`] through a blanket impl, so
/// [`HubBuilder::extension`](crate::HubBuilder::extension) takes it, by
/// value or in an `Arc`. You write [`check`](Self::check),
/// [`joined`](Self::joined) and [`left`](Self::left); the blanket impl
/// runs them through [`members`](Self::members):
///
/// - A registrant that opts in joins: `joined` runs, and its result is the
///   reply. A registrant that does not opt in never reaches `joined`, and
///   gets no reply. If it was a member, it leaves: `left` runs.
/// - A member that registers again leaves and joins again in one critical
///   section: `left`, then `joined`.
/// - A removal runs `left` once. A removal that names an older incarnation
///   than the one that joined, or that comes a second time, is ignored.
/// - A hub starts and ends with no members. Before your
///   [`shutdown`](Self::shutdown), the hub's `shutdown` retires every
///   member at once: no push and no lease write sees it from then on. After
///   your `shutdown`, it runs `left` for each, one at a time. If a `left`
///   panics, or the hub stops waiting for `shutdown`, the rest stay
///   pending, and the next hub's `attach` runs their `left` before your
///   [`attach`](Self::attach). `left` can then run twice for an owner whose
///   first `left` panicked.
///
/// # Ordering
///
/// `joined` runs under the [`Members`] lock, in the critical section that
/// adds the member, so make the reply from the state it gets.
/// [`Members::update`] and [`Members::update_global`] change the state and
/// return the members to push to under the same lock. An update that runs beside a registration then
/// either runs before the commit, and the reply carries the new state, or
/// includes the new member in its push set. The member cannot miss it.
/// A push can still reach the member before its register answer does, so
/// give the reply and each push a version. Within one registration keep
/// the highest; a new registration's reply replaces what the member held;
/// a reply or a push for another registration changes nothing.
///
/// # Fencing
///
/// An owner-scoped write from a route goes through [`Members::update`] with
/// the route's [`Authorized`]. It applies only under the epoch the owner
/// joined with, checked under the lock with the write, so a request that
/// authorized before the owner registered again is refused with 409. A
/// writer that is not a member, such as an operator's route, uses
/// [`Members::update_global`], which no lease fences.
///
/// The full [`Extension`] remains for an extension that must hide or revoke
/// in `prepare`. velo-hub can have only this one blanket helper.
///
/// # Example
///
/// Members share a versioned config. A registrant gets the current config
/// in its reply. A member's `POST` changes it, and the route pushes the new
/// config to the members that `update` returns.
///
/// ```
/// use std::sync::Arc;
///
/// use velo_hub::axum::extract::State;
/// use velo_hub::axum::routing::post;
/// use velo_hub::axum::Router;
/// use velo_hub::protocol::ExtensionProtocol;
/// use velo_hub::velo::InstanceId;
/// use velo_hub::{Authorized, HubError, HubJson, MemberExtension, Members};
///
/// #[derive(Clone, Default, serde::Serialize, serde::Deserialize)]
/// pub struct Versioned {
///     pub version: u64,
///     pub config: String,
/// }
///
/// pub struct EngineConfigProtocol;
///
/// impl ExtensionProtocol for EngineConfigProtocol {
///     const NAME: &'static str = "engine-config";
///     type Registration = ();
///     type Reply = Versioned;
/// }
///
/// #[derive(Default)]
/// pub struct EngineConfig {
///     members: Members<Versioned>,
/// }
///
/// impl MemberExtension for EngineConfig {
///     type Protocol = EngineConfigProtocol;
///     type State = Versioned;
///
///     fn members(&self) -> &Members<Versioned> {
///         &self.members
///     }
///
///     fn joined(&self, state: &mut Versioned, _owner: InstanceId, _payload: ()) -> Option<Versioned> {
///         Some(state.clone())
///     }
///
///     fn control_routes(self: Arc<Self>) -> Router {
///         Router::new()
///             .route("/instances/{instance_id}/config", post(set))
///             .with_state(self)
///     }
/// }
///
/// async fn set(
///     State(ext): State<Arc<EngineConfig>>,
///     auth: Authorized,
///     HubJson(config): HubJson<String>,
/// ) -> Result<(), HubError> {
///     let update = ext.members().update(&auth, |state| {
///         state.version += 1;
///         state.config = config;
///         state.clone()
///     })?;
///     for member in &update.push_to {
///         // Push `update.value` to `member.id`, after the lock.
///         let _ = (member.id, &update.value);
///     }
///     Ok(())
/// }
///
/// // The hub takes it like any extension.
/// let _ = velo_hub::Hub::builder(Default::default()).extension(EngineConfig::default());
/// ```
pub trait MemberExtension: Send + Sync + 'static {
    /// The wire contract. See [`Extension::Protocol`].
    type Protocol: ExtensionProtocol;

    /// The state the members share: what the reply and each push carry.
    type State: Send + 'static;

    /// The member table that the blanket impl joins, removes and fences
    /// through.
    fn members(&self) -> &Members<Self::State>;

    /// Hub-side extensions this one needs. See [`Extension::requires`].
    fn requires() -> &'static [&'static str] {
        &[]
    }

    /// Extensions a registrant must also opt into. See
    /// [`Extension::registration_requires`].
    fn registration_requires() -> &'static [&'static str] {
        &[]
    }

    /// See [`Extension::attach`].
    fn attach(&self, _ctx: &AttachContext<'_>) -> impl Future<Output = anyhow::Result<()>> + Send {
        async { Ok(()) }
    }

    /// See [`Extension::start`].
    fn start(&self, _ctx: &StartContext<'_>) -> impl Future<Output = anyhow::Result<()>> + Send {
        async { Ok(()) }
    }

    /// See [`Extension::shutdown`].
    fn shutdown(&self) -> impl Future<Output = ()> + Send {
        async {}
    }

    /// See [`Extension::public_routes`].
    fn public_routes(self: Arc<Self>) -> Router {
        Router::new()
    }

    /// See [`Extension::control_routes`].
    fn control_routes(self: Arc<Self>) -> Router {
        Router::new()
    }

    /// See [`Extension::descriptor`].
    fn descriptor(&self) -> serde_json::Value {
        serde_json::Value::Null
    }

    /// Reject a registration before the hub takes its lock. Runs for every
    /// registrant, so it can refuse one that did not opt in. See
    /// [`Extension::admit`].
    fn admit(
        &self,
        _view: &RegistrationView<'_>,
        _payload: Option<&Registration<Self>>,
    ) -> Result<(), Rejection> {
        Ok(())
    }

    /// Check an opted-in payload under the registration lock, before the
    /// store write. Runs only for a registrant that opted in.
    ///
    /// [`admit`](Self::admit) and `check` are the only hooks that can refuse
    /// a registrant. [`joined`](Self::joined) cannot: the member joins
    /// whatever it returns. A check of the state with [`Members::read`] sees one point
    /// in time. An update does not take the registration lock, so it can
    /// change the state before the commit. A rule on the state that must
    /// still hold at the commit needs the full [`Extension`], whose `Staged`
    /// holds that state still from `prepare` to `commit`.
    fn check(&self, _txn: &Txn<'_>, _payload: &Registration<Self>) -> Result<(), Rejection> {
        Ok(())
    }

    /// `owner` joined with `payload`. Runs under the [`Members`] lock, after
    /// the member is added; record what the owner brings in `state`, and
    /// return the reply from `state`. It cannot refuse: `None` sends no
    /// reply, and the owner is still a member that updates push to. Must not
    /// block or call back into [`members`](Self::members).
    fn joined(
        &self,
        state: &mut Self::State,
        owner: InstanceId,
        payload: Registration<Self>,
    ) -> Option<Reply<Self>>;

    /// `owner` left. Runs under the [`Members`] lock, after the member is
    /// removed; drop what the owner brought from `state`. Must not block or
    /// call back into [`members`](Self::members).
    fn left(&self, _state: &mut Self::State, _owner: InstanceId) {}
}

impl<E: MemberExtension> Extension for E {
    type Protocol = E::Protocol;
    /// The decoded payload, `None` when the registrant did not opt in.
    /// It holds no hidden state, so dropping it undoes nothing.
    type Staged = Option<Registration<E>>;

    fn requires() -> &'static [&'static str] {
        <E as MemberExtension>::requires()
    }

    fn registration_requires() -> &'static [&'static str] {
        <E as MemberExtension>::registration_requires()
    }

    async fn attach(&self, ctx: &AttachContext<'_>) -> anyhow::Result<()> {
        // A new hub has no registrations. Deliver the `left` an earlier hub
        // left pending, and retire any member it left. Attach is the first
        // hook a hub runs.
        self.members()
            .clear(|state, member| self.left(state, member.id));
        MemberExtension::attach(self, ctx).await
    }

    async fn start(&self, ctx: &StartContext<'_>) -> anyhow::Result<()> {
        // Inside the future, so a panic while the extension builds its own
        // start future happens while the hub polls it, under its catch.
        MemberExtension::start(self, ctx).await
    }

    async fn shutdown(&self) {
        // A stopped hub holds no registrations. Retire first, so that no
        // push or lease write sees the members even if the hub drops this
        // future at its timeout or a `left` below panics.
        self.members().retire();
        MemberExtension::shutdown(self).await;
        self.members()
            .clear(|state, member| self.left(state, member.id));
    }

    fn public_routes(self: Arc<Self>) -> Router {
        MemberExtension::public_routes(self)
    }

    fn control_routes(self: Arc<Self>) -> Router {
        MemberExtension::control_routes(self)
    }

    fn descriptor(&self) -> serde_json::Value {
        MemberExtension::descriptor(self)
    }

    fn admit(
        &self,
        view: &RegistrationView<'_>,
        payload: Option<&Registration<E>>,
    ) -> Result<(), Rejection> {
        MemberExtension::admit(self, view, payload)
    }

    async fn prepare(
        &self,
        txn: &Txn<'_>,
        payload: Option<Registration<E>>,
    ) -> Result<Option<Registration<E>>, Rejection> {
        if let Some(payload) = &payload {
            self.check(txn, payload)?;
        }
        Ok(payload)
    }

    fn commit(
        &self,
        staged: Option<Registration<E>>,
        registration: &Committed<'_>,
    ) -> Option<Reply<E>> {
        let owner = registration.owner;
        match staged {
            // A member that registers again leaves and joins again, in one
            // critical section, so `joined` never sees what it had before.
            Some(payload) => self.members().join(registration, |state, previous| {
                if previous.is_some() {
                    self.left(state, owner);
                }
                self.joined(state, owner, payload)
            }),
            None => {
                self.members()
                    .leave(owner, |state, _| self.left(state, owner));
                None
            }
        }
    }

    fn on_removed(&self, removal: Removal) {
        self.members()
            .remove(removal, |state, _| self.left(state, removal.id));
    }
}
