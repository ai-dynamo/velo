// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! `Members<T>` and `MemberExtension`, from a downstream crate.
//!
//! `Config` below is the shape the type is for: members share one value,
//! a registrant learns it in its reply, and an update pushes it to the
//! members. The reply's guarantee is that a member never misses an update:
//! the update either lands in the reply or pushes to the new member. That
//! holds only because `Members` adds the member and reads the reply under
//! the lock under which `update` changes the value and takes its push set.
//! The hub's registration lock does not cover an update route.

mod common;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use common::*;
use parking_lot::Mutex;
use velo_hub::axum::extract::State;
use velo_hub::axum::routing::post;
use velo_hub::axum::{Json, Router};
use velo_hub::protocol::{
    CREDENTIAL_HEADER, Credential, ErrorCode, ExtensionProtocol, HubId, RegisterResponse,
    RegistrationEpoch, extension_root,
};
use velo_hub::store::testing::{FaultStore, Gate};
use velo_hub::store::{Incarnation, Removal};
use velo_hub::velo::{InstanceId, PeerInfo};
use velo_hub::{
    Authorized, Committed, DEFAULT_SHUTDOWN_TIMEOUT, Extension, Hub, HubError, Lease,
    MemberExtension, Members, Txn,
};

// ---- the extension under test ---------------------------------------------

pub struct ConfigProtocol;

impl ExtensionProtocol for ConfigProtocol {
    const NAME: &'static str = "config";
    type Registration = ();
    /// The value at the moment the registrant joined.
    type Reply = u64;
}

#[derive(Default)]
struct ConfigState {
    value: u64,
    joins: usize,
    lefts: usize,
    /// Each join, leave and update, in lock order.
    log: Vec<String>,
}

/// Two one-shot signals, each waited on with a deadline, so a join that
/// never comes fails the test instead of hanging it.
struct JoinPause {
    entered: std::sync::mpsc::Sender<()>,
    proceed: std::sync::mpsc::Receiver<()>,
}

const JOIN_PAUSE_DEADLINE: Duration = Duration::from_secs(10);

#[derive(Default)]
struct Config {
    members: Members<ConfigState>,
    pause_next_attach: Mutex<Option<Arc<Gate>>>,
    panic_after_next_left: Mutex<bool>,
    /// Every `left` for this owner panics.
    panic_in_every_left_for: Mutex<Option<InstanceId>>,
    panic_before_start_future: bool,
    stall_next_shutdown: Mutex<bool>,
    /// The next `shutdown` of the extension waits here, after the blanket
    /// impl retired the members and before it runs their `left`.
    pause_next_shutdown: Mutex<Option<Arc<Gate>>>,
    /// The next `joined` signals here, inside the critical section that
    /// adds the member, and waits for the test to start an update while it
    /// is held.
    pause_next_join: Mutex<Option<JoinPause>>,
}

impl Config {
    fn set(&self, auth: &Authorized, value: u64) -> Result<velo_hub::Update<()>, HubError> {
        self.members.update(auth, |state| {
            state.value = value;
            state.log.push(format!("update {value}"));
        })
    }

    fn log(&self) -> Vec<String> {
        self.members.read(|state, _| state.log.clone())
    }

    fn counts(&self) -> (usize, usize) {
        self.members.read(|state, _| (state.joins, state.lefts))
    }
}

impl MemberExtension for Config {
    type Protocol = ConfigProtocol;
    type State = ConfigState;

    fn members(&self) -> &Members<ConfigState> {
        &self.members
    }

    async fn attach(&self, _: &velo_hub::AttachContext<'_>) -> anyhow::Result<()> {
        let gate = self.pause_next_attach.lock().take();
        if let Some(gate) = gate {
            gate.pass().await;
        }
        Ok(())
    }

    fn start(
        &self,
        _: &velo_hub::StartContext<'_>,
    ) -> impl Future<Output = anyhow::Result<()>> + Send {
        assert!(
            !self.panic_before_start_future,
            "injected eager start failure"
        );
        std::future::ready(Ok(()))
    }

    async fn shutdown(&self) {
        let gate = self.pause_next_shutdown.lock().take();
        if let Some(gate) = gate {
            gate.pass().await;
        }
        if std::mem::take(&mut *self.stall_next_shutdown.lock()) {
            std::future::pending::<()>().await;
        }
    }

    fn joined(&self, state: &mut ConfigState, owner: InstanceId, _payload: ()) -> Option<u64> {
        state.joins += 1;
        state.log.push(format!("join {owner}"));
        if let Some(pause) = self.pause_next_join.lock().take() {
            // A worker thread blocked in a plain wait can strand a task in
            // its LIFO slot, where no other worker takes it.
            tokio::task::block_in_place(|| {
                pause.entered.send(()).unwrap();
                pause
                    .proceed
                    .recv_timeout(JOIN_PAUSE_DEADLINE)
                    .expect("the update never started");
            });
        }
        Some(state.value)
    }

    fn left(&self, state: &mut ConfigState, owner: InstanceId) {
        state.lefts += 1;
        state.log.push(format!("leave {owner}"));
        if std::mem::take(&mut *self.panic_after_next_left.lock()) {
            panic!("injected failure after cleaning up one member");
        }
        if *self.panic_in_every_left_for.lock() == Some(owner) {
            panic!("injected failure in every left for {owner}");
        }
    }

    fn control_routes(self: Arc<Self>) -> Router {
        Router::new()
            .route(
                "/instances/{instance_id}/value",
                post(
                    |State(config): State<Arc<Config>>,
                     auth: Authorized,
                     Json(value): Json<u64>| async move {
                        let update = config.set(&auth, value)?;
                        let ids: Vec<InstanceId> =
                            update.push_to.iter().map(|member| member.id).collect();
                        Ok::<_, HubError>(Json(ids))
                    },
                ),
            )
            .with_state(self)
    }
}

// ---- helpers --------------------------------------------------------------

async fn config_hub(config: Arc<Config>) -> (Arc<FaultStore>, Hub) {
    let store = Arc::new(FaultStore::default());
    let hub = builder()
        .store(store.clone())
        .extension(config)
        .serve()
        .await
        .unwrap();
    (store, hub)
}

/// Register `peer`, opted into `config`.
async fn join(hub: &Hub, peer: &PeerInfo, credential: Option<&Credential>) -> RegisterResponse {
    register(
        hub,
        &request_with(peer, &[(ConfigProtocol::NAME, serde_json::Value::Null)]),
        credential,
    )
    .await
}

fn reply(response: &RegisterResponse) -> Option<u64> {
    response
        .extensions
        .get(ConfigProtocol::NAME)
        .map(|value| serde_json::from_str(value.get()).unwrap())
}

fn authorized(hub: &Hub, owner: InstanceId, response: &RegisterResponse) -> Authorized {
    let lease = hub
        .authority()
        .authorize(owner, Some(&response.credential))
        .unwrap();
    Authorized { owner, lease }
}

/// Commit a registration of `owner` straight through the `Extension`
/// impl, as the hub does under its lock.
fn commit(
    config: &Config,
    owner: InstanceId,
    incarnation: u64,
    opted_in: bool,
) -> (Lease, Option<u64>) {
    let peer = make_peer();
    let epoch = RegistrationEpoch::new();
    let incarnation = Incarnation::from_u64(incarnation);
    let previous = config.members.member(owner).map(|member| Lease {
        incarnation: member.incarnation,
        epoch: member.epoch,
    });
    let mut extensions = BTreeMap::new();
    if opted_in {
        extensions.insert(ConfigProtocol::NAME.to_string(), serde_json::Value::Null);
    }
    let reply = Extension::commit(
        config,
        opted_in.then_some(()),
        &Committed {
            owner,
            peer: &peer,
            incarnation,
            epoch,
            previous,
            extensions: &extensions,
            // No test that commits this way attached a hub, and before any
            // hub attached every registration joins.
            hub_id: HubId::new(),
        },
    );
    (Lease { incarnation, epoch }, reply)
}

// ---- ordering -------------------------------------------------------------

/// An update that runs beside a registration either runs before the
/// commit, and the reply carries the new value, or includes the new member
/// in its push set. The test forces each order with a barrier, and holds
/// the two calls in flight together each time:
///
/// 1. The update waits on a barrier that `joined` releases from inside the
///    critical section that adds the member. The update then runs into the
///    held lock: it must see the new member, and the reply is the old value.
/// 2. The registration stops before its store write, ahead of the commit.
///    The update releases it from inside its own critical section, so the
///    commit runs into the held lock: the update's push set lacks the new
///    member, and the reply must carry the new value.
///
/// A `Members` that made the reply in one critical section and added the
/// member in a second one fails order 1 in about 1 run of 5: the update
/// takes the lock between the two, so it misses the member that got the
/// old value. A `Members` that took the push set and then changed the
/// value in a second critical section would miss a member the same way.
/// No test can hold a commit inside that gap. What rules it out is the
/// shape of `update`: its closure runs inside the lock that takes the
/// push set.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_update_beside_a_registration_reaches_the_new_member() {
    let config = Arc::new(Config::default());
    let (store, hub) = config_hub(config.clone()).await;
    let writer = make_peer();
    let response = join(&hub, &writer, None).await;
    assert_eq!(reply(&response), Some(0));
    let auth = authorized(&hub, writer.instance_id(), &response);

    // 1. The update meets the join's critical section.
    let (entered_tx, entered) = std::sync::mpsc::channel();
    let (proceed, proceed_rx) = std::sync::mpsc::channel();
    *config.pause_next_join.lock() = Some(JoinPause {
        entered: entered_tx,
        proceed: proceed_rx,
    });
    let updater = tokio::task::spawn_blocking({
        let config = config.clone();
        move || {
            entered
                .recv_timeout(JOIN_PAUSE_DEADLINE)
                .expect("joined never ran");
            proceed.send(()).unwrap();
            config.set(&auth, 1).unwrap()
        }
    });
    let early = make_peer();
    let early_reply = reply(&join(&hub, &early, None).await);
    let update = updater.await.unwrap();
    let pushed: Vec<InstanceId> = update.push_to.iter().map(|member| member.id).collect();
    assert_eq!(
        config.log()[1..],
        [
            format!("join {}", early.instance_id()),
            "update 1".to_string()
        ],
        "the update ran after the join"
    );
    assert_eq!(early_reply, Some(0), "the join replied before the update");
    assert!(
        pushed.contains(&early.instance_id()),
        "an update after the join must push to the new member: {pushed:?}"
    );

    // 2. The commit meets the update's critical section.
    let late = make_peer();
    let gate = store.gate_next_put();
    let registration = tokio::spawn({
        let hub_url = control(&hub, "");
        let late = late.clone();
        async move {
            let body = request_with(&late, &[(ConfigProtocol::NAME, serde_json::Value::Null)]);
            let response = http()
                .post(format!("{hub_url}{}", velo_hub::protocol::paths::INSTANCES))
                .json(&body)
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), 200);
            response.json::<RegisterResponse>().await.unwrap()
        }
    });
    gate.entered().await;
    let update = config
        .members
        .update(&auth, |state| {
            state.value = 2;
            state.log.push("update 2".to_string());
            gate.release();
        })
        .unwrap();
    let late_reply = reply(&registration.await.unwrap());
    let pushed: Vec<InstanceId> = update.push_to.iter().map(|member| member.id).collect();
    assert_eq!(
        config.log()[3..],
        [
            "update 2".to_string(),
            format!("join {}", late.instance_id())
        ],
        "the update ran before the commit"
    );
    assert!(
        !pushed.contains(&late.instance_id()),
        "the update ran before the member joined: {pushed:?}"
    );
    assert_eq!(
        late_reply,
        Some(2),
        "an update before the commit must be in the reply"
    );

    hub.shutdown().await.unwrap();
}

// ---- fencing --------------------------------------------------------------

/// `on_removed` can name an incarnation older than the one that joined
/// (a removal of the previous registration that arrives after the owner
/// registered again), and can arrive twice. Both are ignored: the later
/// registration stays, and `left` runs once per member.
#[test]
fn a_stale_or_repeated_removal_is_ignored() {
    let config = Config::default();
    let owner = InstanceId::new_v4();
    commit(&config, owner, 1, true);
    commit(&config, owner, 2, true);
    // A re-registration leaves and joins again.
    assert_eq!(config.counts(), (2, 1));

    Extension::on_removed(
        &config,
        Removal {
            id: owner,
            incarnation: Incarnation::from_u64(1),
        },
        HubId::new(),
    );
    assert_eq!(
        config.members.member(owner).map(|m| m.incarnation),
        Some(Incarnation::from_u64(2)),
        "a removal of an older incarnation removed the later one"
    );
    assert_eq!(config.counts(), (2, 1));

    let removal = Removal {
        id: owner,
        incarnation: Incarnation::from_u64(2),
    };
    Extension::on_removed(&config, removal, HubId::new());
    assert_eq!(config.members.member(owner), None);
    assert_eq!(config.counts(), (2, 2));
    Extension::on_removed(&config, removal, HubId::new());
    assert_eq!(config.counts(), (2, 2), "a second delivery ran left again");
}

/// A route authorizes, then pauses; the owner registers again, so its
/// epoch moves from A to B; the route then writes with the lease of A. The
/// write must be refused with 409 and change nothing, because `update`
/// checks the lease against the epoch the owner joined with under the lock
/// of the write. Recording the epoch without that check would let the
/// stale write through. A writer that is not a member is refused the same
/// way.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_update_under_a_stale_lease_is_refused() {
    let config = Arc::new(Config::default());
    let (_store, hub) = config_hub(config.clone()).await;
    let owner = make_peer();
    let first = join(&hub, &owner, None).await;
    let stale = authorized(&hub, owner.instance_id(), &first);

    let second = join(&hub, &owner, Some(&first.credential)).await;
    let current = authorized(&hub, owner.instance_id(), &second);
    assert_ne!(stale.lease.epoch, current.lease.epoch);

    let error = config.set(&stale, 7).unwrap_err();
    assert_eq!(error.code(), ErrorCode::Conflict);
    assert_eq!(config.members.read(|state, _| state.value), 0);

    let update = config.set(&current, 7).unwrap();
    assert_eq!(config.members.read(|state, _| state.value), 7);
    assert_eq!(
        update
            .push_to
            .iter()
            .map(|member| member.id)
            .collect::<Vec<_>>(),
        [owner.instance_id()]
    );

    // Registered, but not a member.
    let outsider = make_peer();
    let response = register_plain(&hub, &outsider, None).await;
    let error = config
        .set(&authorized(&hub, outsider.instance_id(), &response), 8)
        .unwrap_err();
    assert_eq!(error.code(), ErrorCode::Conflict);
    assert_eq!(config.members.read(|state, _| state.value), 7);

    hub.shutdown().await.unwrap();
}

/// A writer that is not a member, such as an operator's route, changes the
/// value with `update_global`, which no lease fences. Its push set is every
/// current member and no other registrant, and a registrant that joins
/// after it gets the new value in its reply.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_global_update_pushes_to_every_member_and_reaches_later_replies() {
    let config = Arc::new(Config::default());
    let (_store, hub) = config_hub(config.clone()).await;
    let first = make_peer();
    let second = make_peer();
    join(&hub, &first, None).await;
    join(&hub, &second, None).await;
    // Registered, but not a member.
    register_plain(&hub, &make_peer(), None).await;

    let update = config.members.update_global(|state| {
        state.value = 9;
        state.log.push("update 9".to_string());
    });
    let mut members = vec![first.instance_id(), second.instance_id()];
    members.sort_by_key(|id| id.as_u128());
    assert_eq!(
        update
            .push_to
            .iter()
            .map(|member| member.id)
            .collect::<Vec<_>>(),
        members
    );

    let late = make_peer();
    assert_eq!(reply(&join(&hub, &late, None).await), Some(9));

    hub.shutdown().await.unwrap();
}

// ---- opt-out --------------------------------------------------------------

/// A registrant that did not opt in never reaches `joined`, and `commit`
/// returns no reply for it, even before the hub strips replies for
/// registrants that did not opt in. A member that registers again without
/// opting in leaves.
#[tokio::test]
async fn a_registrant_that_did_not_opt_in_never_joins() {
    let config = Config::default();
    let owner = InstanceId::new_v4();
    let peer = make_peer();
    let extensions = BTreeMap::new();
    let txn = Txn {
        owner,
        peer: &peer,
        epoch: RegistrationEpoch::new(),
        previous: None,
        extensions: &extensions,
    };
    let staged = Extension::prepare(&config, &txn, None).await.unwrap();
    assert!(staged.is_none());
    let (_, reply) = commit(&config, owner, 1, false);
    assert_eq!(reply, None);
    assert_eq!(config.counts(), (0, 0));
    assert!(config.members.members().is_empty());

    let (_, reply) = commit(&config, owner, 2, true);
    assert_eq!(reply, Some(0));
    let (_, reply) = commit(&config, owner, 3, false);
    assert_eq!(reply, None);
    assert_eq!(config.counts(), (1, 1));
    assert!(config.members.members().is_empty());
}

/// Through a hub: the answer to a registrant that did not opt in has no
/// reply from the extension, and the registrant is not a member.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_hub_registrant_that_did_not_opt_in_gets_no_reply() {
    let config = Arc::new(Config::default());
    let (_store, hub) = config_hub(config.clone()).await;
    let response = register_plain(&hub, &make_peer(), None).await;
    assert_eq!(reply(&response), None);
    assert!(config.members.members().is_empty());
    assert_eq!(config.counts(), (0, 0));
    hub.shutdown().await.unwrap();
}

// ---- a downstream type ----------------------------------------------------

/// A type in this crate implements `MemberExtension` and the hub takes it
/// by value or in an `Arc`, with no type named at the call. Its control
/// route updates through `Members::update` with the route's `Authorized`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_downstream_member_extension_is_added_by_value_or_in_an_arc() {
    let by_value = builder()
        .extension(Config::default())
        .serve()
        .await
        .unwrap();
    assert!(by_value.extension::<Config>().is_some());
    by_value.shutdown().await.unwrap();

    let config = Arc::new(Config::default());
    let hub = builder().extension(config.clone()).serve().await.unwrap();
    assert!(Arc::ptr_eq(&hub.extension::<Config>().unwrap(), &config));

    let peer = make_peer();
    let response = join(&hub, &peer, None).await;
    let pushed: Vec<InstanceId> = http()
        .post(control(
            &hub,
            &format!(
                "{}/instances/{}/value",
                extension_root(ConfigProtocol::NAME),
                peer.instance_id()
            ),
        ))
        .header(CREDENTIAL_HEADER, response.credential.to_header_value())
        .json(&5u64)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(pushed, [peer.instance_id()]);
    assert_eq!(config.members.read(|state, _| state.value), 5);
    hub.shutdown().await.unwrap();
}

/// One extension instance can run in a second hub after the first stops.
/// The second hub holds none of the first hub's registrations, so it must
/// start with no members: an update before any registration pushes to
/// nobody, and a lease from the first hub, which the second hub's authority
/// refuses, must not write through `update` either.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_new_hub_starts_without_the_previous_hubs_members() {
    let config = Arc::new(Config::default());
    let (_, first) = config_hub(config.clone()).await;
    let owner = make_peer();
    let joined = join(&first, &owner, None).await;
    let old_auth = authorized(&first, owner.instance_id(), &joined);
    first.shutdown().await.unwrap();
    drop(first);

    let (_, second) = config_hub(config.clone()).await;
    assert!(
        second
            .authority()
            .authorize(owner.instance_id(), Some(&joined.credential))
            .is_err()
    );
    let pushed = config
        .members
        .update_global(|state| state.value = 1)
        .push_to;
    let old_write = config.set(&old_auth, 2);
    let value = config.members.read(|state, _| state.value);
    second.shutdown().await.unwrap();

    assert_eq!(
        (pushed.len(), old_write.err().map(|e| e.code()), value),
        (0, Some(ErrorCode::Conflict), 1)
    );
}

/// `check` sees the state at one point in time. An update does not take the
/// registration lock, so it can change the state between `check` and the
/// commit: here registration closes after `check` let the registrant in.
/// `joined` sees the closed state, but cannot refuse: it returns `None`,
/// and the registrant is still a member that the next update pushes to. A
/// rule on the state that must hold at the commit needs the full
/// `Extension`, whose `Staged` holds that state still.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_check_sees_one_point_in_time_and_joined_cannot_refuse() {
    #[derive(Default)]
    struct GatedConfig {
        members: Members<bool>,
        joined_while_closed: Mutex<Vec<InstanceId>>,
    }

    impl MemberExtension for GatedConfig {
        type Protocol = ConfigProtocol;
        type State = bool;

        fn members(&self) -> &Members<bool> {
            &self.members
        }

        fn check(&self, _: &Txn<'_>, _: &()) -> Result<(), velo_hub::Rejection> {
            self.members.read(|closed, _| {
                if *closed {
                    Err(velo_hub::Rejection::conflict("registration closed"))
                } else {
                    Ok(())
                }
            })
        }

        fn joined(&self, closed: &mut bool, owner: InstanceId, _: ()) -> Option<u64> {
            if *closed {
                self.joined_while_closed.lock().push(owner);
                return None;
            }
            Some(0)
        }
    }

    let ext = Arc::new(GatedConfig::default());
    let store = Arc::new(FaultStore::default());
    let hub = builder()
        .store(store.clone())
        .extension(ext.clone())
        .serve()
        .await
        .unwrap();
    let gate = store.gate_next_put();
    let request = request_with(
        &make_peer(),
        &[(ConfigProtocol::NAME, serde_json::Value::Null)],
    );
    let close_registration = async {
        gate.entered().await;
        ext.members.update_global(|closed| *closed = true);
        gate.release();
    };
    let (response, ()) = tokio::join!(post_register(&hub, &request, None), close_registration);
    // Registration is closed now, so `check` refuses the next registrant.
    let late = request_with(
        &make_peer(),
        &[(ConfigProtocol::NAME, serde_json::Value::Null)],
    );
    let late_status = post_register(&hub, &late, None).await.status();
    let recipients = ext.members.update_global(|_| ()).push_to.len();
    hub.shutdown().await.unwrap();
    assert_eq!(response.status(), 200, "joined cannot refuse");
    assert_eq!(
        ext.joined_while_closed.lock().len(),
        1,
        "joined must see the state that changed after check"
    );
    assert_eq!(
        late_status, 409,
        "check refuses once registration is closed"
    );
    assert_eq!(
        recipients, 1,
        "a registrant that passed check is a member, and the refused one is not"
    );
}

/// The members of an earlier hub must be gone before any code of the new
/// hub runs, not only before it serves. Here a write runs while the new
/// hub's `attach` is held: a global update must push to nobody, a lease
/// from the earlier hub must be refused, and the first registrant must get
/// the value the global update set.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_old_lease_cannot_change_the_new_hubs_first_reply_during_attach() {
    let ext = Arc::new(Config::default());
    let (_, first) = config_hub(ext.clone()).await;
    let owner = make_peer();
    let registered = join(&first, &owner, None).await;
    let old_auth = authorized(&first, owner.instance_id(), &registered);
    first.shutdown().await.unwrap();
    drop(first);

    let gate = Arc::new(Gate::default());
    *ext.pause_next_attach.lock() = Some(gate.clone());
    let delayed_write = async {
        gate.entered().await;
        let recipients = ext.members.update_global(|state| state.value = 1).push_to;
        let old_write = ext.set(&old_auth, 7);
        gate.release();
        (recipients.len(), old_write.err().map(|error| error.code()))
    };
    let ((_, second), (recipients, error)) = tokio::join!(config_hub(ext.clone()), delayed_write);
    let first_reply = reply(&join(&second, &make_peer(), None).await);
    second.shutdown().await.unwrap();
    assert_eq!(
        (recipients, error, first_reply),
        (0, Some(ErrorCode::Conflict), Some(1))
    );
}

/// A stopped hub's members must go at its shutdown, not at the next hub's
/// attach. The replacement hub writes its pinned store entry before it
/// attaches extensions; a write held there must push to nobody, a lease
/// from the stopped hub must be refused, and the first registrant must get
/// the value the global update set.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stopped_hubs_lease_cannot_write_before_replacement_attach() {
    let ext = Arc::new(Config::default());
    let (_, first) = config_hub(ext.clone()).await;
    let owner = make_peer();
    let registration = join(&first, &owner, None).await;
    let old_auth = authorized(&first, owner.instance_id(), &registration);
    first.shutdown().await.unwrap();
    drop(first);

    let store = Arc::new(FaultStore::default());
    // The replacement writes its pinned store entry before it attaches extensions.
    let gate = store.gate_next_put();
    let replacement = builder()
        .store(store)
        .velo(velo_builder())
        .extension(ext.clone());
    let delayed_write = async {
        gate.entered().await;
        let recipients = ext.members.update_global(|state| state.value = 1).push_to;
        let error = ext.set(&old_auth, 7).err().map(|error| error.code());
        gate.release();
        (recipients.len(), error)
    };
    let (second, (recipients, error)) = tokio::join!(replacement.serve(), delayed_write);
    let second = second.unwrap();
    let peer = new_velo().await;
    let first_reply = reply(&join(&second, &peer.peer_info(), None).await);
    second.shutdown().await.unwrap();
    peer.shutdown(velo_hub::velo::ShutdownPolicy::WaitForever)
        .await;

    assert_eq!(
        (recipients, error, first_reply),
        (0, Some(ErrorCode::Conflict), Some(1))
    );
}

/// `admit` refuses too, not only `check`: it runs for every registrant,
/// so it can refuse one that did not opt in, which never reaches `check`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn admit_can_refuse_a_registrant_that_never_reaches_check() {
    #[derive(Default)]
    struct RequiredConfig(Members<()>);

    impl MemberExtension for RequiredConfig {
        type Protocol = ConfigProtocol;
        type State = ();

        fn members(&self) -> &Members<()> {
            &self.0
        }

        fn admit(
            &self,
            _: &velo_hub::RegistrationView<'_>,
            payload: Option<&()>,
        ) -> Result<(), velo_hub::Rejection> {
            payload
                .copied()
                .ok_or_else(|| velo_hub::Rejection::conflict("config opt-in required"))
        }

        fn joined(&self, _: &mut (), _: InstanceId, _: ()) -> Option<u64> {
            Some(0)
        }
    }

    let hub = builder()
        .extension(RequiredConfig::default())
        .serve()
        .await
        .unwrap();
    let opted_in = join(&hub, &make_peer(), None).await;
    assert_eq!(reply(&opted_in), Some(0));
    let response = post_register(&hub, &request(&make_peer()), None).await;
    hub.shutdown().await.unwrap();

    assert_eq!(response.status(), 409, "admit refuses before check");
}

/// An extension's `start` can panic while it builds its future, before the
/// hub polls it. The blanket `start` calls it inside its own future, so the
/// panic happens under the hub's catch, and the failed startup removes its
/// pinned store entry.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_panic_while_building_the_start_future_removes_the_pinned_entry() {
    use velo_hub::store::HubStore;
    let store = Arc::new(FaultStore::default());
    let ext = Config {
        panic_before_start_future: true,
        ..Config::default()
    };
    let error = builder()
        .store(store.clone())
        .velo(velo_builder())
        .extension(ext)
        .serve()
        .await
        .unwrap_err();
    assert!(format!("{error:#}").contains("injected eager start failure"));
    assert_eq!(
        store.list().len(),
        0,
        "failed startup must remove its pinned entry"
    );
}

// ---- retiring a stopped hub's members -------------------------------------

/// A hub with two members, opted in, and the leases they hold.
async fn two_member_hub(ext: &Arc<Config>, shutdown_timeout: Duration) -> (Hub, Vec<Authorized>) {
    let mut settings = config();
    settings.server.shutdown_timeout = shutdown_timeout;
    let hub = Hub::builder(settings)
        .extension(ext.clone())
        .serve()
        .await
        .unwrap();
    let mut leases = Vec::new();
    for _ in 0..2 {
        let owner = make_peer();
        let registered = join(&hub, &owner, None).await;
        leases.push(authorized(&hub, owner.instance_id(), &registered));
    }
    (hub, leases)
}

/// The extension's own `shutdown` stalls past `shutdown_timeout`, so the
/// hub drops the shutdown future before any `left` runs. Both owners must
/// already be retired: a global update pushes to neither, and neither
/// lease writes. Their `left` stays pending, and the next hub's `attach`
/// delivers it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_owners_are_retired_when_shutdown_times_out() {
    let ext = Arc::new(Config::default());
    let (first, leases) = two_member_hub(&ext, Duration::from_millis(250)).await;
    *ext.stall_next_shutdown.lock() = true;
    first.shutdown().await.unwrap();
    drop(first);

    assert_eq!(ext.counts(), (2, 0), "no left ran before the timeout");
    let recipients = ext.members.update_global(|state| state.value = 1).push_to;
    assert!(
        recipients.is_empty(),
        "a retired owner got a push: {recipients:?}"
    );
    for lease in &leases {
        let error = ext.set(lease, 7).unwrap_err();
        assert_eq!(error.code(), ErrorCode::Conflict);
    }

    let (_, second) = config_hub(ext.clone()).await;
    assert_eq!(ext.counts(), (2, 2), "attach delivers the pending left");
    second.shutdown().await.unwrap();
}

/// The first `left` panics while the stopping hub delivers it. The hub
/// catches the panic. Both owners must already be retired, not only the one
/// whose `left` ran: a global update pushes to neither, and neither lease
/// writes. The panic does not stop delivery: the other owner's `left`
/// runs too, and the next hub's `attach` runs `left` once more for the
/// owner whose `left` panicked: three calls.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_panic_in_the_first_left_retires_every_owner() {
    let ext = Arc::new(Config::default());
    let (first, leases) = two_member_hub(&ext, DEFAULT_SHUTDOWN_TIMEOUT).await;
    *ext.panic_after_next_left.lock() = true;
    first.shutdown().await.unwrap();
    drop(first);

    assert_eq!(
        ext.counts(),
        (2, 2),
        "the first left panicked, and the second still ran"
    );
    let recipients = ext.members.update_global(|state| state.value = 1).push_to;
    assert!(
        recipients.is_empty(),
        "a retired owner got a push: {recipients:?}"
    );
    for lease in &leases {
        let error = ext.set(lease, 7).unwrap_err();
        assert_eq!(error.code(), ErrorCode::Conflict);
    }

    let (_, second) = config_hub(ext.clone()).await;
    assert_eq!(ext.counts(), (2, 3), "attach retries the panicked left");
    second.shutdown().await.unwrap();
}

/// A `left` that panics every time for one owner must not stop the other
/// owners' `left`, nor every later hub's startup. The pending list holds
/// the first owner by id, so a delivery that stopped at the panic would
/// leave the other pending behind it, and the next hub's `attach` would
/// panic at the same owner and fail to start, and so would every hub
/// after it. Delivery goes past a panic, and retries an owner once: its
/// `left` runs at hub shutdown and once more at the next `attach`, then
/// the owner is dropped.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_left_that_always_panics_does_not_block_the_next_hub() {
    let ext = Arc::new(Config::default());
    let (first, leases) = two_member_hub(&ext, DEFAULT_SHUTDOWN_TIMEOUT).await;
    let poisoned = leases
        .iter()
        .map(|lease| lease.owner)
        .min_by_key(|owner| owner.as_u128())
        .unwrap();
    *ext.panic_in_every_left_for.lock() = Some(poisoned);
    first.shutdown().await.unwrap();
    drop(first);
    assert_eq!(
        ext.counts(),
        (2, 2),
        "the other owner's left ran past the panic"
    );

    let second = Hub::builder(config())
        .extension(ext.clone())
        .serve()
        .await
        .expect("a panicking left must not fail the next hub's attach");
    assert_eq!(
        ext.counts(),
        (2, 3),
        "attach retried the panicked left once"
    );
    second.shutdown().await.unwrap();
    drop(second);

    let third = Hub::builder(config())
        .extension(ext.clone())
        .serve()
        .await
        .unwrap();
    assert_eq!(
        ext.counts(),
        (2, 3),
        "a left that panicked twice is dropped"
    );
    third.shutdown().await.unwrap();
}

/// A lease saved from a hub whose shutdown did not finish must not
/// overwrite a global change: the write is refused, and the next hub's
/// first registrant gets the global value in its reply.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_saved_lease_cannot_overwrite_a_global_change() {
    let ext = Arc::new(Config::default());
    let (first, leases) = two_member_hub(&ext, Duration::from_millis(250)).await;
    *ext.stall_next_shutdown.lock() = true;
    first.shutdown().await.unwrap();
    drop(first);

    ext.members.update_global(|state| state.value = 1);
    let accepted = leases
        .iter()
        .filter(|lease| ext.set(lease, 7).is_ok())
        .count();
    let (_, second) = config_hub(ext.clone()).await;
    let first_reply = reply(&join(&second, &make_peer(), None).await);
    second.shutdown().await.unwrap();
    assert_eq!((accepted, first_reply), (0, Some(1)));
}

// ---- T4 review findings ---------------------------------------------------

/// T4-F1. `Members` does not know which hub a member belongs to, so the
/// `shutdown` of a first hub retires the members of a second hub that the
/// same extension instance already runs in.
///
/// A hub stops in a task of its own: a dropped `Hub` stops in the
/// background, and a caller can stop waiting for `Hub::shutdown`. So a
/// program that replaces its hub in one process can start the second hub
/// while the first one still stops. The first hub's blanket `shutdown`
/// then runs its last `clear` after the second hub's `attach` and after a
/// registration there. `clear` retires every member, whichever hub it
/// joined: the second hub's member gets `left`, drops out of every push
/// set, and its lease answers 409, although the second hub still holds its
/// registration. Nothing tells the member, so it misses every later
/// update. The pending `left` of the first hub is thus delivered after a
/// `joined` of the second.
///
/// The test holds the first hub's `shutdown` in the extension's own
/// `shutdown`, between `retire` and `clear`, with a gate. It starts the
/// second hub, registers one member there, and releases the gate.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_first_hubs_late_shutdown_keeps_the_second_hubs_members() {
    let ext = Arc::new(Config::default());
    let (first, _) = two_member_hub(&ext, DEFAULT_SHUTDOWN_TIMEOUT).await;
    let gate = Arc::new(Gate::default());
    *ext.pause_next_shutdown.lock() = Some(gate.clone());
    let stop = tokio::spawn({
        let first = first.clone();
        async move { first.shutdown().await }
    });
    // The first hub's members are retired; its `shutdown` has not finished.
    gate.entered().await;

    let (_, second) = config_hub(ext.clone()).await;
    let owner = make_peer();
    let registered = join(&second, &owner, None).await;
    let lease = authorized(&second, owner.instance_id(), &registered);
    assert_eq!(ext.members.members().len(), 1, "the second hub's member");

    gate.release();
    stop.await.unwrap().unwrap();

    let still_registered = second
        .authority()
        .authorize(owner.instance_id(), Some(&registered.credential))
        .is_ok();
    let pushed: Vec<InstanceId> = ext
        .members
        .update_global(|state| state.value = 1)
        .push_to
        .iter()
        .map(|member| member.id)
        .collect();
    let write = ext.set(&lease, 2).map(|_| ()).map_err(|error| error.code());
    second.shutdown().await.unwrap();

    assert!(still_registered, "the second hub holds the registration");
    assert_eq!(
        (pushed, write),
        (vec![owner.instance_id()], Ok(())),
        "the first hub's shutdown retired the second hub's member"
    );
}

/// T4-F2 (a). A removal can name a newer incarnation than the one the
/// member joined with. The hub delivers one when a re-registration fails
/// after its store write and before this extension commits it: velo cannot
/// reach the peer, `record_write` fails, or an earlier extension's `commit`
/// panics. The new entry replaced the old one in the store, so that removal
/// covers both, and the member must leave. `Members::remove` compares with
/// `<=` for this case.
///
/// No other test delivers such a removal. With `==` in `Members::remove`
/// every test of velo-hub passes, and this one fails: the owner stays a
/// member for ever, with no registration, and every update pushes to it.
#[test]
fn a_removal_of_a_newer_incarnation_removes_the_member() {
    let config = Config::default();
    let owner = InstanceId::new_v4();
    commit(&config, owner, 1, true);

    Extension::on_removed(
        &config,
        Removal {
            id: owner,
            incarnation: Incarnation::from_u64(2),
        },
        HubId::new(),
    );
    assert_eq!(
        config.members.member(owner),
        None,
        "a failed re-registration left the owner a member"
    );
    assert_eq!(config.counts(), (1, 1));
}

/// T4-F2 (b). `attach` must retire the members that no `shutdown` retired.
/// A hub can end without the blanket `shutdown`: its runtime stops first,
/// or the process keeps the extension after a hub that was only dropped.
/// `Members::clear` retires before it delivers, and `attach` relies on it.
///
/// Every other test stops the first hub with `shutdown`, which retires
/// first, so each passes when `clear` no longer retires. This one fails
/// then: the old member is in the new hub's push sets, and its lease
/// writes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn attach_retires_members_that_no_shutdown_retired() {
    let ext = Arc::new(Config::default());
    let owner = InstanceId::new_v4();
    // A member of a hub that ended without `shutdown`.
    let (lease, _) = commit(&ext, owner, 1, true);

    let (_, hub) = config_hub(ext.clone()).await;
    let members = ext.members.members();
    let write = ext
        .set(&Authorized { owner, lease }, 7)
        .map(|_| ())
        .map_err(|error| error.code());
    hub.shutdown().await.unwrap();

    assert!(members.is_empty(), "attach kept {members:?}");
    assert_eq!(write, Err(ErrorCode::Conflict));
    assert_eq!(ext.counts(), (1, 1), "attach delivers the member's left");
}

/// A registration on a hub that stops can commit after a new hub attached
/// and registered the same peer. The first hub's store write is held, the
/// first hub begins to stop, and the second hub attaches and registers the
/// peer; then the write goes through and the first hub commits.
///
/// That late commit must join nothing. `Members::join` once tagged the
/// member with the hub that attached last, read at the commit, so the old
/// registration replaced the new hub's member and kept its place when the
/// first hub's shutdown retired: the next push went to the old epoch, and
/// the new registration never got one. `join` now adds a member only for
/// the running hub, named by `Committed::hub_id`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stopping_hubs_last_commit_keeps_the_replacement_member() {
    use futures::FutureExt;

    let ext = Arc::new(Config::default());
    let (store, first) = config_hub(ext.clone()).await;
    let peer = make_peer();
    let gate = store.gate_next_put();
    let old_join = tokio::spawn({
        let first = first.clone();
        let peer = peer.clone();
        async move { join(&first, &peer, None).await }
    });
    gate.entered().await;
    // Close admission. The stop task must wait for the held store write.
    let mut stop = Box::pin(first.shutdown());
    assert!(stop.as_mut().now_or_never().is_none());

    let (_, second) = config_hub(ext.clone()).await;
    let new_registration = join(&second, &peer, None).await;
    gate.release();
    let old_registration = old_join.await.unwrap();
    stop.await.unwrap();

    let snapshot = ext.members.update_global(|_| ()).push_to;
    second.shutdown().await.unwrap();
    assert_ne!(old_registration.epoch, new_registration.epoch);
    assert_eq!(snapshot.len(), 1);
    assert_eq!(
        snapshot[0].epoch, new_registration.epoch,
        "the next push must target the registration on the running hub"
    );
}

/// A removal from the store of a hub that stops can arrive after a new hub
/// registered the same peer. Each hub has its own store, and both issued
/// the same incarnation, so the incarnation alone does not tell the two
/// registrations apart: the old removal erased the new hub's member.
///
/// `on_removed` now gets the id of the hub that delivers the removal, and
/// `Members::remove` ignores a removal from any hub but the running one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stopping_hubs_last_removal_keeps_the_replacement_member() {
    use futures::FutureExt;

    let ext = Arc::new(Config::default());
    let (store, first) = config_hub(ext.clone()).await;
    let peer = make_peer();
    let owner = peer.instance_id();
    let old_registration = join(&first, &peer, None).await;

    let gate = store.gate_next_remove();
    let leaving = tokio::spawn({
        let first = first.clone();
        async move { unregister_status(&first, owner, Some(&old_registration.credential)).await }
    });
    gate.entered().await;
    let mut stop = Box::pin(first.shutdown());
    assert!(stop.as_mut().now_or_never().is_none());
    let (_, second) = config_hub(ext.clone()).await;
    let new_registration = join(&second, &peer, None).await;
    assert_eq!(
        ext.members.member(owner).unwrap().epoch,
        new_registration.epoch
    );

    gate.release();
    assert_eq!(leaving.await.unwrap(), 204);
    stop.await.unwrap();
    let member = ext.members.member(owner);
    second.shutdown().await.unwrap();
    assert_eq!(
        member.map(|m| m.epoch),
        Some(new_registration.epoch),
        "finishing an old removal must keep the member on the new hub"
    );
}

/// The same race as `a_stopping_hubs_last_commit_keeps_the_replacement_member`,
/// through the other arm of the commit: the first hub's late registration
/// did not opt in. A registration that does not opt in removes the owner's
/// membership, and `Members::leave` once removed whatever member the owner
/// had, so the old hub's commit erased the new hub's member. It must remove
/// only a member of the hub that holds the registration.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stopping_hubs_last_opt_out_keeps_the_replacement_member() {
    use futures::FutureExt;

    let ext = Arc::new(Config::default());
    let (store, first) = config_hub(ext.clone()).await;
    let peer = make_peer();
    let owner = peer.instance_id();
    let gate = store.gate_next_put();
    let old_registration = tokio::spawn({
        let first = first.clone();
        let peer = peer.clone();
        async move { register_plain(&first, &peer, None).await }
    });
    gate.entered().await;
    let mut stop = Box::pin(first.shutdown());
    assert!(stop.as_mut().now_or_never().is_none());

    let (_, second) = config_hub(ext.clone()).await;
    let new_registration = join(&second, &peer, None).await;
    gate.release();
    old_registration.await.unwrap();
    stop.await.unwrap();

    let member = ext.members.member(owner);
    second.shutdown().await.unwrap();
    assert_eq!(
        member.map(|m| m.epoch),
        Some(new_registration.epoch),
        "an old hub's registration that did not opt in must keep the new hub's member"
    );
}

/// A re-registration whose store write cannot be resolved drops the
/// registration: the hub delivers the removal of the prior incarnation and
/// keeps the prior store row reserved until it expires. The member must
/// leave the push sets although its row is still in the store.
///
/// A store's contents do not show which removals are real. A fence that
/// ignored a removal while the running hub's store still held the
/// member's incarnation kept this member for ever. The removal comes from
/// the running hub, so `Members::remove` takes it by the incarnation.
#[tokio::test]
async fn a_reserved_record_is_not_a_member_after_an_unresolved_write() {
    use velo_hub::store::testing::PutFault;

    let ext = Arc::new(Config::default());
    let (store, hub) = config_hub(ext.clone()).await;
    let peer = make_peer();
    let prior = join(&hub, &peer, None).await;
    store.fault_next_put(PutFault::IndeterminateNotWritten);
    store.fail_next_resolve();
    let response = post_register(
        &hub,
        &request_with(&peer, &[(ConfigProtocol::NAME, serde_json::Value::Null)]),
        Some(&prior.credential),
    )
    .await;
    assert_eq!(error_code(response).await, ErrorCode::Recovered);
    let recipients = ext.members.update_global(|_| ()).push_to;
    hub.shutdown().await.unwrap();
    assert!(
        recipients.is_empty(),
        "a failed registration remained in the push set"
    );
}

/// The replacement hub registers a peer again. Its store already holds
/// the new row, and the member commit has not run yet. Then a held
/// removal from the first hub's store arrives, for the same incarnation
/// as the member. An update in that gap must still see the member: a
/// re-registration leaves and joins in one critical section, and nothing
/// else may split it.
///
/// A fence that asked the running hub's store removed the member here,
/// because that store no longer held the member's incarnation. A store's
/// contents do not show which hub a removal came from. `Members::remove`
/// now ignores a removal from any hub but the running one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_old_removal_cannot_split_the_new_hubs_replacement_commit() {
    use futures::FutureExt;

    let ext = Arc::new(Config::default());
    let (store, old_hub) = config_hub(ext.clone()).await;
    let peer = make_peer();
    let owner = peer.instance_id();
    let original = join(&old_hub, &peer, None).await;
    let removing = store.gate_next_remove();
    let leaving = tokio::spawn({
        let hub = old_hub.clone();
        async move { unregister_status(&hub, owner, Some(&original.credential)).await }
    });
    removing.entered().await;
    let mut stop = Box::pin(old_hub.shutdown());
    assert!(stop.as_mut().now_or_never().is_none());

    let ledger = Arc::new(Ledger::default());
    let hub = builder()
        .extension(ledger.clone())
        .extension(ext.clone())
        .serve()
        .await
        .unwrap();
    let current = join(&hub, &peer, None).await;
    // The new store has replaced the row, but Config has not committed yet.
    let (at_commit, resume) = ledger.block_next_commit();
    let replacing = tokio::spawn({
        let hub = hub.clone();
        async move { join(&hub, &peer, Some(&current.credential)).await }
    });
    tokio::task::spawn_blocking(move || at_commit.recv_timeout(Duration::from_secs(5)))
        .await
        .unwrap()
        .unwrap();

    removing.release();
    assert_eq!(leaving.await.unwrap(), 204);
    let between = ext.members.update_global(|_| ()).push_to;
    drop(resume);
    replacing.await.unwrap();
    stop.await.unwrap();
    hub.shutdown().await.unwrap();
    assert_eq!(
        between.len(),
        1,
        "foreign removal split a replacement into a leave and a later join"
    );
}

/// The `MemberExtension` example must send each push with the member's
/// registration epoch. Two registrations of one instance can both see the
/// same version, so a push that carries only the instance and the config
/// cannot tell the member which registration it is for, and the trait's
/// rule says a push for any other registration changes nothing.
#[test]
fn the_member_extension_example_keeps_the_recipient_epoch() {
    let source = include_str!("../src/hub/members.rs");
    let (_, example) = source.split_once("/// # Example").unwrap();
    let (example, _) = example.split_once("pub trait MemberExtension").unwrap();
    // These arguments are identical for two registrations of the same peer.
    assert!(
        !example.contains("push(member.id, &update.value)"),
        "the example hands the sender an instance id and a config with no registration epoch"
    );
}

/// The callback reports that the registration ended. A recovery can still
/// own the same store row, so the migration must mention that exception.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn removal_migration_covers_a_callback_for_a_reserved_row() {
    use velo_hub::store::HubStore;
    use velo_hub::store::testing::PutFault;

    let ext = Arc::new(Config::default());
    let (store, hub) = config_hub(ext.clone()).await;
    let peer = make_peer();
    let prior = join(&hub, &peer, None).await;
    let incarnation = store.current_incarnation(peer.instance_id()).unwrap();
    store.fault_next_put(PutFault::IndeterminateNotWritten);
    store.fail_next_resolve();
    let request = request_with(&peer, &[(ConfigProtocol::NAME, serde_json::Value::Null)]);
    let response = post_register(&hub, &request, Some(&prior.credential)).await;
    assert_eq!(error_code(response).await, ErrorCode::Recovered);
    assert_eq!(ext.counts(), (1, 1), "the removal callback ran");
    assert_eq!(
        store.current_incarnation(peer.instance_id()),
        Some(incarnation)
    );
    assert_eq!(post_register(&hub, &request, None).await.status(), 401);
    hub.shutdown().await.unwrap();

    let migration = include_str!("../../../docs/src/guides/migrate-hub-extensions.md");
    let section = migration
        .split("\n## ")
        .find(|section| section.contains("fn on_removed"))
        .unwrap();
    assert!(
        section.contains("reserv"),
        "on_removed ran while the same row was still reserved"
    );
}
