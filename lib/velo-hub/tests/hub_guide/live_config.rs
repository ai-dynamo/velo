// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! The live-config extension and its client, as the book chapter "Write a
//! hub extension" (`docs/src/concepts/hub-extensions.md`) prints them. The
//! chapter includes the code between the `ANCHOR` lines. This file is its
//! own module and imports everything it uses, so the excerpts compile
//! together as printed.

// ANCHOR: protocol
use serde::{Deserialize, Serialize};
use velo_hub::protocol::{ExtensionProtocol, RegistrationEpoch};

/// The live config's wire contract, shared by the hub and its clients.
pub struct LiveConfigProtocol;

/// The config and its version.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Versioned {
    pub version: u64,
    pub config: String,
}

impl ExtensionProtocol for LiveConfigProtocol {
    const NAME: &'static str = "live-config";
    /// A registrant opts in with no payload.
    type Registration = ();
    /// The config at the moment the registrant became a member.
    type Reply = Versioned;
}

/// A push: a new config, for the registration that the member joined with.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Push {
    pub epoch: RegistrationEpoch,
    pub config: Versioned,
}

/// The velo handler on each member that takes a push.
pub const PUSH_HANDLER: &str = "live-config-push";
// ANCHOR_END: protocol

// ANCHOR: extension
use std::sync::Arc;

use parking_lot::Mutex;
use velo_hub::axum::Router;
use velo_hub::axum::routing::{get, post};
use velo_hub::velo::{InstanceId, WeakVelo};
use velo_hub::{AttachContext, MemberExtension, Members};

#[derive(Default)]
pub struct LiveConfig {
    members: Members<Versioned>,
    /// The hub's velo, to push with. Weak: the hub's velo must not hold
    /// itself alive through an extension.
    velo: Mutex<Option<WeakVelo>>,
}

impl MemberExtension for LiveConfig {
    type Protocol = LiveConfigProtocol;
    type State = Versioned;

    fn members(&self) -> &Members<Versioned> {
        &self.members
    }

    async fn attach(&self, ctx: &AttachContext<'_>) -> anyhow::Result<()> {
        // Without velo there is no push, and a member would keep an old
        // config while the operator's write succeeds. Refuse to start.
        let velo = ctx.velo().ok_or_else(|| {
            anyhow::anyhow!("live-config pushes over velo: build the hub with `.velo(...)`")
        })?;
        // Replace, not set once: one instance can run in a second hub.
        *self.velo.lock() = Some(velo.downgrade());
        Ok(())
    }

    /// Runs under the `Members` lock, in the critical section that adds
    /// the member, so the reply is the config that no update has passed.
    fn joined(&self, state: &mut Versioned, _owner: InstanceId, _payload: ()) -> Option<Versioned> {
        Some(state.clone())
    }

    fn public_routes(self: Arc<Self>) -> Router {
        Router::new()
            .route("/config", get(read_config))
            .with_state(self)
    }

    fn control_routes(self: Arc<Self>) -> Router {
        Router::new()
            .route("/config", post(set_config))
            .with_state(self)
    }
}
// ANCHOR_END: extension

// ANCHOR: update
use velo_hub::axum::Json;
use velo_hub::axum::extract::State;
use velo_hub::{HubJson, Member, Refusal};

/// The hub fails a registration whose reply is over 64 KiB, serialized.
pub const MAX_REPLY_BYTES: usize = 64 * 1024;

/// An operator's write. No member owns the config, so no lease fences it:
/// it goes through `update_global`.
async fn set_config(
    State(ext): State<Arc<LiveConfig>>,
    HubJson(config): HubJson<String>,
) -> Result<Json<Versioned>, Refusal> {
    if config.is_empty() {
        // 409 `conflict`: the caller's registration stays.
        return Err(Refusal::new("the config is empty"));
    }
    // Every later member gets this config as its reply, so a config whose
    // reply is over the hub's limit would fail each later registration.
    // Measure it with the largest version, outside the lock.
    let largest = Versioned {
        version: u64::MAX,
        config,
    };
    let size = serde_json::to_vec(&largest).map_or(usize::MAX, |json| json.len());
    if size > MAX_REPLY_BYTES {
        return Err(Refusal::new(format!(
            "the config's reply would be {size} bytes, over {MAX_REPLY_BYTES}"
        )));
    }
    // Bump the version inside the lock, so the versions follow the order
    // of the changes. Two pushes can still arrive out of order; the member
    // keeps the higher version.
    let update = ext.members.update_global(|state| {
        state.version += 1;
        state.config = largest.config;
        state.clone()
    });
    // After the lock, in a task. hyper drops this handler's future when
    // the caller closes its socket, and the state has changed by then: a
    // push sent from the handler would stop at the member it was on.
    let pushes = ext.clone();
    let config = update.value.clone();
    tokio::spawn(async move { pushes.push(&config, &update.push_to).await });
    Ok(Json(update.value))
}

async fn read_config(State(ext): State<Arc<LiveConfig>>) -> Json<Versioned> {
    Json(ext.members.read(|state, _| state.clone()))
}

impl LiveConfig {
    /// Send `config` to each member, with the epoch it joined with and no
    /// answer. A member that misses a push keeps the old config until the
    /// next push reaches it.
    async fn push(&self, config: &Versioned, members: &[Member]) {
        let velo = self.velo.lock().as_ref().and_then(WeakVelo::upgrade);
        let Some(velo) = velo else { return };
        for member in members {
            let push = Push {
                epoch: member.epoch,
                config: config.clone(),
            };
            let sent = match velo
                .am_send(PUSH_HANDLER)
                .and_then(|send| send.payload(&push))
            {
                // Completes when the transport takes the frame.
                Ok(send) => send.instance(member.id).send().await,
                Err(error) => Err(error),
            };
            if let Err(error) = sent {
                tracing::warn!(member = %member.id, %error, "live-config push failed");
            }
        }
    }
}
// ANCHOR_END: update

// ANCHOR: client
use std::collections::HashMap;

use velo_hub::client::{Extensions, HubClient, TypedExtClient};
use velo_hub::velo::{Handler, Velo};

/// A member's copy of the config, for the registration that its client
/// holds.
///
/// Within one registration it keeps the highest version, from the reply or
/// from a push, whichever comes first. A new registration's reply replaces
/// what the copy held, so a restarted hub's config wins even when its
/// version is not higher. A reply applies only while its client holds the
/// registration, and only if the newest join's client holds it or no
/// registration whose reply applied is still held. A push applies only to
/// the registration whose reply applied, while its client holds it.
#[derive(Default)]
pub struct LatestConfig {
    copy: Mutex<Held>,
}

/// The registration whose reply applied.
struct Current {
    epoch: RegistrationEpoch,
    config: Versioned,
    /// The client that holds it. It reads the client's registration
    /// without holding it.
    client: TypedExtClient<LiveConfigProtocol>,
}

impl Current {
    /// Whether its client still holds it.
    fn held(&self) -> bool {
        self.client.epoch() == Some(self.epoch)
    }
}

#[derive(Default)]
struct Held {
    current: Option<Current>,
    /// The client of the newest join to start. A join that fails leaves it
    /// holding nothing, so it changes no check.
    newest: Option<TypedExtClient<LiveConfigProtocol>>,
    /// Joins in progress.
    joins: usize,
    /// The highest push for each registration whose reply is not applied
    /// yet.
    early: HashMap<RegistrationEpoch, Versioned>,
    pushes: u64,
}

impl Held {
    /// Whether the newest join's client holds `epoch`.
    fn newest_holds(&self, epoch: RegistrationEpoch) -> bool {
        self.newest.as_ref().and_then(TypedExtClient::epoch) == Some(epoch)
    }

    /// Whether a client the copy follows holds `epoch`.
    fn follows(&self, epoch: RegistrationEpoch) -> bool {
        self.newest_holds(epoch)
            || self
                .current
                .as_ref()
                .is_some_and(|current| current.client.epoch() == Some(epoch))
    }
}

/// Take `seen` if it is newer than `held`.
fn take_newer(held: &mut Versioned, seen: Versioned) {
    if seen.version > held.version {
        *held = seen;
    }
}

impl LatestConfig {
    /// Apply a push from the hub.
    pub fn apply_push(&self, push: Push) {
        let mut guard = self.copy.lock();
        let copy = &mut *guard;
        copy.pushes += 1;
        let follows = copy.follows(push.epoch);
        match &mut copy.current {
            Some(current) if current.epoch == push.epoch && current.held() => {
                take_newer(&mut current.config, push.config);
            }
            // A followed client holds the registration but its reply is not
            // applied, or a join runs and its answer has not come yet.
            _ if follows || copy.joins > 0 => {
                let early = copy.early.entry(push.epoch).or_insert(push.config.clone());
                take_newer(early, push.config);
            }
            // A registration no followed client holds.
            _ => {}
        }
    }

    /// Start a join on `client`.
    pub fn begin_join(&self, client: &HubClient) -> Joining<'_> {
        let client = client.ext_typed::<LiveConfigProtocol>();
        let mut copy = self.copy.lock();
        copy.joins += 1;
        copy.newest = Some(client.clone());
        Joining {
            latest: self,
            client,
        }
    }

    /// The config of the registration whose reply was applied.
    pub fn get(&self) -> Option<Versioned> {
        self.copy
            .lock()
            .current
            .as_ref()
            .map(|current| current.config.clone())
    }

    /// How many pushes have arrived.
    pub fn pushes(&self) -> u64 {
        self.copy.lock().pushes
    }
}

/// A join in progress, from [`LatestConfig::begin_join`].
pub struct Joining<'a> {
    latest: &'a LatestConfig,
    client: TypedExtClient<LiveConfigProtocol>,
}

impl Joining<'_> {
    /// Apply `reply`, the reply of registration `epoch`, if this join's
    /// client holds that registration, and either the newest join's client
    /// holds it or the registration whose reply applied is no longer held.
    /// Returns whether the copy now holds `reply`: false when the reply
    /// does not apply, or when the copy holds a newer version of the same
    /// registration.
    pub fn apply_reply(&self, epoch: RegistrationEpoch, reply: Versioned) -> bool {
        let mut guard = self.latest.copy.lock();
        let copy = &mut *guard;
        // All under this lock. A client holds one registration at a time,
        // so an older registration of this client fails the first check. A
        // join on an older client that finishes late fails the second,
        // while the newer client's registration holds.
        let superseded = copy
            .current
            .as_ref()
            .is_some_and(|current| current.epoch != epoch && current.held());
        if self.client.epoch() != Some(epoch) || (!copy.newest_holds(epoch) && superseded) {
            return false;
        }
        match &mut copy.current {
            // The same registration again: keep the highest.
            Some(current) if current.epoch == epoch => {
                take_newer(&mut current.config, reply.clone());
            }
            // A new registration: its reply replaces what the copy held,
            // unless a push for it came first. Pushes for other
            // registrations stay: another join may still apply one.
            _ => {
                let mut config = reply.clone();
                if let Some(early) = copy.early.remove(&epoch) {
                    take_newer(&mut config, early);
                }
                copy.current = Some(Current {
                    epoch,
                    config,
                    client: self.client.clone(),
                });
            }
        }
        copy.current
            .as_ref()
            .is_some_and(|current| current.config == reply)
    }
}

impl Drop for Joining<'_> {
    fn drop(&mut self) {
        let mut guard = self.latest.copy.lock();
        let copy = &mut *guard;
        copy.joins -= 1;
        if copy.joins == 0 {
            // Keep a push for a registration a followed client holds: a
            // join cancelled before it applied its reply must not lose it.
            let mut early = std::mem::take(&mut copy.early);
            early.retain(|epoch, _| copy.follows(*epoch));
            copy.early = early;
        }
    }
}

/// Take pushes into `latest`. Install it before `register`: the hub can
/// push as soon as it commits, before its answer arrives.
pub fn take_pushes(velo: &Velo, latest: Arc<LatestConfig>) -> anyhow::Result<()> {
    velo.register_handler(
        Handler::am_handler(PUSH_HANDLER, move |ctx| {
            latest.apply_push(serde_json::from_slice(&ctx.payload)?);
            Ok(())
        })
        .build(),
    )
}

/// Register with the live config, and apply its reply.
pub async fn join(client: &HubClient, velo: &Velo, latest: &LatestConfig) -> anyhow::Result<()> {
    let joining = latest.begin_join(client);
    let extensions = Extensions::new().with::<LiveConfigProtocol>(())?;
    let response = client.register(velo, extensions).await?;
    let reply = response.reply::<LiveConfigProtocol>()?;
    joining.apply_reply(response.epoch, reply);
    Ok(())
}
// ANCHOR_END: client

/// Pending pushes live only while a join runs. Delayed pushes from
/// registrations that are gone must not pile up, one config per epoch,
/// until some later reply: with no join running they are dropped, and the
/// pushes held during a join go when the last join ends.
#[test]
fn pushes_for_registrations_that_are_gone_are_not_kept() {
    let latest = LatestConfig::default();
    let push = |version: u64| Push {
        epoch: RegistrationEpoch::new(),
        config: Versioned {
            version,
            config: format!("config {version}"),
        },
    };
    for version in 1..=3 {
        latest.apply_push(push(version));
    }
    assert!(latest.copy.lock().early.is_empty(), "a late push was kept");

    // A client that never registers: building one opens no connection.
    let client = HubClient::builder().host("127.0.0.1").build().unwrap();
    let first = latest.begin_join(&client);
    let second = latest.begin_join(&client);
    latest.apply_push(push(4));
    latest.apply_push(push(5));
    assert_eq!(latest.copy.lock().early.len(), 2);
    drop(first);
    assert_eq!(latest.copy.lock().early.len(), 2, "a join still runs");
    drop(second);
    assert!(latest.copy.lock().early.is_empty(), "the last join ended");
    assert_eq!(latest.get(), None);
    assert_eq!(latest.pushes(), 5);
}

/// An update whose request is dropped after the state changed must still
/// push to every member.
///
/// hyper drops a handler's future when the caller closes its socket: an
/// operator's client that times out, or a Ctrl-C. The state has changed by
/// then, so every later registrant gets the new config in its reply, and
/// the answer the operator never read was a success. A handler that
/// awaited its pushes, one member at a time, stopped at the member whose
/// send was in flight; the members after it kept the old config until the
/// next write. A member whose send waits long (one that died and is not
/// evicted yet) held back every member after it for as long. So
/// `set_config` sends its pushes from a task that outlives the request,
/// as the hub's own registration does (`hub_task` in `registration.rs`).
///
/// The test drives the handler as hyper does: it polls the future once
/// and then drops it. With the pushes in a task, that one poll finishes
/// the handler. With the pushes awaited in the handler, the poll changes
/// the state and starts the first send, the drop stops it, and one member
/// of three gets the push.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_whose_request_is_dropped_still_pushes_to_every_member() {
    use futures::FutureExt;

    let (hub, ext) = super::live_config_hub().await;
    let mut members = Vec::new();
    for _ in 0..3 {
        let (client, velo, latest) = super::member(&hub).await;
        join(&client, &velo, &latest).await.unwrap();
        members.push((client, velo, latest));
    }

    let mut write = Box::pin(set_config(
        State(ext.clone()),
        HubJson("current".to_string()),
    ));
    let _ = (&mut write).now_or_never();
    drop(write);
    assert_eq!(
        ext.members.read(|state, _| state.version),
        1,
        "the dropped write changed the config"
    );

    let mut held = Vec::new();
    for (_, _, latest) in &members {
        super::holds(latest, 1).await;
        held.push(latest.get().map(|config| config.version));
    }
    hub.shutdown().await.unwrap();
    assert_eq!(
        held,
        [Some(1); 3],
        "a member missed the push of a write that changed the config"
    );
}
