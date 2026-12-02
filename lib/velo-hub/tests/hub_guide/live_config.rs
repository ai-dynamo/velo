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
    ext.push(&update.value, &update.push_to).await; // after the lock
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

use velo_hub::client::{Extensions, HubClient};
use velo_hub::velo::{Handler, Velo};

/// A member's copy of the config, for the registration the client holds.
///
/// Within one registration it keeps the highest version, from the reply or
/// from a push, whichever comes first. A new registration's reply replaces
/// what the copy held, so a restarted hub's config wins even when its
/// version is not higher. A reply or a push for any other registration
/// changes nothing.
#[derive(Default)]
pub struct LatestConfig {
    copy: Mutex<Held>,
}

#[derive(Default)]
struct Held {
    /// The registration whose reply was applied, and its config.
    current: Option<(RegistrationEpoch, Versioned)>,
    /// Joins in progress.
    joins: usize,
    /// While a join is in progress: the highest push for each registration
    /// whose reply is not applied yet.
    early: HashMap<RegistrationEpoch, Versioned>,
    pushes: u64,
}

/// Take `seen` if it is newer than `held`. Returns whether it did.
fn newer(held: &mut Versioned, seen: Versioned) -> bool {
    if seen.version <= held.version {
        return false;
    }
    *held = seen;
    true
}

impl LatestConfig {
    /// Apply a push from the hub.
    pub fn apply_push(&self, push: Push) {
        let mut guard = self.copy.lock();
        let copy = &mut *guard;
        copy.pushes += 1;
        match &mut copy.current {
            Some((epoch, held)) if *epoch == push.epoch => {
                newer(held, push.config);
            }
            // A push can come before its registration's answer. Keep it
            // only while a join runs; otherwise its registration is gone.
            _ if copy.joins > 0 => {
                let early = copy.early.entry(push.epoch).or_insert(push.config.clone());
                newer(early, push.config);
            }
            _ => {}
        }
    }

    /// Start a join. Until the guard drops, a push for a registration
    /// whose reply is not applied yet waits for that reply.
    pub fn begin_join(&self) -> Joining<'_> {
        self.copy.lock().joins += 1;
        Joining { latest: self }
    }

    /// The config of the registration whose reply was applied.
    pub fn get(&self) -> Option<Versioned> {
        self.copy
            .lock()
            .current
            .as_ref()
            .map(|(_, held)| held.clone())
    }

    /// How many pushes have arrived.
    pub fn pushes(&self) -> u64 {
        self.copy.lock().pushes
    }
}

/// A join in progress, from [`LatestConfig::begin_join`].
pub struct Joining<'a> {
    latest: &'a LatestConfig,
}

impl Joining<'_> {
    /// Apply `reply`, the reply of registration `epoch`, if that is the
    /// registration `client` holds. Returns whether the copy now holds
    /// `reply`: false when the registration is gone, or when the copy
    /// already holds a newer version for it.
    pub fn apply_reply(
        &self,
        client: &HubClient,
        epoch: RegistrationEpoch,
        reply: Versioned,
    ) -> bool {
        let mut guard = self.latest.copy.lock();
        let copy = &mut *guard;
        // Read under this lock: a later registration applies its reply
        // after the client holds it, so this check cannot pass after that.
        if client.registration().map(|held| held.epoch) != Some(epoch) {
            return false;
        }
        match &mut copy.current {
            // The same registration again: keep the highest.
            Some((current, held)) if *current == epoch => newer(held, reply),
            // A new registration: its reply replaces what the copy held.
            _ => {
                let mut held = reply;
                let taken = match copy.early.remove(&epoch) {
                    Some(early) => !newer(&mut held, early),
                    None => true,
                };
                copy.current = Some((epoch, held));
                taken
            }
        }
    }
}

impl Drop for Joining<'_> {
    fn drop(&mut self) {
        let mut copy = self.latest.copy.lock();
        copy.joins -= 1;
        if copy.joins == 0 {
            copy.early.clear();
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
    let joining = latest.begin_join();
    let extensions = Extensions::new().with::<LiveConfigProtocol>(())?;
    let response = client.register(velo, extensions).await?;
    let reply = response.reply::<LiveConfigProtocol>()?;
    joining.apply_reply(client, response.epoch, reply);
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

    let first = latest.begin_join();
    let second = latest.begin_join();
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
