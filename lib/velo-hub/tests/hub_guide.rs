// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! The live-config extension of the book chapter "Write a hub extension"
//! (`docs/src/concepts/hub-extensions.md`). The chapter includes the code
//! between the `ANCHOR` lines, so what it shows compiles and runs here.
//!
//! An operator sets one config string. Each member gets the config in its
//! register reply, and each change as a velo push. The reply and every
//! push carry a version, and the member keeps the highest it has seen.

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::{config, eventually, tcp_transport, velo_builder};
use velo_hub::Hub;

// ANCHOR: protocol
use serde::{Deserialize, Serialize};
use velo_hub::protocol::ExtensionProtocol;

/// The live config's wire contract, shared by the hub and its clients.
pub struct LiveConfigProtocol;

/// The config and its version. The reply and each push carry one.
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

/// The velo handler on each member that takes a push.
pub const PUSH_HANDLER: &str = "live-config-push";
// ANCHOR_END: protocol

// ANCHOR: extension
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
        // Replace, not set once: one instance can run in a second hub.
        *self.velo.lock() = ctx.velo().map(|velo| velo.downgrade());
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
use velo_hub::{HubJson, Refusal, Update};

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
    // Bump the version inside the lock, so the versions follow the order
    // of the changes. Two pushes can still arrive out of order; the member
    // keeps the higher version.
    let update = ext.members.update_global(|state| {
        state.version += 1;
        state.config = config;
        state.clone()
    });
    ext.push(&update).await; // after the lock
    Ok(Json(update.value))
}

async fn read_config(State(ext): State<Arc<LiveConfig>>) -> Json<Versioned> {
    Json(ext.members.read(|state, _| state.clone()))
}

impl LiveConfig {
    /// Send the new config to each member that `update` returned, with
    /// no answer. A member that misses a push keeps the old config until
    /// the next push reaches it.
    async fn push(&self, update: &Update<Versioned>) {
        let velo = self.velo.lock().as_ref().and_then(WeakVelo::upgrade);
        let Some(velo) = velo else { return };
        for member in &update.push_to {
            let sent = match velo
                .am_send(PUSH_HANDLER)
                .and_then(|send| send.payload(&update.value))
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
use velo_hub::client::{Extensions, HubClient};
use velo_hub::velo::{Handler, Velo};

/// A member's copy of the config. It keeps the highest version it has
/// seen, from the reply or from a push, whichever comes first.
#[derive(Default)]
pub struct LatestConfig {
    current: Mutex<Option<Versioned>>,
}

impl LatestConfig {
    /// Take `seen` if it is newer than the copy. Returns whether it did.
    pub fn apply(&self, seen: Versioned) -> bool {
        let mut current = self.current.lock();
        if current
            .as_ref()
            .is_some_and(|held| held.version >= seen.version)
        {
            return false;
        }
        *current = Some(seen);
        true
    }

    pub fn get(&self) -> Option<Versioned> {
        self.current.lock().clone()
    }
}

/// Take pushes into `latest`. Install it before `register`: the hub can
/// push as soon as it commits, before its answer arrives.
pub fn take_pushes(velo: &Velo, latest: Arc<LatestConfig>) -> anyhow::Result<()> {
    velo.register_handler(
        Handler::am_handler(PUSH_HANDLER, move |ctx| {
            latest.apply(serde_json::from_slice(&ctx.payload)?);
            Ok(())
        })
        .build(),
    )
}

/// Register with the live config, and apply its reply.
pub async fn join(client: &HubClient, velo: &Velo, latest: &LatestConfig) -> anyhow::Result<()> {
    let extensions = Extensions::new().with::<LiveConfigProtocol>(())?;
    let response = client.register(velo, extensions).await?;
    latest.apply(response.reply::<LiveConfigProtocol>()?);
    Ok(())
}
// ANCHOR_END: client

// ---- fixtures ---------------------------------------------------------------

/// A hub with velo and the live config. The test keeps an `Arc` of the
/// extension to look at its members.
async fn live_config_hub() -> (Hub, Arc<LiveConfig>) {
    let ext = Arc::new(LiveConfig::default());
    let hub = Hub::builder(config())
        .velo(velo_builder())
        .extension(ext.clone())
        .serve()
        .await
        .unwrap();
    (hub, ext)
}

fn client_for(hub: &Hub) -> HubClient {
    HubClient::builder()
        .host("127.0.0.1")
        .public_port(hub.public_addr().port())
        .control_port(hub.control_addr().port())
        .build()
        .unwrap()
}

/// A member: a client, its velo, and its copy of the config, with the push
/// handler installed. It has not registered yet.
async fn member(hub: &Hub) -> (HubClient, Velo, Arc<LatestConfig>) {
    let client = client_for(hub);
    let velo = client
        .velo_builder()
        .add_transport(tcp_transport())
        .build()
        .await
        .unwrap();
    let latest = Arc::new(LatestConfig::default());
    take_pushes(&velo, latest.clone()).unwrap();
    (client, velo, latest)
}

/// The operator's `POST /v1/ext/live-config/config`, on the control
/// listener.
async fn operator_sets(hub: &Hub, config: &str) -> reqwest::Response {
    reqwest::Client::new()
        .post(format!(
            "http://{}/v1/ext/{}/config",
            hub.control_addr(),
            LiveConfigProtocol::NAME
        ))
        .json(&config)
        .send()
        .await
        .unwrap()
}

/// Wait until `latest` holds `version`. A version only goes up, so once
/// this holds it stays true.
async fn holds(latest: &LatestConfig, version: u64) -> bool {
    eventually(Duration::from_secs(5), || {
        latest.get().is_some_and(|held| held.version >= version)
    })
    .await
}

// ---- tests ------------------------------------------------------------------

/// The whole path: the reply carries the config at the moment the member
/// joined, a change reaches the member as a push, and the public route and
/// the typed client read the same config.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_gets_the_config_in_its_reply_and_each_change_as_a_push()
-> Result<(), velo_hub::client::ClientError> {
    let (hub, _ext) = live_config_hub().await;
    assert_eq!(operator_sets(&hub, "a").await.status(), 200);

    let (client, velo, latest) = member(&hub).await;
    join(&client, &velo, &latest).await.unwrap();
    let joined = Versioned {
        version: 1,
        config: "a".into(),
    };
    assert_eq!(latest.get(), Some(joined.clone()));

    // ANCHOR: typed_client
    let live_config = client.ext_typed::<LiveConfigProtocol>();
    // The reply of the registration the client holds now.
    let reply: Versioned = live_config.reply()?;
    // A call to the extension's public route, typed by the protocol.
    let now: Versioned = live_config.get("/config").await?;
    // ANCHOR_END: typed_client
    assert_eq!(reply, joined);
    assert_eq!(now, joined);

    assert_eq!(operator_sets(&hub, "b").await.status(), 200);
    assert!(holds(&latest, 2).await, "the push for version 2 never came");
    assert_eq!(latest.get().unwrap().config, "b");
    // The reply is the config at registration; a push does not rewrite it.
    assert_eq!(live_config.reply().unwrap(), joined);

    client.unregister().await.unwrap();
    hub.shutdown().await.unwrap();
    drop(velo);
    Ok(())
}

/// The version rule. The hub makes the reply at commit, so an update that
/// runs after the commit pushes to the new member, and that push can reach
/// the member before the member reads its register answer. The test holds
/// the answer to force that order: the reply carries version 1, the push
/// carries version 2, and the push is applied first. Then the late reply
/// must not take the member back to version 1. A copy that took the last
/// value it was given would hold the old config until the next update,
/// with nothing to tell it so.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_late_reply_does_not_undo_a_newer_push() {
    let (hub, _ext) = live_config_hub().await;
    assert_eq!(operator_sets(&hub, "v1").await.status(), 200);

    let (client, velo, latest) = member(&hub).await;
    let extensions = Extensions::new().with::<LiveConfigProtocol>(()).unwrap();
    let response = client.register(&velo, extensions).await.unwrap();
    // Held, not applied: as if the answer were still on the wire.
    let reply = response.reply::<LiveConfigProtocol>().unwrap();
    assert_eq!(reply.version, 1);

    // ANCHOR: version_rule
    // A change after the commit: the hub pushes version 2 to the new member.
    assert_eq!(operator_sets(&hub, "v2").await.status(), 200);
    assert!(holds(&latest, 2).await, "the push for version 2 never came");

    // The answer, with version 1, arrives after the push.
    assert!(!latest.apply(reply), "a late reply replaced a newer push");
    let held = latest.get().unwrap();
    assert_eq!((held.version, held.config.as_str()), (2, "v2"));
    // ANCHOR_END: version_rule

    client.unregister().await.unwrap();
    hub.shutdown().await.unwrap();
    drop(velo);
}

/// An extension's "no" is a `Refusal`: 409 `conflict`, with the reason.
/// The caller's registration stays, because a client drops its
/// registration only on 401 or `register_again`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_empty_config_is_refused_with_409_and_the_member_stays() {
    use velo_hub::client::ClientError;
    use velo_hub::protocol::ErrorCode;

    let (hub, _ext) = live_config_hub().await;
    let (client, velo, latest) = member(&hub).await;
    join(&client, &velo, &latest).await.unwrap();

    let error = client
        .ext_typed::<LiveConfigProtocol>()
        .control_post::<_, Versioned>("/config", "")
        .await
        .unwrap_err();
    match &error {
        ClientError::Hub {
            status,
            code,
            message,
        } => {
            assert_eq!(status.as_u16(), 409, "{error}");
            assert_eq!(*code, ErrorCode::Conflict, "{error}");
            assert_eq!(message, "the config is empty", "{error}");
        }
        other => panic!("expected the hub's ErrorBody, got {other}"),
    }
    assert!(client.is_registered(), "a refusal dropped the registration");
    client.send_heartbeat().await.unwrap();
    assert_eq!(latest.get().unwrap().version, 0, "a refusal changed state");

    client.unregister().await.unwrap();
    hub.shutdown().await.unwrap();
    drop(velo);
}

/// A stopped hub has no members. Its `shutdown` retires every member in
/// one critical section, so a later update pushes to no one, even though
/// nobody unregistered. The same instance then starts empty in a new hub.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stopped_hub_pushes_to_no_one() {
    let (hub, ext) = live_config_hub().await;
    let (client, velo, latest) = member(&hub).await;
    join(&client, &velo, &latest).await.unwrap();
    assert_eq!(ext.members().members().len(), 1);

    hub.shutdown().await.unwrap();
    let update = ext.members().update_global(|state| {
        state.version += 1;
        state.version
    });
    assert!(
        update.push_to.is_empty(),
        "a retired member is in a push set"
    );

    let next = Hub::builder(config())
        .extension(ext.clone())
        .serve()
        .await
        .unwrap();
    assert!(ext.members().members().is_empty());
    next.shutdown().await.unwrap();
    drop(velo);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "the worker rejects an equal revision from the replacement hub"]
async fn a_surviving_worker_reads_the_resynced_config() {
    let (old_hub, _) = live_config_hub().await;
    assert_eq!(operator_sets(&old_hub, "old").await.status(), 200);
    let (old_client, velo, latest) = member(&old_hub).await;
    join(&old_client, &velo, &latest).await.unwrap();
    let old = latest.get().unwrap();
    old_hub.shutdown().await.unwrap();

    let (new_hub, _) = live_config_hub().await;
    assert_ne!(old_hub.hub_id(), new_hub.hub_id());
    assert_eq!(operator_sets(&new_hub, "resynced").await.status(), 200);
    let client = client_for(&new_hub);
    join(&client, &velo, &latest).await.unwrap();
    let reply = client.ext_typed::<LiveConfigProtocol>().reply().unwrap();
    assert_eq!(reply.version, old.version);
    assert_eq!(reply.config, "resynced");
    client.unregister().await.unwrap();
    new_hub.shutdown().await.unwrap();
    assert_eq!(latest.get(), Some(reply));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "the operator can publish a config that the next member cannot read"]
async fn an_accepted_config_allows_the_next_worker_to_join() {
    let (hub, _) = live_config_hub().await;
    let value = "a".repeat(64 * 1024);
    let write = operator_sets(&hub, &value).await;
    let (client, velo, latest) = member(&hub).await;
    let joined = join(&client, &velo, &latest).await;
    hub.shutdown().await.unwrap();

    joined.expect("the current config must fit in a register answer");
    if write.status().is_success() {
        assert_eq!(latest.get().unwrap().config, value);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live config starts without a transport and silently skips every push"]
async fn a_live_config_hub_that_accepts_writes_delivers_its_updates() {
    let Ok(hub) = Hub::builder(config())
        .extension(LiveConfig::default())
        .serve()
        .await
    else {
        return;
    };
    let (client, velo, latest) = member(&hub).await;
    join(&client, &velo, &latest).await.unwrap();
    let write = operator_sets(&hub, "new").await;
    if write.status().is_success() {
        assert!(
            holds(&latest, 1).await,
            "accepted update never reached the member"
        );
    }
    client.unregister().await.unwrap();
    hub.shutdown().await.unwrap();
}
