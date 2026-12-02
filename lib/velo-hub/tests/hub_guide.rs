// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Tests of the live-config extension of the book chapter "Write a hub
//! extension" (`docs/src/concepts/hub-extensions.md`).
//!
//! The extension and its client are in `hub_guide/live_config.rs`, which
//! the chapter includes. The chapter also includes the excerpts between
//! the `ANCHOR` lines below.
//!
//! An operator sets one config string. Each member gets the config in its
//! register reply, and each change as a velo push. Within one registration
//! the member keeps the highest version it has seen; a new registration's
//! reply replaces what it held.

mod common;

#[path = "hub_guide/live_config.rs"]
mod live_config;

use std::sync::Arc;
use std::time::Duration;

use common::{config, eventually, tcp_transport, velo_builder};
use live_config::*;
use velo_hub::client::{ClientError, Extensions, HubClient};
use velo_hub::protocol::{ErrorCode, ExtensionProtocol};
use velo_hub::velo::Velo;
use velo_hub::{Hub, MemberExtension};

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

/// Wait until `latest` holds `version` or higher. Within one registration
/// a version only goes up, so once this holds it stays true.
async fn holds(latest: &LatestConfig, version: u64) -> bool {
    eventually(Duration::from_secs(5), || {
        latest.get().is_some_and(|held| held.version >= version)
    })
    .await
}

/// Wait until `latest` has taken `count` pushes. The count only grows.
async fn pushed(latest: &LatestConfig, count: u64) -> bool {
    eventually(Duration::from_secs(5), || latest.pushes() >= count).await
}

/// `error` is the hub's 409 `conflict` with `reason`.
fn assert_refused(error: &ClientError, reason: impl Fn(&str) -> bool) {
    match error {
        ClientError::Hub {
            status,
            code,
            message,
        } => {
            assert_eq!(status.as_u16(), 409, "{error}");
            assert_eq!(*code, ErrorCode::Conflict, "{error}");
            assert!(reason(message), "{error}");
        }
        other => panic!("expected the hub's ErrorBody, got {other}"),
    }
}

// ---- tests ------------------------------------------------------------------

/// The whole path: the reply carries the config at the moment the member
/// joined, a change reaches the member as a push, and the public route and
/// the typed client read the same config.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_gets_the_config_in_its_reply_and_each_change_as_a_push() -> Result<(), ClientError>
{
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
    // The reply of the registration the client holds now, typed by the
    // protocol.
    let reply: Versioned = live_config.reply()?;
    // A call to the extension's public route. The caller names the
    // response type; the protocol does not give it.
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
/// carries version 2, and the push arrives first. Then the late reply must
/// not take the member back to version 1. A copy that took the last value
/// it was given would hold the old config until the next update, with
/// nothing to tell it so.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_late_reply_does_not_undo_a_newer_push() {
    let (hub, _ext) = live_config_hub().await;
    assert_eq!(operator_sets(&hub, "v1").await.status(), 200);

    let (client, velo, latest) = member(&hub).await;
    let joining = latest.begin_join(&client);
    let extensions = Extensions::new().with::<LiveConfigProtocol>(()).unwrap();
    let response = client.register(&velo, extensions).await.unwrap();
    // Held, not applied: as if the answer were still on the wire.
    let reply = response.reply::<LiveConfigProtocol>().unwrap();
    assert_eq!(reply.version, 1);

    // ANCHOR: version_rule
    // A change after the commit: the hub pushes version 2 to the new member.
    assert_eq!(operator_sets(&hub, "v2").await.status(), 200);
    assert!(
        pushed(&latest, 1).await,
        "the push for version 2 never came"
    );

    // The answer, with version 1, arrives after the push.
    assert!(
        !joining.apply_reply(response.epoch, reply),
        "a late reply replaced a newer push"
    );
    let held = latest.get().unwrap();
    assert_eq!((held.version, held.config.as_str()), (2, "v2"));
    // ANCHOR_END: version_rule
    drop(joining);

    client.unregister().await.unwrap();
    hub.shutdown().await.unwrap();
    drop(velo);
}

/// The registration boundary of the version rule. A new hub starts with
/// its own state, and its versions start again. Here the operator resyncs
/// the new hub to version 1, the version the worker already holds from the
/// old hub. A copy that kept the highest version across registrations
/// would keep the old hub's config, because version 1 is not higher than
/// version 1. The new registration's reply must replace it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restarted_hubs_resynced_config_wins_at_an_equal_version() {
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
    assert_eq!(latest.get(), Some(reply));

    // Pushes from the new hub apply on top of its reply.
    assert_eq!(operator_sets(&new_hub, "next").await.status(), 200);
    assert!(holds(&latest, 2).await, "the push for version 2 never came");
    assert_eq!(latest.get().unwrap().config, "next");

    client.unregister().await.unwrap();
    new_hub.shutdown().await.unwrap();
}

/// An extension's "no" is a `Refusal`: 409 `conflict`, with the reason.
/// The caller's registration stays, because a client drops its
/// registration only on 401 or `register_again`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_empty_config_is_refused_with_409_and_the_member_stays() {
    let (hub, _ext) = live_config_hub().await;
    let (client, velo, latest) = member(&hub).await;
    join(&client, &velo, &latest).await.unwrap();

    let error = client
        .ext_typed::<LiveConfigProtocol>()
        .control_post::<_, Versioned>("/config", "")
        .await
        .unwrap_err();
    assert_refused(&error, |message| message == "the config is empty");
    assert!(client.is_registered(), "a refusal dropped the registration");
    client.send_heartbeat().await.unwrap();
    assert_eq!(latest.get().unwrap().version, 0, "a refusal changed state");

    client.unregister().await.unwrap();
    hub.shutdown().await.unwrap();
    drop(velo);
}

/// The hub fails a registration whose reply is over 64 KiB. The config is
/// every later member's reply, so a config one byte too large would fail
/// every later registration with 409 `register_again`, while the write
/// that set it succeeded. The extension refuses such a config at the
/// write. The largest config it accepts still lets a member join.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_config_too_large_for_the_reply_is_refused_and_members_still_join() {
    let (hub, _ext) = live_config_hub().await;
    let overhead = serde_json::to_vec(&Versioned {
        version: u64::MAX,
        config: String::new(),
    })
    .unwrap()
    .len();
    let largest = "a".repeat(MAX_REPLY_BYTES - overhead);

    let (client, velo, latest) = member(&hub).await;
    join(&client, &velo, &latest).await.unwrap();
    let too_large = format!("{largest}a");
    let error = client
        .ext_typed::<LiveConfigProtocol>()
        .control_post::<_, Versioned>("/config", &too_large)
        .await
        .unwrap_err();
    assert_refused(&error, |message| {
        message.contains(&format!("over {MAX_REPLY_BYTES}"))
    });
    assert!(client.is_registered(), "a refusal dropped the registration");
    assert_eq!(latest.get().unwrap().version, 0, "a refusal changed state");

    assert_eq!(operator_sets(&hub, &largest).await.status(), 200);
    assert!(holds(&latest, 1).await, "the push for version 1 never came");
    let (next, next_velo, next_latest) = member(&hub).await;
    join(&next, &next_velo, &next_latest)
        .await
        .expect("the largest accepted config must fit in a register answer");
    assert_eq!(next_latest.get().unwrap().config, largest);

    client.unregister().await.unwrap();
    next.unregister().await.unwrap();
    hub.shutdown().await.unwrap();
    drop((velo, next_velo));
}

/// The live config pushes over velo. On a hub without velo, an operator's
/// write would succeed and reach no member, so the extension refuses to
/// attach and the hub does not start.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hub_without_velo_does_not_start_the_live_config() {
    let Err(error) = Hub::builder(config())
        .extension(LiveConfig::default())
        .serve()
        .await
    else {
        panic!("a live config hub without velo started");
    };
    assert!(format!("{error:#}").contains("velo"), "{error:#}");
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
        .velo(velo_builder())
        .extension(ext.clone())
        .serve()
        .await
        .unwrap();
    assert!(ext.members().members().is_empty());
    next.shutdown().await.unwrap();
    drop(velo);
}

/// Within one registration the copy keeps the highest version, whatever
/// the order. A caller that reads the registration's reply again, after a
/// push for that registration, must not take the copy back to the reply's
/// version: only a new registration's reply replaces what the copy holds.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_same_registrations_reply_again_keeps_the_newer_push() {
    let (hub, _) = live_config_hub().await;
    assert_eq!(operator_sets(&hub, "old").await.status(), 200);
    let (client, velo, latest) = member(&hub).await;
    join(&client, &velo, &latest).await.unwrap();
    assert_eq!(operator_sets(&hub, "current").await.status(), 200);
    assert!(holds(&latest, 2).await, "the push for version 2 never came");

    let response = client.registration().unwrap();
    let reply = response.reply::<LiveConfigProtocol>().unwrap();
    assert_eq!(reply.version, 1);
    assert!(
        !latest
            .begin_join(&client)
            .apply_reply(response.epoch, reply),
        "the same registration's older reply was taken"
    );
    assert_eq!(latest.get().unwrap().config, "current");

    client.unregister().await.unwrap();
    hub.shutdown().await.unwrap();
    drop(velo);
}

/// Two joins on one client can finish in the reverse order of their
/// registrations. `register` looks up the hub's velo peer after the hub
/// answers, so the test delays the first join's lookup behind a proxy.
/// The second join registers again, gets the newer config, and applies it.
/// Then the first join applies the reply of a registration that is gone.
/// It must change nothing: a reply applies only while its client holds
/// that registration. Pushes for the current
/// registration must still apply after it.
///
/// The gate has no fallback: the first lookup resumes only after the
/// second join has finished, so the test cannot pass in another order. A
/// client that ran the joins one at a time would hang here, and the outer
/// limit fails the test.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn overlapping_joins_keep_the_current_registrations_config() {
    use std::sync::atomic::{AtomicBool, Ordering};

    use tokio::sync::Notify;
    use velo_hub::axum::http::Uri;
    use velo_hub::axum::response::Redirect;

    let (hub, _) = live_config_hub().await;
    let public_addr = hub.public_addr();
    let lookup_started = Arc::new(Notify::new());
    let resume_lookup = Arc::new(Notify::new());
    let first = Arc::new(AtomicBool::new(true));
    // The public listener behind a proxy that holds the first request.
    let proxy = velo_hub::axum::Router::new().fallback({
        let started = lookup_started.clone();
        let resume = resume_lookup.clone();
        move |uri: Uri| {
            let delay = first.swap(false, Ordering::SeqCst);
            let started = started.clone();
            let resume = resume.clone();
            async move {
                if delay {
                    started.notify_one();
                    resume.notified().await;
                }
                Redirect::temporary(&format!("http://{public_addr}{uri}"))
            }
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = HubClient::builder()
        .host("127.0.0.1")
        .public_port(listener.local_addr().unwrap().port())
        .control_port(hub.control_addr().port())
        .build()
        .unwrap();
    let server = tokio::spawn(async move { velo_hub::axum::serve(listener, proxy).await });
    let velo = common::new_velo().await;
    let latest = Arc::new(LatestConfig::default());
    take_pushes(&velo, latest.clone()).unwrap();

    let first_done = AtomicBool::new(false);
    let first_join = async {
        let result = join(&client, &velo, &latest).await;
        first_done.store(true, Ordering::SeqCst);
        result
    };
    let second_join = async {
        lookup_started.notified().await;
        assert_eq!(operator_sets(&hub, "current").await.status(), 200);
        join(&client, &velo, &latest).await.unwrap();
        assert!(
            !first_done.load(Ordering::SeqCst),
            "the first join finished before the second"
        );
        resume_lookup.notify_one();
    };
    let (first_result, ()) = tokio::time::timeout(Duration::from_secs(30), async {
        tokio::join!(first_join, second_join)
    })
    .await
    .expect("the second join could not finish while the first was held");
    first_result.unwrap();
    let current = client.ext_typed::<LiveConfigProtocol>().reply().unwrap();
    assert_eq!(current.config, "current");
    assert_eq!(latest.get(), Some(current));

    // A push for the current registration still applies.
    assert_eq!(operator_sets(&hub, "next").await.status(), 200);
    assert!(holds(&latest, 2).await, "the push for version 2 never came");
    assert_eq!(latest.get().unwrap().config, "next");

    client.unregister().await.unwrap();
    hub.shutdown().await.unwrap();
    server.abort();
}

/// A client that unregistered holds no registration, so a push for its
/// last registration must not change the copy. The push here is one the
/// hub addressed before the unregister, and arrives after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unregistered_workers_last_epoch_cannot_apply_a_push() {
    let (hub, ext) = live_config_hub().await;
    let (client, velo, latest) = member(&hub).await;
    join(&client, &velo, &latest).await.unwrap();
    let update = ext.members().update_global(|state| {
        state.version += 1;
        state.config = "delayed".into();
        state.clone()
    });
    assert_eq!(update.push_to.len(), 1);
    let push = Push {
        epoch: update.push_to[0].epoch,
        config: update.value,
    };
    client.unregister().await.unwrap();
    assert!(client.registration().is_none());
    let before = latest.get();
    latest.apply_push(push);
    hub.shutdown().await.unwrap();
    assert_eq!(
        latest.get(),
        before,
        "a push for a left registration applied"
    );
    drop(velo);
}

/// A join cancelled after the hub answered leaves the client holding the
/// registration without its reply applied. A push for that registration
/// that came before the cancel must survive it: reading the held reply
/// (version 0) later must not lose the push (version 1). The test holds
/// the join in its peer lookup, after the answer, with a listener that
/// accepts the lookup and never answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reading_a_held_reply_after_join_cancellation_keeps_an_earlier_push() {
    let (hub, _) = live_config_hub().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = HubClient::builder()
        .host("127.0.0.1")
        .public_port(listener.local_addr().unwrap().port())
        .control_port(hub.control_addr().port())
        .build()
        .unwrap();
    let velo = common::new_velo().await;
    let latest = Arc::new(LatestConfig::default());
    take_pushes(&velo, latest.clone()).unwrap();
    let mut joining = Box::pin(join(&client, &velo, &latest));
    let (_lookup, _) = tokio::select! {
        result = &mut joining => panic!("lookup finished early: {result:?}"),
        connection = listener.accept() => connection.unwrap(),
    };
    let epoch = client.registration().unwrap().epoch;
    assert_eq!(operator_sets(&hub, "current").await.status(), 200);
    assert!(
        pushed(&latest, 1).await,
        "the push for version 1 never came"
    );
    drop(joining);

    let held = client
        .registration()
        .expect("the client still holds its answer");
    assert_eq!(held.epoch, epoch);
    let reply = held.reply::<LiveConfigProtocol>().unwrap();
    assert_eq!(reply.version, 0);
    assert!(!latest.begin_join(&client).apply_reply(epoch, reply));
    client.unregister().await.unwrap();
    hub.shutdown().await.unwrap();
    assert_eq!(latest.get().unwrap().config, "current");
}

/// A worker replaces its `HubClient` after a hub restart and shares one
/// copy between the two. The old client's join, held in its peer lookup,
/// finishes after the new client's join applied the new hub's config. Its
/// check against its own client passes, because the old client still holds
/// the old registration. The new client's registration, whose reply
/// applied, is still held, so the old hub's config must not come back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_join_finishing_after_hub_replacement_keeps_the_new_config() {
    let (old_hub, _) = live_config_hub().await;
    assert_eq!(operator_sets(&old_hub, "old").await.status(), 200);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let old_client = HubClient::builder()
        .host("127.0.0.1")
        .public_port(listener.local_addr().unwrap().port())
        .control_port(old_hub.control_addr().port())
        .build()
        .unwrap();
    let velo = common::new_velo().await;
    let latest = Arc::new(LatestConfig::default());
    take_pushes(&velo, latest.clone()).unwrap();
    let mut old_join = Box::pin(join(&old_client, &velo, &latest));
    let lookup = tokio::select! {
        result = &mut old_join => panic!("old lookup finished early: {result:?}"),
        connection = listener.accept() => connection.unwrap(),
    };
    old_hub.shutdown().await.unwrap();

    let (new_hub, _) = live_config_hub().await;
    assert_eq!(operator_sets(&new_hub, "resynced").await.status(), 200);
    let new_client = client_for(&new_hub);
    join(&new_client, &velo, &latest).await.unwrap();
    let new_reply = new_client
        .ext_typed::<LiveConfigProtocol>()
        .reply()
        .unwrap();
    assert_eq!(latest.get(), Some(new_reply.clone()));

    drop((listener, lookup));
    old_join.await.unwrap();
    assert!(
        old_client.is_registered(),
        "the old join kept its registration"
    );
    new_client.unregister().await.unwrap();
    new_hub.shutdown().await.unwrap();
    assert_eq!(latest.get(), Some(new_reply));
}

/// `apply_reply` returns whether the copy holds the reply. Reading the
/// same registration's reply again, with no newer push, leaves the copy
/// holding exactly that reply, so it returns true.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rereading_an_unchanged_reply_reports_that_the_copy_holds_it() {
    let (hub, _) = live_config_hub().await;
    let (client, velo, latest) = member(&hub).await;
    join(&client, &velo, &latest).await.unwrap();
    let response = client.registration().unwrap();
    let reply = response.reply::<LiveConfigProtocol>().unwrap();
    let holds_reply = latest
        .begin_join(&client)
        .apply_reply(response.epoch, reply.clone());
    assert_eq!(latest.get(), Some(reply));
    assert!(holds_reply, "the copy holds exactly the reply");
    client.unregister().await.unwrap();
    hub.shutdown().await.unwrap();
    drop(velo);
}

/// A push applies for the registration the client holds, also
/// when no join runs and that registration's reply is not applied yet. A
/// join cancelled after the hub answered leaves the client in that state.
/// The push here comes after the cancel, so only the `follows` half of
/// `apply_push`'s second arm keeps it.
///
/// `reading_a_held_reply_after_join_cancellation_keeps_an_earlier_push`
/// sends its push while the join still runs, so it passes when that arm
/// reads `copy.joins > 0` alone. This test fails then: the push (version
/// 1) is dropped, and the held reply (version 0) becomes the copy.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_push_after_join_cancellation_is_kept_for_the_held_registration() {
    let (hub, _) = live_config_hub().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = HubClient::builder()
        .host("127.0.0.1")
        .public_port(listener.local_addr().unwrap().port())
        .control_port(hub.control_addr().port())
        .build()
        .unwrap();
    let velo = common::new_velo().await;
    let latest = Arc::new(LatestConfig::default());
    take_pushes(&velo, latest.clone()).unwrap();
    let mut joining = Box::pin(join(&client, &velo, &latest));
    let (_lookup, _) = tokio::select! {
        result = &mut joining => panic!("lookup finished early: {result:?}"),
        connection = listener.accept() => connection.unwrap(),
    };
    let epoch = client.registration().unwrap().epoch;
    // Cancelled after the answer: no join runs, and no reply is applied.
    drop(joining);

    assert_eq!(operator_sets(&hub, "current").await.status(), 200);
    assert!(
        pushed(&latest, 1).await,
        "the push for version 1 never came"
    );

    let held = client
        .registration()
        .expect("the client still holds its answer");
    assert_eq!(held.epoch, epoch);
    let reply = held.reply::<LiveConfigProtocol>().unwrap();
    assert_eq!(reply.version, 0);
    let took_reply = latest.begin_join(&client).apply_reply(epoch, reply);
    client.unregister().await.unwrap();
    hub.shutdown().await.unwrap();
    assert!(!took_reply, "the held reply replaced a newer push");
    assert_eq!(latest.get().unwrap().config, "current");
}

/// A join that fails must not stop an earlier join that succeeded. The
/// first join holds the only registration, waiting in its peer lookup. A
/// second join on the same client with another velo instance fails with
/// `AlreadyRegistered` before it reaches the hub. When the first join
/// finishes, its reply must apply. A copy that let any later join block an
/// earlier reply left the member with no config, while it held a
/// registration and nothing would push the config again until the next
/// update.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_second_join_preserves_the_first_joins_reply() {
    let (hub, _) = live_config_hub().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = HubClient::builder()
        .host("127.0.0.1")
        .public_port(listener.local_addr().unwrap().port())
        .control_port(hub.control_addr().port())
        .build()
        .unwrap();
    let first_peer = common::new_velo().await;
    let other_peer = common::new_velo().await;
    let latest = LatestConfig::default();

    let mut first = Box::pin(join(&client, &first_peer, &latest));
    let lookup = tokio::select! {
        result = &mut first => panic!("first join returned before peer lookup: {result:?}"),
        connection = listener.accept() => connection.unwrap(),
    };
    let held = client.registration().unwrap();
    let error = join(&client, &other_peer, &latest).await.unwrap_err();
    assert!(matches!(
        error.downcast_ref::<ClientError>(),
        Some(ClientError::AlreadyRegistered(_))
    ));
    assert_eq!(client.registration().unwrap().epoch, held.epoch);
    drop((listener, lookup));
    first.await.unwrap();

    let reply = held.reply::<LiveConfigProtocol>().unwrap();
    client.unregister().await.unwrap();
    hub.shutdown().await.unwrap();
    assert_eq!(
        latest.get(),
        Some(reply),
        "the successful join must apply its reply"
    );
}

/// `ClientError` is not `#[non_exhaustive]`, so its new `Reply` variant
/// breaks a downstream `match` that lists every variant. The migration
/// guide must say to add the arm.
#[test]
fn migration_covers_the_new_exhaustive_client_error_arm() {
    let migration = include_str!("../../../docs/src/guides/migrate-hub-extensions.md");
    assert!(
        migration.contains("ClientError::Reply"),
        "downstream exhaustive matches must add a ClientError::Reply arm"
    );
}

/// Two replies can be pending at once: the old hub's and the new hub's,
/// from two clients that share one copy. A push for the new registration
/// arrives before either reply applies. Applying the old hub's reply must
/// not drop that push: the copy once cleared every pending push when it
/// applied a reply, so the new hub's reply then set version 0 although
/// version 1 had arrived, and nothing would push it again until the next
/// update.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn applying_an_old_hubs_reply_keeps_a_push_for_the_replacement() {
    let (old_hub, _) = live_config_hub().await;
    let (old_client, velo, latest) = member(&old_hub).await;
    let extensions = Extensions::new().with::<LiveConfigProtocol>(()).unwrap();
    let old_join = latest.begin_join(&old_client);
    let old = old_client
        .register(&velo, extensions.clone())
        .await
        .unwrap();
    old_hub.shutdown().await.unwrap();

    let (new_hub, _) = live_config_hub().await;
    let new_client = client_for(&new_hub);
    let new_join = latest.begin_join(&new_client);
    let new = new_client.register(&velo, extensions).await.unwrap();
    assert_eq!(operator_sets(&new_hub, "updated").await.status(), 200);
    assert!(pushed(&latest, 1).await);
    old_join.apply_reply(old.epoch, old.reply::<LiveConfigProtocol>().unwrap());
    new_join.apply_reply(new.epoch, new.reply::<LiveConfigProtocol>().unwrap());

    new_client.unregister().await.unwrap();
    new_hub.shutdown().await.unwrap();
    assert_eq!(
        latest.get().unwrap().config,
        "updated",
        "the replacement's delivered push was lost"
    );
}

/// A join on a new client that fails, here against a hub without the
/// extension, must not move the copy off the registration it follows. The
/// copy once took the client of the latest join to start as the one whose
/// registration it follows, so after the failed join it dropped every
/// push from the hub that still held the member.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_replacement_client_keeps_the_held_clients_pushes() {
    let (hub, _) = live_config_hub().await;
    let (client, velo, latest) = member(&hub).await;
    join(&client, &velo, &latest).await.unwrap();
    let held = client.registration().unwrap().epoch;

    // The replacement hub does not have the live-config extension.
    let other_hub = Hub::builder(config()).serve().await.unwrap();
    let replacement = client_for(&other_hub);
    assert!(join(&replacement, &velo, &latest).await.is_err());
    assert!(replacement.registration().is_none());
    assert_eq!(client.registration().unwrap().epoch, held);

    assert_eq!(operator_sets(&hub, "current").await.status(), 200);
    assert!(pushed(&latest, 1).await, "the held hub delivered its push");
    let config = latest.get().unwrap();
    client.unregister().await.unwrap();
    hub.shutdown().await.unwrap();
    other_hub.shutdown().await.unwrap();
    assert_eq!(
        config.config, "current",
        "a failed join diverted later pushes"
    );
}

/// On one client, the join that started first can be the one that
/// registers last, and so holds the client's only registration. Its reply
/// must apply. The copy once numbered joins by their start and refused a
/// reply from a join older than the last one applied, so the held
/// registration never got its reply, and its pushes never reached the
/// copy. A client holds one registration at a time, so on one client the
/// registration it holds is the check, not the order the joins started.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_last_registration_can_apply_when_its_join_started_first() {
    let (hub, _) = live_config_hub().await;
    let (client, velo, latest) = member(&hub).await;
    // Pause the first task between numbering its join and calling register.
    let first = latest.begin_join(&client);
    join(&client, &velo, &latest).await.unwrap();
    let previous = client.registration().unwrap().epoch;
    let extensions = Extensions::new().with::<LiveConfigProtocol>(()).unwrap();
    let last = client.register(&velo, extensions).await.unwrap();
    assert_ne!(last.epoch, previous);
    first.apply_reply(last.epoch, last.reply::<LiveConfigProtocol>().unwrap());
    drop(first);

    assert_eq!(operator_sets(&hub, "current").await.status(), 200);
    assert!(pushed(&latest, 1).await);
    let config = latest.get().unwrap();
    client.unregister().await.unwrap();
    hub.shutdown().await.unwrap();
    assert_eq!(
        config.config, "current",
        "the last registration must receive updates"
    );
}

/// `Committed` has a new public field, `hub_id`, so a struct literal of it,
/// as in a test that calls `commit` directly, fails with E0063. The
/// migration guide must say to add the field.
#[test]
fn migration_covers_the_required_hub_id_in_committed_literals() {
    let migration = include_str!("../../../docs/src/guides/migrate-hub-extensions.md");
    assert!(
        migration.contains("Committed") && migration.contains("hub_id"),
        "a downstream Committed literal needs the new hub_id field"
    );
}

/// Re-registering the replacement client changes its epoch before its new
/// reply applies. That gap must not let a stopped hub's late reply back in.
#[ignore = "F1: a delayed reply restores the stopped hub's config"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replacing_the_new_epoch_keeps_a_stopped_hubs_reply_out() {
    let (old_hub, _) = live_config_hub().await;
    assert_eq!(operator_sets(&old_hub, "old").await.status(), 200);
    let (old_client, velo, latest) = member(&old_hub).await;
    let old_join = latest.begin_join(&old_client);
    let extensions = Extensions::new().with::<LiveConfigProtocol>(()).unwrap();
    let old = old_client
        .register(&velo, extensions.clone())
        .await
        .unwrap();
    old_hub.shutdown().await.unwrap();

    let (new_hub, _) = live_config_hub().await;
    assert_eq!(operator_sets(&new_hub, "replacement").await.status(), 200);
    let new_client = client_for(&new_hub);
    join(&new_client, &velo, &latest).await.unwrap();
    let before = latest.get().unwrap();
    assert_eq!(before.config, "replacement");
    let renewing = latest.begin_join(&new_client);
    let previous = new_client.registration().unwrap().epoch;
    let renewed = new_client.register(&velo, extensions).await.unwrap();
    assert_ne!(previous, renewed.epoch);
    drop(renewing); // Cancel after registration, before applying its reply.

    old_join.apply_reply(old.epoch, old.reply::<LiveConfigProtocol>().unwrap());
    assert_eq!(
        latest.get(),
        Some(before),
        "a stopped hub replaced the new config"
    );
    new_client.unregister().await.unwrap();
    new_hub.shutdown().await.unwrap();
}

/// A replacement has registered and is about to apply its reply. An
/// unrelated failed join must not make the previous client win.
#[ignore = "F2: a failed join vetoes the replacement reply and its pushes"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_join_cannot_veto_a_successful_replacement() {
    let (old_hub, _) = live_config_hub().await;
    assert_eq!(operator_sets(&old_hub, "old").await.status(), 200);
    let (old_client, velo, latest) = member(&old_hub).await;
    join(&old_client, &velo, &latest).await.unwrap();
    old_hub.shutdown().await.unwrap();

    let (hub, _) = live_config_hub().await;
    assert_eq!(operator_sets(&hub, "replacement").await.status(), 200);
    let client = client_for(&hub);
    let joining = latest.begin_join(&client);
    let extensions = Extensions::new().with::<LiveConfigProtocol>(()).unwrap();
    let response = client.register(&velo, extensions).await.unwrap();

    // A fresh client has no credential for the already registered instance.
    let failed = client_for(&hub);
    assert!(join(&failed, &velo, &latest).await.is_err());
    assert!(!failed.is_registered());
    joining.apply_reply(
        response.epoch,
        response.reply::<LiveConfigProtocol>().unwrap(),
    );
    drop(joining);
    assert_eq!(operator_sets(&hub, "updated").await.status(), 200);
    assert!(pushed(&latest, 1).await);
    assert_eq!(
        latest.get().unwrap().config,
        "updated",
        "a failed join blocked the replacement"
    );
    client.unregister().await.unwrap();
    hub.shutdown().await.unwrap();
}

/// A cancelled join has a held reply and a delivered push. Trying another
/// client that cannot register must not discard that push.
#[ignore = "F3: a failed join discards a delivered push for a held registration"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_join_keeps_a_cancelled_joins_delivered_push() {
    let (hub, _) = live_config_hub().await;
    let (client, velo, latest) = member(&hub).await;
    let joining = latest.begin_join(&client);
    let extensions = Extensions::new().with::<LiveConfigProtocol>(()).unwrap();
    let response = client.register(&velo, extensions).await.unwrap();
    assert_eq!(operator_sets(&hub, "delivered").await.status(), 200);
    assert!(pushed(&latest, 1).await);
    drop(joining);

    let failed = client_for(&hub);
    assert!(join(&failed, &velo, &latest).await.is_err());
    assert!(!failed.is_registered());
    let held = client.registration().unwrap();
    assert_eq!(held.epoch, response.epoch);
    latest
        .begin_join(&client)
        .apply_reply(held.epoch, held.reply::<LiveConfigProtocol>().unwrap());
    assert_eq!(
        latest.get().unwrap().config,
        "delivered",
        "lost the held registration's push"
    );
    client.unregister().await.unwrap();
    hub.shutdown().await.unwrap();
}
