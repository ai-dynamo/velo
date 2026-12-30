// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! `HubClient` against a real hub. The first block is ported from kvbm-hub
//! `tests/integration.rs` (its `HubClient` tests); kvbm registered with
//! `register_instance(peer)`, here `register_peer(peer, extensions)`.

mod common;

use std::time::Duration;

use common::*;
use serde::{Deserialize, Serialize};
use velo_hub::Hub;
use velo_hub::client::{ClientError, Extensions, HubClient, HubClientBuilder, ReplyWatch};
use velo_hub::protocol::{ErrorCode, ExtensionProtocol, peers_by_instance};
use velo_hub::store::HubStore;
use velo_hub::velo::discovery::PeerDiscovery;
use velo_hub::velo::{Handler, Velo};

fn client_for(hub: &Hub) -> HubClient {
    HubClient::builder()
        .host("127.0.0.1")
        .public_port(hub.public_addr().port())
        .control_port(hub.control_addr().port())
        .build()
        .expect("build client")
}

fn none() -> Extensions {
    Extensions::new()
}

async fn lookup_status(hub: &Hub, peer: &velo_hub::velo::PeerInfo) -> u16 {
    http()
        .get(public(hub, &peers_by_instance(peer.instance_id())))
        .send()
        .await
        .unwrap()
        .status()
        .as_u16()
}

// ---- ported from kvbm-hub ------------------------------------------------

#[tokio::test]
async fn client_builder_requires_host() {
    assert!(HubClientBuilder::default().build().is_err());
}

#[tokio::test]
async fn client_starts_unregistered() {
    let hub = start().await;
    let client = client_for(&hub);
    assert!(!client.is_registered());
}

#[tokio::test]
async fn client_register_sets_is_registered() {
    let hub = start().await;
    let client = client_for(&hub);
    client.register_peer(make_peer(), none()).await.unwrap();
    assert!(client.is_registered());
}

/// kvbm's `client_register_twice_errors`, intentionally changed: the hub
/// supports re-registration with the credential, so a second `register` of
/// the same peer re-registers. It gets a new credential and a new epoch, and
/// the old credential stops working.
#[tokio::test]
async fn a_second_register_re_registers_and_rotates_the_credential() {
    let hub = start().await;
    let client = client_for(&hub);
    let peer = make_peer();
    let first = client.register_peer(peer.clone(), none()).await.unwrap();
    let second = client.register_peer(peer.clone(), none()).await.unwrap();
    assert_ne!(first.credential, second.credential);
    assert_ne!(first.epoch, second.epoch);
    assert_eq!(
        heartbeat_status(&hub, peer.instance_id(), Some(&first.credential)).await,
        401
    );
    client.send_heartbeat().await.unwrap();
}

/// A client holds one registration: registering a different peer while it
/// holds one is refused before any request.
#[tokio::test]
async fn registering_a_second_peer_is_refused() {
    let hub = start().await;
    let client = client_for(&hub);
    client.register_peer(make_peer(), none()).await.unwrap();
    let error = client.register_peer(make_peer(), none()).await.unwrap_err();
    assert!(
        matches!(error, ClientError::AlreadyRegistered(_)),
        "{error}"
    );
}

#[tokio::test]
async fn client_heartbeat_while_registered() {
    let hub = start().await;
    let client = client_for(&hub);
    client.register_peer(make_peer(), none()).await.unwrap();
    client.send_heartbeat().await.unwrap();
}

#[tokio::test]
async fn client_heartbeat_before_register_errors() {
    let hub = start().await;
    let client = client_for(&hub);
    assert!(matches!(
        client.send_heartbeat().await,
        Err(ClientError::NotRegistered)
    ));
}

#[tokio::test]
async fn client_discover_by_instance_id() {
    let hub = start().await;
    let client = client_for(&hub);
    let peer = make_peer();
    client.register_peer(peer.clone(), none()).await.unwrap();
    let found = client
        .discovery()
        .discover_by_instance_id(peer.instance_id())
        .await
        .unwrap();
    assert_eq!(found.instance_id(), peer.instance_id());
}

#[tokio::test]
async fn client_discover_by_worker_id() {
    let hub = start().await;
    let client = client_for(&hub);
    let peer = make_peer();
    client.register_peer(peer.clone(), none()).await.unwrap();
    let found = client
        .discovery()
        .discover_by_worker_id(peer.worker_id())
        .await
        .unwrap();
    assert_eq!(found.instance_id(), peer.instance_id());
}

#[tokio::test]
async fn client_unregister_removes_from_server() {
    let hub = start().await;
    let client = client_for(&hub);
    let peer = make_peer();
    client.register_peer(peer.clone(), none()).await.unwrap();
    client.unregister().await.unwrap();
    assert!(!client.is_registered());
    assert_eq!(lookup_status(&hub, &peer).await, 404);
}

#[tokio::test]
async fn client_unregister_noop_when_not_registered() {
    let hub = start().await;
    let client = client_for(&hub);
    client.unregister().await.unwrap();
}

#[tokio::test]
async fn client_discover_after_unregister_errors() {
    let hub = start().await;
    let client = client_for(&hub);
    let peer = make_peer();
    client.register_peer(peer.clone(), none()).await.unwrap();
    client.unregister().await.unwrap();
    assert!(
        client
            .discovery()
            .discover_by_instance_id(peer.instance_id())
            .await
            .is_err()
    );
}

/// Dropping the last clone of a registered client sends `DELETE`.
#[tokio::test]
async fn registration_guard_drop_fires_delete() {
    let hub = start().await;
    let peer = make_peer();
    {
        let client = client_for(&hub);
        client.register_peer(peer.clone(), none()).await.unwrap();
        let clone = client.clone();
        drop(client);
        // A clone still holds the registration.
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(lookup_status(&hub, &peer).await, 200);
        drop(clone);
    }
    let hub_ref = &hub;
    let gone = eventually(Duration::from_secs(2), || {
        hub_ref.store().get(peer.instance_id()).is_none()
    })
    .await;
    assert!(gone, "dropping the client did not unregister");
}

/// The list half of kvbm's `registered_client_visible_in_list_then_removed_on_drop`
/// is in `integration.rs`; this is the drop half.
#[tokio::test]
async fn a_dropped_client_leaves_the_list() {
    let hub = start().await;
    let peer = make_peer();
    {
        let client = client_for(&hub);
        client.register_peer(peer.clone(), none()).await.unwrap();
        assert_eq!(hub.store().list().len(), 1);
    }
    let hub_ref = &hub;
    assert!(eventually(Duration::from_secs(2), || hub_ref.store().list().is_empty()).await);
}

// ---- new in velo-hub -------------------------------------------------------

/// velo keeps its discovery for as long as it lives. The discovery handle
/// that `velo_builder` installs holds no registration, so dropping the
/// user's client still unregisters while that velo lives. (kvbm passed the
/// client itself to velo, and its registration lived as long as velo did.)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dropping_the_client_unregisters_while_its_velo_lives() {
    let hub = builder().velo(velo_builder()).serve().await.unwrap();
    let client = client_for(&hub);
    let velo = client
        .velo_builder()
        .add_transport(tcp_transport())
        .build()
        .await
        .unwrap();
    client.register(&velo, none()).await.unwrap();
    let id = velo.instance_id();
    drop(client);
    let hub_ref = &hub;
    assert!(
        eventually(Duration::from_secs(2), || hub_ref.store().get(id).is_none()).await,
        "the velo's discovery handle kept the registration alive"
    );
    drop(velo);
    hub.shutdown().await.unwrap();
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct Ping {
    value: u64,
}

/// Two velo instances built from `velo_builder()` find each other through
/// the hub and exchange a message: neither was told the other's address.
/// velo resolves a worker target through its discovery, which is the hub.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_velos_discover_each_other_through_the_hub() {
    let hub = builder().velo(velo_builder()).serve().await.unwrap();
    let (a, b) = (client_for(&hub), client_for(&hub));
    let velo_a = a
        .velo_builder()
        .add_transport(tcp_transport())
        .build()
        .await
        .unwrap();
    let velo_b = b
        .velo_builder()
        .add_transport(tcp_transport())
        .build()
        .await
        .unwrap();
    velo_b
        .register_handler(
            Handler::typed_unary_async::<Ping, Ping, _, _>("echo", |ctx| async move {
                Ok(Ping {
                    value: ctx.input.value + 1,
                })
            })
            .build(),
        )
        .unwrap();
    a.register(&velo_a, none()).await.unwrap();
    b.register(&velo_b, none()).await.unwrap();

    let answer: Ping = tokio::time::timeout(
        Duration::from_secs(5),
        velo_a
            .typed_unary::<Ping>("echo")
            .unwrap()
            .payload(&Ping { value: 41 })
            .unwrap()
            .worker(velo_b.peer_info().worker_id())
            .send(),
    )
    .await
    .expect("the message did not arrive")
    .unwrap();
    assert_eq!(answer, Ping { value: 42 });
    a.unregister().await.unwrap();
    b.unregister().await.unwrap();
    hub.shutdown().await.unwrap();
}

/// `register(&velo, ..)` registers the hub's peer with `velo`, so the
/// first call to the hub's velo works. velo does not ask discovery for a
/// call to an instance id. Without this step the call failed with
/// "Handshake failed: Peer <hub> not registered", and each program had to
/// call `discover_and_register_peer(hub_instance_id)` itself. The first
/// probe of the hub comes one `heartbeat_interval` (10 s) after the hub
/// starts. The handshake of that probe also registers the hub with the
/// client, so this test calls the hub before any probe.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn register_lets_the_client_call_the_hubs_velo_at_once() {
    let hub = builder().velo(velo_builder()).serve().await.unwrap();
    let hub_velo = hub.velo().expect("the hub runs velo");
    install_echo(hub_velo);
    let client = client_for(&hub);
    let velo = client
        .velo_builder()
        .add_transport(tcp_transport())
        .build()
        .await
        .unwrap();
    let response = client.register(&velo, none()).await.unwrap();
    assert_eq!(response.hub_instance_id, Some(hub_velo.instance_id()));
    assert_eq!(
        echo_to(&velo, hub_velo.instance_id(), 41).await.unwrap(),
        42
    );
    // A second register of the same hub leaves the peer as it was.
    client.register(&velo, none()).await.unwrap();
    assert_eq!(echo_to(&velo, hub_velo.instance_id(), 1).await.unwrap(), 2);
    client.unregister().await.unwrap();
    hub.shutdown().await.unwrap();
}

/// A hub that restarts on the same ports runs a new velo instance at a new
/// address. Registering with it registers the new hub's peer, so calls
/// reach the new hub and not the dead one. An in-memory hub does not know
/// the old credential, so the first register after the restart drops it,
/// and the next one registers without a credential. `recovery_etcd.rs`
/// covers the restart that keeps the registration.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn registering_with_a_restarted_hub_registers_the_new_hubs_peer() {
    let hub_a = builder().velo(velo_builder()).serve().await.unwrap();
    install_echo(hub_a.velo().unwrap());
    let client = client_for(&hub_a);
    let velo = client
        .velo_builder()
        .add_transport(tcp_transport())
        .build()
        .await
        .unwrap();
    client.register(&velo, none()).await.unwrap();
    let a_id = hub_a.velo().unwrap().instance_id();
    assert_eq!(echo_to(&velo, a_id, 1).await.unwrap(), 2);
    let ports = (hub_a.public_addr().port(), hub_a.control_addr().port());
    hub_a.shutdown().await.unwrap();

    let mut config = config();
    config.server.public_port = ports.0;
    config.server.control_port = ports.1;
    let hub_b = Hub::builder(config)
        .velo(velo_builder())
        .serve()
        .await
        .unwrap();
    let b_velo = hub_b.velo().unwrap();
    install_echo(b_velo);
    assert_ne!(b_velo.instance_id(), a_id);
    let error = client.register(&velo, none()).await.unwrap_err();
    assert!(!client.is_registered(), "{error}: kept a dead credential");
    let response = client.register(&velo, none()).await.unwrap();
    assert_eq!(response.hub_instance_id, Some(b_velo.instance_id()));
    assert_eq!(echo_to(&velo, b_velo.instance_id(), 7).await.unwrap(), 8);
    client.unregister().await.unwrap();
    hub_b.shutdown().await.unwrap();
}

/// A hub whose first probe comes long after any of these tests ends: the
/// handshake of a probe also registers the hub with the client, so a
/// probe would hide a client that did not.
async fn hub_without_early_probes() -> Hub {
    let mut config = config();
    config.server.heartbeat_interval = Duration::from_secs(600);
    Hub::builder(config)
        .velo(velo_builder())
        .serve()
        .await
        .unwrap()
}

/// One client, two velos in turn, one hub: the second velo has not
/// registered the hub's peer, so `register` registers it there too. The
/// client remembers the pair of ids (client velo, hub velo), not the hub
/// id alone, which would skip the second velo.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_second_velo_on_the_same_client_gets_the_hubs_peer() {
    let hub = hub_without_early_probes().await;
    let hub_id = hub.velo().unwrap().instance_id();
    install_echo(hub.velo().unwrap());
    let client = client_for(&hub);
    let first = client
        .velo_builder()
        .add_transport(tcp_transport())
        .build()
        .await
        .unwrap();
    client.register(&first, none()).await.unwrap();
    assert_eq!(echo_to(&first, hub_id, 1).await.unwrap(), 2);
    client.unregister().await.unwrap();

    let second = client
        .velo_builder()
        .add_transport(tcp_transport())
        .build()
        .await
        .unwrap();
    client.register(&second, none()).await.unwrap();
    assert_eq!(echo_to(&second, hub_id, 3).await.unwrap(), 4);
    client.unregister().await.unwrap();
    hub.shutdown().await.unwrap();
}

/// If the client cannot look up the hub's peer, `register` still succeeds,
/// and the next `register` tries the lookup again: the client remembers a
/// hub peer only after it registered that peer. Here the hub's own entry
/// is out of the store for the first `register`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_hub_peer_lookup_keeps_the_registration_and_is_retried() {
    let hub = hub_without_early_probes().await;
    let hub_id = hub.velo().unwrap().instance_id();
    install_echo(hub.velo().unwrap());
    let own = hub.store().get(hub_id).expect("the hub's own entry");
    hub.store().remove(hub_id, own.incarnation).await.unwrap();

    let client = client_for(&hub);
    let velo = client
        .velo_builder()
        .add_transport(tcp_transport())
        .build()
        .await
        .unwrap();
    client.register(&velo, none()).await.unwrap();
    assert!(client.is_registered());
    assert!(
        echo_to(&velo, hub_id, 1).await.is_err(),
        "the hub's peer was registered without its entry"
    );

    hub.store().put(own.record, None).await.unwrap();
    client.register(&velo, none()).await.unwrap();
    assert_eq!(echo_to(&velo, hub_id, 1).await.unwrap(), 2);
    client.unregister().await.unwrap();
    hub.shutdown().await.unwrap();
}

/// `register(&velo, ..)` installs the heartbeat handler, so the hub's velo
/// probes reach the client and keep it registered. Replaces kvbm's
/// `create_heartbeat_handler_builds`, which only built the handler.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_hub_heartbeat_reaches_the_client_and_keeps_it_registered() {
    let mut config = config();
    config.server.heartbeat_interval = Duration::from_millis(100);
    config.server.heartbeat_max_failures = 2;
    let hub = Hub::builder(config)
        .velo(velo_builder())
        .serve()
        .await
        .unwrap();
    let client = client_for(&hub);
    let velo = client
        .velo_builder()
        .add_transport(tcp_transport())
        .build()
        .await
        .unwrap();
    assert!(client.last_hub_heartbeat().is_none());
    client.register(&velo, none()).await.unwrap();
    tokio::time::sleep(Duration::from_millis(800)).await;
    assert!(hub.store().get(velo.instance_id()).is_some());
    let (seq, _) = client
        .last_hub_heartbeat()
        .expect("the hub's probe did not reach the client");
    assert!(seq > 0);
    client.unregister().await.unwrap();
    hub.shutdown().await.unwrap();
}

/// A second client registering through the same velo does not fail on the
/// heartbeat handler that the first one installed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn registering_through_a_velo_that_has_the_handler_works() {
    let hub = builder().velo(velo_builder()).serve().await.unwrap();
    let client = client_for(&hub);
    let velo: Velo = client
        .velo_builder()
        .add_transport(tcp_transport())
        .build()
        .await
        .unwrap();
    client.register(&velo, none()).await.unwrap();
    client.unregister().await.unwrap();
    client.register(&velo, none()).await.unwrap();
    client.unregister().await.unwrap();
    hub.shutdown().await.unwrap();
}

/// An error answer carries the hub's `ErrorCode`, so a caller can act on it.
#[tokio::test]
async fn hub_errors_carry_their_code() {
    let hub = start().await;
    let client = client_for(&hub);
    let mut unknown = none();
    unknown.insert("no-such-extension".to_string(), serde_json::Value::Null);
    let error = client
        .register_peer(make_peer(), unknown)
        .await
        .unwrap_err();
    assert_eq!(error.code(), Some(ErrorCode::BadRequest), "{error}");
    assert!(!client.is_registered());
}

/// When the hub no longer knows the registration (here someone holding the
/// credential deleted it), the client learns it from its next call and
/// drops the dead registration, so the next `register` starts fresh. Both
/// calls that present the credential follow the rule: a heartbeat answered
/// `not_found`, and a re-registration answered `unauthorized`.
#[tokio::test]
async fn a_dead_registration_is_dropped_and_the_next_register_starts_fresh() {
    let hub = start().await;
    let client = client_for(&hub);
    let peer = make_peer();

    let response = client.register_peer(peer.clone(), none()).await.unwrap();
    assert_eq!(
        unregister_status(&hub, peer.instance_id(), Some(&response.credential)).await,
        204
    );
    let error = client.send_heartbeat().await.unwrap_err();
    assert!(error.code().is_some(), "{error}");
    assert!(!client.is_registered());
    let response = client.register_peer(peer.clone(), none()).await.unwrap();

    assert_eq!(
        unregister_status(&hub, peer.instance_id(), Some(&response.credential)).await,
        204
    );
    let error = client
        .register_peer(peer.clone(), none())
        .await
        .unwrap_err();
    assert!(
        matches!(
            error.code(),
            Some(ErrorCode::Unauthorized | ErrorCode::RegisterAgain)
        ),
        "{error}"
    );
    assert!(!client.is_registered());
    client.register_peer(peer, none()).await.unwrap();
}

/// `ext(name)` reaches an extension's routes: public reads without a
/// credential, control mutations with the registration's credential.
#[tokio::test]
async fn ext_reaches_public_and_control_routes() {
    let hub = builder()
        .extension(Ledger::default())
        .serve()
        .await
        .unwrap();
    let client = client_for(&hub);
    let ledger = client.ext(LedgerProtocol::NAME);
    let peer = make_peer();
    let owner = peer.instance_id();
    let publish_path = format!("/instances/{owner}/publish");
    assert!(matches!(
        ledger
            .control_post::<_, ()>(
                &publish_path,
                &Publish {
                    key: "k".into(),
                    generation: 1
                }
            )
            .await,
        Err(ClientError::NotRegistered)
    ));

    let (name, payload) = ledger_opt_in();
    let mut extensions = none();
    extensions.insert(name.to_string(), payload);
    client.register_peer(peer, extensions).await.unwrap();
    ledger
        .control_post::<_, ()>(
            &publish_path,
            &Publish {
                key: "k".into(),
                generation: 7,
            },
        )
        .await
        .unwrap();
    let hit: Hit = ledger
        .get(&format!("/instances/{owner}/entries/k"))
        .await
        .unwrap();
    assert_eq!(hit.generation, 7);
    let miss = ledger
        .get::<Hit>(&format!("/instances/{owner}/entries/nope"))
        .await
        .unwrap_err();
    assert_eq!(miss.code(), Some(ErrorCode::NotFound));
}

/// `describe` reads the hub's descriptor from the public listener.
#[tokio::test]
async fn describe_names_the_extensions() {
    let hub = builder()
        .extension(Ledger::default())
        .serve()
        .await
        .unwrap();
    let descriptor = client_for(&hub).describe().await.unwrap();
    assert_eq!(descriptor.hub_id, hub.hub_id());
    assert!(
        descriptor
            .extensions
            .iter()
            .any(|extension| extension.name == LedgerProtocol::NAME)
    );
}

/// `from_url` takes the public listener's URL; the control port keeps its
/// default unless set.
#[test]
fn from_url_reads_scheme_host_and_public_port() {
    let client = HubClientBuilder::from_url("http://hub.example:4000")
        .unwrap()
        .build()
        .unwrap();
    assert_eq!(client.public_url().as_str(), "http://hub.example:4000/");
    assert_eq!(
        client.control_url().as_str(),
        format!(
            "http://hub.example:{}/",
            velo_hub::protocol::DEFAULT_CONTROL_PORT
        )
    );
    assert!(HubClientBuilder::from_url("not a url").is_err());
}

/// The hub holds a registration this client does not know about, as after
/// the response to its registration was lost (here the registration is
/// posted around the client). The client's handler answers the hub's probes
/// `ok: false`, so the hub evicts the entry and the owner can register
/// again, instead of being locked out while it answers probes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_client_without_the_registration_answers_not_ok_and_is_freed() {
    let mut config = config();
    config.server.heartbeat_interval = Duration::from_millis(100);
    config.server.heartbeat_max_failures = 2;
    let hub = Hub::builder(config)
        .velo(velo_builder())
        .serve()
        .await
        .unwrap();
    let client = client_for(&hub);
    let velo = client
        .velo_builder()
        .add_transport(tcp_transport())
        .build()
        .await
        .unwrap();
    client.register(&velo, none()).await.unwrap();
    client.unregister().await.unwrap();
    // A registration whose answer the client never saw.
    let orphan = register(&hub, &request(&velo.peer_info()), None).await;
    assert!(!client.is_registered());
    let hub_ref = &hub;
    let id = velo.instance_id();
    assert!(
        eventually(Duration::from_secs(3), || hub_ref.store().get(id).is_none()).await,
        "the client answered its probes ok without holding the registration"
    );
    assert_eq!(
        heartbeat_status(&hub, id, Some(&orphan.credential)).await,
        404
    );
    client.register(&velo, none()).await.unwrap();
    client.unregister().await.unwrap();
    hub.shutdown().await.unwrap();
}

// ---- cancellation and handle rules ------------------------------------------

/// A `register` future dropped while the hub runs the transaction (here a
/// caller's timeout): the hub commits anyway, in its own task, and the
/// client holds nothing. Its handler must answer the hub's probes not ok,
/// so the hub frees the entry and the next `register` succeeds.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dropped_register_future_does_not_answer_probes_ok() {
    let mut config = config();
    config.server.heartbeat_interval = Duration::from_millis(100);
    config.server.heartbeat_max_failures = 2;
    let store = std::sync::Arc::new(velo_hub::store::testing::FaultStore::default());
    let hub = Hub::builder(config)
        .velo(velo_builder())
        .store(store.clone())
        .serve()
        .await
        .unwrap();
    let client = client_for(&hub);
    let velo = client
        .velo_builder()
        .add_transport(tcp_transport())
        .build()
        .await
        .unwrap();
    let id = velo.instance_id();
    let gate = store.gate_next_put();
    let (timed_out, ()) = tokio::join!(
        tokio::time::timeout(Duration::from_millis(200), client.register(&velo, none())),
        gate.entered()
    );
    assert!(timed_out.is_err());
    gate.release();
    let hub_ref = &hub;
    assert!(eventually(Duration::from_secs(2), || hub_ref.store().get(id).is_some()).await);
    assert!(!client.is_registered());
    assert!(
        eventually(Duration::from_secs(3), || hub_ref.store().get(id).is_none()).await,
        "the client holds no registration but answers the hub's probes ok"
    );
    client.register(&velo, none()).await.unwrap();
    client.unregister().await.unwrap();
    hub.shutdown().await.unwrap();
}

/// A re-registration whose future is dropped: the hub may have committed
/// it (here it did) and rotated the credential, so the client cannot know
/// whether the credential it holds still works. It fails closed: it drops
/// the registration, answers the hub's probes not ok, and the hub frees the
/// entry on its own, with no call from the caller. Then a fresh `register`
/// works.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dropped_re_register_fails_closed_and_the_hub_frees_the_entry() {
    let mut config = config();
    config.server.heartbeat_interval = Duration::from_millis(100);
    config.server.heartbeat_max_failures = 2;
    let store = std::sync::Arc::new(velo_hub::store::testing::FaultStore::default());
    let hub = Hub::builder(config)
        .velo(velo_builder())
        .store(store.clone())
        .serve()
        .await
        .unwrap();
    let client = client_for(&hub);
    let velo = client
        .velo_builder()
        .add_transport(tcp_transport())
        .build()
        .await
        .unwrap();
    let id = velo.instance_id();
    let first = client.register(&velo, none()).await.unwrap();
    let gate = store.gate_next_put();
    let (timed_out, ()) = tokio::join!(
        tokio::time::timeout(Duration::from_millis(200), client.register(&velo, none())),
        gate.entered()
    );
    assert!(timed_out.is_err());
    gate.release();
    let hub_ref = &hub;
    assert!(
        eventually(Duration::from_secs(2), || {
            hub_ref
                .authority()
                .authorize(id, Some(&first.credential))
                .is_err()
        })
        .await
    );
    assert!(!client.is_registered());
    assert!(
        eventually(Duration::from_secs(3), || hub_ref.store().get(id).is_none()).await,
        "the hub kept a registration that nobody can use"
    );
    client.register(&velo, none()).await.unwrap();
    client.unregister().await.unwrap();
    hub.shutdown().await.unwrap();
}

/// An `ExtClient` control call answered `unauthorized` (someone with the
/// credential re-registered around the client) drops the registration,
/// like every other call that presents the credential.
#[tokio::test]
async fn an_ext_control_call_answered_unauthorized_drops_the_registration() {
    let hub = builder()
        .extension(Ledger::default())
        .serve()
        .await
        .unwrap();
    let client = client_for(&hub);
    let ledger = client.ext(LedgerProtocol::NAME);
    let peer = make_peer();
    let owner = peer.instance_id();
    let (name, payload) = ledger_opt_in();
    let mut extensions = none();
    extensions.insert(name.to_string(), payload);
    let first = client
        .register_peer(peer.clone(), extensions)
        .await
        .unwrap();
    let _second = register(
        &hub,
        &request_with(&peer, &[ledger_opt_in()]),
        Some(&first.credential),
    )
    .await;
    let error = ledger
        .control_post::<_, ()>(
            &format!("/instances/{owner}/publish"),
            &Publish {
                key: "k".into(),
                generation: 1,
            },
        )
        .await
        .unwrap_err();
    assert_eq!(error.code(), Some(ErrorCode::Unauthorized), "{error}");
    assert!(!client.is_registered());
}

/// The hub holds a registration the client never got, and the caller
/// retries `register` in a tight loop (each refused with 401). While a
/// call is in flight the handler would answer probes ok, and the hub would
/// never reach `heartbeat_max_failures`. A credential-free register that the
/// hub refuses tells the client that an orphan holds its instance, so the
/// handler stops answering ok until a registration succeeds.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tight_register_retry_loop_still_frees_the_orphan() {
    let mut config = config();
    config.server.heartbeat_interval = Duration::from_millis(100);
    config.server.heartbeat_max_failures = 2;
    let hub = Hub::builder(config)
        .velo(velo_builder())
        .serve()
        .await
        .unwrap();
    let client = client_for(&hub);
    let velo = client
        .velo_builder()
        .add_transport(tcp_transport())
        .build()
        .await
        .unwrap();
    // Installs the handler; the hub refuses the payload, so nothing is held.
    let mut unknown = none();
    unknown.insert("no-such-extension".to_string(), serde_json::Value::Null);
    assert!(client.register(&velo, unknown).await.is_err());
    let _orphan = register(&hub, &request(&velo.peer_info()), None).await;
    assert!(!client.is_registered());

    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    let mut got_in = false;
    while tokio::time::Instant::now() < deadline {
        match client.register(&velo, none()).await {
            Ok(_) => {
                got_in = true;
                break;
            }
            // `busy` while the hub evicts the orphan: retry, as the
            // protocol says.
            Err(ClientError::Hub {
                code: ErrorCode::Unauthorized | ErrorCode::Busy,
                ..
            }) => continue,
            Err(error) => panic!("{error}"),
        }
    }
    assert!(got_in, "retries without backoff kept the orphan alive");
    client.unregister().await.unwrap();
    hub.shutdown().await.unwrap();
}

/// An `ExtClient` is not a clone of the client: like `HubDiscovery`, it
/// must not keep the registration alive once every `HubClient` is dropped.
/// Its control calls then answer `NotRegistered`.
#[tokio::test]
async fn an_ext_client_does_not_keep_the_registration_alive() {
    let hub = start().await;
    let peer = make_peer();
    let client = client_for(&hub);
    client.register_peer(peer.clone(), none()).await.unwrap();
    let ext = client.ext("anything");
    drop(client);
    let hub_ref = &hub;
    assert!(
        eventually(Duration::from_secs(2), || hub_ref
            .store()
            .get(peer.instance_id())
            .is_none())
        .await,
        "the ExtClient kept the registration alive"
    );
    assert!(matches!(
        ext.control_post::<_, ()>("/x", &()).await,
        Err(ClientError::NotRegistered)
    ));
}

/// The hub no longer has the registration (an `unregister` whose future
/// was dropped after the hub removed the entry). The next heartbeat's
/// answer says so, and the client drops the registration, so
/// `is_registered()` tells the truth again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_heartbeat_the_hub_does_not_know_drops_the_registration() {
    let store = std::sync::Arc::new(velo_hub::store::testing::FaultStore::default());
    let hub = builder()
        .velo(velo_builder())
        .store(store.clone())
        .serve()
        .await
        .unwrap();
    let client = client_for(&hub);
    let velo = client
        .velo_builder()
        .add_transport(tcp_transport())
        .build()
        .await
        .unwrap();
    let id = velo.instance_id();
    client.register(&velo, none()).await.unwrap();
    let gate = store.gate_next_remove();
    let (timed_out, ()) = tokio::join!(
        tokio::time::timeout(Duration::from_millis(200), client.unregister()),
        gate.entered()
    );
    assert!(timed_out.is_err());
    gate.release();
    let hub_ref = &hub;
    assert!(eventually(Duration::from_secs(2), || hub_ref.store().get(id).is_none()).await);
    assert!(client.send_heartbeat().await.is_err());
    assert!(!client.is_registered());
    client.register(&velo, none()).await.unwrap();
    client.unregister().await.unwrap();
    hub.shutdown().await.unwrap();
}

#[test]
fn an_ipv6_literal_host_builds() {
    let client = HubClientBuilder::default()
        .host("2001:db8::1")
        .build()
        .unwrap();
    assert_eq!(
        client.public_url().as_str(),
        format!(
            "http://[2001:db8::1]:{}/",
            velo_hub::protocol::DEFAULT_PUBLIC_PORT
        )
    );
}

// ---- M3 review pass 1 -------------------------------------------------------

fn client_with_http(hub: &Hub, http: reqwest::Client) -> HubClient {
    HubClient::builder()
        .host("127.0.0.1")
        .public_port(hub.public_addr().port())
        .control_port(hub.control_addr().port())
        .http_client(http)
        .build()
        .unwrap()
}

/// A `register_service` answered `unauthorized` (the credential was rotated
/// around the client) drops the registration, like every other call that
/// presents the credential.
#[tokio::test]
async fn register_service_answered_unauthorized_drops_the_registration() {
    let hub = start().await;
    let client = client_for(&hub);
    let peer = make_peer();
    let first = client
        .register_peer(peer.clone(), Default::default())
        .await
        .unwrap();
    // Someone with the credential re-registers around the client.
    let _second = register(&hub, &request(&peer), Some(&first.credential)).await;
    let error = client.register_service("svc").await.unwrap_err();
    assert_eq!(error.code(), Some(ErrorCode::Unauthorized), "{error}");
    assert!(
        !client.is_registered(),
        "the client kept a credential the hub rejected"
    );
}

/// The same, checked before any further call: a re-registration that got
/// no answer fails closed (the client holds nothing), so the handler
/// answers not ok and the hub frees the registration nobody can use.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_timed_out_re_registration_leaves_nothing_held() {
    let store = std::sync::Arc::new(velo_hub::store::testing::FaultStore::default());
    let hub = builder().store(store.clone()).serve().await.unwrap();
    let http = reqwest::Client::builder()
        .timeout(Duration::from_millis(300))
        .build()
        .unwrap();
    let client = client_with_http(&hub, http);
    let peer = make_peer();
    client
        .register_peer(peer.clone(), Default::default())
        .await
        .unwrap();
    let gate = store.gate_next_put();
    let again = client.register_peer(peer.clone(), Default::default());
    let (answer, _) = tokio::join!(again, async {
        gate.entered().await;
        tokio::time::sleep(Duration::from_millis(600)).await;
        gate.release();
    });
    assert!(answer.is_err());
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        !client.is_registered(),
        "the client holds a credential that may be dead; it must fail closed"
    );
    hub.shutdown().await.unwrap();
}

/// A re-registration whose request times out on the client while the hub
/// commits it is the same "no answer" as a dropped future: the hub rotated
/// the credential, so the one the client held is dead.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_timed_out_re_registration_fails_closed() {
    let store = std::sync::Arc::new(velo_hub::store::testing::FaultStore::default());
    let hub = builder().store(store.clone()).serve().await.unwrap();
    let http = reqwest::Client::builder()
        .timeout(Duration::from_millis(300))
        .build()
        .unwrap();
    let client = client_with_http(&hub, http);
    let peer = make_peer();
    let first = client
        .register_peer(peer.clone(), Default::default())
        .await
        .unwrap();
    let gate = store.gate_next_put();
    let again = client.register_peer(peer.clone(), Default::default());
    let (answer, _) = tokio::join!(again, async {
        gate.entered().await;
        tokio::time::sleep(Duration::from_millis(600)).await;
        gate.release();
    });
    assert!(
        matches!(answer, Err(ClientError::Transport(ref e)) if e.is_timeout()),
        "{answer:?}"
    );
    // Give the hub's transaction time to commit.
    tokio::time::sleep(Duration::from_millis(200)).await;
    // The hub rotated the credential, so the one the client held is dead,
    // and the client no longer holds it.
    let id = peer.instance_id();
    assert!(
        hub.authority()
            .authorize(id, Some(&first.credential))
            .is_err()
    );
    assert!(!client.is_registered());
    hub.shutdown().await.unwrap();
}

/// An extension whose `on_registered` takes 700 ms when the registrant opts
/// in: a conforming slow registration, longer than two heartbeat intervals.
#[derive(Default)]
struct Slow;

ext_protocol!(SlowProtocol, "slow");

impl velo_hub::Extension for Slow {
    type Protocol = SlowProtocol;
    type Staged = ();
    async fn prepare(
        &self,
        _: &velo_hub::Txn<'_>,
        _: Option<()>,
    ) -> Result<(), velo_hub::Rejection> {
        Ok(())
    }
    fn commit(&self, _: (), _: &velo_hub::Committed<'_>) -> Option<()> {
        None
    }
    async fn on_registered(&self, reg: &velo_hub::Committed<'_>) {
        if reg.extensions.contains_key("slow") {
            tokio::time::sleep(Duration::from_millis(700)).await;
        }
    }
    fn on_removed(&self, _: velo_hub::store::Removal, _hub_id: velo_hub::protocol::HubId) {}
}

async fn slow_hub() -> Hub {
    let mut config = config();
    config.server.heartbeat_interval = Duration::from_millis(100);
    config.server.heartbeat_max_failures = 2;
    Hub::builder(config)
        .velo(velo_builder())
        .extension(Slow)
        .serve()
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slow_registration_keeps_its_entry() {
    let hub = slow_hub().await;
    let client = client_for(&hub);
    let velo = client
        .velo_builder()
        .add_transport(tcp_transport())
        .build()
        .await
        .unwrap();
    client.register(&velo, slow_opt_in()).await.unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(client.is_registered());
    assert!(
        hub.store().get(velo.instance_id()).is_some(),
        "control: the entry was evicted even without orphaned"
    );
    client.unregister().await.unwrap();
    hub.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
/// After an orphan was freed, the registration that succeeds must not be
/// evicted while its transaction runs: the hub does not probe an owner whose
/// registration is in flight, so a slow `on_registered` cannot let the probes
/// remove the entry before the client has its answer.
async fn a_slow_registration_after_an_orphan_keeps_its_entry() {
    let hub = slow_hub().await;
    let client = client_for(&hub);
    let velo = client
        .velo_builder()
        .add_transport(tcp_transport())
        .build()
        .await
        .unwrap();
    // Install the handler; refuse the payload so nothing is held.
    let mut unknown = Extensions::new();
    unknown.insert("no-such-extension", serde_json::Value::Null);
    assert!(client.register(&velo, unknown).await.is_err());
    // An orphan: a registration the client never got.
    let _orphan = register(&hub, &request(&velo.peer_info()), None).await;
    let refused = client.register(&velo, Default::default()).await;
    assert_eq!(refused.unwrap_err().code(), Some(ErrorCode::Unauthorized));
    // The hub frees the orphan (handler answers not ok).
    assert!(
        eventually(Duration::from_secs(5), || hub
            .store()
            .get(velo.instance_id())
            .is_none())
        .await
    );
    // Now the register that should succeed.
    let answer = client.register(&velo, slow_opt_in()).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let held = hub.store().get(velo.instance_id()).is_some();
    assert!(
        answer.is_ok() && held,
        "the registration was evicted while it ran: answer ok = {}, hub holds = {held}",
        answer.is_ok()
    );
    let _ = client.unregister().await;
    hub.shutdown().await.unwrap();
}

fn slow_opt_in() -> Extensions {
    let mut m = Extensions::new();
    m.insert("slow", serde_json::Value::Null);
    m
}

/// A panic in an extension's `on_registered` after the credential
/// committed: the transaction's `Drop` retires the entry and fails the
/// credential closed, and the hub answers `register_again` (not 500), so
/// the client drops the credential the hub rotated away.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hub_panic_after_the_write_drops_the_registration() {
    let store = std::sync::Arc::new(velo_hub::store::testing::FaultStore::default());
    let hub = builder()
        .store(store.clone())
        .extension(Ledger::default())
        .serve()
        .await
        .unwrap();
    let ledger = hub.extension::<Ledger>().unwrap();
    let client = client_for(&hub);
    let peer = make_peer();
    let first = client
        .register_peer(peer.clone(), Default::default())
        .await
        .unwrap();

    ledger.panic_next_registered();
    let answer = client.register_peer(peer.clone(), Default::default()).await;
    assert!(
        matches!(
            &answer,
            Err(velo_hub::client::ClientError::Hub {
                code: velo_hub::protocol::ErrorCode::RegisterAgain,
                ..
            })
        ),
        "control: {answer:?}"
    );
    assert!(
        eventually(Duration::from_secs(1), || store
            .get(peer.instance_id())
            .is_none())
        .await,
        "control: the hub retired the entry"
    );
    assert!(
        hub.authority()
            .authorize(peer.instance_id(), Some(&first.credential))
            .is_err(),
        "control: the hub rotated the credential away"
    );
    assert!(
        !client.is_registered(),
        "the client holds a credential the hub rotated away after a 500 on a re-registration"
    );
}

/// An indeterminate store write that cannot be resolved: the hub drops
/// both the prior registration and the attempted one and reserves the
/// entry, whose record holds the presented credential. It answers
/// `recovered`, so the client keeps that credential (and raises its
/// `recovered` flag), and the next `register` recovers the entry.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unresolved_write_answers_recovered_and_the_credential_recovers() {
    use velo_hub::store::testing::PutFault;
    let store = std::sync::Arc::new(velo_hub::store::testing::FaultStore::default());
    let hub = builder().store(store.clone()).serve().await.unwrap();
    let client = client_for(&hub);
    let peer = make_peer();
    let first = client
        .register_peer(peer.clone(), Default::default())
        .await
        .unwrap();

    store.fault_next_put(PutFault::IndeterminateWritten);
    store.fail_next_resolve();
    let answer = client.register_peer(peer.clone(), Default::default()).await;
    assert!(
        matches!(
            &answer,
            Err(velo_hub::client::ClientError::Hub {
                code: velo_hub::protocol::ErrorCode::Recovered,
                ..
            })
        ),
        "{answer:?}"
    );
    assert!(client.is_registered(), "the client keeps the credential");
    assert!(*client.recovered().borrow());
    let again = client
        .register_peer(peer.clone(), Default::default())
        .await
        .expect("the credential recovers the reserved entry");
    assert_ne!(again.epoch, first.epoch);
    assert!(!*client.recovered().borrow());
}

// ---- typed extension clients ----------------------------------------------

/// The badge extension's wire contract. A registrant opts in with a label;
/// the reply is its badge, which carries the registration's epoch, so a
/// reply from one registration differs from the reply of the next.
struct BadgeProtocol;

impl ExtensionProtocol for BadgeProtocol {
    const NAME: &'static str = "badge";
    type Registration = Label;
    type Reply = Badge;
}

/// The same name as [`BadgeProtocol`] with another reply type: a client
/// built against another version of the protocol.
struct WrongBadgeProtocol;

impl ExtensionProtocol for WrongBadgeProtocol {
    const NAME: &'static str = "badge";
    type Registration = Label;
    type Reply = u64;
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Label {
    label: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Badge {
    label: String,
    epoch: velo_hub::protocol::RegistrationEpoch,
}

/// Badges by owner. It replies only to a registrant that opted in. It
/// fences nothing: each test has one registrant at a time.
#[derive(Default)]
struct Badges {
    held: parking_lot::Mutex<std::collections::HashMap<velo_hub::velo::InstanceId, Badge>>,
}

impl velo_hub::Extension for Badges {
    type Protocol = BadgeProtocol;
    type Staged = Option<Label>;

    async fn prepare(
        &self,
        _: &velo_hub::Txn<'_>,
        payload: Option<Label>,
    ) -> Result<Option<Label>, velo_hub::Rejection> {
        Ok(payload)
    }

    fn commit(&self, staged: Option<Label>, reg: &velo_hub::Committed<'_>) -> Option<Badge> {
        let mut held = self.held.lock();
        let Some(Label { label }) = staged else {
            held.remove(&reg.owner);
            return None;
        };
        let badge = Badge {
            label,
            epoch: reg.epoch,
        };
        held.insert(reg.owner, badge.clone());
        Some(badge)
    }

    fn on_removed(&self, removal: velo_hub::store::Removal, _hub_id: velo_hub::protocol::HubId) {
        self.held.lock().remove(&removal.id);
    }

    fn public_routes(self: std::sync::Arc<Self>) -> velo_hub::axum::Router {
        velo_hub::axum::Router::new()
            .route(
                "/badges/{instance_id}",
                velo_hub::axum::routing::get(public_badge),
            )
            .with_state(self)
    }

    fn control_routes(self: std::sync::Arc<Self>) -> velo_hub::axum::Router {
        velo_hub::axum::Router::new()
            .route(
                "/instances/{instance_id}",
                velo_hub::axum::routing::get(own_badge).post(relabel),
            )
            .with_state(self)
    }
}

type BadgeState = velo_hub::axum::extract::State<std::sync::Arc<Badges>>;
type BadgeAnswer = Result<velo_hub::axum::Json<Badge>, velo_hub::HubError>;

fn badge_of(badges: &Badges, owner: velo_hub::velo::InstanceId) -> BadgeAnswer {
    badges
        .held
        .lock()
        .get(&owner)
        .cloned()
        .map(velo_hub::axum::Json)
        .ok_or_else(|| velo_hub::HubError::not_found("no badge"))
}

async fn public_badge(
    velo_hub::axum::extract::State(badges): BadgeState,
    velo_hub::HubPath(owner): velo_hub::HubPath<velo_hub::velo::InstanceId>,
) -> BadgeAnswer {
    badge_of(&badges, owner)
}

async fn own_badge(
    velo_hub::axum::extract::State(badges): BadgeState,
    auth: velo_hub::Authorized,
) -> BadgeAnswer {
    badge_of(&badges, auth.owner)
}

async fn relabel(
    velo_hub::axum::extract::State(badges): BadgeState,
    auth: velo_hub::Authorized,
    velo_hub::HubJson(Label { label }): velo_hub::HubJson<Label>,
) -> BadgeAnswer {
    let mut held = badges.held.lock();
    let badge = held
        .get_mut(&auth.owner)
        .ok_or_else(|| velo_hub::HubError::not_found("no badge"))?;
    badge.label = label;
    Ok(velo_hub::axum::Json(badge.clone()))
}

fn badge(label: &str) -> Extensions {
    Extensions::new()
        .with::<BadgeProtocol>(Label {
            label: label.to_string(),
        })
        .unwrap()
}

async fn badge_hub() -> Hub {
    builder()
        .extension(Badges::default())
        .serve()
        .await
        .unwrap()
}

/// Wait for the watch's next value; it must come at once, because every
/// step that changes it has returned before the test looks.
async fn next_reply(watch: &mut ReplyWatch<BadgeProtocol>) -> Result<Badge, ClientError> {
    tokio::time::timeout(Duration::from_secs(1), watch.changed())
        .await
        .expect("the registration changed, so the watch must have changed")
        .expect("the client is alive")
}

/// `with::<P>` puts the payload under `P::NAME`, as JSON; the raw insert
/// is for a caller without the protocol type.
#[test]
fn extensions_key_a_typed_payload_by_the_protocols_name() {
    let mut extensions = badge("a");
    assert_eq!(
        extensions.get(BadgeProtocol::NAME),
        Some(&serde_json::json!({"label": "a"}))
    );
    extensions.insert("other", serde_json::Value::Null);
    assert_eq!(extensions.get("other"), Some(&serde_json::Value::Null));
    let map = extensions.into_inner();
    assert_eq!(map.keys().collect::<Vec<_>>(), ["badge", "other"]);
}

/// A client opts in with the protocol's payload type, reads the reply as
/// the protocol's reply type, and calls the routes with types: no
/// extension name and no `serde_json::Value` in the caller's code.
#[tokio::test]
async fn a_typed_client_opts_in_reads_its_reply_and_calls_its_routes() {
    let hub = badge_hub().await;
    let client = client_for(&hub);
    let badges = client.ext_typed::<BadgeProtocol>();
    assert!(matches!(badges.reply(), Err(ClientError::NotRegistered)));
    assert_eq!(badges.epoch(), None);

    let peer = make_peer();
    let me = peer.instance_id();
    let response = client.register_peer(peer, badge("a")).await.unwrap();
    let reply: Badge = response.reply::<BadgeProtocol>().unwrap();
    assert_eq!(
        reply,
        Badge {
            label: "a".into(),
            epoch: response.epoch
        }
    );
    assert_eq!(badges.reply().unwrap(), reply);
    assert_eq!(badges.epoch(), Some(response.epoch));

    let public: Badge = badges.get(&format!("/badges/{me}")).await.unwrap();
    assert_eq!(public, reply);
    let relabeled: Badge = badges
        .control_post(&format!("/instances/{me}"), &Label { label: "b".into() })
        .await
        .unwrap();
    assert_eq!(relabeled.label, "b");
    let own: Badge = badges
        .control_get(&format!("/instances/{me}"))
        .await
        .unwrap();
    assert_eq!(own, relabeled);
    // The reply is the state at registration; a later change does not
    // rewrite it.
    assert_eq!(badges.reply().unwrap().label, "a");

    let mut watch = badges.watch_reply();
    client.unregister().await.unwrap();
    assert!(matches!(badges.reply(), Err(ClientError::NotRegistered)));
    assert_eq!(badges.epoch(), None);
    assert!(matches!(
        watch.changed().await,
        Some(Err(ClientError::NotRegistered))
    ));
    // Neither the typed client nor its watch keeps the client alive, and
    // the watch ends with the client.
    drop(client);
    assert!(
        tokio::time::timeout(Duration::from_secs(1), watch.changed())
            .await
            .unwrap()
            .is_none()
    );
    hub.shutdown().await.unwrap();
}

/// No reply and a reply of the wrong shape are two errors. No reply means
/// the registrant did not opt in, the extension replied nothing, or the
/// hub is from before replies; the error names the extension.
#[tokio::test]
async fn a_missing_reply_and_an_undecodable_reply_are_distinct_errors() {
    use velo_hub::protocol::ReplyError;

    let hub = badge_hub().await;
    let client = client_for(&hub);
    let peer = make_peer();
    let response = client
        .register_peer(peer.clone(), Extensions::new())
        .await
        .unwrap();
    assert!(matches!(
        response.reply::<BadgeProtocol>(),
        Err(ReplyError::Missing { extension: "badge" })
    ));
    let error = client.ext_typed::<BadgeProtocol>().reply().unwrap_err();
    assert!(
        matches!(
            error,
            ClientError::Reply(ReplyError::Missing { extension: "badge" })
        ),
        "{error:?}"
    );

    client.register_peer(peer, badge("a")).await.unwrap();
    let error = client
        .ext_typed::<WrongBadgeProtocol>()
        .reply()
        .unwrap_err();
    assert!(
        matches!(
            error,
            ClientError::Reply(ReplyError::Decode {
                extension: "badge",
                ..
            })
        ),
        "{error:?}"
    );
    client.unregister().await.unwrap();
    hub.shutdown().await.unwrap();
}

/// The reply belongs to one registration. A hub that restarts without its
/// store does not know the old credential: the first register after the
/// restart is refused, and the watch must say "no reply" at once, not keep
/// the old hub's. The next register gets a new reply, and the watch shows
/// it.
#[tokio::test]
async fn the_reply_watch_follows_the_registration_across_a_hub_restart() {
    check_reply_watch_across_restart(|_| ()).await;
}

/// Run the restart test. `between_hubs` runs after the first hub stops and
/// before the second starts, with the first hub's public address, and what
/// it returns lives to the end.
async fn check_reply_watch_across_restart<T>(between_hubs: impl FnOnce(std::net::SocketAddr) -> T) {
    let hub_a = badge_hub().await;
    let front = Front::new(&hub_a).await;
    let client = front.client();
    let mut watch = client.ext_typed::<BadgeProtocol>().watch_reply();
    assert!(matches!(watch.current(), Err(ClientError::NotRegistered)));

    let peer = make_peer();
    let first = client
        .register_peer(peer.clone(), badge("a"))
        .await
        .unwrap();
    assert_eq!(next_reply(&mut watch).await.unwrap().epoch, first.epoch);

    hub_a.shutdown().await.unwrap();
    let _between = between_hubs(hub_a.public_addr());
    let hub_b = badge_hub().await;
    front.point_at(&hub_b);

    let refused = client
        .register_peer(peer.clone(), badge("a"))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Some(ErrorCode::Unauthorized), "{refused}");
    assert!(
        matches!(
            next_reply(&mut watch).await,
            Err(ClientError::NotRegistered)
        ),
        "the watch kept the old hub's reply while the client holds no registration"
    );
    assert!(client.registration().is_none());

    let second = client.register_peer(peer, badge("a")).await.unwrap();
    assert_ne!(second.epoch, first.epoch);
    let reply = next_reply(&mut watch).await.unwrap();
    assert_eq!(reply.epoch, second.epoch);
    assert_eq!(reply, second.reply::<BadgeProtocol>().unwrap());
    client.unregister().await.unwrap();
    hub_b.shutdown().await.unwrap();
}

/// The hub's two addresses as a client reaches them.
fn hub_addrs(hub: &Hub) -> [std::net::SocketAddr; 2] {
    [hub.public_addr(), hub.control_addr()]
        .map(|addr| std::net::SocketAddr::from(([127, 0, 0, 1], addr.port())))
}

/// Fixed ports in front of a hub that restarts. The test binds them once
/// and holds them to the end, and each hub binds a free port behind them.
/// A second hub that binds the first hub's ports again can find one taken:
/// between the two binds the ports are free, and any other socket on the
/// host may take one.
struct Front {
    addrs: [std::net::SocketAddr; 2],
    target: std::sync::Arc<parking_lot::Mutex<[std::net::SocketAddr; 2]>>,
    accept: Vec<tokio::task::JoinHandle<()>>,
}

impl Front {
    async fn new(hub: &Hub) -> Self {
        let target = std::sync::Arc::new(parking_lot::Mutex::new(hub_addrs(hub)));
        let mut addrs = Vec::new();
        let mut accept = Vec::new();
        for index in 0..2 {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            addrs.push(listener.local_addr().unwrap());
            let target = std::sync::Arc::clone(&target);
            accept.push(tokio::spawn(async move {
                while let Ok((mut inbound, _)) = listener.accept().await {
                    let to = target.lock()[index];
                    tokio::spawn(async move {
                        if let Ok(mut outbound) = tokio::net::TcpStream::connect(to).await {
                            let _ =
                                tokio::io::copy_bidirectional(&mut inbound, &mut outbound).await;
                        }
                    });
                }
            }));
        }
        Self {
            addrs: [addrs[0], addrs[1]],
            target,
            accept,
        }
    }

    /// Send new connections to `hub`.
    fn point_at(&self, hub: &Hub) {
        *self.target.lock() = hub_addrs(hub);
    }

    /// A client of the front. It opens a connection per request, so no
    /// pooled connection to the first hub carries a request after the
    /// switch.
    fn client(&self) -> HubClient {
        let http = reqwest::Client::builder()
            .pool_max_idle_per_host(0)
            .timeout(Duration::from_secs(10))
            .build()
            .unwrap();
        HubClient::builder()
            .host("127.0.0.1")
            .public_port(self.addrs[0].port())
            .control_port(self.addrs[1].port())
            .http_client(http)
            .build()
            .unwrap()
    }
}

impl Drop for Front {
    fn drop(&mut self) {
        for task in &self.accept {
            task.abort();
        }
    }
}

/// Someone with the credential re-registered around the client, so the
/// client's next re-registration is refused with 401 and the client drops
/// its registration. The watch reports the loss.
#[tokio::test]
async fn a_re_registration_refused_with_401_clears_the_reply_watch() {
    let hub = badge_hub().await;
    let client = client_for(&hub);
    let peer = make_peer();
    let first = client
        .register_peer(peer.clone(), badge("a"))
        .await
        .unwrap();
    let mut watch = client.ext_typed::<BadgeProtocol>().watch_reply();
    assert_eq!(watch.current().unwrap().epoch, first.epoch);

    let _around = register(
        &hub,
        &request_with(&peer, &[("badge", serde_json::json!({"label": "x"}))]),
        Some(&first.credential),
    )
    .await;
    let refused = client.register_peer(peer, badge("a")).await.unwrap_err();
    assert_eq!(refused.code(), Some(ErrorCode::Unauthorized), "{refused}");
    assert!(!client.is_registered());
    assert!(
        matches!(
            next_reply(&mut watch).await,
            Err(ClientError::NotRegistered)
        ),
        "the watch kept a reply of a registration the client dropped"
    );
    hub.shutdown().await.unwrap();
}

/// A re-registration whose future is dropped before the hub answers: the
/// hub may have rotated the credential, so the client fails closed and
/// holds nothing. The watch reports that loss too, or it would show a
/// reply while `registration()` is `None`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_re_registration_cancelled_unanswered_clears_the_reply_watch() {
    let store = std::sync::Arc::new(velo_hub::store::testing::FaultStore::default());
    let hub = builder()
        .store(store.clone())
        .extension(Badges::default())
        .serve()
        .await
        .unwrap();
    let client = client_for(&hub);
    let peer = make_peer();
    let first = client
        .register_peer(peer.clone(), badge("a"))
        .await
        .unwrap();
    let mut watch = client.ext_typed::<BadgeProtocol>().watch_reply();
    assert_eq!(watch.current().unwrap().epoch, first.epoch);

    let gate = store.gate_next_put();
    cancel_badge_registration_at_put(&gate, client.register_peer(peer, badge("b"))).await;
    gate.release();
    assert!(!client.is_registered());
    assert!(
        matches!(
            next_reply(&mut watch).await,
            Err(ClientError::NotRegistered)
        ),
        "the watch kept a reply of a registration the client dropped"
    );
    hub.shutdown().await.unwrap();
}

/// A reply's `Deserialize` is the caller's code, and it may wait for
/// anything, here for the last `HubClient` to drop on another thread. That
/// drop writes the watch under the state lock. A decode that still holds
/// the watch's read guard (a guard borrowed in the statement that decodes
/// lives to its end) deadlocks with it. Both `reply()` and
/// `ReplyWatch::current()` copy the registration out first.
#[tokio::test]
async fn a_reply_decoder_can_wait_for_the_last_client_to_drop() {
    use std::cell::Cell;
    use std::sync::mpsc;

    thread_local! {
        static CLIENT: Cell<Option<HubClient>> = const { Cell::new(None) };
    }

    #[derive(Debug, Serialize, Deserialize)]
    #[serde(try_from = "Badge")]
    struct Decoded;

    impl TryFrom<Badge> for Decoded {
        type Error = &'static str;

        fn try_from(_: Badge) -> Result<Self, Self::Error> {
            let client = CLIENT.take().unwrap();
            let (done, dropped) = mpsc::channel();
            std::thread::spawn(move || {
                drop(client);
                let _ = done.send(());
            });
            dropped
                .recv_timeout(Duration::from_secs(1))
                .map_err(|_| "last HubClient drop blocked during reply decode")?;
            Ok(Decoded)
        }
    }

    struct Protocol;
    impl ExtensionProtocol for Protocol {
        const NAME: &'static str = BadgeProtocol::NAME;
        type Registration = Label;
        type Reply = Decoded;
    }

    let hub = badge_hub().await;
    let mut results = Vec::new();
    for use_watch in [false, true] {
        let client = client_for(&hub);
        client.register_peer(make_peer(), badge("a")).await.unwrap();
        let ext = client.ext_typed::<Protocol>();
        CLIENT.set(Some(client));
        results.push(if use_watch {
            ext.watch_reply().current()
        } else {
            ext.reply()
        });
    }
    hub.shutdown().await.unwrap();
    assert!(results.iter().all(Result::is_ok), "{results:?}");
}

/// An extension call in flight holds the client's shared state until it
/// ends. If that state owned the watch's sender, the watch would stay open
/// after the last `HubClient` dropped, and `changed()` would wait for the
/// call instead of answering `None`. The drop closes the watch itself.
#[tokio::test]
async fn dropping_the_client_ends_the_watch_with_a_control_call_in_flight() {
    use futures::FutureExt;

    let hub = badge_hub().await;
    let client = client_for(&hub);
    let peer = make_peer();
    let path = format!("/instances/{}", peer.instance_id());
    client.register_peer(peer, badge("a")).await.unwrap();

    let badges = client.ext_typed::<BadgeProtocol>();
    let mut watch = badges.watch_reply();
    let mut request = Box::pin(badges.control_get::<Badge>(&path));
    assert!(futures::poll!(&mut request).is_pending());
    drop(client);
    assert!(matches!(
        watch.changed().await,
        Some(Err(ClientError::NotRegistered))
    ));

    let end = watch.changed().now_or_never();
    drop(request);
    hub.shutdown().await.unwrap();
    assert!(matches!(end, Some(None)), "watch still pending: {end:?}");
}

/// Drop `register` once its put has reached `gate`, so the hub has the
/// request and the client gets no answer. A deadline that starts with the
/// request can fire first: the request never reaches the gate, and a wait
/// for it never ends.
async fn cancel_badge_registration_at_put(
    gate: &velo_hub::store::testing::Gate,
    register: impl Future,
) {
    let register = std::pin::pin!(register);
    let reached = async {
        tokio::select! {
            () = gate.entered() => {}
            _ = register => panic!("the registration finished while its put was gated"),
        }
    };
    tokio::time::timeout(Duration::from_secs(10), reached)
        .await
        .expect("the registration never reached its put");
}

/// The cancel helper must wait for the put to reach the gate before it
/// cancels. A request slower than a fixed deadline never reaches the gate,
/// and the helper would wait for it for ever.
#[tokio::test(start_paused = true)]
async fn cancellation_fixture_handles_a_delayed_request() {
    let gate = velo_hub::store::testing::Gate::default();
    let request = async {
        tokio::time::sleep(Duration::from_millis(250)).await;
        gate.pass().await;
    };

    tokio::time::timeout(
        Duration::from_secs(2),
        cancel_badge_registration_at_put(&gate, request),
    )
    .await
    .expect("cancellation fixture is still waiting for a cancelled request");
}

/// Another socket takes the first hub's port while no hub holds it. The
/// restart test still runs, because its client reaches both hubs through
/// [`Front`], whose ports the test holds from start to end.
#[tokio::test]
async fn the_reply_restart_fixture_survives_a_competing_port_allocation() {
    check_reply_watch_across_restart(|addr| {
        std::net::TcpListener::bind(addr).expect("take the stopped hub's port")
    })
    .await;
}

/// An observer holds a borrow of `recovered()` and opens a typed client,
/// which takes the client's state lock. A registration that sent on
/// `recovered` while it held the state lock would wait for that borrow,
/// and the observer would wait for the lock. The client decides the flag
/// under the state lock and sends it after the lock is released.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_recovery_observer_can_open_a_typed_client_while_registration_finishes() {
    use std::sync::mpsc;
    use tokio::sync::oneshot;

    let hub = badge_hub().await;
    let client = client_for(&hub);
    let mut watch = client.ext_typed::<BadgeProtocol>().watch_reply();
    let peer = make_peer();
    client
        .register_peer(peer.clone(), badge("a"))
        .await
        .unwrap();
    watch.current().unwrap();

    let observer = client.clone();
    let (borrowed, ready) = oneshot::channel();
    let (published, read_reply) = oneshot::channel();
    let reader = tokio::task::spawn_blocking(move || {
        let recovered = observer.recovered();
        match *recovered.borrow() {
            true => panic!("the hub did not restart"),
            false => {
                borrowed.send(()).unwrap();
                read_reply.blocking_recv().unwrap();
                // Bound the lookup so a lock cycle can unwind on failure.
                let (done, result) = mpsc::channel();
                std::thread::spawn(move || {
                    let reply = observer.ext_typed::<BadgeProtocol>().reply();
                    let _ = done.send(reply);
                });
                result.recv_timeout(Duration::from_secs(2))
            }
        }
    });

    ready.await.unwrap();
    let writer = client.clone();
    let registration = tokio::spawn(async move { writer.register_peer(peer, badge("b")).await });
    assert_eq!(next_reply(&mut watch).await.unwrap().label, "b");
    published.send(()).unwrap();
    let lookup = reader.await.unwrap();
    registration.await.unwrap().unwrap();
    client.unregister().await.unwrap();
    hub.shutdown().await.unwrap();
    assert_eq!(
        lookup
            .expect("typed lookup blocked behind the recovered watch")
            .unwrap()
            .label,
        "b"
    );
}

/// Raw JSON that a `serde_json::Value` would rewrite: unsorted keys,
/// `2.50`, and `1e+13`.
const EXACT_RAW: &str = r#"{"b":1e+13,"a":[1,2.50]}"#;

/// A reply whose text a `serde_json::Value` would change.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct ExactReply {
    wide: u128,
    raw: Box<serde_json::value::RawValue>,
}

struct ExactProtocol;

impl ExtensionProtocol for ExactProtocol {
    const NAME: &'static str = "exact";
    type Registration = ();
    type Reply = ExactReply;
}

/// Replies [`ExactReply`] with a `u128` above `u64::MAX` and [`EXACT_RAW`].
struct Exact;

impl velo_hub::Extension for Exact {
    type Protocol = ExactProtocol;
    type Staged = ();

    async fn prepare(
        &self,
        _: &velo_hub::Txn<'_>,
        _: Option<()>,
    ) -> Result<(), velo_hub::Rejection> {
        Ok(())
    }

    fn commit(&self, (): (), _: &velo_hub::Committed<'_>) -> Option<ExactReply> {
        Some(ExactReply {
            wide: u128::from(u64::MAX) + 2,
            raw: serde_json::value::RawValue::from_string(EXACT_RAW.to_string()).unwrap(),
        })
    }

    fn on_removed(&self, _: velo_hub::store::Removal, _hub_id: velo_hub::protocol::HubId) {}
}

/// The typed client reads a reply from the hub's text exactly, in all
/// three places a caller reads it: the register answer, `reply()`, and
/// the watch. A trip through `serde_json::Value` would turn the wide
/// integer into a float that does not decode as `u128`, and rewrite the
/// raw field.
#[tokio::test]
async fn a_typed_reply_reaches_the_caller_exactly() {
    let hub = builder().extension(Exact).serve().await.unwrap();
    let client = client_for(&hub);
    let exact = client.ext_typed::<ExactProtocol>();
    let mut watch = exact.watch_reply();
    let response = client
        .register_peer(
            make_peer(),
            Extensions::new().with::<ExactProtocol>(()).unwrap(),
        )
        .await
        .unwrap();
    let check = |reply: ExactReply| {
        assert_eq!(reply.wide, u128::from(u64::MAX) + 2);
        assert_eq!(reply.raw.get(), EXACT_RAW);
    };
    check(response.reply::<ExactProtocol>().unwrap());
    check(exact.reply().unwrap());
    check(
        tokio::time::timeout(Duration::from_secs(1), watch.changed())
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
    );
    client.unregister().await.unwrap();
    hub.shutdown().await.unwrap();
}

/// A caller reads `reply()`, another task registers again, and then the
/// caller opens `watch_reply()` to follow the reply. A watch that started
/// with the current registration marked seen would wait for the one after
/// it, and the caller would keep the first reply, of a registration the
/// client no longer holds. The case the watch exists for has this shape:
/// one task re-registers after `recovered()` while another reads the
/// reply. So a new watch's first `changed()` returns the current reply at
/// once.
#[tokio::test]
async fn a_registration_between_reply_and_watch_reply_reaches_the_watch() {
    let hub = badge_hub().await;
    let client = client_for(&hub);
    let badges = client.ext_typed::<BadgeProtocol>();
    let peer = make_peer();
    client
        .register_peer(peer.clone(), badge("a"))
        .await
        .unwrap();

    let read = badges.reply().unwrap();
    // Another task registers again here.
    let second = client.register_peer(peer, badge("b")).await.unwrap();
    let mut watch = badges.watch_reply();

    let next = tokio::time::timeout(Duration::from_secs(1), watch.changed()).await;
    client.unregister().await.unwrap();
    hub.shutdown().await.unwrap();
    assert_ne!(read.epoch, second.epoch);
    let next = next
        .expect("the caller holds the first reply, and the watch never reports the second")
        .expect("the client is alive")
        .unwrap();
    assert_eq!(next.epoch, second.epoch);
}

/// A registration payload travels as a `serde_json::Value`
/// (`RegisterRequest::extensions`), unlike a reply. So `with::<P>` takes
/// a number exactly when a `Value` can hold it. Without serde_json's
/// `arbitrary_precision` feature, that is an integer from `i64::MIN` to
/// `u64::MAX`, and a wider one fails with "number out of range". With the
/// feature anywhere in the build, a `Value` holds any JSON number, and the
/// wide integer goes through exactly. The test checks the rule that holds
/// in both builds: `with` agrees with `serde_json::to_value`.
#[test]
fn typed_opt_in_takes_an_integer_exactly_when_a_json_value_can_hold_it() {
    struct Wide;
    impl ExtensionProtocol for Wide {
        const NAME: &'static str = "wide";
        type Registration = u128;
        type Reply = ();
    }

    for value in [u128::from(u64::MAX), u128::from(u64::MAX) + 1, u128::MAX] {
        match (
            serde_json::to_value(value),
            Extensions::new().with::<Wide>(value),
        ) {
            (Ok(_), Ok(extensions)) => assert_eq!(
                extensions.get(Wide::NAME).unwrap().to_string(),
                value.to_string(),
                "a payload a Value holds goes through exactly"
            ),
            (Err(_), Err(error)) => assert!(
                error.to_string().contains("number out of range"),
                "{value}: {error}"
            ),
            (value_answer, with_answer) => {
                panic!("{value}: to_value answered {value_answer:?}, with answered {with_answer:?}")
            }
        }
    }
}

/// When the build holds a `u128::MAX` in a `Value` (serde_json's
/// `arbitrary_precision`), typed opt-in takes it, and the `with` doc must
/// name that feature rather than promise a range error.
#[test]
fn typed_opt_in_documents_when_a_wide_integer_is_representable() {
    struct Wide;
    impl ExtensionProtocol for Wide {
        const NAME: &'static str = "wide";
        type Registration = u128;
        type Reply = ();
    }

    let value = u128::MAX;
    if serde_json::to_value(value).is_err() {
        return;
    }
    let extensions = Extensions::new().with::<Wide>(value).unwrap();
    assert_eq!(
        extensions.get(Wide::NAME).unwrap().to_string(),
        value.to_string()
    );
    let docs = include_str!("../src/client/typed.rs");
    assert!(
        docs.contains("arbitrary_precision"),
        "typed opt-in preserved the wide integer but its documented range says it fails"
    );
}

// ---- an extension's own refusals ------------------------------------------

/// How the `gate` extension's control route answers a credentialed call.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum GateAnswer {
    /// `velo_hub::Refusal`: 409 `conflict`.
    Refuse,
    /// The extension's own 401, which a refusal must not use.
    Unauthorized,
}

const GATE_REASON: &str = "the gate is closed";

/// An extension with one credentialed control route,
/// `POST /instances/{instance_id}/act`. The `Authorized` extractor accepts
/// the credential first; the handler then refuses as the body says.
#[derive(Default)]
struct Gate;

ext_protocol!(GateProtocol, "gate");

async fn gate_act(
    _auth: velo_hub::Authorized,
    velo_hub::HubJson(answer): velo_hub::HubJson<GateAnswer>,
) -> velo_hub::axum::response::Response {
    use velo_hub::axum::response::IntoResponse;
    match answer {
        GateAnswer::Refuse => velo_hub::Refusal::new(GATE_REASON).into_response(),
        GateAnswer::Unauthorized => {
            velo_hub::HubError::new(ErrorCode::Unauthorized, GATE_REASON).into_response()
        }
    }
}

impl velo_hub::Extension for Gate {
    type Protocol = GateProtocol;
    type Staged = ();
    async fn prepare(
        &self,
        _: &velo_hub::Txn<'_>,
        _: Option<()>,
    ) -> Result<(), velo_hub::Rejection> {
        Ok(())
    }
    fn commit(&self, _: (), _: &velo_hub::Committed<'_>) -> Option<()> {
        None
    }
    fn on_removed(&self, _: velo_hub::store::Removal, _hub_id: velo_hub::protocol::HubId) {}
    fn control_routes(self: std::sync::Arc<Self>) -> velo_hub::axum::Router {
        velo_hub::axum::Router::new().route(
            "/instances/{instance_id}/act",
            velo_hub::axum::routing::post(gate_act),
        )
    }
}

/// A registered client, its peer, and the hub that holds it.
async fn registered_at_gate() -> (Hub, HubClient, velo_hub::velo::PeerInfo) {
    let hub = builder().extension(Gate).serve().await.unwrap();
    let client = client_for(&hub);
    let peer = make_peer();
    client.register_peer(peer.clone(), none()).await.unwrap();
    (hub, client, peer)
}

async fn gate_act_as(
    client: &HubClient,
    peer: &velo_hub::velo::PeerInfo,
    answer: GateAnswer,
) -> ClientError {
    client
        .ext(GateProtocol::NAME)
        .control_post::<_, ()>(&format!("/instances/{}/act", peer.instance_id()), &answer)
        .await
        .unwrap_err()
}

/// An extension that refuses a credentialed call with `Refusal` answers 409
/// `conflict` with its reason, and the client keeps its registration: the
/// hub still accepts the credential (a heartbeat with it succeeds).
///
/// The client drops its registration when a credentialed call answers 401
/// or `register_again` (see the next test), because on a hub route that
/// means the hub no longer accepts the credential. It cannot tell an
/// extension's own 401 from the hub's, so an extension that refused with
/// 401 would make every client drop a live registration. `Refusal` is the
/// one answer an extension uses for "no", so it never sends a 401 by
/// mistake.
#[tokio::test]
async fn an_extension_refusal_answers_409_and_keeps_the_registration() {
    let (hub, client, peer) = registered_at_gate().await;
    let error = gate_act_as(&client, &peer, GateAnswer::Refuse).await;
    match &error {
        ClientError::Hub {
            status,
            code,
            message,
        } => {
            assert_eq!(status.as_u16(), 409, "{error}");
            assert_eq!(*code, ErrorCode::Conflict, "{error}");
            assert_eq!(message, GATE_REASON, "{error}");
        }
        other => panic!("expected the hub's ErrorBody, got {other}"),
    }
    assert!(client.is_registered(), "a refusal dropped the registration");
    client.send_heartbeat().await.unwrap();
    client.unregister().await.unwrap();
    hub.shutdown().await.unwrap();
}

/// The contrast to the test above: the same route, with the same valid
/// credential, answers the extension's own 401, and the client drops a
/// registration the hub still holds. Unlike
/// `an_ext_control_call_answered_unauthorized_drops_the_registration`,
/// where the hub's `Authorized` extractor answers 401 for a stale
/// credential, here the extension answers it after the hub accepted the
/// credential. This is why an extension must refuse with `Refusal`.
#[tokio::test]
async fn an_extensions_own_401_drops_a_live_registration() {
    let (hub, client, peer) = registered_at_gate().await;
    let error = gate_act_as(&client, &peer, GateAnswer::Unauthorized).await;
    assert_eq!(error.code(), Some(ErrorCode::Unauthorized), "{error}");
    assert!(!client.is_registered());
    assert_eq!(
        lookup_status(&hub, &peer).await,
        200,
        "the hub still holds the registration the client dropped"
    );
    hub.shutdown().await.unwrap();
}
