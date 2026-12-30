// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Ported from kvbm-hub `tests/registration_lifecycle.rs`. kvbm drove these
//! with a custom registry and its indexer manager; here `FaultStore` is the
//! custom backend and the `Ledger` toy (common/mod.rs) has the indexer's
//! lifecycle semantics. Every kvbm assertion is kept except two, and the
//! tests that carry those two say what changed and why.

mod common;

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use common::*;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::value::RawValue;
use velo_hub::protocol::{ErrorBody, ErrorCode, ExtensionProtocol, RegisterResponse};
use velo_hub::store::testing::{FaultStore, PutFault};
use velo_hub::store::{HubStore, RegistrationRecord};
use velo_hub::velo::discovery::PeerDiscovery;
use velo_hub::velo::{PeerInfo, WorkerAddress};
use velo_hub::{AttachContext, Committed, Extension, Hub, Rejection, Txn};

async fn start_custom(store: &Arc<FaultStore>, with_velo: bool) -> Hub {
    let mut builder = builder().store(store.clone()).extension(Ledger::default());
    if with_velo {
        builder = builder.velo(velo_builder());
    }
    builder.serve().await.unwrap()
}

/// A worker that reads an extension's state and then registers loses any
/// change made between the two. So `commit` returns a reply, made under the
/// extension's own lock once the registrant is a member, and the hub sends
/// it in the register answer under the extension's name. The roster's
/// reply lists its members, so a reply that names the registrant shows it
/// was read after the registrant joined.
///
/// Only an extension the registrant opted into, and that returned `Some`,
/// has an entry: the ledger returns `None`, and the roster replies to every
/// registrant, also one that did not opt in, whose answer then carries no
/// `extensions` field at all.
#[tokio::test]
async fn a_commit_reply_reaches_the_registrant_under_the_extension_name() {
    let hub = builder()
        .extension(Ledger::default())
        .extension(Roster::default())
        .serve()
        .await
        .unwrap();

    let first = make_peer();
    let response = register(
        &hub,
        &request_with(&first, &[roster_opt_in(), ledger_opt_in()]),
        None,
    )
    .await;
    assert_eq!(
        response.extensions.keys().collect::<Vec<_>>(),
        vec![RosterProtocol::NAME],
        "the ledger replied None, so it has no entry"
    );
    let reply: <RosterProtocol as ExtensionProtocol>::Reply =
        serde_json::from_str(response.extensions[RosterProtocol::NAME].get()).unwrap();
    assert_eq!(reply.members, vec![first.instance_id()]);

    let second = make_peer();
    let response = register(&hub, &request_with(&second, &[roster_opt_in()]), None).await;
    let reply: RosterReply =
        serde_json::from_str(response.extensions[RosterProtocol::NAME].get()).unwrap();
    let members: std::collections::HashSet<_> = reply.members.into_iter().collect();
    assert_eq!(
        members,
        [first.instance_id(), second.instance_id()].into(),
        "the reply is read after the registrant joined"
    );

    let outsider = make_peer();
    let answer = post_register(&hub, &request(&outsider), None).await;
    assert_eq!(answer.status(), 200);
    let raw = answer.text().await.unwrap();
    assert!(
        !raw.contains("extensions"),
        "no reply for a registrant that did not opt in: {raw}"
    );
}

/// An extension that answers every registrant with the same reply.
struct FixedReply<T>(T);

impl<T: Serialize + DeserializeOwned + Send + 'static> ExtensionProtocol for FixedReply<T> {
    const NAME: &'static str = "fixed";
    type Registration = ();
    type Reply = T;
}

impl<T: Clone + Serialize + DeserializeOwned + Send + Sync + 'static> Extension for FixedReply<T> {
    type Protocol = Self;
    type Staged = ();

    async fn prepare(&self, _: &Txn<'_>, _: Option<()>) -> Result<(), Rejection> {
        Ok(())
    }

    fn commit(&self, (): (), _: &Committed<'_>) -> Option<T> {
        Some(self.0.clone())
    }

    fn on_removed(&self, _: velo_hub::store::Removal, _hub_id: velo_hub::protocol::HubId) {}
}

/// Register one fresh peer, opted in, with a hub whose one extension
/// replies `reply`.
async fn register_fixed<T: Clone + Serialize + DeserializeOwned + Send + Sync + 'static>(
    reply: T,
) -> reqwest::Response {
    let hub = builder()
        .extension(FixedReply(reply))
        .serve()
        .await
        .unwrap();
    let body = request_with(&make_peer(), &[("fixed", serde_json::Value::Null)]);
    post_register(&hub, &body, None).await
}

/// The reply, as the register answer carries it, and the answer's own
/// bytes decoded as the protocol type.
async fn fixed_reply(response: reqwest::Response) -> Box<RawValue> {
    assert_eq!(response.status(), 200);
    let body = response.bytes().await.unwrap();
    let answer: RegisterResponse = serde_json::from_slice(&body)
        .expect("a client must be able to read a successful register answer");
    answer.extensions["fixed"].clone()
}

async fn assert_refused(response: reqwest::Response, needle: &str) {
    assert_eq!(response.status(), 409);
    let error: ErrorBody = response.json().await.unwrap();
    assert_eq!(error.code, ErrorCode::RegisterAgain);
    assert!(
        error.message.contains(r#"extension "fixed""#) && error.message.contains(needle),
        "the error names the extension and says {needle:?}: {}",
        error.message
    );
}

/// A `u128` above `u64::MAX` has no exact `serde_json::Value`: a reply
/// sent through one becomes a float, and the client cannot decode it as
/// the protocol's `u128`. The hub sends the reply's own JSON text.
#[tokio::test]
async fn a_wide_integer_reply_reaches_the_client_exactly() {
    let revision = u128::from(u64::MAX) + 2;
    let reply = fixed_reply(register_fixed(revision).await).await;
    assert_eq!(reply.get(), "18446744073709551617");
    assert_eq!(serde_json::from_str::<u128>(reply.get()).unwrap(), revision);
}

/// The size check reads the bytes the client gets. A `Value` would write
/// each `f32` 1e13 (`1e+13`) as `10000000000000.0`, so a reply that measured 24,577
/// bytes took 69,633 on the wire and passed the 64 KiB limit. The reply
/// is now sent as measured, and a reply over the limit as measured fails.
#[tokio::test]
async fn the_size_limit_reads_the_bytes_on_the_wire() {
    let samples = vec![1e13_f32; 4096];
    let typed = serde_json::to_string(&samples).unwrap();
    assert_eq!(typed.len(), 24_577);
    let reply = fixed_reply(register_fixed(samples).await).await;
    assert_eq!(reply.get(), typed, "the bytes sent are the bytes measured");

    // Each sample is `1e+13`, 5 bytes, plus a comma: 16,000 are 96,001 bytes.
    let over = vec![1e13_f32; 16_000];
    assert!(serde_json::to_string(&over).unwrap().len() > 64 * 1024);
    assert_refused(register_fixed(over).await, "over the limit").await;
}

/// `serde_json` decodes at most 127 nested arrays into a `Value`. The client
/// reads the answer's replies as raw JSON text, which has no depth limit,
/// and then decodes each reply from its own root. So a reply that
/// decodes by itself also decodes from the answer, and one that does not
/// fails the registration instead of reaching a client that cannot read
/// it.
#[tokio::test]
async fn a_reply_the_client_cannot_decode_fails_the_registration() {
    fn nested(depth: usize) -> serde_json::Value {
        let mut value = serde_json::Value::Null;
        for _ in 0..depth {
            value = serde_json::Value::Array(vec![value]);
        }
        value
    }

    let deepest = nested(127);
    let reply = fixed_reply(register_fixed(deepest.clone()).await).await;
    let decoded: serde_json::Value = serde_json::from_str(reply.get()).unwrap();
    assert_eq!(decoded, deepest);

    assert_refused(register_fixed(nested(128)).await, "does not decode").await;
}

/// The nesting limit is the depth that the protocol's decoder walks, not
/// a fixed number. A `Reply` of `Box<RawValue>`, or a struct with a
/// `Box<RawValue>` field, does not walk that text, so 128 levels, one more
/// than a `Value` decodes, still reach the client.
#[tokio::test]
async fn a_reply_with_raw_text_takes_deeper_nesting_than_a_value() {
    #[derive(Clone, Serialize, serde::Deserialize)]
    struct ConfigReply {
        revision: u64,
        config: Box<RawValue>,
    }

    let text = format!("{}null{}", "[".repeat(128), "]".repeat(128));
    let raw = RawValue::from_string(text.clone()).unwrap();
    let received = fixed_reply(register_fixed(raw.clone()).await).await;
    let decoded: Box<RawValue> = serde_json::from_str(received.get()).unwrap();
    assert_eq!(decoded.get(), text);

    let reply = ConfigReply {
        revision: 7,
        config: raw,
    };
    let received = fixed_reply(register_fixed(reply).await).await;
    let decoded: ConfigReply = serde_json::from_str(received.get()).unwrap();
    assert_eq!(decoded.revision, 7);
    assert_eq!(decoded.config.get(), text);
}

#[tokio::test]
async fn registry_write_failure_restores_prior_registration_credential() {
    let store = Arc::new(FaultStore::default());
    let hub = start_custom(&store, false).await;
    let peer = make_peer();
    let credential = register_plain(&hub, &peer, None).await.credential;

    store.fault_next_put(PutFault::Fail);
    let failed = post_register(&hub, &request(&peer), Some(&credential)).await;
    assert_eq!(failed.status(), 500);
    assert!(store.contains(peer.instance_id()));

    assert_eq!(
        unregister_status(&hub, peer.instance_id(), Some(&credential)).await,
        204
    );
}

/// `peer` with `marker` as the `velo.wire` entry of its address.
fn with_wire_marker(peer: &PeerInfo, marker: Vec<u8>) -> PeerInfo {
    let mut entries: HashMap<String, Vec<u8>> =
        rmp_serde::from_slice(peer.worker_address().as_bytes()).unwrap();
    entries.insert("velo.wire".to_string(), marker);
    let address = WorkerAddress::from_encoded(rmp_serde::to_vec(&entries).unwrap());
    PeerInfo::new(peer.instance_id(), address)
}

/// A replacement that the hub's velo refuses for its wire is refused before
/// the store write. The store write replaces the prior registration, so a
/// refusal after it would drop a node that still works, and answer
/// `register_again` to every retry.
#[tokio::test]
async fn a_refused_wire_marker_leaves_the_prior_registration() {
    #[derive(serde::Serialize)]
    struct Marker {
        wire: u32,
        oldest: u32,
    }
    let too_new = rmp_serde::to_vec_named(&Marker {
        wire: 1000,
        oldest: 999,
    });
    for (what, marker) in [
        ("incompatible", too_new.unwrap()),
        ("malformed", vec![0xc1]),
    ] {
        let store = Arc::new(FaultStore::default());
        let hub = start_custom(&store, true).await;
        let node = new_velo().await;
        let peer = node.peer_info();
        let credential = register_plain(&hub, &peer, None).await.credential;

        let replacement = with_wire_marker(&peer, marker);
        let refused = post_register(&hub, &request(&replacement), Some(&credential)).await;
        assert_eq!(refused.status(), 400, "{what}");
        assert_eq!(error_code(refused).await, ErrorCode::BadRequest, "{what}");

        assert!(store.contains(peer.instance_id()), "{what}");
        assert_eq!(
            unregister_status(&hub, peer.instance_id(), Some(&credential)).await,
            204,
            "{what}: the prior credential still owns the registration"
        );
    }
}

#[tokio::test]
async fn custom_registry_http_removal_revokes_registration_authority() {
    let store = Arc::new(FaultStore::default());
    let hub = start_custom(&store, false).await;
    let peer = make_peer();
    let credential = register_plain(&hub, &peer, None).await.credential;
    assert_eq!(
        unregister_status(&hub, peer.instance_id(), Some(&credential)).await,
        204
    );
    assert_eq!(
        post_register(&hub, &request(&peer), None).await.status(),
        200
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authenticated_heartbeat_cannot_touch_a_replacement_incarnation() {
    let store = Arc::new(FaultStore::default());
    let hub = start_custom(&store, false).await;
    let peer = make_peer();
    let stale = register_plain(&hub, &peer, None).await.credential;
    let gate = store.gate_next_touch();

    let heartbeat = tokio::spawn({
        let hub = hub.clone();
        let stale = stale.clone();
        let owner = peer.instance_id();
        async move { heartbeat_status(&hub, owner, Some(&stale)).await }
    });
    gate.entered().await;
    let current = register_plain(&hub, &peer, Some(&stale)).await.credential;
    gate.release();

    assert_eq!(
        heartbeat.await.unwrap(),
        409,
        "the stale authorized heartbeat must fail its conditional touch"
    );
    assert_eq!(
        unregister_status(&hub, peer.instance_id(), Some(&current)).await,
        204
    );
}

#[tokio::test]
async fn preloaded_registry_entry_cannot_be_claimed_without_credential() {
    let store = Arc::new(FaultStore::default());
    let peer = make_peer();
    store
        .put(RegistrationRecord::bare(peer.clone()), None)
        .await
        .unwrap();
    let hub = start_custom(&store, false).await;

    let takeover = post_register(&hub, &request(&peer), None).await;
    assert_eq!(takeover.status(), 401);
    assert_eq!(
        store
            .discover_by_instance_id(peer.instance_id())
            .await
            .unwrap()
            .worker_id(),
        peer.worker_id()
    );
}

#[tokio::test]
async fn hub_self_entry_cannot_be_claimed_as_a_client_registration() {
    let store = Arc::new(FaultStore::default());
    let hub = start_custom(&store, true).await;
    let hub_peer = store.list().into_iter().next().unwrap().record.peer;

    let takeover = post_register(&hub, &request(&hub_peer), None).await;
    assert_eq!(takeover.status(), 401);
    let peers: Vec<PeerInfo> = store
        .list()
        .into_iter()
        .map(|stored| stored.record.peer)
        .collect();
    assert_eq!(peers, vec![hub_peer]);
}

#[tokio::test]
async fn failed_server_build_does_not_consume_custom_registry_removal_hook() {
    let store = Arc::new(FaultStore::default());
    let occupied = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let mut config = config();
    config.server.public_port = occupied.local_addr().unwrap().port();
    let failed = Hub::builder(config)
        .store(store.clone())
        .velo(velo_builder())
        .serve()
        .await;
    assert!(
        failed.is_err(),
        "an occupied public port must reject startup"
    );
    assert!(
        store.list().is_empty(),
        "a failed startup must leave no hub entry"
    );

    let hub = start_custom(&store, false).await;
    let peer = make_peer();
    register_plain(&hub, &peer, None).await;
    store.expire(peer.instance_id());
    let mut fresh = post_register(&hub, &request(&peer), None).await;
    for _ in 0..50 {
        if fresh.status() != 409 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
        fresh = post_register(&hub, &request(&peer), None).await;
    }
    assert_eq!(fresh.status(), 200);
}

/// Spawns work hung off the hub's cancellation, then fails to attach.
#[derive(Default)]
struct FailingAttach {
    stopped: Arc<AtomicBool>,
}

ext_protocol!(FailingAttachProtocol, "failing-attach");

impl Extension for FailingAttach {
    type Protocol = FailingAttachProtocol;
    type Staged = ();

    async fn attach(&self, ctx: &AttachContext<'_>) -> anyhow::Result<()> {
        let stopped = Arc::clone(&self.stopped);
        let cancel = ctx.cancellation().clone();
        tokio::spawn(async move {
            cancel.cancelled().await;
            stopped.store(true, Ordering::Release);
        });
        Err(anyhow::anyhow!("injected attach failure"))
    }

    async fn prepare(&self, _txn: &Txn<'_>, _payload: Option<()>) -> Result<(), Rejection> {
        Ok(())
    }

    fn commit(&self, _staged: (), _registration: &Committed<'_>) -> Option<()> {
        None
    }

    fn on_removed(&self, _removal: velo_hub::store::Removal, _hub_id: velo_hub::protocol::HubId) {}
}

#[tokio::test]
async fn failed_manager_attach_cancels_spawned_work_and_leaves_no_hub_entry() {
    let store = Arc::new(FaultStore::default());
    let stopped = Arc::new(AtomicBool::new(false));
    let failed = builder()
        .store(store.clone())
        .velo(velo_builder())
        .extension(FailingAttach {
            stopped: Arc::clone(&stopped),
        })
        .serve()
        .await;
    assert!(failed.is_err(), "an attach failure must abort startup");
    assert!(
        eventually(Duration::from_secs(1), || stopped.load(Ordering::Acquire)).await,
        "a failed startup did not cancel extension work"
    );
    assert!(
        store.list().is_empty(),
        "a failed attach must leave no hub entry"
    );
    start_custom(&store, false).await;
}

#[tokio::test]
async fn explicit_shutdown_removes_the_hub_from_a_custom_registry() {
    let store = Arc::new(FaultStore::default());
    let hub = start_custom(&store, true).await;
    assert_eq!(store.list().len(), 1);
    hub.shutdown().await.unwrap();
    assert!(store.list().is_empty());
}

#[tokio::test]
async fn dropping_the_hub_removes_it_from_a_custom_registry() {
    let store = Arc::new(FaultStore::default());
    let hub = start_custom(&store, true).await;
    assert_eq!(store.list().len(), 1);
    drop(hub);
    assert!(
        eventually(Duration::from_secs(1), || store.list().is_empty()).await,
        "dropping the hub did not remove its entry"
    );
}

// ---- the indexer's lifecycle, through the Ledger toy ---------------------

struct Fixture {
    store: Arc<FaultStore>,
    hub: Hub,
    ledger: Arc<Ledger>,
    client: velo_hub::velo::Velo,
}

async fn ledger_fixture() -> Fixture {
    let store = Arc::new(FaultStore::default());
    let hub = start_custom(&store, true).await;
    let ledger = hub.extension::<Ledger>().unwrap();
    let client = new_velo().await;
    Fixture {
        store,
        hub,
        ledger,
        client,
    }
}

fn invalid_address(peer: &PeerInfo) -> PeerInfo {
    PeerInfo::new(
        peer.instance_id(),
        WorkerAddress::from_encoded(b"invalid-velo-address".to_vec()),
    )
}

/// Same instance, a different address: the map gains an entry.
fn replacement_peer(peer: &PeerInfo) -> PeerInfo {
    let mut address: HashMap<String, Vec<u8>> =
        rmp_serde::from_slice(peer.worker_address().as_bytes()).unwrap();
    address.insert(
        "registration-lifecycle-test".to_string(),
        b"replacement".to_vec(),
    );
    PeerInfo::new(
        peer.instance_id(),
        WorkerAddress::from_encoded(rmp_serde::to_vec(&address).unwrap()),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn indexer_omission_revokes_old_authority_before_registry_write() {
    let f = ledger_fixture().await;
    let owner = f.client.instance_id();
    let initial = register(
        &f.hub,
        &request_with(&f.client.peer_info(), &[ledger_opt_in()]),
        None,
    )
    .await;
    let old = initial.credential;
    assert_eq!(publish(&f.hub, owner, &old, "k", 7).await, 204);

    let gate = f.store.gate_next_put();
    let replacement = tokio::spawn({
        let hub = f.hub.clone();
        let body = request(&f.client.peer_info());
        let old = old.clone();
        async move { post_register(&hub, &body, Some(&old)).await.status() }
    });
    gate.entered().await;

    let stale_publish = publish(&f.hub, owner, &old, "k", 8).await;
    let stale_invalidate = invalidate(&f.hub, owner, &old, "k", 7).await;
    let staged_query = query(&f.hub, owner, "k").await;

    gate.release();
    assert_eq!(replacement.await.unwrap(), 200);
    assert!(
        !stale_publish.is_success(),
        "the old credential could publish while the store write was pending"
    );
    assert!(
        stale_invalidate.is_err(),
        "the old credential could invalidate while the store write was pending"
    );
    assert_eq!(
        staged_query, None,
        "a staged omission remained query-visible"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn indexer_omission_stays_revoked_between_global_commit_and_finalization() {
    let f = ledger_fixture().await;
    let owner = f.client.instance_id();
    let old = register(
        &f.hub,
        &request_with(&f.client.peer_info(), &[ledger_opt_in()]),
        None,
    )
    .await
    .credential;
    assert_eq!(publish(&f.hub, owner, &old, "k", 7).await, 204);

    let gate = f.ledger.gate_next_registered();
    let replacement = tokio::spawn({
        let hub = f.hub.clone();
        let body = request(&f.client.peer_info());
        let old = old.clone();
        async move { post_register(&hub, &body, Some(&old)).await.status() }
    });
    gate.entered().await;

    let stale_publish = publish(&f.hub, owner, &old, "k", 8).await;
    let stale_invalidate = invalidate(&f.hub, owner, &old, "k", 7).await;
    let staged_query = query(&f.hub, owner, "k").await;

    gate.release();
    assert_eq!(replacement.await.unwrap(), 200);
    assert!(
        !stale_publish.is_success(),
        "the old credential revived after the credential commit"
    );
    assert!(
        stale_invalidate.is_err(),
        "the old credential invalidated during finalization"
    );
    assert_eq!(staged_query, None);
    assert!(
        !publish(&f.hub, owner, &old, "k", 9).await.is_success(),
        "the omitted authority returned after finalization"
    );
}

/// Changed from kvbm: the invalid replacement address answered 500 there,
/// after a store write that was then rolled back by replay. Here the hub
/// rejects an address its velo cannot decode before the lock (400), so the
/// prior registration is never touched. Everything else is kept.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn custom_registry_expiry_revokes_indexer_bundle_authority() {
    let f = ledger_fixture().await;
    let owner = f.client.instance_id();
    let body = request_with(&f.client.peer_info(), &[ledger_opt_in()]);
    let credential = register(&f.hub, &body, None).await.credential;
    assert_eq!(publish(&f.hub, owner, &credential, "k", 1).await, 204);

    let mut invalid = body.clone();
    invalid.peer = invalid_address(&f.client.peer_info());
    let rejected = post_register(&f.hub, &invalid, Some(&credential)).await;
    assert_eq!(rejected.status(), 400);
    assert_eq!(
        publish(&f.hub, owner, &credential, "k", 2).await,
        204,
        "a failed re-registration must leave the prior credential working"
    );

    f.store.expire(owner);
    assert!(
        eventually(Duration::from_secs(1), || !f.ledger.has_owner(owner)).await,
        "expiry must reach the ledger"
    );
    assert!(
        !publish(&f.hub, owner, &credential, "k", 3)
            .await
            .is_success(),
        "native expiry must revoke the owner's publish authority"
    );
    let mut fresh = post_register(&f.hub, &body, None).await;
    for _ in 0..50 {
        if fresh.status() != 409 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
        fresh = post_register(&f.hub, &body, None).await;
    }
    assert_eq!(
        fresh.status(),
        200,
        "native expiry must revoke registration authority"
    );
}

/// Changed from kvbm: there the failed re-registration replayed the prior
/// one as a new store write, so `restored_incarnation != initial`. Here the
/// failure happens before any write, so the incarnation is unchanged.
/// Every other assertion is kept: metadata, credential, epoch, the live
/// entry, and the retirement all survive.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_indexer_omission_restores_live_tombstone_credential_and_epoch() {
    let f = ledger_fixture().await;
    let owner = f.client.instance_id();
    let body = request_with(&f.client.peer_info(), &[ledger_opt_in()]);
    let initial = register(&f.hub, &body, None).await;
    let credential = initial.credential;
    let epoch = initial.epoch;
    let initial_incarnation = f.store.current_incarnation(owner).unwrap();

    assert_eq!(publish(&f.hub, owner, &credential, "retired", 7).await, 204);
    assert_eq!(
        invalidate(&f.hub, owner, &credential, "retired", 7).await,
        Ok(true)
    );
    assert_eq!(publish(&f.hub, owner, &credential, "live", 9).await, 204);

    let mut invalid = request(&f.client.peer_info());
    invalid.peer = invalid_address(&f.client.peer_info());
    let rejected = post_register(&f.hub, &invalid, Some(&credential)).await;
    assert_eq!(rejected.status(), 400);

    assert_eq!(
        f.store.current_incarnation(owner).unwrap(),
        initial_incarnation,
        "no write happened, so the incarnation is the original"
    );
    assert_eq!(
        f.store
            .discover_by_instance_id(owner)
            .await
            .unwrap()
            .address_checksum(),
        body.peer.address_checksum(),
        "the prior peer metadata must remain"
    );
    assert_eq!(
        heartbeat_status(&f.hub, owner, Some(&credential)).await,
        200,
        "prior authority must remain"
    );

    let hit = query(&f.hub, owner, "live")
        .await
        .expect("the prior live entry must remain");
    assert_eq!(hit.generation, 9);
    assert_eq!(hit.epoch, epoch, "the prior epoch must remain");
    assert!(
        !publish(&f.hub, owner, &credential, "retired", 7)
            .await
            .is_success(),
        "the prior retirement must remain"
    );
    assert_eq!(query(&f.hub, owner, "live").await.unwrap().generation, 9);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn successful_reregistration_starts_a_fresh_bundle_generation_domain() {
    let f = ledger_fixture().await;
    let owner = f.client.instance_id();
    let body = request_with(&f.client.peer_info(), &[ledger_opt_in()]);
    let initial = register(&f.hub, &body, None).await;
    let initial_incarnation = f.store.current_incarnation(owner).unwrap();
    assert_eq!(
        publish(&f.hub, owner, &initial.credential, "k", 9).await,
        204
    );
    assert_eq!(
        query(&f.hub, owner, "k").await.unwrap().epoch,
        initial.epoch
    );

    let mut replacement_body = body.clone();
    replacement_body.peer = replacement_peer(&body.peer);
    assert_ne!(
        replacement_body.peer.address_checksum(),
        body.peer.address_checksum(),
        "the test must use a replacement address as well as a new incarnation"
    );
    let replacement = register(&f.hub, &replacement_body, Some(&initial.credential)).await;
    assert_ne!(initial.epoch, replacement.epoch);
    assert_ne!(
        f.store.current_incarnation(owner).unwrap(),
        initial_incarnation
    );
    assert_eq!(
        query(&f.hub, owner, "k").await,
        None,
        "the replacement must not inherit the prior entries"
    );

    assert_eq!(
        publish(&f.hub, owner, &replacement.credential, "k", 1).await,
        204,
        "the replacement may restart at generation one"
    );
    let hit = query(&f.hub, owner, "k").await.unwrap();
    assert_eq!(hit.generation, 1);
    assert_eq!(hit.epoch, replacement.epoch);
}
