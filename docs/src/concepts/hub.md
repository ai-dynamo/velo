# The hub

The `velo-hub` crate builds a hub: one service that is the peer discovery for a velo application and also hosts extensions. A program builds the hub in `main`, adds extensions or bundles of extensions, picks a store, and serves it. Registration and lookup carry the whole `PeerInfo`, capabilities included. `velo` does not depend on `velo-hub`. An application that does not use a hub picks any velo discovery backend, as before.

The crate has three cargo features. `server` builds the hub. `client` builds the hub client, `velo_hub::client`, without the server. `test-support` adds the store conformance suite and `FaultStore`, a store that fails on request. `velo_hub::protocol` (paths, request and response types, ids) builds under either feature, and with no feature. It is the `velo-hub-ext` crate, re-exported. `velo-hub-ext` depends on `velo-ext` and not on `velo`, so a program that only speaks the hub's wire protocol can depend on it and skip the velo runtime.

```rust,ignore
use velo_hub::{Hub, HubConfig};

let config: HubConfig = serde_json::from_str(&std::fs::read_to_string("hub.json")?)?;
let hub = Hub::builder(config)
    .velo(velo::Velo::builder().add_transport(tcp))
    .bundle(MyBundle::new())
    .serve()
    .await?;
hub.run_until_signal().await?;
```

The library reads no files and parses no flags. The program builds the `HubConfig`. `examples/examples/hub.rs` is a complete hub program: two bundles, one requiring the other, configured by `examples/hub.json`; `--demo` serves on free ports, runs a client against it, and stops. Without `.store(...)`, the hub uses an `InMemoryStore`. Without `.velo(...)`, the hub only does discovery: it does not probe registrants, and liveness is the store's TTL.

## Listeners

A hub serves two HTTP listeners:

| Listener | Default port | Routes |
|---|---|---|
| public | 1337 | `GET /v1/health`, `GET /v1/hub`, peer lookups |
| control | 8337 | the core routes of the public listener, plus registration, unregistration, heartbeat, and probe |

Extension routes are under `/v1/ext/{name}/`. An extension's `public_routes` go on the public listener and its `control_routes` on the control listener. The hub checks that each extension name is one URL segment of `[a-z0-9_-]`, so an extension cannot add a route to a core path.

| Path | Purpose |
|---|---|
| `POST /v1/instances` | register: `{ peer, extensions: { name: payload } }` |
| `GET /v1/instances` | list the registrations |
| `DELETE /v1/instances/{id}` | unregister, with the credential |
| `POST /v1/instances/{id}/heartbeat` | refresh liveness, with the credential |
| `POST /v1/instances/{id}/probe` | the hub sends a heartbeat to the instance over velo |
| `GET /v1/peers/instance/{id}`, `GET /v1/peers/worker/{id}` | peer discovery |

A successful registration returns a credential and an epoch. The credential goes in the `x-velo-hub-credential` header of every mutation that the registration owns. Each registration gets a new credential and a new epoch, and the previous credential stops working. Every error that a core route answers is an `ErrorBody` with a stable `code`, also for a body or a path that the hub cannot parse, and for a route that does not exist. A client acts on the code: `busy` means retry, and `register_again` means register again without a credential. Extension routes get the same behavior when they use the `HubJson`, `HubPath`, and `Authorized` extractors and return `HubError`.

## Store

The hub keeps registrations in a `HubStore`. The hub's routes, its registration transaction, and its own velo instance all use the same store. The hub's velo instance uses the store as its `PeerDiscovery`. `InMemoryStore` is the store that ships. It expires an entry that nobody touched for the TTL (30 s by default).

The store contract:

- Each write of an instance gets a new incarnation, greater than every earlier one of that instance. The hub and the extensions compare incarnations to tell a stale removal from a current one.
- Writes, removals, and touches are conditional on the current incarnation. Work that runs later carries the incarnation that it saw, so it cannot change a later registration of the same instance.
- The removal hook and its snapshot share one point in time. Each entry present at that point is in the snapshot, and the hook hears each later removal once.
- The store reports its continuity. When the store is not `Live`, the hub refuses every credential with 503 and refuses new registrations. Peer lookups continue from the store's local view. A `Fenced` store (another hub holds it) stops the hub.
- Every removal that a call causes or races reaches the removal hook before the call returns. The hub reads the hook's record right after a write, a read-back, or a remove.
- A write can answer `Indeterminate`: a remote write can apply even when its answer is lost. The hub then asks the store which write produced the current record, by the write's op id.

The record holds the peer, the epoch, the extension payloads, a pinned flag for the hub's own entry, and SHA-256 digests of the credentials. The store never holds a credential, so a copy of the store does not give authority.

Each backend runs the conformance suite in `velo_hub::store::conformance` (feature `test-support`). `FaultStore` in `velo_hub::store::testing` is an in-memory store that fails, stops at a gate, or answers `Indeterminate` on request. It passes the same suite when no fault is set.

## The etcd store

`EtcdStore` (feature `etcd`) keeps the registrations in etcd, under a prefix (`/velo-hub/default` by default), so they survive a hub restart.

- An entry's incarnation is the etcd revision of its key. etcd revisions only grow, so incarnations do too.
- Every write is one etcd transaction, conditional on the incarnation. When a write's answer is lost, the hub's read-back first writes a tombstone for the write's op id, and every write requires that tombstone to be absent. So a read-back that finds nothing is final: the write will not apply later.
- The store watches its prefix and keeps a local copy, which serves the sync reads and the peer lookups. A call waits until the watch has applied its own transaction and run the removal hook for it, so the hook rule above holds.
- One hub per prefix. The store takes a lock key on a short lease (10 s) when it connects, and every transaction checks that the lock is still its own. If the lock is lost, for example after a partition, the store is `Fenced` as soon as etcd tells it so, and the hub stops. A hub that cannot reach etcd at all learns this only when it reaches etcd again. It notices that it is cut off when its watch breaks: at once if connections are refused, and after up to about 9 s with the defaults if packets are dropped (the 5 s connection keep-alive plus the request deadline). From then on its store is `Degraded`: it refuses every credential, but it still answers peer lookups from its local view, which may be stale. Its lock can expire before that, two thirds to one lock TTL after the last renewal, so for a few seconds a second hub can take the prefix while the first one still accepts its credentials. A deployment with a standby hub must allow for that window. A clean stop frees the lock. After a crash, the next hub waits for the lock with `wait_for_prefix`.
- Liveness does not use a lease per entry. A `touch` updates the local copy, and the store's reaper removes an entry that nobody touched for the registrant TTL (30 s). Every key of a hub is on one custody lease (5 min), kept alive by the store. So the entries of a hub that crashed stay for the custody TTL, which is how long a restarted hub can recover them. A lease per entry was rejected: it needs one etcd keep-alive stream per touch (about 1,000 a second for 10,000 registrants at the default interval), and a healthy registrant could expire after one late probe.
- A watch that falls behind etcd's compaction loses history. The store is then `Lost`, reloads the prefix, reports every entry that went away in the gap as a removal, and is `Live` again. The hub needs nothing more: the store is fenced to it, so no other writer added an entry in the gap.

Measured against a local etcd 3.5 in Docker (release build, one call at a time): a put takes 2.8 ms and a remove 2.5 ms, against 2.2 ms for a plain etcd put; a touch takes 0.17 µs, because it does not reach etcd; a reaper pass that expires 10,000 entries takes 165 to 187 ms.

## Recovery after a restart

A hub that starts on a store with registrations in it reserves each of them: nobody can claim the instance without a credential, and peer lookups keep working. It also tells its velo instance about each peer, so its probes reach them.

The registrant gets back in with its credential. The hub's heartbeat carries the hub's id, and the client notices that the id changed (`HubClient::recovered()`); a route the registrant calls with its credential answers `recovered`. The client then registers again presenting its credential. The hub checks the credential's digest against the stored record (the credential the registrant presented, or the one that registration minted, whose answer may have been lost), and the registration proceeds as a re-registration of the stored one, with a new credential and a new epoch. Extension state is not replayed: extensions see the owner as new. The registration carries the client's services, so they come back with it. A recovery that fails before its write (an extension refuses it) leaves the instance reserved, so the credential can try again. The same holds for a registration that presented a credential and failed after its write, when the hub could not remove the entry it wrote: the hub answers `recovered`, not `register_again`, so the client keeps the one credential that can recover the entry. The credential the registrant presented stays able to recover until the registrant registers once more, because the record keeps it for the case where the answer to that registration was lost.

## Authority

Only the hub holds credentials. `Authority::authorize(owner, credential)` returns a `Lease` with the incarnation and the epoch of the registration that the credential belongs to. While a registration of that owner is in progress, `authorize` answers `Busy`.

A lease alone does not fence a mutation. A registration can start after `authorize` returns and before the mutation applies. So an extension keeps the epoch that it committed for each owner. It applies an owner's mutation only if the lease's epoch is equal to that epoch, and it does this check under its own lock, in the same critical section as the write.

`authorize` takes a read lock for one hash lookup and a 16-byte compare in constant time, plus one atomic load for continuity. The `Authorized` axum extractor does this for a route with an `{instance_id}` path parameter.

## Extensions

An extension implements `Extension`, and [Write a hub extension](hub-extensions.md) builds one with its client. Its `Protocol` type implements `ExtensionProtocol` from `velo-hub-ext`: the name (`NAME`), the opt-in payload (`Registration`), and the reply in the register answer (`Reply`). The client names the same type, so the two cannot disagree, and it needs no velo runtime. The rejected alternative put the name and the payload type on the server crate's `Extension`, so each client repeated them by hand.

An extension also has a staged type, the extensions it requires, and these hooks:

| Hook | When | Rule |
|---|---|---|
| `admit` | before the registration lock | reject a payload that does not fit the hub's config |
| `prepare` | under the lock, before the store write | can fail; can only hide or revoke, and the staged value undoes that when it drops |
| `commit` | after the write | cannot fail; can return a reply for the registrant |
| `on_registered` | after the credential is live | runs under `step_timeout_ms` and is dropped at the deadline; spawn work that awaits |
| `on_removed` | when the owner's membership in hub `hub_id` ends; its store entry can stay reserved | drop the owner's state if it belongs to that incarnation or an older one, and to that hub |

Each extension sees each registration. The payload is `None` when the registrant did not opt in. Then `commit` drops what the owner had before. `commit`, `on_registered`, and `on_removed` all run under one hub-wide registration lock, so no other registration hook changes extension state between `prepare` and `commit`. The extension's routes and tasks can, because the lock does not cover them. So a check in `prepare` sees one point in time, unless the extension makes its staged value hold the checked state.

`requires` sets the attach order and the start order. At attach, `AttachContext::extension::<T>()` returns an extension that is already attached. It fails if `T` is not in `requires`, so a missing declaration fails at once.

A bundle (`Bundle`) adds a set of extensions and can require other bundles. A bundle never builds another bundle: the program adds each bundle once, and two bundles that require a third share one instance of it. A bundle reads its own section, `bundles.{name}`, of `HubConfig`.

The hub checks the graph before it binds a socket. These are errors: two bundles or two extensions with one name, a required bundle or extension that is not added, a cycle, a name that is not one URL segment, and a config section that no bundle owns.

### Replies

`commit` can return a reply. The hub puts its serialized JSON text, unchanged, in the register answer's `extensions` under the extension's name. A client decodes it to the protocol's `Reply`. Only an extension that the registrant opted into and that returned `Some` has a reply.

The reply is the extension's state when the registrant became a member. The extension reads it under its own lock, in or after the critical section that makes the member visible to its pushes. An update must change the state and pick its push set in one critical section under that lock. Then the update is in the reply or the member is in its push set. Apart, a worker could join between the two steps and get neither. Velo can still fail to deliver a push. Each alternative fails:

- Read the state over HTTP, then register: a change between the two is lost.
- Push from `commit`: the push reaches the worker before its answer and its credential.
- Reply from `prepare`: the member is not visible yet, so the reply is stale.
- Reply from `on_registered`: the reply can be dropped at that hook's deadline.

A lost reply loses its state, so the hub sends no answer without it. Before the credential is live, a reply fails the registration if it fails to serialize, is over 64 KiB serialized, or does not decode back to `Reply` with the protocol's own `Deserialize`. So the decoder sets the nesting limit: 128 levels for `serde_json`, more for one that does not walk raw JSON, such as a `Box<RawValue>` field. The hub also decodes the whole answer, so a sent reply is one its client decodes. The error names the extension and takes the path of any failure after the write:

- 409 `register_again`: no credential can recover the entry, so the client registers again without one, which usually succeeds. If the hub could not remove a first registration's entry, that register gets 401 until the entry leaves the store, and the client retries. The entry leaves at the registrant TTL, or with velo after `heartbeat_max_failures` probes that the unregistered client answers not `ok` (see [Client](#client)).
- 409 `recovered`: the hub could not remove a re-registration's new entry, so it stays reserved for that credential. The client registers again with it. A register without it gets 401 until the entry leaves the store.

The rejected alternative, a `serde_json::Value` in the answer, changes the text. A `u128` above `u64::MAX` becomes a float that no longer decodes as `u128`. An `f32` written as `1e+13` comes back as `10000000000000.0`. A reply of 4,096 such samples measured 24,577 bytes, took 69,633 bytes in the answer, and passed the size check.

An answer with no reply leaves out `extensions`. A client reads a missing field as empty, and a client from before replies ignores it, so old and new clients and hubs work together.

### Member extensions

`MemberExtension` is the short form of `Extension` for an extension that keeps members and pushes state to them. A blanket impl makes it an `Extension`, so the hub takes it by value or in an `Arc`. You write three hooks:

| Hook | When |
|---|---|
| `check` | in `prepare`, for a registrant that opted in; can reject; sees the state at one point in time |
| `joined` | in `commit`, for a registrant that opted in; returns the reply; cannot reject |
| `left` | when a member leaves: a removal, or a registration that does not opt in |

`Members<T>` holds the state `T` and the members, each with the incarnation and epoch it joined with, under one lock. `joined` and `left` get `&mut T` under it. A member that registers again leaves and joins in one critical section.

`admit` runs for every registrant, before the registration lock, so it can also refuse one that did not opt in. A registrant that passed `admit` and `check` is a member whatever `joined` returns, and is in later push sets. An update can run between `check` and the commit. So a rule that must hold at the commit needs the full `Extension`, and a staged value that holds the checked state until then.

The blanket impl does the fencing:

- A removal of an older incarnation than the one that joined is ignored. A removal that arrives twice runs `left` once.
- A hub starts and ends with no members, and one extension instance can serve a later hub. Members belong to the running hub, the last to attach, which cancels `AttachContext::cancellation` before it shuts extensions down. `shutdown` first retires that hub's members in one critical section. After that, no push set includes them, and `update` with one of their leases answers 409. A late `shutdown` of an earlier hub retires only that hub's members, and retiring does not wait for `left`. After the extension's own `shutdown`, `left` runs for each retired member in turn. A `left` that panics does not stop the others. Its member stays pending, and the next hub's `attach` runs its `left` once more, before the extension's own `attach`. A second panic drops it with an error log. If the hub stops waiting at `shutdown_timeout_ms`, the members whose `left` has not run stay pending in the same way.
- An earlier hub's late commit or removal does not change the running hub's members. A commit joins or leaves only if `Committed::hub_id` names the running hub, and otherwise sends no reply. A removal counts only if `on_removed`'s `hub_id` is the running hub. Neither the incarnation nor the store can tell hubs apart. Two stores can issue the same incarnation. A failed registration can keep its prior row reserved after the hub removed it, and a re-registration writes its row before its commit.
- `Members::update(&auth, |state| ..)` is the owner-scoped write. It applies only if the lease's epoch is the one the owner joined with, checked under the write's lock. Otherwise it answers 409 and changes nothing, so a route that authorized before the owner registered again cannot write.
- `Members::update_global(|state| ..)` is the write of a writer that is not a member, such as an operator's route or a tier change by the hub. No lease fences it, so an owner-scoped write must not use it.

Both writes return the members to push to, under the lock where `joined` makes the reply, so the guarantee of [Replies](#replies) holds. Send the pushes from a task after the update returns: hyper drops a handler's future when its caller leaves, and later members would keep the old state until the next update. A push can beat the register answer, so the reply and each push carry a version. The client keeps the highest within one registration, takes a new registration's reply at any version, and ignores a reply or a push for another registration. [Write a hub extension](hub-extensions.md#5-keep-the-highest-version-within-a-registration) tests the rule.

```rust,ignore
#[derive(Default)]
struct EngineConfig {
    members: Members<Versioned>, // Versioned { version: u64, config: String }
}

impl MemberExtension for EngineConfig {
    type Protocol = EngineConfigProtocol; // Registration = (), Reply = Versioned
    type State = Versioned;

    fn members(&self) -> &Members<Versioned> {
        &self.members
    }

    fn joined(&self, state: &mut Versioned, _owner: InstanceId, _payload: ()) -> Option<Versioned> {
        Some(state.clone())
    }
}

// A control route at /instances/{instance_id}/config.
async fn set(State(ext): State<Arc<EngineConfig>>, auth: Authorized, HubJson(config): HubJson<String>)
    -> Result<(), HubError>
{
    let update = ext.members().update(&auth, |state| {
        state.version += 1;
        state.config = config;
        state.clone()
    })?;
    // After the lock, in a task: hyper drops this future if the caller goes away.
    tokio::spawn(async move { push(&update.push_to, &update.value).await });
    Ok(())
}
```

The doc comment of `MemberExtension` has this example in full, and `cargo test --all-features --doc -p velo-hub` compiles it. The full `Extension` stays for an extension that hides or revokes in `prepare`. velo-hub can have only one blanket impl of `Extension`.

### Refusals

An extension route that refuses a request returns `Refusal`. The hub answers 409 with an `ErrorBody` whose code is `conflict` and whose message is the reason. Do not refuse with 401 or 404. A client that gets 401 (`unauthorized`) on a call with its credential drops its registration, because it cannot tell an extension's 401 from the hub's. A client that gets 404 keeps its registration, but reads the 404 as "no such item". So keep 404 for a real miss, such as a key that is not there. `HubError` can send any code, a 401 by mistake too, and `Refusal` sends only 409. The rejected alternative stated the rule in the docs alone, for every extension author to find.

## Registration

```text
handler   spawn the transaction task, and wait for it
task      decode payloads; check registration_requires; admit           400
          take the lock (503 after lock_timeout_ms); begin               401, 409 busy
          prepare each extension, each under step_timeout_ms
            failure: abort; the prior registration is not changed
          write to the store, under step_timeout_ms
            Indeterminate or timeout: resolve the write by its op id
          record the write; velo register_peer; commit each extension;
          a reply that cannot be sent fails, as below
          commit the credential; on_registered each extension; unlock     200
            any failure after the write: remove the new entry,
            on_removed on each extension, forget the velo peer,
            refuse the credential                       409 register_again or recovered
```

The transaction is a task of the hub. hyper drops a request handler when its client closes the connection. If the handler ran the transaction, a disconnect could leave the owner `busy` for ever. Decoding and `admit` run in the task as well, so a panic in any extension hook answers 500.

Each store call that the hub awaits (under the lock, in a request such as the HTTP heartbeat, or in the heartbeat task), and each `on_registered`, runs under `step_timeout_ms`. A store or an extension that never answers cannot hold the lock. A remove that times out counts as indeterminate: the hub reads the store to learn whether it applied.

A failure before the store write leaves the prior registration exactly as it was. A failure after the write removes the registration, including the prior one, and the client registers again. The alternative is to write the prior registration back. kvbm-hub did that, but the restore is a second write that can fail too, and it gives the registration a new incarnation.

If an extension panics, the hub settles the owner. Before the write, it aborts. After the write, it refuses the credential and queues the removal of the entry.

When the hub runs velo, it decodes the peer's address before it takes the lock and answers 400 if the address is not valid. Without velo, the hub stores the address and does not read it.

## Removal

The store calls the hub's removal hook when an entry leaves: an unregistration, a TTL expiry, or a failed heartbeat. The hook revokes the owner's authority at once and puts the removal on a queue. It never waits for the registration lock. A lifecycle task takes the lock and delivers the removal: `on_removed` on each extension in reverse start order, then it forgets the velo peer, then the owner can register again. Until then, the owner's requests answer `busy`.

The lifecycle task forgets the velo peer only if no later incarnation replaced it. So a late delivery does not disconnect a replacement.

`DELETE /v1/instances/{id}` takes the lock and delivers the removal itself. When it answers, each extension has dropped the owner. The hook also queued a delivery, and that second delivery changes nothing. Like a registration, the unregistration runs as a task of the hub, so a client that disconnects cannot leave the owner `busy`.

## Heartbeat

When the hub runs velo, it sends a heartbeat to each registration every `heartbeat_interval_ms` (10 s by default). The registrant answers on the `velo_hub_heartbeat` handler. Each probe times out after one interval. After `heartbeat_max_failures` (3 by default) failures in a row, the hub removes that incarnation. A success touches that incarnation. An answer with `ok: false` counts as a failure: a registrant answers that while it holds no registration with this hub, for example after the response to its registration was lost. The hub committed that registration, but nobody holds its credential, so the registrant could never register again while its probes kept the entry alive. The hub does not probe an instance while its registration transaction runs: the registrant has no answer yet, so it cannot tell its new registration from one it never got, and a slow but conforming `on_registered` would let the probes remove the entry before the answer arrives. Probes run in parallel, so a stopped peer does not delay the others. The hub does not probe its own pinned entry. Without velo, liveness is the store's TTL.

The heartbeat task holds a `WeakVelo`. Extension handlers and tasks that use the hub's `Velo` must also hold a `WeakVelo`, and upgrade it on each call. A handler that holds a `Velo` is in that instance's own handler registry, so the instance holds itself and is never dropped.

## Client

A program that uses a hub builds a `HubClient` (feature `client`), builds its `Velo` from the client, and registers:

```rust,ignore
use velo_hub::client::HubClient;

let hub = HubClient::builder().host("hub.example").build()?;
let velo = hub.velo_builder().add_transport(tcp).build().await?;
hub.register(&velo, Default::default()).await?;
// velo now finds every other registered peer through the hub.
hub.unregister().await?;
```

`velo_builder()` sets the hub as the velo discovery. velo resolves a worker target through it, and `Velo::discover_and_register_peer` resolves an instance id through it.

`register(&velo, extensions)` installs the heartbeat handler on `velo` first, so the hub's probes get an answer as soon as the hub answers the registration. After the registration, `register` registers the hub's velo peer with `velo` (velo does not ask discovery for a call to an instance id). It does this again for a new hub after a restart, and if this step fails, it logs a warning and keeps the registration. `register_peer(peer, extensions)` registers a `PeerInfo` without a handler, for a hub without velo. A client holds one registration. A second `register` of the same peer presents the credential, and the hub replaces the registration: a new credential, a new epoch, and the old credential stops working. If the hub answers `unauthorized` or `register_again`, the client drops the registration it holds, and the next `register` starts again without a credential.

The handler runs where velo's own tasks run. A registrant built with `TaskRuntime::Dedicated` therefore answers the hub's probes while its application holds every worker thread. It raises `recovered()` from a task on the application's runtime, so the flag can follow the answer to the probe.

The client's heartbeat handler answers `ok: true` only while the client holds a registration or is getting one. So when the response to a registration is lost, the hub removes the registration that nobody can use after `heartbeat_max_failures` probes, and the client can register again. A response is lost when the network drops it, and also when the caller drops the `register` future (a timeout around it): the hub runs the registration as its own task and commits it anyway. A guard clears "getting one" on every exit from `register`, also when the future is dropped, so the handler never answers `ok` for a registration the client does not hold. A re-registration that gets no answer from the hub fails closed. No answer means anything but the hub's own response or a request that never left: its future is dropped, its request times out or breaks after it was sent, or a proxy in front of the hub answers 502 or 504. Then: the hub may have committed it and rotated the credential, so the client drops the registration it held, and the hub frees whatever it holds after `heartbeat_max_failures` probes. A `register` without a credential that the hub refuses with `unauthorized` means the hub holds a registration of this instance that the client never got. Until a `register` succeeds, the handler then answers not `ok` even during a call, so a caller that retries in a loop cannot keep that registration alive. The retry gets in after about `heartbeat_interval_ms` times `heartbeat_max_failures` (30 s by default).

An answer that says the hub does not accept the credential (`unauthorized`, `register_again`, on any call, also an extension call) drops the registration the client holds, and so does `not_found` for a heartbeat or an unregister. So `is_registered()` tells the truth again, and the next `register` starts without a credential.

The client is a cheap handle; its clones share the one registration. Dropping the last clone sends `DELETE` in the background on the current runtime, as a best effort: without a runtime, or when the runtime shuts down first, the request is not sent, and the hub's probes or the TTL remove the entry. A program that can await calls `unregister`. If `DELETE` fails, the client keeps the registration, so a retry or the drop sends it again.

velo keeps its discovery for as long as it lives, so the discovery that `velo_builder()` installs is a separate handle, `HubDiscovery`, that holds no registration. If velo held the client itself, the registration would live as long as velo does, and dropping the client would not unregister. The heartbeat handler and `ExtClient` hold the registration weakly for the same reason.

`client.ext(name)` makes JSON calls under `/v1/ext/{name}`. `get` and `post` use the public listener. `control_get`, `control_post`, and `control_delete` use the control listener and send the registration's credential; once every `HubClient` clone is dropped, they answer `NotRegistered`. Every error that the hub answers is a `ClientError::Hub` with the hub's `ErrorCode`, so a caller acts on the code.

### Typed client

A client with an extension's `ExtensionProtocol` type uses it to opt in, read the reply, and call the routes. It writes no extension name and no `serde_json::Value`:

```rust,ignore
use velo_hub::client::Extensions;

let extensions = Extensions::new().with::<Badge>(Label { label: "a".into() })?;
let response = hub.register(&velo, extensions).await?;
let reply: BadgeReply = response.reply::<Badge>()?;

let badges = hub.ext_typed::<Badge>();
let read: BadgeReply = badges.get(&format!("/badges/{}", response.instance_id)).await?;
let now = badges.reply()?; // the reply in the registration the client holds now
```

`Extensions::with::<P>` puts the payload under `P::NAME`. A payload travels as a `serde_json::Value`. Without serde_json's `arbitrary_precision` feature, `with` fails with "number out of range" on an integer above `u64::MAX` or below `i64::MIN`. With it, `with` keeps the integer exact, but a hub built without it fails to decode the integer. Send a wide integer as a string to work with both. `Extensions::insert` takes a name and a JSON value instead.

`RegisterResponse::reply::<P>()` is in `velo-hub-ext`, so a client without velo reads replies. It fails with `ReplyError::Missing` if the registrant did not opt in, the extension replied nothing, or the hub is from before replies. It fails with `ReplyError::Decode` if the reply is not `P::Reply`. Both errors name the extension.

`ext_typed::<P>()` returns a `TypedExtClient<P>` with the calls of `ext(P::NAME)`. Its `reply()` and `epoch()` read the registration the client holds, and give `NotRegistered` and `None` without one. Neither holds the registration, so a push handler can use `epoch()` to check a push's epoch. It cannot tell which registration a reply from another call belongs to: take both from one `RegisterResponse`.

A reply belongs to one registration, and a new registration after a hub restart gets a new one. `watch_reply()` follows it. Its first `changed()` returns at once with the current reply, so a caller that read `reply()` first misses nothing. Later calls return when the registration changes, with the reply of the registration held at that moment, or `NotRegistered` when none is held. Close changes show as the last one, so the watch can skip a registration. An unregister and a new register before `changed()` give only the new reply, with no `NotRegistered`. The client drops its registration on a rejected credential, a re-registration with no answer, and `unregister`. It changes the watch and `registration()` under one lock, so each reply matches the registration held then, though that can change by the time the caller looks. The watch ends (`changed()` gives `None`) when the last `HubClient` drops, even during an extension call, after one `NotRegistered` if it was registered.

The default HTTP client has a 5 s connect timeout and a 60 s request timeout. A registration on a hub with default settings and up to two extensions of its own takes at most 50 s: 5 s to wait for the lock, and 5 s for each step under it (the built-in service directory counts as an extension). A caller that passes its own `reqwest::Client` sets its own timeouts.

An extension can also serve velo handlers on the hub's velo instance, and its client calls them with velo requests, not over HTTP. velo puts no deadline on a velo request, and the hub sends each reply through its own peer table. When the hub removes a registration, it forgets the velo peer. After that, a velo request from that instance gets no reply.

So a client that makes velo calls to the hub sets `.timeout` on each call. It reads `RequestTimeout` as "the hub can have forgotten this instance", and it calls `register` again. That call presents the credential that the client holds. If the hub answers `register_again` or `unauthorized`, the client drops the registration, and the next `register` starts without a credential. `is_registered()` does not show an eviction, because only an answer from the hub changes it. `recovered()` shows only a hub restart.

## Services

A registered instance can serve named services. Another program asks the hub which instances serve a name, or watches the name. A service name is 1 to 128 of `A-Z a-z 0-9 . _ -`, and not `.` or `..`, so it is always one path segment and a URL resolver cannot turn it into another route.

| Route | Listener | Use |
|---|---|---|
| `GET /v1/services` | both | names that have at least one instance |
| `GET /v1/services/{name}` | both | the instances of one name |
| `GET /v1/services/{name}/watch` | both | server-sent events: `initial`, then `added` and `removed` |
| `PUT`, `DELETE /v1/services/{name}/instances/{id}` | control | add or remove an instance, with that instance's credential |

The services are a built-in extension, named `services`, first in the start order. So a service entry follows the same transaction and removal rules as an extension's state: it goes when its registration goes (unregister, expiry, or heartbeat eviction), and there is no second cleanup path that could leave an orphan. A registration may carry the names the instance serves, as the `services` payload: the hub then sets the instance's services to exactly those names. The payload is a JSON array of names, and its wire contract is `ServicesProtocol` in `velo-hub-ext`, which the directory and `HubClient` both name. Without the payload, a re-registration with the credential keeps the instance's services, because the peer still serves them, and a registration without a credential starts with none. A `PUT` or `DELETE` applies only if its lease's epoch is the one the directory committed, under the directory's own lock. The hub does not list the built-in in `GET /v1/hub`, and no other extension can take its name.

A watch takes its snapshot and subscribes in one step, under the directory's lock, so a watcher never misses a change or sees one twice. A watcher that falls more than 128 changes behind gets `disconnected`, and its stream ends: its set is stale, so it watches again. At shutdown the directory's `shutdown` hook ends every watch stream, before the hub drains its listeners, so an open watch does not hold the drain. The hub sends a keep-alive comment every 10 s. A watch of a name that nobody serves costs the hub a small entry and a 128-slot event ring until the watch ends.

The client implements velo's `ServiceDiscovery` with `client.services()`. `client.register_service(name)` returns a guard; the client holds one guard per name and refuses a second. The client keeps the names it serves, and every registration carries them, so after any registration (fresh, re-registered, or on a hub that restarted) the hub's set is the client's, with no request per name. Between registrations, guards change only the client's set, and one writer, `sync_services`, sends the changes one request at a time while no registration runs. So two requests from one client never race. A request the hub refused is answered; one with no answer from the hub (a dropped future, a timeout, a proxy's 504) leaves its name unsettled, and the next pass sends it again as the client's set says. So a guard never removes another guard's entry, and the hub does not keep an entry nobody serves. `register` answers `Ok` once the registration is held. A failure to send a change made during the call is left for `sync_services`, which the caller can also run to retry. Dropping a guard stops serving the name, in the background.

Services are kept in the hub's memory, like extension state. A hub that restarts with a persistent store restores peer discovery only; the client's next registration carries its services back.

## Startup and shutdown

`HubBuilder::serve` does these steps in this order:

1. Check the bundle and extension graph and the config. This step does no I/O.
2. Bind the two listeners.
3. Build the hub's velo instance, with the store as its discovery.
4. Write the hub's own pinned entry.
5. Attach each extension, in dependency order.
6. Start each extension, in dependency order. Then build both routers, which runs each extension's route code.
7. Install the store's removal hook, and reserve each entry that the store already holds.
8. Start the reaper, the heartbeat, the lifecycle task, and the HTTP servers, then accept registrations.

If a step fails or panics, the hub undoes each earlier step in reverse order. Step 1 also refuses a config with a zero interval or timeout. The removal hook cannot be removed, so the hub installs it last. A store given to a hub that failed to start can go to another hub.

`Hub::shutdown` stops new registrations, waits for the registration that holds the lock, stops extension background work, delivers the queued removals, shuts each extension down in reverse order, and stops the heartbeat and the reaper. Then it releases the lock, so a request that waits for it answers 503 at once. It closes both listeners and waits up to `shutdown_timeout_ms` for the requests in flight. Then each request still in flight answers 503 and its handler is dropped, and the hub waits up to `shutdown_timeout_ms` again for the connections to close. So the listener drain can take two times `shutdown_timeout_ms`. The wait for the lifecycle task, each extension's `shutdown`, each hub task, and the velo drain also get `shutdown_timeout_ms` each. The wait for the lock gets at least as long as a registration can hold it: a `prepare` and an `on_registered` for each extension, and a write, a read-back, and a remove, each `step_timeout_ms`. So only a sync hook that blocks its thread, against the extension rules, can make the stop go on without the lock. Then it delivers no queued removal, because without the lock `on_removed` could run while that hook still runs. Last, it removes the pinned entry, closes the store (an etcd store frees its prefix, so the next hub can take it over), and shuts the hub's velo instance down. When the drain finishes within its budgets, the listener ports are free when it returns. If a connection outlives both budgets, the hub aborts its server task, and the port is freed when that abort takes effect.

The stop runs as its own task. A caller that stops waiting does not stop it, and a second call waits for the same stop. Dropping the last `Hub` clone runs the same stop in the background. `serve` also runs as its own task: if its caller stops waiting, startup finishes and the new hub stops in order.

## Cost of the request paths

Two reads are on the request path: `Authority::authorize`, for each owner-scoped mutation, and the peer lookup. Both read a sharded copy of the state, and the writers update that copy while they hold the one lock that orders all writes. A design with the readers on the writers' `RwLock` was measured first and rejected: every read writes the lock's cache line, so more threads gave fewer calls in total.

Setup: release build, 10,000 owners or peers, 2,000,000 calls spread over the owners, a 20-core host. The tests are `authorize_cost` and `lookup_cost`, run with `--ignored --release --test-threads=1`. The "one `RwLock`" column is the same two tests run on the code before the sharded copy existed.

| Read | 1 thread | 8 threads | 8 threads, one `RwLock` |
|---|---|---|---|
| `authorize` | 37 ns per call | 153 ns per call, 52 M calls/s in total | 847 ns per call, 9.4 M calls/s in total |
| `discover_by_instance_id` | 58 ns per call | 207 ns per call, 39 M calls/s in total | 995 ns per call, 8.0 M calls/s in total |

`get` and `list` copy each record with its payloads. With a 2 KiB payload, `get` took 248 ns, and `list` took 14 to 19 ms for 10,000 entries. The heartbeat uses `peers()`, which does not copy payloads: 0.3 ms for 10,000 entries.

A write holds the store's write lock and a shard of the copy, so its cost must not grow with the number of entries. With 10,000 entries (`write_cost`), a put takes 1.0 µs and a remove 0.6 µs, and a reaper pass that expires all 10,000 takes 7.2 ms. An index update that scanned every entry was measured first and rejected: 21 µs for each put and each remove, and 109 ms for that reaper pass, all of it with the write lock held.

## Versioning

`velo-hub` and `velo-hub-ext` take the workspace version and depend on each other and on `velo` with a caret on that version. See [Versioning](../development/versioning.md#velo-hub).
