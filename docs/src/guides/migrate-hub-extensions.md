<!--
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0
-->

# Move a hub extension to 0.23.0

velo-hub 0.23.0 changes how an extension and its client are written. It makes seven breaking changes:

- `Extension::NAME` and `Extension::Registration` move to a protocol type, `Extension::Protocol`.
- `Extension::commit` returns the extension's reply.
- `Extension::on_removed` takes the id of the hub that delivers the removal.
- `velo_hub::client::Extensions` is a struct, not a `BTreeMap`.
- `RegisterResponse` has a new public field, `extensions`.
- `ClientError` has a new variant, `Reply`.
- `Committed` has a new public field, `hub_id`.

The wire format stays compatible. A client from before 0.23.0 ignores the replies in a register answer, and a client from 0.23.0 reads an answer without them as empty. So old and new clients and hubs still work together.

## Move the name and the payload to a protocol type

The name and the payload type now live on a type that implements `ExtensionProtocol`, from `velo-hub-ext` (`velo_hub::protocol`). The hub-side extension and every client name the same type. A client crate needs `velo-hub-ext`, not the velo runtime.

Before:

```rust,ignore
impl Extension for Counter {
    const NAME: &'static str = "counter";
    type Registration = CounterRegistration;
    type Staged = ();
    // hooks take `Option<Self::Registration>`
}
```

After:

```rust,ignore
pub struct CounterProtocol;

impl ExtensionProtocol for CounterProtocol {
    const NAME: &'static str = "counter";
    type Registration = CounterRegistration;
    type Reply = (); // see the next section
}

impl Extension for Counter {
    type Protocol = CounterProtocol;
    type Staged = ();
    // hooks take `Option<<Self::Protocol as ExtensionProtocol>::Registration>`
}
```

`admit` and `prepare` take the payload as `<Self::Protocol as ExtensionProtocol>::Registration`. Code that named `Counter::NAME` names `CounterProtocol::NAME`. The built-in service directory's contract is `ServicesProtocol`. `SERVICES_EXTENSION` stays.

## Return the reply from `commit`

`commit` returns `Option<<Self::Protocol as ExtensionProtocol>::Reply>`. The hub puts the reply in the register answer, under the extension's name, for a registrant that opted in. An extension with nothing to reply sets `type Reply = ();` and returns `None`:

```rust,ignore
fn commit(&self, staged: Self::Staged, registration: &Committed<'_>) -> Option<()> {
    // what commit did before
    None
}
```

An extension that pushed its state to a worker right after registration can reply with that state instead. A reply that is over 64 KiB serialized, or that does not decode back to `Reply`, fails the registration. See [Replies](../concepts/hub.md#replies) for the rules.

## Take the hub id in `on_removed`

`on_removed` takes a second argument, `hub_id`: the hub that delivers the removal. Add it to each implementation:

```rust,ignore
// Before
fn on_removed(&self, removal: Removal) {
    self.drop_state(removal.id, removal.incarnation);
}

// After
fn on_removed(&self, removal: Removal, hub_id: HubId) {
    self.drop_state(removal.id, removal.incarnation, hub_id);
}
```

`on_removed` reports that the owner's membership ended. It can run before the store deletes the row. When a re-registration's write and the hub's check of that write both fail, the hub answers `recovered` and runs `on_removed`, while the row stays reserved for the credential that can recover it. So do not read the callback as "the row is gone".

An extension instance that serves a new hub can still get a removal from the hub before it. Each hub can have its own store, and two stores can issue the same incarnation. So the incarnation alone does not say whose membership ended. An extension that keeps state per hub drops it only when `hub_id` is the hub that owns it. One that runs under a single hub can ignore the argument, as `_hub_id: HubId`. `HubId` is in `velo_hub::protocol`.

## Build `Extensions` with the protocol type

`Extensions` was `BTreeMap<String, serde_json::Value>`. It is now a struct. Build it from the protocol type:

```rust,ignore
// Before
let mut extensions = Extensions::new();
extensions.insert("counter".to_string(), serde_json::to_value(CounterRegistration { start: 7 })?);

// After
let extensions = Extensions::new().with::<CounterProtocol>(CounterRegistration { start: 7 })?;
```

A caller without the protocol type keeps a name and a JSON value: `extensions.insert("counter", value)`. A caller that holds a `BTreeMap` converts it with `Extensions::from(map)`, and `into_inner()` gives the map back.

## Add `extensions` to a `RegisterResponse` literal

`RegisterResponse` has a new public field, `extensions`: the replies, keyed by extension name. Code that builds a `RegisterResponse` with a struct literal, such as a test double, adds `extensions: Default::default()`. Read a reply with `response.reply::<CounterProtocol>()`.

## Add a `ClientError::Reply` arm

`ClientError` has a new variant, `Reply(ReplyError)`. Reading a reply returns it when the register answer has no reply from the extension, or the reply does not decode. `ClientError` is not `#[non_exhaustive]`, so a `match` that lists every variant no longer compiles (E0004). Add the arm:

```rust,ignore
match error {
    // the arms you had
    ClientError::Reply(reply) => { /* `ReplyError::Missing` or `ReplyError::Decode` */ }
}
```

`ReplyError` is in `velo_hub::protocol`. A `match` with a `_` arm needs no change.

## Add `hub_id` to a `Committed` literal

`Committed`, the registration that `commit` and `on_registered` see, has a new public field, `hub_id`: the hub that holds the registration. After a new hub attached, an extension can still get a late commit from the hub before it, and `hub_id` tells the two apart. Code that builds a `Committed` with a struct literal, such as a test that calls `commit` directly, fails with E0063 until it sets the field:

```rust,ignore
let committed = Committed {
    // the fields you had
    hub_id: HubId::new(),
};
```

`HubId` is in `velo_hub::protocol`. Use the id of the hub the test stands for: `Hub::hub_id()`, or `AttachContext::hub_id()` in `attach`.

## New in 0.23.0, not required

- `MemberExtension` and `Members<T>`: the short form of `Extension` for an extension that keeps members and pushes state to them.
- `Refusal`: an extension route's "no", which answers 409 `conflict`. An extension must not refuse with 401 or 404. A client drops its registration on a 401, and reads a 404 as "no such item".
- `HubClient::ext_typed::<P>()`: extension calls and the reply, typed by the protocol.

[Write a hub extension](../concepts/hub-extensions.md) shows all three in one example.
