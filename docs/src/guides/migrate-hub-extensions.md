<!--
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0
-->

# Move a hub extension to 0.23.0

velo-hub 0.23.0 makes seven breaking changes to extensions and their clients, one per section below. The wire format stays compatible. A client from before 0.23.0 ignores the replies in a register answer, and a 0.23.0 client reads an answer without them as empty.

## Move the name and the payload to a protocol type

`NAME` and `Registration` move to a type that implements `ExtensionProtocol`, in `velo-hub-ext` (`velo_hub::protocol`). The extension and its clients name that type, so a client needs no velo runtime.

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

`admit` and `prepare` take the payload as `<Self::Protocol as ExtensionProtocol>::Registration`. `Counter::NAME` becomes `CounterProtocol::NAME`. The built-in service directory's protocol is `ServicesProtocol`, and `SERVICES_EXTENSION` stays.

## Return the reply from `commit`

`commit` returns `Option<<Self::Protocol as ExtensionProtocol>::Reply>`. The hub puts it in the register answer of a registrant that opted in. With nothing to reply, set `type Reply = ();` and return `None`:

```rust,ignore
fn commit(&self, staged: Self::Staged, registration: &Committed<'_>) -> Option<()> {
    // what commit did before
    None
}
```

An extension that pushed its state right after registration can reply with that state instead. A reply over 64 KiB serialized, or one that does not decode back to `Reply`, fails the registration. See [Replies](../concepts/hub.md#replies).

## Take the hub id in `on_removed`

`on_removed` takes a second argument, `hub_id`, the hub that delivers the removal:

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

`on_removed` reports that the owner's membership ended, not that the row is gone. When a re-registration's write and the hub's check of that write both fail, the hub answers `recovered` and runs `on_removed`. The row stays reserved for the credential that can recover it.

An extension that serves a new hub can still get a removal from the previous hub, whose store can issue the same incarnation. Drop per-hub state only when `hub_id` owns it. Under a single hub, ignore the argument as `_hub_id: HubId`. `HubId` is in `velo_hub::protocol`.

## Build `Extensions` with the protocol type

`Extensions` was `BTreeMap<String, serde_json::Value>`, and is now a struct:

```rust,ignore
// Before
let mut extensions = Extensions::new();
extensions.insert("counter".to_string(), serde_json::to_value(CounterRegistration { start: 7 })?);

// After
let extensions = Extensions::new().with::<CounterProtocol>(CounterRegistration { start: 7 })?;
```

Without the protocol type, use `extensions.insert("counter", value)`. Convert a `BTreeMap` with `Extensions::from(map)`, and get it back with `into_inner()`.

## Add `extensions` to a `RegisterResponse` literal

`RegisterResponse` has a new public field, `extensions`, which holds the replies by extension name. A struct literal, such as a test double, adds `extensions: Default::default()`. Read a reply with `response.reply::<CounterProtocol>()`.

## Add a `ClientError::Reply` arm

`ClientError` has a new variant, `Reply(ReplyError)`. Reading a reply returns it when the reply is missing or does not decode. `ClientError` is not `#[non_exhaustive]`, so a `match` that lists every variant fails with E0004 until it adds the arm:

```rust,ignore
match error {
    // the arms you had
    ClientError::Reply(reply) => { /* `ReplyError::Missing` or `ReplyError::Decode` */ }
}
```

`ReplyError` is in `velo_hub::protocol`. A `match` with a `_` arm needs no change.

## Add `hub_id` to a `Committed` literal

`Committed` has a new public field, `hub_id`, the hub that holds the registration. It tells a late commit from the previous hub apart from a commit of the running hub. A struct literal, such as a test that calls `commit` directly, fails with E0063 until it sets the field:

```rust,ignore
let committed = Committed {
    // the fields you had
    hub_id: HubId::new(),
};
```

Use the id of the hub the test stands for: `Hub::hub_id()`, or `AttachContext::hub_id()` in `attach`.

## New in 0.23.0, not required

- `MemberExtension` and `Members<T>`: the short form of `Extension` for members that get pushed state.
- `Refusal`: a route's "no", answered as 409 `conflict`. Do not refuse with 401, which makes a client drop its registration, or 404, which a client reads as "no such item".
- `HubClient::ext_typed::<P>()`: extension calls and the reply, typed by the protocol.

[Write a hub extension](../concepts/hub-extensions.md) shows all three in one example.
