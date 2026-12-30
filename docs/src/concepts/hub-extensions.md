# Write a hub extension

This chapter builds a hub extension and its client. The extension holds a config string that an operator sets. A worker that opts in gets the config in its register answer, then each change as a push. Read [The hub](hub.md) first.

The code is `lib/velo-hub/tests/hub_guide/live_config.rs`, and the excerpts compile as printed. Run its tests:

```bash
cargo test -p velo-hub --all-features --test hub_guide
```

## 1. Define the protocol

The protocol type is the wire contract that the extension and its clients share. It is in `velo-hub-ext` (`velo_hub::protocol`), so a client needs no velo runtime.

```rust,ignore
{{#include ../../../lib/velo-hub/tests/hub_guide/live_config.rs:protocol}}
```

`NAME` is the URL segment and the key of the payload and the reply, and matches `[a-z0-9_-]{1,64}`. A registrant opts in with `Registration`, and the register answer carries `Reply`. The reply and each push carry a version, and each push carries its registration's epoch (step 5).

## 2. Write a `MemberExtension`

`MemberExtension` is the short form of `Extension` for an extension that keeps members and pushes state to them. A `Members<T>` holds the members and the state `T` under one lock:

```rust,ignore
{{#include ../../../lib/velo-hub/tests/hub_guide/live_config.rs:extension}}
```

A blanket impl makes it an `Extension`, so `HubBuilder::extension` takes it by value or in an `Arc`. The impl:

- Joins a registrant that opts in, with the reply from `joined`. A registrant that does not opt in gets no reply, and leaves if it was a member.
- Makes a member that registers again leave and join in one critical section.
- Runs `left` once per removal, and ignores a removal of an older incarnation than the one that joined.
- Starts and ends each hub with no members. `shutdown` retires every member in one critical section. Then `update_global` still applies but pushes to no one (`a_stopped_hub_pushes_to_no_one`), and `update` with a saved lease answers 409. `left` runs for each member next. A panic in one `left` does not stop the others, and the next hub's `attach` runs that `left` once more (`a_panic_in_the_first_left_retires_every_owner`). A second panic drops it with an error log. If the hub stops waiting at `shutdown_timeout_ms`, that `attach` also runs the `left` calls that did not run.

`joined` and `left` run under the `Members` lock, so they must not block or call into the same `Members`. `admit` and `check` can refuse a registrant. `joined` cannot.

The extension pushes over the hub's velo. Without `.velo(...)`, `attach` fails and the hub does not start, so an operator's write cannot succeed and reach no one (`a_hub_without_velo_does_not_start_the_live_config`). The extension holds a `WeakVelo` and upgrades it per push: a strong `Velo` in the hub's own extension would keep that velo alive forever.

## 3. Change the state and push

Two calls change the state, and each returns the members to push to from the same critical section:

- `Members::update_global(|state| ..)` is for a writer that is not a member, such as an operator. No lease fences it.
- `Members::update(&auth, |state| ..)` is for a member's write to state it owns. It applies only if the lease's epoch is the one the member joined with, and otherwise answers 409 `conflict`. So a request that authorized before the member registered again cannot write. The `MemberExtension` doc comment has an example.

The live config's only writer is the operator, so it uses `update_global`:

```rust,ignore
{{#include ../../../lib/velo-hub/tests/hub_guide/live_config.rs:update}}
```

Bump the version in the closure, so versions follow the order of the changes. Push after the update returns, because the closure runs under the lock. Push from a spawned task: hyper drops a handler's future when its caller closes the socket, and by then the state has changed. Later members would keep the old config until the next update (`a_write_whose_request_is_dropped_still_pushes_to_every_member`). Send the pushes together, because a send can wait out a handshake, and a member that went away would hold back the rest. Each push carries the epoch of its `Member`.

The hub fails a registration whose reply is over 64 KiB serialized. The config is every later member's reply, so a large config would succeed, then fail every later registration with 409 `register_again` (or `recovered`, see [Replies](hub.md#replies)). So `set_config` measures the reply at the largest version and refuses one over the limit with `Refusal` (`a_config_too_large_for_the_reply_is_refused_and_members_still_join`).

## 4. Make the reply at commit

`joined` runs in `commit`, under the `Members` lock that adds the member, and `update` and `update_global` pick their push set under the same lock. So an update before the commit is in the reply, and an update after it has the new member in its push set. A push that velo fails to deliver is lost, and the member keeps the old config until the next push. The hub's registration lock cannot give this guarantee, because an update route does not take it.

Every other place for the reply fails:

- Read the state over HTTP, then register: a change between the two is lost.
- Make the reply in `prepare`: an update before the commit pushes to every member but this one, so the reply is stale.
- Make it in `on_registered`: it can be dropped at that hook's deadline, `step_timeout_ms`.
- Push it from `commit`: the push reaches the worker before its answer and its credential.

[Replies](hub.md#replies) has the full rules.

## 5. Keep the highest version within a registration

A push after the commit can reach the worker before its register answer, and applying the reply then would restore the older config.

So the copy tracks its client's registration by the epoch in the register answer and in each push. The copy belongs to one `HubClient`, which holds one registration at a time. After a hub restart, `join` on the same client gives a new epoch and a new reply. The rule:

- A new registration's reply replaces the copy, even at an equal or lower version. A restarted hub has its own state and its own versions.
- Within a registration, the copy keeps the highest version it has seen, from the reply or a push.
- A reply or a push for any other registration changes nothing, such as the older answer of two joins that finish out of order, or a push after the client unregistered.

`apply_reply` takes the epoch and the reply from one register answer. It applies the reply only while the client holds that registration, checked under the copy's lock, whatever order the joins started in. The copy reads the held epoch with `TypedExtClient::epoch`, which does not hold the registration. A copy that held a `HubClient` would sit in the push handler, and velo would keep the registration alive.

A push applies while the client holds the registration whose reply applied. A push that comes before its reply waits in `early`, and the higher version wins. While a join runs, `early` also keeps pushes for a registration the client does not hold yet, because the client stores a registration only when its answer arrives. When the last join ends, `early` keeps only the held registration's push. So a join cancelled after its answer keeps its push, and pushes for registrations that are gone do not pile up.

One copy per `HubClient` is this example's choice, not a velo rule. A worker that replaces its client makes a new copy, and a late reply on the old client changes only the old copy.

```rust,ignore
{{#include ../../../lib/velo-hub/tests/hub_guide/live_config.rs:client}}
```

Install the push handler before `register`, because the hub can push as soon as it commits.

`a_late_reply_does_not_undo_a_newer_push` holds the answer (version 1), lets an update push version 2, and then applies the late reply. `joining` is the guard from `latest.begin_join()`, `operator_sets` posts a config, and `pushed` waits for a count of pushes:

```rust,ignore
{{#include ../../../lib/velo-hub/tests/hub_guide.rs:version_rule}}
```

A copy that takes the last value fails this test. `a_restarted_hubs_resynced_config_wins_at_an_equal_version` restarts the hub under one client and resyncs it to version 1, and fails a copy that keeps the highest version across registrations. Each of these tests fails when its part of the rule is removed:

- `the_same_registrations_reply_again_keeps_the_newer_push`
- `rereading_an_unchanged_reply_reports_that_the_copy_holds_it`
- `overlapping_joins_keep_the_current_registrations_config`
- `the_last_registration_can_apply_when_its_join_started_first`
- `a_failed_second_join_preserves_the_first_joins_reply`
- `an_unregistered_workers_last_epoch_cannot_apply_a_push`
- `reading_a_held_reply_after_join_cancellation_keeps_an_earlier_push`
- `a_push_after_join_cancellation_is_kept_for_the_held_registration`
- `a_failed_join_keeps_a_cancelled_joins_delivered_push`
- `a_replaced_clients_late_reply_does_not_touch_the_new_copy`
- `pushes_for_registrations_that_are_gone_are_not_kept`

The reply does not close these cases:

- **A push before the answer.** The version rule closes it.
- **A lost answer.** The client has no reply and no credential. The hub removes the entry after `heartbeat_max_failures` failed probes, or at the store's TTL without velo. The next registration gets a new reply.
- **A hub restart.** The client does not register by itself, so the worker calls `join` again:
  - If the new hub's store kept the registrations, `HubClient::recovered()` signals it. `join` presents the credential, and the hub takes it back.
  - If the store is empty, as in these tests, there is no signal. A call with the credential gets 401, the client drops its registration, and `watch_reply()` gives `NotRegistered`. The next `join` registers without a credential.

  Both paths keep the client and the copy, and the new reply replaces the copy. Extension state is not replayed, so that reply can be the default until the operator sets the config again. In gdl the instance ends instead: it never registers twice.
- **A value too large for the reply.** It fails the registration (step 3). For a larger value, reply with a version and a key, and serve the value from a route.

## 6. Refuse with `Refusal`

A route that says "no" returns `Refusal`. The hub answers 409 `conflict` with the reason, and the client keeps its registration (`an_empty_config_is_refused_with_409_and_the_member_stays`). Do not refuse with 401, which makes the client drop its registration, or 404, which it reads as "no such item". `Members::update` answers a stale lease with 409 for the same reason. See [Refusals](hub.md#refusals).

## 7. Use the typed client

A client uses the protocol type to opt in, read the reply, and call the routes. The protocol does not give a route's response type, so the caller names it (`now: Versioned` below). `join` opts in with `Extensions::new().with::<LiveConfigProtocol>(())` and reads `response.reply::<LiveConfigProtocol>()`. Later calls use `ext_typed`:

```rust,ignore
{{#include ../../../lib/velo-hub/tests/hub_guide.rs:typed_client}}
```

`reply()` is the held registration's reply, or `NotRegistered`. `watch_reply()` follows it across registrations. A missing reply and one that does not decode are separate errors, and both name the extension. See [Typed client](hub.md#typed-client).

## When to use the full `Extension`

Use `Extension` to hide or revoke something in `prepare`, owned by its `Staged` value and undone when that value drops. Use it also for a rule on the state that must hold at the commit: `check` sees one point in time, and an update can run before the commit. The `Staged` value must hold the checked state from `prepare` to `commit`. A `Staged` of `()` or of a copy leaves a route free to change it. velo-hub can have only one blanket impl of `Extension`, so there is no third form. See [Extensions](hub.md#extensions).
