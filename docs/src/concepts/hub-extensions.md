# Write a hub extension

This chapter builds a small hub extension and its client, step by step. The extension holds one config string. An operator sets the config. Each worker that opts in gets the config when it registers, and each later change as a push. Read [The hub](hub.md) first for registration, credentials, and the hook order.

The extension and its client are in `lib/velo-hub/tests/hub_guide/live_config.rs`. That file imports everything it uses, so the four excerpts from it below compile together as printed. The tests in `lib/velo-hub/tests/hub_guide.rs` run it:

```bash
cargo test -p velo-hub --all-features --test hub_guide
```

## 1. Define the protocol

The protocol type is the wire contract. The hub-side extension and every client name the same type, so they cannot disagree on the name, the payload, or the reply. It lives in `velo-hub-ext` (`velo_hub::protocol`), so a client does not need the velo runtime.

```rust,ignore
{{#include ../../../lib/velo-hub/tests/hub_guide/live_config.rs:protocol}}
```

`NAME` is the extension's URL segment and the key of its payload and reply. It must be `[a-z0-9_-]{1,64}`. `Registration` is what a registrant sends when it opts in. `Reply` is what the hub sends back in the register answer.

The reply and each push carry a version, and each push carries the epoch of the registration it goes to. Step 5 shows why.

## 2. Write a `MemberExtension`

Most extensions keep a set of members and push state to them. `MemberExtension` is the short form of `Extension` for them. You give it a `Members<T>`, which holds the members and the state `T` under one lock, and write the hooks you need:

```rust,ignore
{{#include ../../../lib/velo-hub/tests/hub_guide/live_config.rs:extension}}
```

A blanket impl makes each `MemberExtension` an `Extension`, so `HubBuilder::extension` takes it, by value or in an `Arc`. The blanket impl does the work that each extension must otherwise get right by hand:

- A registrant that opts in joins, and `joined` returns its reply. A registrant that does not opt in gets no reply, and leaves if it was a member.
- A member that registers again leaves and joins again in one critical section.
- A removal runs `left` once. It ignores a removal of an older incarnation than the one that joined.
- A hub starts and ends with no members. The hub's `shutdown` first retires every member in one critical section. From then on no push set includes it, and no lease of it writes. Then `left` runs for each retired member. If a `left` panics, or the hub stops waiting at `shutdown_timeout_ms`, the rest stay pending, and the next hub's `attach` runs their `left`. The test `a_stopped_hub_pushes_to_no_one` checks the retirement.

`joined` and `left` run under the `Members` lock. They must not block or call back into the same `Members`, or they deadlock. `check` and `admit` can refuse a registrant. `joined` cannot: the registrant is a member whatever `joined` returns.

The extension pushes over the hub's velo. `attach` fails on a hub built without `.velo(...)`, so the hub does not start. Without velo, an operator's write would succeed and reach no member. The test `a_hub_without_velo_does_not_start_the_live_config` checks this. The extension holds the hub's velo as a `WeakVelo` and upgrades it for each push. A strong `Velo` held by the hub's own extension keeps that velo alive forever.

## 3. Change the state and push

There are two ways to change the state. Each one changes it and returns the members to push to, in one critical section.

- `Members::update_global(|state| ..)` is for a writer that is not a member, such as an operator's route. No lease fences it.
- `Members::update(&auth, |state| ..)` is for a member that changes state it owns. It applies only if the lease's epoch is the epoch the member joined with, checked under the lock of the write. Otherwise it answers 409 `conflict` and changes nothing, so a request that authorized before the member registered again cannot write. The `MemberExtension` doc comment has an example. Do not use `update_global` for an owner's write: a stale lease would pass.

The live config has one writer, the operator, so it uses `update_global`:

```rust,ignore
{{#include ../../../lib/velo-hub/tests/hub_guide/live_config.rs:update}}
```

Push after the update returns, not inside its closure. The closure runs under the `Members` lock, so it must not block or wait for a send. Send the pushes from a spawned task, not from the handler. hyper drops a handler's future when its caller closes the socket, for example an operator's client that times out. The state has changed by then, so later registrants get the new config in their reply. A handler that awaited its pushes would stop at the member whose send was in flight, and the members after it would keep the old config until the next update. The hub runs its own registration as a task for the same reason. The test `a_write_whose_request_is_dropped_still_pushes_to_every_member` drops the handler after one poll and checks that all three members get the push. Bump the version inside the closure, so the versions follow the order of the changes. Each push carries the epoch from the `Member` that `update_global` returned.

The hub fails a registration whose reply is over 64 KiB, serialized. The config is every later member's reply, so the extension must enforce that limit at the write. Otherwise one large config makes every later registration fail with 409 `register_again`, while the write that set it succeeded. `set_config` measures the reply with the largest version and refuses one over the limit with `Refusal`. The test `a_config_too_large_for_the_reply_is_refused_and_members_still_join` checks both sides of the limit.

## 4. Make the reply at commit

`joined` runs in `commit`, under the `Members` lock, in the critical section that adds the member. `update` and `update_global` take the push set under the same lock. So an update that runs before the commit is in the reply, and an update that runs after it pushes to the new member. While the hub has its velo transport and each push arrives, a member cannot miss an update. A push that velo fails to deliver is lost, and the member keeps the old config until the next push. The hub's registration lock does not give this guarantee, because an update route does not take it.

Each other place for the reply fails:

- A client that reads the state over HTTP and then registers loses a change made between the two.
- A reply made in `prepare` is stale: the member is not visible yet, so an update before the commit pushes to everyone but this member.
- A reply made in `on_registered` can be dropped at that hook's deadline (`step_timeout_ms`).
- A push from `commit` reaches the worker before the worker has its answer and its credential.

[Replies](hub.md#replies) has the full rules, including the size limit.

## 5. Keep the highest version within a registration

An update after the commit pushes to the new member at once. That push can reach the worker before the worker reads its register answer. If the worker then applies the reply, it goes back to the older config, and nothing tells it so until the next update.

So the reply and every push carry a version, and the copy tracks the registration its client holds, by its epoch. Each push carries the epoch of the registration it goes to, and the register answer carries the same epoch.

The copy belongs to one `HubClient`, and a client holds one registration at a time. After a hub restart the worker calls `join` again on the same client, with the same copy. The client does not register by itself. The new registration has a new epoch and a new reply. On that one client the rule has three parts:

- A new registration's reply replaces what the copy held, even at an equal or lower version. A restarted hub starts with its own state and its own versions.
- Within one registration, the copy keeps the highest version it has seen, from the reply or from a push. Reading the same registration's reply again does not lower it.
- A reply or a push for any other registration changes nothing. Two joins on the client can finish in the reverse order of their registrations, and the older answer is for a registration the client no longer holds. A push that arrives after the client unregistered changes nothing either.

So the check is the registration the client holds now: `apply_reply` applies a reply only while the client holds the reply's registration, and checks it under the copy's lock. The order in which joins started does not matter. The copy reads the registration with `TypedExtClient::epoch`, which does not hold the registration. A copy that held a `HubClient` would sit in the push handler, and velo would then keep the registration alive for as long as it lives.

A push applies to the copy for the registration whose reply was applied, while the client holds it. A push that comes before its reply waits in `early`, and the higher of the two wins when the reply is applied. `early` keeps a push for a registration the client does not hold only while a join runs, because the client stores a new registration only when its answer arrives. When the last join ends, `early` keeps only the push for the registration the client holds. So a join cancelled after the answer does not lose its push, and pushes for registrations that are gone do not pile up.

This example keeps one copy per `HubClient`. A worker that replaces its client makes a new copy with it, and a late reply on the old client changes only the old copy. That is the example's choice, not a velo rule.

```rust,ignore
{{#include ../../../lib/velo-hub/tests/hub_guide/live_config.rs:client}}
```

Install the push handler before `register`. The hub can push as soon as it commits, before its answer arrives.

The test `a_late_reply_does_not_undo_a_newer_push` forces that order. It starts a join, holds the register answer (version 1), lets an update push version 2, and then applies the late reply. `joining` is the guard from `latest.begin_join()`, taken before `register`. `operator_sets` posts a config to the operator route, and `pushed` waits until the copy has taken the given number of pushes:

```rust,ignore
{{#include ../../../lib/velo-hub/tests/hub_guide.rs:version_rule}}
```

With a copy that takes the last value it gets, this test fails. The test `a_restarted_hubs_resynced_config_wins_at_an_equal_version` checks the registration boundary on one client: the hub restarts, the client registers again, the operator resyncs the new hub to version 1, and the copy takes the new config although it already held version 1. With a copy that keeps the highest version across registrations, that test fails. These tests check the other parts, and each fails when its part of the rule is removed:

- `the_same_registrations_reply_again_keeps_the_newer_push`: a reply read again after a newer push for the same registration.
- `rereading_an_unchanged_reply_reports_that_the_copy_holds_it`: the same reply read again, with no newer push, reports that the copy holds it.
- `overlapping_joins_keep_the_current_registrations_config`: two joins on one client that finish in the reverse order.
- `the_last_registration_can_apply_when_its_join_started_first`: on one client, the join that started first registers last.
- `a_failed_second_join_preserves_the_first_joins_reply`: a second join on the client fails with `AlreadyRegistered`, and the first join's reply still applies.
- `an_unregistered_workers_last_epoch_cannot_apply_a_push`: a push that arrives after the unregister.
- `reading_a_held_reply_after_join_cancellation_keeps_an_earlier_push`: a join cancelled after the answer, with a push already taken.
- `a_push_after_join_cancellation_is_kept_for_the_held_registration`: a push that comes after the cancel.
- `a_failed_join_keeps_a_cancelled_joins_delivered_push`: a failed join after the cancel, before the held reply is read.
- `a_replaced_clients_late_reply_does_not_touch_the_new_copy`: a worker that replaces its client; the old client's late reply changes only the old copy.
- `pushes_for_registrations_that_are_gone_are_not_kept`: late pushes with no join running.

The reply does not close these cases:

- **A push before the answer is read.** The version rule closes it.
- **A lost answer.** The client has no reply and no credential. The hub removes the entry after `heartbeat_max_failures` failed probes, or at the store's TTL when the hub runs no velo, and the next registration gets a new reply.
- **A hub restart.** The worker calls `join` again. The client does not register by itself. What tells the worker to do so depends on the new hub's store:
  - On a hub whose store kept the registrations, `HubClient::recovered()` is the signal. `join` presents the credential, and the hub takes it back.
  - On a hub whose store is empty, like the hub in this chapter's tests, there is no such signal. A call with the credential gets 401, the client drops its registration, and `watch_reply()` gives `NotRegistered`. The next `join` registers without a credential.

  Both paths use the same client and the same copy. The new registration has a new epoch and a new reply. Extension state is not replayed, so the reply is the new hub's state. That state can be the default until the operator sets the config again. The new reply replaces what the copy held, so the copy follows the new hub. In gdl, the instance ends instead: it never registers twice.
- **A value too large for the reply.** A reply over 64 KiB fails the registration with 409 `register_again`, or `recovered` when the hub could not remove the entry of a re-registration. The extension refuses such a value at the write. For a larger value, reply with a version and a key, and serve the value from a route.

## 6. Refuse with `Refusal`

A route that says "no" returns `Refusal`. The hub answers 409 with code `conflict` and the reason as the message, and the client keeps its registration.

Do not refuse with 401 or 404. A client that gets 401 on a call with its credential drops its registration, because it cannot tell the extension's 401 from the hub's. A client reads 404 as "no such item", so keep it for a real miss. `HubError` can answer any code. `Refusal` answers only 409. `Members::update` answers a stale lease with 409 `conflict` for the same reason. The test `an_empty_config_is_refused_with_409_and_the_member_stays` checks that the registration stays. See [Refusals](hub.md#refusals).

## 7. Use the typed client

A client uses the protocol type to opt in, to read the reply, and to call the routes. The protocol gives the extension's name, the payload type, and the reply type. It does not give a route's response type: the caller names that type, as `now: Versioned` does below. `join` in step 5 opts in with `Extensions::new().with::<LiveConfigProtocol>(())` and reads the reply with `response.reply::<LiveConfigProtocol>()`. Later calls go through `ext_typed`:

```rust,ignore
{{#include ../../../lib/velo-hub/tests/hub_guide.rs:typed_client}}
```

`reply()` is the reply of the registration that the client holds now. It answers `NotRegistered` while the client holds none. `watch_reply()` follows the reply across registrations, for example after a hub restart. A reply that is missing and a reply that does not decode are two errors, and both name the extension. See [Typed client](hub.md#typed-client).

## When to use the full `Extension`

Use `Extension` instead of `MemberExtension` when the extension must hide or revoke something in `prepare`, owned by its `Staged` value and undone when that value drops. Use it also for a rule on the state that must still hold at the commit. `check` sees the state at one point in time, and an update can run between `check` and the commit. A `Staged` value can hold that state still from `prepare` to `commit`. velo-hub can have only one blanket impl of `Extension`, so there is no third form. See [Extensions](hub.md#extensions) for the hooks and their rules.
