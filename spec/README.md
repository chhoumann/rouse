# TLA+ specs

Two modules cover rouse. `RouseCore` checks what each observation does to the wake budget, the dedupe table and several targets at once, with each evaluation as one step. `RouseWatch` follows one watch and one target, and splits polling and delivery into the steps the code commits separately, so that expiry, `unwatch`, a shutdown or a crash can land between them. Each `.spock` file mirrors its `.tla` module.

## RouseCore

`RouseCore.tla` models one subject and multiple targets: the transition engine with its substantive-reset noisy-wake budget and completion, the lease-free transactional outbox with concurrent deliveries, and webhook dedupe. Polls read the live state. Webhook deliveries carry the state at send time and may arrive any number of times. A delivery has an ID or none. A remembered ID is evaluated once, and IDs expire after the dedupe TTL. A delivery without an ID is evaluated every time, against the stored snapshot. Each evaluation commits snapshot, seen delivery ID, audit event and per-target outbox rows in one step, the way `store.Apply` does in one SQLite transaction. An emit gate (`emit_when`, `suppress_when`) may close on any evaluation. A substantive change resets the noisy budget even when the gate keeps it silent. One subject to one target is one `(stream, target)` pair, the unit the store hands out claims for. Pairs deliver concurrently and share no rows, so two targets stand in for any set of pairs, and `concurrency` only delays a claim. Within a pair, coalescing targets claim every pending row at once, while non-coalescing targets claim only the oldest pending row (FIFO). Single-process ownership (`flock`) eliminates leases: a delivery can fail and retry or go dead, and a daemon crash/restart resets all `delivering` rows across all targets back to `pending` before workers resume.

A row that dies of its `retry_deadline` is a `Fail` to `dead`, and this model leaves out when a row is due. `RouseWatch` has that, and the operator's retry that can make an older row due before a later one.

The trace columns on events and folds, and the `fold_traces` table, are outside both models. No step reads them to decide anything.

`MaxNoisy` is `max_noisy_wakes`. A watch without one has no cap, which a `MaxNoisy` that a behavior cannot reach stands in for, as in `TestSpockUncappedNoisyWakes`.

Quiet fields are outside the model. They never wake and never touch the budget, like a noisy change past the budget. The subject completes when its substantive part is in `Terminal` or its noisy part is in `TerminalNoisy`. The second stands in for an `auto_complete` that reads a quiet or noisy field, so a change that would not wake on its own can complete the subject, and must still wake.

Checked properties:

| Property | Kind | Meaning |
|---|---|---|
| `NoWakeOnUnchangedState` | invariant | every wake after the baseline is a real change, of the kind it claims; a change that completes is substantive |
| `NoisyWakesBounded` | invariant | noisy wakes since the last substantive change, woken or silent, never exceed `MaxNoisy` |
| `BudgetConserved` | invariant | the stored budget counter equals the noisy wakes since the last substantive change, so silent changes never spend it and only a substantive change refunds it |
| `ChangesWake` | action property | with the gate open, a substantive change always wakes and a noisy one wakes while budget is left; nothing else does |
| `NoLostTransition` | invariant | every audit event has an outbox row for every target |
| `FIFOPerTarget` | invariant | delivery preserves FIFO per `(stream, target)` and at most one row is in flight for non-coalescing targets |
| `DedupWithinTTL` | invariant | a delivery ID is evaluated at most once per TTL window |
| `CompletionWakes` | invariant | a subject that completes with the gate open wakes, even on its first observation or on a noisy change past the budget |
| `CompletedIsFinal` | action property | nothing is evaluated after completion |
| `SettledIsFinal` | action property | a delivered or dead row is never handed out again |
| `EventuallySettled` | liveness | once the world goes quiet, every wake is delivered or dead |

`RouseCore.cfg` completes the subject on every substantive change. `RouseBudget.cfg` never completes it, so the budget resets and is spent again within one behavior.

## RouseWatch

A poll is claimed and answered in one step and committed in a later one. A delivery is claimed, answered by the target, and recorded in three. An answer may be lost: the target took the wake, but the worker saw an error. A target may also reject a wake for good, or say that its recipient is gone. The second drops the wake and ends an active watch in one step, as the modeled watch was added through the API and has no other target. Any other watch gets a plain rejection. A graceful shutdown refunds the attempt it cut short, and a crash does not. A refused row waits, for its backoff or a `Retry-After`. The model has no clock, so `Elapse` lets any of the waiting rows come due. A coalescing claim takes the pending rows up to the first that waits. An operator may retry a dead, dropped or pending row, which ends its wait. `MaxAttempts` stands in for `retry_deadline` too: both end a refused row by itself, the oldest of a claim first. `Threshold` is an `outage_after` that counts failures. One that is a duration needs a clock, so the model leaves it out. `RouseWatch.cfg` checks a coalescing target and `RouseWatchFifo.cfg` one that is not.

| Property | Kind | Meaning |
|---|---|---|
| `RowPerEvent` | invariant | every wake has its outbox row |
| `FinalWakeIsLast` | invariant | a watch completes or expires, never both, and no wake follows |
| `StatusMatchesFinalWake` | invariant | the stored status and the final wake agree |
| `InFlightIsOwned` | invariant | a row is `delivering` only while a worker holds it |
| `DeliveredWasAccepted` | invariant | a delivered row was taken by the target |
| `DuplicatesHaveACause` | invariant | each extra copy of a wake costs a lost answer, a stop or an operator's retry |
| `OneErrorWakePerOutage` | invariant | an outage wakes once, at the threshold or on a permanent error |
| `RetiredIsSilent` | action property | a completed, expired or unwatched watch enqueues nothing more, and `unwatch --ref` leaves retired watches alone |
| `DeadlineOnlyExpires` | action property | past `expires_at` the only new wake is the expiry, with the last stored state |
| `ChangesWake` | action property | every change of the snapshot wakes |
| `WakesAreKept` | action property | the event log only grows, one wake at a time |
| `ClaimsInOrder` | action property | a claim takes the oldest pending row, or also those behind it without a gap |
| `WaitsAreKept` | action property | no claim takes a row that still waits, not even one that a retry of an older row starts |
| `DeadHasACause` | action property | a row dies exactly when its delivery ends in a rejection for good or in a refusal that uses up `max_attempts`, so never while pending |
| `DropEndsTheWatch` | action property | a row is dropped exactly when its delivery finds the recipient gone, and that step ends an active watch but leaves a retired one |
| `SettledIsFinal` | action property | only an operator's retry reopens a dead or dropped row, and nothing reopens a delivered one |
| `EventuallySettled` | liveness | every wake is delivered, dead or dropped in the end |
| `DeadlineRetires` | liveness | a watch past its deadline retires |

## Run TLC

```sh
curl -sSLo tla2tools.jar https://github.com/tlaplus/tlaplus/releases/download/v1.8.0/tla2tools.jar
for run in RouseCore:RouseCore RouseCore:RouseBudget RouseWatch:RouseWatch RouseWatch:RouseWatchFifo; do
    java -XX:+UseParallelGC -cp tla2tools.jar tlc2.TLC -workers auto -cleanup -config "${run#*:}.cfg" "${run%:*}.tla"
done
```

Upstream replaces the jar of this release with every commit, so its checksum does not stay the same. Any TLC 1.8.0 jar you already have will do.

Last run of each module on 1 January 2027 (TLC 1.8.0 of commit `52a6ba2`, 4 workers), with no error found and 0 states left on the queue in each. TLC 1.7.4 found the same states on the same machine, and so did the jar of commit `7695719`. `TestSpockModel` in [rouse_core_test.go](rouse_core_test.go) holds the distinct state counts and depths, which TLC and Spock agree on.

| Config | Spock model | Time |
|---|---|---|
| `RouseCore.cfg` | `rouse_core` | 38s |
| `RouseBudget.cfg` | `budget` | 14s |
| `RouseWatch.cfg` | `coalesce` | 30s |
| `RouseWatchFifo.cfg` | `fifo` | 25s |

Each `RouseCore` property was also checked against a mutant that breaks it. TLC reported the violation, or Spock where marked. Those for `DedupWithinTTL`, `FIFOPerTarget`, `CompletedIsFinal` and `EventuallySettled` ran again on TLC 1.8.0, the others only on older versions:

| Mutant | Violation |
|---|---|
| drop the `m.id \notin seen` guard | `DedupWithinTTL` |
| remove the noisy cap (with `TypeOK` off, which catches it first) | `NoisyWakesBounded` |
| skip one outbox insert | `NoLostTransition` |
| drop the `~\E i \in DOMAIN seq : seq[i] = "delivering"` guard in `Claim` | `FIFOPerTarget` (after 167,788 states) |
| a terminal first observation stays silent | `CompletionWakes` |
| a noisy change past the budget completes silently (with `NoWakeOnUnchangedState` off, which catches it first) | `CompletionWakes` |
| evaluate after completion | `CompletedIsFinal` |
| drop fairness for `Deliver` | `EventuallySettled` |
| a substantive change does not reset the budget (Spock, `budget`) | `BudgetConserved` |
| a silent noisy change spends the budget (Spock, `budget`) | `BudgetConserved` |
| a substantive change that does not complete stays silent (Spock, `budget`) | `ChangesWake` |
| a noisy change within the budget stays silent (Spock, `budget`) | `ChangesWake` |

The `RouseWatch` mutants ran on Spock 0.18.0 or older, except `law_waits_are_kept`, which runs with every check. The two that drop fairness also ran on TLC 1.8.0:

| Mutant | Violation |
|---|---|
| the worker drops a claim whose outcome the database refused | `InFlightIsOwned`, and `EventuallySettled` without it |
| a poll commits past the deadline | `DeadlineOnlyExpires` |
| a poll commits on a retired watch | `StatusMatchesFinalWake` |
| the expiry enqueues no wake | `StatusMatchesFinalWake` |
| an error wake gets no outbox row | `RowPerEvent` |
| every failure past the threshold wakes | `OneErrorWakePerOutage` |
| only a permanent error wakes | `OneErrorWakePerOutage` |
| a change that does not complete stays silent | `ChangesWake` |
| a claim takes the newest row | `ClaimsInOrder` |
| a coalescing claim takes every pending row behind a due one (kept as `law_waits_are_kept`) | `WaitsAreKept` |
| drop fairness for `Elapse` | `EventuallySettled` |
| a retry reopens a delivered row | `SettledIsFinal` |
| a refusal counts as a delivery | `DeliveredWasAccepted` |
| a row dies on its first refusal | `DeadHasACause` |
| a rejected row is retried | `DeadHasACause` |
| `unwatch` marks a pending row dead | `DeadHasACause` |
| a wake is queued as dead | `DeadHasACause` |
| a recipient that is gone leaves its wake dead | `DeadHasACause` |
| a rejection drops the wake | `DeadHasACause` |
| a recipient that is gone leaves the watch active | `DropEndsTheWatch` |
| a recipient that is gone deletes a retired watch | `DropEndsTheWatch` |
| a recipient that is gone returns its wake to pending | `DropEndsTheWatch` |
| `unwatch` drops a pending row | `DropEndsTheWatch` |
| a wake is queued as dropped | `DropEndsTheWatch` |
| drop fairness for `Expire` | `DeadlineRetires` |

Raising any `Max` bound grows the state space fast.

## Run Spock

```sh
./spec/check-spock.sh
```

The script checks every model. The state counts and depths of the four above must equal TLC's. Every other model is a law, named `law_*`: it switches the fix of an old bug off and must still break the property. A law fails when the property no longer notices the bug, or when the fix no longer matters.

The script then drives the real store and outbox worker, logs what SQLite holds after each step, and checks that the specs allow every step. These traces also run under `go test -race ./...` wherever `spock` is on `PATH`, and are skipped elsewhere.
