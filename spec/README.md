# RouseCore TLA+ spec

`RouseCore.tla` models one subject and one target: the transition engine with its substantive-reset noisy-wake budget and completion, the transactional outbox, and webhook dedupe. Polls read the live state. Webhook deliveries carry the state at send time and may arrive any number of times. A delivery has an ID or none. A remembered ID is evaluated once, and IDs expire after the dedupe TTL. A delivery without an ID is evaluated every time, against the stored snapshot. Each evaluation commits snapshot, seen delivery ID, audit event and outbox row in one step, the way `store.Apply` does in one SQLite transaction. An emit gate (`emit_when`, `suppress_when`) may close on any evaluation. A substantive change resets the noisy budget even when the gate keeps it silent. The worker claims every pending row at once (coalescing). A delivery can fail and retry, fail for good (dead), or lose its lease to a crash.

Quiet fields are outside the model. They never wake and never touch the budget.

Checked properties:

| Property | Kind | Meaning |
|---|---|---|
| `NoWakeOnUnchangedState` | invariant | every wake after the baseline is a real change, of the kind it claims |
| `NoisyWakesBounded` | invariant | noisy wakes since the last substantive change, woken or silent, never exceed `MaxNoisy` |
| `NoLostTransition` | invariant | every audit event has its outbox row |
| `DedupWithinTTL` | invariant | a delivery ID is evaluated at most once per TTL window |
| `CompletionWakes` | invariant | a subject that completes with the gate open wakes, even on its first observation |
| `CompletedIsFinal` | action property | nothing is evaluated after completion |
| `SettledIsFinal` | action property | a delivered or dead row is never handed out again |
| `EventuallySettled` | liveness | once the world goes quiet, every wake is delivered or dead |

## Run TLC

```sh
curl -sSLo tla2tools.jar https://github.com/tlaplus/tlaplus/releases/download/v1.8.0/tla2tools.jar
java -XX:+UseParallelGC -cp tla2tools.jar tlc2.TLC -workers auto -cleanup -config RouseCore.cfg RouseCore.tla
```

Last run (TLC 2.19, OpenJDK 21, Apple M-series, `RouseCore.cfg` as committed):

```
Model checking completed. No error has been found.
70476428 states generated, 7506472 distinct states found, 0 states left on queue.
The depth of the complete state graph search is 25.
Finished in 02min 25s
```

Each property was also checked against a mutant that breaks it, with `Deliveries = {d1}` for speed, and TLC reported the violation:

| Mutant | Violation |
|---|---|
| drop the `m.id \notin seen` guard | `DedupWithinTTL` |
| remove the noisy cap (with `TypeOK` off, which catches it first) | `NoisyWakesBounded` |
| skip one outbox insert | `NoLostTransition` |
| a terminal first observation stays silent | `CompletionWakes` |
| evaluate after completion | `CompletedIsFinal` |
| drop fairness for `Deliver` | `EventuallySettled` |

Raising `MaxChanges`, `MaxFaults`, `MaxExpiries` or `MaxReplays` grows the state space fast.
