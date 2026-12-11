# RouseCore TLA+ spec

`RouseCore.tla` models one subject and one target: the transition engine with its substantive-reset noisy-wake budget, the transactional outbox, and webhook dedupe. Polls read the live state. Webhook deliveries carry the state at send time and may arrive any number of times. Each evaluation commits snapshot, seen delivery ID, audit event and outbox row in one step, the way `store.Apply` does in one SQLite transaction. The worker claims every pending row at once (coalescing), and a delivery can fail or lose its lease to a crash.

Checked properties:

| Property | Kind | Meaning |
|---|---|---|
| `NoWakeOnUnchangedState` | invariant | every wake is a real change, of the kind it claims |
| `NoisyWakesBounded` | invariant | noisy wakes after the last substantive wake never exceed `MaxNoisy` |
| `NoLostTransition` | invariant | every audit event has its outbox row |
| `IdempotentDedup` | invariant | each delivery ID is evaluated at most once |
| `DeliveredIsFinal` | action property | a delivered row is never handed out again |
| `EventuallyDelivered` | liveness | once the world goes quiet, every wake is delivered |

## Run TLC

```sh
curl -sSLo tla2tools.jar https://github.com/tlaplus/tlaplus/releases/download/v1.8.0/tla2tools.jar
java -XX:+UseParallelGC -cp tla2tools.jar tlc2.TLC -workers auto -cleanup -config RouseCore.cfg RouseCore.tla
```

Last run (TLC 2026.12.11, OpenJDK 21, Apple M-series, `RouseCore.cfg` as committed):

```
Model checking completed. No error has been found.
12119384 states generated, 1973900 distinct states found, 0 states left on queue.
The depth of the complete state graph search is 19.
Finished in 35s
```

Each invariant was also checked against a mutant that breaks it, and TLC reported the violation:

| Mutant | Violation |
|---|---|
| drop the `m.id \notin seen` guard | `IdempotentDedup` |
| remove the noisy cap | `NoisyWakesBounded` |
| skip one outbox insert | `NoLostTransition` |

The bounds in `RouseCore.cfg` keep the run under a minute. Raising `MaxChanges` or `MaxFaults` grows the state space fast: `MaxChanges = 4, MaxFaults = 2` did not finish in 10 minutes.
