# RouseCore TLA+ spec

`RouseCore.tla` models one subject and multiple targets: the transition engine with its substantive-reset noisy-wake budget and completion, the lease-free transactional outbox with concurrent per-target workers, and webhook dedupe. Polls read the live state. Webhook deliveries carry the state at send time and may arrive any number of times. A delivery has an ID or none. A remembered ID is evaluated once, and IDs expire after the dedupe TTL. A delivery without an ID is evaluated every time, against the stored snapshot. Each evaluation commits snapshot, seen delivery ID, audit event and per-target outbox rows in one step, the way `store.Apply` does in one SQLite transaction. An emit gate (`emit_when`, `suppress_when`) may close on any evaluation. A substantive change resets the noisy budget even when the gate keeps it silent. Each target runs its own concurrent worker: coalescing targets claim every pending row at once, while non-coalescing targets claim only the oldest pending row (FIFO). Single-process ownership (`flock`) eliminates leases: a delivery can fail and retry or go dead, and a daemon crash/restart resets all `delivering` rows across all targets back to `pending` before workers resume.

Quiet fields are outside the model. They never wake and never touch the budget, like a noisy change past the budget. The subject completes when its substantive part is in `Terminal` or its noisy part is in `TerminalNoisy`. The second stands in for an `auto_complete` that reads a quiet or noisy field, so a change that would not wake on its own can complete the subject, and must still wake.

Checked properties:

| Property | Kind | Meaning |
|---|---|---|
| `NoWakeOnUnchangedState` | invariant | every wake after the baseline is a real change, of the kind it claims; a change that completes is substantive |
| `NoisyWakesBounded` | invariant | noisy wakes since the last substantive change, woken or silent, never exceed `MaxNoisy` |
| `NoLostTransition` | invariant | every audit event has an outbox row for every target |
| `FIFOPerTarget` | invariant | delivery preserves FIFO per `(stream, target)` and at most one row is in flight for non-coalescing targets |
| `DedupWithinTTL` | invariant | a delivery ID is evaluated at most once per TTL window |
| `CompletionWakes` | invariant | a subject that completes with the gate open wakes, even on its first observation or on a noisy change past the budget |
| `CompletedIsFinal` | action property | nothing is evaluated after completion |
| `SettledIsFinal` | action property | a delivered or dead row is never handed out again |
| `EventuallySettled` | liveness | once the world goes quiet, every wake is delivered or dead |

## Run TLC

```sh
curl -sSLo tla2tools.jar https://github.com/tlaplus/tlaplus/releases/download/v1.8.0/tla2tools.jar
java -XX:+UseParallelGC -cp tla2tools.jar tlc2.TLC -workers auto -cleanup -config RouseCore.cfg RouseCore.tla
```

Last run (TLC 2026.12.16, OpenJDK 21, 16 workers, `RouseCore.cfg` as committed):

```
Model checking completed. No error has been found.
11175842 states generated, 1386514 distinct states found, 0 states left on queue.
The depth of the complete state graph search is 22.
Finished in 14min 29s
```

Each property was also checked against a mutant that breaks it, and TLC reported the violation:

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

Raising `MaxChanges`, `MaxFaults`, `MaxExpiries` or `MaxReplays` grows the state space fast.

## Run Spock

```sh
./spec/check-spock.sh
```
