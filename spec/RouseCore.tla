----------------------------- MODULE RouseCore -----------------------------
(***************************************************************************)
(* rouse's core: the transition engine with its substantive-reset noisy    *)
(* wake budget and completion, the transactional outbox, and webhook       *)
(* delivery dedupe.                                                        *)
(*                                                                         *)
(* One subject, multiple targets. A state has a substantive part s and a   *)
(* noisy part n. The subject completes when s is in Terminal or n is in    *)
(* TerminalNoisy, so completion can come from a change that would not wake *)
(* on its own, as when auto_complete reads a quiet field. The subject is   *)
(* observed two ways: polls read the live state, and webhook deliveries    *)
(* carry the state at send time and may arrive any number of times. A      *)
(* delivery has an ID, or NoID. A remembered ID is evaluated once; IDs     *)
(* expire after the dedupe TTL. Every evaluation commits snapshot, seen    *)
(* delivery ID, audit event and per-target outbox rows in one step, as     *)
(* store.Apply does in one SQLite transaction. An emit gate (emit_when,    *)
(* suppress_when) may close for any evaluation. Each target has its own    *)
(* concurrent worker: coalescing targets claim all pending rows at once,   *)
(* and non-coalescing targets claim only the oldest pending row (FIFO).    *)
(* Single-process ownership (flock) removes leases: a delivery can fail    *)
(* and retry or go dead, and a daemon crash/restart resets every           *)
(* delivering row across all targets back to pending before workers run.   *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    SubVals,        \* values of the substantive part
    NoisyVals,      \* values of the noisy part
    Terminal,       \* substantive values that complete the subject (auto_complete)
    TerminalNoisy,  \* noisy values that complete the subject (auto_complete)
    EmitInitial,    \* emit_initial
    MaxNoisy,       \* max_noisy_wakes; one out of reach stands for none
    Deliveries,     \* webhook delivery IDs
    NoID,           \* a delivery without an ID
    Targets,        \* configured delivery targets
    CoalesceTargets,\* targets that coalesce pending rows into one delivery
    MaxChanges,     \* bound on changes to the live state
    MaxFaults,      \* bound on failed deliveries and daemon crash/restarts
    MaxExpiries,    \* bound on dedupe TTL expiries per ID
    MaxReplays      \* bound on evaluations of ID-less deliveries

ASSUME Terminal \subseteq SubVals
    /\ TerminalNoisy \subseteq NoisyVals
    /\ EmitInitial \in BOOLEAN
    /\ NoID \notin Deliveries
    /\ Targets # {}
    /\ CoalesceTargets \subseteq Targets

VARIABLES
    world,     \* the subject's live state
    snap,      \* stored snapshot: baseline taken, last state, noisy wakes used, completed
    log,       \* audit events: [kind, prev, next, done]
    outbox,    \* outbox[t][i] is the status of the row for log[i] on target t
    inbox,     \* webhook deliveries sent so far, each [id, st]
    seen,      \* delivery IDs in seen_deliveries
    evals,     \* evaluations per delivery ID (history)
    expiries,  \* TTL expiries per delivery ID (history)
    lastSub,   \* Len(log) at the last substantive change, woken or silent (history)
    lastOpen,  \* whether the gate was open when the snapshot last changed (history)
    changes,
    faults,
    replays

vars == <<world, snap, log, outbox, inbox, seen, evals, expiries, lastSub, lastOpen, changes, faults, replays>>

States == [s : SubVals, n : NoisyVals]

Init ==
    /\ world \in States
    /\ snap = [has |-> FALSE, st |-> CHOOSE st \in States : TRUE, wakes |-> 0, done |-> FALSE]
    /\ log = <<>>
    /\ outbox = [t \in Targets |-> <<>>]
    /\ inbox = {}
    /\ seen = {}
    /\ evals = [d \in Deliveries |-> 0]
    /\ expiries = [d \in Deliveries |-> 0]
    /\ lastSub = 0
    /\ lastOpen = FALSE
    /\ changes = 0
    /\ faults = 0
    /\ replays = 0

(* transition.Evaluate with the store's event and outbox inserts, as one   *)
(* atomic step. open is the emit gate. A substantive change resets the     *)
(* budget even when the gate keeps it silent. A change that completes the  *)
(* subject is substantive, whatever part of the state it touched.          *)
Store(obs, wakes, done, open) ==
    /\ snap' = [has |-> TRUE, st |-> obs, wakes |-> wakes, done |-> done]
    /\ lastOpen' = open

Emit(kind, obs, wakes, done, open) ==
    /\ Store(obs, wakes, done, open)
    /\ log' = Append(log, [kind |-> kind, prev |-> snap.st, next |-> obs, done |-> done])
    /\ outbox' = [t \in Targets |-> Append(outbox[t], "pending")]

Silent(obs, wakes, done, open) ==
    /\ Store(obs, wakes, done, open)
    /\ UNCHANGED <<log, outbox>>

Evaluate(obs) ==
    \E open \in BOOLEAN :
    LET prev == snap.st
        done == obs.s \in Terminal \/ obs.n \in TerminalNoisy
    IN
    CASE snap.done ->
            UNCHANGED <<snap, log, outbox, lastSub, lastOpen>>
      [] ~snap.has ->
            /\ IF (EmitInitial \/ done) /\ open
               THEN Emit("initial", obs, 0, done, open)
               ELSE Silent(obs, 0, done, open)
            /\ lastSub' = Len(log')
      [] obs = prev ->
            UNCHANGED <<snap, log, outbox, lastSub, lastOpen>>
      [] obs.s # prev.s \/ done ->
            /\ IF open THEN Emit("substantive", obs, 0, done, open) ELSE Silent(obs, 0, done, open)
            /\ lastSub' = Len(log')
      [] OTHER ->
            /\ IF snap.wakes < MaxNoisy /\ open
               THEN Emit("noisy", obs, snap.wakes + 1, done, open)
               ELSE Silent(obs, snap.wakes, done, open)
            /\ UNCHANGED lastSub

Change ==
    /\ changes < MaxChanges
    /\ \E st \in States : st # world /\ world' = st
    /\ changes' = changes + 1
    /\ UNCHANGED <<snap, log, outbox, inbox, seen, evals, expiries, lastSub, lastOpen, faults, replays>>

Poll ==
    /\ Evaluate(world)
    /\ UNCHANGED <<world, inbox, seen, evals, expiries, changes, faults, replays>>

Send ==
    /\ \E d \in (Deliveries \ {m.id : m \in inbox}) \cup {NoID} :
        inbox' = inbox \cup {[id |-> d, st |-> world]}
    /\ inbox' # inbox
    /\ UNCHANGED <<world, snap, log, outbox, seen, evals, expiries, lastSub, lastOpen, changes, faults, replays>>

(* A delivery may arrive any number of times, in any order. A remembered   *)
(* ID changes nothing (Redeliver). A new one is recorded and evaluated in  *)
(* one step. One without an ID is evaluated every time.                    *)
Receive ==
    \E m \in inbox :
        /\ IF m.id = NoID
           THEN /\ replays < MaxReplays
                /\ replays' = replays + 1
                /\ UNCHANGED <<seen, evals>>
           ELSE /\ m.id \notin seen
                /\ seen' = seen \cup {m.id}
                /\ evals' = [evals EXCEPT ![m.id] = @ + 1]
                /\ UNCHANGED replays
        /\ Evaluate(m.st)
        /\ UNCHANGED <<world, inbox, expiries, changes, faults>>

Redeliver ==
    /\ \E m \in inbox : m.id \in seen
    /\ UNCHANGED vars

(* The pruner forgets an ID once the dedupe TTL passes. *)
Expire ==
    \E d \in seen :
        /\ expiries[d] < MaxExpiries
        /\ seen' = seen \ {d}
        /\ expiries' = [expiries EXCEPT ![d] = @ + 1]
        /\ UNCHANGED <<world, snap, log, outbox, inbox, evals, lastSub, lastOpen, changes, faults, replays>>

Mark(seq, from, to) == [i \in DOMAIN seq |-> IF seq[i] = from THEN to ELSE seq[i]]

PendingHead(seq) ==
    CHOOSE i \in DOMAIN seq :
        seq[i] = "pending" /\ \A j \in 1..(i - 1) : seq[j] # "pending"

(* Each target has its own worker. It claims only when no delivery is in   *)
(* flight for (stream, t). Coalescing targets claim every pending row at   *)
(* once; non-coalescing targets claim only the oldest pending row (FIFO).  *)
Claim(t) ==
    LET seq == outbox[t]
    IN
    /\ \E i \in DOMAIN seq : seq[i] = "pending"
    /\ ~\E i \in DOMAIN seq : seq[i] = "delivering"
    /\ outbox' = [outbox EXCEPT ![t] =
           IF t \in CoalesceTargets
           THEN Mark(seq, "pending", "delivering")
           ELSE [seq EXCEPT ![PendingHead(seq)] = "delivering"]]
    /\ UNCHANGED <<world, snap, log, inbox, seen, evals, expiries, lastSub, lastOpen, changes, faults, replays>>

Deliver(t) ==
    /\ \E i \in DOMAIN outbox[t] : outbox[t][i] = "delivering"
    /\ outbox' = [outbox EXCEPT ![t] = Mark(outbox[t], "delivering", "delivered")]
    /\ UNCHANGED <<world, snap, log, inbox, seen, evals, expiries, lastSub, lastOpen, changes, faults, replays>>

(* The target refused: retry later (pending) or give up (dead). *)
Fail(t) ==
    /\ faults < MaxFaults
    /\ \E i \in DOMAIN outbox[t] : outbox[t][i] = "delivering"
    /\ \E to \in {"pending", "dead"} :
           outbox' = [outbox EXCEPT ![t] = Mark(outbox[t], "delivering", to)]
    /\ faults' = faults + 1
    /\ UNCHANGED <<world, snap, log, inbox, seen, evals, expiries, lastSub, lastOpen, changes, replays>>

(* Single-process ownership (flock) means a crash stops every worker at    *)
(* once, and startup ResetOrphanedDeliveries returns all delivering rows   *)
(* across all targets to pending before any worker resumes.                *)
Restart ==
    /\ faults < MaxFaults
    /\ \E t \in Targets : \E i \in DOMAIN outbox[t] : outbox[t][i] = "delivering"
    /\ outbox' = [t \in Targets |-> Mark(outbox[t], "delivering", "pending")]
    /\ faults' = faults + 1
    /\ UNCHANGED <<world, snap, log, inbox, seen, evals, expiries, lastSub, lastOpen, changes, replays>>

Next ==
    \/ Change \/ Poll \/ Send \/ Receive \/ Redeliver \/ Expire
    \/ \E t \in Targets : Claim(t) \/ Deliver(t) \/ Fail(t)
    \/ Restart

Spec ==
    /\ Init
    /\ [][Next]_vars
    /\ \A t \in Targets : WF_vars(Claim(t)) /\ WF_vars(Deliver(t))

-----------------------------------------------------------------------------

TypeOK ==
    /\ world \in States
    /\ snap.wakes \in 0..MaxNoisy
    /\ DOMAIN outbox = Targets
    /\ \A t \in Targets : \A i \in DOMAIN outbox[t] :
           outbox[t][i] \in {"pending", "delivering", "delivered", "dead"}

(* Every wake after the baseline is a real change, of the kind it claims:  *)
(* noisy when only the noisy part changed and the subject did not          *)
(* complete.                                                               *)
NoWakeOnUnchangedState ==
    \A i \in DOMAIN log :
        log[i].kind # "initial" =>
            /\ log[i].prev # log[i].next
            /\ (log[i].kind = "noisy" <=> log[i].prev.s = log[i].next.s /\ ~log[i].done)

(* Noisy wakes since the last substantive change, woken or silent, never   *)
(* exceed the cap.                                                         *)
NoisyWakesBounded ==
    Cardinality({i \in DOMAIN log : i > lastSub /\ log[i].kind = "noisy"}) <= MaxNoisy

(* The budget counter is exact: only a noisy wake spends it, and only a    *)
(* substantive change refunds it.                                          *)
BudgetConserved ==
    snap.wakes = Cardinality({i \in DOMAIN log : i > lastSub /\ log[i].kind = "noisy"})

(* Every audit event has an outbox row for every target. *)
NoLostTransition == \A t \in Targets : Len(outbox[t]) = Len(log)

(* Delivery preserves FIFO per (stream, target): no row is delivering or   *)
(* delivered while an older row for the same target is still pending, and  *)
(* non-coalescing targets have at most one row delivering at a time.       *)
FIFOPerTarget ==
    \A t \in Targets :
        /\ \A i, j \in DOMAIN outbox[t] :
               (i < j /\ outbox[t][j] \in {"delivering", "delivered"}) => outbox[t][i] # "pending"
        /\ t \notin CoalesceTargets =>
               Cardinality({i \in DOMAIN outbox[t] : outbox[t][i] = "delivering"}) <= 1

(* A delivery ID is evaluated at most once per dedupe TTL window. *)
DedupWithinTTL ==
    \A d \in Deliveries : evals[d] <= expiries[d] + 1

(* A subject that completes with the gate open wakes, even when it is      *)
(* already terminal on its first observation, or completes on a noisy      *)
(* change past the budget.                                                 *)
CompletionWakes ==
    snap.done /\ lastOpen => \E i \in DOMAIN log : log[i].done

(* A change after the baseline wakes exactly when it should: with the gate *)
(* open, always if substantive, and within the budget if noisy.            *)
ChangesWake ==
    [][snap.has /\ snap' # snap =>
        LET sub == snap'.st.s # snap.st.s \/ snap'.done
        IN  log' = IF lastOpen' /\ (sub \/ snap.wakes < MaxNoisy)
                   THEN Append(log, [kind |-> IF sub THEN "substantive" ELSE "noisy",
                                     prev |-> snap.st, next |-> snap'.st, done |-> snap'.done])
                   ELSE log]_vars

(* Nothing is evaluated after completion. *)
CompletedIsFinal ==
    [][snap.done => snap' = snap]_vars

(* A delivered or dead row is never handed out again. *)
SettledIsFinal ==
    [][\A t \in Targets : \A i \in DOMAIN outbox[t] :
        outbox[t][i] \in {"delivered", "dead"} => outbox'[t][i] = outbox[t][i]]_vars

(* Once the world goes quiet, every wake is delivered or dead for every    *)
(* target (at-least-once delivery under per-target fairness).              *)
EventuallySettled ==
    <>[](\A t \in Targets : \A i \in DOMAIN outbox[t] : outbox[t][i] \in {"delivered", "dead"})

=============================================================================
