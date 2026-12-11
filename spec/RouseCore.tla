----------------------------- MODULE RouseCore -----------------------------
(***************************************************************************)
(* rouse's core: the transition engine with its substantive-reset noisy    *)
(* wake budget and completion, the transactional outbox, and webhook       *)
(* delivery dedupe.                                                        *)
(*                                                                         *)
(* One subject, one target. A state has a substantive part s and a noisy   *)
(* part n. The subject completes when s is in Terminal or n is in          *)
(* TerminalNoisy, so completion can come from a change that would not wake *)
(* on its own, as when auto_complete reads a quiet field. The subject is   *)
(* observed two ways: polls read the live state, and webhook deliveries    *)
(* carry the state at send time and may arrive any number of times. A      *)
(* delivery has an ID, or NoID. A remembered ID is evaluated once; IDs     *)
(* expire after the dedupe TTL. Every evaluation commits snapshot, seen    *)
(* delivery ID, audit event and outbox row in one step, as store.Apply     *)
(* does in one SQLite transaction. An emit gate (emit_when, suppress_when) *)
(* may close for any evaluation. The worker claims every pending row at    *)
(* once (coalescing). A delivery can fail and retry, fail for good (dead), *)
(* or lose its lease to a crash.                                           *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    SubVals,        \* values of the substantive part
    NoisyVals,      \* values of the noisy part
    Terminal,       \* substantive values that complete the subject (auto_complete)
    TerminalNoisy,  \* noisy values that complete the subject (auto_complete)
    EmitInitial,    \* emit_initial
    MaxNoisy,       \* max_noisy_wakes
    Deliveries,     \* webhook delivery IDs
    NoID,           \* a delivery without an ID
    MaxChanges,     \* bound on changes to the live state
    MaxFaults,      \* bound on failed deliveries and lapsed leases
    MaxExpiries,    \* bound on dedupe TTL expiries per ID
    MaxReplays      \* bound on evaluations of ID-less deliveries

ASSUME Terminal \subseteq SubVals /\ TerminalNoisy \subseteq NoisyVals /\ EmitInitial \in BOOLEAN /\ NoID \notin Deliveries

VARIABLES
    world,     \* the subject's live state
    snap,      \* stored snapshot: baseline taken, last state, noisy wakes used, completed
    log,       \* audit events: [kind, prev, next, done]
    outbox,    \* outbox[i] is the status of the row for log[i]
    inbox,     \* webhook deliveries sent so far, each [id, st]
    seen,      \* delivery IDs in seen_deliveries
    evals,     \* evaluations per delivery ID (history)
    expiries,  \* TTL expiries per delivery ID (history)
    lastSub,   \* Len(log) at the last substantive change, woken or silent (history)
    doneOpen,  \* whether the gate was open when the subject completed (history)
    changes,
    faults,
    replays

vars == <<world, snap, log, outbox, inbox, seen, evals, expiries, lastSub, doneOpen, changes, faults, replays>>

States == [s : SubVals, n : NoisyVals]

Init ==
    /\ world \in States
    /\ snap = [has |-> FALSE, st |-> CHOOSE st \in States : TRUE, wakes |-> 0, done |-> FALSE]
    /\ log = <<>>
    /\ outbox = <<>>
    /\ inbox = {}
    /\ seen = {}
    /\ evals = [d \in Deliveries |-> 0]
    /\ expiries = [d \in Deliveries |-> 0]
    /\ lastSub = 0
    /\ doneOpen = FALSE
    /\ changes = 0
    /\ faults = 0
    /\ replays = 0

(* transition.Evaluate with the store's event and outbox inserts, as one   *)
(* atomic step. open is the emit gate. A substantive change resets the     *)
(* budget even when the gate keeps it silent. A change that completes the  *)
(* subject is substantive, whatever part of the state it touched.          *)
Store(obs, wakes, done, open) ==
    /\ snap' = [has |-> TRUE, st |-> obs, wakes |-> wakes, done |-> done]
    /\ doneOpen' = IF done /\ ~snap.done THEN open ELSE doneOpen

Emit(kind, obs, wakes, done, open) ==
    /\ Store(obs, wakes, done, open)
    /\ log' = Append(log, [kind |-> kind, prev |-> snap.st, next |-> obs, done |-> done])
    /\ outbox' = Append(outbox, "pending")

Silent(obs, wakes, done, open) ==
    /\ Store(obs, wakes, done, open)
    /\ UNCHANGED <<log, outbox>>

Evaluate(obs) ==
    \E open \in BOOLEAN :
    LET prev == snap.st
        done == obs.s \in Terminal \/ obs.n \in TerminalNoisy
    IN
    CASE snap.done ->
            UNCHANGED <<snap, log, outbox, lastSub, doneOpen>>
      [] ~snap.has ->
            /\ IF (EmitInitial \/ done) /\ open
               THEN Emit("initial", obs, 0, done, open)
               ELSE Silent(obs, 0, done, open)
            /\ lastSub' = Len(log')
      [] obs = prev ->
            UNCHANGED <<snap, log, outbox, lastSub, doneOpen>>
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
    /\ UNCHANGED <<snap, log, outbox, inbox, seen, evals, expiries, lastSub, doneOpen, faults, replays>>

Poll ==
    /\ Evaluate(world)
    /\ UNCHANGED <<world, inbox, seen, evals, expiries, changes, faults, replays>>

Send ==
    /\ \E d \in (Deliveries \ {m.id : m \in inbox}) \cup {NoID} :
        inbox' = inbox \cup {[id |-> d, st |-> world]}
    /\ inbox' # inbox
    /\ UNCHANGED <<world, snap, log, outbox, seen, evals, expiries, lastSub, doneOpen, changes, faults, replays>>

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
        /\ UNCHANGED <<world, snap, log, outbox, inbox, evals, lastSub, doneOpen, changes, faults, replays>>

Mark(from, to) == [i \in DOMAIN outbox |-> IF outbox[i] = from THEN to ELSE outbox[i]]

(* Claim every pending row of the stream: one coalesced delivery. *)
Claim ==
    /\ \E i \in DOMAIN outbox : outbox[i] = "pending"
    /\ ~\E i \in DOMAIN outbox : outbox[i] = "delivering"
    /\ outbox' = Mark("pending", "delivering")
    /\ UNCHANGED <<world, snap, log, inbox, seen, evals, expiries, lastSub, doneOpen, changes, faults, replays>>

Deliver ==
    /\ \E i \in DOMAIN outbox : outbox[i] = "delivering"
    /\ outbox' = Mark("delivering", "delivered")
    /\ UNCHANGED <<world, snap, log, inbox, seen, evals, expiries, lastSub, doneOpen, changes, faults, replays>>

(* The target refused (retry later, or dead once out of attempts), or the  *)
(* daemon died and the lease lapsed.                                       *)
Fault ==
    /\ faults < MaxFaults
    /\ \E i \in DOMAIN outbox : outbox[i] = "delivering"
    /\ \E to \in {"pending", "dead"} : outbox' = Mark("delivering", to)
    /\ faults' = faults + 1
    /\ UNCHANGED <<world, snap, log, inbox, seen, evals, expiries, lastSub, doneOpen, changes, replays>>

Next == Change \/ Poll \/ Send \/ Receive \/ Redeliver \/ Expire \/ Claim \/ Deliver \/ Fault

Spec == Init /\ [][Next]_vars /\ WF_vars(Claim) /\ WF_vars(Deliver)

-----------------------------------------------------------------------------

TypeOK ==
    /\ world \in States
    /\ snap.wakes \in 0..MaxNoisy
    /\ \A i \in DOMAIN outbox : outbox[i] \in {"pending", "delivering", "delivered", "dead"}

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

(* Every audit event has its outbox row. *)
NoLostTransition == Len(outbox) = Len(log)

(* A delivery ID is evaluated at most once per dedupe TTL window. *)
DedupWithinTTL ==
    \A d \in Deliveries : evals[d] <= expiries[d] + 1

(* A subject that completes with the gate open wakes, even when it is      *)
(* already terminal on its first observation, or completes on a noisy      *)
(* change past the budget.                                                 *)
CompletionWakes ==
    snap.done /\ doneOpen => \E i \in DOMAIN log : log[i].done

(* Nothing is evaluated after completion. *)
CompletedIsFinal ==
    [][snap.done => snap' = snap]_vars

(* A delivered or dead row is never handed out again. *)
SettledIsFinal ==
    [][\A i \in DOMAIN outbox : outbox[i] \in {"delivered", "dead"} => outbox'[i] = outbox[i]]_vars

(* Once the world goes quiet, every wake is delivered or dead. *)
EventuallySettled ==
    <>[](\A i \in DOMAIN outbox : outbox[i] \in {"delivered", "dead"})

=============================================================================
