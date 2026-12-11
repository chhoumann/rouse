----------------------------- MODULE RouseCore -----------------------------
(***************************************************************************)
(* rouse's core: the transition engine with its substantive-reset noisy    *)
(* wake budget, the transactional outbox, and webhook delivery dedupe.     *)
(*                                                                         *)
(* One subject, one target. A state has a substantive part s and a noisy  *)
(* part n. The subject is observed two ways: polls read the live state,    *)
(* and webhook deliveries carry the state at send time and may arrive any  *)
(* number of times. Every evaluation commits snapshot, seen delivery id,   *)
(* audit event and outbox row in one step, as store.Apply does in one      *)
(* SQLite transaction. The worker claims every pending row at once         *)
(* (coalescing), and a delivery can fail or its lease can lapse (a crash). *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    SubVals,     \* values of the substantive part
    NoisyVals,   \* values of the noisy part
    MaxNoisy,    \* max_noisy_wakes
    Deliveries,  \* webhook delivery ids
    MaxChanges,  \* bound on changes to the live state
    MaxFaults    \* bound on failed deliveries and lapsed leases

VARIABLES
    world,    \* the subject's live state
    snap,     \* stored snapshot: whether a baseline exists, last state, noisy wakes used
    log,      \* audit events: [kind, prev, next]
    outbox,   \* outbox[i] is the status of the row for log[i]
    inbox,    \* webhook deliveries sent so far, each [id, st]
    seen,     \* delivery ids in seen_deliveries
    applied,  \* delivery ids evaluated, in order (history variable)
    changes,
    faults

vars == <<world, snap, log, outbox, inbox, seen, applied, changes, faults>>

States == [s : SubVals, n : NoisyVals]

Init ==
    /\ world \in States
    /\ snap = [has |-> FALSE, st |-> CHOOSE st \in States : TRUE, wakes |-> 0]
    /\ log = <<>>
    /\ outbox = <<>>
    /\ inbox = {}
    /\ seen = {}
    /\ applied = <<>>
    /\ changes = 0
    /\ faults = 0

(* transition.Evaluate plus the outbox insert, as one atomic step. *)
Emit(kind, prev, obs, wakes) ==
    /\ snap' = [has |-> TRUE, st |-> obs, wakes |-> wakes]
    /\ log' = Append(log, [kind |-> kind, prev |-> prev, next |-> obs])
    /\ outbox' = Append(outbox, "pending")

Silent(obs, wakes) ==
    /\ snap' = [has |-> TRUE, st |-> obs, wakes |-> wakes]
    /\ UNCHANGED <<log, outbox>>

Evaluate(obs) ==
    LET prev == snap.st IN
    CASE ~snap.has                  -> Silent(obs, 0)                       \* baseline
      [] obs = prev                 -> UNCHANGED <<snap, log, outbox>>      \* no change
      [] obs.s # prev.s             -> Emit("substantive", prev, obs, 0)    \* resets the budget
      [] snap.wakes < MaxNoisy      -> Emit("noisy", prev, obs, snap.wakes + 1)
      [] OTHER                      -> Silent(obs, snap.wakes)              \* capped

Change ==
    /\ changes < MaxChanges
    /\ \E st \in States : st # world /\ world' = st
    /\ changes' = changes + 1
    /\ UNCHANGED <<snap, log, outbox, inbox, seen, applied, faults>>

Poll ==
    /\ Evaluate(world)
    /\ UNCHANGED <<world, inbox, seen, applied, changes, faults>>

Send ==
    /\ \E d \in Deliveries \ {m.id : m \in inbox} :
        inbox' = inbox \cup {[id |-> d, st |-> world]}
    /\ UNCHANGED <<world, snap, log, outbox, seen, applied, changes, faults>>

(* A delivery may arrive any number of times, in any order. A seen id      *)
(* changes nothing; a new one is recorded and evaluated in one step.       *)
Receive ==
    \E m \in inbox :
        /\ m.id \notin seen
        /\ seen' = seen \cup {m.id}
        /\ applied' = Append(applied, m.id)
        /\ Evaluate(m.st)
        /\ UNCHANGED <<world, inbox, changes, faults>>

Redeliver ==
    /\ \E m \in inbox : m.id \in seen
    /\ UNCHANGED vars

Mark(from, to) == [i \in DOMAIN outbox |-> IF outbox[i] = from THEN to ELSE outbox[i]]

(* Claim every pending row of the stream: one coalesced delivery. *)
Claim ==
    /\ \E i \in DOMAIN outbox : outbox[i] = "pending"
    /\ ~\E i \in DOMAIN outbox : outbox[i] = "delivering"
    /\ outbox' = Mark("pending", "delivering")
    /\ UNCHANGED <<world, snap, log, inbox, seen, applied, changes, faults>>

Deliver ==
    /\ \E i \in DOMAIN outbox : outbox[i] = "delivering"
    /\ outbox' = Mark("delivering", "delivered")
    /\ UNCHANGED <<world, snap, log, inbox, seen, applied, changes, faults>>

(* The target refused, or the daemon died and the lease lapsed. *)
Fault ==
    /\ faults < MaxFaults
    /\ \E i \in DOMAIN outbox : outbox[i] = "delivering"
    /\ outbox' = Mark("delivering", "pending")
    /\ faults' = faults + 1
    /\ UNCHANGED <<world, snap, log, inbox, seen, applied, changes>>

Next == Change \/ Poll \/ Send \/ Receive \/ Redeliver \/ Claim \/ Deliver \/ Fault

Spec == Init /\ [][Next]_vars /\ WF_vars(Claim) /\ WF_vars(Deliver)

-----------------------------------------------------------------------------

TypeOK ==
    /\ world \in States
    /\ snap.wakes \in 0..MaxNoisy
    /\ \A i \in DOMAIN outbox : outbox[i] \in {"pending", "delivering", "delivered"}

(* Every wake is a real change, of the kind it claims to be. *)
NoWakeOnUnchangedState ==
    \A i \in DOMAIN log :
        /\ log[i].prev # log[i].next
        /\ log[i].kind = "noisy" <=> log[i].prev.s = log[i].next.s

(* Noisy wakes after the last substantive wake never exceed the cap. *)
LastSubstantive ==
    LET subs == {i \in DOMAIN log : log[i].kind = "substantive"} IN
    IF subs = {} THEN 0 ELSE CHOOSE i \in subs : \A j \in subs : j <= i

NoisyWakesBounded ==
    Cardinality({i \in DOMAIN log : i > LastSubstantive /\ log[i].kind = "noisy"}) <= MaxNoisy

(* Every audit event has its outbox row. *)
NoLostTransition == Len(outbox) = Len(log)

(* Each delivery id is evaluated at most once however often it arrives. *)
IdempotentDedup ==
    \A i, j \in DOMAIN applied : i # j => applied[i] # applied[j]

(* A delivered row is never handed out again. *)
DeliveredIsFinal ==
    [][\A i \in DOMAIN outbox : outbox[i] = "delivered" => outbox'[i] = "delivered"]_vars

(* Once the world goes quiet, every wake is delivered. *)
EventuallyDelivered ==
    <>[](\A i \in DOMAIN outbox : outbox[i] = "delivered")

=============================================================================
