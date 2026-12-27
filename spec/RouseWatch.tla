----------------------------- MODULE RouseWatch -----------------------------
(***************************************************************************)
(* The life of one watch, from its first poll to its last delivered wake.  *)
(* RouseCore covers what an observation does to the budget and to several  *)
(* targets. This module splits the steps RouseCore takes at once, so that  *)
(* expiry, cancellation and a crash can land between them:                 *)
(*                                                                         *)
(*   poll      ClaimDuePolls and the request (Fetch), then the commit in   *)
(*             store.Apply or store.RecordPollFailure (Commit)             *)
(*   delivery  store.Claim (Claim), the target's answer (Answer), then     *)
(*             store.Delivered, store.Failed or store.Drop (Record)        *)
(*                                                                         *)
(* A poll answers a value, a transient error or a permanent one. The model *)
(* tracks one target of a watch added through the API. Coalesce picks how  *)
(* it claims. There is no clock: a refused row waits, for its backoff or a *)
(* Retry-After, until Elapse lets any of the waiting rows come due.        *)
(***************************************************************************)
EXTENDS Integers, Sequences, FiniteSets

CONSTANTS
    Vals,         \* values a poll can read
    Terminal,     \* values that complete the watch (auto_complete)
    None,         \* no baseline yet
    Coalesce,     \* whether the target coalesces
    Threshold,    \* transient failures in a row before an error wake
    MaxAttempts,  \* max_attempts
    MaxPolls,     \* bound on polls
    MaxFaults,    \* bound on lost answers, shutdowns and crashes
    MaxRetries    \* bound on operator retries

ASSUME Terminal \subseteq Vals /\ None \notin Vals /\ Coalesce \in BOOLEAN

VARIABLES
    status,      \* watches.status, or "deleted" once the row is gone
    due,         \* whether expires_at has passed
    snap,        \* the stored snapshot, or None
    failures,    \* watches.consecutive_failures
    woken,       \* watches.error_woken
    poll,        \* the answer of the poll in flight, not yet committed
    log,         \* audit events: [kind, st]
    outbox,      \* outbox[i] is the row for log[i]: [status, attempts, waiting]
    worker,      \* the target worker: idle, claimed, accepted, refused, rejected, gone
    accepted,    \* accepted[i] is how often the target took row i (history)
    outageWakes, \* error wakes since the last good poll (history)
    polls,
    faults,
    retries

vars == <<status, due, snap, failures, woken, poll, log, outbox, worker, accepted, outageWakes, polls, faults, retries>>

NoPoll == [answer |-> "none", obs |-> None]

Init ==
    /\ status = "active"
    /\ due = FALSE
    /\ snap = None
    /\ failures = 0
    /\ woken = FALSE
    /\ poll = NoPoll
    /\ log = <<>>
    /\ outbox = <<>>
    /\ worker = "idle"
    /\ accepted = <<>>
    /\ outageWakes = 0
    /\ polls = 0
    /\ faults = 0
    /\ retries = 0

InFlight == \E i \in DOMAIN outbox : outbox[i].status = "delivering"

(* insertEvent: the event and its outbox row, in the caller's transaction. *)
Emit(kind, st) ==
    /\ log' = Append(log, [kind |-> kind, st |-> st])
    /\ outbox' = Append(outbox, [status |-> "pending", attempts |-> 0, waiting |-> FALSE])
    /\ accepted' = Append(accepted, 0)

Quiet == UNCHANGED <<log, outbox, accepted>>

(* What a request reads after the deadline or a deletion never commits, so *)
(* reading the answer in the same step as the claim loses no behavior.     *)
Fetch(answer, obs) ==
    /\ status = "active" /\ ~due
    /\ poll = NoPoll
    /\ polls < MaxPolls
    /\ poll' = [answer |-> answer, obs |-> obs]
    /\ polls' = polls + 1
    /\ UNCHANGED <<status, due, snap, failures, woken, log, outbox, worker, accepted, outageWakes, faults, retries>>

Observe(obs) ==
    /\ failures' = 0
    /\ woken' = FALSE
    /\ outageWakes' = 0
    /\ snap' = obs
    /\ status' = IF obs \in Terminal THEN "completed" ELSE "active"
    /\ IF obs = snap \/ (snap = None /\ obs \notin Terminal)
       THEN Quiet
       ELSE Emit(IF snap = None THEN "initial" ELSE "substantive", obs)

PollFails(permanent) ==
    LET triggered == permanent \/ failures + 1 >= Threshold
        wake == triggered /\ ~woken
    IN
    /\ failures' = failures + 1
    /\ woken' = (woken \/ triggered)
    /\ outageWakes' = outageWakes + (IF wake THEN 1 ELSE 0)
    /\ IF wake THEN Emit("error", snap) ELSE Quiet
    /\ UNCHANGED <<status, snap>>

(* A poll that comes back to a watch that is retired, or past its deadline *)
(* and not yet swept, changes nothing.                                     *)
Commit ==
    /\ poll # NoPoll
    /\ poll' = NoPoll
    /\ IF status # "active" \/ due
       THEN Quiet /\ UNCHANGED <<status, snap, failures, woken, outageWakes>>
       ELSE IF poll.answer = "ok" THEN Observe(poll.obs) ELSE PollFails(poll.answer = "permanent")
    /\ UNCHANGED <<due, worker, polls, faults, retries>>

Deadline ==
    /\ ~due
    /\ due' = TRUE
    /\ UNCHANGED <<status, snap, failures, woken, poll, log, outbox, worker, accepted, outageWakes, polls, faults, retries>>

(* ExpireWatches: the status and the expired wake in one transaction. *)
Expire ==
    /\ status = "active" /\ due
    /\ status' = "expired"
    /\ Emit("expired", snap)
    /\ UNCHANGED <<due, snap, failures, woken, poll, worker, outageWakes, polls, faults, retries>>

Delete ==
    /\ status' = "deleted"
    /\ snap' = None
    /\ failures' = 0
    /\ woken' = FALSE
    /\ outageWakes' = 0

Others == UNCHANGED <<due, poll, log, outbox, worker, accepted, polls, faults, retries>>

(* unwatch <id> deletes a watch in any status. Queued wakes still deliver. *)
Unwatch == status # "deleted" /\ Delete /\ Others

(* unwatch --ref deletes active watches only. *)
CancelRef == IF status = "active" THEN Delete /\ Others ELSE UNCHANGED vars

(* next_attempt_at passes for some of the waiting rows. *)
Elapse ==
    /\ \E due_rows \in SUBSET {i \in DOMAIN outbox : outbox[i].waiting} :
           /\ due_rows # {}
           /\ outbox' = [i \in DOMAIN outbox |->
                  IF i \in due_rows THEN [outbox[i] EXCEPT !.waiting = FALSE] ELSE outbox[i]]
    /\ UNCHANGED <<status, due, snap, failures, woken, poll, log, worker, accepted, outageWakes, polls, faults, retries>>

Claimed(r) == [status |-> "delivering", attempts |-> r.attempts + 1, waiting |-> FALSE]

(* Pending, and neither it nor a pending row before it waits. *)
Claimable(i) ==
    /\ outbox[i].status = "pending"
    /\ \A j \in 1..i : outbox[j].status = "pending" => ~outbox[j].waiting

Claim ==
    /\ worker = "idle"
    /\ ~InFlight
    /\ \E i \in DOMAIN outbox : Claimable(i)
    /\ LET head == CHOOSE i \in DOMAIN outbox :
               outbox[i].status = "pending" /\ \A j \in 1..(i - 1) : outbox[j].status # "pending"
       IN outbox' = [i \in DOMAIN outbox |->
              IF Claimable(i) /\ (Coalesce \/ i = head) THEN Claimed(outbox[i]) ELSE outbox[i]]
    /\ worker' = "claimed"
    /\ UNCHANGED <<status, due, snap, failures, woken, poll, log, accepted, outageWakes, polls, faults, retries>>

(* A lost answer is a target that took the wake while the worker saw an    *)
(* error, such as a timeout. A rejected wake is one the target says it     *)
(* will never take, and gone says that it will take no other either.       *)
Answer(outcome) ==
    /\ worker = "claimed"
    /\ outcome = "lost" => faults < MaxFaults
    /\ accepted' = [i \in DOMAIN accepted |->
           IF outcome \in {"accepted", "lost"} /\ outbox[i].status = "delivering"
           THEN accepted[i] + 1 ELSE accepted[i]]
    /\ worker' = IF outcome = "lost" THEN "refused" ELSE outcome
    /\ faults' = faults + (IF outcome = "lost" THEN 1 ELSE 0)
    /\ UNCHANGED <<status, due, snap, failures, woken, poll, log, outbox, outageWakes, polls, retries>>

(* The worker keeps the claim until this commits, however often the        *)
(* database refuses it. Each row of a coalesced claim has its own budget,  *)
(* but a rejection ends them all. A recipient that is gone also ends an    *)
(* active watch, in the same transaction.                                  *)
Record ==
    /\ worker \in {"accepted", "refused", "rejected", "gone"}
    /\ outbox' = [i \in DOMAIN outbox |->
           IF outbox[i].status # "delivering" THEN outbox[i]
           ELSE IF worker = "accepted" THEN [outbox[i] EXCEPT !.status = "delivered"]
           ELSE IF worker = "gone" THEN [outbox[i] EXCEPT !.status = "dropped"]
           ELSE IF worker = "rejected" \/ outbox[i].attempts >= MaxAttempts THEN [outbox[i] EXCEPT !.status = "dead"]
           ELSE [outbox[i] EXCEPT !.status = "pending", !.waiting = TRUE]]
    /\ worker' = "idle"
    /\ IF worker = "gone" /\ status = "active"
       THEN Delete
       ELSE UNCHANGED <<status, snap, failures, woken, outageWakes>>
    /\ UNCHANGED <<due, poll, log, accepted, polls, faults, retries>>

Stop(refund) ==
    /\ faults < MaxFaults
    /\ outbox' = [i \in DOMAIN outbox |->
           IF outbox[i].status = "delivering"
           THEN [status |-> "pending", attempts |-> outbox[i].attempts - refund, waiting |-> FALSE] ELSE outbox[i]]
    /\ worker' = "idle"
    /\ poll' = NoPoll
    /\ faults' = faults + 1
    /\ UNCHANGED <<status, due, snap, failures, woken, log, accepted, outageWakes, polls, retries>>

(* A graceful stop releases the claim and refunds the attempt it cut short.*)
Shutdown == worker \in {"claimed", "refused", "rejected", "gone"} /\ Stop(1)

(* After a crash, ResetOrphanedDeliveries returns the claim at startup. *)
Crash == (worker # "idle" \/ poll # NoPoll) /\ Stop(0)

(* rouse outbox retry <id> *)
Retry(i) ==
    /\ retries < MaxRetries
    /\ outbox[i].status \in {"dead", "dropped", "pending"}
    /\ outbox' = [outbox EXCEPT ![i] = [status |-> "pending", attempts |-> 0, waiting |-> FALSE]]
    /\ retries' = retries + 1
    /\ UNCHANGED <<status, due, snap, failures, woken, poll, log, worker, accepted, outageWakes, polls, faults>>

Next ==
    \/ \E obs \in Vals : Fetch("ok", obs)
    \/ \E answer \in {"transient", "permanent"} : Fetch(answer, None)
    \/ Commit \/ Deadline \/ Expire \/ Unwatch \/ CancelRef
    \/ Elapse \/ Claim \/ Record \/ Shutdown \/ Crash
    \/ \E outcome \in {"accepted", "refused", "rejected", "gone", "lost"} : Answer(outcome)
    \/ \E i \in DOMAIN outbox : Retry(i)

Spec ==
    /\ Init
    /\ [][Next]_vars
    /\ WF_vars(Expire)
    /\ WF_vars(Elapse)
    /\ WF_vars(Claim)
    /\ WF_vars(\E outcome \in {"accepted", "refused"} : Answer(outcome))
    /\ WF_vars(Record)

-----------------------------------------------------------------------------

Final(e) == e.kind = "expired" \/ (e.kind \in {"initial", "substantive"} /\ e.st \in Terminal)

TypeOK ==
    /\ status \in {"active", "completed", "expired", "deleted"}
    /\ snap \in Vals \cup {None}
    /\ \A i \in DOMAIN outbox :
           /\ outbox[i].status \in {"pending", "delivering", "delivered", "dead", "dropped"}
           /\ outbox[i].attempts \in 0..(MaxAttempts + faults)
           /\ outbox[i].waiting => outbox[i].status = "pending"

RowPerEvent == Len(outbox) = Len(log) /\ Len(accepted) = Len(log)

(* A watch completes or expires, never both, and no wake follows. *)
FinalWakeIsLast == \A i \in DOMAIN log : Final(log[i]) => i = Len(log)

StatusMatchesFinalWake ==
    CASE status = "active" -> \A i \in DOMAIN log : ~Final(log[i])
      [] status = "deleted" -> TRUE
      [] OTHER ->
            /\ log # <<>>
            /\ Final(log[Len(log)])
            /\ (status = "expired") = (log[Len(log)].kind = "expired")

(* No row is in flight without a worker that will settle it. *)
InFlightIsOwned == InFlight = (worker # "idle")

DeliveredWasAccepted ==
    \A i \in DOMAIN outbox : outbox[i].status = "delivered" => accepted[i] >= 1

(* Each extra copy of a wake costs a fault or an operator's retry. *)
DuplicatesHaveACause ==
    \A i \in DOMAIN accepted : accepted[i] <= 1 + faults + retries

OneErrorWakePerOutage ==
    /\ outageWakes <= 1
    /\ failures >= Threshold => outageWakes = 1

(* Once completed, expired or deleted, a watch enqueues nothing more. *)
RetiredIsSilent ==
    [][status # "active" =>
        /\ log' = log
        /\ status' \in {status, "deleted"}
        /\ (snap' = snap \/ status' = "deleted")]_vars

(* Past the deadline the only new wake is the expiry, with the last state. *)
DeadlineOnlyExpires ==
    [][due /\ log' # log => log' = Append(log, [kind |-> "expired", st |-> snap])]_vars

ChangesWake ==
    [][snap # None /\ snap' # None /\ snap' # snap =>
        log' = Append(log, [kind |-> "substantive", st |-> snap'])]_vars

WakesAreKept ==
    [][\/ log' = log
       \/ Len(log') = Len(log) + 1 /\ SubSeq(log', 1, Len(log)) = log]_vars

(* A claim takes the oldest pending row, and those behind it if it         *)
(* coalesces, without a gap.                                               *)
ClaimsInOrder ==
    [][LET claimed == {i \in DOMAIN outbox : outbox[i].status = "pending" /\ outbox'[i].status = "delivering"}
       IN  /\ Coalesce \/ Cardinality(claimed) <= 1
           /\ \A j \in claimed : \A i \in 1..(j - 1) : outbox'[i].status # "pending"]_vars

(* No claim takes a row that waits, not even one that an operator's retry  *)
(* of an older row starts.                                                 *)
WaitsAreKept ==
    [][\A i \in DOMAIN outbox :
        outbox[i].waiting => outbox'[i].status # "delivering"]_vars

(* A row dies exactly when a delivery of it ends in a rejection, or in a   *)
(* refusal that uses up its attempts. A new row, a pending one and a       *)
(* delivery that a stop cuts short never do.                               *)
DeadHasACause ==
    [][\A i \in DOMAIN outbox' :
        LET was == IF i \in DOMAIN outbox THEN outbox[i].status ELSE "new"
        IN  (was # "dead" /\ outbox'[i].status = "dead") =
                (/\ was = "delivering"
                 /\ worker' = "idle" /\ faults' = faults
                 /\ worker = "rejected" \/ (worker = "refused" /\ outbox[i].attempts >= MaxAttempts))]_vars

(* A row is dropped exactly when a delivery of it finds its recipient      *)
(* gone. The step that drops it ends an active watch, and no other.        *)
DropEndsTheWatch ==
    [][\A i \in DOMAIN outbox' :
        LET was == IF i \in DOMAIN outbox THEN outbox[i].status ELSE "new"
            dropped == was # "dropped" /\ outbox'[i].status = "dropped"
        IN  /\ dropped = (was = "delivering" /\ worker = "gone" /\ worker' = "idle" /\ faults' = faults)
            /\ dropped => status' = IF status = "active" THEN "deleted" ELSE status]_vars

(* Only an operator's retry reopens a dead or dropped row. Nothing reopens *)
(* a delivered one.                                                        *)
SettledIsFinal ==
    [][\A i \in DOMAIN outbox : outbox[i].status \in {"delivered", "dead", "dropped"} =>
        \/ outbox'[i] = outbox[i]
        \/ /\ outbox[i].status # "delivered"
           /\ retries' = retries + 1
           /\ outbox'[i] = [status |-> "pending", attempts |-> 0, waiting |-> FALSE]]_vars

EventuallySettled ==
    <>[](\A i \in DOMAIN outbox : outbox[i].status \in {"delivered", "dead", "dropped"})

DeadlineRetires == due ~> status # "active"

=============================================================================
