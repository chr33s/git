------------------------------ MODULE TaskClaim ------------------------------
(***************************************************************************)
(* Task claims: advisory leases on a replicated, append-only event DAG    *)
(* (docs/agents.md §20, docs/hub.md §16, src/hub/Task.ts, src/cli/task.ts).*)
(*                                                                         *)
(* Each replica holds a down-closed set of task events. An append on a     *)
(* replica names that replica's heads as parents; a sync is a one-way      *)
(* fetch plus join (set union). The projection is Task.project: events in  *)
(* Dag.topological order -- Kahn, ready set kept sorted, smallest OID      *)
(* first -- folded with the reader's clock `now`:                          *)
(*                                                                         *)
(*   claimed   ignored while closed; by the holder while it holds, a     *)
(*             renewal (the lease runs to the later end); otherwise it    *)
(*             holds if the current claim is not live when it was made    *)
(*   released  clears the claim iff signed by the current claim's signer   *)
(*   closed    opener only: clears the claim, marks closed                 *)
(*   reopened  opener only: clears closed                                  *)
(*                                                                         *)
(* Whether a claim was racing is judged at the time it was made (its      *)
(* issuedAt, capped at the reader's clock), not at the reader's `now`.    *)
(* Judged at `now`, a claim that lost became the holder once the winner's *)
(* lease ran out (the findings in readme.md, fixed in src/hub/Task.ts).   *)
(*                                                                         *)
(* An OID is a hash, so it is unrelated to creation order: each event is   *)
(* given an `oid` chosen freely among the unused ones, which explores      *)
(* every tiebreak between concurrent events. One global clock: replicas   *)
(* and agents agree on `now` (skew is not modelled).                       *)
(*                                                                         *)
(* The CLI's `task claim` is read-then-write: it reads the projection,     *)
(* refuses if the task is closed or claimed, appends, and re-reads; if    *)
(* its own commit is not the winner it reports "did not acquire" and the   *)
(* agent backs off. The read and the append are two steps here, so two     *)
(* honest agents can both pass the read (src/cli/task.ts:117-121 says so). *)
(* `Renew` is a holder appending another task.claimed through Task.claim   *)
(* or POST /hub/events; the CLI has no renew verb and refuses a claim on   *)
(* a task that is claimed, the caller's own claim included.                *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS Agents, Replicas, Opener, TTLs, MaxT, MaxEvents

ASSUME Opener \in Agents
ASSUME TTLs \subseteq 1..MaxT

None == "none"

VARIABLES
    ev,    \* the events ever written, by id: a record each
    have,  \* per replica: the ids it holds (down-closed under parents)
    now,   \* the one clock
    pc     \* per agent: "idle", or the replica its CLI claim read

vars == <<ev, have, now, pc>>

Ids == 1..Len(ev)
Min(S) == CHOOSE x \in S : \A y \in S : x <= y

(* Dag.topological: parents first, ties broken by smallest OID. *)
RECURSIVE Order(_, _)
Order(E, S) ==
    IF S = {} THEN <<>>
    ELSE LET ready == {e \in S : E[e].par \cap S = {}}
             first == CHOOSE e \in ready : \A f \in ready : E[e].oid <= E[f].oid
         IN  <<first>> \o Order(E, S \ {first})

(* Task.project's fold, over events E, the set S, at clock t. *)
LiveAt(st, t) == st.claim # 0 /\ st.exp > t
Min2(a, b) == IF a < b THEN a ELSE b
Max2(a, b) == IF a > b THEN a ELSE b

Step(E, t, st, e) ==
    LET x == E[e] IN
    CASE x.type = "claim" ->
            LET made == Min2(x.made, t) IN
            IF st.closed THEN st
            ELSE IF LiveAt(st, made) /\ E[st.claim].by = x.by
                 THEN [st EXCEPT !.exp = Max2(@, x.exp)]
            ELSE IF LiveAt(st, made) THEN st
            ELSE [st EXCEPT !.claim = e, !.exp = x.exp]
      [] x.type = "release" ->
            IF st.claim # 0 /\ E[st.claim].by = x.by
            THEN [st EXCEPT !.claim = 0, !.exp = 0] ELSE st
      [] x.type = "close" ->
            IF x.by = Opener THEN [claim |-> 0, exp |-> 0, closed |-> TRUE] ELSE st
      [] x.type = "reopen" ->
            IF x.by = Opener THEN [st EXCEPT !.closed = FALSE] ELSE st

RECURSIVE Fold(_, _, _, _)
Fold(E, t, st, seq) ==
    IF seq = <<>> THEN st ELSE Fold(E, t, Step(E, t, st, Head(seq)), Tail(seq))

ProjectOf(E, S, t) ==
    LET st == Fold(E, t, [claim |-> 0, exp |-> 0, closed |-> FALSE], Order(E, S))
    IN  [claim  |-> IF LiveAt(st, t) THEN st.claim ELSE 0,
         exp    |-> IF LiveAt(st, t) THEN st.exp ELSE 0,
         closed |-> st.closed]

View(r) == ProjectOf(ev, have[r], now)
Holder(r) == IF View(r).claim = 0 THEN None ELSE ev[View(r).claim].by

(* Position of e in replica r's order; e precedes f in r's projection. *)
Pos(r, e) == LET o == Order(ev, have[r]) IN CHOOSE i \in DOMAIN o : o[i] = e
Before(r, e, f) == Pos(r, e) < Pos(r, f)

Heads(S) == {e \in S : ~\E f \in S : e \in ev[f].par}

---------------------------------------------------------------------------
Init ==
    /\ ev = <<>>
    /\ have = [r \in Replicas |-> {}]
    /\ now = 0
    /\ pc = [a \in Agents |-> "idle"]

(* Append an event on replica r; `lost` and `renew` are history flags the  *)
(* properties read, computed from the projection right after the append.   *)
Write(a, r, type, ttl, renew) ==
    /\ Len(ev) < MaxEvents
    \* The new OID's rank among those already written; only the relative
    \* order of OIDs matters, so earlier ones at or above it shift up.
    /\ \E o \in 1..(Len(ev) + 1) :
        LET id   == Len(ev) + 1
            old  == [i \in Ids |-> IF ev[i].oid >= o
                                   THEN [ev[i] EXCEPT !.oid = @ + 1] ELSE ev[i]]
            base == [type |-> type, by |-> a, exp |-> IF type = "claim" THEN now + ttl ELSE 0,
                     made |-> now,
                     par |-> Heads(have[r]), oid |-> o, origin |-> r,
                     renew |-> renew, lost |-> FALSE]
            E1   == Append(old, base)
            after == ProjectOf(E1, have[r] \cup {id}, now)
            lost == type = "claim" /\ ~renew /\ (after.claim # id \/ after.closed)
        IN  /\ ev' = Append(old, [base EXCEPT !.lost = lost])
            /\ have' = [have EXCEPT ![r] = @ \cup {id}]

(* git+ task claim, first half: the read and its two refusals. *)
ClaimRead(a, r) ==
    /\ pc[a] = "idle"
    /\ ~View(r).closed
    /\ View(r).claim = 0
    /\ pc' = [pc EXCEPT ![a] = r]
    /\ UNCHANGED <<ev, have, now>>

(* Second half: append; the re-read is what sets `lost`. *)
ClaimWrite(a) ==
    /\ pc[a] \in Replicas
    /\ \E ttl \in TTLs : Write(a, pc[a], "claim", ttl, FALSE)
    /\ pc' = [pc EXCEPT ![a] = "idle"]
    /\ UNCHANGED now

(* A holder extending its lease with another task.claimed (library/HTTP). *)
Renew(a, r) ==
    /\ Holder(r) = a
    /\ \E ttl \in TTLs : Write(a, r, "claim", ttl, TRUE)
    /\ UNCHANGED <<now, pc>>

(* git+ task release; only the holder bothers (anyone else's is ignored). *)
Release(a, r) ==
    /\ Holder(r) = a
    /\ Write(a, r, "release", 0, FALSE)
    /\ UNCHANGED <<now, pc>>

(* git+ task close / reopen: anybody may append; the fold decides. *)
Close(a, r) ==
    /\ ~View(r).closed
    /\ Write(a, r, "close", 0, FALSE)
    /\ UNCHANGED <<now, pc>>

Reopen(a, r) ==
    /\ View(r).closed
    /\ Write(a, r, "reopen", 0, FALSE)
    /\ UNCHANGED <<now, pc>>

(* Fetch s into r and join: union of the two histories. *)
Sync(r, s) ==
    /\ r # s
    /\ ~(have[s] \subseteq have[r])
    /\ have' = [have EXCEPT ![r] = @ \cup have[s]]
    /\ UNCHANGED <<ev, now, pc>>

Tick ==
    /\ now < MaxT
    /\ now' = now + 1
    /\ UNCHANGED <<ev, have, pc>>

Next ==
    \/ Tick
    \/ \E a \in Agents : ClaimWrite(a)
    \/ \E a \in Agents, r \in Replicas :
          ClaimRead(a, r) \/ Renew(a, r) \/ Release(a, r) \/ Close(a, r) \/ Reopen(a, r)
    \/ \E r, s \in Replicas : Sync(r, s)

Spec == Init /\ [][Next]_vars

---------------------------------------------------------------------------
(* Promised, and checked to hold (TaskClaim.cfg). *)

TypeOK ==
    /\ \A r \in Replicas : have[r] \subseteq Ids
    /\ \A r \in Replicas : \A e \in have[r] : ev[e].par \subseteq have[r]
    /\ now \in 0..MaxT
    /\ pc \in [Agents -> Replicas \cup {"idle"}]

(* Replicas holding the same history agree on the holder and on closed,  *)
(* whatever order the events reached them in.                            *)
Converge ==
    \A r, s \in Replicas : have[r] = have[s] => View(r) = View(s)

(* At most one claim wins, and it is a claim, unexpired, of the task the  *)
(* projection calls open or closed -- there is no second live winner.    *)
WinnerLive ==
    \A r \in Replicas :
        LET c == View(r).claim IN
        c # 0 => /\ c \in have[r]
                 /\ ev[c].type = "claim"
                 /\ View(r).exp > now
                 /\ \A d \in have[r] : ev[d].type = "release" /\ ev[d].by = ev[c].by
                                       => Before(r, d, c)

(* The task reads closed only on the strength of the opener's own close, *)
(* and a close or reopen by anyone else changes nothing.                  *)
CloseOnlyByOpener ==
    \A r \in Replicas :
        View(r).closed =>
            \E e \in have[r] : ev[e].type = "close" /\ ev[e].by = Opener

---------------------------------------------------------------------------
(* Deliberately NOT promised: expected to fail; see readme.md. *)

(* Two agents on diverged replicas can each be the holder of their own.  *)
NotBothHold ==
    \A r, s \in Replicas :
        ~(Holder(r) # None /\ Holder(s) # None /\ Holder(r) # Holder(s))

(* A closed task shows no live claim. Only a claim *after* the close in  *)
(* the order is cleared by it; a concurrent one joined later survives.   *)
ClosedHasNoHolder ==
    \A r \in Replicas : View(r).closed => View(r).claim = 0

---------------------------------------------------------------------------
(* What docs/agents.md §20 says. These failed before the fold judged a   *)
(* claim at the time it was made (findings in readme.md); they hold now.  *)

(* "the earliest accepted claim holds the lease, and a later claimant    *)
(* sees that on projection and backs off": a claim its own CLI re-read    *)
(* reported as not acquired never becomes the holder of an open task      *)
(* afterwards. (A closed task's stray claim is ClosedHasNoHolder.)        *)
LostStaysLost ==
    \A r \in Replicas :
        View(r).claim # 0 /\ ~View(r).closed => ~ev[View(r).claim].lost

(* The same, on a history no other replica wrote to. Across replicas it  *)
(* is not promised: a claim made against a closed view can land after a  *)
(* concurrent reopen once the two are joined (TaskClaim.reopen.fails.cfg). *)
LostStaysLostLocal ==
    \A r \in Replicas :
        (\A d \in have[r] : ev[d].origin = r) =>
            (View(r).claim # 0 /\ ~View(r).closed => ~ev[View(r).claim].lost)

(* A holder who renews before expiry and has not let go is still the    *)
(* holder while the renewal is unexpired -- on one replica, no syncs.    *)
RenewNotDisplaced ==
    \A r \in Replicas : \A e \in have[r] :
        /\ ev[e].renew /\ ev[e].exp > now
        /\ \A d \in have[r] : ev[d].origin = r
        /\ ~\E d \in have[r] : /\ Before(r, e, d)
                               /\ \/ ev[d].type = "release" /\ ev[d].by = ev[e].by
                                  \/ ev[d].type = "close" /\ ev[d].by = Opener
        => Holder(r) = ev[e].by
=============================================================================
