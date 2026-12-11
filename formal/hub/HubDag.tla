------------------------------- MODULE HubDag -------------------------------
(***************************************************************************)
(* A pull request's event DAG on several replicas (docs/hub.md §16, §23;   *)
(* src/hub/Event.ts `append`, `join`).                                     *)
(*                                                                         *)
(* A replica appends onto its ref's head, and a join keeps both sides, so  *)
(* an event's ancestry is exactly the set its writer's replica held.       *)
(* Replicas fetch each other's refs in any order and join; git transfers   *)
(* whole closures, so what a replica holds is always closed under          *)
(* ancestry. Each replica's projection is the canonical fold of what it    *)
(* holds (HubFold), against the wall clock that every replica shares.      *)
(*                                                                         *)
(* HubOrder asks whether the fold depends on its walk order; this asks     *)
(* whether replicas converge, and whether `merged` stays merged as the     *)
(* history grows and time passes.                                          *)
(***************************************************************************)
EXTENDS HubFold

CONSTANTS
    Replicas,   \* the hosts holding refs/hub/pr/<id>
    Events,     \* which events of the catalogue may be written
    Expiry      \* whether a membership may lapse during the run

ASSUME Events \subseteq Catalogue /\ "o" \in Events

VARIABLES
    created,  \* events written somewhere
    anc,      \* per event: what the replica that wrote it held
    held,     \* per replica: the events its ref reaches
    expired   \* signers whose membership has lapsed by the clock

vars == <<created, anc, held, expired>>

\* As in HubOrder: what an honest client writes on top of what it holds.
Writable(e, H) ==
    IF e = "o" THEN H = {}
    ELSE /\ "o" \in H
         /\ e = "r" => "c" \in H
         /\ e = "t" => Ev[e].target \in H
         \* The honest merge merges a revision its writer has seen proposed.
         /\ e = "m" => "u" \in H

Init ==
    /\ created = {}
    /\ anc = [e \in Events |-> {}]
    /\ held = [r \in Replicas |-> {}]
    /\ expired = {}

Write(r, e) ==
    /\ e \notin created
    /\ Writable(e, held[r])
    /\ created' = created \cup {e}
    /\ anc' = [anc EXCEPT ![e] = held[r]]
    /\ held' = [held EXCEPT ![r] = @ \cup {e}]
    /\ UNCHANGED expired

\* Fetch the other side's ref and join the two heads.
Sync(from, to) ==
    /\ from # to
    /\ ~(held[from] \subseteq held[to])
    /\ held' = [held EXCEPT ![to] = @ \cup held[from]]
    /\ UNCHANGED <<created, anc, expired>>

\* A membership lapses (`expiresAt` passes); every replica reads the clock.
Expire(s) ==
    /\ Expiry
    /\ s \in {"A", "M"} \ expired
    /\ expired' = expired \cup {s}
    /\ UNCHANGED <<created, anc, held>>

Next ==
    \/ \E r \in Replicas, e \in Events : Write(r, e)
    \/ \E a, b \in Replicas : Sync(a, b)
    \/ \E s \in {"A", "M"} : Expire(s)

Spec ==
    /\ Init
    /\ [][Next]_vars
    /\ \A a, b \in Replicas : WF_vars(Sync(a, b))

---------------------------------------------------------------------------
TypeOK ==
    /\ created \subseteq Events
    /\ held \in [Replicas -> SUBSET created]
    /\ \A r \in Replicas : \A e \in held[r] : anc[e] \subseteq held[r]
    /\ expired \subseteq {"A", "M"}

ViewOf(r) == View(held[r], expired, anc)

\* Strong eventual consistency: replicas holding the same events agree...
SameEventsSameView ==
    \A a, b \in Replicas : held[a] = held[b] => ViewOf(a) = ViewOf(b)

\* ...and every replica comes to hold every event that was written.
Converge == <>[](\A r \in Replicas : held[r] = created)

\* `merged` has no way back: not as the history grows, not as replicas
\* sync, not as time passes.
MergedTerminal ==
    [][\A r \in Replicas :
         ViewOf(r).state = "merged" =>
           View(held'[r], expired', anc').state = "merged"]_vars
=============================================================================
