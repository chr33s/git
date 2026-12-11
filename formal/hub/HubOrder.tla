------------------------------ MODULE HubOrder ------------------------------
(***************************************************************************)
(* Does the fold's answer depend on the order it walks the events in?     *)
(*                                                                         *)
(* The walk is deterministic (`Dag.topological`), but its tie-break is the *)
(* commit oid, which whoever writes a commit can grind. So every history   *)
(* is folded here in every linear extension of its ancestry, and compared  *)
(* with the canonical fold.                                                *)
(*                                                                         *)
(* Histories are generated directly: each event is written on top of any  *)
(* set of earlier events closed under ancestry, which is exactly what some *)
(* replica could have held (see HubDag for the replicas themselves). An    *)
(* auditor then folds the history in an order of its choosing; while it   *)
(* runs nothing else moves.                                                *)
(***************************************************************************)
EXTENDS HubFold

CONSTANTS
    Events,   \* which events of the catalogue may be written
    Expired   \* signers whose membership has lapsed (fixed for the run)

ASSUME Events \subseteq Catalogue /\ "o" \in Events

VARIABLES created, anc, audit

vars == <<created, anc, audit>>

Closed(H) == \A e \in H : anc[e] \subseteq H

\* What an honest client writes on top of what it holds: every event after
\* the opening descends from it, a reopen follows a close it saw, and a
\* tombstone names an event it saw. A merge need not have seen the
\* pr.updated it names: hub refs replicate separately from the branch that
\* carries the revision, so a merger can hold the revision before the event.
Writable(e, H) ==
    IF e = "o" THEN H = {}
    ELSE /\ "o" \in H
         /\ e = "r" => "c" \in H
         /\ e = "t" => Ev[e].target \in H

Idle == ~audit.on
Off == [on |-> FALSE, done |-> {}, acc |-> Acc0]

Init ==
    /\ created = {}
    /\ anc = [e \in Events |-> {}]
    /\ audit = Off

Write(e) ==
    /\ Idle
    /\ e \notin created
    /\ \E H \in SUBSET created :
         /\ Closed(H)
         /\ Writable(e, H)
         /\ anc' = [anc EXCEPT ![e] = H]
    /\ created' = created \cup {e}
    /\ UNCHANGED audit

AuditStart ==
    /\ Idle
    /\ created # {}
    /\ audit' = [on |-> TRUE, done |-> {}, acc |-> Acc0]
    /\ UNCHANGED <<created, anc>>

AuditStep ==
    /\ audit.on
    /\ \E e \in Ready(created, audit.done, anc) :
         audit' = [audit EXCEPT !.done = @ \cup {e},
                                !.acc = Step(@, e, created, Expired)]
    /\ UNCHANGED <<created, anc>>

AuditEnd ==
    /\ audit.on
    /\ audit.done = created
    /\ audit' = Off
    /\ UNCHANGED <<created, anc>>

Next == (\E e \in Events : Write(e)) \/ AuditStart \/ AuditStep \/ AuditEnd

Spec == Init /\ [][Next]_vars

---------------------------------------------------------------------------
TypeOK ==
    /\ created \subseteq Events
    /\ Closed(created)
    /\ audit.done \subseteq created

Done == audit.on /\ audit.done = created
Fold == Settle(audit.acc, created, anc)
Ref == View(created, Expired, anc)

\* The merge verdict: whether the pull request is merged, which merges stand
\* and which were refused.
MergeOrderFree ==
    Done => /\ (Fold.state = "merged") = (Ref.state = "merged")
            /\ Fold.accepted \cap Merges = Ref.accepted \cap Merges
            /\ Fold.refused \cap Merges = Ref.refused \cap Merges

HeadOrderFree == Done => Fold.head = Ref.head
StateOrderFree == Done => Fold.state = Ref.state
LandedOrderFree == Done => Fold.landed = Ref.landed
CheckOrderFree == Done => Fold.check = Ref.check
AcceptedOrderFree == Done => Fold.accepted = Ref.accepted

\* What the history proposes: the heads its pr.opened / pr.updated events
\* name, read off the history rather than off the fold being judged.
ProposedIn(S) == {Ev[e].head : e \in (S \cap Proposers) \ Skip(S)}

\* A pr.merged naming a head nothing proposed is refused, in every order.
StrayMergeRefused ==
    Done => \A e \in created \cap Merges :
              Ev[e].head \notin ProposedIn(created) => e \notin Fold.accepted

\* An honest pr.merged is accepted, in every order.
HonestMergeAccepted ==
    Done => \A e \in created \cap Merges :
              Ev[e].head \in ProposedIn(created) => e \in Fold.accepted

\* Two events claiming one <<signer, id>> are never both accepted.
ConflictSurfaced ==
    Done => \A e, f \in Fold.accepted : e # f => Key(e) # Key(f)

\* An id slot is taken by an accepted event and by no other: an event
\* refused as a duplicate names a slot that an accepted event holds.
SlotOnlyAccepted ==
    Done => \A e \in Fold.dup : \E f \in Fold.accepted : Key(f) = Key(e)

\* Once merged, closing or reopening does not bring it back, in any order.
MergedStaysMerged ==
    (Done /\ \E e \in created \cap Merges : e \in Fold.accepted) => Fold.state = "merged"
=============================================================================
