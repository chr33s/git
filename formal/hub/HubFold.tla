------------------------------- MODULE HubFold -------------------------------
(***************************************************************************)
(* The pull-request fold (src/hub/Projection.ts `fold`, `causalWinner`;   *)
(* docs/hub.md §10, §16, §20), as pure operators shared by HubOrder and    *)
(* HubDag. No variables: a history is a set of events `S`, the ancestry    *)
(* `anc` each event was written with, and the signers `X` whose            *)
(* membership has lapsed by the wall clock.                                *)
(*                                                                         *)
(* The fold walks events in `Dag.topological` order — Kahn's algorithm     *)
(* taking the lowest oid among the ready commits — and `Canonical` is that *)
(* order for the oids in the catalogue. Join commits are not modelled: a   *)
(* join nothing was appended to is a sink and delays no other commit, and  *)
(* one something was appended to is part of that event's fixed ancestry,  *)
(* so only the order among events matters.                                 *)
(*                                                                         *)
(* Authorization is static (fixed capabilities per signer) except for what *)
(* the fold re-reads on every projection: membership expiry, which         *)
(* `Verify.authorize` judges against the clock for every event but a      *)
(* tombstone, and redaction, which makes its target absent.                *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANT SettleLate  \* TRUE as in the code; FALSE judges pr.merged in place (mutation)

(* The catalogue. `id` is the event id the author chose (two events share *)
(* one only where an author re-used it); `oid` is the commit's rank in    *)
(* the canonical tie-break.                                                *)
Ev == [
  o  |-> [type |-> "pr.opened",   signer |-> "A", id |-> 1,  head |-> "h1", oid |-> 1],
  u  |-> [type |-> "pr.updated",  signer |-> "A", id |-> 2,  head |-> "h2", oid |-> 2],
  u2 |-> [type |-> "pr.updated",  signer |-> "A", id |-> 2,  head |-> "h3", oid |-> 3],
  m  |-> [type |-> "pr.merged",   signer |-> "M", id |-> 4,  head |-> "h2", oid |-> 4, landed |-> "L2"],
  m1 |-> [type |-> "pr.merged",   signer |-> "M", id |-> 5,  head |-> "h1", oid |-> 5, landed |-> "L1"],
  x  |-> [type |-> "pr.merged",   signer |-> "M", id |-> 6,  head |-> "h3", oid |-> 6, landed |-> "L3"],
  xd |-> [type |-> "pr.closed",   signer |-> "M", id |-> 6,  oid |-> 7],
  c  |-> [type |-> "pr.closed",   signer |-> "A", id |-> 8,  oid |-> 8],
  r  |-> [type |-> "pr.reopened", signer |-> "A", id |-> 9,  oid |-> 9],
  c2 |-> [type |-> "pr.closed",   signer |-> "M", id |-> 10, oid |-> 10],
  ks |-> [type |-> "check.started",   signer |-> "C", id |-> 11, name |-> "ci", head |-> "h2", oid |-> 11],
  k1 |-> [type |-> "check.completed", signer |-> "C", id |-> 12, name |-> "ci", head |-> "h2", oid |-> 12, status |-> "success"],
  k2 |-> [type |-> "check.completed", signer |-> "C", id |-> 13, name |-> "ci", head |-> "h2", oid |-> 13, status |-> "failure"],
  t  |-> [type |-> "event.redacted",  signer |-> "R", id |-> 14, target |-> "u", oid |-> 14]
]

Catalogue == DOMAIN Ev

Signers == {"A", "M", "C", "R"}
Heads == {"h1", "h2", "h3"}
Cap == [A |-> {"hub.create-pr"},
        M |-> {"hub.create-pr", "hub.merge"},
        C |-> {"hub.check:ci"},
        R |-> {"hub.redact"}]

\* Event.capabilityFor
CapFor(e) ==
    CASE Ev[e].type \in {"pr.opened", "pr.updated", "pr.closed", "pr.reopened"} -> "hub.create-pr"
      [] Ev[e].type = "pr.merged" -> "hub.merge"
      [] Ev[e].type \in {"check.started", "check.completed"} -> "hub.check:ci"
      [] Ev[e].type = "event.redacted" -> "hub.redact"

Key(e) == <<Ev[e].signer, Ev[e].id>>
Proposers == {e \in Catalogue : Ev[e].type \in {"pr.opened", "pr.updated"}}
Merges == {e \in Catalogue : Ev[e].type = "pr.merged"}

---------------------------------------------------------------------------
(* The fold (Projection.fold).                                            *)

Acc0 == [author   |-> "none",
         state    |-> "open",
         claims   |-> {},          \* events holding their <<signer, id>> slot
         accepted |-> {},
         dup      |-> {},          \* refused as "already used event id"
         refused  |-> {},          \* refused for any other reason
         proposed |-> {},
         setters  |-> {},
         merges   |-> <<>>,        \* pr.merged collected for after the loop
         merged   |-> FALSE,       \* only the in-place mutation sets these
         landed   |-> "none",
         stateset |-> {},          \* accepted close/reopen, settled causally
         checkevs |-> {},          \* accepted check results, settled causally
         okmerges |-> {},          \* merges that survived settlement
         check    |-> "none"]

\* `project`: a tombstone of this pull request whose signer holds hub.redact
\* makes its target absent. The redactor never expires here, and a
\* tombstone's verdict ignores expiry (`permanent`) in any case.
Skip(S) == {Ev[e].target : e \in {f \in S : Ev[f].type = "event.redacted"}}

Refuse(a, e) == [a EXCEPT !.refused = @ \cup {e}]

\* What the switch in `fold` does with an event that passed the signature,
\* capability and duplicate-id checks.
Apply(a, e) ==
    LET v == Ev[e]
        other == v.signer # a.author /\ "hub.merge" \notin Cap[v.signer]
    IN CASE v.type = "pr.opened" ->
              \* the one opening, so the one that wins the pre-pass
              [a EXCEPT !.author = IF @ = "none" THEN v.signer ELSE @,
                        !.proposed = @ \cup {v.head},
                        !.setters = @ \cup {e}]
         [] v.type = "pr.updated" ->
              IF other THEN Refuse(a, e)
              ELSE [a EXCEPT !.proposed = @ \cup {v.head}, !.setters = @ \cup {e}]
         [] v.type \in {"pr.closed", "pr.reopened"} ->
              IF other THEN Refuse(a, e)
              ELSE [a EXCEPT !.stateset = @ \cup {e}]
         [] v.type = "pr.merged" ->
              IF SettleLate THEN [a EXCEPT !.merges = Append(@, e)]
              \* mutation: judged in place, against what has been folded so far
              ELSE IF v.head \in a.proposed
                   THEN [a EXCEPT !.merged = TRUE, !.landed = v.landed]
                   ELSE Refuse(a, e)
         [] v.type \in {"check.started", "check.completed"} ->
              [a EXCEPT !.checkevs = @ \cup {e}]
         [] v.type = "event.redacted" -> a

Step(a, e, S, X) ==
    IF e \in Skip(S) THEN a
    ELSE IF Ev[e].signer \in X \/ CapFor(e) \notin Cap[Ev[e].signer]
    THEN Refuse(a, e)
    ELSE IF \E h \in a.claims : Key(h) = Key(e)
    THEN [a EXCEPT !.dup = @ \cup {e}]
    ELSE LET b == Apply(a, e)
         \* the slot is the accepted event's, and nobody else's
         IN IF e \in b.refused THEN b
            ELSE [b EXCEPT !.claims = @ \cup {e}, !.accepted = @ \cup {e}]

\* After the loop: each collected merge, in fold order, is refused unless the
\* pull request proposed what it names, and a refused one gives its slot back.
RECURSIVE SettleFrom(_, _)
SettleFrom(a, ms) ==
    IF ms = <<>> THEN a
    ELSE LET e == Head(ms)
             b == IF Ev[e].head \in a.proposed
                  THEN [a EXCEPT !.okmerges = @ \cup {e}]
                  ELSE [a EXCEPT !.refused = @ \cup {e},
                                 !.accepted = @ \ {e},
                                 !.claims = @ \ {e}]
         IN SettleFrom(b, Tail(ms))

\* `causalWinner`: the maximal events of S, greatest event id among them.
Winner(S, anc) ==
    LET max == {e \in S : ~\E f \in S : e \in anc[f]}
    IN CHOOSE e \in max : \A f \in max : Ev[f].id <= Ev[e].id

HeadOf(a, anc) == IF a.setters = {} THEN "none" ELSE Ev[Winner(a.setters, anc)].head

\* Close/reopen, check results and the landed merge are all settled after the
\* loop by `causalWinner` (they were applied in walk order, which commit oids
\* decide; the close, checks and landed configs used to fail on that). A start
\* never replaces a finish for the same name and revision.
\* hub.md §10: merged has no way back. Where the ordinary pass accepted no
\* merge, merges are settled again against what cannot lapse: signers judged
\* without expiry, and a redacted event beneath the merge standing in for the
\* proposal whose content was removed (Projection.ts, durable settlement).
\* The expiry and redact configs of HubDag used to fail MergedTerminal here.
Durable(S, anc) ==
    LET live   == S \ Skip(S)
        ok(e)  == CapFor(e) \in Cap[Ev[e].signer]
        opens  == {e \in live : Ev[e].type = "pr.opened" /\ ok(e)}
        opener == IF opens = {} THEN "none" ELSE Ev[CHOOSE e \in opens : TRUE].signer
        heads  == {Ev[e].head : e \in {f \in live :
                      /\ Ev[f].type \in {"pr.opened", "pr.updated"}
                      /\ ok(f)
                      /\ (Ev[f].type = "pr.opened" \/ Ev[f].signer = opener
                          \/ "hub.merge" \in Cap[Ev[f].signer])}}
    IN {m \in live : /\ Ev[m].type = "pr.merged" /\ ok(m)
                     /\ (Ev[m].head \in heads \/ \E g \in Skip(S) \cap S : g \in anc[m])}

StateOf(b, anc) ==
    IF b.merged \/ b.okmerges # {} THEN "merged"
    ELSE IF b.stateset = {} THEN "open"
    ELSE IF Ev[Winner(b.stateset, anc)].type = "pr.closed" THEN "closed" ELSE "open"

LandedOf(b, anc) ==
    IF b.okmerges # {} THEN Ev[Winner(b.okmerges, anc)].landed ELSE b.landed

CheckOf(b, anc) ==
    LET done == {e \in b.checkevs : Ev[e].type = "check.completed"}
    IN IF done # {} THEN Ev[Winner(done, anc)].status
       ELSE IF b.checkevs # {} THEN "started" ELSE "none"

Settle(a, S, anc) ==
    LET s == SettleFrom(a, a.merges)
        b == IF s.okmerges = {} THEN [s EXCEPT !.okmerges = Durable(S, anc)] ELSE s
    IN [state    |-> StateOf(b, anc),
        head     |-> HeadOf(b, anc),
        landed   |-> LandedOf(b, anc),
        accepted |-> b.accepted,
        dup      |-> b.dup,
        refused  |-> b.refused,
        claims   |-> b.claims,
        check    |-> CheckOf(b, anc)]

Ready(S, done, anc) == {e \in S \ done : anc[e] \cap S \subseteq done}

\* `Dag.topological`: always the lowest oid among the ready commits.
RECURSIVE Canonical(_, _, _, _, _)
Canonical(S, done, a, X, anc) ==
    IF done = S THEN a
    ELSE LET R == Ready(S, done, anc)
             e == CHOOSE e \in R : \A f \in R : Ev[e].oid <= Ev[f].oid
         IN Canonical(S, done \cup {e}, Step(a, e, S, X), X, anc)

View(S, X, anc) == Settle(Canonical(S, {}, Acc0, X, anc), S, anc)
=============================================================================


