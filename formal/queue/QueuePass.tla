------------------------------ MODULE QueuePass ------------------------------
(***************************************************************************)
(* One `queue run` pass and the records it writes (src/cli/queue.ts),      *)
(* racing authors, direct merges, other runners and crashes.               *)
(*                                                                         *)
(* A pass reads the refs once and plans; its writes then happen one at a  *)
(* time, and a runner may die between any two of them. What it plans,     *)
(* per entry, in the order the code asks:                                 *)
(*                                                                         *)
(*   closed                         -> leave (stale)                       *)
(*   open, head moved since entry   -> nothing; the author re-enters       *)
(*   entered head already landed    -> pr.merged (if still open), leave    *)
(*   merged elsewhere               -> leave (stale)                       *)
(*   otherwise                      -> build it into the chain             *)
(*                                                                         *)
(* then one compare-and-swap of the branch carrying the whole chain, then  *)
(* pr.merged and queue.left for each step. pr.merged re-checks that the   *)
(* pull request is open at the head that landed (mergeObserved), and a    *)
(* leave only applies to the entry occurrence it was planned for          *)
(* (leaveObserved); a leave follows a merge record only if that record    *)
(* was written.                                                            *)
(*                                                                         *)
(* Not here: CI and eviction (QueueTip.tla), stacks, retries, and the     *)
(* candidate-branch cleanup. Required checks are taken as passing, so     *)
(* every built entry is landable.                                          *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS PRs, Runners, Reliable, MaxVer, MaxEntries, MaxTip

ASSUME Reliable \in Runners

VARIABLES
    head,       \* each pull request's current proposed revision (a version)
    prState,    \* "open" | "closed" | "merged"
    mergedHead, \* the revision a pr.merged record named (0: none)
    entries,    \* p -> [entered: occurrence id (0: not queued), head: version]
    nextId,     \* next queue.entered occurrence id
    leftCount,  \* occurrence id -> how many queue.left records applied to it
    contains,   \* revisions <<p, v>> the target branch holds
    tip,        \* the branch's value, as a counter, for compare-and-swap
    pc,         \* runner -> "idle" | "run"
    plan,       \* runner -> the writes still to make
    leaves      \* history: every queue.left that applied, and what it removed

vars == <<head, prState, mergedHead, entries, nextId, leftCount, contains, tip, pc, plan, leaves>>

Range(s) == {s[i] : i \in DOMAIN s}
PRList == CHOOSE s \in [1..Cardinality(PRs) -> PRs] : Range(s) = PRs
NoEntry == [entered |-> 0, head |-> 0]
Queued(p) == entries[p].entered # 0
Rev(p, v) == <<p, v>>

Leave(p, id, why) == [k |-> "L", p |-> p, id |-> id, why |-> why]
Merge(p, h, id) == [k |-> "M", p |-> p, h |-> h, id |-> id]
None == [k |-> "none"]

\* What one entry's settlement is, read from the state when the pass began.
Settle(p) ==
    LET e == entries[p] IN
    IF e.entered = 0 THEN None
    ELSE IF prState[p] = "closed" THEN Leave(p, e.entered, "stale")
    ELSE IF prState[p] = "open" /\ head[p] # e.head THEN None
    ELSE IF Rev(p, e.head) \in contains
         THEN IF prState[p] = "open" THEN Merge(p, e.head, e.entered)
              ELSE Leave(p, e.entered, "landed")
    ELSE IF prState[p] # "open" THEN Leave(p, e.entered, "stale")
    ELSE None

Builds(p) ==
    /\ Queued(p)
    /\ prState[p] = "open"
    /\ head[p] = entries[p].head
    /\ Rev(p, entries[p].head) \notin contains

Plan ==
    LET settles == SelectSeq([i \in DOMAIN PRList |-> Settle(PRList[i])],
                             LAMBDA it : it.k # "none")
        chain   == SelectSeq(PRList, Builds)
        landing ==
            IF Len(chain) = 0 THEN <<>>
            ELSE <<[k |-> "S", exp |-> tip,
                    \* The chain's tip holds what the branch held when it was
                    \* read, plus the chain; a swap writes that value, whatever
                    \* the branch holds by then.
                    revs |-> contains \cup {Rev(q, entries[q].head) : q \in Range(chain)}]>>
                 \o [i \in DOMAIN chain |->
                       Merge(chain[i], entries[chain[i]].head, entries[chain[i]].entered)]
    IN settles \o landing

Init ==
    /\ head = [p \in PRs |-> 1]
    /\ prState = [p \in PRs |-> "open"]
    /\ mergedHead = [p \in PRs |-> 0]
    /\ entries = [p \in PRs |-> NoEntry]
    /\ nextId = 1
    /\ leftCount = [i \in 1..MaxEntries |-> 0]
    /\ contains = {}
    /\ tip = 0
    /\ pc = [r \in Runners |-> "idle"]
    /\ plan = [r \in Runners |-> <<>>]
    /\ leaves = {}

-----------------------------------------------------------------------------
(* Authors and people landing by hand. Bounded, and not fair: they may     *)
(* stop at any point, and the queue must still settle what it holds.      *)

Push(p) ==
    /\ prState[p] = "open" /\ head[p] < MaxVer
    /\ head' = [head EXCEPT ![p] = @ + 1]
    /\ UNCHANGED <<prState, mergedHead, entries, nextId, leftCount, contains, tip, pc, plan, leaves>>

\* `queue enter`: a no-op when already queued at this head.
Enter(p) ==
    /\ prState[p] = "open" /\ nextId <= MaxEntries
    /\ ~(Queued(p) /\ entries[p].head = head[p])
    /\ entries' = [entries EXCEPT ![p] = [entered |-> nextId, head |-> head[p]]]
    /\ nextId' = nextId + 1
    /\ UNCHANGED <<head, prState, mergedHead, leftCount, contains, tip, pc, plan, leaves>>

\* `queue leave`: takes the current occurrence out, by hand.
Withdraw(p) ==
    /\ Queued(p)
    /\ entries' = [entries EXCEPT ![p] = NoEntry]
    /\ leftCount' = [leftCount EXCEPT ![entries[p].entered] = @ + 1]
    /\ leaves' = leaves \cup {[named |-> entries[p].entered, removed |-> entries[p].entered,
                               why |-> "withdrawn", state |-> prState[p]]}
    /\ UNCHANGED <<head, prState, mergedHead, nextId, contains, tip, pc, plan>>

Close(p) ==
    /\ prState[p] = "open"
    /\ prState' = [prState EXCEPT ![p] = "closed"]
    /\ UNCHANGED <<head, mergedHead, entries, nextId, leftCount, contains, tip, pc, plan, leaves>>

\* `pr merge`: lands the head and records it, outside the queue.
DirectMerge(p) ==
    /\ prState[p] = "open" /\ tip < MaxTip
    /\ contains' = contains \cup {Rev(p, head[p])}
    /\ tip' = tip + 1
    /\ prState' = [prState EXCEPT ![p] = "merged"]
    /\ mergedHead' = [mergedHead EXCEPT ![p] = head[p]]
    /\ UNCHANGED <<head, entries, nextId, leftCount, pc, plan, leaves>>

\* Somebody moves the branch with unrelated work.
OtherPush ==
    /\ tip < MaxTip
    /\ tip' = tip + 1
    /\ UNCHANGED <<head, prState, mergedHead, entries, nextId, leftCount, contains, pc, plan, leaves>>

-----------------------------------------------------------------------------
(* Runners. *)

Read(r) ==
    /\ pc[r] = "idle"
    /\ pc' = [pc EXCEPT ![r] = "run"]
    /\ plan' = [plan EXCEPT ![r] = Plan]
    /\ UNCHANGED <<head, prState, mergedHead, entries, nextId, leftCount, contains, tip, leaves>>

Step(r) ==
    /\ pc[r] = "run" /\ plan[r] # <<>>
    /\ LET it == Head(plan[r])
           rest == Tail(plan[r])
       IN CASE it.k = "L" ->
                 \* leaveObserved: only the occurrence that was planned for.
                 /\ IF entries[it.p].entered = it.id
                    THEN /\ entries' = [entries EXCEPT ![it.p] = NoEntry]
                         /\ leftCount' = [leftCount EXCEPT ![it.id] = @ + 1]
                         /\ leaves' = leaves \cup {[named |-> it.id,
                                                     removed |-> entries[it.p].entered,
                                                     why |-> it.why,
                                                     state |-> prState[it.p]]}
                    ELSE UNCHANGED <<entries, leftCount, leaves>>
                 /\ plan' = [plan EXCEPT ![r] = rest]
                 /\ UNCHANGED <<prState, mergedHead, contains, tip>>
            [] it.k = "M" ->
                 \* mergeObserved: still open, still at the head that landed.
                 IF prState[it.p] = "open" /\ head[it.p] = it.h
                 THEN /\ prState' = [prState EXCEPT ![it.p] = "merged"]
                      /\ mergedHead' = [mergedHead EXCEPT ![it.p] = it.h]
                      /\ plan' = [plan EXCEPT ![r] = <<Leave(it.p, it.id, "landed")>> \o rest]
                      /\ UNCHANGED <<entries, leftCount, contains, tip, leaves>>
                 ELSE /\ plan' = [plan EXCEPT ![r] = rest]
                      /\ UNCHANGED <<prState, mergedHead, entries, leftCount, contains, tip, leaves>>
            [] it.k = "S" ->
                 \* The landing: compare-and-swap against what the plan read.
                 /\ IF tip = it.exp
                    THEN /\ contains' = it.revs
                         /\ tip' = tip + 1
                         /\ plan' = [plan EXCEPT ![r] = rest]
                    ELSE /\ plan' = [plan EXCEPT ![r] = <<>>]
                         /\ UNCHANGED <<contains, tip>>
                 /\ UNCHANGED <<prState, mergedHead, entries, leftCount, leaves>>
    /\ UNCHANGED <<head, nextId, pc>>

Done(r) ==
    /\ pc[r] = "run" /\ plan[r] = <<>>
    /\ pc' = [pc EXCEPT ![r] = "idle"]
    /\ UNCHANGED <<head, prState, mergedHead, entries, nextId, leftCount, contains, tip, plan, leaves>>

Crash(r) ==
    /\ r # Reliable /\ pc[r] = "run"
    /\ pc' = [pc EXCEPT ![r] = "idle"]
    /\ plan' = [plan EXCEPT ![r] = <<>>]
    /\ UNCHANGED <<head, prState, mergedHead, entries, nextId, leftCount, contains, tip, leaves>>

Next ==
    \/ \E p \in PRs : Push(p) \/ Enter(p) \/ Withdraw(p) \/ Close(p) \/ DirectMerge(p)
    \/ OtherPush
    \/ \E r \in Runners : Read(r) \/ Step(r) \/ Done(r) \/ Crash(r)

Spec ==
    /\ Init
    /\ [][Next]_vars
    /\ WF_vars(Read(Reliable))
    /\ WF_vars(Step(Reliable))
    /\ WF_vars(Done(Reliable))

-----------------------------------------------------------------------------
TypeOK ==
    /\ head \in [PRs -> 1..MaxVer]
    /\ prState \in [PRs -> {"open", "closed", "merged"}]
    /\ pc \in [Runners -> {"idle", "run"}]

\* A merge record never names a revision the branch does not hold.
MergedIsLanded ==
    \A p \in PRs : prState[p] = "merged" => Rev(p, mergedHead[p]) \in contains

\* A pull request is never closed as merged with later work unlanded.
MergedAtCurrentHead ==
    \A p \in PRs : prState[p] = "merged" => mergedHead[p] = head[p]

\* A leave removes the entry occurrence it was written about, never one
\* that re-entered after the pass read the queue (leaveObserved).
LeaveNamesItsEntry == \A l \in leaves : l.removed = l.named

\* `landed` is said only of a pull request the queue recorded as merged.
LandedMeansMerged == \A l \in leaves : l.why = "landed" => l.state = "merged"

\* Each entry occurrence leaves at most once.
LeftOnce == \A i \in 1..MaxEntries : leftCount[i] <= 1

\* A queued entry whose pull request is merged or closed is settled, even
\* when the pass that landed it died before saying so.
SettledWhenDone ==
    \A p \in PRs : (Queued(p) /\ prState[p] # "open") ~> ~Queued(p)

\* An open entry still at its entered head lands, unless its author moves
\* it, closes it or merges it some other way first.
CurrentEntriesLand ==
    \A p \in PRs :
        (Queued(p) /\ prState[p] = "open" /\ head[p] = entries[p].head)
            ~> (~Queued(p) \/ prState[p] # "open" \/ head[p] # entries[p].head)
=============================================================================
