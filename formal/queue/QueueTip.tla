------------------------------ MODULE QueueTip ------------------------------
(***************************************************************************)
(* The merge queue under queueChecks: "tip" (docs/queue.md §6.1).          *)
(*                                                                         *)
(* Runners read the refs, decide, and commit later, so a decision can be   *)
(* made on a stale view; a runner may also die between the two. Landing   *)
(* is a compare-and-swap on the branch, and nothing else is guarded —      *)
(* exactly as in src/cli/queue.ts. CI tests only what is published, and a  *)
(* result is bound to the exact composition it ran on, which is what a     *)
(* candidate's deterministic object id buys the real system: the sequence  *)
(* of pull requests on top of the root stands in for that id here.         *)
(*                                                                         *)
(* A composition fails exactly when it contains a bad pull request. That   *)
(* is the model's one simplification: interaction failures (two changes   *)
(* each fine alone) are not modelled, and under them the culprit the      *)
(* search names is "the change that broke this combination", which is      *)
(* what the real eviction says.                                            *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS PRs, Runners, Reliable

ASSUME Reliable \in Runners

VARIABLES
    bad,        \* which pull requests break any composition containing them
    pool,       \* not yet entered
    queue,      \* entered, in order
    branch,     \* what the target holds, as the pull requests landed on it
    evicted,    \* left as failed
    tested,     \* <<composition, verdict>> pairs CI has reported
    published,  \* compositions whose candidate branch exists for CI
    pc,         \* per runner: "idle" or "read"
    snap        \* per runner: what it read

vars == <<bad, pool, queue, branch, evicted, tested, published, pc, snap>>

Range(s) == {s[i] : i \in DOMAIN s}
Without(s, S) == SelectSeq(s, LAMBDA x : x \notin S)
Max(S) == CHOOSE x \in S : \A y \in S : y <= x
Min(S) == CHOOSE x \in S : \A y \in S : x <= y

Status(c, T) ==
    IF \E t \in T : t[1] = c THEN (CHOOSE t \in T : t[1] = c)[2] ELSE "pending"

(* One pass's decision from what it read: land the highest green step,    *)
(* else bisect between the highest green and the lowest red, else ask     *)
(* about the top. The real pass also evicts in the pass that lands; here  *)
(* that is the next pass, which is the same outcome a step later.         *)
Decision(b, q, T) ==
    LET n      == Len(q)
        chain  == [i \in 1..n |-> b \o SubSeq(q, 1, i)]
        greens == {i \in 1..n : Status(chain[i], T) = "green"}
        reds   == {i \in 1..n : Status(chain[i], T) = "red"}
    IN  IF n = 0 THEN [kind |-> "none"]
        ELSE IF greens # {} THEN [kind |-> "land", at |-> Max(greens), chain |-> chain[Max(greens)]]
        ELSE IF reds = {} THEN [kind |-> "probe", at |-> n, chain |-> chain[n]]
        ELSE LET r == Min(reds)
                 g == IF \E i \in greens : i < r THEN Max({i \in greens : i < r}) ELSE 0
             IN  IF r = g + 1 THEN [kind |-> "evict", at |-> r, pr |-> q[r]]
                 ELSE [kind |-> "probe", at |-> (g + r) \div 2, chain |-> chain[(g + r) \div 2]]

Init ==
    /\ bad \in SUBSET PRs
    /\ pool = PRs
    /\ queue = <<>>
    /\ branch = <<>>
    /\ evicted = {}
    /\ tested = {}
    /\ published = {}
    /\ pc = [r \in Runners |-> "idle"]
    /\ snap = [r \in Runners |-> [b |-> <<>>, q |-> <<>>, t |-> {}]]

Enter(p) ==
    /\ p \in pool
    /\ pool' = pool \ {p}
    /\ queue' = Append(queue, p)
    /\ UNCHANGED <<bad, branch, evicted, tested, published, pc, snap>>

CI(c) ==
    /\ c \in published
    /\ ~\E t \in tested : t[1] = c
    /\ tested' = tested \cup {<<c, IF Range(c) \cap bad = {} THEN "green" ELSE "red">>}
    /\ UNCHANGED <<bad, pool, queue, branch, evicted, published, pc, snap>>

Read(r) ==
    /\ pc[r] = "idle"
    /\ pc' = [pc EXCEPT ![r] = "read"]
    /\ snap' = [snap EXCEPT ![r] = [b |-> branch, q |-> queue, t |-> tested]]
    /\ UNCHANGED <<bad, pool, queue, branch, evicted, tested, published>>

Commit(r) ==
    /\ pc[r] = "read"
    /\ pc' = [pc EXCEPT ![r] = "idle"]
    /\ LET d == Decision(snap[r].b, snap[r].q, snap[r].t) IN
       CASE d.kind = "land" ->
              \* The swap: only onto what the judgement was made against.
              IF branch = snap[r].b
              THEN /\ branch' = d.chain
                   /\ queue' = Without(queue, Range(SubSeq(snap[r].q, 1, d.at)))
                   /\ UNCHANGED <<evicted, published>>
              ELSE UNCHANGED <<branch, queue, evicted, published>>
         [] d.kind = "evict" ->
              \* Conditional on the entry still being queued, as leaveObserved is.
              IF d.pr \in Range(queue)
              THEN /\ queue' = Without(queue, {d.pr})
                   /\ evicted' = evicted \cup {d.pr}
                   /\ UNCHANGED <<branch, published>>
              ELSE UNCHANGED <<branch, queue, evicted, published>>
         [] d.kind = "probe" ->
              /\ published' = published \cup {d.chain}
              /\ UNCHANGED <<branch, queue, evicted>>
         [] OTHER -> UNCHANGED <<branch, queue, evicted, published>>
    /\ UNCHANGED <<bad, pool, tested, snap>>

\* A runner that dies between reading and committing; any but the one
\* relied on for progress.
Crash(r) ==
    /\ r # Reliable
    /\ pc[r] = "read"
    /\ pc' = [pc EXCEPT ![r] = "idle"]
    /\ UNCHANGED <<bad, pool, queue, branch, evicted, tested, published, snap>>

Next ==
    \/ \E p \in PRs : Enter(p)
    \/ \E c \in published : CI(c)
    \/ \E r \in Runners : Read(r) \/ Commit(r) \/ Crash(r)

Spec ==
    /\ Init
    /\ [][Next]_vars
    /\ WF_vars(\E p \in PRs : Enter(p))
    /\ WF_vars(\E c \in published : CI(c))
    /\ WF_vars(Read(Reliable))
    /\ WF_vars(Commit(Reliable))

---------------------------------------------------------------------------
TypeOK ==
    /\ queue \in Seq(PRs)
    /\ branch \in Seq(PRs)
    /\ evicted \subseteq PRs
    /\ pc \in [Runners -> {"idle", "read"}]

\* Nothing that breaks the build reaches the branch.
NoBadLands == Range(branch) \cap bad = {}

\* Nothing that did not break it is ever blamed for it.
NoGoodEvicted == evicted \subseteq bad

\* The branch only ever holds a composition CI reported green.
LandsOnlyTested == branch = <<>> \/ <<branch, "green">> \in tested

\* Each pull request is settled at most once.
SettledOnce ==
    /\ Range(branch) \cap evicted = {}
    /\ Len(branch) = Cardinality(Range(branch))

\* Every pull request is eventually landed or evicted.
AllSettle == <>[](\A p \in PRs : p \in Range(branch) \cup evicted)
=============================================================================
