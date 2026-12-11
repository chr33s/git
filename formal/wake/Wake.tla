-------------------------------- MODULE Wake --------------------------------
(***************************************************************************)
(* git+ wake dispatch (docs/agents.md §19, src/server/Wake.node.ts).       *)
(*                                                                         *)
(* A pass takes wake.cursor.json.lock with an exclusive create, reads the  *)
(* bookmark (one oid per hub ref) and each ref's tip, runs every matching  *)
(* rule for every event between them, and rewrites the whole bookmark      *)
(* file: a ref moves to the tip it read only if every command it started   *)
(* exited 0. The lock is unlinked when the pass ends, however it ends,     *)
(* unless the process itself dies; then the file stays and an operator     *)
(* has to remove it.                                                       *)
(*                                                                         *)
(* Two dispatchers share one repository:                                   *)
(*   "hook" - the serving host's post-receive wake (Wake.service/once):    *)
(*            one pass at a time in-process, a push during a pass sets a   *)
(*            single pending re-run, and any error is logged and          *)
(*            swallowed -- except lock contention, which it waits out     *)
(*            (`contentionRetry`), so a pass in another process cannot    *)
(*            strand the push that woke it.                                *)
(*   "cli"  - `git+ wake`, run by a person or a timer; contention exits 1. *)
(*                                                                         *)
(* Events are positions in a ref's append-only log, so a cursor is a      *)
(* length. Type "a" is an external event (a review); type "q" is what a    *)
(* woken `queue run` appends itself (queue.left), through the CLI chain,   *)
(* which never wakes (AfterPush.node.ts: wake off for CLI verbs).          *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    NRefs,      \* hub refs
    MaxLen,     \* longest a ref's log may grow
    MaxPush,    \* external pushes in all
    MaxFail,    \* woken commands that exit non-zero, in all
    MaxCrash,   \* dispatcher processes that die holding the lock, in all
    Manual,     \* whether anyone runs `git+ wake` at all (a person: not fair)
    Timer       \* whether something runs it periodically (fair)

Refs  == 1..NRefs
Rules == {1, 2}
Disps == {"hook", "cli"}
Idx   == 1..MaxLen

\* Rule 1: an agent, on reviews. Rule 2: `queue run`, on reviews and on the
\* queue's own records (docs/queue.md §6 wake.json).
On   == [m \in Rules |-> IF m = 1 THEN {"a"} ELSE {"a", "q"}]
QRule == 2

VARIABLES
    log,         \* [Refs -> Seq of event types]
    cursor,      \* wake.cursor.json: [Refs -> last processed position]
    lock,        \* "none" or the dispatcher whose create made the lock file
    stale,       \* the lock file's owner process is dead
    pc,          \* per dispatcher: idle | want | run | publish | release
    snapCur,     \* per dispatcher: the bookmark it read
    snapTip,     \* per dispatcher: the tips it read
    todo,        \* per dispatcher: <<ref, position, rule>> still to start
    dirty,       \* per dispatcher: refs where a command failed this pass
    pending,     \* the hook's in-memory single re-run
    ok,          \* [Refs -> [Idx -> rules that exited 0 for that event]]
    runs,        \* [Refs -> [Idx -> [Rules -> starts]]]
    pushes, fails, crashes,
    failedOn     \* history: refs on which some command ever failed

vars == <<log, cursor, lock, stale, pc, snapCur, snapTip, todo, dirty,
          pending, ok, runs, pushes, fails, crashes, failedOn>>

Holding == {"run", "publish", "release"}
Zero    == [r \in Refs |-> 0]

\* What a pass starts, read from the bookmark and the tips it took.
Work(cur, tip) ==
    UNION {IF cur[r] < i /\ i <= tip[r] /\ log[r][i] \in On[m]
           THEN {<<r, i, m>>} ELSE {} : r \in Refs, i \in Idx, m \in Rules}

\* Code order: ref, then event, then rule (Wake.node.ts:373-405).
Key(w) == (w[1] * (MaxLen + 1) + w[2]) * 3 + w[3]
First(S) == CHOOSE w \in S : \A v \in S : Key(w) <= Key(v)

Init ==
    /\ log = [r \in Refs |-> <<>>]
    /\ cursor = Zero
    /\ lock = "none"
    /\ stale = FALSE
    /\ pc = [d \in Disps |-> "idle"]
    /\ snapCur = [d \in Disps |-> Zero]
    /\ snapTip = [d \in Disps |-> Zero]
    /\ todo = [d \in Disps |-> {}]
    /\ dirty = [d \in Disps |-> {}]
    /\ pending = FALSE
    /\ ok = [r \in Refs |-> [i \in Idx |-> {}]]
    /\ runs = [r \in Refs |-> [i \in Idx |-> [m \in Rules |-> 0]]]
    /\ pushes = 0 /\ fails = 0 /\ crashes = 0
    /\ failedOn = {}

\* An external push lands an event; post-receive calls `once`.
Push(r) ==
    /\ pushes < MaxPush /\ Len(log[r]) < MaxLen
    /\ log' = [log EXCEPT ![r] = Append(@, "a")]
    /\ pushes' = pushes + 1
    /\ IF pc["hook"] = "idle"
       THEN pc' = [pc EXCEPT !["hook"] = "want"] /\ UNCHANGED pending
       ELSE pending' = TRUE /\ UNCHANGED pc
    /\ UNCHANGED <<cursor, lock, stale, snapCur, snapTip, todo, dirty, ok,
                   runs, fails, crashes, failedOn>>

\* A person or a timer runs `git+ wake`.
CliStart ==
    /\ Manual \/ Timer
    /\ pc["cli"] = "idle"
    /\ pc' = [pc EXCEPT !["cli"] = "want"]
    /\ UNCHANGED <<log, cursor, lock, stale, snapCur, snapTip, todo, dirty,
                   pending, ok, runs, pushes, fails, crashes, failedOn>>

\* After a pass, or a refused one: the hook loops while a re-run is pending
\* (Wake.node.ts:491-497); the CLI exits.
Finish(d) ==
    IF d = "hook" /\ pending
    THEN pc' = [pc EXCEPT ![d] = "want"] /\ pending' = FALSE
    ELSE pc' = [pc EXCEPT ![d] = "idle"] /\ UNCHANGED pending

\* openSync(lock, "wx"), then rules, cursors and refs (Wake.node.ts:329-370).
Acquire(d) ==
    /\ pc[d] = "want"
    /\ lock = "none"
    /\ lock' = d
    /\ pc' = [pc EXCEPT ![d] = "run"]
    /\ snapCur' = [snapCur EXCEPT ![d] = cursor]
    /\ snapTip' = [snapTip EXCEPT ![d] = [r \in Refs |-> Len(log[r])]]
    /\ todo' = [todo EXCEPT ![d] = Work(cursor, [r \in Refs |-> Len(log[r])])]
    /\ dirty' = [dirty EXCEPT ![d] = {}]
    /\ UNCHANGED <<log, cursor, stale, pending, ok, runs, pushes, fails,
                   crashes, failedOn>>

\* The lock file exists: a typed contention error. The CLI's exits 1. The
\* hook's is retried (Wake.node.ts `contentionRetry`), so the hook stays in
\* "want" until Acquire succeeds; it used to be swallowed, which stranded the
\* push until the next one (Wake.no-timer used to fail on exactly that).
Contend(d) ==
    /\ d = "cli"
    /\ pc[d] = "want"
    /\ lock # "none"
    /\ Finish(d)
    /\ UNCHANGED <<log, cursor, lock, stale, snapCur, snapTip, todo, dirty,
                   ok, runs, pushes, fails, crashes, failedOn>>

\* One woken command, to completion. It may fail; `queue run` answering a
\* review may append a queue record, which wakes nobody.
Run(d) ==
    /\ pc[d] = "run"
    /\ todo[d] # {}
    /\ LET w == First(todo[d])
           r == w[1]  i == w[2]  m == w[3]
       IN  /\ todo' = [todo EXCEPT ![d] = @ \ {w}]
           /\ runs' = [runs EXCEPT ![r][i][m] = @ + 1]
           /\ \/ /\ ok' = [ok EXCEPT ![r][i] = @ \cup {m}]
                 /\ UNCHANGED <<dirty, fails, failedOn>>
                 /\ \/ UNCHANGED log
                    \/ /\ m = QRule /\ log[r][i] = "a"
                       /\ Len(log[r]) < MaxLen
                       /\ log' = [log EXCEPT ![r] = Append(@, "q")]
              \/ /\ fails < MaxFail
                 /\ fails' = fails + 1
                 /\ dirty' = [dirty EXCEPT ![d] = @ \cup {r}]
                 /\ failedOn' = failedOn \cup {r}
                 /\ UNCHANGED <<ok, log>>
    /\ UNCHANGED <<cursor, lock, stale, pc, snapCur, snapTip, pending,
                   pushes, crashes>>

\* The bookmark: what was read, with every clean ref at the tip it read
\* (Wake.node.ts:366, 428, 443-448).
Publish(d) ==
    /\ pc[d] = "run"
    /\ todo[d] = {}
    /\ cursor' = [r \in Refs |-> IF r \in dirty[d] THEN snapCur[d][r]
                                 ELSE snapTip[d][r]]
    /\ pc' = [pc EXCEPT ![d] = "release"]
    /\ UNCHANGED <<log, lock, stale, snapCur, snapTip, todo, dirty, pending,
                   ok, runs, pushes, fails, crashes, failedOn>>

\* acquireUseRelease's release: unlinkSync(lock) (Wake.node.ts:347).
Release(d) ==
    /\ pc[d] = "release"
    /\ lock' = "none"
    /\ Finish(d)
    /\ UNCHANGED <<log, cursor, stale, snapCur, snapTip, todo, dirty, ok,
                   runs, pushes, fails, crashes, failedOn>>

\* The process dies while it holds the lock: no finalizer runs, the lock
\* file stays, the hook's in-memory re-run is gone. Dying inside
\* writeFileSync (modelled as dying on the publish step) can leave a
\* truncated bookmark, which cursorsOf reads as none at all.
Crash(d) ==
    /\ crashes < MaxCrash
    /\ pc[d] \in Holding
    /\ crashes' = crashes + 1
    /\ stale' = TRUE
    /\ pc' = [pc EXCEPT ![d] = "idle"]
    /\ todo' = [todo EXCEPT ![d] = {}]
    /\ pending' = IF d = "hook" THEN FALSE ELSE pending
    /\ IF pc[d] = "run" /\ todo[d] = {}
       THEN cursor' \in {cursor, Zero}
       ELSE UNCHANGED cursor
    /\ UNCHANGED <<log, lock, snapCur, snapTip, dirty, ok, runs, pushes,
                   fails, failedOn>>

\* An operator confirms the owner is gone and removes the lock
\* (docs/internals.md "Concurrency and lifetime").
Recover ==
    /\ stale
    /\ lock' = "none"
    /\ stale' = FALSE
    /\ UNCHANGED <<log, cursor, pc, snapCur, snapTip, todo, dirty, pending,
                   ok, runs, pushes, fails, crashes, failedOn>>

Step(d) == Acquire(d) \/ Contend(d) \/ Run(d) \/ Publish(d) \/ Release(d)

Next ==
    \/ \E r \in Refs : Push(r)
    \/ CliStart
    \/ \E d \in Disps : Step(d) \/ Crash(d)
    \/ Recover

Spec ==
    /\ Init
    /\ [][Next]_vars
    /\ \A d \in Disps : WF_vars(Step(d))
    \* The hook polls until the lock is free; a lock that keeps coming free
    \* is eventually taken.
    /\ SF_vars(Acquire("hook"))
    /\ WF_vars(Recover)
    /\ (Timer => WF_vars(CliStart))

---------------------------------------------------------------------------
TypeOK ==
    /\ \A r \in Refs : Len(log[r]) <= MaxLen /\ cursor[r] <= Len(log[r])
    /\ lock \in {"none"} \cup Disps
    /\ pc \in [Disps -> {"idle", "want"} \cup Holding]
    /\ pending \in BOOLEAN /\ stale \in BOOLEAN

\* Whoever is inside a pass holds the lock, so two never overlap and two
\* never publish a bookmark at once.
LockHeld == \A d \in Disps : pc[d] \in Holding => lock = d
OnePass  == Cardinality({d \in Disps : pc[d] \in Holding}) <= 1

\* The bookmark never passes an event some matching rule has not finished
\* successfully: a failure holds it.
Handled(r, i) == i <= Len(log[r]) /\ \A m \in Rules : log[r][i] \in On[m] => m \in ok[r][i]
CursorSound == \A r \in Refs : \A i \in 1..cursor[r] : Handled(r, i)

\* At least once, and the exact boundary of "once": a command starts twice
\* for the same event only after a failure on that same ref (which replays
\* every rule on every event since its bookmark), or after a crash.
DupOnlyAfterFault ==
    \A r \in Refs, i \in Idx, m \in Rules :
        runs[r][i][m] > 1 => (r \in failedOn \/ crashes > 0)

\* NOT a property of the code; Wake.exactly-once.fails.cfg shows the counterexample.
ExactlyOnce == \A r \in Refs, i \in Idx, m \in Rules : runs[r][i][m] <= 1

\* Every event, once it exists, is eventually handled by every rule it matches.
NoEventSkipped ==
    \A r \in Refs, i \in Idx : (i <= Len(log[r])) ~> Handled(r, i)

\* Every *pushed* event is eventually handled, with no timer: what a push
\* wakes is not stranded by a pass in another process. Records a woken
\* command appends ("q") wake nobody by design (hook-only shows that), so
\* they are left to NoEventSkipped, which needs a timer.
NoPushSkipped ==
    \A r \in Refs, i \in Idx :
        (i <= Len(log[r]) /\ log[r][i] # "q") ~> Handled(r, i)

\* Eventually every bookmark is at its tip for good: with bounded external
\* pushes, dispatching stops, so the queue records a wake starts do not
\* feed an endless cycle.
Settles == <>[](\A r \in Refs : cursor[r] = Len(log[r]))
=============================================================================
