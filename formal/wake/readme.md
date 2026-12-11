# Wake model

`Wake.tla` models `git+ wake` dispatch
([docs/agents.md §19](../../docs/agents.md), `src/server/Wake.node.ts`). A
pass takes `wake.cursor.json.lock` with an exclusive create, reads the
bookmark and every hub ref's tip, runs each matching rule for each event in
between, and rewrites the bookmark. A ref advances to the tip it read only if
every command it started exited 0. Two dispatchers share the repository: the
serving host's post-receive hook (`serve --wake`), which runs one pass at a
time in-process, remembers a single re-run, and swallows every error; and
`git+ wake`, run by a person or a timer. Commands can fail, a dispatcher can
die holding the lock, and an operator removes a stale lock once its owner is
gone. A woken `queue run` can append a queue record, which wakes nobody
(CLI verbs run with wake off).

Checked by `Wake.cfg` (2 refs, 2 pushes, 1 failure, 1 crash, a timer):

| property            | what it says                                                                      |
| ------------------- | --------------------------------------------------------------------------------- |
| `LockHeld`          | whoever is inside a pass holds the lock                                           |
| `OnePass`           | two dispatchers are never in a pass at once, so two never publish a bookmark      |
| `CursorSound`       | the bookmark never passes an event a matching rule has not finished successfully  |
| `DupOnlyAfterFault` | a command starts twice for one event only after a failure on that ref, or a crash |
| `NoEventSkipped`    | every event is eventually handled by every rule it matches                        |
| `Settles`           | eventually every bookmark sits at its tip for good: no endless dispatch cycle     |

The other configurations are expected to fail, and each failure is the point:

| config                        | result                    | what it shows                                                                                                                                |
| ----------------------------- | ------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------- |
| `Wake.exactly-once.fails.cfg` | `ExactlyOnce` violated    | delivery is at least once. One rule fails, the bookmark holds, and the next pass starts the rules that succeeded again                       |
| `Wake.hook-only.fails.cfg`    | `NoEventSkipped` violated | with only the hook, a queue record a woken `queue run` appends is after the tip that pass read, and nothing wakes for it until the next push |

`Wake.no-timer.cfg` (a hook and a person, no timer) must pass `NoPushSkipped`:
every pushed event is eventually dispatched. It used to fail. A push landing
while `git+ wake` held the lock got a contention error the hook swallowed, and
the CLI's bookmark stopped at the tip it read, so the event waited for the next
push. The hook now waits out the lock (`Wake.contentionRetry`).

So `NoEventSkipped`, which also covers records a woken command appends, holds
only if something runs `git+ wake` periodically
(fairness on the timer) and an operator eventually clears a stale lock.
`serve --wake` alone gives "eventually, if anybody pushes again".

Liveness also assumes an operator eventually removes a stale lock (fairness on
`Recover`), and `Recover` is guarded by the owner really being dead. Remove
that guard and `LockHeld` fails: the operator's check is the only thing
standing between a stale lock and two passes.

Model limit: rule matching is two fixed rules over two event types. Woken
commands are atomic. A crash in the middle of `writeFileSync` is modelled as a
bookmark that is either intact or unreadable, and unreadable reads as empty
(a full replay). Not modelled: dry runs (they take no lock and write nothing),
an operator rewinding the bookmark, unreadable events (stepped over by
design), walk failures (same as a command failure), and an application-level
cycle where a woken command pushes, through a server with `--wake`, an event
its own rule answers. Only queue-style appends that wake nobody are
modelled, and each one only answers an external event, the way `queue run`
with nothing to do appends nothing (docs/queue.md §6). Interruption on host
shutdown releases the lock, so it is a pass that ends early and not a crash.

Run it from this directory:

```sh
../../node_modules/.bin/everystate -workers auto Wake.tla
../../node_modules/.bin/everystate -workers auto -config Wake.no-timer.cfg Wake.tla   # exit 0
```

`Wake.cfg`: 1,252,833 states generated, 580,647 distinct, depth 57, no
error, about 10 s.
