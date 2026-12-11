# Task claim model

`TaskClaim.tla` models task claims ([docs/agents.md §20](../../docs/agents.md),
[docs/cli.md §5.1](../../docs/cli.md)): advisory leases on a task's
append-only event DAG, replicated by DAG join
([docs/hub.md §16](../../docs/hub.md)). It follows the code rather than the
prose:

- **Order.** `Dag.topological` (`src/git/Dag.ts`): parents first, concurrent
  events by smallest commit OID. An OID is a hash, so each event's OID rank is
  chosen freely and every tiebreak is explored.
- **Fold.** `Task.project` (`src/hub/Task.ts:525`): a `task.claimed` takes the
  slot if the current claim is not live; a `task.released` clears it only when
  signed by the current claim's signer; `task.closed` and `task.reopened` count
  only from the opener, and a close clears the claim. "Live" means
  `expiresAt > now`, where `now` is the reader's clock. Every claim in the fold
  is judged at that clock, not at the `issuedAt` of the claim being folded.
- **CLI claim** (`src/cli/task.ts:110`): read the projection and refuse if the
  task is closed or claimed, then append, then re-read. If the new commit is
  not the winner, the CLI reports "did not acquire" and the agent backs off. The
  read and the append are separate steps, so two honest agents can both pass
  the read.
- **Renew** is a holder appending another `task.claimed` through `Task.claim`
  or `POST /hub/events`. The CLI has no renew verb and refuses to claim a task
  that is already claimed, including one the caller holds itself.
- **Sync** is a one-way fetch plus join (set union). One global clock is used.

Constants: 2 agents, 2 replicas, `TTLs = {1, 2}`, `MaxT = 2`, at most 3 events.
`a1` is the opener.

## Checked: must hold (`TaskClaim.cfg`)

| property            | what it says                                                                                                     |
| ------------------- | ---------------------------------------------------------------------------------------------------------------- |
| `TypeOK`            | every replica's history is down-closed under parents                                                             |
| `Converge`          | two replicas holding the same history agree on the holder and on closed, whatever order events arrived in        |
| `WinnerLive`        | the winning claim, if there is one, is a single unexpired `task.claimed`, with no release by its signer after it |
| `CloseOnlyByOpener` | a task reads closed only because of the opener's own `task.closed`; anyone else's close or reopen is ignored     |

`Converge` holds by construction, because the order is a function of the DAG
alone. The check makes sure the model keeps it that way: if the projection
read events in arrival order, this property would fail.

With the three properties below added, the everystate run is 20,610,603 states
generated, 10,264,331 distinct, no error, about 45 s with `-workers auto`.

Mutation checks show the model can catch real breakage:

- Honouring a close from any signer violates `CloseOnlyByOpener` in 6 states.
- Dropping the expiry test from the projection's result violates `WinnerLive`.

## Not promised (expected counterexamples)

**Two holders until join** (`TaskClaim.split.fails.cfg`, `NotBothHold`). A lease is
not a lock. Two agents on diverged replicas each read the task as available,
each claim it, and each re-read confirms the claim:

```text
1 a1 reads r1: available
2 a1 appends claim C1 on r1          r1 = {C1}  holder(r1) = a1
3 a2 reads r2: available
4 a2 appends claim C2 on r2          r2 = {C2}  holder(r2) = a2
```

Both agents believe they hold the task until the replicas join. After the join,
`Converge` picks one winner by OID, and the agent that lost learns this only
when it projects again. Nothing in the docs promises otherwise.

**Close is not terminal.** The opener's `task.reopened` undoes it. The model
includes reopen.

## Fixed, now checked

docs/agents.md says "the earliest accepted claim holds the lease, and a later
claimant sees that on projection and backs off". The fold judged whether a
claim was racing against the reader's clock (`if (!live(claim))`), so the
code broke that in three ways. `TaskClaim.cfg` now checks all three, and each
fails again if the fold goes back to the reader's clock:

| property             | what used to happen                                                                                                       |
| -------------------- | ------------------------------------------------------------------------------------------------------------------------- |
| `LostStaysLostLocal` | a claim that lost (its author told "did not acquire") took the slot once the winner's lease expired at the reader's clock |
| `RenewNotDisplaced`  | that lost claim displaced a holder who had renewed in time                                                                |
| `ClosedHasNoHolder`  | a claim made while the task was closed became the holder when the opener reopened it                                      |

The fix in `src/hub/Task.ts`: a claim is judged at the time it was made (its
`issuedAt`, capped at the reader's clock); the holder claiming again while it
holds is a renewal; and a claim on a closed task is ignored.

`LostStaysLost` without the local restriction is not promised:
`TaskClaim.reopen.fails.cfg` shows a claim made against a closed view landing
after a reopen that was concurrent on another replica. Like two holders before
a join, that is divergence.

## Model limit

- One global clock; clock skew between replicas and agents is not modelled.
- `task.opened` is implicit and shared, so the first events hang off it.
- Join commits are treated as transparent. They have OIDs that sit in Kahn's
  ready set, but two converged replicas hold the same DAG.
- Releases come only from the current holder. Anybody else's release is
  ignored by the fold, which `WinnerLive` already covers.
- All agents are honest. Unsigned records, redaction and reparenting are not
  modelled.

## Run

```sh
cd formal/task
../../node_modules/.bin/everystate -workers auto TaskClaim.tla           # exit 0
../../node_modules/.bin/everystate -config TaskClaim.split.fails.cfg TaskClaim.tla   # NotBothHold violated
```

The alternate configs are expected to fail and exit 12.
`npm run verify:formal` does not run this model.
