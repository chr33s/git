# Queue models

Two models of the merge queue ([docs/queue.md](../../docs/queue.md)). In both,
runners read state, decide, and write later, so they can act on a stale view,
and any runner but one can die between two writes. Landing is a
compare-and-swap on the branch.

## `QueueTip` — finding the failing change

The search under `queueChecks: "tip"` (§6.1). CI tests only published
candidates, and a result is bound to the exact composition it ran on.

| property          | what it says                                           |
| ----------------- | ------------------------------------------------------ |
| `NoBadLands`      | no breaking pull request ever reaches the branch       |
| `NoGoodEvicted`   | only a breaking pull request is ever evicted as failed |
| `LandsOnlyTested` | the branch only holds a composition CI reported green  |
| `SettledOnce`     | nothing lands twice, or lands and is evicted           |
| `AllSettle`       | every pull request eventually lands or is evicted      |

Model limit: a composition fails exactly when it contains a bad pull request.
Interaction failures, where two changes pass alone but fail together, are not
modelled.

## `QueuePass` — one pass and the records it writes

`queue run` as `src/cli/queue.ts` implements it: settle each entry (closed,
head moved, already landed, merged elsewhere), build the chain, swap the
branch, then write `pr.merged` and `queue.left` per step. A pass's writes
happen one at a time and a runner can crash between any two. Authors push new
heads, enter, withdraw and close; people merge by hand and push unrelated work.

| property              | what it says                                                                 |
| --------------------- | ---------------------------------------------------------------------------- |
| `MergedIsLanded`      | a `pr.merged` record never names a revision the branch does not hold         |
| `MergedAtCurrentHead` | a pull request is never recorded merged with later work unlanded             |
| `LeaveNamesItsEntry`  | a `queue.left` removes the occurrence it names, never a later re-entry       |
| `LandedMeansMerged`   | `landed` is said only of a pull request recorded as merged                   |
| `LeftOnce`            | each entry occurrence leaves at most once                                    |
| `SettledWhenDone`     | a queued entry whose pull request is merged or closed is eventually settled  |
| `CurrentEntriesLand`  | an open entry at its entered head lands unless its author moves or closes it |

Each guard was checked by removing it and confirming a property fails: the
head re-check in `mergeObserved` (`MergedAtCurrentHead`), the occurrence check
in `leaveObserved` (`LeftOnce`), leaving only after a merge record was written
(`LandedMeansMerged`), the recovery of a landing whose records were lost
(`CurrentEntriesLand`), and the branch compare-and-swap (`MergedIsLanded`).

Model limit: required checks are taken as passing, so eviction is left to
`QueueTip`. Stacks, retries and candidate-branch cleanup are not modelled.

## Running

From the repository root:

```sh
npm run verify:formal          # every model under formal/
npm run verify:formal -- queue # just these
```

That uses [everystate](https://github.com/mattzcarey/everystate), a
TLC-compatible checker pinned in `devDependencies`, so no Java is needed. On
`QueueTip` it reports the same result as TLC 1.7.4: 2,431,324 states
generated, 779,420 distinct, depth 32, no error. TLC itself still works:
`java -cp tla2tools.jar tlc2.TLC -workers auto QueueTip`.

CI runs the same script in `.github/workflows/formal.yml`.
