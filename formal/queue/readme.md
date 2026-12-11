# Queue model

`QueueTip.tla` models the merge queue under `queueChecks: "tip"`
([docs/queue.md §6.1](../../docs/queue.md)). Runners read state, decide, and
commit later, so they can act on a stale view; a runner can die in between.
Landing is a compare-and-swap on the branch. CI tests only published
candidates.

Checked properties:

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

Run it from the repository root:

```sh
npm run verify:formal
```

That uses [everystate](https://github.com/mattzcarey/everystate), a
TLC-compatible checker pinned in `devDependencies`, so no Java is needed. On
this model it reports the same result as TLC 1.7.4: 2,431,324 states
generated, 779,420 distinct, depth 32, no error. TLC itself still works:
`java -cp tla2tools.jar tlc2.TLC -workers auto QueueTip`.

CI runs the same script in `.github/workflows/formal.yml` whenever this model
or the queue code changes.
