# Hub model

These models cover a pull request's hub event DAG and the fold that turns it
into the pull request's state ([docs/hub.md §10, §16, §20, §27](../../docs/hub.md);
`src/hub/Event.ts`, `src/hub/Projection.ts`).

- `HubFold.tla` holds no state. It is the fold written as pure operators: the
  per-event step (signature and capability, then the `<<signer, id>>` slot,
  then the per-type rule), the `pr.merged` settlement that runs after the loop
  and gives a refused merge's id back, `causalWinner` for the head, the
  rule that a check start never replaces a finish, and the canonical
  `Dag.topological` order, which is Kahn's algorithm taking the lowest oid.
- `HubOrder.tla` asks whether the fold's answer depends on walk order. Every
  event is written on top of any ancestry-closed set of earlier events, which
  is exactly what some replica could hold. An auditor then folds the history in
  every linear extension of its ancestry and compares each result with the
  canonical fold. Oids can be ground, so any order is one an attacker can
  arrange.
- `HubDag.tla` covers replicas. Each one appends onto what it holds, fetches
  the others in any order, and joins. It also checks that `merged` stays
  merged as the history grows and as the clock passes membership expiries.

The fold follows the code, not just the docs. `pr.closed`/`pr.reopened` set
the state in walk order. `merged` is applied after the loop. `proposed` is
collected from accepted `pr.opened`/`pr.updated`. Expiry is judged against the
clock for every event except a tombstone (`Verify.authorize`).

## Checked properties (`HubOrder.cfg`, `HubDag.cfg`: must pass)

| property              | what it says                                                                                                                |
| --------------------- | --------------------------------------------------------------------------------------------------------------------------- |
| `MergeOrderFree`      | whether it is merged, and which merges stand or are refused, is the same in every walk order                                |
| `HeadOrderFree`       | the derived head (`causalWinner`) is the same in every walk order                                                           |
| `StateOrderFree`      | open/closed/merged is the same in every walk order (single close/reopen line)                                               |
| `LandedOrderFree`     | the recorded merge commit is the same in every walk order (one honest merge)                                                |
| `AcceptedOrderFree`   | the set of accepted events is the same in every walk order                                                                  |
| `StrayMergeRefused`   | a `pr.merged` naming a head nothing proposed is refused, in every order                                                     |
| `HonestMergeAccepted` | a `pr.merged` naming a proposed head is accepted, in every order, even when folded before the `pr.updated` that proposed it |
| `ConflictSurfaced`    | two events claiming one `<<signer, id>>` are never both accepted                                                            |
| `SlotOnlyAccepted`    | an event refused as a duplicate names a slot an accepted event holds                                                        |
| `MergedStaysMerged`   | if a merge was accepted, a close or reopen in any order leaves it merged                                                    |
| `SameEventsSameView`  | replicas holding the same events project the same state                                                                     |
| `Converge`            | with fair sync, every replica comes to hold every event (liveness)                                                          |
| `MergedTerminal`      | a replica's `merged` never becomes anything else as it writes or syncs (action property)                                    |

`HubOrder.cfg` writes `pr.opened`, `pr.updated`, an honest `pr.merged`, a
stray `pr.merged`, `pr.closed` and `pr.reopened` in every causal shape. It
generates 31,668 states (21,439 distinct, depth 14). `HubDag.cfg` runs three
replicas over the same events: 1,950,832 states (479,572 distinct, depth 15),
about 20 seconds.

## Fixed, now checked (must pass)

These five configs failed against the code as it was, and pass now.

| config                | property          | what used to happen, and the fix                                                                                                                           |
| --------------------- | ----------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `HubDag.expiry.cfg`   | `MergedTerminal`  | an expired proposer or merger turned a merged pull request back to `open`. Merges are now settled a second time with signers judged as of when they signed |
| `HubDag.redact.cfg`   | `MergedTerminal`  | redacting the `pr.updated` that proposed the merged head did the same. A redacted event beneath the merge now stands in for the proposal                   |
| `HubOrder.close.cfg`  | `StateOrderFree`  | a concurrent `pr.closed` and `pr.reopened` were decided by commit oid. Now by §16's rule: causally latest, greatest event id                               |
| `HubOrder.checks.cfg` | `CheckOrderFree`  | of two concurrent results for one check, the one walked last won. Now §16's rule, and a start still never replaces a finish                                |
| `HubOrder.landed.cfg` | `LandedOrderFree` | of two accepted merges, `mergeCommit` was the one walked last. Now §16's rule                                                                              |

`HubDag` writes the honest merge `m` only once its writer holds the
`pr.updated` it merges, as a real merger does. A merge written before the
proposal it names, whose proposal is then redacted, is not covered.

## Documented gaps (`*.fails.cfg`: must fail)

Both fail today. If one starts passing, the code changed and this table is
out of date. Each only harms the signer who reused their own event id.

| config                          | violated           | what happens                                                                                                                                             |
| ------------------------------- | ------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `HubOrder.equivocate.fails.cfg` | `MergeOrderFree`   | the author signs two `pr.updated` under one id. Walk order picks which one is refused, and with it whether an honest merge stands                        |
| `HubOrder.slot.fails.cfg`       | `SlotOnlyAccepted` | a stray merge holds its `<<signer, id>>` slot through the loop, so a same-id event folded after it is refused, and the slot is then given back to nobody |

Mutation check: with `SettleLate = FALSE`, `pr.merged` is judged in place
instead of after the loop. `HubOrder.cfg` then fails `MergeOrderFree`: a merge
concurrent with the `pr.updated` it names is folded first and refused.

## Model limit

Authorization is a fixed table (A opens and updates, M merges, C checks, R
redacts). There is exactly one opening, so the contested-opening descent
ranking, the trust floor and trust-head monotonicity, and the trust log are not
modelled. Expiry is the only way authorization changes. Join commits are left
out because only the order among events affects the fold: a join nothing was
appended to is a sink, and one that something was appended to is part of that
event's fixed ancestry. Replayed copies of an event (same signed bytes, a
new commit) are not modelled. Reviews,
threads and redaction's two-pass settlement are not modelled either. Each
configuration writes at most six events, because the number of causal shapes
grows too fast beyond that.

Run it from the repository root:

```sh
npm run verify:formal -- hub
```

Or run one module directly: `cd formal/hub && ../../node_modules/.bin/everystate -workers auto HubOrder.tla`.
