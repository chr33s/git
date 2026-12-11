# Trust model

`TrustBound.tla` models membership revocation racing the push path, together
with the trust-staleness bound `maxTrustAgeSeconds`
([docs/hub.md §9 Checkpoints](../../docs/hub.md), the boundary paragraph of
§12, §23 and §26).

The model has one host that judges pushes against the trust log it holds. That
log can lag the origin's: a revocation made at the origin reaches the host
either through replication, which passes no boundary, or inside a checkpoint
that the admin pushes. A push takes two steps, as on both hosts. The guard
(`Auth.guard`) runs outside the per-repository serialization. The boundary
(`Policy.gate`, then `Repository.receive`) runs inside it as one step.
Revocations, replication, checkpoints and rules changes can all land between
the two.

What the boundary does, taken from `src/server/Policy.ts`:

- It judges against the log as it stands now. `membership` re-folds when the
  head has moved since the guard ran, and `standing` re-asks every capability
  the guard granted.
- `signedByRevoked` refuses a pull-request event whose signer is revoked now.
- `authorizes` counts approvals under the current trust. A default revocation
  is forward-only, so an approval accepted before it still counts. An approval
  from a key revoked as compromised does not count, and neither does the
  author's own approval.
- While the bound is on, `Verify.fresh` must hold for every ref
  `boundApplies` to, which is every ref except `refs/meta/policy` and
  `refs/meta/trust/log`.
- Every ref costs `source.push`. The rules ref also costs `policy.write`, and
  the trust log also costs some `member.*` capability. `repo.admin` implies
  every capability.

Members:

| member     | role                                                                     |
| ---------- | ------------------------------------------------------------------------ |
| `Admin`    | holds `repo.admin` and is never revoked; this is the legitimate holder   |
| `Reviewer` | holds `source.push`, `hub.approve` and `member.invite`                   |
| `Writer`   | holds `source.push` and `policy.write`, and is the pull request's author |

Refs: the pull request, the protected `main`, an unprotected `dev`, the rules
file and the trust log.

Checked properties (`TrustBound.cfg`):

| property                     | what it says                                                                                                                                                           |
| ---------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `NoRevokedWriter`            | a key whose revocation the host holds when the boundary runs moves no ref, whatever the guard saw                                                                      |
| `NoRevokedApproval`          | a protected branch moves only on an approval that is not the author's, was accepted before its signer's revocation reached the host, and is not from a compromised key |
| `StaleRefused`               | while the bound is on, a ref it applies to moves only on a fresh view                                                                                                  |
| `RevocationBounded`          | while the bound is on, a key the origin revoked more than `bound` ago moves no ref the bound applies to, however far behind the host is                                |
| `ExemptChargesOwnCapability` | each exempt ref is still charged its own capability, and only an unrevoked writer can use it                                                                           |
| `NoOneWayDoor`               | in every reachable state, the admin can push a checkpoint and rewrite the rules                                                                                        |
| `Recoverable`                | the repository is always writable again eventually (`~Writable ~> Writable`, with weak fairness on the admin's checkpoint)                                             |

The write properties are action properties. Each is checked against the true
state at the step where the write lands, not against the view the boundary
used to judge it.

`ExemptionsOpenNothing` is now in `TrustBound.cfg` as well. It failed against
the code as it was, and the rest of this section is that finding. The fix in
`src/server/Policy.ts` (`boundApplies`) exempts the two refs for `repo.admin`
holders only, the people who can checkpoint, and the model's `BoundApplies`
matches it.

The property that used to fail (was `TrustBound.exemption.fails.cfg`):

| property                | what it would say                                                                                                   |
| ----------------------- | ------------------------------------------------------------------------------------------------------------------- |
| `ExemptionsOpenNothing` | while the bound is on, a key the origin revoked more than `bound` ago moves no ref at all, the exempt refs included |

The code did not have this property. The exemption covered whole refs, and the
capability it still charges is judged against the stale view that the bound
exists to distrust. Two traces show the gap:

- **Rules file.** `Writer` (`policy.write`) is revoked at the origin at t=0,
  and the host never receives the revocation. At t=2 the bound has expired and
  the host holds no checkpoint, so a push to `main` would be refused. But
  `Writer` can push `refs/meta/policy` because that ref is exempt. That push
  sets `maxTrustAgeSeconds: 0` and drops the protection on `main`, and
  `Writer`'s next push to `main` is accepted. Together the two pushes defeat
  the bound entirely.
- **Trust log.** `Reviewer` (`member.invite`) is revoked at the origin and the
  revocation is withheld in the same way. `Reviewer` can still append trust
  records such as grants after the bound has expired. hub.md §9 lists trust
  changes among the operations the bound exists to protect.

The exemption is what keeps the bound from being a one-way door, and the
admin's checkpoint is enough for that: `NoOneWayDoor` and `Recoverable` only
need the admin to be able to push a checkpoint. Exempting a policy write by a
key that does not hold `repo.admin`, or a trust record that is not a
checkpoint, widens who can get past a withheld revocation. It does not add any
recovery path the checkpoint does not already provide.

Model limit: the model has one clock, with no skew and no forward-dated
checkpoints. Checkpoints are made only by the honest admin, whose copy of the
log is the origin's, so a checkpoint carries every origin revocation made
before it. The admin is never revoked: an admin whose own revocation is
withheld can always checkpoint past the bound, and that limit comes from the
design, not from this model. Each key is revoked at most once, and re-grants,
expiry, delegated credentials and foreign identity views are not modelled.
Each push names one ref, and its signer is also the account that pushes it.
There is one pull request, approvals are a set of signers, and checks and
threads are not modelled. Policy-file parse failures (`repairable`) are not
modelled. `Bound = 1` and `MaxClock = 2` are the smallest values that can
express "revoked more than `bound` ago".

Mutation checks, run on scratch copies of the model:

- With the boundary judging by the guard's view (`View(k) == snap[k]`),
  `NoRevokedWriter` fails. In that trace, the origin revokes `Reviewer`, the
  guard admits an approval, replication then delivers the revocation, and the
  boundary accepts the approval anyway. `NoRevokedApproval` also fails. That
  trace continues: `Writer`'s guard runs, the late approval lands, and `main`
  moves on it. This is the window described in hub.md §12.
- With no exempt refs (`Exempt == {}`), `NoOneWayDoor` fails in the initial
  state. With the bound on and no checkpoint yet, neither the checkpoint nor
  the rules push can land.

Run it from the repository root:

```sh
npm run verify:formal -- trust
```

On this model everystate reports 23,793,445 states generated, 2,712,077
distinct, depth 14, no error, in about 20–35 s.
