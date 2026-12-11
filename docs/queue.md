# Git-Native Merge Queue

**Status:** Implemented
**Scope:** composes with [hub.md](hub.md) (§11, §16, §26) and [agents.md](agents.md) (§19–§20).
**Queue namespace:** `refs/hub/queue/*`
**Capability:** `hub.queue`

## 1. The problem: the serialization tax

The boundary's rule for a protected branch is exactly right and exactly
serial. A branch advances by **pushing the approved revision onto it, and
by nothing else** (hub.md §11): approvals name the exact head, checks bind
to the exact revision, and the advance is compare-and-swap against the
value the rules were judged on. What lands is literally the reviewed
bytes. Nothing stale, wrapped or untested can arrive.

Under contention that safety has a cost with a shape. When the target
moves, every open pull request behind it stops being a fast-forward; each
must rebase, which is a `pr.updated`, which stales its approvals and its
checks — by design (hub.md §18). With N approved pull requests racing one
branch, each landing forces a re-review-and-re-test cycle on the rest:
O(N²) review work for O(N) changes, and an agent fleet reaches N faster
than a human team ever did. Worse, the failure the serial rule cannot see
is the one that needs no race at all: two changes each green on their own
base can be wrong **together** — a rename on one side, a new caller on the
other — and textual mergeability says nothing about it. The only evidence
that composed changes work is a test run on the composed result.

What is missing is not safety but throughput: a way to test _this exact
combination_ of approved revisions once, and land the whole combination
in one swap — without trusting whoever built it.

## 2. Design principle: a member, not a service

Every forge builds this as a privileged service that owns the branch.
That is the wrong shape here twice over: the host does not execute CI
(hub.md §19) and does not hold authority — the repository does. So the
queue is **a member**: an ordinary agent holding ordinary capabilities,
coordinating through signed events, whose output the policy boundary can
verify without trusting its author.

The split follows the one the design already uses everywhere:

```text
enforcement    the policy boundary — one new way to satisfy the
               rules a protected branch already has, checkable by
               every replica from refs alone
coordination   signed queue events — advisory, like task claims:
               they order honest agents and restrain nobody
```

The consequences fall out. Any member holding the capabilities can run
the queue. Two running at once are safe, because landing is
compare-and-swap. Zero running degrades to exactly today's behavior —
the direct push of an approved head remains valid, and is the queue of
depth zero. And a malicious queue holder can land nothing the boundary
would not have accepted from anyone, because the boundary verifies the
candidate rather than the builder.

## 3. The verified candidate

The mechanism is one new judgement at the boundary. Hub.md §11 refuses
merge commits on protected branches because _"a merge's tree is
unconstrained — a merge commit that merely names an approved head as a
parent proves nothing about content."_ The answer is not to trust the
merge; it is to **constrain the tree**.

`mergeTrees` (`src/git/Merge.ts`) is deterministic and pure — the same
three-way decision `Repository.merge` and `Rebase.replayTree` already
share, byte-identical on every replica. That makes "is this commit
exactly the merge of an approved revision onto the target?" a question
the boundary can answer itself, with no worktree and no trust in whoever
built the commit.

### Candidate chains

A push to a protected branch proposes new value `C_k`. Walk first
parents from `C_k` back to a commit the branch already holds — call it
`C_0`, the current tip. The push is a **candidate chain** when every step
`C_i` (1 ≤ i ≤ k) satisfies:

```text
1. C_i is a merge commit with exactly the parents
   [C_{i-1}, H_i], in that order

2. H_i is the current head of an open pull request PR_i
   whose base is this branch (the same fold that judges a
   direct push — hub.md §26)

3. tree(C_i) is exactly the tree Repository.mergeTree
   produces for (C_{i-1}, H_i), and that merge is
   conflict-free

4. PR_i satisfies every rule the branch requires —
   requiredApprovals of H_i for this base, resolved
   threads, requirePullRequest — exactly as today, judged
   against H_i

5. requiredChecks name C_i itself: a valid check.completed
   with head = C_i, from a signer holding hub.check:<name>,
   for every required name
```

Rule 5 has a second reading, chosen per branch. Under `queueChecks:
"tip"` the required checks are asked only of the step a push lands — the
chain's top, `C_k` — and the steps beneath it are held to rules 1–4 alone.
A green run on `C_k` is a run on everything under it, since `C_k` contains
every step, so the combination being landed is still exactly the
combination that was tested; what is given up is that each intermediate
first-parent commit was tested on its own, which matters to someone
bisecting the branch's history later and to nobody landing it now. The
default, `"each"`, keeps rule 5 as written. See §6.1 for what the runner
does with the cheaper reading.

Rule 3 is the load-bearing one: the candidate's content is a pure
function of `(C_{i-1}, H_i)`, so the tree cannot smuggle anything a
review did not cover beyond the composition itself. Rule 5 is what makes
the composition safe: the semantic conflicts rule 3 cannot see are
exactly what a test run on `C_i` exists to catch — the checks that count
are on the **candidate**, never on the pull request's own head. Rule 4
keeps the review meaning what hub.md §18 says it means: an approval of
`H_i` for this base, staled by retargeting and by head movement, with
self-approval excluded as always.

What the five rules constrain is a candidate's **content and ancestry**,
and not its commit header. The message, author and committer are
whatever the builder wrote, exactly as they are on any merge commit a
member makes on a branch of their own. That is deliberate rather than an
oversight: they are not code, nothing downstream reads them — a
repository that requires provenance takes no candidates at all, for
reasons below — and pinning them would bake one builder's conventions
into the boundary, which is precisely what would stop somebody
hand-building a candidate and landing it with no queue running.

Rule 3 names one function rather than a definition of merging, and that
is the point: the builder and the verifier both call
`Repository.mergeTree`, so they agree about the base and about the merge
by construction rather than by two implementations happening to match.
An earlier draft of this proposal refused a step with several merge bases,
reasoning that recursive-merge virtual ancestors would put an iterated
computation on the synchronous push path. That guard turned out to guard
nothing here: this codebase's `mergeBase` builds no virtual ancestor — it
picks one best common ancestor by a deterministic walk — so a step with
several bases costs exactly what any other step costs, and both sides pick
the same one. Where a replica cannot read the objects the walk needs, it
computes a different tree or none, and both readings are a refusal.

The chain lands with one `RefStore.apply`, `expected = C_0` — the same
compare-and-swap discipline as everything else (hub.md §26). If the
target moved since the chain was built, the swap fails and the queue
rebuilds; nothing stale can land, no matter how fast the queue moves.

### What lands, and what the record says

After the swap, the queue agent appends `pr.merged` to each `PR_i`,
naming `H_i` — a revision the pull request actually proposed, which is
what hub.md §10 requires of a merged event; the branch holds `C_i`, whose
second parent _is_ `H_i`, so ancestry tells the truth without any new
event shape.

Candidates are merge commits, not rebases, and that is a decision rather
than a default: a rebase re-authors every commit, which breaks the
commit signatures Part I of agents.md establishes and orphans the
`Session` trailers that `requireProvenance` verifies. A merge candidate
carries the signed originals intact. Operators who want linear history
are choosing rewritten authorship; that trade is theirs, and a
rebase-candidate mode is deferred until someone wants it enough to argue
the signature loss.

A candidate is also a commit **the runner makes**, and that puts it at
odds with `requireProvenance`, which is a rule about every commit a push
introduces. An earlier draft of this proposal said integration would
arrive with provenance of its own, the candidate being made inside the
runner's session. Building it showed why that is not free: a candidate's
object id must be a pure function of what it merges, or a check recorded
against one pass's candidate names nothing the next pass holds and the
queue can never land at all — so the trailer cannot carry a session id
chosen per run, and a stable one means either a session ref per batch or
one session growing without bound. Both are ceilings, not details. So the
two are **not usable together** for now: `queue run` refuses a target
whose rules require provenance, naming the reason, rather than building
candidates every wake that the boundary will always refuse. Landing pull
requests directly still works there, which is what such a repository was
doing anyway.

### Cost and its ceiling

Verification per step is one merge-base walk and one `mergeTrees`
recompute, on the synchronous receive-pack path — so it is bounded the
way every fold is bounded (hub.md §23). `queueDepth` caps the chain; a
push whose first-parent walk exceeds it is refused as a candidate before
any merge is recomputed, and the cheap `proposes` pre-filter that
already spares the boundary needless folds applies per step, since each
step names a proposed revision. The rules fields, both optional so every
existing rules file still decodes (the `requireProvenance` precedent —
protection nobody configured must not arrive with an upgrade):

```jsonc
// refs/meta/policy · policy.json
{
  "queueCandidates": true, // default false: today's rule only
  "queueDepth": 8, // default 8; 0 reads as "no chains"
  "queueChecks": "each", // or "tip": required checks on the landed step only
  "queueOnly": false, // true: the branch moves by candidate chain and nothing else
}
```

`queueCandidates: false` costs nothing at the boundary — the walk is
never attempted — and is the default because a candidate chain is a new
way onto a protected branch, which an operator should turn on knowingly.

`queueOnly: true` closes the other door. A protected branch that sets it
refuses the direct push of an approved head, so the only way on is a
candidate chain — a single pull request lands as a chain of one. It is a
rule about the branch rather than about the queue: the boundary still
never reads a queue ref, and any member may build and push a chain by
hand. Set without `queueCandidates` it leaves the branch with no way on
at all, and the boundary says so by name rather than refusing every push
with the direct path's reason; the rules ref is how that is repaired.

## 4. Queue coordination: `refs/hub/queue/*`

Boundary verification makes landing safe; it does not make N agents
efficient. Which pull requests are queued, in what order, on which
candidate — that is coordination, and it lives where all coordination
lives: an append-only, signed event DAG on the machinery of hub.md §16,
with every rule unchanged (fast-forward or join only, no deletion,
ceilings, advertisement hygiene, replication join, redaction).

```text
refs/hub/queue/<uuid>          uuid: UUIDv7, one ref per queue

queue.opened     target ref (full name, refs/heads/main);
                 one queue per target by convention — a
                 duplicate resolves by descent, exactly as
                 competing pr.opened events do (hub.md §27)
queue.entered    pr id, at head H; intent to land; optionally
                 `after`, the pull requests it stacks on (§6.3)
queue.candidate  pr id, step OID C_i, its parents, and the
                 candidate branch it is published on
queue.retry      pr id, candidate C_i, check name, and the
                 completion time of the failed run it asks to
                 repeat (§6.4)
queue.left       pr id, reason: landed | failed | conflict |
                 stale | withdrawn; for `failed`, optionally the
                 candidate and check that failed (§6.2)
queue.reset      the chain on record was not built on what the
                 target now holds; its candidates are stale
queue.closed     this queue is finished — a fresh one takes
                 over the branch, and entries do not migrate
```

All events are SSH-signed, carry the `RepoID`, and cost the new
capability `hub.queue` at the boundary — a namespace capability, per
hub.md §23's rule that growing an append-only ref must cost a capability
of its namespace. `repo.admin` implies it, like the rest.

Two properties are deliberate and worth stating plainly:

**The boundary never reads the queue ref.** Landing is judged entirely
from the trust log, the pull requests' own events, and the rules — the
same pure function as today, with rule 3's arithmetic added. The queue
ref orders honest agents and records what the queue decided; it
authorizes nothing. This is the lesson of hub.md §23's ceilings taken
seriously: a ref that gates pushes is a ref whose corruption, oversize
or absence freezes a branch, and the queue ref must never be able to.
Order enforcement is not worth that coupling — two honest agents racing
the same landing are already safe under the swap, and a dishonest one
gains nothing by lying about order it cannot land out of anyway.

**Entries are intent, not locks.** Like a task claim (agents.md §20), a
`queue.entered` coordinates agents that want to cooperate. Concurrent
entries are ordinary DAG divergence; projection orders them causally
with §16's tiebreak, and the queue position is derived, never stored.

## 5. Candidate branches are ordinary branches

Candidate commits need to be fetchable — CI must test them — and must
not pin the object graph forever. Both point away from inventing a ref
class: candidates are published as **plain branches** under a
conventional prefix,

```text
refs/heads/queue/<target>/<pr>
```

named in `queue.candidate` events, deletable and force-pushable by
ordinary branch rules, collected by `gc` once deleted. Operators simply
do not list `queue/**` in `protected`. Hub refs never point at them —
hub payloads _name_ candidate OIDs as strings, and hub.md §23 already
forbids hub commits reaching source commits as parents — so a deleted
candidate's objects genuinely go away. No new ref class, no new
advertisement rule, no new GC root.

The name is the pull request's, not the step's position in the chain.
An earlier draft used the position, and it was wrong for a reason worth
recording: a position moves when an entry ahead of it is skipped, so one
pull request's published branch was force-moved to another's candidate
while the `queue.candidate` record for the first still named it — a
branch CI had been told to fetch, quietly holding somebody else's work.
A pass deletes exactly the branches of the entries it settled, which is
the one set it knows is finished; sweeping the prefix for anything a
keep-list did not mention deleted a concurrent runner's freshly
published candidate and any branch a person kept under the same prefix.

CI needs no new anything either: it fetches the candidate branch, runs,
and signs `check.completed` with `head = C_i` under its existing
`hub.check:<name>` grant, appended to `PR_i`'s own event DAG — where the
fold that judges the landing already looks for checks, keyed by name and
revision (hub.md §19).

## 6. The integration agent

`git+ queue run` is the dispatcher, shaped like `wake` (agents.md §19):
a pull-based pass anyone can invoke — a hook, a timer, a person — that
re-derives everything from refs and is therefore crash-safe with no
bookmark and no lease. One pass:

```text
read rules; read the queue projection; read open PRs
    ↓
ready set: open PRs on this base, approvals current,
           entered in the queue (or auto-enter, by flag)
    ↓
extend the chain: merge next H onto the chain tip with
  the same Merge.ts the boundary will re-run; a conflict
  is queue.left(conflict) — predicted, not discovered
    ↓
push candidate branches; append queue.candidate; wait
  (wake on check.completed reaching the PR refs)
    ↓
checks green on C_1..C_j → push the branch to C_j,
  expected = C_0, one swap
    ↓
swap failed → queue.reset, rebuild on the new tip
check failed on C_j → queue.left(failed) for PR_j,
  rebuild the suffix without it — the failure is
  isolated to one eviction, not a drained queue
    ↓
append pr.merged per landed PR; delete landed and
  abandoned candidate branches; queue.left(landed)
```

The wake rules that close the loop, in `wake.json`:

```json
{
  "rules": [
    {
      "ref": "refs/hub/pr/*",
      "on": ["review.submitted", "check.completed"],
      "run": [
        "git+",
        "queue",
        "run",
        "--root",
        ".",
        "--key",
        "/run/keys/queue",
        "--target",
        "main",
        "repo"
      ]
    },
    {
      "ref": "refs/hub/queue/*",
      "on": ["queue.entered", "queue.left", "queue.reset"],
      "run": [
        "git+",
        "queue",
        "run",
        "--root",
        ".",
        "--key",
        "/run/keys/queue",
        "--target",
        "main",
        "repo"
      ]
    }
  ]
}
```

Waking twice is a wasted start and never a double landing — the swap is
the mutex, exactly as the claim is for tasks. The refs are the truth;
the notification is a hint.

A pass with nothing to do **succeeds**, and reports why. That matters
because a wake holds its bookmark when what it started failed: a run that
exited non-zero on an ordinary state — a branch between queues while one
is rotated, a rule nobody has turned on, a membership view briefly stale
— would make every later wake replay the whole ref from the stale
bookmark and re-run every other rule on it, indefinitely. Those states
are reports. A caller _naming_ a queue that does not exist is still a
mistake, which is why a hook should name the branch and not the id.

### 6.1 Testing the top, and bisecting on red

Under `queueChecks: "each"` every step needs its own green run, so a batch
of k costs k runs whether or not anything is wrong. Under `"tip"` the
runner asks CI for **one** run — on the top of the chain — and only asks
for more when that run fails. It needs no new event to do it, because a
candidate is a pure function of what it merges (§9): the commit a probe
names is the commit a later pass rebuilds, so a result recorded against it
is still evidence the next time round.

What tells CI what to run is which candidate branches exist. Under
`"tip"` only the **probes** are published — the chain's top, and while
bisecting the one step being asked about; every other step is recorded
(`queue.candidate`, so the chain's shape stays on the queue ref) and its
branch deleted. Under `"each"` every step is published, as before.

One pass, reading the latest result of every required check against each
step it rebuilt:

```text
land   the highest green step the boundary accepts, and
       everything under it, in one swap
red    r = the lowest step with a failing required check
       g = the highest green step under r (or the branch itself)
       r = g + 1  → PR_r is the cause: evict it (failed)
       otherwise  → probe m = ⌊(g + r) / 2⌋; publish C_m
none   probe the top
```

A green step above a red one cannot exist for long — it contains the red
one — so the search is over one interval, and on a batch of k with one bad
change it settles in ⌈log₂ k⌉ further runs rather than the k the
per-step rule spends up front. Two bad changes are found one after the
other: evicting the first rebuilds the suffix, the new top is probed, and
the search starts again.

The boundary does not know a probe from any other step. What it checks is
rule 5 on what is being landed — the step a push names — so a runner that
lands a green probe below a red top is landing exactly what a person
pushing that probe by hand could land.

### 6.2 Failure cards

`queue.left(failed)` may carry the **candidate** whose check failed and the
**check's name**. Both are structural — an object id, and a name the branch
rules listed in `requiredChecks` — so the namespace still carries nothing
anybody typed (§4) and still needs no redaction. Everything else a person
needs to act on the failure is already on a ref: the check event on the
pull request's own DAG has its status, its signer and its `url`, which is
where a CI provider puts the log.

So a card is a **projection**, assembled where it is read rather than
stored:

```json
{
  "pr": "17",
  "reason": "failed",
  "check": "test",
  "status": "failure",
  "candidate": "sha1:3d94…",
  "onto": "sha1:c204…",
  "url": "https://ci.example/runs/8812",
  "retries": 1,
  "retry": "git+ queue enter --target refs/heads/main repo 17"
}
```

`queue run` prints one for every entry it evicts, `queue show` for every
`failed` departure it can resolve, and `queue enter --wait` exits with one
(§6.5). A conflict's card names the conflicting paths in the run's output,
where they were computed, and not on the ref.

### 6.3 Stacks

An entry may name pull requests it must land **after** (`queue enter
--after <pr>`). It is ordering, not authorization — the boundary never
sees it, and a chain that puts a dependent below its dependency is still
judged on its own terms. What the runner does with it:

```text
order     within a pass, dependencies before dependents; the
          rest keep their entry order
build     a dependent only once each named pull request is
          merged, or built beneath it in this pass's chain
wait      while a dependency is queued but not yet built, or
          has left with a reason other than landed
abandon   a dependency that left (failed, conflict, stale or
          withdrawn) and has not come back within the owner
          window — `queue run --owner-ttl`, 1800s by default —
          takes its dependents out as stale
```

The owner window is git-mq's idea and the reasoning carries over: the
author of a failed change owns its fix for a while, and the work stacked
on it waits rather than being thrown away — but not forever, because a
dependency nobody is fixing would otherwise hold its dependents queued
indefinitely. The clock is the `issuedAt` of the `queue.left`, which is
its signer's word; it decides only when advisory records are written, so a
wrong clock costs a stack some waiting and nothing more.

There is no `--replaces`. A fix to a failed pull request is a `pr.updated`
on the same pull request and a re-entry under the same id, so what stacks
on it is still stacked on it; a replacement pull request is a dependent
re-entering with a different `--after`.

A cycle — two entries each after the other — builds neither, and says so.

### 6.4 Flaky checks

A runner MAY retry a failed check before evicting for it (`queue run
--retries <n>`, 0 by default). It cannot rerun CI — the host executes
nothing (hub.md §19) — so it asks: `queue.retry` names the candidate, the
check, and the completion time of the failed result it wants repeated.
CI wakes on it like it wakes on `queue.candidate`, and reruns.

```text
latest result fails, and a retry already names it   → wait
latest result fails, retries for this C_i < n       → append queue.retry, wait
latest result fails, retries for this C_i ≥ n       → evict (failed)
```

Keyed to the failed result's completion time rather than to a count of
failures: the fold keeps only the latest result per check and revision, so
"has this failure already been asked about?" is answerable and "how many
failures were there?" is not. Retries are counted per candidate, so a
rebuilt chain starts fresh, and they are advisory like every other queue
record — CI that ignores them leaves the entry waiting until the retry
budget is spent on the next result it does report.

### 6.5 Waiting on a landing

`queue enter --wait` makes entering a pull request a call that returns
when the entry is settled: exit 0 once the pull request is merged, exit 1
with its failure card once it leaves for any other reason, and non-zero on
`--timeout`. With `--run` it drives passes itself between looks, with the
same key, so an agent on a laptop needs no daemon; without it, it only
watches, and something else — a wake rule, another member — has to run
the queue. It reads local refs only: waiting on a runner elsewhere means fetching
the hub refs into this copy, which `--wait` does not do for you.

## 7. Failure modes, honestly

**The queue agent dies mid-batch.** Candidate branches linger (bounded
by `queueDepth`), queue events record how far it got, and the next run —
this agent's or any member's — re-derives and continues or resets.
Nothing waits on a lease expiring, because nothing held a lock. A pass
that dies _while landing_ is the sharp case: between the swap and the
records that follow it, the branch has the code and the queue does not
know. The next pass settles that from the refs themselves — an entry
whose revision the target already contains is finished, whatever put it
there — and it asks that question after checking the head is still the
one that was entered, so a pull request that pushed more work on top of
what landed is not closed with that work outstanding.

**The queue ref fills up.** This is the one bound a queue can reach just
by doing its job. A pull request, a session and a task are each about one
finite piece of work, so their refs stop growing on their own; a queue is
about a _branch_, which does not, and every fold of it is bounded by the
same ceiling every hub ref is. So a queue ends by saying so —
`queue.closed`, `git+ queue close` — and a fresh one takes over the
branch: entries do not migrate, because what a closed queue holds is
history and whoever still wants to land re-enters. `queue run` warns well
before the ceiling, because the difference between rotating a queue and
losing one is knowing in time; past it the ref would be unreadable and,
being append-only, unremovable at once.

**A check fails on `C_j`.** `PR_j` is evicted; `C_1..C_{j-1}` remain
valid and can land immediately; the suffix rebuilds without `PR_j`. The
per-step checks are what buy this bisection — one bad change costs one
rebuild of the work behind it, not a drained queue.

**A direct push races the queue.** Still allowed — the queue is not a
gate. The swap fails, `queue.reset` is appended, chains rebuild on the
new tip. Repositories that want queue-only landing set `queueOnly` (§3),
which the boundary enforces against everyone, the queue included.

**A malicious `hub.queue` holder.** Can append misleading queue events
and churn CI on junk candidates; cannot land anything, because the
boundary re-derives every fact from refs it verifies. The blast radius
is spend, bounded by the grant and by the namespace ceilings, and
revocation is the same one-line recourse as for any member.

**Flaky checks.** A re-run is the CI signer's `check.started` +
`check.completed` on the same name and revision; the fold already reads
the latest per key (hub.md §10). The queue re-lands on wake. A runner
that wants to ask for the re-run rather than wait for one uses
`--retries` (§6.4).

**Two queues for one target.** Descent picks the one that counts, as
with competing openings; the loser's entries are noise, its candidates
ordinary branches to delete. Harmless by construction, so not refused.

**Landing runs the receive hooks, and waits for them.** `queue run`
lands through `Repository.receive` — the ref phase, which is the hook
chain and then one all-or-nothing update — rather than through
`setRef`, which is the same compare-and-swap with the chain left out.
So a mirror hears what the queue takes and a subscriber is told, which
matters here more than anywhere because a queue lands unattended and
often.

The chain itself is `server/AfterPush.node.ts`, shared with the server
and derived from the repository rather than configured at the call
site: no `webhooks.json` is no subscriber, no `remotes.json` is no
mirror, so it costs a list of nothing on a clone that configures
neither. That is what makes it the default; `--no-notify` is for a
runner whose landings something else already announces.

Two things differ from the server's chain. Delivery is **started in the
hook and waited for at the end of the verb**, rather than either
detached or awaited in place. A server detaches, so a hook's work
outlives the HTTP response; a CLI process exits, so a detached fork
dies with the verb and reports a landing nobody was told about. But
awaiting inside the hook is worse than both: `postReceive` runs inside
`receive`, between the ref moving and everything the caller does next —
`pr.merged` and `queue.leave` among them — so a slow receiver would
hold open exactly the window a pass is designed to be interruptible in,
with the branch already swapped and the queue not yet told. The wait is
bounded, above what the receivers schedule for themselves, so a mirror
that black-holes costs a pass rather than the queue.

And **wake is left out**: a wake pass runs the repository's own verbs,
`queue run` among them, so a verb that woke the rules that ran it is a
cycle with only the dispatcher's bookmark to break it.

A hook that _refuses_ a landing is reported in `refused`, beside the
boundary's own refusals — the same answer arriving from the other side
of it. The candidates stand and the next pass asks again.

The records go with the branch, in the same breath. `pr.merged` and
`queue.leave` are appended through `Event.appendTo`, which is a
`setRef` and tells nobody, so the pass announces the hub refs it wrote
once it has written them — and the chain holds every announcement a
verb makes and sends them as one. Both halves matter. Forwarding the
branch without the records would leave a mirror holding the code and
still showing the pull request that carried it as open; forwarding them
as two pushes would let one arrive without the other and reach the same
place, with nothing to retry it, because a pass announces only what it
changed and by the next pass the pull request has left the queue. What
a verb did is one thing that happened, and a receiver hearing it as one
thing has all of it or none. The candidate branches go in the same
batch: a `queue.candidate` record names the branch it published, and a
receiver holding the record without the ref has a name for something it
cannot resolve.

`git+ pr merge` still tells nobody: it moves the ref inside
`Repository.merge`, which would need a merge-without-ref and a
`receive` beside it. Separate work, and not the queue's.

## 8. Alternatives considered

**A privileged queue service** (the GitHub shape): a principal whose
pushes bypass the rules. Refused on the design's own axiom — _signed is
not safe_ (hub.md §33); authority would replace verification, the host
would stop being passive, and the property "any replica can check any
landing offline" would be gone. The entire point of rule 3 is that no
principal needs to be trusted with the branch.

**Approval carry by patch identity** (`git patch-id` over a rebase):
refused because patch identity is a duplicate-detection heuristic, not a
semantic guarantee — a rebased patch with identical hunks can mean
something different on a moved base. Tree equality against a
deterministic merge is exact or it is nothing, and when it is nothing
the fallback is a re-review, which is correct.

**Recycling `pr.updated`** (queue rebases the PR, re-proposes): staling
approvals on head movement is a load-bearing property of §18, not an
inconvenience to engineer around; a queue that re-proposed heads would
either drown reviewers or need an approval-carry exception that guts the
rule. The candidate chain leaves `H_i` — and everything reviewers said
about it — untouched.

**Borrowed from git-mq, and what was left there.**
[git-mq](https://github.com/stefanpenner/git-mq) is a local-first queue
runner, and four of its ideas are above: testing the batch once and
bisecting on failure (§6.1), bounded failure cards (§6.2), stacks with an
owner window (§6.3), and a blocking submit (§6.5); its retry-on-transient
policy became §6.4 and its client-side push guard became `queueOnly`. Its
trust model was not taken — queue state there is unsigned refs and the
drain process is the only writer to `main`, which is the privileged-service
shape refused above. Nor were its build-graph impact scoping and fast
lanes: those need a build graph this host does not have and a runner
cannot verify, and the ordering they buy is advisory here anyway — a
runner that wants it can reorder its own entries without any change to
this design. Its warm worktree pool, executor sandbox and TUI are local
tooling outside a hosting core.

## 9. Modules

```text
src/git/Repository.ts    mergeTree — builder and verifier call the same function
src/hub/Queue.ts         opened / entered / candidate / retry / left / reset / closed
src/hub/QueueCard.ts     failure cards, projected from queue and pull request refs
src/hub/Projection.ts    checksPassedAt (candidate, not PR head)
src/server/Policy.ts     candidateChain; queueCandidates / queueDepth /
                         queueChecks / queueOnly (all off by default)
src/cli/queue.ts         open | enter [--after --wait --run] | leave |
                         run [--owner-ttl --retries] | close | list | show
formal/queue/            TLA+ model of passes, landing and bisection
src/server/Whoami.ts     whether a branch takes candidates, and how deep
```

A candidate is a pure function of what it merges (constant identity;
committer date = later parent). Wall-clock stamps made CI bind a commit
the next pass could not reproduce. `queue run` refuses `requireProvenance`
targets — the candidate is a commit the runner makes.

Not built: a queue lane in the web UI (`queue list` / `queue show` are JSON).

## 10. What this buys

The research framing this answers ranks an exact-candidate tested merge
queue as one of the three capabilities to build first for agentic
development, alongside isolated agent lanes and leased/transactional ref
updates — and this repository already has the other two. The gap was
never safety machinery; it was composition. One new judgement at the
boundary (a tree that must equal a deterministic merge), one new event
namespace on machinery four other namespaces already use, and one new
verb shaped like `wake` turn N approved pull requests from N re-review
cycles into one tested swap — with every landing verifiable offline,
from refs alone, by every replica, which is the property the rest of
this design exists to keep.
