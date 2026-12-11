----------------------------- MODULE TrustBound -----------------------------
(***************************************************************************)
(* Membership revocation racing the push path, and the trust-staleness    *)
(* bound (docs/hub.md §9 "Checkpoints", the boundary paragraph of §12,    *)
(* §23, §26).                                                              *)
(*                                                                         *)
(* One host judges pushes against the trust log it holds. That log may lag *)
(* the origin's: a revocation made at the origin reaches the host only by *)
(* replication (Sync, which passes no boundary) or inside a checkpoint an *)
(* admin pushes. A push is two steps, as on both hosts: the guard          *)
(* (Auth.guard) runs outside the per-repository serialization, and the    *)
(* boundary (Policy.gate, then Repository.receive) runs inside it, as one *)
(* step. Anything may land between the two.                               *)
(*                                                                         *)
(* What the boundary does, as in src/server/Policy.ts:                     *)
(*  - `membership` re-folds when the log head moved since the guard, and   *)
(*    `standing` re-asks every capability of that fold;                   *)
(*  - `signedByRevoked` refuses an added hub event whose signer the fold   *)
(*    says is revoked now;                                                 *)
(*  - `protectedBranch`/`authorizes` count approvals from the PR fold      *)
(*    under the current trust: a default revocation is forward-only, so  *)
(*    an approval accepted before it still counts; a compromise revocation *)
(*    reaches back and it does not; the author's own never counts;        *)
(*  - with `maxTrustAgeSeconds` > 0, `Verify.fresh` must hold for every    *)
(*    ref `boundApplies` to: all but refs/meta/policy and the trust log;  *)
(*  - every ref needs `source.push`; the rules ref also `policy.write`;   *)
(*    the trust log also some `member.*` (repo.admin implies everything).  *)
(*                                                                         *)
(* One clock; no skew and no forward-dated checkpoints. Checkpoints are   *)
(* made only by the honest admin, whose clone of the log is the origin's, *)
(* so a checkpoint carries every origin revocation made before it.        *)
(***************************************************************************)
EXTENDS Integers, FiniteSets

CONSTANTS
    Admin,      \* holds repo.admin; never revoked: the legitimate holder
    Reviewer,   \* source.push, hub.approve, member.invite
    Writer,     \* source.push, policy.write; also the pull request's author
    Bound,      \* the maxTrustAgeSeconds a rules file may set (> 0)
    MaxClock

ASSUME Bound > 0

Members   == {Admin, Reviewer, Writer}
Revocable == Members \ {Admin}
Author    == Writer
None      == -1

Caps(k) ==
    CASE k = Admin    -> {"admin"}
      [] k = Reviewer -> {"push", "approve", "member"}
      [] OTHER        -> {"push", "policy"}

\* Refs, by what they are: a pull request's event ref, the protected
\* branch, an unprotected branch, refs/meta/policy, refs/meta/trust/log.
Refs   == {"pr", "main", "dev", "rules", "trust"}
Exempt == {"rules", "trust"}
\* boundApplies: the two refs that lift the bound are exempt for repo.admin
\* holders only, the people who can checkpoint (Policy.ts `boundApplies`).
BoundApplies(k, ref) == ref \notin Exempt \/ "admin" \notin Caps(k)

\* What a ref costs at the boundary (evaluate, gateWrite).
Need(ref) ==
    CASE ref = "pr"    -> {"push", "approve"}
      [] ref = "rules" -> {"push", "policy"}
      [] ref = "trust" -> {"push", "member"}
      [] OTHER         -> {"push"}

Holds(k, ref) == "admin" \in Caps(k) \/ Need(ref) \subseteq Caps(k)

RevKinds == {"none", "default", "compromised"}
AllRules == [bound : {0, Bound}, protect : BOOLEAN]

VARIABLES
    now,         \* the clock every verifier reads
    originRev,   \* the origin's trust log: revocation per key
    revAt,       \* when the origin revoked it
    hostRev,     \* the host's trust log, as far as the boundary can fold it
    ck,          \* the newest checkpoint's issuedAt on the host (None: none)
    rules,       \* refs/meta/policy on the host
    approvals,   \* signers of accepted approvals on the one pull request
    late,        \* ... accepted while the host already held their revocation
    pc,          \* per member: "idle", or the ref a guarded push is aimed at
    snap,        \* per member: the trust view its guard folded
    written      \* the ref write this step made, if any

vars == <<now, originRev, revAt, hostRev, ck, rules, approvals, late, pc, snap, written>>

Current == [rev |-> hostRev, ck |-> ck]
Idle    == [rev |-> [k \in Members |-> "none"], ck |-> None]

\* The trust view the boundary judges member k's push by. Policy.membership
\* re-folds whenever the head moved, so this is the log the host holds now.
View(k) == Current

Fresh(v) == v.ck # None /\ now - v.ck <= rules.bound      \* Verify.fresh

\* The approvals `authorizes` counts under trust view v.
Counted(v) == {j \in approvals : j # Author /\ v.rev[j] # "compromised"}

\* Policy.gate for one update by k, judged against trust view v.
Allowed(k, ref, v) ==
    /\ v.rev[k] = "none"                             \* standing, signedByRevoked
    /\ Holds(k, ref)
    /\ (rules.bound > 0 /\ BoundApplies(k, ref)) => Fresh(v)
    /\ (ref = "main" /\ rules.protect) => Counted(v) # {}

NoW == [who |-> Admin, ref |-> "none"]

Init ==
    /\ now = 0
    /\ originRev = [k \in Members |-> "none"]
    /\ revAt = [k \in Members |-> 0]
    /\ hostRev = originRev
    /\ ck \in {None, 0}
    /\ rules \in AllRules
    /\ approvals = {}
    /\ late = {}
    /\ pc = [k \in Members |-> "idle"]
    /\ snap = [k \in Members |-> Idle]
    /\ written = NoW

Tick ==
    /\ now < MaxClock
    /\ now' = now + 1
    /\ written' = NoW
    /\ UNCHANGED <<originRev, revAt, hostRev, ck, rules, approvals, late, pc, snap>>

\* The admin revokes a key on the origin's log.
Revoke(k, kind) ==
    /\ originRev[k] = "none"
    /\ originRev' = [originRev EXCEPT ![k] = kind]
    /\ revAt' = [revAt EXCEPT ![k] = now]
    /\ written' = NoW
    /\ UNCHANGED <<now, hostRev, ck, rules, approvals, late, pc, snap>>

\* Replication copies the origin's log to the host, passing no boundary.
Sync ==
    /\ hostRev # originRev
    /\ hostRev' = originRev
    /\ written' = NoW
    /\ UNCHANGED <<now, originRev, revAt, ck, rules, approvals, late, pc, snap>>

\* The admin pushes a checkpoint: a trust-log append, judged at the boundary,
\* that brings the origin's log with it since it is hash-linked onto it.
AdminCheckpoint ==
    /\ Allowed(Admin, "trust", View(Admin))
    /\ hostRev' = originRev
    /\ ck' = now
    /\ written' = [who |-> Admin, ref |-> "trust"]
    /\ UNCHANGED <<now, originRev, revAt, rules, approvals, late, pc, snap>>

\* The admin rewrites the rules: the other way to lift the bound.
AdminRules(r) ==
    /\ Allowed(Admin, "rules", View(Admin))
    /\ rules' = r
    /\ written' = [who |-> Admin, ref |-> "rules"]
    /\ UNCHANGED <<now, originRev, revAt, hostRev, ck, approvals, late, pc, snap>>

\* Auth.guard: authenticates against the log as it stands on arrival.
Guard(k, ref) ==
    /\ pc[k] = "idle"
    /\ hostRev[k] = "none"
    /\ pc' = [pc EXCEPT ![k] = ref]
    /\ snap' = [snap EXCEPT ![k] = Current]
    /\ written' = NoW
    /\ UNCHANGED <<now, originRev, revAt, hostRev, ck, rules, approvals, late>>

\* Policy.gate and Repository.receive: the update lands under the verdict or
\* is refused, and the request is over either way.
Judge(k) ==
    /\ pc[k] # "idle"
    /\ pc' = [pc EXCEPT ![k] = "idle"]
    /\ snap' = [snap EXCEPT ![k] = Idle]
    /\ LET ref == pc[k] IN
       IF Allowed(k, ref, View(k))
       THEN /\ written' = [who |-> k, ref |-> ref]
            /\ CASE ref = "pr" ->
                      /\ approvals' = approvals \cup {k}
                      /\ late' = IF k \notin approvals /\ hostRev[k] # "none"
                                 THEN late \cup {k} ELSE late
                      /\ UNCHANGED rules
                 [] ref = "rules" ->
                      /\ rules' \in AllRules
                      /\ UNCHANGED <<approvals, late>>
                 [] OTHER -> UNCHANGED <<rules, approvals, late>>
       ELSE /\ written' = NoW
            /\ UNCHANGED <<rules, approvals, late>>
    /\ UNCHANGED <<now, originRev, revAt, hostRev, ck>>

Next ==
    \/ Tick
    \/ Sync
    \/ AdminCheckpoint
    \/ \E r \in AllRules : AdminRules(r)
    \/ \E k \in Revocable, kind \in {"default", "compromised"} : Revoke(k, kind)
    \/ \E k \in Revocable, ref \in Refs : Guard(k, ref)
    \/ \E k \in Revocable : Judge(k)

Spec == Init /\ [][Next]_vars /\ WF_vars(AdminCheckpoint)

---------------------------------------------------------------------------
TypeOK ==
    /\ now \in 0..MaxClock
    /\ originRev \in [Members -> RevKinds]
    /\ hostRev \in [Members -> RevKinds]
    /\ revAt \in [Members -> 0..MaxClock]
    /\ ck \in {None} \cup 0..MaxClock
    /\ rules \in AllRules
    /\ approvals \subseteq Members /\ late \subseteq approvals
    /\ pc \in [Members -> {"idle"} \cup Refs]

(* The write properties are action properties: each is asked of the step  *)
(* that made a write, against the *true* state the boundary ran in rather *)
(* than against whatever view it judged by. `w` is the write.              *)
Wrote == written' # NoW
W     == written'

\* A key whose revocation the host holds when the boundary runs moves no ref,
\* whatever the guard saw.
NoRevokedWriter == [][Wrote => hostRev[W.who] = "none"]_vars

\* A protected branch moves only on an approval that is not the author's,
\* was accepted before its signer's revocation reached the host, and whose
\* signer the host does not hold a compromise revocation for.
NoRevokedApproval ==
    [][(Wrote /\ W.ref = "main" /\ rules.protect) =>
         \E j \in approvals \ late : j # Author /\ hostRev[j] # "compromised"]_vars

\* With the bound on, a ref it applies to moves only on a fresh view.
StaleRefused ==
    [][(Wrote /\ BoundApplies(W.who, W.ref) /\ rules.bound > 0) => Fresh(Current)]_vars

RevokedLongAgo(k) == originRev[k] # "none" /\ revAt[k] + rules.bound < now

\* What the bound is for: with it on, a key the origin revoked more than
\* `bound` ago moves no ref the bound applies to, however far behind the
\* host's log is.
RevocationBounded ==
    [][(Wrote /\ BoundApplies(W.who, W.ref) /\ rules.bound > 0) => ~RevokedLongAgo(W.who)]_vars

\* The code's claim for the exemption: an exempt ref is still charged its own
\* capability, by a writer the host has not revoked.
ExemptChargesOwnCapability ==
    [][(Wrote /\ W.ref \in Exempt) =>
         Holds(W.who, W.ref) /\ hostRev[W.who] = "none"]_vars

\* No one-way door: in every reachable state the legitimate admin can push a
\* checkpoint and can rewrite the rules ...
NoOneWayDoor ==
    /\ Allowed(Admin, "trust", Current)
    /\ Allowed(Admin, "rules", Current)

Writable == Allowed(Admin, "dev", Current)

\* ... and doing so makes the repository writable again.
Recoverable == ~Writable ~> Writable

\* The stronger reading of "exempting them opens nothing": with the bound on,
\* a key revoked at the origin more than `bound` ago moves *no* ref, exempt
\* ones included. It failed while the exemption covered every writer; it holds
\* now that only an admin, who is never revoked here, is exempt.
ExemptionsOpenNothing ==
    [][(Wrote /\ rules.bound > 0) => ~RevokedLongAgo(W.who)]_vars
=============================================================================
