------------------------------- MODULE Shards -------------------------------
(***************************************************************************)
(* Varde's SINGULAR protocol under READ COMMITTED, one SQL statement per   *)
(* step, as implemented in varde-core/.../engine/ (TaskPusher, TaskClaimer, *)
(* TaskCompleter, HousekeepingStore, AdminStore).                           *)
(*                                                                          *)
(*  - push (TaskPusher.pushBatch): a lock-free INSERT, visible only at      *)
(*    commit, so task_id order is not commit order. COALESCE is INSERT ..   *)
(*    ON CONFLICT on the partial unique index (coalescable, claims = 0,     *)
(*    state IN (0,2)) and waits on a conflicting row lock or an open        *)
(*    conflicting insert; an already-ready row is never demoted to waiting. *)
(*  - shard leases (varde.singular_shard): 64 rows per topic carrying       *)
(*    (node_id, lease_until, epoch). Every unleased/expired acquire,        *)
(*    cross-node steal, re-acquire of an evicted lease                      *)
(*    (acquire_singular_shards.sql), explicit-tx FOR UPDATE claim           *)
(*    (lock_shards_*.sql, complete_and_lock_shards_*.sql), and node release *)
(*    (unregister_node.sql) increments epoch under FOR UPDATE. Renewing a   *)
(*    live lease the node still trusts only moves lease_until: with time    *)
(*    abstract that is a stuttering step, so it has no action here.         *)
(*  - 1-RTT auto-commit owned-shard claim (TaskClaimer                      *)
(*    SQL_CLAIM_SINGULAR_OWNED_LEAN) and fused complete-and-claim           *)
(*    (TaskCompleter SQL_COMPLETE_AND_CLAIM_SINGULAR_OWNED_LEAN):           *)
(*    the statement takes its READ COMMITTED MVCC snapshot BEFORE acquiring *)
(*    FOR SHARE on varde.singular_shard. EvalPlanQual re-checks             *)
(*    (node_id, lease_until, epoch) on the newest committed shard row; any  *)
(*    intervening steal, re-acquire, or explicit-tx FOR UPDATE claim bumped *)
(*    epoch and is rejected. Per-node busyMask serializes concurrent 1-RTT  *)
(*    statements on the same node and shard.                                *)
(*  - explicit-tx FOR UPDATE claim (TaskClaimer.claimSingularWithContext +  *)
(*    singularBatchSql): acquires FOR UPDATE SKIP LOCKED on singular_shard, *)
(*    bumps epoch, then takes a fresh READ COMMITTED snapshot in Statement  *)
(*    2, locks each key's head with FOR UPDATE SKIP LOCKED, and commits.    *)
(*  - fail / later (TaskFailer): fenced on (task, claims, node, active);    *)
(*    back to waiting (backoff, keeps its place) or ready.                  *)
(*  - dead letter (TaskFailer), suspend (TaskFailer), revive/discard of     *)
(*    dead letters and resume of suspended tasks (AdminStore). Under        *)
(*    LaneBlocking = "none", dead letters and suspended tasks do not block  *)
(*    the lane; under "dead", a dead letter blocks all ready tasks for the  *)
(*    same key; under "dead_and_suspended", suspended tasks block too.      *)
(*  - housekeeping (HousekeepingStore): promote with SKIP LOCKED, and the   *)
(*    two-statement fenced requeue of a crashed node's active tasks.        *)
(*  - node crash: in-flight transactions abort; the node's last commands    *)
(*    may still arrive and must be fenced.                                  *)
(*                                                                          *)
(* All keys share one shard: keys on different shards lock different rows   *)
(* in varde.singular_shard and never interact, so one shard is the          *)
(* contended case. Time is abstract: any waiting task may become due and    *)
(* any shard lease may expire.                                              *)
(*                                                                          *)
(* Ordering.FAIR (Fair = TRUE) runs on the same shard leases and 1-RTT     *)
(* statements (claim_fair_owned_lean, complete_and_claim_fair_owned_lean):  *)
(* a claim takes each key's first Cap - active ready tasks from its         *)
(* snapshot, in any order, and FAIR has no explicit-tx claim (TaskClaimer   *)
(* .claim returns nothing for it; lock_shards_* only lock shards holding    *)
(* SINGULAR-shaped ready rows, so they never bump a FAIR shard's epoch).    *)
(* Waiting retries keep no place and lane blocking does not apply.          *)
(*                                                                          *)
(* Properties (Ordering.SINGULAR Javadoc):                                  *)
(*  - Mutex: at most one active (or being-activated) task per key; under    *)
(*    FAIR, at most Cap (maxConcurrencyPerKey).                             *)
(*  - ExecMutex, ExecHeld: a live node's execution is the only one for its  *)
(*    key, and no requeue or stale command takes it from under the node.    *)
(*  - Order: a claim never takes a task while a task that precedes it in    *)
(*    (priority DESC, task_id ASC) order (whether ready or a claimed task   *)
(*    waiting to run again) was visible to the claim's snapshot and still   *)
(*    precedes it. Tasks that only reached that position after the snapshot *)
(*    (a push or COALESCE committed later, a promotion) are the documented  *)
(*    commit-order caveat.                                                  *)
(*  - NoLostTask: every pushed task id is exactly one of queued, dead       *)
(*    letter, settled, or an open insert.                                   *)
(*  - Drains (ShardsLiveness.cfg): once pushing stops, with fair workers,  *)
(*    housekeeping and an operator who eventually handles dead letters,     *)
(*    every queued task leaves the queue; no task is wedged forever.        *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, Sequences, TLC

CONSTANTS
    Keys,        \* identifiers
    Claimers,    \* worker nodes; each runs 1-RTT FOR SHARE and explicit-tx FOR UPDATE workers
    Pushers,     \* application transactions that push
    MaxId,       \* bound on task ids (pushes and revives)
    MaxRetries,  \* bound on fail/later per task, so runs terminate
    MaxCrashes,  \* bound on node crashes
    MaxEpoch,    \* bound on voluntary shard epoch churn (steals, expiries, explicit-tx claims)
    ClaimLimit,  \* batch size of one claim
    UseEpoch,    \* TRUE = epoch-fenced 1-RTT protocol; FALSE reproduces the READ COMMITTED race
    LaneBlocking,\* "none" | "dead" | "dead_and_suspended" (varde.topic.lane_blocking)
    Fair,        \* TRUE = Ordering.FAIR with maxConcurrencyPerKey = Cap; FALSE = Ordering.SINGULAR
    Cap,         \* maxConcurrencyPerKey of a FAIR topic
    PushesStop,  \* liveness only: the application eventually stops pushing
    None         \* a model value: no lock holder, no node, no pending write

Prios == {0, 1}
Ids == 1..MaxId

ASSUME Fair \in BOOLEAN /\ Cap \in Nat \ {0}
ASSUME Fair => LaneBlocking = "none"

\* How many tasks of one key may be active at once
Limit == IF Fair THEN Cap ELSE 1

\* Each node has a 1-RTT owned-shard worker ("o") and an explicit-tx FOR UPDATE worker ("x"),
\* allowing same-node concurrency between 1-RTT FOR SHARE and explicit-tx FOR UPDATE claims.
Workers == Claimers \X {"o", "x"}
NodeOf(w) == w[1]
KindOf(w) == w[2]

VARIABLES
    rows,         \* committed run_queue: id -> [key, prio, st, claims, node, coal, retries]
    dl,           \* committed dead_letter: id -> key
    settled,      \* ids that finished, were discarded, or were replaced by a revive
    nextId,       \* task_id_seq
    lock,         \* row locks: id -> holder (worker, pusher) or None
    shardOwner,   \* varde.singular_shard.node_id: claimer or None
    shardLeased,  \* varde.singular_shard.lease_until > wall_now
    shardEpoch,   \* varde.singular_shard.epoch
    shardExLock,  \* exclusive FOR UPDATE lock on singular_shard: worker or None
    shardShLocks, \* shared FOR SHARE locks on singular_shard: SUBSET Workers
    localOwned,   \* TaskClaimer.ShardLeases.ownedMask bit for this shard: claimer -> BOOLEAN
    localEpoch,   \* TaskClaimer.ShardLeases.epochs[s]: claimer -> Nat
    localBusy,    \* TaskClaimer.ShardLeases.busyMask bit for this shard: claimer -> BOOLEAN
    alive,        \* claimer -> BOOLEAN
    crashes,
    wpc,          \* worker phase: "idle" | "o_snap" | "o_scan" | "x_locked" | "x_scan"
    wExpEpoch,    \* 1-RTT worker's checked-out epoch parameter
    wDone,        \* 1-RTT completeAndClaim worker's task_id to delete (or None)
    wDoneClaims,  \* 1-RTT completeAndClaim worker's expected claims count
    cand,         \* remaining head candidates (at most one per key), in claim order
    picked,       \* ids this claim has locked and will activate at commit
    snap,         \* the claim's READ COMMITTED snapshot of rows
    snapDl,       \* the claim's READ COMMITTED snapshot of dead_letter
    ppc,          \* pusher phase: "idle" | "open"
    pend,         \* pusher's uncommitted write
    hpc,          \* housekeeper requeue phase: "idle" | "selected"
    hsel,         \* requeue phase 1 result: set of <<id, claims>>
    orderBad,     \* history: a claim broke the order property
    running,      \* history: executions started by a claim and not yet finished by a live node
    pushing       \* the application still pushes

vars == <<rows, dl, settled, nextId, lock,
          shardOwner, shardLeased, shardEpoch, shardExLock, shardShLocks,
          localOwned, localEpoch, localBusy,
          alive, crashes,
          wpc, wExpEpoch, wDone, wDoneClaims, cand, picked, snap, snapDl,
          ppc, pend, hpc, hsel, orderBad, running, pushing>>

shardVars == <<shardOwner, shardLeased, shardEpoch, shardExLock, shardShLocks,
               localOwned, localEpoch, localBusy>>
workerVars == <<wpc, wExpEpoch, wDone, wDoneClaims, cand, picked, snap, snapDl>>

-----------------------------------------------------------------------------
(* Helpers *)

Row(k, p, st, coal) ==
    [key |-> k, prio |-> p, st |-> st, claims |-> 0, node |-> None, coal |-> coal, retries |-> 0]

Set(f, i, v) == (i :> v) @@ f
Drop(f, i) == [j \in DOMAIN f \ {i} |-> f[j]]

KeyOf(i) == rows[i].key

\* Priority DESC, task_id ASC across ready tasks and claimed tasks waiting to run again.
ClaimsBefore(R, i, j) == R[i].prio > R[j].prio \/ (R[i].prio = R[j].prio /\ i < j)

Eligible(R, D, i) ==
    /\ R[i].st = "ready"
    /\ ~\E a \in DOMAIN R : R[a].key = R[i].key /\ R[a].st = "active"
    /\ ~\E w \in DOMAIN R : R[w].key = R[i].key /\ R[w].st = "waiting" /\ R[w].claims > 0 /\ ClaimsBefore(R, w, i)
    /\ (LaneBlocking = "none" \/ ~\E d \in DOMAIN D : D[d] = R[i].key)
    /\ (LaneBlocking /= "dead_and_suspended" \/ ~\E s \in DOMAIN R : R[s].key = R[i].key /\ R[s].st = "suspended")

\* DISTINCT ON (identifier) ORDER BY identifier, priority DESC, task_id ASC
HeadCandidates(R, D) ==
    LET elig == {i \in DOMAIN R : Eligible(R, D, i)}
    IN {i \in elig : ~\E j \in elig : R[j].key = R[i].key /\ ClaimsBefore(R, j, i)}

\* FAIR (fragment_fair_owned_pick_and_claim): each key's first (priority DESC, task_id ASC) ready tasks,
\* as many as its limit leaves room for next to its active ones in the snapshot
FairCandidates(R) ==
    LET active(k) == Cardinality({a \in DOMAIN R : R[a].key = k /\ R[a].st = "active"})
    IN {i \in DOMAIN R :
          /\ R[i].st = "ready"
          /\ Cardinality({j \in DOMAIN R : R[j].key = R[i].key /\ R[j].st = "ready" /\ ClaimsBefore(R, j, i)})
                < Cap - active(R[i].key)}

Candidates(R, D) == IF Fair THEN FairCandidates(R) ELSE HeadCandidates(R, D)

RECURSIVE SortCand(_, _)
SortCand(R, S) ==
    IF S = {} THEN <<>>
    ELSE LET b == CHOOSE i \in S : \A j \in S : i = j \/ ClaimsBefore(R, i, j)
         IN <<b>> \o SortCand(R, S \ {b})

\* u must run before t (same key), per Ordering.SINGULAR:
\* priority first, then push order (task_id), across ready tasks and claimed tasks waiting to run again.
Precedes(R, u, t) ==
    /\ (R[u].st = "ready" \/ (R[u].st = "waiting" /\ R[u].claims > 0))
    /\ ClaimsBefore(R, u, t)

\* Activating t now breaks the order if a task the claim saw ahead of t, and that has not
\* changed position since, is still ahead of it.
OrderViolation(w, t) ==
    \E u \in (DOMAIN rows \cap DOMAIN snap[w]) \ {t} :
        /\ rows[u].key = KeyOf(t)
        /\ Precedes(snap[w], u, t)
        /\ Precedes(rows, u, t)

Exec(i, n, c) == [id |-> i, claims |-> n, node |-> c, key |-> rows[i].key]

AllPicked == UNION {picked[w] : w \in Workers}

OpenInserts == {pend[p].id : p \in {q \in Pushers : pend[q] /= None /\ pend[q].op = "ins"}}

NeedsLeaseRecovery ==
    ~\E m \in Claimers :
        alive[m] /\ localOwned[m] /\ shardOwner = m /\ shardLeased /\ localEpoch[m] = shardEpoch

CanChurnEpoch == shardEpoch < MaxEpoch

-----------------------------------------------------------------------------
Init ==
    /\ rows = <<>>
    /\ dl = <<>>
    /\ settled = {}
    /\ nextId = 1
    /\ lock = [i \in Ids |-> None]
    /\ shardOwner = None
    /\ shardLeased = FALSE
    /\ shardEpoch = 0
    /\ shardExLock = None
    /\ shardShLocks = {}
    /\ localOwned = [c \in Claimers |-> FALSE]
    /\ localEpoch = [c \in Claimers |-> 0]
    /\ localBusy = [c \in Claimers |-> FALSE]
    /\ alive = [c \in Claimers |-> TRUE]
    /\ crashes = 0
    /\ wpc = [w \in Workers |-> "idle"]
    /\ wExpEpoch = [w \in Workers |-> 0]
    /\ wDone = [w \in Workers |-> None]
    /\ wDoneClaims = [w \in Workers |-> 0]
    /\ cand = [w \in Workers |-> <<>>]
    /\ picked = [w \in Workers |-> {}]
    /\ snap = [w \in Workers |-> <<>>]
    /\ snapDl = [w \in Workers |-> <<>>]
    /\ ppc = [p \in Pushers |-> "idle"]
    /\ pend = [p \in Pushers |-> None]
    /\ hpc = "idle"
    /\ hsel = {}
    /\ orderBad = FALSE
    /\ running = {}
    /\ pushing = TRUE

-----------------------------------------------------------------------------
(* Push: one statement, then commit *)

\* Plain INSERT: a fresh id, invisible to everyone else until commit
PushAppend(p, k, prio, delayed) ==
    /\ pushing
    /\ ppc[p] = "idle"
    /\ nextId <= MaxId
    /\ pend' = [pend EXCEPT ![p] = [op |-> "ins", id |-> nextId,
                    rec |-> Row(k, prio, IF delayed THEN "waiting" ELSE "ready", FALSE)]]
    /\ nextId' = nextId + 1
    /\ ppc' = [ppc EXCEPT ![p] = "open"]
    /\ UNCHANGED <<rows, dl, settled, lock, shardVars, alive, crashes, workerVars,
                   hpc, hsel, orderBad, running, pushing>>

\* INSERT .. ON CONFLICT DO UPDATE on the partial unique index. It waits (is not enabled) while
\* another transaction holds the conflicting row or has an open conflicting insert; once that
\* commits, the statement re-checks the arbiter (a claimed row no longer conflicts).
CoalesceTarget(k) ==
    {i \in DOMAIN rows : rows[i].key = k /\ rows[i].coal /\ rows[i].claims = 0
                         /\ rows[i].st \in {"ready", "waiting"}}

OpenCoalesceInsert(p, k) ==
    \E q \in Pushers \ {p} : pend[q] /= None /\ pend[q].op = "ins" /\ pend[q].rec.coal /\ pend[q].rec.key = k

PushCoalesce(p, k, prio, delayed) ==
    /\ pushing
    /\ ppc[p] = "idle"
    /\ ~OpenCoalesceInsert(p, k)
    /\ \/ /\ CoalesceTarget(k) = {}
          /\ nextId <= MaxId
          /\ pend' = [pend EXCEPT ![p] = [op |-> "ins", id |-> nextId,
                          rec |-> Row(k, prio, IF delayed THEN "waiting" ELSE "ready", TRUE)]]
          /\ nextId' = nextId + 1
          /\ UNCHANGED lock
       \/ \E i \in CoalesceTarget(k) :
             /\ lock[i] = None
             /\ lock' = [lock EXCEPT ![i] = p]
             /\ pend' = [pend EXCEPT ![p] = [op |-> "upd", id |-> i,
                             rec |-> [rows[i] EXCEPT
                                 !.prio = IF prio > rows[i].prio THEN prio ELSE rows[i].prio,
                                 \* q.state = 0 is never demoted to waiting (push_coalesce_batch.sql)
                                 !.st = IF delayed /\ rows[i].st = "waiting" THEN "waiting" ELSE "ready"]]]
             /\ UNCHANGED nextId
    /\ ppc' = [ppc EXCEPT ![p] = "open"]
    /\ UNCHANGED <<rows, dl, settled, shardVars, alive, crashes, workerVars,
                   hpc, hsel, orderBad, running, pushing>>

StopPushing ==
    /\ PushesStop
    /\ pushing
    /\ pushing' = FALSE
    /\ UNCHANGED <<rows, dl, settled, nextId, lock, shardVars, alive, crashes, workerVars,
                   ppc, pend, hpc, hsel, orderBad, running>>

PushCommit(p) ==
    /\ ppc[p] = "open"
    /\ rows' = Set(rows, pend[p].id, pend[p].rec)
    /\ lock' = IF pend[p].op = "upd" THEN [lock EXCEPT ![pend[p].id] = None] ELSE lock
    /\ pend' = [pend EXCEPT ![p] = None]
    /\ ppc' = [ppc EXCEPT ![p] = "idle"]
    /\ UNCHANGED <<dl, settled, nextId, shardVars, alive, crashes, workerVars,
                   hpc, hsel, orderBad, running, pushing>>

-----------------------------------------------------------------------------
(* Shard lease acquisition, renewal, steal, and expiry (varde.singular_shard) *)

\* acquire_singular_shards.sql, except for renewing a trusted lease (a stuttering step): locks singular_shard FOR UPDATE (must wait for any FOR SHARE
\* or FOR UPDATE holders), updates (node_id, lease_until, epoch = epoch + 1), and caches
\* (ownedMask, epochs[s]) on the node. Recovery after unleased/expired/crashed owner is always
\* enabled so liveness never stalls at MaxEpoch.
AcquireShard(c) ==
    /\ alive[c]
    /\ shardExLock = None
    /\ shardShLocks = {}
    /\ (NeedsLeaseRecovery \/ CanChurnEpoch)
    /\ LET newEp == IF UseEpoch THEN shardEpoch + 1 ELSE shardEpoch IN
       /\ shardOwner' = c
       /\ shardLeased' = TRUE
       /\ shardEpoch' = newEp
       /\ localOwned' = [localOwned EXCEPT ![c] = TRUE]
       /\ localEpoch' = [localEpoch EXCEPT ![c] = newEp]
    /\ UNCHANGED <<rows, dl, settled, nextId, lock, shardExLock, shardShLocks, localBusy,
                   alive, crashes, workerVars, ppc, pend, hpc, hsel, orderBad, running, pushing>>

ExpireShardLease ==
    /\ shardLeased
    /\ CanChurnEpoch
    /\ shardLeased' = FALSE
    /\ UNCHANGED <<rows, dl, settled, nextId, lock, shardOwner, shardEpoch, shardExLock, shardShLocks,
                   localOwned, localEpoch, localBusy, alive, crashes, workerVars,
                   ppc, pend, hpc, hsel, orderBad, running, pushing>>

-----------------------------------------------------------------------------
(* 1-RTT auto-commit FOR SHARE claim (SQL_CLAIM_SINGULAR_OWNED_LEAN) *)
(* and fused complete-and-claim (SQL_COMPLETE_AND_CLAIM_SINGULAR_OWNED_LEAN) *)

\* Step 1: statement begins and takes its READ COMMITTED MVCC snapshot BEFORE acquiring
\* FOR SHARE on varde.singular_shard. Notice shardExLock need NOT be None here!
OwnedSnap(w) ==
    /\ KindOf(w) = "o"
    /\ alive[NodeOf(w)]
    /\ wpc[w] = "idle"
    /\ localOwned[NodeOf(w)]
    /\ ~localBusy[NodeOf(w)]
    /\ \E i \in DOMAIN rows : rows[i].st = "ready"
    /\ localBusy' = [localBusy EXCEPT ![NodeOf(w)] = TRUE]
    /\ wExpEpoch' = [wExpEpoch EXCEPT ![w] = localEpoch[NodeOf(w)]]
    /\ wDone' = [wDone EXCEPT ![w] = None]
    /\ wDoneClaims' = [wDoneClaims EXCEPT ![w] = 0]
    /\ snap' = [snap EXCEPT ![w] = rows]
    /\ snapDl' = [snapDl EXCEPT ![w] = dl]
    /\ wpc' = [wpc EXCEPT ![w] = "o_snap"]
    /\ UNCHANGED <<rows, dl, settled, nextId, lock, shardOwner, shardLeased, shardEpoch,
                   shardExLock, shardShLocks, localOwned, localEpoch,
                   alive, crashes, cand, picked, ppc, pend, hpc, hsel, orderBad, running, pushing>>

\* Step 1 (fused completeAndClaim): same snapshot-before-lock, carrying a completed active task.
\* The task's handler has already finished before completeAndClaim is called, so it leaves `running` here.
OwnedCompleteSnap(w, t) ==
    /\ KindOf(w) = "o"
    /\ alive[NodeOf(w)]
    /\ wpc[w] = "idle"
    /\ localOwned[NodeOf(w)]
    /\ ~localBusy[NodeOf(w)]
    /\ t \in DOMAIN rows
    /\ rows[t].st = "active"
    /\ rows[t].node = NodeOf(w)
    /\ lock[t] = None
    /\ Exec(t, rows[t].claims, NodeOf(w)) \in running
    /\ running' = running \ {Exec(t, rows[t].claims, NodeOf(w))}
    /\ localBusy' = [localBusy EXCEPT ![NodeOf(w)] = TRUE]
    /\ wExpEpoch' = [wExpEpoch EXCEPT ![w] = localEpoch[NodeOf(w)]]
    /\ wDone' = [wDone EXCEPT ![w] = t]
    /\ wDoneClaims' = [wDoneClaims EXCEPT ![w] = rows[t].claims]
    /\ snap' = [snap EXCEPT ![w] = rows]
    /\ snapDl' = [snapDl EXCEPT ![w] = dl]
    /\ wpc' = [wpc EXCEPT ![w] = "o_snap"]
    /\ UNCHANGED <<rows, dl, settled, nextId, lock, shardOwner, shardLeased, shardEpoch,
                   shardExLock, shardShLocks, localOwned, localEpoch,
                   alive, crashes, cand, picked, ppc, pend, hpc, hsel, orderBad, pushing>>

\* Step 2: if wDone /= None, done_locked acquires FOR UPDATE on wDone (fencing out if no longer
\* active on this node with matching claims); then owned acquires FOR SHARE on singular_shard
\* (blocking until shardExLock = None) and EvalPlanQual re-checks (node_id, lease_until, epoch).
OwnedLockShare(w) ==
    /\ wpc[w] = "o_snap"
    /\ shardExLock = None
    /\ LET c == NodeOf(w)
           d == wDone[w]
           doneOk == d = None \/ (d \in DOMAIN rows /\ rows[d].st = "active" /\ rows[d].node = c
                                  /\ rows[d].claims = wDoneClaims[w] /\ lock[d] = None)
           shardOk == shardOwner = c /\ shardLeased /\ (~UseEpoch \/ shardEpoch = wExpEpoch[w])
       IN IF ~doneOk
          THEN \* Fenced on done_locked: zero rows deleted or claimed; release busyMask & evict stale lease
               /\ localBusy' = [localBusy EXCEPT ![c] = FALSE]
               /\ localOwned' = [localOwned EXCEPT ![c] =
                                    IF localEpoch[c] = wExpEpoch[w] THEN FALSE ELSE @]
               /\ wpc' = [wpc EXCEPT ![w] = "idle"]
               /\ wDone' = [wDone EXCEPT ![w] = None]
               /\ wDoneClaims' = [wDoneClaims EXCEPT ![w] = 0]
               /\ snap' = [snap EXCEPT ![w] = <<>>]
               /\ snapDl' = [snapDl EXCEPT ![w] = <<>>]
               /\ UNCHANGED <<lock, shardShLocks, cand>>
          ELSE IF shardOk
               THEN \* EPQ passed on singular_shard! Candidates come from STALE snapshot snap[w]
                    \* (minus d if fused completeAndClaim, since active_idents excludes del).
                    LET snapEff == IF d = None THEN snap[w] ELSE Drop(snap[w], d)
                        heads == Candidates(snapEff, snapDl[w])
                    IN /\ lock' = IF d = None THEN lock ELSE [lock EXCEPT ![d] = w]
                       /\ shardShLocks' = shardShLocks \cup {w}
                       /\ cand' = [cand EXCEPT ![w] = SortCand(snapEff, heads)]
                       /\ wpc' = [wpc EXCEPT ![w] = "o_scan"]
                       /\ UNCHANGED <<localBusy, localOwned, wDone, wDoneClaims, snap, snapDl>>
               ELSE \* EPQ rejected singular_shard: claim 0 next tasks (still commit completion of d if present)
                    /\ IF d = None
                       THEN /\ localBusy' = [localBusy EXCEPT ![c] = FALSE]
                            /\ localOwned' = [localOwned EXCEPT ![c] =
                                                 IF localEpoch[c] = wExpEpoch[w] THEN FALSE ELSE @]
                            /\ wpc' = [wpc EXCEPT ![w] = "idle"]
                            /\ snap' = [snap EXCEPT ![w] = <<>>]
                            /\ snapDl' = [snapDl EXCEPT ![w] = <<>>]
                            /\ UNCHANGED <<lock, shardShLocks, cand, wDone, wDoneClaims>>
                       ELSE \* Complete d atomically with 0 next claims, then evict lost shard lease
                            /\ lock' = [lock EXCEPT ![d] = w]
                            /\ localOwned' = [localOwned EXCEPT ![c] =
                                                 IF localEpoch[c] = wExpEpoch[w] THEN FALSE ELSE @]
                            /\ cand' = [cand EXCEPT ![w] = <<>>]
                            /\ wpc' = [wpc EXCEPT ![w] = "o_scan"]
                            /\ UNCHANGED <<localBusy, shardShLocks, wDone, wDoneClaims, snap, snapDl>>
    /\ UNCHANGED <<rows, dl, settled, nextId, shardOwner, shardLeased, shardEpoch, shardExLock,
                   localEpoch, alive, crashes, wExpEpoch, picked, ppc, pend, hpc, hsel, orderBad, running, pushing>>

OwnedPick(w) ==
    /\ wpc[w] = "o_scan"
    /\ cand[w] /= <<>>
    /\ Cardinality(picked[w]) < ClaimLimit
    /\ LET t == Head(cand[w]) IN
       /\ cand' = [cand EXCEPT ![w] = Tail(cand[w])]
       /\ IF t \in DOMAIN rows /\ rows[t].st = "ready" /\ lock[t] = None
             THEN /\ lock' = [lock EXCEPT ![t] = w]
                  /\ picked' = [picked EXCEPT ![w] = picked[w] \cup {t}]
                  /\ orderBad' = (orderBad \/ (~Fair /\ OrderViolation(w, t)))
             ELSE UNCHANGED <<lock, picked, orderBad>>
    /\ UNCHANGED <<rows, dl, settled, nextId, shardVars, alive, crashes,
                   wpc, wExpEpoch, wDone, wDoneClaims, snap, snapDl, ppc, pend, hpc, hsel, running, pushing>>

OwnedCommit(w) ==
    /\ wpc[w] = "o_scan"
    /\ (cand[w] = <<>> \/ Cardinality(picked[w]) = ClaimLimit)
    /\ LET c == NodeOf(w)
           d == wDone[w]
           baseRows == IF d = None THEN rows ELSE Drop(rows, d)
       IN /\ rows' = [i \in DOMAIN baseRows |->
                          IF i \in picked[w]
                          THEN [baseRows[i] EXCEPT !.st = "active", !.node = c, !.claims = @ + 1]
                          ELSE baseRows[i]]
          /\ settled' = IF d = None THEN settled ELSE settled \cup {d}
          /\ lock' = [i \in Ids |-> IF i \in picked[w] \/ i = d THEN None ELSE lock[i]]
          /\ running' = running \cup {Exec(i, rows[i].claims + 1, c) : i \in picked[w]}
          /\ shardShLocks' = shardShLocks \ {w}
          /\ localBusy' = [localBusy EXCEPT ![c] = FALSE]
          /\ wpc' = [wpc EXCEPT ![w] = "idle"]
          /\ wDone' = [wDone EXCEPT ![w] = None]
          /\ wDoneClaims' = [wDoneClaims EXCEPT ![w] = 0]
          /\ cand' = [cand EXCEPT ![w] = <<>>]
          /\ picked' = [picked EXCEPT ![w] = {}]
          /\ snap' = [snap EXCEPT ![w] = <<>>]
          /\ snapDl' = [snapDl EXCEPT ![w] = <<>>]
    /\ UNCHANGED <<dl, nextId, shardOwner, shardLeased, shardEpoch, shardExLock,
                   localOwned, localEpoch, alive, crashes, wExpEpoch, ppc, pend, hpc, hsel, orderBad, pushing>>

-----------------------------------------------------------------------------
(* Explicit-tx FOR UPDATE claim (lock_shards_with_context + singularBatchSql) *)

\* Statement 1: FOR UPDATE SKIP LOCKED on singular_shard, setting (node_id, lease_until, epoch = epoch + 1).
TxLockShard(w) ==
    /\ ~Fair
    /\ KindOf(w) = "x"
    /\ alive[NodeOf(w)]
    /\ wpc[w] = "idle"
    /\ shardExLock = None
    /\ shardShLocks = {}
    /\ CanChurnEpoch
    /\ \E i \in DOMAIN rows : rows[i].st = "ready"
    /\ shardExLock' = w
    /\ shardOwner' = NodeOf(w)
    /\ shardLeased' = TRUE
    /\ shardEpoch' = IF UseEpoch THEN shardEpoch + 1 ELSE shardEpoch
    /\ wpc' = [wpc EXCEPT ![w] = "x_locked"]
    /\ UNCHANGED <<rows, dl, settled, nextId, lock, shardShLocks, localOwned, localEpoch, localBusy,
                   alive, crashes, wExpEpoch, wDone, wDoneClaims, cand, picked, snap, snapDl,
                   ppc, pend, hpc, hsel, orderBad, running, pushing>>

\* Statement 2: takes a FRESH READ COMMITTED snapshot AFTER acquiring shardExLock.
TxTakeSnap(w) ==
    /\ wpc[w] = "x_locked"
    /\ LET heads == HeadCandidates(rows, dl) IN
       /\ cand' = [cand EXCEPT ![w] = SortCand(rows, heads)]
       /\ snap' = [snap EXCEPT ![w] = rows]
       /\ snapDl' = [snapDl EXCEPT ![w] = dl]
       /\ wpc' = [wpc EXCEPT ![w] = "x_scan"]
    /\ UNCHANGED <<rows, dl, settled, nextId, lock, shardVars, alive, crashes,
                   wExpEpoch, wDone, wDoneClaims, picked, ppc, pend, hpc, hsel, orderBad, running, pushing>>

TxPick(w) ==
    /\ wpc[w] = "x_scan"
    /\ cand[w] /= <<>>
    /\ Cardinality(picked[w]) < ClaimLimit
    /\ LET t == Head(cand[w]) IN
       /\ cand' = [cand EXCEPT ![w] = Tail(cand[w])]
       /\ IF t \in DOMAIN rows /\ rows[t].st = "ready" /\ lock[t] = None
             THEN /\ lock' = [lock EXCEPT ![t] = w]
                  /\ picked' = [picked EXCEPT ![w] = picked[w] \cup {t}]
                  /\ orderBad' = (orderBad \/ (~Fair /\ OrderViolation(w, t)))
             ELSE UNCHANGED <<lock, picked, orderBad>>
    /\ UNCHANGED <<rows, dl, settled, nextId, shardVars, alive, crashes,
                   wpc, wExpEpoch, wDone, wDoneClaims, snap, snapDl, ppc, pend, hpc, hsel, running, pushing>>

TxCommit(w) ==
    /\ wpc[w] = "x_scan"
    /\ (cand[w] = <<>> \/ Cardinality(picked[w]) = ClaimLimit)
    /\ LET c == NodeOf(w) IN
       /\ rows' = [i \in DOMAIN rows |->
                      IF i \in picked[w]
                      THEN [rows[i] EXCEPT !.st = "active", !.node = c, !.claims = @ + 1]
                      ELSE rows[i]]
       /\ lock' = [i \in Ids |-> IF i \in picked[w] THEN None ELSE lock[i]]
       /\ running' = running \cup {Exec(i, rows[i].claims + 1, c) : i \in picked[w]}
       /\ shardExLock' = None
       /\ wpc' = [wpc EXCEPT ![w] = "idle"]
       /\ cand' = [cand EXCEPT ![w] = <<>>]
       /\ picked' = [picked EXCEPT ![w] = {}]
       /\ snap' = [snap EXCEPT ![w] = <<>>]
       /\ snapDl' = [snapDl EXCEPT ![w] = <<>>]
    /\ UNCHANGED <<dl, settled, nextId, shardOwner, shardLeased, shardEpoch, shardShLocks,
                   localOwned, localEpoch, localBusy, alive, crashes,
                   wExpEpoch, wDone, wDoneClaims, ppc, pend, hpc, hsel, orderBad, pushing>>

-----------------------------------------------------------------------------
(* Work completion, retry, dead-letter, and crash *)

Held(c, t) ==
    /\ t \in DOMAIN rows
    /\ rows[t].st = "active"
    /\ rows[t].node = c
    /\ lock[t] = None
    /\ Exec(t, rows[t].claims, c) \in running

Complete(c, t) ==
    /\ Held(c, t)
    /\ running' = running \ {Exec(t, rows[t].claims, c)}
    /\ rows' = Drop(rows, t)
    /\ settled' = settled \cup {t}
    /\ UNCHANGED <<dl, nextId, lock, shardVars, alive, crashes, workerVars,
                   ppc, pend, hpc, hsel, orderBad, pushing>>

\* Counted retry with backoff, or Decision.later: waits, keeping its place in line
RetryLater(c, t) ==
    /\ Held(c, t)
    /\ running' = running \ {Exec(t, rows[t].claims, c)}
    /\ rows[t].retries < MaxRetries
    /\ rows' = [rows EXCEPT ![t].st = "waiting", ![t].node = None, ![t].retries = @ + 1]
    /\ UNCHANGED <<dl, settled, nextId, lock, shardVars, alive, crashes, workerVars,
                   ppc, pend, hpc, hsel, orderBad, pushing>>

\* retryIn(0) or later(now): ready again at once
RetryNow(c, t) ==
    /\ Held(c, t)
    /\ running' = running \ {Exec(t, rows[t].claims, c)}
    /\ rows[t].retries < MaxRetries
    /\ rows' = [rows EXCEPT ![t].st = "ready", ![t].node = None, ![t].retries = @ + 1]
    /\ UNCHANGED <<dl, settled, nextId, lock, shardVars, alive, crashes, workerVars,
                   ppc, pend, hpc, hsel, orderBad, pushing>>

DeadLetter(c, t) ==
    /\ Held(c, t)
    /\ running' = running \ {Exec(t, rows[t].claims, c)}
    /\ rows' = Drop(rows, t)
    /\ dl' = Set(dl, t, rows[t].key)
    /\ UNCHANGED <<settled, nextId, lock, shardVars, alive, crashes, workerVars,
                   ppc, pend, hpc, hsel, orderBad, pushing>>

\* Handler Decision.suspend: atomically transitions active -> suspended (state = 3)
Suspend(c, t) ==
    /\ LaneBlocking = "dead_and_suspended"
    /\ Held(c, t)
    /\ running' = running \ {Exec(t, rows[t].claims, c)}
    /\ rows[t].retries < MaxRetries
    /\ rows' = [rows EXCEPT ![t].st = "suspended", ![t].node = None, ![t].retries = @ + 1]
    /\ UNCHANGED <<dl, settled, nextId, lock, shardVars, alive, crashes, workerVars,
                   ppc, pend, hpc, hsel, orderBad, pushing>>

\* A crash aborts the node's open claims (its sessions end, so its locks go); its active tasks
\* stay active until the housekeeper requeues them.
Crash(c) ==
    /\ alive[c]
    /\ crashes < MaxCrashes
    /\ LET myW == {w \in Workers : NodeOf(w) = c} IN
       /\ alive' = [alive EXCEPT ![c] = FALSE]
       /\ crashes' = crashes + 1
       /\ running' = {e \in running : e.node /= c}
       /\ lock' = [i \in Ids |-> IF lock[i] \in myW THEN None ELSE lock[i]]
       /\ shardExLock' = IF shardExLock \in myW THEN None ELSE shardExLock
       /\ shardShLocks' = shardShLocks \ myW
       /\ localOwned' = [localOwned EXCEPT ![c] = FALSE]
       /\ localBusy' = [localBusy EXCEPT ![c] = FALSE]
       /\ wpc' = [w \in Workers |-> IF w \in myW THEN "idle" ELSE wpc[w]]
       /\ wDone' = [w \in Workers |-> IF w \in myW THEN None ELSE wDone[w]]
       /\ wDoneClaims' = [w \in Workers |-> IF w \in myW THEN 0 ELSE wDoneClaims[w]]
       /\ cand' = [w \in Workers |-> IF w \in myW THEN <<>> ELSE cand[w]]
       /\ picked' = [w \in Workers |-> IF w \in myW THEN {} ELSE picked[w]]
       /\ snap' = [w \in Workers |-> IF w \in myW THEN <<>> ELSE snap[w]]
       /\ snapDl' = [w \in Workers |-> IF w \in myW THEN <<>> ELSE snapDl[w]]
    /\ UNCHANGED <<rows, dl, settled, nextId, shardOwner, shardLeased, shardEpoch, localEpoch,
                   wExpEpoch, ppc, pend, hpc, hsel, orderBad, pushing>>

-----------------------------------------------------------------------------
(* Housekeeping *)

\* A waiting task falls due (time is abstract); FOR UPDATE SKIP LOCKED
Promote(t) ==
    /\ t \in DOMAIN rows
    /\ rows[t].st = "waiting"
    /\ lock[t] = None
    /\ rows' = [rows EXCEPT ![t].st = "ready"]
    /\ UNCHANGED <<dl, settled, nextId, lock, shardVars, alive, crashes, workerVars,
                   ppc, pend, hpc, hsel, orderBad, running, pushing>>

\* Requeue statement 1: read the crashed nodes' active tasks with their claim counts
RequeueSelect ==
    /\ hpc = "idle"
    /\ \E i \in DOMAIN rows : rows[i].st = "active" /\ ~alive[rows[i].node]
    /\ hsel' = {<<i, rows[i].claims>> : i \in {j \in DOMAIN rows : rows[j].st = "active" /\ ~alive[rows[j].node]}}
    /\ hpc' = "selected"
    /\ UNCHANGED <<rows, dl, settled, nextId, lock, shardVars, alive, crashes, workerVars,
                   ppc, pend, orderBad, running, pushing>>

\* Requeue statement 2 and commit: fenced on (task_id, claims, state = active)
RequeueApply ==
    /\ hpc = "selected"
    /\ LET ok == {i \in DOMAIN rows : rows[i].st = "active" /\ lock[i] = None /\ <<i, rows[i].claims>> \in hsel}
       IN rows' = [i \in DOMAIN rows |->
                      IF i \in ok THEN [rows[i] EXCEPT !.st = "ready", !.node = None] ELSE rows[i]]
    /\ hpc' = "idle"
    /\ hsel' = {}
    /\ UNCHANGED <<dl, settled, nextId, lock, shardVars, alive, crashes, workerVars,
                   ppc, pend, orderBad, running, pushing>>

-----------------------------------------------------------------------------
(* Operator *)

\* A new task (new id, priority 1) replaces the dead letter
Revive(d) ==
    /\ d \in DOMAIN dl
    /\ nextId <= MaxId
    /\ rows' = Set(rows, nextId, Row(dl[d], 1, "ready", FALSE))
    /\ dl' = Drop(dl, d)
    /\ settled' = settled \cup {d}
    /\ nextId' = nextId + 1
    /\ UNCHANGED <<lock, shardVars, alive, crashes, workerVars, ppc, pend, hpc, hsel, orderBad, running, pushing>>

Discard(d) ==
    /\ d \in DOMAIN dl
    /\ dl' = Drop(dl, d)
    /\ settled' = settled \cup {d}
    /\ UNCHANGED <<rows, nextId, lock, shardVars, alive, crashes, workerVars,
                   ppc, pend, hpc, hsel, orderBad, running, pushing>>

Resume(t) ==
    /\ t \in DOMAIN rows
    /\ rows[t].st = "suspended"
    /\ lock[t] = None
    /\ rows' = [rows EXCEPT ![t].st = "ready"]
    /\ UNCHANGED <<dl, settled, nextId, lock, shardVars, alive, crashes, workerVars,
                   ppc, pend, hpc, hsel, orderBad, running, pushing>>

-----------------------------------------------------------------------------
PushStep(p) ==
    \/ \E k \in Keys, prio \in Prios, delayed \in BOOLEAN :
          PushAppend(p, k, prio, delayed) \/ PushCoalesce(p, k, prio, delayed)
    \/ PushCommit(p)

OwnedWorkerStep(w) ==
    \/ OwnedSnap(w)
    \/ \E t \in DOMAIN rows : OwnedCompleteSnap(w, t)
    \/ OwnedLockShare(w)
    \/ OwnedPick(w)
    \/ OwnedCommit(w)

TxWorkerStep(w) ==
    \/ TxLockShard(w)
    \/ TxTakeSnap(w)
    \/ TxPick(w)
    \/ TxCommit(w)

WorkStep(c) == \E t \in DOMAIN rows :
    Complete(c, t) \/ RetryLater(c, t) \/ RetryNow(c, t) \/ DeadLetter(c, t) \/ Suspend(c, t)

HousekeepStep == (\E t \in DOMAIN rows : Promote(t)) \/ RequeueSelect \/ RequeueApply

OperatorStep ==
    \/ \E d \in DOMAIN dl : Revive(d) \/ Discard(d)
    \/ \E t \in DOMAIN rows : Resume(t)

Next ==
    \/ \E p \in Pushers : PushStep(p)
    \/ StopPushing
    \/ \E c \in Claimers : AcquireShard(c) \/ WorkStep(c) \/ Crash(c)
    \/ ExpireShardLease
    \/ \E w \in Workers : OwnedWorkerStep(w) \/ TxWorkerStep(w)
    \/ HousekeepStep
    \/ OperatorStep

Spec == Init /\ [][Next]_vars

\* Liveness: pushing eventually stops, pushes commit, a live node acquires the shard when needed,
\* in-flight claims and owned-shard claims progress, live nodes finish what they claimed,
\* housekeeping keeps running, and the operator eventually handles each dead letter.
Fairness ==
    /\ WF_vars(StopPushing)
    /\ \A p \in Pushers : WF_vars(PushCommit(p))
    /\ \A c \in Claimers : WF_vars(NeedsLeaseRecovery /\ AcquireShard(c))
    /\ \A w \in Workers : WF_vars(OwnedSnap(w) \/ OwnedLockShare(w) \/ OwnedPick(w) \/ OwnedCommit(w))
    /\ \A w \in Workers : WF_vars(TxTakeSnap(w) \/ TxPick(w) \/ TxCommit(w))
    /\ \A c \in Claimers : WF_vars(alive[c] /\ \E t \in DOMAIN rows : Complete(c, t) \/ DeadLetter(c, t))
    /\ \A t \in Ids : WF_vars(Promote(t))
    /\ WF_vars(RequeueSelect \/ RequeueApply)
    /\ WF_vars(\E d \in DOMAIN dl : Discard(d))
    /\ WF_vars(\E t \in DOMAIN rows : Resume(t))

FairSpec == Spec /\ Fairness

-----------------------------------------------------------------------------
(* Properties *)

TypeOK ==
    /\ DOMAIN rows \subseteq Ids
    /\ \A i \in DOMAIN rows :
          /\ rows[i].key \in Keys
          /\ rows[i].prio \in Prios
          /\ rows[i].st \in {"ready", "active", "waiting", "suspended"}
          /\ (rows[i].st = "active") <=> (rows[i].node \in Claimers)
    /\ DOMAIN dl \subseteq Ids
    /\ nextId \in 1..(MaxId + 1)
    /\ shardOwner \in Claimers \cup {None}
    /\ shardExLock \in Workers \cup {None}
    /\ shardShLocks \subseteq Workers
    /\ ~(shardExLock /= None /\ shardShLocks /= {})

BeingDeleted == {wDone[w] : w \in {u \in Workers : wpc[u] = "o_scan" /\ wDone[u] /= None}}

\* At most one task per key (Cap under FAIR) is active, counting claims that have locked a task and not yet committed
\* (excluding a row already deleted by `del` inside an in-flight fused completeAndClaim statement).
Mutex ==
    \A k \in Keys :
        Cardinality({i \in DOMAIN rows :
            rows[i].key = k /\ ((rows[i].st = "active" /\ i \notin BeingDeleted) \/ i \in AllPicked)}) <= Limit

\* Under LaneBlocking /= "none", no task for a key is active (or being activated) while a dead letter
\* exists for that key.
DeadLetterBlocks ==
    LaneBlocking = "none" \/
    \A k \in Keys :
        (\E d \in DOMAIN dl : dl[d] = k) =>
            {i \in DOMAIN rows :
                rows[i].key = k /\ ((rows[i].st = "active" /\ i \notin BeingDeleted) \/ i \in AllPicked)} = {}

\* Under LaneBlocking = "dead_and_suspended", no task for a key is active (or being activated) while a
\* suspended task exists for that key.
SuspendedBlocks ==
    LaneBlocking /= "dead_and_suspended" \/
    \A k \in Keys :
        (\E s \in DOMAIN rows : rows[s].key = k /\ rows[s].st = "suspended") =>
            {i \in DOMAIN rows :
                rows[i].key = k /\ ((rows[i].st = "active" /\ i \notin BeingDeleted) \/ i \in AllPicked)} = {}

\* At most one execution per key (Cap under FAIR) on nodes that hold their lease.
ExecMutex == \A k \in Keys : Cardinality({e \in running : e.key = k}) <= Limit

\* A live node's execution is never taken from under it: its row stays active, on that node, with
\* that claim count, until the node itself finishes it
ExecHeld ==
    \A e \in running :
        e.id \in DOMAIN rows /\ rows[e.id].st = "active" /\ rows[e.id].claims = e.claims /\ rows[e.id].node = e.node

Order == ~orderBad

\* Every task id handed out is in exactly one place
NoLostTask ==
    /\ DOMAIN rows \cap DOMAIN dl = {}
    /\ DOMAIN rows \cap settled = {}
    /\ DOMAIN dl \cap settled = {}
    /\ OpenInserts \cap (DOMAIN rows \cup DOMAIN dl \cup settled) = {}
    /\ DOMAIN rows \cup DOMAIN dl \cup settled \cup OpenInserts = 1..(nextId - 1)

\* Nothing wedges: every queued task eventually leaves the queue (it finishes or is dead-lettered),
\* and every dead letter is eventually handled
Drains ==
    /\ \A i \in Ids : (i \in DOMAIN rows) ~> (i \notin DOMAIN rows)
    /\ \A i \in Ids : (i \in DOMAIN dl) ~> (i \notin DOMAIN dl)

Symmetry == {pk @@ pc @@ pp : pk \in Permutations(Keys), pc \in Permutations(Claimers), pp \in Permutations(Pushers)}
=============================================================================
