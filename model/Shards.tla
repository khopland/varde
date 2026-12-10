------------------------------- MODULE Shards -------------------------------
(***************************************************************************)
(* Varde's SINGULAR protocol under READ COMMITTED, one SQL statement per   *)
(* step, as implemented in R__varde_functions.sql.                          *)
(*                                                                          *)
(*  - push (_push_batch): a lock-free INSERT, visible only at commit, so    *)
(*    task_id order is not commit order. COALESCE is INSERT .. ON CONFLICT  *)
(*    on the partial unique index (coalescable, claims = 0, state IN (0,2)) *)
(*    and waits on a conflicting row lock or an open conflicting insert.    *)
(*  - claim (_claim, SINGULAR path): shard try-lock; a candidate query in a *)
(*    fresh snapshot taken after the lock (_singular_candidates); per       *)
(*    candidate, the first one seen for a key is its head, locked with      *)
(*    FOR UPDATE SKIP LOCKED (re-checked against the newest committed       *)
(*    version), and a locked head skips the whole key; activation commits   *)
(*    with the claim.                                                       *)
(*  - fail / later (_fail_batch, _later_batch): fenced on (task, claims,    *)
(*    node, active); back to waiting (backoff, keeps its place) or ready.   *)
(*  - dead letter (_fail_batch), revive and discard of dead letters.        *)
(*  - housekeeping (_promote_and_expire): promote with SKIP LOCKED, and the *)
(*    two-statement fenced requeue of a crashed node's active tasks.        *)
(*  - node crash: in-flight transactions abort; the node's last commands    *)
(*    may still arrive and must be fenced.                                  *)
(*                                                                          *)
(* All keys share one shard: keys on different shards take different        *)
(* advisory locks and never interact, so one shard is the contended case.   *)
(* Time is abstract: any waiting task may become due.                       *)
(*                                                                          *)
(* Properties (Ordering.SINGULAR Javadoc):                                  *)
(*  - Mutex: at most one active (or being-activated) task per key.          *)
(*  - ExecMutex, ExecHeld: a live node's execution is the only one for its  *)
(*    key, and no requeue or stale command takes it from under the node.    *)
(*  - Order: a claim never takes a task while a task that precedes it       *)
(*    (higher priority, or same priority and lower id, among ready tasks;   *)
(*    any lower id among claimed tasks waiting to run again; a blocking     *)
(*    dead letter) was visible to the claim's snapshot and still precedes   *)
(*    it. Tasks that only reached that position after the snapshot (a push  *)
(*    or COALESCE committed later, a promotion) are the documented          *)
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
    Claimers,    \* worker nodes; each claims and runs the tasks it claimed
    Pushers,     \* application transactions that push
    MaxId,       \* bound on task ids (pushes and revives)
    MaxRetries,  \* bound on fail/later per task, so runs terminate
    MaxCrashes,  \* bound on node crashes
    ClaimLimit,  \* batch size of one claim
    BlockDL,     \* blockLaneOnDeadLetter
    PushesStop,  \* liveness only: the application eventually stops pushing
    None         \* a model value: no lock holder, no node, no pending write

Prios == {0, 1}
Ids == 1..MaxId

VARIABLES
    rows,       \* committed run_queue: id -> [key, prio, st, claims, node, coal, retries]
    dl,         \* committed dead_letter: id -> key
    settled,    \* ids that finished, were discarded, or were replaced by a revive
    nextId,     \* task_id_seq
    lock,       \* row locks: id -> holder (claimer, pusher) or None
    shardLock,  \* the shard's advisory lock: claimer or None
    alive,      \* claimer -> BOOLEAN
    crashes,
    cpc,        \* claimer phase: "idle" | "locked" | "scan"
    cand,       \* remaining candidates, in claim order
    seen,       \* keys whose head this claim has looked at
    picked,     \* ids this claim has locked and will activate at commit
    snap,       \* the claim's candidate snapshot of rows
    snapDL,     \* ... and of dead letters
    ppc,        \* pusher phase: "idle" | "open"
    pend,       \* pusher's uncommitted write
    hpc,        \* housekeeper requeue phase: "idle" | "selected"
    hsel,       \* requeue phase 1 result: set of <<id, claims>>
    orderBad,   \* history: a claim broke the order property
    running,    \* history: executions started by a claim and not yet finished by a live node
    pushing     \* the application still pushes

vars == <<rows, dl, settled, nextId, lock, shardLock, alive, crashes,
          cpc, cand, seen, picked, snap, snapDL, ppc, pend, hpc, hsel, orderBad, running, pushing>>

claimVars == <<cpc, cand, seen, picked, snap, snapDL>>

-----------------------------------------------------------------------------
(* Helpers *)

Row(k, p, st, coal) ==
    [key |-> k, prio |-> p, st |-> st, claims |-> 0, node |-> None, coal |-> coal, retries |-> 0]

Set(f, i, v) == (i :> v) @@ f
Drop(f, i) == [j \in DOMAIN f \ {i} |-> f[j]]

KeyOf(i) == rows[i].key

\* _singular_candidates: ready, no active task for the key, no earlier claimed task waiting to run
\* again, and no dead letter when the lane blocks on one
Eligible(R, D, i) ==
    /\ R[i].st = "ready"
    /\ ~\E a \in DOMAIN R : R[a].key = R[i].key /\ R[a].st = "active"
    /\ ~\E w \in DOMAIN R : R[w].key = R[i].key /\ R[w].st = "waiting" /\ R[w].claims > 0 /\ w < i
    /\ ~(BlockDL /\ \E d \in DOMAIN D : D[d] = R[i].key)

ClaimsBefore(R, i, j) == R[i].prio > R[j].prio \/ (R[i].prio = R[j].prio /\ i < j)

RECURSIVE SortCand(_, _)
SortCand(R, S) ==
    IF S = {} THEN <<>>
    ELSE LET b == CHOOSE i \in S : \A j \in S : i = j \/ ClaimsBefore(R, i, j)
         IN <<b>> \o SortCand(R, S \ {b})

\* A claimed task waiting to run again keeps its place: tasks pushed after it wait too
HeldBehindRetry(R, u) ==
    \E w \in DOMAIN R : R[w].key = R[u].key /\ R[w].st = "waiting" /\ R[w].claims > 0 /\ w < u

\* u must run before t (same key), per Ordering.SINGULAR. Priority, then id, orders the ready tasks
\* that are free to run; a ready task held behind a waiting retry does not hold back earlier tasks
\* (see TlaCounterexampleReplayTest#higherPriorityTaskHeldBehindRetryDoesNotHoldBackEarlierTasks).
Precedes(R, u, t) ==
    \/ /\ R[u].st = "ready"
       /\ ~HeldBehindRetry(R, u)
       /\ R[u].prio > R[t].prio \/ (R[u].prio = R[t].prio /\ u < t)
    \/ R[u].st = "waiting" /\ R[u].claims > 0 /\ u < t

\* Activating t now breaks the order if a task the claim saw ahead of t, and that has not
\* changed position since, is still ahead of it; or a blocking dead letter it saw is still there.
OrderViolation(c, t) ==
    \/ \E u \in (DOMAIN rows \cap DOMAIN snap[c]) \ {t} :
          /\ rows[u].key = KeyOf(t)
          /\ Precedes(snap[c], u, t)
          /\ Precedes(rows, u, t)
    \/ BlockDL /\ \E d \in DOMAIN dl \cap snapDL[c] : dl[d] = KeyOf(t)

Exec(i, n, c) == [id |-> i, claims |-> n, node |-> c, key |-> rows[i].key]

AllPicked == UNION {picked[c] : c \in Claimers}

OpenInserts == {pend[p].id : p \in {q \in Pushers : pend[q] /= None /\ pend[q].op = "ins"}}

-----------------------------------------------------------------------------
Init ==
    /\ rows = <<>>
    /\ dl = <<>>
    /\ settled = {}
    /\ nextId = 1
    /\ lock = [i \in Ids |-> None]
    /\ shardLock = None
    /\ alive = [c \in Claimers |-> TRUE]
    /\ crashes = 0
    /\ cpc = [c \in Claimers |-> "idle"]
    /\ cand = [c \in Claimers |-> <<>>]
    /\ seen = [c \in Claimers |-> {}]
    /\ picked = [c \in Claimers |-> {}]
    /\ snap = [c \in Claimers |-> <<>>]
    /\ snapDL = [c \in Claimers |-> {}]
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
    /\ UNCHANGED <<rows, dl, settled, lock, shardLock, alive, crashes, claimVars, hpc, hsel, orderBad, running, pushing>>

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
                                 \* run_at = LEAST(old, new): ready unless both are in the future
                                 !.st = IF delayed /\ rows[i].st = "waiting" THEN "waiting" ELSE "ready"]]]
             /\ UNCHANGED nextId
    /\ ppc' = [ppc EXCEPT ![p] = "open"]
    /\ UNCHANGED <<rows, dl, settled, shardLock, alive, crashes, claimVars, hpc, hsel, orderBad, running, pushing>>

\* Liveness is about what happens once pushing stops: an endless stream of COALESCE pushes onto one
\* row could hold its lock at every SKIP LOCKED attempt
StopPushing ==
    /\ PushesStop
    /\ pushing
    /\ pushing' = FALSE
    /\ UNCHANGED <<rows, dl, settled, nextId, lock, shardLock, alive, crashes, claimVars, ppc, pend, hpc, hsel,
                   orderBad, running>>

PushCommit(p) ==
    /\ ppc[p] = "open"
    /\ rows' = Set(rows, pend[p].id, pend[p].rec)
    /\ lock' = IF pend[p].op = "upd" THEN [lock EXCEPT ![pend[p].id] = None] ELSE lock
    /\ pend' = [pend EXCEPT ![p] = None]
    /\ ppc' = [ppc EXCEPT ![p] = "idle"]
    /\ UNCHANGED <<dl, settled, nextId, shardLock, alive, crashes, claimVars, hpc, hsel, orderBad, running, pushing>>

-----------------------------------------------------------------------------
(* Claim: try-lock, candidate statement, one head lock per step, commit *)

ClaimLockShard(c) ==
    /\ alive[c]
    /\ cpc[c] = "idle"
    /\ shardLock = None
    /\ \E i \in DOMAIN rows : rows[i].st = "ready"     \* the per-shard "anything ready" probe
    /\ shardLock' = c
    /\ cpc' = [cpc EXCEPT ![c] = "locked"]
    /\ UNCHANGED <<rows, dl, settled, nextId, lock, alive, crashes, cand, seen, picked, snap, snapDL,
                   ppc, pend, hpc, hsel, orderBad, running, pushing>>

\* A separate statement after the lock: a fresh READ COMMITTED snapshot
ClaimCandidates(c) ==
    /\ cpc[c] = "locked"
    /\ cand' = [cand EXCEPT ![c] = SortCand(rows, {i \in DOMAIN rows : Eligible(rows, dl, i)})]
    /\ snap' = [snap EXCEPT ![c] = rows]
    /\ snapDL' = [snapDL EXCEPT ![c] = DOMAIN dl]
    /\ cpc' = [cpc EXCEPT ![c] = "scan"]
    /\ UNCHANGED <<rows, dl, settled, nextId, lock, shardLock, alive, crashes, seen, picked,
                   ppc, pend, hpc, hsel, orderBad, running, pushing>>

\* The first candidate seen for a key is its head: SELECT .. WHERE task_id = t AND state = 0
\* FOR UPDATE SKIP LOCKED, evaluated on the newest committed version. Later candidates for a
\* key already seen are skipped, whether or not its head was taken.
ClaimHead(c) ==
    /\ cpc[c] = "scan"
    /\ cand[c] /= <<>>
    /\ Cardinality(picked[c]) < ClaimLimit
    /\ LET t == Head(cand[c]) IN
       /\ cand' = [cand EXCEPT ![c] = Tail(cand[c])]
       /\ IF snap[c][t].key \notin seen[c]
             THEN /\ seen' = [seen EXCEPT ![c] = seen[c] \cup {snap[c][t].key}]
                  /\ IF t \in DOMAIN rows /\ rows[t].st = "ready" /\ lock[t] = None
                        THEN /\ lock' = [lock EXCEPT ![t] = c]
                             /\ picked' = [picked EXCEPT ![c] = picked[c] \cup {t}]
                             /\ orderBad' = (orderBad \/ OrderViolation(c, t))
                        ELSE UNCHANGED <<lock, picked, orderBad>>
             ELSE UNCHANGED <<seen, lock, picked, orderBad>>
    /\ UNCHANGED <<rows, dl, settled, nextId, shardLock, alive, crashes, cpc, snap, snapDL,
                   ppc, pend, hpc, hsel, running, pushing>>

ClaimCommit(c) ==
    /\ cpc[c] = "scan"
    /\ cand[c] = <<>> \/ Cardinality(picked[c]) = ClaimLimit
    /\ rows' = [i \in DOMAIN rows |->
                   IF i \in picked[c]
                   THEN [rows[i] EXCEPT !.st = "active", !.node = c, !.claims = @ + 1]
                   ELSE rows[i]]
    /\ lock' = [i \in Ids |-> IF i \in picked[c] THEN None ELSE lock[i]]
    /\ running' = running \cup {Exec(i, rows[i].claims + 1, c) : i \in picked[c]}
    /\ shardLock' = None
    /\ cpc' = [cpc EXCEPT ![c] = "idle"]
    /\ cand' = [cand EXCEPT ![c] = <<>>]
    /\ seen' = [seen EXCEPT ![c] = {}]
    /\ picked' = [picked EXCEPT ![c] = {}]
    /\ snap' = [snap EXCEPT ![c] = <<>>]
    /\ snapDL' = [snapDL EXCEPT ![c] = {}]
    /\ UNCHANGED <<dl, settled, nextId, alive, crashes, ppc, pend, hpc, hsel, orderBad, pushing>>

-----------------------------------------------------------------------------
(* The node that claimed a task finishes it. Each is one fenced statement plus commit; a crashed *)
(* node's late commands take the same path and must be fenced out after a requeue.              *)

Held(c, t) == t \in DOMAIN rows /\ rows[t].st = "active" /\ rows[t].node = c

Complete(c, t) ==
    /\ Held(c, t)
    /\ running' = running \ {Exec(t, rows[t].claims, c)}
    /\ rows' = Drop(rows, t)
    /\ settled' = settled \cup {t}
    /\ UNCHANGED <<dl, nextId, lock, shardLock, alive, crashes, claimVars, ppc, pend, hpc, hsel, orderBad, pushing>>

\* Counted retry with backoff, or Decision.later: waits, keeping its place in line
RetryLater(c, t) ==
    /\ Held(c, t)
    /\ running' = running \ {Exec(t, rows[t].claims, c)}
    /\ rows[t].retries < MaxRetries
    /\ rows' = [rows EXCEPT ![t].st = "waiting", ![t].node = None, ![t].retries = @ + 1]
    /\ UNCHANGED <<dl, settled, nextId, lock, shardLock, alive, crashes, claimVars, ppc, pend, hpc, hsel, orderBad, pushing>>

\* retryIn(0) or later(now): ready again at once
RetryNow(c, t) ==
    /\ Held(c, t)
    /\ running' = running \ {Exec(t, rows[t].claims, c)}
    /\ rows[t].retries < MaxRetries
    /\ rows' = [rows EXCEPT ![t].st = "ready", ![t].node = None, ![t].retries = @ + 1]
    /\ UNCHANGED <<dl, settled, nextId, lock, shardLock, alive, crashes, claimVars, ppc, pend, hpc, hsel, orderBad, pushing>>

DeadLetter(c, t) ==
    /\ Held(c, t)
    /\ running' = running \ {Exec(t, rows[t].claims, c)}
    /\ rows' = Drop(rows, t)
    /\ dl' = Set(dl, t, rows[t].key)
    /\ UNCHANGED <<settled, nextId, lock, shardLock, alive, crashes, claimVars, ppc, pend, hpc, hsel, orderBad, pushing>>

\* A crash aborts the node's open claim (its session ends, so its locks go); its active tasks
\* stay active until the housekeeper requeues them.
Crash(c) ==
    /\ alive[c]
    /\ crashes < MaxCrashes
    /\ alive' = [alive EXCEPT ![c] = FALSE]
    /\ crashes' = crashes + 1
    /\ running' = {e \in running : e.node /= c}
    /\ lock' = [i \in Ids |-> IF lock[i] = c THEN None ELSE lock[i]]
    /\ shardLock' = IF shardLock = c THEN None ELSE shardLock
    /\ cpc' = [cpc EXCEPT ![c] = "idle"]
    /\ cand' = [cand EXCEPT ![c] = <<>>]
    /\ seen' = [seen EXCEPT ![c] = {}]
    /\ picked' = [picked EXCEPT ![c] = {}]
    /\ snap' = [snap EXCEPT ![c] = <<>>]
    /\ snapDL' = [snapDL EXCEPT ![c] = {}]
    /\ UNCHANGED <<rows, dl, settled, nextId, ppc, pend, hpc, hsel, orderBad, pushing>>

-----------------------------------------------------------------------------
(* Housekeeping *)

\* A waiting task falls due (time is abstract); FOR UPDATE SKIP LOCKED
Promote(t) ==
    /\ t \in DOMAIN rows
    /\ rows[t].st = "waiting"
    /\ lock[t] = None
    /\ rows' = [rows EXCEPT ![t].st = "ready"]
    /\ UNCHANGED <<dl, settled, nextId, lock, shardLock, alive, crashes, claimVars, ppc, pend, hpc, hsel, orderBad, running, pushing>>

\* Requeue statement 1: read the crashed nodes' active tasks with their claim counts
RequeueSelect ==
    /\ hpc = "idle"
    /\ \E i \in DOMAIN rows : rows[i].st = "active" /\ ~alive[rows[i].node]
    /\ hsel' = {<<i, rows[i].claims>> : i \in {j \in DOMAIN rows : rows[j].st = "active" /\ ~alive[rows[j].node]}}
    /\ hpc' = "selected"
    /\ UNCHANGED <<rows, dl, settled, nextId, lock, shardLock, alive, crashes, claimVars, ppc, pend, orderBad, running, pushing>>

\* Requeue statement 2 and commit: fenced on (task_id, claims, state = active)
RequeueApply ==
    /\ hpc = "selected"
    /\ LET ok == {i \in DOMAIN rows : rows[i].st = "active" /\ <<i, rows[i].claims>> \in hsel}
       IN rows' = [i \in DOMAIN rows |->
                      IF i \in ok THEN [rows[i] EXCEPT !.st = "ready", !.node = None] ELSE rows[i]]
    /\ hpc' = "idle"
    /\ hsel' = {}
    /\ UNCHANGED <<dl, settled, nextId, lock, shardLock, alive, crashes, claimVars, ppc, pend, orderBad, running, pushing>>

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
    /\ UNCHANGED <<lock, shardLock, alive, crashes, claimVars, ppc, pend, hpc, hsel, orderBad, running, pushing>>

Discard(d) ==
    /\ d \in DOMAIN dl
    /\ dl' = Drop(dl, d)
    /\ settled' = settled \cup {d}
    /\ UNCHANGED <<rows, nextId, lock, shardLock, alive, crashes, claimVars, ppc, pend, hpc, hsel, orderBad, running, pushing>>

-----------------------------------------------------------------------------
PushStep(p) ==
    \/ \E k \in Keys, prio \in Prios, delayed \in BOOLEAN :
          PushAppend(p, k, prio, delayed) \/ PushCoalesce(p, k, prio, delayed)
    \/ PushCommit(p)

ClaimStep(c) == ClaimLockShard(c) \/ ClaimCandidates(c) \/ ClaimHead(c) \/ ClaimCommit(c)

WorkStep(c) == \E t \in DOMAIN rows :
    Complete(c, t) \/ RetryLater(c, t) \/ RetryNow(c, t) \/ DeadLetter(c, t)

HousekeepStep == (\E t \in DOMAIN rows : Promote(t)) \/ RequeueSelect \/ RequeueApply

OperatorStep == \E d \in DOMAIN dl : Revive(d) \/ Discard(d)

Next ==
    \/ \E p \in Pushers : PushStep(p)
    \/ StopPushing
    \/ \E c \in Claimers : ClaimStep(c) \/ WorkStep(c) \/ Crash(c)
    \/ HousekeepStep
    \/ OperatorStep

Spec == Init /\ [][Next]_vars

\* Liveness: pushing eventually stops, pushes commit, claims run to completion, nodes finish what they claimed (a crashed
\* node's tasks are requeued instead), housekeeping keeps running, and the operator eventually
\* revives or discards each dead letter. Pushing and crashing are not forced.
Fairness ==
    /\ WF_vars(StopPushing)
    /\ \A p \in Pushers : WF_vars(PushCommit(p))
    /\ \A c \in Claimers : WF_vars(ClaimStep(c))
    /\ \A c \in Claimers : WF_vars(alive[c] /\ \E t \in DOMAIN rows : Complete(c, t) \/ DeadLetter(c, t))
    /\ \A t \in Ids : WF_vars(Promote(t))
    /\ WF_vars(RequeueSelect \/ RequeueApply)
    /\ WF_vars(\E d \in DOMAIN dl : Discard(d))

FairSpec == Spec /\ Fairness

-----------------------------------------------------------------------------
(* Properties *)

TypeOK ==
    /\ DOMAIN rows \subseteq Ids
    /\ \A i \in DOMAIN rows :
          /\ rows[i].key \in Keys
          /\ rows[i].prio \in Prios
          /\ rows[i].st \in {"ready", "active", "waiting"}
          /\ (rows[i].st = "active") <=> (rows[i].node \in Claimers)
    /\ DOMAIN dl \subseteq Ids
    /\ nextId \in 1..(MaxId + 1)
    /\ shardLock \in Claimers \cup {None}

\* At most one task per key is active, counting claims that have locked a task and not yet committed
Mutex ==
    \A k \in Keys :
        Cardinality({i \in DOMAIN rows : rows[i].key = k /\ (rows[i].st = "active" \/ i \in AllPicked)}) <= 1

\* At most one execution per key on nodes that hold their lease. A crashed node's last execution
\* may still be running somewhere (the lease caveat); fencing makes sure it can no longer commit.
ExecMutex == \A k \in Keys : Cardinality({e \in running : e.key = k}) <= 1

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

Symmetry == Permutations(Keys) \cup Permutations(Claimers) \cup Permutations(Pushers)
=============================================================================
