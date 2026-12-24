------------------------------- MODULE Claims -------------------------------
(***************************************************************************)
(* Varde's keyed claims (SINGULAR and FAIR) under READ COMMITTED, as        *)
(* implemented in varde-core/.../engine/sql, with one step for each point   *)
(* where another transaction can get in between.                            *)
(*                                                                          *)
(*  - push (task/push.sql): a plain INSERT, visible only at commit, so      *)
(*    task_id order is not commit order. COALESCE is INSERT .. ON CONFLICT  *)
(*    on run_queue_coalesce_uq and waits on a conflicting row lock or an    *)
(*    open conflicting insert.                                              *)
(*  - commit and claim (Committer, TaskStore.commit): up to three           *)
(*    statements in one transaction, each with a snapshot of its own:       *)
(*      1. task/complete.sql or task/settle.sql ends an attempt, fenced on  *)
(*         (task_id, claims).                                               *)
(*      2. claim/singular.sql or claim/fair.sql picks from its snapshot,    *)
(*         locks with SKIP LOCKED, and marks the tasks as running. Each     *)
(*         running task takes a slot of its key in run_queue_lane_uq. The   *)
(*         index waits for a transaction that holds the slot but has not    *)
(*         committed, and fails the claim when the slot turns out taken.    *)
(*      3. claim/lane_check.sql, with LaneBlocking, puts back the tasks of  *)
(*         keys that something blocked since the snapshot of the claim.     *)
(*    When the claim fails, the end of the attempt commits without it.      *)
(*    Claims also take advisory locks on keys. Those only send concurrent   *)
(*    claims to different keys, so the model leaves them out.               *)
(*  - the answer to a commit may get lost: the node ends the attempt again, *)
(*    and puts back claims it never heard of (NodeLease.requeueLost).       *)
(*  - housekeeping: promote with SKIP LOCKED, and requeue of the tasks of   *)
(*    dead nodes, fenced on (task_id, claims).                              *)
(*  - a node loses its lease because it crashed, which ends its             *)
(*    transaction, or because it was silent for too long; then its          *)
(*    transaction and its attempts may still try to commit. It then gets a  *)
(*    new lease, which is a new node to the others (NodeLease.rejoin), or   *)
(*    finds that its lease still holds and has only dropped some attempts.  *)
(*  - an operator revives and discards dead letters and resumes tasks.      *)
(*                                                                          *)
(* Time is abstract: a waiting task may become due at any moment.           *)
(*                                                                          *)
(* Properties (Ordering and LaneBlocking Javadoc):                          *)
(*  - Mutex: no more running tasks per key than its limit, one on SINGULAR  *)
(*    and Cap (maxConcurrencyPerKey) on FAIR.                               *)
(*  - ExecMutex, ExecHeld: the same for attempts on nodes that hold their   *)
(*    lease, and nothing takes a task from under such a node.               *)
(*  - DeadLetterBlocks, SuspendedBlocks: what LaneBlocking promises.        *)
(*  - Order: a claim never takes a task while one that precedes it in       *)
(*    (priority DESC, task_id ASC) order, ready or waiting for a retry, was *)
(*    visible to the claim and still precedes it. Tasks that got there      *)
(*    after the snapshot are the documented commit-order caveat.            *)
(*  - NoLostTask: every task id is exactly one of queued, dead letter,      *)
(*    settled, or an open insert.                                           *)
(*  - Drains (ClaimsLiveness.cfg): once pushing stops, every queued task    *)
(*    leaves the queue and every dead letter is handled.                    *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, Sequences, TLC

CONSTANTS
    Keys,        \* lane keys
    Nodes,       \* each runs one transaction at a time
    Pushers,     \* application transactions that push
    MaxId,       \* bound on task ids (pushes and revives)
    MaxRetries,  \* bound on attempts per task that put it back, so runs terminate
    MaxCrashes,  \* bound on lost node leases
    MaxLost,     \* bound on lost answers
    ClaimLimit,  \* tasks per claim
    LaneBlocking,\* "none" | "dead" | "dead_and_suspended" (varde.topic.lane_blocking)
    LaneCheck,   \* TRUE = claim/lane_check.sql runs; FALSE shows what happens without
    Fair,        \* TRUE = Ordering.FAIR with maxConcurrencyPerKey = Cap; FALSE = Ordering.SINGULAR
    Cap,
    Rejoins,     \* a node that lost its lease gets a new one
    PushesStop,  \* liveness only: the application eventually stops pushing
    None,        \* a model value: no lock holder, no node, no pending write
    Gone         \* a model value: the nodes of the past, whose leases have ended for good

Prios == {0, 1}
Ids == 1..MaxId

ASSUME Fair \in BOOLEAN /\ Cap \in Nat \ {0}
ASSUME Fair => LaneBlocking = "none"
ASSUME ~Fair => Cap = 1

VARIABLES
    rows,     \* committed run_queue: id -> [key, prio, st, claims, node, slot, coal, retries]
    dl,       \* committed dead letters: id -> key
    settled,  \* ids that finished, were discarded, or were replaced by a revive
    nextId,   \* task_id_seq
    lock,     \* row locks: id -> holder (node, pusher) or None
    alive,    \* node -> holds its lease
    stale,    \* nodes whose transaction began under a lease before the one they hold
    crashes,
    lost,     \* number of lost answers
    pc,       \* node's transaction: "idle" | "settle" | "snap" | "pick" | "mark" | "check" | "commit"
    done,     \* the attempt that the transaction ends: [id, claims, kind] or None
    claims,   \* whether the transaction claims too
    cand,     \* ready tasks the claim may take, in the order it tries them
    picked,   \* ids the claim has locked
    marked,   \* id -> slot: uncommitted entries of the claim in run_queue_lane_uq
    snap,     \* the claim's snapshot of rows, with the transaction's own changes
    ppc,      \* pusher phase: "idle" | "open"
    pend,     \* pusher's uncommitted write
    hsel,     \* requeue: the <<id, claims>> of dead nodes that its snapshot saw
    orderBad, \* history: a claim broke the order property
    running,  \* attempts that run on nodes with a lease
    zombies,  \* attempts that go on although their node lost its lease
    pushing   \* the application still pushes

txVars == <<pc, done, claims, cand, picked, marked, snap>>
nodeVars == <<alive, stale, crashes, lost, running, zombies>>
pushVars == <<nextId, ppc, pend, pushing>>
vars == <<rows, dl, settled, lock, nodeVars, txVars, pushVars, hsel, orderBad>>

-----------------------------------------------------------------------------
(* Helpers *)

Row(k, p, st, coal) ==
    [key |-> k, prio |-> p, st |-> st, claims |-> 0, node |-> None, slot |-> 0, coal |-> coal, retries |-> 0]

Set(f, i, v) == (i :> v) @@ f
Drop(f, i) == [j \in DOMAIN f \ {i} |-> f[j]]
Range(s) == {s[i] : i \in DOMAIN s}

\* Priority DESC, task_id ASC
Before(R, i, j) == R[i].prio > R[j].prio \/ (R[i].prio = R[j].prio /\ i < j)

RECURSIVE InOrder(_, _)
InOrder(R, S) ==
    IF S = {} THEN <<>>
    ELSE LET b == CHOOSE i \in S : \A j \in S : i = j \/ Before(R, i, j) IN <<b>> \o InOrder(R, S \ {b})

Active(R, k) == {i \in DOMAIN R : R[i].key = k /\ R[i].st = "active"}
Ready(R, k) == {i \in DOMAIN R : R[i].key = k /\ R[i].st = "ready"}

\* Dead letters and suspended tasks that hold the key back
Blocked(R, D, k) ==
    \/ LaneBlocking /= "none" /\ \E d \in DOMAIN D : D[d] = k
    \/ LaneBlocking = "dead_and_suspended" /\ \E i \in DOMAIN R : R[i].key = k /\ R[i].st = "suspended"

\* singular_free.sql: whether h, the first ready task of its key, may start
Free(R, D, h) ==
    /\ Active(R, R[h].key) = {}
    /\ ~\E w \in DOMAIN R : R[w].key = R[h].key /\ R[w].st = "waiting" /\ R[w].claims > 0 /\ Before(R, w, h)
    /\ ~Blocked(R, D, R[h].key)

\* SINGULAR only tries the first ready task of a key. FAIR goes on to the next when one is locked.
Candidates(R, D) ==
    IF Fair THEN {i \in DOMAIN R : R[i].st = "ready" /\ Cardinality(Active(R, R[i].key)) < Cap}
    ELSE {i \in DOMAIN R : R[i].st = "ready" /\ (\A j \in Ready(R, R[i].key) : j = i \/ Before(R, i, j)) /\ Free(R, D, i)}

\* What a transaction made of rows and dead letters by ending its attempt
Ended(R, d) ==
    IF d = None THEN R
    ELSE IF d.kind \in {"complete", "dead"} THEN Drop(R, d.id)
    ELSE [R EXCEPT ![d.id].st = CASE d.kind = "now" -> "ready" [] d.kind = "later" -> "waiting" [] OTHER -> "suspended",
                   ![d.id].node = None, ![d.id].slot = 0, ![d.id].retries = @ + 1]
EndedDl(D, d) == IF d /= None /\ d.kind = "dead" THEN Set(D, d.id, rows[d.id].key) ELSE D

\* Whether n's transaction holds an uncommitted end of its attempt
HasEnded(n) == done[n] /= None /\ pc[n] \in {"snap", "pick", "mark", "check", "commit"}

Exec(i, n, c) == [id |-> i, claims |-> c, node |-> n, key |-> rows[i].key]

Precedes(R, u, t) == (R[u].st = "ready" \/ (R[u].st = "waiting" /\ R[u].claims > 0)) /\ Before(R, u, t)

\* Starting t breaks the order if a task that the claim saw ahead of t is still there
OrderViolation(n, t) ==
    \E u \in (DOMAIN rows \cap DOMAIN snap[n]) \ {t} :
        rows[u].key = rows[t].key /\ Precedes(snap[n], u, t) /\ Precedes(rows, u, t)

-----------------------------------------------------------------------------
Init ==
    /\ rows = <<>>
    /\ dl = <<>>
    /\ settled = {}
    /\ nextId = 1
    /\ lock = [i \in Ids |-> None]
    /\ alive = [n \in Nodes |-> TRUE]
    /\ stale = {}
    /\ crashes = 0
    /\ lost = 0
    /\ pc = [n \in Nodes |-> "idle"]
    /\ done = [n \in Nodes |-> None]
    /\ claims = [n \in Nodes |-> FALSE]
    /\ cand = [n \in Nodes |-> <<>>]
    /\ picked = [n \in Nodes |-> {}]
    /\ marked = [n \in Nodes |-> <<>>]
    /\ snap = [n \in Nodes |-> <<>>]
    /\ ppc = [p \in Pushers |-> "idle"]
    /\ pend = [p \in Pushers |-> None]
    /\ hsel = {}
    /\ orderBad = FALSE
    /\ running = {}
    /\ zombies = {}
    /\ pushing = TRUE

-----------------------------------------------------------------------------
(* Push: one statement, then commit *)

PushAppend(p, k, prio, st) ==
    /\ pushing
    /\ ppc[p] = "idle"
    /\ nextId <= MaxId
    /\ pend' = [pend EXCEPT ![p] = [op |-> "ins", id |-> nextId, rec |-> Row(k, prio, st, FALSE)]]
    /\ nextId' = nextId + 1
    /\ ppc' = [ppc EXCEPT ![p] = "open"]
    /\ UNCHANGED <<rows, dl, settled, lock, nodeVars, txVars, hsel, orderBad, pushing>>

CoalesceTarget(k) == {i \in DOMAIN rows : rows[i].key = k /\ rows[i].coal /\ rows[i].st \in {"ready", "waiting"}}

OpenCoalesceInsert(p, k) ==
    \E q \in Pushers \ {p} : pend[q] /= None /\ pend[q].op = "ins" /\ pend[q].rec.coal /\ pend[q].rec.key = k

\* Waits (is not enabled) while another transaction holds the conflicting row or has an open conflicting insert; once
\* that commits, the statement looks at the index again, where a claimed row no longer conflicts.
PushCoalesce(p, k, prio, st) ==
    /\ pushing
    /\ ppc[p] = "idle"
    /\ ~OpenCoalesceInsert(p, k)
    /\ \/ /\ CoalesceTarget(k) = {}
          /\ nextId <= MaxId
          /\ pend' = [pend EXCEPT ![p] = [op |-> "ins", id |-> nextId, rec |-> Row(k, prio, st, TRUE)]]
          /\ nextId' = nextId + 1
          /\ UNCHANGED lock
       \/ \E i \in CoalesceTarget(k) :
             /\ lock[i] = None
             /\ lock' = [lock EXCEPT ![i] = p]
             /\ pend' = [pend EXCEPT ![p] = [op |-> "upd", id |-> i,
                             rec |-> [rows[i] EXCEPT
                                 !.prio = IF prio > @ THEN prio ELSE @,
                                 !.st = IF st = "waiting" /\ @ = "waiting" THEN "waiting" ELSE "ready"]]]
             /\ UNCHANGED nextId
    /\ ppc' = [ppc EXCEPT ![p] = "open"]
    /\ UNCHANGED <<rows, dl, settled, nodeVars, txVars, hsel, orderBad, pushing>>

PushCommit(p) ==
    /\ ppc[p] = "open"
    /\ rows' = Set(rows, pend[p].id, pend[p].rec)
    /\ lock' = IF pend[p].op = "upd" THEN [lock EXCEPT ![pend[p].id] = None] ELSE lock
    /\ pend' = [pend EXCEPT ![p] = None]
    /\ ppc' = [ppc EXCEPT ![p] = "idle"]
    /\ UNCHANGED <<dl, settled, nextId, nodeVars, txVars, hsel, orderBad, pushing>>

StopPushing ==
    /\ PushesStop
    /\ pushing
    /\ pushing' = FALSE
    /\ UNCHANGED <<rows, dl, settled, lock, nextId, ppc, pend, nodeVars, txVars, hsel, orderBad>>

-----------------------------------------------------------------------------
(* Commit and claim *)

\* A handler returned: its node ends the attempt, and claims in the same transaction or not
BeginEnd(n, e, kind, claim) ==
    /\ pc[n] = "idle"
    /\ e \in running \cup zombies
    /\ e.node = n
    /\ kind \in {"now", "later", "suspend"} => (e.id \in DOMAIN rows /\ rows[e.id].retries < MaxRetries)
    /\ claim => alive[n]
    /\ running' = running \ {e}
    /\ zombies' = zombies \ {e}
    /\ done' = [done EXCEPT ![n] = [id |-> e.id, claims |-> e.claims, kind |-> kind]]
    /\ claims' = [claims EXCEPT ![n] = claim]
    /\ pc' = [pc EXCEPT ![n] = "settle"]
    /\ UNCHANGED <<rows, dl, settled, lock, alive, stale, crashes, lost, cand, picked, marked, snap, pushVars, hsel, orderBad>>

BeginClaim(n) ==
    /\ pc[n] = "idle"
    /\ alive[n]
    /\ \E i \in DOMAIN rows : rows[i].st = "ready"
    /\ claims' = [claims EXCEPT ![n] = TRUE]
    /\ pc' = [pc EXCEPT ![n] = "snap"]
    /\ UNCHANGED <<rows, dl, settled, lock, nodeVars, done, cand, picked, marked, snap, pushVars, hsel, orderBad>>

\* Waits for a lock on the row, then checks again that this claim still holds it
Settle(n) ==
    /\ pc[n] = "settle"
    /\ LET d == done[n]
           held == d.id \in DOMAIN rows /\ rows[d.id].st = "active" /\ rows[d.id].claims = d.claims
       IN /\ held => lock[d.id] = None
          /\ lock' = IF held THEN [lock EXCEPT ![d.id] = n] ELSE lock
          /\ done' = [done EXCEPT ![n] = IF held THEN d ELSE None]
    /\ pc' = [pc EXCEPT ![n] = IF claims[n] THEN "snap" ELSE "commit"]
    /\ UNCHANGED <<rows, dl, settled, nodeVars, claims, cand, picked, marked, snap, pushVars, hsel, orderBad>>

\* Whether n's transaction claims for the lease that n holds
Holds(n) == alive[n] /\ n \notin stale

\* The claim starts. It finds nothing when its node lost the lease.
Snap(n) ==
    /\ pc[n] = "snap"
    /\ LET R == Ended(rows, done[n])
           D == EndedDl(dl, done[n])
       IN /\ snap' = [snap EXCEPT ![n] = R]
          /\ cand' = [cand EXCEPT ![n] = IF Holds(n) THEN InOrder(R, Candidates(R, D)) ELSE <<>>]
    /\ pc' = [pc EXCEPT ![n] = "pick"]
    /\ UNCHANGED <<rows, dl, settled, lock, nodeVars, done, claims, picked, marked, pushVars, hsel, orderBad>>

PickedOf(n, k) == {i \in picked[n] : snap[n][i].key = k}

\* FOR UPDATE SKIP LOCKED on the next candidate. When the row changed since the snapshot, Postgres checks the newest
\* version, and may skip it because it is in another place now.
Pick(n) ==
    /\ pc[n] = "pick"
    /\ cand[n] /= <<>>
    /\ Cardinality(picked[n]) < ClaimLimit
    /\ LET t == Head(cand[n])
           k == snap[n][t].key
           R == Ended(rows, IF HasEnded(n) THEN done[n] ELSE None)
           full == Cardinality(PickedOf(n, k)) >= Cap - Cardinality(Active(snap[n], k))
           ok == ~full /\ t \in DOMAIN R /\ R[t].st = "ready" /\ lock[t] \in {None, n}
           take == /\ lock' = [lock EXCEPT ![t] = n]
                   /\ picked' = [picked EXCEPT ![n] = @ \cup {t}]
                   /\ orderBad' = (orderBad \/ (~Fair /\ OrderViolation(n, t)))
           skip == UNCHANGED <<lock, picked, orderBad>>
       IN /\ cand' = [cand EXCEPT ![n] = Tail(@)]
          /\ IF ok THEN take \/ (R[t] /= snap[n][t] /\ skip) ELSE skip
    /\ UNCHANGED <<rows, dl, settled, nodeVars, pc, done, claims, marked, snap, pushVars, hsel>>

PickEnd(n) ==
    /\ pc[n] = "pick"
    /\ cand[n] = <<>> \/ Cardinality(picked[n]) = ClaimLimit
    /\ pc' = [pc EXCEPT ![n] = IF picked[n] = {} THEN "commit" ELSE "mark"]
    /\ cand' = [cand EXCEPT ![n] = <<>>]
    /\ UNCHANGED <<rows, dl, settled, lock, nodeVars, done, claims, picked, marked, snap, pushVars, hsel, orderBad>>

\* The slot that the claim gives t: the open slots of the key in the snapshot go to its tasks in order
SlotFor(n, t) ==
    LET k == snap[n][t].key
        open == {s \in 1..Cap : \A i \in Active(snap[n], k) : snap[n][i].slot /= s}
        turn == Cardinality({i \in PickedOf(n, k) : i = t \/ Before(snap[n], i, t)})
    IN CHOOSE s \in open : Cardinality({o \in open : o <= s}) = turn

\* Who has the slot in the unique index: committed rows, unless this transaction freed them, and uncommitted entries
SlotHeld(n, k, s) ==
    \E i \in DOMAIN rows : rows[i].key = k /\ rows[i].slot = s /\ ~(HasEnded(n) /\ done[n].id = i)
SlotOpen(n, k, s) ==
    \/ \E m \in Nodes \ {n} : HasEnded(m) /\ rows[done[m].id].key = k /\ rows[done[m].id].slot = s
    \/ \E m \in Nodes \ {n} : \E i \in DOMAIN marked[m] : rows[i].key = k /\ marked[m][i] = s

\* Marks one task as running, which waits while the index entry is in doubt
Mark(n, t) ==
    /\ pc[n] = "mark"
    /\ t \in picked[n] \ DOMAIN marked[n]
    /\ LET k == rows[t].key
           s == SlotFor(n, t)
       IN ~SlotOpen(n, k, s) /\ ~SlotHeld(n, k, s) /\ marked' = [marked EXCEPT ![n] = Set(@, t, s)]
    /\ UNCHANGED <<rows, dl, settled, lock, nodeVars, pc, done, claims, cand, picked, snap, pushVars, hsel, orderBad>>

MarkEnd(n) ==
    /\ pc[n] = "mark"
    /\ DOMAIN marked[n] = picked[n]
    /\ pc' = [pc EXCEPT ![n] = IF LaneBlocking /= "none" /\ LaneCheck THEN "check" ELSE "commit"]
    /\ UNCHANGED <<rows, dl, settled, lock, nodeVars, done, claims, cand, picked, marked, snap, pushVars, hsel, orderBad>>

\* A new snapshot. What it puts back stays locked until the commit.
Check(n) ==
    /\ pc[n] = "check"
    /\ LET left == {t \in picked[n] : ~Blocked(Ended(rows, done[n]), EndedDl(dl, done[n]), rows[t].key)}
       IN /\ picked' = [picked EXCEPT ![n] = left]
          /\ marked' = [marked EXCEPT ![n] = [t \in left |-> @[t]]]
    /\ pc' = [pc EXCEPT ![n] = "commit"]
    /\ UNCHANGED <<rows, dl, settled, lock, nodeVars, done, claims, cand, snap, pushVars, hsel, orderBad>>

Unlocked(n) == [i \in Ids |-> IF lock[i] = n THEN None ELSE lock[i]]

\* Ends n's transaction, and begins one that only ends the attempt when again
Close(n, again) ==
    /\ lock' = Unlocked(n)
    /\ pc' = [pc EXCEPT ![n] = IF again THEN "settle" ELSE "idle"]
    /\ done' = [done EXCEPT ![n] = IF again THEN @ ELSE None]
    /\ claims' = [claims EXCEPT ![n] = FALSE]
    /\ cand' = [cand EXCEPT ![n] = <<>>]
    /\ picked' = [picked EXCEPT ![n] = {}]
    /\ marked' = [marked EXCEPT ![n] = <<>>]
    /\ snap' = [snap EXCEPT ![n] = <<>>]
    /\ stale' = stale \ {n}

\* The claim failed: a slot was taken, or a deadlock between two claims that wait for each other's slots
Fail(n) ==
    /\ pc[n] = "mark"
    /\ \E t \in picked[n] \ DOMAIN marked[n] :
          LET k == rows[t].key IN SlotHeld(n, k, SlotFor(n, t)) \/ SlotOpen(n, k, SlotFor(n, t))
    /\ Close(n, done[n] /= None)
    /\ UNCHANGED <<rows, dl, settled, alive, crashes, lost, running, zombies, pushVars, hsel, orderBad>>

\* With heard = FALSE the answer gets lost, so the node ends the attempt again and does not know what it claimed. It runs
\* nothing that it claimed under a lease it has lost (TopicWorker.start).
Commit(n, heard) ==
    /\ pc[n] = "commit"
    /\ heard \/ lost < MaxLost
    /\ lost' = IF heard THEN lost ELSE lost + 1
    /\ LET R == Ended(rows, done[n])
       IN rows' = [i \in DOMAIN R |->
              IF i \in picked[n]
              THEN [R[i] EXCEPT !.st = "active", !.node = IF n \in stale THEN Gone ELSE n, !.claims = @ + 1, !.slot = marked[n][i], !.coal = FALSE]
              ELSE R[i]]
    /\ dl' = EndedDl(dl, done[n])
    /\ settled' = IF done[n] /= None /\ done[n].kind = "complete" THEN settled \cup {done[n].id} ELSE settled
    /\ running' = IF heard /\ Holds(n) THEN running \cup {Exec(i, n, rows[i].claims + 1) : i \in picked[n]} ELSE running
    /\ Close(n, ~heard /\ done[n] /= None)
    /\ UNCHANGED <<alive, crashes, zombies, pushVars, hsel, orderBad>>

-----------------------------------------------------------------------------
(* Nodes that fail, and housekeeping *)

\* The process ends, and with it its transaction and attempts; or it only lost its lease and does not know yet
Crash(n, ends) ==
    /\ alive[n]
    /\ crashes < MaxCrashes
    /\ alive' = [alive EXCEPT ![n] = FALSE]
    /\ crashes' = crashes + 1
    /\ running' = {e \in running : e.node /= n}
    /\ zombies' = IF ends THEN zombies ELSE zombies \cup {e \in running : e.node = n}
    /\ IF ends THEN Close(n, FALSE) ELSE UNCHANGED <<lock, txVars, stale>>
    /\ UNCHANGED <<rows, dl, settled, lost, pushVars, hsel, orderBad>>

\* The node gets a new lease. What it claimed before belongs to a node of the past, also what its open transaction claims.
Rejoin(n) ==
    /\ Rejoins
    /\ ~alive[n]
    /\ alive' = [alive EXCEPT ![n] = TRUE]
    /\ stale' = IF pc[n] = "idle" THEN stale ELSE stale \cup {n}
    /\ rows' = [i \in DOMAIN rows |-> IF rows[i].node = n THEN [rows[i] EXCEPT !.node = Gone] ELSE rows[i]]
    /\ UNCHANGED <<dl, settled, lock, crashes, lost, running, zombies, txVars, pushVars, hsel, orderBad>>

\* The node was silent for so long that it did not commit an attempt, and then finds that it still holds its lease
Abandon(e) ==
    /\ e \in running
    /\ lost < MaxLost
    /\ lost' = lost + 1
    /\ running' = running \ {e}
    /\ UNCHANGED <<rows, dl, settled, lock, alive, stale, crashes, zombies, txVars, pushVars, hsel, orderBad>>

Requeued(R, i) == [R EXCEPT ![i].st = "ready", ![i].node = None, ![i].slot = 0]

\* A node puts back what the database says it runs, when it does not. It looks twice, a heartbeat apart, by which time
\* its transaction from before is over.
PutBackLost(n, i) ==
    /\ alive[n]
    /\ pc[n] = "idle"
    /\ i \in DOMAIN rows /\ rows[i].st = "active" /\ rows[i].node = n /\ lock[i] = None
    /\ Exec(i, n, rows[i].claims) \notin running
    /\ rows' = Requeued(rows, i)
    /\ UNCHANGED <<dl, settled, lock, nodeVars, txVars, pushVars, hsel, orderBad>>

RequeueSelect ==
    /\ hsel = {}
    /\ hsel' = {<<i, rows[i].claims>> : i \in {j \in DOMAIN rows : rows[j].st = "active" /\ (rows[j].node = Gone \/ ~alive[rows[j].node])}}
    /\ hsel' /= {}
    /\ UNCHANGED <<rows, dl, settled, lock, nodeVars, txVars, pushVars, orderBad>>

\* Waits for the lock on each row, then checks again that the same claim holds it
RequeueApply(h) ==
    /\ h \in hsel
    /\ hsel' = hsel \ {h}
    /\ LET i == h[1]
           held == i \in DOMAIN rows /\ rows[i].st = "active" /\ rows[i].claims = h[2]
       IN /\ held => lock[i] = None
          /\ rows' = IF held THEN Requeued(rows, i) ELSE rows
    /\ UNCHANGED <<dl, settled, lock, nodeVars, txVars, pushVars, orderBad>>

Promote(i) ==
    /\ i \in DOMAIN rows
    /\ rows[i].st = "waiting"
    /\ lock[i] = None
    /\ rows' = [rows EXCEPT ![i].st = "ready"]
    /\ UNCHANGED <<dl, settled, lock, nodeVars, txVars, pushVars, hsel, orderBad>>

-----------------------------------------------------------------------------
(* Operator *)

\* A copy with a new id and priority 1 replaces the dead letter
Revive(d) ==
    /\ d \in DOMAIN dl
    /\ nextId <= MaxId
    /\ rows' = Set(rows, nextId, Row(dl[d], 1, "ready", FALSE))
    /\ dl' = Drop(dl, d)
    /\ settled' = settled \cup {d}
    /\ nextId' = nextId + 1
    /\ UNCHANGED <<lock, nodeVars, txVars, ppc, pend, pushing, hsel, orderBad>>

Discard(d) ==
    /\ d \in DOMAIN dl
    /\ dl' = Drop(dl, d)
    /\ settled' = settled \cup {d}
    /\ UNCHANGED <<rows, lock, nodeVars, txVars, pushVars, hsel, orderBad>>

Resume(i) ==
    /\ i \in DOMAIN rows
    /\ rows[i].st = "suspended"
    /\ lock[i] = None
    /\ rows' = [rows EXCEPT ![i].st = "ready"]
    /\ UNCHANGED <<dl, settled, lock, nodeVars, txVars, pushVars, hsel, orderBad>>

-----------------------------------------------------------------------------
Kinds == {"complete", "dead", "now", "later"} \cup (IF LaneBlocking = "dead_and_suspended" THEN {"suspend"} ELSE {})

TxStep(n) ==
    \/ Settle(n) \/ Snap(n) \/ Pick(n) \/ PickEnd(n) \/ MarkEnd(n) \/ Check(n) \/ Fail(n) \/ Commit(n, TRUE)
    \/ \E t \in Ids : Mark(n, t)

Next ==
    \/ \E p \in Pushers :
          \/ \E k \in Keys, prio \in Prios, st \in {"ready", "waiting"} : PushAppend(p, k, prio, st) \/ PushCoalesce(p, k, prio, st)
          \/ PushCommit(p)
    \/ StopPushing
    \/ \E n \in Nodes :
          \/ \E e \in running \cup zombies, kind \in Kinds, claim \in BOOLEAN : BeginEnd(n, e, kind, claim)
          \/ BeginClaim(n)
          \/ TxStep(n)
          \/ Commit(n, FALSE)
          \/ Crash(n, TRUE) \/ Crash(n, FALSE) \/ Rejoin(n)
          \/ \E i \in Ids : PutBackLost(n, i)
    \/ \E e \in running : Abandon(e)
    \/ RequeueSelect
    \/ \E h \in hsel : RequeueApply(h)
    \/ \E i \in Ids : Promote(i) \/ Resume(i) \/ Revive(i) \/ Discard(i)

Spec == Init /\ [][Next]_vars

Ends(n) ==
    \/ alive[n] /\ \E e \in running, kind \in {"complete", "dead"}, claim \in BOOLEAN : BeginEnd(n, e, kind, claim)
    \/ \E i \in Ids : PutBackLost(n, i)

\* Pushing eventually stops, open transactions go on, live nodes finish what they claimed and claim again, housekeeping
\* keeps running, and the operator handles each dead letter and suspended task. It is enough that some node claims and
\* that some node ends an attempt: attempts are few, so in the end each has its turn. TLC takes twice as long for each
\* further SF.
Fairness ==
    /\ WF_vars(StopPushing)
    /\ \A p \in Pushers : WF_vars(PushCommit(p))
    /\ \A n \in Nodes : WF_vars(TxStep(n))
    /\ SF_vars(\E n \in Nodes : BeginClaim(n))
    /\ SF_vars(\E n \in Nodes : Ends(n))
    /\ WF_vars(RequeueSelect)
    /\ WF_vars(\E h \in hsel : RequeueApply(h))
    /\ \A i \in Ids : WF_vars(Promote(i)) /\ WF_vars(Resume(i)) /\ WF_vars(Discard(i))

FairSpec == Spec /\ Fairness

-----------------------------------------------------------------------------
(* Properties *)

TypeOK ==
    /\ DOMAIN rows \subseteq Ids
    /\ \A i \in DOMAIN rows :
          /\ rows[i].st \in {"ready", "active", "waiting", "suspended"}
          /\ (rows[i].st = "active") <=> (rows[i].node \in Nodes \cup {Gone})
          /\ (rows[i].st = "active") <=> (rows[i].slot \in 1..Cap)
    /\ DOMAIN dl \subseteq Ids
    /\ \A n \in Nodes : DOMAIN marked[n] \subseteq picked[n] /\ \A i \in picked[n] : lock[i] = n

\* Tasks of the key that run in committed rows
Mutex == \A k \in Keys : Cardinality(Active(rows, k)) <= Cap

ExecMutex == \A k \in Keys : Cardinality({e \in running : e.key = k}) <= Cap

\* The row of an attempt stays with its claim until its node ends it
ExecHeld ==
    \A e \in running :
        e.id \in DOMAIN rows /\ rows[e.id].st = "active" /\ rows[e.id].claims = e.claims /\ rows[e.id].node = e.node

DeadLetterBlocks == LaneBlocking /= "none" => \A d \in DOMAIN dl : Active(rows, dl[d]) = {}

SuspendedBlocks ==
    LaneBlocking = "dead_and_suspended" => \A i \in DOMAIN rows : rows[i].st = "suspended" => Active(rows, rows[i].key) = {}

Order == ~orderBad

OpenInserts == {pend[p].id : p \in {q \in Pushers : pend[q] /= None /\ pend[q].op = "ins"}}

NoLostTask ==
    /\ DOMAIN rows \cap DOMAIN dl = {}
    /\ DOMAIN rows \cap settled = {}
    /\ DOMAIN dl \cap settled = {}
    /\ OpenInserts \cap (DOMAIN rows \cup DOMAIN dl \cup settled) = {}
    /\ DOMAIN rows \cup DOMAIN dl \cup settled \cup OpenInserts = 1..(nextId - 1)

Drains ==
    /\ \A i \in Ids : (i \in DOMAIN rows) ~> (i \notin DOMAIN rows)
    /\ \A i \in Ids : (i \in DOMAIN dl) ~> (i \notin DOMAIN dl)

Symmetry == {pk @@ pn @@ pp : pk \in Permutations(Keys), pn \in Permutations(Nodes), pp \in Permutations(Pushers)}
=============================================================================
