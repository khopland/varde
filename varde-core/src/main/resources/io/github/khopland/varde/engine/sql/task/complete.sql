-- Tasks that succeeded and leave nothing behind. The ids are in order, so that width_bucket finds a task's place among them.
-- A join with them could read the whole primary key: after a vacuum that found only finished tasks which it could not remove,
-- because of an old transaction, Postgres takes the queue for empty, however many entries its indexes have.
DELETE FROM varde.run_queue q
WHERE q.task_id = ANY (:ids::bigint[])
  AND q.claims = (:claims::int[])[width_bucket(q.task_id, :ids::bigint[])]
  AND q.node_id IS NOT NULL
RETURNING q.task_id
