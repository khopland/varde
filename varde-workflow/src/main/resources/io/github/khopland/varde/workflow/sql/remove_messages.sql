-- Removes messages that a run has recorded without a worker having claimed them. But only while this node still has the
-- message that it handles: if another node has taken that one over, it may be done with it, and then nothing else wakes the
-- run. The lock keeps others from taking it over before this commits.
DELETE FROM varde.run_queue q
 WHERE q.task_id = ANY(:tasks::bigint[]) AND q.stage = 0
   AND q.created_at = (:created::timestamptz[])[array_position(:tasks::bigint[], q.task_id)]
   AND EXISTS (
       SELECT 1 FROM varde.run_queue h
        WHERE h.task_id = (:held_ids::bigint[])[array_position(:tasks::bigint[], q.task_id)]
          AND h.node_id = (:held_nodes::bigint[])[array_position(:tasks::bigint[], q.task_id)]
          AND h.claims = (:held_claims::int[])[array_position(:tasks::bigint[], q.task_id)]
          AND h.created_at = (:held_created::timestamptz[])[array_position(:tasks::bigint[], q.task_id)]
          FOR SHARE)
