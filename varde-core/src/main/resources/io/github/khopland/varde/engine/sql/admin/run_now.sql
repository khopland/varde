WITH target AS (%s),
upd AS (
    UPDATE varde.run_queue q
    SET state      = 0,
        run_at     = ?,
        lane_shard = CASE t.ordering
            WHEN 1 THEN (hashtext(q.identifier) & 63)::smallint
            WHEN 2 THEN (hashtext(COALESCE(q.fairness_key, q.system_meta ->> 'fairness_key', q.identifier)) & 63)::smallint
        END,
        fairness_key = CASE WHEN t.ordering = 2
            THEN COALESCE(q.fairness_key, q.system_meta ->> 'fairness_key', q.identifier) END
    FROM varde.topic t
    WHERE t.id = q.topic_id
      AND q.task_id IN (SELECT task_id FROM target)
      AND q.state = 2
    RETURNING q.topic_id AS tid
)
SELECT upd.tid, count(*)::int FROM upd GROUP BY upd.tid
