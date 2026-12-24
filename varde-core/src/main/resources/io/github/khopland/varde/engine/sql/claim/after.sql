-- Leaves out older tasks. The index tells, so those that finished cost no look at the table. With the topic in it, the
-- condition does not fit the primary key, which looks cheap to Postgres when it takes the queue for almost empty.
AND (q.topic_id, q.task_id) > (:topic::int, :after::bigint)
