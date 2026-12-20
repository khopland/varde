-- Varde schema V007: Ordering.FAIR and maxConcurrencyPerKey.
-- A FAIR task carries its fairness key in run_queue.fairness_key (the identifier unless the push chose another)
-- and lane_shard = hashtext(fairness_key) & 63, so FAIR topics share the shard leases of SINGULAR ones. Tasks of
-- FIFO and SINGULAR topics leave fairness_key NULL: run_queue already has a null bitmap wide enough, so that costs
-- no heap bytes, no WAL and no index entries (both FAIR indexes are partial on fairness_key IS NOT NULL).

ALTER TABLE varde.topic DROP CONSTRAINT IF EXISTS topic_ordering_chk;
ALTER TABLE varde.topic ADD CONSTRAINT topic_ordering_chk CHECK (ordering IN (0, 1, 2)); -- 2=FAIR

-- The most tasks of one fairness key that run at once, across the cluster; NULL is no limit. FAIR topics only.
ALTER TABLE varde.topic ADD COLUMN IF NOT EXISTS max_concurrency_per_key int;
ALTER TABLE varde.topic DROP CONSTRAINT IF EXISTS topic_max_concurrency_per_key_chk;
ALTER TABLE varde.topic ADD CONSTRAINT topic_max_concurrency_per_key_chk
    CHECK (max_concurrency_per_key IS NULL OR (max_concurrency_per_key >= 1 AND ordering = 2));

ALTER TABLE varde.run_queue ADD COLUMN IF NOT EXISTS fairness_key text;

-- SINGULAR's ready index leaves FAIR tasks out, so they are indexed once, below.
DROP INDEX IF EXISTS varde.run_queue_shard_ready_idx;
CREATE INDEX IF NOT EXISTS run_queue_shard_ready_idx
    ON varde.run_queue (topic_id, lane_shard, priority DESC, task_id ASC)
    INCLUDE (identifier) -- skips the tasks of running keys without visiting the heap
    WHERE state = 0 AND lane_shard IS NOT NULL AND fairness_key IS NULL;

-- Ready FAIR tasks by key: a claim walks the distinct keys of a shard with one index descent each, however many
-- tasks a key has waiting, then takes each chosen key's first tasks in (priority, task_id) order.
CREATE INDEX IF NOT EXISTS run_queue_fair_ready_idx
    ON varde.run_queue (topic_id, lane_shard, fairness_key, priority DESC, task_id ASC)
    WHERE state = 0 AND fairness_key IS NOT NULL;

-- Running FAIR tasks by key, to count them against maxConcurrencyPerKey and to put idle keys first.
CREATE INDEX IF NOT EXISTS run_queue_fair_active_idx
    ON varde.run_queue (topic_id, lane_shard, fairness_key)
    WHERE state = 1 AND fairness_key IS NOT NULL;

INSERT INTO varde.schema_version (version, description)
VALUES (7, 'Fair ordering')
ON CONFLICT (version) DO NOTHING;
