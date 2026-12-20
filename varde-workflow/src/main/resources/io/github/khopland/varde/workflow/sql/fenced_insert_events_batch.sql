WITH batch AS (
    SELECT *
      FROM unnest(
          ?::uuid[],        -- run_id
          ?::bigint[],      -- activation
          ?::integer[],     -- generation
          ?::text[],        -- step_path
          ?::integer[],     -- ordinal
          ?::smallint[],    -- kind
          ?::text[],        -- name
          ?::smallint[],    -- status
          ?::integer[],     -- attempt
          ?::text[],        -- value_type
          ?::text[],        -- content_type
          ?::bytea[],       -- payload
          ?::jsonb[],       -- slots_json
          ?::jsonb[],       -- error_json
          ?::integer[]      -- duration_ms
      ) AS b(run_id, activation, generation, step_path, ordinal, kind, name, status, attempt,
             value_type, content_type, payload, slots_json, error_json, duration_ms)
),
locked AS MATERIALIZED (
    SELECT r.id, b.activation
      FROM varde.workflow_run r
      JOIN (SELECT DISTINCT run_id, activation FROM batch) b ON b.run_id = r.id
     WHERE r.activation = b.activation
     ORDER BY r.id ASC
       FOR UPDATE OF r
),
fenced AS (
    UPDATE varde.workflow_run r
       SET updated_at = ?, failed_activations = 0
      FROM locked l
     WHERE r.id = l.id AND r.activation = l.activation
    RETURNING r.id
),
inserted AS (
    INSERT INTO varde.workflow_event
        (run_id, generation, step_path, ordinal, kind, name, status, attempt,
         value_type, content_type, payload, slots_json, error_json, duration_ms, created_at)
    SELECT b.run_id, b.generation, b.step_path, b.ordinal, b.kind, b.name, b.status, b.attempt,
           b.value_type, b.content_type, b.payload, b.slots_json, b.error_json, b.duration_ms, ?
      FROM batch b
      JOIN fenced f ON f.id = b.run_id
    ON CONFLICT (run_id, generation, step_path) DO NOTHING
    RETURNING run_id
)
SELECT id AS run_id FROM fenced
