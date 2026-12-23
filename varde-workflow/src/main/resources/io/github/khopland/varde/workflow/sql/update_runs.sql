-- Writes what each run did since its last update. Someone else has updated a run whose revision is gone: that is an
-- error, so that nothing in this transaction is committed. r.id = ANY keeps Postgres from reading the whole primary key,
-- which looks cheap to it when its statistics say that the table is empty.
WITH written AS (
    UPDATE varde.workflow_run r
       SET revision = r.revision + 1,
           generation = c.generation,
           status = c.status,
           outcome = c.outcome,
           holds_key = r.holds_key OR c.outcome IS NULL, -- an operator may have reopened it
           failures = c.failures,
           updated_at = c.updated_at,
           expires_at = c.expires_at,
           cancel_requested = c.cancel_requested,
           cancel_reason = c.cancel_reason,
           error = c.error,
           input_type = coalesce(c.input_type, r.input_type),
           input = coalesce(c.input, r.input),
           output_type = c.output_type,
           output = c.output,
           journal = CASE WHEN c.part IS NULL THEN c.chunk || r.journal ELSE '' END,
           part1 = CASE WHEN c.part = 0 THEN c.chunk WHEN c.part < 0 THEN NULL ELSE r.part1 END,
           part2 = CASE WHEN c.part = 1 THEN c.chunk WHEN c.part < 1 THEN NULL ELSE r.part2 END,
           part3 = CASE WHEN c.part = 2 THEN c.chunk WHEN c.part < 2 THEN NULL ELSE r.part3 END,
           part4 = CASE WHEN c.part = 3 THEN c.chunk WHEN c.part < 3 THEN NULL ELSE r.part4 END,
           part5 = CASE WHEN c.part = 4 THEN c.chunk WHEN c.part < 4 THEN NULL ELSE r.part5 END,
           part6 = CASE WHEN c.part = 5 THEN c.chunk WHEN c.part < 5 THEN NULL ELSE r.part6 END
      FROM unnest(:ids::uuid[], :revisions::bigint[], :generations::int[], :statuses::smallint[], :outcomes::smallint[],
                  :failures::int[], :updated_at::timestamptz[], :expires_at::timestamptz[], :cancel_requested::boolean[],
                  :cancel_reasons::text[], :errors::jsonb[], :input_types::text[], :inputs::bytea[], :output_types::text[],
                  :outputs::bytea[], :chunks::bytea[], :parts::int[])
           AS c (id, revision, generation, status, outcome, failures, updated_at, expires_at, cancel_requested,
                 cancel_reason, error, input_type, input, output_type, output, chunk, part)
     WHERE r.id = ANY(:ids::uuid[]) AND r.id = c.id AND r.revision = c.revision
    RETURNING r.id
)
SELECT CASE WHEN count(*) < :expected::int THEN (count(*) || ' runs kept their revision')::int ELSE 0 END FROM written
