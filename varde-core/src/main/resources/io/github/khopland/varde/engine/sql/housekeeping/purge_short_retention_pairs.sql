WITH horizon AS (
    SELECT max(%s) AS days FROM varde.topic
)
SELECT t.id, v.outcome, v.days
FROM varde.topic t
CROSS JOIN horizon h
CROSS JOIN LATERAL (VALUES
    (1::smallint, t.succeeded_retention_days),
    (2::smallint, t.cancelled_retention_days),
    (3::smallint, t.expired_retention_days),
    (4::smallint, t.discarded_retention_days),
    (5::smallint, t.filtered_retention_days)
) AS v(outcome, days)
WHERE v.days < h.days
ORDER BY t.id, v.outcome
