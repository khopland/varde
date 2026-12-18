SELECT t.id, v.outcome, v.days, t.name
FROM varde.topic t
CROSS JOIN LATERAL (VALUES
    (1::smallint, t.succeeded_retention_days),
    (2::smallint, t.cancelled_retention_days),
    (3::smallint, t.expired_retention_days),
    (4::smallint, t.discarded_retention_days),
    (5::smallint, t.filtered_retention_days)
) AS v(outcome, days)
WHERE v.days > 0
ORDER BY t.id, v.outcome
