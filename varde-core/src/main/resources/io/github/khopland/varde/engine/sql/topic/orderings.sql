SELECT t.id, t.ordering, t.lane_blocking > 0 AS lane_blocking FROM varde.topic t WHERE t.id = ANY (:topics::int[])
