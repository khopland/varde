(SELECT count(*)::int FROM varde.run_queue b
 WHERE b.topic_id = :topic::int AND b.lane_key = h.lane_key AND b.lane_slot IS NOT NULL)
