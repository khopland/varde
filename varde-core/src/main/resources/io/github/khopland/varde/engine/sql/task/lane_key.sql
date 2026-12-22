CASE t.ordering WHEN 1 THEN v.identifier WHEN 2 THEN COALESCE(v.system_meta ->> 'fairness_key', v.identifier) END
