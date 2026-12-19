run_id = ? AND generation = ?
   AND CASE WHEN branch_path = '' THEN seq > ?
            WHEN branch_path ~ '^[0-9]+/' THEN split_part(branch_path, '/', 1)::integer > ?
            ELSE true END
