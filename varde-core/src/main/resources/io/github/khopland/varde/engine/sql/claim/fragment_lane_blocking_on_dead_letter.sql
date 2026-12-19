          AND NOT EXISTS (
              SELECT 1 FROM varde.dead_letter d
              WHERE d.topic_id = ?
                AND d.identifier = q.identifier
          )
