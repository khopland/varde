COALESCE(array_position(a.task_ids, :task::bigint), array_position(a.copy_ids, :task::bigint))
