-- Keeps what someone did by hand. A topic given by its id is kept by name, so that it still says something when it is gone.
INSERT INTO varde.admin_action (at, action, topic, batch_id, who, node, detail, tasks, task_ids, copy_ids)
SELECT :now, :action::text, COALESCE(:topic::text, (SELECT t.name FROM varde.topic t WHERE t.id = :topic_id::int)),
       :batch::bigint, :who::text, :node::text, :detail::text, :tasks::int, :task_ids::bigint[], :copy_ids::bigint[]
