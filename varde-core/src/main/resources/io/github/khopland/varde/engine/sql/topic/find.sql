-- By name or alias. An alias comes first: a topic that still has the name is about to be merged into the one with the alias.
SELECT t.id, a.name, t.name AS stored_name, COALESCE(t.first_name, t.name) AS first_name, t.settings_version, t.replaceable,
       ARRAY(SELECT unnest(ARRAY[s.key, s.value]) FROM jsonb_each_text(t.settings) s ORDER BY s.key) AS settings
FROM unnest(:names::text[]) a(name)
JOIN varde.topic t ON a.name = ANY (t.aliases)
    OR (t.name = a.name AND NOT EXISTS (SELECT 1 FROM varde.topic o WHERE a.name = ANY (o.aliases)))
{{lock}}
