SELECT t.id, t.name, t.settings_version, t.replaceable,
       ARRAY(SELECT unnest(ARRAY[s.key, s.value]) FROM jsonb_each_text(t.settings) s ORDER BY s.key) AS settings
FROM varde.topic t
WHERE t.name = ANY (:names::text[])
{{lock}}
