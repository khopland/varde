-- One node at a time renames topics. Pushes only read them, and go on.
LOCK TABLE varde.topic IN SHARE ROW EXCLUSIVE MODE
