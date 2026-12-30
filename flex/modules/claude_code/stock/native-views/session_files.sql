-- @name: session_files
-- @description: The files Claude Code writes beside a session, whole: outputs too large for the conversation (tool-results/), a subagent's type and description (agent-<id>.meta.json), workflow scripts and logs, a file as it was before an edit (file-history/, named by backupFileName in that session's file-history lines), and pasted text, tasks, teams, jobs, plans and project memory. path is where Claude Code wrote it; content is the file whole, a BLOB when it is not text (an image, a PDF). session_id is NULL where the folder names no session.

DROP VIEW IF EXISTS session_files;
CREATE VIEW session_files AS
SELECT f.path, f.session_id, f.name, f.size, f.mtime_ns/1000000000 AS timestamp, c.content
FROM _raw_session_files f JOIN _raw_content c ON c.hash = f.content_hash
WHERE f.session_id IS NULL OR NOT EXISTS (
    SELECT 1 FROM _coding_agent_source_visibility vis WHERE vis.source_id = f.session_id AND vis.visible = 0);
