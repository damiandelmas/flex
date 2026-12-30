-- @name: recent
-- @description: What happened lately, in one session, a stretch of time or everywhere: the Ledger's descriptions in order, then the newest messages that no note covers yet.
-- @params: who (default: NULL), since (default: NULL), about (default: NULL), last (default: 30)
-- @database: ledger
--
-- Run: flexsql ledger "@recent who=$CLAUDE_CODE_SESSION_ID last=5"
--      flexsql ledger "@recent since='-1 hour'"
--      flexsql ledger "@recent about='qdrant AND faiss'"
--
-- :who    a session's id, or how it begins
-- :since  a span back from now ('-1 hour', '-3 days'), or a date or time on this computer ('2026-12-22')
-- :about  words a note must hold, as FTS5 takes them: AND, OR, "a phrase", word*. Messages match it only as one piece of text
-- :last   at most this many notes, the newest, and at most this many messages
--
-- A summary counts by the time of its last message, so a stretch that was still open an hour ago is in the last hour.
ATTACH 'claude_code' AS cc;
WITH
bound AS MATERIALIZED (SELECT CASE WHEN :since IS NOT NULL THEN coalesce(unixepoch('now', :since), unixepoch(:since, 'utc')) END AS t),
hits AS MATERIALIZED (SELECT r.id FROM chunks_fts JOIN _raw_chunks AS r ON r.rowid = chunks_fts.rowid WHERE :about IS NOT NULL AND chunks_fts MATCH coalesce(:about, 'x')),
found AS MATERIALIZED (
  SELECT e.annotation_id, e.session_id, e.kind, e.message_ts, e.target_chunk_id AS a, e.target_end_chunk_id AS b, e.description
  FROM ledger_entries AS e, bound
  WHERE (bound.t IS NULL OR coalesce((SELECT timestamp FROM cc._raw_chunks WHERE id = e.target_end_chunk_id), e.message_ts) >= bound.t)
    AND (:who IS NULL OR substr(e.session_id, 1, length(:who)) = :who)
    AND (:about IS NULL OR e.annotation_id IN (SELECT id FROM hits))),
entries AS (SELECT * FROM found ORDER BY message_ts DESC, a DESC LIMIT :last),
covered AS MATERIALIZED (   -- the last line each session's notes reach
  SELECT target_source_id AS sid, max(CAST(substr(coalesce(target_end_chunk_id, target_chunk_id), length(target_source_id) + 2) AS INTEGER)) AS line
  FROM _edges_annotation_target WHERE target_source_id IS NOT NULL GROUP BY target_source_id),
start AS MATERIALIZED (SELECT coalesce(bound.t, CASE WHEN :who IS NOT NULL THEN 0 ELSE unixepoch('now', '-1 day') END) AS t FROM bound),
said AS MATERIALIZED (
  SELECT x.source_id AS sid, x.position AS line, m.type, c.timestamp AS ts, c.content,
         lead(m.type) OVER (PARTITION BY x.source_id ORDER BY x.position, c.id) AS next
  FROM start CROSS JOIN cc._raw_chunks AS c CROSS JOIN cc._types_message AS m ON m.chunk_id = c.id
  CROSS JOIN cc._edges_source AS x ON x.chunk_id = c.id LEFT JOIN covered AS v ON v.sid = x.source_id
  WHERE c.timestamp >= start.t AND m.type IN ('user_prompt', 'assistant') AND x.position > coalesce(v.line, -1) AND trim(c.content) <> ''
    AND (:who IS NULL OR substr(x.source_id, 1, length(:who)) = :who) AND x.source_id NOT LIKE 'agent-%'
    AND c.content NOT LIKE '<local-command%' AND c.content NOT LIKE '<command-%' AND c.content NOT LIKE '%<task-notification>%' AND c.content NOT LIKE '<bash-%'
    AND c.content NOT LIKE 'This session is being continued%'),
open AS MATERIALIZED (   -- what the person typed, and the reply that ended each turn
  SELECT * FROM said WHERE (type = 'user_prompt' OR coalesce(next, 'user_prompt') = 'user_prompt')
    AND (:about IS NULL OR content LIKE '%' || :about || '%')),
tail AS (SELECT * FROM open ORDER BY ts DESC, line DESC LIMIT :last),
rows AS (
  SELECT 1 AS part, message_ts AS ts, 0 AS line, kind, replace(description, char(10), ' ') AS text, session_id AS session,
         substr(a, length(session_id) + 2) AS first, substr(coalesce(b, a), length(session_id) + 2) AS last FROM entries
  UNION ALL
  SELECT 2, ts, line, CASE type WHEN 'assistant' THEN 'reply' ELSE 'user' END,
         replace(trim(substr(content, 1, 500), char(10) || ' '), char(10), ' ') || CASE WHEN length(content) > 500 THEN ' [… ' || (length(content) - 500) || ' more characters]' ELSE '' END,
         sid, line, line FROM tail
  UNION ALL
  SELECT 3, 9e9, 0, 'about this answer',
         (SELECT count(*) FROM entries) || ' of ' || (SELECT count(*) FROM found) || ' notes, and ' || (SELECT count(*) FROM tail) || ' of ' || (SELECT count(*) FROM open)
         || ' messages that no note covers yet, which come after the notes; the newest are shown, and last=N shows more. A long message is cut here, and a note has the time its stretch began. '
         || 'Open a summary: SELECT note FROM ledger_entries WHERE target_chunk_id = ''<session>_<first>''. Open the messages, in claude_code: '
         || 'SELECT line, type, content FROM transcript WHERE session_id = ''<session>'' AND line BETWEEN <first> AND <last> AND content_type = ''text'' ORDER BY line.', '', '', '')
SELECT CASE WHEN part = 3 THEN '' ELSE strftime('%m-%d %H:%M', ts, 'unixepoch', 'localtime') END AS at, kind, text, session, first, last
FROM rows ORDER BY part, ts, rows.line;
