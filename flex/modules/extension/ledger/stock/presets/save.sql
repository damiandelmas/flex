-- @name: save
-- @abstract: Save notes on a session: checks them all first, and saves all of them or none.
-- @overview: The notes come from a JSON file, by line number. It refuses a line that holds no message, a stretch that ends before it starts, a line that has a note already or gets two, a summary without its Overview, and a quotation that is not in the line it names. It answers with what was saved, or with everything that is wrong.
-- @database: ledger
-- @params: notes (required), session (required), by (default: NULL)
--
-- Run: flexsql ledger "@save session=$CLAUDE_CODE_SESSION_ID notes=<file>.json"
--
-- :notes    a file: [{"from": 120, "note": "..."}, {"from": 121, "to": 160, "note": "Overview: ...\n\n..."}]
--           a note without "to" is a landmark on one message; one with it is a summary of the lines from first to last
-- :session  the Claude Code session the lines belong to
-- :by       the session that wrote the notes; its own, unless given
ATTACH 'claude_code' AS cc;
CREATE TEMP TABLE given AS
SELECT key AS n, json_extract(value, '$.from') AS a, coalesce(json_extract(value, '$.to'), json_extract(value, '$.from')) AS b,
       json_extract(value, '$.to') IS NOT NULL AND json_extract(value, '$.to') <> json_extract(value, '$.from') AS summary, trim(json_extract(value, '$.note'), char(10) || ' ') AS note
FROM json_each(CAST(readfile(:notes) AS TEXT));
CREATE TEMP TABLE lines AS
SELECT x.position AS line, min(x.chunk_id) AS first_id, max(x.chunk_id) AS last_id
FROM cc._edges_source AS x JOIN cc._types_message AS m ON m.chunk_id = x.chunk_id
WHERE x.source_id = :session AND x.source_type IN ('claude-code', 'message') AND m.type IS NOT NULL GROUP BY x.position;
CREATE TEMP TABLE standing AS
SELECT CAST(substr(target_chunk_id, length(:session) + 2) AS INTEGER) AS a, CAST(substr(coalesce(target_end_chunk_id, target_chunk_id), length(:session) + 2) AS INTEGER) AS b
FROM annotations WHERE target_source_id = :session AND target_cell_id = (SELECT id FROM target_cells WHERE name = 'claude_code');
CREATE TEMP TABLE quoted AS
WITH RECURSIVE l(n, a, b, line, rest) AS (
  SELECT n, a, b, NULL, note || char(10) FROM given
  UNION ALL SELECT n, a, b, substr(rest, 1, instr(rest, char(10)) - 1), substr(rest, instr(rest, char(10)) + 1) FROM l WHERE rest <> ''),
q AS (SELECT n, a, b, trim(substr(line, 2)) AS q FROM l WHERE line LIKE '>%' AND trim(substr(line, 2)) <> ''),
p AS (SELECT *, q LIKE '**%:** %(%)' AND rtrim(rtrim(q, ')'), '0123456789') LIKE '%(' AND q GLOB '*[0-9])' AS form,
             substr(q, 3, instr(q, ':**') - 3) AS who, CAST(substr(rtrim(q, ')'), length(rtrim(rtrim(q, ')'), '0123456789')) + 1) AS INTEGER) AS line,
             trim(substr(q, instr(q, ':**') + 3)) AS tail FROM q)
SELECT row_number() OVER () AS k, n, a, b, q, form, who, line, trim(substr(tail, 1, length(rtrim(rtrim(tail, ')'), '0123456789')) - 1)) AS words FROM p;
CREATE TEMP TABLE pieces AS
WITH RECURSIVE s(k, piece, rest) AS (
  SELECT k, NULL, words || '[…]' FROM quoted WHERE form
  UNION ALL SELECT k, trim(substr(rest, 1, instr(rest, '[…]') - 1)), substr(rest, instr(rest, '[…]') + 3) FROM s WHERE rest <> '')
SELECT k, piece FROM s WHERE coalesce(piece, '') <> '';
CREATE TEMP TABLE said AS
WITH RECURSIVE t(line, type, x) AS (
  SELECT e.position, m.type, replace(replace(replace(c.content || ' ' || coalesce((SELECT group_concat(w.content, ' ') FROM cc._edges_raw_content AS y JOIN cc._raw_content AS w ON w.hash = y.content_hash
         WHERE y.chunk_id = c.id AND y.role IN ('input', 'output')), ''), char(10), ' '), char(13), ' '), char(9), ' ')
  FROM cc._edges_source AS e JOIN cc._types_message AS m ON m.chunk_id = e.chunk_id JOIN cc._raw_chunks AS c ON c.id = e.chunk_id
  WHERE e.source_id = :session AND e.source_type IN ('claude-code', 'message') AND e.position IN (SELECT line FROM quoted)
  UNION ALL SELECT line, type, replace(x, '  ', ' ') FROM t WHERE instr(x, '  ') > 0)
SELECT line, type, x FROM t WHERE instr(x, '  ') = 0;
CREATE TEMP TABLE wrong AS
SELECT g.n, g.a, g.b, CASE
    WHEN typeof(g.a) <> 'integer' OR typeof(g.b) <> 'integer' THEN '"from" and "to" are line numbers'
    WHEN g.b < g.a THEN 'it ends before it starts'
    WHEN g.a NOT IN (SELECT line FROM lines) THEN 'line ' || g.a || ' holds no message; the next that does is ' || coalesce((SELECT min(line) FROM lines WHERE line > g.a), 'none, or not in flex yet')
    WHEN g.b NOT IN (SELECT line FROM lines) THEN 'line ' || g.b || ' holds no message; the last before it is ' || coalesce((SELECT max(line) FROM lines WHERE line < g.b), 'none') END AS problem FROM given AS g
UNION ALL SELECT n, a, b, 'the note is empty' FROM given WHERE coalesce(note, '') = ''
UNION ALL SELECT n, a, b, 'a summary opens with "Overview: "' FROM given WHERE summary AND note NOT LIKE 'Overview: %'
UNION ALL SELECT n, a, b, 'one message is a landmark: leave out "Overview: "' FROM given WHERE NOT summary AND note LIKE 'Overview: %'
UNION ALL SELECT g.n, g.a, g.b, 'lines ' || s.a || '-' || s.b || ' have a note already' FROM given AS g JOIN standing AS s ON s.a <= g.b AND s.b >= g.a
UNION ALL SELECT g.n, g.a, g.b, 'it shares lines with your note on ' || h.a || '-' || h.b FROM given AS g JOIN given AS h ON h.n < g.n AND h.a <= g.b AND h.b >= g.a
UNION ALL SELECT n, a, b, 'a quotation is written > **User:** words (line), on one line: ' || substr(q, 1, 80) FROM quoted WHERE NOT form
UNION ALL SELECT n, a, b, 'the quotation from line ' || line || ' is from outside this note' FROM quoted WHERE form AND line NOT BETWEEN a AND b
UNION ALL SELECT q.n, q.a, q.b, 'not the words of line ' || q.line || CASE WHEN q.who IN ('User', 'Assistant') THEN ', or not said by the ' || lower(q.who) ELSE '' END || ': ' || substr(p.piece, 1, 80)
  FROM quoted AS q JOIN pieces AS p ON p.k = q.k
  WHERE q.form AND NOT EXISTS (SELECT 1 FROM said AS s WHERE s.line = q.line AND instr(s.x, p.piece) > 0
    AND CASE q.who WHEN 'User' THEN s.type = 'user_prompt' WHEN 'Assistant' THEN s.type IN ('assistant', 'thinking') ELSE 1 END);
DELETE FROM wrong WHERE problem IS NULL;
INSERT INTO annotations (target_cell_id, target_chunk_id, target_end_chunk_id, note, target_source_id, target_time, author_session_id)
SELECT (SELECT id FROM target_cells WHERE name = 'claude_code'), f.first_id, CASE WHEN g.summary THEN t.last_id END, g.note, :session, c.timestamp, coalesce(:by, :session)
FROM given AS g JOIN lines AS f ON f.line = g.a JOIN lines AS t ON t.line = g.b JOIN cc._raw_chunks AS c ON c.id = f.first_id
WHERE NOT EXISTS (SELECT 1 FROM wrong);
SELECT 'nothing saved' AS outcome, a AS first, b AS last, problem AS detail FROM wrong
UNION ALL SELECT 'saved', a, b, CASE WHEN summary THEN 'summary' ELSE 'landmark' END FROM given WHERE NOT EXISTS (SELECT 1 FROM wrong)
ORDER BY 2, 3;
