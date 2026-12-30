-- @name: orient
-- @description: What the claude_code database holds, for SQL: its relations, what their columns mean, the two searches and the saved queries.
-- @database: claude_code
-- @params:
-- @multi: true

-- @query: database
SELECT value || ' The log is held from ' || coalesce((SELECT date(min(start_time), 'unixepoch', 'localtime') FROM _raw_sources), 'the first session that is read')
         || ': of what was before, nothing is known here. Claude Code versions before August 2026 mostly did not mark a failed call, so is_error says 0 there.' AS description,
       datetime('now', 'localtime') AS now,
       'UTC' || printf('%+d', cast(round((julianday('now', 'localtime') - julianday('now')) * 24) AS integer)) AS timezone
FROM _meta WHERE key = 'description';

-- @query: relations
-- Each relation with its columns, then a few words on the columns that need them. The words stand beside the columns in the views.
WITH hidden AS (SELECT value FROM json_each((SELECT value FROM _meta WHERE key = 'orient:leave_out'))),
relation AS (
  SELECT s.name, s.sql, d.description AS about,
         CASE s.name WHEN 'transcript' THEN 1 WHEN 'tool_uses' THEN 2 WHEN 'sessions' THEN 3 WHEN 'files' THEN 4 ELSE 5 END AS place
  FROM _views d JOIN sqlite_schema s ON s.name = d.name
  WHERE d.description NOT LIKE 'Deprecated%' AND s.name NOT IN (SELECT value FROM hidden)
), line AS (
  SELECT r.name, r.place, j.value AS line, rtrim(substr(j.value, 1, instr(j.value, ' -- ')), ' ,') AS code
  FROM relation r, json_each('["' || replace(trim(json_quote(r.sql), '"'), '\n', '","') || '"]') j
  WHERE instr(j.value, ' -- ') > 0
), noted AS (
  SELECT name, place, substr(code, length(rtrim(code, replace(code, ' ', ''))) + 1) AS col, substr(line, instr(line, ' -- ') + 4) AS means FROM line
)
SELECT name, means FROM (
  SELECT place, name AS r, 0 AS n, name || '(' || (SELECT group_concat(p.name, ', ') FROM pragma_table_info(relation.name) p
                                         WHERE relation.name || '.' || p.name NOT IN (SELECT value FROM hidden)) || ')' AS name, about AS means
  FROM relation
  UNION ALL
  SELECT t.place, t.name, 1 + p.cid, '  ' || t.col, t.means FROM noted t JOIN pragma_table_info(t.name) p ON p.name = t.col
  WHERE t.name || '.' || t.col NOT IN (SELECT value FROM hidden)
) ORDER BY place, r, n;

-- @query: searches
-- The two searches, as flexSQL describes them for every database.
SELECT name, gives, takes FROM searches()
UNION ALL SELECT 'the ids', '', 'are rows of transcript, tool_uses or files: join back to the relation the scope read';

-- @query: saved queries
SELECT '@' || name AS name, params, description AS gives FROM _presets WHERE name <> 'orient' ORDER BY 1;
