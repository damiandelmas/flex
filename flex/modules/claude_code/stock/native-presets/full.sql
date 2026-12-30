-- @name: full
-- @description: Returns one row whole by its id: a message as written, or a tool call with what was sent and what came back.
-- @overview: The id of a file section gives the message that holds the whole file. For a tool call, output is what came back, from wherever it was kept, and output_from names the place: a file Claude Code saved because it was large, the result the agent saw, or the structured record, which is where a call made inside a script has it, or, for a script that answered later, the Poll that brought its result, shown whole. output_from is not recorded when no output was kept, which is not the same as an empty output. Some outputs run to millions of characters: read output_chars first with chars=0. chars bounds content, input and output.
-- @database: claude_code
-- @params: id (required), chars (default: 1000000000)
--
-- Run: flexsql claude_code "@full id=<id>"

WITH t AS MATERIALIZED (
  SELECT * FROM transcript
  WHERE id = CASE WHEN instr(:id, ':fb:') > 0 THEN substr(:id, 1, instr(:id, ':fb:') - 1) ELSE :id END
), u AS MATERIALIZED (
  SELECT u.*, CASE WHEN json_valid(u.toolUseResult) THEN u.toolUseResult END AS record,
         CASE WHEN u.tool_result LIKE '<persisted-output>%' THEN
           (SELECT f.content FROM session_files f WHERE f.session_id = u.session_id AND f.name LIKE 'toolu\_%' ESCAPE '\' AND instr(u.tool_result, f.name) > 0 LIMIT 1) END AS saved
  FROM tool_uses u WHERE u.id = (SELECT id FROM t)
), p AS MATERIALIZED (
  -- A script that outlived its call answers later: the first Poll that carries its number.
  SELECT x.line, x.tool_result FROM u CROSS JOIN tool_uses x
  WHERE u.tool_result LIKE '(dispatched #%' AND x.session_id = u.session_id AND x.line > u.line AND x.name = 'Poll'
    AND instr(x.tool_result, 'eval="' || CAST(substr(u.tool_result, 14) AS INTEGER) || '"') > 0
  ORDER BY x.line LIMIT 1
), o AS MATERIALIZED (
  SELECT id, name, file_path, is_error, input,
    CASE WHEN tool_result LIKE '(dispatched #%' THEN coalesce((SELECT 'Poll at line ' || line FROM p), 'not recorded')
         WHEN coalesce(persistedOutput, saved) IS NOT NULL THEN 'saved file'
         WHEN tool_result <> '' THEN 'tool_result'
         WHEN toolUseResult IS NOT NULL THEN 'toolUseResult'
         WHEN tool_result IS NOT NULL THEN 'tool_result'
         ELSE 'not recorded' END AS output_from,
    CASE WHEN tool_result LIKE '(dispatched #%' THEN (SELECT tool_result FROM p) ELSE coalesce(persistedOutput, saved, nullif(tool_result, ''),
      CASE WHEN json_type(record) = 'object' THEN coalesce(
        json_extract(record, '$.stdout') || CASE WHEN json_extract(record, '$.stderr') <> '' THEN char(10) || json_extract(record, '$.stderr') ELSE '' END,
        json_extract(record, '$.file.content')) END,
      toolUseResult, tool_result) END AS output
  FROM u
)
SELECT t.id, t.session_id, t.line, t.type, t.content_type, o.name, o.file_path, o.is_error,
       substr(t.content, 1, :chars) AS content, substr(o.input, 1, :chars) AS input,
       o.output_from, length(o.output) AS output_chars, substr(o.output, 1, :chars) AS output
FROM t LEFT JOIN o ON o.id = t.id;
