-- @name: script_calls
-- @description: Each call made inside a script, such as a Bash, Read, Edit or Write, with the script that made it. Join id to tool_uses for what the call did, and script_id to scripts for the script.
-- Claude Code does not record the script on the call. It writes a script's calls after the script's result, and script_id is read from that order. Where scripts overlap, a call can be given to the wrong one.
-- Read it for one session: WHERE session_id = '...'.

DROP VIEW IF EXISTS script_calls;
CREATE VIEW script_calls AS
SELECT z.sid || '_' || z.line AS id, -- the call, the same id in tool_uses and transcript
       z.sid AS session_id, -- the session that made it
       z.line AS line, -- the line of the session's file
       z.name AS name, -- Bash, Read, Edit, Write, or mcp__server__tool
       z.file_path AS file_path, -- the file named in the call
       z.sid || '_' || (z.last_result % 1000000000) AS script_id -- the script; NULL where it is not held
FROM (
    SELECT y.*,
           -- The last script result before this line, with its script's line in the low digits.
           max(CASE WHEN tid NOT LIKE 'repl\_%' ESCAPE '\' THEN line * 1000000000 + coalesce(own, sent) END)
               OVER (PARTITION BY sid ORDER BY line) AS last_result
    FROM (
        SELECT x.*,
               -- For a Poll: the last script before it that was given the number it carries.
               CASE WHEN eval IS NOT NULL THEN max(own) OVER (PARTITION BY sid, eval ORDER BY line) END AS sent
        FROM (
            SELECT w.*,
                   -- For a script's own result: the line of the script.
                   CASE WHEN name IS NULL THEN max(CASE WHEN name = 'REPL' THEN line END) OVER (PARTITION BY sid, tid ORDER BY line) END AS own,
                   CASE WHEN out GLOB '(dispatched #[0-9]*' THEN CAST(substr(out, 14) AS INTEGER)
                        -- A Poll's result opens with the nonce its own events carry.
                        WHEN out GLOB '<system>*delivery: * — an event*' THEN
                             (SELECT CAST(substr(h.e, instr(h.e, ' eval="') + 7) AS INTEGER)
                                FROM (SELECT substr(out, instr(out, '<event nonce="' || substr(out, instr(out, 'delivery: ') + 10,
                                             instr(out, ' — an event') - instr(out, 'delivery: ') - 10) || '" kind="repl-eval"'), 200) AS e) h
                               WHERE h.e LIKE '<event nonce=%') END AS eval
            FROM (
                SELECT n.source_id AS sid, n.line_number AS line,
                       json_extract(n.content, '$.message.content[0].name') AS name,
                       json_extract(n.content, '$.message.content[0].input.file_path') AS file_path,
                       coalesce(json_extract(n.content, '$.message.content[0].id'), json_extract(n.content, '$.message.content[0].tool_use_id')) AS tid,
                       CASE json_type(n.content, '$.message.content[0].content')
                            WHEN 'text' THEN json_extract(n.content, '$.message.content[0].content')
                            WHEN 'array' THEN json_extract(n.content, '$.message.content[0].content[0].text') END AS out
                FROM _raw_entries n
                WHERE +n.entry_type IN ('assistant', 'user') AND json_valid(n.content)
            ) w
            WHERE tid IS NOT NULL
        ) x
    ) y
) z
WHERE z.name IS NOT NULL AND z.tid LIKE 'repl\_%' ESCAPE '\'
AND EXISTS (SELECT 1 FROM _coding_agent_source_visibility vis WHERE vis.source_id = z.sid AND vis.visible = 1);
