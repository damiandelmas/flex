-- @name: scripts
-- @description: Each script an agent ran with the REPL tool, with what came back. result_id is the call that delivered the result: a later Poll, or the script's own call where it answered at once. NULL where no result was delivered.
-- A script answers "(dispatched #7)" and its result arrives in a later Poll marked eval="7". Numbers start again after a restart, so a script whose number is used again before a Poll carries it has no result.
-- Read it for one session: WHERE session_id = '...'.

DROP VIEW IF EXISTS scripts;
CREATE VIEW scripts AS
SELECT x.id AS id, -- the script's call, the same id in tool_uses and transcript
       x.sid AS session_id, -- the session that ran it
       x.line AS line, -- the line of the session's file
       r.timestamp AS timestamp, -- Unix seconds
       x.eval AS eval, -- the script's number; NULL where it answered at once
       (SELECT CASE WHEN json_valid(c.content) THEN json_extract(c.content, '$.code') END
          FROM _edges_raw_content e JOIN _raw_content c ON c.hash = e.content_hash
         WHERE e.chunk_id = x.id AND e.role = 'input' ORDER BY e.ordinal LIMIT 1) AS code, -- the script
       CASE WHEN x.eval IS NULL THEN x.id ELSE x.sid || '_' || x.poll_line END AS result_id, -- the call that delivered the result
       CASE WHEN x.eval IS NULL THEN (SELECT c.content FROM _edges_raw_content e JOIN _raw_content c ON c.hash = e.content_hash
             WHERE e.chunk_id = x.id AND e.role NOT IN ('input', 'status', 'backup') ORDER BY e.ordinal DESC LIMIT 1)
            ELSE rtrim(substr(x.result, instr(x.result, '>') + 2, instr(x.result, '</event>') - instr(x.result, '>') - 2), char(10)) END AS result, -- what the agent saw
       CASE WHEN x.eval IS NULL THEN CASE x.success WHEN 1 THEN 0 WHEN 0 THEN 1 END
            WHEN x.result IS NOT NULL THEN instr(x.result, '<error>') > 0 END AS is_error, -- 1 where the script failed; NULL where no result was delivered
       CASE WHEN x.result IS NOT NULL THEN CAST(substr(x.result, instr(x.result, ' ms="') + 5) AS INTEGER) END AS ms -- how long it ran; NULL where it answered at once
FROM (
    SELECT y.*,
           -- The next row with this number: its result, unless a restart gave the number to another script first.
           lead(CASE WHEN kind = 'Poll' THEN line END) OVER same AS poll_line,
           lead(event) OVER same AS result
    FROM (SELECT s.source_id AS sid, s.position AS line, o.chunk_id AS id, 'REPL' AS kind, o.success AS success,
             CASE WHEN (SELECT c.content FROM _edges_raw_content e JOIN _raw_content c ON c.hash = e.content_hash
             WHERE e.chunk_id = o.chunk_id AND e.role NOT IN ('input', 'status', 'backup') ORDER BY e.ordinal DESC LIMIT 1) GLOB '(dispatched #[0-9]*'
                  THEN CAST(substr((SELECT c.content FROM _edges_raw_content e JOIN _raw_content c ON c.hash = e.content_hash
             WHERE e.chunk_id = o.chunk_id AND e.role NOT IN ('input', 'status', 'backup') ORDER BY e.ordinal DESC LIMIT 1), 14) AS INTEGER) END AS eval,
             NULL AS event
      FROM _edges_source s CROSS JOIN _edges_tool_ops o ON o.chunk_id = s.chunk_id
      WHERE +o.tool_name = 'REPL'
      UNION ALL
      -- A Poll's result opens with the nonce its own events carry; an event with
      -- another nonce is quoted text. json_each cuts the result at each script's event.
      SELECT p.sid, p.line, p.id, 'Poll', NULL,
             CAST(substr(j.value, instr(j.value, ' eval="') + 7) AS INTEGER), j.value
      FROM (SELECT s.source_id AS sid, s.position AS line, o.chunk_id AS id,
                   (SELECT c.content FROM _edges_raw_content e JOIN _raw_content c ON c.hash = e.content_hash
             WHERE e.chunk_id = o.chunk_id AND e.role NOT IN ('input', 'status', 'backup') ORDER BY e.ordinal DESC LIMIT 1) AS out
            FROM _edges_source s CROSS JOIN _edges_tool_ops o ON o.chunk_id = s.chunk_id
            WHERE +o.tool_name = 'Poll') p
      JOIN json_each('[' || replace(json_quote(p.out),
             '<event nonce=\"' || substr(p.out, instr(p.out, 'delivery: ') + 10,
                                         instr(p.out, ' — an event') - instr(p.out, 'delivery: ') - 10) || '\" kind=\"repl-eval\"',
             '","') || ']') j
      WHERE instr(p.out, 'delivery: ') > 0 AND j.key > 0) y
    WINDOW same AS (PARTITION BY sid, eval ORDER BY line)
) x
JOIN _raw_chunks r ON r.id = x.id
WHERE x.kind = 'REPL'
AND EXISTS (SELECT 1 FROM _coding_agent_source_visibility vis WHERE vis.source_id = x.sid AND vis.visible = 1);
