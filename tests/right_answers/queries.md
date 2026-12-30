# The queries behind the eight questions

Written from what the orient of `claude_code` says of its relations. `run_right_answers.py` fills in the names in angle brackets and asks them.

### Which session was it?

```sql
SELECT session_id, primary_cwd, ended_at, message_count, substr(title, 1, 100) AS title
FROM sessions
WHERE end_time >= unixepoch('now', '-7 days') AND session_id NOT LIKE 'agent-%'
  AND (primary_cwd = '<folder>' OR primary_cwd LIKE '<folder>/%')
ORDER BY end_time DESC, session_id
LIMIT 20;
```

### Where was this said?

```sql
SELECT t.id, t.line, t.type, k.snippet
FROM keyword('timeout', 'SELECT id FROM transcript WHERE session_id = ''<session_id>''') k
JOIN transcript t ON t.id = k.id
WHERE t.content_type = 'text'
ORDER BY k.score DESC, t.line
LIMIT 10;
```

### What failed?

```sql
SELECT line, id, name, substr(coalesce(json_extract(input, '$.command'), file_path, input), 1, 120) AS sent,
       substr(tool_result, max(instr(tool_result, '<error>'), 1), 300) AS error
FROM tool_uses
WHERE session_id = '<session_id>'
  AND (is_error = 1 OR tool_result LIKE 'Exit code %' OR tool_result LIKE '<tool_use_error>%'
       OR (name = 'Poll' AND instr(tool_result, '>' || char(10) || '<error>') > 0))
ORDER BY line DESC
LIMIT 20;
```

### Who changed this file, and why?

```sql
SELECT u.session_id, u.line, u.name, datetime(u.timestamp, 'unixepoch', 'localtime') AS at,
       (SELECT substr(t.content, 1, 200) FROM transcript t
        WHERE t.session_id = u.session_id AND t.line < u.line AND t.type = 'user'
          AND t.origin = 'human' AND t.sender IS NULL
        ORDER BY t.line DESC LIMIT 1) AS request
FROM session_repository_evidence e
JOIN tool_uses u ON u.id = e.chunk_id
WHERE e.evidence_path = '<absolute path>' AND e.operation_type = 'mutation'
  AND u.name IN ('Write', 'Edit') AND u.is_error IS NOT 1
ORDER BY u.timestamp, u.id;
```

### Which agents were started?

```sql
SELECT line, 'agent-' || json_extract(CASE WHEN json_valid(toolUseResult) THEN toolUseResult END, '$.agentId') AS child,
       json_extract(coalesce(input, tool_result), '$.description') AS description,
       json_extract(coalesce(input, tool_result), '$.prompt') AS asked,
       is_error -- 1: the call failed; with no child as well, the agent never started
FROM tool_uses
WHERE session_id = '<session_id>' AND name IN ('Agent', 'Task')
ORDER BY line;
```

```sql
SELECT line, content FROM transcript
WHERE session_id = '<agent session id>' AND type = 'assistant'
ORDER BY line DESC LIMIT 1;
```

## End
