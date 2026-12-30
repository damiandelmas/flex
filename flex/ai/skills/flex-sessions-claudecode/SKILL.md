---
name: flex:sessions:claudecode
description: "Search Claude Code session history: why something was decided, who changed a file, what the user said, what another agent did, where work was left off. Use for any question about past Claude Code work, in any session on this machine. Read this skill in full and run its orient before using it."
allowed-tools:
  - mcp__flex__flex
user-invocable: true
argument-hint: "what to find (e.g. 'why did we switch to Qdrant', 'history of auth.py', 'where did we leave off')"
---

# Claude Code sessions

Search `claude_code`. The flex tool's own text covers syntax. This skill covers how to move.

## Start Here

Run `@orient` first. Always. It returns the views, their columns, the searches and the saved queries.

A place in history is a session and a line. `transcript` holds what was said, `tool_uses` what was done, `sessions` one row per session. A subagent is a session of its own, and its id begins `agent-`.

## Traversal

Start from what you hold. Get to a few sessions. Drop. Whatever new name turns up is what you hold now.

**Your own session.** The id is in `$CLAUDE_CODE_SESSION_ID`. The newest messages:

```sql
SELECT line, type, substr(content, 1, 300) AS content FROM transcript
WHERE session_id = '<session>' AND content_type = 'text'
ORDER BY line DESC LIMIT 20;
```

**A repo or a folder.** The sessions that changed it, not the ones that were started in it:

```sql
SELECT session_id, count(*) AS changes, max(datetime(timestamp, 'unixepoch', 'localtime')) AS last
FROM session_repository_evidence
WHERE evidence_path LIKE '/path/to/repo/%' AND operation_type = 'mutation' AND timestamp >= unixepoch('now', '-7 days')
GROUP BY session_id ORDER BY changes DESC LIMIT 10;
```

**A file.** Every change, newest first, with what the person had asked for:

```sql
SELECT u.session_id, u.line, datetime(u.timestamp, 'unixepoch', 'localtime') AS at,
       (SELECT substr(t.content, 1, 200) FROM transcript t
        WHERE t.session_id = u.session_id AND t.line < u.line AND t.type = 'user' AND coalesce(t.origin, 'human') = 'human' AND t.sender IS NULL
        ORDER BY t.line DESC LIMIT 1) AS request
FROM session_repository_evidence e JOIN tool_uses u ON u.id = e.chunk_id
WHERE e.evidence_path = '/path/to/file' AND e.operation_type = 'mutation' AND u.name IN ('Edit', 'Write')
ORDER BY u.timestamp DESC LIMIT 20;
```

**What the user said.** Their own prompts, in all of history, by words and by meaning:

```sql
WITH p AS (
  SELECT id, 1.0 / (60 + row_number() OVER (ORDER BY score DESC, id)) AS s
  FROM keyword('"term" OR "likely word" OR "another"',
    'SELECT id FROM transcript WHERE type = ''user'' AND sender IS NULL')
  UNION ALL
  SELECT id, 1.0 / (60 + row_number() OVER (ORDER BY score DESC, id))
  FROM vec_ops('similar:One sentence, the way the user would have said it. pool:100',
    'SELECT id FROM transcript WHERE type = ''user'' AND sender IS NULL')),
hits AS MATERIALIZED (SELECT id, sum(s) AS s FROM p GROUP BY id ORDER BY s DESC LIMIT 100)
SELECT t.session_id, t.line, datetime(t.timestamp, 'unixepoch', 'localtime') AS at, substr(t.content, 1, 300) AS content
FROM hits h JOIN transcript t ON t.id = h.id
WHERE coalesce(t.origin, 'human') = 'human'
ORDER BY h.s DESC LIMIT 15;
```

`sender` is the agent that signed a message, NULL for the person. For a span of days, add `AND timestamp >= unixepoch(''2026-11-26'')` inside both filters.

**A few sessions.** Search only inside them:

```sql
SELECT t.session_id, t.line, t.type, k.snippet
FROM keyword('"term" OR "likely word"',
  'SELECT id FROM transcript WHERE content_type = ''text'' AND session_id IN (''<session>'', ''<session>'')') k
JOIN transcript t ON t.id = k.id ORDER BY k.score DESC LIMIT 15;
```

**Only an idea.** Words and meaning, merged, over the last weeks. Widen the days when it finds nothing:

```sql
WITH w AS (SELECT id, row_number() OVER (ORDER BY score DESC, id) AS place
  FROM keyword('"term" OR "likely word" OR "another"',
    'SELECT id FROM transcript WHERE content_type = ''text'' AND timestamp >= unixepoch(''now'', ''-14 days'')')),
m AS (SELECT id, row_number() OVER (ORDER BY score DESC, id) AS place
  FROM vec_ops('similar:Two sentences, the way the message itself would say it. pool:100',
    'SELECT id FROM transcript WHERE content_type = ''text'' AND timestamp >= unixepoch(''now'', ''-14 days'')'))
SELECT t.session_id, t.line, t.type, substr(t.content, 1, 300) AS content
FROM (SELECT id, sum(1.0 / (60 + place)) AS s
      FROM (SELECT * FROM w WHERE place <= 100 UNION ALL SELECT * FROM m) GROUP BY id) b
JOIN transcript t ON t.id = b.id ORDER BY b.s DESC LIMIT 10;
```

**A line.** Stop searching and read around it. "Yes" means nothing without the message before it:

```sql
SELECT line, type, content FROM transcript
WHERE session_id = '<session>' AND line BETWEEN <line> - 20 AND <line> + 20 AND content_type = 'text' ORDER BY line;
```

Then what was really done there, and what came back:

```sql
SELECT line, name, file_path, is_error, substr(input, 1, 300) AS input, substr(tool_result, 1, 300) AS result FROM tool_uses
WHERE session_id = '<session>' AND line BETWEEN <line> - 20 AND <line> + 20 ORDER BY line;
```

**Leave** when two searches in one place bring nothing new: more days, other words, other sessions. **Stop** when you are reading the words that answer it, and nothing later changes them.

## Question Types

*"Why did we do it this way?"* An idea, then a line, then what came before it. Look later for a change of mind.

*"What did I say about X?"* Only the person's own words: add `AND type = 'user' AND sender IS NULL` to the scope. What they paste is in there too, so read before you quote. The query is above.

*"Who changed this, and why?"* The file, then the line, then the request before it.

*"Where did we leave off?"* The session's newest messages.

*"What did that agent do?"* Its session, then its calls. What it said it did is not what it did.

## Methodology

1. **Orient first.**
2. **Discover then narrow.** Broad first, then only inside what you found.
3. **Scope before scoring.** The second argument of `keyword()` and `vec_ops()` is a SELECT of ids. Give it the session, the days or the speaker you know.
4. **Exact terms use keyword.** Each in double quotes: a bare hyphen or dot is an error.
5. **Show the words.** Quote what was said, with its session and line. Never summarize what you can quote.

# Final

**USE YOUR JUDGEMENT TO BEST ANSWER THE USER'S QUERY. QUALIFY STATEMENTS WHEN THERE IS NO EXPLICIT EVIDENCE FOR YOUR CLAIMS. ALWAYS RUN `@orient` FIRST.**
