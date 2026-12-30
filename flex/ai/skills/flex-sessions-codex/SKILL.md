---
name: flex:sessions:codex
description: "Search Codex session history: what was asked, decided, run and edited in past Codex sessions on this machine. Read this skill in full and run its orient before using it."
allowed-tools:
  - mcp__flex__flex
user-invocable: true
argument-hint: "what to find, or a session id"
---

# Codex sessions

Search `codex`. Run `@orient` first. It returns the views, their columns and the saved queries.

`messages` holds what was said and done, in order by `position` within a `session_id`. Its `type` is `user_prompt`, `assistant` or `tool_call`. `sessions` has one row per session.

**The latest sessions:**

```sql
SELECT session_id, title, primary_cwd, message_count, ended_at FROM sessions ORDER BY end_time DESC LIMIT 10;
```

**A word or a name.** Put it in double quotes:

```sql
SELECT m.session_id, m.position, m.type, k.snippet
FROM keyword('"term" OR "likely word"') k
JOIN messages m ON m.id = k.id ORDER BY k.score DESC LIMIT 15;
```

**An idea,** inside the days or the session you know:

```sql
SELECT m.session_id, m.position, m.type, substr(m.content, 1, 300) AS content
FROM vec_ops('similar:Two sentences, the way the message itself would say it. pool:15',
  'SELECT id FROM messages WHERE type IN (''user_prompt'', ''assistant'') AND timestamp >= unixepoch(''now'', ''-30 days'')') v
JOIN messages m ON m.id = v.id ORDER BY v.score DESC;
```

**A place.** Read around it. "Yes" means nothing without the message before it:

```sql
SELECT position, type, content FROM messages
WHERE session_id = '<session>' AND position BETWEEN <position> - 20 AND <position> + 20 AND type <> 'tool_call' ORDER BY position;
```

A tool call's input is in `tool_input` and what came back in `file_body`. `@full id=<id>` returns one row whole.

Quote what was said, with its session and position, and say so when the record does not settle the question.
