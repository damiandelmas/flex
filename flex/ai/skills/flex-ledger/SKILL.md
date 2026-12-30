---
name: flex-ledger
description: "Read the flex Ledger: notes on past agent sessions, each tied to the exact messages it is about. Use to see what happened lately, pick up earlier work after a compaction or in a new session, learn what another agent did, or find when and why something was decided, and to get from a short description down to the original words. Read this page in full before using it."
keywords: "Ledger, flex ledger, ledger, continuity, description, summary, message, landmark, note, annotations, recent, catch up, pick up, compaction, handover, what happened, what was decided, session history, table of contents, agent memory, progressive disclosure, ledger_entries"
key_phrases: "what happened lately, where did we leave off, what was decided and why, what has that agent been doing, how did we end up with this, find the exact words"
---

# The Ledger

**ALWAYS RUN THE ORIENT FIRST: `flexsql ledger "@orient"`. IT SAYS WHAT THIS LEDGER HOLDS.** A new one is empty and fills as agents write in it, with the skill `flex-ledger-write`.

## Abstract

The Ledger holds short notes on past agent sessions. Each note names the exact messages it is about, so an agent can see what happened in a long session, choose a place in it, and open the original words there.

## Overview

A session is kept whole, line by line, and is too long to read again. The Ledger is a shorter way of reading it. You start with descriptions, two or three sentences each, open the summary of a stretch that matters, and open its messages when you need the words themselves. A session id and a line number mark the place, and they are the same at every depth.

## One place, three depths

A description, a summary and a message are not three records of different things. They are one place in a session, read at more or less length.

```text
description    two or three sentences: what this was about, how it came out
     │
     ▼
summary        what happened, in order: what was decided, what failed, where it ended
     │
     ▼
message        the original, word for word
```

Most of a session is covered by summaries, each standing for a stretch of messages. A **landmark** is one message marked because its exact words matter: a decision, a correction, a change of direction, a result. It has a description and no summary, so you go straight from its description to the message.

Read down only as far as the question needs. "Is this session about search?" ends at a description. "What did the user decide?" ends at a message.

## What happened lately?

Run this first. It returns descriptions with the time, the session and the lines to open, then the newest messages that have no note yet, so the end of a live session is not missed. `first` and `last` are the lines a row stands for. It shows the newest matches, and its last row says how many there were; `last=` asks for more.

```bash
flexsql ledger "@recent who=$CLAUDE_CODE_SESSION_ID last=10"       # your own session
flexsql ledger "@recent since='-1 hour'"                           # everyone
```

## Find a subject

Search by the names a note would use: the tool, the page, the feature, the client. Give several likely names joined with `OR`, not one: a note uses its writer's words, not yours. Put double quotes around a phrase or a name with a dot or a hyphen in it. The user dictates, so a name may be spelled as it sounds; give both spellings. `who` and `since` narrow it.

```bash
flexsql ledger "@recent about='checkout OR payment' last=40"
flexsql ledger "@recent about='\"cart.py\"'"
```

That gives the newest notes. For how a subject began, read its landmarks from the oldest. In order they are its history, and a later one can reverse an earlier one. Set the date near where the subject begins, since a common word fills the limit with older things. When the thing was renamed along the way, search the new name too.

```bash
flexsql ledger <<'EOF'
SELECT datetime(e.message_ts, 'unixepoch', 'localtime') AS at, e.session_id,
       substr(e.target_chunk_id, length(e.session_id) + 2) AS first, e.description
FROM keyword('checkout OR payment') AS k
JOIN ledger_entries AS e ON e.annotation_id = k.id
WHERE e.kind = 'landmark' AND e.message_ts >= unixepoch('2026-01-01')
ORDER BY e.message_ts
LIMIT 40;
EOF
```

When you don't know the words a note would use, ask by meaning. Write a sentence as the note itself might put it, not a question:

```bash
flexsql ledger <<'EOF'
SELECT datetime(e.message_ts, 'unixepoch', 'localtime') AS at, e.kind, e.session_id,
       substr(e.target_chunk_id, length(e.session_id) + 2) AS first, e.description
FROM vec_ops('similar:the user complains that the checkout fails for gift cards and says what should happen pool:20') AS v
JOIN ledger_entries AS e ON e.annotation_id = v.id
ORDER BY v.score DESC;
EOF
```

It finds what a note is about, not one exact note, and a common word such as "error" can lead it to another subject. When you know a name, search by the name first.

Notes use their writer's words. When you know what the user said, search their messages instead:

```bash
flexsql claude_code <<'EOF'
SELECT datetime(t.timestamp, 'unixepoch', 'localtime') AS at, t.session_id, t.line, k.snippet
FROM keyword('checkout OR payment') AS k
JOIN transcript AS t ON t.id = k.id
WHERE t.type = 'user' AND t.content_type = 'text' AND t.isMeta IS NOT 1 AND t.sender IS NULL
  AND t.session_id NOT LIKE 'agent-%' AND t.timestamp >= unixepoch('2026-01-01')
  AND t.content NOT LIKE '%<task-notification>%' AND t.content NOT LIKE 'This session is being continued%'
ORDER BY t.timestamp
LIMIT 20;
EOF
```

## Read one session from start to end

Its descriptions in order are its table of contents. For a very long session, add `AND kind = 'landmark'` to read only the turning points.

```bash
flexsql ledger <<'EOF'
SELECT datetime(message_ts, 'unixepoch', 'localtime') AS at, kind,
       substr(target_chunk_id, length(session_id) + 2) AS first,
       substr(coalesce(target_end_chunk_id, target_chunk_id), length(session_id) + 2) AS last,
       description
FROM ledger_entries
WHERE session_id = '<session>'
ORDER BY message_ts;
EOF
```

## Open a summary

Use the session and the first line from any row above. The numbers in brackets after a quotation are the lines it comes from.

```bash
flexsql ledger "SELECT note FROM ledger_entries WHERE target_chunk_id = '<session>_<first>'"
```

## Open the messages

This returns what was said between two lines, whole, with the tool calls left out. A short answer such as "yes" means nothing without the message before it, so start a few lines earlier when you open a landmark.

```bash
flexsql claude_code <<'EOF'
SELECT line, type, content
FROM transcript
WHERE session_id = '<session>' AND line BETWEEN <first> AND <last> AND content_type = 'text'
ORDER BY line;
EOF
```

What an agent said it did is in its messages. What it really did, and what came back, is in its calls:

```bash
flexsql claude_code <<'EOF'
SELECT line, name, file_path, is_error, substr(input, 1, 300) AS input, substr(tool_result, 1, 300) AS result
FROM tool_uses
WHERE session_id = '<session>' AND line BETWEEN <first> AND <last>
ORDER BY line;
EOF
```

## Pick up earlier work

After a compaction, or when you take over from another agent, read the session's descriptions in order, then its landmarks with their messages whole, newest last. Then run `@recent` for that session, for what came after the last note.

```bash
flexsql ledger <<'EOF'
ATTACH 'claude_code' AS cc;
SELECT * FROM (
  SELECT t.line, t.type, e.description, t.content AS message
  FROM ledger_entries AS e
  JOIN cc.transcript AS t ON t.id = e.target_chunk_id
  WHERE e.session_id = '<session>' AND e.kind = 'landmark'
  ORDER BY t.line DESC LIMIT 15)
ORDER BY line;
EOF
```

## Acting on what you find

A description or a summary is what an agent wrote about a session. Open the message before you act on it, quote it or tell the user it was decided. Check that the words are the user's own: what they pasted is not, and a message that opens by naming a sender came from another agent. Then look at the later descriptions on the same subject, in case they changed their mind.

When the user has already answered your question, act on the answer and quote it.
