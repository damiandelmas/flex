---
name: flex-ledger-write
description: "Write notes in the flex Ledger: mark a message whose exact words matter, or summarise a stretch of a session, so that another agent can find it and carry on. Use to index your own session, before a handover or a compaction, or when the user asks for something to be noted in the Ledger. Read this page in full before writing."
keywords: "Ledger, flex ledger, write, note, annotate, annotation, landmark, summary, description, Overview, index my session, handover, compaction, quotation, coverage, save, JSON"
key_phrases: "ledger this session, annotate your session, note this in the Ledger, index yourself before you compact, write a landmark, write a summary"
---

# Writing in the Ledger

**ALWAYS RUN THE ORIENT FIRST: `flexsql ledger "@orient"`.**

## Abstract

A note in the Ledger says what happened at one exact place in a session. This page says what makes a good one, how to save it, and who may change it afterwards.

## Overview

There are two kinds of note. A landmark stands for one message whose exact words matter, and a summary stands for a stretch of messages. Each message belongs to one note only, so you write where nothing is written yet. The session keeps the original, and the note leads back to it.

## Who may write what

An agent may write notes about its own session, since it knows best what mattered. It may also mend or remove its own notes, as the end of this page says. Leave another agent's note as it is, and tell the user when you find it wrong.

## The two kinds

**A landmark** is for a message someone will need word for word: a decision, a correction, an idea, a plan, a finding or a delivered result. Choose few, at most about one in twenty-five of the lines you cover, tool calls included. When the user only says "yes", mark the message they answered, and say in the note what they decided. The note is two or three plain sentences: what the message records, and why it matters. A single message left over between two notes gets a landmark too, however small.

**A summary** covers the messages between landmarks. An agent that has only the summaries and the landmarks should be able to carry on almost without a break. It opens with `Overview: ` and two or three sentences that name the thing the work was about and how it came out. That opening is the description, which is what others read first and search, so use the names they would search for. After a blank line, tell what happened in order, in short paragraphs: what was asked and decided and why, what failed and what worked instead, where the work is, and how it stood at the last message.

## Writing it truly

Write only what the messages you are covering show. A proposal is not a decision, and a reported result is not a checked one. Say who said what, and give messages from other agents to those agents, not to the user. Text the user pasted is not their own words. Never write a password or a key: say what kind it was and where.

Quote the user when they ask, decide or correct. A quotation is one line, copied exactly, with `User` or `Assistant` as the speaker and the line it comes from. `[…]` marks a cut you made:

```text
> **User:** The total has to be right for gift cards too. (134)
```

## See what is already written

This shows the notes on a session, newest last, with the first and last line each one covers. Write only on lines that none of them covers.

```bash
flexsql ledger <<'EOF'
SELECT * FROM (
  SELECT kind,
         CAST(substr(target_chunk_id, length(session_id) + 2) AS INTEGER) AS first,
         CAST(substr(coalesce(target_end_chunk_id, target_chunk_id), length(session_id) + 2) AS INTEGER) AS last,
         substr(description, 1, 120) AS description
  FROM ledger_entries
  WHERE session_id = '<session>'
  ORDER BY first DESC LIMIT 20)
ORDER BY first;
EOF
```

These are the lines after a given one that hold something, to choose from:

```bash
flexsql claude_code "SELECT line, type, name, substr(content, 1, 100) AS opening FROM transcript WHERE session_id = '<session>' AND line > <last> ORDER BY line"
```

Then read what was said between two lines whole, before you write about it. What an agent did, and what came back, is in its calls:

```bash
flexsql claude_code "SELECT line, type, content FROM transcript WHERE session_id = '<session>' AND line BETWEEN <first> AND <last> AND content_type = 'text' ORDER BY line"
flexsql claude_code "SELECT line, name, substr(input, 1, 600), substr(tool_result, 1, 600) FROM tool_uses WHERE session_id = '<session>' AND line BETWEEN <first> AND <last> ORDER BY line"
```

You need not cover everything. A stretch you do cover may be as short as two messages, when it is about something of its own.

## Save

Write the notes to a JSON file in your scratch folder, by line number. A landmark has only `from`. A summary has `from` and `to`, its first and last line, and `\n\n` for the blank line after its opening. Take the lines from the list above, since both ends must hold a message or a tool call.

```json
[
  {"from": 120, "note": "What the message records, and why it matters."},
  {"from": 121, "to": 160, "note": "Overview: What this was about and how it came out.\n\nWhat happened, in order.\n\n> **User:** the exact words (134)"}
]
```

```bash
flexsql ledger "@save session=$CLAUDE_CODE_SESSION_ID notes=<file>.json"
```

It checks every note first, then saves all of them or none. It refuses lines that hold no message, a stretch that ends before it starts, lines that have a note already, a summary without its `Overview: `, and a quotation that is not word for word in the line it names. When it answers `nothing saved`, mend what it lists and send the whole file again. New messages take about a minute to reach flex.

## Change or remove your own note

Read the note first, with its revision:

```bash
flexsql ledger "SELECT current_revision, note FROM annotations WHERE target_chunk_id = '<session>_<first>'"
```

Then change its words, or remove it. The revision makes sure nobody changed it since you read it. If somebody did, nothing happens and nothing is said, so read it again afterwards. Earlier versions are kept.

```bash
flexsql ledger <<'EOF'
UPDATE annotations SET note = '<new text>'
WHERE target_chunk_id = '<session>_<first>' AND current_revision = <revision>;
EOF
```

```bash
flexsql ledger <<'EOF'
DELETE FROM annotations
WHERE target_chunk_id = '<session>_<first>' AND current_revision = <revision>;
EOF
```

A note cannot be moved to other messages. Remove it and write a new one, so that every message is still covered once.
