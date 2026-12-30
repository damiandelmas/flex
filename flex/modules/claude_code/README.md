# Claude Code sessions

flex reads the sessions Claude Code keeps under `~/.claude/projects/` into one database, `claude_code`, and follows them as they are written. How to set it up is in the [README](../../../README.md).

## What is stored, and where

Every line of a session, whole, with prompts, replies, tool calls and their results, and so any password that was ever written in one. It also keeps what Claude Code writes beside them: large outputs, subagents' details, files as they were before an edit, plans and tasks, and the separate record of typed prompts and pasted text. That last one can be left out with `flex settings set prompt_history false`; the sessions hold the same words.

So that a file can be followed when it is moved or renamed, flex gives each file a session touched an id. It keeps the ids in `~/.soma`, and marks the file with its id where the disk allows, beside its text and not in it. A fingerprint of its content is kept too, and a copy only if you ask for that with `flex settings set keep_copies true`. What was asked of the `flex` tool is logged beside each database for 30 days, without the answers.

Claude Code's credentials, keys and settings are never stored. Everything else goes into one database under `~/.flex/` on this computer, about twice the size of the sessions, and stays there when Claude Code deletes a session. Nothing is sent anywhere unless you choose to have the first history embedded on your own Modal account.

## Asking

```bash
flexsql claude_code "@orient"
```

`transcript` holds what was said, `tool_uses` what was done, and `sessions` one row for each session. A place in history is a session and a line.

flex works on what is already there: as soon as it has read your sessions you can ask how something was set up yesterday, or why an edit was made. Ask in plain words:

```text
Use flex: what's the history of worker.py?
Use flex: why did we choose this library, and what did we try before it?
Use flex: what did we do this week, by project?
```

## Leaving things out

```bash
flex settings                                                  # every setting
flex settings set exclude_session_roots ~/private --database claude_code
```
