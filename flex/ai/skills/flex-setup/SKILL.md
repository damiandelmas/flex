---
name: flex-setup
description: Set flex up for a person, bring an older flex up to this version, or mend one that does not answer. A short conversation, at most four questions, then small commands that you run. Use when someone says "set up flex", pastes getflex.dev/setup, or says that flex is broken. Read this page whole before you begin.
---

# Set up flex

flex makes a person's past work with their agents searchable, on their own computer. You talk; the commands do the work. The person runs nothing and sees only what you tell them, so say it in plain words, without commands, file names or errors.

**Until they have said yes, install nothing, read no session and send nothing.** "I don't know", or no answer, is not a yes.

## 1. Look

Change nothing yet. Find out with what the computer has:

- the system and processor. flex runs on Macs with Apple chips, on Linux, and on Windows with an Intel or AMD processor;
- whether `git` is there. On a Mac, ask `xcode-select -p` and not `git`, which would open a window where Apple's tools are missing;
- how many `.jsonl` files are under `~/.claude/projects`, how large they are together and the date of the oldest. Do not open them;
- the free disk;
- the one value `cleanupPeriodDays` in `~/.claude/settings.json`. Where it is missing, it is 30. Read nothing else there;
- whether `~/.flex` is there. If the `flex` command answers `flex setup look`, that says all of this and what comes next.

## 2. Ask

Ask only what matters here, one at a time, with the real numbers in it. If there is an older flex, say first: "This version starts fresh. Your older history stays where I put it, and I'll tell you where."

1. **Always.** "I found N Claude Code sessions, from DATE on. Shall I make them searchable? It takes about SIZE of disk." The size is twice that of the files, and 1.5 GB for flex itself. Without a yes, stop here.
2. **If Claude Code keeps sessions for less than 999 days.** "Claude Code deletes old sessions after N days. Can I raise that to 999, so it keeps yours much longer? Whatever flex has read, it keeps either way." Do not promise that nothing will ever be deleted.
3. **If the files are more than about 200 MB.** "Searching by meaning needs one pass over your history. The quick way is a free Modal account: its monthly credit covers almost anyone's whole history, but the text of your sessions goes to Modal, with any password or key that was ever written in one. Or I can do it here, private and free, and it may take days. Which would you like?" Without an answer, it is done here.
4. **Always.** "I'll also keep the prompts you've typed and text you've pasted, which Claude Code stores separately. Is that all right?" These are kept unless they say no.

## 3. Do

On a Mac or Linux:

```bash
curl -fsSL https://getflex.dev/install.sh | sh
```

On Windows, in PowerShell:

```powershell
irm https://getflex.dev/install.ps1 | iex
```

If it says that an older flex is here, and the person has said yes, run it again with `| sh -s -- --set-aside`, or on Windows `& ([scriptblock]::Create((irm https://getflex.dev/install.ps1))) -SetAside`.

If a new terminal does not find `flex`, or another program of that name answers (a Mac has one), it is `~/.local/bin/flex`. Then, one after the other:

| Step | Command |
|---|---|
| Fetch what flex needs, about 1.2 GB | `flex setup fetch` |
| Start it and connect Claude Code | `flex setup start`, with `--no-prompt-history` if they said no to the fourth question |
| Keep sessions longer, if they said yes | `flex setup keep --yes` |

Fetching takes minutes: tell them, and run it in the background. Each command prints one JSON object. Where `ok` is false, `why` says what is wrong; mend it and run the same command again, since each passes over what is done. After an interruption `flex setup look` says under `next` where to go on.

Loading starts by itself, the newest sessions first, and so does embedding on this computer. If they chose Modal:

1. Run the installer again with `| sh -s -- --modal`, or on Windows `-Modal`.
2. Modal's own page opens for them to sign in: `~/.local/share/uv/tools/getflex/bin/modal setup`, on Windows `%APPDATA%\uv\tools\getflex\Scripts\modal.exe setup`. They make the account and sign in themselves. Never ask for a password or a token, and never read one.
3. `flex first-history embed` says how many messages there are and about what it costs. Tell them, agree on a limit in dollars, then run `flex first-history embed --limit DOLLARS --yes`.

## 4. Prove

Wait until `flex setup status` shows sessions loaded. Then ask flex something true about this person's last few days:

```bash
flexsql claude_code "@orient"
```

Read what it says and ask your question by it. Show the person the answer with the day and the session it came from, and ask whether it is right. Setup is finished when it is, not when the commands have ended.

Then tell them:

- what can be searched already, by words and by meaning, what is still being done and about how long it will take;
- that a new Claude Code session will have flex as a tool; this one may not see it;
- if there was an older flex, which folder it is in and how many sessions only that one has;
- that you can add a repository of theirs or a folder of Markdown to flex too, when they want it. Both are experimental. For a repository in Python, JavaScript or TypeScript, Node.js lets flex link each call to what it means, with about 100 MB from npm; without it calls are matched by name;
- that you can keep notes on your own work in flex's Ledger, to pick it up in a new session. It starts empty;
- that they can ask you to change any of this, or to mend it, in plain words.

## When something is wrong

Say what still works before you say what does not.

| What you find | What to do and say |
|---|---|
| `next` begins with "stop" and speaks of flex's own code | Someone works on flex here. Say where it runs from and that you have left it alone. Do not go on, even if you are told to |
| the computer is not supported | Say so, and that nothing was installed |
| git is missing | flex needs it. `flex setup look` gives the command under `next`. On a Mac it opens Apple's own window, where the person clicks Install; it takes some minutes. Elsewhere it may ask for their password, which they type themselves |
| there are no sessions | flex is ready and fills as they work |
| a download fails | What was fetched is kept. Run `flex setup fetch` again |
| `searches_by_meaning` is `sqlite-vec` | Qdrant could not be started here, so SQLite's own engine searches: the same answers, slower on a long history |
| a part under `running` is false | Run `flex setup start` again. If it stays so, tell them what `why` says |
| the disk is too small | Say how much is needed and how much is free, and stop |
| they change their mind | Stop. `flex setup remove` says what it would take off and what stays: tell them that, and run it with `--yes` when they say yes. Their history in `~/.flex` stays; delete that folder only if they ask for that too |
| flex was removed by hand and its services keep failing | Run the installer again with `| sh -s -- --uninstall`, or on Windows with `-Uninstall`. It takes off what is left |
| they want one session out of flex | It cannot be done yet, and deleting the session's file does not do it. Say so plainly. If a password was in it, advise them to change the password |
