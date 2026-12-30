#!/usr/bin/env python3
"""
Soft file operation detection from Bash commands.

Reads a command as a shell does (quotes, heredocs, redirections, cd) and infers
which files it reads, writes, edits, copies, moves or deletes. What stands
inside quotes or a heredoc is an argument, never a command of its own.
"""

import os
import re
from pathlib import Path
from dataclasses import dataclass
from typing import Optional

@dataclass
class SoftFileOp:
    file_path: str
    inferred_op: str  # write, edit, delete, move, copy, read
    confidence: str   # low, medium, high
    detection_method: str = "parsed"

# Characters that mean a word is not a literal path: unexpanded vars ($VAR),
# brace expansion ({a,b}), globs (*?), substitutions, lists.
_SHELL_META = set('${}*?()"\'`,;<>|\n')

# Words that stand before a command and are not one.
_BEFORE = {"if", "then", "else", "elif", "do", "while", "until", "!", "{", "}", "time",
           "sudo", "nohup", "command", "exec", "env", "nice", "ionice", "stdbuf", "timeout"}
_READERS = {"cat", "head", "tail", "less", "more", "wc", "file", "stat",
            "md5sum", "sha256sum", "sha1sum", "shasum"}
# Options whose value is the next word.
_VALUED = {
    "head": {"-n", "-c"}, "tail": {"-n", "-c", "--pid", "-s"}, "stat": {"-c", "-f", "--format", "--printf"},
    "shasum": {"-a"}, "sed": {"-e", "-f", "-l"}, "touch": {"-d", "-t", "-r"}, "mkdir": {"-m"},
    "cp": {"-t", "-S"}, "mv": {"-t", "-S"}, "nice": {"-n"}, "ionice": {"-c", "-n"}, "timeout": {"-k", "-s"},
    "grep": {"-A", "-B", "-C", "-m", "-e", "-f", "-d", "-D"},
    "rg": {"-A", "-B", "-C", "-m", "-e", "-f", "-g", "-t", "-T", "-r", "-j", "-M", "-d", "--glob", "--type", "--sort", "--max-depth"},
}


def _clean_target(fp: str) -> Optional[str]:
    """The path, or None where the word is shell syntax or no path at all."""
    fp = (fp or "").strip()
    if not fp or fp == "-" or any(ch in fp for ch in _SHELL_META):
        return None
    return fp


def _close(text: str, i: int) -> int:
    """Where the bracket that opened just before i closes, past any quotes."""
    depth = 1
    while i < len(text):
        c = text[i]
        if c == "\\":
            i += 1
        elif c == "'":
            i = text.find("'", i + 1)
            if i < 0:
                return len(text)
        elif c == "(":
            depth += 1
        elif c == ")":
            depth -= 1
            if not depth:
                return i
        i += 1
    return len(text)


def _read(text: str) -> list:
    """The commands in order: ("run", words, [(operator, target)]), with
    ("(",) and (")",) around a subshell. A command the text breaks off in, such as an
    unclosed quote, is left out."""
    out, words, redirects = [], [], []
    word, pending, heredocs = None, None, []        # pending: the redirection a word completes
    i, n = 0, len(text)

    def end_word():
        nonlocal word, pending
        if word is None:
            return
        if pending is None:
            words.append(word)
        elif pending.startswith("<<") and pending != "<<<":
            heredocs.append((word, pending == "<<-"))
        elif pending != "<<<" and pending != "dup":
            redirects.append((pending, word))
        word, pending = None, None

    def end_command():
        nonlocal words, redirects
        end_word()
        if words or redirects:
            out.append(("run", words, redirects))
        words, redirects = [], []

    def inner(start):
        """A substitution runs commands of its own; to the word it is unknown."""
        nonlocal word
        stop = _close(text, start)
        out.append(("(",))
        out.extend(_read(text[start:stop]))
        out.append((")",))
        word = (word or "") + "$"
        return stop + 1

    while i < n:
        c = text[i]
        if c == "\\":
            if text[i + 1:i + 2] != "\n":
                word = (word or "") + text[i + 1:i + 2]
            i += 2
        elif c == "'":
            stop = text.find("'", i + 1)
            if stop < 0:
                return out
            word = (word or "") + text[i + 1:stop]
            i = stop + 1
        elif c == '"':
            word, i = word or "", i + 1
            while i < n and text[i] != '"':
                if text[i] == "\\" and i + 1 < n:
                    word += text[i + 1]
                    i += 2
                elif text.startswith("$(", i) and not text.startswith("$((", i):
                    i = inner(i + 2)
                else:
                    word += text[i]
                    i += 1
            if i >= n:
                return out
            i += 1
        elif text.startswith("$((", i) or (text.startswith("((", i) and word is None and not words):
            i = _close(text, i + (2 if c == "$" else 1)) + 1
            word = (word or "") + "$"
        elif text.startswith("$(", i) or (c in "<>" and text[i + 1:i + 2] == "("):
            i = inner(i + 2)
        elif c == "`":
            stop = text.find("`", i + 1)
            if stop < 0:
                return out
            out.extend(_read(text[i + 1:stop]))
            word, i = (word or "") + "$", stop + 1
        elif c == "#" and word is None:
            stop = text.find("\n", i)
            i = n if stop < 0 else stop
        elif c == "\n":
            end_command()
            i += 1
            for mark, tabs in heredocs:             # their bodies start here
                while i < n:
                    stop = text.find("\n", i)
                    stop = n if stop < 0 else stop
                    line, i = text[i:stop], stop + 1
                    if (line.lstrip("\t") if tabs else line) == mark:
                        break
            heredocs.clear()
        elif c in " \t\r":
            end_word()
            i += 1
        elif words[:1] == ["[["]:                   # < and > compare here
            word, i = (word or "") + c, i + 1
            if word == "]]":
                end_word()
                words = ["true"]
        elif c in "<>" or text.startswith("&>", i):
            if word is not None and word.isdigit():
                word = None                         # the descriptor of 2>
            end_word()
            m = re.compile(r"&>>|&>|<<<|<<-|<<|<>|<|>>|>\||>").match(text, i)
            pending, i = m.group(0), m.end()
            if text[i:i + 1] == "&":
                pending, i = "dup", i + 1
        elif c in ";&|":
            end_command()
            i += 1
        elif c in "()":
            end_command()
            out.append((c,))
            i += 1
        else:
            word, i = (word or "") + c, i + 1
    end_command()
    return out


def _arguments(name: str, words: list) -> tuple:
    """(what is not an option, the options), values of options left out."""
    rest, options, i = [], [], 0
    while i < len(words):
        w = words[i]
        if w == "--":
            return rest + words[i + 1:], options
        if w.startswith("-") and len(w) > 1:
            options.append(w)
            i += w in _VALUED.get(name, ())
        else:
            rest.append(w)
        i += 1
    return rest, options


def _operations(words: list) -> list:
    """(operation, path, confidence) for one command's words."""
    while words:
        name = words[0].rsplit("/", 1)[-1]
        if re.match(r"[A-Za-z_]\w*=", words[0]):
            words = words[1:]
        elif name in _BEFORE:
            rest = words[1:]
            while rest and rest[0].startswith("-") and name not in ("!", "{", "}"):
                rest = rest[2 if rest[0] in _VALUED.get(name, ()) else 1:]
            words = rest[1:] if name == "timeout" else rest
        else:
            break
    if not words:
        return []
    args, options = _arguments(name, words[1:])
    if name in _READERS:
        return [("read", a, "medium" if name in ("file", "stat") else "high") for a in args
                if not (name in ("head", "tail") and re.fullmatch(r"\+?\d+", a))]
    if name in ("grep", "rg"):
        given = any(o in ("-e", "-f", "--files") or o.startswith(("-e", "--regexp")) for o in options)
        return [("read", a, "high") for a in (args if given else args[1:])]
    if name == "sed":
        files = args if "-e" in options or "-f" in options else args[1:]
        inplace = any(re.match(r"-[nErsz]*i|--in-place", o) for o in options)
        return [("edit" if inplace else "read", a, "high") for a in files]
    if name == "tee":
        return [("edit" if "-a" in options else "write", a, "high") for a in args]
    if name in ("cp", "mv") and len(args) > 1:
        moved = [("delete", a, "high") for a in args[:-1]] if name == "mv" else []
        return [("copy" if name == "cp" else "move", args[-1], "high")] + moved
    if name in ("rm", "rmdir", "unlink"):
        return [("delete", a, "high") for a in args]
    if name == "touch":
        return [("write", a, "medium") for a in args]
    if name == "mkdir":
        return [("write", a, "high") for a in args]
    return []


def detect_file_ops(command: str, cwd: str = None) -> list[SoftFileOp]:
    """
    Detect file operations from a Bash command.

    Returns list of SoftFileOp with inferred operations. A relative path is
    resolved from where the command had moved with cd; after a cd to a place the
    text does not say, relative paths are left out.
    """
    found = []

    def run(text, here):
        outer = []
        for kind, *rest in _read(text):
            if kind == "(":
                outer.append(here)
                continue
            if kind == ")":
                here = outer.pop() if outer else here
                continue
            words, redirects = rest
            ops = _operations(words)
            for operator, target in redirects:
                if not target.startswith("/dev/"):
                    ops.append(({"<": "read", "<>": "edit", ">>": "edit", "&>>": "edit"}.get(operator, "write"),
                                target, "medium"))
            for op, path, confidence in ops:
                path = _clean_target(path)
                if path and (here is not None or cwd is None or path.startswith(("/", "~"))):
                    found.append(SoftFileOp(_resolve_path(path, here), op, confidence))
            while words and (words[0] in _BEFORE or re.match(r"[A-Za-z_]\w*=", words[0])):
                words = words[1:]
            if words[:1] == ["cd"]:
                to = _clean_target(words[1]) if len(words) > 1 else "~"
                here = _resolve_path(to, here) if to and (here or to.startswith(("/", "~"))) else None
            elif words and words[0].rsplit("/", 1)[-1] in ("bash", "sh", "zsh"):
                script = next((words[i + 1] for i, w in enumerate(words[:-1]) if re.fullmatch(r"-[a-z]*c", w)), None)
                if script:
                    run(script, here)

    run(command.strip(), cwd)

    # Deduplicate by file_path, keeping highest confidence
    seen = {}
    confidence_rank = {"high": 3, "medium": 2, "low": 1}
    for op in found:
        key = (op.file_path, op.inferred_op)
        if key not in seen or confidence_rank[op.confidence] > confidence_rank[seen[key].confidence]:
            seen[key] = op

    return list(seen.values())

def _resolve_path(filepath: str, cwd: str = None) -> str:
    """Resolve relative paths to absolute."""
    if not filepath:
        return filepath

    # Already absolute
    if filepath.startswith("/"):
        return filepath

    # Home directory
    if filepath.startswith("~"):
        expanded = os.path.expanduser(filepath)
        # Unknown "~user" tokens, or systems without a resolvable home, must not
        # abort session ingestion. Keep the literal token when expansion fails.
        if expanded.startswith("~"):
            return filepath
        return expanded

    # Relative - use cwd if available
    if cwd:
        return os.path.normpath(str(Path(cwd) / filepath))

    return filepath
