#!/usr/bin/env python3
"""Ask an installed flex the eight questions, over sessions written by hand.

A plain script: Python's own library, no Docker, the same on Linux, a Mac and
Windows. The sessions and their answers are in awkward_sessions/ beside it.
The queries are in queries.md, and the saved ones come from the database itself.

    run_right_answers.py --load              put the sessions in place, wait until flex has them, and ask
    run_right_answers.py                     ask again, as after a restart
    run_right_answers.py --state qdrant-stopped    a search by meaning fails and says so, and words answer
    run_right_answers.py --state backlog           meaning answers from what is ready and says how much is not
    run_right_answers.py --new-message             a message just written is found by words, and meaning says what it lacks
    run_right_answers.py --door URL                a large result, asked for through the tool, comes whole or is refused
    run_right_answers.py --long-history 26000      write a long made-up history, for the backlog
    run_right_answers.py --remember DIR --in FILE  note every file of an older flex; --unchanged DIR --in FILE compares

--load, --new-message and --long-history write into Claude Code's folder. They refuse where it holds anybody's
sessions but these. Ends with 0 when every answer is right.
"""
import argparse
import hashlib
import json
import os
import random
import re
import shlex
import shutil
import subprocess
import sys
import time
import urllib.request
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent / "awkward_sessions"
CLAUDE = Path(os.environ.get("CLAUDE_CONFIG_DIR") or Path.home() / ".claude")
FOLDERS = {"-home-ada-lamp", "-home-ada-first", "-home-ada-house"}
WAIT = 180


class Refused(Exception):
    pass


class Flex:
    def __init__(self, command):
        self.command, self.notes = command, ""

    def run(self, args, sql=None):
        done = subprocess.run(self.command + args, input=sql, capture_output=True, timeout=300,
                              encoding="utf-8", errors="replace")
        self.notes = done.stderr.strip()
        if done.returncode:
            raise Refused((done.stderr or done.stdout).strip()[:400])
        return json.loads(done.stdout, strict=False) if done.stdout.strip() else []

    def sql(self, sql):
        return self.run(["-json", "claude_code"], sql)

    def preset(self, name, **params):
        return self.run(["-json", "claude_code", f"@{name}", *(f"{k}={v}" for k, v in params.items())])

    def page(self, heading, n=0, **values):
        text = (HERE.parent / "queries.md").read_text(encoding="utf-8")
        part = re.search(r"^### %s\n(.*?)(?=^##+ )" % re.escape(heading), text, re.M | re.S)
        found = re.findall(r"^\x60{3}sql\n(.*?)^\x60{3}", part.group(1), re.M | re.S) if part else []
        if len(found) <= n:
            raise Refused(f"the page has no query {n + 1} under '{heading}'")
        sql = found[n]
        for k, v in values.items():
            name = next((x for x in (f"<{k}>", f"<{k.replace('_', ' ')}>") if x in sql), None)
            if name is None:
                raise Refused(f"the page's query has no <{k}>")
            sql = sql.replace(name, str(v).replace("'", "''"))
        return sql


def swap(sql, old, new):
    if old not in sql:
        raise Refused(f"the page's query no longer holds: {old}")
    return sql.replace(old, new)


def no_limit(sql):
    return re.sub(r"\bLIMIT \d+;\s*$", ";", sql)


def rows(right, given):
    """None missing, none extra, none twice, in the order given."""
    if list(right) == list(given):
        return []
    faults = [f"missing {[x for x in right if x not in given]}"] if set(right) - set(given) else []
    faults += [f"extra {[x for x in given if x not in right]}"] if set(given) - set(right) else []
    return faults or [f"twice or out of order: {list(given)}"]


def session_file(session):
    return next(HERE.glob(f"projects/**/{session}.jsonl"))


def text_at(session, line):
    o = json.loads(session_file(session).read_text(encoding="utf-8").splitlines()[line - 1])
    content = o["message"]["content"] if "message" in o else o["attachment"]["prompt"]
    return content if isinstance(content, str) else "".join(b.get("text", "") for b in content)


# --- the questions. Each returns what is wrong, as a list of words -------------

def asked(flex, c):
    given = flex.preset("asked", session=c["session"], limit=100000)
    return rows(c["expect"]["lines"], [r["line"] for r in given if r["branch_id"] == 0])


def around(flex, c):
    given = flex.preset("exchange", session=c["session"], line=c["detail"])
    return rows(c["expect"]["lines"], [r["line"] for r in given if r["branch_id"] == 0])


def which(flex, c):
    e = c["expect"]
    first, last = (int(datetime.fromisoformat(e[k].replace("Z", "+00:00")).timestamp()) for k in ("first", "last"))
    given = flex.sql(swap(flex.page("Which session was it?", folder=e["folder"]),
                          "end_time >= unixepoch('now', '-7 days')", f"end_time BETWEEN {last - 43200} AND {last + 43200}"))
    if c["session"] not in [r["session_id"] for r in given]:
        return ["the session is not among those of its folder and day"]
    t = flex.sql(f"SELECT start_time, end_time FROM sessions WHERE session_id = '{c['session']}'")[0]
    return [] if [t["start_time"], t["end_time"]] == [first, last] else \
        [f"times: right {[first, last]}, given {[t['start_time'], t['end_time']]}"]


def said(flex, c):
    sql = swap(no_limit(flex.page("Where was this said?", 0, session_id=c["session"])), "keyword('timeout'",
               "keyword('\"%s\"'" % c["detail"])
    return rows(c["expect"]["lines"], sorted(r["line"] for r in flex.sql(sql)))


def call(flex, c):
    ids = [r["id"] for r in flex.sql(f"SELECT id FROM tool_uses WHERE session_id = '{c['session']}' "
                                     f"AND line = {c['detail']} ORDER BY id")]
    faults = rows([e["block"] for e in c["expect"]["calls"]], [int(i.rsplit(":", 1)[1]) if ":" in i else 0 for i in ids])
    for e, i in zip(c["expect"]["calls"], ids):
        right = (HERE / e["came_back_file"]).read_text(encoding="utf-8") if "came_back_file" in e else e["came_back_text"]
        given = flex.preset("full", id=i)[0]
        if given["name"] != e["name"] or given["output"] != right:
            faults.append(f"block {e['block']}: right {e['name']}, {len(right)} characters; "
                          f"given {given['name']}, {len(given['output'] or '')} from {given['output_from']}")
    return faults


def failed(flex, c):
    return rows(c["expect"]["lines"], [r["line"] for r in flex.sql(no_limit(flex.page("What failed?", session_id=c["session"])))][::-1])


def changed(flex, c):
    given = flex.sql(flex.page("Who changed this file, and why?", absolute_path=c["path"]))
    right = c["expect"]["changes"]
    faults = rows([(r["session"], r["line"], r["name"]) for r in right], [(r["session_id"], r["line"], r["name"]) for r in given])
    for r, g in zip(right, given):
        if not faults and g["request"] != text_at(r["session"], r["request"])[:200]:
            faults.append(f"line {r['line']}: the reason given is not the request on line {r['request']}")
    return faults


def changed_by_shell(flex, c):
    given = {(r["session_id"], r["line"]) for r in flex.preset("observed-file", path=c["path"]) if r["evidence_basis"] == "soft_op"}
    return [] if given == {tuple(x) for x in c["expect"]["guessed"]} else [f"given {sorted(given)}"]


def agents(flex, c):
    right = c["expect"]["agents"]
    given = flex.sql(flex.page("Which agents were started?", 0, session_id=c["session"]))
    faults = rows([(a["line"], a["agent"]) for a in right], [(r["line"], r["child"]) for r in given])
    for a, r in zip(right, given):
        if not a["started"] and not any("error" in k or "fail" in k or "started" in k for k in r):
            faults.append(f"line {a['line']} never started, and nothing says so")
        if "answered" in a:
            last = flex.sql(flex.page("Which agents were started?", 1, agent_session_id=a["agent"]))
            faults += [f"{a['agent']}: {x}" for x in rows([a["answered"]["line"]], [x["line"] for x in last])]
    tree = sorted(r["session_id"] for r in flex.preset("delegation-tree", session=c["session"]))
    return faults + [f"tree: {x}" for x in rows(sorted(a["agent"] for a in right if a["agent"]), tree)]


def repeats(flex, c):
    shown = {r["line"]: r["branch_id"] for r in
             flex.sql(f"SELECT DISTINCT line, branch_id FROM transcript WHERE session_id = '{c['session']}'")}
    faults = []
    for again, first in c["expect"]["pairs"]:
        if again in shown:
            faults.append(f"line {again}, a repeat, is shown")
        result = "tool_result" in session_file(c["session"]).read_text(encoding="utf-8").splitlines()[first - 1]
        if shown.get(first) != 0 and not result:  # results are not lines of transcript
            faults.append(f"line {first} is " + ("marked as replaced" if first in shown else "gone"))
    return faults + [f"line {n} was taken back and reads as standing" for n in c["expect"].get("replaced", []) if shown.get(n) == 0]


QUESTIONS = {"asked": asked, "around": around, "which": which, "said": said, "call": call, "failed": failed,
             "changed": changed, "changed-by-shell": changed_by_shell, "agents": agents, "repeats": repeats}

MEANING = ("SELECT t.session_id, t.line FROM vec_ops('similar:%s pool:10'%s) v JOIN transcript t ON t.id = v.id "
           "ORDER BY v.score DESC")
SCOPE = ", 'SELECT id FROM transcript WHERE content_type = ''text'''"
AMBER = "The shade of the lamp has the colour amber, made by mixing two others"
AMBER_AT = ("22222222-1111-4111-8111-111111111111", 14)


def lacking(flex):
    return flex.sql("SELECT count(*) AS n FROM _raw_chunks WHERE embedding IS NULL")[0]["n"]


def meaning(flex, state):
    """A search by meaning, with a scope and without, in the state the computer is said to be in."""
    out = []
    missing = lacking(flex)
    for name, scope in (("in a scope", SCOPE), ("over everything", "")):
        try:
            given, note, error = flex.sql(MEANING % (AMBER, scope)), flex.notes, ""
        except Refused as e:
            given, note, error = [], "", str(e)
        faults = []
        if state == "qdrant-stopped":
            if not error:
                faults.append("it answered: is Qdrant stopped, and does vec:search in _meta not say sqlite-vec?")
            elif "qdrant" not in error.lower():
                faults.append("it failed without saying why: " + error[:120])
        elif error:
            faults.append(error[:200])
        else:
            if AMBER_AT not in [(r["session_id"], r["line"]) for r in given]:
                faults.append("the settled message is not among the first ten")
            if missing and "vector" not in note:
                faults.append(f"{missing} rows have no vector, and nothing says so")
        out.append((f"meaning, {name}", faults))
    words = flex.sql("SELECT t.line FROM keyword('\"red and yellow\"') k JOIN transcript t ON t.id = k.id "
                     f"WHERE t.session_id = '{AMBER_AT[0]}' ORDER BY t.line")
    return out + [("words, at the same time", rows([6, 14], [r["line"] for r in words]))]


def through_the_door(flex, url):
    """The tool an agent calls: a large result comes whole, or is refused with its size. Never a part of it."""
    head = {"Content-Type": "application/json", "Accept": "application/json, text/event-stream"}
    key = Path(os.environ.get("FLEX_HOME") or Path.home() / ".flex") / "tool-key"
    if key.is_file():
        head["Authorization"] = "Bearer " + key.read_text(encoding="ascii").strip()

    def post(body, session=None):
        ask = urllib.request.Request(url, json.dumps(body).encode(), {**head, **({"mcp-session-id": session} if session else {})})
        with urllib.request.urlopen(ask, timeout=120) as r:
            text = r.read().decode()
            data = [x[5:] for x in text.splitlines() if x.startswith("data:")] or [text]
            return r.headers.get("mcp-session-id"), json.loads(data[-1]) if data[-1].strip() else None

    session, _ = post({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {
        "protocolVersion": "2025-03-26", "capabilities": {}, "clientInfo": {"name": "right-answers", "version": "1"}}})
    post({"jsonrpc": "2.0", "method": "notifications/initialized"}, session)
    name = post({"jsonrpc": "2.0", "id": 2, "method": "tools/list"}, session)[1]["result"]["tools"][0]["name"]
    sql = "SELECT persistedOutput FROM tool_uses WHERE id = '55555555-1111-4111-8111-111111111111_14'"
    said = post({"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {
        "name": name, "arguments": {"database": "claude_code", "query": sql}}}, session)[1]["result"]["content"][0]["text"]
    right = (HERE / "projects/-home-ada-lamp/55555555-1111-4111-8111-111111111111/tool-results/big1.txt").read_text(encoding="utf-8")
    if "result too large" in said and re.search(r'"result_bytes": \d+', said) and right[:200] not in said:
        return [("a large result, through the tool: refused, with its size", [])]
    whole = json.dumps(right)[1:-1] in said or json.dumps(right, ensure_ascii=False)[1:-1] in said
    return [("a large result, through the tool: whole", [] if whole else ["neither whole nor refused with its size"])]


# --- putting sessions in place --------------------------------------------------

def ours_only():
    there = {p.name for p in (CLAUDE / "projects").glob("*")} if (CLAUDE / "projects").is_dir() else set()
    if there - FOLDERS:
        raise SystemExit(f"{CLAUDE / 'projects'} holds other sessions, so nothing is written there")


def until(flex, sql, n):
    """Wait until flex counts n."""
    began = time.time()
    while time.time() - began < WAIT:
        try:
            if flex.sql(sql)[0]["n"] >= n:
                return round(time.time() - began, 1)
        except (Refused, IndexError):
            pass
        time.sleep(1)
    raise SystemExit(f"after {WAIT} seconds flex does not hold what was written")


def load(flex):
    ours_only()
    shutil.copytree(HERE / "projects", CLAUDE / "projects", dirs_exist_ok=True)
    files = len(list((HERE / "projects").glob("**/*.jsonl")))
    print(f"loaded after {until(flex, 'SELECT count(*) AS n FROM sessions', files)} s")


def write_session(folder, turns, start, step):
    session, parent, out = str(uuid.UUID(int=random.getrandbits(128))), None, []
    for i, text in enumerate(turns):
        me = str(uuid.UUID(int=random.getrandbits(128)))
        o = {"parentUuid": parent, "isSidechain": False, "uuid": me, "userType": "external", "entrypoint": "cli",
             "timestamp": (start + timedelta(seconds=step * i)).strftime("%Y-%m-%dT%H:%M:%S.000Z"),
             "cwd": "/home/ada/house", "sessionId": session, "version": "2.1.358", "gitBranch": "main"}
        if i % 2 == 0:
            o.update(type="user", origin={"kind": "human"}, promptSource="typed", message={"role": "user", "content": text})
        else:
            o.update(type="assistant", message={"model": "claude-opus-5-6", "id": f"msg_{me[:8]}", "type": "message",
                     "role": "assistant", "content": [{"type": "text", "text": text}], "stop_reason": "end_turn",
                     "usage": {"input_tokens": 1, "output_tokens": 1}})
        out.append(json.dumps(o))
        parent = me
    to = CLAUDE / "projects" / folder
    to.mkdir(parents=True, exist_ok=True)
    (to / f"{session}.jsonl").write_text("\n".join(out) + "\n", encoding="utf-8")
    return session


def new_message(flex):
    ours_only()
    word = "zanzibar" + "".join(random.choice("abcdefghij") for _ in range(8))
    session = write_session("-home-ada-house", [f"The cellar door jams in wet weather, {word}.", "Noted."],
                            datetime.now(timezone.utc), 1)
    waited = until(flex, f"SELECT count(*) AS n FROM keyword('{word}')", 1)
    out = [(f"a new message, by words, after {waited} s", [])]
    own = f", 'SELECT id FROM transcript WHERE session_id = ''{session}'''"
    given = flex.sql(MEANING % ("The door of the cellar sticks when it rains", own))
    said_so = "vector" in flex.notes
    return out + [("a new message, by meaning", [] if given or said_so else ["not found, and nothing says why"])]


def long_history(n):
    ours_only()
    random.seed(7)
    kinds = [x.split() for x in ("mend paint carry weigh polish measure hang lower sand wrap",
                                 "brass copper glass paper wool oak marble tin cedar linen",
                                 "lantern kettle ladder shelf window curtain hinge clock bowl bench",
                                 "north south attic cellar porch garden kitchen hall study stair")]
    for s in range(0, n, 2000):
        turns = ["{} the {} {} in the {}, item {}.".format(*[random.choice(k) for k in kinds], s + i) for i in range(min(2000, n - s))]
        write_session("-home-ada-house", turns, datetime(2026, 11, 1, tzinfo=timezone.utc) + timedelta(days=s // 2000), 20)
    print(f"{n} messages written")


def listing(folder):
    root = Path(folder)
    return {str(p.relative_to(root)): hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted(root.rglob("*")) if p.is_file()}


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--flexsql", help="the command that asks flex in SQL")
    ap.add_argument("--load", action="store_true")
    ap.add_argument("--state", choices=["ready", "qdrant-stopped", "backlog"])
    ap.add_argument("--new-message", action="store_true")
    ap.add_argument("--door", metavar="URL", help="ask through the tool at this address, such as http://127.0.0.1:7134/mcp/")
    ap.add_argument("--long-history", type=int, metavar="N")
    ap.add_argument("--remember", metavar="DIR")
    ap.add_argument("--unchanged", metavar="DIR")
    ap.add_argument("--in", dest="note", metavar="FILE")
    ap.add_argument("--save", metavar="FILE")
    a = ap.parse_args()
    if a.remember or a.unchanged:
        if not a.note:
            ap.error("--in FILE says where the listing is")
        if a.remember:
            Path(a.note).write_text(json.dumps(listing(a.remember)), encoding="utf-8")
            return 0
        before, now = json.loads(Path(a.note).read_text(encoding="utf-8")), listing(a.unchanged)
        differ = sorted(k for k in before.keys() | now.keys() if before.get(k) != now.get(k))
        print("unchanged" if not differ else f"{len(differ)} files differ: {differ[:8]}")
        return 1 if differ else 0
    if a.long_history:
        long_history(a.long_history)
        return 0
    command = shlex.split(a.flexsql, posix=os.name != "nt") if a.flexsql else \
        [shutil.which("flexsql")] if shutil.which("flexsql") else [shutil.which("flex") or "flex", "sql"]
    flex = Flex(command)
    if a.load:
        load(flex)
    results = []

    def note(name, faults, seconds, known=None):
        results.append({"case": name, "right": not faults or bool(known), "faults": faults, "known": known if faults else None, "seconds": seconds})
        print(f"{'right' if not faults else 'known' if known else 'WRONG':6} {name:58} {seconds:5} s  {'; '.join(faults)}", flush=True)

    if a.door:
        for name, faults in through_the_door(flex, a.door):
            note(name, faults, 0)
    elif a.new_message:
        for name, faults in new_message(flex):
            note(name, faults, 0)
    elif a.state:
        for name, faults in meaning(flex, a.state):
            note(name, faults, 0)
    else:
        for c in json.loads((HERE / "answers.json").read_text(encoding="utf-8"))["answers"]:
            began = time.time()
            try:
                faults = QUESTIONS[c["question"]](flex, c)
            except (Refused, subprocess.TimeoutExpired) as e:
                faults = [f"refused: {e}"]
            about = c.get("session", c.get("path", ""))
            about = about if about.startswith(("agent", "/")) else about[:1]
            note(" ".join(str(x) for x in (c["question"], about, c.get("detail", ""))).strip(), faults, round(time.time() - began, 1), c.get("known"))
    wrong = sum(not r["right"] for r in results)
    known = sum(bool(r["known"]) for r in results)
    print(f"\n{len(results) - wrong - known} right, {wrong} wrong" + (f", {known} known" if known else ""))
    if a.save:
        Path(a.save).write_text(json.dumps(results, indent=1), encoding="utf-8")
    return 1 if wrong else 0


if __name__ == "__main__":
    sys.exit(main())
