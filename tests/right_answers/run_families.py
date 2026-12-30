#!/usr/bin/env python3
"""Ask flex-code and flex-wiki, on an installed flex, the questions of tests/known_answers.md, over two public repositories.

    run_families.py --load FOLDER    clone the two into FOLDER, add them to flex, and ask
    run_families.py FOLDER           ask again, as after a restart
    run_families.py --live FOLDER    edit a page and a code file, and wait until flex has both; then search by meaning

Python's own library and git. Ends with 0 when every answer is right."""
import argparse
import json
import shutil
import subprocess
import sys
import time
from pathlib import Path

CODE = ("https://github.com/cocoindex-io/cocoindex-code", "v0.2.42")
WIKI = ("https://github.com/osquery/osquery", "6150810ab6de3930855c9ef96c76ac4f676b1a94")
AUDIT = "wiki/deployment/process-auditing.md"


def run(*line, **more):
    done = subprocess.run([shutil.which(line[0]) or line[0], *map(str, line[1:])], capture_output=True, text=True, encoding="utf-8",
                          errors="replace", timeout=900, **more)
    if done.returncode:
        raise SystemExit(f"{' '.join(map(str, line[:4]))}: {(done.stderr or done.stdout).strip()[-600:]}")
    return done.stdout


def ask(database, sql, *more):
    out = run("flexsql", "-json", database, sql, *more)
    return json.loads(out, strict=False) if out.strip() else []


def end(path, tail):
    return str(path).replace("\\", "/").endswith(tail)


def questions():
    found = ask("flex-code", "SELECT source_path, start_line FROM code_objects WHERE name = 'PacedLiteLLMEmbedder' AND kind = 'class'")
    yield "code: where a class is defined", len(found) == 1 and end(found[0]["source_path"], "src/cocoindex_code/litellm_embedder.py") and found[0]["start_line"] == 38, found
    out = run("flexsql", "flex-code", "@callers", "symbol=IndexingProgress", "repo=cocoindex-code")
    names = sorted(line.split("|")[0] for line in out.splitlines() if "|" in line)
    yield "code: what calls it", names == sorted(["run_index", "_run_index_inner", "test_encode_decode_index_progress_update",
                                                 "test_encode_decode_project_status_with_progress", "test_all_response_types_round_trip"]), names
    hit = ask("flex-code", "@impact", "symbol=create_embedder", "repo=cocoindex-code")
    names = {r["affected"] for r in hit}
    yield "code: what could break", {"run_daemon", "run_daemon_cmd", "_start_daemon_thread"} <= names and len([n for n in names if n.startswith("test_")]) == 9 and len(names) == 12, sorted(names)
    pages = sorted({r["from_path"] for r in ask("osquery-docs", f"SELECT from_path FROM links WHERE to_path = '{AUDIT}' AND from_path <> to_path")})
    yield "wiki: what links to a page", pages == ["wiki/deployment/debugging.md", "wiki/deployment/file-integrity-monitoring.md", "wiki/installation/cli-flags.md"], pages
    pages = sorted({r["path"] for r in ask("osquery-docs", "SELECT path FROM sections WHERE lower(heading) LIKE '%virtual table denylist%'")})
    yield "wiki: where it is written", pages == ["wiki/deployment/performance-safety.md"], pages
    n = ask("osquery-docs", "SELECT count(*) AS n FROM pages WHERE folder = 'wiki/deployment'")[0]["n"]
    yield "wiki: what a folder holds", n == 15, n


def until(what, seconds, test):
    began = time.monotonic()
    while time.monotonic() - began < seconds:
        if test():
            return f"{what}, after {time.monotonic() - began:.0f} s", True, ""
        time.sleep(2)
    return what, False, f"not after {seconds} seconds"


def live(folder):
    word = "zanzibar" + str(int(time.time()))
    page, module = folder / "osquery" / "docs" / "wiki" / f"{word}.md", folder / "cocoindex-code" / "src" / "cocoindex_code" / f"{word}.py"
    page.write_text(f"# The {word} page\n\nSee [auditing](deployment/process-auditing.md).\n", encoding="utf-8")
    module.write_text(f"def {word}():\n    return 1\n", encoding="utf-8")
    yield until("wiki: a new page is found by its words", 180, lambda: ask("osquery-docs", f"SELECT id FROM keyword('{word}')"))
    yield until("wiki: its link is known", 180, lambda: ask("osquery-docs", f"SELECT 1 AS x FROM links WHERE from_path = 'wiki/{word}.md' AND to_path = '{AUDIT}'"))
    yield until("code: a new function is found", 300, lambda: ask("flex-code", f"SELECT 1 AS x FROM code_objects WHERE name = '{word}'"))
    yield until("wiki: every section has its vector", 900, lambda: ask("osquery-docs", "SELECT count(*) AS n FROM _raw_chunks WHERE embedding IS NULL")[0]["n"] == 0)
    time.sleep(10)
    pages = [r["path"] for r in ask("osquery-docs", "SELECT s.path FROM vec_ops('similar:stop a query that uses too much memory or CPU pool:10') v "
                                                    "JOIN sections s ON s.id = v.id ORDER BY v.score DESC")]
    yield "wiki: by its meaning", "wiki/deployment/performance-safety.md" in pages, pages
    page.unlink()
    module.unlink()
    yield until("wiki: a deleted page is gone", 300, lambda: not ask("osquery-docs", f"SELECT id FROM keyword('{word}')"))
    yield until("code: a deleted function is gone", 300, lambda: not ask("flex-code", f"SELECT 1 AS x FROM code_objects WHERE name = '{word}'"))


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("folder", type=Path)
    ap.add_argument("--load", action="store_true")
    ap.add_argument("--live", action="store_true")
    a = ap.parse_args()
    if a.load:
        a.folder.mkdir(parents=True, exist_ok=True)
        for url, mark in (CODE, WIKI):
            place = a.folder / url.rsplit("/", 1)[1]
            if not place.exists():
                run("git", "clone", "-q", url, place)
                run("git", "-C", place, "checkout", "-q", mark)
        code = run("flex", "init", "--module", "flex-code", "--path", a.folder / "cocoindex-code")
        wiki = run("flex", "init", "--module", "flex-wiki", "--path", a.folder / "osquery" / "docs", "--name", "osquery-docs")
        print("code says what it left:", "11 Markdown files" in code, "| wiki says what it read:", "36 pages" in wiki)
    wrong = asked = 0
    for name, right, given in (live(a.folder) if a.live else questions()):
        asked, wrong = asked + 1, wrong + (not right)
        print(f"{'right' if right else 'WRONG':6} {name}{'' if right else '  given: ' + str(given)[:400]}", flush=True)
    print(f"\n{asked - wrong} right, {wrong} wrong")
    return 1 if wrong else 0


if __name__ == "__main__":
    sys.exit(main())
