"""Codex Responses ``exec`` wrapper recovery and historical repair."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest

from flex.modules.claude_code import ENRICHMENT_STUBS
from flex.modules.claude_code.compile.worker import (
    _ensure_content_tables,
    _ensure_core_tables,
)
from flex.modules.codex.compile import worker as codex_worker
from flex.modules.soma.compile import ensure_tables as ensure_soma_tables
from flex.retrieve.presets import PresetLoader, install_presets
from flex.views import install_views, regenerate_views

from tests.through_flexsql import run_preset


pytestmark = [pytest.mark.unit, pytest.mark.sync]

_ROOT = Path(__file__).resolve().parents[1]
_WIRE_FIXTURE = Path(__file__).parent / "fixtures" / "codex" / "exec-wrapper.jsonl"
_SESSION_ID = "66666666-6666-6666-6666-666666666666"
_EXEC_CHUNK_ID = f"{_SESSION_ID}_3"


def _cell(path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    _ensure_core_tables(conn)
    _ensure_content_tables(conn)
    for ddl in ENRICHMENT_STUBS:
        conn.execute(ddl)
    codex_worker.ensure_codex_tables(conn)
    ensure_soma_tables(conn)
    return conn


def _install_recovery_surface(conn: sqlite3.Connection) -> None:
    install_views(conn, _ROOT / "flex" / "modules" / "claude_code" / "stock" / "views")
    install_presets(conn, _ROOT / "flex" / "modules" / "claude_code" / "stock" / "presets")


def _write_exec_rollout(tmp_path: Path, inputs: list[str]) -> Path:
    session_id = "77777777-7777-7777-7777-777777777777"
    entries = [
        {
            "type": "session_meta",
            "timestamp": "2026-07-23T14:38:07Z",
            "payload": {"id": session_id, "cwd": "/wrong"},
        }
    ]
    for number, source in enumerate(inputs, 1):
        entries.append(
            {
                "type": "response_item",
                "timestamp": f"2026-07-23T14:38:{number:02d}Z",
                "payload": {
                    "type": "custom_tool_call",
                    "status": "completed",
                    "call_id": f"call-{number}",
                    "name": "exec",
                    "input": source,
                },
            }
        )
    rollout = tmp_path / "rollout-exec-cases.jsonl"
    rollout.write_text(
        "\n".join(json.dumps(entry) for entry in entries) + "\n",
        encoding="utf-8",
    )
    return rollout


def test_actual_exec_wire_fixture_is_observable_through_recovery_presets(tmp_path: Path):
    conn = _cell(tmp_path / "codex-wire.db")

    inserted = codex_worker._sync_session_jsonl(_WIRE_FIXTURE, conn, thread_meta={})

    assert inserted == 2
    tool = conn.execute(
        "SELECT tool_name,target_file FROM _edges_tool_ops WHERE chunk_id=?",
        (_EXEC_CHUNK_ID,),
    ).fetchone()
    assert dict(tool) == {"tool_name": "exec", "target_file": None}
    assert conn.execute(
        """
        SELECT count(*) FROM _raw_content rc
        JOIN _edges_raw_content erc ON erc.content_hash=rc.hash
        WHERE erc.chunk_id=? AND rc.tool_name='exec'
        """,
        (_EXEC_CHUNK_ID,),
    ).fetchone()[0] >= 1
    soft = conn.execute(
        "SELECT file_path,inferred_op FROM _edges_soft_ops WHERE chunk_id=?",
        (_EXEC_CHUNK_ID,),
    ).fetchone()
    assert dict(soft) == {"file_path": "/repo/docs/guide.md", "inferred_op": "read"}
    observation = conn.execute(
        "SELECT normalized_path,operation_type FROM _enrich_observations WHERE chunk_id=?",
        (_EXEC_CHUNK_ID,),
    ).fetchone()
    assert dict(observation) == {
        "normalized_path": "/repo/docs/guide.md",
        "operation_type": "observation",
    }

    _install_recovery_surface(conn)
    observed = run_preset(conn, "observed-file", {"path": "guide.md"})
    assert [row["id"] for row in observed] == [_EXEC_CHUNK_ID]
    assert observed[0]["tool_name"] == "exec"
    assert observed[0]["normalized_path"] == "/repo/docs/guide.md"

    history = run_preset(conn, "file-history", {"path": "guide.md"})
    blocks = {row["query"]: row["results"] for row in history}
    assert blocks["summary"][0]["observations"] == 1
    assert blocks["summary"][0]["stdout_observations"] == 1
    assert [row["id"] for row in blocks["timeline"]] == [_EXEC_CHUNK_ID]

    regenerate_views(conn)
    acp = conn.execute(
        "SELECT tool_name,event_type,fidelity_status,inferred "
        "FROM acp_events WHERE chunk_id=?",
        (_EXEC_CHUNK_ID,),
    ).fetchone()
    assert dict(acp) == {
        "tool_name": "exec",
        "event_type": "tool_call",
        "fidelity_status": "direct",
        "inferred": 0,
    }


def test_exec_wrapper_abstains_for_non_shell_and_dynamic_but_recovers_multiple_literals(
    tmp_path: Path,
):
    rollout = _write_exec_rollout(
        tmp_path,
        [
            'const r = await tools.view_image({path: "/repo/image.png"}); image(r);',
            (
                'const fake = \'tools.exec_command({cmd: "cat /repo/fake.md"})\'; '
                'const cmd = "cat /repo/dynamic.md"; '
                'const r = await tools.exec_command({cmd}); text(r.output);'
            ),
            (
                'const a = await tools.exec_command({'
                'cmd: "sed -n \'1p\' docs/one.md", workdir: "/actual/repo"}); '
                "const b = await tools.exec_command({cmd: 'tail -20 /repo/two.md'}); "
                'text(a.output); text(b.output);'
            ),
        ],
    )
    conn = _cell(tmp_path / "codex-cases.db")

    assert codex_worker._sync_session_jsonl(rollout, conn, thread_meta={}) == 3
    tools = conn.execute(
        "SELECT chunk_id,tool_name FROM _edges_tool_ops ORDER BY chunk_id"
    ).fetchall()
    assert [(row["chunk_id"].rsplit("_", 1)[-1], row["tool_name"]) for row in tools] == [
        ("2", "exec"),
        ("3", "exec"),
        ("4", "exec"),
    ]
    soft = conn.execute(
        "SELECT file_path,inferred_op FROM _edges_soft_ops ORDER BY id"
    ).fetchall()
    assert [(row["file_path"], row["inferred_op"]) for row in soft] == [
        ("/actual/repo/docs/one.md", "read"),
        ("/repo/two.md", "read"),
    ]
    raw_names = conn.execute(
        "SELECT DISTINCT tool_name FROM _raw_content ORDER BY tool_name"
    ).fetchall()
    assert [row[0] for row in raw_names] == ["exec"]


@pytest.mark.parametrize(
    ("source", "expected"),
    [
        (
            'tools.exec_command({cmd: `sed -n "1p" docs/a.md`, workdir: "/repo"})',
            [('sed -n "1p" docs/a.md', "/repo")],
        ),
        (
            'tools.exec_command({cmd: "cat /static"}); '
            'tools.exec_command({cmd: dynamic}); '
            'tools.exec_command({cmd: `cat ${dynamic}`});',
            [("cat /static", None)],
        ),
        (
            'const quoted = \'tools.exec_command({cmd:"rm /quoted"})\'; '
            '// tools.exec_command({cmd:"rm /comment"})\n'
            r'const pattern = /tools.exec_command\(\{cmd:"rm \/regex"\}\)/;',
            [],
        ),
        ('tools.exec_command({cmd: "cat /broken"', []),
        ('tools["exec_command"]({cmd: "cat /computed"})', []),
        ('tools.exec_command({cmd: "cat /spread", ...options})', []),
        ('tools.exec_command({cmd: "cat /first", cmd: "cat /second"})', []),
        ('tools.exec_command({cmd: "cat /x", workdir: dynamic})', []),
        # These calls are syntactically recoverable, but execution is not
        # provable. They therefore remain soft evidence and must never rewrite
        # the provider-direct outer `exec` event to Bash.
        ('if (false) tools.exec_command({cmd: "cat /dead"})', [("cat /dead", None)]),
        ('function never() { tools.exec_command({cmd: "cat /uncalled"}) }', [("cat /uncalled", None)]),
        ('const tools = fake; tools.exec_command({cmd: "cat /shadowed"})', [("cat /shadowed", None)]),
    ],
)
def test_static_exec_extractor_abstains_when_call_identity_is_ambiguous(
    source: str, expected: list[tuple[str, str | None]],
):
    assert codex_worker._extract_exec_command_literals(source) == expected


def test_watched_backfill_repairs_historical_rows_once(tmp_path: Path, monkeypatch):
    cell_path = tmp_path / "codex-historical.db"
    conn = _cell(cell_path)
    assert codex_worker._sync_session_jsonl(_WIRE_FIXTURE, conn, thread_meta={}) == 2

    # Recreate the pre-repair persisted state while retaining the actual raw
    # custom-tool input that the migration must discover.
    conn.execute(
        "UPDATE _edges_tool_ops SET tool_name='exec' WHERE chunk_id=?",
        (_EXEC_CHUNK_ID,),
    )
    conn.execute(
        "UPDATE _raw_chunks SET content='exec',embedding=X'01' WHERE id=?",
        (_EXEC_CHUNK_ID,),
    )
    conn.execute("DELETE FROM _edges_soft_ops WHERE chunk_id=?", (_EXEC_CHUNK_ID,))
    conn.execute("DELETE FROM _enrich_observations WHERE chunk_id=?", (_EXEC_CHUNK_ID,))
    # Historical rows wrapped the call text as {"_raw": ...}; the loader now
    # stores the text exactly as the source wrote it, so recreate the old shape.
    conn.execute(
        "UPDATE _raw_content SET content=json_object('_raw', content) "
        "WHERE tool_name='exec' AND hash IN (SELECT content_hash FROM "
        "_edges_raw_content WHERE ordinal=0)"
    )
    conn.execute(
        "DELETE FROM _meta WHERE key=?", (codex_worker._EXEC_WRAPPER_BACKFILL_KEY,)
    )
    conn.commit()
    conn.close()

    status_updates: list[tuple] = []
    monkeypatch.setattr(
        "flex.registry.list_cells",
        lambda: [
            {
                "name": "codex-test",
                "path": str(cell_path),
                "cell_type": "codex",
                "lifecycle": "watch",
                "active": 1,
            }
        ],
    )
    monkeypatch.setattr(
        "flex.registry.update_refresh_status",
        lambda *args: status_updates.append(args),
    )
    monkeypatch.setattr("flex.modules.codex.sources.resolve_sources", lambda _conn: [])
    monkeypatch.setattr("flex.watch.fair_batch", lambda *_args, **_kwargs: [])
    monkeypatch.setattr(codex_worker, "_batch_embed_chunks", lambda *_args, **_kwargs: 0)
    monkeypatch.setenv("FLEX_CODEX_EXEC_REPAIR_PER_TICK", "1")

    first = codex_worker.scan_codex_cells()
    conn = sqlite3.connect(cell_path)
    assert conn.execute(
        "SELECT value FROM _meta WHERE key=?", (codex_worker._EXEC_WRAPPER_BACKFILL_KEY,)
    ).fetchone() == (codex_worker._EXEC_WRAPPER_BACKFILL_VERSION,)
    assert conn.execute(
        "SELECT value FROM _meta WHERE key=?",
        (codex_worker._EXEC_WRAPPER_BACKFILL_CURSOR_KEY,),
    ).fetchone() is None
    conn.close()

    second = codex_worker.scan_codex_cells()
    third = codex_worker.scan_codex_cells()

    assert first["repaired"] == 1
    assert second["repaired"] == 0
    assert third["repaired"] == 0
    assert status_updates == [("codex-test", "ok")]
    conn = sqlite3.connect(cell_path)
    assert conn.execute(
        "SELECT tool_name FROM _edges_tool_ops WHERE chunk_id=?", (_EXEC_CHUNK_ID,)
    ).fetchone()[0] == "exec"
    assert conn.execute(
        "SELECT content FROM _raw_chunks WHERE id=?", (_EXEC_CHUNK_ID,)
    ).fetchone()[0] == "exec"
    assert conn.execute(
        "SELECT embedding FROM _raw_chunks WHERE id=?", (_EXEC_CHUNK_ID,)
    ).fetchone()[0] == b"\x01"
    assert conn.execute(
        "SELECT count(*) FROM _edges_soft_ops WHERE chunk_id=?", (_EXEC_CHUNK_ID,)
    ).fetchone()[0] == 1
    assert conn.execute(
        "SELECT normalized_path FROM _enrich_observations WHERE chunk_id=?",
        (_EXEC_CHUNK_ID,),
    ).fetchone()[0] == "/repo/docs/guide.md"
    assert conn.execute(
        "SELECT value FROM _meta WHERE key=?", (codex_worker._EXEC_WRAPPER_BACKFILL_KEY,)
    ).fetchone()[0] == codex_worker._EXEC_WRAPPER_BACKFILL_VERSION
    assert conn.execute(
        "SELECT count(*) FROM _raw_content WHERE tool_name='exec'"
    ).fetchone()[0] >= 1
    conn.close()


def test_backfill_does_not_receipt_when_static_parser_is_unavailable(
    tmp_path: Path, monkeypatch,
):
    conn = _cell(tmp_path / "codex-no-parser.db")
    monkeypatch.setattr(codex_worker, "_codex_js_parser", lambda: None)

    assert codex_worker.backfill_exec_command_wrappers(conn) == 0
    assert conn.execute(
        "SELECT value FROM _meta WHERE key=?", (codex_worker._EXEC_WRAPPER_BACKFILL_KEY,)
    ).fetchone() is None
