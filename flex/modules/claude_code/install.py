"""claude-code install hook.

Called by the CLI dispatcher when `flex init --module claude-code` runs.
Responsibilities: Claude assets → cell bootstrap → structural backfill →
semantic-debt publication → services → MCP wiring → panel.
"""

import sys
import time
from pathlib import Path


MODULE_SUMMARY = "scan sessions, start worker, register MCP"


def register_args(parser) -> None:
    """claude-code has no module-specific flags."""
    pass


def _run_enrichment_quiet(conn, progress_cb=None) -> tuple[int, list[str]]:
    """Back-compat shim — delegates to the public entry point.

    Kept so existing callers keep working. New callers should import
    `flex.modules.claude_code.run_enrichment` directly.
    """
    from flex.modules.claude_code.enrichment import run_enrichment
    return run_enrichment(conn, cell_type='claude-code', progress_cb=progress_cb)


def run(args, console) -> None:
    """Install claude-code module.

    Assumes the CLI dispatcher already ran preflight, storage creation, and
    model download. This function handles steps 3-7 of init.
    """
    import sqlite3 as _sqlite3
    from rich.panel import Panel
    from rich.text import Text

    from flex import setup_search
    from flex.cli import (
        FLEX_HOME, _ENRICHMENT_STUBS, _find_view_dirs,
        _install_claude_assets, _install_launchd, _install_systemd, _install_windows,
        _patch_claude_json, _runtime_setup_enabled,
        _start_services_direct, _verify_services,
    )

    _warnings: list[str] = []
    _model_ok = getattr(args, '_model_ok', True)

    # 3. Claude assets
    _install_claude_assets(("flex:sessions:claudecode",))
    console.print("  capture             [green]ok[/green]")
    console.print()

    # 4. Sessions
    try:
        from flex.modules.claude_code.compile.worker import (
            CLAUDE_PROJECTS, bootstrap_claude_code_cell, ensure_raw_entries,
            install_native_views,
        )
    except ImportError:
        console.print("[yellow]Claude Code module not available. Skipping session setup.[/yellow]")
        return

    jsonls = list(CLAUDE_PROJECTS.rglob("*.jsonl"))
    cell_path = bootstrap_claude_code_cell()

    # Install enrichment stubs + views on every init (even empty cells)
    _stub_conn = _sqlite3.connect(str(cell_path), timeout=30.0)
    try:
        _stub_conn.execute("PRAGMA journal_mode=WAL")
        _stub_conn.execute("PRAGMA busy_timeout=30000")
        for ddl in _ENRICHMENT_STUBS.get('claude-code', []):
            _stub_conn.execute(ddl)
        ensure_raw_entries(_stub_conn)
        _stub_conn.commit()
        try:
            from flex.views import install_views as _siv, regenerate_views as _srv
            from flex.manage.install_presets import ensure_cell_presets as _validate_presets
            for _svd in _find_view_dirs('claude_code', 'claude-code'):
                _siv(_stub_conn, _svd)
            _srv(_stub_conn)
            _stub_conn.commit()
            _validate_presets(_stub_conn, 'claude-code')
        except Exception:
            pass
        try:
            install_native_views(_stub_conn, force=True)
        except Exception as e:
            print(f"[init] Native views failed: {e}", file=sys.stderr)
            _warnings.append(f"Native views: {e}")
        _semantic_debt = _stub_conn.execute(
            "SELECT COUNT(*) FROM _raw_chunks "
            "WHERE embedding IS NULL AND content IS NOT NULL"
        ).fetchone()[0]
        _stub_conn.execute(
            "INSERT OR REPLACE INTO _meta(key,value) VALUES('semantic_status',?)",
            (
                "ready" if not _semantic_debt
                else "pending" if _model_ok
                else "unavailable",
            ),
        )
        _stub_conn.execute(
            "INSERT OR REPLACE INTO _meta(key,value) VALUES('semantic_pending',?)",
            ('1' if _semantic_debt else '0',),
        )
        _stub_conn.commit()
    finally:
        _stub_conn.close()

    # The worker does the loading, newest first, once it is started below: nothing is read here.
    conn = _sqlite3.connect(str(cell_path), timeout=30.0)
    try:
        conn.execute("PRAGMA busy_timeout=30000")
        try:
            from tzlocal import get_localzone
            _tz = str(get_localzone())
        except Exception:
            import datetime as _dt
            _tz = _dt.datetime.now().astimezone().tzname() or 'UTC'
        conn.execute("INSERT OR REPLACE INTO _meta(key, value) VALUES ('timezone', ?)", [_tz])
        conn.commit()
    finally:
        conn.close()

    if jsonls:
        console.print(f"  [bold]{len(jsonls):,}[/bold] sessions found. They are read in the background, newest first.")
    else:
        console.print("  [dim]No Claude Code sessions found yet.[/dim]")
        console.print("  [dim]Start using Claude Code — sessions index automatically in the background.[/dim]")
        console.print("  [dim]Ask Claude: [bold]\"Use flex: what did we work on today?\"[/bold][/dim]")
    console.print()

    runtime_setup = _runtime_setup_enabled()

    # 5. Services
    if runtime_setup:
        setup_search.install(lambda line: console.print(line, markup=False, highlight=False))
        managed = _install_systemd() or _install_launchd() or _install_windows()
        time.sleep(1)
        worker_ok, mcp_ok = _verify_services()
        used_fallback = False
        if not worker_ok or not mcp_ok:
            _start_services_direct()
            used_fallback = True
            time.sleep(1)
            worker_ok, mcp_ok = _verify_services()
        _status = lambda ok: "[green]running[/green]" if ok else "[red]failed[/red]"
        if used_fallback and not managed and (worker_ok or mcp_ok):
            _warnings.append(
                "Service manager installation failed; using unmanaged processes "
                "that will not survive logout or reboot"
            )
            _status = lambda ok: (
                "[yellow]running (unmanaged)[/yellow]" if ok else "[red]failed[/red]"
            )
        elif not managed:
            _warnings.append("Service manager registration could not be verified")
        console.print(f"  worker             {_status(worker_ok)}")
        console.print(f"  MCP                {_status(mcp_ok)}")
    elif not runtime_setup:
        console.print("  runtime            [dim]externally managed[/dim]")

    # 6. Claude Code wiring
    if runtime_setup:
        _patch_claude_json()
    console.print()

    # 7. Final panel
    panel_content = Text()
    panel_content.append("Flex is ready.\n\n", style="cyan")
    panel_content.append("Claude Code            ")
    if runtime_setup:
        panel_content.append("MCP server installed\n", style="green")
        panel_content.append("restart or open a new session to connect\n\n", style="dim")
        panel_content.append("MCP Server Endpoint    ")
        panel_content.append("http://localhost:7134/mcp\n", style="green")
        panel_content.append("for any agent on this computer", style="dim")
    else:
        panel_content.append("database compiled\n", style="green")
        panel_content.append("runtime and MCP wiring are externally managed", style="dim")
    console.print(Panel(panel_content, padding=(1, 2), highlight=False))
    console.print()
    console.print("  Ask:", highlight=False)
    console.print('    "Use flex: What did we accomplish today?"', highlight=False)
    console.print('    "Use flex: What\'s the lineage of this file?"', highlight=False)
    console.print()
    # Surface warnings back to caller
    if _warnings:
        console.print(f"  [yellow]Completed with {len(_warnings)} warning(s):[/yellow]")
        for w in _warnings:
            console.print(f"    [dim]- {w}[/dim]")
        console.print()
        console.print("  [dim]Run[/dim] [bold]flex sync[/bold] [dim]to repair, or[/dim] [bold]flex init[/bold] [dim]to retry.[/dim]")
        console.print()
        # Hard failures → raise so the dispatcher signals a non-zero exit
        _soft_prefixes = ("Model download:", "Embedding incomplete")
        _hard = [w for w in _warnings if not any(w.startswith(p) for p in _soft_prefixes)]
        if _hard:
            raise RuntimeError(f"init completed with {len(_hard)} hard warning(s)")
