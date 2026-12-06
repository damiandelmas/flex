"""
Flex MCP server entrypoint — transport + lifecycle orchestration.

Composes the query interface (mcp_server.py) with transport (stdio/HTTP)
and optional background lifecycle (daemon drain).

The query interface lives in mcp_server.py — pure read-only SQL execution.
This file handles everything around it: startup, warmup, transports.

Usage:
    python -m flex.serve                          # stdio (Claude Code)
    python -m flex.serve --http --port 7134       # streamable HTTP
    python -m flex.serve --no-embed               # skip VectorCache warmup
    python -m flex.serve --cell claude_code       # specific cells only
"""

import asyncio
import base64
import json
import os
import signal
import sys
import threading
from functools import partial


def _start_daemon_thread(target, *args, name: str):
    """Run process-local background work without delaying process exit.

    ``asyncio.to_thread`` uses non-daemon executor threads. A long vector-cache
    warmup can therefore keep Python alive after Uvicorn has shut down, until
    systemd kills the otherwise-finished service. Warmup state is expendable
    process-local cache state, so a daemon thread is the correct lifecycle.
    """
    thread = threading.Thread(target=target, args=args, name=name, daemon=True)
    thread.start()
    return thread


def _physical_warm_names(names: list[str]) -> list[str]:
    """Return only physical cells eligible for eager cache warmup.

    Query-local targets resolve their member state lazily from the submitted
    query. They remain authorized and addressable, but are not themselves
    physical cache owners.
    """
    from flex.registry import query_target_opener

    return [name for name in names if query_target_opener(name) is None]


# ============================================================
# Stdio Transport
# ============================================================

async def _run_stdio(active_names: list[str] | None = None, no_embed: bool = False):
    """Run the server over stdio transport."""
    from mcp.server.stdio import stdio_server
    from flex.mcp_server import get_server, warm_cells

    server = get_server()
    async with stdio_server() as (read_stream, write_stream):
        if active_names and not no_embed:
            _start_daemon_thread(warm_cells, active_names, name="flex-vector-warmup")
        await server.run(
            read_stream, write_stream, server.create_initialization_options()
        )


# ============================================================
# HTTP Transport (streamable HTTP for Claude Code, claude.ai, Cursor)
# ============================================================

def run_http_server(port: int = 7134, active_names: list[str] | None = None, no_embed: bool = False):
    from mcp.server.streamable_http_manager import StreamableHTTPSessionManager
    from starlette.applications import Starlette
    from starlette.routing import Route, Mount
    from starlette.requests import Request
    from starlette.responses import JSONResponse
    from starlette.requests import ClientDisconnect
    import anyio
    import uvicorn

    from flex.mcp_server import (
        get_server, discover_cells, get_warmup_state, warm_cells,
        _vec_state, _known_cells, _execute_cell_query, _QUERY_SEMAPHORE,
        _declared_limit, DEFAULT_CELL, _execute_with_notices,
    )

    # Request limits are declared values (defaults in flex/limits.py, stated in
    # docs/engine-contract.md); the environment overrides, 0 means none.
    #   FLEX_MAX_REQUEST_BYTES   largest request body accepted
    #   FLEX_MAX_QUERY_BYTES     largest query text accepted
    #   FLEX_EMBED_MAX_TEXTS     most texts one embedding request may carry
    #   FLEX_EMBED_QUERY_BATCH / FLEX_EMBED_DOC_SLICE   texts per model call
    #   FLEX_EXECUTOR_THREADS    worker threads running queries and encodes
    max_request_bytes = _declared_limit("FLEX_MAX_REQUEST_BYTES", int)
    max_query_bytes = _declared_limit("FLEX_MAX_QUERY_BYTES", int)
    embed_max_texts = _declared_limit("FLEX_EMBED_MAX_TEXTS", int)
    query_batch = _declared_limit("FLEX_EMBED_QUERY_BATCH", int) or 64
    doc_slice = _declared_limit("FLEX_EMBED_DOC_SLICE", int) or 8
    executor_threads = _declared_limit("FLEX_EXECUTOR_THREADS", int)

    server = get_server()

    session_manager = StreamableHTTPSessionManager(
        app=server,
        json_response=True,
        stateless=True,
    )

    async def handle_mcp(scope, receive, send):
        # MCP SDK 1.26.0 raises ExceptionGroup[ClosedResourceError] when the
        # client drops mid-request (tool timeout, /exit, window switch). The
        # inner session TaskGroup crashes and tears down the SSE stream.
        # Swallow these so only the single request dies, not the transport.
        try:
            await session_manager.handle_request(scope, receive, send)
        except* (anyio.ClosedResourceError, ClientDisconnect) as eg:
            print(
                f"[flex-mcp] client gone mid-request "
                f"({len(eg.exceptions)} inner)",
                file=sys.stderr,
            )

    async def health(request: Request) -> JSONResponse:
        from flex.health import refresh_summary, watcher_summary

        all_on_disk = discover_cells()
        # If cells were explicitly selected, only report those
        on_disk = sorted(set(all_on_disk) & _known_cells) if _known_cells != set(all_on_disk) else all_on_disk
        refresh = refresh_summary()
        warmup = get_warmup_state()
        try:
            watcher = watcher_summary()
        except Exception:
            watcher = {"status": "polling", "reason": "watcher summary unavailable"}
        status = "degraded" if (
            refresh.get("status") == "degraded"
            or warmup.get("status") == "error"
            or watcher.get("status") == "degraded"
        ) else "ok"
        try:
            from flex.engine import embedder_state
            model = embedder_state()
        except Exception:
            model = {"resident": [], "last_used": {}}
        return JSONResponse({
            "status": status,
            "cells": sorted(_known_cells),
            "on_disk": on_disk,
            "vec_cached": {k: list(v['caches'].keys()) for k, v in _vec_state.items()},
            "warmup": warmup,
            "refresh": refresh,
            "watcher": watcher,
            "model": model,
        })

    async def local_query(request: Request) -> JSONResponse:
        """Trusted loopback query endpoint used by the local CLI.

        Keep the result as the query kernel's JSON string.  MCP response
        windows are a transport concern and must not make the CLI rerun SQL.
        """
        client = request.client
        if client is not None and client.host not in {
            "127.0.0.1", "::1", "localhost", "testclient",
        }:
            return JSONResponse({"error": "loopback access required"}, status_code=403)

        body = await request.body()
        if max_request_bytes is not None and len(body) > max_request_bytes:
            return JSONResponse({
                "error": "request too large",
                "limit_bytes": max_request_bytes,
                "declared_by": "FLEX_MAX_REQUEST_BYTES",
            }, status_code=413)
        try:
            payload = json.loads(body or b"{}")
        except (json.JSONDecodeError, UnicodeDecodeError):
            return JSONResponse({"error": "invalid JSON"}, status_code=400)
        if not isinstance(payload, dict):
            return JSONResponse({"error": "JSON object required"}, status_code=400)

        cell = payload.get("cell", DEFAULT_CELL)
        query = payload.get("query")
        params = payload.get("params") or None
        runtime_environ = payload.get("runtime_environ") or {}
        allowed_runtime_keys = {
            "CODEX_THREAD_ID", "CLAUDE_SESSION_ID",
            "FLEX_RUNTIME_SESSION_ID", "FLEX_RUNTIME_PROVIDER",
        }
        if not isinstance(cell, str) or not cell or len(cell) > 256:
            return JSONResponse({"error": "invalid cell"}, status_code=400)
        if not isinstance(query, str) or not query:
            return JSONResponse({"error": "invalid query"}, status_code=400)
        if max_query_bytes is not None and len(query.encode("utf-8")) > max_query_bytes:
            return JSONResponse({
                "error": "query too large",
                "limit_bytes": max_query_bytes,
                "declared_by": "FLEX_MAX_QUERY_BYTES",
            }, status_code=400)
        if params is not None and not isinstance(params, dict):
            return JSONResponse({"error": "invalid params"}, status_code=400)
        if not isinstance(runtime_environ, dict) or any(
            key not in allowed_runtime_keys or not isinstance(value, str)
            for key, value in runtime_environ.items()
        ):
            return JSONResponse({"error": "invalid runtime environment"}, status_code=400)

        if _QUERY_SEMAPHORE is not None and _QUERY_SEMAPHORE.locked():
            return JSONResponse(
                {"error": "Flex query concurrency limit reached",
                 "declared_by": "FLEX_QUERY_CONCURRENCY"},
                status_code=429,
            )
        if _QUERY_SEMAPHORE is not None:
            await _QUERY_SEMAPHORE.acquire()
        try:
            loop = asyncio.get_running_loop()
            result, notices = await loop.run_in_executor(
                None,
                partial(_execute_with_notices, cell, query, runtime_environ, params),
            )
        finally:
            if _QUERY_SEMAPHORE is not None:
                _QUERY_SEMAPHORE.release()
        body = {"result": result}
        if notices:
            body["notices"] = notices
        return JSONResponse(body)

    async def embed_limits(request: Request) -> JSONResponse:
        """The embedding owner's declared request limits (null = unlimited)."""
        return JSONResponse({
            "max_texts": embed_max_texts,
            "max_request_bytes": max_request_bytes,
        })

    async def internal_embed(request: Request) -> JSONResponse:
        """Loopback-only owner for query and document ONNX inference."""
        client = request.client
        if client is not None and client.host not in {
            "127.0.0.1", "::1", "localhost", "testclient",
        }:
            return JSONResponse({"error": "loopback access required"}, status_code=403)
        body = await request.body()
        if max_request_bytes is not None and len(body) > max_request_bytes:
            return JSONResponse({
                "error": "request too large",
                "limit_bytes": max_request_bytes,
                "declared_by": "FLEX_MAX_REQUEST_BYTES",
            }, status_code=413)
        try:
            payload = json.loads(body or b"{}")
            model = str(payload["model"])
            mode = str(payload["mode"])
            dim = int(payload["dim"])
            texts = payload["texts"]
            want_windows = bool(payload.get("windows"))
            window_tokens = payload.get("window_tokens")
            if window_tokens is not None:
                from flex.limits import validate_window_tokens
                window_tokens = validate_window_tokens(window_tokens)
        except (KeyError, TypeError, ValueError, json.JSONDecodeError):
            return JSONResponse({"error": "invalid embedding request"}, status_code=400)
        if (
            mode not in {"query", "document"}
            or dim not in {64, 128, 256, 512, 768}
            or not isinstance(texts, list)
            or not texts
            or any(not isinstance(text, str) for text in texts)
        ):
            return JSONResponse({"error": "invalid embedding request"}, status_code=400)
        if embed_max_texts is not None and len(texts) > embed_max_texts:
            return JSONResponse({
                "error": "too many texts in one embedding request",
                "limit_texts": embed_max_texts,
                "declared_by": "FLEX_EMBED_MAX_TEXTS",
            }, status_code=400)

        def _encode():
            import numpy as np
            from flex.engine import _query_embedder_for

            query_fn, document_fn = _query_embedder_for(model, dim)
            # The window is the cell's declaration, carried by the request.
            window_kw = {"window_tokens": window_tokens} if window_tokens else {}
            if mode == "query":
                return query_fn(texts, batch_size=query_batch), None
            # Each slice is its own call, so the inference lock is released
            # between slices and queries are not stuck behind a whole drain.
            # Shortest-first keeps padding tight; rows are restored to request order.
            order = sorted(range(len(texts)), key=lambda i: len(texts[i]))
            parts = []
            window_parts = []
            for start in range(0, len(order), doc_slice):
                batch = [texts[i] for i in order[start:start + doc_slice]]
                if want_windows:
                    pooled, wins = document_fn(
                        batch, batch_size=doc_slice, return_windows=True,
                        **window_kw)
                    parts.append(pooled)
                    window_parts.extend(wins)
                else:
                    parts.append(document_fn(
                        batch, batch_size=doc_slice, **window_kw))
            vectors = np.concatenate(parts)
            result = np.empty_like(vectors)
            result[order] = vectors
            windows = None
            if want_windows:
                windows = [None] * len(texts)
                for position, original in enumerate(order):
                    windows[original] = window_parts[position]
            return result, windows

        try:
            vectors, windows = await asyncio.get_running_loop().run_in_executor(None, _encode)
        except Exception as exc:
            return JSONResponse({"error": str(exc)}, status_code=503)
        vectors = vectors.astype("float32", copy=False)
        response = {
            "dtype": "float32",
            "shape": list(vectors.shape),
            "data": base64.b64encode(vectors.tobytes()).decode("ascii"),
        }
        if windows is not None:
            import numpy as np
            counts = [int(w.shape[0]) for w in windows]
            multi = [w.astype("float32", copy=False) for w in windows if w.shape[0] > 1]
            flat = (np.concatenate(multi) if multi
                    else np.empty((0, vectors.shape[1]), dtype="float32"))
            response["window_counts"] = counts
            response["window_shape"] = list(flat.shape)
            response["window_data"] = base64.b64encode(flat.tobytes()).decode("ascii")
        return JSONResponse(response)

    from contextlib import asynccontextmanager

    @asynccontextmanager
    async def lifespan(app):
        task = None
        model_reaper = None
        warm_thread = None
        if executor_threads:
            from concurrent.futures import ThreadPoolExecutor
            asyncio.get_running_loop().set_default_executor(
                ThreadPoolExecutor(max_workers=executor_threads,
                                   thread_name_prefix="flex-query"))
        if active_names and not no_embed:
            warm_thread = _start_daemon_thread(
                warm_cells, active_names, name="flex-vector-warmup"
            )
        try:
            from flex.ext import start_background
            task = asyncio.create_task(start_background())
        except (ImportError, Exception):
            pass

        async def _reap_idle_models():
            from flex.engine import release_idle_embedders
            while True:
                await asyncio.sleep(30)
                release_idle_embedders()

        model_reaper = asyncio.create_task(_reap_idle_models())
        async with session_manager.run():
            yield
        for t in (task, model_reaper):
            if t:
                t.cancel()

    from starlette.middleware.cors import CORSMiddleware

    app = Starlette(
        debug=False,
        lifespan=lifespan,
        routes=[
            Route("/health", health),
            Route("/query", local_query, methods=["POST"]),
            Route("/internal/embed", internal_embed, methods=["POST"]),
            Route("/internal/embed/limits", embed_limits),
            Mount("/mcp", app=handle_mcp),
        ],
    )
    # Block cross-origin requests (prevents browser-based localhost attacks)
    app.add_middleware(CORSMiddleware, allow_origins=[])

    print(f"[flex-mcp] streamable-http on port {port}", file=sys.stderr)

    # Graceful shutdown: catch SIGTERM and exit 0 instead of letting
    # uvicorn exit 255 when SSE connections don't close cleanly.
    # This prevents systemd from logging "Failed with result 'exit-code'"
    # on every restart and keeps the MCP transport stable.
    def _handle_sigterm(signum, frame):
        print("[flex-mcp] SIGTERM received, shutting down gracefully", file=sys.stderr)
        raise SystemExit(0)

    signal.signal(signal.SIGTERM, _handle_sigterm)

    # Connections in flight before uvicorn refuses more (503): declared,
    # FLEX_HTTP_CONCURRENCY; idle keep-alive FLEX_HTTP_KEEPALIVE_S.
    http_concurrency = _declared_limit("FLEX_HTTP_CONCURRENCY", int) or 0
    uvicorn_kwargs = {
        "host": "127.0.0.1",
        "port": port,
        "timeout_keep_alive": int(_declared_limit("FLEX_HTTP_KEEPALIVE_S", int) or 120),
        "timeout_graceful_shutdown": 1,
    }
    if http_concurrency > 0:
        uvicorn_kwargs["limit_concurrency"] = http_concurrency

    try:
        uvicorn.run(app, **uvicorn_kwargs)
    except SystemExit as e:
        code = e.code if e.code is not None else 0
        print(f"[flex-mcp] exit {code}", file=sys.stderr)
        sys.exit(0 if code == 255 else code)


# ============================================================
# Main
# ============================================================

def main():
    import argparse

    parser = argparse.ArgumentParser(description="Flex MCP server")
    parser.add_argument("--cell", action="append", default=[],
                        help="Cell names to load (repeatable)")
    parser.add_argument("--no-embed", action="store_true",
                        help="Skip loading embeddings/VectorCache")
    parser.add_argument("--prewarm", action="store_true",
                        help="Prewarm all active cell VectorCaches at startup")
    parser.add_argument("--http", action="store_true",
                        help="Run as streamable HTTP server")
    parser.add_argument("--port", type=int, default=7134,
                        help="HTTP port (default: 7134)")
    args = parser.parse_args()

    from flex.mcp_server import init

    # Discover cells: --cell flags override, otherwise scan filesystem
    if args.cell:
        cell_names = args.cell
        active_names = args.cell  # explicit --cell = activate everything requested
        restrict_to_cells = True
    else:
        from flex.mcp_server import discover_cells
        from flex.registry import discover_prewarm_cells
        cell_names = discover_cells()
        active_names = discover_prewarm_cells()
        restrict_to_cells = False
        print(f"[flex-mcp] Discovered {len(cell_names)} cells: {cell_names}", file=sys.stderr)

    # An unrestricted server may expose dozens of cells. Warming every matrix
    # eagerly defeats the LRU budget because allocator/RSS pressure survives
    # individual evictions. Keep broad servers lazy; explicit --cell servers
    # remain warm by default, and --prewarm is the opt-in for bulk warming.
    requested_warm_names = cell_names if args.prewarm else active_names
    warm_names = _physical_warm_names(requested_warm_names)

    init(
        cell_names,
        active_names=warm_names,
        no_embed=args.no_embed,
        warm=False,
        restrict_to_cells=restrict_to_cells,
    )

    print(f"[flex-mcp] Ready", file=sys.stderr)

    if args.http:
        run_http_server(args.port, active_names=warm_names, no_embed=args.no_embed)
    else:
        asyncio.run(_run_stdio(active_names=warm_names, no_embed=args.no_embed))


if __name__ == "__main__":
    main()
