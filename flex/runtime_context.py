"""Who is asking: the session a request names, as environment variables."""

from __future__ import annotations

from typing import Any, Mapping


def environment_from_request_metadata(
    metadata: Mapping[str, Any] | None,
) -> dict[str, str]:
    """Translate provider-native MCP request identity into runtime bindings.

    The MCP transport metadata is caller-scoped, so it can safely cross the
    long-running HTTP server boundary without consulting process-global state.
    Unknown metadata is ignored rather than guessed.
    """
    if not metadata:
        return {}

    codex = metadata.get("x-codex-turn-metadata")
    if isinstance(codex, Mapping):
        session_id = codex.get("session_id") or codex.get("thread_id")
        if session_id:
            return {"CODEX_THREAD_ID": str(session_id)}
    claude = metadata.get("x-claude-session-metadata")
    if isinstance(claude, Mapping):
        session_id = claude.get("session_id")
        if session_id:
            return {"CLAUDE_SESSION_ID": str(session_id)}
    claude_session_id = metadata.get("x-claude-session-id")
    if claude_session_id:
        return {"CLAUDE_SESSION_ID": str(claude_session_id)}

    runtime = metadata.get("x-flex-runtime-metadata")
    if isinstance(runtime, Mapping):
        session_id = runtime.get("session_id")
        provider = runtime.get("provider")
        if session_id and provider:
            return {
                "FLEX_RUNTIME_SESSION_ID": str(session_id),
                "FLEX_RUNTIME_PROVIDER": str(provider),
            }
    return {}
