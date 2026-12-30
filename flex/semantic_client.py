"""Loopback client for the single semantic-model owner in flex-mcp."""

from __future__ import annotations

import base64
import json
import os
import socket
import urllib.error
import urllib.request

import numpy as np

from flex import limits


def service_only_enabled() -> bool:
    """Whether this process must use the shared semantic owner."""
    return os.environ.get("FLEX_EMBED_SERVICE_ONLY", "").lower() in {
        "1", "true", "yes",
    }


def _endpoint() -> str:
    return os.environ.get("FLEX_EMBED_ENDPOINT", "http://127.0.0.1:7134/internal/embed")


def _declared_timeout() -> float | None:
    """The base request time budget (FLEX_EMBED_TIMEOUT_S, declared in flex.limits)."""
    return limits.declared("FLEX_EMBED_TIMEOUT_S")


def _timeout_for(values, window_tokens: int | None) -> float | None:
    """Base budget plus a declared allowance per window the texts can fill."""
    base = _declared_timeout()
    if base is None:
        return None
    per_window = limits.declared("FLEX_EMBED_PER_WINDOW_TIMEOUT_S") or 0
    if not per_window:
        return base
    if window_tokens is None:
        from flex.onnx.embed import window_tokens_setting
        window_tokens = window_tokens_setting()
    # Roughly 3 characters per token is a generous floor.
    windows_est = sum(len(v) // (3 * window_tokens) for v in values)
    return base + per_window * windows_est


def owner_limits(timeout: float | None = None) -> dict:
    """The request limits the semantic owner declares, ``None`` meaning none.

    The owner states them at ``<endpoint>/limits`` (``max_texts`` and
    ``max_request_bytes``).  A service that does not answer declares nothing
    here, and the caller then applies the same declared defaults the owner
    would (flex.limits).
    """
    request = urllib.request.Request(_endpoint().rstrip("/") + "/limits", method="GET")
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            declared = json.loads(response.read())
    except Exception:
        return {}
    if not isinstance(declared, dict):
        return {}
    return {
        key: (int(declared[key]) if isinstance(declared.get(key), int)
              and declared[key] > 0 else None)
        for key in ("max_texts", "max_request_bytes")
    }


def _decode_vectors(raw_b64, shape, dim_expected=None):
    raw = base64.b64decode(raw_b64, validate=True)
    return np.frombuffer(raw, dtype=np.float32).reshape(shape).copy()


def _ask(payload: bytes, timeout: float | None) -> dict:
    """One request to the owner; its answer, or a RuntimeError that says why not."""
    request = urllib.request.Request(
        _endpoint(),
        data=payload,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            decoded = json.loads(response.read())
    except urllib.error.HTTPError as exc:
        try:
            detail = json.loads(exc.read()).get("error")
        except Exception:
            detail = None
        raise RuntimeError(
            f"semantic model service unavailable: {detail or exc.reason}"
        ) from exc
    except (urllib.error.URLError, TimeoutError, socket.timeout) as exc:
        reason = getattr(exc, "reason", exc)
        raise RuntimeError(f"semantic model service unavailable: {reason}") from exc
    if not isinstance(decoded, dict) or decoded.get("dtype") != "float32":
        raise RuntimeError("semantic model service returned an invalid response")
    return decoded


def encode_window_range(text: str, start: int, count: int, *, model: str, dim: int,
                        window_tokens: int | None = None, timeout: float | None = None):
    """Some of one text's windows: ``(vectors, weights, windows in the whole text)``.

    The text is sent whole and cut by the owner, so the windows are the ones it
    would make in one call. A text far too long for one call is embedded over
    several, and nothing already done is lost when one is cut off.
    """
    if timeout is None:
        base, each = _declared_timeout(), limits.declared("FLEX_EMBED_PER_WINDOW_TIMEOUT_S") or 0
        timeout = None if base is None else base + each * count
    body = {"model": model, "mode": "document", "dim": int(dim), "texts": [text], "window_range": [start, count]}
    if window_tokens:
        body["window_tokens"] = int(window_tokens)
    decoded = _ask(json.dumps(body, ensure_ascii=False).encode("utf-8"), timeout)
    try:
        weights, total = [int(w) for w in decoded["weights"]], int(decoded["total_windows"])
        vectors = _decode_vectors(decoded["data"], tuple(int(v) for v in decoded["shape"]))
    except (KeyError, TypeError, ValueError) as exc:
        raise RuntimeError("semantic model service returned invalid window vectors") from exc
    if (vectors.shape != (len(weights), int(dim)) or not np.isfinite(vectors).all()
            or len(weights) != min(count, total - start)):
        raise RuntimeError("semantic model service returned invalid window vectors")
    return vectors, weights, total


def encode_via_service(
    texts: str | list[str],
    *,
    model: str,
    mode: str,
    dim: int,
    timeout: float | None = None,
    return_windows: bool = False,
    window_tokens: int | None = None,
    _limits: dict | None = None,
):
    """Encode through the local long-lived model owner.

    Every text is sent whole. With ``return_windows`` the result is
    ``(pooled, windows)`` where ``windows[i]`` holds the per-window vectors of
    text i (shape ``(k_i, dim)``; k_i is 1 when the text fits one window).
    ``window_tokens`` is the cell's declared window (``_meta``
    ``vec:window_tokens``); it travels with the request so the owner tiles as
    the cell declares, not as its own process environment says.

    There is deliberately no silent in-process fallback: that would recreate
    a second ~910MB fp32 ONNX owner in the capture worker.

    ``timeout`` is a declared value (here, or FLEX_EMBED_TIMEOUT_S plus
    FLEX_EMBED_PER_WINDOW_TIMEOUT_S per window).  A commit larger than the
    owner's request limits is split before admission, preserving order and the
    caller's all-or-error publication contract.
    """
    single = isinstance(texts, str)
    values = [texts] if single else list(texts)
    if not values:
        raise ValueError("at least one text is required")
    if timeout is None:
        timeout = _timeout_for(values, window_tokens)
    declared_limits = _limits if _limits is not None else owner_limits(timeout)
    body = {
        "model": model,
        "mode": mode,
        "dim": int(dim),
        "texts": values,
    }
    if return_windows:
        body["windows"] = True
    if window_tokens:
        body["window_tokens"] = int(window_tokens)
    payload = json.dumps(body, ensure_ascii=False).encode("utf-8")
    max_texts = declared_limits.get("max_texts", limits.declared("FLEX_EMBED_MAX_TEXTS"))
    max_bytes = declared_limits.get("max_request_bytes", limits.declared("FLEX_MAX_REQUEST_BYTES"))
    too_many = max_texts is not None and len(values) > max_texts
    too_big = max_bytes is not None and len(payload) > max_bytes
    if too_many or too_big:
        if len(values) == 1:
            raise ValueError(
                f"one embedding text ({len(payload)} bytes) exceeds the semantic "
                f"owner's declared request limit of {max_bytes} bytes "
                "(FLEX_MAX_REQUEST_BYTES)"
            )
        midpoint = max(1, len(values) // 2)
        if max_texts is not None:
            midpoint = min(midpoint, max_texts)
        kw = dict(model=model, mode=mode, dim=dim, timeout=timeout,
                  return_windows=return_windows, window_tokens=window_tokens,
                  _limits=declared_limits)
        halves = [encode_via_service(values[:midpoint], **kw),
                  encode_via_service(values[midpoint:], **kw)]
        if return_windows:
            return (np.concatenate([h[0] for h in halves], axis=0),
                    halves[0][1] + halves[1][1])
        return np.concatenate(halves, axis=0)

    decoded = _ask(payload, timeout)
    try:
        shape = tuple(int(value) for value in decoded["shape"])
        result = _decode_vectors(decoded["data"], shape)
    except (KeyError, TypeError, ValueError) as exc:
        raise RuntimeError("semantic model service returned invalid vector bytes") from exc
    if result.shape != (len(values), int(dim)) or not np.isfinite(result).all():
        raise RuntimeError(
            "semantic model service returned an invalid vector shape or value"
        )
    if not return_windows:
        return result[0] if single else result
    windows = []
    try:
        counts = [int(c) for c in decoded.get("window_counts") or [1] * len(values)]
        flat_shape = tuple(int(v) for v in decoded.get("window_shape") or (0, int(dim)))
        flat = (_decode_vectors(decoded["window_data"], flat_shape)
                if decoded.get("window_data") else np.empty((0, int(dim)), np.float32))
        cursor = 0
        for index, count in enumerate(counts):
            if count > 1:
                windows.append(flat[cursor:cursor + count])
                cursor += count
            else:
                windows.append(result[index:index + 1])
        if len(counts) != len(values) or cursor != flat.shape[0]:
            raise ValueError("window counts do not match window vectors")
    except (KeyError, TypeError, ValueError) as exc:
        raise RuntimeError("semantic model service returned invalid window vectors") from exc
    return (result[0], windows[0]) if single else (result, windows)


def document_encoder(model: str | None, dim: int, *, timeout: float | None = None,
                     window_tokens: int | None = None):
    """Build an ingest-compatible callable backed by the local service.

    ``model`` is the cell's declared ``vec:model``; there is no default model
    to fall back to, because a guess would mix vector spaces.  ``timeout`` is a
    declared request budget (default FLEX_EMBED_TIMEOUT_S).
    """
    if not model:
        raise ValueError(
            "document_encoder needs the database's declared vec:model; "
            "it does not choose one"
        )
    model_name = model

    def encode(texts, return_windows=False, **_ignored):
        extra = {"return_windows": True} if return_windows else {}
        return encode_via_service(
            texts,
            model=model_name,
            mode="document",
            dim=dim,
            timeout=timeout,
            window_tokens=window_tokens,
            **extra,
        )

    return encode
