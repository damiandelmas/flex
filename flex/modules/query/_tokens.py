"""Declared parameters for structural query tokens.

A token such as ``communities`` or ``mst`` is written in a vec_ops token string
either bare or with parameters::

    communities
    communities:threshold=0.4,min_candidates=5

Each token module declares the parameters it reads in a module-level ``PARAMS``
mapping of name to type.  A parameter a token does not declare is refused by
name; it is never dropped.  Every value has a default in the module's
``compute_on_candidates`` signature, and a token that cannot run on the
candidates it was given says so in a ``_<token>_notice`` column instead of
returning nothing.
"""

from __future__ import annotations


class TokenParamError(ValueError):
    """A token was given a parameter it does not declare, or a bad value."""


def parse_token_params(spec: str) -> dict[str, str]:
    """``'a=1,b=2'`` -> ``{'a': '1', 'b': '2'}`` (values stay text here)."""
    params: dict[str, str] = {}
    for part in spec.split(','):
        part = part.strip()
        if not part:
            continue
        name, sep, value = part.partition('=')
        if not sep or not name.strip():
            raise TokenParamError(
                f"token parameter {part!r} must be written name=value"
            )
        params[name.strip()] = value.strip()
    return params


def coerce_params(token: str, raw: dict, declared: dict | None) -> dict:
    """Check ``raw`` against a token's declared ``PARAMS``; return typed values."""
    if not raw:
        return {}
    declared = declared or {}
    unknown = sorted(set(raw) - set(declared))
    if unknown:
        known = ', '.join(sorted(declared)) or 'none'
        raise TokenParamError(
            f"token {token!r} does not read parameter(s) {', '.join(unknown)}; "
            f"it declares: {known}"
        )
    typed = {}
    for name, value in raw.items():
        kind = declared[name]
        try:
            typed[name] = kind(value) if isinstance(value, str) else value
        except (TypeError, ValueError):
            raise TokenParamError(
                f"token {token!r} parameter {name!r} expects "
                f"{kind.__name__}, got {value!r}"
            ) from None
    return typed


def too_few_candidates(token: str, count: int, minimum: int) -> dict:
    """The explicit result of a token that needs more candidates than it got."""
    return {
        pos: {f'_{token}_notice':
              f'{token} needs at least {minimum} candidates, got {count}'}
        for pos in range(count)
    }


def no_structure(token: str, count: int, why: str) -> dict:
    """The explicit result of a token that found nothing to report."""
    return {pos: {f'_{token}_notice': why} for pos in range(count)}
