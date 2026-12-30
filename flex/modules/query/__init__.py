"""Query modules — structural tokens for the shape of a result.

Each module is a package under flex.modules.query/ that exposes
compute_on_candidates(cand_ids, cand_vecs, modifiers).

Modules self-register via _TOKEN_REGISTRY. The scoring engine
calls resolve_token() with any unknown token name.  A name no module owns is
query text and is left alone.  A name a module owns runs, with the parameters
the query gave it (``name:key=value,...``); a parameter the module does not
declare in ``PARAMS`` is refused, and a module that cannot run says so.
"""

import importlib

# Token → module path. This is the ONLY place token names are mapped.
_TOKEN_REGISTRY = {
    # Legacy aliases (old names → canonical)
    'local_communities': 'flex.modules.query.topology.communities',
    'local_pagerank':    'flex.modules.query.pagerank.pagerank',
    # Canonical names
    'communities':       'flex.modules.query.topology.communities',
    'pagerank':          'flex.modules.query.pagerank.pagerank',
    'mst':               'flex.modules.query.topology.mst',
    'homology':          'flex.modules.query.topology.homology',
    'peaks':             'flex.modules.query.topology.peaks',
}


def _hook_tokens():
    tokens = {}
    try:
        from flex.modules.specs import discover_query_tokens
        tokens.update(discover_query_tokens())
    except Exception:
        pass
    try:
        from flex.registry import get_hook, load_plugins
        load_plugins()
        hook = get_hook("register_query_tokens")
    except Exception:
        return tokens
    if not callable(hook):
        return tokens
    try:
        registered = hook()
    except Exception:
        return tokens
    if isinstance(registered, dict):
        tokens.update(registered)
    return tokens


def _registry():
    tokens = dict(_TOKEN_REGISTRY)
    tokens.update(_hook_tokens())
    return tokens


def registered_token_names():
    """Return set of all registered structural token names.

    Used by the parser to know which bare words are token boundaries
    vs part of a multi-word query text.
    """
    return set(_registry().keys())


def resolve_token(token_name, cand_ids, cand_vecs, modifiers=None):
    """Resolve a token name to a query module and execute it.

    Returns enrichment dict {position: {_col: val}}.  A name no module owns
    returns an empty dict (it is query text).  An owned token whose module or
    dependency is missing raises, and so does a parameter it does not declare.
    """
    module_path = _registry().get(token_name)
    if not module_path:
        return {}

    from flex.modules.query._tokens import coerce_params

    try:
        mod = importlib.import_module(module_path)
    except ImportError as exc:
        raise RuntimeError(
            f"query token {token_name!r} is registered but its module "
            f"{module_path} cannot be imported: {exc}"
        ) from exc
    raw = ((modifiers or {}).get('token_params') or {}).get(token_name) or {}
    declared = getattr(mod, 'PARAMS', None)
    most = getattr(mod, 'MAX_CANDIDATES', None)
    if most is not None:
        declared = {**(declared or {}), 'max_candidates': int}
    params = coerce_params(token_name, raw, declared)
    most = params.pop('max_candidates', most)
    if most and len(cand_ids) > most:
        raise ValueError(
            f"{token_name} is limited to {most} rows and was given {len(cand_ids)}. "
            f"Narrow the search (pool:N or a pre-filter), or write "
            f"{token_name}:max_candidates=N and wait longer.")
    return mod.compute_on_candidates(
        cand_ids, cand_vecs, modifiers=modifiers, **params)
