"""Build canonical exact Flex Code over intentional repository sources."""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import subprocess
import time
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path

from . import files, scip
from .manifest import (
    RepositoryDeclaration,
    RepositorySpec,
    declarations_root,
    discover_inventory,
    manifest_signature,
)


UNIFIED_CELL_NAME = "flex-code"
UNIFIED_CELL_TYPE = "flex-code"
PROJECTION_VERSION = "flex-code@4"
_CODE_PROVIDER = "flex-exact"


_UNIFIED_ORIENT_SQL = """-- @name: orient
-- @description: Canonical exact Flex Code contract over intentional repository declarations.
-- @multi: true

-- @query: about
SELECT (SELECT value FROM _meta WHERE key='description') AS description,
       (SELECT value FROM _meta WHERE key='projection_version') AS projection_version,
       (SELECT value FROM _meta WHERE key='manifest_root') AS manifest_root,
       (SELECT value FROM _meta WHERE key='projection_signature') AS projection_signature,
       (SELECT COUNT(*) FROM code_repository_declarations) AS declarations,
       (SELECT COUNT(*) FROM code_repositories) AS unique_roots,
       (SELECT SUM(exists_on_disk) FROM code_repositories) AS existing_roots,
       (SELECT COUNT(*) FROM code_repositories WHERE exists_on_disk=0) AS missing_roots,
       (SELECT COUNT(*) FROM code_objects) AS object_rows,
       (SELECT COUNT(*) FROM code_relations) AS relation_rows;

-- @query: declarations
SELECT source_kind,resolution_state,admission_state,COUNT(*) AS rows
FROM code_repository_declarations
GROUP BY source_kind,resolution_state,admission_state
ORDER BY source_kind,resolution_state,admission_state;

-- @query: repositories
SELECT CASE WHEN instr(repo_id,'/') > 0
            THEN substr(repo_id,1,instr(repo_id,'/')-1)
            ELSE repo_id END AS repository_group,
       COUNT(*) AS repositories,
       SUM(exists_on_disk) AS existing,
       SUM(CASE WHEN exact_available=1 THEN 1 ELSE 0 END) AS exact_available,
       SUM(CASE WHEN exists_on_disk=0 THEN 1 ELSE 0 END) AS missing
FROM code_repositories
GROUP BY repository_group ORDER BY repository_group;

-- @query: freshness
SELECT state, COUNT(*) AS repositories, MIN(succeeded_at) AS oldest_build,
       MAX(succeeded_at) AS newest_build,
       (SELECT value FROM _meta WHERE key='refreshed_at') AS last_refresh
FROM code_repository_refresh GROUP BY state ORDER BY state;

-- @query: not_fully_linked
SELECT says AS warning FROM code_link_gaps ORDER BY files DESC, repo_id LIMIT 40;

-- @query: links
SELECT repo_id, datetime(linked_at, 'unixepoch') AS linked_at, seconds, detail
FROM code_repository_links WHERE detail <> '' ORDER BY linked_at DESC LIMIT 20;

-- @query: failing
SELECT repo_id, failures, attempted_at, substr(error,1,200) AS error
FROM code_repository_refresh WHERE state<>'ok' ORDER BY repo_id;

-- @query: capabilities
SELECT provider,basis,COUNT(*) AS repositories,
       SUM(available) AS available,
       SUM(CASE WHEN available=0 THEN 1 ELSE 0 END) AS unavailable,
       MAX(observed_at) AS observed_at
FROM code_capability
GROUP BY provider,basis ORDER BY provider,basis;

-- @query: missing
SELECT repo_id,root_path,manifest_path,detail
FROM code_repositories
WHERE exists_on_disk=0 OR exact_available=0
ORDER BY repo_id;

-- @query: shape
SELECT 'code_objects' AS relation, COUNT(*) AS rows FROM code_objects
UNION ALL SELECT 'code_relations', COUNT(*) FROM code_relations
UNION ALL SELECT 'code_relation_assertions', COUNT(*) FROM code_relation_assertions
UNION ALL SELECT 'repository_declarations', COUNT(*) FROM code_repository_declarations;

-- @query: providers
SELECT provider,basis,relation_type,COUNT(*) AS edges
FROM code_relations GROUP BY provider,basis,relation_type
ORDER BY edges DESC,provider,relation_type;

-- @query: surface
SELECT 'code_objects' AS relation,
       'exact source-backed objects and bodies with provider/basis provenance' AS carries
UNION ALL SELECT 'code_exact_objects',
       'indexed exact metadata backing navigation presets'
UNION ALL SELECT 'code_repository_declarations',
       'where each repository was named, missing and duplicate ones too'
UNION ALL SELECT 'code_relations',
       'one row a call or import: source_object_id calls target_object_id, on the lines in properties_json'
UNION ALL SELECT 'code_capability',
       'per-repository exact structural availability';

-- @query: retrieval
SELECT 'ordinary SQL' AS surface,
       'query code_objects/code_relations directly' AS purpose
UNION ALL SELECT 'keyword()',
       'exact lexical retrieval over source-backed chunks (Flex engine path)'
WHERE NOT EXISTS (SELECT 1 FROM pragma_function_list WHERE name = 'vec_distance_cosine')
UNION ALL SELECT 'chunks_fts',
       'exact lexical retrieval: chunks_fts JOIN _raw_chunks r ON r.rowid = chunks_fts.rowid JOIN code_objects o ON o.object_id = r.id WHERE chunks_fts MATCH :term'
UNION ALL SELECT 'semantic',
       'unavailable: this database stores no embeddings'
UNION ALL SELECT 'navigation presets',
       '@map, @skeleton, @callers, @callees, @impact, @blast, and @graph';

-- @query: presets
SELECT name, description, params FROM _presets ORDER BY name;

-- @query: limits
SELECT 'flex-exact' AS provider,
       'definitions, calls and imports are read by tree-sitter, and SCIP says which definition a call means; relation method is scip (linked), open (SCIP could not tell) or name (no indexer read the file)' AS boundary
UNION ALL SELECT 'runtime wiring',
       'HTTP, events, reflection, configuration, and cross-language links require source/config/runtime evidence';
"""

UNIFIED_DDL = """
CREATE TABLE IF NOT EXISTS code_repositories (
    repo_id TEXT PRIMARY KEY,
    manifest_path TEXT NOT NULL,
    root_path TEXT NOT NULL,
    exists_on_disk INTEGER NOT NULL,
    exact_available INTEGER NOT NULL DEFAULT 0,
    source_signature TEXT,
    detail TEXT,
    refreshed_at TEXT
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_code_repositories_root
    ON code_repositories(root_path);

CREATE TABLE IF NOT EXISTS code_repository_declarations (
    declaration_id TEXT PRIMARY KEY,
    repo_id TEXT NOT NULL,
    source_kind TEXT NOT NULL,
    source_ref TEXT NOT NULL,
    declared_path TEXT NOT NULL,
    resolved_root_path TEXT NOT NULL,
    exists_on_disk INTEGER NOT NULL,
    resolution_state TEXT NOT NULL,
    admission_state TEXT NOT NULL,
    reason TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_code_declarations_repo
    ON code_repository_declarations(repo_id);
CREATE INDEX IF NOT EXISTS idx_code_declarations_root
    ON code_repository_declarations(resolved_root_path);

CREATE TABLE IF NOT EXISTS code_capabilities (
    repo_id TEXT NOT NULL,
    provider TEXT NOT NULL,
    available INTEGER NOT NULL,
    basis TEXT NOT NULL,
    source_signature TEXT,
    observed_at TEXT NOT NULL,
    detail TEXT,
    PRIMARY KEY (repo_id, provider)
);

CREATE TABLE IF NOT EXISTS code_relation_assertions (
    assertion_id TEXT PRIMARY KEY,
    repo_id TEXT NOT NULL,
    source_object_id TEXT,
    source_path TEXT,
    target_object_id TEXT,
    target_path TEXT,
    target_name TEXT,
    relation_type TEXT NOT NULL,
    provider TEXT NOT NULL,
    basis TEXT NOT NULL,
    confidence REAL,
    method TEXT,
    provider_id TEXT,
    properties_json TEXT
);
CREATE INDEX IF NOT EXISTS idx_code_relations_source
    ON code_relation_assertions(repo_id, source_object_id);
CREATE INDEX IF NOT EXISTS idx_code_relations_type
    ON code_relation_assertions(relation_type, provider, basis);
CREATE INDEX IF NOT EXISTS idx_code_relations_target
    ON code_relation_assertions(repo_id, target_object_id, target_name);
CREATE INDEX IF NOT EXISTS idx_code_relations_repo_type
    ON code_relation_assertions(repo_id, relation_type, provider);
"""

_EXACT_OBJECTS_DDL = """
CREATE TABLE code_exact_objects (
    object_id      TEXT NOT NULL,
    repo_id        TEXT NOT NULL,
    provider       TEXT NOT NULL,
    basis          TEXT NOT NULL,
    source_path    TEXT,
    name           TEXT,
    qualified_name TEXT,
    kind           TEXT,
    position       INTEGER,
    depth          INTEGER,
    container_id   TEXT,
    start_line     INTEGER,
    end_line       INTEGER,
    signature      TEXT,
    language       TEXT,
    PRIMARY KEY (repo_id, object_id)
);
CREATE INDEX idx_code_exact_objects_name
    ON code_exact_objects(repo_id, name);
CREATE INDEX idx_code_exact_objects_path
    ON code_exact_objects(repo_id, source_path);
CREATE INDEX idx_code_exact_objects_id
    ON code_exact_objects(object_id, repo_id);
"""


def _json(value: object) -> str:
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except json.JSONDecodeError:
            parsed = value
    else:
        parsed = value
    return json.dumps(parsed, sort_keys=True, separators=(",", ":"))


def _digest(*parts: object) -> str:
    digest = hashlib.sha256()
    for part in parts:
        digest.update(str(part).encode("utf-8", "surrogateescape"))
        digest.update(b"\0")
    return digest.hexdigest()


def _git_ignored(root: Path) -> tuple[set[str], tuple[str, ...]]:
    """Files and folders under root that Git ignores, relative to it.

    A file Git tracks is not ignored, whatever .gitignore says. Without Git, or
    outside a repository, nothing is."""
    try:
        result = subprocess.run(
            ["git", "-C", str(root), "ls-files", "--others", "--ignored",
             "--exclude-standard", "--directory", "-z"],
            capture_output=True, check=False)
    except OSError:
        return set(), ()
    if result.returncode:
        return set(), ()
    names = [os.fsdecode(name) for name in result.stdout.split(b"\0") if name]
    if "./" in names:           # root itself is ignored by a repository around it, yet it was asked for
        return set(), ()
    return ({name for name in names if not name.endswith("/")},
            tuple(name for name in names if name.endswith("/")))


def without_ignored(root: Path, paths) -> list[Path]:
    """The paths under root that Git does not ignore, sorted."""
    files, folders = _git_ignored(root)
    kept = []
    for path in sorted(paths):
        name = path.relative_to(root).as_posix()
        if name not in files and not (folders and name.startswith(folders)):
            kept.append(path)
    return kept


def source_files(root: Path) -> list[Path]:
    """The code files of one repository: what the compiler reads, less what Git ignores."""
    return without_ignored(root, files.walk(root))


def repository_paths(db_path: str | Path) -> tuple[str, ...]:
    """The repositories a Flex Code database was given with --path."""
    path = Path(db_path)
    if not path.is_file():
        return ()
    with closing(sqlite3.connect(f"file:{path.resolve()}?mode=ro", uri=True)) as db:
        try:
            row = db.execute("SELECT value FROM _meta WHERE key='repository_paths'").fetchone()
        except sqlite3.OperationalError:
            return ()
    return tuple(json.loads(row[0])) if row and row[0] else ()


def stored(path) -> str:
    """A path as the database keeps it: with forward slashes on every system, as its queries compare it."""
    return Path(path).as_posix()


def _source_signature(root: Path) -> str:
    """Fingerprint exactly the compiler's eligible source set, not runtime data."""
    if not root.is_dir():
        return "missing"
    digest = hashlib.sha256()
    count = size = 0
    for path in source_files(root):
        try:
            stat = path.stat()
        except FileNotFoundError:
            continue
        count += 1
        size += stat.st_size
        digest.update(path.relative_to(root).as_posix().encode())
        digest.update(f"\0{stat.st_size}:{stat.st_mtime_ns}\0".encode())
    return f"code-mtime:v1:{count}:{size}:{digest.hexdigest()}"


def _compiler_signatures() -> tuple[str, str]:
    from flex.compile import code

    extractor = hashlib.sha256()
    for filename in (files.__file__, code.__file__):
        extractor.update(Path(filename).read_bytes())
    extractor.update(" ".join(e for e in sorted(code.EXTENSIONS) if code._language(e)).encode())      # a grammar that arrives is used
    publisher = hashlib.sha256(extractor.digest())
    for filename in (Path(__file__), Path(__file__).with_name('manifest.py'), Path(scip.__file__)):
        publisher.update(filename.read_bytes())
    return publisher.hexdigest(), extractor.hexdigest()


def source_plan(places_root: str | Path | None, paths: tuple[str, ...] = ()) -> dict:
    root = declarations_root(places_root)
    compiler_sig, extractor_sig = _compiler_signatures()
    inventory = discover_inventory(root, paths=paths)
    manifest_sig = manifest_signature(root, paths)
    signatures = {spec.repo_id: _source_signature(spec.root_path) for spec in inventory.repositories}
    digest = hashlib.sha256()
    digest.update(manifest_sig.encode())
    digest.update(compiler_sig.encode())
    for spec in inventory.repositories:
        digest.update(spec.repo_id.encode());digest.update(b"\0")
        digest.update(stored(spec.root_path).encode());digest.update(b"\0")
        digest.update(signatures[spec.repo_id].encode());digest.update(b"\0")
    return {"inventory": inventory, "paths": paths, "manifest_signature": manifest_sig,
            "compiler_signature": compiler_sig, "extractor_signature": extractor_sig,
            "signatures": signatures, "projection_signature": f"sha256:{digest.hexdigest()}"}


def projection_signature(places_root: str | Path | None, paths: tuple[str, ...] = ()) -> str:
    return source_plan(places_root, paths)["projection_signature"]


def _install_unified_schema(db: sqlite3.Connection) -> None:
    db.executescript(files.SCHEMA + UNIFIED_DDL + "DROP TABLE IF EXISTS _symbols; DROP TABLE IF EXISTS _edges_call;")
    db.execute("DROP VIEW IF EXISTS code_objects")
    previous_surface = db.execute("SELECT type FROM sqlite_schema WHERE name='code_exact_objects'").fetchone()
    if previous_surface and previous_surface[0] == 'view':
        db.execute("DROP VIEW code_exact_objects")
    db.execute("DROP VIEW IF EXISTS code_relations")
    db.execute("DROP VIEW IF EXISTS code_capability")
    db.executescript(_EXACT_OBJECTS_DDL.replace("CREATE TABLE ", "CREATE TABLE IF NOT EXISTS ").replace("CREATE INDEX ", "CREATE INDEX IF NOT EXISTS "))
    db.execute("""
        CREATE VIEW code_objects AS
        SELECT e.object_id, e.repo_id, e.provider, e.basis,
               e.source_path, e.name, e.qualified_name, e.kind,
               e.position, e.depth, e.container_id, e.start_line, e.end_line,
               e.signature, e.language, c.content,
               NULL AS confidence, NULL AS method
        FROM code_exact_objects e
        LEFT JOIN _raw_chunks c ON c.id = e.object_id
    """)
    db.execute("""
        CREATE VIEW code_relations AS
        SELECT assertion_id, repo_id, source_object_id, source_path,
               target_object_id, target_path, target_name, relation_type,
               provider, basis, confidence, method, provider_id,
               properties_json
        FROM code_relation_assertions
    """)
    db.executescript(_REFRESH_DDL)
    db.execute("""
        CREATE VIEW code_capability AS
        SELECT repo_id, provider, available, basis,
               source_signature, observed_at, detail
        FROM code_capabilities
    """)


def _materialize_exact_objects(db: sqlite3.Connection, repo_ids: set[str] | None = None) -> int:
    """Snapshot exact object metadata into an indexed nav table.

    The public ``code_objects`` view remains provider-neutral and carries raw
    bodies. Navigation presets use this metadata-only table so an exact query
    avoids rescanning raw bodies for structural navigation.
    """
    if repo_ids is not None:
        _prepare_refresh_scope(db, repo_ids)
        db.execute("DELETE FROM code_exact_objects WHERE repo_id IN (SELECT repo_id FROM _refresh_repos)")
    else:
        db.execute("DELETE FROM code_exact_objects")
    scope = " WHERE r.repo_id IN (SELECT repo_id FROM _refresh_repos)" if repo_ids is not None else ""
    db.execute("""
        INSERT INTO code_exact_objects (
            object_id, repo_id, provider, basis, source_path, name,
            qualified_name, kind, position, depth, container_id,
            start_line, end_line, signature, language
        )
        SELECT c.id, r.repo_id, 'flex-exact', 'structural', es.source_id,
               t.section_title, t.section_title, t.section_type, t.position,
               t.depth, t.container_id, t.start_line, t.end_line,
               t.signature, t.language
        FROM _raw_chunks c
        JOIN _edges_source es ON es.chunk_id = c.id""" + (
        # scoped: start from the repository's own sources, not every chunk
        " JOIN _refresh_sources rs ON rs.source_id = es.source_id" if repo_ids is not None else "") + """
        LEFT JOIN _types_filesystem t ON t.chunk_id = c.id
        JOIN code_repositories r
          ON es.source_id = r.root_path OR es.source_id LIKE r.root_path || '/%'
    """ + scope)
    return db.execute("SELECT COUNT(*) FROM code_exact_objects").fetchone()[0]


_UNIFIED_SCOPE_SQL = """
    SELECT repo_id, root_path
    FROM code_repositories
    WHERE :repo = '*' OR repo_id = :repo OR root_path = :repo
"""


def _said_first(sql: str, columns: str, state: str) -> str:
    """A saved query about calls, opened by a line for each repository with that name whose calls are not all linked:
    an answer that may be short has to say so, most of all when it is empty."""
    names = [name.strip() for name in columns.split(",")]
    said = ", ".join(f"{'g.says' if i == 0 else repr('note') if name == state else 'NULL'} AS {name}" for i, name in enumerate(names))
    return f"""
SELECT {said}
FROM code_link_gaps g
WHERE (:repo = '*' OR g.repo_id = :repo OR g.repo_id IN (SELECT repo_id FROM code_repositories WHERE root_path = :repo))
  AND EXISTS (SELECT 1 FROM code_exact_objects o WHERE o.repo_id = g.repo_id AND o.name = :symbol)
UNION ALL
SELECT {', '.join(names)} FROM ({sql.strip()})
"""


_UNIFIED_CALLERS_SQL = f"""
WITH scope AS ({_UNIFIED_SCOPE_SQL}),
resolution AS (
    SELECT o.repo_id, o.name, COUNT(*) AS candidate_count
    FROM code_exact_objects o
    JOIN scope s ON s.repo_id = o.repo_id
    WHERE o.provider = 'flex-exact'
      AND o.kind <> 'module'
      AND o.name = :symbol
    GROUP BY o.repo_id, o.name
)
SELECT caller.name AS caller, caller.object_id AS caller_id,
       caller.kind AS caller_kind, caller.source_path AS caller_file,
       caller.start_line AS caller_start_line, caller.end_line AS caller_end_line,
       r.target_name, r.target_object_id AS target_id,
       r.target_path AS target_file,
       CASE WHEN r.target_object_id IS NOT NULL THEN 'unique'
            WHEN COALESCE(resolution.candidate_count, 0) = 0 THEN 'unresolved'
            ELSE 'ambiguous' END AS resolution_state,
       COALESCE(resolution.candidate_count, 0) AS candidate_count,
       r.provider, r.basis, r.method, r.properties_json,
       json_extract(r.properties_json, '$.lines') AS lines
FROM code_relations r
JOIN scope ON scope.repo_id = r.repo_id
JOIN code_exact_objects caller
  ON caller.object_id = r.source_object_id
 AND caller.repo_id = r.repo_id
LEFT JOIN resolution
  ON resolution.repo_id = r.repo_id AND resolution.name = r.target_name
WHERE r.provider = 'flex-exact'
  AND r.relation_type = 'CALLS'
  AND r.target_name = :symbol
  AND (:file = '*' OR r.source_path = :file
       OR r.source_path LIKE '%/' || trim(:file, '/')
       OR r.source_path LIKE '%/' || trim(:file, '/') || '/%')
  AND (:def_id = '*' OR r.target_object_id = :def_id)
ORDER BY r.target_object_id IS NULL, caller.source_path, caller.start_line, caller.name, caller.object_id
"""


_UNIFIED_CALLEES_SQL = f"""
WITH scope AS ({_UNIFIED_SCOPE_SQL}),
resolution AS (
    SELECT o.repo_id, o.name, COUNT(*) AS candidate_count
    FROM code_exact_objects o
    JOIN scope s ON s.repo_id = o.repo_id
    WHERE o.provider = 'flex-exact'
      AND o.kind <> 'module'
      AND o.name IS NOT NULL AND o.name <> '(module)'
    GROUP BY o.repo_id, o.name
)
SELECT caller.name AS caller, caller.object_id AS caller_id,
       caller.kind AS caller_kind, caller.source_path AS caller_file,
       caller.start_line AS caller_start_line, caller.end_line AS caller_end_line,
       r.target_name AS callee, r.target_object_id AS callee_id,
       target.kind AS callee_kind, r.target_path AS callee_file,
       target.start_line AS callee_start_line, target.end_line AS callee_end_line,
       target.signature AS callee_signature,
       CASE WHEN r.target_object_id IS NOT NULL THEN 'unique'
            WHEN COALESCE(resolution.candidate_count, 0) = 0 THEN 'unresolved'
            ELSE 'ambiguous' END AS resolution_state,
       COALESCE(resolution.candidate_count, 0) AS candidate_count,
       r.provider, r.basis, r.method, r.properties_json,
       json_extract(r.properties_json, '$.lines') AS lines
FROM code_relations r
JOIN scope ON scope.repo_id = r.repo_id
JOIN code_exact_objects caller
  ON caller.object_id = r.source_object_id
 AND caller.repo_id = r.repo_id
LEFT JOIN code_exact_objects target
  ON target.object_id = r.target_object_id
 AND target.repo_id = r.repo_id
 AND target.provider = 'flex-exact'
LEFT JOIN resolution
  ON resolution.repo_id = r.repo_id AND resolution.name = r.target_name
WHERE r.provider = 'flex-exact'
  AND r.relation_type = 'CALLS'
  AND (:def_id <> '*' OR caller.name = :symbol)
  AND (:def_id = '*' OR caller.object_id = :def_id)
  AND (:file = '*' OR caller.source_path = :file
       OR caller.source_path LIKE '%/' || trim(:file, '/')
       OR caller.source_path LIKE '%/' || trim(:file, '/') || '/%')
ORDER BY caller.source_path, caller.start_line, callee, callee_id
"""


_UNIFIED_IMPACT_SQL = f"""
WITH RECURSIVE
scope AS MATERIALIZED ({_UNIFIED_SCOPE_SQL}),
objects AS MATERIALIZED (
    SELECT o.*
    FROM code_exact_objects o
    JOIN scope s ON s.repo_id = o.repo_id
    WHERE o.provider = 'flex-exact'
),
resolution AS MATERIALIZED (
    SELECT repo_id, name, COUNT(*) AS candidate_count
    FROM objects
    WHERE kind <> 'module'
      AND name IS NOT NULL AND name <> '(module)'
    GROUP BY repo_id, name
),
roots AS MATERIALIZED (
    SELECT object_id, repo_id, name
    FROM objects
    WHERE kind <> 'module'
      AND name = :symbol
      AND (:def_id = '*' OR object_id = :def_id)
),
root_info AS MATERIALIZED (
    SELECT COUNT(*) AS root_count, MIN(object_id) AS root_id
    FROM roots
),
edges AS MATERIALIZED (
    SELECT r.repo_id, r.source_object_id, r.target_object_id,
           r.target_name, r.source_path, r.target_path,
           r.provider, r.basis, r.method, r.properties_json
    FROM code_relations r
    JOIN scope s ON s.repo_id = r.repo_id
    WHERE r.provider = 'flex-exact' AND r.relation_type = 'CALLS'
),
up(repo_id, object_id, depth) AS (
    SELECT e.repo_id, e.source_object_id, 1
    FROM edges e
    WHERE e.source_object_id IS NOT NULL
      AND NOT EXISTS (
          SELECT 1 FROM roots root
          WHERE root.repo_id = e.repo_id AND root.object_id = e.source_object_id
      )
      AND CAST(:depth AS INTEGER) > 0
      AND (
          (:def_id <> '*' AND e.target_object_id = :def_id)
          OR (:def_id = '*' AND (
              e.target_object_id IN (SELECT root.object_id FROM roots root)
              OR (e.target_object_id IS NULL AND e.target_name = :symbol AND e.method = 'name')
          ))
      )
    UNION
    SELECT e.repo_id, e.source_object_id, up.depth + 1
    FROM up
    JOIN edges e ON e.repo_id = up.repo_id
    WHERE up.depth < CAST(:depth AS INTEGER)
      AND e.target_object_id = up.object_id
      AND e.source_object_id IS NOT NULL
),
ranked AS (
    SELECT repo_id, object_id, MIN(depth) AS depth
    FROM up
    GROUP BY repo_id, object_id
),
more AS (
    SELECT EXISTS (
        SELECT 1
        FROM up
        JOIN edges e ON e.repo_id = up.repo_id
        WHERE up.depth = CAST(:depth AS INTEGER)
          AND e.target_object_id = up.object_id
          AND e.source_object_id IS NOT NULL
          AND NOT EXISTS (
              SELECT 1 FROM up seen
              WHERE seen.repo_id = e.repo_id AND seen.object_id = e.source_object_id
          )
    ) AS truncated
)
SELECT o.name AS affected, o.object_id AS affected_id,
       o.kind AS affected_kind, o.source_path AS affected_file,
       o.start_line, o.end_line, o.signature,
       ranked.depth, CAST(:depth AS INTEGER) AS depth_limit,
       more.truncated,
       CASE WHEN COALESCE(resolution.candidate_count, 0) = 0 THEN 'unresolved'
            WHEN resolution.candidate_count = 1 THEN 'unique'
            ELSE 'ambiguous' END AS resolution_state,
       COALESCE(resolution.candidate_count, 0) AS candidate_count,
       CASE WHEN root_info.root_count = 0 THEN 'unresolved'
            WHEN root_info.root_count = 1 THEN 'unique'
            ELSE 'ambiguous' END AS root_resolution_state,
       root_info.root_count AS root_candidate_count
FROM ranked
JOIN objects o ON o.repo_id = ranked.repo_id AND o.object_id = ranked.object_id
LEFT JOIN resolution
  ON resolution.repo_id = o.repo_id AND resolution.name = o.name
CROSS JOIN root_info
CROSS JOIN more
WHERE (:file = '*' OR o.source_path = :file
       OR o.source_path LIKE '%/' || trim(:file, '/')
       OR o.source_path LIKE '%/' || trim(:file, '/') || '/%')
ORDER BY ranked.depth, o.source_path, o.start_line, o.name, o.object_id
"""


_UNIFIED_MAP_SQL = f"""-- @name: map
-- @description: Repository orientation: bounded directory clusters, local hubs, and global hotspots.
-- @multi: true
-- @params: repo (default: *), max_dirs (default: 16), max_hotspots (default: 20)

-- @query: summary
WITH scope AS ({_UNIFIED_SCOPE_SQL}),
objects AS (
    SELECT o.* FROM code_exact_objects o JOIN scope s ON s.repo_id = o.repo_id
    WHERE o.provider = 'flex-exact'
),
relations AS (
    SELECT r.* FROM code_relations r JOIN scope s ON s.repo_id = r.repo_id
    WHERE r.provider = 'flex-exact'
)
SELECT COUNT(DISTINCT repo_id) AS repositories,
       COUNT(DISTINCT source_path) AS files,
       COUNT(*) AS object_rows,
       COALESCE(SUM(CASE WHEN kind <> 'module'
                         THEN 1 ELSE 0 END), 0) AS symbols,
       (SELECT COUNT(*) FROM relations) AS relation_rows
FROM objects;

-- @query: directories
WITH scope AS ({_UNIFIED_SCOPE_SQL}),
objects AS (
    SELECT o.*, s.root_path,
           CASE WHEN o.source_path = s.root_path THEN ''
                ELSE substr(o.source_path, length(s.root_path) + 2) END AS relative_path
    FROM code_exact_objects o JOIN scope s ON s.repo_id = o.repo_id
    WHERE o.provider = 'flex-exact'
),
clustered AS (
    SELECT objects.*,
           CASE WHEN instr(relative_path, '/') = 0
                THEN COALESCE(NULLIF(relative_path, ''), '.')
                ELSE substr(relative_path, 1, instr(relative_path, '/') - 1)
           END AS cluster
    FROM objects
),
in_edges AS (
    SELECT o.repo_id, o.object_id, COUNT(r.assertion_id) AS incoming_edges
    FROM objects o
    LEFT JOIN code_relations r
      ON r.repo_id = o.repo_id AND r.target_object_id = o.object_id
     AND r.provider = 'flex-exact'
    GROUP BY o.repo_id, o.object_id
),
directory_stats AS (
    SELECT repo_id, root_path, cluster,
           COUNT(DISTINCT source_path) AS files,
           SUM(CASE WHEN kind <> 'module'
                    THEN 1 ELSE 0 END) AS symbols
    FROM clustered
    GROUP BY repo_id, root_path, cluster
),
directory_edges AS (
    SELECT c.repo_id, c.cluster, SUM(i.incoming_edges) AS incoming_edges
    FROM clustered c JOIN in_edges i
      ON i.repo_id = c.repo_id AND i.object_id = c.object_id
    GROUP BY c.repo_id, c.cluster
),
hub_candidates AS (
    SELECT c.repo_id, c.cluster, c.name, c.source_path,
           c.start_line, c.end_line, i.incoming_edges,
           ROW_NUMBER() OVER (
             PARTITION BY c.repo_id, c.cluster
             ORDER BY i.incoming_edges DESC, c.source_path, c.start_line, c.name
           ) AS rank
    FROM clustered c JOIN in_edges i
      ON i.repo_id = c.repo_id AND i.object_id = c.object_id
    WHERE c.kind <> 'module'
),
top_hubs AS (
    SELECT * FROM hub_candidates WHERE rank = 1
)
SELECT d.repo_id, d.cluster, d.files, d.symbols,
       COALESCE(e.incoming_edges, 0) AS incoming_edges,
       h.name AS hub_name, h.source_path AS hub_file,
       h.start_line AS hub_start_line, h.end_line AS hub_end_line,
       h.incoming_edges AS hub_incoming_edges
FROM directory_stats d
LEFT JOIN directory_edges e ON e.repo_id = d.repo_id AND e.cluster = d.cluster
LEFT JOIN top_hubs h ON h.repo_id = d.repo_id AND h.cluster = d.cluster
ORDER BY d.symbols DESC, incoming_edges DESC, d.repo_id, d.cluster
LIMIT :max_dirs;

-- @query: hotspots
WITH scope AS ({_UNIFIED_SCOPE_SQL}),
objects AS (
    SELECT o.* FROM code_exact_objects o JOIN scope s ON s.repo_id = o.repo_id
    WHERE o.provider = 'flex-exact'
),
in_edges AS (
    SELECT o.repo_id, o.object_id, COUNT(r.assertion_id) AS incoming_edges
    FROM objects o
    LEFT JOIN code_relations r
      ON r.repo_id = o.repo_id AND r.target_object_id = o.object_id
     AND r.provider = 'flex-exact'
    GROUP BY o.repo_id, o.object_id
),
resolution AS (
    SELECT repo_id, name, COUNT(*) AS candidate_count
    FROM objects
    WHERE kind <> 'module'
    GROUP BY repo_id, name
)
SELECT o.repo_id, o.name, o.kind, o.object_id, o.source_path,
       o.start_line, o.end_line, o.signature,
       i.incoming_edges, COALESCE(resolution.candidate_count, 0) AS candidate_count,
       o.provider, o.basis
FROM objects o JOIN in_edges i
  ON i.repo_id = o.repo_id AND i.object_id = o.object_id
LEFT JOIN resolution ON resolution.repo_id = o.repo_id AND resolution.name = o.name
WHERE o.kind <> 'module'
ORDER BY i.incoming_edges DESC, o.source_path, o.start_line, o.name, o.object_id
LIMIT :max_hotspots;
"""


_UNIFIED_SKELETON_SQL = f"""-- @name: skeleton
-- @description: Signatures and source coordinates for one file; bodies stay out of the result.
-- @params: file, repo (default: *), max_nodes (default: 200)
WITH scope AS ({_UNIFIED_SCOPE_SQL}),
located AS (
    SELECT o.*, s.root_path,
           CASE WHEN o.source_path = s.root_path THEN ''
                ELSE substr(o.source_path, length(s.root_path) + 2) END AS relative_path
    FROM code_exact_objects o JOIN scope s ON s.repo_id = o.repo_id
    WHERE o.provider = 'flex-exact'
),
matching_files AS (
    SELECT DISTINCT repo_id, source_path, relative_path
    FROM located
    WHERE source_path = :file
       OR relative_path = :file
       OR relative_path LIKE '%/' || trim(:file, '/')
       OR relative_path LIKE trim(:file, '/') || '/%'
       OR source_path LIKE :file || '/%'
),
file_counts AS (
    SELECT matching_files.*, COUNT(*) OVER () AS matching_file_count
    FROM matching_files
)
SELECT o.repo_id, o.relative_path AS file, o.source_path,
       o.object_id, o.name, o.kind,
       o.start_line, o.end_line,
       COALESCE(o.signature,
                CASE WHEN instr(raw.content, char(10)) > 0
                     THEN substr(raw.content, 1, instr(raw.content, char(10)) - 1)
                     ELSE raw.content END) AS signature,
       o.depth, o.container_id, parent.name AS parent_name,
       fc.matching_file_count,
       CASE WHEN fc.matching_file_count = 1 THEN 'unique' ELSE 'ambiguous' END AS resolution_state,
       o.provider, o.basis
FROM located o
JOIN file_counts fc
  ON fc.repo_id = o.repo_id AND fc.source_path = o.source_path
LEFT JOIN code_exact_objects parent
  ON parent.repo_id = o.repo_id AND parent.object_id = o.container_id
 AND parent.provider = 'flex-exact'
LEFT JOIN _raw_chunks raw ON raw.id = o.object_id
WHERE o.kind <> 'module'
ORDER BY o.repo_id, o.relative_path, o.start_line, o.depth, o.name, o.object_id
LIMIT :max_nodes;
"""


_UNIFIED_BLAST_SQL = f"""-- @name: blast
-- @description: Changed-file blast radius over exact call edges; paths are a JSON array of repo-relative or absolute paths.
-- @multi: true
-- @params: paths, repo (default: *), depth (default: 2), max_nodes (default: 200)

-- @query: files
WITH scope AS ({_UNIFIED_SCOPE_SQL}),
located AS (
    SELECT DISTINCT o.repo_id, o.source_path, s.root_path,
           CASE WHEN o.source_path = s.root_path THEN ''
                ELSE substr(o.source_path, length(s.root_path) + 2) END AS relative_path
    FROM code_exact_objects o JOIN scope s ON s.repo_id = o.repo_id
    WHERE o.provider = 'flex-exact'
),
paths AS (SELECT CAST(value AS TEXT) AS path FROM json_each(:paths)),
changed_files AS (
    SELECT DISTINCT l.repo_id, l.source_path, l.relative_path
    FROM located l JOIN paths p
    WHERE p.path = l.source_path
       OR l.source_path LIKE p.path || '/%'
       OR p.path = l.relative_path
       OR l.relative_path = trim(p.path, '/')
       OR l.relative_path LIKE trim(p.path, '/') || '/%'
)
SELECT repo_id, relative_path AS file, source_path
FROM changed_files
ORDER BY repo_id, relative_path;

-- @query: impact
WITH RECURSIVE
scope AS MATERIALIZED ({_UNIFIED_SCOPE_SQL}),
objects AS MATERIALIZED (
    SELECT o.*, s.root_path,
           CASE WHEN o.source_path = s.root_path THEN ''
                ELSE substr(o.source_path, length(s.root_path) + 2) END AS relative_path
    FROM code_exact_objects o JOIN scope s ON s.repo_id = o.repo_id
    WHERE o.provider = 'flex-exact'
),
paths AS MATERIALIZED (SELECT CAST(value AS TEXT) AS path FROM json_each(:paths)),
changed_files AS MATERIALIZED (
    SELECT DISTINCT l.repo_id, l.source_path
    FROM objects l JOIN paths p
    WHERE p.path = l.source_path
       OR l.source_path LIKE p.path || '/%'
       OR p.path = l.relative_path
       OR l.relative_path = trim(p.path, '/')
       OR l.relative_path LIKE trim(p.path, '/') || '/%'
),
seeds AS (
    SELECT o.repo_id, o.object_id, o.name
    FROM objects o JOIN changed_files f
      ON f.repo_id = o.repo_id AND f.source_path = o.source_path
    WHERE o.kind <> 'module'
),
walk(repo_id, object_id, depth) AS (
    SELECT repo_id, object_id, 0
    FROM seeds
    UNION
    SELECT r.repo_id, r.source_object_id, walk.depth + 1
    FROM walk
    JOIN code_relations r
      ON r.repo_id = walk.repo_id AND r.provider = 'flex-exact'
     AND r.relation_type = 'CALLS'
    JOIN objects target
      ON target.repo_id = walk.repo_id AND target.object_id = walk.object_id
    WHERE walk.depth < CAST(:depth AS INTEGER)
      AND r.source_object_id IS NOT NULL
      AND (r.target_object_id = walk.object_id
           OR (r.target_object_id IS NULL AND r.target_name = target.name))
),
ranked AS (
    SELECT repo_id, object_id, MIN(depth) AS depth
    FROM walk
    GROUP BY repo_id, object_id
),
resolution AS MATERIALIZED (
    SELECT repo_id, name, COUNT(*) AS candidate_count
    FROM objects
    WHERE kind <> 'module'
      AND name IS NOT NULL AND name <> '(module)'
    GROUP BY repo_id, name
)
SELECT o.repo_id, o.relative_path AS file, o.source_path,
       o.object_id, o.name, o.kind, o.start_line, o.end_line, o.signature,
       ranked.depth, CAST(:depth AS INTEGER) AS depth_limit,
       CASE WHEN ranked.depth = 0 THEN 'changed' ELSE 'dependent' END AS role,
       CASE WHEN COALESCE(resolution.candidate_count, 0) = 0 THEN 'unresolved'
            WHEN resolution.candidate_count = 1 THEN 'unique'
            ELSE 'ambiguous' END AS resolution_state,
       COALESCE(resolution.candidate_count, 0) AS candidate_count,
       o.provider, o.basis
FROM ranked JOIN objects o
  ON o.repo_id = ranked.repo_id AND o.object_id = ranked.object_id
LEFT JOIN resolution ON resolution.repo_id = o.repo_id AND resolution.name = o.name
ORDER BY ranked.depth, o.source_path, o.start_line, o.name, o.object_id
LIMIT :max_nodes;
"""


_UNIFIED_GRAPH_SQL = f"""-- @name: graph
-- @description: Bounded node and edge rows for a code graph renderer; every row retains exact provenance.
-- @multi: true
-- @params: repo (default: *), max_nodes (default: 1000), max_edges (default: 5000)

-- @query: nodes
WITH scope AS ({_UNIFIED_SCOPE_SQL})
SELECT o.object_id, o.repo_id, o.name, o.kind, o.source_path,
       o.start_line, o.end_line, o.signature, o.depth, o.container_id,
       o.provider, o.basis
FROM code_exact_objects o JOIN scope s ON s.repo_id = o.repo_id
WHERE o.provider = 'flex-exact'
ORDER BY o.repo_id, o.source_path, o.start_line, o.object_id
LIMIT :max_nodes;

-- @query: edges
WITH scope AS ({_UNIFIED_SCOPE_SQL}),
nodes AS (
    SELECT o.object_id, o.repo_id, o.source_path
    FROM code_exact_objects o JOIN scope s ON s.repo_id = o.repo_id
    WHERE o.provider = 'flex-exact'
    ORDER BY o.repo_id, o.source_path, o.start_line, o.object_id
    LIMIT :max_nodes
)
SELECT r.assertion_id, r.repo_id, r.source_object_id, r.source_path,
       r.target_object_id, r.target_path, r.target_name, r.relation_type,
       r.provider, r.basis, r.confidence, r.method, r.provider_id,
       r.properties_json
FROM code_relations r JOIN scope s ON s.repo_id = r.repo_id
WHERE r.provider = 'flex-exact'
  AND ((r.source_object_id IS NULL AND EXISTS (
           SELECT 1 FROM nodes n
           WHERE n.repo_id = r.repo_id AND n.source_path = r.source_path
       )) OR EXISTS (SELECT 1 FROM nodes n
                     WHERE n.repo_id = r.repo_id AND n.object_id = r.source_object_id))
  AND (r.target_object_id IS NULL
       OR EXISTS (SELECT 1 FROM nodes n
                  WHERE n.repo_id = r.repo_id AND n.object_id = r.target_object_id))
ORDER BY r.repo_id, r.source_path, r.source_object_id, r.relation_type, r.target_name
LIMIT :max_edges;

-- @query: summary
WITH scope AS ({_UNIFIED_SCOPE_SQL})
SELECT COUNT(DISTINCT r.repo_id) AS repositories,
       COUNT(*) AS relation_rows
FROM code_relations r JOIN scope s ON s.repo_id = r.repo_id
WHERE r.provider = 'flex-exact';
"""


_UNIFIED_PRESETS = (
    (
        "subtree",
        "Everything inside one definition, at any depth.",
        "root",
        "WITH RECURSIVE sub(id, depth) AS (SELECT id, depth FROM _edges_tree WHERE parent_id = :root "
        "UNION ALL SELECT e.id, e.depth FROM _edges_tree e JOIN sub ON e.parent_id = sub.id) "
        "SELECT o.object_id AS id, o.source_path AS source_id, o.name AS section_title, o.kind AS section_type, o.position, "
        "o.depth, o.container_id, o.content FROM sub JOIN code_objects o ON o.object_id = sub.id ORDER BY o.position",
    ),
    (
        "callers",
        "What calls a definition, and on which lines. A call SCIP linked comes first, as unique; one known by its name alone is ambiguous.",
        "symbol, repo (default: *), file (default: *), def_id (default: *)",
        _said_first(_UNIFIED_CALLERS_SQL, "caller, caller_id, caller_kind, caller_file, caller_start_line, caller_end_line, target_name, "
                    "target_id, target_file, resolution_state, candidate_count, provider, basis, method, properties_json, lines",
                    "resolution_state"),
    ),
    (
        "callees",
        "What a definition calls in its repository, and on which lines.",
        "symbol, repo (default: *), file (default: *), def_id (default: *)",
        _said_first(_UNIFIED_CALLEES_SQL, "caller, caller_id, caller_kind, caller_file, caller_start_line, caller_end_line, callee, "
                    "callee_id, callee_kind, callee_file, callee_start_line, callee_end_line, callee_signature, resolution_state, "
                    "candidate_count, provider, basis, method, properties_json, lines", "resolution_state"),
    ),
    (
        "impact",
        "Bounded incoming blast radius for a symbol or exact definition, with ambiguity and truncation reported.",
        "symbol, depth (default: 8), repo (default: *), file (default: *), def_id (default: *)",
        _said_first(_UNIFIED_IMPACT_SQL, "affected, affected_id, affected_kind, affected_file, start_line, end_line, signature, depth, "
                    "depth_limit, truncated, resolution_state, candidate_count, root_resolution_state, root_candidate_count",
                    "resolution_state"),
    ),
    (
        "map",
        "Repository orientation: bounded directory clusters, local hubs, and global hotspots.",
        "repo (default: *), max_dirs (default: 16), max_hotspots (default: 20)",
        _UNIFIED_MAP_SQL,
    ),
    (
        "skeleton",
        "Signatures and source coordinates for one file; bodies stay out of the result.",
        "file, repo (default: *), max_nodes (default: 200)",
        _UNIFIED_SKELETON_SQL,
    ),
    (
        "blast",
        "Changed-file blast radius over exact call edges; paths is a JSON array of repo-relative or absolute paths.",
        "paths, repo (default: *), depth (default: 2), max_nodes (default: 200)",
        _UNIFIED_BLAST_SQL,
    ),
    (
        "graph",
        "Bounded node and edge rows for a code graph renderer; every row retains exact provenance.",
        "repo (default: *), max_nodes (default: 1000), max_edges (default: 5000)",
        _UNIFIED_GRAPH_SQL,
    ),
)


def _install_unified_presets(db: sqlite3.Connection) -> None:
    """Install the unified orientation and repository-scoped navigation surface."""
    presets = (
        (
            "orient",
            "The canonical Flex Code contract: exact, inferred, and compiler evidence in one SQL database.",
            "",
            _UNIFIED_ORIENT_SQL,
        ),
        *_UNIFIED_PRESETS,
    )
    db.executemany(
        "INSERT OR REPLACE INTO _presets (name,description,params,sql) "
        "VALUES (?,?,?,?)",
        presets,
    )


def _insert_capability(
    db: sqlite3.Connection,
    spec: RepositorySpec,
    provider: str,
    available: bool,
    basis: str,
    signature: str | None,
    detail: str,
) -> None:
    now = datetime.now(timezone.utc).isoformat()
    db.execute(
        "INSERT OR REPLACE INTO code_capabilities "
        "(repo_id,provider,available,basis,source_signature,observed_at,detail) "
        "VALUES (?,?,?,?,?,?,?)",
        (spec.repo_id, provider, int(available), basis, signature, now, detail[:2000]),
    )
    column = {"flex-exact": "exact_available"}.get(provider)
    if column:
        db.execute(
            f"UPDATE code_repositories SET {column}=?, source_signature=?, "
            "detail=?, refreshed_at=? WHERE repo_id=?",
            (int(available), signature, detail[:2000], now, spec.repo_id),
        )


def _prepare_refresh_scope(db: sqlite3.Connection, repo_ids: set[str]) -> None:
    db.execute("CREATE TEMP TABLE IF NOT EXISTS _refresh_repos(repo_id TEXT PRIMARY KEY)")
    db.execute("DELETE FROM _refresh_repos")
    db.executemany("INSERT INTO _refresh_repos VALUES(?)", [(r,) for r in sorted(repo_ids)])
    db.execute("CREATE TEMP TABLE IF NOT EXISTS _refresh_sources(source_id TEXT PRIMARY KEY)")
    db.execute("DELETE FROM _refresh_sources")
    for (root,) in db.execute("SELECT root_path FROM code_repositories WHERE repo_id IN (SELECT repo_id FROM _refresh_repos)").fetchall():
        prefix = root.rstrip('/') + '/'
        db.execute("INSERT OR IGNORE INTO _refresh_sources SELECT source_id FROM _raw_sources WHERE source_id=? OR (source_id>=? AND source_id<?)", (root, prefix, root.rstrip('/')+'0'))


def _insert_exact_assertions(db: sqlite3.Connection, repo_ids: set[str] | None = None) -> int:
    """Expose the existing exact graph through the provider-neutral relation view."""
    inserted = 0
    if repo_ids is not None:
        _prepare_refresh_scope(db, repo_ids)
        db.execute("DELETE FROM code_relation_assertions WHERE repo_id IN (SELECT repo_id FROM _refresh_repos)")
    else:
        db.execute("DELETE FROM code_relation_assertions")
    roots = sorted(db.execute("SELECT repo_id,root_path FROM code_repositories"), key=lambda row: len(row[1]), reverse=True)
    source_repos = {}
    def owner(path):
        if path not in source_repos:
            source_repos[path] = next((rid for rid, root in roots if path == root or path.startswith(root.rstrip('/')+'/')), None)
        return source_repos[path]
    for repo_id, root in roots:
        if repo_ids is None or repo_id in repo_ids:
            inserted += _insert_calls(db, repo_id, root, owner)

    import_scope = " JOIN _refresh_sources selected ON selected.source_id=e.source_id" if repo_ids is not None else ""
    imports = db.execute("SELECT e.rowid,e.source_id,e.module,e.name FROM _edges_import e" + import_scope + " ORDER BY e.rowid")
    import_occurrences: dict[tuple[str, str], int] = {}
    for _rowid, source_path, module, name in imports:
        repo_id = owner(source_path)
        if not repo_id or (repo_ids is not None and repo_id not in repo_ids):
            continue
        target_name = module if not name else f"{module}.{name}"
        import_key = (source_path, target_name)
        occurrence = import_occurrences.get(import_key, 0)
        import_occurrences[import_key] = occurrence + 1
        # SQLite permits duplicate NULL values in the legacy import table's
        # composite key. Preserve those source occurrences instead of allowing
        # one assertion to replace another in the canonical relation table.
        provider_id = f"import:{source_path}:{target_name}:{occurrence}"
        assertion_id = f"exact:{_digest(repo_id, provider_id)}"
        db.execute(
            "INSERT OR REPLACE INTO code_relation_assertions "
            "(assertion_id,repo_id,source_object_id,source_path,target_name,"
            "relation_type,provider,basis,method,provider_id) VALUES (?,?,?,?,?,?,?,?,?,?)",
            (assertion_id, repo_id, None, source_path, target_name, "IMPORTS",
             _CODE_PROVIDER, "structural", "ast-import", provider_id),
        )
        inserted += 1
    return inserted


_REFRESH_DDL = """
CREATE TABLE IF NOT EXISTS code_repository_refresh (
    repo_id TEXT PRIMARY KEY,
    state TEXT NOT NULL,
    source_signature TEXT,
    compiler_signature TEXT,
    extractor_signature TEXT,
    attempted_at TEXT,
    succeeded_at TEXT,
    seconds REAL,
    files INTEGER,
    parsed INTEGER,
    error TEXT,
    failures INTEGER NOT NULL DEFAULT 0
);
-- What SCIP found, by name and not by line, so that an edit does not lose it before the next time it is asked.
CREATE TABLE IF NOT EXISTS _code_links (
    repo_id     TEXT NOT NULL,
    source_path TEXT NOT NULL,
    caller      TEXT NOT NULL,   -- Class.method
    name        TEXT NOT NULL,   -- as it is written there
    target_path TEXT NOT NULL,   -- '' where it is defined outside the repository
    target      TEXT NOT NULL,
    PRIMARY KEY (repo_id, source_path, caller, name, target_path, target)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS _code_linked_files (
    repo_id     TEXT NOT NULL,
    source_path TEXT NOT NULL,
    PRIMARY KEY (repo_id, source_path)
) WITHOUT ROWID;
-- Why callers may be missing: one line for each repository whose calls are not all linked.
CREATE TABLE IF NOT EXISTS code_link_gaps (
    repo_id TEXT PRIMARY KEY,
    files   INTEGER NOT NULL,     -- files with calls that no indexer read
    of      INTEGER NOT NULL,     -- files with calls
    says    TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS code_repository_links (
    repo_id          TEXT PRIMARY KEY,
    source_signature TEXT,        -- the files as they were when they were linked
    linked_at        REAL,
    seconds          REAL,
    detail           TEXT
);
"""


def _root_bounds(root: str) -> tuple[str, str, str]:
    """A root and the half-open range of every path beneath it."""
    base = root.rstrip("/")
    return base, base + "/", base + "0"


def _sources_under(db: sqlite3.Connection, root: str, table: str = "_code_source_state",
                   columns: str = "source_id") -> list[tuple]:
    base, low, high = _root_bounds(root)
    return db.execute(
        f"SELECT {columns} FROM {table} WHERE source_id=? OR (source_id>=? AND source_id<?)",
        (base, low, high)).fetchall()


def _sync_repositories(db: sqlite3.Connection, specs: list[RepositorySpec],
                       declarations: list[RepositoryDeclaration]) -> list[str]:
    """Bring the declaration and repository rows up to date without touching what
    any repository's last good build holds. Returns the repositories no longer declared."""
    declared = {spec.repo_id for spec in specs}
    declared_roots = [stored(spec.root_path) for spec in specs]
    gone = [rid for (rid,) in db.execute("SELECT repo_id FROM code_repositories")
            if rid not in declared]
    for rid in gone:
        root = db.execute("SELECT root_path FROM code_repositories WHERE repo_id=?", (rid,)).fetchone()[0]
        for (source_id,) in _sources_under(db, root, "_raw_sources"):
            # a file a still-declared root also covers stays
            if any(source_id == r or source_id.startswith(r.rstrip("/") + "/") for r in declared_roots):
                continue
            files.delete(db, source_id)
        for table in ("code_exact_objects", "code_relation_assertions", "code_capabilities",
                      "code_repository_refresh", "code_repository_links", "code_link_gaps", "_code_links", "_code_linked_files", "code_repositories"):
            db.execute(f"DELETE FROM {table} WHERE repo_id=?", (rid,))
    for spec in specs:
        # a root that moved to another repository id frees the unique root first
        db.execute("DELETE FROM code_repositories WHERE root_path=? AND repo_id<>?",
                   (stored(spec.root_path), spec.repo_id))
        db.execute(
            "INSERT INTO code_repositories (repo_id,manifest_path,root_path,exists_on_disk) "
            "VALUES (?,?,?,?) ON CONFLICT(repo_id) DO UPDATE SET "
            "manifest_path=excluded.manifest_path, root_path=excluded.root_path, "
            "exists_on_disk=excluded.exists_on_disk",
            (spec.repo_id, str(spec.manifest_path), stored(spec.root_path), int(spec.exists)))
        if not spec.exists:
            _insert_capability(db, spec, _CODE_PROVIDER, False, "structural", "missing",
                               "repository root is missing")
    db.execute("DELETE FROM code_repository_declarations")
    db.executemany(
        "INSERT INTO code_repository_declarations "
        "(declaration_id,repo_id,source_kind,source_ref,declared_path,"
        "resolved_root_path,exists_on_disk,resolution_state,admission_state,reason) "
        "VALUES (?,?,?,?,?,?,?,?,?,?)",
        [(d.declaration_id, d.repo_id, d.source_kind, d.source_ref, d.declared_path,
          stored(d.root_path), int(d.exists), d.resolution_state, d.admission_state, d.reason)
         for d in declarations])
    return gone


def _index_repository(db: sqlite3.Connection, spec: RepositorySpec, nested_roots: list[str],
                      *, force: bool) -> tuple[int, int]:
    """Index one repository's files: parse what changed, drop what vanished."""
    root = stored(spec.root_path)
    prior = {path: (size, mtime) for path, size, mtime in
             _sources_under(db, root, columns="source_id,size_bytes,mtime_ns")}
    found = {}
    for file_path in source_files(spec.root_path):
        absolute = stored(file_path.resolve())
        if absolute not in found:
            stat = file_path.stat()
            found[absolute] = (stat.st_size, stat.st_mtime_ns)
    # a path under a nested declared root belongs to that repository's build
    def nested(path: str) -> bool:
        return any(path == r or path.startswith(r.rstrip("/") + "/") for r in nested_roots)
    for path in set(prior) - set(found):
        if nested(path):
            continue
        files.delete(db, path)
    parsed = 0
    for absolute, stat in found.items():
        if force or prior.get(absolute) != stat:
            parsed += files.index(db, absolute, force=force)
    return len(found), parsed


def _named(db: sqlite3.Connection, root: str) -> dict[str, dict[str, str]]:
    """{path: {Class.method: its id}} for the definitions under a root; the second of one name is "Class.method 2"."""
    base, low, high = _root_bounds(root)
    found: dict[str, dict[str, str]] = {}
    called: dict[str, str] = {}
    times: dict[tuple, int] = {}
    for path, id_, name, container in db.execute(
            "SELECT es.source_id, t.chunk_id, t.section_title, t.container_id FROM _edges_source es "
            "JOIN _types_filesystem t ON t.chunk_id = es.chunk_id "
            "WHERE es.source_id = ? OR (es.source_id >= ? AND es.source_id < ?) ORDER BY es.source_id, t.position", (base, low, high)):
        whole = f"{called[container]}.{name}" if container in called else name
        times[(path, whole)] = times.get((path, whole), 0) + 1
        called[id_] = whole + (f" {times[(path, whole)]}" if times[(path, whole)] > 1 else "")      # as code.read names them
        found.setdefault(path, {})[called[id_]] = id_
    return found


def _note_gap(db: sqlite3.Connection, repo_id: str, calling: set[str], linked: set[str]) -> None:
    """Say in one line that a repository's calls are not all linked, and why; nothing where they are."""
    db.execute("DELETE FROM code_link_gaps WHERE repo_id = ?", (repo_id,))
    left = calling - linked
    if not left:
        return
    row = db.execute("SELECT detail FROM code_repository_links WHERE repo_id = ?", (repo_id,)).fetchone()
    why = [part for part in (row[0] if row else "").split("; ") if "not linked" in part or "not read" in part]
    others = sorted({path.rsplit(".", 1)[-1] for path in left} - scip.PYTHON - scip.SCRIPT)
    if row is None:
        why.append("they have not been linked yet")
    elif others:
        why.append(f"flex installs no indexer for {', '.join(others)}")
    said = f"calls in {repo_id} are not fully linked, so some callers may be missing: in {len(left)} of {len(calling)} files they are matched by name only"
    db.execute("INSERT INTO code_link_gaps VALUES (?,?,?,?)", (repo_id, len(left), len(calling), f"{said} ({'; '.join(why) or 'the indexer left them out'})"))


def _insert_calls(db: sqlite3.Connection, repo_id: str, root: str, owner) -> int:
    """One row for each definition a definition calls. SCIP says which one is meant (scip). Where no indexer read the
    file (name), or it could not tell (open), a call is kept by its name alone if the repository defines that name."""
    named = _named(db, root)
    who = {id_: (path, called) for path, held in named.items() for called, id_ in held.items()}
    last = lambda called: called.rsplit(".", 1)[-1].partition(" ")[0]
    names = {last(called) for held in named.values() for called in held}
    links: dict[tuple, list] = {}
    for path, caller, name, target_path, target in db.execute(
            "SELECT source_path, caller, name, target_path, target FROM _code_links WHERE repo_id = ?", (repo_id,)):
        links.setdefault((path, caller, name), []).append((target_path, target))
    linked = {path for (path,) in db.execute("SELECT source_path FROM _code_linked_files WHERE repo_id = ?", (repo_id,))}
    base, low, high = _root_bounds(root)
    rows, calling = [], set()
    for path, caller, name, lines in db.execute(
            "SELECT source_id, caller_id, name, lines FROM _code_calls WHERE source_id = ? OR (source_id >= ? AND source_id < ?)",
            (base, low, high)):
        if owner(path) != repo_id or caller not in who:
            continue
        calling.add(path)
        to = links.get((path, who[caller][1], name))
        targets = [(named[p][t], p, last(t), "scip") for p, t in to or () if t in named.get(p, ())]
        if not to and name in names:
            targets = [(None, None, name, "open" if path in linked else "name")]
        for target, target_path, called, how in targets:
            said = {"lines": json.loads(lines)} | ({"as": name} if called != name else {})
            rows.append((f"exact:{_digest(repo_id, 'call', caller, name, target)}", repo_id, caller, path, target, target_path, called,
                         _CODE_PROVIDER, "compiler" if target else "structural", how, f"call:{caller}:{name}", _json(said)))
    db.executemany(
        "INSERT OR REPLACE INTO code_relation_assertions (assertion_id,repo_id,source_object_id,source_path,target_object_id,"
        "target_path,target_name,relation_type,provider,basis,method,provider_id,properties_json) "
        "VALUES (?,?,?,?,?,?,?,'CALLS',?,?,?,?,?)", rows)
    _note_gap(db, repo_id, calling, linked)
    return len(rows)


def _links(spec: RepositorySpec) -> tuple[set[tuple], set[str], str]:
    """Ask SCIP what each call in a repository means. It can take minutes, so no transaction is open meanwhile."""
    from flex.compile import code

    paths = source_files(spec.root_path)
    refers, covered, said = scip.read(spec.root_path, paths)
    if not covered:
        return set(), set(), said
    root = stored(spec.root_path)
    read = {}
    for path in paths:
        if stored(path) in covered:
            read[stored(path)] = code.read(path.read_text(encoding="utf-8", errors="ignore"), path.suffix[1:], stored(path))
    defined = {(path, *node["at"]): (path, node["qualified"]) for path, held in read.items() for node in held["nodes"] if node["at"]}
    around = {path: sorted((n["start_line"], -n["end_line"], n["qualified"]) for n in held["nodes"] if n["at"]) for path, held in read.items()}
    links = set()
    for path, held in read.items():
        for i, name, line, column in held["calls"]:
            if (path, line, column) not in refers:
                continue
            to = refers[(path, line, column)]
            where = to and defined.get(to)
            if to and not where and to[0].startswith(root + "/"):        # a constructor stands for its class
                inside = [q for start, end, q in around.get(to[0], ()) if start <= to[1] <= -end]
                where = (to[0], inside[-1]) if inside and inside[-1].rsplit(".", 1)[-1].partition(" ")[0] == name else None
                if where is None:
                    continue
            links.add((path, held["nodes"][i]["qualified"], name, *(where or ("", ""))))
    return links, covered, said


def links_due(db: sqlite3.Connection, plan: dict, *, now: bool = False) -> list[RepositorySpec]:
    """The repositories whose calls should be linked again: changed since they last were, and not too soon after.
    An indexer reads a whole repository each time, so it rests ten times as long as it worked, ten minutes at least."""
    try:
        last = {rid: row for rid, *row in db.execute("SELECT repo_id, source_signature, linked_at, seconds FROM code_repository_links")}
    except sqlite3.OperationalError:
        last = {}
    due = []
    for spec in plan["inventory"].repositories:
        signature, at, seconds = last.get(spec.repo_id, (None, 0, 0))
        if spec.exists and signature != _link_signature(plan, spec) and (now or time.time() >= at + max(600, 10 * seconds)):
            due.append(spec)
    return due


def _link_signature(plan: dict, spec: RepositorySpec) -> str:
    return _digest(plan["signatures"][spec.repo_id], *scip.PACKAGES, bool(scip._program("scip-python")))


def _link(db: sqlite3.Connection, plan: dict, spec: RepositorySpec) -> None:
    began = time.monotonic()
    links, covered, said = _links(spec)
    db.execute("BEGIN IMMEDIATE")
    try:
        seconds = round(time.monotonic() - began, 1)
        db.execute("INSERT OR REPLACE INTO code_repository_links VALUES (?,?,?,?,?)",
                   (spec.repo_id, _link_signature(plan, spec), time.time(), seconds, said))
        if covered or not db.execute("SELECT 1 FROM _code_linked_files WHERE repo_id = ?", (spec.repo_id,)).fetchone():
            db.execute("DELETE FROM _code_links WHERE repo_id = ?", (spec.repo_id,))
            db.execute("DELETE FROM _code_linked_files WHERE repo_id = ?", (spec.repo_id,))
            db.executemany("INSERT OR IGNORE INTO _code_links VALUES (?,?,?,?,?,?)", ((spec.repo_id, *link) for link in links))
            db.executemany("INSERT INTO _code_linked_files VALUES (?,?)", ((spec.repo_id, path) for path in covered))
        _insert_exact_assertions(db, {spec.repo_id})
        db.execute("COMMIT")
    except BaseException:
        db.execute("ROLLBACK")
        raise
    print(f"[flex-code] {spec.repo_id}: {said or 'nothing to link'} {seconds:.0f}s", flush=True)


def refresh_in_place(places_root: str | Path | None, db_path: str | Path, *, plan: dict | None = None,
                     only: set[str] | None = None, budget_s: float | None = None, link_now: bool = False) -> dict:
    """Refresh the live Flex Code cell one repository at a time.

    Each repository is indexed and committed in its own transaction, so readers
    keep its last good build until the new one commits, and a failure rolls back
    that repository alone and is recorded in code_repository_refresh. Work stops
    between repositories once budget_s is spent; the next refresh carries on.
    ``only`` limits the refresh to those repository ids.

    Definitions come first. Then SCIP links the calls of the repositories that are due, or with ``link_now`` of
    every one that changed."""
    places = declarations_root(places_root)
    output = Path(db_path).expanduser().resolve()
    plan = plan or source_plan(places, repository_paths(output))
    inventory = plan["inventory"]
    specs = list(inventory.repositories)
    if not specs:
        raise ValueError(f"no intentional code repository declarations under {places}")
    started = time.monotonic()
    now = lambda: datetime.now(timezone.utc).isoformat()
    db = sqlite3.connect(output, isolation_level=None, timeout=60)
    results = {"refreshed": [], "failed": {}, "current": 0, "deferred": [], "removed": []}
    try:
        db.execute("PRAGMA journal_mode=WAL")
        _install_unified_schema(db)      # runs scripts, which commit on their own
        db.execute("BEGIN IMMEDIATE")
        results["removed"] = _sync_repositories(db, specs, list(inventory.declarations))
        db.execute("COMMIT")
        built = {rid: (sig, comp, ext) for rid, sig, comp, ext in db.execute(
            "SELECT repo_id,source_signature,compiler_signature,extractor_signature "
            "FROM code_repository_refresh WHERE state='ok'")}
        roots = [stored(s.root_path) for s in specs if s.exists]
        for spec in specs:
            rid = spec.repo_id
            if not spec.exists or (only is not None and rid not in only):
                continue
            want = (plan["signatures"][rid], plan["compiler_signature"], plan["extractor_signature"])
            if only is None and built.get(rid) == want:
                results["current"] += 1
                continue
            if budget_s is not None and time.monotonic() - started > budget_s:
                results["deferred"].append(rid)
                continue
            force = rid in built and built[rid][2] != plan["extractor_signature"]
            nested_roots = [r for r in roots if r != stored(spec.root_path)
                            and r.startswith(stored(spec.root_path).rstrip("/") + "/")]
            t0 = time.monotonic()
            try:
                db.execute("BEGIN IMMEDIATE")
                files, parsed = _index_repository(db, spec, nested_roots, force=force)
                _insert_capability(db, spec, _CODE_PROVIDER, files > 0, "structural",
                                   want[0], f"{files} exact indexed source files" if files else
                                   "no files supported by the exact structural compiler")
                _insert_exact_assertions(db, {rid})
                _materialize_exact_objects(db, {rid})
                db.execute(
                    "INSERT OR REPLACE INTO code_repository_refresh (repo_id,state,source_signature,"
                    "compiler_signature,extractor_signature,attempted_at,succeeded_at,seconds,files,"
                    "parsed,error,failures) VALUES (?,?,?,?,?,?,?,?,?,?,NULL,0)",
                    (rid, "ok", *want, now(), now(), round(time.monotonic() - t0, 1), files, parsed))
                db.execute("COMMIT")
                results["refreshed"].append(rid)
                print(f"[flex-code] {rid}: files={files} parsed={parsed} "
                      f"{time.monotonic() - t0:.0f}s", flush=True)
            except Exception as exc:
                if db.in_transaction:
                    db.execute("ROLLBACK")
                results["failed"][rid] = repr(exc)[:500]
                db.execute(
                    "INSERT INTO code_repository_refresh (repo_id,state,attempted_at,error,failures) "
                    "VALUES (?,?,?,?,1) ON CONFLICT(repo_id) DO UPDATE SET state='failed', "
                    "attempted_at=excluded.attempted_at, error=excluded.error, failures=failures+1",
                    (rid, "failed", now(), repr(exc)[:2000]))
                print(f"[flex-code] {rid}: FAILED {exc!r}"[:400], flush=True)
        complete = only is None and not results["failed"] and not results["deferred"]
        db.execute("BEGIN IMMEDIATE")
        from flex.core import set_meta
        set_meta(db, "manifest_root", str(places or ""))
        set_meta(db, "manifest_signature", plan["manifest_signature"])
        set_meta(db, "refreshed_at", now())
        set_meta(db, "cell_type", UNIFIED_CELL_TYPE)
        set_meta(db, "description", "Flex Code — the code of the repositories you name")
        set_meta(db, "projection_version", PROJECTION_VERSION)
        set_meta(db, "code_surface_version", PROJECTION_VERSION)
        set_meta(db, "repository_paths", json.dumps(plan["paths"]))
        set_meta(db, "providers", json.dumps([_CODE_PROVIDER]))
        # what the watcher watches: the folder of declarations and every repository
        set_meta(db, "selections", json.dumps(([str(places)] if places else []) + [str(s.root_path) for s in specs if s.exists]))
        if complete:
            set_meta(db, "projection_signature", plan["projection_signature"])
            set_meta(db, "compiled_at", now())
            set_meta(db, "incremental_compiler_signature", plan["compiler_signature"])
            set_meta(db, "incremental_extractor_signature", plan["extractor_signature"])
        if db.in_transaction:            # the metadata surface may commit on its own
            db.execute("COMMIT")
        _install_unified_presets(db)
        if db.in_transaction:
            db.execute("COMMIT")
        for spec in links_due(db, plan, now=link_now):
            if budget_s is not None and time.monotonic() - started > budget_s:
                break
            if spec.repo_id not in results["failed"] and spec.repo_id not in results["deferred"] and (only is None or spec.repo_id in only):
                _link(db, plan, spec)
    finally:
        db.close()
    return inspect_unified(output) | {
        "manifest_root": str(places or ""),
        "projection_signature": plan["projection_signature"],
        "complete": complete,
        "repositories_refreshed": len(results["refreshed"]),
        "repositories_current": results["current"],
        "repositories_failed": results["failed"],
        "repositories_deferred": results["deferred"],
        "repositories_removed": results["removed"],
    }


def build_unified(places_root: str | Path | None, db_path: str | Path, *, plan: dict | None = None, link_now: bool = True) -> dict:
    """Make the database, or bring it up to date. There is one way to do both: a repository at a time, in place."""
    from flex.sdk import create

    from .refresh import _refresh_lock

    output = Path(db_path).expanduser().resolve()
    with _refresh_lock(output):
        if not output.exists():
            create(UNIFIED_CELL_NAME, "Flex Code — the code of the repositories you name", cell_type=UNIFIED_CELL_TYPE,
                   schema=files.SCHEMA, db_path=output).close()
        result = refresh_in_place(places_root, output, plan=plan, link_now=link_now)
    if result["repositories_failed"]:
        raise RuntimeError(f"flex-code: {result['repositories_failed']}")
    return result


def inspect_unified(path: str | Path) -> dict:
    with closing(sqlite3.connect(f"file:{Path(path).resolve()}?mode=ro", uri=True)) as db:
        return {
            "repositories": db.execute("SELECT count(*) FROM code_repositories").fetchone()[0],
            "declarations": db.execute(
                "SELECT count(*) FROM code_repository_declarations"
            ).fetchone()[0],
            "objects": db.execute("SELECT count(*) FROM code_objects").fetchone()[0],
            "relations": db.execute("SELECT count(*) FROM code_relations").fetchone()[0],
            "providers": db.execute(
                "SELECT provider, count(*) FROM code_relations GROUP BY provider"
            ).fetchall(),
            "capabilities": db.execute(
                "SELECT provider, sum(available) FROM code_capabilities GROUP BY provider"
            ).fetchall(),
        }
