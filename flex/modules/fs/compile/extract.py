"""Pure file extraction for the mixed filesystem compiler."""

from __future__ import annotations

import base64
import hashlib
import json
import math
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path

from flex.modules.fs.compile.walker import FileEntry


@dataclass(frozen=True)
class ExtractedChunk:
    id: str
    content: str
    chunk_kind: str
    section_title: str | None
    section_type: str | None
    position: int
    depth: int
    container_id: str | None
    content_hash: str
    language: str | None


@dataclass(frozen=True)
class ExtractedSymbol:
    name: str
    def_id: str
    kind: str | None = None


@dataclass(frozen=True)
class ExtractedCall:
    caller_id: str
    callee_name: str


@dataclass(frozen=True)
class ExtractedField:
    chunk_id: str
    key: str
    value: str


@dataclass(frozen=True)
class ExtractedFrontmatter:
    key: str
    value: str
    position: int


@dataclass(frozen=True)
class MarkdownMetadata:
    folder: str
    tags: tuple[str, ...]
    aliases: tuple[str, ...]
    note_created: str | None
    file_modified: str


@dataclass(frozen=True)
class ExtractionResult:
    source_id: str
    source_path: str
    title: str
    file_kind: str
    status: str
    extraction_state: str
    content_hash: str
    size_bytes: int
    mtime_ns: int
    chunks: tuple[ExtractedChunk, ...] = ()
    symbols: tuple[ExtractedSymbol, ...] = ()
    calls: tuple[ExtractedCall, ...] = ()
    imports: tuple[tuple[str, str | None], ...] = ()
    markdown: MarkdownMetadata | None = None
    fields: tuple[ExtractedField, ...] = ()
    frontmatter: tuple[ExtractedFrontmatter, ...] = ()
    wikilinks: tuple[str, ...] = ()
    links: tuple = ()                 # ordinary Markdown links, each with its section's position
    page_title: str | None = None
    error: str | None = None


def _chunk(source_id: str, content: str, position: int, *, chunk_kind: str,
           title: str | None = None, section_type: str | None = None,
           depth: int = 0, parent: str | None = None,
           language: str | None = None) -> ExtractedChunk:
    from flex.sdk import _make_chunk_id
    cid = _make_chunk_id(source_id, position, content)
    return ExtractedChunk(
        id=cid, content=content, chunk_kind=chunk_kind, section_title=title,
        section_type=section_type, position=position, depth=depth,
        container_id=parent, content_hash=hashlib.sha256(content.encode()).hexdigest(),
        language=language,
    )


def _jsonable(value):
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    if isinstance(value, bytes):
        return {"$bytes_base64": base64.b64encode(value).decode("ascii")}
    if isinstance(value, float) and not math.isfinite(value):
        return {"$float": str(value).lower()}
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    if isinstance(value, dict):
        return {str(key): _jsonable(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_jsonable(item) for item in value]
    if isinstance(value, (set, frozenset)):
        items = [_jsonable(item) for item in value]
        return sorted(
            items,
            key=lambda item: json.dumps(
                item, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
                allow_nan=False,
            ),
        )
    raise TypeError(f"unsupported frontmatter value: {type(value).__name__}")


def _frontmatter_rows(frontmatter: dict) -> tuple[ExtractedFrontmatter, ...]:
    """Preserve every top-level YAML field as canonical, valid JSON.

    Scalars and mappings use position ``-1``.  Sequence members use their
    zero-based position so order is relationally queryable.  Empty sequences
    use the reserved ``-2`` position, preserving the distinction between an
    absent field, an empty list, and a singleton list whose member is itself
    an empty list.
    """
    rows: list[ExtractedFrontmatter] = []
    for raw_key, raw_value in frontmatter.items():
        key = str(raw_key)
        if isinstance(raw_value, list):
            values = enumerate(raw_value) if raw_value else [(-2, [])]
        else:
            values = [(-1, raw_value)]
        for position, value in values:
            rows.append(ExtractedFrontmatter(
                key=key,
                value=json.dumps(
                    _jsonable(value), ensure_ascii=False, sort_keys=True,
                    separators=(",", ":"), allow_nan=False,
                ),
                position=position,
            ))
    return tuple(rows)


def _markdown(entry: FileEntry, text: str, digest: str) -> ExtractionResult:
    from flex.modules.markdown.compile.chunker import chunk_markdown, compute_char_offsets
    from flex.modules.markdown.compile.dataview import extract_dataview_fields
    from flex.modules.markdown.compile.frontmatter import (
        extract_aliases, extract_created_date, extract_tags, parse_frontmatter,
    )
    from flex.modules.markdown.compile.tags import extract_inline_tags, merge_tags
    from flex.modules.markdown.compile.wikilinks import extract_raw_wikilinks
    from flex.modules.wiki.links import extract_links, page_title, sections_of

    fm, body = parse_frontmatter(text)
    parsed = chunk_markdown(body, entry.path.stem)
    compute_char_offsets(text, parsed)
    # The file begins with its front matter, so its first chunk does too: a field
    # such as a skill's description is then embedded and full-text searched with the
    # text that follows it. Parsed fields stay in _fields_frontmatter as before; the
    # block is not given to the chunker, where a YAML line before "---" would read
    # as a heading, and not to dataview, whose inline fields come from raw_content.
    block = text[:len(text) - len(body)].strip() if body and text.endswith(body) else ""
    if fm and block and parsed:
        parsed[0].content = f"{block}\n{parsed[0].content}"
    chunks = []
    parent_at_depth: dict[int, str] = {}
    fields = []
    for pos, part in enumerate(parsed):
        depth = int(part.heading_depth or 0)
        shallower = [known for known in parent_at_depth if known < depth]
        parent = parent_at_depth[max(shallower)] if shallower else None
        kind = "full_note" if len(parsed) == 1 else (
            "preamble" if depth == 0 and not part.section_title else "section"
        )
        item = _chunk(
            entry.source_id, part.content, pos, chunk_kind=kind,
            title=part.section_title, section_type="markdown", depth=depth,
            parent=parent, language="markdown",
        )
        chunks.append(item)
        if depth > 0:
            parent_at_depth[depth] = item.id
            for old_depth in [d for d in parent_at_depth if d > depth]:
                del parent_at_depth[old_depth]
        fields.extend(
            ExtractedField(item.id, key, value)
            for key, value in extract_dataview_fields(part.raw_content)
        )
    merged_tags = merge_tags(extract_tags(fm), extract_inline_tags(body))
    tags = tuple(tag for tag in merged_tags.split(",") if tag)
    aliases = extract_aliases(fm)
    meta = MarkdownMetadata(
        folder=Path(entry.rel_path).parent.as_posix() if "/" in entry.rel_path else "",
        tags=tags, aliases=tuple(aliases), note_created=extract_created_date(fm),
        file_modified=datetime.fromtimestamp(
            entry.mtime_ns / 1_000_000_000, tz=timezone.utc
        ).isoformat(),
    )
    return ExtractionResult(
        entry.source_id, str(entry.path), entry.path.stem, "markdown", "indexed", "ok",
        digest, entry.size_bytes, entry.mtime_ns, tuple(chunks), markdown=meta,
        fields=tuple(fields), frontmatter=_frontmatter_rows(fm),
        wikilinks=tuple(extract_raw_wikilinks(body)),
        links=tuple(sections_of(extract_links(body, entry.source_id, entry.root), parsed)),
        page_title=page_title(fm, body, entry.path.stem),
    )


def _code(entry: FileEntry, text: str, digest: str) -> ExtractionResult:
    from flex.compile import code

    ext = entry.path.suffix.lower().lstrip(".")
    said = code.read(text, ext, entry.source_id)
    nodes = said["nodes"]
    chunks = tuple(
        _chunk(
            entry.source_id, node["content"], pos, chunk_kind="code", title=node["section_title"], section_type="code",
            depth=node["depth"], parent=node["container_id"], language=ext,
        )
        for pos, node in enumerate(nodes)
    )
    return ExtractionResult(
        entry.source_id, str(entry.path), entry.path.name, "code", "indexed",
        "ok" if said["whole"] else "degraded", digest, entry.size_bytes, entry.mtime_ns, chunks,
        tuple(ExtractedSymbol(node["section_title"], node["id"]) for node in nodes if node["section_type"] != "module"),
        tuple(ExtractedCall(nodes[i]["id"], name) for i, name, _line, _column in said["calls"]),
        tuple(said["imports"]),
    )


def _sql(entry: FileEntry, text: str, digest: str) -> ExtractionResult:
    """One chunk per `-- @query: name` block (multi-query presets), else one per file.

    Lines before the first block (the preset's @name/@description/@params
    header) belong to the first chunk, so each chunk reads on its own.
    """
    lines = text.splitlines(keepends=True)
    starts = [i for i, line in enumerate(lines) if line.lstrip().startswith("-- @query:")]
    if len(starts) < 2:
        blocks = [(entry.path.name, text)]
    else:
        bounds = [0, *starts[1:], len(lines)]
        blocks = []
        for n, (a, b) in enumerate(zip(bounds, bounds[1:])):
            name = lines[starts[n]].split("-- @query:", 1)[1].strip() or entry.path.name
            blocks.append((f"{entry.path.name} > {name}", "".join(lines[a:b])))
    chunks = tuple(
        _chunk(entry.source_id, body, position, chunk_kind="sql", title=title,
               section_type="sql", language="sql")
        for position, (title, body) in enumerate(blocks) if body.strip()
    )
    return ExtractionResult(
        entry.source_id, str(entry.path), entry.path.name, "sql", "indexed", "ok",
        digest, entry.size_bytes, entry.mtime_ns, chunks,
    )


def extract_file(entry: FileEntry) -> ExtractionResult:
    """Extract one discovered file without touching SQLite or embedding state."""
    try:
        raw = entry.path.read_bytes()
    except OSError as exc:
        return ExtractionResult(
            entry.source_id, str(entry.path), entry.path.name, entry.file_kind, "failed",
            "failed", "", entry.size_bytes, entry.mtime_ns, error=str(exc),
        )
    digest = hashlib.sha256(raw).hexdigest()
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        return ExtractionResult(
            entry.source_id, str(entry.path), entry.path.name, entry.file_kind, "failed",
            "failed", digest, entry.size_bytes, entry.mtime_ns, error=str(exc),
        )
    if not text.strip():
        return ExtractionResult(
            entry.source_id, str(entry.path), entry.path.name, entry.file_kind, "empty", "ok",
            digest, entry.size_bytes, entry.mtime_ns,
        )
    if entry.file_kind == "markdown":
        return _markdown(entry, text, digest)
    if entry.file_kind == "code":
        return _code(entry, text, digest)
    if entry.file_kind == "sql":
        return _sql(entry, text, digest)
    chunk = _chunk(
        entry.source_id, text, 0, chunk_kind="text", title=entry.path.name,
        section_type="text", language=entry.path.suffix.lower().lstrip(".") or None,
    )
    return ExtractionResult(
        entry.source_id, str(entry.path), entry.path.name, "text", "indexed", "ok",
        digest, entry.size_bytes, entry.mtime_ns, (chunk,),
    )
