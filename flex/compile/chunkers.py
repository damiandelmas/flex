"""Language-routed file body chunking.

Splits file content at semantic boundaries by language:
  .md       → split_sections() (## headers)
  .py       → ast.parse() (functions, classes)
  .js/.jsx  → tree-sitter (functions, classes, arrow fns, exports)
  .ts/.tsx  → tree-sitter (functions, classes, interfaces, type aliases)
  else      → whole file as one chunk

Each chunker returns list of {'content': str, 'title': str, 'position': int}.
"""

import ast

from flex.compile.markdown import split_sections

# File bodies are indexed whole: no size floor and no ceiling. A ceiling is a
# declared value on the job, unlimited unless set: FLEX_FILE_BODY_MAX_CHARS.
# (The names stay for callers; MIN is 0 because a short body is still evidence.)
import os

MIN_BODY_SIZE = 0


def max_body_size() -> int | None:
    """The declared ceiling on indexed file body length, or None (unlimited)."""
    from flex import limits
    return limits.declared("FLEX_FILE_BODY_MAX_CHARS")


MAX_BODY_SIZE = None


def chunk_file_body(content: str, file_path: str) -> list[dict]:
    """Route file content to the appropriate chunker by extension."""
    ext = file_path.rsplit('.', 1)[-1].lower() if '.' in file_path else ''

    if ext == 'md':
        return _chunk_markdown(content)
    elif ext == 'py':
        return _chunk_python(content, file_path)
    elif ext in ('js', 'jsx', 'ts', 'tsx'):
        return _chunk_treesitter(content, file_path, ext)
    else:
        return _chunk_whole(content, file_path)


def _chunk_markdown(content: str) -> list[dict]:
    """Split on ## headers via existing split_sections()."""
    sections = split_sections(content, level=2)
    if not sections:
        return [{'content': content, 'title': '', 'position': 0}]
    return [{'content': body, 'title': title, 'position': pos}
            for title, body, pos in sections]


def _chunk_python(source: str, path: str) -> list[dict]:
    """Split at function/class boundaries via stdlib ast."""
    try:
        tree = ast.parse(source)
    except SyntaxError:
        return _chunk_whole(source, path)

    chunks = []
    lines = source.splitlines()
    pos = 0

    for node in ast.iter_child_nodes(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            body = '\n'.join(lines[node.lineno - 1: node.end_lineno])
            chunks.append({
                'content': body,
                'title': node.name,
                'position': pos,
            })
            pos += 1

    if not chunks:
        return _chunk_whole(source, path)
    return chunks


# ─── Tree-sitter JS/TS chunking ────────────────────────────────

# Node types that represent top-level declarations worth splitting on
_JS_CHUNK_TYPES = {
    'function_declaration', 'class_declaration', 'lexical_declaration',
    'export_statement', 'variable_declaration', 'method_definition',
}
_TS_CHUNK_TYPES = _JS_CHUNK_TYPES | {
    'interface_declaration', 'type_alias_declaration', 'enum_declaration',
}

# Map extension to (grammar loader, chunk types)
_TS_LANGS = {}  # lazy-loaded


def _get_ts_lang(ext: str):
    """Lazy-load tree-sitter language for an extension."""
    if ext not in _TS_LANGS:
        try:
            from tree_sitter import Language, Parser
            if ext in ('js', 'jsx'):
                import tree_sitter_javascript as tsjs
                lang = Language(tsjs.language())
                _TS_LANGS[ext] = (Parser(lang), _JS_CHUNK_TYPES)
            elif ext == 'tsx':
                import tree_sitter_typescript as tsts
                lang = Language(tsts.language_tsx())
                _TS_LANGS[ext] = (Parser(lang), _TS_CHUNK_TYPES)
            else:  # ts
                import tree_sitter_typescript as tsts
                lang = Language(tsts.language_typescript())
                _TS_LANGS[ext] = (Parser(lang), _TS_CHUNK_TYPES)
        except ImportError:
            _TS_LANGS[ext] = (None, set())
    return _TS_LANGS[ext]


def _extract_name(node) -> str:
    """Extract the declaration name from a tree-sitter node."""
    # Direct name child (function_declaration, class_declaration, etc.)
    for child in node.children:
        if child.type == 'identifier':
            return child.text.decode('utf-8', errors='replace')
        if child.type == 'type_identifier':
            return child.text.decode('utf-8', errors='replace')
    # export_statement wraps a declaration — recurse
    if node.type == 'export_statement':
        for child in node.children:
            if child.type in (_JS_CHUNK_TYPES | _TS_CHUNK_TYPES):
                return _extract_name(child)
    # lexical_declaration → first variable_declarator → name
    if node.type in ('lexical_declaration', 'variable_declaration'):
        for child in node.children:
            if child.type == 'variable_declarator':
                for gc in child.children:
                    if gc.type == 'identifier':
                        return gc.text.decode('utf-8', errors='replace')
    return ''


def _chunk_treesitter(content: str, path: str, ext: str) -> list[dict]:
    """Split JS/TS at function/class/interface boundaries via tree-sitter."""
    parser, chunk_types = _get_ts_lang(ext)
    if parser is None:
        return _chunk_whole(content, path)

    try:
        tree = parser.parse(content.encode('utf-8'))
    except Exception:
        return _chunk_whole(content, path)

    chunks = []
    lines = content.splitlines()
    pos = 0

    for node in tree.root_node.children:
        if node.type not in chunk_types:
            continue
        start_row = node.start_point[0]
        end_row = node.end_point[0]
        body = '\n'.join(lines[start_row:end_row + 1])
        if len(body.strip()) < 20:
            continue
        name = _extract_name(node)
        chunks.append({
            'content': body,
            'title': name,
            'position': pos,
        })
        pos += 1

    if not chunks:
        return _chunk_whole(content, path)
    return chunks


def _chunk_whole(content: str, path: str) -> list[dict]:
    """Embed whole file as one chunk."""
    return [{'content': content, 'title': '', 'position': 0}]


# ─── Instant-parity code-containment tree (shared home for instant/install.py
# and the markdown chunk_resolver kernel — both build the SAME node shape:
# {id, content, section_title, position, depth, container_id[, _calls]}) ──────

def _flat_nodes(abs_path: str, text: str) -> list[dict]:
    """Depth-1 flat nodes under root, via chunk_file_body — the shared fallback
    for the code-tree builders below (def-less file, parse failure, no grammar)."""
    from flex.sdk import _make_chunk_id

    nodes = []
    for i, part in enumerate(chunk_file_body(text, abs_path)):
        body = part.get("content") or part.get("body") or text
        nodes.append({"id": _make_chunk_id(abs_path, i, body), "content": body,
                      "section_title": part.get("title", "") or "",
                      "position": part.get("position", i), "depth": 1,
                      "container_id": abs_path})
    return nodes


def _trim_blank_lines(text: str) -> str:
    """Drop leading and trailing blank lines, keeping the first line's indentation."""
    lines = text.splitlines()
    while lines and not lines[0].strip():
        lines.pop(0)
    while lines and not lines[-1].strip():
        lines.pop()
    return "\n".join(lines).rstrip()


def _join_own(head: str, later: list[str]) -> str:
    """A container's own text: the stretch before its first child, then each later
    stretch of its own text in source order, one blank line between stretches.
    With no later stretch the result is the head unchanged."""
    return "\n\n".join(part for part in [head, *later] if part)


def _build_code_tree(abs_path: str, text: str) -> list[dict]:
    """Python AST tree: module ⊃ class ⊃ method/function, span-based.

    A node's content is its OWN text: every line of its span that is not inside
    one of its children, in source order. The children's lines are left out and
    each stretch between or after them is kept, so a class node does not duplicate
    its methods' text and no line of the span is dropped. Decorators belong to the
    def they decorate; a comment above a def belongs to the container.
    The '(module)' node holds every module-level line: the text before the first
    def, between defs and after the last. Falls back to flat chunking on a
    SyntaxError or a def-less file."""
    import ast as _ast
    from flex.sdk import _make_chunk_id

    try:
        tree = _ast.parse(text)
    except SyntaxError:
        return _flat_nodes(abs_path, text)
    lines = text.splitlines()
    DEF = (_ast.FunctionDef, _ast.AsyncFunctionDef, _ast.ClassDef)
    top_defs = [n for n in _ast.iter_child_nodes(tree) if isinstance(n, DEF)]
    if not top_defs:
        return _flat_nodes(abs_path, text)

    nodes: list[dict] = []

    def _own_call_names(node):
        """Bare-function calls (`foo()`) in node's own scope, pruning nested
        def subtrees. Attribute calls (`x.method()`) are not collected."""
        prune = {id(c) for c in _ast.iter_child_nodes(node) if isinstance(c, DEF)}
        names = []

        def _rec(n):
            for child in _ast.iter_child_nodes(n):
                if id(child) in prune:
                    continue
                if isinstance(child, _ast.Call) and isinstance(child.func, _ast.Name):
                    names.append(child.func.id)
                _rec(child)
        _rec(node)
        return names

    def _def_start(n):
        # py3.8+: FunctionDef/ClassDef.lineno is the `def`/`class` line, NOT the
        # `@decorator` lines above it. Start the span at the earliest decorator so
        # decorator text belongs to its owning node instead of an unassigned gap.
        return min([d.lineno for d in getattr(n, 'decorator_list', [])] + [n.lineno])

    def _inline_header(line):
        """Return a one-line Python declaration without its inline body."""
        import io as _io
        import tokenize as _tokenize

        try:
            indent = len(line) - len(line.lstrip())
            code = line[indent:]
            depth = 0
            for token in _tokenize.generate_tokens(_io.StringIO(code).readline):
                if token.type != _tokenize.OP:
                    continue
                if token.string in "([{":
                    depth += 1
                elif token.string in ")]}":
                    depth = max(0, depth - 1)
                elif token.string == ":" and depth == 0:
                    return line[:indent + token.end[1]].rstrip()
        except (IndentationError, _tokenize.TokenError):
            pass
        return line.rstrip()

    def _signature(node):
        start = node.lineno - 1
        body = getattr(node, "body", ()) or ()
        if body:
            first = body[0]
            first_line = min(
                _def_start(first) if isinstance(first, DEF) else first.lineno,
                node.end_lineno or node.lineno,
            ) - 1
            if first_line > start:
                return "\n".join(lines[start:first_line]).strip()
        return _inline_header(lines[start])

    def _later_own(kids, last_line):
        """The container's own lines after its first child: the stretches between
        children and after the last one, up to last_line (1-based, inclusive).
        Returns (first_line, last_line, text) per non-blank stretch."""
        out = []
        cursor = kids[0].end_lineno or kids[0].lineno
        for kid in kids[1:] + [None]:
            stop = (_def_start(kid) - 1) if kid is not None else last_line
            first, last = cursor, stop
            while first < last and not lines[first].strip():
                first += 1
            while last > first and not lines[last - 1].strip():
                last -= 1
            if last > first:
                out.append((first + 1, last, "\n".join(lines[first:last]).rstrip()))
            if kid is not None:
                cursor = max(cursor, kid.end_lineno or kid.lineno)
        return out

    def _emit(node, depth, parent_id, parent_kind=None):
        kids = [c for c in _ast.iter_child_nodes(node) if isinstance(c, DEF)]
        start_line = _def_start(node)
        start = start_line - 1
        end_line = node.end_lineno or node.lineno
        if kids:
            head = "\n".join(lines[start:_def_start(kids[0]) - 1]).rstrip()
            own = _join_own(head, [t for _, _, t in _later_own(kids, end_line)])
        else:
            own = "\n".join(lines[start:end_line]).rstrip()
        own = own or "\n".join(lines[start:end_line])
        cid = _make_chunk_id(abs_path, len(nodes), own)
        kind = "class" if isinstance(node, _ast.ClassDef) else \
            ("method" if parent_kind == "class" else "function")
        nodes.append({"id": cid, "content": own, "section_title": node.name,
                      "section_type": kind, "signature": _signature(node),
                      "start_line": start_line, "end_line": end_line,
                      "position": len(nodes), "depth": depth, "container_id": parent_id,
                      "_calls": _own_call_names(node)})
        for c in kids:
            _emit(c, depth + 1, cid, kind)

    preamble_end = _def_start(top_defs[0]) - 1
    preamble = "\n".join(lines[:preamble_end]).strip()
    later = _later_own(top_defs, len(lines))
    module_text = _join_own(preamble, [t for _, _, t in later])
    if module_text:
        # The line range stays the text before the first def when there is any.
        # A file that starts with a def and has module-level code later gets a
        # module node spanning that later code.
        nodes.append({"id": _make_chunk_id(abs_path, len(nodes), module_text),
                      "content": module_text, "section_title": "(module)",
                      "section_type": "module", "signature": "(module)",
                      "start_line": 1 if preamble else later[0][0],
                      "end_line": preamble_end if preamble else later[-1][1],
                      "position": len(nodes), "depth": 1, "container_id": abs_path})
    for node in top_defs:
        _emit(node, 1, abs_path)
    return nodes


_TS_EXTS = {"ts", "tsx", "js", "jsx", "mjs", "cjs"}


def _ts_language(ext):
    """tree-sitter Language for a JS/TS-family extension (None if grammars unavailable)."""
    try:
        from tree_sitter import Language
        if ext == "ts":
            import tree_sitter_typescript as _t
            return Language(_t.language_typescript())
        if ext == "tsx":
            import tree_sitter_typescript as _t
            return Language(_t.language_tsx())
        import tree_sitter_javascript as _j  # js/jsx/mjs/cjs (the JS grammar handles JSX)
        return Language(_j.language())
    except Exception:
        return None


def _build_code_tree_ts(abs_path: str, text: str, ext: str) -> list[dict]:
    """tree-sitter tree for JS/TS: module ⊃ class ⊃ method/fn ⊃ nested fn, span-based.

    Mirrors the Python `_build_code_tree`. A node's content is its own text: its
    span with each nested def's span cut out, the remaining stretches kept in
    source order. A stretch that holds only whitespace and closing or separating
    punctuation (`}`, `)`, `;`, `,`) is not kept. Decorators and `export` belong
    to the def they precede; a comment above a def belongs to the container.
    The '(module)' node holds the top-level text before, between and after defs.
    Calls are collected per def's own scope: bare `foo()` and
    `this.m()`/`super.m()`. Other member calls (`obj.m()`) are not collected.
    Falls back to flat on a parse failure or a def-less file. The flat chunks of a
    def-less file are whole top-level declarations; the lines they leave out
    (imports, statements, short declarations) go to one more node, titled
    '(module)', placed last so the chunks keep their ids."""
    import re as _re
    from collections import Counter as _Counter
    from flex.sdk import _make_chunk_id

    def _whole():
        return [{"id": _make_chunk_id(abs_path, 0, text), "content": text,
                 "section_title": "", "position": 0, "depth": 1,
                 "container_id": abs_path}]

    def _flat_complete():
        flat = _flat_nodes(abs_path, text)
        if len(flat) == 1 and flat[0]["content"] == text:
            return flat
        # Each flat chunk is a run of whole source lines, in source order.
        source_lines = text.splitlines()
        taken = [False] * len(source_lines)
        cursor = 0
        for node in flat:
            chunk_lines = node["content"].splitlines()
            width = len(chunk_lines)
            at = next((i for i in range(cursor, len(source_lines) - width + 1)
                       if source_lines[i:i + width] == chunk_lines), None)
            if at is None or not width:
                return _whole()
            taken[at:at + width] = [True] * width
            cursor = at + width
        stretches, current = [], []
        for line, used in zip(source_lines, taken):
            if used:
                if current:
                    stretches.append(current)
                current = []
            else:
                current.append(line)
        if current:
            stretches.append(current)
        rest = _join_own("", [_trim_blank_lines("\n".join(s)) for s in stretches])
        if _re.search(r"[^\s;,(){}\[\]]", rest):
            flat.append({"id": _make_chunk_id(abs_path, len(flat), rest), "content": rest,
                         "section_title": "(module)", "position": len(flat), "depth": 1,
                         "container_id": abs_path})
        word = _re.compile(r"\w+")
        have = _Counter()
        for node in flat:
            have.update(word.findall(node["content"]))
        if have != _Counter(word.findall(text)):
            return _whole()
        return flat
    lang = _ts_language(ext)
    if lang is None:
        return _flat_nodes(abs_path, text)
    try:
        from tree_sitter import Parser
        src = text.encode("utf-8")
        root = Parser(lang).parse(src).root_node
    except Exception:
        return _flat_nodes(abs_path, text)

    DECL = {"function_declaration", "generator_function_declaration", "method_definition",
            "class_declaration", "abstract_class_declaration"}

    def _name(n):
        if n.type in DECL:
            f = n.child_by_field_name("name")
            return f.text.decode("utf-8", "ignore") if f else None
        if n.type == "variable_declarator":           # const foo = () => {} / function(){}
            v = n.child_by_field_name("value")
            if v is not None and v.type in ("arrow_function", "function_expression"):
                f = n.child_by_field_name("name")
                return f.text.decode("utf-8", "ignore") if f else None
        return None

    def _child_defs(n):
        """Nearest nested defs under n (descend through non-def nodes, stop at each def)."""
        out = []

        def rec(m):
            for c in m.children:
                if _name(c) is not None:
                    out.append(c)
                else:
                    rec(c)
        rec(n)
        return out

    def _own_calls(n, kids):
        """bare foo() + this.m()/super.m() in n's own scope (excluding nested-def subtrees)."""
        prune = {id(c) for c in kids}
        names = []

        def rec(m):
            for c in m.children:
                if id(c) in prune:
                    continue
                if c.type == "call_expression":
                    f = c.child_by_field_name("function")
                    if f is not None and f.type == "identifier":
                        names.append(f.text.decode("utf-8", "ignore"))
                    elif f is not None and f.type == "member_expression":
                        o = f.child_by_field_name("object")
                        p = f.child_by_field_name("property")
                        if o is not None and p is not None and o.type in ("this", "super"):
                            names.append(p.text.decode("utf-8", "ignore"))
                rec(c)
        rec(n)
        return names

    def _def_start(n):
        # A decorator (@Component, @Injectable, …) is a SEPARATE sibling node
        # preceding the def in the grammar, so n.start_byte excludes it. Extend
        # the start back over any leading decorator siblings so decorator text
        # belongs to its owning def instead of an unassigned gap.
        s = n.start_byte
        p = n.prev_sibling
        while p is not None and p.type == "decorator":
            s = p.start_byte
            p = p.prev_sibling
        # `export` wraps declarations in a separate export_statement node. The
        # declaration is what _child_defs returns, but the export keyword is
        # part of its source span and signature, not module preamble.
        parent = n.parent
        declaration_boundary = {
            "class_declaration", "abstract_class_declaration",
            "function_declaration", "generator_function_declaration",
            "method_definition", "arrow_function", "function_expression",
        }
        while parent is not None and parent.type != "program":
            if parent.type == "export_statement":
                s = min(s, parent.start_byte)
                break
            if parent.type in declaration_boundary:
                break
            parent = parent.parent
        return s

    nodes: list[dict] = []

    def _header_end(n, kids):
        body = n.child_by_field_name("body")
        if body is not None:
            return body.start_byte
        value = n.child_by_field_name("value")
        if value is not None:
            value_body = value.child_by_field_name("body")
            if value_body is not None:
                return value_body.start_byte
        return _def_start(kids[0]) if kids else n.end_byte

    # Anything but whitespace and closing/separating punctuation.
    _own_text = _re.compile(rb"[^\s;,(){}\[\]]")

    def _later_own(kids, stop_byte):
        """The container's own text after its first child: the stretches between
        children and after the last one, up to stop_byte. A stretch with nothing
        but whitespace and closing/separating punctuation is skipped, and so is
        such a remainder of the line a child ended on.
        Returns (first_byte, last_byte, text) per kept stretch."""
        out = []
        cursor = kids[0].end_byte
        for kid in kids[1:] + [None]:
            stop = _def_start(kid) if kid is not None else stop_byte
            raw = src[cursor:stop] if stop > cursor else b""
            if _own_text.search(raw):
                offset = 0
                newline = raw.find(b"\n")
                mid_line = True
                if newline != -1 and not _own_text.search(raw[:newline]):
                    offset = newline + 1
                    mid_line = False
                body = raw[offset:]
                stretch = _trim_blank_lines(body.decode("utf-8", "ignore"))
                if mid_line:
                    stretch = stretch.lstrip()
                first = cursor + offset + _own_text.search(body).start()
                last = cursor + offset + len(body.rstrip())
                out.append((first, last, stretch))
            if kid is not None:
                cursor = max(cursor, kid.end_byte)
        return out

    def _emit(n, depth, parent_id):
        kids = _child_defs(n)
        start = _def_start(n)
        if kids:
            head = src[start:_def_start(kids[0])].decode("utf-8", "ignore").rstrip()
            own = _join_own(head, [t for _, _, t in _later_own(kids, n.end_byte)])
        else:
            own = src[start:n.end_byte].decode("utf-8", "ignore").rstrip()
        own = own or src[start:n.end_byte].decode("utf-8", "ignore")
        header = src[start:_header_end(n, kids)].decode("utf-8", "ignore").strip()
        if not header:
            header = own.splitlines()[0].strip() if own.splitlines() else ""
        if n.type in ("class_declaration", "abstract_class_declaration"):
            kind = "class"
        elif n.type == "method_definition":
            kind = "method"
        else:
            kind = "function"
        start_line = src[:start].count(b"\n") + 1
        end_line = n.end_point[0] + 1
        cid = _make_chunk_id(abs_path, len(nodes), own)
        nodes.append({"id": cid, "content": own, "section_title": _name(n) or "",
                      "section_type": kind, "signature": header,
                      "start_line": start_line, "end_line": end_line,
                      "position": len(nodes), "depth": depth, "container_id": parent_id,
                      "_calls": _own_calls(n, kids)})
        for c in kids:
            _emit(c, depth + 1, cid)

    top = _child_defs(root)
    if not top:
        return _flat_complete()
    preamble_start = _def_start(top[0])
    preamble = src[:preamble_start].decode("utf-8", "ignore").strip()
    later = _later_own(top, len(src))
    module_text = _join_own(preamble, [t for _, _, t in later])
    if module_text:
        # Same line-range rule as the Python builder's module node.
        if preamble:
            start_line, end_line = 1, max(1, src[:preamble_start].count(b"\n"))
        else:
            start_line = src[:later[0][0]].count(b"\n") + 1
            end_line = src[:later[-1][1]].count(b"\n") + 1
        nodes.append({"id": _make_chunk_id(abs_path, len(nodes), module_text),
                      "content": module_text, "section_title": "(module)",
                      "section_type": "module", "signature": "(module)",
                      "start_line": start_line, "end_line": end_line,
                      "position": len(nodes), "depth": 1, "container_id": abs_path})
    for n in top:
        _emit(n, 1, abs_path)
    return nodes
