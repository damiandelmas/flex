"""Source code read with tree-sitter: its definitions, calls and imports.

Each grammar comes with a query, tags.scm, that says what is a definition and what is a call in its language. It is
what tree-sitter's own code navigation uses, and it is all flex knows of a language. The few lines in _MORE add what a
grammar's own query leaves out.
"""

from __future__ import annotations

import importlib
from functools import lru_cache
from importlib.resources import files

_GRAMMARS = {                                   # a file's extension: the grammar's package, the function in it
    **dict.fromkeys(("py", "pyi"), ("python", "language")),
    **dict.fromkeys(("js", "jsx", "mjs", "cjs"), ("javascript", "language")),
    **dict.fromkeys(("ts", "mts", "cts"), ("typescript", "language_typescript")),
    "tsx": ("typescript", "language_tsx"),
    "go": ("go", "language"), "rs": ("rust", "language"), "java": ("java", "language"),
    **dict.fromkeys(("c", "h"), ("c", "language")),
    **dict.fromkeys(("cc", "cpp", "hpp"), ("cpp", "language")),
    "cs": ("c_sharp", "language"), "rb": ("ruby", "language"), "php": ("php", "language_php"),
    "swift": ("swift", "language"), "kt": ("kotlin", "language"), "scala": ("scala", "language"),
}
EXTENSIONS = frozenset(_GRAMMARS)

_C_CALLS = "(call_expression function: [(identifier) @name (field_expression field: (field_identifier) @name)]) @reference.call"
_JS_IMPORTS = """(import_statement source: (string (string_fragment) @module))
(export_statement source: (string (string_fragment) @module))"""
_JSX = """(jsx_opening_element name: (identifier) @name (#match? @name "^[A-Z]")) @reference.call
(jsx_self_closing_element name: (identifier) @name (#match? @name "^[A-Z]")) @reference.call"""
_MORE = {
    "python": """(decorator [(identifier) @name (attribute attribute: (identifier) @name)]) @reference.call
(import_statement name: [(dotted_name) @module (aliased_import name: (dotted_name) @module)])
(import_from_statement module_name: (_) @module name: [(dotted_name) @imported (aliased_import name: (dotted_name) @imported)])
(import_from_statement module_name: (_) @module (wildcard_import) @imported)""",
    "javascript": _JS_IMPORTS + _JSX,
    "typescript": _JS_IMPORTS,
    "go": "(import_spec path: (interpreted_string_literal) @module)",
    "rust": "(use_declaration argument: (_) @module)",
    "java": "(import_declaration (scoped_identifier) @module)",
    "c": _C_CALLS + "(preproc_include path: (_) @module)",
    "cpp": _C_CALLS + "(preproc_include path: (_) @module)",
    "c_sharp": "(invocation_expression function: (identifier) @name) @reference.call (using_directive [(identifier) (qualified_name)] @module)",
    "php": "(function_call_expression function: (name) @name) @reference.call (namespace_use_clause (qualified_name) @module)",
    "swift": """(call_expression [(simple_identifier) @name (navigation_expression suffix: (navigation_suffix suffix: (simple_identifier) @name))]) @reference.call
(import_declaration (identifier) @module)""",
    "kotlin": """(function_declaration name: (identifier) @name) @definition.function
(class_declaration name: (identifier) @name) @definition.class
(object_declaration name: (identifier) @name) @definition.class
(call_expression [(identifier) @name (navigation_expression (identifier) @name .)]) @reference.call
(import (qualified_identifier) @module)""",
}
_LEFT_OUT = {"constant", "variable", "property", "field"}
_CLASSES = {"class", "interface", "struct", "object", "enum", "implementation"}
_AROUND = {"decorated_definition", "export_statement", "function_definition", "pointer_declarator", "reference_declarator", "template_declaration"}
_STATEMENT = {"lexical_declaration", "variable_declaration"}        # const f = () => …


@lru_cache(maxsize=None)
def _language(ext: str):
    """The parser and the query for an extension; None where its grammar is not installed."""
    from tree_sitter import Language, Parser, Query

    if ext not in _GRAMMARS:
        return None
    name, function = _GRAMMARS[ext]
    try:
        package = importlib.import_module("tree_sitter_" + name)
        language = Language(getattr(package, function)())
    except (ImportError, AttributeError, ValueError):
        return None
    said = [_MORE.get(name, "")]
    if ext == "tsx":
        said.append(_JSX)
    # TypeScript's own query only adds to JavaScript's
    for part in ("javascript", "typescript") if name == "typescript" else (name,):
        tags = files("tree_sitter_" + part) / "queries" / "tags.scm"
        if tags.is_file():
            said.append(tags.read_text(encoding="utf-8"))
    return Parser(language), Query(language, "\n".join(said))


def _span(node):
    """A definition with what belongs to it: its body, its decorators, the word export."""
    if node.type == "function_declarator":          # C and C++ mark the name and its parameters
        whole = node
        while whole is not None and whole.type != "function_definition":
            whole = whole.parent if whole.parent is not None and whole.parent.type in _AROUND else None
        if whole is None:
            return None                             # a prototype: it is defined somewhere else
        node = whole
    first = node
    while (up := first.parent) is not None and (up.type in _AROUND or up.type in _STATEMENT and up.named_child_count == 1):
        first = up
    end = first.end_byte, first.end_point[0]
    while first.prev_sibling is not None and first.prev_sibling.type == "decorator":
        first = first.prev_sibling
    return first.start_byte, end[0], first.start_point[0], end[1], node


def _signature(source: bytes, start: int, node) -> str:
    stack = [node]
    while stack:
        n = stack.pop(0)
        body = n.child_by_field_name("body")
        if body is not None:
            return source[start:body.start_byte].decode("utf-8", "ignore").strip()
        stack.extend(n.named_children if len(stack) < 8 else ())
    return source[start:node.end_byte].decode("utf-8", "ignore").splitlines()[0].strip()


def _own(lines: list[str], held: list[int]) -> str:
    """The lines one definition holds itself, a blank line between two stretches of them."""
    stretches, last = [], None
    for at in held:
        if last is None or at != last + 1:
            stretches.append([])
        stretches[-1].append(lines[at])
        last = at
    kept = []
    for stretch in stretches:
        while stretch and not stretch[0].strip():
            stretch.pop(0)
        while stretch and not stretch[-1].strip():
            stretch.pop()
        if stretch:
            kept.append("\n".join(stretch).rstrip())
    return "\n\n".join(kept)


def read(text: str, ext: str, path: str) -> dict:
    """One file's nodes, calls and imports.

    A node is a definition, or (module) for what stands outside every definition. Its text is its own: each line of
    the file is in one node, the innermost that holds it. A call names the node it stands in, by its place in the list.
    """
    from flex.sdk import _make_chunk_id
    from tree_sitter import QueryCursor

    source, lines = text.encode("utf-8", "ignore"), text.split("\n")
    language = _language(ext)
    found, references, imports, whole = {}, {}, {}, True
    if language is not None:
        root = language[0].parse(source).root_node
        whole = not root.has_error
        for _pattern, marks in QueryCursor(language[1]).matches(root):
            if "module" in marks:
                module = marks["module"][0].text.decode("utf-8", "ignore").strip("\"'<>")
                for name in marks.get("imported", (None,)):
                    imports[(module, name.text.decode("utf-8", "ignore") if name is not None else None)] = True
                continue
            mark = next((m for m in marks if m.startswith(("definition.", "reference."))), None)
            if mark is None or "name" not in marks:
                continue
            node, name, kind = marks[mark][0], marks["name"][0], mark.partition(".")[2]
            if mark.startswith("reference."):
                if kind in ("call", "send") or kind == "class" and ("new" in node.type or "creation" in node.type):
                    references[name.start_byte] = name
            elif kind not in _LEFT_OUT and name.start_byte not in found:
                if node.child_by_field_name("name") not in (None, name):     # Swift marks the class around a method
                    inner = name.parent
                    while inner != node and inner.child_by_field_name("name") != name:
                        inner = inner.parent
                    node = inner
                span = _span(node)
                if span:
                    found[name.start_byte] = (*span, name, "namespace" if kind == "module" else kind)

    def at(node):
        """A line, from 1, and a column as SCIP counts it: in UTF-16 units."""
        row, column = node.start_point
        before = source[node.start_byte - column:node.start_byte]
        return row + 1, column if before.isascii() else len(before.decode("utf-8", "ignore").encode("utf-16-le")) // 2

    held = sorted(found.values(), key=lambda d: (d[0], -d[1]))
    owner, around, stack = [None] * len(lines), [], []
    for i, (start, end, top, bottom, *_rest) in enumerate(held):
        while stack and held[stack[-1]][1] <= start:
            stack.pop()
        around.append(stack[-1] if stack else None)
        stack.append(i)
        owner[top:bottom + 1] = [i] * (min(bottom, len(lines) - 1) - top + 1)
    own = [[] for _ in held]
    outside = []
    for line, i in enumerate(owner):
        (outside if i is None else own[i]).append(line)

    nodes = []
    rest = _own(lines, outside)
    if rest or not held:
        stands = [line for line in outside if lines[line].strip()] or [0]
        nodes.append({"id": _make_chunk_id(path, 0, rest), "content": rest, "section_title": "(module)", "section_type": "module",
                      "signature": "(module)", "start_line": stands[0] + 1, "end_line": stands[-1] + 1, "position": 0,
                      "depth": 1, "container_id": path, "qualified": "(module)", "at": None})
    shift, times = len(nodes), {}
    for i, (start, end, top, bottom, node, name, kind) in enumerate(held):
        outer = nodes[around[i] + shift] if around[i] is not None else None
        called = name.text.decode("utf-8", "ignore")
        content = _own(lines, own[i]) or source[start:end].decode("utf-8", "ignore")
        if kind == "function" and outer and outer["section_type"] in _CLASSES:
            kind = "method"
        qualified = f"{outer['qualified']}.{called}" if outer else called
        times[qualified] = times.get(qualified, 0) + 1
        qualified += f" {times[qualified]}" if times[qualified] > 1 else ""         # the second of one name
        nodes.append({"id": _make_chunk_id(path, len(nodes), content), "content": content, "section_title": called,
                      "section_type": kind, "signature": _signature(source, start, node), "start_line": top + 1,
                      "end_line": bottom + 1, "position": len(nodes), "depth": outer["depth"] + 1 if outer else 1,
                      "container_id": outer["id"] if outer else path,
                      "qualified": qualified, "at": at(name)})
    calls = []
    for place, name in sorted(references.items()):
        if place in found:                          # a name where it is defined, which some queries mark as a call
            continue
        inside = [i for i, d in enumerate(held) if d[0] <= place < d[1]] if len(held) < 50 else None
        i = inside[-1] if inside else None
        if inside is None:                          # a long file: the innermost by its line
            i = owner[name.start_point[0]]
        calls.append((i + shift if i is not None else 0, name.text.decode("utf-8", "ignore"), *at(name)))
    return {"nodes": nodes, "calls": calls, "imports": list(imports), "whole": whole}
