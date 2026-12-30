"""Ordinary Markdown links: [text](page.md), [text][name] and [name]: page.md.

Where a link leads is worked out from the page it stands on, without looking at
the other pages; whether a page is there is asked when the links are read, so a
page added later is found without this one being read again.
"""

from __future__ import annotations

import os
import posixpath
import re
import unicodedata
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import unquote

from flex.modules.markdown.compile.chunker import HTML_COMMENT_RE

_TEXT = r"((?:[^\[\]\\\n]|\\.|\n(?!\s*\n)|\[[^\[\]]*\])*)"
_INLINE = re.compile(
    r"(?<![!\\])\[" + _TEXT + r"\]\(\s*"
    r"(<[^<>\n]*>|(?:[^\s()\\]|\\.|\([^\s()]*\))+)"
    r"(?:\s+(?:\"[^\"]*\"|'[^']*'|\([^()]*\)))?\s*\)")
_REFERENCE = re.compile(r"(?<![!\\\[\]])\[" + _TEXT + r"\](?:\[([^\[\]\n]*)\])?(?![\[(:])")
_DEFINITION = re.compile(r"^ {0,3}\[(?!\^)([^\[\]\n]+)\]:[ \t]*(<[^<>\n]*>|\S+).*$", re.MULTILINE)
_FENCE = re.compile(r"^ {0,}(`{3,}|~{3,})[^\n]*\n.*?(?:^\s*\1[^\n]*$|\Z)", re.MULTILINE | re.DOTALL)
_CODE = re.compile(r"`[^`\n]+`")
_SCHEME = re.compile(r"[A-Za-z][A-Za-z0-9+.\-]+:")
_MARKDOWN = (".md", ".markdown")


@dataclass(frozen=True)
class MarkdownLink:
    text: str
    target: str          # a path from the wiki's folder, or the address of a web page
    anchor: str | None
    place: str           # page, file, web or outside
    literal: str         # as written, to find the section it stands in


def without_code(text: str) -> str:
    """The text with code blocks and comments out, and no brackets left in inline code."""
    text = _FENCE.sub("", HTML_COMMENT_RE.sub("", text))
    return _CODE.sub(lambda code: re.sub(r"[\[\]()<>]", " ", code.group()), text)


def _name(value: str) -> str:
    return " ".join(value.split()).casefold()


def _target(raw: str, page: str, root: Path) -> tuple[str, str | None, str] | None:
    """Where a link on ``page`` leads: (target, anchor, place); None for a link within the page."""
    raw = raw[1:-1].strip() if raw.startswith("<") else raw
    raw = re.sub(r"\\([^\w\s])", r"\1", raw)
    if not raw or raw.startswith("#") or "{{" in raw or "<%" in raw:
        return None
    if raw.startswith("//") or _SCHEME.match(raw):
        return raw, None, "web"
    path, _, anchor = raw.partition("#")
    path = unicodedata.normalize("NFD", unquote(path.partition("?")[0]))
    if not path:
        return None
    if path.startswith("/"):
        inside = unicodedata.normalize("NFD", str(root)).rstrip("/") + "/"
        if path.startswith(inside):
            path = path[len(inside):]
        elif os.path.exists(path):
            return path, anchor or None, "outside"
        base = ""
    else:
        base = posixpath.dirname(page)
    path = posixpath.normpath(posixpath.join(base, path.lstrip("/")))
    if path == ".." or path.startswith("../"):
        return path, anchor or None, "outside"
    path = "" if path == "." else path
    if path == page:
        return None
    return path, anchor or None, "page" if path.lower().endswith(_MARKDOWN) else "file"


def extract_links(body: str, page: str, root: Path) -> tuple[MarkdownLink, ...]:
    """Every ordinary link on a page, in order, each written form once. Pictures are not links."""
    if "](" not in body and "]:" not in body:
        return ()
    text = without_code(body)
    names = {}
    for definition in _DEFINITION.finditer(text):
        names.setdefault(_name(definition.group(1)), definition.group(2))
    found = [(m.start(), m.group(1), m.group(2), m.group()) for m in _INLINE.finditer(text)]
    if names:
        found += [(m.start(), m.group(1), names[_name(m.group(2) or m.group(1))], m.group())
                  for m in _REFERENCE.finditer(_DEFINITION.sub("", text))
                  if _name(m.group(2) or m.group(1)) in names]
    links = {}
    for _start, label, raw, literal in sorted(found, key=lambda item: item[0]):
        where = _target(raw, page, root)
        if where and literal not in links:
            links[literal] = MarkdownLink(" ".join(label.split()), *where, literal)
    return tuple(links.values())


def sections_of(links, parts) -> list[tuple[MarkdownLink, int | None]]:
    """Each link with the position of every section it stands in, or None where a
    section too short to keep held it. A part's first line is its headings' trail."""
    texts = [(part.section_title or "") + "\n" + without_code(part.raw_content).partition("\n")[2]
             for part in parts]
    placed = []
    for link in links:
        where = [position for position, text in enumerate(texts) if link.literal in text]
        placed.extend((link, position) for position in where or [None])
    return placed


_HEADING = re.compile(r"^#[ \t]+(.+?)[ \t]*#*[ \t]*$", re.MULTILINE)


def page_title(front_matter: dict, body: str, stem: str) -> str:
    """What a page calls itself: its front matter's title, its first top heading, or its file name."""
    title = front_matter.get("title")
    if isinstance(title, (str, int, float)) and str(title).strip():
        return str(title).strip()
    heading = _HEADING.search(_FENCE.sub("", body))
    return heading.group(1).strip() if heading else stem
