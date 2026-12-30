"""
Tests for flex.compile.chunkers — language-routed file body chunking.

Contract:
  chunk_file_body(content, file_path) -> list[dict]
    Each dict has: content (str), title (str), position (int)

Run with: pytest tests/test_chunkers.py -v
"""

import pytest
from flex.compile.chunkers import chunk_file_body, _chunk_markdown, _chunk_python, _chunk_whole, _chunk_treesitter

pytestmark = [pytest.mark.unit]


# =============================================================================
# Routing
# =============================================================================

class TestRouting:
    """chunk_file_body routes by extension."""

    def test_markdown_extension(self):
        chunks = chunk_file_body("## Foo\nbar\n## Baz\nqux", "doc.md")
        assert len(chunks) == 2
        assert chunks[0]['title'] == 'Foo'
        assert chunks[1]['title'] == 'Baz'

    def test_python_extension(self):
        source = "def hello():\n    pass\n\ndef world():\n    pass\n"
        chunks = chunk_file_body(source, "app.py")
        assert len(chunks) == 2
        assert chunks[0]['title'] == 'hello'
        assert chunks[1]['title'] == 'world'

    def test_javascript_extension(self):
        source = "function hello() {\n  return 42;\n}\n"
        chunks = chunk_file_body(source, "app.js")
        assert len(chunks) == 1
        assert chunks[0]['title'] == 'hello'

    def test_typescript_extension(self):
        source = "interface Props {\n  name: string;\n}\nfunction render(p: Props) {\n  return p.name;\n}\n"
        chunks = chunk_file_body(source, "app.ts")
        assert len(chunks) == 2
        assert chunks[0]['title'] == 'Props'
        assert chunks[1]['title'] == 'render'

    def test_tsx_extension(self):
        source = "export function App() {\n  return <div>hello</div>;\n}\n"
        chunks = chunk_file_body(source, "App.tsx")
        assert len(chunks) == 1
        assert chunks[0]['title'] == 'App'

    def test_jsx_extension(self):
        source = "function Component() {\n  return <span>hi</span>;\n}\n"
        chunks = chunk_file_body(source, "Component.jsx")
        assert len(chunks) == 1
        assert chunks[0]['title'] == 'Component'

    def test_unknown_extension_whole(self):
        chunks = chunk_file_body("some content", "file.txt")
        assert len(chunks) == 1
        assert chunks[0]['content'] == 'some content'

    def test_no_extension_whole(self):
        chunks = chunk_file_body("content", "Dockerfile")
        assert len(chunks) == 1


# =============================================================================
# Markdown chunking
# =============================================================================

class TestMarkdownChunking:

    def test_split_on_h2(self):
        md = "## Section A\nfoo\n## Section B\nbar"
        chunks = _chunk_markdown(md)
        assert len(chunks) == 2
        assert chunks[0]['title'] == 'Section A'
        assert chunks[1]['title'] == 'Section B'

    def test_positions_sequential(self):
        md = "## A\n1\n## B\n2\n## C\n3"
        chunks = _chunk_markdown(md)
        positions = [c['position'] for c in chunks]
        assert positions == [0, 1, 2]

    def test_no_headers_whole_file(self):
        md = "Just plain text\nno headers"
        chunks = _chunk_markdown(md)
        assert len(chunks) == 1
        assert chunks[0]['content'] == md

    def test_single_section(self):
        md = "## Only One\nSome content here"
        chunks = _chunk_markdown(md)
        assert len(chunks) == 1
        assert chunks[0]['title'] == 'Only One'


# =============================================================================
# Python chunking
# =============================================================================

class TestPythonChunking:

    def test_functions(self):
        source = '''
def alpha():
    """First."""
    return 1

def beta():
    """Second."""
    return 2
'''.strip()
        chunks = _chunk_python(source, "mod.py")
        assert len(chunks) == 2
        assert chunks[0]['title'] == 'alpha'
        assert chunks[1]['title'] == 'beta'

    def test_classes(self):
        source = '''
class Foo:
    def method(self):
        pass

class Bar:
    x = 1
'''.strip()
        chunks = _chunk_python(source, "mod.py")
        assert len(chunks) == 2
        assert chunks[0]['title'] == 'Foo'
        assert chunks[1]['title'] == 'Bar'

    def test_async_functions(self):
        source = "async def handler():\n    await do_stuff()\n"
        chunks = _chunk_python(source, "server.py")
        assert len(chunks) == 1
        assert chunks[0]['title'] == 'handler'

    def test_syntax_error_fallback(self):
        source = "def broken(\n    not valid python"
        chunks = _chunk_python(source, "bad.py")
        assert len(chunks) == 1
        assert chunks[0]['content'] == source

    def test_no_functions_fallback(self):
        source = "x = 1\ny = 2\nprint(x + y)\n"
        chunks = _chunk_python(source, "script.py")
        assert len(chunks) == 1
        assert chunks[0]['content'] == source

    def test_content_preserves_body(self):
        source = "def greet(name):\n    return f'hello {name}'\n"
        chunks = _chunk_python(source, "mod.py")
        assert 'def greet' in chunks[0]['content']
        assert "f'hello {name}'" in chunks[0]['content']

    def test_positions_sequential(self):
        source = "def a(): pass\ndef b(): pass\ndef c(): pass\n"
        chunks = _chunk_python(source, "mod.py")
        assert [c['position'] for c in chunks] == [0, 1, 2]


# =============================================================================
# JS/TS chunking (tree-sitter)
# =============================================================================

class TestJSChunking:

    def test_functions(self):
        source = "function alpha() {\n  return 1;\n}\n\nfunction beta() {\n  return 2;\n}\n"
        chunks = _chunk_treesitter(source, "mod.js", "js")
        assert len(chunks) == 2
        assert chunks[0]['title'] == 'alpha'
        assert chunks[1]['title'] == 'beta'

    def test_classes(self):
        source = "class Foo {\n  constructor() {}\n  bar() { return 1; }\n}\n"
        chunks = _chunk_treesitter(source, "mod.js", "js")
        assert len(chunks) == 1
        assert chunks[0]['title'] == 'Foo'

    def test_arrow_functions(self):
        source = "const process = (items) => {\n  return items.map(i => i.name);\n};\n"
        chunks = _chunk_treesitter(source, "util.js", "js")
        assert len(chunks) == 1
        assert chunks[0]['title'] == 'process'

    def test_export_default(self):
        source = "export default function main() {\n  console.log('hi');\n}\n"
        chunks = _chunk_treesitter(source, "index.js", "js")
        assert len(chunks) == 1
        assert chunks[0]['title'] == 'main'

    def test_no_declarations_fallback(self):
        source = "console.log('hello');\nprocess.exit(0);\n"
        chunks = _chunk_treesitter(source, "script.js", "js")
        assert len(chunks) == 1  # whole file fallback

    def test_positions_sequential(self):
        source = "function a() { return 1; }\nfunction b() { return 2; }\nfunction c() { return 3; }\n"
        chunks = _chunk_treesitter(source, "mod.js", "js")
        assert [c['position'] for c in chunks] == [0, 1, 2]


class TestTSChunking:

    def test_interface(self):
        source = "interface User {\n  name: string;\n  email: string;\n}\n"
        chunks = _chunk_treesitter(source, "types.ts", "ts")
        assert len(chunks) == 1
        assert chunks[0]['title'] == 'User'

    def test_type_alias(self):
        source = "type Result<T> = { ok: true; data: T } | { ok: false; error: string };\n"
        chunks = _chunk_treesitter(source, "types.ts", "ts")
        assert len(chunks) == 1
        assert chunks[0]['title'] == 'Result'

    def test_enum(self):
        source = "enum Status {\n  Active = 'active',\n  Inactive = 'inactive',\n}\n"
        chunks = _chunk_treesitter(source, "enums.ts", "ts")
        assert len(chunks) == 1
        assert chunks[0]['title'] == 'Status'

    def test_mixed_declarations(self):
        source = (
            "interface Config {\n  port: number;\n}\n\n"
            "function start(c: Config) {\n  return c.port;\n}\n\n"
            "export class Server {\n  run() {}\n}\n"
        )
        chunks = _chunk_treesitter(source, "server.ts", "ts")
        assert len(chunks) == 3
        titles = [c['title'] for c in chunks]
        assert 'Config' in titles
        assert 'start' in titles
        assert 'Server' in titles

    def test_tsx_jsx_support(self):
        source = "interface Props {\n  name: string;\n}\n\nexport function App(p: Props) {\n  return <div>{p.name}</div>;\n}\n"
        chunks = _chunk_treesitter(source, "App.tsx", "tsx")
        assert len(chunks) == 2
        assert chunks[0]['title'] == 'Props'
        assert chunks[1]['title'] == 'App'

    def test_content_preserves_body(self):
        source = "function greet(name: string): string {\n  return `hello ${name}`;\n}\n"
        chunks = _chunk_treesitter(source, "mod.ts", "ts")
        assert 'function greet' in chunks[0]['content']
        assert '`hello ${name}`' in chunks[0]['content']


# =============================================================================
# Whole file chunking
# =============================================================================

class TestWholeChunking:

    def test_single_chunk(self):
        chunks = _chunk_whole("hello world", "file.txt")
        assert len(chunks) == 1
        assert chunks[0]['position'] == 0
        assert chunks[0]['title'] == ''
        assert chunks[0]['content'] == 'hello world'
