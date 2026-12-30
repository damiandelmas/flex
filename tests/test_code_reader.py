"""flex/compile/code.py: what tree-sitter finds in a file, in every language it has a grammar for."""
import collections
from pathlib import Path

import pytest

from flex.compile import code

ROOT = Path(__file__).resolve().parents[1]

# extension: (text, {definition: kind}, {(caller, called)}, {module})
SAMPLES = {
    "py": ("import os\nfrom a.b import c as d\n\n@dec\nclass A:\n    x = 1\n\n    def m(self):\n        def inner():\n            pass\n        return f(self.g())\n\n"
           "try:\n    pass\nexcept E:\n    def late():\n        pass\nmain()\n",
           {"A": "class", "A.m": "method", "A.m.inner": "function", "late": "function"},
           {("A", "dec"), ("A.m", "f"), ("A.m", "g"), ("(module)", "main")}, {("os", None), ("a.b", "c")}),
    "js": ("import { x } from './y';\nconst o = { k: () => z() };\nfunction q() { new B(); }\n",
           {"k": "function", "q": "function"}, {("k", "z"), ("q", "B")}, {("./y", None)}),
    "ts": ("import {x} from './y';\nexport class A {\n  m(): void { x(); }\n}\nexport interface I {}\nexport const f = (a: number) => g(a);\n",
           {"A": "class", "A.m": "method", "I": "interface", "f": "function"}, {("A.m", "x"), ("f", "g")}, {("./y", None)}),
    "tsx": ("export function P() {\n  return <Card a={h()}><b /></Card>;\n}\n", {"P": "function"}, {("P", "Card"), ("P", "h")}, set()),
    "go": ("package m\nimport \"fmt\"\ntype T struct{}\nfunc (t T) M() { fmt.Println(F()) }\nfunc F() int { return 1 }\n",
           {"T": "type", "M": "method", "F": "function"}, {("M", "Println"), ("M", "F")}, {("fmt", None)}),
    "rs": ("use a::b;\nstruct S;\nimpl S { fn m(&self) { f(); } }\nfn f() {}\n", {"S": "class", "m": "method", "f": "function"}, {("m", "f")}, {("a::b", None)}),
    "java": ("import a.b.C;\nclass A {\n  void m() { f(); new B(); }\n  void f() {}\n}\n",
             {"A": "class", "A.m": "method", "A.f": "method"}, {("A.m", "f"), ("A.m", "B")}, {("a.b.C", None)}),
    "c": ("#include <stdio.h>\nint p(void);\nstatic int *f(int a)\n{\n  return g(a);\n}\n", {"f": "function"}, {("f", "g")}, {("stdio.h", None)}),
    "cpp": ("#include \"x.h\"\nclass K {\n  void m() { n(); }\n};\nint K::z() { return a.b(); }\n",
            {"K": "class", "K.m": "method", "z": "method"}, {("K.m", "n"), ("z", "b")}, {("x.h", None)}),
    "cs": ("using System;\nclass A {\n  void M() { F(); a.G(); }\n}\n", {"A": "class", "A.M": "method"}, {("A.M", "F"), ("A.M", "G")}, {("System", None)}),
    "rb": ("class A\n  def m\n    f(1)\n  end\nend\n", {"A": "class", "A.m": "method"}, {("A.m", "f")}, set()),
    "php": ("<?php\nuse A\\B;\nfunction f() { g(); }\nclass A {\n  function m() { f(); }\n}\n",
            {"f": "function", "A": "class", "A.m": "method"}, {("f", "g"), ("A.m", "f")}, {("A\\B", None)}),
    "swift": ("import UIKit\nclass A {\n  func m() { f(); a.b() }\n}\nfunc f() {}\n",
              {"A": "class", "A.m": "method", "f": "function"}, {("A.m", "f"), ("A.m", "b")}, {("UIKit", None)}),
    "kt": ("import a.b.C\nclass A {\n  fun m() { f() }\n}\nfun f() {}\n", {"A": "class", "A.m": "method", "f": "function"}, {("A.m", "f")}, {("a.b.C", None)}),
    "scala": ("object O {\n  def m() = f(1)\n}\n", {"O": "object", "O.m": "method"}, {("O.m", "f")}, set()),
}


def _lines(text: str) -> collections.Counter:
    return collections.Counter(line.strip() for line in text.splitlines() if line.strip())


@pytest.mark.parametrize("extension", SAMPLES)
def test_each_language_gives_its_definitions_calls_and_imports(extension):
    text, definitions, calls, imports = SAMPLES[extension]
    said = code.read(text, extension, "/x/f." + extension)
    nodes = said["nodes"]
    assert {n["qualified"]: n["section_type"] for n in nodes if n["section_type"] != "module"} == definitions
    assert {(nodes[i]["qualified"], name) for i, name, _line, _column in said["calls"]} == calls
    assert set(said["imports"]) == imports


def test_every_extension_has_a_grammar_here():
    assert [e for e in code.EXTENSIONS if code._language(e) is None] == []


@pytest.mark.parametrize("extension", SAMPLES)
def test_each_line_is_in_the_text_of_one_node(extension):
    text = SAMPLES[extension][0]
    held = sum((_lines(n["content"]) for n in code.read(text, extension, "f")["nodes"]), collections.Counter())
    assert held == _lines(text)


def test_each_line_of_flex_itself_is_in_one_node():
    for path in [*ROOT.glob("flex/*.py"), *ROOT.glob("flex/modules/code/*.py")]:
        text = path.read_text(encoding="utf-8")
        held = sum((_lines(n["content"]) for n in code.read(text, "py", path.as_posix())["nodes"]), collections.Counter())
        assert held == _lines(text), path.name


def test_a_node_has_its_own_text_its_lines_and_its_signature():
    text = ("LIMIT = 3\n\n\n@decorate\ndef second(y: int) -> int:\n    seen = {}\n\n    def inner(z):\n        return z + 1\n\n"
            "    return finish(seen)\n\n\n# after\nmain()\n")
    nodes = {n["qualified"]: n for n in code.read(text, "py", "/x/f.py")["nodes"]}
    assert nodes["(module)"]["content"] == "LIMIT = 3\n\n# after\nmain()"
    second = nodes["second"]
    assert second["content"] == "@decorate\ndef second(y: int) -> int:\n    seen = {}\n\n    return finish(seen)"
    assert (second["start_line"], second["end_line"], second["signature"]) == (4, 11, "@decorate\ndef second(y: int) -> int:")
    assert nodes["second.inner"]["container_id"] == second["id"] and nodes["second.inner"]["depth"] == 2


def test_a_file_without_definitions_or_without_a_grammar_is_one_node():
    assert [(n["qualified"], n["content"]) for n in code.read("x = 1\nprint(x)\n", "py", "f")["nodes"]] == [("(module)", "x = 1\nprint(x)")]
    assert [(n["qualified"], n["content"]) for n in code.read("a\nb\n", "zig", "f")["nodes"]] == [("(module)", "a\nb")]
    assert [n["content"] for n in code.read("", "py", "f")["nodes"]] == [""]


def test_a_place_is_counted_as_scip_counts_it():
    said = code.read("def f(): return '\U0001F600é', g()\n", "py", "f")
    assert said["calls"] == [(0, "g", 1, 23)]            # the face is two units of UTF-16, the é one
    assert said["nodes"][0]["at"] == (1, 4)
