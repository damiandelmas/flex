"""What a person installs: a package built from the files git holds, and what is in it."""
import re
import subprocess
import sys
import zipfile
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(scope="module")
def package(tmp_path_factory):
    """The wheel's files, by name."""
    folder = tmp_path_factory.mktemp("package")
    names = subprocess.run(["git", "ls-files", "flex", "flexsql", "pyproject.toml", "README.md", "LICENSE"], capture_output=True, text=True, cwd=ROOT).stdout.splitlines()
    if not names:
        pytest.skip("not a checkout")
    for name in names:
        if (ROOT / name).is_file() and not (ROOT / name).is_symlink():
            (folder / name).parent.mkdir(parents=True, exist_ok=True)
            (folder / name).write_bytes((ROOT / name).read_bytes())
    done = subprocess.run([sys.executable, "-m", "build", "--wheel", "--outdir", str(folder / "dist")], capture_output=True, text=True, cwd=folder)
    assert done.returncode == 0, done.stderr[-2000:]
    with zipfile.ZipFile(next((folder / "dist").glob("*.whl"))) as wheel:
        return {name: wheel.read(name) for name in wheel.namelist()}


def test_it_holds_every_file_flex_reads(package):
    """Each source file and each saved query, view and skill; a pattern missing in pyproject.toml would leave one out."""
    held = subprocess.run(["git", "ls-files", "flex", "flexsql/qdrant", "flexsql/compute"], capture_output=True, text=True, cwd=ROOT).stdout.splitlines()
    kinds = (".py", ".sql", ".yaml", ".lock")
    assert [name for name in held if name.endswith(kinds) and (ROOT / name).exists() and name not in package] == []
    for name in ("flexsql/sqlite3", "flexsql/PINS.txt", "flexsql/confine.py", "flexsql/fetch_binaries.py", "flexsql/qdrant/LICENSE.qdrant",
                 "flex/ai/skills/flex-setup/SKILL.md"):
        assert name in package, name


def test_it_holds_no_test_no_model_and_nothing_built(package):
    odd = [name for name in package if re.search(r"(^|/)tests?/|/test_|\.(so|dylib|dll|exe|gguf|onnx|db|pyc)$", name)]
    assert odd == []


def test_it_names_no_ones_own_computer(package):
    found = [name for name, data in package.items() if re.search(rb"/home/(?!user|someone|you|me\b|alice|bob|x/|u/|dev)[a-z]+/|/Users/(?!me|you|user|someone|alice|x/)[a-z]+/", data)]
    assert found == []


def test_it_brings_both_commands_and_what_they_need(package):
    commands = next(data for name, data in package.items() if name.endswith("entry_points.txt")).decode()
    assert "flex = flex.cli:main" in commands and "flexsql = flex.flexsql:main" in commands
    needs = next(data for name, data in package.items() if name.endswith("METADATA")).decode()
    for name in ("watchdog", "tree-sitter", "qdrant-client", "sqlite-vec"):
        assert re.search(rf"^Requires-Dist: {name}[^;]*$", needs, re.M), name
