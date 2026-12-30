"""The downloader puts in place only what PINS.txt names, for the computer it is on."""

import hashlib
import importlib.util
import io
import json
import tarfile
import zipfile
from pathlib import Path

import pytest

PATH = Path(__file__).resolve().parents[1] / "flexsql" / "fetch_binaries.py"
spec = importlib.util.spec_from_file_location("fetch_binaries", PATH)
fb = importlib.util.module_from_spec(spec)
spec.loader.exec_module(fb)


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


@pytest.fixture
def makers(tmp_path):
    """A folder that holds what the makers publish, and the pins for it."""
    place = tmp_path / "makers"
    place.mkdir()
    tar, packed = io.BytesIO(), io.BytesIO()
    with tarfile.open(fileobj=tar, mode="w:gz") as held:
        for name, data in (("dist/README", b"read me"), ("dist/qdrant", b"qdrant itself")):
            info = tarfile.TarInfo(name)
            info.size = len(data)
            held.addfile(info, io.BytesIO(data))
    with zipfile.ZipFile(packed, "w") as held:
        held.writestr("ai.so", b"ai itself")
    files = {"shell-linux": b"the shell", "qdrant.tar.gz": tar.getvalue(), "ai.zip": packed.getvalue()}
    for name, data in files.items():
        (place / name).write_bytes(data)
    part = lambda path, name: fb.Part("linux-arm64", path, sha(files[name]), f"https://example.invalid/{name}")
    return place, [part("bin/sqlite3", "shell-linux"), part("bin/qdrant", "qdrant.tar.gz"), part("extensions/ai.so", "ai.zip")]


@pytest.fixture(autouse=True)
def no_network(monkeypatch):
    monkeypatch.setattr(fb.urllib.request, "urlopen", lambda *a, **k: (_ for _ in ()).throw(OSError("no network in tests")))
    monkeypatch.setattr(fb.time, "sleep", lambda s: None)


def fetch(root, place, pins, **more):
    return fb.fetch(root=root, place=str(place), here="linux-arm64", every=pins, say=lambda line: None, **more)


def test_it_unpacks_checks_and_passes_over_what_is_there(tmp_path, makers):
    place, pins = makers
    root = tmp_path / "flexsql"
    assert len(fetch(root, place, pins)["fetched"]) == 3
    assert (root / "bin/qdrant").read_bytes() == b"qdrant itself" and (root / "extensions/ai.so").read_bytes() == b"ai itself"
    assert (root / "bin/sqlite3").stat().st_mode & 0o111
    again = fetch(root, tmp_path / "nowhere", pins)
    assert again["fetched"] == [] and len(again["already_there"]) == 3
    assert not list(root.rglob(".fetch-*"))


def test_a_part_that_was_changed_is_fetched_again(tmp_path, makers):
    place, pins = makers
    root = tmp_path / "flexsql"
    fetch(root, place, pins)
    (root / "bin/qdrant").write_bytes(b"cut sho")
    assert fetch(root, place, pins)["fetched"] == ["bin/qdrant"]


def test_a_file_that_is_not_the_pinned_one_is_refused(tmp_path, makers):
    place, pins = makers
    (place / "qdrant.tar.gz").write_bytes(b"something else")
    root = tmp_path / "flexsql"
    with pytest.raises(fb.Refused, match="not the file that was pinned"):
        fetch(root, place, pins)
    assert not (root / "bin/qdrant").exists()


def test_a_new_install_takes_the_kept_parts(tmp_path, makers):
    place, pins = makers
    keep = tmp_path / "keep"
    fetch(tmp_path / "one", place, pins, keep=keep)
    done = fetch(tmp_path / "two", tmp_path / "nowhere", pins, keep=keep)
    assert done["fetched"] == [] and (tmp_path / "two/bin/qdrant").read_bytes() == b"qdrant itself"
    next(keep.glob("*-qdrant")).write_bytes(b"spoiled")
    with pytest.raises(fb.Refused):
        fetch(tmp_path / "three", tmp_path / "nowhere", pins, keep=keep)


def test_a_computer_without_a_shell_is_refused_by_name():
    pins = [fb.Part("linux-arm64", "bin/sqlite3", "0" * 64, "u"), fb.Part("windows-x86_64", "bin/qdrant.exe", "0" * 64, "u")]
    with pytest.raises(fb.Refused, match="windows-x86_64.*runs on linux-arm64"):
        fb.parts("windows-x86_64", pins)


def test_an_older_processor_takes_the_makers_vec0(monkeypatch):
    def vec0():
        return next(p.url for p in fb.parts("linux-x86_64") if p.path == "extensions/vec0.so")
    monkeypatch.setattr(fb, "has_avx2", lambda: True)
    assert "damiandelmas" in vec0()
    monkeypatch.setattr(fb, "has_avx2", lambda: False)
    assert "asg017" in vec0()


def test_the_pins_are_whole():
    pins = fb.pins()
    assert len({(p.computer, p.path) for p in pins}) == len(pins)
    assert all(len(p.sha256) == 64 and p.url.startswith("https://") for p in pins)
    for computer in {p.computer for p in pins if Path(p.path).stem == "sqlite3"}:
        held = {Path(p.path).stem for p in fb.parts(computer, pins)}
        assert {"sqlite3", "eval", "vec0", "ai", "qdrant"} <= held, computer


def test_the_command_answers_in_json(tmp_path, capsys, monkeypatch):
    monkeypatch.setattr(fb, "fetch", lambda **k: (_ for _ in ()).throw(fb.Refused("no")))
    monkeypatch.setattr("sys.argv", ["fetch_binaries", "--json"])
    assert fb.main() == 1 and json.loads(capsys.readouterr().out) == {"ok": False, "why": "no"}
