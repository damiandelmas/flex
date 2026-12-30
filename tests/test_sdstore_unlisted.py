"""A file sd-store will not list is read all the same, under one lasting identity."""
from flex.modules.identity.sdstore import SdStore


def test_a_file_the_walk_leaves_out_gets_its_identity_from_its_path(tmp_path, monkeypatch):
    listed, left_out, gone = (str(tmp_path / n) for n in ("a.md", "target/b.md", "c.md"))
    (tmp_path / "target").mkdir()
    for path in (listed, left_out):
        open(path, "w").close()
    walks = []
    monkeypatch.setattr(SdStore, "_run", lambda self, cmd, root, *a: walks.append(cmd) or [
        {"path": "a.md", "uuid": "from-sd-store", "kind": "file"}])
    first = SdStore("c", [str(tmp_path)]).assign_batch([listed, left_out, gone])
    again = SdStore("c", [str(tmp_path)]).assign_batch([left_out])
    assert first[listed] == "from-sd-store" and gone not in first
    assert first[left_out] == again[left_out] and len(first[left_out]) == 36
