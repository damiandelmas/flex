"""Databases pulled from a published registry, and kept as current as it is."""

from flex.registry import register_hook
from flex.hub.manifest import fetch_manifest, diff_manifest, download_cell


def _daemon_tick():
    from flex.registry import list_cells, register_cell, CELLS_DIR
    local = list_cells()
    installed_remote = [c for c in local if c.get("source_url")]
    if not installed_remote:
        return
    remote = fetch_manifest()
    diffs = diff_manifest(remote, installed_remote)
    for name, status in diffs.items():
        if status == "stale":
            entry = remote.get(name)
            if not entry:
                continue
            try:
                dest = download_cell(entry, CELLS_DIR)
                register_cell(
                    name=name, path=str(dest),
                    checksum=entry.checksum, source_url=entry.url,
                )
            except Exception:
                pass


# The commands are in flex/cli.py; what is registered here keeps pulled databases current.
register_hook("daemon_tick", _daemon_tick)
