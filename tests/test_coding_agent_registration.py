"""How a coding-agent database is registered."""

from __future__ import annotations

from pathlib import Path

import pytest

from flex.modules.claude_code.coding_agent_install import _registration_lifecycle_kwargs


pytestmark = pytest.mark.unit


def test_registration_defaults_to_watch_lifecycle(tmp_path: Path):
    source = tmp_path / "sessions"
    spec = {
        "refresh_module": "flex.modules.codex.refresh",
        "watch_pattern": "**/rollout-*.jsonl",
    }

    fields = _registration_lifecycle_kwargs(spec, source)

    assert fields == {
        "lifecycle": "watch",
        "refresh_interval": None,
        "refresh_module": "flex.modules.codex.refresh",
        "watch_path": source,
        "watch_pattern": "**/rollout-*.jsonl",
    }


def test_registration_preserves_explicit_remote_refresh(tmp_path: Path):
    source = tmp_path / "remote"
    spec = {
        "lifecycle": "refresh",
        "refresh_interval": 1800,
        "refresh_module": "flex.modules.made_up.refresh",
    }

    fields = _registration_lifecycle_kwargs(spec, source)

    assert fields["lifecycle"] == "refresh"
    assert fields["refresh_interval"] == 1800
    assert fields["refresh_module"] == "flex.modules.made_up.refresh"
