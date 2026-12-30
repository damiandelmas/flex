"""
Tests for flex.hub — manifest protocol + push + CLI commands.
"""

import base64
import hashlib
import json
import os
import sqlite3
import struct
import tempfile
from pathlib import Path
from unittest.mock import patch, MagicMock

import pytest

from flex.hub import manifest as manifest_mod
from flex.hub.manifest import (
    CellEntry,
    ManifestError,
    ManifestSignatureError,
    ChecksumError,
    fetch_manifest,
    diff_manifest,
    download_cell,
    _sha256_file,
    _verify_manifest_signature,
)


def _pub_b64(priv) -> str:
    """base64 of the raw 32-byte ed25519 public key for a private key — the
    form baked into _TRUSTED_PUBLIC_KEYS."""
    from cryptography.hazmat.primitives import serialization

    raw = priv.public_key().public_bytes(
        serialization.Encoding.Raw, serialization.PublicFormat.Raw
    )
    return base64.b64encode(raw).decode()


# =============================================================================
# Manifest protocol
# =============================================================================


class TestCellEntry:
    def test_dataclass_fields(self):
        entry = CellEntry(
            name="test",
            url="https://cells.flex.dev/test.db",
            checksum="sha256:abc123",
            size=1024,
            updated_at="2026-03-12T00:00:00Z",
            description="Test cell",
            cell_type="test",
            freshness="live",
        )
        assert entry.name == "test"
        assert entry.chunk_count is None
        assert entry.source_count is None


class TestFetchManifest:
    def test_parse_valid_manifest(self):
        manifest_data = {
            "version": 1,
            "updated_at": "2026-03-12T00:00:00Z",
            "base_url": "https://cells.flex.dev",
            "cells": {
                "skills-test": {
                    "url": "https://cells.flex.dev/skills-test.db",
                    "checksum": "sha256:abc123",
                    "size": 50000000,
                    "updated_at": "2026-03-12T00:00:00Z",
                    "description": "Skills cell",
                    "cell_type": "skills",
                    "freshness": "live",
                    "chunk_count": 48000,
                    "source_count": 2400,
                },
            },
        }
        raw = json.dumps(manifest_data).encode()

        mock_resp = MagicMock()
        mock_resp.read.return_value = raw
        mock_resp.__enter__ = lambda s: s
        mock_resp.__exit__ = MagicMock(return_value=False)

        with patch("urllib.request.urlopen", return_value=mock_resp), \
             patch.object(manifest_mod, "_verify_manifest_signature",
                          lambda *a, **k: None):  # signing covered by TestManifestSigning
            cells = fetch_manifest("https://test.example.com/manifest.json")

        assert "skills-test" in cells
        entry = cells["skills-test"]
        assert entry.size == 50000000
        assert entry.cell_type == "skills"
        assert entry.chunk_count == 48000

    def test_network_failure_raises_manifest_error(self):
        with patch("urllib.request.urlopen", side_effect=Exception("network")):
            with pytest.raises(ManifestError, match="Failed to fetch"):
                fetch_manifest("https://test.example.com/manifest.json")

    def test_invalid_json_raises_manifest_error(self):
        mock_resp = MagicMock()
        mock_resp.read.return_value = b"not json"
        mock_resp.__enter__ = lambda s: s
        mock_resp.__exit__ = MagicMock(return_value=False)

        with patch("urllib.request.urlopen", return_value=mock_resp), \
             patch.object(manifest_mod, "_verify_manifest_signature",
                          lambda *a, **k: None):  # signing covered by TestManifestSigning
            with pytest.raises(ManifestError, match="Invalid manifest JSON"):
                fetch_manifest("https://test.example.com/manifest.json")

    def test_skips_cells_with_missing_fields(self, capsys):
        manifest_data = {
            "version": 1,
            "cells": {
                "bad-cell": {"url": "https://x.com/bad.db"},  # missing required fields
                "good-cell": {
                    "url": "https://x.com/good.db",
                    "checksum": "sha256:abc",
                    "size": 100,
                    "updated_at": "2026-01-01",
                    "description": "Good",
                    "cell_type": "test",
                },
            },
        }
        raw = json.dumps(manifest_data).encode()

        mock_resp = MagicMock()
        mock_resp.read.return_value = raw
        mock_resp.__enter__ = lambda s: s
        mock_resp.__exit__ = MagicMock(return_value=False)

        with patch("urllib.request.urlopen", return_value=mock_resp), \
             patch.object(manifest_mod, "_verify_manifest_signature",
                          lambda *a, **k: None):  # signing covered by TestManifestSigning
            cells = fetch_manifest("https://test.example.com/manifest.json")

        assert "good-cell" in cells
        assert "bad-cell" not in cells


class TestDiffManifest:
    def _entry(self, name, checksum="sha256:aaa"):
        return CellEntry(
            name=name, url=f"https://x/{name}.db", checksum=checksum,
            size=100, updated_at="2026-01-01", description="",
            cell_type="test", freshness="live",
        )

    def test_new_cell(self):
        remote = {"skills": self._entry("skills")}
        local = []
        result = diff_manifest(remote, local)
        assert result["skills"] == "new"

    def test_current_cell(self):
        remote = {"skills": self._entry("skills", "sha256:aaa")}
        local = [{"name": "skills", "source_url": "https://x/skills.db", "checksum": "sha256:aaa"}]
        result = diff_manifest(remote, local)
        assert result["skills"] == "current"

    def test_stale_cell(self):
        remote = {"skills": self._entry("skills", "sha256:bbb")}
        local = [{"name": "skills", "source_url": "https://x/skills.db", "checksum": "sha256:aaa"}]
        result = diff_manifest(remote, local)
        assert result["skills"] == "stale"

    def test_orphan_cell(self):
        remote = {}
        local = [{"name": "old-cell", "source_url": "https://x/old.db", "checksum": "sha256:aaa"}]
        result = diff_manifest(remote, local)
        assert result["old-cell"] == "orphan"

    def test_local_only_cell_not_in_diff(self):
        """Local cells without source_url are not considered remote."""
        remote = {"skills": self._entry("skills")}
        local = [{"name": "claude_code"}]  # no source_url
        result = diff_manifest(remote, local)
        assert result["skills"] == "new"
        assert "claude_code" not in result


class TestDownloadCell:
    def test_successful_download(self, tmp_path):
        content = b"SQLite format 3\x00" + b"\x00" * 100
        sha = hashlib.sha256(content).hexdigest()

        entry = CellEntry(
            name="test-cell",
            url="https://cells.flex.dev/test-cell.db",
            checksum=f"sha256:{sha}",
            size=len(content),
            updated_at="2026-01-01",
            description="Test",
            cell_type="test",
            freshness="snapshot",
        )

        mock_resp = MagicMock()
        mock_resp.read.side_effect = [content, b""]
        mock_resp.__enter__ = lambda s: s
        mock_resp.__exit__ = MagicMock(return_value=False)

        with patch("urllib.request.urlopen", return_value=mock_resp):
            result = download_cell(entry, tmp_path)

        assert result == tmp_path / "test-cell.db"
        assert result.exists()
        assert result.read_bytes() == content

    def test_checksum_mismatch_raises(self, tmp_path):
        content = b"bad data"
        entry = CellEntry(
            name="bad-cell",
            url="https://cells.flex.dev/bad.db",
            checksum="sha256:0000000000000000000000000000000000000000000000000000000000000000",
            size=len(content),
            updated_at="2026-01-01",
            description="Bad",
            cell_type="test",
            freshness="snapshot",
        )

        mock_resp = MagicMock()
        mock_resp.read.side_effect = [content, b""]
        mock_resp.__enter__ = lambda s: s
        mock_resp.__exit__ = MagicMock(return_value=False)

        with patch("urllib.request.urlopen", return_value=mock_resp):
            with pytest.raises(ChecksumError, match="Checksum mismatch"):
                download_cell(entry, tmp_path)

        # Temp file should be cleaned up
        assert not list(tmp_path.glob("*.tmp"))


class TestSha256File:
    def test_computes_correct_hash(self, tmp_path):
        f = tmp_path / "test.db"
        f.write_bytes(b"hello world")
        expected = hashlib.sha256(b"hello world").hexdigest()
        assert _sha256_file(f) == f"sha256:{expected}"


# =============================================================================
# Access-controlled registry — env-overridable bucket/base_url + auth pull
# =============================================================================


class TestBaseUrlDefaults:
    def test_default_base_url_is_branded_not_raw_r2_hash(self):
        """Default must be the branded hub.getflex.dev endpoint (matching the
        `flex hub` CLI verb), not a raw pub-<hash>.r2.dev URL."""
        import subprocess
        import sys as _sys

        out = subprocess.run(
            [_sys.executable, "-c",
             "import flex.hub.manifest as m; print(m.BASE_URL); print(m.MANIFEST_URL)"],
            capture_output=True, text=True, cwd=str(Path(__file__).parent.parent),
        )
        lines = out.stdout.strip().splitlines()
        assert lines[0] == "https://hub.getflex.dev"
        assert "r2.dev" not in lines[0]
        assert lines[1] == f"{lines[0]}/manifest.json"


class TestAuthenticatedRegistryAccess:
    """FLEX_R2_ENDPOINT/ACCESS_KEY/SECRET_KEY route fetch/download through an
    authenticated boto3 S3 get_object instead of the anonymous public GET."""

    _R2_ENV = {
        "FLEX_R2_ENDPOINT": "https://test.r2.cloudflarestorage.com",
        "FLEX_R2_ACCESS_KEY": "key",
        "FLEX_R2_SECRET_KEY": "secret",
        "FLEX_R2_BUCKET": "private-cells",
    }

    def test_r2_auth_configured_requires_all_three(self):
        from flex.hub.manifest import _r2_auth_configured

        with patch.dict(os.environ, {}, clear=True):
            assert _r2_auth_configured() is False
        with patch.dict(os.environ, self._R2_ENV):
            assert _r2_auth_configured() is True
        partial = {k: v for k, v in self._R2_ENV.items() if k != "FLEX_R2_SECRET_KEY"}
        with patch.dict(os.environ, partial, clear=True):
            assert _r2_auth_configured() is False

    def test_fetch_manifest_uses_authenticated_get_when_configured(self):
        manifest_data = {
            "version": 1,
            "cells": {
                "skills-test": {
                    "url": "s3://private-cells/skills-test.db",
                    "checksum": "sha256:abc123",
                    "size": 100,
                    "updated_at": "2026-01-01",
                    "description": "Skills cell",
                    "cell_type": "skills",
                },
            },
        }
        raw = json.dumps(manifest_data).encode()

        mock_body = MagicMock()
        mock_body.read.return_value = raw
        mock_s3 = MagicMock()
        mock_s3.get_object.return_value = {"Body": mock_body}
        mock_boto3 = MagicMock()
        mock_boto3.client.return_value = mock_s3

        with patch.dict(os.environ, self._R2_ENV), \
             patch.dict("sys.modules", {"boto3": mock_boto3}), \
             patch.object(manifest_mod, "_verify_manifest_signature",
                          lambda *a, **k: None), \
             patch("urllib.request.urlopen", side_effect=AssertionError(
                 "must not fall back to anonymous HTTP when auth is configured")):
            cells = fetch_manifest()

        assert "skills-test" in cells
        # Both the manifest AND its detached sig are fetched over the SAME
        # authenticated channel (never the anonymous public sig URL).
        fetched = {c.kwargs["Key"] for c in mock_s3.get_object.call_args_list}
        assert fetched == {"manifest.json", "manifest.json.sig"}
        assert all(c.kwargs["Bucket"] == "private-cells"
                   for c in mock_s3.get_object.call_args_list)
        # Each authenticated fetch builds a client with the scoped R2 creds.
        mock_boto3.client.assert_called_with(
            "s3",
            endpoint_url="https://test.r2.cloudflarestorage.com",
            aws_access_key_id="key",
            aws_secret_access_key="secret",
        )

    def test_download_cell_uses_authenticated_get_when_configured(self, tmp_path):
        content = b"SQLite format 3\x00" + b"\x00" * 100
        sha = hashlib.sha256(content).hexdigest()
        entry = CellEntry(
            name="test-cell", url="s3://private-cells/test-cell.db",
            checksum=f"sha256:{sha}", size=len(content), updated_at="2026-01-01",
            description="Test", cell_type="test", freshness="snapshot",
        )

        mock_body = MagicMock()
        mock_body.read.return_value = content
        mock_s3 = MagicMock()
        mock_s3.get_object.return_value = {"Body": mock_body}
        mock_boto3 = MagicMock()
        mock_boto3.client.return_value = mock_s3

        with patch.dict(os.environ, self._R2_ENV), \
             patch.dict("sys.modules", {"boto3": mock_boto3}), \
             patch("urllib.request.urlopen", side_effect=AssertionError(
                 "must not fall back to anonymous HTTP when auth is configured")):
            result = download_cell(entry, tmp_path)

        assert result.read_bytes() == content
        mock_s3.get_object.assert_called_once_with(Bucket="private-cells", Key="test-cell.db")

    def test_missing_boto3_raises_manifest_error(self):
        """Auth configured but boto3 unimportable -> clear ManifestError, not a raw ImportError."""
        import builtins
        real_import = builtins.__import__

        def fake_import(name, *args, **kwargs):
            if name == "boto3":
                raise ImportError("no boto3")
            return real_import(name, *args, **kwargs)

        with patch.dict(os.environ, self._R2_ENV), \
             patch.object(builtins, "__import__", side_effect=fake_import):
            with pytest.raises(ManifestError, match="boto3"):
                fetch_manifest()

    def test_missing_bucket_raises_clear_error(self):
        """FLEX_R2_BUCKET has no hardcoded fallback — the public path never
        needs a bucket name, so the auth path must not invent one either."""
        env = {k: v for k, v in self._R2_ENV.items() if k != "FLEX_R2_BUCKET"}
        mock_boto3 = MagicMock()

        with patch.dict(os.environ, env, clear=True), \
             patch.dict("sys.modules", {"boto3": mock_boto3}):
            with pytest.raises(ManifestError, match="FLEX_R2_BUCKET"):
                fetch_manifest()

        mock_boto3.client.assert_not_called()

    def test_authenticated_fetch_verifies_ed25519_signature(self, tmp_path):
        """The auth path ALWAYS verifies: the detached ed25519 sig is fetched
        over the same authenticated channel and MUST verify against the baked
        public key — a valid sig parses, a tampered sig aborts."""
        from cryptography.hazmat.primitives.asymmetric.ed25519 import (
            Ed25519PrivateKey,
        )

        priv = Ed25519PrivateKey.generate()   # throwaway TEST key, never shipped
        pub_b64 = _pub_b64(priv)

        manifest_data = {"version": 1, "cells": {}}
        raw = json.dumps(manifest_data).encode()
        good_sig = base64.b64encode(priv.sign(raw))

        def make_s3(sig_bytes):
            def get_object(Bucket, Key):
                body = MagicMock()
                if Key == "manifest.json":
                    body.read.return_value = raw
                elif Key == "manifest.json.sig":
                    body.read.return_value = sig_bytes
                else:
                    raise AssertionError(f"unexpected key {Key}")
                return {"Body": body}
            s3 = MagicMock()
            s3.get_object.side_effect = get_object
            return s3

        env = {**self._R2_ENV, "FLEX_HOME": str(tmp_path)}

        # Valid signature -> parses cleanly.
        mock_boto3 = MagicMock()
        mock_boto3.client.return_value = make_s3(good_sig)
        with patch.dict(os.environ, env), \
             patch.dict("sys.modules", {"boto3": mock_boto3}), \
             patch.object(manifest_mod, "_TRUSTED_PUBLIC_KEYS", [pub_b64]):
            fetch_manifest()  # must not raise

        # Tampered signature -> abort (fail closed).
        mock_boto3.client.return_value = make_s3(base64.b64encode(b"\x00" * 64))
        with patch.dict(os.environ, env), \
             patch.dict("sys.modules", {"boto3": mock_boto3}), \
             patch.object(manifest_mod, "_TRUSTED_PUBLIC_KEYS", [pub_b64]):
            with pytest.raises(ManifestSignatureError):
                fetch_manifest()


# =============================================================================
# Push provenance — public HTTP, private S3 identity
# =============================================================================


class TestPushProvenanceRepresentation:


    def test_private_pull_uses_exact_bucket_key_and_never_http(self, tmp_path):
        content = b"SQLite format 3\x00" + b"\x00" * 100
        sha = hashlib.sha256(content).hexdigest()
        entry = CellEntry(
            name="sample_shop",
            url="s3://private-bucket/sample_shop.db",
            checksum=f"sha256:{sha}",
            size=len(content),
            updated_at="2026-07-15T00:00:00Z",
            description="Sample shop",
            cell_type="shop",
            freshness="live",
        )
        env = {
            "FLEX_R2_ENDPOINT": "https://test.r2.cloudflarestorage.com",
            "FLEX_R2_ACCESS_KEY": "key",
            "FLEX_R2_SECRET_KEY": "secret",
            "FLEX_R2_BUCKET": "private-bucket",
        }
        mock_body = MagicMock()
        mock_body.read.return_value = content
        mock_s3 = MagicMock()
        mock_s3.get_object.return_value = {"Body": mock_body}
        mock_boto3 = MagicMock()
        mock_boto3.client.return_value = mock_s3

        with patch.dict(os.environ, env, clear=True), \
             patch.dict("sys.modules", {"boto3": mock_boto3}), \
             patch("urllib.request.urlopen", side_effect=AssertionError(
                 "private provenance must never be dereferenced over HTTP")):
            result = download_cell(entry, tmp_path)

        assert result == tmp_path / "sample_shop.db"
        assert result.read_bytes() == content
        mock_s3.get_object.assert_called_once_with(
            Bucket="private-bucket",
            Key="sample_shop.db",
        )


# =============================================================================
# CLI — cmd_hub_pull --all cell filtering
# =============================================================================


class TestCmdHubPullCellFilter:
    def _entry(self, name, checksum="sha256:bbb"):
        return CellEntry(
            name=name, url=f"https://x/{name}.db", checksum=checksum,
            size=100, updated_at="2026-01-01", description="",
            cell_type="test", freshness="live",
        )

    def test_pull_all_with_named_cell_only_touches_that_cell(self, tmp_path):
        """`flex hub pull <cell> --all` must filter to the named cell, not refresh
        every source_url cell: args.cells must not be parsed and ignored."""
        import argparse
        from flex import cli

        remote = {
            "skills": self._entry("skills"),
            "reddit": self._entry("reddit"),
        }
        local = [
            {"name": "skills", "source_url": "https://x/skills.db", "checksum": "sha256:aaa"},
            {"name": "reddit", "source_url": "https://x/reddit.db", "checksum": "sha256:aaa"},
        ]

        downloaded = []
        registered = []

        with patch("flex.hub.manifest.fetch_manifest", return_value=remote), \
             patch("flex.registry.list_cells", return_value=local), \
             patch("flex.hub.manifest.download_cell",
                           side_effect=lambda entry, dest: downloaded.append(entry.name) or tmp_path / f"{entry.name}.db"), \
             patch("flex.registry.register_cell",
                   side_effect=lambda **kw: registered.append(kw["name"])):

            args = argparse.Namespace(cells=["skills"], all=True)
            cli.cmd_hub_pull(args)

        assert downloaded == ["skills"]
        assert registered == ["skills"]

    def test_pull_all_with_no_cells_touches_all_stale_cells(self, tmp_path):
        """`flex hub pull --all` with no named cells → refresh every stale
        source_url cell."""
        import argparse
        from flex import cli

        remote = {
            "skills": self._entry("skills"),
            "reddit": self._entry("reddit"),
        }
        local = [
            {"name": "skills", "source_url": "https://x/skills.db", "checksum": "sha256:aaa"},
            {"name": "reddit", "source_url": "https://x/reddit.db", "checksum": "sha256:aaa"},
        ]

        downloaded = []

        with patch("flex.hub.manifest.fetch_manifest", return_value=remote), \
             patch("flex.registry.list_cells", return_value=local), \
             patch("flex.hub.manifest.download_cell",
                           side_effect=lambda entry, dest: downloaded.append(entry.name) or tmp_path / f"{entry.name}.db"), \
             patch("flex.registry.register_cell"):

            args = argparse.Namespace(cells=[], all=True)
            cli.cmd_hub_pull(args)

        assert sorted(downloaded) == ["reddit", "skills"]


# =============================================================================
# PUSH — a manifest `url` must point at where the object actually IS
# =============================================================================


# =============================================================================
# CLI — cmd_hub_pull MUST FAIL LOUD
#
# Invariant: never ask for N, write 0 and exit 0. A pull that changed
# nothing must never look like a pull that worked.
# =============================================================================


def test_an_unsigned_list_is_pulled_from_only_when_asked(monkeypatch):
    import argparse
    from flex import cli
    from flex.hub import manifest
    pulled = []
    monkeypatch.setattr(cli, "cmd_hub_pull", lambda args: pulled.append(args.unsigned))
    monkeypatch.setattr(manifest, "_TRUSTED_PUBLIC_KEYS", [])
    with pytest.raises(SystemExit) as refused:
        cli.cmd_hub(argparse.Namespace(hub_action="pull", unsigned=False))
    assert "--unsigned" in str(refused.value) and pulled == []
    cli.cmd_hub(argparse.Namespace(hub_action="pull", unsigned=True))
    monkeypatch.setattr(manifest, "_TRUSTED_PUBLIC_KEYS", ["a key"])
    cli.cmd_hub(argparse.Namespace(hub_action="pull", unsigned=False))
    assert pulled == [True, False]


class TestCmdHubPullFailsLoud:
    def _entry(self, name, checksum="sha256:bbb"):
        return CellEntry(
            name=name, url=f"https://x/{name}.db", checksum=checksum,
            size=100, updated_at="2026-01-01", description="",
            cell_type="test", freshness="live",
        )

    # -- GUARD 1: named-but-absent cell -> loud error + non-zero exit ---------

    def test_named_cells_absent_from_manifest_exit_nonzero(self, tmp_path, capsys):
        """A pull without R2 creds (a shell that does not load the environment file)
        falls back to the PUBLIC manifest, where named private cells are missing.

        Asking for cells and writing none MUST NOT exit 0."""
        import argparse
        from flex import cli

        wanted = [f"store_{n}" for n in range(1, 5)]
        public_manifest = {"tools": self._entry("tools")}   # the creds-less view

        downloaded = []

        with patch("flex.hub.manifest.fetch_manifest", return_value=public_manifest), \
             patch("flex.hub.manifest._r2_auth_configured", return_value=False), \
             patch("flex.registry.list_cells", return_value=[]), \
             patch("flex.hub.manifest.download_cell",
                   side_effect=lambda entry, dest: downloaded.append(entry.name)), \
             patch("flex.registry.register_cell"):

            args = argparse.Namespace(cells=wanted, all=False)
            with pytest.raises(SystemExit) as exc:
                cli.cmd_hub_pull(args)

        assert exc.value.code != 0, "cells were asked for, none written, and the exit was 0"
        assert downloaded == [], "nothing should have been downloaded"
        err = capsys.readouterr().err
        for name in wanted:
            assert name in err, f"the error must NAME the missing cell {name}"

    def test_pull_all_named_absent_also_exits_nonzero(self, tmp_path, capsys):
        """`pull --all <cells>` without creds fails the same way: diff_manifest against
        the public manifest classifies nothing stale. It must not report success."""
        import argparse
        from flex import cli

        public_manifest = {"tools": self._entry("tools")}
        local = [{"name": "store_1", "source_url": "https://x/store_1.db",
                  "checksum": "sha256:aaa"}]
        downloaded = []

        with patch("flex.hub.manifest.fetch_manifest", return_value=public_manifest), \
             patch("flex.hub.manifest._r2_auth_configured", return_value=False), \
             patch("flex.registry.list_cells", return_value=local), \
             patch("flex.hub.manifest.download_cell",
                   side_effect=lambda entry, dest: downloaded.append(entry.name)), \
             patch("flex.registry.register_cell"):

            args = argparse.Namespace(cells=["store_1"], all=True)
            with pytest.raises(SystemExit) as exc:
                cli.cmd_hub_pull(args)

        assert exc.value.code != 0
        assert downloaded == []

    def test_partial_present_installs_and_still_exits_nonzero(self, tmp_path, capsys):
        """A cell that DID resolve still installs — we don't roll back good work — but
        the run exits non-zero and names what was missed."""
        import argparse
        from flex import cli

        remote = {"tools": self._entry("tools")}
        downloaded = []

        with patch("flex.hub.manifest.fetch_manifest", return_value=remote), \
             patch("flex.hub.manifest._r2_auth_configured", return_value=False), \
             patch("flex.registry.list_cells", return_value=[]), \
             patch("flex.hub.manifest.download_cell",
                   side_effect=lambda entry, dest: downloaded.append(entry.name) or tmp_path / "x.db"), \
             patch("flex.registry.register_cell"):

            args = argparse.Namespace(cells=["tools", "store_1"], all=False)
            with pytest.raises(SystemExit) as exc:
                cli.cmd_hub_pull(args)

        assert exc.value.code != 0
        assert downloaded == ["tools"], "the resolvable cell must still install"
        assert "store_1" in capsys.readouterr().err

    # -- BOUNDARY: the anonymous public path must NOT regress -----------------

    def test_anonymous_public_pull_of_public_cell_still_succeeds(self, tmp_path):
        """A public user with no creds pulling the one public cell must still work
        cleanly — exit 0, no error. ONLY a named-but-ABSENT cell errors."""
        import argparse
        from flex import cli

        remote = {"tools": self._entry("tools")}
        downloaded = []

        with patch("flex.hub.manifest.fetch_manifest", return_value=remote), \
             patch("flex.hub.manifest._r2_auth_configured", return_value=False), \
             patch("flex.registry.list_cells", return_value=[]), \
             patch("flex.hub.manifest.download_cell",
                   side_effect=lambda entry, dest: downloaded.append(entry.name) or tmp_path / "tools.db"), \
             patch("flex.registry.register_cell"):

            args = argparse.Namespace(cells=["tools"], all=False)
            cli.cmd_hub_pull(args)          # must NOT raise SystemExit

        assert downloaded == ["tools"]

    # -- GUARD 2: provenance. Must be NON-VACUOUS — prove it fires where -----
    # -- guard 1 CANNOT: a name collision across registries. -----------------

    def test_private_origin_cell_refused_against_public_manifest(self, tmp_path):
        """NAME COLLISION, the case guard 1 cannot catch. A private cell whose name
        ALSO exists in the public manifest. Guard 1 passes (the name IS in the
        manifest). Without provenance we would silently fetch the PUBLIC impostor and
        register it OVER the private cell, with an identical source_url, so the
        substitution is undetectable afterwards.

        origin='private' + creds-less (public) resolution => REFUSE."""
        import argparse
        from flex import cli

        public_manifest = {"store_1": self._entry("store_1")}  # the impostor
        local = [{"name": "store_1", "source_url": "https://hub.getflex.dev/store_1.db",
                  "checksum": "sha256:aaa", "origin": "private"}]
        downloaded = []

        with patch("flex.hub.manifest.fetch_manifest", return_value=public_manifest), \
             patch("flex.hub.manifest._r2_auth_configured", return_value=False), \
             patch("flex.registry.list_cells", return_value=local), \
             patch("flex.hub.manifest.download_cell",
                   side_effect=lambda entry, dest: downloaded.append(entry.name)), \
             patch("flex.registry.register_cell"):

            args = argparse.Namespace(cells=["store_1"], all=False)
            with pytest.raises(SystemExit) as exc:
                cli.cmd_hub_pull(args)

        assert exc.value.code != 0
        assert downloaded == [], "must NOT fetch the public impostor over a private cell"

    def test_legacy_null_origin_does_not_brick_existing_installs(self, tmp_path):
        """A migration must never brick an existing install. origin=NULL (legacy row)
        is UNKNOWN, not a violation — do not enforce. Enforce only on a positively
        stamped 'private'."""
        import argparse
        from flex import cli

        remote = {"tools": self._entry("tools")}
        local = [{"name": "tools", "source_url": "https://x/tools.db",
                  "checksum": "sha256:aaa", "origin": None}]
        downloaded = []

        with patch("flex.hub.manifest.fetch_manifest", return_value=remote), \
             patch("flex.hub.manifest._r2_auth_configured", return_value=False), \
             patch("flex.registry.list_cells", return_value=local), \
             patch("flex.hub.manifest.download_cell",
                   side_effect=lambda entry, dest: downloaded.append(entry.name) or tmp_path / "tools.db"), \
             patch("flex.registry.register_cell"):

            args = argparse.Namespace(cells=["tools"], all=False)
            cli.cmd_hub_pull(args)          # must NOT raise

        assert downloaded == ["tools"]

    # -- GUARD 3: private intent + broken creds -> abort, don't fall back ----

    def test_bucket_set_but_creds_missing_aborts(self, monkeypatch):
        """FLEX_R2_BUCKET expresses PRIVATE INTENT. If the creds are absent or invalid we
        must abort, NOT silently degrade to the public registry.

        (This guard does not fire when FLEX_R2_BUCKET is unset too.)"""
        import argparse
        from flex import cli

        monkeypatch.setenv("FLEX_R2_BUCKET", "private-bucket")
        monkeypatch.delenv("FLEX_R2_ENDPOINT", raising=False)
        monkeypatch.delenv("FLEX_R2_ACCESS_KEY", raising=False)
        monkeypatch.delenv("FLEX_R2_SECRET_KEY", raising=False)

        args = argparse.Namespace(cells=["store_1"], all=False)
        with pytest.raises(SystemExit) as exc:
            cli.cmd_hub_pull(args)

        assert exc.value.code != 0


# =============================================================================
# Registry extension
# =============================================================================


class TestRegistryExtension:
    def test_register_with_source_url_and_checksum(self, tmp_path):
        """Registry accepts and stores source_url and checksum."""
        # Override FLEX_HOME to use temp dir
        from flex import registry
        old_home = registry.FLEX_HOME
        old_cells = registry.CELLS_DIR
        old_reg = registry.REGISTRY_DB

        try:
            registry.FLEX_HOME = tmp_path
            registry.CELLS_DIR = tmp_path / "cells"
            registry.REGISTRY_DB = tmp_path / "registry.db"

            # Create a fake cell file
            (tmp_path / "cells").mkdir()
            cell_path = tmp_path / "cells" / "test.db"
            cell_path.write_bytes(b"")

            cell_id = registry.register_cell(
                name="test-cell",
                path=str(cell_path),
                cell_type="test",
                description="Test cell",
                source_url="https://cells.flex.dev/test.db",
                checksum="sha256:abc123",
            )
            assert cell_id

            # Verify stored
            cells = registry.list_cells()
            cell = next(c for c in cells if c["name"] == "test-cell")
            assert cell["source_url"] == "https://cells.flex.dev/test.db"
            assert cell["checksum"] == "sha256:abc123"

        finally:
            registry.FLEX_HOME = old_home
            registry.CELLS_DIR = old_cells
            registry.REGISTRY_DB = old_reg

    def test_migration_adds_columns(self, tmp_path):
        """Migration adds source_url and checksum columns to existing registry."""
        from flex import registry
        old_home = registry.FLEX_HOME
        old_cells = registry.CELLS_DIR
        old_reg = registry.REGISTRY_DB

        try:
            registry.FLEX_HOME = tmp_path
            registry.CELLS_DIR = tmp_path / "cells"
            registry.REGISTRY_DB = tmp_path / "registry.db"

            # Create registry without new columns (simulating old schema)
            tmp_path.mkdir(exist_ok=True)
            db = sqlite3.connect(str(tmp_path / "registry.db"))
            db.execute("""CREATE TABLE IF NOT EXISTS cells (
                id TEXT PRIMARY KEY, name TEXT UNIQUE NOT NULL,
                path TEXT NOT NULL, corpus_path TEXT, cell_type TEXT,
                description TEXT, created_at TEXT NOT NULL, updated_at TEXT NOT NULL
            )""")
            db.commit()
            db.close()

            # Opening registry should run migrations
            reg_db = registry._open_registry()
            # Check columns exist
            cols = {r[1] for r in reg_db.execute("PRAGMA table_info(cells)").fetchall()}
            assert "source_url" in cols
            assert "checksum" in cols
            reg_db.close()

        finally:
            registry.FLEX_HOME = old_home
            registry.CELLS_DIR = old_cells
            registry.REGISTRY_DB = old_reg


# =============================================================================
# Push (unit tests — no actual R2 uploads)
# =============================================================================


# =============================================================================
# ed25519 manifest signing — the asymmetric trust root (fail closed)
# =============================================================================
class TestManifestSigning:
    """Ground-truth matrix for the ed25519 verify/sign path. Every case uses a
    throwaway TEST keypair generated in-test (no real/deploy keys); the baked
    _TRUSTED_PUBLIC_KEYS constant is patched to the test public key."""

    @staticmethod
    def _keypair():
        from cryptography.hazmat.primitives.asymmetric.ed25519 import (
            Ed25519PrivateKey,
        )
        priv = Ed25519PrivateKey.generate()
        return priv, _pub_b64(priv)

    # 1. round-trip -----------------------------------------------------------
    def test_round_trip_verifies(self):
        priv, pub = self._keypair()
        raw = b'{"version": 1, "cells": {}}'
        sig = base64.b64encode(priv.sign(raw))
        # must not raise
        _verify_manifest_signature(raw, sig_bytes=sig, trusted_keys=[pub])

    # 2. forge / tamper -------------------------------------------------------
    def test_tampered_manifest_rejected(self):
        priv, pub = self._keypair()
        raw = b'{"cells": {"tools": {"checksum": "sha256:aaaa"}}}'
        sig = base64.b64encode(priv.sign(raw))
        forged = raw.replace(b"aaaa", b"bbbb")  # attacker flips one byte
        with pytest.raises(ManifestSignatureError, match="mismatch"):
            _verify_manifest_signature(forged, sig_bytes=sig, trusted_keys=[pub])

    # 3. wrong key ------------------------------------------------------------
    def test_wrong_key_rejected(self):
        priv, _ = self._keypair()
        _, other_pub = self._keypair()  # baked key belongs to a different pair
        raw = b'{"version": 1}'
        sig = base64.b64encode(priv.sign(raw))
        with pytest.raises(ManifestSignatureError, match="mismatch"):
            _verify_manifest_signature(raw, sig_bytes=sig, trusted_keys=[other_pub])

    # 4. missing sig (fail closed) --------------------------------------------
    def test_missing_sig_fetch_fails_closed(self):
        _, pub = self._keypair()
        raw = b'{"version": 1}'

        def boom(*a, **k):
            raise OSError("404 Not Found")

        with patch("urllib.request.urlopen", side_effect=boom):
            with pytest.raises(ManifestSignatureError, match="Failed to fetch"):
                _verify_manifest_signature(raw, trusted_keys=[pub])

    # 5. malformed sig --------------------------------------------------------
    def test_malformed_sig_rejected(self):
        _, pub = self._keypair()
        raw = b'{"version": 1}'
        with pytest.raises(ManifestSignatureError, match="Malformed"):
            _verify_manifest_signature(raw, sig_bytes=b"not!base64!", trusted_keys=[pub])

    # 6. no trusted key baked -> hard fail closed -----------------------------
    def test_no_trusted_key_tolerates_checksum_only(self, capsys):
        # DORMANT posture: with NO baked key, signature verification is
        # SKIPPED (not fail-closed) and warns once; checksum is the guarantee.
        priv, _ = self._keypair()
        raw = b'{"version": 1}'
        sig = base64.b64encode(priv.sign(raw))
        # returns normally (no raise), even with a valid-looking sig present
        assert _verify_manifest_signature(raw, sig_bytes=sig, trusted_keys=[]) is None
        # and with NO sig supplied at all — still tolerant, no network fetch
        assert _verify_manifest_signature(raw, sig_bytes=b"", trusted_keys=[]) is None
        warn = capsys.readouterr().err
        assert "not signature-verified" in warn and "checksum only" in warn
        # the shipped default is empty, so signing is dormant
        assert manifest_mod._TRUSTED_PUBLIC_KEYS == []

    def test_checksum_enforced_when_signing_dormant(self, tmp_path):
        # Even with signing dormant, download_cell still rejects a checksum
        # mismatch — SHA-256 checksum is then the integrity guarantee, on
        # every pull, independent of signature verification.
        content = b"tampered-bytes"
        entry = CellEntry(
            name="x", url="https://h/x.db", checksum="sha256:" + "0" * 64,
            size=len(content), updated_at="2026-01-01", description="",
            cell_type="t", freshness="snapshot",
        )
        mock_resp = MagicMock()
        mock_resp.read.side_effect = [content, b""]
        mock_resp.__enter__ = lambda s: s
        mock_resp.__exit__ = MagicMock(return_value=False)
        with patch("urllib.request.urlopen", return_value=mock_resp):
            with pytest.raises(ChecksumError):
                download_cell(entry, tmp_path)

    # 7. rotation: any trusted key verifies -----------------------------------
    def test_rotation_any_trusted_key_verifies(self):
        priv_old, pub_old = self._keypair()
        priv_new, pub_new = self._keypair()
        raw = b'{"version": 1}'
        # a sig from the NEW key verifies while BOTH are trusted
        sig_new = base64.b64encode(priv_new.sign(raw))
        _verify_manifest_signature(raw, sig_bytes=sig_new, trusted_keys=[pub_old, pub_new])
        # a retired key no longer verifies once dropped from the trust set
        sig_old = base64.b64encode(priv_old.sign(raw))
        with pytest.raises(ManifestSignatureError):
            _verify_manifest_signature(raw, sig_bytes=sig_old, trusted_keys=[pub_new])

    # 8a. anonymous HTTP path enforces verify ---------------------------------
    def test_anonymous_http_path_enforces_verify(self):
        priv, pub = self._keypair()
        manifest_data = {"version": 1, "cells": {}}
        raw = json.dumps(manifest_data).encode()
        good_sig = base64.b64encode(priv.sign(raw))

        class _Resp:
            def __init__(self, data):
                self._data = data
            def read(self, *a):
                return self._data
            def __enter__(self):
                return self
            def __exit__(self, *a):
                return False

        def fake_urlopen(req, timeout=None):
            url = req.full_url if hasattr(req, "full_url") else req
            if url.endswith(".sig"):
                return _Resp(good_sig)
            return _Resp(raw)

        env = {k: "" for k in ("FLEX_R2_ENDPOINT", "FLEX_R2_ACCESS_KEY", "FLEX_R2_SECRET_KEY")}
        with patch.dict(os.environ, env), \
             patch("urllib.request.urlopen", side_effect=fake_urlopen), \
             patch.object(manifest_mod, "_TRUSTED_PUBLIC_KEYS", [pub]):
            fetch_manifest()  # verifies, must not raise

        # tamper the body served over HTTP -> abort
        bad_raw = raw.replace(b'"version": 1', b'"version": 9')
        def fake_urlopen_bad(req, timeout=None):
            url = req.full_url if hasattr(req, "full_url") else req
            return _Resp(good_sig) if url.endswith(".sig") else _Resp(bad_raw)
        with patch.dict(os.environ, env), \
             patch("urllib.request.urlopen", side_effect=fake_urlopen_bad), \
             patch.object(manifest_mod, "_TRUSTED_PUBLIC_KEYS", [pub]):
            with pytest.raises(ManifestSignatureError):
                fetch_manifest()

    # 8b. publish fail-closed: no signing key -> nothing uploaded -------------

    # bonus: publish signs, and the sig round-trips through verify ------------
