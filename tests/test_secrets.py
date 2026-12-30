import pytest


pytestmark = pytest.mark.unit


def test_lookup_secret_reads_flex_secrets(monkeypatch, tmp_path):
    from flex.secrets import lookup_secret

    flex_home = tmp_path / "flex-home"
    flex_home.mkdir()
    (flex_home / "secrets").write_text("DEMO_TOKEN=secret-value\n")

    monkeypatch.setenv("FLEX_HOME", str(flex_home))
    monkeypatch.delenv("DEMO_TOKEN", raising=False)

    result = lookup_secret("DEMO_TOKEN", set_env=True)

    assert result.value == "secret-value"
    assert result.source == "secrets:DEMO_TOKEN"


def test_lookup_secret_reads_flex_secrets_env(monkeypatch, tmp_path):
    from flex.secrets import lookup_secret

    flex_home = tmp_path / "flex-home"
    flex_home.mkdir()
    (flex_home / "secrets.env").write_text("DEMO_TOKEN=env-file-value\n")

    monkeypatch.setenv("FLEX_HOME", str(flex_home))
    monkeypatch.delenv("DEMO_TOKEN", raising=False)

    result = lookup_secret("DEMO_TOKEN", set_env=True)

    assert result.value == "env-file-value"
    assert result.source == "secrets:DEMO_TOKEN"


def test_lookup_secret_loads_op_service_account_token(monkeypatch, tmp_path):
    from flex import secrets

    flex_home = tmp_path / "flex-home"
    flex_home.mkdir()
    (flex_home / "sa-token").write_text("service-token\n")

    monkeypatch.setenv("FLEX_HOME", str(flex_home))
    monkeypatch.delenv("OP_SERVICE_ACCOUNT_TOKEN", raising=False)
    monkeypatch.delenv("DEMO_TOKEN", raising=False)

    calls = []

    def fake_run(cmd, **kwargs):
        calls.append(cmd)

        class Proc:
            returncode = 0
            stdout = "resolved\n"
            stderr = ""

        return Proc()

    monkeypatch.setattr(secrets.subprocess, "run", fake_run)

    result = secrets.lookup_secret("DEMO_TOKEN", op="op://vault/Demo/API Token")

    assert result.value == "resolved"
    assert calls[0][:2] == ["op", "read"]
    assert secrets.os.environ["OP_SERVICE_ACCOUNT_TOKEN"] == "service-token"


def test_check_secret_specs_accepts_any_available_alternative(monkeypatch, tmp_path):
    from flex.secrets import check_secret_specs

    monkeypatch.setenv("FLEX_HOME", str(tmp_path / "flex-home"))
    monkeypatch.delenv("A_TOKEN", raising=False)
    monkeypatch.setenv("B_TOKEN", "available")

    missing = check_secret_specs({
        "backend": {
            "any_of": [
                {"name": "A_TOKEN", "env": "A_TOKEN"},
                {"name": "B_TOKEN", "env": "B_TOKEN"},
            ],
        },
    })

    assert missing == []
