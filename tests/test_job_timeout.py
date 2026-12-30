"""How long the worker lets each kind of job run."""
from flex.lifecycle_worker import job_timeout


def test_the_embedding_job_has_time_for_the_daily_enrichment(monkeypatch):
    monkeypatch.delenv("FLEX_LOCAL_JOB_TIMEOUT_S", raising=False)
    assert job_timeout("semantic", {}) == 900
    assert job_timeout("events", {}) == job_timeout("reconcile", {}) == 300
    monkeypatch.setenv("FLEX_LOCAL_JOB_TIMEOUT_S", "42")
    assert job_timeout("semantic", {}) == job_timeout("events", {}) == 42
