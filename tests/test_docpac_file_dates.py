import sqlite3

import pytest

from flex.modules.docpac.compile.classify import (
    heal_invalid_file_dates,
    record_file_date_health,
    validate_file_date,
)


pytestmark = [pytest.mark.unit, pytest.mark.docpac]


@pytest.mark.parametrize("raw", ["260211", "260211-1538", "20260211", "2026-02-11"])
def test_supported_file_dates_are_preserved(raw):
    assert validate_file_date(raw) == raw


@pytest.mark.parametrize("raw", ["620210", "261332", "2099-01-01", "not-a-date"])
def test_invalid_or_implausible_file_dates_are_rejected(raw):
    assert validate_file_date(raw) is None


def test_rejection_is_queryable_and_existing_rows_heal():
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE _raw_sources (source_id TEXT PRIMARY KEY, file_date TEXT)")
    conn.executemany("INSERT INTO _raw_sources VALUES (?,?)", [
        ("good", "260211"),
        ("bad", "620210"),
    ])

    assert heal_invalid_file_dates(conn) == 1
    assert conn.execute(
        "SELECT file_date FROM _raw_sources WHERE source_id='bad'"
    ).fetchone()[0] is None
    assert conn.execute(
        "SELECT observed_value FROM _health_defects "
        "WHERE kind='invalid_file_date' AND subject_id='bad'"
    ).fetchone()[0] == "620210"

    assert record_file_date_health(conn, "bad", "260212") == "260212"
    assert conn.execute(
        "SELECT COUNT(*) FROM _health_defects WHERE subject_id='bad'"
    ).fetchone()[0] == 0
