"""The queries on a session skill's page run on a database of that kind. The two searches are flexSQL's, and are left to its tests."""
import re
import sqlite3
from pathlib import Path

import pytest

from flex.modules.claude_code import ENRICHMENT_STUBS
from flex.modules.claude_code.compile import worker
from flex.views import install_views

SKILLS = Path(__file__).resolve().parents[1] / "flex" / "ai" / "skills"


@pytest.mark.parametrize("skill", ["flex-sessions-codex", "flex-sessions-pi"])
def test_the_pages_plain_queries_run(tmp_path, skill):
    db = sqlite3.connect(tmp_path / "sessions.db")
    worker._ensure_core_tables(db)
    worker._ensure_content_tables(db)
    for ddl in ENRICHMENT_STUBS:
        db.execute(ddl)
    install_views(db, worker._NATIVE_VIEW_DIR.with_name("views"))
    queries = re.findall(r"^```sql\n(.*?)^```", (SKILLS / skill / "SKILL.md").read_text(), re.M | re.S)
    plain = [re.sub(r"<[a-z][^<>=\n]*>", "1", q) for q in queries if not re.search(r"keyword\(|vec_ops\(", q)]
    if not queries:
        pytest.skip("this page has no queries")
    assert plain
    for query in plain:
        db.execute(query).fetchall()
    db.close()
