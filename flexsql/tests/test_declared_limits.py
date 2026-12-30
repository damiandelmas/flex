"""Pins declared resource defaults of flexSQL."""

from __future__ import annotations

from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parents[1]


class DeclaredLimitTests(unittest.TestCase):
    def test_readme_states_each_default(self) -> None:
        readme = (ROOT / "README.md").read_text()
        for row in ("| `FLEXSQL_MMR_MAX_ROWS` | 100000 |",):
            self.assertIn(row, readme)


if __name__ == "__main__":
    unittest.main()
