"""Install and read the saved queries of a Flex cell's ``_presets`` table.

Files may seed this relation while compiling a cell; the SQL stored in the
database is the authority. flexSQL runs them.
"""

import re
import sqlite3
from pathlib import Path


def parse_preset(text: str, name: str) -> dict:
    """Parse annotated SQL text into the established preset contract."""
    preset = {
        'name': name,
        'description': '',
        'params': '',
        'multi': False,
        'queries': [],
        'defaults': {}
    }

    current_query_name = None
    current_sql_lines = []

    for line in text.split('\n'):
        stripped = line.strip()

        # Parse annotations
        if stripped.startswith('-- @'):
            match = re.match(r'-- @(\w+):\s*(.+)', stripped)
            if match:
                key, value = match.group(1), match.group(2).strip()
                if key == 'name':
                    preset['name'] = value
                elif key == 'description':
                    preset['description'] = value
                elif key == 'multi':
                    preset['multi'] = value.lower() == 'true'
                elif key == 'query':
                    # Save previous query
                    if current_query_name is not None and current_sql_lines:
                        sql = '\n'.join(current_sql_lines).strip()
                        if sql:
                            preset['queries'].append({
                                'name': current_query_name,
                                'sql': sql
                            })
                    current_query_name = value
                    current_sql_lines = []
                elif key in ('param', 'params'):
                    preset['params'] = value
                    # Parse "name (default: value)" patterns
                    for part in value.split(','):
                        part = part.strip()
                        default_match = re.match(
                            r'(\w+)\s*\(default:\s*(.+?)\)', part)
                        if default_match:
                            pname = default_match.group(1)
                            pval = default_match.group(2).strip()
                            try:
                                preset['defaults'][pname] = int(pval)
                            except ValueError:
                                preset['defaults'][pname] = pval
            continue

        # Skip empty comment lines
        if stripped == '--':
            continue

        current_sql_lines.append(line)

    # Save last query.
    # If no -- @query: was ever seen, this is a single-query preset — use 'default'.
    final_name = current_query_name if current_query_name is not None else 'default'
    if current_sql_lines:
        sql = '\n'.join(current_sql_lines).strip()
        if sql:
            preset['queries'].append({
                'name': final_name,
                'sql': sql
            })

    return preset


class PresetLoader:
    """Read the saved queries of a database."""

    def __init__(self, db: sqlite3.Connection, **_compat):
        self.db = db
        self._cache: dict[str, dict] = {}

    def list_presets(self) -> list[str]:
        """List the SQL programs stored in this database."""
        try:
            rows = self.db.execute("SELECT name FROM _presets ORDER BY name").fetchall()
            return [str(row[0]) for row in rows]
        except sqlite3.OperationalError:
            return []

    def load(self, name: str) -> dict:
        """
        Load a preset from the database.

        Returns:
            {
                'name': str,
                'description': str,
                'multi': bool,
                'queries': [{'name': str, 'sql': str}, ...],
                'defaults': {}
            }
        """
        if name in self._cache:
            return self._cache[name]

        row = self.db.execute(
            "SELECT description, params, sql FROM _presets WHERE name = ?", (name,)
        ).fetchone()
        if row is None:
            raise KeyError(f"Preset not found: {name}")

        text = row[2]
        preset = self._parse(text, name)
        # Programmatically installed presets store their contract in table
        # columns rather than SQL annotations. Those columns are equally
        # authoritative and must drive validation/default interpolation.
        if not preset.get('description'):
            preset['description'] = row[0] or ''
        if not preset.get('params') and row[1]:
            preset['params'] = row[1]
            for part in row[1].split(','):
                match = re.match(r'(\w+)\s*\(default:\s*(.+?)\)', part.strip())
                if not match:
                    continue
                key, value = match.groups()
                try:
                    preset['defaults'][key] = int(value)
                except ValueError:
                    preset['defaults'][key] = value.strip()
        self._cache[name] = preset
        return preset

    @staticmethod
    def _parse(text: str, name: str) -> dict:
        """Compatibility entry point for callers that used the old static parser."""
        return parse_preset(text, name)


def install_presets(
    db: sqlite3.Connection,
    preset_dir: Path,
    *,
    commit: bool = True,
    record_operation: bool = True,
):
    """Compile annotated ``.sql`` files into the database query catalog."""
    preset_dir = Path(preset_dir)
    if not preset_dir.exists():
        return

    installed = []
    for f in sorted(preset_dir.glob('*.sql')):
        text = f.read_text()
        # Extract name, description, and params from annotations
        parsed = parse_preset(text, f.stem)
        db.execute(
            "INSERT OR REPLACE INTO _presets (name, description, params, sql) VALUES (?, ?, ?, ?)",
            (parsed['name'], parsed['description'], parsed.get('params', ''), text)
        )
        installed.append(parsed['name'])
    if commit:
        db.commit()

    if installed and record_operation:
        from flex.core import log_op
        log_op(db, 'install_presets', '_presets',
               params={'presets': installed, 'source_dir': str(preset_dir)},
               rows_affected=len(installed), source='presets.py')
