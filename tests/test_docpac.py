"""
Tests for flex/compile/docpac.py

Tests parse_docpac(): walk a doc-pac directory, map folders to semantic metadata.

Contract:
  parse_docpac(root, pattern='**/*.md') -> list[DocPacEntry]
  DocPacEntry: path, temporal, doc_type, title, file_date, skip

Key principles tested:
  - Temporal identity is relative (frame resets at doc-pac boundaries)
  - Any dir with indicator folders (changes/, current/, intended/) is a boundary
  - file_date (calendar) and temporal (semantic) are separate dimensions
  - Facets are NOT auto-detected (domain concept, assigned by init script)

Run with: pytest tests/test_docpac.py -v
"""
import pytest
from pathlib import Path


def _can_import():
    try:
        from flex.compile.docpac import parse_docpac, DocPacEntry
        return True
    except ImportError:
        return False


pytestmark = [
    pytest.mark.skipif(not _can_import(), reason="flex.compile.docpac not yet implemented (Plan 1)"),
    pytest.mark.unit,
    pytest.mark.docpac,
]


# =============================================================================
# Fixtures
# =============================================================================

@pytest.fixture
def docpac_tree(tmp_path):
    """Create a realistic doc-pac folder structure with .md files."""
    root = tmp_path / "context"
    # changes/code — past, changelog
    (root / "changes" / "code").mkdir(parents=True)
    (root / "changes" / "code" / "refactor-log.md").write_text("# Refactor log")

    # intended/design — future, design
    (root / "intended" / "design").mkdir(parents=True)
    (root / "intended" / "design" / "new-idea.md").write_text("# Design idea")

    # changes/testing — past, testing
    (root / "changes" / "testing").mkdir(parents=True)
    (root / "changes" / "testing" / "test-results.md").write_text("# Test results")

    # current — present, architecture
    (root / "current").mkdir(parents=True)
    (root / "current" / "architecture.md").write_text("# Architecture")
    (root / "current" / "schema.md").write_text("# Schema")

    # intended/proximate — future, plan
    (root / "intended" / "proximate").mkdir(parents=True)
    (root / "intended" / "proximate" / "migration.md").write_text("# Migration plan")

    # onboard — exogenous, onboard
    (root / "onboard" / "2026-05-20-1019").mkdir(parents=True)
    (root / "onboard" / "2026-05-20-1019" / "plan-056-implement.md").write_text("# Onboard")

    # issues — past, issue
    (root / "issues" / "2026-05-26-docpac").mkdir(parents=True)
    (root / "issues" / "2026-05-26-docpac" / "issue.md").write_text("# Issue")

    # logs — past, log
    (root / "logs" / "usage").mkdir(parents=True)
    (root / "logs" / "usage" / "capture.md").write_text("# Capture")

    # knowledge — exogenous, knowledge
    (root / "knowledge").mkdir(parents=True)
    (root / "knowledge" / "sqlite-fts.md").write_text("# SQLite FTS5 reference")

    # buffer — skip
    (root / "buffer").mkdir(parents=True)
    (root / "buffer" / "scratch.md").write_text("# Scratch notes")

    # _raw — skip
    (root / "_raw").mkdir(parents=True)
    (root / "_raw" / "dump.md").write_text("raw data")

    return root


@pytest.fixture
def nested_docpac(tmp_path):
    """Doc-pac with nested doc-pacs under intended/proximate/ and plans/."""
    root = tmp_path / "context"

    # Top-level current (makes root a doc-pac)
    (root / "current").mkdir(parents=True)
    (root / "current" / "arch.md").write_text("# Top arch")

    # Nested under intended/proximate/sql-first/ — IS a doc-pac
    feature = root / "intended" / "proximate" / "sql-first"
    (feature / "changes" / "code").mkdir(parents=True)
    (feature / "changes" / "code" / "sql-change.md").write_text("# SQL change")
    (feature / "current").mkdir(parents=True)
    (feature / "current" / "status.md").write_text("# SQL status")

    # Nested under plans/plan-a/ — also a doc-pac
    plan = root / "plans" / "plan-a"
    (plan / "changes" / "code").mkdir(parents=True)
    (plan / "changes" / "code" / "impl-log.md").write_text("# Implementation log")
    (plan / "current").mkdir(parents=True)
    (plan / "current" / "progress.md").write_text("# Progress")
    (plan / "intended").mkdir(parents=True)
    (plan / "intended" / "next-steps.md").write_text("# Next")

    return root


# =============================================================================
# Folder Mapping Tests
# =============================================================================

class TestFolderMapping:
    """Folder names map to the (category, subtype) coordinate; temporal derives
    from category; doc_type is the compound 'category.subtype'."""

    def test_changes_code_is_change_code(self, docpac_tree):
        from flex.compile.docpac import parse_docpac
        entries = parse_docpac(str(docpac_tree))
        code_entries = [e for e in entries if 'changes/code' in e.path]
        assert len(code_entries) == 1
        assert code_entries[0].temporal == 'past'
        assert (code_entries[0].category, code_entries[0].subtype) == ('change', 'code')
        assert code_entries[0].doc_type == 'change.code'

    def test_intended_design_is_intended_design(self, docpac_tree):
        from flex.compile.docpac import parse_docpac
        entries = parse_docpac(str(docpac_tree))
        design_entries = [e for e in entries if 'intended/design' in e.path]
        assert len(design_entries) == 1
        assert design_entries[0].temporal == 'future'
        assert design_entries[0].doc_type == 'intended.design'

    def test_current_is_current_architecture(self, docpac_tree):
        from flex.compile.docpac import parse_docpac
        entries = parse_docpac(str(docpac_tree))
        current_entries = [e for e in entries if '/current/' in e.path and not e.skip]
        assert len(current_entries) == 2  # architecture.md + schema.md
        for e in current_entries:
            assert e.temporal == 'present'
            assert e.category == 'current'

    def test_intended_proximate_is_intended(self, docpac_tree):
        from flex.compile.docpac import parse_docpac
        entries = parse_docpac(str(docpac_tree))
        vision_entries = [e for e in entries if 'intended/proximate' in e.path]
        assert len(vision_entries) >= 1
        for e in vision_entries:
            assert e.temporal == 'future'
            assert e.doc_type == 'intended.proximate'

    def test_knowledge_is_external(self, docpac_tree):
        from flex.compile.docpac import parse_docpac
        entries = parse_docpac(str(docpac_tree))
        know_entries = [e for e in entries if '/knowledge/' in e.path]
        assert len(know_entries) == 1
        assert know_entries[0].temporal == 'exogenous'
        assert know_entries[0].doc_type == 'external.knowledge'

    def test_onboard_is_external_onboard(self, docpac_tree):
        from flex.compile.docpac import parse_docpac
        entries = parse_docpac(str(docpac_tree))
        onboard_entries = [e for e in entries if '/onboard/' in e.path]
        assert len(onboard_entries) == 1
        assert onboard_entries[0].temporal == 'exogenous'
        assert onboard_entries[0].doc_type == 'external.onboard'

    def test_issues_are_change_issue(self, docpac_tree):
        from flex.compile.docpac import parse_docpac
        entries = parse_docpac(str(docpac_tree))
        issue_entries = [e for e in entries if '/issues/' in e.path]
        assert len(issue_entries) == 1
        assert issue_entries[0].temporal == 'past'
        assert issue_entries[0].doc_type == 'change.issue'

    def test_logs_are_change_log(self, docpac_tree):
        from flex.compile.docpac import parse_docpac
        entries = parse_docpac(str(docpac_tree))
        log_entries = [e for e in entries if '/logs/' in e.path]
        assert len(log_entries) == 1
        assert log_entries[0].temporal == 'past'
        assert log_entries[0].doc_type == 'change.log'


# =============================================================================
# Skip Folders
# =============================================================================

class TestSkipFolders:
    """buffer/, _raw/, cache/ are marked skip=True."""

    def test_buffer_is_skipped(self, docpac_tree):
        from flex.compile.docpac import parse_docpac
        entries = parse_docpac(str(docpac_tree))
        buffer_entries = [e for e in entries if '/buffer/' in e.path]
        assert all(e.skip for e in buffer_entries), "buffer/ files should be skipped"

    def test_raw_is_skipped(self, docpac_tree):
        from flex.compile.docpac import parse_docpac
        entries = parse_docpac(str(docpac_tree))
        raw_entries = [e for e in entries if '/_raw/' in e.path]
        assert all(e.skip for e in raw_entries), "_raw/ files should be skipped"

    def test_indexable_excludes_skipped(self, docpac_tree):
        from flex.compile.docpac import parse_docpac
        entries = parse_docpac(str(docpac_tree))
        indexable = [e for e in entries if not e.skip]
        for e in indexable:
            assert '/buffer/' not in e.path
            assert '/_raw/' not in e.path


# =============================================================================
# Frame Boundary Tests
# =============================================================================

class TestFrameBoundary:
    """Temporal resolution resets at doc-pac boundaries.
    Any dir with indicator folders is a boundary.
    Inner changes/code/ is past even under intended/proximate/."""

    def test_nested_changelog_is_past(self, nested_docpac):
        """The whole point: changes/code inside a nested doc-pac is PAST,
        not future. Frame resets at the boundary."""
        from flex.compile.docpac import parse_docpac
        entries = parse_docpac(str(nested_docpac))
        nested_code = [e for e in entries if 'sql-first/changes/code' in e.path]
        assert len(nested_code) == 1
        assert nested_code[0].temporal == 'past'
        assert nested_code[0].doc_type == 'change.code'

    def test_nested_current_is_present(self, nested_docpac):
        """current/ inside a nested doc-pac is PRESENT, not future."""
        from flex.compile.docpac import parse_docpac
        entries = parse_docpac(str(nested_docpac))
        nested_current = [e for e in entries if 'sql-first/current' in e.path]
        assert len(nested_current) == 1
        assert nested_current[0].temporal == 'present'

    def test_plans_changelog_is_past(self, nested_docpac):
        """plans/plan-a/ is also a doc-pac boundary. Its changes/code/ is past."""
        from flex.compile.docpac import parse_docpac
        entries = parse_docpac(str(nested_docpac))
        plan_code = [e for e in entries if 'plan-a/changes/code' in e.path]
        assert len(plan_code) == 1
        assert plan_code[0].temporal == 'past'
        assert plan_code[0].doc_type == 'change.code'

    def test_plans_intended_is_future(self, nested_docpac):
        """plans/plan-a/intended/ resolves to future relative to plan-a boundary."""
        from flex.compile.docpac import parse_docpac
        entries = parse_docpac(str(nested_docpac))
        plan_intended = [e for e in entries if 'plan-a/intended' in e.path]
        assert len(plan_intended) == 1
        assert plan_intended[0].temporal == 'future'

    def test_top_level_unaffected(self, nested_docpac):
        """Top-level current/ still resolves to present at root boundary."""
        from flex.compile.docpac import parse_docpac
        entries = parse_docpac(str(nested_docpac))
        top = [e for e in entries if e.path.endswith('/current/arch.md')]
        assert len(top) == 1
        assert top[0].temporal == 'present'


# =============================================================================
# Facet — NOT auto-detected
# =============================================================================

class TestFacetRemoved:
    """Facets are domain concepts assigned by init scripts, not docpac."""

    def test_entries_have_no_facet_attribute(self, nested_docpac):
        from flex.compile.docpac import parse_docpac
        entries = parse_docpac(str(nested_docpac))
        assert len(entries) > 0
        assert not hasattr(entries[0], 'facet'), \
            "DocPacEntry should not have facet — facets are assigned by init scripts"


# =============================================================================
# file_date — Calendar Time (Separate from Semantic Temporal)
# =============================================================================

class TestFileDate:
    """file_date carries calendar time from filename.
    temporal carries semantic time from folder.
    They never conflate."""

    def test_yymmdd_extracted_to_file_date(self, tmp_path):
        from flex.compile.docpac import parse_docpac
        root = tmp_path / "ctx"
        (root / "changes" / "code").mkdir(parents=True)
        (root / "changes" / "code" / "260211-refactor.md").write_text("# Log")
        entries = parse_docpac(str(root))
        code = [e for e in entries if 'changes/code' in e.path]
        assert code[0].file_date == '260211'
        assert code[0].temporal == 'past'  # semantic, not overridden

    def test_yymmdd_hhmm_extracted(self, tmp_path):
        from flex.compile.docpac import parse_docpac
        root = tmp_path / "ctx"
        (root / "changes" / "code").mkdir(parents=True)
        (root / "changes" / "code" / "260211-1538_sql-refactor.md").write_text("# Log")
        entries = parse_docpac(str(root))
        code = [e for e in entries if 'changes/code' in e.path]
        assert code[0].file_date == '260211-1538'
        assert code[0].temporal == 'past'

    def test_no_date_prefix_is_none(self, tmp_path):
        from flex.compile.docpac import parse_docpac
        root = tmp_path / "ctx"
        (root / "current").mkdir(parents=True)
        (root / "current" / "architecture.md").write_text("# Arch")
        entries = parse_docpac(str(root))
        assert entries[0].file_date is None


# =============================================================================
# Edge Cases
# =============================================================================

class TestAllFolderMappings:
    """Parametrized test covering top-level docpac folder mappings."""

    @pytest.mark.parametrize("folder_key,expected", [
        ('changes/code',     ('past', 'change.code')),
        ('changes/analysis', ('past', 'change.analysis')),
        ('changes/design',   ('past', 'change.design')),
        ('changes/features', ('past', 'change.features')),
        ('changes/testing',  ('past', 'change.testing')),
        ('changes/workflow', ('past', 'change.workflow')),
        ('changes/states',   ('past', 'change.states')),
        ('changes/tracks',   ('past', 'change.tracks')),
        ('changes/tracking', ('past', 'change.tracks')),    # legacy → tracks
        ('changes/audits',   ('past', 'change.analysis')),  # → analysis
        ('changes/review',   ('past', 'change.analysis')),  # → analysis
        ('changes/creative', ('past', 'change.creative')),  # object, parity w/ code
        ('changes/session',  ('past', 'change.tracks')),
        ('intended/design',  ('future', 'intended.design')),
        ('changes',          ('past', 'change.changelog')),
        ('current/old',      ('past', 'change.archive')),
        ('current/architecture/ast', ('present', 'current.ast')),
        ('current',          ('present', 'current.architecture')),
        ('intended/architecture', ('future', 'intended.architecture')),
        ('intended/proximate', ('future', 'intended.proximate')),
        ('intended/ultimate',  ('future', 'intended.ultimate')),
        ('intended',         ('future', 'intended.design')),
        ('issues',           ('past', 'change.issue')),
        ('logs',             ('past', 'change.log')),
        ('knowledge',        ('exogenous', 'external.knowledge')),
        ('philosophy',       ('exogenous', 'external.philosophy')),
        ('vision',           ('exogenous', 'external.vision')),
        ('onboard',          ('exogenous', 'external.onboard')),
        ('lexicon',          ('present', 'current.lexicon')),
        ('reference',        ('present', 'current.reference')),
        ('plans',            ('future', 'intended.plan')),
        ('archive',          ('past', 'change.archive')),
        ('work',             ('past', 'change.work')),
    ])
    def test_folder_map_entry(self, tmp_path, folder_key, expected):
        from flex.compile.docpac import parse_docpac
        root = tmp_path / "ctx"
        target = root / folder_key
        target.mkdir(parents=True)
        (target / "test-file.md").write_text("# Test")
        entries = parse_docpac(str(root))
        indexable = [e for e in entries if not e.skip]
        assert len(indexable) == 1, f"Expected 1 entry for {folder_key}, got {len(indexable)}"
        assert indexable[0].temporal == expected[0], \
            f"{folder_key}: expected temporal={expected[0]}, got {indexable[0].temporal}"
        assert indexable[0].doc_type == expected[1], \
            f"{folder_key}: expected doc_type={expected[1]}, got {indexable[0].doc_type}"


class TestPlanSupportFolders:
    """slots/, specs/, and shapes/ only classify under plans/."""

    @pytest.mark.parametrize("support_folder,expected", [
        ('slots', 'slot'),
        ('specs', 'spec'),
        ('shapes', 'shape'),
    ])
    def test_plan_support_folder_under_plans(self, tmp_path, support_folder, expected):
        from flex.compile.docpac import parse_docpac
        root = tmp_path / "ctx"
        target = root / "plans" / "2026-05-26-example" / support_folder
        target.mkdir(parents=True)
        (target / "support.md").write_text("# Support")
        entries = parse_docpac(str(root))
        indexable = [e for e in entries if not e.skip]
        assert len(indexable) == 1
        # plan-support refs are segregated from categories: category=None, the
        # subtype/doc_type is the flat reference kind ('slot'/'spec'/'shape').
        assert indexable[0].temporal is None
        assert indexable[0].category is None
        assert indexable[0].doc_type == expected

    @pytest.mark.parametrize("support_folder", ['slots', 'specs', 'shapes'])
    def test_top_level_support_folder_is_not_a_context_lane(self, tmp_path, support_folder):
        from flex.compile.docpac import parse_docpac
        root = tmp_path / "ctx"
        target = root / support_folder
        target.mkdir(parents=True)
        (target / "support.md").write_text("# Support")
        entries = parse_docpac(str(root))
        indexable = [e for e in entries if not e.skip]
        assert len(indexable) == 1
        assert indexable[0].temporal is None
        assert indexable[0].doc_type is None

    def test_current_old_is_archive_not_present(self, tmp_path):
        from flex.compile.docpac import parse_docpac
        root = tmp_path / "ctx"
        target = root / "current" / "old" / "260514-1837"
        target.mkdir(parents=True)
        (target / "architecture.md").write_text("# Old architecture")
        entries = parse_docpac(str(root))
        indexable = [e for e in entries if not e.skip]
        assert len(indexable) == 1
        assert indexable[0].temporal == 'past'
        assert indexable[0].doc_type == 'change.archive'

    def test_archive_current_is_archive_not_present(self, tmp_path):
        from flex.compile.docpac import parse_docpac
        root = tmp_path / "ctx"
        target = root / "archive" / "2026-05-19" / "current"
        target.mkdir(parents=True)
        (target / "architecture.md").write_text("# Archived current")
        entries = parse_docpac(str(root))
        indexable = [e for e in entries if not e.skip]
        assert len(indexable) == 1
        assert indexable[0].temporal == 'past'
        assert indexable[0].doc_type == 'change.archive'


class TestSegmentMatching:
    """Path matching is segment-based, not substring-based."""

    def test_no_false_positive_on_substring(self, tmp_path):
        """'changes' should NOT match a folder named 'prechanges'."""
        from flex.compile.docpac import parse_docpac
        root = tmp_path / "ctx"
        (root / "prechanges" / "code").mkdir(parents=True)
        (root / "prechanges" / "code" / "file.md").write_text("# Test")
        entries = parse_docpac(str(root))
        indexable = [e for e in entries if not e.skip]
        # Should NOT match changes/code — 'prechanges' is not 'changes'
        for e in indexable:
            assert e.temporal is None or e.doc_type != 'changelog', \
                f"False positive: 'prechanges/code' matched as changelog"


class TestTitle:
    """_extract_title produces human-readable titles."""

    def test_strips_temporal_prefix(self, tmp_path):
        from flex.compile.docpac import parse_docpac
        root = tmp_path / "ctx"
        (root / "changes" / "code").mkdir(parents=True)
        (root / "changes" / "code" / "260211-1538_sql-refactor.md").write_text("# Log")
        entries = parse_docpac(str(root))
        code = [e for e in entries if 'changes/code' in e.path]
        assert 'sql refactor' in code[0].title.lower()


class TestEdgeCases:
    """Edge cases and return format."""

    def test_returns_list_of_dataclass(self, docpac_tree):
        from flex.compile.docpac import parse_docpac, DocPacEntry
        entries = parse_docpac(str(docpac_tree))
        assert isinstance(entries, list)
        assert all(isinstance(e, DocPacEntry) for e in entries)

    def test_paths_are_absolute(self, docpac_tree):
        from flex.compile.docpac import parse_docpac
        entries = parse_docpac(str(docpac_tree))
        for e in entries:
            assert Path(e.path).is_absolute(), f"Path should be absolute: {e.path}"

    def test_empty_directory(self, tmp_path):
        from flex.compile.docpac import parse_docpac
        empty = tmp_path / "empty"
        empty.mkdir()
        entries = parse_docpac(str(empty))
        assert entries == []

    def test_custom_pattern(self, docpac_tree):
        from flex.compile.docpac import parse_docpac
        entries_md = parse_docpac(str(docpac_tree), pattern='**/*.md')
        assert len(entries_md) > 0
