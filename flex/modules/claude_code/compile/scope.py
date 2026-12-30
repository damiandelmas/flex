"""What is left out when Claude Code sessions are read, and what enrichment passes over.

Two settings in the registry say it (flex/settings.py): ``exclude_tools``, tool
names, * for any, whose calls are not stored; and ``exclude_paths``, plain parts
of paths whose files carry no project signal.
"""

from fnmatch import fnmatch

from flex import settings

# Paths that say nothing about a project, whatever is set.
SKIP_PATH_PARTS = ["node_modules", "__pycache__", "/.git/", "/.claude/hooks/"]


def skip_path_parts() -> list[str]:
    """The built-in parts of paths and those that are set."""
    return [*SKIP_PATH_PARTS, *settings.get("exclude_paths", "claude_code")]


def excluded_tool(tool_name: str) -> bool:
    """Whether a tool's calls are left out."""
    return any(fnmatch(tool_name, pattern) for pattern in settings.get("exclude_tools", "claude_code"))
