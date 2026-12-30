"""A Markdown file's front matter is part of its first chunk, as in the file."""
from flex.modules.fs.compile import extract


def _extract(tmp_path, text):
    from flex.modules.fs.compile.extract import _markdown
    import hashlib
    path = tmp_path / "SKILL.md"
    path.write_text(text)

    class Entry:
        source_id = "skills/x/SKILL.md"
        rel_path = "skills/x/SKILL.md"
        size_bytes = len(text)
        mtime_ns = 0
    Entry.path = path
    Entry.root = tmp_path
    return _markdown(Entry, text, hashlib.sha256(text.encode()).hexdigest())


def test_description_is_in_the_first_chunk(tmp_path):
    text = ("---\nname: linear\ndescription: \"Read and write Linear. Use for any change to Linear.\"\n---\n"
            "# Linear\n\n" + "Body text about GraphQL. " * 40 + "\n\n## Issues\n\n" + "More body. " * 40 + "\n")
    result = _extract(tmp_path, text)
    first = result.chunks[0]
    assert "Use for any change to Linear." in first.content
    assert first.content.startswith("---") or first.content.startswith("name:")
    # Later chunks are unchanged and the fields are still parsed.
    assert all("description:" not in c.content for c in result.chunks[1:])
    assert {f.key for f in result.frontmatter} == {"name", "description"}


def test_a_file_without_front_matter_is_unchanged(tmp_path):
    text = "# Title\n\n" + "Plain body. " * 40 + "\n"
    result = _extract(tmp_path, text)
    assert not result.chunks[0].content.startswith("---")
    assert "name:" not in result.chunks[0].content


def test_front_matter_does_not_become_a_heading_or_a_field(tmp_path):
    text = "---\ntitle: Note\ntags: [a]\n---\n# Note\n\n" + "Body. " * 60 + "\n"
    result = _extract(tmp_path, text)
    assert [c.section_title for c in result.chunks][:1] != ["tags: [a]"]
    assert all(f.key != "title" for f in result.fields)
