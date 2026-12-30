"""Dataview inline-field extraction, with consecutive block fields."""
import json

from flex.modules.markdown.compile.chunker import chunk_markdown
from flex.modules.markdown.compile.dataview import extract_dataview_fields


def test_consecutive_block_fields_all_captured():
    """Stacked `k:: v` lines must ALL parse. A match that consumes the trailing
    newline would hide the next line's start and drop every other field."""
    body = ("width_min:: 3000\nwidth_max:: 5000\nheight_min:: 120\n"
            "height_max:: 277\nweight:: 2640\nrating:: 65\nin_stock:: 1")
    got = dict(extract_dataview_fields(body))
    assert got == {
        "width_min": "3000", "width_max": "5000", "height_min": "120",
        "height_max": "277", "weight": "2640", "rating": "65", "in_stock": "1",
    }


def test_inline_bracket_fields():
    body = "Spec [width_min:: 3000] and [rating:: 65] inline."
    got = dict(extract_dataview_fields(body))
    assert got["width_min"] == "3000" and got["rating"] == "65"


def test_repeated_key_is_multi_value():
    body = "material:: oak\nmaterial:: pine"
    vals = [v for k, v in extract_dataview_fields(body) if k == "material"]
    assert vals == ["oak", "pine"]


def test_indented_block_field():
    body = "  width_min:: 3000\n\twidth_max:: 5000"
    got = dict(extract_dataview_fields(body))
    assert got == {"width_min": "3000", "width_max": "5000"}


def test_multiword_value_preserved():
    body = "title:: two words here\nvendor:: Three Word Company"
    got = dict(extract_dataview_fields(body))
    assert got["title"] == "two words here"
    assert got["vendor"] == "Three Word Company"


def test_keys_lowercased():
    assert dict(extract_dataview_fields("Width_Min:: 3000"))["width_min"] == "3000"


def test_hidden_dataview_metadata_is_typed_but_not_searchable_prose():
    body = """# Runtime

Visible architecture prose.

<!--
evidence:: {\"claim_id\":\"c1\",\"provider\":\"scip\"}
-->
"""
    fields = dict(extract_dataview_fields(body))
    chunks = chunk_markdown(body, "runtime")

    assert '"claim_id":"c1"' in fields["evidence"]
    assert all("claim_id" not in chunk.content for chunk in chunks)
    assert any("Visible architecture prose" in chunk.content for chunk in chunks)


def test_hidden_metadata_stays_hidden_across_sliding_windows():
    evidence = "\n".join(
        f'evidence:: {{"claim_id":"c{i}","provider":"scip"}}'
        for i in range(180)
    )
    body = f"# Runtime\n\nVisible before.\n\n<!--\n{evidence}\n-->\n\nVisible after.\n"

    chunks = chunk_markdown(body, "runtime")

    assert len(chunks) > 1
    assert all("claim_id" not in chunk.content for chunk in chunks)
    assert all("evidence::" not in chunk.content for chunk in chunks)
    assert any("Visible before" in chunk.content for chunk in chunks)
    assert any("Visible after" in chunk.content for chunk in chunks)
    values = [
        value
        for chunk in chunks
        for key, value in extract_dataview_fields(chunk.raw_content)
        if key == "evidence"
    ]
    assert len(values) == 180
    assert {json.loads(value)["claim_id"] for value in values} == {
        f"c{i}" for i in range(180)
    }
    assert all(chunk.content.split("\n", 1)[-1].strip() for chunk in chunks)
