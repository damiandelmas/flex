"""Obsidian extractors: a code-fence bash [[ ]] is not a wikilink, and the tag
regex finds inline tags wherever they stand."""
from flex.modules.markdown.compile.wikilinks import extract_raw_wikilinks
from flex.modules.markdown.compile.tags import extract_inline_tags


def test_wikilinks_exclude_code_fences():
    body = (
        "Real [[Real Note]] and [[Other|alias]].\n"
        "```bash\nif [[ -z \"$X\" ]]; then :; fi\n[[ -f /etc/passwd ]]\n```\n"
        "Inline `[[ -n $y ]]` too.\nAnother [[Third Note]].\n"
    )
    assert sorted(extract_raw_wikilinks(body)) == ["Other", "Real Note", "Third Note"]


def test_tags_captured_across_contexts():
    body = (
        "Start #alpha and #beta.\n"
        "[#bracket] (#paren) >#blockquote |#cell| \"#quoted\" -#dash /#slash\n"
        "Nested #parent/child.\n#linestart tag.\n"
    )
    tags = set(extract_inline_tags(body))
    assert {"alpha", "beta", "bracket", "paren", "blockquote", "cell",
            "quoted", "dash", "slash", "parent/child", "linestart"} <= tags


def test_tags_exclude_false_positives_and_code():
    body = (
        "word#notag http://x#frag ##heading issue #1\n"
        "```\ncode #incode\n```\ninline `#alsocode`\n"
    )
    tags = set(extract_inline_tags(body))
    assert not ({"notag", "frag", "heading", "1", "incode", "alsocode"} & tags)


def test_wikilinks_exclude_indented_code():
    # Indented (4-space + tab) code blocks, blank-line-preceded (CommonMark), carry
    # bash [[ ]] tests on code-heavy vaults — must not ghost.
    body = ("Real [[Keep Me]].\n\n"
            "    [[ -z \"$TP\" ]]\n    [[ -n \"${A:-}\" ]] && echo hi\n\n"
            "\t[[ -f /etc/passwd ]]\n\nAnother [[Keep Two]].\n")
    assert sorted(extract_raw_wikilinks(body)) == ["Keep Me", "Keep Two"]


def test_stray_backtick_does_not_eat_multiline_tags():
    # A single unclosed backtick must NOT strip a multi-line span (tags would be lost).
    stray = "Line with `unclosed and #keepA here\nNext #keepB prose\nand #keepC.\n"
    assert {"keepa", "keepb", "keepc"} <= set(extract_inline_tags(stray))


def test_list_tags_survive_indented_code_strip():
    # Nested list items are indented but are NOT code — their #tags must survive; a
    # genuine set-off indented code line is still stripped.
    body = ("# H\n\n- top #listtag1\n    - nested #listtag2\n"
            "        - deeper #listtag3\n\n    [[ -z $x ]] echo\n")
    assert {"listtag1", "listtag2", "listtag3"} <= set(extract_inline_tags(body))
    assert extract_raw_wikilinks(body) == []


def test_hex_color_shapes_excluded_real_tags_kept():
    # CSS hex colors (letter-led 3/6 all-hex) are not tags; real short tags survive.
    from flex.modules.markdown.compile.tags import extract_inline_tags
    tags = set(extract_inline_tags(
        "#d4763c #ffffff #abc #f00 #123456 vs #faced #cafe #beef #dev #project/ml"))
    assert not ({"d4763c", "ffffff", "abc", "f00", "123456"} & tags)
    assert {"faced", "cafe", "beef", "dev", "project/ml"} <= tags


def test_unfenced_bash_conditionals_excluded_by_shape():
    # Bash [[ ]] tests pasted as RAW PROSE (no code fence/indent) can't be code-stripped;
    # a shape filter rejects them by shell hallmarks ($ / " / ==!= / leading -flag) while
    # real note names (incl. dash-titles, paths) survive.
    from flex.modules.markdown.compile.wikilinks import is_shell_conditional
    for g in ['-z "$HOOK_SESSION_ID"', '"$TRANSCRIPT_PATH" != "null"',
              '-n "${SOME_AGENT_NAME:-}"', '"$X" == "null"', '-f /etc/passwd']:
        assert is_shell_conditional(g)
    for real in ['Real Note', 'folder/Beta', 'Project - Notes', 'Q3-Roadmap', 'customer_email']:
        assert not is_shell_conditional(real)
    body = ('if [[ -z "$HOOK_SESSION_ID" ]]; then exit; fi\n'
            '[[ "$TRANSCRIPT_PATH" != "null" ]] && go\n\n'
            'Real [[Project - Notes]] and [[folder/Beta|a]].\n')
    assert sorted(extract_raw_wikilinks(body)) == ['Project - Notes', 'folder/Beta']
