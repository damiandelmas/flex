from flex.runtime_context import environment_from_request_metadata


def test_codex_names_its_session():
    assert environment_from_request_metadata({
        "x-codex-turn-metadata": {"session_id": "sid-1", "thread_id": "sid-1", "turn_id": "turn-1"},
        "threadId": "compatibility-id"}) == {"CODEX_THREAD_ID": "sid-1"}


def test_another_runtime_names_its_session_and_itself():
    assert environment_from_request_metadata({
        "x-flex-runtime-metadata": {"session_id": "sid-1", "provider": "codex"}}) == {
            "FLEX_RUNTIME_SESSION_ID": "sid-1", "FLEX_RUNTIME_PROVIDER": "codex"}


def test_what_is_not_known_is_not_guessed():
    assert environment_from_request_metadata({"progressToken": 3, "session_id": "ambiguous-id"}) == {}
