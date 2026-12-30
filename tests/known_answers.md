# Questions with known answers: flex-code and flex-wiki

For trying a built package on a clean computer. The answers were found without flex, with grep, `ls` and Python's own
parser, and flex gave the same ones on 29 December 2026.

## flex-code

```bash
git clone https://github.com/cocoindex-io/cocoindex-code && git -C cocoindex-code checkout v0.2.42
flex init --module flex-code --path cocoindex-code
```

The install says 11 Markdown files were skipped.

1. **Where is `PacedLiteLLMEmbedder` defined?** `src/cocoindex_code/litellm_embedder.py`, line 38.
2. **What calls `IndexingProgress`?** Five: `run_index` and `_run_index_inner` in `src/cocoindex_code/project.py`, and
   `test_encode_decode_index_progress_update`, `test_encode_decode_project_status_with_progress` and
   `test_all_response_types_round_trip` in `tests/test_protocol.py`.
3. **What could break if `create_embedder` changes?** `run_daemon` in `daemon.py`, through it `run_daemon_cmd` in `cli.py`,
   five tests in `tests/test_shared.py`, and in `tests/test_daemon_idle.py` `_start_daemon_thread` with the four tests that use it.

## flex-wiki

```bash
git clone https://github.com/osquery/osquery && git -C osquery checkout 6150810ab6de3930855c9ef96c76ac4f676b1a94
flex init --module flex-wiki --path osquery/docs --name osquery-docs
```

The install says 36 pages.

1. **Which pages link to the process auditing page?** Three: `wiki/deployment/debugging.md`,
   `wiki/deployment/file-integrity-monitoring.md` and `wiki/installation/cli-flags.md`.
2. **Which page has a section on the virtual table denylist?** `wiki/deployment/performance-safety.md`.
3. **How many pages are in the deployment folder?** 15.
