"""The flex tool tells Claude Code to hand results over whole, not as a saved file."""

import asyncio


def test_the_tool_declares_claude_codes_largest_result():
    from flex import mcp_server

    (tool,) = asyncio.run(mcp_server.handle_list_tools())

    sent = tool.model_dump(by_alias=True, exclude_none=True)
    assert sent["_meta"] == {"anthropic/maxResultSizeChars": 500_000}
