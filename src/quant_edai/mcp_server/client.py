"""MCP Client Utility for Quant EDAI (Stack A A6.1-A6.2).

Provides programmatic and CLI access to discover and call MCP tools over in-memory or stdio transport.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import sys
from typing import Any, Dict, List, Optional

import anyio
from mcp.client.session import ClientSession
from mcp.shared.memory import create_client_server_memory_streams

from quant_edai.mcp_server.server import create_mcp_server

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("MCPClient")


class QuantMCPClient:
    """In-memory or stdio client connecting to Quant MCP Server."""

    def __init__(self) -> None:
        self.server = create_mcp_server()

    async def list_tools(self) -> List[Dict[str, Any]]:
        """Discover tools exposed by the MCP server."""
        out = []
        async with create_client_server_memory_streams() as (client_streams, server_streams):
            async with anyio.create_task_group() as tg:
                tg.start_soon(
                    self.server._lowlevel_server.run,
                    server_streams[0],
                    server_streams[1],
                    self.server._lowlevel_server.create_initialization_options(),
                )
                async with ClientSession(client_streams[0], client_streams[1]) as session:
                    await session.initialize()
                    res = await session.list_tools()
                    for t in res.tools:
                        out.append({
                            "name": t.name,
                            "description": t.description,
                            "input_schema": t.input_schema,
                        })
                tg.cancel_scope.cancel()
        return out

    async def call_tool(self, tool_name: str, arguments: Dict[str, Any]) -> Dict[str, Any]:
        """Invoke an MCP tool through standard ClientSession protocol."""
        call_output = None
        async with create_client_server_memory_streams() as (client_streams, server_streams):
            async with anyio.create_task_group() as tg:
                tg.start_soon(
                    self.server._lowlevel_server.run,
                    server_streams[0],
                    server_streams[1],
                    self.server._lowlevel_server.create_initialization_options(),
                )
                async with ClientSession(client_streams[0], client_streams[1]) as session:
                    await session.initialize()
                    res = await session.call_tool(tool_name, arguments)
                    
                    # Parse output content
                    parsed_result = None
                    if res.content and len(res.content) > 0:
                        first_content = res.content[0]
                        text_val = getattr(first_content, "text", "")
                        try:
                            parsed_result = json.loads(text_val)
                        except Exception:
                            parsed_result = {"raw_text": text_val}

                    call_output = {
                        "is_error": getattr(res, "is_error", False),
                        "result": parsed_result or getattr(res, "structured_content", {}),
                    }
                tg.cancel_scope.cancel()
        return call_output or {"is_error": True, "result": {}}


def main() -> None:
    parser = argparse.ArgumentParser(description="Quant EDAI MCP Client CLI")
    subparsers = parser.add_subparsers(dest="action", required=True)

    # list-tools
    subparsers.add_parser("list-tools", help="List all discovered MCP tools")

    # readiness
    subparsers.add_parser("readiness", help="Check readiness of all MCP backend services")

    # call
    call_parser = subparsers.add_parser("call", help="Call an MCP tool")
    call_parser.add_argument("--tool", required=True, help="Tool name")
    call_parser.add_argument("--args", default="{}", help="JSON arguments dictionary")

    parsed = parser.parse_args()
    client = QuantMCPClient()

    if parsed.action == "list-tools":
        tools = anyio.run(client.list_tools)
        print(f"\nDiscovered {len(tools)} MCP Tools:")
        for t in tools:
            print(f"- Tool: {t['name']}")
            print(f"  Description: {t['description']}")
            print(f"  Parameters: {list(t['input_schema'].get('properties', {}).keys())}\n")
    elif parsed.action == "readiness":
        from quant_edai.mcp_server.server import check_backend_readiness
        readiness = check_backend_readiness()
        print(json.dumps(readiness, indent=2))
    elif parsed.action == "call":
        raw_str = (parsed.args or "").strip()
        # Handle cases where shell leaves extra enclosing single or double quotes
        if (raw_str.startswith("'") and raw_str.endswith("'")) or (
            raw_str.startswith('"') and raw_str.endswith('"')
        ):
            raw_str = raw_str[1:-1].strip()
        try:
            args_dict = json.loads(raw_str) if raw_str else {}
        except Exception as e:
            logger.error(f"Failed to parse arguments JSON: '{raw_str}' -> {e}")
            raise
        res = anyio.run(client.call_tool, parsed.tool, args_dict)
        print(json.dumps(res, indent=2))


if __name__ == "__main__":
    main()
