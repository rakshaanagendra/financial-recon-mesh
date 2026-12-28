"""MCP client wrapper used by the detector, settlement node and dashboard.

Supports two transports:

* ``memory``  - connects to an in-process FastMCP server over the MCP in-memory
  stream pair (full JSON-RPC framing, no subprocess).  Default for ``run.py``.
* ``stdio``   - spawns ``python -m app.mcp_financial_server`` and speaks MCP
  over stdio, letting the simulation live in a separate process.
"""
from __future__ import annotations

import json
import logging
import sys
import time
from contextlib import AsyncExitStack
from datetime import timedelta
from typing import Any

from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client
from mcp.shared.memory import create_connected_server_and_client_session
from mcp.types import CallToolResult, TextContent

from app.models import Stream, as_stream

log = logging.getLogger("mesh.mcp_client")


class MCPToolError(RuntimeError):
    def __init__(self, tool: str, message: str):
        super().__init__(f"{tool}: {message}")
        self.tool = tool
        self.message = message


class FinancialMCPClient:
    def __init__(
        self,
        *,
        server: Any | None = None,
        transport: str = "memory",
        command: str | None = None,
        args: list[str] | None = None,
        env: dict[str, str] | None = None,
        call_timeout: float = 20.0,
    ):
        if transport not in ("memory", "stdio"):
            raise ValueError("transport must be 'memory' or 'stdio'")
        if transport == "memory" and server is None:
            raise ValueError("the in-memory transport requires a FastMCP server instance")
        self.transport = transport
        self.server = server
        self.command = command or sys.executable
        self.args = list(args) if args is not None else ["-m", "app.mcp_financial_server"]
        self.env = env
        self.call_timeout = call_timeout
        self.session: ClientSession | None = None
        self.tool_names: list[str] = []
        self._stack: AsyncExitStack | None = None
        self.stats: dict[str, Any] = {"calls": 0, "errors": 0, "total_latency": 0.0, "by_tool": {}}

    # ------------------------------------------------------------ constructors
    @classmethod
    def in_memory(cls, server: Any, **kwargs: Any) -> "FinancialMCPClient":
        return cls(server=server, transport="memory", **kwargs)

    @classmethod
    def stdio(cls, command: str | None = None, args: list[str] | None = None, env: dict[str, str] | None = None, **kwargs: Any) -> "FinancialMCPClient":
        return cls(transport="stdio", command=command, args=args, env=env, **kwargs)

    # --------------------------------------------------------------- lifecycle
    async def __aenter__(self) -> "FinancialMCPClient":
        self._stack = AsyncExitStack()
        await self._stack.__aenter__()
        try:
            if self.transport == "memory":
                self.session = await self._stack.enter_async_context(
                    create_connected_server_and_client_session(self.server, raise_exceptions=False)
                )
            else:
                params = StdioServerParameters(command=self.command, args=self.args, env=self.env)
                read, write = await self._stack.enter_async_context(stdio_client(params))
                self.session = await self._stack.enter_async_context(ClientSession(read, write))
                await self.session.initialize()
            listing = await self.session.list_tools()
            self.tool_names = [t.name for t in listing.tools]
            log.info("MCP client connected via %s transport; %d tools", self.transport, len(self.tool_names))
        except BaseException:
            await self._stack.aclose()
            self._stack = None
            self.session = None
            raise
        return self

    async def __aexit__(self, *exc_info: Any) -> bool:
        try:
            if self._stack is not None:
                await self._stack.aclose()
        finally:
            self._stack = None
            self.session = None
        return False

    @property
    def connected(self) -> bool:
        return self.session is not None

    # ------------------------------------------------------------------- calls
    async def call(self, tool: str, **arguments: Any) -> Any:
        if self.session is None:
            raise RuntimeError("MCP client is not connected")
        self.stats["calls"] += 1
        per_tool = self.stats["by_tool"].setdefault(tool, {"calls": 0, "errors": 0, "latency": 0.0})
        per_tool["calls"] += 1
        started = time.perf_counter()
        try:
            result = await self.session.call_tool(
                tool,
                arguments,
                read_timeout_seconds=timedelta(seconds=self.call_timeout),
            )
        except Exception as exc:
            self.stats["errors"] += 1
            per_tool["errors"] += 1
            raise MCPToolError(tool, f"transport failure: {exc}") from exc
        finally:
            elapsed = time.perf_counter() - started
            self.stats["total_latency"] += elapsed
            per_tool["latency"] += elapsed
        if result.isError:
            self.stats["errors"] += 1
            per_tool["errors"] += 1
            raise MCPToolError(tool, self._text(result) or "tool reported an error")
        return self._decode(result)

    @staticmethod
    def _text(result: CallToolResult) -> str:
        return "\n".join(c.text for c in result.content if isinstance(c, TextContent)).strip()

    @classmethod
    def _decode(cls, result: CallToolResult) -> Any:
        data = result.structuredContent
        if data is not None:
            if isinstance(data, dict) and set(data.keys()) == {"result"}:
                return data["result"]
            return data
        text = cls._text(result)
        if not text:
            return None
        try:
            return json.loads(text)
        except json.JSONDecodeError:
            return text

    def latency_summary(self) -> dict[str, Any]:
        calls = self.stats["calls"]
        return {
            "transport": self.transport,
            "calls": calls,
            "errors": self.stats["errors"],
            "avg_latency_ms": round(1000 * self.stats["total_latency"] / calls, 2) if calls else 0.0,
            "tools": len(self.tool_names),
        }

    # ----------------------------------------------------------- typed helpers
    async def list_tools(self) -> list[str]:
        if self.session is None:
            raise RuntimeError("MCP client is not connected")
        listing = await self.session.list_tools()
        self.tool_names = [t.name for t in listing.tools]
        return self.tool_names

    async def list_streams(self) -> dict[str, Any]:
        return await self.call("list_streams")

    async def fetch_stream(self, stream: Stream | str, since_sequence: int = 0, limit: int = 500) -> dict[str, Any]:
        return await self.call(
            "fetch_ledger_stream",
            stream=stream.value if isinstance(stream, Stream) else str(stream),
            since_sequence=int(since_sequence),
            limit=int(limit),
        )

    async def get_stream_watermarks(self) -> dict[str, Any]:
        return await self.call("get_stream_watermarks")

    async def get_transaction(self, transaction_id: str) -> dict[str, Any]:
        return await self.call("get_transaction", transaction_id=transaction_id)

    async def query_ledger_history(self, transaction_id: str, stream: Stream | str | None = None, depth: int = 50) -> dict[str, Any]:
        args: dict[str, Any] = {"transaction_id": transaction_id, "depth": int(depth)}
        if stream is not None:
            args["stream"] = stream.value if isinstance(stream, Stream) else str(stream)
        return await self.call("query_ledger_history", **args)

    async def get_order_notes(self, transaction_id: str, source: Stream | str) -> dict[str, Any]:
        return await self.call("get_order_notes", transaction_id=transaction_id, source=source.value if isinstance(source, Stream) else str(source))

    async def get_merchant_profile(self, merchant_code: str) -> dict[str, Any]:
        return await self.call("get_merchant_profile", merchant_code=merchant_code)

    async def list_merchant_transactions(self, merchant_code: str, limit: int = 20) -> dict[str, Any]:
        return await self.call("list_merchant_transactions", merchant_code=merchant_code, limit=int(limit))

    async def post_adjustment_entry(self, stream: Stream | str, transaction_id: str, reason: str, **fields: Any) -> dict[str, Any]:
        args = {k: v for k, v in fields.items() if v is not None}
        return await self.call(
            "post_adjustment_entry",
            stream=stream.value if isinstance(stream, Stream) else str(stream),
            transaction_id=transaction_id,
            reason=reason,
            **args,
        )

    async def simulation_stats(self) -> dict[str, Any]:
        return await self.call("simulation_stats")

    async def inject_discrepancy(self, scenario: str) -> dict[str, Any]:
        return await self.call("inject_discrepancy", scenario=scenario)

    async def control_simulation(self, action: str, tick_interval: float | None = None) -> dict[str, Any]:
        args: dict[str, Any] = {"action": action}
        if tick_interval is not None:
            args["tick_interval"] = float(tick_interval)
        return await self.call("control_simulation", **args)
