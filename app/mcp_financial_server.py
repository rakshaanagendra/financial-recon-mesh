"""MCP server exposing the three ledger streams as formal MCP tools.

Two deployment modes share the same tool surface:

* **Embedded** - ``create_server(engine)`` returns a FastMCP instance that the
  mesh connects to over the in-memory transport (real JSON-RPC framing, no
  subprocess).  This is what ``run.py`` uses by default.
* **Standalone** - ``python -m app.mcp_financial_server`` runs the server on
  stdio (or streamable-http) with the simulation loop running inside the
  server process via the FastMCP lifespan hook.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import logging
import sys
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator

from mcp.server.fastmcp import FastMCP

from app.ledgers import (
    SCENARIO_DESCRIPTIONS,
    InjectionScenario,
    LedgerSimulationEngine,
    SimulationConfig,
)
from app.models import STREAM_ORDER, ReconciliationPolicy, Stream, as_stream, utc_iso

SERVER_NAME = "financial-ledger-streams"

INSTRUCTIONS = """Financial ledger stream server for an e-commerce platform.

Exposes three independent transaction ledgers as incremental change feeds:
`internal` (Internal Order Database), `stripe` (Stripe Payment Gateway webhooks)
and `bank` (Bank Clearing Ledger).  Poll each feed with `fetch_ledger_stream`
using the `next_sequence` watermark returned by the previous call.  Every record
carries transaction_id, amount (net settlement, exact decimal string), currency,
timestamp, merchant_code, status, origin and acknowledged discrepancy kinds.

Reconciliation agents should use `get_transaction` for a cross-ledger view,
`query_ledger_history` for the audit trail, `get_merchant_profile` for the fee
schedule and `post_adjustment_entry` to book programmatic corrections.
"""


def create_server(
    engine: LedgerSimulationEngine,
    *,
    name: str = SERVER_NAME,
    run_simulation: bool = False,
    policy: ReconciliationPolicy | None = None,
) -> FastMCP:
    """Build the FastMCP server bound to a simulation engine."""
    policy = policy or ReconciliationPolicy()
    lifespan = None
    if run_simulation:

        @asynccontextmanager
        async def lifespan(_server: FastMCP) -> AsyncIterator[dict[str, Any]]:
            stop = asyncio.Event()
            task = asyncio.create_task(engine.run_forever(stop))
            try:
                yield {"engine": engine}
            finally:
                stop.set()
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)

    mcp = FastMCP(name, instructions=INSTRUCTIONS, lifespan=lifespan)

    def clamp(value: int, lo: int = 1, hi: int = 1000) -> int:
        return max(lo, min(hi, int(value)))

    # ------------------------------------------------------------- discovery
    @mcp.tool(
        name="list_streams",
        description="Describe the three ledger data streams, their watermarks, the injection scenarios and the reconciliation policy thresholds.",
    )
    async def list_streams() -> dict[str, Any]:
        return {
            "server": name,
            "streams": [
                {
                    "stream": s.value,
                    "label": s.label,
                    "watermark": engine.streams[s].watermark,
                    "entries": len(engine.streams[s].entries),
                    "transactions": len(engine.streams[s].by_tx),
                    "fetch_tool": f"fetch_{'internal_orders' if s is Stream.INTERNAL else 'stripe_events' if s is Stream.STRIPE else 'bank_clearing_entries'}",
                }
                for s in STREAM_ORDER
            ],
            "scenarios": dict(SCENARIO_DESCRIPTIONS),
            "policy": policy.model_dump(mode="json"),
            "server_time": utc_iso(engine.clock()),
        }

    # ----------------------------------------------------------------- feeds
    @mcp.tool(
        name="fetch_internal_orders",
        description="Incrementally fetch Internal Order Database records changed after `since_sequence` (transaction_id, amount, timestamp, merchant_code, status).",
    )
    async def fetch_internal_orders(since_sequence: int = 0, limit: int = 200) -> dict[str, Any]:
        return engine.fetch_changes(Stream.INTERNAL, since_sequence, clamp(limit))

    @mcp.tool(
        name="fetch_stripe_events",
        description="Incrementally fetch Stripe Payment Gateway webhook records changed after `since_sequence`.",
    )
    async def fetch_stripe_events(since_sequence: int = 0, limit: int = 200) -> dict[str, Any]:
        return engine.fetch_changes(Stream.STRIPE, since_sequence, clamp(limit))

    @mcp.tool(
        name="fetch_bank_clearing_entries",
        description="Incrementally fetch Bank Clearing Ledger records changed after `since_sequence`.",
    )
    async def fetch_bank_clearing_entries(since_sequence: int = 0, limit: int = 200) -> dict[str, Any]:
        return engine.fetch_changes(Stream.BANK, since_sequence, clamp(limit))

    @mcp.tool(
        name="fetch_ledger_stream",
        description="Generic incremental fetch for any stream ('internal' | 'stripe' | 'bank'). Returns records, next_sequence watermark and has_more.",
    )
    async def fetch_ledger_stream(stream: str, since_sequence: int = 0, limit: int = 200) -> dict[str, Any]:
        return engine.fetch_changes(as_stream(stream), since_sequence, clamp(limit))

    @mcp.tool(
        name="get_stream_watermarks",
        description="Return the latest change-feed sequence number of every stream.",
    )
    async def get_stream_watermarks() -> dict[str, Any]:
        return {"watermarks": engine.watermarks(), "server_time": utc_iso(engine.clock())}

    # ---------------------------------------------------------- transaction
    @mcp.tool(
        name="get_transaction",
        description="Cross-ledger view of one transaction: every entry (including voided ones) in all three streams.",
    )
    async def get_transaction(transaction_id: str) -> dict[str, Any]:
        return engine.get_transaction(transaction_id)

    @mcp.tool(
        name="query_ledger_history",
        description="Historical ledger log for a transaction (order creation, webhooks, clearing postings, adjustments). Optional stream filter and depth (most recent N events).",
    )
    async def query_ledger_history(transaction_id: str, stream: str | None = None, depth: int = 50) -> dict[str, Any]:
        return engine.query_history(
            transaction_id,
            stream=as_stream(stream) if stream else None,
            depth=clamp(depth, 1, 500),
        )

    @mcp.tool(
        name="get_order_notes",
        description="Free-text notes that people left on one record of a sale (source: 'internal' | 'stripe' | 'bank').",
    )
    async def get_order_notes(transaction_id: str, source: str) -> dict[str, Any]:
        return engine.order_notes(transaction_id, as_stream(source))

    @mcp.tool(
        name="get_merchant_profile",
        description="Merchant master data and fee schedule (processing %, fixed fee, FX conversion %) used as business rules for source-of-truth decisions.",
    )
    async def get_merchant_profile(merchant_code: str) -> dict[str, Any]:
        return engine.merchant_profile(merchant_code)

    @mcp.tool(
        name="list_merchant_transactions",
        description="Recent transactions of a merchant with per-stream amount/status summary (for systemic-pattern analysis).",
    )
    async def list_merchant_transactions(merchant_code: str, limit: int = 20) -> dict[str, Any]:
        return engine.list_merchant_transactions(merchant_code, clamp(limit, 1, 200))

    # ------------------------------------------------------------ settlement
    @mcp.tool(
        name="post_adjustment_entry",
        description=(
            "Book a programmatic adjustment into one ledger. Amends amount/status/merchant_code/effective_timestamp "
            "of the live entry, voids a specific entry (void_entry_id) or creates a reconciling entry when the ledger "
            "has none. `resolves_kind` records which discrepancy kind the posting settles. Amounts are decimal strings."
        ),
    )
    async def post_adjustment_entry(
        stream: str,
        transaction_id: str,
        reason: str,
        resolves_kind: str | None = None,
        amount: str | None = None,
        status: str | None = None,
        merchant_code: str | None = None,
        effective_timestamp: str | None = None,
        void_entry_id: str | None = None,
        reference: str | None = None,
        actor: str = "settlement-node",
    ) -> dict[str, Any]:
        return engine.apply_adjustment(
            as_stream(stream),
            transaction_id,
            reason=reason,
            resolves_kind=resolves_kind,
            amount=amount,
            status=status,
            merchant_code=merchant_code,
            effective_timestamp=effective_timestamp,
            void_entry_id=void_entry_id,
            reference=reference,
            actor=actor,
        )

    # ------------------------------------------------------------ simulation
    @mcp.tool(name="simulation_stats", description="Simulation counters: transactions, injected scenarios, adjustments, watermarks, uptime.")
    async def simulation_stats() -> dict[str, Any]:
        return engine.snapshot_stats()

    @mcp.tool(
        name="inject_discrepancy",
        description="Mint one transaction carrying a specific discrepancy scenario (see list_streams.scenarios).",
    )
    async def inject_discrepancy(scenario: str) -> dict[str, Any]:
        try:
            chosen = InjectionScenario(scenario.upper())
        except ValueError as exc:
            raise ValueError(f"unknown scenario '{scenario}'; valid: {[s.value for s in InjectionScenario]}") from exc
        return engine.generate_transaction(scenario=chosen)

    @mcp.tool(
        name="control_simulation",
        description="Control the transaction generator: action = pause | resume | set_tick | status, optional tick_interval seconds.",
    )
    async def control_simulation(action: str, tick_interval: float | None = None) -> dict[str, Any]:
        return engine.control(action, tick_interval)

    # -------------------------------------------------------------- resource
    @mcp.resource("ledger://streams", mime_type="application/json")
    async def streams_resource() -> str:
        return json.dumps(
            {
                "streams": [
                    {"stream": s.value, "label": s.label, "watermark": engine.streams[s].watermark}
                    for s in STREAM_ORDER
                ],
                "server_time": utc_iso(engine.clock()),
            }
        )

    return mcp


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Standalone MCP financial ledger stream server")
    parser.add_argument("--transport", choices=["stdio", "streamable-http", "sse"], default="stdio")
    parser.add_argument("--tick", type=float, default=1.5, help="seconds between simulated orders")
    parser.add_argument("--discrepancy-rate", type=float, default=0.3)
    parser.add_argument("--seed", type=int, default=None)
    parser.add_argument("--log-level", default="WARNING")
    args = parser.parse_args(argv)

    # stdout is the protocol channel under stdio transport: log to stderr only.
    logging.basicConfig(level=getattr(logging, args.log_level.upper(), logging.WARNING), stream=sys.stderr)
    engine = LedgerSimulationEngine(
        SimulationConfig(seed=args.seed, discrepancy_rate=args.discrepancy_rate, tick_interval=args.tick)
    )
    server = create_server(engine, run_simulation=True)
    server.run(transport=args.transport)


if __name__ == "__main__":
    main()
