"""MCP server round-trips over the in-memory transport (real JSON-RPC framing)."""
from __future__ import annotations

import pytest

from app.ledgers import InjectionScenario
from app.models import Stream
from mesh.mcp_client import MCPToolError

pytestmark = pytest.mark.anyio

EXPECTED_TOOLS = {
    "list_streams",
    "fetch_internal_orders",
    "fetch_stripe_events",
    "fetch_bank_clearing_entries",
    "fetch_ledger_stream",
    "get_stream_watermarks",
    "get_transaction",
    "query_ledger_history",
    "get_merchant_profile",
    "get_order_notes",
    "list_merchant_transactions",
    "post_adjustment_entry",
    "simulation_stats",
    "inject_discrepancy",
    "control_simulation",
}


async def test_tools_are_exposed(client):
    assert EXPECTED_TOOLS <= set(client.tool_names)
    listing = await client.list_streams()
    assert [s["stream"] for s in listing["streams"]] == ["internal", "stripe", "bank"]
    assert set(listing["scenarios"]) == {s.value for s in InjectionScenario}
    assert listing["policy"]["bank_sla_seconds"] == 8.0


async def test_fetch_and_cross_ledger_view(client, engine, clock):
    tx = engine.generate_transaction(now=clock())["transaction_id"]
    clock.advance(5.0)
    engine.pump(clock())

    internal = await client.fetch_stream("internal", 0, 100)
    assert internal["count"] == 1 and internal["records"][0]["transaction_id"] == tx
    stripe = await client.call("fetch_stripe_events", since_sequence=0, limit=10)
    bank = await client.call("fetch_bank_clearing_entries", since_sequence=0, limit=10)
    assert stripe["records"][0]["amount"] == bank["records"][0]["amount"] == internal["records"][0]["amount"]

    again = await client.fetch_stream(Stream.INTERNAL, internal["next_sequence"], 100)
    assert again["count"] == 0 and again["has_more"] is False

    view = await client.get_transaction(tx)
    assert view["known"] is True
    assert view["entry_counts"] == {"internal": 1, "stripe": 1, "bank": 1}

    history = await client.query_ledger_history(tx, depth=2)
    assert history["returned"] == 2 and history["total_events"] == 4
    only_bank = await client.query_ledger_history(tx, stream="bank")
    assert {e["stream"] for e in only_bank["events"]} == {"bank"}

    watermarks = await client.get_stream_watermarks()
    assert watermarks["watermarks"] == {"internal": 1, "stripe": 1, "bank": 1}


async def test_merchant_tools(client, engine, clock):
    summary = engine.generate_transaction(now=clock())
    profile = await client.get_merchant_profile(summary["merchant_code"])
    assert profile["merchant_code"] == summary["merchant_code"]
    assert "fee_schedule" in profile and profile["transactions_seen"] == 1
    peers = await client.list_merchant_transactions(summary["merchant_code"], limit=5)
    assert peers["count"] == 1 and peers["transactions"][0]["transaction_id"] == summary["transaction_id"]


async def test_post_adjustment_entry_roundtrip(client, engine, clock):
    tx = engine.generate_transaction(now=clock())["transaction_id"]
    entry = await client.post_adjustment_entry("internal", tx, "align net", amount="10.00", resolves_kind="AMOUNT_MISMATCH", reference="unit-test")
    assert entry["action"] == "amend" and entry["after"]["amount"] == "10.00"
    assert "AMOUNT_MISMATCH" in entry["after"]["acknowledged"]
    history = await client.query_ledger_history(tx)
    assert history["events"][-1]["event"] == "adjustment_posted"
    assert history["events"][-1]["details"]["reference"] == "unit-test"
    created = await client.post_adjustment_entry("bank", tx, "accrual", status="in_transit")
    assert created["action"] == "create" and created["after"]["origin"] == "reconciliation_adjustment"


async def test_tool_errors_surface_as_mcp_errors(client):
    with pytest.raises(MCPToolError) as excinfo:
        await client.fetch_stream("ledger-x")
    assert "unknown stream" in str(excinfo.value)
    with pytest.raises(MCPToolError):
        await client.post_adjustment_entry("internal", "TXN-MISSING", "x")
    with pytest.raises(MCPToolError):
        await client.inject_discrepancy("NOT_A_SCENARIO")


async def test_simulation_control_tools(client, engine):
    injected = await client.inject_discrepancy("amount_mismatch")
    assert injected["scenario"] == "AMOUNT_MISMATCH"
    stats = await client.simulation_stats()
    assert stats["transactions"] == 1 and stats["scenarios_injected"] == {"AMOUNT_MISMATCH": 1}
    paused = await client.control_simulation("pause")
    assert paused["paused"] is True and engine.paused is True
    resumed = await client.control_simulation("resume", tick_interval=0.5)
    assert resumed["paused"] is False and resumed["tick_interval"] == 0.5


async def test_resource_listing(client):
    resources = await client.session.list_resources()
    assert any(str(r.uri) == "ledger://streams" for r in resources.resources)
