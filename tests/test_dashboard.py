"""FastAPI dashboard: REST snapshots, operator controls and the telemetry WebSocket."""
from __future__ import annotations

import json

import pytest
from fastapi.testclient import TestClient

from app.ledgers import LedgerSimulationEngine, SimulationConfig
from dashboard.app import MeshContext, create_app
from mesh.event_bus import TelemetryBus


@pytest.fixture
def ctx():
    bus = TelemetryBus()
    engine = LedgerSimulationEngine(SimulationConfig(seed=9, discrepancy_rate=0.0, adjustment_reject_rate=0.0), on_event=bus.sink())
    return MeshContext(bus=bus, engine=engine, transport="memory")


@pytest.fixture
def http(ctx):
    with TestClient(create_app(ctx)) as client:
        yield client


def test_index_renders_dashboard(http):
    response = http.get("/")
    assert response.status_code == 200
    body = response.text
    assert "Ledger Reconciliation Mesh" in body
    assert "Live ledger comparison grid" in body
    assert "/ws/telemetry" in body
    assert "tailwindcss" in body and "chart.js" in body
    for stream in ("Internal Order Database", "Stripe Payment Gateway Webhooks", "Bank Clearing Ledger"):
        assert stream in body


def test_health_snapshot_and_metrics(http, ctx):
    ctx.engine.generate_transaction()
    assert http.get("/api/health").json()["status"] == "ok"
    snapshot = http.get("/api/snapshot").json()
    assert set(snapshot) >= {"rows", "summary", "metrics", "simulation", "log", "scenarios", "policy", "streams"}
    assert snapshot["simulation"]["transactions"] == 1
    assert len(snapshot["scenarios"]) == 8
    metrics = http.get("/api/metrics").json()
    assert metrics["simulation"]["transactions"] == 1
    assert http.get("/api/matrix").json() == {"rows": [], "summary": {}}
    assert http.get("/api/matrix/TXN-NOPE").status_code == 404
    assert http.get("/api/state").json() == {}
    assert "events" in http.get("/api/log").json()


def test_ledger_and_transaction_endpoints(http, ctx):
    tx = ctx.engine.generate_transaction()["transaction_id"]
    ledger = http.get("/api/ledgers/internal").json()
    assert ledger["count"] == 1 and ledger["records"][0]["transaction_id"] == tx
    assert http.get("/api/ledgers/nope").status_code == 404
    view = http.get(f"/api/transactions/{tx}").json()
    assert view["known"] is True and view["entry_counts"]["internal"] == 1
    history = http.get(f"/api/transactions/{tx}/history?depth=1").json()
    assert history["returned"] == 1


def test_simulation_controls(http, ctx):
    injected = http.post("/api/simulation/inject", json={"scenario": "duplicate_entry"})
    assert injected.status_code == 200 and injected.json()["scenario"] == "DUPLICATE_ENTRY"
    assert http.post("/api/simulation/inject", json={"scenario": "bogus"}).status_code == 400
    paused = http.post("/api/simulation/control", json={"action": "pause"})
    assert paused.json()["paused"] is True and ctx.engine.paused is True
    assert http.post("/api/simulation/control", json={"action": "explode"}).status_code == 400
    assert any(e["type"] == "simulation" for e in ctx.bus.recent(20))


def test_websocket_streams_snapshot_events_and_commands(http, ctx):
    with http.websocket_connect("/ws/telemetry") as ws:
        first = json.loads(ws.receive_text())
        assert first["type"] == "snapshot" and "rows" in first["payload"]

        ws.send_text(json.dumps({"type": "ping"}))
        assert json.loads(ws.receive_text())["type"] == "pong"

        ws.send_text(json.dumps({"type": "inject", "scenario": "AMOUNT_MISMATCH"}))
        messages = [json.loads(ws.receive_text()) for _ in range(3)]
        ack = next(m for m in messages if m["type"] == "ack")
        assert ack["ok"] is True and ack["result"]["scenario"] == "AMOUNT_MISMATCH"
        events = [m["event"]["type"] for m in messages if m["type"] == "event"]
        assert "transaction_created" in events and "simulation" in events

        ws.send_text("not json")
        assert json.loads(ws.receive_text())["ok"] is False
        ws.send_text(json.dumps({"type": "control", "action": "nonsense"}))
        replies = [json.loads(ws.receive_text()) for _ in range(1)]
        assert replies[0]["type"] == "ack" and replies[0]["ok"] is False
