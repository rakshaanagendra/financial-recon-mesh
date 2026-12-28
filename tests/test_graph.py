"""LangGraph settlement orchestrator: end-to-end corrections against the MCP server."""
from __future__ import annotations

import pytest

from app.ledgers import InjectionScenario, LedgerSimulationEngine, SimulationConfig
from app.mcp_financial_server import create_server
from app.models import DiscrepancyKind, Stream
from mesh.anomaly_detector import AnomalyDetector
from mesh.graph import ReconciliationOrchestrator, describe_graph
from mesh.mcp_client import FinancialMCPClient

pytestmark = pytest.mark.anyio


async def settle_scenario(engine, client, clock, bus, scenario, *, advance=5.0):
    detector = AnomalyDetector(client, bus, clock=clock, poll_interval=0.0)
    orchestrator = ReconciliationOrchestrator(client, bus, detector, clock=clock)
    tx = engine.generate_transaction(scenario=scenario, now=clock())["transaction_id"]
    clock.advance(advance)
    engine.pump(clock())
    await detector.cycle()
    assert not detector.queue.empty(), f"{scenario} was not flagged"
    batch = [detector.queue.get_nowait()]
    state = await orchestrator.process(batch)
    await detector.cycle()
    return tx, state, detector, orchestrator


@pytest.mark.parametrize(
    "scenario, expected_diagnoses",
    [
        (InjectionScenario.MISSING_FX_FEE, {"MISSING_FX_FEE"}),
        (InjectionScenario.DUPLICATE_ENTRY, {"DUPLICATE_WEBHOOK_DELIVERY"}),
        (InjectionScenario.MERCHANT_CODE_MISMATCH, {"MISROUTED_PAYOUT_DESCRIPTOR"}),
        (InjectionScenario.SEQUENCE_ANOMALY, {"CLOCK_SKEW_NORMALIZED"}),
        (InjectionScenario.MISSING_ENTRY, {"WEBHOOK_DELIVERY_GAP"}),
        (InjectionScenario.STATUS_MISMATCH, {"CAPTURE_CONFIRMATION_LOST", "REFUND_NOT_PROPAGATED"}),
    ],
)
async def test_graph_settles_each_scenario(client, engine, clock, bus, scenario, expected_diagnoses):
    tx, state, detector, orchestrator = await settle_scenario(engine, client, clock, bus, scenario)
    assert state["unreconciled_deltas"] == [] and state["active_audits"] == []
    assert state["metrics"]["audits_verified"] == 1 and state["metrics"]["audits_escalated"] == 0
    assert len(state["corrected_balances"]) >= 1
    assert state["batch_outcomes"][0]["outcome"] == "verified"
    assert state["batch_outcomes"][0]["diagnosis"] in expected_diagnoses
    assert set(state["metrics"]["by_diagnosis"]) <= expected_diagnoses
    row = detector.rows[tx]
    assert row.state == "matched" and row.repaired is True
    assert row.diagnosis in expected_diagnoses
    metrics = orchestrator.metrics()
    assert metrics["corrected_balances"] == len(state["corrected_balances"])
    types = [e["type"] for e in bus.recent(100)]
    for expected in ("discrepancy_flagged", "audit_started", "audit_step", "adjustment_posted", "audit_verified", "batch_report", "metrics"):
        assert expected in types, expected


async def test_amount_variance_uses_two_of_three_consensus(client, clock, bus):
    engine = LedgerSimulationEngine(SimulationConfig(seed=11, discrepancy_rate=0.0, adjustment_reject_rate=0.0), clock=clock)
    async with FinancialMCPClient.in_memory(create_server(engine)) as own_client:
        detector = AnomalyDetector(own_client, bus, clock=clock, poll_interval=0.0)
        orchestrator = ReconciliationOrchestrator(own_client, bus, detector, clock=clock)
        tx = engine.generate_transaction(now=clock())["transaction_id"]
        clock.advance(5.0)
        engine.pump(clock())
        internal = engine.streams[Stream.INTERNAL].records_for(tx)[0]
        internal.amount = internal.amount + 12
        engine.streams[Stream.INTERNAL].touch(internal)
        await detector.cycle()
        state = await orchestrator.process([detector.queue.get_nowait()])
        assert state["batch_outcomes"][0]["diagnosis"] == "INTERNAL_AMOUNT_VARIANCE"
        entry = state["corrected_balances"][-1]
        assert entry["stream"] == "internal" and entry["source_of_truth"] == "consensus(stripe,bank)"
        assert entry["after"]["amount"] == engine.streams[Stream.STRIPE].records_for(tx)[0].to_dict()["amount"]
        assert state["metrics"]["corrected_amount_total"] == "12.00"


async def test_three_way_conflict_escalates_and_flags_account(client, engine, clock, bus):
    detector = AnomalyDetector(client, bus, clock=clock, poll_interval=0.0)
    orchestrator = ReconciliationOrchestrator(client, bus, detector, clock=clock)
    summary = engine.generate_transaction(now=clock())
    tx = summary["transaction_id"]
    clock.advance(5.0)
    engine.pump(clock())
    internal = engine.streams[Stream.INTERNAL].records_for(tx)[0]
    internal.amount = internal.amount + 7
    engine.streams[Stream.INTERNAL].touch(internal)
    bank = engine.streams[Stream.BANK].records_for(tx)[0]
    bank.amount = bank.amount - 3
    engine.streams[Stream.BANK].touch(bank)
    await detector.cycle()
    state = await orchestrator.process([detector.queue.get_nowait()])
    assert state["batch_outcomes"][0]["outcome"] == "escalated"
    assert state["batch_outcomes"][0]["diagnosis"] == "THREE_WAY_AMOUNT_CONFLICT"
    assert state["unreconciled_deltas"][0]["status"] == "escalated"
    flag = state["flagged_accounts"][summary["merchant_code"]]
    assert flag["status"] == "manual_review_hold" and tx in flag["transactions"]
    assert state["corrected_balances"] == []
    await detector.cycle()
    assert detector.rows[tx].state == "escalated"
    metrics = orchestrator.metrics()
    assert metrics["flagged_accounts"] == 1 and metrics["escalated_deltas"] == 1 and metrics["unreconciled_deltas"] == 1


async def test_correction_loop_retries_after_transient_rejection(clock, bus):
    engine = LedgerSimulationEngine(SimulationConfig(seed=5, discrepancy_rate=0.0, adjustment_reject_rate=1.0), clock=clock)
    async with FinancialMCPClient.in_memory(create_server(engine)) as client:
        tx, state, detector, _ = await settle_scenario(engine, client, clock, bus, InjectionScenario.MISSING_FX_FEE)
        assert state["metrics"]["adjustments_failed"] == 1
        assert state["metrics"]["correction_retries"] == 1
        assert state["metrics"]["audits_verified"] == 1
        assert state["attempt"] == 2
        assert detector.rows[tx].repaired
        assert any(e["type"] == "adjustment_rejected" for e in bus.recent(200))


async def test_delayed_settlement_accrues_then_clears(client, engine, clock, bus):
    detector = AnomalyDetector(client, bus, clock=clock, poll_interval=0.0)
    orchestrator = ReconciliationOrchestrator(client, bus, detector, clock=clock)
    tx = engine.generate_transaction(scenario=InjectionScenario.DELAYED_ENTRY, now=clock())["transaction_id"]
    clock.advance(9.0)
    engine.pump(clock())
    await detector.cycle()
    first = detector.queue.get_nowait()
    assert first.kind is DiscrepancyKind.DELAYED_ENTRY and first.stream is Stream.BANK
    state = await orchestrator.process([first])
    assert state["batch_outcomes"][0]["diagnosis"] == "SETTLEMENT_IN_TRANSIT"
    accrual = state["corrected_balances"][-1]
    assert accrual["action"] == "create" and accrual["after"]["status"] == "in_transit"
    await detector.cycle()
    assert detector.rows[tx].state == "matched"

    # the real clearing entry arrives late: accrual is cleared, latency breach acknowledged
    clock.advance(20.0)
    engine.pump(clock())
    await detector.cycle()
    second = detector.queue.get_nowait()
    assert second.kind is DiscrepancyKind.TIMING_MISMATCH
    state = await orchestrator.process([second])
    assert state["batch_outcomes"][0]["diagnosis"] == "LATE_SETTLEMENT"
    assert state["metrics"]["audits_verified"] == 2 and state["metrics"]["batches"] == 2
    await detector.cycle()
    row = detector.rows[tx]
    assert row.state == "matched" and row.to_dict()["cells"]["bank"]["origin"] == "native"


async def test_state_accumulates_across_batches_on_one_thread(client, engine, clock, bus):
    detector = AnomalyDetector(client, bus, clock=clock, poll_interval=0.0)
    orchestrator = ReconciliationOrchestrator(client, bus, detector, clock=clock, batch_size=2)
    for scenario in (InjectionScenario.MISSING_FX_FEE, InjectionScenario.DUPLICATE_ENTRY, InjectionScenario.MERCHANT_CODE_MISMATCH):
        engine.generate_transaction(scenario=scenario, now=clock())
    clock.advance(5.0)
    engine.pump(clock())
    await detector.cycle()
    batch = [detector.queue.get_nowait() for _ in range(3)]
    state = await orchestrator.process(batch[:2])
    assert state["metrics"]["audits_processed"] == 2 and state["cycle"] == 1
    state = await orchestrator.process(batch[2:])
    assert state["metrics"]["audits_processed"] == 3 and state["metrics"]["batches"] == 2 and state["cycle"] == 2
    assert len(state["corrected_balances"]) >= 3
    assert orchestrator.snapshot()["cycle"] == 2
    assert len(state["audit_log"]) > 10
    persisted = orchestrator.graph.get_state(orchestrator.config).values
    assert persisted["metrics"]["audits_processed"] == 3


async def test_orchestrator_run_loop_drains_queue(client, engine, clock, bus):
    import asyncio

    detector = AnomalyDetector(client, bus, clock=clock, poll_interval=0.0)
    orchestrator = ReconciliationOrchestrator(client, bus, detector, clock=clock, batch_window=0.05)
    tx = engine.generate_transaction(scenario=InjectionScenario.MISSING_FX_FEE, now=clock())["transaction_id"]
    clock.advance(5.0)
    engine.pump(clock())
    await detector.cycle()
    stop = asyncio.Event()
    task = asyncio.create_task(orchestrator.run(stop))
    for _ in range(100):
        if orchestrator.batches:
            break
        await asyncio.sleep(0.05)
    stop.set()
    await asyncio.wait_for(task, timeout=3)
    assert orchestrator.batches == 1 and orchestrator.processed == 1
    await detector.cycle()
    assert detector.rows[tx].repaired


async def test_active_audits_metric_is_live_while_a_problem_is_being_fixed(client, engine, clock, bus, monkeypatch):
    detector = AnomalyDetector(client, bus, clock=clock, poll_interval=0.0)
    orchestrator = ReconciliationOrchestrator(client, bus, detector, clock=clock)
    tx = engine.generate_transaction(scenario=InjectionScenario.MISSING_FX_FEE, now=clock())["transaction_id"]
    clock.advance(5.0)
    engine.pump(clock())
    await detector.cycle()
    during = []
    post = client.post_adjustment_entry

    async def spy(*args, **kwargs):
        during.append(orchestrator.metrics())
        return await post(*args, **kwargs)

    monkeypatch.setattr(client, "post_adjustment_entry", spy)
    assert orchestrator.metrics()["active_audits"] == 0
    await orchestrator.process([detector.queue.get_nowait()])
    assert during[0]["active_audits"] == 1
    assert during[0]["active_audit_list"][0]["transaction_id"] == tx
    assert during[0]["active_audit_list"][0]["step"] == "adjudicate"
    assert orchestrator.metrics()["active_audits"] == 0 and orchestrator.metrics()["active_audit_list"] == []


def test_graph_topology_is_described():
    class _Dummy:
        async def isolate(self, s): return {}
        investigate = adjudicate = settle = verify = escalate = close_audit = isolate

    from mesh.graph import build_reconciliation_graph

    compiled = build_reconciliation_graph(_Dummy(), checkpointer=None)
    mermaid = describe_graph(compiled)
    for node in ("intake", "triage", "isolate", "investigate", "adjudicate", "settle", "verify", "escalate", "close_audit", "report"):
        assert node in mermaid
