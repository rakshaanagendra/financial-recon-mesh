"""Simulation engine: three-ledger flow, scenario injection, change feeds, adjustments."""
from __future__ import annotations

from decimal import Decimal

import pytest

from app.ledgers import AdjustmentRejected, InjectionScenario, LedgerSimulationEngine, SimulationConfig
from app.models import Stream, money


def live(engine: LedgerSimulationEngine, stream: Stream, tx: str):
    return [r for r in engine.streams[stream].records_for(tx) if r.status != "voided"]


def test_transaction_flows_through_three_ledgers(engine, clock):
    summary = engine.generate_transaction(now=clock())
    tx = summary["transaction_id"]
    assert summary["scenario"] is None
    assert len(live(engine, Stream.INTERNAL, tx)) == 1
    assert not live(engine, Stream.STRIPE, tx) and not live(engine, Stream.BANK, tx)

    engine.pump(clock())  # nothing due yet
    assert not live(engine, Stream.STRIPE, tx)

    clock.advance(5.0)
    delivered = engine.pump(clock())
    assert {r.stream for r in delivered} == {Stream.STRIPE, Stream.BANK}
    internal, stripe, bank = (live(engine, s, tx)[0] for s in (Stream.INTERNAL, Stream.STRIPE, Stream.BANK))
    assert internal.amount == stripe.amount == bank.amount == money(summary["expected_net"])
    assert (internal.status, stripe.status, bank.status) == ("captured", "succeeded", "settled")
    assert internal.epoch <= stripe.epoch <= bank.epoch
    events = [e["event"] for e in engine.query_history(tx)["events"]]
    assert events == ["order_created", "payment_captured", "webhook_received", "clearing_entry_posted"]


def test_fees_follow_the_merchant_schedule(engine, clock):
    summary = engine.generate_transaction(now=clock())
    merchant = engine.merchants[summary["merchant_code"]]
    gross = money(summary["gross_amount"])
    assert money(summary["expected_net"]) == merchant.expected_net(gross, summary["cross_border"])


def test_missing_fx_fee_scenario_inflates_internal_net(engine, clock):
    summary = engine.generate_transaction(scenario=InjectionScenario.MISSING_FX_FEE, now=clock())
    tx = summary["transaction_id"]
    clock.advance(5.0)
    engine.pump(clock())
    internal = live(engine, Stream.INTERNAL, tx)[0]
    stripe = live(engine, Stream.STRIPE, tx)[0]
    bank = live(engine, Stream.BANK, tx)[0]
    fx_fee = money(stripe.metadata["fx_fee"])
    assert fx_fee > 0
    assert internal.metadata["fx_fee"] == "0.00"
    assert internal.amount - stripe.amount == fx_fee
    assert stripe.amount == bank.amount


@pytest.mark.parametrize(
    "scenario, check",
    [
        (InjectionScenario.DUPLICATE_ENTRY, lambda e, tx: len(live(e, Stream.STRIPE, tx)) == 2),
        (InjectionScenario.MISSING_ENTRY, lambda e, tx: not live(e, Stream.STRIPE, tx) and live(e, Stream.BANK, tx)),
        (InjectionScenario.MERCHANT_CODE_MISMATCH, lambda e, tx: live(e, Stream.BANK, tx)[0].merchant_code != live(e, Stream.INTERNAL, tx)[0].merchant_code),
        (InjectionScenario.SEQUENCE_ANOMALY, lambda e, tx: live(e, Stream.BANK, tx)[0].epoch < live(e, Stream.STRIPE, tx)[0].epoch - 1.0),
        (InjectionScenario.STATUS_MISMATCH, lambda e, tx: len({r.status for r in (live(e, Stream.INTERNAL, tx)[0], live(e, Stream.STRIPE, tx)[0])} & {"authorized", "refunded"}) >= 1),
        (InjectionScenario.AMOUNT_MISMATCH, lambda e, tx: len({live(e, s, tx)[0].amount for s in Stream}) > 1),
    ],
)
def test_scenarios_produce_expected_drift(engine, clock, scenario, check):
    tx = engine.generate_transaction(scenario=scenario, now=clock())["transaction_id"]
    clock.advance(6.0)
    engine.pump(clock())
    assert check(engine, tx), scenario


def test_delayed_entry_arrives_after_sla(engine, clock):
    tx = engine.generate_transaction(scenario=InjectionScenario.DELAYED_ENTRY, now=clock())["transaction_id"]
    clock.advance(9.0)
    engine.pump(clock())
    assert live(engine, Stream.STRIPE, tx) and not live(engine, Stream.BANK, tx)
    clock.advance(20.0)
    engine.pump(clock())
    assert live(engine, Stream.BANK, tx)


def test_change_feed_is_incremental_and_paginated(engine, clock):
    for _ in range(5):
        engine.generate_transaction(now=clock())
    first = engine.fetch_changes(Stream.INTERNAL, 0, limit=2)
    assert first["count"] == 2 and first["has_more"] is True
    second = engine.fetch_changes(Stream.INTERNAL, first["next_sequence"], limit=10)
    assert second["count"] == 3 and second["has_more"] is False
    assert second["next_sequence"] == engine.streams[Stream.INTERNAL].watermark
    seen = {r["entry_id"] for r in first["records"]} | {r["entry_id"] for r in second["records"]}
    assert len(seen) == 5
    tx = first["records"][0]["transaction_id"]
    engine.apply_adjustment(Stream.INTERNAL, tx, reason="test amend", amount="1.00")
    third = engine.fetch_changes(Stream.INTERNAL, second["next_sequence"], limit=10)
    assert [r["transaction_id"] for r in third["records"]] == [tx]
    assert third["records"][0]["amount"] == "1.00"


def test_apply_adjustment_amend_void_and_create(engine, clock):
    tx = engine.generate_transaction(scenario=InjectionScenario.DUPLICATE_ENTRY, now=clock())["transaction_id"]
    clock.advance(6.0)
    engine.pump(clock())
    stripe_entries = live(engine, Stream.STRIPE, tx)
    assert len(stripe_entries) == 2

    voided = engine.apply_adjustment(Stream.STRIPE, tx, reason="dup", resolves_kind="DUPLICATE_ENTRY", void_entry_id=stripe_entries[1].entry_id)
    assert voided["action"] == "void"
    assert len(live(engine, Stream.STRIPE, tx)) == 1
    assert "DUPLICATE_ENTRY" in engine.streams[Stream.STRIPE].entries[stripe_entries[1].entry_id].acknowledged

    amended = engine.apply_adjustment(Stream.INTERNAL, tx, reason="fx", resolves_kind="AMOUNT_MISMATCH", amount="42.42", status="captured")
    assert amended["action"] == "amend"
    assert live(engine, Stream.INTERNAL, tx)[0].amount == Decimal("42.42")
    assert amended["before"]["amount"] != "42.42" and amended["after"]["amount"] == "42.42"

    annotated = engine.apply_adjustment(Stream.BANK, tx, reason="late", resolves_kind="TIMING_MISMATCH")
    assert annotated["action"] == "annotate"
    assert "TIMING_MISMATCH" in live(engine, Stream.BANK, tx)[0].acknowledged

    events = [e["event"] for e in engine.query_history(tx)["events"]]
    assert events.count("adjustment_posted") == 3


def test_reconciling_entry_is_cleared_by_real_arrival(engine, clock):
    tx = engine.generate_transaction(scenario=InjectionScenario.DELAYED_ENTRY, now=clock())["transaction_id"]
    clock.advance(9.0)
    engine.pump(clock())
    created = engine.apply_adjustment(Stream.BANK, tx, reason="accrual", resolves_kind="DELAYED_ENTRY", amount=None, status="in_transit")
    assert created["action"] == "create"
    accrual = live(engine, Stream.BANK, tx)[0]
    assert accrual.origin == "reconciliation_adjustment" and accrual.status == "in_transit"
    assert accrual.amount == live(engine, Stream.STRIPE, tx)[0].amount

    clock.advance(20.0)
    engine.pump(clock())
    bank_live = live(engine, Stream.BANK, tx)
    assert len(bank_live) == 1 and bank_live[0].origin == "native"
    assert engine.streams[Stream.BANK].entries[accrual.entry_id].status == "voided"
    assert any(e["event"] == "reconciling_item_cleared" for e in engine.query_history(tx)["events"])


def test_adjustment_rejection_is_transient(clock):
    engine = LedgerSimulationEngine(SimulationConfig(seed=1, discrepancy_rate=0.0, adjustment_reject_rate=1.0), clock=clock)
    tx = engine.generate_transaction(now=clock())["transaction_id"]
    with pytest.raises(AdjustmentRejected):
        engine.apply_adjustment(Stream.INTERNAL, tx, reason="first")
    result = engine.apply_adjustment(Stream.INTERNAL, tx, reason="second")
    assert result["action"] == "annotate"
    assert engine.snapshot_stats()["adjustments_rejected"] == 1


def test_unknown_transaction_and_merchant_raise(engine):
    with pytest.raises(KeyError):
        engine.apply_adjustment(Stream.INTERNAL, "TXN-NOPE", reason="x")
    with pytest.raises(ValueError):
        engine.merchant_profile("MER-NOPE")


def test_control_and_stats(engine):
    assert engine.control("pause")["paused"] is True
    assert engine.control("resume", tick_interval=0.7) == {"action": "resume", "paused": False, "tick_interval": 0.7}
    assert engine.control("set_tick", tick_interval=99)["tick_interval"] == 30.0
    with pytest.raises(ValueError):
        engine.control("explode")
    stats = engine.snapshot_stats()
    assert stats["merchants"] == 8 and set(stats["watermarks"]) == {"internal", "stripe", "bank"}


def test_pruning_keeps_memory_bounded(clock):
    engine = LedgerSimulationEngine(SimulationConfig(seed=3, discrepancy_rate=0.5, max_transactions=50), clock=clock)
    for _ in range(80):
        engine.generate_transaction(now=clock())
        clock.advance(0.5)
        engine.pump(clock())
    assert len(engine.tx_order) <= 50
    assert engine.snapshot_stats()["transactions"] == 80
    for ledger in engine.streams.values():
        assert all(r.transaction_id in engine.tx_index for r in ledger.entries.values())
    # the change feed still serves cleanly after compaction
    page = engine.fetch_changes(Stream.INTERNAL, 0, 500)
    assert page["count"] == len(engine.streams[Stream.INTERNAL].entries)
