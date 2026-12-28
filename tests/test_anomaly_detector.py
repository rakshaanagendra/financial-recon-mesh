"""Delta-matrix evaluation rules and the background detector loop."""
from __future__ import annotations

import pytest

from app.ledgers import InjectionScenario, LedgerSimulationEngine, SimulationConfig
from app.models import DiscrepancyKind, ReconciliationPolicy, Stream
from mesh.anomaly_detector import AnomalyDetector, evaluate_transaction

POLICY = ReconciliationPolicy()
T0 = 1_700_000_000.0


def rec(stream: str, amount: str, status: str, epoch: float, *, entry_id: str | None = None, merchant="MER-US-0142", origin="native", acknowledged=None, effective_epoch=None):
    return {
        "entry_id": entry_id or f"{stream}-{epoch}-{amount}",
        "transaction_id": "TXN-1",
        "stream": stream,
        "sequence_no": 1,
        "amount": amount,
        "currency": "USD",
        "timestamp": None,
        "epoch": epoch,
        "effective_epoch": effective_epoch,
        "merchant_code": merchant,
        "status": status,
        "origin": origin,
        "metadata": {},
        "acknowledged": acknowledged or [],
        "adjustments": [],
    }


def kinds(evaluation):
    return {(i.kind, i.stream) for i in evaluation.issues}


def test_clean_transaction_has_no_issues():
    ev = evaluate_transaction(
        "TXN-1",
        {"internal": [rec("internal", "97.20", "captured", T0)], "stripe": [rec("stripe", "97.20", "succeeded", T0 + 0.5)], "bank": [rec("bank", "97.20", "settled", T0 + 2.0)]},
        T0 + 3,
        POLICY,
    )
    assert ev.clean and ev.complete and ev.fingerprint == ""
    assert ev.deltas == {"internal_stripe": "0.00", "stripe_bank": "0.00", "internal_bank": "0.00"}
    assert ev.timing["capture_latency"] == 0.5 and ev.timing["settlement_latency"] == 1.5


def test_missing_entries_are_pending_within_sla_then_delayed_then_missing():
    entries = {"internal": [rec("internal", "10.00", "captured", T0)]}
    ev = evaluate_transaction("TXN-1", entries, T0 + 2, POLICY)
    assert ev.clean and ev.pending == ["stripe", "bank"] and ev.missing == ["stripe", "bank"]
    ev = evaluate_transaction("TXN-1", entries, T0 + 5, POLICY)
    assert kinds(ev) == {(DiscrepancyKind.DELAYED_ENTRY, Stream.STRIPE)} and ev.pending == ["bank"]
    ev = evaluate_transaction("TXN-1", entries, T0 + 9, POLICY)
    assert kinds(ev) == {(DiscrepancyKind.DELAYED_ENTRY, Stream.STRIPE), (DiscrepancyKind.DELAYED_ENTRY, Stream.BANK)}
    ev = evaluate_transaction("TXN-1", entries, T0 + 60, POLICY)
    assert {i.kind for i in ev.issues} == {DiscrepancyKind.MISSING_ENTRY}


def test_matching_window_defers_two_leg_comparisons_until_sla():
    entries = {"internal": [rec("internal", "100.00", "captured", T0)], "stripe": [rec("stripe", "98.50", "succeeded", T0 + 1)]}
    ev = evaluate_transaction("TXN-1", entries, T0 + 3, POLICY)  # bank leg still expected inside its SLA
    assert ev.clean and ev.deferred and ev.pending == ["bank"]
    assert ev.deltas["internal_stripe"] == "1.50"
    ev = evaluate_transaction("TXN-1", entries, T0 + 9, POLICY)  # bank overdue: compare the two legs, flag the gap
    assert not ev.deferred
    assert kinds(ev) == {(DiscrepancyKind.AMOUNT_MISMATCH, Stream.INTERNAL), (DiscrepancyKind.DELAYED_ENTRY, Stream.BANK)}


def test_amount_mismatch_identifies_outlier_by_majority():
    ev = evaluate_transaction(
        "TXN-1",
        {"internal": [rec("internal", "100.00", "captured", T0)], "stripe": [rec("stripe", "98.50", "succeeded", T0 + 1)], "bank": [rec("bank", "98.50", "settled", T0 + 2)]},
        T0 + 3,
        POLICY,
    )
    assert kinds(ev) == {(DiscrepancyKind.AMOUNT_MISMATCH, Stream.INTERNAL)}
    issue = ev.issues[0]
    assert issue.detail["majority"] == "98.50" and issue.detail["deltas"]["internal_stripe"] == "1.50"
    assert ev.top_issue().severity.value == "high"


def test_three_way_conflict_points_at_internal_first():
    ev = evaluate_transaction(
        "TXN-1",
        {"internal": [rec("internal", "100.00", "captured", T0)], "stripe": [rec("stripe", "98.50", "succeeded", T0 + 1)], "bank": [rec("bank", "90.00", "settled", T0 + 2)]},
        T0 + 3,
        POLICY,
    )
    assert kinds(ev) == {(DiscrepancyKind.AMOUNT_MISMATCH, Stream.INTERNAL)}
    assert ev.issues[0].detail["three_way"] is True


def test_status_mismatch_uses_gateway_as_reference():
    ev = evaluate_transaction(
        "TXN-1",
        {"internal": [rec("internal", "50.00", "captured", T0)], "stripe": [rec("stripe", "50.00", "refunded", T0 + 1)], "bank": [rec("bank", "50.00", "returned", T0 + 2)]},
        T0 + 3,
        POLICY,
    )
    assert kinds(ev) == {(DiscrepancyKind.STATUS_MISMATCH, Stream.INTERNAL)}
    assert ev.issues[0].detail["reference_stream"] == "stripe" and ev.issues[0].detail["target"] == "REVERSED"


def test_stuck_pending_status_flags_after_sla():
    entries = {"internal": [rec("internal", "50.00", "authorized", T0)], "stripe": [rec("stripe", "50.00", "succeeded", T0 + 1)], "bank": [rec("bank", "50.00", "settled", T0 + 2)]}
    assert evaluate_transaction("TXN-1", entries, T0 + 3, POLICY).clean
    ev = evaluate_transaction("TXN-1", entries, T0 + 5, POLICY)
    assert kinds(ev) == {(DiscrepancyKind.STATUS_MISMATCH, Stream.INTERNAL)} and ev.issues[0].detail["stuck_pending"] is True


def test_duplicate_sequence_timing_and_merchant_rules():
    entries = {
        "internal": [rec("internal", "20.00", "captured", T0)],
        "stripe": [rec("stripe", "20.00", "succeeded", T0 + 1, entry_id="a"), rec("stripe", "20.00", "succeeded", T0 + 1.5, entry_id="b")],
        "bank": [rec("bank", "20.00", "settled", T0 - 4, merchant="MER-EU-2210")],
    }
    ev = evaluate_transaction("TXN-1", entries, T0 + 5, POLICY)
    assert kinds(ev) == {
        (DiscrepancyKind.DUPLICATE_ENTRY, Stream.STRIPE),
        (DiscrepancyKind.SEQUENCE_ANOMALY, Stream.BANK),
        (DiscrepancyKind.MERCHANT_CODE_MISMATCH, Stream.BANK),
    }
    assert ev.entry_counts == {"internal": 1, "stripe": 2, "bank": 1}
    # voiding the replay clears the duplicate issue
    entries["stripe"][1]["status"] = "voided"
    assert (DiscrepancyKind.DUPLICATE_ENTRY, Stream.STRIPE) not in kinds(evaluate_transaction("TXN-1", entries, T0 + 5, POLICY))


def test_late_settlement_is_flagged_only_for_native_entries_and_can_be_acknowledged():
    entries = {"internal": [rec("internal", "20.00", "captured", T0)], "stripe": [rec("stripe", "20.00", "succeeded", T0 + 1)], "bank": [rec("bank", "20.00", "settled", T0 + 15)]}
    ev = evaluate_transaction("TXN-1", entries, T0 + 16, POLICY)
    assert kinds(ev) == {(DiscrepancyKind.TIMING_MISMATCH, Stream.BANK)}
    entries["bank"][0]["acknowledged"] = ["TIMING_MISMATCH"]
    assert evaluate_transaction("TXN-1", entries, T0 + 16, POLICY).clean
    accrual = {"internal": entries["internal"], "stripe": entries["stripe"], "bank": [rec("bank", "20.00", "in_transit", T0 + 15, origin="reconciliation_adjustment")]}
    assert evaluate_transaction("TXN-1", accrual, T0 + 16, POLICY).clean


def test_effective_timestamp_resolves_sequence_anomaly():
    entries = {"stripe": [rec("stripe", "20.00", "succeeded", T0 + 1)], "bank": [rec("bank", "20.00", "settled", T0 - 3, effective_epoch=T0 + 1.001)]}
    assert evaluate_transaction("TXN-1", entries, T0 + 2, POLICY).clean


pytestmark_async = pytest.mark.anyio


@pytest.mark.anyio
async def test_detector_flags_reconciles_and_publishes(client, engine, clock, bus):
    detector = AnomalyDetector(client, bus, clock=clock, poll_interval=0.0)
    tx = engine.generate_transaction(scenario=InjectionScenario.AMOUNT_MISMATCH, now=clock())["transaction_id"]
    clock.advance(5.0)
    engine.pump(clock())
    report = await detector.cycle()
    assert report["ingested"] == 3 and report["flagged"] == 1
    discrepancy = detector.queue.get_nowait()
    assert discrepancy.transaction_id == tx and discrepancy.kind is DiscrepancyKind.AMOUNT_MISMATCH
    assert detector.rows[tx].state == "drift" and detector.summary()["drift"] == 1
    assert [e["type"] for e in bus.recent(10) if e["type"] in ("discrepancy_flagged", "matrix_delta")] == ["discrepancy_flagged", "matrix_delta"]

    # second cycle does not re-flag while the audit is open
    assert (await detector.cycle())["flagged"] == 0

    detector.audit_started(tx)
    assert detector.rows[tx].state == "auditing"

    # settle the record out-of-band and confirm the matrix turns green
    view = engine.get_transaction(tx)
    amounts = {s: view["streams"][s][0]["amount"] for s in ("internal", "stripe", "bank")}
    majority = amounts["stripe"] if amounts["stripe"] == amounts["bank"] else amounts["internal"]
    for stream, amount in amounts.items():
        if amount != majority:
            engine.apply_adjustment(stream, tx, reason="test fix", amount=majority, resolves_kind="AMOUNT_MISMATCH")
    detector.audit_closed(tx, "verified", "INTERNAL_AMOUNT_VARIANCE")
    report = await detector.cycle()
    row = detector.rows[tx]
    assert row.state == "matched" and row.repaired and row.diagnosis == "INTERNAL_AMOUNT_VARIANCE"
    snapshot = detector.matrix_snapshot(10)
    assert snapshot[0]["transaction_id"] == tx and snapshot[0]["state"] == "matched"
    assert detector.summary()["match_rate"] == 100.0


@pytest.mark.anyio
async def test_detector_escalation_blocks_reflag_until_picture_changes(client, engine, clock, bus):
    detector = AnomalyDetector(client, bus, clock=clock, poll_interval=0.0)
    tx = engine.generate_transaction(scenario=InjectionScenario.MERCHANT_CODE_MISMATCH, now=clock())["transaction_id"]
    clock.advance(5.0)
    engine.pump(clock())
    await detector.cycle()
    detector.queue.get_nowait()
    detector.audit_closed(tx, "escalated", "MISROUTED_PAYOUT_DESCRIPTOR")
    await detector.cycle()
    assert detector.rows[tx].state == "escalated" and detector.queue.empty()
    # a different discrepancy on the same transaction re-opens it
    engine.apply_adjustment("internal", tx, reason="new drift", amount="1.00")
    await detector.cycle()
    assert not detector.queue.empty()
    assert detector.rows[tx].state == "drift"


@pytest.mark.anyio
async def test_pending_rows_do_not_flag_within_sla(client, engine, clock, bus):
    detector = AnomalyDetector(client, bus, clock=clock, poll_interval=0.0)
    engine.generate_transaction(now=clock())
    await detector.cycle()
    assert detector.summary() ["pending"] == 1 and detector.queue.empty()
    clock.advance(5.0)
    engine.pump(clock())
    await detector.cycle()
    assert detector.summary()["matched"] == 1


def test_a_wrong_correction_is_still_caught_by_the_final_check(clock):
    """The old check skipped amounts once a record had an amount correction, right or wrong."""
    engine = LedgerSimulationEngine(SimulationConfig(seed=7, discrepancy_rate=0.0, adjustment_reject_rate=0.0), clock=clock)
    tx = engine.generate_transaction(now=clock())["transaction_id"]
    clock.advance(5.0)
    engine.pump(clock())
    engine.apply_adjustment(Stream.INTERNAL, tx, reason="wrong fix", amount="1.00", resolves_kind="AMOUNT_MISMATCH")
    ev = evaluate_transaction(tx, engine.get_transaction(tx)["streams"], clock())
    assert kinds(ev) == {(DiscrepancyKind.AMOUNT_MISMATCH, Stream.INTERNAL)}
