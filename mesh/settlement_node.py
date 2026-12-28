"""Settlement clearinghouse: the LangGraph nodes that isolate an unbalanced record,
run the correction agent loop against the historical ledger logs, determine the
source of truth via business rules, execute programmatic adjustment entries and
verify the corrected balances.

Node sequence (wired in ``mesh.graph``)::

    isolate -> investigate -> adjudicate -> settle -> verify -> close_audit
                    ^                                   |
                    +-------- retry (attempt < max) ----+
                                                         \\-> escalate
"""
from __future__ import annotations

import asyncio
import copy
import json
import logging
import time
from collections import Counter
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any, Callable

from app.models import (
    NATIVE_STATUS_FOR,
    RECONCILING_ENTRY_STATUS,
    SEVERITY_RANK,
    STREAM_ORDER,
    CanonicalStatus,
    DiscrepancyKind,
    Evaluation,
    Issue,
    ReconciliationPolicy,
    Stream,
    canonical_status,
    money,
    money_str,
    parse_iso,
    utc_iso,
)
from mesh.ai_detective import AIDetective
from mesh.anomaly_detector import evaluate_transaction
from mesh.event_bus import TelemetryBus
from mesh.mcp_client import FinancialMCPClient, MCPToolError
from mesh.state import initial_metrics

log = logging.getLogger("mesh.settlement")

AuditCallback = Callable[..., None]


# --------------------------------------------------------------------------- #
# Rule book
# --------------------------------------------------------------------------- #
@dataclass
class RuleOutcome:
    diagnosis: str
    source_of_truth: str
    rule: str
    rationale: str
    confidence: float
    adjustments: list[dict[str, Any]] = field(default_factory=list)
    action: str = "settle"  # settle | escalate


def _meta_money(meta: dict[str, Any] | None, key: str) -> Decimal | None:
    if not meta or meta.get(key) in (None, ""):
        return None
    try:
        return money(meta[key])
    except Exception:
        return None


def _profile_fx(profile: dict[str, Any] | None, gross: Decimal | None) -> Decimal | None:
    if not profile or gross is None:
        return None
    try:
        return money(gross * Decimal(str(profile["fx_pct"])) / Decimal(100))
    except Exception:
        return None


def _profile_processing(profile: dict[str, Any] | None, gross: Decimal | None) -> Decimal | None:
    if not profile or gross is None:
        return None
    try:
        return money(gross * Decimal(str(profile["processing_pct"])) / Decimal(100) + Decimal(str(profile["fixed_fee"])))
    except Exception:
        return None


def _adj(stream: Stream, tx: str, **fields: Any) -> dict[str, Any]:
    return {"stream": stream.value, "transaction_id": tx, **fields}


MAX_AI_RESTARTS = 3  # how often one case may start again because its amounts changed


def _rule_amount(issue: Issue, ev: Evaluation, primary: dict[Stream, dict[str, Any]], profile: dict[str, Any] | None, evidence: dict[str, Any], policy: ReconciliationPolicy) -> RuleOutcome:
    tx = ev.transaction_id
    amounts = {s: money(r["amount"]) for s, r in primary.items()}
    amt_i, amt_s, amt_b = amounts.get(Stream.INTERNAL), amounts.get(Stream.STRIPE), amounts.get(Stream.BANK)
    stripe_meta = (primary.get(Stream.STRIPE) or {}).get("metadata") or {}
    internal_meta = (primary.get(Stream.INTERNAL) or {}).get("metadata") or {}
    gross = _meta_money(stripe_meta, "gross_amount") or _meta_money(internal_meta, "gross_amount")
    stripe_fx = _meta_money(stripe_meta, "fx_fee")
    stripe_proc = _meta_money(stripe_meta, "processing_fee")
    internal_fx = _meta_money(internal_meta, "fx_fee")
    internal_proc = _meta_money(internal_meta, "processing_fee")
    schedule_fx = _profile_fx(profile, gross)
    schedule_proc = _profile_processing(profile, gross)
    amount_kind = DiscrepancyKind.AMOUNT_MISMATCH.value

    def fx_explains(diff: Decimal) -> bool:
        candidates = [x for x in (stripe_fx, schedule_fx) if x is not None and x > 0]
        return diff > 0 and any(diff == x for x in candidates) and (internal_fx is None or internal_fx == 0)

    def processing_explains(diff: Decimal) -> bool:
        candidates = [x for x in (stripe_proc, schedule_proc) if x is not None and x > 0]
        return diff > 0 and any(diff == x for x in candidates) and (internal_proc is None or internal_proc == 0)

    # R-AMT-01 / R-AMT-02: fee-schedule reconciliation between order ledger and gateway
    if amt_i is not None and amt_s is not None and amt_i != amt_s:
        diff = amt_i - amt_s
        if fx_explains(diff):
            corroborated = amt_b is not None and amt_b == amt_s
            adjustments = [
                _adj(
                    Stream.INTERNAL,
                    tx,
                    amount=money_str(amt_s),
                    reason=f"Book omitted FX conversion fee {money_str(diff)}; order net aligned to gateway settlement statement",
                    resolves_kind=amount_kind,
                )
            ]
            if amt_b is not None and amt_b != amt_s:
                adjustments.append(
                    _adj(
                        Stream.BANK,
                        tx,
                        amount=money_str(amt_s),
                        reason=f"Settlement variance {money_str(amt_b - amt_s)} vs gateway payout; clearing entry aligned pending bank claim",
                        resolves_kind=amount_kind,
                    )
                )
            return RuleOutcome(
                diagnosis="MISSING_FX_FEE" if len(adjustments) == 1 else "MISSING_FX_FEE_AND_SETTLEMENT_VARIANCE",
                source_of_truth="consensus(stripe,bank)" if corroborated else "stripe",
                rule="R-AMT-01 fee-schedule reconciliation",
                rationale=(
                    f"Order ledger net exceeds gateway net by exactly the FX conversion fee ({money_str(diff)}) "
                    f"itemised by the gateway{' and confirmed by the bank settlement' if corroborated else ''}; "
                    "the cross-border fee was omitted at order capture."
                ),
                confidence=0.97 if corroborated else (0.9 if len(adjustments) == 1 else 0.7),
                adjustments=adjustments,
            )
        if processing_explains(diff):
            return RuleOutcome(
                diagnosis="MISSING_PROCESSING_FEE",
                source_of_truth="stripe",
                rule="R-AMT-02 processing-fee reconciliation",
                rationale=f"Order ledger net exceeds gateway net by exactly the processing fee ({money_str(diff)}) itemised by the gateway.",
                confidence=0.92,
                adjustments=[
                    _adj(Stream.INTERNAL, tx, amount=money_str(amt_s), reason=f"Book omitted processing fee {money_str(diff)}; order net aligned to gateway statement", resolves_kind=amount_kind)
                ],
            )

    # R-AMT-03: two-of-three consensus overrides the order ledger
    if amt_s is not None and amt_b is not None and amt_s == amt_b and amt_i is not None and amt_i != amt_s:
        return RuleOutcome(
            diagnosis="INTERNAL_AMOUNT_VARIANCE",
            source_of_truth="consensus(stripe,bank)",
            rule="R-AMT-03 two-of-three consensus",
            rationale=(
                f"Gateway and bank independently agree on {money_str(amt_s)}; order ledger booked {money_str(amt_i)} "
                f"(variance {money_str(amt_i - amt_s)}). Consensus of two independent parties governs."
            ),
            confidence=0.9,
            adjustments=[
                _adj(Stream.INTERNAL, tx, amount=money_str(amt_s), reason=f"Correct order-ledger net variance {money_str(amt_i - amt_s)} to settled consensus {money_str(amt_s)}", resolves_kind=amount_kind)
            ],
        )

    # R-AMT-04: bank settlement variance against agreeing order ledger + gateway
    if amt_i is not None and amt_s is not None and amt_i == amt_s and amt_b is not None and amt_b != amt_s:
        direction = "short" if amt_b < amt_s else "over"
        return RuleOutcome(
            diagnosis="BANK_SETTLEMENT_VARIANCE",
            source_of_truth="stripe",
            rule="R-AMT-04 gateway payout primacy",
            rationale=(
                f"Order ledger and gateway agree on {money_str(amt_s)}; bank cleared {money_str(amt_b)} "
                f"({direction} by {money_str(abs(amt_s - amt_b))}). The gateway payout statement governs expected settlement; "
                "a reconciling item is booked against the clearing entry."
            ),
            confidence=0.85,
            adjustments=[
                _adj(Stream.BANK, tx, amount=money_str(amt_s), reason=f"Settlement variance {money_str(amt_b - amt_s)} vs gateway payout; clearing entry aligned to captured net {money_str(amt_s)} pending bank claim", resolves_kind=amount_kind)
            ],
        )

    # R-AMT-05: gateway reporting variance against agreeing order ledger + bank
    if amt_i is not None and amt_b is not None and amt_i == amt_b and amt_s is not None and amt_s != amt_i:
        return RuleOutcome(
            diagnosis="GATEWAY_REPORTING_VARIANCE",
            source_of_truth="consensus(internal,bank)",
            rule="R-AMT-05 two-of-three consensus",
            rationale=f"Order ledger and bank agree on {money_str(amt_i)}; gateway reported {money_str(amt_s)}. Consensus governs the gateway event record.",
            confidence=0.8,
            adjustments=[
                _adj(Stream.STRIPE, tx, amount=money_str(amt_i), reason=f"Gateway reporting variance {money_str(amt_s - amt_i)}; event net aligned to order/bank consensus", resolves_kind=amount_kind)
            ],
        )

    # R-AMT-09: three-way conflict without a fee explanation -> hold
    if amt_i is not None and amt_s is not None and amt_b is not None:
        return RuleOutcome(
            diagnosis="THREE_WAY_AMOUNT_CONFLICT",
            source_of_truth="undetermined",
            rule="R-AMT-09 three-way conflict hold",
            rationale=(
                f"All three ledgers disagree ({money_str(amt_i)} / {money_str(amt_s)} / {money_str(amt_b)}) and no "
                "fee-schedule rule explains the spread; automated correction withheld, account placed on manual review."
            ),
            confidence=0.35,
            action="escalate",
        )

    # R-AMT-06 / R-AMT-07: two-way splits while the third ledger is still outstanding
    if len(amounts) == 2 and amt_s is not None:
        other = next(s for s in amounts if s is not Stream.STRIPE)
        return RuleOutcome(
            diagnosis="TWO_WAY_VARIANCE_GATEWAY_PRIMACY",
            source_of_truth="stripe",
            rule="R-AMT-06 gateway primacy",
            rationale=f"Only two ledgers report; gateway captured {money_str(amt_s)} while {other.label} shows {money_str(amounts[other])}. The processor record governs until the third ledger arrives.",
            confidence=0.72,
            adjustments=[
                _adj(other, tx, amount=money_str(amt_s), reason=f"Align {other.short} net to gateway captured amount {money_str(amt_s)}", resolves_kind=amount_kind)
            ],
        )
    if len(amounts) == 2 and amt_i is not None and amt_b is not None:
        return RuleOutcome(
            diagnosis="TWO_WAY_VARIANCE_BANK_PRIMACY",
            source_of_truth="bank",
            rule="R-AMT-07 settled-cash primacy",
            rationale=f"Gateway event outstanding; bank settled {money_str(amt_b)} against order net {money_str(amt_i)}. Settled cash governs.",
            confidence=0.65,
            adjustments=[
                _adj(Stream.INTERNAL, tx, amount=money_str(amt_b), reason=f"Align order net to settled cash {money_str(amt_b)}", resolves_kind=amount_kind)
            ],
        )
    return RuleOutcome("UNCLASSIFIED_AMOUNT_VARIANCE", "undetermined", "R-AMT-99 fallback", "No amount rule matched the observed ledger picture.", 0.3, action="escalate")


def _rule_status(issue: Issue, ev: Evaluation, primary: dict[Stream, dict[str, Any]], profile: dict[str, Any] | None, evidence: dict[str, Any], policy: ReconciliationPolicy) -> RuleOutcome:
    tx = ev.transaction_id
    stream = issue.stream
    rec = primary.get(stream)
    canon = {Stream(k): v for k, v in ev.canonical.items() if v}
    if rec is None:
        return RuleOutcome("STATUS_RECORD_MISSING", "undetermined", "R-STA-99 fallback", "Status conflict reported for a ledger with no live entry.", 0.3, action="escalate")
    ref_stream: Stream | None = None
    for candidate in (Stream.STRIPE, Stream.BANK, Stream.INTERNAL):
        if candidate is not stream and canon.get(candidate) not in (None, "PENDING"):
            ref_stream = candidate
            break
    if ref_stream is None:
        return RuleOutcome("STATUS_INDETERMINATE", "undetermined", "R-STA-98 no authoritative state", "No other ledger reports a non-pending state to align to.", 0.3, action="escalate")
    target = CanonicalStatus(canon[ref_stream])
    native = NATIVE_STATUS_FOR[stream][target]
    current = canon.get(stream)
    if stream is Stream.INTERNAL and target is CanonicalStatus.REVERSED:
        diagnosis = "REFUND_NOT_PROPAGATED"
    elif stream is Stream.INTERNAL and target is CanonicalStatus.SETTLED and current == "PENDING":
        diagnosis = "CAPTURE_CONFIRMATION_LOST"
    elif target is CanonicalStatus.FAILED:
        diagnosis = "FAILED_PAYMENT_RECORDED_AS_SETTLED"
    else:
        diagnosis = "STATUS_DRIFT"
    return RuleOutcome(
        diagnosis=diagnosis,
        source_of_truth=ref_stream.value,
        rule="R-STA-01 gateway payment-state primacy" if ref_stream is Stream.STRIPE else "R-STA-02 settlement-state primacy",
        rationale=(
            f"{ref_stream.label} reports '{primary[ref_stream]['status']}' ({target.value}); {stream.label} still shows "
            f"'{rec['status']}' ({current}). The payment processor's state is authoritative for payment lifecycle."
        ),
        confidence=0.93 if ref_stream is Stream.STRIPE else 0.8,
        adjustments=[
            _adj(stream, tx, status=native, reason=f"Align {stream.short} state '{rec['status']}' to {ref_stream.short} '{primary[ref_stream]['status']}' ({target.value})", resolves_kind=DiscrepancyKind.STATUS_MISMATCH.value)
        ],
    )


def _rule_duplicate(issue: Issue, ev: Evaluation, primary: dict[Stream, dict[str, Any]], profile: dict[str, Any] | None, evidence: dict[str, Any], policy: ReconciliationPolicy) -> RuleOutcome:
    tx = ev.transaction_id
    stream = issue.stream
    entries = [
        e
        for e in ((evidence.get("transaction") or {}).get("streams") or {}).get(stream.value, [])
        if e.get("status") != "voided"
    ]
    entries.sort(key=lambda e: (float(e.get("epoch") or 0.0), int(e.get("sequence_no") or 0)))
    if len(entries) < 2:
        return RuleOutcome("DUPLICATE_ALREADY_RESOLVED", stream.value, "R-DUP-00 no-op", "Only one live entry remains.", 0.99)
    keep, duplicates = entries[0], entries[1:]
    adjustments = [
        _adj(stream, tx, void_entry_id=d["entry_id"], reason=f"Void duplicate {stream.short} entry {d['entry_id']} (idempotent replay of {keep['entry_id']})", resolves_kind=DiscrepancyKind.DUPLICATE_ENTRY.value)
        for d in duplicates
    ]
    return RuleOutcome(
        diagnosis="DUPLICATE_WEBHOOK_DELIVERY" if stream is Stream.STRIPE else "DUPLICATE_POSTING",
        source_of_truth="internal",
        rule="R-DUP-01 idempotency enforcement",
        rationale=f"{len(entries)} live {stream.short} entries share one order; the earliest ({keep['entry_id']}) is retained and {len(duplicates)} replay(s) voided.",
        confidence=0.98,
        adjustments=adjustments,
    )


def _rule_missing(issue: Issue, ev: Evaluation, primary: dict[Stream, dict[str, Any]], profile: dict[str, Any] | None, evidence: dict[str, Any], policy: ReconciliationPolicy) -> RuleOutcome:
    tx = ev.transaction_id
    stream = issue.stream
    others = {s: r for s, r in primary.items() if s is not stream}
    if not others:
        return RuleOutcome("NO_REFERENCE_LEDGER", "undetermined", "R-MIS-99 fallback", "No other ledger has a record to reconstruct from.", 0.2, action="escalate")
    ref_stream = next(s for s in (Stream.STRIPE, Stream.BANK, Stream.INTERNAL) if s in others)
    ref = others[ref_stream]
    amount = money_str(ref["amount"])
    canon_ref = canonical_status(ref_stream, ref.get("status"))
    status = RECONCILING_ENTRY_STATUS[stream] if canon_ref is CanonicalStatus.SETTLED else NATIVE_STATUS_FOR[stream][canon_ref]
    corroborated = len(others) == 2 and len({money(r["amount"]) for r in others.values()}) == 1
    merchant_code = (primary.get(Stream.INTERNAL) or ref).get("merchant_code")
    names = ", ".join(s.label for s in others)
    if stream is Stream.STRIPE:
        diagnosis, confidence = "WEBHOOK_DELIVERY_GAP", (0.9 if corroborated else 0.66)
        reason = f"Gateway webhook not received; event reconstructed from {names} at {amount}"
        rule = "R-MIS-01 webhook reconstruction"
    elif stream is Stream.BANK:
        diagnosis, confidence = "SETTLEMENT_IN_TRANSIT", (0.88 if Stream.STRIPE in others else 0.7)
        reason = f"Payout not cleared within SLA; cash-in-transit reconciling item accrued from {ref_stream.label} net {amount}"
        rule = "R-MIS-02 cash-in-transit accrual"
    else:
        diagnosis, confidence = "ORDER_RECORD_GAP", 0.7
        reason = f"Order record absent; reconciled order entry created from {names} at {amount}"
        rule = "R-MIS-03 order reconstruction"
    truth = "consensus(" + ",".join(sorted(s.value for s in others)) + ")" if corroborated else ref_stream.value

    def _ts(rec: dict[str, Any]) -> float:
        return float(rec.get("effective_epoch") or rec.get("epoch") or 0.0)

    # Place the reconciling entry in causal order (order -> capture -> clearing) so the
    # verification pass does not read the reconstruction as a sequence anomaly.
    internal_rec, stripe_rec, bank_rec = primary.get(Stream.INTERNAL), primary.get(Stream.STRIPE), primary.get(Stream.BANK)
    if stream is Stream.STRIPE:
        anchor = _ts(internal_rec) + 0.001 if internal_rec else _ts(bank_rec) - 0.001  # type: ignore[arg-type]
    elif stream is Stream.BANK:
        anchor = max(_ts(r) for r in (stripe_rec, internal_rec) if r) + 0.001
    else:
        anchor = min(_ts(r) for r in others.values()) - 0.001
    return RuleOutcome(
        diagnosis=diagnosis,
        source_of_truth=truth,
        rule=rule,
        rationale=f"{stream.label} has no entry {issue.detail.get('age_seconds', 0)}s after creation; {names} agree on {amount} ({canon_ref.value}). {reason}.",
        confidence=confidence,
        adjustments=[
            _adj(stream, tx, amount=amount, status=status, merchant_code=merchant_code, effective_timestamp=utc_iso(anchor), reason=reason, resolves_kind=issue.kind.value)
        ],
    )


def _rule_sequence(issue: Issue, ev: Evaluation, primary: dict[Stream, dict[str, Any]], profile: dict[str, Any] | None, evidence: dict[str, Any], policy: ReconciliationPolicy) -> RuleOutcome:
    tx = ev.transaction_id
    stream = issue.stream
    pred_name = issue.detail.get("predecessor") or Stream.STRIPE.value
    pred_stream = Stream(pred_name)
    pred = primary.get(pred_stream)
    if pred is None:
        return RuleOutcome("SEQUENCE_REFERENCE_MISSING", "undetermined", "R-SEQ-99 fallback", "Predecessor record unavailable.", 0.3, action="escalate")
    new_ts = float(pred.get("effective_epoch") or pred["epoch"]) + 0.001
    skew = float(issue.detail.get("skew_seconds") or 0.0)
    return RuleOutcome(
        diagnosis="CLOCK_SKEW_NORMALIZED",
        source_of_truth=pred_stream.value,
        rule="R-SEQ-01 causal ordering",
        rationale=f"{stream.label} timestamp precedes {pred_stream.label} by {skew:.1f}s, which is causally impossible; the effective time is normalised to the predecessor's capture time.",
        confidence=0.9,
        adjustments=[
            _adj(stream, tx, effective_timestamp=utc_iso(new_ts), reason=f"Normalise {stream.short} clock skew of {skew:.1f}s; effective time set to {pred_stream.short} capture time", resolves_kind=DiscrepancyKind.SEQUENCE_ANOMALY.value)
        ],
    )


def _rule_timing(issue: Issue, ev: Evaluation, primary: dict[Stream, dict[str, Any]], profile: dict[str, Any] | None, evidence: dict[str, Any], policy: ReconciliationPolicy) -> RuleOutcome:
    tx = ev.transaction_id
    stream = issue.stream
    latency = float(issue.detail.get("latency_seconds") or 0.0)
    sla = float(issue.detail.get("sla_seconds") or policy.sla_for(stream))
    return RuleOutcome(
        diagnosis="LATE_SETTLEMENT" if stream is Stream.BANK else "LATE_WEBHOOK",
        source_of_truth=stream.value,
        rule="R-TIM-01 SLA breach acknowledgement",
        rationale=f"{stream.label} posted {latency:.1f}s after capture (SLA {sla:.0f}s); balances agree so the breach is logged and acknowledged without amount change.",
        confidence=0.95,
        adjustments=[
            _adj(stream, tx, reason=f"Late {stream.short} posting acknowledged: {latency:.1f}s vs SLA {sla:.0f}s; SLA breach logged, balances agree", resolves_kind=DiscrepancyKind.TIMING_MISMATCH.value)
        ],
    )


def _rule_merchant(issue: Issue, ev: Evaluation, primary: dict[Stream, dict[str, Any]], profile: dict[str, Any] | None, evidence: dict[str, Any], policy: ReconciliationPolicy) -> RuleOutcome:
    tx = ev.transaction_id
    stream = issue.stream
    rec = primary.get(stream) or {}
    expected = issue.detail.get("expected") or (primary.get(Stream.INTERNAL) or {}).get("merchant_code")
    if not expected:
        return RuleOutcome("MERCHANT_REFERENCE_MISSING", "undetermined", "R-MER-99 fallback", "No authoritative merchant code available.", 0.3, action="escalate")
    return RuleOutcome(
        diagnosis="MISROUTED_PAYOUT_DESCRIPTOR" if stream is Stream.BANK else "MERCHANT_ATTRIBUTION_DRIFT",
        source_of_truth="internal",
        rule="R-MER-01 order routing primacy",
        rationale=f"{stream.label} attributes the settlement to {rec.get('merchant_code')} while the order routing record says {expected}; the order system owns merchant attribution.",
        confidence=0.92,
        adjustments=[
            _adj(stream, tx, merchant_code=expected, reason=f"Re-route {stream.short} entry from merchant {rec.get('merchant_code')} to {expected} per order routing record", resolves_kind=DiscrepancyKind.MERCHANT_CODE_MISMATCH.value)
        ],
    )


def _rule_fallback(issue: Issue, ev: Evaluation, primary: dict[Stream, dict[str, Any]], profile: dict[str, Any] | None, evidence: dict[str, Any], policy: ReconciliationPolicy) -> RuleOutcome:
    return RuleOutcome("UNSUPPORTED_DISCREPANCY", "undetermined", "R-999 fallback", f"No rule for {issue.kind.value}.", 0.1, action="escalate")


RULES: dict[DiscrepancyKind, Callable[..., RuleOutcome]] = {
    DiscrepancyKind.AMOUNT_MISMATCH: _rule_amount,
    DiscrepancyKind.STATUS_MISMATCH: _rule_status,
    DiscrepancyKind.DUPLICATE_ENTRY: _rule_duplicate,
    DiscrepancyKind.MISSING_ENTRY: _rule_missing,
    DiscrepancyKind.DELAYED_ENTRY: _rule_missing,
    DiscrepancyKind.SEQUENCE_ANOMALY: _rule_sequence,
    DiscrepancyKind.TIMING_MISMATCH: _rule_timing,
    DiscrepancyKind.MERCHANT_CODE_MISMATCH: _rule_merchant,
}


def adjudicate(evaluation: Evaluation, evidence: dict[str, Any], policy: ReconciliationPolicy | None = None) -> dict[str, Any]:
    """Apply the business-rule book to every open issue and return a ruling."""
    policy = policy or ReconciliationPolicy()
    primary = {Stream(s): rec for s, rec in evaluation.primary.items() if rec}
    profile = evidence.get("profile") or None
    ordered = sorted(evaluation.issues, key=lambda i: (-SEVERITY_RANK[i.severity.value], i.kind.value, i.stream.value))
    outcomes: list[RuleOutcome] = []
    for issue in ordered:
        handler = RULES.get(issue.kind, _rule_fallback)
        try:
            outcomes.append(handler(issue, evaluation, primary, profile, evidence, policy))
        except Exception as exc:  # pragma: no cover - defensive
            log.exception("rule evaluation failed for %s", issue.key)
            outcomes.append(RuleOutcome("RULE_EVALUATION_ERROR", "undetermined", "R-ERR", f"rule failure: {exc}", 0.0, action="escalate"))
    if not outcomes:
        return {
            "action": "verify",
            "diagnosis": "SELF_HEALED",
            "diagnoses": [],
            "source_of_truth": "consensus",
            "rule": "R-000 no-op",
            "rules": [],
            "rationale": "All three ledgers agree at investigation time; no adjustment required.",
            "confidence": 1.0,
            "adjustments": [],
            "planned_adjustments": 0,
            "issue_keys": [],
        }
    adjustments: list[dict[str, Any]] = []
    seen: set[str] = set()
    for outcome in outcomes:
        for adjustment in outcome.adjustments:
            key = json.dumps(adjustment, sort_keys=True, default=str)
            if key not in seen:
                seen.add(key)
                adjustments.append(adjustment)
    action = "escalate" if any(o.action == "escalate" for o in outcomes) else "settle"
    confidence = min(o.confidence for o in outcomes)
    if action == "settle" and confidence < policy.min_ruling_confidence:
        action = "escalate"
    if action == "settle" and not adjustments:
        action = "verify"
    head = outcomes[0]
    return {
        "action": action,
        "diagnosis": head.diagnosis,
        "diagnoses": [o.diagnosis for o in outcomes],
        "source_of_truth": head.source_of_truth,
        "rule": head.rule,
        "rules": [o.rule for o in outcomes],
        "rationale": " | ".join(o.rationale for o in outcomes),
        "confidence": round(confidence, 2),
        "adjustments": adjustments if action == "settle" else [],
        "planned_adjustments": len(adjustments),
        "issue_keys": [i.key for i in evaluation.issues],
    }


def analyze_evidence(evaluation: Evaluation, history: list[dict[str, Any]], profile: dict[str, Any] | None) -> dict[str, Any]:
    """Summarise what the correction agent learned from the ledgers and the history log."""
    primary = {Stream(s): r for s, r in evaluation.primary.items() if r}
    amounts = {s: money(r["amount"]) for s, r in primary.items()}
    stripe_meta = (primary.get(Stream.STRIPE) or {}).get("metadata") or {}
    internal_meta = (primary.get(Stream.INTERNAL) or {}).get("metadata") or {}
    gross = _meta_money(stripe_meta, "gross_amount") or _meta_money(internal_meta, "gross_amount")
    explanations: list[dict[str, Any]] = []
    if Stream.INTERNAL in amounts and Stream.STRIPE in amounts and amounts[Stream.INTERNAL] != amounts[Stream.STRIPE]:
        diff = amounts[Stream.INTERNAL] - amounts[Stream.STRIPE]
        for label, fee in (
            ("gateway_fx_fee", _meta_money(stripe_meta, "fx_fee")),
            ("gateway_processing_fee", _meta_money(stripe_meta, "processing_fee")),
            ("schedule_fx_fee", _profile_fx(profile, gross)),
            ("schedule_processing_fee", _profile_processing(profile, gross)),
        ):
            if fee is not None and fee > 0:
                explanations.append({"pair": "internal_stripe", "candidate": label, "fee": money_str(fee), "delta": money_str(diff), "explains": diff == fee})
    counter = Counter(amounts.values())
    top = counter.most_common(1)[0] if counter else None
    return {
        "amounts": {s.value: money_str(a) for s, a in amounts.items()},
        "majority_amount": money_str(top[0]) if top and top[1] >= 2 else None,
        "fee_explanations": explanations,
        "canonical": evaluation.canonical,
        "issue_keys": [i.key for i in evaluation.issues],
        "history_event_types": dict(Counter(e.get("event") for e in history)),
        "prior_adjustments": sum(1 for e in history if e.get("event") == "adjustment_posted"),
        "prior_rejections": sum(1 for e in history if e.get("event") == "adjustment_rejected"),
    }


# --------------------------------------------------------------------------- #
# Clearinghouse nodes
# --------------------------------------------------------------------------- #
class SettlementClearinghouse:
    """Automated clearinghouse exposing async LangGraph node functions."""

    def __init__(
        self,
        client: FinancialMCPClient,
        bus: TelemetryBus | None = None,
        *,
        policy: ReconciliationPolicy | None = None,
        clock: Callable[[], float] = time.time,
        on_audit_started: AuditCallback | None = None,
        on_audit_closed: AuditCallback | None = None,
        settle_delay: float = 0.0,
        detective: AIDetective | None = None,
        ai_quiet_seconds: float = 5.0,
    ):
        self.client = client
        self.bus = bus
        self.policy = policy or ReconciliationPolicy()
        self.clock = clock
        self.on_audit_started = on_audit_started
        self.on_audit_closed = on_audit_closed
        self.settle_delay = settle_delay
        self.detective = detective
        self.ai_quiet_seconds = ai_quiet_seconds
        # Audits in flight right now. The graph state is only handed back once a whole
        # batch has finished, by which time its own active_audits list is empty again.
        self.live_audits: dict[str, dict[str, Any]] = {}

    # --------------------------------------------------------------- helpers
    def _track_live(self, event_type: str, payload: dict[str, Any]) -> None:
        tx = payload.get("transaction_id")
        if event_type == "audit_started":
            fields = {k: payload.get(k) for k in ("transaction_id", "merchant_code", "kind", "stream", "severity")}
            self.live_audits[tx] = {**fields, "step": "isolate", "attempt": 0}
        elif event_type == "audit_step" and tx in self.live_audits:
            self.live_audits[tx].update(step=payload.get("node"), attempt=payload.get("attempt", 0))
        elif event_type in ("audit_verified", "audit_escalated"):
            self.live_audits.pop(tx, None)

    def _publish(self, event_type: str, payload: dict[str, Any], level: str = "info", message: str = "") -> None:
        self._track_live(event_type, payload)
        if self.bus is not None:
            self.bus.publish(event_type, payload, level=level, message=message)

    def _entry(self, node: str, state: dict[str, Any], message: str, **extra: Any) -> dict[str, Any]:
        current = state.get("current") or {}
        return {
            "ts": utc_iso(self.clock()),
            "node": node,
            "transaction_id": current.get("transaction_id"),
            "attempt": int(state.get("attempt") or 0),
            "message": message,
            **extra,
        }

    def _step(self, node: str, state: dict[str, Any], message: str, level: str = "info", **payload: Any) -> dict[str, Any]:
        current = state.get("current") or {}
        self._publish(
            "audit_step",
            {"transaction_id": current.get("transaction_id"), "merchant_code": current.get("merchant_code"), "node": node, "attempt": int(state.get("attempt") or 0), **payload},
            level,
            message,
        )
        return self._entry(node, state, message, **payload)

    @staticmethod
    def _metrics(state: dict[str, Any]) -> dict[str, Any]:
        return copy.deepcopy(state.get("metrics") or initial_metrics())

    @staticmethod
    def _bump(metrics: dict[str, Any], bucket: str, key: str | None, by: int = 1) -> None:
        if key is None:
            return
        table = metrics.setdefault(bucket, {})
        table[key] = int(table.get(key, 0)) + by

    @staticmethod
    def _update_audit(state: dict[str, Any], tx: str, **fields: Any) -> list[dict[str, Any]]:
        audits = [dict(a) for a in (state.get("active_audits") or [])]
        for audit in audits:
            if audit.get("transaction_id") == tx:
                audit.update(fields)
        return audits

    @staticmethod
    def _update_delta(state: dict[str, Any], tx: str, **fields: Any) -> list[dict[str, Any]]:
        deltas = [dict(d) for d in (state.get("unreconciled_deltas") or [])]
        for delta in deltas:
            if delta.get("transaction_id") == tx:
                delta.update(fields)
        return deltas

    # ----------------------------------------------------------------- nodes
    async def isolate(self, state: dict[str, Any]) -> dict[str, Any]:
        current = dict(state.get("current") or {})
        tx = current["transaction_id"]
        now = self.clock()
        try:
            view = await self.client.get_transaction(tx)
        except MCPToolError as exc:
            view = {"transaction_id": tx, "streams": {}, "error": str(exc)}
        current.update({"status": "auditing", "isolated": True, "isolated_at": now})
        audits = [a for a in (state.get("active_audits") or []) if a.get("transaction_id") != tx]
        audits.append(
            {
                "transaction_id": tx,
                "merchant_code": current.get("merchant_code"),
                "kind": current.get("kind"),
                "stream": current.get("stream"),
                "severity": current.get("severity"),
                "started_at": now,
                "started_iso": utc_iso(now),
                "step": "isolate",
                "attempt": 0,
                "hold": True,
            }
        )
        deltas = self._update_delta(state, tx, status="auditing", isolated_at=now)
        if self.on_audit_started is not None:
            try:
                self.on_audit_started(tx)
            except Exception:  # pragma: no cover
                log.exception("on_audit_started callback failed")
        message = (
            f"AUDIT {tx}: record isolated ({current.get('severity')} {current.get('kind')} on {current.get('stream')}); "
            f"merchant {current.get('merchant_code')} placed on settlement hold"
        )
        self._publish(
            "audit_started",
            {**{k: current.get(k) for k in ("transaction_id", "merchant_code", "kind", "stream", "severity", "summary", "deltas", "amounts", "statuses")}, "entry_counts": view.get("entry_counts")},
            "warn",
            message,
        )
        return {
            "current": current,
            "active_audits": audits,
            "unreconciled_deltas": deltas,
            "evidence": {"isolated_view": view, "isolated_at": now},
            "attempt": 0,
            "ruling": None,
            "verification": None,
            "audit_log": [self._entry("isolate", {**state, "current": current}, message)],
        }

    async def investigate(self, state: dict[str, Any]) -> dict[str, Any]:
        """Correction agent loop step: gather ledger evidence, expanding depth each attempt."""
        current = state.get("current") or {}
        tx = current["transaction_id"]
        merchant = current.get("merchant_code")
        attempt = int(state.get("attempt") or 0) + 1
        depth = 25 * attempt
        now = self.clock()

        view = await self.client.get_transaction(tx)
        history = await self.client.query_ledger_history(tx, depth=depth)
        profile: dict[str, Any] | None = None
        if merchant:
            try:
                profile = await self.client.get_merchant_profile(merchant)
            except MCPToolError as exc:
                log.debug("merchant profile unavailable for %s: %s", merchant, exc)
        peers = None
        if merchant:
            try:
                peers = await self.client.list_merchant_transactions(merchant, limit=30)
            except MCPToolError:
                peers = None
        events = history.get("events") or []
        evaluation = evaluate_transaction(tx, view.get("streams") or {}, now, self.policy)
        analysis = analyze_evidence(evaluation, events, profile)
        evidence = {
            **(state.get("evidence") or {}),
            "transaction": view,
            "history": events,
            "history_depth": depth,
            "history_total": history.get("total_events"),
            "profile": profile,
            "peers": peers,
            "evaluation": evaluation.model_dump(mode="json"),
            "analysis": analysis,
            "gathered_at": now,
        }
        metrics = self._metrics(state)
        if attempt > 1:
            metrics["correction_retries"] = int(metrics.get("correction_retries", 0)) + 1
        audits = self._update_audit(state, tx, step="investigate", attempt=attempt)
        issue_keys = ", ".join(i.key for i in evaluation.issues) or "none"
        message = (
            f"Correction loop {attempt}/{self.policy.max_correction_attempts} for {tx}: queried {len(events)} history "
            f"event(s) at depth {depth}, fee schedule {'loaded' if profile else 'unavailable'}; open issues: {issue_keys}"
        )
        next_state = {**state, "attempt": attempt}
        return {
            "evidence": evidence,
            "attempt": attempt,
            "active_audits": audits,
            "metrics": metrics,
            "audit_log": [self._step("investigate", next_state, message, "info", depth=depth, issues=[i.key for i in evaluation.issues])],
        }

    async def adjudicate(self, state: dict[str, Any]) -> dict[str, Any]:
        """Determine the source of truth via business rules."""
        evidence = state.get("evidence") or {}
        evaluation = Evaluation.model_validate(evidence.get("evaluation") or {"transaction_id": (state.get("current") or {}).get("transaction_id", "")})
        ruling = adjudicate(evaluation, evidence, self.policy)
        ruling["attempt"] = int(state.get("attempt") or 0)
        tx = evaluation.transaction_id
        rulings = list(evidence.get("rulings") or []) + [{k: ruling[k] for k in ("diagnosis", "source_of_truth", "rule", "confidence", "action", "attempt")}]
        evidence = {**evidence, "rulings": rulings}
        audits = self._update_audit(state, tx, step="adjudicate", ruling=ruling.get("diagnosis"))
        if ruling["action"] == "escalate":
            level, message = "warn", f"RULING {tx}: {ruling['diagnosis']} via {ruling['rule']} (confidence {ruling['confidence']:.2f}) -> escalate"
        elif ruling["action"] == "verify":
            level, message = "info", f"RULING {tx}: {ruling['diagnosis']}; no adjustment required"
        else:
            level, message = "info", (
                f"RULING {tx}: {ruling['diagnosis']}; source of truth = {ruling['source_of_truth']} via {ruling['rule']} "
                f"(confidence {ruling['confidence']:.2f}); {len(ruling['adjustments'])} adjustment(s) planned"
            )
        return {
            "ruling": ruling,
            "evidence": evidence,
            "active_audits": audits,
            "audit_log": [self._step("adjudicate", state, message, level, ruling={k: ruling[k] for k in ("diagnosis", "source_of_truth", "rule", "confidence", "action")})],
        }

    async def _amounts_now(self, tx: str) -> dict[str, str | None]:
        view = await self.client.get_transaction(tx)
        return evaluate_transaction(tx, view.get("streams") or {}, self.clock(), self.policy).amounts

    async def _amounts_stay_the_same(self, tx: str, amounts: dict[str, str | None]) -> bool:
        """Watch the amounts for a few seconds. False as soon as one of them changes."""
        left = self.ai_quiet_seconds
        while left > 0:
            await asyncio.sleep(min(1.0, left))
            left -= 1.0
            if await self._amounts_now(tx) != amounts:
                return False
        return True

    async def ask_ai(self, state: dict[str, Any]) -> dict[str, Any]:
        """The rules are stuck: let the AI look things up and suggest a fix.

        The suggestion has already passed ``check_suggestion`` and the second AI when it gets here. With no
        usable suggestion the ruling stays "escalate", so a person takes the case.

        If an amount changes before the fix is saved, the case goes back to ``investigate``
        and starts again with the new amounts, at most ``MAX_AI_RESTARTS`` times.
        """
        assert self.detective is not None
        evidence = state.get("evidence") or {}
        evaluation = Evaluation.model_validate(evidence["evaluation"])
        tx = evaluation.transaction_id
        merchant = (state.get("current") or {}).get("merchant_code")
        wait = f" after {self.ai_quiet_seconds:g} seconds without changes" if self.ai_quiet_seconds > 0 else ""
        started = self._step("ask_ai", state, f"AI {tx}: the rules are stuck, asking the AI detective{wait}")

        def on_step(level: str, message: str, details: dict[str, Any]) -> None:
            self._publish("ai_step", {"transaction_id": tx, "merchant_code": merchant, **details}, level, f"{tx}: {message}")

        amounts = {k: v for k, v in evaluation.amounts.items() if v is not None}

        async def still_same() -> bool:
            return await self._amounts_now(tx) == evaluation.amounts

        if await self._amounts_stay_the_same(tx, evaluation.amounts):
            result = await self.detective.investigate(tx, merchant, amounts, on_step, still_same)
        else:
            result = {"outcome": "changed", "reason": "the amounts changed before the AI started", "lookups": []}
        # Whatever the AI answered, it only counts for the amounts that it was given.
        if result["outcome"] != "changed" and not await still_same():
            result = {**result, "outcome": "changed", "reason": "the amounts changed while the AI was working"}

        ruling = dict(state.get("ruling") or {})
        metrics = self._metrics(state)
        restarts = int(evidence.get("ai_restarts") or 0)
        if result["outcome"] == "changed" and restarts < MAX_AI_RESTARTS:
            self._bump(metrics, "ai_cases", "restarted")
            again = self._step("ask_ai", state, f"AI {tx}: {result['reason']}; starting again with the new amounts", "warn", outcome="changed", lookups=result["lookups"])
            return {
                "ruling": {**ruling, "action": "recheck", "ai": result},
                "evidence": {**evidence, "ai_restarts": restarts + 1},
                "attempt": max(0, int(state.get("attempt") or 0) - 1),  # nothing was corrected, so this was not a try
                "metrics": metrics,
                "audit_log": [started, again],
            }
        if result["outcome"] == "changed":
            result = {**result, "outcome": "failed", "reason": f"the amounts kept changing, {restarts + 1} times in all"}
        if result["outcome"] == "fix":
            suggestion = result["suggestion"]
            trusted, correct = suggestion["trusted_record"], money_str(amounts[suggestion["trusted_record"]])
            adjustments = []
            for stream in STREAM_ORDER:
                if stream.value == trusted:
                    continue
                causes = ", ".join(f"{e['cause']} {e['amount']} (note {e['note_id']})" for e in suggestion["explanations"] if e["wrong_record"] == stream.value)
                adjustments.append(
                    _adj(stream, tx, amount=correct, reason=f"AI fix, checked: {causes}", resolves_kind=DiscrepancyKind.AMOUNT_MISMATCH.value, actor="ai-detective")
                )
            ruling.update(
                action="settle",
                diagnosis="AI_EXPLAINED_MISMATCH",
                diagnoses=["AI_EXPLAINED_MISMATCH"],
                source_of_truth=trusted,
                rule="AI suggestion, checked by code and a second AI",
                rules=["AI suggestion, checked by code and a second AI"],
                rationale=result["reason"],
                confidence=None,  # the check is pass or fail; an AI's own score would mean little
                adjustments=adjustments,
                planned_adjustments=len(adjustments),
            )
            self._bump(metrics, "ai_cases", "fixed")
            level, message = "success", f"AI {tx}: suggestion accepted; {trusted} is right at {correct}"
        else:
            why = "the AI could not explain it" if result["outcome"] == "unsure" else "the AI could not be used"
            ruling["rationale"] = f"{ruling.get('rationale', '')} {why[0].upper()}{why[1:]}: {result['reason']}".strip()
            self._bump(metrics, "ai_cases", result["outcome"])
            level, message = "warn", f"AI {tx}: {why} ({result['reason']}); passing it to a person"
        ruling["ai"] = result
        rulings = list(evidence.get("rulings") or []) + [{k: ruling.get(k) for k in ("diagnosis", "source_of_truth", "rule", "confidence", "action", "attempt")}]
        finished = self._step("ask_ai", state, message, level, outcome=result["outcome"], lookups=result["lookups"])
        return {
            "ruling": ruling,
            "evidence": {**evidence, "rulings": rulings},
            "active_audits": self._update_audit(state, tx, step="ask_ai", ruling=ruling.get("diagnosis")),
            "metrics": metrics,
            "audit_log": [started, finished],
        }

    async def settle(self, state: dict[str, Any]) -> dict[str, Any]:
        """Execute the programmatic adjustment entries through the MCP server."""
        current = state.get("current") or {}
        tx = current["transaction_id"]
        ruling = state.get("ruling") or {}
        posted: list[dict[str, Any]] = []
        failures: list[dict[str, Any]] = []
        corrected_total = Decimal("0.00")
        for adjustment in ruling.get("adjustments") or []:
            payload = {k: v for k, v in adjustment.items() if v is not None}
            payload.setdefault("reference", f"{tx}/{ruling.get('rule', 'rule')}")
            payload.setdefault("actor", "langgraph-settlement-node")
            stream = payload.pop("stream")
            payload.pop("transaction_id", None)
            reason = payload.pop("reason", "reconciliation adjustment")
            try:
                entry = await self.client.post_adjustment_entry(stream, tx, reason, **payload)
            except MCPToolError as exc:
                failures.append({"adjustment": adjustment, "error": str(exc)})
                self._publish(
                    "adjustment_rejected",
                    {"transaction_id": tx, "stream": stream, "reason": reason, "error": str(exc), "merchant_code": current.get("merchant_code")},
                    "warn",
                    f"REJECTED {tx}: {stream} adjustment not accepted ({exc.message}); correction loop will retry",
                )
                continue
            entry = {**entry, "diagnosis": ruling.get("diagnosis"), "rule": ruling.get("rule"), "source_of_truth": ruling.get("source_of_truth"), "merchant_code": current.get("merchant_code")}
            posted.append(entry)
            before_amount = (entry.get("before") or {}).get("amount")
            after_amount = (entry.get("after") or {}).get("amount")
            if entry.get("action") == "amend" and before_amount is not None and after_amount is not None:
                corrected_total += abs(money(after_amount) - money(before_amount))
            elif entry.get("action") == "create" and after_amount is not None:
                corrected_total += money(after_amount)
            self._publish(
                "adjustment_posted",
                entry,
                "info",
                f"ADJUST {tx}: {stream} {entry.get('action')} {entry.get('entry_id')} - {reason}",
            )
        metrics = self._metrics(state)
        metrics["adjustments_posted"] = int(metrics.get("adjustments_posted", 0)) + len(posted)
        metrics["adjustments_failed"] = int(metrics.get("adjustments_failed", 0)) + len(failures)
        metrics["corrected_amount_total"] = money_str(money(metrics.get("corrected_amount_total", "0.00")) + corrected_total)
        for entry in posted:
            self._bump(metrics, "by_stream", entry.get("stream"))
        audits = self._update_audit(state, tx, step="settle", adjustments=len(posted), failures=len(failures))
        message = f"SETTLE {tx}: {len(posted)} adjustment(s) posted, {len(failures)} rejected; corrected value {money_str(corrected_total)}"
        evidence = {**(state.get("evidence") or {}), "settlement": {"posted": [p.get("adjustment_id") for p in posted], "failures": failures}}
        return {
            "corrected_balances": posted,
            "metrics": metrics,
            "active_audits": audits,
            "evidence": evidence,
            "verification": None,
            "audit_log": [self._step("settle", state, message, "warn" if failures else "info", posted=len(posted), failures=len(failures))],
        }

    async def verify(self, state: dict[str, Any]) -> dict[str, Any]:
        """Re-read all three ledgers and confirm the balancing entries now match."""
        current = state.get("current") or {}
        tx = current["transaction_id"]
        if self.settle_delay > 0:
            await asyncio.sleep(self.settle_delay)
        now = self.clock()
        view = await self.client.get_transaction(tx)
        evaluation = evaluate_transaction(tx, view.get("streams") or {}, now, self.policy)
        attempt = int(state.get("attempt") or 0)
        if evaluation.clean:
            outcome = "verified"
        elif attempt < self.policy.max_correction_attempts:
            outcome = "retry"
        else:
            outcome = "exhausted"
        verification = {
            "ok": evaluation.clean,
            "outcome": outcome,
            "attempt": attempt,
            "checked_at": now,
            "issues": [i.model_dump(mode="json") for i in evaluation.issues],
            "amounts": evaluation.amounts,
            "statuses": evaluation.statuses,
            "deltas": evaluation.deltas,
        }
        audits = self._update_audit(state, tx, step="verify", verified=evaluation.clean)
        if evaluation.clean:
            message = f"VERIFY {tx}: balances match across all three ledgers ({' / '.join(str(v) for v in evaluation.amounts.values())})"
            level = "success"
        else:
            residual = ", ".join(i.key for i in evaluation.issues)
            message = f"VERIFY {tx}: {len(evaluation.issues)} residual issue(s) [{residual}] -> {outcome}"
            level = "warn"
        return {
            "verification": verification,
            "active_audits": audits,
            "audit_log": [self._step("verify", state, message, level, ok=evaluation.clean, outcome=outcome)],
        }

    async def escalate(self, state: dict[str, Any]) -> dict[str, Any]:
        current = state.get("current") or {}
        tx = current["transaction_id"]
        merchant = current.get("merchant_code") or "UNKNOWN"
        ruling = state.get("ruling") or {}
        verification = state.get("verification") or {}
        now = self.clock()
        if ruling.get("action") == "escalate":
            reason = ruling.get("rationale") or "business rules withheld automated correction"
        else:
            residual = ", ".join(i.get("kind", "") + ":" + i.get("stream", "") for i in verification.get("issues") or [])
            reason = f"correction loop exhausted after {state.get('attempt', 0)} attempt(s); residual issues: {residual or 'unknown'}"
        diagnosis = ruling.get("diagnosis") or "UNRESOLVED"
        flags = dict(state.get("flagged_accounts") or {})
        existing = flags.get(merchant) or {"merchant_code": merchant, "flags": [], "count": 0, "transactions": [], "first_flagged": utc_iso(now)}
        entry = {
            **existing,
            "count": int(existing.get("count", 0)) + 1,
            "last_flagged": utc_iso(now),
            "status": "manual_review_hold",
            "transactions": (list(existing.get("transactions") or []) + [tx])[-20:],
            "flags": sorted(set(list(existing.get("flags") or []) + ["manual_review_hold"])),
            "last_reason": reason,
            "last_diagnosis": diagnosis,
        }
        deltas = self._update_delta(state, tx, status="escalated", escalated_at=now, escalation_reason=reason, diagnosis=diagnosis)
        audits = [a for a in (state.get("active_audits") or []) if a.get("transaction_id") != tx]
        metrics = self._metrics(state)
        metrics["audits_processed"] = int(metrics.get("audits_processed", 0)) + 1
        metrics["audits_escalated"] = int(metrics.get("audits_escalated", 0)) + 1
        self._bump(metrics, "by_kind", current.get("kind"))
        self._bump(metrics, "by_diagnosis", diagnosis)
        outcomes = list(state.get("batch_outcomes") or []) + [{"transaction_id": tx, "outcome": "escalated", "diagnosis": diagnosis, "merchant_code": merchant}]
        if self.on_audit_closed is not None:
            try:
                self.on_audit_closed(tx, "escalated", diagnosis)
            except Exception:  # pragma: no cover
                log.exception("on_audit_closed callback failed")
        message = f"ESCALATED {tx}: {diagnosis} - {reason}; merchant {merchant} placed on manual review hold"
        self._publish(
            "audit_escalated",
            {"transaction_id": tx, "merchant_code": merchant, "diagnosis": diagnosis, "reason": reason, "kind": current.get("kind"), "stream": current.get("stream"), "flag": entry},
            "error",
            message,
        )
        return {
            "flagged_accounts": {merchant: entry},
            "unreconciled_deltas": deltas,
            "active_audits": audits,
            "metrics": metrics,
            "batch_outcomes": outcomes,
            "current": None,
            "audit_log": [self._entry("escalate", state, message, diagnosis=diagnosis)],
        }

    async def close_audit(self, state: dict[str, Any]) -> dict[str, Any]:
        current = state.get("current") or {}
        tx = current["transaction_id"]
        merchant = current.get("merchant_code") or "UNKNOWN"
        ruling = state.get("ruling") or {}
        now = self.clock()
        chain = [r for r in ((state.get("evidence") or {}).get("rulings") or []) if r.get("action") == "settle"]
        primary_ruling = chain[0] if chain else ruling
        diagnosis = primary_ruling.get("diagnosis") or ruling.get("diagnosis") or "RESOLVED"
        follow_ups = [r.get("diagnosis") for r in chain[1:]]
        deltas = [d for d in (state.get("unreconciled_deltas") or []) if d.get("transaction_id") != tx]
        audits = [a for a in (state.get("active_audits") or []) if a.get("transaction_id") != tx]
        metrics = self._metrics(state)
        metrics["audits_processed"] = int(metrics.get("audits_processed", 0)) + 1
        if ruling.get("action") == "verify" and not ruling.get("planned_adjustments"):
            metrics["audits_self_healed"] = int(metrics.get("audits_self_healed", 0)) + 1
        else:
            metrics["audits_verified"] = int(metrics.get("audits_verified", 0)) + 1
        self._bump(metrics, "by_kind", current.get("kind"))
        self._bump(metrics, "by_diagnosis", diagnosis)
        self._bump(metrics, "by_source_of_truth", primary_ruling.get("source_of_truth") or ruling.get("source_of_truth"))

        # repeated-discrepancy monitoring per merchant account
        activity = metrics.setdefault("merchant_activity", {})
        window = [t for t in activity.get(merchant, []) if now - float(t) <= self.policy.repeat_window_seconds] + [now]
        activity[merchant] = window[-50:]
        flags_update: dict[str, dict[str, Any]] = {}
        existing_flags = state.get("flagged_accounts") or {}
        peers = (((state.get("evidence") or {}).get("peers") or {}).get("transactions")) or []
        window_start = now - self.policy.repeat_window_seconds
        merchant_tx_in_window = 0
        for peer in peers:
            try:
                if peer.get("created_at") and parse_iso(peer["created_at"]) >= window_start:
                    merchant_tx_in_window += 1
            except ValueError:
                continue
        share = len(window) / max(merchant_tx_in_window, len(window), 1)
        if len(window) >= self.policy.repeat_flag_threshold and share >= self.policy.repeat_share_threshold:
            existing = existing_flags.get(merchant) or {"merchant_code": merchant, "flags": [], "count": 0, "transactions": [], "first_flagged": utc_iso(now)}
            if "elevated_discrepancy_frequency" not in (existing.get("flags") or []):
                flags_update[merchant] = {
                    **existing,
                    "flags": sorted(set(list(existing.get("flags") or []) + ["elevated_discrepancy_frequency"])),
                    "status": existing.get("status") or "monitoring",
                    "last_flagged": utc_iso(now),
                    "last_reason": f"{len(window)} of {max(merchant_tx_in_window, len(window))} recent transactions ({share:.0%}) needed correction within {int(self.policy.repeat_window_seconds)}s",
                    "count": int(existing.get("count", 0)) + 1,
                    "transactions": (list(existing.get("transactions") or []) + [tx])[-20:],
                }

        settlement = (state.get("evidence") or {}).get("settlement") or {}
        adjustments = len(settlement.get("posted") or [])
        elapsed = now - float(current.get("isolated_at") or now)
        outcomes = list(state.get("batch_outcomes") or []) + [{"transaction_id": tx, "outcome": "verified", "diagnosis": diagnosis, "adjustments": adjustments, "elapsed": round(elapsed, 2), "merchant_code": merchant}]
        if self.on_audit_closed is not None:
            try:
                self.on_audit_closed(tx, "verified", diagnosis)
            except Exception:  # pragma: no cover
                log.exception("on_audit_closed callback failed")
        message = (
            f"BALANCED {tx}: {diagnosis} resolved via {primary_ruling.get('source_of_truth') or ruling.get('source_of_truth', 'consensus')}; "
            f"{adjustments} adjustment(s), verified in {elapsed:.1f}s after {state.get('attempt', 0)} loop(s)"
            + (f"; follow-ups: {', '.join(follow_ups)}" if follow_ups else "")
        )
        self._publish(
            "audit_verified",
            {
                "transaction_id": tx,
                "merchant_code": merchant,
                "diagnosis": diagnosis,
                "follow_ups": follow_ups,
                "source_of_truth": primary_ruling.get("source_of_truth") or ruling.get("source_of_truth"),
                "rule": primary_ruling.get("rule") or ruling.get("rule"),
                "confidence": ruling.get("confidence"),
                "adjustments": adjustments,
                "attempts": state.get("attempt", 0),
                "elapsed": round(elapsed, 2),
                "kind": current.get("kind"),
                "stream": current.get("stream"),
                "amounts": (state.get("verification") or {}).get("amounts"),
            },
            "success",
            message,
        )
        result: dict[str, Any] = {
            "unreconciled_deltas": deltas,
            "active_audits": audits,
            "metrics": metrics,
            "batch_outcomes": outcomes,
            "current": None,
            "audit_log": [self._entry("close_audit", state, message, diagnosis=diagnosis, adjustments=adjustments)],
        }
        if flags_update:
            result["flagged_accounts"] = flags_update
            for code, flag in flags_update.items():
                self._publish("account_flagged", {"merchant_code": code, "flag": flag}, "warn", f"FLAGGED {code}: {flag.get('last_reason')}")
        return result
