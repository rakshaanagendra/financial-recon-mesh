"""Real-time audit and detector engine.

Continuously ingests the three MCP ledger streams as incremental change feeds,
maintains a per-transaction *delta matrix* (one row per transaction, one cell
per ledger) and flags:

* amount variations between any two ledgers (with pairwise deltas),
* status disagreements (canonical PENDING / SETTLED / REVERSED / FAILED),
* missing or delayed entries beyond the SLA windows,
* duplicate live entries within one ledger,
* transaction-sequence anomalies (clearing timestamp preceding capture),
* timing / latency breaches.

``evaluate_transaction`` is a pure function shared with the LangGraph
settlement node so that detection and post-correction verification apply one
set of rules.
"""
from __future__ import annotations

import asyncio
import itertools
import json
import logging
import time
from collections import Counter
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any, Callable

from app.models import (
    STREAM_ORDER,
    Discrepancy,
    DiscrepancyKind,
    Evaluation,
    Issue,
    ReconciliationPolicy,
    Severity,
    Stream,
    canonical_status,
    money,
    money_str,
    new_id,
    utc_iso,
)
from mesh.event_bus import TelemetryBus
from mesh.mcp_client import FinancialMCPClient, MCPToolError

log = logging.getLogger("mesh.detector")


# --------------------------------------------------------------------------- #
# Pure evaluation (shared with the settlement node)
# --------------------------------------------------------------------------- #
def _ts(record: dict[str, Any]) -> float:
    return float(record.get("effective_epoch") or record.get("epoch") or 0.0)


def _native(record: dict[str, Any]) -> bool:
    return record.get("origin", "native") == "native"


def pair_deltas(amounts: dict[Stream, Decimal]) -> dict[str, str | None]:
    def delta(a: Stream, b: Stream) -> str | None:
        if a in amounts and b in amounts:
            return money_str(amounts[a] - amounts[b])
        return None

    return {
        "internal_stripe": delta(Stream.INTERNAL, Stream.STRIPE),
        "stripe_bank": delta(Stream.STRIPE, Stream.BANK),
        "internal_bank": delta(Stream.INTERNAL, Stream.BANK),
    }


WAIVABLE_KINDS = frozenset({DiscrepancyKind.TIMING_MISMATCH})


def evaluate_transaction(
    transaction_id: str,
    entries_by_stream: dict[str, list[dict[str, Any]]],
    now: float,
    policy: ReconciliationPolicy | None = None,
) -> Evaluation:
    """Compare one transaction across the three ledgers and list every open issue."""
    policy = policy or ReconciliationPolicy()
    effective: dict[Stream, list[dict[str, Any]]] = {}
    acknowledged: dict[Stream, set[str]] = {}
    counts: dict[str, int] = {}
    for s in STREAM_ORDER:
        recs = list(entries_by_stream.get(s.value) or entries_by_stream.get(s) or [])  # type: ignore[arg-type]
        acknowledged[s] = set(itertools.chain.from_iterable(r.get("acknowledged") or [] for r in recs))
        live = [r for r in recs if r.get("status") != "voided"]
        live.sort(key=lambda r: (float(r.get("epoch") or 0.0), int(r.get("sequence_no") or 0)))
        effective[s] = live
        counts[s.value] = len(live)

    primary: dict[Stream, dict[str, Any] | None] = {s: (effective[s][0] if effective[s] else None) for s in STREAM_ORDER}
    present: dict[Stream, dict[str, Any]] = {s: r for s, r in primary.items() if r is not None}
    evaluation = Evaluation(transaction_id=transaction_id, entry_counts=counts)
    if not present:
        return evaluation

    issues: list[Issue] = []
    internal, stripe, bank = primary[Stream.INTERNAL], primary[Stream.STRIPE], primary[Stream.BANK]

    anchor = _ts(internal) if internal else min(_ts(r) for r in present.values())
    age = max(0.0, now - anchor)
    canon: dict[Stream, str] = {s: canonical_status(s, r.get("status")).value for s, r in present.items()}
    non_pending = {s: c for s, c in canon.items() if c != "PENDING"}
    consensus = Counter(non_pending.values()).most_common(1)[0][0] if non_pending else None
    canon_json = {k.value: v for k, v in canon.items()}

    # -- duplicates ----------------------------------------------------------
    for s in STREAM_ORDER:
        if len(effective[s]) > 1:
            issues.append(
                Issue(
                    kind=DiscrepancyKind.DUPLICATE_ENTRY,
                    stream=s,
                    severity=Severity.MEDIUM,
                    summary=f"{len(effective[s])} live entries in {s.label} for one transaction",
                    detail={"count": len(effective[s]), "entry_ids": [r["entry_id"] for r in effective[s]]},
                )
            )

    # -- presence ------------------------------------------------------------
    missing: list[str] = []
    pending: list[str] = []
    for s in STREAM_ORDER:
        if primary[s] is not None:
            continue
        missing.append(s.value)
        if s is Stream.BANK and consensus == "FAILED":
            continue  # no settlement is expected for a failed payment
        sla = policy.sla_for(s)
        if age <= sla:
            pending.append(s.value)
            continue
        kind = DiscrepancyKind.MISSING_ENTRY if age > policy.missing_entry_seconds else DiscrepancyKind.DELAYED_ENTRY
        issues.append(
            Issue(
                kind=kind,
                stream=s,
                severity=Severity.HIGH if kind is DiscrepancyKind.MISSING_ENTRY else Severity.MEDIUM,
                summary=f"No {s.label} entry {age:.1f}s after order creation (SLA {sla:.0f}s)",
                detail={"age_seconds": round(age, 2), "sla_seconds": sla},
            )
        )

    # -- matching window -------------------------------------------------------
    # While a leg is still expected inside its SLA, cross-ledger comparisons that need
    # majority evidence (status, amount, merchant attribution) are deferred; presence,
    # duplicate, sequence and latency checks stay immediate.
    deferred = bool(pending)

    # -- status --------------------------------------------------------------
    if not deferred and len(set(non_pending.values())) > 1:
        ref_stream = (
            Stream.STRIPE
            if Stream.STRIPE in non_pending
            else Stream.BANK
            if Stream.BANK in non_pending
            else Stream.INTERNAL
        )
        ref = non_pending[ref_stream]
        for s, c in non_pending.items():
            if c != ref:
                issues.append(
                    Issue(
                        kind=DiscrepancyKind.STATUS_MISMATCH,
                        stream=s,
                        severity=Severity.HIGH,
                        summary=(
                            f"{s.label} status '{present[s]['status']}' ({c}) conflicts with "
                            f"{ref_stream.label} '{present[ref_stream]['status']}' ({ref})"
                        ),
                        detail={"canonical": canon_json, "reference_stream": ref_stream.value, "target": ref},
                    )
                )
    for s, c in canon.items():
        if not deferred and c == "PENDING" and non_pending and age > policy.sla_for(s):
            other = next(iter(non_pending))
            issues.append(
                Issue(
                    kind=DiscrepancyKind.STATUS_MISMATCH,
                    stream=s,
                    severity=Severity.MEDIUM,
                    summary=(
                        f"{s.label} still '{present[s]['status']}' {age:.1f}s after creation "
                        f"while {other.label} reports {non_pending[other]}"
                    ),
                    detail={"stuck_pending": True, "canonical": canon_json, "reference_stream": other.value, "target": non_pending[other]},
                )
            )

    # -- amounts -------------------------------------------------------------
    amounts: dict[Stream, Decimal] = {s: money(r["amount"]) for s, r in present.items()}
    tolerance = money(policy.amount_tolerance)

    def differs(a: Decimal, b: Decimal) -> bool:
        return abs(a - b) > tolerance

    deltas = pair_deltas(amounts)
    if not deferred and len(amounts) >= 2 and any(differs(a, b) for a, b in itertools.combinations(amounts.values(), 2)):
        counter = Counter(amounts.values())
        top_val, top_n = counter.most_common(1)[0]
        majority: str | None = None
        if top_n >= 2:
            suspects = [s for s, a in amounts.items() if differs(a, top_val)]
            majority = money_str(top_val)
        elif len(amounts) == 3:
            suspects = [Stream.INTERNAL]  # three-way conflict: order ledger investigated first
        elif Stream.STRIPE in amounts:
            suspects = [s for s in amounts if s is not Stream.STRIPE]  # gateway primacy in a 2-way split
        else:
            suspects = [Stream.BANK]
        for s in suspects:
            reference = f"majority {majority}" if majority else "the other ledgers"
            issues.append(
                Issue(
                    kind=DiscrepancyKind.AMOUNT_MISMATCH,
                    stream=s,
                    severity=Severity.HIGH,
                    summary=f"{s.label} amount {money_str(amounts[s])} deviates from {reference}",
                    detail={
                        "amounts": {k.value: money_str(v) for k, v in amounts.items()},
                        "deltas": deltas,
                        "majority": majority,
                        "three_way": top_n < 2 and len(amounts) == 3,
                    },
                )
            )

    # -- merchant code -------------------------------------------------------
    codes = {s: r.get("merchant_code") for s, r in present.items()}
    if not deferred and len(set(codes.values())) > 1:
        expected = codes.get(Stream.INTERNAL) or Counter(codes.values()).most_common(1)[0][0]
        for s, code in codes.items():
            if code != expected:
                issues.append(
                    Issue(
                        kind=DiscrepancyKind.MERCHANT_CODE_MISMATCH,
                        stream=s,
                        severity=Severity.MEDIUM,
                        summary=f"{s.label} routed to merchant {code}; order ledger says {expected}",
                        detail={"codes": {k.value: v for k, v in codes.items()}, "expected": expected},
                    )
                )

    # -- sequence ------------------------------------------------------------
    skew_tol = policy.clock_skew_tolerance_seconds
    if internal and stripe and _ts(stripe) < _ts(internal) - skew_tol:
        skew = _ts(internal) - _ts(stripe)
        issues.append(
            Issue(
                kind=DiscrepancyKind.SEQUENCE_ANOMALY,
                stream=Stream.STRIPE,
                severity=Severity.LOW,
                summary=f"Gateway capture timestamp precedes order creation by {skew:.1f}s",
                detail={"skew_seconds": round(skew, 3), "predecessor": Stream.INTERNAL.value},
            )
        )
    if bank:
        pred_stream = Stream.STRIPE if stripe else Stream.INTERNAL if internal else None
        pred = primary[pred_stream] if pred_stream else None
        if pred is not None and _ts(bank) < _ts(pred) - skew_tol:
            skew = _ts(pred) - _ts(bank)
            issues.append(
                Issue(
                    kind=DiscrepancyKind.SEQUENCE_ANOMALY,
                    stream=Stream.BANK,
                    severity=Severity.LOW,
                    summary=f"Bank clearing timestamp precedes {pred_stream.label} by {skew:.1f}s",  # type: ignore[union-attr]
                    detail={"skew_seconds": round(skew, 3), "predecessor": pred_stream.value},  # type: ignore[union-attr]
                )
            )

    # -- timing / latency (native records only) --------------------------------
    timing: dict[str, float | None] = {"capture_latency": None, "settlement_latency": None, "age_seconds": round(age, 2)}
    if internal and stripe:
        timing["capture_latency"] = round(_ts(stripe) - _ts(internal), 3)
        if _native(internal) and _native(stripe) and timing["capture_latency"] > policy.stripe_sla_seconds:
            issues.append(
                Issue(
                    kind=DiscrepancyKind.TIMING_MISMATCH,
                    stream=Stream.STRIPE,
                    severity=Severity.LOW,
                    summary=f"Gateway webhook arrived {timing['capture_latency']:.1f}s after order (SLA {policy.stripe_sla_seconds:.0f}s)",
                    detail={"latency_seconds": timing["capture_latency"], "sla_seconds": policy.stripe_sla_seconds},
                )
            )
    if bank and (stripe or internal):
        ref = stripe or internal
        timing["settlement_latency"] = round(_ts(bank) - _ts(ref), 3)  # type: ignore[arg-type]
        native_ref = stripe if (stripe and _native(stripe)) else internal if (internal and _native(internal)) else None
        if native_ref is not None and _native(bank):
            latency = _ts(bank) - _ts(native_ref)
            if latency > policy.bank_sla_seconds:
                issues.append(
                    Issue(
                        kind=DiscrepancyKind.TIMING_MISMATCH,
                        stream=Stream.BANK,
                        severity=Severity.LOW,
                        summary=f"Settlement cleared {latency:.1f}s after capture (SLA {policy.bank_sla_seconds:.0f}s)",
                        detail={"latency_seconds": round(latency, 3), "sla_seconds": policy.bank_sla_seconds},
                    )
                )

    # -- acknowledged waivers --------------------------------------------------
    # Only lateness may be waived: it already happened and cannot be corrected. Every other
    # kind is fixed by changing a record, so it is always compared again. Otherwise a wrong
    # correction would hide the very problem it failed to solve.
    issues = [i for i in issues if i.kind not in WAIVABLE_KINDS or i.kind.value not in acknowledged[i.stream]]

    evaluation.issues = issues
    evaluation.primary = {s.value: primary[s] for s in STREAM_ORDER}
    evaluation.amounts = {s.value: (money_str(amounts[s]) if s in amounts else None) for s in STREAM_ORDER}
    evaluation.statuses = {s.value: (present[s]["status"] if s in present else None) for s in STREAM_ORDER}
    evaluation.canonical = {s.value: canon.get(s) for s in STREAM_ORDER}
    evaluation.deltas = deltas
    evaluation.timing = timing
    evaluation.missing = missing
    evaluation.pending = pending
    evaluation.age_seconds = round(age, 2)
    evaluation.deferred = deferred
    evaluation.fingerprint = "|".join(sorted(i.key for i in issues))
    return evaluation


# --------------------------------------------------------------------------- #
# Delta matrix rows
# --------------------------------------------------------------------------- #
@dataclass
class MatrixRow:
    transaction_id: str
    first_seen: float
    merchant_code: str = ""
    entries: dict[str, dict[str, dict[str, Any]]] = field(default_factory=lambda: {s.value: {} for s in STREAM_ORDER})
    evaluation: Evaluation | None = None
    state: str = "pending"  # pending | matched | drift | auditing | escalated
    audit_active: bool = False
    audit_outcome: str | None = None
    diagnosis: str | None = None
    repaired: bool = False
    repaired_at: float | None = None
    flagged_at: float | None = None
    flag_count: int = 0
    last_change: float = 0.0
    dirty: bool = True
    signature: str = ""

    def entries_by_stream(self) -> dict[str, list[dict[str, Any]]]:
        return {s: list(d.values()) for s, d in self.entries.items()}

    def to_dict(self) -> dict[str, Any]:
        ev = self.evaluation
        cells: dict[str, Any] = {}
        for s in STREAM_ORDER:
            all_entries = list(self.entries[s.value].values())
            primary = ev.primary.get(s.value) if ev else None
            if primary is None:
                cells[s.value] = None
                continue
            cells[s.value] = {
                "entry_id": primary["entry_id"],
                "amount": primary["amount"],
                "currency": primary.get("currency"),
                "status": primary["status"],
                "timestamp": primary.get("timestamp"),
                "epoch": primary.get("epoch"),
                "effective_timestamp": primary.get("effective_timestamp"),
                "origin": primary.get("origin", "native"),
                "merchant_code": primary.get("merchant_code"),
                "entry_count": len([e for e in all_entries if e.get("status") != "voided"]),
                "voided_count": len([e for e in all_entries if e.get("status") == "voided"]),
                "acknowledged": list(primary.get("acknowledged") or []),
                "adjusted": bool(primary.get("adjustments")),
            }
        return {
            "transaction_id": self.transaction_id,
            "merchant_code": self.merchant_code,
            "first_seen": round(self.first_seen, 3),
            "first_seen_iso": utc_iso(self.first_seen),
            "state": self.state,
            "cells": cells,
            "deltas": ev.deltas if ev else {},
            "timing": ev.timing if ev else {},
            "issues": [i.model_dump(mode="json") for i in ev.issues] if ev else [],
            "missing": ev.missing if ev else [s.value for s in STREAM_ORDER],
            "pending": ev.pending if ev else [],
            "age_seconds": ev.age_seconds if ev else 0.0,
            "deferred": ev.deferred if ev else False,
            "audit_active": self.audit_active,
            "audit_outcome": self.audit_outcome,
            "diagnosis": self.diagnosis,
            "repaired": self.repaired,
            "flag_count": self.flag_count,
        }


# --------------------------------------------------------------------------- #
# Detector
# --------------------------------------------------------------------------- #
class AnomalyDetector:
    """Background utility polling the MCP streams and maintaining the delta matrix."""

    def __init__(
        self,
        client: FinancialMCPClient,
        bus: TelemetryBus | None = None,
        *,
        policy: ReconciliationPolicy | None = None,
        poll_interval: float = 0.5,
        clock: Callable[[], float] = time.time,
        max_rows: int = 400,
        fetch_limit: int = 500,
        reflag_cooldown: float = 3.0,
    ):
        self.client = client
        self.bus = bus
        self.policy = policy or ReconciliationPolicy()
        self.poll_interval = poll_interval
        self.clock = clock
        self.max_rows = max_rows
        self.fetch_limit = fetch_limit
        self.reflag_cooldown = reflag_cooldown
        self.rows: dict[str, MatrixRow] = {}
        self.watermarks: dict[str, int] = {s.value: 0 for s in STREAM_ORDER}
        self.open_flags: dict[str, str] = {}
        self.escalated: dict[str, str] = {}
        self.cooldown_until: dict[str, float] = {}
        self.queue: asyncio.Queue[Discrepancy] = asyncio.Queue()
        self.stats: Counter[str] = Counter()
        self.cycles = 0
        self.errors = 0
        self.last_cycle_at: float | None = None

    # ------------------------------------------------------------------- loop
    async def run(self, stop_event: asyncio.Event | None = None) -> None:
        stop_event = stop_event or asyncio.Event()
        while not stop_event.is_set():
            try:
                await self.cycle()
            except asyncio.CancelledError:
                raise
            except MCPToolError as exc:
                self.errors += 1
                log.warning("detector cycle: MCP failure: %s", exc)
            except Exception:
                self.errors += 1
                log.exception("detector cycle failed")
            await asyncio.sleep(self.poll_interval)

    async def cycle(self) -> dict[str, Any]:
        ingested = await self.ingest()
        now = self.clock()
        report = self.evaluate_all(now)
        report["ingested"] = ingested
        self.cycles += 1
        self.last_cycle_at = now
        return report

    async def ingest(self) -> int:
        total = 0
        for s in STREAM_ORDER:
            for _ in range(50):  # safety bound per cycle
                result = await self.client.fetch_stream(s, since_sequence=self.watermarks[s.value], limit=self.fetch_limit)
                records = result.get("records") or []
                for rec in records:
                    self._upsert(rec)
                total += len(records)
                self.watermarks[s.value] = int(result.get("next_sequence", self.watermarks[s.value]))
                if not result.get("has_more"):
                    break
        return total

    def _upsert(self, rec: dict[str, Any]) -> None:
        tx = rec["transaction_id"]
        stream = rec["stream"]
        row = self.rows.get(tx)
        if row is None:
            row = MatrixRow(transaction_id=tx, first_seen=min(float(rec.get("epoch") or self.clock()), self.clock()))
            self.rows[tx] = row
            self.stats["rows_created"] += 1
        row.entries.setdefault(stream, {})[rec["entry_id"]] = rec
        if stream == Stream.INTERNAL.value or not row.merchant_code:
            row.merchant_code = rec.get("merchant_code", row.merchant_code)
        row.dirty = True
        row.last_change = self.clock()
        self.stats["records_ingested"] += 1

    # ------------------------------------------------------------- evaluation
    def evaluate_all(self, now: float | None = None) -> dict[str, Any]:
        now = self.clock() if now is None else now
        changed: list[MatrixRow] = []
        flagged: list[Discrepancy] = []
        reconciled: list[MatrixRow] = []
        for tx, row in list(self.rows.items()):
            needs = (
                row.dirty
                or row.state in ("pending", "drift", "auditing", "escalated")
                or (row.evaluation is not None and not row.evaluation.complete)
            )
            if not needs:
                continue
            evaluation = evaluate_transaction(tx, row.entries_by_stream(), now, self.policy)
            row.evaluation = evaluation
            row.dirty = False
            new_state, should_flag, became_clean = self._resolve_state(row, evaluation, now)
            row.state = new_state
            if should_flag:
                flagged.append(self._flag(row, evaluation, now))
            if became_clean:
                reconciled.append(row)
            signature = self._signature(row)
            if signature != row.signature:
                row.signature = signature
                changed.append(row)
        self._prune()
        if self.bus is not None:
            if changed:
                self.bus.publish(
                    "matrix_delta",
                    {"rows": [r.to_dict() for r in changed], "summary": self.summary(), "watermarks": dict(self.watermarks)},
                    level="debug",
                    message=f"delta matrix: {len(changed)} row(s) updated",
                )
            for row in reconciled:
                self.bus.publish(
                    "row_reconciled",
                    {"transaction_id": row.transaction_id, "merchant_code": row.merchant_code, "row": row.to_dict()},
                    level="success",
                    message=f"MATCHED {row.transaction_id}: all three ledgers agree",
                )
        return {"changed": len(changed), "flagged": len(flagged), "reconciled": len(reconciled), "rows": len(self.rows)}

    def _resolve_state(self, row: MatrixRow, evaluation: Evaluation, now: float) -> tuple[str, bool, bool]:
        tx = row.transaction_id
        if evaluation.issues:
            fingerprint = evaluation.fingerprint
            if tx in self.open_flags:
                return ("auditing" if row.audit_active else "drift"), False, False
            if tx in self.escalated:
                if self.escalated[tx] == fingerprint:
                    return "escalated", False, False
                del self.escalated[tx]  # the picture changed: allow a fresh audit
            if self.cooldown_until.get(tx, 0.0) > now:
                return "drift", False, False
            return "drift", True, False
        if row.audit_active:
            return "auditing", False, False
        became_clean = False
        if tx in self.open_flags:
            del self.open_flags[tx]
            became_clean = True
        if tx in self.escalated:
            del self.escalated[tx]
            became_clean = True
        if evaluation.pending or any(c == "PENDING" for c in evaluation.canonical.values() if c):
            return "pending", False, became_clean
        return "matched", False, became_clean

    def _flag(self, row: MatrixRow, evaluation: Evaluation, now: float) -> Discrepancy:
        top = evaluation.top_issue()
        assert top is not None
        discrepancy = Discrepancy(
            discrepancy_id=new_id("DSC"),
            transaction_id=row.transaction_id,
            merchant_code=row.merchant_code,
            kind=top.kind,
            stream=top.stream,
            severity=top.severity,
            detected_at=now,
            fingerprint=evaluation.fingerprint,
            issues=evaluation.issues,
            deltas=evaluation.deltas,
            timing=evaluation.timing,
            statuses=evaluation.statuses,
            amounts=evaluation.amounts,
            summary=top.summary,
        )
        self.open_flags[row.transaction_id] = evaluation.fingerprint
        row.flagged_at = now
        row.flag_count += 1
        row.repaired = False
        row.audit_outcome = None
        row.diagnosis = None
        self.queue.put_nowait(discrepancy)
        self.stats["flagged"] += 1
        self.stats[f"kind:{top.kind.value}"] += 1
        if self.bus is not None:
            self.bus.publish(
                "discrepancy_flagged",
                {**discrepancy.model_dump(mode="json"), "row": row.to_dict()},
                level="error",
                message=f"DRIFT {row.transaction_id}: {top.summary}",
            )
        return discrepancy

    @staticmethod
    def _signature(row: MatrixRow) -> str:
        ev = row.evaluation
        return json.dumps(
            [
                row.state,
                ev.fingerprint if ev else "",
                ev.amounts if ev else {},
                ev.statuses if ev else {},
                ev.entry_counts if ev else {},
                ev.missing if ev else [],
                row.repaired,
                row.audit_active,
                row.diagnosis,
                row.audit_outcome,
            ],
            sort_keys=True,
            default=str,
        )

    def _prune(self) -> None:
        if len(self.rows) <= self.max_rows:
            return
        candidates = [
            r
            for r in self.rows.values()
            if r.state in ("matched", "pending") and r.transaction_id not in self.open_flags and not r.audit_active
        ]
        candidates.sort(key=lambda r: r.first_seen)
        for row in candidates[: len(self.rows) - self.max_rows]:
            self.rows.pop(row.transaction_id, None)
            self.cooldown_until.pop(row.transaction_id, None)
            self.stats["rows_pruned"] += 1

    # --------------------------------------------------------- audit callbacks
    def audit_started(self, transaction_id: str) -> None:
        row = self.rows.get(transaction_id)
        if row is None:
            return
        row.audit_active = True
        row.state = "auditing"
        row.dirty = True

    def audit_closed(self, transaction_id: str, outcome: str, diagnosis: str | None = None) -> None:
        now = self.clock()
        row = self.rows.get(transaction_id)
        if row is not None:
            row.audit_active = False
            row.audit_outcome = outcome
            row.diagnosis = diagnosis
            row.dirty = True
        if outcome == "verified":
            self.open_flags.pop(transaction_id, None)
            self.cooldown_until[transaction_id] = now + self.reflag_cooldown
            if row is not None:
                row.repaired = True
                row.repaired_at = now
            self.stats["verified"] += 1
        elif outcome == "escalated":
            fingerprint = self.open_flags.pop(transaction_id, None)
            if fingerprint is None and row is not None and row.evaluation is not None:
                fingerprint = row.evaluation.fingerprint
            self.escalated[transaction_id] = fingerprint or ""
            if row is not None:
                row.state = "escalated"
            self.stats["escalated"] += 1
        else:
            self.open_flags.pop(transaction_id, None)
            self.cooldown_until[transaction_id] = now + self.reflag_cooldown

    # -------------------------------------------------------------- reporting
    def summary(self) -> dict[str, Any]:
        states = Counter(r.state for r in self.rows.values())
        total = len(self.rows)
        settled = total - states.get("pending", 0)
        return {
            "total_rows": total,
            "matched": states.get("matched", 0),
            "pending": states.get("pending", 0),
            "drift": states.get("drift", 0),
            "auditing": states.get("auditing", 0),
            "escalated": states.get("escalated", 0),
            "repaired": sum(1 for r in self.rows.values() if r.repaired),
            "match_rate": round(100.0 * states.get("matched", 0) / settled, 1) if settled else 100.0,
            "open_flags": len(self.open_flags),
            "queue_depth": self.queue.qsize(),
            "cycles": self.cycles,
            "errors": self.errors,
            "flagged_total": self.stats["flagged"],
            "verified_total": self.stats["verified"],
            "escalated_total": self.stats["escalated"],
        }

    def matrix_snapshot(self, limit: int = 80) -> list[dict[str, Any]]:
        now = self.clock()
        rows = sorted(self.rows.values(), key=lambda r: r.first_seen, reverse=True)[:limit]
        out = []
        for row in rows:
            if row.evaluation is None:
                row.evaluation = evaluate_transaction(row.transaction_id, row.entries_by_stream(), now, self.policy)
            out.append(row.to_dict())
        return out

    def row(self, transaction_id: str) -> dict[str, Any] | None:
        row = self.rows.get(transaction_id)
        return row.to_dict() if row else None
