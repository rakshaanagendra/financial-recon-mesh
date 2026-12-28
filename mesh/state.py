"""LangGraph state schema for the discrepancy reconciliation orchestrator.

The graph runs on one persistent, checkpointed thread so the four headline
metrics (``unreconciled_deltas``, ``active_audits``, ``corrected_balances``,
``flagged_accounts``) accumulate across batches of flagged discrepancies.
"""
from __future__ import annotations

from typing import Annotated, Any, TypedDict

MAX_CORRECTED_BALANCES = 1000
MAX_AUDIT_LOG = 600


def append_corrected(existing: list[dict[str, Any]] | None, update: list[dict[str, Any]] | None) -> list[dict[str, Any]]:
    """Append adjustment entries, keeping a bounded window for memory safety."""
    merged = list(existing or []) + list(update or [])
    return merged[-MAX_CORRECTED_BALANCES:]


def append_log(existing: list[dict[str, Any]] | None, update: list[dict[str, Any]] | None) -> list[dict[str, Any]]:
    merged = list(existing or []) + list(update or [])
    return merged[-MAX_AUDIT_LOG:]


def merge_flags(existing: dict[str, dict[str, Any]] | None, update: dict[str, dict[str, Any]] | None) -> dict[str, dict[str, Any]]:
    """Merge flagged-account records by merchant code; a ``None`` value clears a flag."""
    merged = dict(existing or {})
    for key, value in (update or {}).items():
        if value is None:
            merged.pop(key, None)
        else:
            merged[key] = value
    return merged


class ReconciliationState(TypedDict, total=False):
    # per-invocation input: freshly flagged discrepancies from the detector
    incoming: list[dict[str, Any]]

    # headline metrics tracked in graph state
    unreconciled_deltas: list[dict[str, Any]]
    active_audits: list[dict[str, Any]]
    corrected_balances: Annotated[list[dict[str, Any]], append_corrected]
    flagged_accounts: Annotated[dict[str, dict[str, Any]], merge_flags]

    # working memory of the settlement / correction agent loop
    current: dict[str, Any] | None
    evidence: dict[str, Any]
    ruling: dict[str, Any] | None
    verification: dict[str, Any] | None
    attempt: int

    # running totals and journal
    metrics: dict[str, Any]
    audit_log: Annotated[list[dict[str, Any]], append_log]
    batch_outcomes: list[dict[str, Any]]
    cycle: int


def initial_metrics() -> dict[str, Any]:
    return {
        "batches": 0,
        "audits_processed": 0,
        "audits_verified": 0,
        "audits_escalated": 0,
        "audits_self_healed": 0,
        "correction_retries": 0,
        "adjustments_posted": 0,
        "adjustments_failed": 0,
        "corrected_amount_total": "0.00",
        "ai_cases": {},
        "by_kind": {},
        "by_diagnosis": {},
        "by_source_of_truth": {},
        "by_stream": {},
        "merchant_activity": {},
        "last_batch_at": None,
    }


def summarize_metrics(state: dict[str, Any]) -> dict[str, Any]:
    """Flatten the graph state into the dashboard-facing metrics document."""
    metrics = dict(state.get("metrics") or initial_metrics())
    deltas = state.get("unreconciled_deltas") or []
    flagged = state.get("flagged_accounts") or {}
    active = state.get("active_audits") or []
    return {
        "unreconciled_deltas": len(deltas),
        "open_deltas": sum(1 for d in deltas if d.get("status") == "open"),
        "auditing_deltas": sum(1 for d in deltas if d.get("status") == "auditing"),
        "escalated_deltas": sum(1 for d in deltas if d.get("status") == "escalated"),
        "active_audits": len(active),
        "active_audit_list": active,
        "corrected_balances": metrics.get("adjustments_posted", 0),
        "corrected_balances_recent": len(state.get("corrected_balances") or []),
        "corrected_amount_total": metrics.get("corrected_amount_total", "0.00"),
        "flagged_accounts": len(flagged),
        "flagged": flagged,
        "cycle": state.get("cycle", 0),
        **{k: v for k, v in metrics.items() if k != "merchant_activity"},
    }
