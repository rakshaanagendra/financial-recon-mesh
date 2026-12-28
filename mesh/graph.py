"""LangGraph workflow: discrepancy intake -> triage -> settlement clearinghouse loop -> report.

The compiled graph runs on one persistent, checkpointed thread; every batch of
flagged discrepancies is a new invocation on that thread, so the state metrics
(``unreconciled_deltas``, ``active_audits``, ``corrected_balances``,
``flagged_accounts``) accumulate across the life of the process.
"""
from __future__ import annotations

import asyncio
import copy
import logging
import time
from typing import Any, Callable

from langgraph.checkpoint.memory import InMemorySaver
from langgraph.graph import END, START, StateGraph

from app.models import SEVERITY_RANK, Discrepancy, ReconciliationPolicy, utc_iso
from mesh.ai_detective import AIDetective
from mesh.anomaly_detector import AnomalyDetector
from mesh.event_bus import TelemetryBus
from mesh.mcp_client import FinancialMCPClient
from mesh.settlement_node import SettlementClearinghouse
from mesh.state import ReconciliationState, initial_metrics, summarize_metrics

log = logging.getLogger("mesh.graph")


def _entry(node: str, message: str, transaction_id: str | None = None, attempt: int = 0, **extra: Any) -> dict[str, Any]:
    return {"ts": utc_iso(time.time()), "node": node, "transaction_id": transaction_id, "attempt": attempt, "message": message, **extra}


# --------------------------------------------------------------------------- #
# Orchestration nodes
# --------------------------------------------------------------------------- #
def intake(state: ReconciliationState) -> dict[str, Any]:
    """Merge freshly flagged deltas into the unreconciled backlog (upsert by transaction)."""
    incoming = state.get("incoming") or []
    deltas = {d["transaction_id"]: dict(d) for d in (state.get("unreconciled_deltas") or [])}
    now = time.time()
    added = refreshed = in_flight = 0
    for delta in incoming:
        tx = delta["transaction_id"]
        existing = deltas.get(tx)
        if existing is None:
            deltas[tx] = {**delta, "status": "open", "attempts": 0, "received_at": now}
            added += 1
        elif existing.get("status") == "auditing":
            in_flight += 1
        else:
            deltas[tx] = {**existing, **delta, "status": "open", "attempts": int(existing.get("attempts", 0)), "received_at": now}
            refreshed += 1
    metrics = copy.deepcopy(state.get("metrics") or initial_metrics())
    metrics["batches"] = int(metrics.get("batches", 0)) + 1
    metrics["last_batch_at"] = utc_iso(now)
    open_count = sum(1 for d in deltas.values() if d.get("status") == "open")
    message = (
        f"Batch received: {len(incoming)} delta(s) ({added} new, {refreshed} refreshed, {in_flight} in flight); "
        f"{open_count} open, {len(deltas) - open_count} escalated/held"
    )
    return {
        "incoming": [],
        "unreconciled_deltas": list(deltas.values()),
        "metrics": metrics,
        "batch_outcomes": [],
        "current": None,
        "ruling": None,
        "verification": None,
        "evidence": {},
        "attempt": 0,
        "audit_log": [_entry("intake", message, added=added, refreshed=refreshed)],
    }


def triage(state: ReconciliationState) -> dict[str, Any]:
    """Pick the most severe, oldest open delta and mark it as under audit."""
    deltas = [dict(d) for d in (state.get("unreconciled_deltas") or [])]
    open_deltas = [d for d in deltas if d.get("status") == "open"]
    if not open_deltas:
        return {"current": None}
    open_deltas.sort(key=lambda d: (-SEVERITY_RANK.get(str(d.get("severity")), 0), float(d.get("detected_at") or 0.0)))
    chosen = open_deltas[0]
    chosen["status"] = "auditing"
    chosen["attempts"] = int(chosen.get("attempts", 0)) + 1
    chosen["triaged_at"] = time.time()
    message = (
        f"Triaged {chosen['transaction_id']} ({chosen.get('severity')} {chosen.get('kind')} on {chosen.get('stream')}); "
        f"{len(open_deltas) - 1} more open"
    )
    return {
        "current": dict(chosen),
        "unreconciled_deltas": deltas,
        "attempt": 0,
        "ruling": None,
        "verification": None,
        "audit_log": [_entry("triage", message, chosen["transaction_id"])],
    }


def make_report_node(bus: TelemetryBus | None) -> Callable[[ReconciliationState], dict[str, Any]]:
    def report(state: ReconciliationState) -> dict[str, Any]:
        outcomes = state.get("batch_outcomes") or []
        cycle = int(state.get("cycle") or 0) + 1
        verified = sum(1 for o in outcomes if o.get("outcome") == "verified")
        escalated = sum(1 for o in outcomes if o.get("outcome") == "escalated")
        deltas = state.get("unreconciled_deltas") or []
        open_remaining = sum(1 for d in deltas if d.get("status") == "open")
        summary = {
            "cycle": cycle,
            "processed": len(outcomes),
            "verified": verified,
            "escalated": escalated,
            "open_remaining": open_remaining,
            "outcomes": outcomes,
            "metrics": summarize_metrics({**state, "cycle": cycle}),
        }
        message = f"Batch {cycle} settled: {verified} verified, {escalated} escalated, {len(deltas)} unreconciled remaining"
        if bus is not None and outcomes:
            bus.publish("batch_report", summary, level="info", message=message)
        return {
            "cycle": cycle,
            "current": None,
            "evidence": {},
            "ruling": None,
            "verification": None,
            "audit_log": [_entry("report", message, processed=len(outcomes))],
        }

    return report


# --------------------------------------------------------------------------- #
# Routers
# --------------------------------------------------------------------------- #
def _has_open(state: ReconciliationState) -> bool:
    return any(d.get("status") == "open" for d in (state.get("unreconciled_deltas") or []))


def route_after_intake(state: ReconciliationState) -> str:
    return "triage" if _has_open(state) else "report"


def route_after_triage(state: ReconciliationState) -> str:
    return "isolate" if state.get("current") else "report"


def route_after_adjudicate(state: ReconciliationState) -> str:
    action = (state.get("ruling") or {}).get("action")
    if action == "settle":
        return "settle"
    if action == "escalate":
        return "escalate"
    return "verify"


def route_after_adjudicate_with_ai(state: ReconciliationState) -> str:
    """Same as above, but the one stuck case that has clues to read goes to the AI first."""
    step = route_after_adjudicate(state)
    if step == "escalate" and "THREE_WAY_AMOUNT_CONFLICT" in ((state.get("ruling") or {}).get("diagnoses") or []):
        return "ask_ai"
    return step


def route_after_ask_ai(state: ReconciliationState) -> str:
    """The amounts changed under the AI: gather everything again, and let the rules go first."""
    if (state.get("ruling") or {}).get("action") == "recheck":
        return "investigate"
    return route_after_adjudicate(state)


def route_after_verify(state: ReconciliationState) -> str:
    outcome = (state.get("verification") or {}).get("outcome")
    if outcome == "verified":
        return "close_audit"
    if outcome == "retry":
        return "investigate"
    return "escalate"


def route_next(state: ReconciliationState) -> str:
    return "triage" if _has_open(state) else "report"


# --------------------------------------------------------------------------- #
# Graph factory
# --------------------------------------------------------------------------- #
def build_reconciliation_graph(
    clearinghouse: SettlementClearinghouse,
    *,
    checkpointer: Any = "memory",
    bus: TelemetryBus | None = None,
):
    graph = StateGraph(ReconciliationState)
    graph.add_node("intake", intake)
    graph.add_node("triage", triage)
    graph.add_node("isolate", clearinghouse.isolate)
    graph.add_node("investigate", clearinghouse.investigate)
    graph.add_node("adjudicate", clearinghouse.adjudicate)
    graph.add_node("settle", clearinghouse.settle)
    graph.add_node("verify", clearinghouse.verify)
    graph.add_node("escalate", clearinghouse.escalate)
    graph.add_node("close_audit", clearinghouse.close_audit)
    graph.add_node("report", make_report_node(bus))

    graph.add_edge(START, "intake")
    graph.add_conditional_edges("intake", route_after_intake, {"triage": "triage", "report": "report"})
    graph.add_conditional_edges("triage", route_after_triage, {"isolate": "isolate", "report": "report"})
    graph.add_edge("isolate", "investigate")
    graph.add_edge("investigate", "adjudicate")
    after_adjudicate = {"settle": "settle", "escalate": "escalate", "verify": "verify"}
    if getattr(clearinghouse, "detective", None) is not None:
        graph.add_node("ask_ai", clearinghouse.ask_ai)
        graph.add_conditional_edges("adjudicate", route_after_adjudicate_with_ai, {**after_adjudicate, "ask_ai": "ask_ai"})
        graph.add_conditional_edges("ask_ai", route_after_ask_ai, {"settle": "settle", "escalate": "escalate", "investigate": "investigate"})
    else:
        graph.add_conditional_edges("adjudicate", route_after_adjudicate, after_adjudicate)
    graph.add_edge("settle", "verify")
    graph.add_conditional_edges("verify", route_after_verify, {"close_audit": "close_audit", "investigate": "investigate", "escalate": "escalate"})
    graph.add_conditional_edges("escalate", route_next, {"triage": "triage", "report": "report"})
    graph.add_conditional_edges("close_audit", route_next, {"triage": "triage", "report": "report"})
    graph.add_edge("report", END)

    saver = InMemorySaver() if checkpointer == "memory" else checkpointer
    return graph.compile(checkpointer=saver, name="ledger-reconciliation-mesh")


def describe_graph(compiled: Any) -> str:
    try:
        return compiled.get_graph().draw_mermaid()
    except Exception as exc:  # pragma: no cover
        return f"(graph rendering unavailable: {exc})"


# --------------------------------------------------------------------------- #
# Orchestrator
# --------------------------------------------------------------------------- #
class ReconciliationOrchestrator:
    """Consumes detector discrepancies in batches and drives the checkpointed graph."""

    def __init__(
        self,
        client: FinancialMCPClient,
        bus: TelemetryBus | None,
        detector: AnomalyDetector | None,
        *,
        policy: ReconciliationPolicy | None = None,
        batch_size: int = 4,
        batch_window: float = 0.4,
        thread_id: str = "ledger-reconciliation-mesh",
        clock: Callable[[], float] = time.time,
        settle_delay: float = 0.0,
        recursion_limit: int = 2000,
        detective: AIDetective | None = None,
        ai_quiet_seconds: float = 5.0,
    ):
        self.client = client
        self.bus = bus
        self.detector = detector
        self.policy = policy or ReconciliationPolicy()
        self.batch_size = batch_size
        self.batch_window = batch_window
        self.clearinghouse = SettlementClearinghouse(
            client,
            bus,
            policy=self.policy,
            clock=clock,
            on_audit_started=detector.audit_started if detector else None,
            on_audit_closed=detector.audit_closed if detector else None,
            settle_delay=settle_delay,
            detective=detective,
            ai_quiet_seconds=ai_quiet_seconds,
        )
        self.checkpointer = InMemorySaver()
        self.graph = build_reconciliation_graph(self.clearinghouse, checkpointer=self.checkpointer, bus=bus)
        self.config: dict[str, Any] = {"configurable": {"thread_id": thread_id}, "recursion_limit": recursion_limit}
        self.batches = 0
        self.processed = 0
        self.errors = 0
        self.last_state: dict[str, Any] | None = None
        self._lock = asyncio.Lock()

    async def run(self, stop_event: asyncio.Event | None = None) -> None:
        if self.detector is None:
            raise RuntimeError("orchestrator.run requires a detector queue")
        stop_event = stop_event or asyncio.Event()
        queue = self.detector.queue
        loop = asyncio.get_running_loop()
        while not stop_event.is_set():
            try:
                first = await asyncio.wait_for(queue.get(), timeout=0.5)
            except asyncio.TimeoutError:
                continue
            batch = [first]
            deadline = loop.time() + self.batch_window
            while len(batch) < self.batch_size:
                remaining = deadline - loop.time()
                if remaining <= 0:
                    break
                try:
                    batch.append(await asyncio.wait_for(queue.get(), timeout=remaining))
                except asyncio.TimeoutError:
                    break
            try:
                await self.process(batch)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.errors += 1
                self.clearinghouse.live_audits.clear()
                log.exception("reconciliation batch failed")
                if self.bus is not None:
                    self.bus.publish("orchestrator_error", {"error": repr(exc), "batch": [d.transaction_id for d in batch]}, level="error", message=f"Reconciliation batch failed: {exc}")
                for d in batch:
                    self.detector.audit_closed(d.transaction_id, "error")

    async def process(self, batch: list[Discrepancy]) -> dict[str, Any]:
        async with self._lock:
            payload = {"incoming": [d.model_dump(mode="json") for d in batch]}
            state = await self.graph.ainvoke(payload, config=self.config)
            self.batches += 1
            self.processed += len(batch)
            self.last_state = state
            if self.bus is not None:
                metrics = self.metrics(state)
                self.bus.publish(
                    "metrics",
                    metrics,
                    level="debug",
                    message=f"metrics: {metrics['unreconciled_deltas']} unreconciled, {metrics['active_audits']} auditing, {metrics['corrected_balances']} corrections, {metrics['flagged_accounts']} flagged",
                )
            return state

    def state(self) -> dict[str, Any]:
        if self.last_state is not None:
            return self.last_state
        try:
            snapshot = self.graph.get_state(self.config)
            return dict(snapshot.values) if snapshot and snapshot.values else {}
        except Exception:  # pragma: no cover
            return {}

    def metrics(self, state: dict[str, Any] | None = None) -> dict[str, Any]:
        state = state if state is not None else self.state()
        summary = summarize_metrics(state)
        live = [dict(a) for a in self.clearinghouse.live_audits.values()]
        summary["active_audits"] = len(live)
        summary["active_audit_list"] = live
        summary["batches_run"] = self.batches
        summary["discrepancies_processed"] = self.processed
        summary["orchestrator_errors"] = self.errors
        summary["queue_depth"] = self.detector.queue.qsize() if self.detector else 0
        return summary

    def snapshot(self, recent: int = 50) -> dict[str, Any]:
        state = self.state()
        return {
            "metrics": self.metrics(state),
            "unreconciled_deltas": state.get("unreconciled_deltas") or [],
            "active_audits": state.get("active_audits") or [],
            "corrected_balances": (state.get("corrected_balances") or [])[-recent:],
            "flagged_accounts": state.get("flagged_accounts") or {},
            "audit_log": (state.get("audit_log") or [])[-recent * 2 :],
            "cycle": state.get("cycle", 0),
        }
