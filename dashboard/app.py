"""FastAPI telemetry dashboard.

REST endpoints expose snapshots of the delta matrix, graph metrics and the
system ledger log; ``/ws/telemetry`` streams every bus event to the browser
(live three-ledger comparison grid, red-flash on drift, green on repair) and
accepts operator commands (inject scenario, pause/resume, tick interval) that
are routed through the MCP server so they work in both transports.
"""
from __future__ import annotations

import asyncio
import json
import logging
import time
from dataclasses import dataclass, field
from decimal import Decimal
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse, Response
from fastapi.templating import Jinja2Templates
from pydantic import BaseModel

from app.ledgers import SCENARIO_DESCRIPTIONS, InjectionScenario, LedgerSimulationEngine
from app.models import STREAM_ORDER, ReconciliationPolicy, as_stream
from mesh.anomaly_detector import AnomalyDetector
from mesh.event_bus import TelemetryBus
from mesh.graph import ReconciliationOrchestrator
from mesh.mcp_client import FinancialMCPClient, MCPToolError

log = logging.getLogger("mesh.dashboard")
TEMPLATES_DIR = Path(__file__).resolve().parent / "templates"


def _json_default(value: Any) -> Any:
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, (set, frozenset)):
        return sorted(value)
    return str(value)


def dumps(payload: Any) -> str:
    return json.dumps(payload, default=_json_default)


def json_response(payload: Any, status_code: int = 200) -> Response:
    return Response(content=dumps(payload), media_type="application/json", status_code=status_code)


# --------------------------------------------------------------------------- #
# Context shared with the running mesh
# --------------------------------------------------------------------------- #
@dataclass
class MeshContext:
    bus: TelemetryBus
    client: FinancialMCPClient | None = None
    detector: AnomalyDetector | None = None
    orchestrator: ReconciliationOrchestrator | None = None
    engine: LedgerSimulationEngine | None = None
    policy: ReconciliationPolicy = field(default_factory=ReconciliationPolicy)
    transport: str = "memory"
    started_at: float = field(default_factory=time.time)

    async def simulation_stats(self) -> dict[str, Any]:
        if self.engine is not None:
            return self.engine.snapshot_stats()
        if self.client is not None and self.client.connected:
            try:
                return await self.client.simulation_stats()
            except MCPToolError as exc:
                return {"error": str(exc)}
        return {}

    def metrics(self) -> dict[str, Any]:
        return self.orchestrator.metrics() if self.orchestrator is not None else {}

    async def snapshot(self, rows: int = 80, log_limit: int = 150) -> dict[str, Any]:
        return {
            "generated_at": time.time(),
            "uptime_seconds": round(time.time() - self.started_at, 1),
            "transport": self.transport,
            "streams": [{"stream": s.value, "label": s.label, "short": s.short} for s in STREAM_ORDER],
            "scenarios": dict(SCENARIO_DESCRIPTIONS),
            "policy": self.policy.model_dump(mode="json"),
            "rows": self.detector.matrix_snapshot(rows) if self.detector is not None else [],
            "summary": self.detector.summary() if self.detector is not None else {},
            "metrics": self.metrics(),
            "simulation": await self.simulation_stats(),
            "log": self.bus.recent(log_limit),
            "mcp": self.client.latency_summary() if self.client is not None else {},
            "bus": self.bus.stats(),
        }

    async def inject(self, scenario: str) -> dict[str, Any]:
        try:
            chosen = InjectionScenario(str(scenario).upper()).value
        except ValueError as exc:
            raise ValueError(f"unknown scenario '{scenario}'; valid: {[s.value for s in InjectionScenario]}") from exc
        if self.client is not None and self.client.connected:
            result = await self.client.inject_discrepancy(chosen)
        elif self.engine is not None:
            result = self.engine.generate_transaction(scenario=chosen)
        else:
            raise RuntimeError("no simulation control path available")
        self.bus.publish(
            "simulation",
            {"action": "inject", "scenario": chosen, **result},
            level="warn",
            message=f"Operator injected {chosen} -> {result.get('transaction_id')} ({result.get('variant')})",
        )
        return result

    async def control(self, action: str, tick_interval: float | None = None) -> dict[str, Any]:
        if self.client is not None and self.client.connected:
            return await self.client.control_simulation(action, tick_interval)
        if self.engine is not None:
            return self.engine.control(action, tick_interval)
        raise RuntimeError("no simulation control path available")


class InjectRequest(BaseModel):
    scenario: str


class ControlRequest(BaseModel):
    action: str
    tick_interval: float | None = None


class ConnectionManager:
    def __init__(self) -> None:
        self.connections: set[WebSocket] = set()

    async def connect(self, websocket: WebSocket) -> None:
        await websocket.accept()
        self.connections.add(websocket)

    def disconnect(self, websocket: WebSocket) -> None:
        self.connections.discard(websocket)

    @property
    def count(self) -> int:
        return len(self.connections)


async def handle_command(ctx: MeshContext, message: dict[str, Any]) -> dict[str, Any]:
    kind = message.get("type")
    try:
        if kind == "inject":
            result = await ctx.inject(message.get("scenario", ""))
            return {"type": "ack", "command": "inject", "ok": True, "result": result}
        if kind == "control":
            result = await ctx.control(message.get("action", "status"), message.get("tick_interval"))
            return {"type": "ack", "command": "control", "ok": True, "result": result}
        if kind == "ping":
            return {"type": "pong", "ts": time.time()}
        if kind == "snapshot":
            return {"type": "snapshot", "payload": await ctx.snapshot()}
        return {"type": "ack", "ok": False, "error": f"unknown command '{kind}'"}
    except (ValueError, MCPToolError, RuntimeError) as exc:
        return {"type": "ack", "command": kind, "ok": False, "error": str(exc)}


# --------------------------------------------------------------------------- #
# Application factory
# --------------------------------------------------------------------------- #
def create_app(ctx: MeshContext) -> FastAPI:
    app = FastAPI(title="Ledger Reconciliation Mesh", version="1.0.0", docs_url="/api/docs", redoc_url=None)
    app.state.ctx = ctx
    templates = Jinja2Templates(directory=str(TEMPLATES_DIR))
    manager = ConnectionManager()
    app.state.connections = manager

    @app.get("/", response_class=HTMLResponse)
    async def index(request: Request) -> Any:
        return templates.TemplateResponse(
            request,
            "index.html",
            {
                "title": "Ledger Reconciliation Mesh",
                "transport": ctx.transport,
                "streams": [{"stream": s.value, "label": s.label, "short": s.short} for s in STREAM_ORDER],
                "scenarios": SCENARIO_DESCRIPTIONS,
            },
        )

    @app.get("/api/health")
    async def health() -> Response:
        return json_response(
            {
                "status": "ok",
                "uptime_seconds": round(time.time() - ctx.started_at, 1),
                "transport": ctx.transport,
                "mcp_connected": bool(ctx.client and ctx.client.connected),
                "ws_clients": manager.count,
                "detector_cycles": ctx.detector.cycles if ctx.detector else 0,
                "orchestrator_batches": ctx.orchestrator.batches if ctx.orchestrator else 0,
            }
        )

    @app.get("/api/snapshot")
    async def snapshot(rows: int = 80, log: int = 150) -> Response:
        return json_response(await ctx.snapshot(max(1, min(rows, 400)), max(1, min(log, 600))))

    @app.get("/api/metrics")
    async def metrics() -> Response:
        return json_response(
            {
                "metrics": ctx.metrics(),
                "summary": ctx.detector.summary() if ctx.detector else {},
                "simulation": await ctx.simulation_stats(),
                "mcp": ctx.client.latency_summary() if ctx.client else {},
            }
        )

    @app.get("/api/matrix")
    async def matrix(limit: int = 80) -> Response:
        rows = ctx.detector.matrix_snapshot(max(1, min(limit, 400))) if ctx.detector else []
        return json_response({"rows": rows, "summary": ctx.detector.summary() if ctx.detector else {}})

    @app.get("/api/matrix/{transaction_id}")
    async def matrix_row(transaction_id: str) -> Response:
        row = ctx.detector.row(transaction_id) if ctx.detector else None
        if row is None:
            raise HTTPException(status_code=404, detail="transaction not in the delta matrix")
        return json_response(row)

    @app.get("/api/state")
    async def graph_state() -> Response:
        return json_response(ctx.orchestrator.snapshot() if ctx.orchestrator else {})

    @app.get("/api/log")
    async def system_log(limit: int = 200, min_level: str | None = None) -> Response:
        return json_response({"events": ctx.bus.recent(max(1, min(limit, 600)), min_level=min_level)})

    @app.get("/api/ledgers/{stream}")
    async def ledger(stream: str, since: int = 0, limit: int = 100) -> Response:
        try:
            chosen = as_stream(stream)
        except ValueError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        if ctx.client is not None and ctx.client.connected:
            return json_response(await ctx.client.fetch_stream(chosen, since, max(1, min(limit, 500))))
        if ctx.engine is not None:
            return json_response(ctx.engine.fetch_changes(chosen, since, max(1, min(limit, 500))))
        raise HTTPException(status_code=503, detail="no ledger source connected")

    @app.get("/api/transactions/{transaction_id}")
    async def transaction(transaction_id: str) -> Response:
        if ctx.client is not None and ctx.client.connected:
            return json_response(await ctx.client.get_transaction(transaction_id))
        if ctx.engine is not None:
            return json_response(ctx.engine.get_transaction(transaction_id))
        raise HTTPException(status_code=503, detail="no ledger source connected")

    @app.get("/api/transactions/{transaction_id}/history")
    async def transaction_history(transaction_id: str, depth: int = 50) -> Response:
        if ctx.client is not None and ctx.client.connected:
            return json_response(await ctx.client.query_ledger_history(transaction_id, depth=depth))
        if ctx.engine is not None:
            return json_response(ctx.engine.query_history(transaction_id, depth=depth))
        raise HTTPException(status_code=503, detail="no ledger source connected")

    @app.post("/api/simulation/inject")
    async def inject(body: InjectRequest) -> Response:
        try:
            return json_response(await ctx.inject(body.scenario))
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        except (MCPToolError, RuntimeError) as exc:
            raise HTTPException(status_code=503, detail=str(exc)) from exc

    @app.post("/api/simulation/control")
    async def control(body: ControlRequest) -> Response:
        try:
            return json_response(await ctx.control(body.action, body.tick_interval))
        except (MCPToolError, ValueError) as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        except RuntimeError as exc:
            raise HTTPException(status_code=503, detail=str(exc)) from exc

    @app.websocket("/ws/telemetry")
    async def telemetry(websocket: WebSocket) -> None:
        await manager.connect(websocket)
        queue = ctx.bus.subscribe()

        async def sender() -> None:
            while True:
                try:
                    event = await asyncio.wait_for(queue.get(), timeout=5.0)
                except asyncio.TimeoutError:
                    await websocket.send_text(dumps({"type": "heartbeat", "ts": time.time(), "payload": {"clients": manager.count, "uptime_seconds": round(time.time() - ctx.started_at, 1)}}))
                    continue
                await websocket.send_text(dumps({"type": "event", "event": event}))

        def _swallow(task: asyncio.Task[Any]) -> None:
            if not task.cancelled():
                exc = task.exception()
                if exc is not None and not isinstance(exc, (WebSocketDisconnect, RuntimeError)):
                    log.warning("telemetry sender ended with %r", exc)

        send_task: asyncio.Task[Any] | None = None
        try:
            await websocket.send_text(dumps({"type": "snapshot", "payload": await ctx.snapshot()}))
            send_task = asyncio.create_task(sender())
            send_task.add_done_callback(_swallow)
            # The receive loop owns the connection lifetime: it returns the moment the client disconnects.
            while True:
                raw = await websocket.receive_text()
                try:
                    message = json.loads(raw)
                except json.JSONDecodeError:
                    await websocket.send_text(dumps({"type": "ack", "ok": False, "error": "invalid JSON"}))
                    continue
                reply = await handle_command(ctx, message if isinstance(message, dict) else {})
                await websocket.send_text(dumps(reply))
        except WebSocketDisconnect:
            pass
        except Exception:  # pragma: no cover - defensive
            log.exception("telemetry websocket failure")
        finally:
            if send_task is not None:
                send_task.cancel()
            ctx.bus.unsubscribe(queue)
            manager.disconnect(websocket)

    return app
