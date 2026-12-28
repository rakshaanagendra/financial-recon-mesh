"""Bootstrap for the Multi-Party Ledger Discrepancy Reconciliation Engine.

Wires the whole mesh inside one asyncio event loop:

    simulation engine -> MCP financial server -> MCP client (memory | stdio)
        -> anomaly detector (delta matrix) -> LangGraph settlement orchestrator
        -> FastAPI + WebSocket telemetry dashboard

Examples::

    python run.py                          # dashboard on http://127.0.0.1:8000
    python run.py --duration 30 --port 8765
    python run.py --headless --duration 15 --tick 0.5 --discrepancy-rate 0.6
    python run.py --transport stdio        # simulation in a separate MCP server process
"""
from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import logging
import os
import signal
import sys
import time
import webbrowser
from typing import Any, Awaitable, Callable

import uvicorn
from dotenv import dotenv_values

from app.ledgers import LedgerSimulationEngine, SimulationConfig
from app.mcp_financial_server import create_server
from app.models import ReconciliationPolicy
from dashboard.app import MeshContext, create_app
from mesh.ai_checker import NoteChecker
from mesh.ai_detective import DEFAULT_MODEL, AIDetective, GroqChat
from mesh.anomaly_detector import AnomalyDetector
from mesh.event_bus import TelemetryBus
from mesh.graph import ReconciliationOrchestrator, describe_graph
from mesh.mcp_client import FinancialMCPClient

log = logging.getLogger("mesh.run")


class EmbeddedServer(uvicorn.Server):
    """uvicorn Server that leaves process signal handling to the host loop."""

    @contextlib.contextmanager
    def capture_signals(self):  # type: ignore[override]
        yield

    def install_signal_handlers(self) -> None:  # pragma: no cover - legacy uvicorn API
        return None


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run the ledger reconciliation mesh")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--tick", type=float, default=1.5, help="seconds between simulated orders")
    parser.add_argument("--discrepancy-rate", type=float, default=0.3, help="probability that an order carries a discrepancy")
    parser.add_argument("--seed", type=int, default=None, help="deterministic simulation seed")
    parser.add_argument("--poll", type=float, default=0.5, help="detector poll interval in seconds")
    parser.add_argument("--duration", type=float, default=0.0, help="stop after N seconds (0 = run until interrupted)")
    parser.add_argument("--transport", choices=["memory", "stdio"], default="memory", help="MCP transport between mesh and ledger server")
    parser.add_argument("--headless", action="store_true", help="run without the FastAPI dashboard")
    parser.add_argument("--open-browser", action="store_true")
    parser.add_argument("--heartbeat", type=float, default=10.0, help="seconds between status lines")
    parser.add_argument("--journal", default="", help="append non-debug telemetry events to this JSONL file")
    parser.add_argument("--print-graph", action="store_true", help="print the LangGraph topology (mermaid) at startup")
    parser.add_argument("--ai", choices=["auto", "off"], default="auto", help="auto = use the Groq AI when GROQ_API_KEY is set in .env; off = rules only")
    parser.add_argument("--ai-model", default=DEFAULT_MODEL, help="Groq model name")
    parser.add_argument("--ai-max-requests", type=int, default=80, help="most AI requests in one run (protects the free daily limit)")
    parser.add_argument("--log-level", default="INFO")
    return parser.parse_args(argv)


def groq_key() -> str:
    """Read the key from .env (or the environment). It is never printed or passed on."""
    path = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env")
    return (dotenv_values(path).get("GROQ_API_KEY") or os.environ.get("GROQ_API_KEY") or "").strip()


async def supervise(name: str, factory: Callable[[], Awaitable[Any]], stop: asyncio.Event, crashes: list[dict[str, Any]], max_restarts: int = 5) -> None:
    """Run a component; on an unhandled exception log it, record it and restart with backoff."""
    restarts = 0
    while not stop.is_set():
        try:
            await factory()
            return
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            restarts += 1
            crashes.append({"component": name, "error": repr(exc), "restart": restarts, "ts": time.time()})
            log.exception("%s crashed (restart %d/%d)", name, restarts, max_restarts)
            if restarts > max_restarts:
                log.error("%s exceeded restart budget; giving up", name)
                return
            await asyncio.sleep(min(5.0, 0.5 * restarts))


async def journal_writer(bus: TelemetryBus, path: str, stop: asyncio.Event) -> None:
    queue = bus.subscribe()
    directory = os.path.dirname(os.path.abspath(path))
    os.makedirs(directory, exist_ok=True)
    try:
        with open(path, "a", encoding="utf-8") as handle:
            while not stop.is_set():
                try:
                    event = await asyncio.wait_for(queue.get(), timeout=0.5)
                except asyncio.TimeoutError:
                    continue
                if event.get("level") == "debug":
                    continue
                handle.write(json.dumps(event, default=str) + "\n")
                handle.flush()
    finally:
        bus.unsubscribe(queue)


async def heartbeat(ctx: MeshContext, stop: asyncio.Event, interval: float) -> None:
    while not stop.is_set():
        try:
            await asyncio.wait_for(stop.wait(), timeout=interval)
            return
        except asyncio.TimeoutError:
            pass
        try:
            sim = await ctx.simulation_stats()
            summary = ctx.detector.summary() if ctx.detector else {}
            metrics = ctx.metrics()
            log.info(
                "tx=%s injected=%s | rows=%s matched=%s drift=%s auditing=%s escalated=%s | flagged=%s verified=%s | "
                "unreconciled=%s active=%s corrections=%s flagged_accounts=%s | mcp_calls=%s",
                sim.get("transactions"),
                sim.get("discrepancies_injected"),
                summary.get("total_rows"),
                summary.get("matched"),
                summary.get("drift"),
                summary.get("auditing"),
                summary.get("escalated"),
                summary.get("flagged_total"),
                summary.get("verified_total"),
                metrics.get("unreconciled_deltas"),
                metrics.get("active_audits"),
                metrics.get("corrected_balances"),
                metrics.get("flagged_accounts"),
                ctx.client.stats["calls"] if ctx.client else 0,
            )
            if metrics:
                ctx.bus.publish("metrics", metrics, level="debug", message="periodic metrics refresh")
        except Exception:  # pragma: no cover
            log.exception("heartbeat failed")


def install_stop_signals(loop: asyncio.AbstractEventLoop, stop: asyncio.Event) -> None:
    def handler(signum: int, _frame: Any) -> None:
        if stop.is_set():
            raise KeyboardInterrupt
        log.warning("signal %s received; shutting down gracefully (press again to force)", signum)
        loop.call_soon_threadsafe(stop.set)

    for name in ("SIGINT", "SIGTERM", "SIGBREAK"):
        sig = getattr(signal, name, None)
        if sig is None:
            continue
        try:
            signal.signal(sig, handler)
        except (ValueError, OSError):  # pragma: no cover - not on main thread
            pass


async def build_summary(ctx: MeshContext, crashes: list[dict[str, Any]], started: float) -> dict[str, Any]:
    return {
        "elapsed_seconds": round(time.time() - started, 1),
        "simulation": await ctx.simulation_stats(),
        "detector": ctx.detector.summary() if ctx.detector else {},
        "reconciliation": ctx.metrics(),
        "mcp": ctx.client.latency_summary() if ctx.client else {},
        "bus": ctx.bus.stats(),
        "crashes": crashes,
    }


def print_summary(summary: dict[str, Any]) -> None:
    sim, det, rec, mcp = summary["simulation"], summary["detector"], summary["reconciliation"], summary["mcp"]
    lines = [
        "",
        "=" * 78,
        " RECONCILIATION MESH RUN SUMMARY",
        "=" * 78,
        f" elapsed                : {summary['elapsed_seconds']}s",
        f" transactions simulated : {sim.get('transactions', 0)}  (discrepancies injected: {sim.get('discrepancies_injected', 0)})",
        f" scenarios injected     : {json.dumps(sim.get('scenarios_injected', {}), sort_keys=True)}",
        f" delta-matrix rows      : {det.get('total_rows', 0)}  matched={det.get('matched', 0)} pending={det.get('pending', 0)} drift={det.get('drift', 0)} auditing={det.get('auditing', 0)} escalated={det.get('escalated', 0)}",
        f" flagged / verified     : {det.get('flagged_total', 0)} / {det.get('verified_total', 0)}  (escalated {det.get('escalated_total', 0)})",
        f" unreconciled_deltas    : {rec.get('unreconciled_deltas', 0)}",
        f" active_audits          : {rec.get('active_audits', 0)}",
        f" corrected_balances     : {rec.get('corrected_balances', 0)} adjustments, value {rec.get('corrected_amount_total', '0.00')}",
        f" flagged_accounts       : {rec.get('flagged_accounts', 0)}",
        f" diagnoses              : {json.dumps(rec.get('by_diagnosis', {}), sort_keys=True)}",
        f" AI cases               : {json.dumps(rec.get('ai_cases', {}), sort_keys=True)}",
        f" correction retries     : {rec.get('correction_retries', 0)}  (adjustments rejected transiently: {sim.get('adjustments_rejected', 0)})",
        f" mcp                    : {mcp.get('calls', 0)} calls, {mcp.get('errors', 0)} errors, avg {mcp.get('avg_latency_ms', 0)} ms over {mcp.get('transport')}",
        f" unhandled crashes      : {len(summary['crashes'])}",
        "=" * 78,
    ]
    print("\n".join(lines), flush=True)
    print("RUN_SUMMARY_JSON=" + json.dumps(summary, default=str), flush=True)


async def main_async(args: argparse.Namespace) -> int:
    started = time.time()
    bus = TelemetryBus()
    policy = ReconciliationPolicy()
    engine: LedgerSimulationEngine | None = None
    if args.transport == "memory":
        engine = LedgerSimulationEngine(
            SimulationConfig(seed=args.seed, discrepancy_rate=args.discrepancy_rate, tick_interval=args.tick),
            on_event=bus.sink(),
        )
        client = FinancialMCPClient.in_memory(create_server(engine, policy=policy))
    else:
        server_args = ["-m", "app.mcp_financial_server", "--tick", str(args.tick), "--discrepancy-rate", str(args.discrepancy_rate)]
        if args.seed is not None:
            server_args += ["--seed", str(args.seed)]
        inherited = {k: v for k, v in os.environ.items() if k != "GROQ_API_KEY"}
        client = FinancialMCPClient.stdio(args=server_args, env={**inherited, "PYTHONPATH": os.path.dirname(os.path.abspath(__file__))})

    stop = asyncio.Event()
    crashes: list[dict[str, Any]] = []
    install_stop_signals(asyncio.get_running_loop(), stop)

    async with client:
        log.info("MCP connected over %s transport: %d tools (%s)", client.transport, len(client.tool_names), ", ".join(client.tool_names))
        detector = AnomalyDetector(client, bus, policy=policy, poll_interval=args.poll)
        key = groq_key() if args.ai == "auto" else ""
        groq = GroqChat(key, model=args.ai_model, max_requests=args.ai_max_requests) if key else None  # shared, so both AIs count towards one limit
        detective = AIDetective(groq, client, NoteChecker(groq)) if groq else None
        log.info("AI detective: %s", f"on ({args.ai_model} on Groq, at most {args.ai_max_requests} requests this run)" if detective else "off, rules only")
        orchestrator = ReconciliationOrchestrator(client, bus, detector, policy=policy, detective=detective)
        ctx = MeshContext(bus=bus, client=client, detector=detector, orchestrator=orchestrator, engine=engine, policy=policy, transport=args.transport)
        if args.print_graph:
            print(describe_graph(orchestrator.graph), flush=True)

        tasks: list[asyncio.Task[Any]] = []
        if engine is not None:
            tasks.append(asyncio.create_task(supervise("simulation", lambda: engine.run_forever(stop), stop, crashes), name="simulation"))
        tasks.append(asyncio.create_task(supervise("detector", lambda: detector.run(stop), stop, crashes), name="detector"))
        tasks.append(asyncio.create_task(supervise("orchestrator", lambda: orchestrator.run(stop), stop, crashes), name="orchestrator"))
        tasks.append(asyncio.create_task(heartbeat(ctx, stop, args.heartbeat), name="heartbeat"))
        if args.journal:
            tasks.append(asyncio.create_task(journal_writer(bus, args.journal, stop), name="journal"))

        uv_server: EmbeddedServer | None = None
        server_task: asyncio.Task[Any] | None = None
        if not args.headless:
            app = create_app(ctx)
            config = uvicorn.Config(app, host=args.host, port=args.port, log_level="warning", access_log=False, lifespan="on")
            uv_server = EmbeddedServer(config)
            server_task = asyncio.create_task(uv_server.serve(), name="dashboard")
            url = f"http://{args.host}:{args.port}"
            log.info("Dashboard available at %s (WebSocket %s/ws/telemetry)", url, url.replace("http", "ws"))
            if args.open_browser:
                webbrowser.open(url)

        waiters: list[asyncio.Task[Any]] = [asyncio.create_task(stop.wait(), name="stop")]
        if args.duration > 0:
            waiters.append(asyncio.create_task(asyncio.sleep(args.duration), name="duration"))
            log.info("Running for %.0fs (tick %.2fs, discrepancy rate %.0f%%)", args.duration, args.tick, args.discrepancy_rate * 100)
        else:
            log.info("Running until interrupted (tick %.2fs, discrepancy rate %.0f%%); Ctrl+C to stop", args.tick, args.discrepancy_rate * 100)
        if server_task is not None:
            waiters.append(server_task)
        try:
            await asyncio.wait(waiters, return_when=asyncio.FIRST_COMPLETED)
        finally:
            stop.set()
            if uv_server is not None:
                uv_server.should_exit = True
            for waiter in waiters:
                if waiter is not server_task and not waiter.done():
                    waiter.cancel()
            if server_task is not None and not server_task.done():
                try:
                    await asyncio.wait_for(server_task, timeout=5.0)
                except (asyncio.TimeoutError, asyncio.CancelledError):
                    server_task.cancel()
                except Exception as exc:  # pragma: no cover
                    log.warning("dashboard shutdown raised %r", exc)
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, *[w for w in waiters if w is not server_task], return_exceptions=True)
            if server_task is not None:
                exc = server_task.exception() if server_task.done() and not server_task.cancelled() else None
                if exc is not None:
                    crashes.append({"component": "dashboard", "error": repr(exc), "restart": 0, "ts": time.time()})
        summary = await build_summary(ctx, crashes, started)
    print_summary(summary)
    return 1 if crashes else 0


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    logging.basicConfig(
        level=getattr(logging, args.log_level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)-7s %(name)-18s %(message)s",
        datefmt="%H:%M:%S",
    )
    logging.getLogger("mcp").setLevel(logging.WARNING)
    logging.getLogger("httpx").setLevel(logging.WARNING)
    try:
        return asyncio.run(main_async(args))
    except KeyboardInterrupt:
        print("interrupted", flush=True)
        return 130


if __name__ == "__main__":
    sys.exit(main())
