"""Shared fixtures: deterministic engine, virtual clock, in-memory MCP client."""
from __future__ import annotations

import pytest

from app.ledgers import LedgerSimulationEngine, SimulationConfig
from app.mcp_financial_server import create_server
from mesh.event_bus import TelemetryBus
from mesh.mcp_client import FinancialMCPClient


class FakeClock:
    def __init__(self, start: float = 1_700_000_000.0):
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> float:
        self.now += seconds
        return self.now


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


@pytest.fixture
def engine(clock: FakeClock) -> LedgerSimulationEngine:
    return LedgerSimulationEngine(
        SimulationConfig(seed=7, discrepancy_rate=0.0, adjustment_reject_rate=0.0),
        clock=clock,
    )


@pytest.fixture
def bus(clock: FakeClock) -> TelemetryBus:
    return TelemetryBus(clock=clock)


@pytest.fixture
async def client(engine: LedgerSimulationEngine):
    async with FinancialMCPClient.in_memory(create_server(engine)) as connected:
        yield connected
