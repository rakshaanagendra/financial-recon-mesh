"""End-to-end smoke test: boot run.py headless and require a clean, productive run."""
from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def test_headless_pipeline_runs_without_crashes():
    cmd = [
        sys.executable,
        "run.py",
        "--headless",
        "--duration", "12",
        "--tick", "0.35",
        "--discrepancy-rate", "0.7",
        "--seed", "3",
        "--poll", "0.2",
        "--heartbeat", "4",
        "--log-level", "WARNING",
        "--ai", "off",
    ]
    env = {**os.environ, "PYTHONIOENCODING": "utf-8", "PYTHONUNBUFFERED": "1"}
    proc = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, timeout=90, env=env)
    assert proc.returncode == 0, proc.stdout[-4000:] + "\n" + proc.stderr[-4000:]
    line = next(l for l in proc.stdout.splitlines() if l.startswith("RUN_SUMMARY_JSON="))
    summary = json.loads(line[len("RUN_SUMMARY_JSON="):])
    assert summary["crashes"] == []
    assert summary["simulation"]["transactions"] >= 15
    assert summary["simulation"]["discrepancies_injected"] >= 5
    assert summary["detector"]["flagged_total"] >= 3
    assert summary["reconciliation"]["audits_verified"] >= 2
    assert summary["reconciliation"]["corrected_balances"] >= 2
    assert summary["mcp"]["errors"] <= summary["simulation"]["adjustments_rejected"]
    assert "Traceback" not in proc.stderr
