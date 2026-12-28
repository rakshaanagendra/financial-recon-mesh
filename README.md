# Multi-Party Ledger Discrepancy Reconciliation Engine

An autonomous, agentic reconciliation mesh that simulates and reconciles a
realistic e-commerce payments stack. Three independent, mutually distrusting
ledgers — an **Internal Order Database**, a **Stripe Payment Gateway webhook
feed**, and a **Bank Clearing Ledger** — are streamed as **MCP (Model Context
Protocol) tools**. A background **delta-matrix anomaly detector** continuously
diffs the three streams per-transaction and flags amount, status, presence,
duplicate, sequence and timing drift in real time. Every flagged discrepancy
is handed to a **LangGraph settlement clearinghouse**: an agentic loop that
isolates the unbalanced record, investigates it against the historical ledger
log and merchant fee schedule, determines a source of truth via an explicit
business-rule book, books programmatic correction entries back through MCP,
and verifies all three ledgers converge — retrying with wider evidence or
escalating to manual review when they don't. A **FastAPI + WebSocket
dashboard** visualizes the whole pipeline live: a three-column ledger grid
that flashes red on drift and pulses green on repair, an SVG matching map,
trend/diagnosis charts, and the full system event log.

This project is a *simulation and demonstration environment* for multi-agent
financial reconciliation patterns — there are no real payment processors or
bank connections involved; `app/ledgers.py` synthesizes all three ledgers
in-process (or in a separate MCP server process) and deliberately injects
realistic discrepancy scenarios so the detection/settlement pipeline always
has work to do.

## Domain concepts

| Concept | Meaning in this codebase |
| --- | --- |
| **Stream / ledger** | One of `internal` (order DB), `stripe` (gateway webhooks), `bank` (clearing entries) — see `app/models.py::Stream`. |
| **Change feed** | Each ledger is append-only; every insert/amend bumps a per-stream `sequence_no` so consumers can page incrementally via `since_sequence` / `next_sequence`. |
| **Canonical status** | Every ledger's native status (`captured`, `succeeded`, `settled`, ...) is mapped to one of `PENDING / SETTLED / REVERSED / FAILED` (`CANONICAL_STATUS_MAP`) so cross-ledger comparison is apples-to-apples. |
| **Delta matrix** | One row per transaction, one cell per stream, maintained by `AnomalyDetector`; drives the dashboard grid. |
| **Discrepancy kind** | Symptom the detector observes: `AMOUNT_MISMATCH`, `STATUS_MISMATCH`, `MISSING_ENTRY`, `DELAYED_ENTRY`, `DUPLICATE_ENTRY`, `SEQUENCE_ANOMALY`, `TIMING_MISMATCH`, `MERCHANT_CODE_MISMATCH`. |
| **Diagnosis** | The *root cause* the settlement clearinghouse assigns after investigation (e.g. `MISSING_FX_FEE`, `DUPLICATE_WEBHOOK_DELIVERY`) — distinct from the detector's raw "kind". |
| **Source of truth** | Which ledger (or consensus of two) the business-rule book trusts to correct the others. |
| **Adjustment entry** | A programmatic correction (`amend` / `void` / `create` / `annotate`) posted back into a ledger via `post_adjustment_entry`. |
| **Reconciling item** | An adjustment entry created in a ledger that has no native record yet (e.g. accrued cash-in-transit while a bank entry is still outstanding); cleared automatically once the real entry arrives. |
| **Matching window / SLA** | Time window (Stripe 4s, bank 8s by default) during which a still-outstanding leg defers status/amount/merchant comparisons rather than falsely flagging drift. |
| **Escalation / manual review hold** | When confidence is below threshold, or all three ledgers conflict with no rule to explain it, the merchant account is flagged for human review instead of auto-corrected. |

## Architecture

```
simulation engine ─► MCP financial server ─► MCP client (memory | stdio)
      │                                            │
      │                              ┌─────────────┴──────────────┐
      │                              ▼                            ▼
      │                     anomaly detector              LangGraph orchestrator
      │                  (delta matrix, SLAs)        intake → triage → isolate → investigate
      │                              │                → adjudicate → settle → verify ↺ → close/escalate
      └──────────── telemetry bus ◄──┴──────────────────────────────┘
                         │
                         ▼
             FastAPI REST + /ws/telemetry ─► dashboard (grid, map, charts, log)
```

### End-to-end data / control flow

1. **Generation** — `LedgerSimulationEngine.generate_transaction()` (in
   `app/ledgers.py`) mints an order: it picks a merchant, a gross amount, and
   optionally an *injection scenario* (§ Discrepancy scenarios below). It
   computes the expected net (gross − processing fee − FX fee) and schedules
   correlated entries into all three streams with randomized delivery delays
   (Stripe 0.2–1.2s, bank 0.4–2.6s after that), simulating real-world latency.
2. **Exposure over MCP** — `app/mcp_financial_server.py` wraps the engine in a
   `FastMCP` server exposing 15 tools (see § MCP tool surface). `run.py`
   connects to it either **in-memory** (real JSON-RPC framing without a
   subprocess — the default) or over **stdio** (a fully separate
   `python -m app.mcp_financial_server` process), via
   `mesh/mcp_client.py::FinancialMCPClient`.
3. **Detection** — `mesh/anomaly_detector.py::AnomalyDetector` polls all three
   change feeds every `--poll` seconds, upserts a `MatrixRow` per transaction,
   and runs the pure function `evaluate_transaction()` to diff the three
   ledgers: presence/duplicates first, then (once every ledger leg is either
   present or past its SLA — the "matching window") status, amount, merchant
   code, sequencing and timing. New issues become a `Discrepancy` pushed onto
   an `asyncio.Queue`; a row transitions through
   `pending → matched | drift → auditing → escalated`.
4. **Orchestration** — `mesh/graph.py::ReconciliationOrchestrator` drains the
   detector's queue in small batches (`batch_size=4`, `batch_window=0.4s`) and
   invokes a **LangGraph** `StateGraph` (`ReconciliationState`, see below) on
   one persistent, checkpointed thread (`InMemorySaver`), so headline metrics
   accumulate across the life of the process rather than resetting per batch.
5. **Settlement clearinghouse** (`mesh/settlement_node.py`) — for each flagged
   discrepancy the graph runs: `isolate` (place the record + merchant on hold,
   fetch a cross-ledger view) → `investigate` (re-fetch history/profile/peers
   at growing depth — the *correction agent loop*) → `adjudicate` (apply the
   business-rule book, § below) → `settle` (post the planned adjustment
   entries back through MCP) → `verify` (re-diff all three ledgers) → either
   `close_audit` (all clean) or loop back to `investigate` (retry, up to
   `max_correction_attempts`) or `escalate` (confidence too low / conflict
   unexplained / retries exhausted).
6. **Telemetry** — every stage publishes structured events onto
   `mesh/event_bus.py::TelemetryBus` (an async pub/sub bus with a 600-event
   ring buffer for late subscribers). `run.py` can also tee non-debug events
   to a JSONL "system ledger" log file (`--journal`).
7. **Dashboard** — `dashboard/app.py` exposes REST snapshots and a
   `/ws/telemetry` WebSocket that streams every bus event to the browser;
   `dashboard/templates/index.html` renders the live grid, SVG matching map,
   trend/diagnosis charts, active audits, flagged accounts and the raw log,
   and lets an operator inject scenarios or pause/resume/retime the
   simulation — those commands are routed back through the same MCP client
   so they work identically under both transports.

## Key features

- **Three independently simulated ledgers** with realistic delivery jitter,
  8 discrepancy-injection scenarios, and an agent-queryable audit-trail
  history log per transaction.
- **Formal MCP tool surface** (`financial-ledger-streams`) — the detector,
  settlement graph and dashboard all talk to the simulated ledgers *only*
  through MCP tool calls (never touching the engine directly when the mesh
  is wired through `run.py`), demonstrating a realistic tool-using agent
  architecture. Two transports (in-memory JSON-RPC, or stdio subprocess) are
  interchangeable behind one client class.
- **Delta-matrix anomaly detection** with an explicit "matching window" that
  avoids false positives while a leg is still inside its SLA.
- **LangGraph-orchestrated correction agent loop** with bounded retries,
  widening evidence depth per attempt, and a documented rule book (`R-AMT-*`,
  `R-STA-*`, `R-DUP-*`, `R-MIS-*`, `R-SEQ-*`, `R-TIM-*`, `R-MER-*`) that
  assigns a diagnosis, a source of truth, a confidence score and concrete
  adjustment entries for every discrepancy kind.
- **Confidence-gated escalation** and **repeat-offender merchant flagging**
  (accounts with elevated correction frequency in a rolling window are
  auto-flagged for monitoring even when each individual correction succeeds).
- **Idempotent, auditable adjustments** — every correction is itself a ledger
  entry (`AdjustmentEntry`) with a reason, resolved discrepancy kind, actor,
  before/after snapshot, and reference back to the rule that produced it.
- **Simulated operational faults** — a configurable transient adjustment
  rejection rate (posting lock contention) exercises the correction loop's
  retry path; a process supervisor in `run.py` restarts crashed components
  with backoff.
- **Live, animated dashboard** (Tailwind + Chart.js + hand-rolled SVG) with
  WebSocket push, REST fallbacks, and operator controls.
- **104 automated tests** spanning the engine, MCP round-trips, detector
  rules, every settlement scenario (including retry/escalation paths),
  dashboard REST/WebSocket behavior, and a full headless end-to-end pipeline
  run.

## Tech stack

| Layer | Technology | Notes |
| --- | --- | --- |
| Language / runtime | Python 3.13, `asyncio` | Everything (simulation, detection, orchestration, web server) runs inside one event loop started by `run.py`. |
| Agent orchestration | **LangGraph** (`langgraph>=1.2.0`, `langgraph-checkpoint>=4.0`) | `StateGraph` with conditional routing and an `InMemorySaver` checkpointer for a persistent thread. |
| Tool protocol | **MCP** (`mcp>=1.30.0`, via `mcp.server.fastmcp.FastMCP`) | 15 tools + 1 resource; in-memory or stdio transport. |
| Web server | **FastAPI** (`fastapi>=0.116.0`) + **Uvicorn** (`uvicorn>=0.35.0`) | Embedded inside the same asyncio loop (`EmbeddedServer` subclass hands signal handling to `run.py`). |
| Realtime transport | **WebSockets** (`websockets>=15.0`) | `/ws/telemetry`: full snapshot on connect, then live event stream + operator command channel. |
| Data validation | **Pydantic v2** (`pydantic>=2.10`) | All cross-module DTOs (`Issue`, `Evaluation`, `Discrepancy`, `AdjustmentEntry`, `MerchantProfile`, `ReconciliationPolicy`). |
| Templating | **Jinja2** (`jinja2>=3.1`) | Server-rendered dashboard shell (`dashboard/templates/index.html`); everything else is client-side JS. |
| Async I/O compatibility | `anyio>=4.6`, `httpx>=0.28` | MCP/FastAPI transitive dependencies. |
| Frontend | Tailwind CSS (CDN), Chart.js 4.4.1 (CDN), vanilla JS, inline SVG | No build step; the whole UI is one HTML file. |
| Money handling | Python `decimal.Decimal`, HALF_UP quantization to cents | Amounts are always exact decimal strings on the wire, never floats. |
| Testing | `pytest>=8.3` | Configured via `pytest.ini`; includes async tests and a subprocess-based end-to-end smoke test. |

## Folder structure

```
financial-recon-mesh/
├── run.py                        Bootstrap: wires engine → MCP → detector → orchestrator → dashboard
│                                  in one asyncio loop; CLI args, process supervision, graceful shutdown,
│                                  run summary printing.
├── requirements.txt               Pinned minimum versions of the stack above.
├── pytest.ini                     Test discovery/config (see § Testing).
├── .gitignore                     Excludes __pycache__, *.pyc, .pytest_cache, logs/, *.jsonl, .venv/.
├── app/                           The "target system" being reconciled — a simulated e-commerce platform.
│   ├── models.py                  Shared vocabulary: Stream enum, DiscrepancyKind, CanonicalStatus + mapping
│   │                              tables, MerchantProfile (fee schedule), ReconciliationPolicy (SLA/threshold
│   │                              config), Decimal money helpers, Pydantic DTOs (Issue, Evaluation,
│   │                              Discrepancy, AdjustmentEntry).
│   ├── ledgers.py                 LedgerSimulationEngine: the three change-feed ledgers, 8 discrepancy
│   │                              injection scenarios, transaction generation, scheduled delivery, adjustment
│   │                              application, per-transaction history log, pruning, control (pause/resume).
│   └── mcp_financial_server.py    FastMCP server exposing the engine as 15 MCP tools + a ledger:// resource;
│                                  embeddable (`create_server`) or standalone (`python -m app.mcp_financial_server`).
├── mesh/                          The reconciliation "mesh" — detection + agentic settlement.
│   ├── event_bus.py               TelemetryBus: async pub/sub with a bounded ring buffer (600 events) so late
│   │                              WebSocket subscribers get recent history immediately.
│   ├── mcp_client.py               FinancialMCPClient: memory or stdio MCP transport, typed tool wrappers,
│   │                              per-tool call/latency/error stats.
│   ├── anomaly_detector.py         evaluate_transaction() pure diff function (shared with the settlement node
│   │                              for post-correction verification) + AnomalyDetector background poller
│   │                              maintaining the delta matrix and flag queue.
│   ├── state.py                    ReconciliationState TypedDict (LangGraph state schema) + reducers
│   │                              (append_corrected, append_log, merge_flags) + metrics summarization.
│   ├── settlement_node.py          SettlementClearinghouse: the async LangGraph node functions (isolate,
│   │                              investigate, adjudicate, settle, verify, escalate, close_audit) + the
│   │                              business-rule book (adjudicate()/RULES) that assigns diagnosis, source of
│   │                              truth, confidence and concrete adjustments per discrepancy kind.
│   ├── ai_detective.py             The AI step: Groq connection, read-only lookups, plain-code check.
│   ├── ai_checker.py               The second AI: do the notes really say that?
│   └── graph.py                    StateGraph wiring (intake → triage → isolate → ... → report), routers,
│                                  ReconciliationOrchestrator (batches discrepancies off the detector queue and
│                                  drives the checkpointed graph).
├── dashboard/
│   ├── app.py                      FastAPI app factory: MeshContext (shared state), REST endpoints, WebSocket
│                                  telemetry + operator command handling.
│   └── templates/index.html        Single-page dashboard UI (Tailwind + Chart.js + inline SVG + vanilla JS).
├── tests/                          104 tests across 8 files (see § Testing).
└── logs/                           Not version-controlled (see .gitignore). Populated by `--journal` (JSONL
                                  system ledger events) and ad hoc redirected stdout (e.g. validation_run.log
                                  from a sample run). Safe to delete at any time.
```

## Setup & installation

Requires **Python 3.13** (the checked-in `__pycache__` artifacts are compiled
for `cpython-313`; earlier 3.11+ interpreters will likely also work given the
dependency floors in `requirements.txt`, but are untested here).

```bash
cd financial-recon-mesh
pip install -r requirements.txt
```

No API key is needed for the rules-only system: the "payment gateway" and
"bank" are simulated in-process. To switch on the AI detective, copy
`.env.example` to `.env` and put a Groq key in it. Git ignores `.env`.

## AI detective (`mesh/ai_detective.py`)

The rule book cannot solve a sale whose three amounts all differ. With a Groq key
set, those cases go to an AI (`openai/gpt-oss-120b`) before a person:

`adjudicate → ask_ai → settle → verify`, `ask_ai → escalate`, or `ask_ai → investigate` when an amount changed.

1. The AI chooses what to read: notes on each record, the history, the fees.
   All of its tools only read.
2. It finishes with `suggest_fix` or `ask_a_person`.
3. `check_suggestion()` (plain code) checks the numbers: every gap must be explained
   exactly, by notes the AI read, that mention the amount.
4. `NoteChecker` (`mesh/ai_checker.py`), a second AI, checks the meaning: does each
   note really say what the first AI claims? It must copy the words that prove it, and
   plain code checks that those words are in the note. A "no" goes back to the first AI.
5. If either AI is unsure, slow, or unavailable, a person gets the case.

Amounts can change while this happens, so the AI starts only after they have stayed the
same for 5 seconds, and they are checked again before every AI call and before a fix is
accepted. After a change the case starts again from `investigate`, so the rules go first;
if the records now match, it is closed without flagging the shop. After 3 restarts a
person gets it. Changes that arrive after a person has the case do not restart it.

Each step is published as an `ai_step` event: see the dashboard log, `/api/log`,
or a `--journal` file. Use `THREE_WAY_CONFLICT` in the dashboard's scenario list to
create a case. While the AI works on a case, other cases wait. Both AIs use the
same model, so they can share a mistake. `python -m tests.tricky_notes` scores the
checker on 30 tricky notes with the real AI (about 30 or more Groq requests).

## How to run

```bash
# Default: dashboard at http://127.0.0.1:8000, runs until Ctrl+C
python run.py

# Run for a fixed window with a busier, noisier simulation
python run.py --duration 60 --tick 0.6 --discrepancy-rate 0.5 --journal logs/system_ledger.jsonl

# Serve the ledgers from a separate MCP server process (stdio transport)
python run.py --transport stdio

# No dashboard, print the LangGraph mermaid topology at startup
python run.py --headless --duration 20 --print-graph

# Standalone MCP server for any MCP client (e.g. Claude Desktop, an MCP inspector)
python -m app.mcp_financial_server

# Run the test suite (104 tests, includes a real headless end-to-end run)
python -m pytest
```

### `run.py` CLI flags

| Flag | Default | Meaning |
| --- | --- | --- |
| `--host` | `127.0.0.1` | Dashboard bind host. |
| `--port` | `8000` | Dashboard bind port. |
| `--tick` | `1.5` | Seconds between simulated orders. |
| `--discrepancy-rate` | `0.3` | Probability that a new order carries an injected discrepancy scenario. |
| `--seed` | none | Deterministic simulation seed (omit for a fresh random run each time). |
| `--poll` | `0.5` | Anomaly detector's polling interval in seconds. |
| `--duration` | `0` (unbounded) | Auto-stop after N seconds; `0` runs until interrupted. |
| `--transport` | `memory` | `memory` (in-process FastMCP, default) or `stdio` (separate `app.mcp_financial_server` subprocess). |
| `--headless` | off | Skip starting the FastAPI dashboard entirely. |
| `--open-browser` | off | Auto-open the dashboard URL in a browser. |
| `--heartbeat` | `10.0` | Seconds between periodic status log lines. |
| `--journal` | none | Path to append non-debug telemetry events as JSONL (auto-creates parent directories). |
| `--print-graph` | off | Print the LangGraph topology as Mermaid syntax at startup. |
| `--ai` | `auto` | `auto` uses the AI when a Groq key is set; `off` runs the rules only. |
| `--ai-model` | `openai/gpt-oss-120b` | Groq model name. |
| `--ai-max-requests` | `80` | Most AI requests in one run. |
| `--log-level` | `INFO` | Python logging level. |

`run.py` also installs `SIGINT`/`SIGTERM`/`SIGBREAK` handlers for graceful
shutdown, supervises the simulation/detector/orchestrator tasks with
restart-with-backoff (`supervise()`, max 5 restarts each), and prints a
human-readable run summary plus a `RUN_SUMMARY_JSON=...` machine-readable line
on exit (this is what `tests/test_pipeline.py` asserts against).

## MCP tool surface (`financial-ledger-streams`)

Exposed by `app/mcp_financial_server.py::create_server()`. Every ledger
record carries `transaction_id, amount` (exact decimal string), `currency,
timestamp, merchant_code, status, origin, acknowledged[]`.

| Tool | Purpose |
| --- | --- |
| `list_streams` | Stream metadata, watermarks, scenario catalogue, policy thresholds. |
| `fetch_internal_orders` / `fetch_stripe_events` / `fetch_bank_clearing_entries` | Stream-specific incremental change-feed reads. |
| `fetch_ledger_stream` | Generic incremental fetch for any of the three streams (`since_sequence` → `next_sequence`, `has_more`). |
| `get_stream_watermarks` | Latest sequence number per stream. |
| `get_transaction` | Cross-ledger view of one transaction — every entry in all three streams, including voided ones. |
| `query_ledger_history` | Historical audit-trail log for a transaction (order creation, webhooks, clearing postings, adjustments), optional stream filter and depth. |
| `get_order_notes` | Free-text notes people left on one record of a sale. |
| `get_merchant_profile` | Merchant fee schedule (processing %, fixed fee, FX %) used as a business rule input. |
| `list_merchant_transactions` | Recent transactions of a merchant with per-stream summaries (for peer/frequency analysis). |
| `post_adjustment_entry` | Book a programmatic correction: amend a live entry, void a specific entry, or create a reconciling entry; records which `resolves_kind` it settles. |
| `simulation_stats` | Simulation counters: transactions, injected scenarios, adjustments, watermarks, uptime. |
| `inject_discrepancy` | Mint a transaction carrying a specific named discrepancy scenario (operator/dashboard control). |
| `control_simulation` | `pause` / `resume` / `set_tick` / `status` on the transaction generator. |

Plus one resource: `ledger://streams` (JSON stream/watermark summary).

## Core domain / business logic reference

### Discrepancy injection scenarios (`app/ledgers.py`)

| Scenario | What happens | Default relative weight |
| --- | --- | --- |
| `MISSING_FX_FEE` | Cross-border order booked without the FX conversion fee; order-ledger net is too high. | 3.0 |
| `AMOUNT_MISMATCH` | One of three variants: internal-ledger variance, short bank settlement, or a three-way conflict. | 3.0 |
| `STATUS_MISMATCH` | Capture confirmation lost (order stuck "authorized") or a refund not propagated to bank/gateway. | 2.0 |
| `DELAYED_ENTRY` | Bank clearing entry arrives well beyond the settlement SLA. | 2.0 |
| `MISSING_ENTRY` | Gateway webhook dropped entirely — no Stripe event ever arrives. | 1.5 |
| `DUPLICATE_ENTRY` | Gateway webhook redelivered (idempotency replay), producing a duplicate live event. | 1.5 |
| `SEQUENCE_ANOMALY` | Bank clearing timestamp precedes the gateway capture (simulated clock skew). | 1.0 |
| `MERCHANT_CODE_MISMATCH` | Bank payout descriptor routed to the wrong merchant code. | 1.0 |
| `THREE_WAY_CONFLICT` | All three amounts differ; the reason is only in the notes (sometimes nowhere). | on demand only |

### Detection rules (`mesh/anomaly_detector.py::evaluate_transaction`)

A pure function (also reused by the settlement node's `verify` step, so
detection and post-correction verification share one rule set) that, per
transaction:

1. Flags **duplicates** — more than one live entry in a single stream.
2. Checks **presence** — a leg missing past its SLA becomes `DELAYED_ENTRY`,
   past `missing_entry_seconds` becomes `MISSING_ENTRY`; a leg still inside
   its SLA is `pending` and *defers* the comparisons below (the "matching
   window") so a leg that simply hasn't arrived yet doesn't produce false
   status/amount/merchant flags.
3. Compares **canonical status** across present, non-pending legs against a
   majority reference; a stream stuck `PENDING` past its SLA while others
   have moved on is also flagged.
4. Compares **amounts** pairwise with a configurable tolerance (default
   `0.00`, i.e. exact-match); majority vote when ≥2 agree, order-ledger
   suspected first in an unresolved three-way split, gateway trusted first in
   a two-way split.
5. Compares **merchant codes**, deferring to the order ledger as reference.
6. Checks **sequence** — a gateway/bank timestamp that causally precedes its
   predecessor beyond `clock_skew_tolerance_seconds` is a `SEQUENCE_ANOMALY`.
7. Checks **timing/latency** of native (non-reconstructed) entries against
   the configured SLA windows.
8. Drops a lateness issue (`TIMING_MISMATCH`) that a prior adjustment already
   recorded in `acknowledged[]`. Every other kind is always compared again, so a
   wrong correction cannot pass.

### Business-rule book (`mesh/settlement_node.py::RULES` / `adjudicate()`)

Each discrepancy kind is routed to a handler that returns a `RuleOutcome`
(diagnosis, source of truth, rule id, rationale, confidence 0–1, concrete
adjustment entries, and `action` = `settle` / `escalate`). Representative
rules:

| Rule id | Trigger | Source of truth | Confidence |
| --- | --- | --- | --- |
| `R-AMT-01` fee-schedule reconciliation | Order vs. gateway diff equals gateway's own itemized FX fee | stripe (or consensus with bank) | 0.9–0.97 |
| `R-AMT-02` processing-fee reconciliation | Diff equals the itemized processing fee | stripe | 0.92 |
| `R-AMT-03` two-of-three consensus | Gateway = bank ≠ internal | consensus(stripe,bank) | 0.9 |
| `R-AMT-04` gateway payout primacy | Internal = gateway ≠ bank | stripe | 0.85 |
| `R-AMT-05` two-of-three consensus | Internal = bank ≠ gateway | consensus(internal,bank) | 0.8 |
| `R-AMT-06`/`R-AMT-07` two-way primacy | Only two of three ledgers report yet | stripe / bank | 0.65–0.72 |
| `R-AMT-09` three-way conflict hold | All three disagree, no fee explains it | undetermined | 0.35 → **escalate** |
| `R-STA-01`/`R-STA-02` status primacy | A ledger's canonical status lags a non-pending reference | stripe / bank | 0.8–0.93 |
| `R-DUP-01` idempotency enforcement | >1 live entry in one stream | internal (earliest kept) | 0.98 |
| `R-MIS-01`/`02`/`03` reconstruction/accrual | A leg is missing/delayed past SLA | the present leg(s) | 0.66–0.9 |
| `R-SEQ-01` causal ordering | Timestamp precedes its causal predecessor | the predecessor stream | 0.9 |
| `R-TIM-01` SLA breach acknowledgement | Late but balances agree | the late stream itself | 0.95 |
| `R-MER-01` order routing primacy | Payout descriptor merchant ≠ order routing merchant | internal | 0.92 |

Rulings below `policy.min_ruling_confidence` (default `0.6`), or with no
matching rule, are escalated instead of auto-corrected. When an evaluation
has no issues at investigation time (self-healed between detection and
audit), the ruling is `SELF_HEALED` / action `verify` with no adjustments.

### Correction / verification loop

`settle` posts every planned adjustment through `post_adjustment_entry`;
transient rejections (simulated posting-lock contention) are recorded but do
not abort the batch. `verify` re-reads all three ledgers and re-runs
`evaluate_transaction`: clean → `close_audit`; still dirty and
`attempt < max_correction_attempts` (default 3, widening history-query depth
by 25 events per attempt) → loop back to `investigate`; otherwise →
`escalate`. Escalation places the merchant on a `manual_review_hold` flag.
Separately, `close_audit` tracks a rolling per-merchant correction-frequency
window (`repeat_window_seconds` default 300s) and raises an
`elevated_discrepancy_frequency` flag once `repeat_flag_threshold` (4)
corrections occur within `repeat_share_threshold` (60%) of that merchant's
recent transaction volume — a systemic-risk signal independent of any single
transaction's outcome.

### LangGraph state (`mesh/state.py`)

```python
class ReconciliationState(TypedDict, total=False):
    incoming: list[dict]                                        # new deltas (per invocation)
    unreconciled_deltas: list[dict]                             # open + escalated deltas by transaction
    active_audits: list[dict]                                   # audits in flight (step, attempt, hold)
    corrected_balances: Annotated[list[dict], append_corrected] # posted adjustment entries (bounded 1000)
    flagged_accounts: Annotated[dict[str, dict], merge_flags]   # merchant holds / elevated-frequency flags
    current, evidence, ruling, verification, attempt            # correction-loop working memory
    metrics, audit_log, batch_outcomes, cycle                   # running totals and journal (audit_log bounded 600)
```

Graph nodes: `intake → triage → isolate → investigate → adjudicate →
(settle | escalate | verify) → verify ↺ investigate → (close_audit |
escalate) → triage | report`. The graph is compiled once with an
`InMemorySaver` checkpointer and invoked repeatedly on one fixed
`thread_id` (`ledger-reconciliation-mesh`), so the four headline metrics
persist and accumulate for the process lifetime — they are not per-batch.

## Configuration reference

All tunables are constructor/CLI parameters — there is no external config
file. The two central config objects:

**`app.models.ReconciliationPolicy`** (shared by the detector and the
settlement node):

| Field | Default | Meaning |
| --- | --- | --- |
| `stripe_sla_seconds` | 4.0 | Expected max latency for a Stripe webhook. |
| `bank_sla_seconds` | 8.0 | Expected max latency for a bank clearing entry. |
| `missing_entry_seconds` | 40.0 | Age past which an absent leg becomes `MISSING_ENTRY` rather than `DELAYED_ENTRY`. |
| `clock_skew_tolerance_seconds` | 1.0 | Tolerance before a causal-order violation is flagged. |
| `amount_tolerance` | 0.00 | Decimal tolerance for amount-equality checks. |
| `max_correction_attempts` | 3 | Correction-loop retry budget before escalation. |
| `min_ruling_confidence` | 0.6 | Rulings below this are escalated instead of settled. |
| `repeat_flag_threshold` | 4 | Corrections within the window before a frequency flag. |
| `repeat_window_seconds` | 300.0 | Rolling window for repeat-offender monitoring. |
| `repeat_share_threshold` | 0.6 | Minimum share of a merchant's recent volume needing correction to flag. |

**`app.ledgers.SimulationConfig`** (engine behavior): `seed`,
`discrepancy_rate` (0.30), `tick_interval` (1.5s), `pump_interval` (0.2s,
internal delivery-scheduler cadence), `cross_border_rate` (0.35),
`stripe_delay`/`bank_delay` ranges, `delayed_bank_entry` range (12–22s, used
by the `DELAYED_ENTRY` scenario), `duplicate_delay` range, `adjustment_reject_rate`
(0.06 — simulated transient posting-lock contention), `max_transactions`
(1500, triggers pruning of the oldest settled transactions),
`scenario_weights` (relative injection probabilities, see table above).

Most of these are also reachable from the CLI (`run.py --tick`,
`--discrepancy-rate`, `--seed`, `--poll`) or live at runtime via
`control_simulation` / the dashboard's pause/tick controls.

## Metrics & observability

**Delta-matrix summary** (`AnomalyDetector.summary()`): `total_rows`,
`matched`, `pending`, `drift`, `auditing`, `escalated`, `repaired`,
`match_rate`, `open_flags`, `queue_depth`, `cycles`, `errors`,
`flagged_total`, `verified_total`, `escalated_total`.

**Reconciliation metrics** (`ReconciliationOrchestrator.metrics()` /
`mesh.state.summarize_metrics`): `unreconciled_deltas`, `open_deltas`,
`auditing_deltas`, `escalated_deltas`, `active_audits`, `corrected_balances`,
`corrected_amount_total`, `flagged_accounts`, `batches`,
`audits_processed/verified/escalated/self_healed`, `correction_retries`,
`adjustments_posted/failed`, breakdowns `by_kind`, `by_diagnosis`,
`by_source_of_truth`, `by_stream`.

**MCP client stats** (`FinancialMCPClient.latency_summary()`): per-transport
call count, error count, average latency (ms), tool count; per-tool
breakdowns are kept internally in `client.stats["by_tool"]`.

**Dashboard** (`dashboard/app.py`, `dashboard/templates/index.html`):

- `/` — live grid (rows flash red on drift, amber while auditing, green
  pulse on repair, orange on escalation), an SVG ledger-matching map, trend
  and diagnosis Chart.js charts, active-audit list, flagged-account list,
  mesh health tiles, and the scrolling system ledger log. Header controls:
  inject a named scenario, pause/resume, live tick-interval slider, verbose
  log toggle, WebSocket connection indicator.
- `/ws/telemetry` — sends a full snapshot on connect, then streams every bus
  event live; also accepts JSON commands `{"type": "inject"|"control"|"ping"|"snapshot", ...}`.
- REST: `/api/health`, `/api/snapshot`, `/api/metrics`, `/api/matrix`,
  `/api/matrix/{transaction_id}`, `/api/state`, `/api/log`,
  `/api/ledgers/{stream}`, `/api/transactions/{id}`,
  `/api/transactions/{id}/history`, `POST /api/simulation/inject`,
  `POST /api/simulation/control`; interactive API docs at `/api/docs`.

**Journal** — `run.py --journal <path>` tees every non-debug bus event to a
JSONL file (`logs/system_ledger.jsonl` in this repo is a sample from a prior
run; `logs/validation_run.log` is captured stdout from a 40s validation run:
69 transactions, 37 injected discrepancies, 39 flagged, 39 verified, 0
escalated, 627 MCP calls at 2.6ms average, 0 crashes). Both files under
`logs/` are gitignored and safe to delete/regenerate.

## Testing

Configured by `pytest.ini`: `pythonpath = .`, `testpaths = tests`, quiet
output (`-q`), no cache provider, deprecation/unraisable-exception warnings
silenced.

```bash
python -m pytest            # all 104 tests
python -m pytest tests/test_graph.py -v
```

| File | Tests | Coverage |
| --- | ---:| --- |
| `tests/conftest.py` | — | Shared fixtures: `FakeClock` (deterministic virtual time), a seeded `LedgerSimulationEngine` with discrepancies/rejections disabled by default, a `TelemetryBus`, and an in-memory-connected `FinancialMCPClient`. |
| `tests/test_ledgers.py` | 17 | Three-ledger transaction flow, merchant fee schedule, every injection scenario's expected drift, delayed-entry timing, incremental/paginated change feeds, adjustment amend/void/create, reconciling-item auto-clearing, transient rejection behavior, unknown-transaction/merchant errors, pause/resume/tick control, pruning. |
| `tests/test_mcp_server.py` | 7 | Full MCP round-trips over real JSON-RPC framing (in-memory transport) for the tool surface. |
| `tests/test_anomaly_detector.py` | 13 | `evaluate_transaction()` rule-by-rule: clean transactions, presence/SLA transitions, the matching-window deferral, amount-mismatch majority voting, three-way conflict handling, status reference selection, stuck-pending detection, duplicate/sequence/timing/merchant rules, and acknowledgement waivers via effective-timestamp correction. |
| `tests/test_graph.py` | 13 | End-to-end LangGraph settlement runs against the real MCP server for each scenario family, including retry and escalation paths; graph topology introspection (`describe_graph`). |
| `tests/test_dashboard.py` | 5 | Dashboard index rendering, health/snapshot/metrics endpoints, ledger/transaction REST endpoints, simulation controls, and the WebSocket snapshot/event/command flow. |
| `tests/test_pipeline.py` | 1 | Full **subprocess** end-to-end smoke test: boots `run.py --headless` for 12s with a seeded, high-discrepancy-rate run and asserts on the printed `RUN_SUMMARY_JSON` — zero crashes, a minimum number of transactions/discrepancies/flags/verifications, and that MCP error count never exceeds simulated transient rejections. |

Sample validated run (`--tick 0.6 --discrepancy-rate 0.5`, 40s): 69
transactions, 37 injected discrepancies, 39 flagged, 39 verified, 0
escalated, 0 unhandled crashes, 627 MCP calls at 2.6ms average; the stdio
transport produces the same clean result with the ledger engine running in a
separate process.

## Known limitations / things evident from the code

- **Everything is simulated** — there is no real Stripe, bank, or order
  database integration; this is a reference/demo architecture for
  agentic reconciliation patterns, not a production reconciliation system.
- **In-memory-only state** — the delta matrix, LangGraph checkpoints, and
  telemetry ring buffer all live in process memory. Restarting `run.py`
  loses all history (the JSONL journal is the only durable trail, and only
  if `--journal` is passed).
- **Single fixed LangGraph thread** — the orchestrator always uses one
  `thread_id` (`ledger-reconciliation-mesh`); there's no multi-tenant or
  multi-run isolation of graph state within one process.
- **Unbounded growth guards are heuristic** — `corrected_balances` and
  `audit_log` are truncated to the last 1000/600 entries respectively
  (`mesh/state.py`), and the delta matrix is pruned once it exceeds
  `max_rows` (400) by evicting the oldest matched/pending rows — under
  sustained high discrepancy rates this could theoretically drop rows still
  worth inspecting.
- **Three-way amount conflicts are never auto-resolved** (`R-AMT-09`) — by
  design they always escalate to manual review since no fee-schedule
  explanation can be inferred; this is a deliberate business-rule boundary,
  not a gap.
- **`processing_fee` support in fee schedules is asymmetric** — `R-AMT-02`
  (processing-fee reconciliation) exists in the rule book but the injection
  scenarios only ever omit the FX fee, not the processing fee, so that rule
  path is reachable in principle but not exercised by any default scenario
  or test.
- **No authentication/authorization** on the dashboard or MCP server — both
  are meant to run locally for demonstration; there is no user/session model.
- **No persistence layer** — no database is used anywhere; `max_transactions`
  pruning is the only memory-management mechanism for long-running
  simulations.
- **Windows-specific note**: `run.py` registers `SIGBREAK` alongside
  `SIGINT`/`SIGTERM` for graceful shutdown, but signal handling from a
  non-main thread is defensively swallowed (`except (ValueError, OSError)`).
