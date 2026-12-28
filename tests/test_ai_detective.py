"""The AI step, tested with a pretend AI so no key, internet or money is needed."""
from __future__ import annotations

import asyncio
import json
from decimal import Decimal

import httpx
import pytest

from app.ledgers import InjectionScenario, LedgerSimulationEngine, SimulationConfig
from app.mcp_financial_server import create_server
from app.models import Stream
from mesh.ai_detective import TOOLS, AIDetective, AIUnavailable, GroqChat, Note, Suggestion, amounts_in, check_suggestion
from mesh.ai_checker import CheckerResult
from mesh.anomaly_detector import AnomalyDetector
from mesh.graph import ReconciliationOrchestrator, describe_graph
from mesh.mcp_client import FinancialMCPClient

pytestmark = pytest.mark.anyio

CAUSES = ["three_way_refund_not_booked", "three_way_refund_by_bank", "three_way_double_fee", "three_way_no_clue"]


def call(name, **args):
    return {"content": "", "tool_calls": [{"id": f"call_{name}", "type": "function", "function": {"name": name, "arguments": json.dumps(args)}}]}


class PretendAI:
    """Plays back prepared replies and keeps what it was sent."""

    def __init__(self, *replies):
        self.replies = list(replies)
        self.seen = []

    async def chat(self, messages, tools):
        self.seen = [dict(m) for m in messages]
        reply = self.replies.pop(0)
        if isinstance(reply, Exception):
            raise reply
        return reply


def make_case(clock, variant, reject_rate=0.0):
    """Keep planting three-way conflicts until the wanted cause comes up."""
    for seed in range(200):
        engine = LedgerSimulationEngine(SimulationConfig(seed=seed, discrepancy_rate=0.0, adjustment_reject_rate=reject_rate), clock=clock)
        made = engine.generate_transaction(scenario=InjectionScenario.THREE_WAY_CONFLICT, now=clock())
        if made["variant"] == variant:
            clock.advance(5.0)
            engine.pump(clock())
            return engine, made["transaction_id"]
    raise AssertionError(f"{variant} never came up")


def amounts_of(engine, tx):
    return {s.value: engine.streams[s].records_for(tx)[0].amount for s in Stream}


def right_answer(engine, tx, variant):
    """The suggestion a perfect AI would make, built from the planted cause."""
    amounts = amounts_of(engine, tx)
    trusted, causes = {
        "three_way_refund_not_booked": ("stripe", {"internal": "refund_not_recorded", "bank": "bank_charge"}),
        "three_way_refund_by_bank": ("bank", {"internal": "typed_too_low", "stripe": "refund_not_recorded"}),
        "three_way_double_fee": ("internal", {"stripe": "fee_taken_twice", "bank": "bank_charge"}),
    }[variant]
    explanations = []
    for record, cause in causes.items():
        gap = abs(amounts[record] - amounts[trusted])
        note = next(n for n in engine.notes[tx] if gap in amounts_in(n["text"]))
        explanations.append({"wrong_record": record, "cause": cause, "amount": str(gap), "note_id": note["note_id"]})
    return {"trusted_record": trusted, "correct_amount": str(amounts[trusted]), "explanations": explanations, "reason": "The notes explain both gaps."}


class AgreeingChecker:
    """Says yes to everything, for tests about the other steps."""

    async def check(self, explanations, notes):
        return CheckerResult("yes", ["fine"])


READ_ALL = [call("read_notes", record=r) for r in ("internal", "stripe", "bank")]


async def run_case(engine, clock, bus, ai, checker=None, quiet=0.0):
    async with FinancialMCPClient.in_memory(create_server(engine)) as client:
        detector = AnomalyDetector(client, bus, clock=clock, poll_interval=0.0)
        orchestrator = ReconciliationOrchestrator(client, bus, detector, clock=clock, detective=AIDetective(ai, client, checker or AgreeingChecker()), ai_quiet_seconds=quiet)
        await detector.cycle()
        return await orchestrator.process([detector.queue.get_nowait()])


@pytest.mark.parametrize("variant", CAUSES[:3])
async def test_a_right_suggestion_fixes_all_three_records(clock, bus, variant):
    engine, tx = make_case(clock, variant)
    truth = Decimal(engine.tx_index[tx]["true_amount"])
    state = await run_case(engine, clock, bus, PretendAI(*READ_ALL, call("suggest_fix", **right_answer(engine, tx, variant))))
    assert state["batch_outcomes"][0]["outcome"] == "verified"
    assert state["batch_outcomes"][0]["diagnosis"] == "AI_EXPLAINED_MISMATCH"
    assert set(amounts_of(engine, tx).values()) == {truth}
    assert {e["actor"] for e in state["corrected_balances"]} == {"ai-detective"}
    assert state["metrics"]["ai_cases"] == {"fixed": 1}
    messages = [e["message"] for e in bus.recent(200) if e["type"] == "ai_step"]
    assert any("AI looked up read_notes(internal)" in m for m in messages)
    assert any("AI suggests" in m for m in messages) and any("CHECK passed" in m for m in messages)


async def test_ai_may_say_it_does_not_know(clock, bus):
    engine, tx = make_case(clock, "three_way_no_clue")
    before = amounts_of(engine, tx)
    state = await run_case(engine, clock, bus, PretendAI(*READ_ALL, call("ask_a_person", reason="No note explains the gaps.")))
    assert state["batch_outcomes"][0]["outcome"] == "escalated"
    assert "No note explains the gaps." in state["unreconciled_deltas"][0]["escalation_reason"]
    assert amounts_of(engine, tx) == before and state["corrected_balances"] == []
    assert state["metrics"]["ai_cases"] == {"unsure": 1}


async def test_ai_may_not_give_up_before_reading_every_note(clock, bus):
    engine, tx = make_case(clock, "three_way_double_fee")
    good = right_answer(engine, tx, "three_way_double_fee")
    ai = PretendAI(*READ_ALL[:2], call("ask_a_person", reason="Too hard."), READ_ALL[2], call("suggest_fix", **good))
    state = await run_case(engine, clock, bus, ai)
    assert state["batch_outcomes"][0]["outcome"] == "verified"
    assert any("not read the notes of: bank" in str(m.get("content")) for m in ai.seen)


# --- the amounts change while the AI is busy --------------------------------- #
class LateAmounts(PretendAI):
    """Changes the records just after the AI's nth answer."""

    def __init__(self, engine, tx, changes, *replies):
        super().__init__(*replies)
        self.engine, self.tx, self.changes, self.calls = engine, tx, dict(changes), 0

    async def chat(self, messages, tools):
        self.calls += 1
        reply = await super().chat(messages, tools)
        set_amounts(self.engine, self.tx, self.changes.pop(self.calls, {}))
        return reply


def set_amounts(engine, tx, amounts):
    for stream, amount in amounts.items():
        record = engine.streams[Stream(stream)].records_for(tx)[0]
        record.amount = Decimal(amount)
        engine.streams[Stream(stream)].touch(record)


async def test_amounts_that_match_in_the_end_close_the_case_without_a_flag(clock, bus):
    engine, tx = make_case(clock, "three_way_refund_not_booked")
    truth = Decimal(engine.tx_index[tx]["true_amount"])
    ai = LateAmounts(engine, tx, {1: {"internal": truth, "bank": truth}}, *READ_ALL)
    state = await run_case(engine, clock, bus, ai)
    assert ai.calls == 1  # it stopped at once, with no request spent on old amounts
    assert state["batch_outcomes"][0]["outcome"] == "verified" and state["corrected_balances"] == []
    assert not state["flagged_accounts"] and state["unreconciled_deltas"] == []


async def test_the_rules_go_first_after_a_change(clock, bus):
    engine, tx = make_case(clock, "three_way_refund_not_booked")
    truth = Decimal(engine.tx_index[tx]["true_amount"])
    ai = LateAmounts(engine, tx, {2: {"internal": truth}}, *READ_ALL)
    state = await run_case(engine, clock, bus, ai)
    assert ai.calls == 2 and state["batch_outcomes"][0]["diagnosis"] == "BANK_SETTLEMENT_VARIANCE"
    assert set(amounts_of(engine, tx).values()) == {truth} and not state["flagged_accounts"]


async def test_ai_starts_again_with_the_new_amounts_and_an_old_answer_is_never_saved(clock, bus):
    engine, tx = make_case(clock, "three_way_refund_not_booked")
    right = {k: str(v) for k, v in amounts_of(engine, tx).items()}
    good = right_answer(engine, tx, "three_way_refund_not_booked")
    set_amounts(engine, tx, {"internal": Decimal(right["internal"]) + 7})
    solve = [*READ_ALL, call("suggest_fix", **good)]
    ai = LateAmounts(engine, tx, {4: {"internal": right["internal"]}}, *solve, *solve)
    state = await run_case(engine, clock, bus, ai)
    assert ai.calls == 8 and state["batch_outcomes"][0]["outcome"] == "verified"
    assert state["metrics"]["ai_cases"] == {"restarted": 1, "fixed": 1} and state["metrics"]["correction_retries"] == 0


async def test_amounts_that_never_stop_changing_go_to_a_person(clock, bus):
    engine, tx = make_case(clock, "three_way_refund_not_booked")
    start = amounts_of(engine, tx)["internal"]
    ai = LateAmounts(engine, tx, {n: {"internal": start + n} for n in range(1, 9)}, *[READ_ALL[0]] * 8)
    state = await run_case(engine, clock, bus, ai)
    assert ai.calls == 4 and state["batch_outcomes"][0]["outcome"] == "escalated"
    assert "kept changing" in state["unreconciled_deltas"][0]["escalation_reason"] and state["corrected_balances"] == []


async def test_ai_is_not_asked_when_the_amounts_change_during_the_wait(clock, bus):
    engine, tx = make_case(clock, "three_way_double_fee")
    truth = Decimal(engine.tx_index[tx]["true_amount"])
    asyncio.get_running_loop().call_later(0.1, set_amounts, engine, tx, {"stripe": truth, "bank": truth})
    ai = PretendAI()
    state = await run_case(engine, clock, bus, ai, quiet=0.5)
    assert ai.seen == [] and state["batch_outcomes"][0]["outcome"] == "verified"


async def test_refused_suggestion_goes_back_to_the_ai_with_the_problems(clock, bus):
    engine, tx = make_case(clock, "three_way_refund_not_booked")
    good = right_answer(engine, tx, "three_way_refund_not_booked")
    invented = {**good, "explanations": [{**good["explanations"][0], "amount": "1.23"}, good["explanations"][1]]}
    ai = PretendAI(*READ_ALL, call("suggest_fix", **invented), call("suggest_fix", **good))
    state = await run_case(engine, clock, bus, ai)
    assert state["batch_outcomes"][0]["outcome"] == "verified"
    refusal = json.loads(ai.seen[-1]["content"])
    assert refusal["accepted"] is False and any("does not mention 1.23" in p for p in refusal["problems"])


@pytest.mark.parametrize("failure", [AIUnavailable("Groq's request limit was reached"), None])
async def test_a_person_takes_over_when_the_ai_fails(clock, bus, failure):
    engine, tx = make_case(clock, "three_way_double_fee")
    replies = [failure] if failure else [{"content": "I think it is fine."}] * 8
    state = await run_case(engine, clock, bus, PretendAI(*replies))
    assert state["batch_outcomes"][0]["outcome"] == "escalated" and state["corrected_balances"] == []
    assert state["metrics"]["ai_cases"] == {"failed": 1}


async def test_fix_survives_a_ledger_that_first_refuses_the_posting(clock, bus):
    engine, tx = make_case(clock, "three_way_double_fee", reject_rate=1.0)
    solve = [*READ_ALL, call("suggest_fix", **right_answer(engine, tx, "three_way_double_fee"))]
    state = await run_case(engine, clock, bus, PretendAI(*solve, *solve))
    assert state["batch_outcomes"][0]["outcome"] == "verified"
    assert set(amounts_of(engine, tx).values()) == {Decimal(engine.tx_index[tx]["true_amount"])}


@pytest.mark.parametrize("variant", CAUSES[:3])
def test_check_refuses_trusting_the_wrong_record(clock, variant):
    engine, tx = make_case(clock, variant)
    amounts = amounts_of(engine, tx)
    notes = {n["note_id"]: Note(n["source"], n["text"]) for n in engine.notes[tx]}
    good = right_answer(engine, tx, variant)
    assert check_suggestion(Suggestion(**good), amounts, notes) == []
    assert any("was not read" in p for p in check_suggestion(Suggestion(**good), amounts, {}))
    for record in set(amounts) - {good["trusted_record"]}:
        wrong = {**good, "trusted_record": record, "correct_amount": str(amounts[record])}
        assert check_suggestion(Suggestion(**wrong), amounts, notes)


def test_check_wants_the_note_from_whoever_made_the_mistake():
    amounts = {"internal": Decimal("100.00"), "stripe": Decimal("90.00"), "bank": Decimal("100.00")}
    fee = {"wrong_record": "stripe", "cause": "fee_taken_twice", "amount": "10.00", "note_id": "N1"}
    suggestion = Suggestion(trusted_record="internal", correct_amount="100.00", reason="x", explanations=[fee])
    assert check_suggestion(suggestion, amounts, {"N1": Note("stripe", "Fee of 10.00 taken twice.")}) == []
    assert check_suggestion(suggestion, amounts, {"N1": Note("bank", "Charge of 10.00.")}) == ["fee_taken_twice needs a note from the stripe record, and N1 is not one"]


def test_ai_has_no_tool_that_changes_records():
    assert {t["function"]["name"] for t in TOOLS} == {"read_notes", "read_history", "read_fees", "suggest_fix", "ask_a_person"}


async def test_lookups_never_show_the_answer(clock):
    for variant in CAUSES:
        engine, tx = make_case(clock, variant)
        async with FinancialMCPClient.in_memory(create_server(engine)) as client:
            detective = AIDetective(PretendAI(), client, AgreeingChecker())
            merchant = engine.tx_index[tx]["merchant_code"]
            shown = [await detective._look_up("read_notes", {"record": s.value}, tx, merchant, {}) for s in Stream]
            shown += [await detective._look_up(n, {}, tx, merchant, {}) for n in ("read_history", "read_fees")]
        text = json.dumps(shown)
        for leak in ("true_amount", "expected_net", "scenario", "three_way", "variant"):
            assert leak not in text


def test_graph_only_has_the_ai_step_when_an_ai_is_connected(clock):
    engine = LedgerSimulationEngine(SimulationConfig(seed=1), clock=clock)
    client = FinancialMCPClient.in_memory(create_server(engine))
    without = ReconciliationOrchestrator(client, None, None)
    with_ai = ReconciliationOrchestrator(client, None, None, detective=AIDetective(PretendAI(), client, AgreeingChecker()))
    assert "ask_ai" not in describe_graph(without.graph) and "ask_ai" in describe_graph(with_ai.graph)


# --------------------------------------------------------------------------- #
# Groq connection, against a pretend Groq
# --------------------------------------------------------------------------- #
def groq(handler, **options):
    return GroqChat("secret-test-key", transport=httpx.MockTransport(handler), **options)


async def test_groq_request_and_answer():
    sent = {}

    def handler(request):
        sent.update(json.loads(request.content), auth=request.headers["authorization"], url=str(request.url))
        return httpx.Response(200, json={"choices": [{"message": call("read_fees")}]})

    message = await groq(handler).chat([{"role": "user", "content": "hi"}], TOOLS)
    assert message["tool_calls"][0]["function"]["name"] == "read_fees"
    assert sent["model"] == "openai/gpt-oss-120b" and sent["auth"] == "Bearer secret-test-key"
    assert sent["url"].startswith("https://api.groq.com/") and len(sent["tools"]) == 5


async def test_groq_waits_once_when_told_to_slow_down():
    answers = [httpx.Response(429, headers={"retry-after": "0"}), httpx.Response(200, json={"choices": [{"message": {"content": "ok"}}]})]
    chat = groq(lambda request: answers.pop(0))
    assert (await chat.chat([], []))["content"] == "ok" and chat.requests == 2


async def test_groq_waits_out_the_minute_limit_but_not_the_daily_one(monkeypatch):
    slept = []

    async def pretend_sleep(seconds):
        slept.append(seconds)

    monkeypatch.setattr("mesh.ai_detective.asyncio.sleep", pretend_sleep)

    def limited(*waits):
        answers = [httpx.Response(429, headers={"retry-after": str(w)}) for w in waits]
        answers.append(httpx.Response(200, json={"choices": [{"message": {"content": "ok"}}]}))
        return groq(lambda request: answers.pop(0))

    assert (await limited(38, 5).chat([], []))["content"] == "ok" and slept == [38, 5]
    for waits in ((3600,), (38, 38), (1, 1, 1, 1)):  # the daily limit, over a minute in all, never clearing
        with pytest.raises(AIUnavailable, match="limit was reached"):
            await limited(*waits).chat([], [])
    assert 3600 not in slept


async def test_groq_tries_again_after_a_broken_tool_request():
    answers = [httpx.Response(400, json={"error": {"code": "tool_use_failed"}}), httpx.Response(200, json={"choices": [{"message": {"content": "ok"}}]})]
    assert (await groq(lambda request: answers.pop(0)).chat([], []))["content"] == "ok"


@pytest.mark.parametrize(
    "response, words",
    [
        (httpx.Response(401), "did not accept the key"),
        (httpx.Response(429, headers={"retry-after": "3600"}), "limit was reached"),
        (httpx.Response(500, text="secret-test-key"), "error 500"),
        (httpx.Response(200, json={}), "could not be read"),
    ],
)
async def test_groq_problems_become_one_clear_error_without_the_key(response, words):
    with pytest.raises(AIUnavailable, match=words) as caught:
        await groq(lambda request: response).chat([], [])
    assert "secret-test-key" not in str(caught.value)


async def test_own_request_limit_stops_before_calling_groq():
    chat = groq(lambda request: httpx.Response(200, json={"choices": [{"message": {"content": "ok"}}]}), max_requests=1)
    await chat.chat([], [])
    with pytest.raises(AIUnavailable, match="limit of 1"):
        await chat.chat([], [])
