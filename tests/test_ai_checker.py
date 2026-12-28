"""The second AI that checks what notes say, tested with a pretend AI. For the real one, see tricky_notes.py."""
from __future__ import annotations

import json

import pytest

from mesh.ai_checker import CLAIMS, NoteChecker
from mesh.ai_detective import CAUSE_RULES, AIUnavailable, Explanation, Note
from tests.test_ai_detective import READ_ALL, PretendAI, amounts_of, call, make_case, right_answer, run_case

pytestmark = pytest.mark.anyio

NOTES = {"N1": Note("internal", "Sent the customer $10.00 for the broken mug."), "N2": Note("bank", "We kept 5.00 USD for handling.")}
REFUND = Explanation(wrong_record="internal", cause="refund_not_recorded", amount="10.00", note_id="N1")
CHARGE = Explanation(wrong_record="bank", cause="bank_charge", amount="5.00", note_id="N2")


def answer(*verdicts):
    return call("give_verdicts", verdicts=[{"claim": n, "quote": quote, "verdict": verdict, "why": "Because."} for n, (verdict, quote) in enumerate(verdicts, 1)])


GOOD = answer(("yes", "Sent the customer $10.00"), ("yes", "kept 5.00 USD"))


async def test_yes_needs_a_yes_for_every_note():
    assert (await NoteChecker(PretendAI(GOOD)).check([REFUND, CHARGE], NOTES)).answer == "yes"
    for other, expected in (("no", "no"), ("not_sure", "not_sure")):
        result = await NoteChecker(PretendAI(answer(("yes", "Sent the customer $10.00"), (other, "handling")))).check([REFUND, CHARGE], NOTES)
        assert result.answer == expected


@pytest.mark.parametrize(
    "bad",
    [
        answer(("yes", "Refunded the customer $10.00"), ("yes", "kept 5.00 USD")),  # words that are not in the note
        answer(("yes", ""), ("yes", "kept 5.00 USD")),
        answer(("yes", "$10.00"), ("yes", "kept 5.00 USD")),  # only the amount proves nothing
        answer(("yes", "Sent the customer"), ("yes", "kept 5.00 USD")),  # no amount
        answer(("yes", "Sent the customer $10.00")),  # one claim forgotten
        answer(("maybe", "Sent the customer $10.00"), ("yes", "kept 5.00 USD")),
        call("something_else"),
        {"content": "Looks fine to me."},
    ],
)
async def test_bad_answer_gets_one_more_try_and_then_a_person(bad):
    assert (await NoteChecker(PretendAI(bad, GOOD)).check([REFUND, CHARGE], NOTES)).answer == "yes"
    assert (await NoteChecker(PretendAI(bad, bad)).check([REFUND, CHARGE], NOTES)).answer == "not_sure"


async def test_small_typing_differences_in_the_copied_words_are_fine():
    notes = {"N1": Note("internal", "Didn't  charge - gave back $10.00")}
    result = await NoteChecker(PretendAI(answer(("yes", "Didn\u2019t charge \u2013 gave\u00a0back $10.00")))).check([REFUND], notes)
    assert result.answer == "yes"


async def test_checker_is_not_told_the_sums_or_the_detectives_reasons():
    ai = PretendAI(GOOD)
    await NoteChecker(ai).check([REFUND, CHARGE], NOTES)
    claims = json.loads(ai.seen[1]["content"])
    assert [set(c) for c in claims] == [{"claim", "note_written_by", "note", "says"}] * 2
    assert claims[0]["note"] == NOTES["N1"].text and "10.00" in claims[0]["says"]


def test_every_cause_has_a_claim():
    assert set(CLAIMS) == set(CAUSE_RULES)


# --- inside a whole case ---------------------------------------------------- #
def quotes(engine, tx, good, verdict="yes"):
    texts = {n["note_id"]: n["text"] for n in engine.notes[tx]}
    return answer(*[(verdict, texts[e["note_id"]]) for e in good["explanations"]])


async def test_yes_lets_the_fix_through(clock, bus):
    engine, tx = make_case(clock, "three_way_refund_not_booked")
    good = right_answer(engine, tx, "three_way_refund_not_booked")
    state = await run_case(engine, clock, bus, PretendAI(*READ_ALL, call("suggest_fix", **good)), NoteChecker(PretendAI(quotes(engine, tx, good))))
    assert state["batch_outcomes"][0]["outcome"] == "verified"
    assert any("CHECKER says yes" in e["message"] for e in bus.recent(200) if e["type"] == "ai_step")


async def test_no_goes_back_to_the_detective_who_may_try_again(clock, bus):
    engine, tx = make_case(clock, "three_way_refund_not_booked")
    good = right_answer(engine, tx, "three_way_refund_not_booked")
    detective = PretendAI(*READ_ALL, call("suggest_fix", **good), call("ask_a_person", reason="The checker was right."))
    state = await run_case(engine, clock, bus, detective, NoteChecker(PretendAI(quotes(engine, tx, good, "no"))))
    refusal = json.loads(detective.seen[-1]["content"])
    assert refusal["accepted"] is False and any("does not say" in p for p in refusal["problems"])
    assert state["batch_outcomes"][0]["outcome"] == "escalated"


@pytest.mark.parametrize("trouble, counted", [("not_sure", "unsure"), (AIUnavailable("could not reach Groq"), "failed")])
async def test_no_clear_yes_means_nothing_is_changed(clock, bus, trouble, counted):
    engine, tx = make_case(clock, "three_way_double_fee")
    good, before = right_answer(engine, tx, "three_way_double_fee"), amounts_of(engine, tx)
    reply = trouble if isinstance(trouble, Exception) else quotes(engine, tx, good, trouble)
    state = await run_case(engine, clock, bus, PretendAI(*READ_ALL, call("suggest_fix", **good)), NoteChecker(PretendAI(reply)))
    assert state["batch_outcomes"][0]["outcome"] == "escalated" and state["metrics"]["ai_cases"] == {counted: 1}
    assert amounts_of(engine, tx) == before and state["corrected_balances"] == []
