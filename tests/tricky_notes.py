"""30 tricky notes for the real checker AI. Uses about 30 Groq requests, so pytest does not run it.

    python -m tests.tricky_notes              # all of them
    python -m tests.tricky_notes --only 7 11  # just these

The checker's instructions were improved after a first run on notes 1-20 (it got 17 right).
Notes 21-30 were written after that, so they are the fairer test.

Each note is scored twice: by the old way (look for certain words) and by the checker.
"not_sure" is the right answer when a careful person could not tell either.
"""
from __future__ import annotations

import argparse
import asyncio
import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from mesh.ai_checker import NoteChecker  # noqa: E402
from mesh.ai_detective import DEFAULT_MODEL, AIUnavailable, Explanation, GroqChat, Note  # noqa: E402
from run import groq_key  # noqa: E402

REFUND, HIGH, LOW, BANK, TWICE = "refund_not_recorded", "typed_too_high", "typed_too_low", "bank_charge", "fee_taken_twice"

# (who wrote the note, the note, what the detective claims it says, the right answer). The amount is always 10.00.
NOTES = [
    ("internal", "Sent the customer $10.00 for the broken mug.", REFUND, "yes"),
    ("internal", "Put 10.00 USD back on her card because the parcel came late. Order not changed yet.", REFUND, "yes"),
    ("internal", "Card refund failed, so we paid the $10.00 back by bank transfer.", REFUND, "yes"),
    ("internal", "No refund given, customer asked for $10.00.", REFUND, "no"),
    ("internal", "Refund of $10.00 was cancelled, customer kept the item.", REFUND, "no"),
    ("internal", "Customer wants a $10.00 refund. Waiting for the manager to decide.", REFUND, "no"),
    ("internal", "Will refund $10.00 next week if the item comes back.", REFUND, "no"),
    ("internal", "Refunded $10.00 and already took it off the order total.", REFUND, "no"),
    ("internal", "$10.00 refund?? check with Sam", REFUND, "not_sure"),
    ("bank", "Handling charge of $10.00 taken from this incoming payment.", REFUND, "no"),
    ("stripe", "Known issue: the $10.00 fee was taken twice on this payment. The extra one will be returned.", REFUND, "no"),
    ("internal", "Item arrived damaged. Agreed to refund $10.00 by card, still need to fix the order amount.", HIGH, "no"),
    ("internal", "Oops, I put this order in for $10.00 more than the real price.", HIGH, "yes"),
    ("internal", "Typed the total $10.00 too low at first, but fixed it straight away.", LOW, "no"),
    ("internal", "My mistake, the order says $10.00 less than what the customer agreed to pay.", LOW, "yes"),
    ("bank", "We took out $10.00 for handling before paying this in.", BANK, "yes"),
    ("bank", "The usual $10.00 charge was waived for this payment.", BANK, "no"),
    ("bank", "Charge of $10.00 taken by mistake, given back the same day.", BANK, "no"),
    ("stripe", "The $10.00 fee went through on Monday and then again on Tuesday for the same payment.", TWICE, "yes"),
    ("stripe", "Merchant asked if the $10.00 fee was taken twice. We checked: it was taken once.", TWICE, "no"),
    # Written after the first run.
    ("stripe", "Extra $10.00 fee on this payment will be credited to the merchant.", REFUND, "no"),
    ("internal", "If the courier confirms the damage, customer gets $10.00 back.", REFUND, "no"),
    ("internal", "Told the customer she gets $10.00 off as a sorry, sent it this morning. Order still shows the old total.", REFUND, "yes"),
    ("internal", "Customer sent us $10.00 extra as a tip.", REFUND, "no"),
    ("bank", "Outgoing payment of $10.00 to the buyer for the returned item.", REFUND, "yes"),
    ("bank", "Refund of $10.00 to customer bounced, money is back with the shop.", REFUND, "no"),
    ("internal", "Entered shipping of $10.00 on this order even though it was free.", HIGH, "yes"),
    ("internal", "Gave the customer $10.00 discount before they paid, all correct.", LOW, "no"),
    ("bank", "Our fee for this payment is $10.00, billed separately at the end of the month.", BANK, "no"),
    ("stripe", "Duplicate fee: $10.00 charged two times, the second one was already reversed.", TWICE, "no"),
]

OLD_WORDS = {
    REFUND: r"refund|gave back|money back",
    HIGH: r"(typed|keyed|typo|entered).*(too high|higher)",
    LOW: r"(typed|keyed|typo|entered).*(too low|lower)",
    BANK: r"charge|kept|deduct",
    TWICE: r"twice|two times|double",
}


async def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--model", default=DEFAULT_MODEL)
    parser.add_argument("--wait", type=float, default=6.5, help="Seconds between notes, for Groq's limit per minute.")
    parser.add_argument("--only", type=int, nargs="*", help="Run only these note numbers.")
    args = parser.parse_args()
    chosen = [(n, note) for n, note in enumerate(NOTES, 1) if not args.only or n in args.only]
    key = groq_key()
    if not key:
        print("No Groq key found in .env")
        return 1
    chat = GroqChat(key, model=args.model, max_requests=60)
    checker = NoteChecker(chat)
    score = {"words": 0, "checker": 0}
    let_through = {"words": 0, "checker": 0}
    done = 0
    for number, (source, text, cause, right) in chosen:
        if done:
            await asyncio.sleep(args.wait)
        item = Explanation(wrong_record=source, cause=cause, amount="10.00", note_id="N1")
        words = "yes" if re.search(OLD_WORDS[cause], text, re.I | re.S) else "no"
        try:
            result = await checker.check([item], {"N1": Note(source, text)})
        except AIUnavailable as exc:
            print(f"Stopped at note {number}: {exc}")
            break
        done += 1
        for name, answer in (("words", words), ("checker", result.answer)):
            score[name] += answer == right
            let_through[name] += answer == "yes" and right != "yes"
        print(f"{number:2} {'ok   ' if result.answer == right else 'WRONG'} right={right:8} checker={result.answer:8} words={words:3} {cause} | {result.messages[0]}", flush=True)
    print(f"\nRight answers out of {done}: checker {score['checker']}, word list {score['words']}")
    print(f"Wrong claims let through: checker {let_through['checker']}, word list {let_through['words']}")
    print(f"Groq requests used: {chat.requests}")
    return 0 if done == len(chosen) else 1


if __name__ == "__main__":
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    raise SystemExit(asyncio.run(main()))
