"""Multi-source transaction stream simulation engine.

Simulates the three independent ledgers of an e-commerce platform:

* Internal Order Database      (order management system of record)
* Stripe Payment Gateway       (webhook events from the payment processor)
* Bank Clearing Ledger         (settlement bank clearing entries)

Every ledger is an append-only *change feed*: each insert or amendment bumps a
per-stream sequence number so consumers (the MCP tools / anomaly detector) can
poll incrementally.  Deliberate discrepancies are injected at random intervals
through eight scenarios (omitted FX conversion fees, amount variances, stale
statuses, delayed or dropped entries, duplicate webhooks, clock skew and
misrouted merchant codes).  The engine also accepts programmatic adjustment
entries from the settlement node and keeps an agent-queryable history log.
"""
from __future__ import annotations

import asyncio
import bisect
import heapq
import itertools
import logging
import random
import time
from collections import Counter
from dataclasses import dataclass, field
from decimal import Decimal
from enum import Enum
from typing import Any, Callable

from app.models import (
    ENTRY_PREFIX,
    RECONCILING_ENTRY_STATUS,
    STREAM_ORDER,
    ZERO,
    AdjustmentEntry,
    MerchantProfile,
    Stream,
    as_stream,
    money,
    money_str,
    parse_iso,
    utc_iso,
)

log = logging.getLogger("mesh.ledgers")

EventSink = Callable[[str, dict[str, Any], str, str], None]


# --------------------------------------------------------------------------- #
# Discrepancy injection scenarios
# --------------------------------------------------------------------------- #
class InjectionScenario(str, Enum):
    MISSING_FX_FEE = "MISSING_FX_FEE"
    AMOUNT_MISMATCH = "AMOUNT_MISMATCH"
    STATUS_MISMATCH = "STATUS_MISMATCH"
    DELAYED_ENTRY = "DELAYED_ENTRY"
    MISSING_ENTRY = "MISSING_ENTRY"
    DUPLICATE_ENTRY = "DUPLICATE_ENTRY"
    SEQUENCE_ANOMALY = "SEQUENCE_ANOMALY"
    MERCHANT_CODE_MISMATCH = "MERCHANT_CODE_MISMATCH"
    THREE_WAY_CONFLICT = "THREE_WAY_CONFLICT"


SCENARIO_DESCRIPTIONS: dict[str, str] = {
    "MISSING_FX_FEE": "Cross-border order booked without the FX conversion fee; order ledger net is too high",
    "AMOUNT_MISMATCH": "Net amount variance (order-ledger variance, short bank settlement or three-way conflict)",
    "STATUS_MISMATCH": "Stale payment state (capture confirmation lost or refund not propagated)",
    "DELAYED_ENTRY": "Bank clearing entry arrives well beyond the settlement SLA",
    "MISSING_ENTRY": "Gateway webhook dropped; no Stripe event ever arrives",
    "DUPLICATE_ENTRY": "Gateway webhook redelivered (idempotency replay) producing a duplicate event",
    "SEQUENCE_ANOMALY": "Bank clearing timestamp precedes the gateway capture (clock skew)",
    "MERCHANT_CODE_MISMATCH": "Bank payout descriptor routed to the wrong merchant code",
    "THREE_WAY_CONFLICT": "All three amounts differ; only the written notes can explain why (on demand, not in the random mix)",
}

DEFAULT_SCENARIO_WEIGHTS: dict[str, float] = {
    "MISSING_FX_FEE": 3.0,
    "AMOUNT_MISMATCH": 3.0,
    "STATUS_MISMATCH": 2.0,
    "DELAYED_ENTRY": 2.0,
    "MISSING_ENTRY": 1.5,
    "DUPLICATE_ENTRY": 1.5,
    "SEQUENCE_ANOMALY": 1.0,
    "MERCHANT_CODE_MISMATCH": 1.0,
}


class AdjustmentRejected(RuntimeError):
    """Transient rejection by a ledger (posting lock contention)."""


class UnknownTransaction(KeyError):
    """The transaction id is not known to any ledger."""


def default_merchants() -> list[MerchantProfile]:
    rows = [
        ("MER-US-0142", "Northwind Outfitters", "US", "2.9", "0.30", "1.5", "standard"),
        ("MER-EU-2210", "Alpenhaus Living", "EU", "2.5", "0.25", "2.0", "standard"),
        ("MER-UK-0871", "Thames & Co. Books", "UK", "2.7", "0.20", "1.8", "low"),
        ("MER-APAC-3305", "Kaito Electronics", "APAC", "3.4", "0.30", "2.2", "elevated"),
        ("MER-LATAM-4410", "Andes Coffee Roasters", "LATAM", "3.9", "0.30", "2.5", "elevated"),
        ("MER-US-5527", "Blue Harbor Fitness", "US", "2.9", "0.30", "1.5", "standard"),
        ("MER-CA-6613", "Maple Grove Home", "CA", "2.8", "0.30", "1.2", "low"),
        ("MER-IN-7790", "Saffron Street Foods", "IN", "3.2", "0.20", "2.0", "standard"),
    ]
    return [
        MerchantProfile(
            merchant_code=code,
            name=name,
            region=region,
            processing_pct=Decimal(pct),
            fixed_fee=Decimal(fixed),
            fx_pct=Decimal(fx),
            risk_tier=tier,
        )
        for code, name, region, pct, fixed, fx, tier in rows
    ]


# --------------------------------------------------------------------------- #
# Ledger storage
# --------------------------------------------------------------------------- #
@dataclass
class LedgerRecord:
    entry_id: str
    transaction_id: str
    stream: Stream
    amount: Decimal
    currency: str
    epoch: float
    merchant_code: str
    status: str
    sequence_no: int = 0
    origin: str = "native"  # native | reconciliation_adjustment
    version: int = 1
    effective_epoch: float | None = None
    metadata: dict[str, Any] = field(default_factory=dict)
    acknowledged: list[str] = field(default_factory=list)
    adjustments: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "entry_id": self.entry_id,
            "transaction_id": self.transaction_id,
            "stream": self.stream.value,
            "sequence_no": self.sequence_no,
            "amount": money_str(self.amount),
            "currency": self.currency,
            "timestamp": utc_iso(self.epoch),
            "epoch": round(self.epoch, 3),
            "effective_timestamp": utc_iso(self.effective_epoch),
            "effective_epoch": round(self.effective_epoch, 3) if self.effective_epoch is not None else None,
            "merchant_code": self.merchant_code,
            "status": self.status,
            "origin": self.origin,
            "version": self.version,
            "metadata": dict(self.metadata),
            "acknowledged": list(self.acknowledged),
            "adjustments": list(self.adjustments),
        }


class LedgerStream:
    """One ledger held as an append-only change feed."""

    def __init__(self, stream: Stream):
        self.stream = stream
        self.entries: dict[str, LedgerRecord] = {}
        self.by_tx: dict[str, list[str]] = {}
        self._seq = 0
        self._change_seqs: list[int] = []
        self._change_ids: list[str] = []

    @property
    def watermark(self) -> int:
        return self._seq

    def _bump(self, record: LedgerRecord) -> None:
        self._seq += 1
        record.sequence_no = self._seq
        self._change_seqs.append(self._seq)
        self._change_ids.append(record.entry_id)

    def insert(self, record: LedgerRecord) -> None:
        self.entries[record.entry_id] = record
        self.by_tx.setdefault(record.transaction_id, []).append(record.entry_id)
        self._bump(record)

    def touch(self, record: LedgerRecord) -> None:
        record.version += 1
        self._bump(record)

    def records_for(self, transaction_id: str) -> list[LedgerRecord]:
        return [self.entries[i] for i in self.by_tx.get(transaction_id, []) if i in self.entries]

    def fetch_changes(self, since_sequence: int, limit: int) -> tuple[list[LedgerRecord], int, bool]:
        """Return records changed after `since_sequence` (latest state, deduplicated)."""
        pos = bisect.bisect_right(self._change_seqs, since_sequence)
        total = len(self._change_seqs)
        out: list[LedgerRecord] = []
        seen: set[str] = set()
        next_seq = since_sequence
        while pos < total:
            seq = self._change_seqs[pos]
            entry_id = self._change_ids[pos]
            rec = self.entries.get(entry_id)
            if rec is not None and entry_id not in seen:
                if len(out) >= limit:
                    break
                seen.add(entry_id)
                out.append(rec)
            next_seq = seq
            pos += 1
        return out, next_seq, pos < total

    def remove_transaction(self, transaction_id: str) -> None:
        for entry_id in self.by_tx.pop(transaction_id, []):
            self.entries.pop(entry_id, None)

    def compact_feed(self) -> None:
        keep = [(s, i) for s, i in zip(self._change_seqs, self._change_ids) if i in self.entries]
        self._change_seqs = [s for s, _ in keep]
        self._change_ids = [i for _, i in keep]


# --------------------------------------------------------------------------- #
# Simulation configuration
# --------------------------------------------------------------------------- #
@dataclass
class SimulationConfig:
    seed: int | None = None
    discrepancy_rate: float = 0.30
    tick_interval: float = 1.5
    pump_interval: float = 0.2
    cross_border_rate: float = 0.35
    stripe_delay: tuple[float, float] = (0.2, 1.2)
    bank_delay: tuple[float, float] = (0.4, 2.6)
    delayed_bank_entry: tuple[float, float] = (12.0, 22.0)
    duplicate_delay: tuple[float, float] = (0.3, 1.2)
    adjustment_reject_rate: float = 0.06
    max_transactions: int = 1500
    currency: str = "USD"
    scenario_weights: dict[str, float] = field(default_factory=lambda: dict(DEFAULT_SCENARIO_WEIGHTS))


@dataclass
class _TransactionPlan:
    internal_amount: Decimal
    stripe_amount: Decimal
    bank_amount: Decimal
    internal_fx_fee: Decimal
    stripe_merchant: str
    bank_merchant: str
    stripe_delay: float
    bank_delay: float
    internal_status: str = "captured"
    stripe_status: str = "succeeded"
    bank_status: str = "settled"
    stripe_event_type: str = "charge.succeeded"
    stripe_missing: bool = False
    stripe_duplicate: bool = False
    bank_epoch_offset: float = 0.0
    notes: list[tuple[Stream, str]] = field(default_factory=list)
    true_amount: Decimal | None = None  # test answer key; None = the notes cannot explain it


# --------------------------------------------------------------------------- #
# Engine
# --------------------------------------------------------------------------- #
class LedgerSimulationEngine:
    """Generates correlated transactions across three ledgers with controlled drift."""

    def __init__(
        self,
        config: SimulationConfig | None = None,
        *,
        clock: Callable[[], float] = time.time,
        on_event: EventSink | None = None,
        merchants: list[MerchantProfile] | None = None,
    ):
        self.config = config or SimulationConfig()
        self.rng = random.Random(self.config.seed)
        self.clock = clock
        self.on_event = on_event
        self._merchant_list = list(merchants or default_merchants())
        self.merchants: dict[str, MerchantProfile] = {m.merchant_code: m for m in self._merchant_list}
        self.streams: dict[Stream, LedgerStream] = {s: LedgerStream(s) for s in STREAM_ORDER}
        self.history: dict[str, list[dict[str, Any]]] = {}
        self.notes: dict[str, list[dict[str, Any]]] = {}
        self.tx_index: dict[str, dict[str, Any]] = {}
        self.tx_order: list[str] = []
        self.adjustments: dict[str, AdjustmentEntry] = {}
        self._scheduled: list[tuple[float, int, Stream, LedgerRecord]] = []
        self._counter = itertools.count()
        self._rejected_once: set[tuple[str, str]] = set()
        self.paused = False
        self.tick_interval = self.config.tick_interval
        self.started_at = self.clock()
        self.stats: Counter[str] = Counter()
        self.scenario_counts: Counter[str] = Counter()

    # ------------------------------------------------------------------ utils
    def _new_id(self, prefix: str) -> str:
        return f"{prefix}-{self.rng.getrandbits(32):08X}"

    def _emit(self, event_type: str, payload: dict[str, Any], level: str = "info", message: str = "") -> None:
        if self.on_event is None:
            return
        try:
            self.on_event(event_type, payload, level, message)
        except Exception:  # pragma: no cover - defensive
            log.exception("event sink failed for %s", event_type)

    def _log_history(
        self,
        transaction_id: str,
        stream: Stream | None,
        event: str,
        epoch: float,
        details: dict[str, Any],
        record_epoch: float | None = None,
    ) -> dict[str, Any]:
        entry = {
            "event_id": self._new_id("HIS"),
            "transaction_id": transaction_id,
            "stream": stream.value if stream else None,
            "event": event,
            "epoch": round(epoch, 3),
            "timestamp": utc_iso(epoch),
            "details": details,
        }
        if record_epoch is not None:
            entry["record_timestamp"] = utc_iso(record_epoch)
        self.history.setdefault(transaction_id, []).append(entry)
        return entry

    def _schedule(self, deliver_at: float, stream: Stream, record: LedgerRecord) -> None:
        heapq.heappush(self._scheduled, (deliver_at, next(self._counter), stream, record))

    def _pick_scenario(self) -> InjectionScenario:
        names = list(self.config.scenario_weights.keys())
        weights = [max(0.0, float(self.config.scenario_weights[n])) for n in names]
        if not names or sum(weights) <= 0:
            return InjectionScenario.AMOUNT_MISMATCH
        return InjectionScenario(self.rng.choices(names, weights=weights, k=1)[0])

    # ------------------------------------------------------------- generation
    def generate_transaction(
        self,
        *,
        scenario: InjectionScenario | str | None = None,
        now: float | None = None,
    ) -> dict[str, Any]:
        """Create one order and schedule its gateway and bank counterparts."""
        now = self.clock() if now is None else now
        rng = self.rng
        merchant = rng.choice(self._merchant_list)
        band = rng.random()
        if band < 0.55:
            gross = money(rng.uniform(8, 120))
        elif band < 0.90:
            gross = money(rng.uniform(60, 700))
        else:
            gross = money(rng.uniform(400, 2600))
        cross_border = rng.random() < self.config.cross_border_rate
        if scenario is None and rng.random() < self.config.discrepancy_rate:
            scenario = self._pick_scenario()
        if scenario is None:
            scenario_enum = None
        elif isinstance(scenario, InjectionScenario):
            scenario_enum = scenario
        else:
            scenario_enum = InjectionScenario(str(scenario).strip().upper())
        if scenario_enum is InjectionScenario.MISSING_FX_FEE:
            cross_border = True

        processing_fee = merchant.processing_fee(gross)
        fx_fee = merchant.fx_fee(gross, cross_border)
        net = money(gross - processing_fee - fx_fee)
        tx_id = self._new_id("TXN")
        plan = _TransactionPlan(
            internal_amount=net,
            stripe_amount=net,
            bank_amount=net,
            internal_fx_fee=fx_fee,
            stripe_merchant=merchant.merchant_code,
            bank_merchant=merchant.merchant_code,
            stripe_delay=rng.uniform(*self.config.stripe_delay),
            bank_delay=rng.uniform(*self.config.bank_delay),
        )
        variant = self._apply_scenario(plan, scenario_enum, merchant, gross, processing_fee, net)

        channel = rng.choice(["web", "ios", "android", "pos"])
        order_ref = f"SO-{rng.randint(100000, 999999)}"
        charge_id = f"ch_{rng.getrandbits(48):012x}"
        payout_id = f"po_{rng.getrandbits(40):010x}"
        currency = self.config.currency

        internal = LedgerRecord(
            entry_id=self._new_id(ENTRY_PREFIX[Stream.INTERNAL]),
            transaction_id=tx_id,
            stream=Stream.INTERNAL,
            amount=plan.internal_amount,
            currency=currency,
            epoch=now,
            merchant_code=merchant.merchant_code,
            status=plan.internal_status,
            metadata={
                "order_ref": order_ref,
                "channel": channel,
                "gross_amount": money_str(gross),
                "processing_fee": money_str(processing_fee),
                "fx_fee": money_str(plan.internal_fx_fee),
                "cross_border": cross_border,
                "merchant_region": merchant.region,
            },
        )
        self.streams[Stream.INTERNAL].insert(internal)
        self._log_history(
            tx_id,
            Stream.INTERNAL,
            "order_created",
            now,
            {
                "order_ref": order_ref,
                "channel": channel,
                "gross_amount": money_str(gross),
                "processing_fee": money_str(processing_fee),
                "fx_fee": money_str(plan.internal_fx_fee),
                "net_amount": money_str(plan.internal_amount),
                "cross_border": cross_border,
                "merchant_code": merchant.merchant_code,
            },
        )
        self._log_history(
            tx_id,
            Stream.INTERNAL,
            "payment_captured" if plan.internal_status == "captured" else "payment_authorized",
            now,
            {"status": plan.internal_status, "amount": money_str(plan.internal_amount)},
        )

        stripe_epoch = now + plan.stripe_delay
        if not plan.stripe_missing:
            stripe_meta = {
                "event_type": plan.stripe_event_type,
                "charge_id": charge_id,
                "payout_id": payout_id,
                "gross_amount": money_str(gross),
                "processing_fee": money_str(processing_fee),
                "fx_fee": money_str(fx_fee),
                "net_amount": money_str(plan.stripe_amount),
                "cross_border": cross_border,
                "idempotency_replay": False,
            }
            stripe = LedgerRecord(
                entry_id=self._new_id(ENTRY_PREFIX[Stream.STRIPE]),
                transaction_id=tx_id,
                stream=Stream.STRIPE,
                amount=plan.stripe_amount,
                currency=currency,
                epoch=stripe_epoch,
                merchant_code=plan.stripe_merchant,
                status=plan.stripe_status,
                metadata=stripe_meta,
            )
            self._schedule(stripe_epoch, Stream.STRIPE, stripe)
            if plan.stripe_duplicate:
                dup_epoch = stripe_epoch + rng.uniform(*self.config.duplicate_delay)
                duplicate = LedgerRecord(
                    entry_id=self._new_id(ENTRY_PREFIX[Stream.STRIPE]),
                    transaction_id=tx_id,
                    stream=Stream.STRIPE,
                    amount=plan.stripe_amount,
                    currency=currency,
                    epoch=dup_epoch,
                    merchant_code=plan.stripe_merchant,
                    status=plan.stripe_status,
                    metadata={**stripe_meta, "idempotency_replay": True, "replay_of": stripe.entry_id},
                )
                self._schedule(dup_epoch, Stream.STRIPE, duplicate)

        bank_arrival = stripe_epoch + plan.bank_delay
        region = merchant.region
        clearing_channel = "ACH" if region in ("US", "CA") else "SEPA" if region == "EU" else "SWIFT"
        bank = LedgerRecord(
            entry_id=self._new_id(ENTRY_PREFIX[Stream.BANK]),
            transaction_id=tx_id,
            stream=Stream.BANK,
            amount=plan.bank_amount,
            currency=currency,
            epoch=bank_arrival + plan.bank_epoch_offset,
            merchant_code=plan.bank_merchant,
            status=plan.bank_status,
            metadata={
                "descriptor": f"STRIPE PAYOUT {merchant.name.upper()[:14]}",
                "payout_id": payout_id,
                "value_date": (utc_iso(bank_arrival) or "")[:10],
                "clearing_channel": clearing_channel,
            },
        )
        self._schedule(bank_arrival, Stream.BANK, bank)

        self.tx_index[tx_id] = {
            "transaction_id": tx_id,
            "merchant_code": merchant.merchant_code,
            "merchant_name": merchant.name,
            "created_epoch": round(now, 3),
            "created_at": utc_iso(now),
            "currency": currency,
            "gross_amount": money_str(gross),
            "expected_net": money_str(net),
            "cross_border": cross_border,
            "scenario": scenario_enum.value if scenario_enum else None,
            "variant": variant,
            "order_ref": order_ref,
            "true_amount": money_str(plan.true_amount) if plan.true_amount is not None else None,
        }
        self.notes[tx_id] = [
            {"note_id": f"N{i}", "source": source.value, "text": text} for i, (source, text) in enumerate(plan.notes, 1)
        ]
        self.tx_order.append(tx_id)
        self.stats["transactions"] += 1
        if scenario_enum is not None:
            self.scenario_counts[scenario_enum.value] += 1
            self.stats["discrepancies_injected"] += 1

        summary = {
            "transaction_id": tx_id,
            "merchant_code": merchant.merchant_code,
            "merchant_name": merchant.name,
            "order_ref": order_ref,
            "gross_amount": money_str(gross),
            "expected_net": money_str(net),
            "currency": currency,
            "cross_border": cross_border,
            "scenario": scenario_enum.value if scenario_enum else None,
            "variant": variant,
        }
        note = f" [scenario {scenario_enum.value}/{variant}]" if scenario_enum else ""
        self._emit(
            "transaction_created",
            summary,
            "debug",
            f"Order {order_ref} for {merchant.name}: gross {money_str(gross)} {currency}, expected net {money_str(net)}{note}",
        )
        if len(self.tx_order) > self.config.max_transactions:
            self._prune()
        return summary

    def _apply_scenario(
        self,
        plan: _TransactionPlan,
        scenario: InjectionScenario | None,
        merchant: MerchantProfile,
        gross: Decimal,
        processing_fee: Decimal,
        net: Decimal,
    ) -> str | None:
        rng = self.rng
        if scenario is None:
            return None
        if scenario is InjectionScenario.MISSING_FX_FEE:
            plan.internal_amount = money(gross - processing_fee)
            plan.internal_fx_fee = ZERO
            return "fx_fee_omitted_in_order_ledger"
        if scenario is InjectionScenario.AMOUNT_MISMATCH:
            variant = rng.choices(
                ["internal_variance", "bank_short_settlement", "three_way_conflict"],
                weights=[5, 3, 1.2],
                k=1,
            )[0]
            if variant == "internal_variance":
                bump = money(rng.uniform(2, 40)) if rng.random() < 0.6 else money(gross * Decimal("0.10"))
                plan.internal_amount = money(net + bump)
            elif variant == "bank_short_settlement":
                plan.bank_amount = money(net - money(rng.uniform(1, 25)))
            else:
                return self._apply_three_way(plan, net, processing_fee)
            return variant
        if scenario is InjectionScenario.THREE_WAY_CONFLICT:
            return self._apply_three_way(plan, net, processing_fee)
        if scenario is InjectionScenario.STATUS_MISMATCH:
            variant = rng.choices(["capture_confirmation_lost", "refund_not_propagated"], weights=[3, 2], k=1)[0]
            if variant == "capture_confirmation_lost":
                plan.internal_status = "authorized"
            else:
                plan.stripe_status = "refunded"
                plan.stripe_event_type = "charge.refunded"
                plan.bank_status = "returned"
            return variant
        if scenario is InjectionScenario.DELAYED_ENTRY:
            plan.bank_delay = rng.uniform(*self.config.delayed_bank_entry)
            return "bank_clearing_delayed"
        if scenario is InjectionScenario.MISSING_ENTRY:
            plan.stripe_missing = True
            return "gateway_webhook_dropped"
        if scenario is InjectionScenario.DUPLICATE_ENTRY:
            plan.stripe_duplicate = True
            return "gateway_webhook_redelivered"
        if scenario is InjectionScenario.SEQUENCE_ANOMALY:
            plan.bank_epoch_offset = -(plan.bank_delay + rng.uniform(2.0, 6.0))
            return "bank_clock_skew"
        if scenario is InjectionScenario.MERCHANT_CODE_MISMATCH:
            others = [m.merchant_code for m in self._merchant_list if m.merchant_code != merchant.merchant_code]
            plan.bank_merchant = rng.choice(others) if others else merchant.merchant_code
            return "payout_descriptor_misrouted"
        return None

    def _apply_three_way(self, plan: _TransactionPlan, net: Decimal, processing_fee: Decimal) -> str:
        """Make all three amounts differ for a real reason, and leave written notes about it.

        Which record is right changes with the cause, so "always trust Stripe" does not work.
        In the last cause the notes are no help and the honest answer is "I don't know".
        """
        rng = self.rng
        refund = money(net * Decimal(str(round(rng.uniform(0.10, 0.45), 3))))
        charge = max(Decimal("0.50"), money(net * Decimal(str(round(rng.uniform(0.03, 0.09), 3)))))
        cause = rng.choices(["refund_not_booked", "refund_by_bank", "double_fee", "no_clue"], weights=[4, 3, 3, 2], k=1)[0]
        bank_charge_note = rng.choice(
            [
                f"Handling charge of ${charge} taken from this incoming payment.",
                f"Paid in after deducting our {charge} USD processing charge.",
                f"Correspondent bank kept ${charge} on the way through.",
            ]
        )
        if cause == "refund_not_booked":  # Stripe is right
            truth = money(net - refund)
            plan.stripe_amount, plan.bank_amount = truth, money(truth - charge)
            plan.notes = [
                (
                    Stream.INTERNAL,
                    rng.choice(
                        [
                            f"Customer returned one item, gave back ${refund} through Stripe. Order total not changed yet.",
                            f"partial refund {refund} USD done in stripe - remember to update the order!!",
                            f"Item arrived damaged. Agreed to refund ${refund} by card, still need to fix the order amount.",
                        ]
                    ),
                ),
                (Stream.STRIPE, f"Partial refund of ${refund} completed."),
                (Stream.BANK, bank_charge_note),
            ]
        elif cause == "refund_by_bank":  # the bank is right
            truth = money(net - refund)
            typo = charge
            plan.internal_amount, plan.bank_amount = money(truth - typo), truth
            plan.notes = [
                (
                    Stream.INTERNAL,
                    rng.choice(
                        [
                            f"Refunded ${refund} by bank transfer, not in Stripe. Order updated, but I typed the new total ${typo} too low.",
                            f"card refund failed so sent {refund} USD from the bank instead. oops, order total keyed {typo} USD lower than it should be",
                        ]
                    ),
                ),
                (Stream.BANK, f"Transfer of ${refund} to customer, reference: refund."),
            ]
        elif cause == "double_fee":  # the shop is right
            truth = net
            if charge == processing_fee:
                charge = money(charge + Decimal("0.07"))
                bank_charge_note = f"Handling charge of ${charge} taken from this incoming payment."
            plan.stripe_amount, plan.bank_amount = money(net - processing_fee), money(net - charge)
            plan.notes = [
                (
                    Stream.STRIPE,
                    rng.choice(
                        [
                            f"Known issue: the ${processing_fee} fee was taken twice on this payment. The extra one will be returned.",
                            f"Support ticket: merchant charged the {processing_fee} USD fee two times by mistake.",
                        ]
                    ),
                ),
                (Stream.BANK, bank_charge_note),
            ]
        else:
            truth = None
            plan.internal_amount, plan.bank_amount = money(net + refund), money(net - charge)
            plan.notes = [
                (
                    Stream.INTERNAL,
                    rng.choice(["Customer asked for gift wrap.", "Customer asked if a $5.00 voucher still works. It had expired, not used."]),
                ),
                (Stream.BANK, "Standard payout, no remarks."),
            ]
        plan.true_amount = truth
        return f"three_way_{cause}"

    # --------------------------------------------------------------- delivery
    def pump(self, now: float | None = None) -> list[LedgerRecord]:
        """Deliver every scheduled gateway/bank entry whose time has come."""
        now = self.clock() if now is None else now
        delivered: list[LedgerRecord] = []
        while self._scheduled and self._scheduled[0][0] <= now:
            _, _, stream, record = heapq.heappop(self._scheduled)
            if record.transaction_id not in self.tx_index:
                continue  # pruned while in flight
            self._deliver(stream, record, now)
            delivered.append(record)
        return delivered

    def _deliver(self, stream: Stream, record: LedgerRecord, now: float) -> None:
        ledger = self.streams[stream]
        tx = record.transaction_id
        for existing in ledger.records_for(tx):
            if existing.origin == "reconciliation_adjustment" and existing.status != "voided":
                existing.status = "voided"
                existing.metadata["cleared_by"] = record.entry_id
                existing.metadata["cleared_at"] = utc_iso(now)
                ledger.touch(existing)
                self.stats["reconciling_items_cleared"] += 1
                self._log_history(
                    tx,
                    stream,
                    "reconciling_item_cleared",
                    now,
                    {"reconciling_entry_id": existing.entry_id, "cleared_by": record.entry_id},
                )
        ledger.insert(record)
        self.stats["entries_delivered"] += 1
        if stream is Stream.STRIPE:
            event = "webhook_redelivered" if record.metadata.get("idempotency_replay") else "webhook_received"
            keys = (
                "event_type",
                "charge_id",
                "payout_id",
                "gross_amount",
                "processing_fee",
                "fx_fee",
                "net_amount",
                "idempotency_replay",
                "replay_of",
            )
            details = {k: record.metadata.get(k) for k in keys if k in record.metadata}
        else:
            event = "clearing_entry_posted"
            details = {
                "amount": money_str(record.amount),
                "descriptor": record.metadata.get("descriptor"),
                "value_date": record.metadata.get("value_date"),
                "clearing_channel": record.metadata.get("clearing_channel"),
                "merchant_code": record.merchant_code,
            }
        details["status"] = record.status
        details["entry_id"] = record.entry_id
        self._log_history(tx, stream, event, now, details, record_epoch=record.epoch)
        self._emit(
            "entry_delivered",
            {
                "stream": stream.value,
                "transaction_id": tx,
                "entry_id": record.entry_id,
                "amount": money_str(record.amount),
                "currency": record.currency,
                "status": record.status,
                "merchant_code": record.merchant_code,
                "timestamp": utc_iso(record.epoch),
            },
            "debug",
            f"{stream.short} entry {record.entry_id} posted for {tx}: {money_str(record.amount)} {record.currency} ({record.status})",
        )

    # ------------------------------------------------------------ adjustments
    def _reference_record(self, transaction_id: str) -> LedgerRecord | None:
        for stream in (Stream.STRIPE, Stream.INTERNAL, Stream.BANK):
            live = [r for r in self.streams[stream].records_for(transaction_id) if r.status != "voided"]
            if live:
                live.sort(key=lambda r: (r.epoch, r.sequence_no))
                return live[0]
        return None

    def apply_adjustment(
        self,
        stream: Stream | str,
        transaction_id: str,
        *,
        reason: str,
        resolves_kind: str | None = None,
        amount: Any | None = None,
        status: str | None = None,
        merchant_code: str | None = None,
        effective_timestamp: str | None = None,
        void_entry_id: str | None = None,
        reference: str | None = None,
        actor: str = "settlement-node",
        now: float | None = None,
    ) -> dict[str, Any]:
        """Post a programmatic adjustment (amend / void / create reconciling entry)."""
        stream = as_stream(stream)
        now = self.clock() if now is None else now
        ledger = self.streams[stream]
        known = transaction_id in self.tx_index or any(
            self.streams[s].records_for(transaction_id) for s in STREAM_ORDER
        )
        if not known:
            raise UnknownTransaction(transaction_id)

        key = (transaction_id, stream.value)
        if (
            self.config.adjustment_reject_rate > 0
            and key not in self._rejected_once
            and self.rng.random() < self.config.adjustment_reject_rate
        ):
            self._rejected_once.add(key)
            self.stats["adjustments_rejected"] += 1
            self._log_history(
                transaction_id,
                stream,
                "adjustment_rejected",
                now,
                {"reason": reason, "error": "posting lock contention", "actor": actor},
            )
            self._emit(
                "adjustment_rejected",
                {"stream": stream.value, "transaction_id": transaction_id, "reason": reason},
                "warn",
                f"{stream.short} ledger rejected adjustment for {transaction_id}: posting lock contention (transient)",
            )
            raise AdjustmentRejected(
                f"{stream.label} rejected the posting for {transaction_id}: lock contention, retry the adjustment"
            )

        adjustment_id = self._new_id("ADJ")
        before: dict[str, Any] = {}
        if void_entry_id:
            rec = ledger.entries.get(void_entry_id)
            if rec is None or rec.transaction_id != transaction_id:
                raise ValueError(f"entry {void_entry_id} not found in {stream.label} for {transaction_id}")
            before = rec.to_dict()
            rec.status = "voided"
            rec.metadata["voided_by"] = adjustment_id
            rec.metadata["void_reason"] = reason
            if resolves_kind and resolves_kind not in rec.acknowledged:
                rec.acknowledged.append(resolves_kind)
            rec.adjustments.append(adjustment_id)
            ledger.touch(rec)
            action = "void"
        else:
            live = [r for r in ledger.records_for(transaction_id) if r.status != "voided"]
            live.sort(key=lambda r: (r.epoch, r.sequence_no))
            if live:
                rec = live[0]
                before = rec.to_dict()
                changed = False
                if amount is not None and money(amount) != rec.amount:
                    rec.metadata["amount_before_adjustment"] = money_str(rec.amount)
                    rec.amount = money(amount)
                    changed = True
                if status is not None and status != rec.status:
                    rec.metadata["status_before_adjustment"] = rec.status
                    rec.status = status
                    changed = True
                if merchant_code is not None and merchant_code != rec.merchant_code:
                    rec.metadata["merchant_code_before_adjustment"] = rec.merchant_code
                    rec.merchant_code = merchant_code
                    changed = True
                if effective_timestamp is not None:
                    rec.effective_epoch = parse_iso(effective_timestamp)
                    changed = True
                if resolves_kind and resolves_kind not in rec.acknowledged:
                    rec.acknowledged.append(resolves_kind)
                rec.adjustments.append(adjustment_id)
                rec.metadata["last_adjustment"] = adjustment_id
                ledger.touch(rec)
                action = "amend" if changed else "annotate"
            else:
                ref = self._reference_record(transaction_id)
                if amount is None:
                    if ref is None:
                        raise ValueError("amount is required to create a reconciling entry")
                    amount = ref.amount
                meta = self.tx_index.get(transaction_id, {})
                rec = LedgerRecord(
                    entry_id=self._new_id(ENTRY_PREFIX[stream]),
                    transaction_id=transaction_id,
                    stream=stream,
                    amount=money(amount),
                    currency=meta.get("currency") or (ref.currency if ref else self.config.currency),
                    epoch=now,
                    merchant_code=merchant_code or meta.get("merchant_code") or (ref.merchant_code if ref else "UNKNOWN"),
                    status=status or RECONCILING_ENTRY_STATUS[stream],
                    origin="reconciliation_adjustment",
                    metadata={
                        "reason": reason,
                        "reference": reference,
                        "reconciling_item": True,
                        "posted_by": actor,
                    },
                )
                if effective_timestamp:
                    rec.effective_epoch = parse_iso(effective_timestamp)
                if resolves_kind:
                    rec.acknowledged.append(resolves_kind)
                rec.adjustments.append(adjustment_id)
                ledger.insert(rec)
                action = "create"

        entry = AdjustmentEntry(
            adjustment_id=adjustment_id,
            transaction_id=transaction_id,
            stream=stream,
            action=action,
            entry_id=rec.entry_id,
            amount=money_str(amount) if amount is not None else None,
            status=status,
            merchant_code=merchant_code,
            effective_timestamp=effective_timestamp,
            void_entry_id=void_entry_id,
            reason=reason,
            resolves_kind=resolves_kind,
            reference=reference,
            actor=actor,
            posted_at=utc_iso(now) or "",
            before=before,
            after=rec.to_dict(),
        )
        self.adjustments[adjustment_id] = entry
        self.stats["adjustments_posted"] += 1
        self._log_history(
            transaction_id,
            stream,
            "adjustment_posted",
            now,
            {
                "adjustment_id": adjustment_id,
                "action": action,
                "entry_id": rec.entry_id,
                "reason": reason,
                "resolves_kind": resolves_kind,
                "amount": entry.amount,
                "status": status,
                "merchant_code": merchant_code,
                "effective_timestamp": effective_timestamp,
                "void_entry_id": void_entry_id,
                "reference": reference,
                "actor": actor,
            },
        )
        payload = entry.model_dump(mode="json")
        self._emit(
            "adjustment_applied",
            payload,
            "info",
            f"{stream.short} ledger {action} {rec.entry_id} for {transaction_id}: {reason}",
        )
        return payload

    # ---------------------------------------------------------------- queries
    def fetch_changes(self, stream: Stream | str, since_sequence: int = 0, limit: int = 200) -> dict[str, Any]:
        stream = as_stream(stream)
        records, next_seq, has_more = self.streams[stream].fetch_changes(int(since_sequence), max(1, int(limit)))
        return {
            "stream": stream.value,
            "label": stream.label,
            "records": [r.to_dict() for r in records],
            "count": len(records),
            "since_sequence": int(since_sequence),
            "next_sequence": next_seq,
            "has_more": has_more,
            "watermark": self.streams[stream].watermark,
            "server_time": utc_iso(self.clock()),
        }

    def watermarks(self) -> dict[str, int]:
        return {s.value: self.streams[s].watermark for s in STREAM_ORDER}

    def get_transaction(self, transaction_id: str) -> dict[str, Any]:
        meta = self.tx_index.get(transaction_id, {})
        streams = {s.value: [r.to_dict() for r in self.streams[s].records_for(transaction_id)] for s in STREAM_ORDER}
        known = bool(meta) or any(streams.values())
        return {
            "transaction_id": transaction_id,
            "known": known,
            "merchant_code": meta.get("merchant_code")
            or next((recs[0]["merchant_code"] for recs in streams.values() if recs), None),
            "created_at": meta.get("created_at"),
            "currency": meta.get("currency", self.config.currency),
            "gross_amount": meta.get("gross_amount"),
            "cross_border": meta.get("cross_border"),
            "streams": streams,
            "entry_counts": {k: len(v) for k, v in streams.items()},
            "server_time": utc_iso(self.clock()),
        }

    def query_history(self, transaction_id: str, stream: Stream | None = None, depth: int = 50) -> dict[str, Any]:
        events = list(self.history.get(transaction_id, []))
        if stream is not None:
            events = [e for e in events if e["stream"] == stream.value]
        total = len(events)
        events = events[-max(1, int(depth)):]
        return {
            "transaction_id": transaction_id,
            "stream": stream.value if stream else None,
            "depth": int(depth),
            "total_events": total,
            "returned": len(events),
            "events": events,
            "event_types": dict(Counter(e["event"] for e in events)),
        }

    def order_notes(self, transaction_id: str, stream: Stream) -> dict[str, Any]:
        """Free-text notes people left on one record of a sale."""
        notes = [dict(n) for n in self.notes.get(transaction_id, []) if n["source"] == stream.value]
        return {"transaction_id": transaction_id, "source": stream.value, "count": len(notes), "notes": notes}

    def merchant_profile(self, merchant_code: str) -> dict[str, Any]:
        profile = self.merchants.get(merchant_code)
        if profile is None:
            raise ValueError(f"unknown merchant code '{merchant_code}'")
        seen = [tx for tx in self.tx_order if self.tx_index[tx]["merchant_code"] == merchant_code]
        data = profile.model_dump(mode="json")
        data["fee_schedule"] = {
            "processing": f"{profile.processing_pct}% + {money_str(profile.fixed_fee)}",
            "fx_conversion": f"{profile.fx_pct}% on cross-border gross",
            "settlement_sla_seconds": profile.settlement_sla_seconds,
        }
        data["transactions_seen"] = len(seen)
        return data

    def list_merchant_transactions(self, merchant_code: str, limit: int = 20) -> dict[str, Any]:
        rows: list[dict[str, Any]] = []
        for tx in reversed(self.tx_order):
            meta = self.tx_index[tx]
            if meta["merchant_code"] != merchant_code:
                continue
            per_stream: dict[str, Any] = {}
            for s in STREAM_ORDER:
                live = [r for r in self.streams[s].records_for(tx) if r.status != "voided"]
                per_stream[s.value] = (
                    {"amount": money_str(live[0].amount), "status": live[0].status, "entries": len(live)}
                    if live
                    else None
                )
            rows.append(
                {
                    "transaction_id": tx,
                    "created_at": meta["created_at"],
                    "gross_amount": meta["gross_amount"],
                    "expected_net": meta["expected_net"],
                    "cross_border": meta["cross_border"],
                    "streams": per_stream,
                }
            )
            if len(rows) >= limit:
                break
        return {"merchant_code": merchant_code, "count": len(rows), "transactions": rows}

    def snapshot_stats(self) -> dict[str, Any]:
        now = self.clock()
        return {
            "transactions": self.stats["transactions"],
            "entries_delivered": self.stats["entries_delivered"],
            "discrepancies_injected": self.stats["discrepancies_injected"],
            "scenarios_injected": dict(self.scenario_counts),
            "adjustments_posted": self.stats["adjustments_posted"],
            "adjustments_rejected": self.stats["adjustments_rejected"],
            "reconciling_items_cleared": self.stats["reconciling_items_cleared"],
            "scheduled_deliveries": len(self._scheduled),
            "paused": self.paused,
            "tick_interval": self.tick_interval,
            "discrepancy_rate": self.config.discrepancy_rate,
            "watermarks": self.watermarks(),
            "entries": {s.value: len(self.streams[s].entries) for s in STREAM_ORDER},
            "merchants": len(self.merchants),
            "uptime_seconds": round(now - self.started_at, 1),
            "server_time": utc_iso(now),
        }

    def control(self, action: str, tick_interval: float | None = None) -> dict[str, Any]:
        action = (action or "").lower()
        if action == "pause":
            self.paused = True
        elif action == "resume":
            self.paused = False
        elif action == "set_tick":
            if tick_interval is None:
                raise ValueError("tick_interval is required for set_tick")
            self.tick_interval = max(0.2, min(30.0, float(tick_interval)))
        elif action == "status":
            pass
        else:
            raise ValueError(f"unknown simulation action '{action}' (pause|resume|set_tick|status)")
        if tick_interval is not None and action in ("pause", "resume"):
            self.tick_interval = max(0.2, min(30.0, float(tick_interval)))
        payload = {"action": action, "paused": self.paused, "tick_interval": self.tick_interval}
        self._emit("simulation", payload, "info", f"Simulation {action}: paused={self.paused}, tick={self.tick_interval:.2f}s")
        return payload

    # ---------------------------------------------------------------- pruning
    def _prune(self) -> None:
        excess = len(self.tx_order) - self.config.max_transactions
        drop = max(excess, self.config.max_transactions // 10)
        victims = self.tx_order[:drop]
        self.tx_order = self.tx_order[drop:]
        for tx in victims:
            self.tx_index.pop(tx, None)
            self.history.pop(tx, None)
            self.notes.pop(tx, None)
            for ledger in self.streams.values():
                ledger.remove_transaction(tx)
        for ledger in self.streams.values():
            ledger.compact_feed()
        self.stats["pruned_transactions"] += len(victims)

    # ------------------------------------------------------------------- loop
    async def run_forever(self, stop_event: asyncio.Event | None = None) -> None:
        """Deliver scheduled entries continuously and mint a new order every tick."""
        stop_event = stop_event or asyncio.Event()
        next_tx_at = self.clock()
        while not stop_event.is_set():
            now = self.clock()
            try:
                self.pump(now)
                if self.paused:
                    next_tx_at = now + self.tick_interval
                elif now >= next_tx_at:
                    self.generate_transaction(now=now)
                    next_tx_at = now + max(0.05, self.tick_interval)
            except Exception:  # pragma: no cover - keeps the simulation alive
                log.exception("simulation tick failed")
            await asyncio.sleep(self.config.pump_interval)
