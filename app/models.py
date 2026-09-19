"""Shared domain models for the Multi-Party Ledger Discrepancy Reconciliation Engine.

Everything that crosses a module boundary (simulation engine -> MCP server ->
detector -> LangGraph settlement node -> dashboard) is defined here so the
vocabulary (streams, discrepancy kinds, canonical statuses, money handling)
is identical on every side of the mesh.
"""
from __future__ import annotations

import uuid
from datetime import datetime, timezone
from decimal import ROUND_HALF_UP, Decimal
from enum import Enum
from typing import Any

from pydantic import BaseModel, Field

CENT = Decimal("0.01")
ZERO = Decimal("0.00")


# --------------------------------------------------------------------------- #
# Money / time helpers
# --------------------------------------------------------------------------- #
def money(value: Any) -> Decimal:
    """Quantize any numeric-like value to a 2-dp Decimal using HALF_UP rounding."""
    if value is None:
        raise ValueError("amount is required")
    dec = value if isinstance(value, Decimal) else Decimal(str(value))
    return dec.quantize(CENT, rounding=ROUND_HALF_UP)


def money_str(value: Any) -> str:
    """Render a monetary value as an exact 2-dp string (never a float)."""
    return format(money(value), "f")


def utc_iso(epoch: float | None) -> str | None:
    if epoch is None:
        return None
    return (
        datetime.fromtimestamp(epoch, tz=timezone.utc)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )


def parse_iso(value: str) -> float:
    return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()


def new_id(prefix: str, width: int = 8) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:width].upper()}"


# --------------------------------------------------------------------------- #
# Streams
# --------------------------------------------------------------------------- #
class Stream(str, Enum):
    INTERNAL = "internal"
    STRIPE = "stripe"
    BANK = "bank"

    @property
    def label(self) -> str:
        return STREAM_LABELS[self]

    @property
    def short(self) -> str:
        return STREAM_SHORT[self]


STREAM_LABELS: dict[Stream, str] = {
    Stream.INTERNAL: "Internal Order Database",
    Stream.STRIPE: "Stripe Payment Gateway Webhooks",
    Stream.BANK: "Bank Clearing Ledger",
}
STREAM_SHORT: dict[Stream, str] = {
    Stream.INTERNAL: "Internal",
    Stream.STRIPE: "Stripe",
    Stream.BANK: "Bank",
}
STREAM_ORDER: list[Stream] = [Stream.INTERNAL, Stream.STRIPE, Stream.BANK]
ENTRY_PREFIX: dict[Stream, str] = {Stream.INTERNAL: "ORD", Stream.STRIPE: "EVT", Stream.BANK: "CLR"}


def as_stream(value: Any) -> Stream:
    if isinstance(value, Stream):
        return value
    try:
        return Stream(str(value).lower())
    except ValueError as exc:
        raise ValueError(
            f"unknown stream '{value}'; expected one of {[s.value for s in STREAM_ORDER]}"
        ) from exc


# --------------------------------------------------------------------------- #
# Discrepancy vocabulary
# --------------------------------------------------------------------------- #
class DiscrepancyKind(str, Enum):
    """Symptoms surfaced by the detector (the settlement node produces the diagnosis)."""

    AMOUNT_MISMATCH = "AMOUNT_MISMATCH"
    STATUS_MISMATCH = "STATUS_MISMATCH"
    MISSING_ENTRY = "MISSING_ENTRY"
    DELAYED_ENTRY = "DELAYED_ENTRY"
    DUPLICATE_ENTRY = "DUPLICATE_ENTRY"
    SEQUENCE_ANOMALY = "SEQUENCE_ANOMALY"
    TIMING_MISMATCH = "TIMING_MISMATCH"
    MERCHANT_CODE_MISMATCH = "MERCHANT_CODE_MISMATCH"


class Severity(str, Enum):
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"
    CRITICAL = "critical"


SEVERITY_RANK: dict[str, int] = {"low": 1, "medium": 2, "high": 3, "critical": 4}


class CanonicalStatus(str, Enum):
    PENDING = "PENDING"
    SETTLED = "SETTLED"
    REVERSED = "REVERSED"
    FAILED = "FAILED"


CANONICAL_STATUS_MAP: dict[Stream, dict[str, CanonicalStatus]] = {
    Stream.INTERNAL: {
        "created": CanonicalStatus.PENDING,
        "authorized": CanonicalStatus.PENDING,
        "captured": CanonicalStatus.SETTLED,
        "reconciled": CanonicalStatus.SETTLED,
        "refunded": CanonicalStatus.REVERSED,
        "failed": CanonicalStatus.FAILED,
        "cancelled": CanonicalStatus.FAILED,
    },
    Stream.STRIPE: {
        "pending": CanonicalStatus.PENDING,
        "processing": CanonicalStatus.PENDING,
        "succeeded": CanonicalStatus.SETTLED,
        "reconstructed": CanonicalStatus.SETTLED,
        "refunded": CanonicalStatus.REVERSED,
        "failed": CanonicalStatus.FAILED,
    },
    Stream.BANK: {
        "pending": CanonicalStatus.PENDING,
        "settled": CanonicalStatus.SETTLED,
        "in_transit": CanonicalStatus.SETTLED,
        "returned": CanonicalStatus.REVERSED,
        "rejected": CanonicalStatus.FAILED,
    },
}

# Native status each ledger uses to express a canonical state (used when the
# settlement node writes a corrected status into a specific ledger).
NATIVE_STATUS_FOR: dict[Stream, dict[CanonicalStatus, str]] = {
    Stream.INTERNAL: {
        CanonicalStatus.PENDING: "authorized",
        CanonicalStatus.SETTLED: "captured",
        CanonicalStatus.REVERSED: "refunded",
        CanonicalStatus.FAILED: "failed",
    },
    Stream.STRIPE: {
        CanonicalStatus.PENDING: "pending",
        CanonicalStatus.SETTLED: "succeeded",
        CanonicalStatus.REVERSED: "refunded",
        CanonicalStatus.FAILED: "failed",
    },
    Stream.BANK: {
        CanonicalStatus.PENDING: "pending",
        CanonicalStatus.SETTLED: "settled",
        CanonicalStatus.REVERSED: "returned",
        CanonicalStatus.FAILED: "rejected",
    },
}

# Status used when the settlement node has to create a reconciling entry in a
# ledger that has no native record yet (bank-reconciliation "reconciling item").
RECONCILING_ENTRY_STATUS: dict[Stream, str] = {
    Stream.INTERNAL: "reconciled",
    Stream.STRIPE: "reconstructed",
    Stream.BANK: "in_transit",
}


def canonical_status(stream: Stream | str, status: str | None) -> CanonicalStatus:
    if status is None:
        return CanonicalStatus.PENDING
    if status == "voided":
        return CanonicalStatus.FAILED
    return CANONICAL_STATUS_MAP[as_stream(stream)].get(status, CanonicalStatus.PENDING)


# --------------------------------------------------------------------------- #
# Merchant / policy
# --------------------------------------------------------------------------- #
class MerchantProfile(BaseModel):
    merchant_code: str
    name: str
    region: str
    settlement_currency: str = "USD"
    processing_pct: Decimal = Decimal("2.9")
    fixed_fee: Decimal = Decimal("0.30")
    fx_pct: Decimal = Decimal("1.5")
    settlement_sla_seconds: float = 8.0
    risk_tier: str = "standard"

    def processing_fee(self, gross: Decimal) -> Decimal:
        return money(gross * self.processing_pct / Decimal(100) + self.fixed_fee)

    def fx_fee(self, gross: Decimal, cross_border: bool) -> Decimal:
        if not cross_border:
            return ZERO
        return money(gross * self.fx_pct / Decimal(100))

    def expected_net(self, gross: Decimal, cross_border: bool) -> Decimal:
        return money(gross - self.processing_fee(gross) - self.fx_fee(gross, cross_border))


class ReconciliationPolicy(BaseModel):
    """Business-rule thresholds shared by the detector and the settlement node."""

    stripe_sla_seconds: float = 4.0
    bank_sla_seconds: float = 8.0
    missing_entry_seconds: float = 40.0
    clock_skew_tolerance_seconds: float = 1.0
    amount_tolerance: Decimal = Decimal("0.00")
    max_correction_attempts: int = 3
    min_ruling_confidence: float = 0.6
    repeat_flag_threshold: int = 4
    repeat_window_seconds: float = 300.0
    repeat_share_threshold: float = 0.6

    def sla_for(self, stream: Stream) -> float:
        return self.bank_sla_seconds if stream is Stream.BANK else self.stripe_sla_seconds


# --------------------------------------------------------------------------- #
# Detector / settlement DTOs
# --------------------------------------------------------------------------- #
class Issue(BaseModel):
    kind: DiscrepancyKind
    stream: Stream
    severity: Severity
    summary: str
    detail: dict[str, Any] = Field(default_factory=dict)

    @property
    def key(self) -> str:
        return f"{self.kind.value}:{self.stream.value}"


class Evaluation(BaseModel):
    """Result of a delta-matrix comparison for one transaction across the three ledgers."""

    transaction_id: str
    issues: list[Issue] = Field(default_factory=list)
    primary: dict[str, dict[str, Any] | None] = Field(default_factory=dict)
    amounts: dict[str, str | None] = Field(default_factory=dict)
    statuses: dict[str, str | None] = Field(default_factory=dict)
    canonical: dict[str, str | None] = Field(default_factory=dict)
    deltas: dict[str, str | None] = Field(default_factory=dict)
    timing: dict[str, float | None] = Field(default_factory=dict)
    missing: list[str] = Field(default_factory=list)
    pending: list[str] = Field(default_factory=list)
    entry_counts: dict[str, int] = Field(default_factory=dict)
    age_seconds: float = 0.0
    deferred: bool = False
    fingerprint: str = ""

    @property
    def clean(self) -> bool:
        return not self.issues

    @property
    def complete(self) -> bool:
        return not self.missing

    def top_issue(self) -> Issue | None:
        if not self.issues:
            return None
        return max(self.issues, key=lambda i: (SEVERITY_RANK[i.severity.value], i.kind.value))


class Discrepancy(BaseModel):
    """A flagged, unreconciled delta emitted by the detector to the settlement graph."""

    discrepancy_id: str
    transaction_id: str
    merchant_code: str
    kind: DiscrepancyKind
    stream: Stream
    severity: Severity
    detected_at: float
    fingerprint: str
    issues: list[Issue] = Field(default_factory=list)
    deltas: dict[str, str | None] = Field(default_factory=dict)
    timing: dict[str, float | None] = Field(default_factory=dict)
    statuses: dict[str, str | None] = Field(default_factory=dict)
    amounts: dict[str, str | None] = Field(default_factory=dict)
    summary: str = ""


class AdjustmentEntry(BaseModel):
    """A programmatic correction posted into one ledger by the settlement node."""

    adjustment_id: str
    transaction_id: str
    stream: Stream
    action: str  # amend | void | create | annotate
    entry_id: str
    amount: str | None = None
    status: str | None = None
    merchant_code: str | None = None
    effective_timestamp: str | None = None
    void_entry_id: str | None = None
    reason: str
    resolves_kind: str | None = None
    reference: str | None = None
    actor: str = "settlement-node"
    posted_at: str
    before: dict[str, Any] = Field(default_factory=dict)
    after: dict[str, Any] = Field(default_factory=dict)
