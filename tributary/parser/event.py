"""
Deterministic event parser.

Rule: deterministic parsing ALWAYS runs first and produces a
structured ParsedEvent. The LLM enrichment layer in enrichment/
runs AFTER this and can only fill fields the parser left as None.
The parser never calls an LLM. This separation is the core design
decision: if the deterministic layer breaks, the LLM never fires.

HIPAA note: the parser is the first point where PII fields are
identified and tagged. PII is never written to logs.
"""
from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from enum import Enum


# (str, Enum) rather than StrEnum: StrEnum changes what str() and format()
# return for a member, and these values are written to BigQuery.
class EventType(str, Enum):  # noqa: UP042
    DOCUMENT_UPLOAD   = "document_upload"
    FORM_SUBMISSION   = "form_submission"
    STATUS_CHANGE     = "status_change"
    PAYMENT_EVENT     = "payment_event"
    SYSTEM_EVENT      = "system_event"
    UNKNOWN           = "unknown"


class PIIField(str, Enum):  # noqa: UP042
    NAME    = "name"
    EMAIL   = "email"
    PHONE   = "phone"
    DOB     = "dob"
    SSN     = "ssn"
    ADDRESS = "address"
    MRN     = "mrn"     # medical record number


@dataclass
class ParsedEvent:
    # Identity
    event_id: str
    source_topic: str
    received_at: datetime
    event_type: EventType

    # Normalised payload (no raw PII in structured fields)
    entity_id: str | None          # opaque reference to the subject
    entity_type: str | None        # "patient", "claim", "user", etc.
    action: str | None
    status: str | None
    amount_cents: int | None       # if payment event
    document_type: str | None
    document_reference: str | None # GCS URI, never content

    # PII handling
    pii_fields_detected: list[str]    # which PII field names were present
    pii_hash: str | None           # SHA-256 of canonical PII for dedup (no PII stored)
    phi_present: bool                 # HIPAA: was PHI detected?

    # Enrichment slots (filled by LLM layer, not the parser)
    category: str | None           = None
    subcategory: str | None        = None
    urgency: str | None            = None
    summary: str | None            = None
    enrichment_confidence: float | None = None

    # Lineage
    raw_message_size_bytes: int       = 0
    parse_errors: list[str]           = field(default_factory=list)
    parse_version: str                = "1.0"


# ── PII detection patterns ────────────────────────────────────────────────────

_PII_PATTERNS: list[tuple[PIIField, re.Pattern]] = [
    (PIIField.EMAIL,  re.compile(r'\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Z|a-z]{2,}\b')),
    # A North American number: area code and exchange each start with 2-9
    # (NANP), so a ten-digit Unix timestamp (1000000000 to 1999999999 covers
    # 2001 to 2033) is not read as a phone number. No capturing groups, so
    # findall() returns the whole number and the PII hash differs per number.
    (PIIField.PHONE,  re.compile(
        r'(?<![\w+])(?:\+?1[-.\s]?)?(?:\([2-9]\d{2}\)|[2-9]\d{2})[-.\s]?[2-9]\d{2}[-.\s]?\d{4}(?!\w)'
    )),
    (PIIField.SSN,    re.compile(r'\b\d{3}-\d{2}-\d{4}\b')),
    (PIIField.DOB,    re.compile(r'\b(0[1-9]|1[0-2])[-/](0[1-9]|[12]\d|3[01])[-/](19|20)\d{2}\b')),
    (PIIField.MRN,    re.compile(r'\bMRN[-:\s]*([A-Z0-9]{6,12})\b', re.IGNORECASE)),
]

_PHI_KEYWORDS = frozenset([
    "diagnosis", "medication", "prescription", "lab result", "icd-10",
    "cpt code", "patient", "medical record", "clinical", "treatment",
    "condition", "procedure", "admission", "discharge", "mrn",
])


def _detect_pii(text: str) -> tuple[list[str], str | None, bool]:
    """
    Detect PII field types in text. Returns (field_names, pii_hash, phi_present).
    Does NOT return the PII values themselves.
    """
    detected: list[str] = []
    pii_values: list[str] = []

    for field_type, pattern in _PII_PATTERNS:
        matches = pattern.findall(text)
        if matches:
            detected.append(field_type.value)
            pii_values.extend(str(m) for m in matches)

    text_lower = text.lower()
    phi_present = any(kw in text_lower for kw in _PHI_KEYWORDS)

    pii_hash = None
    if pii_values:
        canonical = "|".join(sorted(pii_values))
        pii_hash = hashlib.sha256(canonical.encode()).hexdigest()

    return detected, pii_hash, phi_present


# BigQuery INTEGER is a signed 64-bit value.
_INT64_MIN, _INT64_MAX = -(2**63), 2**63 - 1


def _to_decimal(value: object) -> Decimal | None:
    """A finite Decimal under 1e19 in size from a JSON number or numeric string, else None."""
    if isinstance(value, bool) or not isinstance(value, (int, float, str)):
        return None
    try:
        # str() keeps a float's shortest form, so 19.99 stays 19.99, not 19.989999...
        d = Decimal(str(value).strip())
    except InvalidOperation:
        return None
    # The size check keeps the cents arithmetic inside Decimal's default precision.
    if not d.is_finite() or (d != 0 and d.adjusted() >= 19):
        return None
    return d


def _amount_cents(payload: dict) -> tuple[int | None, list[str]]:
    """
    Normalise the payment amount to integer cents.

    The field name says the unit: `amount` is dollars and `amount_cents` is
    cents, whatever the size of the number. When both are present,
    `amount_cents` wins and a disagreement is recorded as a parse error.
    """
    errors: list[str] = []

    from_dollars: int | None = None
    raw = payload.get("amount")
    if raw is not None:
        d = _to_decimal(raw)
        cents = None if d is None else int((d * 100).quantize(Decimal(1), rounding=ROUND_HALF_UP))
        if cents is None or not _INT64_MIN <= cents <= _INT64_MAX:
            errors.append(f"amount_parse_error: {raw!r}")
        else:
            from_dollars = cents

    from_cents: int | None = None
    raw = payload.get("amount_cents")
    if raw is not None:
        d = _to_decimal(raw)
        if d is None or d != d.to_integral_value() or not _INT64_MIN <= d <= _INT64_MAX:
            errors.append(f"amount_parse_error: amount_cents {raw!r}")
        else:
            from_cents = int(d)

    if from_cents is not None:
        if from_dollars is not None and from_dollars != from_cents:
            errors.append(
                f"amount_conflict: amount gives {from_dollars} cents, "
                f"amount_cents gives {from_cents}; kept amount_cents"
            )
        return from_cents, errors
    return from_dollars, errors


def parse(raw_message: bytes, source_topic: str) -> ParsedEvent:
    """
    Parse a raw Pub/Sub message into a structured ParsedEvent.
    This is the deterministic layer — no LLM calls, no external I/O.
    """
    received_at = datetime.now(UTC)
    errors: list[str] = []
    payload: dict = {}

    # ── Decode ────────────────────────────────────────────────────────────────
    try:
        decoded = json.loads(raw_message.decode("utf-8"))
    except (json.JSONDecodeError, UnicodeDecodeError) as e:
        errors.append(f"decode_error: {e}")
    else:
        # Valid JSON that is not an object (a list, string, number, true/false
        # or null) has no fields to read. Treat it like undecodable input, so
        # the message is still recorded and acked instead of raising.
        if isinstance(decoded, dict):
            payload = decoded
        else:
            errors.append(
                f"decode_error: expected a JSON object, got {type(decoded).__name__}"
            )

    # ── Event ID ──────────────────────────────────────────────────────────────
    event_id = (
        payload.get("event_id")
        or payload.get("id")
        or hashlib.sha256(raw_message).hexdigest()[:16]
    )

    # ── Event type classification (deterministic rules only) ──────────────────
    raw_type = str(payload.get("type", "") or payload.get("event_type", "")).lower()
    event_type = EventType.UNKNOWN
    if "upload" in raw_type or "document" in raw_type:
        event_type = EventType.DOCUMENT_UPLOAD
    elif "form" in raw_type or "submission" in raw_type:
        event_type = EventType.FORM_SUBMISSION
    elif "status" in raw_type or "state" in raw_type:
        event_type = EventType.STATUS_CHANGE
    elif "payment" in raw_type or "charge" in raw_type or "invoice" in raw_type:
        event_type = EventType.PAYMENT_EVENT
    elif "system" in raw_type or "health" in raw_type or "ping" in raw_type:
        event_type = EventType.SYSTEM_EVENT

    # ── Extract structured fields ─────────────────────────────────────────────
    entity_id   = payload.get("entity_id") or payload.get("patient_id") or payload.get("user_id")
    entity_type = payload.get("entity_type") or payload.get("record_type")
    action      = payload.get("action") or payload.get("verb")
    status      = payload.get("status") or payload.get("state")
    document_type      = payload.get("document_type") or payload.get("doc_type")
    document_reference = payload.get("document_uri") or payload.get("gcs_uri") or payload.get("file_ref")

    # ── Amount (normalise to cents) ───────────────────────────────────────────
    amount_cents, amount_errors = _amount_cents(payload)
    errors.extend(amount_errors)

    # ── PII scan ──────────────────────────────────────────────────────────────
    full_text = json.dumps(payload)
    pii_fields, pii_hash, phi_present = _detect_pii(full_text)

    return ParsedEvent(
        event_id=str(event_id),
        source_topic=source_topic,
        received_at=received_at,
        event_type=event_type,
        entity_id=str(entity_id) if entity_id else None,
        entity_type=str(entity_type) if entity_type else None,
        action=str(action) if action else None,
        status=str(status) if status else None,
        amount_cents=amount_cents,
        document_type=str(document_type) if document_type else None,
        document_reference=str(document_reference) if document_reference else None,
        pii_fields_detected=pii_fields,
        pii_hash=pii_hash,
        phi_present=phi_present,
        raw_message_size_bytes=len(raw_message),
        parse_errors=errors,
    )
