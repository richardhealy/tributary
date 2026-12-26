"""
LLM enrichment layer.

Runs AFTER the deterministic parser. Fills enrichment slots
(category, subcategory, urgency, summary) that the parser
left as None. Uses a closed vocabulary for structured fields
so the output is always BigQuery-safe.

HIPAA note: the raw message payload is NEVER sent to the LLM.
Only the structured, PII-free ParsedEvent fields are sent.
If phi_present=True, enrichment is skipped and the event is
flagged for human review.
"""
from __future__ import annotations
import asyncio
import json
import math
import os
import re
from typing import Any, Optional
from tributary.parser.event import ParsedEvent


# ── Closed vocabularies (what the LLM is allowed to output) ───────────────────

VALID_CATEGORIES = frozenset([
    "billing", "clinical", "administrative", "operational",
    "compliance", "technical", "communication", "unknown",
])

VALID_SUBCATEGORIES = frozenset([
    "invoice", "payment", "refund", "claim",
    "lab", "prescription", "appointment", "referral",
    "upload", "form", "status_update", "notification",
    "error", "auth", "audit", "other",
])

VALID_URGENCY = frozenset(["critical", "high", "medium", "low", "informational"])

ENRICHMENT_SYSTEM = """\
You are a data enrichment assistant for an operational event pipeline.
You receive structured metadata about an event (NO raw content, NO PII).
Classify the event into the closed vocabularies provided.
Reply ONLY with a JSON object — no other text.
"""


async def enrich(
    event: ParsedEvent,
    llm_client: Any = None,
) -> ParsedEvent:
    """
    Enrich a ParsedEvent with LLM classification.

    HIPAA guard: if phi_present is True, skip LLM enrichment entirely
    and mark the event for human review. Raw content is never sent.
    """
    if event.phi_present:
        event.category = "clinical"
        event.subcategory = "other"
        event.urgency = "high"
        event.summary = "[PHI PRESENT — enrichment skipped, flagged for human review]"
        event.enrichment_confidence = 0.0
        return event

    if llm_client is None:
        llm_client = _build_client()

    prompt = _build_prompt(event)

    # Errors from the LLM call itself (network, rate limit, auth) are not
    # caught here: the subscriber answers 500 and Pub/Sub retries later.
    # A reply that arrives but cannot be used is not worth a retry, so it
    # falls back to "unknown" below and the message is acked.
    raw = await _call_llm(llm_client, ENRICHMENT_SYSTEM, prompt)

    try:
        parsed = _parse_reply(raw)

        summary = parsed.get("summary", "")
        confidence = _confidence(parsed.get("confidence", 0.5))

        # Enforce closed vocabulary
        event.category    = _closed(parsed.get("category"), VALID_CATEGORIES, "unknown")
        event.subcategory = _closed(parsed.get("subcategory"), VALID_SUBCATEGORIES, "other")
        event.urgency     = _closed(parsed.get("urgency"), VALID_URGENCY, "low")
        event.summary     = summary[:500] if isinstance(summary, str) else ""   # cap length
        event.enrichment_confidence = confidence

    except (ValueError, TypeError) as e:   # json.JSONDecodeError is a ValueError
        event.category    = "unknown"
        event.subcategory = "other"
        event.urgency     = "low"
        event.summary     = f"[enrichment_parse_error: {e}]"
        event.enrichment_confidence = 0.0

    return event


# A whole reply wrapped in a Markdown code fence: ```json ... ``` or ``` ... ```
_FENCE = re.compile(r"```[A-Za-z]*[ \t]*\n?(.*?)\n?[ \t]*```", re.DOTALL)


def _parse_reply(raw: str) -> dict[str, Any]:
    """Decode the LLM reply into a JSON object, or raise ValueError or TypeError."""
    text = raw.strip()
    fenced = _FENCE.fullmatch(text)
    if fenced:
        text = fenced.group(1).strip()
    parsed = json.loads(text)
    if not isinstance(parsed, dict):
        raise TypeError(f"expected a JSON object, got {type(parsed).__name__}")
    return parsed


def _confidence(value: Any) -> float:
    """A finite number (or numeric string) clamped to 0.0 to 1.0, or ValueError or TypeError."""
    if isinstance(value, bool) or not isinstance(value, (int, float, str)):
        raise TypeError(f"confidence must be a number, got {type(value).__name__}")
    confidence = float(value)   # a non-numeric string raises ValueError
    if not math.isfinite(confidence):
        raise ValueError(f"confidence must be a finite number, got {value!r}")
    return max(0.0, min(1.0, confidence))


def _closed(value: Any, vocabulary: frozenset[str], default: str) -> str:
    """value if it is one of the vocabulary's strings, otherwise default."""
    return value if isinstance(value, str) and value in vocabulary else default


def _build_prompt(event: ParsedEvent) -> str:
    """Build the enrichment prompt — only PII-free structured fields."""
    return f"""Classify this operational event. Use ONLY the provided vocabularies.

Event metadata (no PII):
- event_type: {event.event_type.value}
- entity_type: {event.entity_type or 'unknown'}
- action: {event.action or 'unknown'}
- status: {event.status or 'unknown'}
- document_type: {event.document_type or 'none'}
- amount_cents: {'none' if event.amount_cents is None else event.amount_cents}
- source_topic: {event.source_topic}

Valid categories: {sorted(VALID_CATEGORIES)}
Valid subcategories: {sorted(VALID_SUBCATEGORIES)}
Valid urgency levels: {sorted(VALID_URGENCY)}

Reply with JSON:
{{
  "category": "<one of the valid categories>",
  "subcategory": "<one of the valid subcategories>",
  "urgency": "<one of the valid urgency levels>",
  "summary": "<one sentence, max 100 words, no PII>",
  "confidence": <0.0-1.0>
}}"""


def _build_client() -> Any:
    provider = os.getenv("LLM_PROVIDER", "anthropic")
    if provider == "anthropic":
        from anthropic import Anthropic
        return {"type": "anthropic", "client": Anthropic(api_key=os.environ["ANTHROPIC_API_KEY"])}
    from openai import AsyncOpenAI
    return {"type": "openai", "client": AsyncOpenAI(api_key=os.environ["OPENAI_API_KEY"])}


async def _call_llm(client: Any, system: str, user: str) -> str:
    if callable(client):
        return client(system, user)

    model = os.getenv("LLM_MODEL", "claude-haiku-4-5")

    if isinstance(client, dict) and client.get("type") == "anthropic":
        resp = await asyncio.to_thread(
            client["client"].messages.create,
            model=model, max_tokens=256,
            system=system,
            messages=[{"role": "user", "content": user}],
        )
        return resp.content[0].text

    if isinstance(client, dict) and client.get("type") == "openai":
        resp = await client["client"].chat.completions.create(
            model=model, max_tokens=256,
            messages=[
                {"role": "system", "content": system},
                {"role": "user", "content": user},
            ],
            response_format={"type": "json_object"},
        )
        return resp.choices[0].message.content or ""

    raise ValueError(f"Unknown client: {type(client)}")
