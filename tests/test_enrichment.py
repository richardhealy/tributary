"""Enrichment tests — stub LLM, no API calls."""
import asyncio
import json
import pytest
from tributary.parser.event import parse, ParsedEvent, EventType
from tributary.enrichment.llm import enrich, VALID_CATEGORIES, VALID_URGENCY


def stub_llm(response: str):
    def client(system, user):
        return response
    return client

def base_event(**kwargs) -> ParsedEvent:
    defaults = dict(
        event_id="test-001", source_topic="t",
        received_at=__import__('datetime').datetime.now(__import__('datetime').timezone.utc),
        event_type=EventType.PAYMENT_EVENT,
        entity_id="e1", entity_type="claim", action="submitted",
        status="pending", amount_cents=5000, document_type=None,
        document_reference=None, pii_fields_detected=[], pii_hash=None,
        phi_present=False, raw_message_size_bytes=100, parse_errors=[],
    )
    defaults.update(kwargs)
    return ParsedEvent(**defaults)


def test_valid_enrichment_applied():
    response = json.dumps({
        "category": "billing", "subcategory": "claim",
        "urgency": "medium", "summary": "Claim submitted.", "confidence": 0.9
    })
    event = asyncio.run(enrich(base_event(), stub_llm(response)))
    assert event.category == "billing"
    assert event.subcategory == "claim"
    assert event.urgency == "medium"
    assert event.enrichment_confidence == 0.9


def test_invalid_category_falls_back_to_unknown():
    response = json.dumps({
        "category": "invented_category", "subcategory": "claim",
        "urgency": "high", "summary": "Test.", "confidence": 0.8
    })
    event = asyncio.run(enrich(base_event(), stub_llm(response)))
    assert event.category == "unknown"


def test_phi_present_skips_llm():
    """If phi_present=True, the LLM must never be called."""
    call_count = [0]
    def counting_client(system, user):
        call_count[0] += 1
        return json.dumps({"category": "clinical", "subcategory": "other",
                           "urgency": "high", "summary": "", "confidence": 0.0})

    event = asyncio.run(enrich(base_event(phi_present=True), counting_client))
    assert call_count[0] == 0
    assert event.enrichment_confidence == 0.0
    assert "PHI PRESENT" in event.summary


def test_malformed_llm_response_falls_back_gracefully():
    event = asyncio.run(enrich(base_event(), stub_llm("not json at all")))
    assert event.category == "unknown"
    assert event.enrichment_confidence == 0.0
    assert "enrichment_parse_error" in (event.summary or "")


def test_summary_capped_at_500_chars():
    long_summary = "A" * 1000
    response = json.dumps({
        "category": "billing", "subcategory": "invoice",
        "urgency": "low", "summary": long_summary, "confidence": 0.7
    })
    event = asyncio.run(enrich(base_event(), stub_llm(response)))
    assert len(event.summary or "") <= 500


# ── Replies that are valid JSON but not the shape the prompt asks for ─────────

GOOD_REPLY = {
    "category": "billing", "subcategory": "claim",
    "urgency": "medium", "summary": "Claim submitted.", "confidence": 0.9,
}


def reply(**changes) -> str:
    return json.dumps({**GOOD_REPLY, **changes})


def assert_fell_back(event: ParsedEvent, reason: str):
    assert event.category == "unknown"
    assert event.subcategory == "other"
    assert event.urgency == "low"
    assert event.enrichment_confidence == 0.0
    assert event.summary.startswith("[enrichment_parse_error: ")
    assert reason in event.summary


@pytest.mark.parametrize("raw, kind", [
    ("[]", "list"),
    ('["billing", "claim"]', "list"),
    ('"billing"', "str"),
    ("42", "int"),
    ("true", "bool"),
    ("null", "NoneType"),
])
def test_reply_that_is_not_an_object_falls_back(raw, kind):
    event = asyncio.run(enrich(base_event(), stub_llm(raw)))
    assert_fell_back(event, f"expected a JSON object, got {kind}")


@pytest.mark.parametrize("value, reason", [
    (None, "confidence must be a number, got NoneType"),
    ({}, "confidence must be a number, got dict"),
    ([0.9], "confidence must be a number, got list"),
    (True, "confidence must be a number, got bool"),
    ("NaN", "confidence must be a finite number"),
    ("Infinity", "confidence must be a finite number"),
    ("high", "could not convert string to float"),
])
def test_confidence_that_is_not_a_finite_number_falls_back(value, reason):
    event = asyncio.run(enrich(base_event(), stub_llm(reply(confidence=value))))
    assert_fell_back(event, reason)


@pytest.mark.parametrize("literal", ["NaN", "Infinity", "-Infinity"])
def test_bare_json_nan_or_infinity_confidence_falls_back(literal):
    """Python's json module accepts these non-standard literals; they must not
    come out as a confidence of 1.0 (NaN and Infinity) or 0.0 (-Infinity)."""
    raw = reply(confidence=0.5).replace("0.5", literal)
    event = asyncio.run(enrich(base_event(), stub_llm(raw)))
    assert_fell_back(event, "confidence must be a finite number")


@pytest.mark.parametrize("value, expected", [
    ("0.75", 0.75),     # a numeric string is still read
    (3, 1.0),           # clamped
    (-1, 0.0),
])
def test_numeric_confidence_is_clamped(value, expected):
    event = asyncio.run(enrich(base_event(), stub_llm(reply(confidence=value))))
    assert event.enrichment_confidence == expected
    assert event.category == "billing"


def test_missing_confidence_defaults_to_half():
    raw = json.dumps({k: v for k, v in GOOD_REPLY.items() if k != "confidence"})
    event = asyncio.run(enrich(base_event(), stub_llm(raw)))
    assert event.enrichment_confidence == 0.5


@pytest.mark.parametrize("field, default", [
    ("category", "unknown"), ("subcategory", "other"), ("urgency", "low"),
])
@pytest.mark.parametrize("value", [["billing"], {"name": "billing"}, 7, None])
def test_vocabulary_field_that_is_not_a_string_gets_its_default(field, default, value):
    """A list or object used to raise TypeError (unhashable) and fail the push."""
    event = asyncio.run(enrich(base_event(), stub_llm(reply(**{field: value}))))
    assert getattr(event, field) == default
    assert event.enrichment_confidence == 0.9   # the rest of the reply is kept


@pytest.mark.parametrize("value", [None, 12, ["a"], {"text": "a"}])
def test_summary_that_is_not_a_string_is_left_empty(value):
    """str(None) used to store the summary "None"."""
    event = asyncio.run(enrich(base_event(), stub_llm(reply(summary=value))))
    assert event.summary == ""
    assert event.category == "billing"


@pytest.mark.parametrize("raw", [
    "```json\n" + reply() + "\n```",
    "```JSON\n" + reply() + "\n```",
    "```\n" + reply() + "\n```",
    "```json " + reply() + " ```",
    "  \n```json\n" + reply() + "\n```\n  ",
])
def test_reply_in_a_code_fence_is_unwrapped(raw):
    event = asyncio.run(enrich(base_event(), stub_llm(raw)))
    assert event.category == "billing"
    assert event.enrichment_confidence == 0.9


def test_reply_with_text_around_the_json_falls_back():
    raw = "Here is the classification:\n" + reply()
    event = asyncio.run(enrich(base_event(), stub_llm(raw)))
    assert_fell_back(event, "Expecting value")


def test_llm_call_errors_still_propagate():
    """A failed call (network, rate limit) should reach the subscriber, which
    answers 500 so Pub/Sub retries; only an unusable reply is swallowed."""
    def failing_client(system, user):
        raise ConnectionError("LLM unreachable")

    with pytest.raises(ConnectionError):
        asyncio.run(enrich(base_event(), failing_client))
