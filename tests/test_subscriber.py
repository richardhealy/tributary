"""Subscriber push endpoint tests: stub enrichment and BigQuery, no GCP."""
import base64

import pytest
from fastapi.testclient import TestClient

from tributary.parser.event import EventType
from tributary.pipeline import subscriber


class StubWriter:
    def __init__(self):
        self.events = []

    def insert_event(self, event):
        self.events.append(event)
        return []


@pytest.fixture
def writer(monkeypatch):
    stub = StubWriter()
    monkeypatch.delenv("PUBSUB_VERIFICATION_TOKEN", raising=False)
    monkeypatch.setattr(subscriber, "_get_writer", lambda: stub)

    async def no_enrichment(event):
        return event

    monkeypatch.setattr(subscriber, "enrich", no_enrichment)
    return stub


def push(data: bytes):
    envelope = {
        "message": {"data": base64.b64encode(data).decode(), "messageId": "1"},
        "subscription": "projects/p/subscriptions/s",
    }
    return TestClient(subscriber.app).post("/pubsub/push", json=envelope)


def test_object_message_is_written(writer):
    resp = push(b'{"type": "status_change", "event_id": "e1"}')
    assert resp.status_code == 200
    assert resp.json()["event_type"] == "status_change"
    assert [e.event_id for e in writer.events] == ["e1"]


@pytest.mark.parametrize("data", [b"[1,2]", b'"hello"', b"null", b"42"])
def test_non_object_message_is_acked_as_unknown(writer, data):
    """A message Pub/Sub can never parse must be acked (200), not nacked (500),
    or Pub/Sub keeps redelivering it."""
    resp = push(data)
    assert resp.status_code == 200
    assert resp.json()["event_type"] == "unknown"
    assert len(writer.events) == 1
    event = writer.events[0]
    assert event.event_type == EventType.UNKNOWN
    assert event.parse_errors[0].startswith("decode_error: expected a JSON object")


@pytest.mark.parametrize("amount", ['"Infinity"', '"1e999999999"', "1e999"])
def test_unusable_amount_is_acked_and_written(writer, amount):
    """An amount that cannot be turned into cents used to raise OverflowError,
    so the push got a 500 and Pub/Sub kept redelivering the message."""
    resp = push(b'{"type": "payment", "event_id": "p1", "amount": ' + amount.encode() + b"}")
    assert resp.status_code == 200
    assert resp.json()["event_type"] == "payment_event"
    event = writer.events[0]
    assert event.amount_cents is None
    assert any(e.startswith("amount_parse_error") for e in event.parse_errors)


def test_amount_field_name_sets_the_unit(writer):
    push(b'{"type": "payment", "event_id": "a", "amount": 1500.00}')
    push(b'{"type": "payment", "event_id": "b", "amount_cents": 500}')
    assert [e.amount_cents for e in writer.events] == [150000, 500]


NULL_CONFIDENCE = (
    '{"category": "billing", "subcategory": "claim", "urgency": "low", '
    '"summary": "s", "confidence": null}'
)
LIST_CATEGORY = (
    '{"category": ["billing"], "subcategory": "claim", "urgency": "low", '
    '"summary": "s", "confidence": 0.9}'
)


@pytest.mark.parametrize("llm_reply, subcategory, confidence", [
    ("[]", "other", 0.0),
    (NULL_CONFIDENCE, "other", 0.0),
    (LIST_CATEGORY, "claim", 0.9),
])
def test_unusable_llm_reply_is_acked(writer, monkeypatch, llm_reply, subcategory, confidence):
    """An LLM reply of the wrong shape used to raise inside enrich(), so the
    push answered 500 and Pub/Sub redelivered the message, calling the LLM
    again each time. It is now written with the fallback enrichment."""
    from tributary.enrichment import llm

    async def real_enrichment(event):
        return await llm.enrich(event, lambda system, user: llm_reply)

    monkeypatch.setattr(subscriber, "enrich", real_enrichment)
    resp = push(b'{"type": "payment", "entity_id": "claim-1", "amount": 150.0}')
    assert resp.status_code == 200
    assert resp.json()["category"] == "unknown"
    assert len(writer.events) == 1
    event = writer.events[0]
    assert event.category == "unknown"
    assert event.subcategory == subcategory
    assert event.enrichment_confidence == confidence


def test_events_insert_that_raises_is_nacked_and_audited(writer, monkeypatch):
    """With the real writer: when BigQuery rejects the whole events request,
    the push answers 500 so Pub/Sub retries, and the audit row is still written."""
    from tributary.bigquery.writer import BigQueryWriter

    class Unavailable(Exception):
        pass

    class RaisingClient:
        def __init__(self):
            self.audit_rows = []

        def insert_rows_json(self, table, rows, row_ids=None):
            if table.endswith(".events"):
                raise Unavailable("503 BigQuery unavailable")
            self.audit_rows.extend(rows)
            return []

    client = RaisingClient()
    real_writer = BigQueryWriter(project_id="p", bq_client=client)
    monkeypatch.setattr(subscriber, "_get_writer", lambda: real_writer)

    resp = push(b'{"type": "status_change", "event_id": "e9"}')
    assert resp.status_code == 500
    assert [(r["event_id"], r["audit_action"]) for r in client.audit_rows] == [("e9", "failed")]
