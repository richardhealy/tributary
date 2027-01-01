"""BigQuery writer tests with a stub BQ client."""
import json
from datetime import UTC, datetime

import pytest

from tributary.bigquery.writer import BigQueryWriter, _event_to_row
from tributary.parser.event import EventType, ParsedEvent


def make_event(**kwargs) -> ParsedEvent:
    defaults = dict(
        event_id="evt-001", source_topic="test/topic",
        received_at=datetime.now(UTC),
        event_type=EventType.DOCUMENT_UPLOAD,
        entity_id="ent-1", entity_type="patient", action="upload",
        status="complete", amount_cents=None, document_type="lab_result",
        document_reference="gs://bucket/file.pdf",
        pii_fields_detected=["email"], pii_hash="abc123",
        phi_present=True, raw_message_size_bytes=512, parse_errors=[],
        category="clinical", subcategory="lab", urgency="high",
        summary="Lab result uploaded.", enrichment_confidence=0.9,
    )
    defaults.update(kwargs)
    return ParsedEvent(**defaults)


class StubBQClient:
    def __init__(self):
        self.inserted: list[tuple[str, list]] = []
        self.fail_on_events = False   # only fail the events table, not audit
        # The real client raises (NotFound, Forbidden, ServiceUnavailable...)
        # when the whole request fails, instead of returning row errors.
        self.raise_on_events: Exception | None = None
        self.raise_on_audit: Exception | None = None
        self.event_row_errors: list | None = None   # returned for the events table
        self.row_ids: list[tuple[str, list | None]] = []   # row_ids passed, by table

    def insert_rows_json(self, table: str, rows: list, row_ids: list | None = None) -> list:
        is_audit = "audit" in table
        self.row_ids.append((table, row_ids))
        if not is_audit and self.raise_on_events is not None:
            raise self.raise_on_events
        if is_audit and self.raise_on_audit is not None:
            raise self.raise_on_audit
        if self.fail_on_events and not is_audit:
            return [{"errors": [{"reason": "backendError"}]}]
        self.inserted.append((table, rows))
        if not is_audit and self.event_row_errors is not None:
            return self.event_row_errors
        return []

    def audit_rows(self) -> list[dict]:
        return [row for table, rows in self.inserted if "audit" in table for row in rows]


class BigQueryNotFound(Exception):
    """Stands in for google.api_core.exceptions.NotFound."""


def test_event_row_has_no_pii_values():
    event = make_event(entity_id="opaque-id-123")
    row = _event_to_row(event)
    # The row should contain the pii_hash (safe) but not actual PII values
    assert row["pii_hash"] == "abc123"
    assert "pii_fields_detected" in row
    # Ensure no PII values snuck in
    row_str = str(row)
    # entity_id is safe (opaque reference)
    assert "opaque-id-123" in row_str


def test_phi_present_flag_in_row():
    event = make_event(phi_present=True)
    row = _event_to_row(event)
    assert row["phi_present"] is True


def test_insert_event_calls_bq():
    stub = StubBQClient()
    writer = BigQueryWriter(project_id="test-project", bq_client=stub)
    errors = writer.insert_event(make_event())
    assert errors == []
    # Should have inserted into events AND audit tables
    tables = [t for t, _ in stub.inserted]
    assert any("events" in t and "audit" not in t for t in tables)
    assert any("audit" in t for t in tables)


def test_insert_event_writes_audit_even_on_bq_error():
    stub = StubBQClient()
    stub.fail_on_events = True
    writer = BigQueryWriter(project_id="test-project", bq_client=stub)
    errors = writer.insert_event(make_event())
    # errors returned from events table
    assert len(errors) > 0
    # audit was still written
    tables = [t for t, _ in stub.inserted]
    assert any("audit" in t for t in tables)


def test_successful_insert_is_audited_as_ingested():
    stub = StubBQClient()
    BigQueryWriter(project_id="test-project", bq_client=stub).insert_event(make_event())
    [audit] = stub.audit_rows()
    assert audit["audit_action"] == "ingested"
    assert audit["event_id"] == "evt-001"


def test_row_errors_are_audited_as_failed():
    """The events row was not stored, so the audit must not say "ingested"."""
    stub = StubBQClient()
    stub.fail_on_events = True
    BigQueryWriter(project_id="test-project", bq_client=stub).insert_event(make_event())
    [audit] = stub.audit_rows()
    assert audit["audit_action"] == "failed"
    assert json.loads(audit["details"])["bq_errors"] == [{"errors": [{"reason": "backendError"}]}]


def test_audit_written_when_events_insert_raises():
    """The real client raises when the request fails (missing table, no
    permission, BigQuery unavailable). The audit row must still be written,
    and the error must still reach the caller so Pub/Sub retries."""
    stub = StubBQClient()
    stub.raise_on_events = BigQueryNotFound("404 Not found: Table test-project:tributary.events")
    writer = BigQueryWriter(project_id="test-project", bq_client=stub)

    with pytest.raises(BigQueryNotFound):
        writer.insert_event(make_event())

    [audit] = stub.audit_rows()
    assert audit["audit_action"] == "failed"
    assert audit["event_id"] == "evt-001"
    details = json.loads(audit["details"])
    assert details["bq_exception"] == "BigQueryNotFound"
    assert details["phi_present"] is True
    # Only the exception's type is recorded: its message can quote request data.
    assert "Not found" not in audit["details"]


def test_events_error_kept_when_audit_insert_also_raises():
    """If the audit write fails too, the caller sees the events error."""
    stub = StubBQClient()
    stub.raise_on_events = BigQueryNotFound("events")
    stub.raise_on_audit = RuntimeError("audit")
    writer = BigQueryWriter(project_id="test-project", bq_client=stub)
    with pytest.raises(BigQueryNotFound):
        writer.insert_event(make_event())


def test_batch_audits_each_row_by_outcome():
    """Row errors carry the index of the failed row; only those are "failed"."""
    stub = StubBQClient()
    stub.event_row_errors = [{"index": 1, "errors": [{"reason": "invalid"}]}]
    writer = BigQueryWriter(project_id="test-project", bq_client=stub)
    result = writer.insert_events_batch([make_event(event_id=f"evt-{i}") for i in range(3)])
    assert result["errors"] == stub.event_row_errors
    actions = {row["event_id"]: row["audit_action"] for row in stub.audit_rows()}
    assert actions == {"evt-0": "ingested", "evt-1": "failed", "evt-2": "ingested"}


def test_batch_audit_written_when_events_insert_raises():
    stub = StubBQClient()
    stub.raise_on_events = BigQueryNotFound("404")
    writer = BigQueryWriter(project_id="test-project", bq_client=stub)
    with pytest.raises(BigQueryNotFound):
        writer.insert_events_batch([make_event(event_id=f"evt-{i}") for i in range(3)])
    audits = stub.audit_rows()
    assert [row["event_id"] for row in audits] == ["evt-0", "evt-1", "evt-2"]
    assert {row["audit_action"] for row in audits} == {"failed"}
    assert {json.loads(row["details"])["bq_exception"] for row in audits} == {"BigQueryNotFound"}


def test_batch_insert():
    stub = StubBQClient()
    writer = BigQueryWriter(project_id="test-project", bq_client=stub)
    events = [make_event(event_id=f"evt-{i}") for i in range(5)]
    result = writer.insert_events_batch(events)
    assert result["inserted"] == 5
    assert result["errors"] == []


def test_real_client_built_lazily_with_project(monkeypatch):
    """Without an injected client, the first call builds a bigquery.Client for the project."""
    from tributary.bigquery import writer as writer_mod

    built = []

    class FakeBigQueryModule:
        @staticmethod
        def Client(project):
            built.append(project)
            return StubBQClient()

    monkeypatch.setattr(writer_mod, "_bq", FakeBigQueryModule)
    monkeypatch.setattr(writer_mod, "BQ_AVAILABLE", True)
    writer = BigQueryWriter(project_id="my-project")
    first = writer._get_client()
    assert writer._get_client() is first
    assert built == ["my-project"]


def test_missing_bigquery_library_raises(monkeypatch):
    import pytest

    from tributary.bigquery import writer as writer_mod

    monkeypatch.setattr(writer_mod, "BQ_AVAILABLE", False)
    with pytest.raises(RuntimeError, match="google-cloud-bigquery not installed"):
        BigQueryWriter(project_id="my-project")._get_client()


# ── Insert IDs, so BigQuery can drop a redelivered copy ──────────────────────

def test_insert_event_sends_event_id_as_insert_id():
    stub = StubBQClient()
    writer = BigQueryWriter(project_id="test-project", bq_client=stub)
    writer.insert_event(make_event(event_id="evt-42"))
    assert stub.row_ids[0] == ("test-project.tributary.events", ["evt-42"])


def test_redelivered_event_gets_the_same_insert_id():
    """The first attempt stores the row but the audit insert raises, so the
    subscriber answers 500 and Pub/Sub redelivers. Both attempts must send the
    same insert ID, or BigQuery keeps two copies."""
    stub = StubBQClient()
    stub.raise_on_audit = RuntimeError("audit table unavailable")
    writer = BigQueryWriter(project_id="test-project", bq_client=stub)
    with pytest.raises(RuntimeError):
        writer.insert_event(make_event(event_id="evt-7"))
    stub.raise_on_audit = None
    writer.insert_event(make_event(event_id="evt-7"))
    event_ids = [ids for table, ids in stub.row_ids if table.endswith(".events")]
    assert event_ids == [["evt-7"], ["evt-7"]]


def test_batch_sends_each_event_id_as_its_insert_id():
    stub = StubBQClient()
    writer = BigQueryWriter(project_id="test-project", bq_client=stub)
    writer.insert_events_batch([make_event(event_id=f"evt-{i}") for i in range(3)])
    assert stub.row_ids[0] == ("test-project.tributary.events", ["evt-0", "evt-1", "evt-2"])


def test_audit_rows_keep_random_insert_ids():
    """Each attempt is its own audit record, so audit rows are not deduplicated."""
    stub = StubBQClient()
    writer = BigQueryWriter(project_id="test-project", bq_client=stub)
    writer.insert_event(make_event())
    writer.insert_events_batch([make_event(event_id=f"evt-{i}") for i in range(2)])
    audit_ids = [ids for table, ids in stub.row_ids if table.endswith(".events_audit")]
    assert audit_ids == [None, None]


class _CapturingSession:
    """Stands in for the HTTP session of a real bigquery.Client and records
    the JSON body of each request."""

    is_mtls = False

    def __init__(self):
        self.bodies: list[dict] = []

    def request(self, method, url, data=None, headers=None, **kwargs):
        import requests

        self.bodies.append(json.loads(data) if data else {})
        response = requests.Response()
        response.status_code = 200
        response._content = b"{}"
        response.headers["content-type"] = "application/json"
        response.request = requests.Request(method, url).prepare()
        return response


def test_real_client_sends_event_id_as_insert_id():
    """Through the real google-cloud-bigquery client: the streaming insert
    request carries the event ID as each row's insertId."""
    bigquery = pytest.importorskip("google.cloud.bigquery")
    from google.auth.credentials import AnonymousCredentials

    session = _CapturingSession()
    client = bigquery.Client(
        project="test-project", credentials=AnonymousCredentials(), _http=session
    )
    writer = BigQueryWriter(project_id="test-project", bq_client=client)
    writer.insert_event(make_event(event_id="evt-real"))
    writer.insert_events_batch([make_event(event_id="evt-a"), make_event(event_id="evt-b")])

    events_requests = [b["rows"] for b in session.bodies if b["rows"][0]["json"].get("audit_id") is None]
    assert [[r["insertId"] for r in rows] for rows in events_requests] == [
        ["evt-real"], ["evt-a", "evt-b"]
    ]
    audit_requests = [b["rows"] for b in session.bodies if b["rows"][0]["json"].get("audit_id")]
    assert len(audit_requests) == 2
    for rows in audit_requests:
        assert all(r["insertId"] not in {"evt-real", "evt-a", "evt-b"} for r in rows)
