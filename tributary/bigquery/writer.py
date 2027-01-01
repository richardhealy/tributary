"""
BigQuery writer — inserts ParsedEvents into the events table
and writes audit records.
"""
from __future__ import annotations

import json
import logging
import os
import uuid
from datetime import UTC, datetime

from tributary.parser.event import ParsedEvent

try:
    from google.cloud import bigquery as _bq
    BQ_AVAILABLE = True
except ImportError:
    BQ_AVAILABLE = False


def _event_to_row(event: ParsedEvent) -> dict:
    return {
        "event_id":               event.event_id,
        "source_topic":           event.source_topic,
        "received_at":            event.received_at.isoformat(),
        "event_date":             event.received_at.date().isoformat(),
        "event_type":             event.event_type.value,
        "entity_id":              event.entity_id,
        "entity_type":            event.entity_type,
        "action":                 event.action,
        "status":                 event.status,
        "amount_cents":           event.amount_cents,
        "document_type":          event.document_type,
        "document_reference":     event.document_reference,
        "pii_fields_detected":    event.pii_fields_detected,
        "pii_hash":               event.pii_hash,
        "phi_present":            event.phi_present,
        "category":               event.category,
        "subcategory":            event.subcategory,
        "urgency":                event.urgency,
        "summary":                event.summary,
        "enrichment_confidence":  event.enrichment_confidence,
        "raw_message_size_bytes": event.raw_message_size_bytes,
        "parse_errors":           event.parse_errors,
        "parse_version":          event.parse_version,
        "inserted_at":            datetime.now(UTC).isoformat(),
    }


log = logging.getLogger("tributary.writer")


def _audit_row(event_id: str, action: str, actor: str, details: dict | None = None) -> dict:
    return {
        "audit_id":    str(uuid.uuid4()),
        "event_id":    event_id,
        "audit_action": action,
        "actor":       actor,
        "occurred_at": datetime.now(UTC).isoformat(),
        "details":     json.dumps(details or {}),
    }


class BigQueryWriter:
    def __init__(
        self,
        project_id: str | None = None,
        dataset_id: str = "tributary",
        bq_client=None,
    ):
        self.project_id = project_id or os.environ.get("GCP_PROJECT_ID", "test-project")
        self.dataset_id = dataset_id
        self._client = bq_client   # injected in tests; real client built lazily

    def _get_client(self):
        if self._client is not None:
            return self._client
        if not BQ_AVAILABLE:
            raise RuntimeError("google-cloud-bigquery not installed")
        self._client = _bq.Client(project=self.project_id)
        return self._client

    def _table_ref(self, table_name: str) -> str:
        return f"{self.project_id}.{self.dataset_id}.{table_name}"

    def _write_audit(self, client, rows: list[dict], raising: Exception | None) -> None:
        """
        Write audit rows. While an events error is on its way to the caller,
        a failure here is logged (type only) and not raised, so the caller
        sees the events error rather than the audit one.
        """
        if raising is None:
            client.insert_rows_json(self._table_ref("events_audit"), rows)
            return
        try:
            client.insert_rows_json(self._table_ref("events_audit"), rows)
        except Exception as audit_exc:
            log.error(
                "audit_insert_failed after events insert raised %s: %s",
                type(raising).__name__, type(audit_exc).__name__,
            )

    def insert_event(self, event: ParsedEvent, actor: str = "tributary-subscriber") -> list[dict]:
        """
        Insert one event into the events table and write an audit record.
        Returns any BigQuery row errors (empty list = success).

        The audit record is written whatever happens to the events insert:
        "ingested" when the row was stored, "failed" when BigQuery returned
        row errors or the request itself raised (missing table, no
        permission, BigQuery unavailable). A raised error is re-raised after
        the audit write, so the subscriber answers 500 and Pub/Sub retries.
        Only the exception's type goes into the audit details, because its
        message can quote request data.

        The event ID is sent as the row's insert ID, so when Pub/Sub
        redelivers a message whose row was already stored (the audit insert
        raised, or the 200 never arrived), BigQuery's best-effort
        deduplication can drop the second copy. That only works within
        BigQuery's short deduplication window (about a minute); a redelivery
        after that still stores the event again. Without an insert ID the
        client makes up a random one for each attempt, and nothing matches.
        """
        client = self._get_client()
        row = _event_to_row(event)
        details = {
            "event_type": event.event_type.value,
            "phi_present": event.phi_present,
            "parse_errors": event.parse_errors,
        }
        try:
            errors = client.insert_rows_json(
                self._table_ref("events"), [row], row_ids=[event.event_id]
            )
        except Exception as exc:
            details["bq_exception"] = type(exc).__name__
            self._write_audit(
                client, [_audit_row(event.event_id, "failed", actor, details)], raising=exc
            )
            raise

        details["bq_errors"] = errors
        action = "failed" if errors else "ingested"
        self._write_audit(client, [_audit_row(event.event_id, action, actor, details)], raising=None)
        return errors

    def insert_events_batch(
        self, events: list[ParsedEvent], actor: str = "tributary-subscriber"
    ) -> dict:
        """
        Batch insert up to 500 events, with one audit record per event.

        BigQuery's row errors carry the index of the failed row, so those
        events are audited as "failed" and the rest as "ingested". If the
        request raises, every event is audited as "failed" and the error is
        re-raised. Each row's insert ID is its event ID, as in insert_event.
        """
        client = self._get_client()
        rows = [_event_to_row(e) for e in events]
        try:
            errors = client.insert_rows_json(
                self._table_ref("events"), rows, row_ids=[e.event_id for e in events]
            )
        except Exception as exc:
            audit_rows = [
                _audit_row(e.event_id, "failed", actor,
                           {"phi_present": e.phi_present, "bq_exception": type(exc).__name__})
                for e in events
            ]
            self._write_audit(client, audit_rows, raising=exc)
            raise

        failed = {err.get("index") for err in errors if isinstance(err, dict)}
        audit_rows = [
            _audit_row(e.event_id, "failed" if i in failed else "ingested", actor,
                       {"phi_present": e.phi_present})
            for i, e in enumerate(events)
        ]
        self._write_audit(client, audit_rows, raising=None)
        return {"inserted": len(rows), "errors": errors}
