# tributary

A real-time event intelligence pipeline on Google Cloud. Pub/Sub events flow into a Cloud Run subscriber, get parsed deterministically, enriched by an LLM into a closed classification schema, and land in BigQuery. Cloud Scheduler fires a Cloud Run aggregation job nightly to produce summary tables. Structured from day one for HIPAA-readiness.

---

## Architecture

```
Pub/Sub topic
     │
     │  push subscription (HTTP POST)
     ▼
Cloud Run: tributary-subscriber
     │
     ├─── 1. Deterministic parser (parser/event.py)
     │         - decode + normalise
     │         - detect PII field types (never the values)
     │         - detect PHI keywords
     │         - assign EventType
     │
     ├─── 2. LLM enrichment (enrichment/llm.py)
     │         - SKIPPED if phi_present=True (PHI guard)
     │         - sends only PII-free structured fields to the LLM
     │         - closed vocabulary on output (BigQuery-safe)
     │         - fills: category, subcategory, urgency, summary
     │
     └─── 3. BigQuery writer (bigquery/writer.py)
               - writes to events table (date-partitioned, 7yr retention)
               - writes audit record (append-only, always, even on error)

Cloud Scheduler (daily)
     │
     ▼
Cloud Run: tributary-aggregator
     └─── BigQuery aggregation → events_summary table
          (one MERGE per day, so a re-run replaces that day's rows)
          + PHI review report (events where phi_present=True)
```

---

## The design decisions that matter for this posting

**Deterministic parser always runs first.** `parser/event.py` never calls an LLM. It normalises, classifies by rule, detects PII field types (not values), and sets `phi_present`. If the parser breaks, nothing else runs. The LLM enrichment layer runs only after a clean parse and only on PII-free structured data. This answers the screening question directly: "How would you design a deterministic parser before adding AI/LLM classification?"

**PHI guard.** If `phi_present=True`, the LLM enrichment step is skipped entirely. Raw content is never sent to an LLM under any circumstances. The event is flagged with `enrichment_confidence=0.0` and surfaced in the daily PHI review report.

**PII hash, never values.** The parser detects which PII field types are present and computes a SHA-256 of the values for deduplication. The values themselves never appear in any structured field, any log line, or the BigQuery row.

**Audit table is always written.** Even if the events insert fails, the audit record is written: `ingested` when the row was stored, `failed` when BigQuery returned row errors or the request itself raised (missing table, no permission, BigQuery unavailable). A raised error still reaches the subscriber after the audit write, so the push answers 500 and Pub/Sub retries. The tests for this are in `tests/test_writer.py` (`test_insert_event_writes_audit_even_on_bq_error`, `test_audit_written_when_events_insert_raises`) and `tests/test_subscriber.py`.

**BigQuery schema is the contract.** Three tables: `events` (date-partitioned by `event_date`, clustered by `event_type/urgency/category`, 7-year retention), `events_audit` (append-only, never updated), `events_summary` (daily aggregations from the Cloud Scheduler job).

---

## Quickstart

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

# Run all tests (no GCP credentials needed)
pytest tests/ -v

# Lint (rules are set in pyproject.toml; CI uses ruff 0.17.8)
ruff check .

# Run the subscriber locally (from the repo root)
uvicorn tributary.pipeline.subscriber:app --reload
curl http://localhost:8000/health

# Test with a Pub/Sub push message
curl -X POST http://localhost:8000/pubsub/push \
  -H "Content-Type: application/json" \
  -d '{
    "subscription": "projects/my-project/subscriptions/events-sub",
    "message": {
      "data": "eyJ0eXBlIjogInBheW1lbnQiLCAiZW50aXR5X2lkIjogImNsYWltLTEyMyIsICJhbW91bnQiOiAxNTAuMDB9"
    }
  }'
```

The push request runs the whole pipeline, so it needs `ANTHROPIC_API_KEY` set and Google Cloud application default credentials that can write to the `tributary` BigQuery dataset. Without them the subscriber logs the error and returns `500 {"error": "pipeline error"}`, which Pub/Sub would treat as a nack and retry. The `/health` endpoints need neither.

The aggregator runs the same way: `uvicorn tributary.scheduler.aggregator:app`.

---

## Project structure

```
tributary/                  repo root
  tributary/                the Python package (imported as tributary.*)
    parser/
      event.py              Deterministic parser: no LLM, no I/O, fully tested
    enrichment/
      llm.py                LLM enrichment: closed vocab, PHI guard, PII-free prompts
    bigquery/
      schema.py             Three-table schema with partitioning, clustering, retention
      writer.py             Event insert + audit record, stub-injectable for testing
    pipeline/
      subscriber.py         Cloud Run FastAPI app: Pub/Sub push endpoint
    scheduler/
      aggregator.py         Cloud Run FastAPI app: daily aggregation + PHI review
  infra/
    cloudbuild.yaml         Cloud Build CI/CD (tests, build, push, deploy)
    subscriber.yaml         Cloud Run service definition
    aggregator.yaml         Cloud Run service definition (scheduler target)
  .github/workflows/
    ci.yml                  GitHub Actions: ruff check and pytest on pushes to
                            main and on pull requests
  tests/
    test_parser.py          24 parser tests, all deterministic, no API calls
    test_phone.py           26 phone detection and PII hash tests
    test_amount.py          41 payment amount tests
    test_enrichment.py      48 enrichment tests with a stub LLM, including
                            replies of the wrong shape
    test_writer.py          18 BigQuery writer tests, with a stub BQ client
                            and one through the real client's request, for
                            the audit row when an insert fails and the
                            insert IDs that let BigQuery drop a redelivery
    test_aggregator.py      17 aggregator tests with a stub BQ client
    test_subscriber.py      13 push endpoint tests with stub enrichment and BQ
    test_service_startup.py 6 tests that both services import the way uvicorn
                            and the Docker images run them, and answer /health
  Dockerfile.subscriber     image for the subscriber (copies only tributary/)
  Dockerfile.aggregator     image for the aggregator (copies only tributary/)
```

The Cloud Scheduler job and the Pub/Sub topic and push subscription have no files in `infra/` yet. The Deployment section below creates the Pub/Sub resources with `gcloud`.

---

## Test results

```
193 passed in 2.7s  (no GCP credentials, no LLM API keys)
```

Key tests:
- PII values never appear in structured fields ✓
- A ten-digit Unix timestamp is not read as a phone number, and different phone numbers give different PII hashes ✓
- PHI guard skips LLM enrichment with 0 LLM calls ✓
- Audit table written even when the events insert fails, whether BigQuery returns row errors or raises, and the failure is audited as `failed` rather than `ingested` ✓
- Each events row is sent with its event ID as the insert ID, so a redelivered push sends the same ID again and BigQuery can drop the copy ✓
- An LLM reply that cannot be used (not JSON, not a JSON object, or a confidence that is not a finite number) falls back to `unknown` and the message is acked, instead of failing the push and being redelivered ✓
- Payment amounts take their unit from the field name: `amount` is dollars and `amount_cents` is cents, whatever the size of the number, and an amount that cannot become a BigQuery INTEGER of cents (`"Infinity"`, `"$19.99"`, `1e300`) is recorded as a parse error instead of failing the push ✓
- Invalid JSON returns UNKNOWN type with parse error ✓
- JSON that is not an object (a list, string, number or `null`) also returns UNKNOWN, and the subscriber acks it instead of answering 500 ✓
- Both services import from the repo root and from the Docker image layout ✓
- Aggregator `target_date` reaches BigQuery only as a DATE query parameter, and a malformed one gets a 400 before any query runs ✓

---

## Deployment

```bash
# Build and push to Cloud Run
gcloud builds submit --config infra/cloudbuild.yaml

# Create BigQuery tables
python -c "
from google.cloud import bigquery
from tributary.bigquery.schema import create_tables
create_tables(bigquery.Client(), 'your-project-id')
"

# Create Pub/Sub resources
gcloud pubsub topics create tributary-events
gcloud pubsub subscriptions create tributary-events-sub \
  --topic=tributary-events \
  --push-endpoint=https://YOUR-CLOUD-RUN-URL/pubsub/push \
  --push-auth-service-account=tributary-sa@YOUR-PROJECT.iam.gserviceaccount.com
```

---

## HIPAA-readiness notes

This is not a certified HIPAA-compliant system out of the box. That needs a BAA with GCP, organisational policies, and a full risk assessment. What this project demonstrates is the engineering patterns HIPAA compliance requires:

- PHI detection at parse time with automatic enrichment skip
- PII hashing (dedup without storage)
- Append-only audit log with actor, action, and timestamp
- 7-year BigQuery retention (HIPAA minimum for most records)
- No PII/PHI in log lines (log statements use structured metadata only)
- No raw content sent to LLM providers
- Production secrets via Secret Manager, never in code or local files

---

## Status and known limits

The pipeline code, schema and tests are in place and both services start locally and in their Docker images. It has not been deployed to a real Google Cloud project, and the LLM and BigQuery calls have only been exercised against stubs.

Known issues found while checking the code (details and next steps in [PROGRESS.md](PROGRESS.md)):

- The push subscription in the Deployment section sends a Google-signed OIDC token, but the subscriber compares the bearer token with a fixed `PUBSUB_VERIFICATION_TOKEN`, so with that secret set every push would get a 401.
- Phone detection only knows North American numbers, and the same number written two ways (`555-234-5678` and `5552345678`) gives two different PII hashes.
- Dates of birth that share a month, day and century give the same PII hash, so the hash cannot tell `01/02/1990` from `01/02/1985`.
- A redelivered push can still store an event twice. The event ID goes to BigQuery as the insert ID, but BigQuery only drops a repeated insert ID within its best-effort deduplication window (about a minute), so a redelivery after that is stored again.

Changes are listed in [CHANGELOG.md](CHANGELOG.md).
