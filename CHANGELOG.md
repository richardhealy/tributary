# Changelog

## 2027-01-01

### Fixed

- A redelivered push was always stored twice when its first attempt had already written the events row. Each insert attempt got a random BigQuery insert ID, so deduplication could not match them. The event ID is now the insert ID for every events row, single or batch, so BigQuery drops a copy that arrives within its deduplication window (about a minute). Later redeliveries are still stored again (PROGRESS.md known issue 6).

### Added

- Five BigQuery writer tests for insert IDs, one of them through the real client's request body.

## 2026-12-30

### Fixed

- The audit record was skipped when the events insert raised. The BigQuery client raises, rather than returning row errors, when the whole request fails (missing table, no permission, BigQuery unavailable), so the README's promise that the audit is written even when the events insert fails only held for row errors. The audit row is now written with action `failed` and the exception's type, and the error is re-raised so Pub/Sub still retries.
- A failed events insert was audited as `ingested`. It is now `failed`, and a batch insert marks only the rows BigQuery reported as `failed`.

### Added

- Six BigQuery writer tests and one subscriber test for failed inserts.

## 2026-12-27

### Added

- Ruff configuration in `pyproject.toml` with an explicit rule set (`E4`, `E7`, `E9`, `F`, `W`, `I`, `UP`, `B`), so `ruff check .` gives the same result on any machine and ruff version.
- GitHub Actions workflow (`.github/workflows/ci.yml`) that runs `ruff check .` and the test suite on pushes to main and on pull requests.
- Two BigQuery writer tests: the client is built once, lazily, for the configured project, and a missing `google-cloud-bigquery` gives a clear error.

### Changed

- Fixed the 44 lint findings: unused imports, import order, `X | None` annotations, `datetime.UTC`, and `raise ... from` when an `except` block raises an `HTTPException`. No behaviour change.

## 2026-12-26

### Fixed

- An LLM reply that was valid JSON of the wrong shape made enrichment raise, so the subscriber answered 500 and Pub/Sub redelivered the message, calling the LLM again each time. This happened for a list, string or number instead of an object, for a `null`, list or object confidence, and for a list or object as the category, subcategory or urgency. Such replies now fall back to `unknown` with an `enrichment_parse_error` summary and the message is acked. Errors from the LLM call itself still answer 500 so Pub/Sub retries.
- A confidence of `NaN`, `Infinity` or `true` was stored as 1.0. It is now treated as an unusable reply.
- A `null` summary was stored as the text `None`; a summary that is not a string is now stored empty.
- The Markdown fence around a reply was removed with `lstrip("```json")`, which strips a set of characters rather than a prefix, so an upper-case ```` ```JSON ```` fence was left in and the reply was lost. The fence is now removed only when it wraps the whole reply, whatever its language tag.

### Added

- 43 enrichment tests for reply shapes, confidence values and fences, and three subscriber tests that push a message through the real `enrich()` with a stub LLM.

## 2026-12-21

### Fixed

- Any ten digits were flagged as a phone number, so every ten-digit Unix timestamp (such as `1728000000`) added `phone` to `pii_fields_detected`. Phone detection now follows the North American Numbering Plan: the area code and exchange each start with 2 to 9, which rules out every timestamp from 2001 to 2033.
- `+15552345678` was not detected as a phone number; it now is.
- Every phone number hashed to the same value (the SHA-256 of an empty string), because the pattern's capturing group made `findall()` return the optional `+1` prefix instead of the number. Different numbers now give different PII hashes.

### Added

- `tests/test_phone.py`: 26 tests covering eleven phone formats, timestamps in seconds, milliseconds and with fractions, invalid area and exchange codes, longer and shorter digit runs, and the PII hash.

## 2026-12-15

### Fixed

- Payment amounts were read with a size guess: anything under 1000 counted as dollars and anything else as cents, whichever field it came in. `{"amount": 1500.0}` was stored as 1500 cents, `{"amount_cents": 500}` as 50000, `{"amount": 19.99}` as 1998 and `{"amount": 0}` as no amount. `amount` is now always dollars and `amount_cents` always cents. Dollars are converted with `Decimal` and rounded half up, so `19.99` gives 1999.
- An amount of `"Infinity"` or a number too large for a float raised `OverflowError`, so the subscriber answered 500 and Pub/Sub kept redelivering the message. Such amounts, and any that would not fit a BigQuery INTEGER of cents, are now stored as `NULL` with an `amount_parse_error`, and the message is acked.
- When both `amount` and `amount_cents` are present and disagree, `amount_cents` is kept and an `amount_conflict` parse error says so.
- The enrichment prompt showed a zero amount as `none`; it now shows `0`.

### Added

- `tests/test_amount.py` (41 tests) and four subscriber tests for amounts.

## 2026-12-11

### Fixed

- A Pub/Sub message whose data was valid JSON but not an object (a list, string, number, `true`/`false` or `null`) made the parser raise `AttributeError`, so the subscriber answered 500 and Pub/Sub kept redelivering the message. The parser now returns an `UNKNOWN` event with the parse error `decode_error: expected a JSON object, got <type>`, as it already did for bytes that are not JSON, and the subscriber records it and acks with 200.

### Added

- `tests/test_subscriber.py`: push endpoint tests with stub enrichment and a stub BigQuery writer, covering an ordinary event and four non-object messages.
- Five parser tests for non-object JSON.

## 2026-11-09

### Fixed

- The aggregator's `POST /run` put the `target_date` from the request body straight into its SQL, so a value such as `2026-11-01' OR TRUE OR '` changed both queries (the PHI review query would then list PHI event IDs from every day). `target_date` must now be a real date written as `YYYY-MM-DD` and is passed to BigQuery as a DATE query parameter; anything else, or a body that is not a JSON object, gets a 400 before any query runs.
- Re-running the aggregation for a day (a Cloud Scheduler retry or a backfill) inserted a second copy of that day's summary rows. The summary write is now a single `MERGE` that replaces the day's rows.
- The summary query grouped on the raw `category` and `urgency` columns while writing them as `COALESCE(..., 'unknown')`, so an event with no category and one with category `unknown` could be counted in two rows with the same key. It now groups on the written values.

### Added

- `tests/test_aggregator.py`: 17 tests with a stub BigQuery client covering the date check, the query parameter, the default date and the shape of the summary write.

## 2026-10-06

### Fixed

- Neither Cloud Run service could start. The Python code lived at the repo root while every module imported `tributary.*`, so `uvicorn tributary.pipeline.subscriber:app` failed with `ModuleNotFoundError: No module named 'tributary'`, both from the README quickstart and inside the Docker images. The tests only passed because pytest happened to put the parent folder on `sys.path` when the checkout was named `tributary`; in a checkout with any other name (Cloud Build uses `/workspace`) test collection failed too. The code now lives in a `tributary/` package directory.
- The Dockerfiles now copy only the `tributary/` package instead of the whole build context, and a `.dockerignore` keeps `.env`, `.venv` and `.git` out of the context.

### Added

- `tests/test_service_startup.py`: both services import in a fresh interpreter from the repo root and from the layout each Dockerfile builds, and both `/health` endpoints answer.
- `PROGRESS.md` with the known issues found while checking the code.
- README: corrected project structure and test counts, a note on what the local push example needs, and a status and known limits section.

### Removed

- `infra/__init__.py` (`infra/` holds YAML, not Python).
