"""Amount normalisation: the field name says the unit, never the size of the number."""
import json

import pytest

from tributary.enrichment.llm import _build_prompt
from tributary.parser.event import parse


def msg(payload: dict) -> bytes:
    return json.dumps(payload).encode()


def amount_of(payload: dict):
    event = parse(msg({"type": "payment", **payload}), "t")
    return event.amount_cents, event.parse_errors


# ── `amount` is dollars, whatever its size ─────────────────────────────────────

@pytest.mark.parametrize(
    "value, cents",
    [
        (1500.0, 150000),      # used to be read as 1500 cents
        (1000, 100000),
        (999.99, 99999),
        (19.99, 1999),         # used to become 1998 through float truncation
        (0.29, 29),            # 0.29 * 100 is 28.999... as a float
        (4.35, 435),
        (12345.67, 1234567),
        ("19.99", 1999),       # numeric strings are accepted
        (-25.5, -2550),        # refunds keep their sign
        (0, 0),                # used to be dropped as None
        (0.0, 0),
    ],
)
def test_amount_is_dollars(value, cents):
    got, errors = amount_of({"amount": value})
    assert got == cents
    assert errors == []


def test_amount_sub_cent_rounds_half_up():
    assert amount_of({"amount": 10.005})[0] == 1001
    assert amount_of({"amount": 10.004})[0] == 1000


# ── `amount_cents` is cents, whatever its size ─────────────────────────────────

@pytest.mark.parametrize(
    "value, cents",
    [
        (500, 500),            # used to be read as dollars and become 50000
        (999, 999),
        (5000, 5000),
        (0, 0),
        (-120, -120),
        (250.0, 250),          # a whole number written as a float is fine
        ("750", 750),
    ],
)
def test_amount_cents_is_cents(value, cents):
    got, errors = amount_of({"amount_cents": value})
    assert got == cents
    assert errors == []


def test_fractional_amount_cents_is_a_parse_error():
    got, errors = amount_of({"amount_cents": 12.5})
    assert got is None
    assert any(e.startswith("amount_parse_error") for e in errors)


# ── Values that are not amounts ────────────────────────────────────────────────

@pytest.mark.parametrize("value", [True, False, "$19.99", "", "NaN", "Infinity", [1], {"v": 1}])
def test_non_numeric_amount_is_a_parse_error(value):
    got, errors = amount_of({"amount": value})
    assert got is None
    assert any(e.startswith("amount_parse_error") for e in errors)


@pytest.mark.parametrize(
    "payload",
    [
        {"amount": "1e999999999"},       # used to raise OverflowError
        {"amount": 1e300},
        {"amount": 1e17},                # 1e19 cents does not fit BigQuery INTEGER
        {"amount_cents": "1e30"},
        {"amount_cents": 2**63},
        {"amount_cents": -(2**63) - 1},
    ],
)
def test_amount_too_large_for_bigquery_is_a_parse_error(payload):
    got, errors = amount_of(payload)
    assert got is None
    assert any(e.startswith("amount_parse_error") for e in errors)


def test_largest_amounts_that_fit_bigquery_are_kept():
    assert amount_of({"amount_cents": 2**63 - 1}) == (2**63 - 1, [])
    assert amount_of({"amount_cents": -(2**63)}) == (-(2**63), [])
    assert amount_of({"amount": "92233720368547758.07"}) == (2**63 - 1, [])


def test_null_amount_is_no_amount():
    got, errors = amount_of({"amount": None})
    assert got is None
    assert errors == []


# ── Both fields present ────────────────────────────────────────────────────────

def test_both_fields_agreeing_is_fine():
    got, errors = amount_of({"amount": 19.99, "amount_cents": 1999})
    assert got == 1999
    assert errors == []


def test_both_fields_disagreeing_keeps_cents_and_records_conflict():
    got, errors = amount_of({"amount": 19.99, "amount_cents": 500})
    assert got == 500
    assert any(e.startswith("amount_conflict") for e in errors)


def test_amount_cents_used_when_amount_is_invalid():
    got, errors = amount_of({"amount": "n/a", "amount_cents": 500})
    assert got == 500
    assert any(e.startswith("amount_parse_error") for e in errors)


# ── A zero amount reaches the enrichment prompt as 0, not "none" ──────────────

def test_zero_amount_shown_in_prompt():
    event = parse(msg({"type": "payment", "amount": 0}), "t")
    assert "- amount_cents: 0\n" in _build_prompt(event)


def test_missing_amount_shown_as_none_in_prompt():
    event = parse(msg({"type": "payment"}), "t")
    assert "- amount_cents: none\n" in _build_prompt(event)
