"""Phone number detection: real North American numbers in, timestamps and IDs out."""
import json

import pytest

from tributary.parser.event import parse


def phone_detected(value) -> bool:
    event = parse(json.dumps({"type": "form", "field": value}).encode(), "t")
    return "phone" in event.pii_fields_detected


@pytest.mark.parametrize("value", [
    "555-234-5678",
    "(555) 234-5678",
    "(555)234-5678",
    "555.234.5678",
    "555 234 5678",
    "5552345678",
    "+1 555 234 5678",
    "+1-555-234-5678",
    "+15552345678",
    "1-555-234-5678",
    "call 212-555-0199 after 5",
])
def test_phone_formats_detected(value):
    assert phone_detected(value)


@pytest.mark.parametrize("value", [
    1728000000,              # Unix timestamp, 4 Oct 2024
    "1728000000",
    1000000000,              # Sep 2001
    1999999999,              # May 2033
    1728000000.123,          # timestamp with fractional seconds
    1728000000123,           # millisecond timestamp (13 digits)
    "0552345678",            # area code cannot start with 0
    "155-234-5678",          # or with 1
    "555-123-4567",          # exchange cannot start with 1
    "555-034-5678",          # or with 0
    "555234567",             # nine digits
    "555234567890",          # twelve-digit order number
    "ORD5552345678",         # digits inside an identifier
])
def test_non_phone_numbers_not_detected(value):
    assert not phone_detected(value)


def test_timestamp_alongside_other_pii_only_flags_that_pii():
    payload = {"type": "form", "ssn": "123-45-6789", "ts": 1728000000}
    event = parse(json.dumps(payload).encode(), "t")
    assert event.pii_fields_detected == ["ssn"]


def test_different_phone_numbers_hash_differently():
    """The hash is for deduplication, so two numbers must not collide."""
    def h(phone):
        return parse(json.dumps({"type": "form", "phone": phone}).encode(), "t").pii_hash

    assert h("555-234-5678") is not None
    assert h("555-234-5678") != h("555-987-6543")
    assert h("555-234-5678") == h("555-234-5678")
