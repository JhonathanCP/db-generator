import json
from dataclasses import fields
from datetime import date
from decimal import Decimal

from simulator_samples import two_debt_events

from payment_simulator.domain.transaction_event import TransactionEvent

EVENT_FIELDS = [
    "transaction_id", "payment_id", "transaction_number", "transaction_count", "payment_date",
    "payment_time", "paid_at", "company_ruc", "company_name", "account_number_hash",
    "account_last4", "service_code", "service_name", "service_category", "channel_code",
    "channel_name", "customer_code", "document_number", "debt_period", "due_date", "currency",
    "transaction_amount", "commission_amount", "net_amount", "payment_amount", "credit_mode",
    "credit_date", "credit_time",
]  # fmt: skip


def test_the_event_has_the_twenty_eight_contract_fields_in_order():
    assert [field.name for field in fields(TransactionEvent)] == EVENT_FIELDS
    assert len(EVENT_FIELDS) == 28


def test_there_is_one_event_per_transaction_with_its_payment_context():
    first, second = two_debt_events()

    assert (first.transaction_id, second.transaction_id) == (
        "P20261219000000101",
        "P20261219000000102",
    )
    assert (first.transaction_number, first.transaction_count) == (1, 2)
    assert first.payment_amount == second.payment_amount == Decimal("150.50")
    assert (first.debt_period, second.debt_period) == ("202611", "202612")
    assert first.company_ruc == "20999000011"
    assert first.channel_code == "YAPE"
    assert first.credit_mode == "BATCH"
    assert (first.credit_date, first.credit_time) == (date(2026, 12, 19), "220000")


def test_to_dict_serialises_amounts_dates_and_integers_for_json():
    first = two_debt_events()[0].to_dict()

    assert list(first) == EVENT_FIELDS
    assert first["transaction_amount"] == "100.50"
    assert first["commission_amount"] == "1.00"
    assert first["net_amount"] == "99.50"
    assert first["payment_amount"] == "150.50"
    assert first["payment_date"] == "2026-12-19"
    assert first["due_date"] == "2027-01-15"
    assert first["credit_date"] == "2026-12-19"
    assert first["paid_at"] == "2026-12-19T10:30:00-05:00"
    assert first["payment_time"] == "103000"
    assert first["transaction_number"] == 1
    assert isinstance(first["transaction_count"], int)
    assert json.loads(json.dumps(first)) == first


def test_amounts_keep_two_decimals_even_when_whole():
    payment_event = two_debt_events()[1].to_dict()

    assert payment_event["transaction_amount"] == "50.00"
