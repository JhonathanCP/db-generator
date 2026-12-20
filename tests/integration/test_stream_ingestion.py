import json
from datetime import UTC, date, datetime
from decimal import Decimal

from broad_data import (
    EVENTS,
    PAYMENT_ONE_FIRST,
    PAYMENT_ONE_SECOND,
    PAYMENT_TWO,
    as_jsonl,
)

from db_generator.infrastructure.rejection_review import RejectionReview
from db_generator.infrastructure.transaction_event_table import IngestionResult

EVENT_TABLE = "broads.t11_transaction_event"
BROAD_VIEW = "broads.broad_transaction"


def transaction_ids(spark, relation):
    rows = spark.table(relation).select("transaction_id").collect()
    return sorted(row.transaction_id for row in rows)


def test_accepted_events_keep_their_values_and_types(spark, ingest_events, events_dir):
    large = {
        **PAYMENT_TWO,
        "transaction_id": "TRX000000000000009",
        "net_amount": "9999999999999.99",
    }
    (events_dir / "a.jsonl").write_text(as_jsonl([PAYMENT_ONE_FIRST, large]), encoding="utf-8")

    result = ingest_events()

    assert result == IngestionResult(accepted=2, rejected=0)
    schema = spark.table(EVENT_TABLE).schema
    assert schema["transaction_amount"].dataType.simpleString() == "decimal(15,2)"
    row = spark.table(EVENT_TABLE).where("transaction_id = 'TRX000000000000001'").first()
    paid_at = datetime(2024, 3, 5, 19, 30, 15, tzinfo=UTC).astimezone().replace(tzinfo=None)
    assert row.payment_date == date(2024, 3, 5)
    assert row.paid_at == paid_at
    assert row.transaction_number == 1
    assert row.transaction_amount == Decimal("100.50")
    assert row.company_name == "Distribuidora Ñandú Perú S.A.C."
    assert row.rejected_value is None
    assert row.ingested_at is not None
    big = spark.table(EVENT_TABLE).where("transaction_id = 'TRX000000000000009'").first()
    assert big.net_amount == Decimal("9999999999999.99")


def test_a_second_run_without_new_events_ingests_nothing(ingest_events, events_dir):
    (events_dir / "a.jsonl").write_text(as_jsonl(EVENTS), encoding="utf-8")
    assert ingest_events() == IngestionResult(accepted=3, rejected=0)

    assert ingest_events() == IngestionResult(accepted=0, rejected=0)


def test_a_run_reports_only_its_own_events(ingest_events, events_dir):
    (events_dir / "a.jsonl").write_text(as_jsonl([PAYMENT_ONE_FIRST]), encoding="utf-8")
    ingest_events()
    second_file = as_jsonl([PAYMENT_ONE_SECOND, PAYMENT_TWO])
    (events_dir / "b.jsonl").write_text(second_file, encoding="utf-8")

    assert ingest_events() == IngestionResult(accepted=2, rejected=0)


def test_a_repeated_event_is_stored_but_appears_once_in_the_broad(spark, ingest_events, events_dir):
    (events_dir / "a.jsonl").write_text(as_jsonl(EVENTS), encoding="utf-8")
    (events_dir / "b.jsonl").write_text(as_jsonl([PAYMENT_ONE_FIRST]), encoding="utf-8")

    result = ingest_events()

    assert result.accepted == 4
    assert len(transaction_ids(spark, EVENT_TABLE)) == 4
    assert transaction_ids(spark, BROAD_VIEW) == [
        "TRX000000000000001",
        "TRX000000000000002",
        "TRX000000000000003",
    ]


def test_unreadable_and_incomplete_events_are_kept_as_rejected(spark, ingest_events, events_dir):
    unreadable = "{esto no es json"
    missing_field = {k: v for k, v in PAYMENT_TWO.items() if k != "currency"}
    null_field = {**PAYMENT_TWO, "transaction_id": "TRX000000000000008", "company_ruc": None}
    bad_amount = {**PAYMENT_TWO, "transaction_id": "TRX000000000000007", "net_amount": "abc"}
    lines = [
        json.dumps(PAYMENT_ONE_FIRST),
        unreadable,
        json.dumps(missing_field),
        json.dumps(null_field),
        json.dumps(bad_amount),
    ]
    (events_dir / "a.jsonl").write_text("\n".join(lines) + "\n", encoding="utf-8")

    result = ingest_events()

    assert result == IngestionResult(accepted=1, rejected=4)
    rejected = {
        row.rejected_value
        for row in spark.table(EVENT_TABLE).where("rejected_value IS NOT NULL").collect()
    }
    assert rejected == set(lines[1:])
    assert transaction_ids(spark, BROAD_VIEW) == ["TRX000000000000001"]


def test_unresolved_rejections_count_rejected_rows_without_an_accepted_one(
    spark, ingest_events, events_dir
):
    lines = [
        json.dumps({**PAYMENT_ONE_FIRST, "currency": None}),  # se corrige después
        json.dumps({**PAYMENT_TWO, "currency": None}),  # sigue sin resolver
        "{esto no es json",  # sin identificador
    ]
    (events_dir / "a.jsonl").write_text("\n".join(lines) + "\n", encoding="utf-8")
    ingest_events()
    review = RejectionReview(spark, "spark_catalog", lookback_days=1)
    assert review.unresolved() == 3

    (events_dir / "b.jsonl").write_text(as_jsonl([PAYMENT_ONE_FIRST]), encoding="utf-8")
    ingest_events()

    assert review.unresolved() == 2
