from datetime import date, datetime

import pytest
from broad_data import PAYMENT_ONE_FIRST, PAYMENT_ONE_SECOND, PAYMENT_TWO
from event_store import store_events

from db_generator.application.generation_result import GenerationResult
from db_generator.application.ports import PendingDay
from db_generator.infrastructure.spark_generation_ledger import SparkGenerationLedger

MARCH_5 = date(2024, 3, 5)
FIRST_INGESTION = "2024-03-05 10:00:00.123456"
RESULT = GenerationResult(location="/volumen/fijo/BROAD.txt", records=2)


@pytest.fixture
def ledger(spark, pipeline_tables):
    return SparkGenerationLedger(spark, "spark_catalog")


def test_a_day_with_accepted_transactions_is_pending_with_exact_microseconds(spark, ledger):
    store_events(spark, [PAYMENT_ONE_FIRST, PAYMENT_ONE_SECOND], FIRST_INGESTION)

    assert ledger.pending_days("broad_fijo") == [
        PendingDay(MARCH_5, datetime(2024, 3, 5, 10, 0, 0, 123456))
    ]


def test_a_day_stops_being_pending_once_generated(spark, ledger):
    store_events(spark, [PAYMENT_ONE_FIRST], FIRST_INGESTION)
    [day] = ledger.pending_days("broad_fijo")

    ledger.record("broad_fijo", day, RESULT)

    assert ledger.pending_days("broad_fijo") == []
    row = spark.table("broads.t12_broad_generation").first()
    assert (row.definition, row.payment_date, row.location, row.records) == (
        "broad_fijo",
        MARCH_5,
        RESULT.location,
        2,
    )
    assert row.ingested_until == day.ingested_until
    assert row.generated_at is not None


def test_a_later_transaction_of_the_same_day_makes_it_pending_again(spark, ledger):
    store_events(spark, [PAYMENT_ONE_FIRST], FIRST_INGESTION)
    [day] = ledger.pending_days("broad_fijo")
    ledger.record("broad_fijo", day, RESULT)

    store_events(spark, [PAYMENT_ONE_SECOND], "2024-03-05 11:30:00.000001")

    assert ledger.pending_days("broad_fijo") == [
        PendingDay(MARCH_5, datetime(2024, 3, 5, 11, 30, 0, 1))
    ]


def test_a_transaction_ingested_while_generating_leaves_the_day_pending(spark, ledger):
    store_events(spark, [PAYMENT_ONE_FIRST], FIRST_INGESTION)
    [day] = ledger.pending_days("broad_fijo")  # se lee antes de generar
    store_events(spark, [PAYMENT_ONE_SECOND], "2024-03-05 10:00:00.123457")

    ledger.record("broad_fijo", day, RESULT)

    assert len(ledger.pending_days("broad_fijo")) == 1


def test_each_definition_keeps_its_own_record(spark, ledger):
    store_events(spark, [PAYMENT_ONE_FIRST], FIRST_INGESTION)
    [day] = ledger.pending_days("broad_fijo")

    ledger.record("broad_fijo", day, RESULT)

    assert ledger.pending_days("broad_fijo") == []
    assert ledger.pending_days("broad_datalake") == [day]


def test_days_come_in_date_order_and_rejected_transactions_do_not_count(spark, ledger):
    next_day = {**PAYMENT_TWO, "payment_date": "2024-03-06"}
    store_events(spark, [next_day, PAYMENT_ONE_FIRST], FIRST_INGESTION)
    spark.sql(
        "INSERT INTO broads.t11_transaction_event (transaction_id, payment_date, rejected_value, "
        "ingested_at) VALUES ('X', DATE'2024-03-07', '{}', current_timestamp())"
    )

    days = [day.payment_date for day in ledger.pending_days("broad_fijo")]

    assert days == [MARCH_5, date(2024, 3, 6)]
