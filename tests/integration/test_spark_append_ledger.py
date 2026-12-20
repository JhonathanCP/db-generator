from datetime import date

import pytest
from broad_data import PAYMENT_ONE_FIRST, PAYMENT_ONE_SECOND, PAYMENT_TWO
from event_store import store_events

from db_generator.application.ports import AppendResult, PendingAppend, TransactionWindow
from db_generator.infrastructure.spark_append_ledger import SparkAppendLedger

MARCH_5 = date(2024, 3, 5)
MARCH_6 = date(2024, 3, 6)
FIRST_INGESTION = "2024-03-05 10:00:00.123456"
SECOND_INGESTION = "2024-03-05 11:30:00.000001"


def result(records=1, file_size=100, location="/volumen/fijo/BROAD.txt"):
    return AppendResult(location, records, file_size)


@pytest.fixture
def micros(spark):
    """Los microsegundos de una hora de ingesta, como los calcula la vista."""

    def convert(timestamp):
        return spark.sql(f"SELECT unix_micros(to_timestamp('{timestamp}')) AS value").first().value

    return convert


@pytest.fixture
def ledger(spark, pipeline_tables):
    return SparkAppendLedger(spark, "spark_catalog")


def test_a_day_with_accepted_transactions_is_pending_from_the_start(spark, ledger, micros):
    store_events(spark, [PAYMENT_ONE_FIRST, PAYMENT_ONE_SECOND], FIRST_INGESTION)

    assert ledger.pending("broad_fijo") == [
        PendingAppend(TransactionWindow(MARCH_5, 0, micros(FIRST_INGESTION)), 0)
    ]


def test_a_day_stops_being_pending_once_recorded(spark, ledger, micros):
    store_events(spark, [PAYMENT_ONE_FIRST], FIRST_INGESTION)
    [pending] = ledger.pending("broad_fijo")

    ledger.record("broad_fijo", pending, result(records=1, file_size=408))

    assert ledger.pending("broad_fijo") == []
    row = spark.table("broads.t13_broad_append").first()
    assert (row.definition, row.payment_date, row.ingested_until) == (
        "broad_fijo",
        MARCH_5,
        micros(FIRST_INGESTION),
    )
    assert (row.location, row.records, row.file_size) == ("/volumen/fijo/BROAD.txt", 1, 408)
    assert row.appended_at is not None


def test_the_next_window_starts_where_the_previous_ended_with_the_file_size(spark, ledger, micros):
    store_events(spark, [PAYMENT_ONE_FIRST], FIRST_INGESTION)
    [first] = ledger.pending("broad_fijo")
    ledger.record("broad_fijo", first, result(records=1, file_size=408))

    store_events(spark, [PAYMENT_ONE_SECOND], SECOND_INGESTION)

    assert ledger.pending("broad_fijo") == [
        PendingAppend(
            TransactionWindow(MARCH_5, micros(FIRST_INGESTION), micros(SECOND_INGESTION)),
            confirmed_bytes=408,
            confirmed_records=1,
        )
    ]


def test_windows_across_passes_have_no_gaps_and_no_overlaps(spark, ledger, micros):
    arrivals = ["2024-03-05 10:00:00.000001", "2024-03-05 10:00:00.000002", SECOND_INGESTION]
    windows = []
    for number, arrival in enumerate(arrivals, start=1):
        store_events(spark, [{**PAYMENT_ONE_FIRST, "transaction_id": f"T{number}"}], arrival)
        [pending] = ledger.pending("broad_fijo")
        ledger.record("broad_fijo", pending, result(file_size=number * 10))
        windows.append(pending.window)

    assert [(w.ingested_after, w.ingested_until) for w in windows] == [
        (0, micros(arrivals[0])),
        (micros(arrivals[0]), micros(arrivals[1])),
        (micros(arrivals[1]), micros(arrivals[2])),
    ]


def test_a_transaction_ingested_while_appending_stays_for_the_next_pass(spark, ledger, micros):
    store_events(spark, [PAYMENT_ONE_FIRST], FIRST_INGESTION)
    [pending] = ledger.pending("broad_fijo")  # se lee antes de generar
    store_events(spark, [PAYMENT_ONE_SECOND], "2024-03-05 10:00:00.123457")

    ledger.record("broad_fijo", pending, result(records=1, file_size=408))

    assert ledger.pending("broad_fijo") == [
        PendingAppend(
            TransactionWindow(
                MARCH_5, micros(FIRST_INGESTION), micros("2024-03-05 10:00:00.123457")
            ),
            confirmed_bytes=408,
            confirmed_records=1,
        )
    ]


def test_each_definition_keeps_its_own_count(spark, ledger):
    store_events(spark, [PAYMENT_ONE_FIRST], FIRST_INGESTION)
    [pending] = ledger.pending("broad_fijo")

    ledger.record("broad_fijo", pending, result(file_size=408))

    assert ledger.pending("broad_fijo") == []
    assert ledger.pending("broad_datalake") == [pending]


def test_the_last_record_of_a_day_is_the_one_that_counts(spark, ledger, micros):
    store_events(spark, [PAYMENT_ONE_FIRST], FIRST_INGESTION)
    [first] = ledger.pending("broad_fijo")
    ledger.record("broad_fijo", first, result(file_size=408))
    store_events(spark, [PAYMENT_ONE_SECOND], SECOND_INGESTION)
    [second] = ledger.pending("broad_fijo")
    ledger.record("broad_fijo", second, result(file_size=816))
    store_events(spark, [PAYMENT_TWO], "2024-03-05 12:00:00")

    [third] = ledger.pending("broad_fijo")

    assert (third.window.ingested_after, third.confirmed_bytes) == (micros(SECOND_INGESTION), 816)


def test_days_come_in_date_order_and_rejected_transactions_do_not_count(spark, ledger):
    next_day = {**PAYMENT_TWO, "payment_date": "2024-03-06"}
    store_events(spark, [next_day, PAYMENT_ONE_FIRST], FIRST_INGESTION)
    spark.sql(
        "INSERT INTO broads.t11_transaction_event (transaction_id, payment_date, rejected_value, "
        "ingested_at) VALUES ('X', DATE'2024-03-07', '{}', current_timestamp())"
    )

    days = [pending.window.payment_date for pending in ledger.pending("broad_fijo")]

    assert days == [MARCH_5, MARCH_6]


def test_the_whole_day_goes_from_zero_to_the_last_arrival(spark, ledger, micros):
    store_events(spark, [PAYMENT_ONE_FIRST], FIRST_INGESTION)
    store_events(spark, [PAYMENT_ONE_SECOND], SECOND_INGESTION)
    store_events(spark, [{**PAYMENT_TWO, "payment_date": "2024-03-06"}], "2024-03-06 08:00:00")

    assert ledger.whole_day(MARCH_5) == PendingAppend(
        TransactionWindow(MARCH_5, 0, micros(SECOND_INGESTION)), 0
    )


def test_a_day_without_transactions_has_an_empty_whole_day(spark, ledger):
    assert ledger.whole_day(MARCH_5) == PendingAppend(TransactionWindow(MARCH_5, 0, 0), 0)


def test_after_a_rebuild_the_next_pass_continues_from_the_rebuilt_file(spark, ledger, micros):
    store_events(spark, [PAYMENT_ONE_FIRST], FIRST_INGESTION)
    [first] = ledger.pending("broad_fijo")
    ledger.record("broad_fijo", first, result(file_size=408))
    store_events(spark, [PAYMENT_ONE_SECOND], SECOND_INGESTION)

    whole_day = ledger.whole_day(MARCH_5)
    ledger.record("broad_fijo", whole_day, result(records=2, file_size=700))
    assert ledger.pending("broad_fijo") == []

    store_events(spark, [PAYMENT_TWO], "2024-03-05 12:00:00")

    [next_pass] = ledger.pending("broad_fijo")
    assert (next_pass.window.ingested_after, next_pass.confirmed_bytes) == (
        micros(SECOND_INGESTION),
        700,
    )


def test_a_transaction_confirmed_late_by_an_overlapping_ingestion_is_reported(spark, ledger):
    store_events(spark, [PAYMENT_ONE_FIRST], SECOND_INGESTION)
    [first] = ledger.pending("broad_fijo")
    ledger.record("broad_fijo", first, result(records=1, file_size=410))

    # Esta ingesta empezó antes, pero sus filas aparecen después de escribir el archivo.
    store_events(spark, [PAYMENT_ONE_SECOND], FIRST_INGESTION)

    [pending] = ledger.pending("broad_fijo")
    assert (pending.confirmed_records, pending.skipped_records) == (1, 1)


def test_rebuilding_the_file_settles_the_count(spark, ledger):
    store_events(spark, [PAYMENT_ONE_FIRST], SECOND_INGESTION)
    [first] = ledger.pending("broad_fijo")
    ledger.record("broad_fijo", first, result(records=1, file_size=410))
    store_events(spark, [PAYMENT_ONE_SECOND], FIRST_INGESTION)

    ledger.record("broad_fijo", ledger.whole_day(MARCH_5), result(records=2, file_size=820))

    assert ledger.pending("broad_fijo") == []
