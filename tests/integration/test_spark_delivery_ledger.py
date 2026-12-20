from datetime import date

import pytest
from broad_data import PAYMENT_ONE_FIRST, PAYMENT_ONE_SECOND, PAYMENT_TWO
from event_store import store_events
from pyspark.sql import functions as sf

from db_generator.application.ports import (
    DeliveryResult,
    PendingDelivery,
    Review,
    TransactionWindow,
)
from db_generator.application.write_pending_broads import WritePendingBroads
from db_generator.domain.errors import InvalidValueError
from db_generator.infrastructure.pipeline_settings import FileMode
from db_generator.infrastructure.review_marks import ReviewMarks
from db_generator.infrastructure.spark_delivery_ledger import SparkDeliveryLedger

MARCH_5 = date(2024, 3, 5)
MARCH_6 = date(2024, 3, 6)
FIRST_INGESTION = "2024-03-05 10:00:00.123456"
SECOND_INGESTION = "2024-03-05 11:30:00.000001"
DEFINITION = "broad_fijo"


def result(records=1, file_size=100, location="/volumen/fijo/BROAD.txt"):
    return DeliveryResult(location, records, file_size)


@pytest.fixture
def micros(spark):
    """Los microsegundos de una hora de ingesta, como los calcula la vista."""

    def convert(timestamp):
        return spark.sql(f"SELECT unix_micros(to_timestamp('{timestamp}')) AS value").first().value

    return convert


@pytest.fixture
def ledger_for(spark, pipeline_tables):
    def build(file_mode=FileMode.INCREMENTAL, lookback_days=1):
        return SparkDeliveryLedger(spark, "spark_catalog", file_mode, lookback_days)

    return build


@pytest.fixture
def ledger(ledger_for):
    return ledger_for()


@pytest.fixture
def new_only_ledger(ledger_for):
    return ledger_for(FileMode.NEW_ONLY)


class CountingWriter:
    """Escribe lo que escribiría el motor sin archivos: cuenta lo que la vista da en la ventana."""

    def __init__(self, spark, failing_day=None):
        self._spark = spark
        self.failing_day = failing_day

    def execute(self, definition, delivery):
        window = delivery.window
        if window.payment_date == self.failing_day:
            raise InvalidValueError("Campo 'service_name': el valor excede la longitud (40).")
        in_window = self._spark.table("broads.broad_transaction").where(
            (sf.col("payment_date") == window.payment_date)
            & (sf.col("ingestion_order") > window.ingested_after)
            & (sf.col("ingestion_order") <= window.ingested_until)
        )
        return DeliveryResult(f"/volumen/{window.payment_date}", in_window.count(), 100)


@pytest.fixture
def deliver(spark):
    """Una pasada completa: revisa, registra cada día pendiente y cierra la revisión."""
    writer = CountingWriter(spark)

    def run(ledger, definition=DEFINITION, file_size=100):
        review = ledger.review(definition)
        for delivery in review.pending:
            counted = writer.execute(definition, delivery)
            written = DeliveryResult(counted.location, counted.records, file_size)
            ledger.record(definition, delivery, written)
        ledger.close_review(definition, review.reviewed_until)
        return review

    return run


def test_a_day_with_accepted_transactions_is_pending_from_the_start(spark, ledger, micros):
    store_events(spark, [PAYMENT_ONE_FIRST, PAYMENT_ONE_SECOND], FIRST_INGESTION)

    assert ledger.review(DEFINITION) == Review(
        (PendingDelivery(TransactionWindow(MARCH_5, 0, micros(FIRST_INGESTION))),),
        micros(FIRST_INGESTION),
    )


def test_a_day_stops_being_pending_once_recorded(spark, ledger, micros):
    store_events(spark, [PAYMENT_ONE_FIRST], FIRST_INGESTION)
    [pending] = ledger.review(DEFINITION).pending

    ledger.record(DEFINITION, pending, result(records=1, file_size=408))

    assert ledger.review(DEFINITION).pending == ()
    row = spark.table("broads.t13_file_delivery").first()
    assert (row.definition, row.file_mode, row.payment_date, row.file_sequence) == (
        DEFINITION,
        "incremental",
        MARCH_5,
        0,
    )
    assert (row.ingested_after, row.ingested_until) == (0, micros(FIRST_INGESTION))
    assert (row.location, row.records, row.day_records, row.file_size) == (
        "/volumen/fijo/BROAD.txt",
        1,
        1,
        408,
    )
    assert row.delivered_at is not None


def test_the_next_window_starts_where_the_previous_ended_with_the_file_size(spark, ledger, micros):
    store_events(spark, [PAYMENT_ONE_FIRST], FIRST_INGESTION)
    [first] = ledger.review(DEFINITION).pending
    ledger.record(DEFINITION, first, result(records=1, file_size=408))

    store_events(spark, [PAYMENT_ONE_SECOND], SECOND_INGESTION)

    assert ledger.review(DEFINITION).pending == (
        PendingDelivery(
            TransactionWindow(MARCH_5, micros(FIRST_INGESTION), micros(SECOND_INGESTION)),
            confirmed_bytes=408,
            delivered_records=1,
        ),
    )


def test_windows_across_passes_have_no_gaps_and_no_overlaps(spark, ledger, micros, deliver):
    arrivals = ["2024-03-05 10:00:00.000001", "2024-03-05 10:00:00.000002", SECOND_INGESTION]
    windows = []
    for number, arrival in enumerate(arrivals, start=1):
        store_events(spark, [{**PAYMENT_ONE_FIRST, "transaction_id": f"T{number}"}], arrival)
        [pending] = deliver(ledger, file_size=number * 10).pending
        windows.append(pending.window)

    assert [(w.ingested_after, w.ingested_until) for w in windows] == [
        (0, micros(arrivals[0])),
        (micros(arrivals[0]), micros(arrivals[1])),
        (micros(arrivals[1]), micros(arrivals[2])),
    ]


def test_a_transaction_ingested_while_delivering_stays_for_the_next_pass(spark, ledger, micros):
    store_events(spark, [PAYMENT_ONE_FIRST], FIRST_INGESTION)
    [pending] = ledger.review(DEFINITION).pending  # se lee antes de generar
    store_events(spark, [PAYMENT_ONE_SECOND], "2024-03-05 10:00:00.123457")

    ledger.record(DEFINITION, pending, result(records=1, file_size=408))

    assert ledger.review(DEFINITION).pending == (
        PendingDelivery(
            TransactionWindow(
                MARCH_5, micros(FIRST_INGESTION), micros("2024-03-05 10:00:00.123457")
            ),
            confirmed_bytes=408,
            delivered_records=1,
        ),
    )


def test_each_definition_keeps_its_own_count(spark, ledger):
    store_events(spark, [PAYMENT_ONE_FIRST], FIRST_INGESTION)
    [pending] = ledger.review(DEFINITION).pending

    ledger.record(DEFINITION, pending, result(file_size=408))

    assert ledger.review(DEFINITION).pending == ()
    assert ledger.review("broad_datalake").pending == (pending,)


def test_the_last_record_of_a_day_is_the_one_that_counts(spark, ledger, micros, deliver):
    store_events(spark, [PAYMENT_ONE_FIRST], FIRST_INGESTION)
    deliver(ledger, file_size=408)
    store_events(spark, [PAYMENT_ONE_SECOND], SECOND_INGESTION)
    deliver(ledger, file_size=816)
    store_events(spark, [PAYMENT_TWO], "2024-03-05 12:00:00")

    [third] = ledger.review(DEFINITION).pending

    assert (third.window.ingested_after, third.confirmed_bytes, third.delivered_records) == (
        micros(SECOND_INGESTION),
        816,
        2,
    )


def test_days_come_in_date_order_and_rejected_transactions_do_not_count(spark, ledger):
    next_day = {**PAYMENT_TWO, "payment_date": "2024-03-06"}
    store_events(spark, [next_day, PAYMENT_ONE_FIRST], FIRST_INGESTION)
    spark.sql(
        "INSERT INTO broads.t11_transaction_event (transaction_id, payment_date, rejected_value, "
        "ingested_at) VALUES ('X', DATE'2024-03-07', '{}', current_timestamp())"
    )

    days = [pending.window.payment_date for pending in ledger.review(DEFINITION).pending]

    assert days == [MARCH_5, MARCH_6]


def test_a_repeated_transaction_alone_is_not_pending(spark, ledger, deliver):
    store_events(spark, [PAYMENT_ONE_FIRST], FIRST_INGESTION)
    deliver(ledger)

    store_events(spark, [PAYMENT_ONE_FIRST], SECOND_INGESTION)

    assert ledger.review(DEFINITION).pending == ()


def test_a_repeated_transaction_next_to_a_new_one_counts_only_the_new_one(
    spark, ledger, micros, deliver
):
    store_events(spark, [PAYMENT_ONE_FIRST], FIRST_INGESTION)
    deliver(ledger, file_size=408)

    store_events(spark, [PAYMENT_ONE_FIRST, PAYMENT_ONE_SECOND], SECOND_INGESTION)

    [pending] = ledger.review(DEFINITION).pending
    assert (pending.delivered_records, pending.skipped_records) == (1, 0)
    assert pending.window == TransactionWindow(
        MARCH_5, micros(FIRST_INGESTION), micros(SECOND_INGESTION)
    )


def test_the_whole_day_goes_from_zero_to_the_last_arrival(spark, ledger, micros):
    store_events(spark, [PAYMENT_ONE_FIRST], FIRST_INGESTION)
    store_events(spark, [PAYMENT_ONE_SECOND], SECOND_INGESTION)
    store_events(spark, [{**PAYMENT_TWO, "payment_date": "2024-03-06"}], "2024-03-06 08:00:00")

    assert ledger.to_rebuild(DEFINITION, MARCH_5) == [
        PendingDelivery(TransactionWindow(MARCH_5, 0, micros(SECOND_INGESTION)))
    ]


def test_a_day_without_transactions_has_an_empty_whole_day(ledger):
    assert ledger.to_rebuild(DEFINITION, MARCH_5) == [
        PendingDelivery(TransactionWindow(MARCH_5, 0, 0))
    ]


def test_after_a_rebuild_the_next_pass_continues_from_the_rebuilt_file(
    spark, ledger, micros, deliver
):
    store_events(spark, [PAYMENT_ONE_FIRST], FIRST_INGESTION)
    deliver(ledger, file_size=408)
    store_events(spark, [PAYMENT_ONE_SECOND], SECOND_INGESTION)

    [whole_day] = ledger.to_rebuild(DEFINITION, MARCH_5)
    ledger.record(DEFINITION, whole_day, result(records=2, file_size=700))
    assert ledger.review(DEFINITION).pending == ()

    store_events(spark, [PAYMENT_TWO], "2024-03-05 12:00:00")

    [next_pass] = ledger.review(DEFINITION).pending
    assert (next_pass.window.ingested_after, next_pass.confirmed_bytes) == (
        micros(SECOND_INGESTION),
        700,
    )
    assert next_pass.delivered_records == 2


def test_a_transaction_confirmed_late_by_an_overlapping_ingestion_is_reported(spark, ledger):
    store_events(spark, [PAYMENT_ONE_FIRST], SECOND_INGESTION)
    [first] = ledger.review(DEFINITION).pending
    ledger.record(DEFINITION, first, result(records=1, file_size=410))

    # Esta ingesta empezó antes, pero sus filas aparecen después de escribir el archivo.
    store_events(spark, [PAYMENT_ONE_SECOND], FIRST_INGESTION)

    [pending] = ledger.review(DEFINITION).pending
    assert (pending.delivered_records, pending.skipped_records) == (1, 1)


def test_rebuilding_the_file_settles_the_count(spark, ledger):
    store_events(spark, [PAYMENT_ONE_FIRST], SECOND_INGESTION)
    [first] = ledger.review(DEFINITION).pending
    ledger.record(DEFINITION, first, result(records=1, file_size=410))
    store_events(spark, [PAYMENT_ONE_SECOND], FIRST_INGESTION)

    [whole_day] = ledger.to_rebuild(DEFINITION, MARCH_5)
    ledger.record(DEFINITION, whole_day, result(records=2, file_size=820))

    assert ledger.review(DEFINITION).pending == ()


def test_new_only_numbers_the_files_of_a_day_from_one_with_nothing_to_keep(
    spark, new_only_ledger, micros
):
    store_events(spark, [PAYMENT_ONE_FIRST], FIRST_INGESTION)

    [first] = new_only_ledger.review(DEFINITION).pending

    assert first == PendingDelivery(
        TransactionWindow(MARCH_5, 0, micros(FIRST_INGESTION)), sequence=1
    )


def test_new_only_the_next_file_is_the_next_number_and_only_has_what_is_new(
    spark, new_only_ledger, micros, deliver
):
    store_events(spark, [PAYMENT_ONE_FIRST], FIRST_INGESTION)
    deliver(new_only_ledger, file_size=408)
    store_events(spark, [PAYMENT_ONE_SECOND], SECOND_INGESTION)

    [second] = new_only_ledger.review(DEFINITION).pending

    assert second == PendingDelivery(
        TransactionWindow(MARCH_5, micros(FIRST_INGESTION), micros(SECOND_INGESTION)),
        sequence=2,
        confirmed_bytes=0,
        delivered_records=1,
    )


def test_new_only_records_the_day_count_and_the_file_number(spark, new_only_ledger, deliver):
    store_events(spark, [PAYMENT_ONE_FIRST], FIRST_INGESTION)
    deliver(new_only_ledger, file_size=408)
    store_events(spark, [PAYMENT_ONE_SECOND], SECOND_INGESTION)
    deliver(new_only_ledger, file_size=204)

    rows = spark.table("broads.t13_file_delivery").orderBy("file_sequence").collect()

    assert [
        (r.file_mode, r.file_sequence, r.records, r.day_records, r.file_size) for r in rows
    ] == [
        ("new_only", 1, 1, 1, 408),
        ("new_only", 2, 1, 2, 204),
    ]


def test_new_only_a_delivery_that_was_not_recorded_reuses_its_number(
    spark, new_only_ledger, micros, deliver
):
    store_events(spark, [PAYMENT_ONE_FIRST], FIRST_INGESTION)
    deliver(new_only_ledger)
    store_events(spark, [PAYMENT_ONE_SECOND], SECOND_INGESTION)
    [cut] = new_only_ledger.review(DEFINITION).pending  # se escribió, pero no se registró
    store_events(spark, [PAYMENT_TWO], "2024-03-05 12:00:00")

    [retried] = new_only_ledger.review(DEFINITION).pending

    assert retried.sequence == cut.sequence == 2
    assert retried.window == TransactionWindow(
        MARCH_5, micros(FIRST_INGESTION), micros("2024-03-05 12:00:00")
    )


def test_new_only_a_repeated_transaction_alone_is_not_pending(spark, new_only_ledger, deliver):
    store_events(spark, [PAYMENT_ONE_FIRST], FIRST_INGESTION)
    deliver(new_only_ledger)

    store_events(spark, [PAYMENT_ONE_FIRST], SECOND_INGESTION)

    assert new_only_ledger.review(DEFINITION).pending == ()


def test_new_only_a_transaction_confirmed_late_is_reported(spark, new_only_ledger, deliver):
    store_events(spark, [PAYMENT_ONE_FIRST], SECOND_INGESTION)
    deliver(new_only_ledger)

    store_events(spark, [PAYMENT_ONE_SECOND], FIRST_INGESTION)

    [pending] = new_only_ledger.review(DEFINITION).pending
    assert (pending.delivered_records, pending.skipped_records) == (1, 1)


def test_new_only_rebuilds_each_registered_file_with_its_window_in_order(
    spark, new_only_ledger, micros, deliver
):
    store_events(spark, [PAYMENT_ONE_FIRST], FIRST_INGESTION)
    deliver(new_only_ledger)
    store_events(spark, [PAYMENT_ONE_SECOND], SECOND_INGESTION)
    deliver(new_only_ledger)

    assert new_only_ledger.to_rebuild(DEFINITION, MARCH_5) == [
        PendingDelivery(TransactionWindow(MARCH_5, 0, micros(FIRST_INGESTION)), sequence=1),
        PendingDelivery(
            TransactionWindow(MARCH_5, micros(FIRST_INGESTION), micros(SECOND_INGESTION)),
            sequence=2,
        ),
    ]


def test_new_only_without_registered_files_there_is_nothing_to_rebuild(spark, new_only_ledger):
    store_events(spark, [PAYMENT_ONE_FIRST], FIRST_INGESTION)

    assert new_only_ledger.to_rebuild(DEFINITION, MARCH_5) == []


def test_new_only_after_a_rebuild_the_next_pass_goes_to_the_next_number(
    spark, new_only_ledger, micros, deliver
):
    store_events(spark, [PAYMENT_ONE_FIRST], FIRST_INGESTION)
    deliver(new_only_ledger)
    store_events(spark, [PAYMENT_ONE_SECOND], SECOND_INGESTION)
    deliver(new_only_ledger)
    for delivered, delivery in enumerate(new_only_ledger.to_rebuild(DEFINITION, MARCH_5)):
        rebuilt = PendingDelivery(delivery.window, delivery.sequence, delivered_records=delivered)
        new_only_ledger.record(DEFINITION, rebuilt, result())
    assert new_only_ledger.review(DEFINITION).pending == ()
    store_events(spark, [PAYMENT_TWO], "2024-03-05 12:00:00")

    [next_pass] = new_only_ledger.review(DEFINITION).pending

    assert (next_pass.sequence, next_pass.window.ingested_after) == (3, micros(SECOND_INGESTION))
    assert next_pass.delivered_records == 2


def test_each_mode_keeps_its_own_count(spark, ledger_for, deliver):
    incremental = ledger_for(FileMode.INCREMENTAL)
    new_only = ledger_for(FileMode.NEW_ONLY)
    store_events(spark, [PAYMENT_ONE_FIRST], FIRST_INGESTION)

    deliver(incremental, file_size=408)

    assert incremental.review(DEFINITION).pending == ()
    [pending] = new_only.review(DEFINITION).pending
    assert (pending.sequence, pending.window.ingested_after) == (1, 0)


def test_each_mode_keeps_its_own_review_mark(spark, ledger_for, deliver):
    incremental = ledger_for(FileMode.INCREMENTAL)
    new_only = ledger_for(FileMode.NEW_ONLY)
    store_events(spark, [PAYMENT_ONE_FIRST], "2024-03-05 10:00:00")
    next_day = {**PAYMENT_TWO, "payment_date": "2024-03-20"}
    store_events(spark, [next_day], "2024-03-20 09:00:00")

    deliver(incremental)

    assert incremental.days_touched(DEFINITION) == [date(2024, 3, 20)]
    assert new_only.days_touched(DEFINITION) == [MARCH_5, date(2024, 3, 20)]


def test_the_review_closes_at_the_last_arrival_and_saves_it_as_the_mark(
    spark, ledger, micros, deliver
):
    store_events(spark, [PAYMENT_ONE_FIRST], FIRST_INGESTION)
    store_events(spark, [PAYMENT_ONE_SECOND], SECOND_INGESTION)

    review = deliver(ledger)

    assert review.reviewed_until == micros(SECOND_INGESTION)
    marks = ReviewMarks(spark, "spark_catalog")
    assert marks.last(f"delivery/incremental/{DEFINITION}") == micros(SECOND_INGESTION)
    assert marks.last("delivery/incremental/broad_datalake") is None


def test_a_review_with_nothing_to_look_at_keeps_the_previous_mark(spark, ledger, micros):
    assert ledger.review(DEFINITION) == Review((), 0)
    store_events(spark, [PAYMENT_ONE_FIRST], FIRST_INGESTION)
    ledger.close_review(DEFINITION, micros("2024-04-01 00:00:00"))

    assert ledger.review(DEFINITION) == Review((), micros("2024-04-01 00:00:00"))


def test_without_a_mark_every_day_is_looked_at(spark, ledger):
    store_events(spark, [PAYMENT_ONE_FIRST], "2024-01-02 10:00:00")
    store_events(spark, [{**PAYMENT_TWO, "payment_date": "2024-03-06"}], "2024-03-06 10:00:00")

    assert ledger.days_touched(DEFINITION) == [MARCH_5, MARCH_6]


def test_a_day_delivered_long_ago_is_not_looked_at_again(spark, ledger, deliver):
    store_events(spark, [PAYMENT_ONE_FIRST], "2024-03-05 10:00:00")
    deliver(ledger)
    march_20 = {**PAYMENT_TWO, "payment_date": "2024-03-20"}
    store_events(spark, [march_20], "2024-03-20 09:00:00")
    deliver(ledger)  # la marca pasa al 20 a las 9:00; con 1 día de margen mira desde el 19
    march_21 = {**PAYMENT_TWO, "transaction_id": "T-21", "payment_date": "2024-03-21"}
    store_events(spark, [march_21], "2024-03-21 08:00:00")

    assert ledger.days_touched(DEFINITION) == [date(2024, 3, 20), date(2024, 3, 21)]


def test_a_late_arrival_inside_the_margin_is_still_looked_at(spark, ledger, deliver):
    store_events(spark, [PAYMENT_ONE_FIRST], "2024-03-05 10:00:00")
    deliver(ledger)
    store_events(
        spark,
        [{**PAYMENT_TWO, "transaction_id": "T-NEXT", "payment_date": "2024-03-20"}],
        "2024-03-20 09:00:00",
    )
    deliver(ledger)  # marca: 20 a las 9:00

    # Una ingesta que empezó antes de la marca y confirmó después.
    store_events(spark, [PAYMENT_ONE_SECOND], "2024-03-19 20:00:00")

    assert ledger.days_touched(DEFINITION) == [MARCH_5, date(2024, 3, 20)]
    [pending] = ledger.review(DEFINITION).pending
    assert pending.window.payment_date == MARCH_5


def test_a_payment_with_a_very_old_date_that_arrives_today_is_delivered(
    spark, ledger, micros, deliver
):
    store_events(spark, [PAYMENT_ONE_FIRST], "2024-03-05 10:00:00")
    deliver(ledger)
    store_events(
        spark,
        [{**PAYMENT_TWO, "transaction_id": "T-OLD", "payment_date": "2023-06-15"}],
        "2024-03-20 09:00:00",
    )

    [pending] = ledger.review(DEFINITION).pending

    assert pending.window == TransactionWindow(date(2023, 6, 15), 0, micros("2024-03-20 09:00:00"))


def test_after_several_days_without_passes_nothing_is_lost(spark, ledger, micros, deliver):
    store_events(spark, [PAYMENT_ONE_FIRST], "2024-03-05 10:00:00")
    deliver(ledger)
    arrivals = [f"2024-03-{day:02d} 09:00:00" for day in range(6, 15)]
    for day, arrival in enumerate(arrivals, start=6):
        event = {**PAYMENT_TWO, "transaction_id": f"T-{day}", "payment_date": f"2024-03-{day:02d}"}
        store_events(spark, [event], arrival)

    review = ledger.review(DEFINITION)

    assert [p.window.payment_date for p in review.pending] == [
        date(2024, 3, day) for day in range(6, 15)
    ]
    assert review.reviewed_until == micros(arrivals[-1])


def test_a_day_that_fails_is_found_again_in_every_pass_while_the_others_move_on(spark, ledger):
    store_events(spark, [PAYMENT_ONE_FIRST], "2024-03-05 10:00:00")
    failing = CountingWriter(spark, failing_day=MARCH_5)
    pass_ = WritePendingBroads(failing, ledger)

    delivered_days = []
    for day in range(6, 40, 4):
        event = {**PAYMENT_TWO, "transaction_id": f"T-{day}", "payment_date": f"2024-03-{day:02d}"}
        if day > 31:
            event = {**event, "payment_date": f"2024-04-{day - 31:02d}"}
        store_events(spark, [event], f"{event['payment_date']} 09:00:00")
        outcome = pass_.execute([DEFINITION])
        assert [f.payment_date for f in outcome.failures] == [MARCH_5]
        delivered_days.extend(b.payment_date for b in outcome.written)

    assert len(delivered_days) == len(set(delivered_days)) == 9  # cada día otro, una sola vez
    failing.failing_day = None
    outcome = pass_.execute([DEFINITION])
    assert [b.payment_date for b in outcome.written] == [MARCH_5]
    assert ledger.review(DEFINITION).pending == ()
