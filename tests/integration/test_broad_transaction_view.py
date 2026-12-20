"""La vista de la que salen los broads: una fila por transacción, la primera que llegó."""

from broad_data import PAYMENT_ONE_FIRST, PAYMENT_ONE_SECOND
from event_store import store_events

VIEW = "broads.broad_transaction"
FIRST = "2024-03-05 10:00:00.000001"
SECOND = "2024-03-05 11:30:00.000002"
THIRD = "2024-03-06 08:00:00"


def micros(spark, timestamp):
    return spark.sql(f"SELECT unix_micros(to_timestamp('{timestamp}')) AS v").first().v


def arrivals(spark):
    rows = spark.table(VIEW).select("transaction_id", "ingestion_order").collect()
    return {row.transaction_id: row.ingestion_order for row in rows}, len(rows)


def test_an_event_repeated_in_the_same_ingestion_appears_once(spark, pipeline_tables):
    store_events(spark, [PAYMENT_ONE_FIRST, PAYMENT_ONE_FIRST], FIRST)

    found, count = arrivals(spark)

    assert count == 1
    assert found == {PAYMENT_ONE_FIRST["transaction_id"]: micros(spark, FIRST)}


def test_an_event_repeated_in_a_later_ingestion_appears_once_with_the_first_arrival(
    spark, pipeline_tables
):
    store_events(spark, [PAYMENT_ONE_FIRST], FIRST)
    store_events(spark, [PAYMENT_ONE_FIRST, PAYMENT_ONE_SECOND], SECOND)
    store_events(spark, [PAYMENT_ONE_FIRST], THIRD)

    found, count = arrivals(spark)

    assert count == 2
    assert found == {
        PAYMENT_ONE_FIRST["transaction_id"]: micros(spark, FIRST),
        PAYMENT_ONE_SECOND["transaction_id"]: micros(spark, SECOND),
    }


def test_an_event_repeated_in_the_same_and_in_a_later_ingestion_appears_once(
    spark, pipeline_tables
):
    store_events(spark, [PAYMENT_ONE_FIRST, PAYMENT_ONE_FIRST], FIRST)
    store_events(spark, [PAYMENT_ONE_FIRST, PAYMENT_ONE_FIRST], SECOND)

    found, count = arrivals(spark)

    assert count == 1
    assert found == {PAYMENT_ONE_FIRST["transaction_id"]: micros(spark, FIRST)}


def test_a_rejected_row_never_shows_up_and_does_not_hide_the_accepted_one(spark, pipeline_tables):
    spark.sql(
        "INSERT INTO broads.t11_transaction_event (transaction_id, payment_date, rejected_value, "
        "ingested_at) VALUES ('TRX000000000000001', DATE'2024-03-05', '{}', "
        "TIMESTAMP'2024-03-05 09:00:00')"
    )
    store_events(spark, [PAYMENT_ONE_FIRST], FIRST)

    found, count = arrivals(spark)

    assert count == 1
    assert found == {PAYMENT_ONE_FIRST["transaction_id"]: micros(spark, FIRST)}


def test_the_identifiers_of_the_day_are_not_loaded_in_memory(spark, pipeline_tables, capsys):
    store_events(spark, [PAYMENT_ONE_FIRST], FIRST)

    spark.table(VIEW).explain()

    plan = capsys.readouterr().out
    assert "SortMergeJoin" in plan
    assert "BroadcastHashJoin" not in plan
