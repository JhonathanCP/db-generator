import pytest
from broad_data import PAYMENT_ONE_FIRST, PAYMENT_ONE_SECOND, PAYMENT_TWO
from event_store import store_events

from db_generator.infrastructure.rejection_review import RejectionReview
from db_generator.infrastructure.review_marks import ReviewMarks

ID_ONE = PAYMENT_ONE_FIRST["transaction_id"]
ID_TWO = PAYMENT_ONE_SECOND["transaction_id"]
ID_THREE = PAYMENT_TWO["transaction_id"]


@pytest.fixture
def review(spark, pipeline_tables):
    return RejectionReview(spark, "spark_catalog", lookback_days=1)


def reject(spark, transaction_id, ingested_at="current_timestamp()"):
    """Una rechazada; ``ingested_at`` es una expresión de SQL (por defecto, ahora)."""
    spark.sql(
        "INSERT INTO broads.t11_transaction_event (transaction_id, payment_date, rejected_value, "
        f"ingested_at) VALUES ('{transaction_id}', DATE'2024-03-05', '{{}}', {ingested_at})"
    )


def at(timestamp):
    return f"TIMESTAMP'{timestamp}'"


def marks_saved(spark):
    return spark.table("broads.t14_review_mark").count()


def test_without_rejections_there_is_nothing_unresolved_and_the_mark_stays(spark, review):
    store_events(spark, [PAYMENT_ONE_FIRST], "2024-03-05 10:00:00")

    assert review.unresolved() == 0
    assert marks_saved(spark) == 0


def test_a_rejection_without_an_accepted_row_is_unresolved_and_the_mark_stays(spark, review):
    reject(spark, ID_ONE, at("2024-03-05 10:00:00"))

    assert review.unresolved() == 1
    assert marks_saved(spark) == 0


def test_a_rejection_with_an_accepted_row_is_resolved_and_the_mark_advances(spark, review):
    reject(spark, ID_ONE, at("2024-03-05 10:00:00"))
    store_events(spark, [PAYMENT_ONE_FIRST], "2024-03-05 11:00:00")

    assert review.unresolved() == 0
    assert ReviewMarks(spark, "spark_catalog").last("rejection_review") is not None


def test_a_rejection_without_identifier_is_always_unresolved(spark, review):
    spark.sql(
        "INSERT INTO broads.t11_transaction_event (rejected_value, ingested_at) "
        "VALUES ('{esto no es json', current_timestamp())"
    )

    assert review.unresolved() == 1


def test_the_accepted_row_is_looked_for_only_from_the_oldest_rejection_minus_the_margin(
    spark, review
):
    reject(spark, ID_ONE, at("2024-03-10 12:00:00"))
    store_events(spark, [PAYMENT_ONE_FIRST], "2024-03-09 11:59:59")  # un segundo fuera del margen
    reject(spark, ID_TWO, at("2024-03-10 12:00:00"))
    store_events(spark, [PAYMENT_ONE_SECOND], "2024-03-09 12:00:00")  # justo en el margen

    assert review.unresolved() == 1


def test_what_was_resolved_long_ago_is_not_looked_at_again(spark, review):
    reject(spark, ID_ONE, at("2024-03-05 10:00:00"))
    store_events(spark, [PAYMENT_ONE_FIRST], "2024-03-05 11:00:00")
    assert review.unresolved() == 0  # la marca pasa a ahora

    reject(spark, ID_TWO, at("2024-03-06 10:00:00"))  # anterior a la marca y sin resolver

    assert review.unresolved() == 0


def test_a_rejection_that_is_still_unresolved_keeps_counting_after_others_are_resolved(
    spark, review
):
    reject(spark, ID_ONE, at("2024-03-01 10:00:00"))
    reject(spark, ID_TWO, at("2024-03-02 10:00:00"))
    store_events(spark, [PAYMENT_ONE_SECOND], "2024-03-03 10:00:00")
    assert review.unresolved() == 1

    # Pasan meses: se resuelven y se rechazan otras, y la primera sigue sin resolverse.
    reject(spark, ID_THREE, at("2024-07-01 10:00:00"))
    store_events(spark, [PAYMENT_TWO], "2024-07-02 10:00:00")

    assert review.unresolved() == 1
    assert marks_saved(spark) == 0

    store_events(spark, [PAYMENT_ONE_FIRST], "2024-08-01 10:00:00")

    assert review.unresolved() == 0
    assert marks_saved(spark) == 1


def test_a_rejection_that_arrives_after_the_mark_is_detected(spark, review):
    reject(spark, ID_ONE, at("2024-03-05 10:00:00"))
    store_events(spark, [PAYMENT_ONE_FIRST], "2024-03-05 11:00:00")
    assert review.unresolved() == 0

    reject(spark, ID_TWO)

    assert review.unresolved() == 1
