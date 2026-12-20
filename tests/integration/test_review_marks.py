import pytest

from db_generator.infrastructure.review_marks import ReviewMarks


@pytest.fixture
def marks(spark, pipeline_tables):
    return ReviewMarks(spark, "spark_catalog")


def test_a_process_without_marks_has_none(marks):
    assert marks.last("ingestion/select") is None


def test_the_last_saved_mark_is_the_one_that_counts_even_if_it_is_lower(marks):
    marks.save("delivery/incremental/broad_fijo", 1_700_000_000_000_000)
    marks.save("delivery/incremental/broad_fijo", 1_600_000_000_000_001)

    assert marks.last("delivery/incremental/broad_fijo") == 1_600_000_000_000_001


def test_each_process_keeps_its_own_mark(marks, spark):
    marks.save("a", 10)
    marks.save("b", 20)

    assert (marks.last("a"), marks.last("b"), marks.last("c")) == (10, 20, None)
    assert spark.table("broads.t14_review_mark").where("marked_at IS NOT NULL").count() == 2
