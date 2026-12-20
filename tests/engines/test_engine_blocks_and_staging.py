"""Bloques, orden entre archivos Parquet, limpieza de la carpeta de paso y ventana vacía."""

from decimal import Decimal

import polars as pl
import pytest
from engine_support import (
    MARK,
    WINDOW,
    FrameQuery,
    definition_of,
    delimited_layout,
    fixed_layout,
    layout_of,
    render_bytes,
)
from pyspark.errors import PySparkException
from pyspark.sql import functions as sf

import db_generator.infrastructure.engines as engines
from db_generator.application.diagnosing_line_engine import DiagnosingLineEngine
from db_generator.application.python_line_engine import PythonLineEngine
from db_generator.domain.errors import InvalidValueError
from db_generator.domain.fields import DecimalField, IntegerField, TextField
from db_generator.infrastructure.engines.line_encoder import LINES_PER_BLOCK
from db_generator.infrastructure.engines.polars_parquet_line_engine import (
    PolarsParquetLineEngine,
)
from db_generator.infrastructure.engines.spark_line_engine import SparkLineEngine
from db_generator.infrastructure.pipeline_settings import EngineName
from db_generator.infrastructure.window_query import SparkRecordSource

RECORDS = 120_000
PARTITIONS = 4
FIELDS = (
    IntegerField("id", 8),
    TextField("name", 10, nullable=True),
    DecimalField("amount", 10, decimals=2, show_point=True, nullable=True),
)


def _frame(spark, records=RECORDS):
    """Las filas ya en orden, repartidas en tramos seguidos: cada tramo es un archivo Parquet.

    Algunos nombres e importes son nulos, repartidos por todos los bloques.
    """
    ids = sf.col("id")
    return spark.range(0, records, 1, PARTITIONS).select(
        ids.cast("int").alias("id"),
        sf.when(ids % 11 != 0, sf.concat(sf.lit("n"), ids.cast("string"))).alias("name"),
        sf.when(ids % 7 != 0, (ids / 100).cast("decimal(15,2)")).alias("amount"),
    )


def _lines(layout, records=RECORDS) -> bytes:
    return b"".join(layout.format_line(_record(n)) for n in range(records))


def _record(n: int) -> dict:
    return {
        "id": n,
        "name": None if n % 11 == 0 else f"n{n}",
        "amount": None if n % 7 == 0 else Decimal(n).scaleb(-2).quantize(Decimal("0.01")),
    }


@pytest.mark.parametrize("layout", [fixed_layout(*FIELDS), delimited_layout(*FIELDS)])
def test_a_large_window_comes_in_several_blocks_in_the_order_of_the_query(
    spark, build_engine_for, engine_name, layout
):
    engine = build_engine_for(engine_name, _frame(spark))

    blocks = list(engine.render(definition_of(layout), WINDOW))

    assert b"".join(block.content for block in blocks) == _lines(layout)
    assert sum(block.records for block in blocks) == RECORDS
    assert len(blocks) > 1
    assert all(block.records <= LINES_PER_BLOCK for block in blocks)
    assert all(block.content.count(b"\n") == block.records for block in blocks)


def test_the_parquet_engine_reads_every_file_one_at_a_time(spark, staging, monkeypatch):
    reads = []
    read_parquet = pl.read_parquet
    monkeypatch.setattr(
        pl, "read_parquet", lambda path: reads.append(path.name) or read_parquet(path)
    )
    engine = PolarsParquetLineEngine(FrameQuery(_frame(spark)), str(staging))

    blocks = list(engine.render(definition_of(fixed_layout(*FIELDS)), WINDOW))

    assert len(reads) == PARTITIONS
    assert reads == sorted(reads)
    assert len(blocks) == PARTITIONS


def test_every_engine_reports_how_many_records_each_block_holds(
    spark, build_engine_for, engine_name
):
    engine = build_engine_for(engine_name, _frame(spark, 10))

    blocks = list(engine.render(definition_of(delimited_layout(*FIELDS)), WINDOW))

    assert sum(block.records for block in blocks) == 10
    assert b"".join(block.content for block in blocks).count(b"\n") == 10


def test_an_empty_window_gives_no_blocks(spark, build_engine_for, engine_name):
    frame = spark.createDataFrame([], "value int, mark string")

    engine = build_engine_for(engine_name, frame)

    assert (
        list(
            engine.render(definition_of(layout_of("fixed", IntegerField("value", 4), MARK)), WINDOW)
        )
        == []
    )


@pytest.mark.parametrize("kind", ["fixed", "delimited"])
@pytest.mark.parametrize("spark_type", ["string", "boolean", "double", "date", "decimal(5,2)"])
def test_a_column_of_the_wrong_type_does_not_fail_without_rows(
    spark, build_engine_for, engine_name, kind, spark_type
):
    frame = spark.createDataFrame([], f"value {spark_type}, mark string")
    layout = layout_of(kind, IntegerField("value", 4), MARK)

    engine = build_engine_for(engine_name, frame)

    assert render_bytes(engine, layout) == b""


@pytest.mark.parametrize("kind", ["fixed", "delimited"])
def test_a_column_that_is_always_null_is_valid_for_a_nullable_field(
    spark, build_engine_for, engine_name, kind
):
    frame = spark.sql("SELECT NULL AS value, 'Z' AS mark")
    layout = layout_of(kind, IntegerField("value", 4, nullable=True), MARK)

    rendered = render_bytes(build_engine_for(engine_name, frame), layout)

    assert rendered == (b"0000Z\r\n" if kind == "fixed" else b"|Z\n")


def test_a_column_that_is_always_null_is_rejected_by_a_required_field(
    spark, build_engine_for, engine_name
):
    frame = spark.sql("SELECT NULL AS value, 'Z' AS mark")
    layout = layout_of("fixed", IntegerField("value", 4), MARK)

    with pytest.raises(InvalidValueError, match=r"Registro 1: Campo 'value': el campo no admite"):
        render_bytes(build_engine_for(engine_name, frame), layout)


def test_the_parquet_staging_is_empty_after_a_complete_render(spark, staging):
    engine = PolarsParquetLineEngine(FrameQuery(_frame(spark, 100)), str(staging))

    render_bytes(engine, fixed_layout(*FIELDS))

    assert list(staging.iterdir()) == []


def test_the_parquet_staging_is_empty_after_an_invalid_value(spark, staging):
    frame = spark.createDataFrame([("ab", "Z"), ("abcdefghijk", "Z")], "value string, mark string")
    engine = PolarsParquetLineEngine(FrameQuery(frame), str(staging))

    with pytest.raises(InvalidValueError):
        render_bytes(engine, fixed_layout(TextField("value", 4), MARK))

    assert list(staging.iterdir()) == []


def test_the_parquet_staging_is_empty_when_spark_fails_to_write(spark, staging):
    frame = spark.range(3).select((sf.col("id") / 0).alias("value"))
    engine = PolarsParquetLineEngine(FrameQuery(frame), str(staging))

    with pytest.raises(PySparkException):
        render_bytes(engine, fixed_layout(IntegerField("value", 4)))

    assert list(staging.iterdir()) == []


def test_the_parquet_staging_is_empty_when_the_caller_stops_early(spark, staging):
    engine = PolarsParquetLineEngine(FrameQuery(_frame(spark)), str(staging))
    blocks = engine.render(definition_of(fixed_layout(*FIELDS)), WINDOW)

    next(blocks)
    assert len(list(staging.iterdir())) == 1
    blocks.close()

    assert list(staging.iterdir()) == []


def test_each_render_uses_its_own_folder_inside_the_staging(spark, staging):
    engine = PolarsParquetLineEngine(FrameQuery(_frame(spark)), str(staging))
    definition = definition_of(fixed_layout(*FIELDS))
    first = engine.render(definition, WINDOW)
    second = engine.render(definition, WINDOW)

    next(first)
    next(second)

    assert len(list(staging.iterdir())) == 2
    first.close()
    second.close()
    assert list(staging.iterdir()) == []


def test_the_fast_engines_are_wrapped_with_the_reference_engine(spark, staging):
    built = {
        name: engines.build_engine(spark, "spark_catalog", name, str(staging))
        for name in EngineName
    }

    assert isinstance(built[EngineName.PYTHON], PythonLineEngine)
    assert all(
        isinstance(engine, DiagnosingLineEngine)
        for name, engine in built.items()
        if name is not EngineName.PYTHON
    )


def test_the_spark_engine_does_not_need_the_parquet_staging(spark):
    engine = SparkLineEngine(FrameQuery(_frame(spark, 5)))

    assert render_bytes(engine, fixed_layout(*FIELDS)).count(b"\r\n") == 5


def test_the_reference_engine_reads_the_same_frame(spark):
    engine = PythonLineEngine(SparkRecordSource(FrameQuery(_frame(spark, 5))))

    assert render_bytes(engine, fixed_layout(*FIELDS)) == _lines(fixed_layout(*FIELDS), 5)
