"""Extremo a extremo con Spark local: la misma definición que se usa en Databricks."""

from pathlib import Path

import pytest
from sample_data import (
    EXPECTED_BYTES,
    OTHER_DATE,
    PROCESS_DATE,
    RELATIVE_PATH,
)

from db_generator.domain.errors import InvalidDefinitionError
from db_generator.infrastructure.bootstrap import build_generate_txt_file
from db_generator.infrastructure.spark_record_source import SparkRecordSource

DEFINITIONS_DIR = Path(__file__).parents[2] / "definitions"


@pytest.fixture
def generate(spark, tmp_path, movimientos):
    use_case = build_generate_txt_file(spark, "spark_catalog", str(tmp_path), DEFINITIONS_DIR)
    return use_case.execute


def test_generated_file_has_the_exact_bytes(generate, tmp_path):
    result = generate("movimientos", PROCESS_DATE)

    assert (tmp_path / RELATIVE_PATH).read_bytes() == EXPECTED_BYTES
    assert result.location == str(tmp_path / RELATIVE_PATH)
    assert result.records == 3


def test_every_line_is_88_characters_plus_crlf(generate, tmp_path):
    generate("movimientos", PROCESS_DATE)

    lines = (tmp_path / RELATIVE_PATH).read_bytes().split(b"\r\n")

    assert [len(line) for line in lines] == [88, 88, 88, 0]


def test_only_the_rows_of_the_process_date_are_included(generate, tmp_path):
    result = generate("movimientos", OTHER_DATE)

    content = (tmp_path / "movimientos/2024/03/06/MOV_20240306.txt").read_bytes()
    assert result.records == 1
    assert content.startswith(b"0000000009DOC000000009Fuera de fecha")
    assert content.endswith(b"20240306\r\n")


def test_a_date_without_rows_generates_an_empty_file(generate, tmp_path):
    result = generate("movimientos", PROCESS_DATE.replace(day=1))

    assert result.records == 0
    assert (tmp_path / "movimientos/2024/03/01/MOV_20240301.txt").read_bytes() == b""


def test_duplicated_columns_in_the_query_are_an_error(spark, movimientos):
    source = SparkRecordSource(spark, "spark_catalog")
    query = "SELECT id_movimiento AS id, importe AS id FROM dbo.movimientos"

    with pytest.raises(InvalidDefinitionError, match="columnas duplicadas: id"):
        source.read(query, PROCESS_DATE)
