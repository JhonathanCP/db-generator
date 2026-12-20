"""Extremo a extremo con Spark local: la misma definición que se usa en Databricks."""

from pathlib import Path

import pytest
from pipeline_wiring import local_writer
from sample_data import (
    EXPECTED_BYTES,
    OTHER_DATE,
    PROCESS_DATE,
    RELATIVE_PATH,
)

from db_generator.application.ports import PendingDelivery, TransactionWindow
from db_generator.domain.definition import TxtDefinition
from db_generator.domain.errors import InvalidDefinitionError
from db_generator.domain.fields import IntegerField
from db_generator.domain.layout import FixedWidthLayout, LineEnding
from db_generator.infrastructure.window_query import WindowQuery

DEFINITIONS_DIR = Path(__file__).parent / "definitions"


@pytest.fixture
def write(spark, tmp_path, movimientos):
    """La definición de ejemplo no usa la ventana: Spark ignora los argumentos sobrantes."""
    writer = local_writer(spark, "spark_catalog", tmp_path, DEFINITIONS_DIR)
    return lambda process_date, confirmed_bytes=0: writer.execute(
        "movimientos",
        PendingDelivery(TransactionWindow(process_date, 0, 0), confirmed_bytes=confirmed_bytes),
    )


def test_generated_file_has_the_exact_bytes(write, tmp_path):
    result = write(PROCESS_DATE)

    assert (tmp_path / RELATIVE_PATH).read_bytes() == EXPECTED_BYTES
    assert result.location == str(tmp_path / RELATIVE_PATH)
    assert (result.records, result.file_size) == (3, len(EXPECTED_BYTES))


def test_every_line_is_88_characters_plus_crlf(write, tmp_path):
    write(PROCESS_DATE)

    lines = (tmp_path / RELATIVE_PATH).read_bytes().split(b"\r\n")

    assert [len(line) for line in lines] == [88, 88, 88, 0]


def test_only_the_rows_of_the_process_date_are_included(write, tmp_path):
    result = write(OTHER_DATE)

    content = (tmp_path / "movimientos/2024/03/06/MOV_20240306.txt").read_bytes()
    assert result.records == 1
    assert content.startswith(b"0000000009DOC000000009Fuera de fecha")
    assert content.endswith(b"20240306\r\n")


def test_a_date_without_rows_generates_an_empty_file(write, tmp_path):
    result = write(PROCESS_DATE.replace(day=1))

    assert result.records == 0
    assert (tmp_path / "movimientos/2024/03/01/MOV_20240301.txt").read_bytes() == b""


def test_a_second_pass_over_the_same_rows_keeps_the_confirmed_bytes_and_adds_the_rest(
    write, tmp_path
):
    first = write(PROCESS_DATE)

    second = write(PROCESS_DATE, confirmed_bytes=first.file_size)

    content = (tmp_path / RELATIVE_PATH).read_bytes()
    assert content == EXPECTED_BYTES + EXPECTED_BYTES  # esta definición no usa la ventana
    assert second.file_size == len(content)


def test_duplicated_columns_in_the_query_are_an_error(spark, movimientos):
    definition = TxtDefinition(
        name="duplicada",
        query="SELECT id_movimiento AS id, importe AS id FROM dbo.movimientos",
        path_pattern="duplicada.txt",
        layout=FixedWidthLayout(
            fields=(IntegerField("id", 10),), encoding="cp1252", line_ending=LineEnding.CRLF
        ),
    )

    with pytest.raises(InvalidDefinitionError, match="columnas duplicadas: id"):
        WindowQuery(spark, "spark_catalog").frame(definition, TransactionWindow(PROCESS_DATE, 0, 0))
