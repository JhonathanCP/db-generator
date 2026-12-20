"""Codificaciones y fines de línea: los bytes son los que arma el layout del dominio."""

import pytest
from engine_support import MARK, delimited_layout, fixed_layout, render_bytes

from db_generator.domain.fields import IntegerField, TextField
from db_generator.domain.layout import LineEnding

ROWS = [("añ€", 7), ("😀", 0), ("", 12)]
FIELDS = (TextField("value", 6, nullable=True), IntegerField("number", 3), MARK)
# Las que repiten una marca de orden de bytes (utf-8-sig, utf-16, utf-32) o no tienen estado.
DELIMITED_ENCODINGS = [
    "utf-8",
    "utf-8-sig",
    "utf-16",
    "utf-16-le",
    "utf-16-be",
    "utf-32",
    "gb18030",
]
FIXED_ENCODINGS = ["cp1252", "latin-1", "ascii"]


def _frame(spark, rows):
    return spark.createDataFrame(
        [(text, number, "Z") for text, number in rows], "value string, number int, mark string"
    )


def _expected(layout, rows) -> bytes:
    return b"".join(
        layout.format_line({"value": text, "number": number, "mark": "Z"}) for text, number in rows
    )


@pytest.mark.parametrize("line_ending", list(LineEnding), ids=lambda ending: ending.name)
@pytest.mark.parametrize("encoding", DELIMITED_ENCODINGS)
@pytest.mark.parametrize("delimiter", ["|", "\t", ";"], ids=["pipe", "tab", "semicolon"])
def test_a_delimited_layout_in_any_encoding(
    spark, build_engine_for, engine_name, delimiter, encoding, line_ending
):
    layout = delimited_layout(
        *FIELDS, delimiter=delimiter, encoding=encoding, line_ending=line_ending
    )
    engine = build_engine_for(engine_name, _frame(spark, ROWS))

    assert render_bytes(engine, layout) == _expected(layout, ROWS)


@pytest.mark.parametrize("line_ending", list(LineEnding), ids=lambda ending: ending.name)
@pytest.mark.parametrize("encoding", FIXED_ENCODINGS)
def test_a_fixed_width_layout_in_every_single_byte_encoding(
    spark, build_engine_for, engine_name, encoding, line_ending
):
    rows = [("an", 7), ("", 0), ("abcdef", 999)]
    layout = fixed_layout(*FIELDS, encoding=encoding, line_ending=line_ending)
    engine = build_engine_for(engine_name, _frame(spark, rows))

    assert render_bytes(engine, layout) == _expected(layout, rows)
