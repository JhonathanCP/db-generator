"""Datos y ayudas comunes de las pruebas de los motores."""

from datetime import date

from db_generator.application.ports import TransactionWindow
from db_generator.domain.definition import TxtDefinition
from db_generator.domain.fields import Field, TextField
from db_generator.domain.layout import DelimitedLayout, FixedWidthLayout, Layout, LineEnding

WINDOW = TransactionWindow(date(2024, 3, 5), ingested_after=0, ingested_until=1)
MARK = TextField("mark", 1)


class FrameQuery:
    """Doble de WindowQuery: devuelve siempre el mismo frame, con las columnas del layout."""

    def __init__(self, frame):
        self._frame = frame

    def frame(self, definition, window):
        return self._frame.select(*(field.name for field in definition.layout.fields))


def definition_of(layout: Layout) -> TxtDefinition:
    return TxtDefinition("prueba", "SELECT 1", "prueba.txt", layout)


def fixed_layout(*fields: Field, encoding="cp1252", line_ending=LineEnding.CRLF) -> Layout:
    return FixedWidthLayout(fields=fields, encoding=encoding, line_ending=line_ending)


def delimited_layout(
    *fields: Field, delimiter="|", encoding="utf-8", line_ending=LineEnding.LF
) -> Layout:
    return DelimitedLayout(
        fields=fields, encoding=encoding, line_ending=line_ending, delimiter=delimiter
    )


def layout_of(kind: str, *fields: Field) -> Layout:
    """El layout de ancho fijo (``fixed``) o delimitado (``delimited``) con esos campos."""
    return fixed_layout(*fields) if kind == "fixed" else delimited_layout(*fields)


def render_bytes(engine, layout: Layout) -> bytes:
    return b"".join(block.content for block in engine.render(definition_of(layout), WINDOW))


def single_field_frame(spark, spark_type: str, values: list):
    """Una columna ``value`` del tipo pedido y una columna fija ``mark`` que cierra la línea."""
    return spark.createDataFrame(
        [(value, "Z") for value in values], f"value {spark_type}, mark string"
    )
