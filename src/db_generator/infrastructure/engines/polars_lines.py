"""Líneas de un layout a partir de un DataFrame de Polars; las usan los dos motores de Polars."""

from collections.abc import Iterator
from dataclasses import dataclass

import polars as pl

from db_generator.application.ports import LineBlock
from db_generator.domain.errors import InvalidValueError
from db_generator.domain.fields import DateField, DecimalField, Field, IntegerField, TextField
from db_generator.domain.layout import DelimitedLayout, Layout
from db_generator.infrastructure.engines.date_patterns import translate_date_pattern
from db_generator.infrastructure.engines.field_rules import (
    decimals_of,
    fill_of,
    kept_digits,
    shows_point,
)
from db_generator.infrastructure.engines.line_encoder import LINES_PER_BLOCK, LineEncoder

_STRFTIME_TO_POLARS = {
    "Y": "%-Y",  # sin ceros a la izquierda, como el strftime de Python en Linux
    "m": "%m",
    "d": "%d",
    "H": "%H",
    "M": "%M",
    "S": "%S",
    "y": "%y",
    "j": "%j",
}


@dataclass(frozen=True)
class _FieldColumn:
    text: pl.Expr  # texto del campo según el layout, nunca nulo
    invalid: pl.Expr  # verdadero si el dominio rechazaría el dato, nunca nulo


def render_blocks(layout: Layout, frame: pl.DataFrame) -> Iterator[LineBlock]:
    """Las líneas del frame, en su orden, en bloques de ``LINES_PER_BLOCK``."""
    line, invalid_field = _line_expressions(layout, frame.schema)
    encoder = LineEncoder(layout)
    for offset in range(0, frame.height, LINES_PER_BLOCK):
        block = frame.slice(offset, LINES_PER_BLOCK).select(
            line.alias("line"), invalid_field.alias("invalid_field")
        )
        _require_valid(block["invalid_field"])
        yield encoder.block(block["line"].to_list())


def _require_valid(invalid_fields: pl.Series) -> None:
    for name in invalid_fields.drop_nulls().head(1):
        raise InvalidValueError(f"Campo '{name}': el valor no cumple el formato del campo.")


def _line_expressions(layout: Layout, schema: pl.Schema) -> tuple[pl.Expr, pl.Expr]:
    """La línea sin fin de línea y el nombre del primer campo inválido (nulo si no hay)."""
    columns = [_field_column(field, layout, schema[field.name]) for field in layout.fields]
    separator = layout.delimiter if isinstance(layout, DelimitedLayout) else ""
    line = pl.concat_str([column.text for column in columns], separator=separator)
    invalid_field = pl.coalesce(
        [
            pl.when(column.invalid).then(pl.lit(field.name))
            for field, column in zip(layout.fields, columns, strict=True)
        ]
    )
    return line, invalid_field


def _field_column(field: Field, layout: Layout, dtype: pl.DataType) -> _FieldColumn:
    column = pl.col(field.name)
    body, rejected = _body(field, column, dtype)
    invalid = rejected | (body.str.len_chars() > field.length)
    if not field.nullable:
        invalid = invalid | column.is_null()
    text = body.fill_null("")
    if isinstance(layout, DelimitedLayout):
        invalid = invalid | text.str.contains(layout.delimiter, literal=True)
    else:
        text, invalid = _fixed_width(field, text, invalid)
    return _FieldColumn(text, invalid.fill_null(value=False))


def _fixed_width(field: Field, body: pl.Expr, invalid: pl.Expr) -> tuple[pl.Expr, pl.Expr]:
    """Completa el texto hasta el largo del campo con el relleno del tipo."""
    match field:
        case IntegerField() | DecimalField():
            return body.str.pad_start(field.length, fill_of(field)), invalid
        case DateField():
            # Un patrón de otro largo no se completa: el dominio lo rechaza.
            length = body.str.len_chars()
            wrong_length = (length > 0) & (length != field.length)
            return body.str.pad_end(field.length, fill_of(field)), invalid | wrong_length
        case _:
            return body.str.pad_end(field.length, fill_of(field)), invalid


def _body(field: Field, column: pl.Expr, dtype: pl.DataType) -> tuple[pl.Expr, pl.Expr]:
    """Texto sin relleno (nulo si el dato es nulo) y si el dominio lo rechaza.

    Si el tipo de la columna no sirve para el campo, todo dato no nulo se rechaza: con el frame
    vacío no hay datos y no falla, igual que el motor de referencia.
    """
    match field:
        case TextField() if dtype == pl.String:
            body = column.str.strip_chars_end(" ")
            return body, body.str.contains(r"\p{Cc}")
        case IntegerField() | DecimalField() if dtype.is_integer() or dtype == pl.Decimal:
            return _number(field, column, dtype)
        case DateField(pattern=pattern) if dtype in (pl.Date, pl.Datetime):
            polars_pattern = translate_date_pattern(
                pattern, _STRFTIME_TO_POLARS, lambda literal: literal.replace("%", "%%")
            )
            # Con un Date, Polars no formatea las horas: las trata como medianoche.
            return column.cast(pl.Datetime("us")).dt.to_string(polars_pattern), pl.lit(False)
        case _:
            return pl.lit(None, dtype=pl.String), column.is_not_null()


def _number(field: Field, column: pl.Expr, dtype: pl.DataType) -> tuple[pl.Expr, pl.Expr]:
    """Los dígitos de ``valor * 10**decimales`` sin pasar por un número de coma flotante."""
    decimals = decimals_of(field)
    scale = dtype.scale if isinstance(dtype, pl.Decimal) else 0
    plain = column.cast(pl.String)  # sin notación científica y con todos los decimales
    digits = plain.str.replace(".", "", literal=True)
    surplus = scale - decimals
    rejected = plain.str.starts_with("-")
    if surplus > 0:
        rejected = rejected | ~digits.str.ends_with("0" * surplus)
        digits = digits.str.head(-surplus)
    elif surplus < 0:
        digits = digits + pl.lit("0" * -surplus)
    digits = digits.str.strip_chars_start("0").str.pad_start(kept_digits(field), "0")
    if shows_point(field):
        digits = pl.concat_str(
            [digits.str.head(-decimals), digits.str.tail(decimals)], separator="."
        )
    return digits, rejected
