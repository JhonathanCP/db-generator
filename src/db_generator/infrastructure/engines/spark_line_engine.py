"""Motor de Spark: Spark arma cada línea con expresiones y Python solo la codifica."""

from collections.abc import Iterator
from dataclasses import dataclass
from itertools import batched

from pyspark.sql import Column, Row
from pyspark.sql import functions as sf
from pyspark.sql.types import (
    ByteType,
    DataType,
    DateType,
    DecimalType,
    IntegerType,
    LongType,
    ShortType,
    StringType,
    StructType,
    TimestampNTZType,
    TimestampType,
)

from db_generator.application.ports import LineBlock, TransactionWindow
from db_generator.domain.definition import TxtDefinition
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
from db_generator.infrastructure.window_query import WindowQuery

_WHOLE_NUMBER_TYPES = (ByteType, ShortType, IntegerType, LongType)
_DATE_TYPES = (DateType, TimestampType, TimestampNTZType)
_STRFTIME_TO_SPARK = {
    "Y": "y",  # sin ceros a la izquierda, como el strftime de Python en Linux
    "m": "MM",
    "d": "dd",
    "H": "HH",
    "M": "mm",
    "S": "ss",
    "y": "yy",
    "j": "DDD",
}


@dataclass(frozen=True)
class _FieldColumn:
    text: Column  # texto del campo según el layout, nunca nulo
    invalid: Column  # verdadero si el dominio rechazaría el dato, nunca nulo


class SparkLineEngine:
    """Un solo paso de Spark; no sube más que un tramo de la consulta a la memoria de Python."""

    def __init__(self, query: WindowQuery) -> None:
        self._query = query

    def render(self, definition: TxtDefinition, window: TransactionWindow) -> Iterator[LineBlock]:
        frame = self._query.frame(definition, window)
        line, invalid_field = _line_columns(definition.layout, frame.schema)
        rows = frame.select(line.alias("line"), invalid_field.alias("invalid_field"))
        encoder = LineEncoder(definition.layout)
        for batch in batched(rows.toLocalIterator(), LINES_PER_BLOCK):
            _require_valid(batch)
            yield encoder.block([row.line for row in batch])


def _require_valid(rows: tuple[Row, ...]) -> None:
    for row in rows:
        if row.invalid_field is not None:
            raise InvalidValueError(
                f"Campo '{row.invalid_field}': el valor no cumple el formato del campo."
            )


def _line_columns(layout: Layout, schema: StructType) -> tuple[Column, Column]:
    """La línea sin fin de línea y el nombre del primer campo inválido (nulo si no hay)."""
    columns = [_field_column(field, layout, schema[field.name].dataType) for field in layout.fields]
    texts = [column.text for column in columns]
    if isinstance(layout, DelimitedLayout):
        line = sf.concat_ws(layout.delimiter, *texts)
    else:
        line = sf.concat(*texts)
    invalid_field = sf.coalesce(
        *(
            sf.when(column.invalid, sf.lit(field.name))
            for field, column in zip(layout.fields, columns, strict=True)
        )
    )
    return line, invalid_field


def _field_column(field: Field, layout: Layout, data_type: DataType) -> _FieldColumn:
    column = sf.col(_quoted(field.name))
    body, rejected = _body(field, column, data_type)
    invalid = rejected | (sf.char_length(body) > field.length)
    if not field.nullable:
        invalid = invalid | column.isNull()
    text = sf.coalesce(body, sf.lit(""))
    if isinstance(layout, DelimitedLayout):
        invalid = invalid | (sf.instr(text, layout.delimiter) > 0)
    else:
        text, invalid = _fixed_width(field, text, invalid)
    return _FieldColumn(text, sf.coalesce(invalid, sf.lit(False)))


def _fixed_width(field: Field, body: Column, invalid: Column) -> tuple[Column, Column]:
    """Completa el texto hasta el largo del campo con el relleno del tipo."""
    match field:
        case IntegerField() | DecimalField():
            return sf.lpad(body, field.length, fill_of(field)), invalid
        case DateField():
            # Un patrón de otro largo no se completa: el dominio lo rechaza.
            length = sf.char_length(body)
            wrong_length = (length > 0) & (length != field.length)
            return sf.rpad(body, field.length, fill_of(field)), invalid | wrong_length
        case _:
            return sf.rpad(body, field.length, fill_of(field)), invalid


def _body(field: Field, column: Column, data_type: DataType) -> tuple[Column, Column]:
    """Texto sin relleno (nulo si el dato es nulo) y si el dominio lo rechaza.

    Si el tipo de la columna no sirve para el campo, todo dato no nulo se rechaza: con la
    ventana vacía no hay datos y no falla, igual que el motor de referencia.
    """
    match field:
        case TextField() if isinstance(data_type, StringType):
            # Como rstrip(" ") de Python: solo espacios. Mucho más rápido que una expresión regular.
            body = sf.expr(f"TRIM(TRAILING ' ' FROM {_quoted(field.name)})")
            return body, body.rlike(r"\p{Cc}")
        case IntegerField() | DecimalField() if isinstance(
            data_type, (*_WHOLE_NUMBER_TYPES, DecimalType)
        ):
            return _number(field, column, data_type)
        case DateField(pattern=pattern) if isinstance(data_type, _DATE_TYPES):
            spark_pattern = translate_date_pattern(pattern, _STRFTIME_TO_SPARK, _quote)
            return sf.date_format(column, spark_pattern), sf.lit(False)
        case _:
            return sf.lit(None).cast(StringType()), column.isNotNull()


def _number(field: Field, column: Column, data_type: DataType) -> tuple[Column, Column]:
    """Los dígitos de ``valor * 10**decimales`` sin pasar por un número de coma flotante."""
    decimals = decimals_of(field)
    scale = data_type.scale if isinstance(data_type, DecimalType) else 0
    plain = column.cast(StringType())  # sin notación científica y con todos los decimales
    digits = sf.regexp_replace(plain, r"\.", "")
    surplus = scale - decimals
    rejected = plain.startswith("-")
    if surplus > 0:
        rejected = rejected | ~digits.endswith("0" * surplus)
        digits = sf.regexp_replace(digits, f".{{{surplus}}}$", "")
    elif surplus < 0:
        digits = sf.concat(digits, sf.lit("0" * -surplus))
    digits = sf.regexp_replace(digits, rf"^0+(?=\d{{{kept_digits(field)}}})", "")
    if shows_point(field):
        digits = sf.regexp_replace(digits, rf"(\d{{{decimals}}})$", r".$1")
    return digits, rejected


def _quoted(name: str) -> str:
    return "`" + name.replace("`", "``") + "`"


def _quote(literal: str) -> str:
    return "'" + literal.replace("'", "''") + "'"
