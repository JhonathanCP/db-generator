"""Motor de pandas: Spark entrega la ventana en memoria (Arrow) y pandas arma las líneas."""

from collections.abc import Iterator
from functools import reduce

import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc

from db_generator.application.ports import LineBlock, TransactionWindow
from db_generator.domain.definition import TxtDefinition
from db_generator.domain.errors import InvalidValueError
from db_generator.domain.fields import DateField, DecimalField, Field, IntegerField, TextField
from db_generator.domain.layout import DelimitedLayout, Layout
from db_generator.infrastructure.engines.field_rules import (
    decimals_of,
    fill_of,
    kept_digits,
    shows_point,
)
from db_generator.infrastructure.engines.line_encoder import LINES_PER_BLOCK, LineEncoder
from db_generator.infrastructure.engines.spark_frames import portable_types
from db_generator.infrastructure.window_query import WindowQuery

_TEXT = pd.ArrowDtype(pa.string())
_CONTROL_CHARACTERS = r"[\x00-\x1f\x7f-\x9f]"  # categoría Cc de Unicode


class PandasLineEngine:
    """Lleva a la memoria del driver toda la ventana de la pasada."""

    def __init__(self, query: WindowQuery) -> None:
        self._query = query

    def render(self, definition: TxtDefinition, window: TransactionWindow) -> Iterator[LineBlock]:
        table = portable_types(self._query.frame(definition, window)).toArrow()
        encoder = LineEncoder(definition.layout)
        for offset in range(0, table.num_rows, LINES_PER_BLOCK):
            # ArrowDtype conserva los enteros con nulos y los decimales exactos.
            block = table.slice(offset, LINES_PER_BLOCK).to_pandas(types_mapper=pd.ArrowDtype)
            yield encoder.block(_lines(definition.layout, block))


def _lines(layout: Layout, block: pd.DataFrame) -> list[str]:
    texts = [_field_text(field, layout, block[field.name]) for field in layout.fields]
    separator = layout.delimiter if isinstance(layout, DelimitedLayout) else ""
    return reduce(lambda left, right: left + separator + right, texts).tolist()


def _field_text(field: Field, layout: Layout, column: pd.Series) -> pd.Series:
    body, rejected = _body(field, column)
    rejected = rejected | (body.str.len() > field.length)
    if not field.nullable:
        rejected = rejected | column.isna()
    text = body.fillna("")
    if isinstance(layout, DelimitedLayout):
        rejected = rejected | text.str.contains(layout.delimiter, regex=False)
    else:
        text, rejected = _fixed_width(field, text, rejected)
    if rejected.fillna(value=False).any():
        raise InvalidValueError(f"Campo '{field.name}': el valor no cumple el formato del campo.")
    return text


def _fixed_width(field: Field, body: pd.Series, rejected: pd.Series) -> tuple[pd.Series, pd.Series]:
    """Completa el texto hasta el largo del campo con el relleno del tipo."""
    match field:
        case IntegerField() | DecimalField():
            return body.str.rjust(field.length, fill_of(field)), rejected
        case DateField():
            # Un patrón de otro largo no se completa: el dominio lo rechaza.
            length = body.str.len()
            wrong_length = (length > 0) & (length != field.length)
            return body.str.ljust(field.length, fill_of(field)), rejected | wrong_length
        case _:
            return body.str.ljust(field.length, fill_of(field)), rejected


def _body(field: Field, column: pd.Series) -> tuple[pd.Series, pd.Series]:
    """Texto sin relleno (nulo si el dato es nulo) y si el dominio lo rechaza.

    Si el tipo de la columna no sirve para el campo, todo dato no nulo se rechaza: con la
    ventana vacía no hay datos y no falla, igual que el motor de referencia.
    """
    arrow_type = column.dtype.pyarrow_dtype
    match field:
        case TextField() if _is_text(arrow_type):
            body = column.str.rstrip(" ")
            return body, body.str.contains(_CONTROL_CHARACTERS, regex=True)
        case IntegerField() | DecimalField() if _is_number(arrow_type):
            return _number(field, column)
        case DateField(pattern=pattern) if _is_date(arrow_type):
            # strftime de Python, el mismo del dominio: el de pandas o Arrow rellena el año.
            texts = [
                None if value is None else value.strftime(pattern) for value in _pylist(column)
            ]
            return _text_series(texts, column), pd.Series(False, index=column.index)
        case _:
            return _text_series(None, column), column.notna()


def _is_text(arrow_type: pa.DataType) -> bool:
    return pa.types.is_string(arrow_type) or pa.types.is_large_string(arrow_type)


def _is_number(arrow_type: pa.DataType) -> bool:
    return pa.types.is_integer(arrow_type) or pa.types.is_decimal128(arrow_type)


def _is_date(arrow_type: pa.DataType) -> bool:
    return pa.types.is_date(arrow_type) or pa.types.is_timestamp(arrow_type)


def _text_series(texts, like: pd.Series) -> pd.Series:
    return pd.Series(texts, index=like.index, dtype=_TEXT)


def _number(field: Field, column: pd.Series) -> tuple[pd.Series, pd.Series]:
    """Los dígitos de ``valor * 10**decimales`` sin pasar por un número de coma flotante."""
    decimals = decimals_of(field)
    try:
        digits, zeros = _unscaled_digits(_arrow_array(column), decimals)
    except pa.ArrowInvalid:  # un decimal que perdería decimales significativos
        return _text_series(None, column), column.notna()
    digits = _text_series(digits, column)
    rejected = digits.str.startswith("-")
    digits = (digits + "0" * zeros).str.lstrip("0").str.rjust(kept_digits(field), "0")
    if shows_point(field):
        digits = digits.str.slice(stop=-decimals) + "." + digits.str.slice(start=-decimals)
    return digits, rejected


def _unscaled_digits(values: pa.Array, decimals: int) -> tuple[pa.Array, int]:
    """Texto del valor sin punto decimal y los ceros que le faltan para llegar a ``decimals``.

    Arrow escribe un decimal pequeño en notación científica (5E-9): por eso se reinterpreta
    el entero que lo guarda, con escala 0, en vez de convertir el decimal a texto.
    """
    if pa.types.is_decimal128(values.type):
        scale = values.type.scale
        if scale > decimals:
            # La conversión estricta falla si algún decimal descartado no es cero.
            values = pc.cast(values, pa.decimal128(values.type.precision, decimals))
            scale = decimals
        values = pa.Array.from_buffers(
            pa.decimal128(38, 0), len(values), values.buffers(), values.null_count, values.offset
        )
    else:
        scale = 0
    return pc.cast(values, pa.string()), decimals - scale


def _arrow_array(column: pd.Series) -> pa.Array:
    values = pa.array(column)
    return values.combine_chunks() if isinstance(values, pa.ChunkedArray) else values


def _pylist(column: pd.Series) -> list:
    return _arrow_array(column).to_pylist()
