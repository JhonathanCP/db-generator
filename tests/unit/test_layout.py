from datetime import date
from decimal import Decimal

import pytest

from db_generator.domain.errors import InvalidDefinitionError, InvalidValueError
from db_generator.domain.fields import DateField, DecimalField, IntegerField, TextField
from db_generator.domain.layout import FixedWidthLayout, LineEnding

FIELDS = (
    IntegerField("id", 4),
    TextField("nombre", 8),
    DecimalField("importe", 6, decimals=2),
    DateField("fecha", 8, pattern="%Y%m%d"),
)
RECORD = {
    "id": 7,
    "nombre": "Muñoz",
    "importe": Decimal("12.5"),
    "fecha": date(2024, 3, 5),
}


def make_layout(encoding="cp1252", line_ending=LineEnding.CRLF, fields=FIELDS):
    return FixedWidthLayout(fields=fields, encoding=encoding, line_ending=line_ending)


def test_line_length_is_the_sum_of_field_lengths():
    assert make_layout().line_length == 26


def test_line_joins_the_fields_in_order_with_crlf():
    line = make_layout().format_line(RECORD)
    assert line == b"0007Mu\xf1oz   00125020240305\r\n"


def test_line_can_end_with_lf():
    line = make_layout(line_ending=LineEnding.LF).format_line(RECORD)
    assert line.endswith(b"20240305\n")
    assert not line.endswith(b"\r\n")


def test_every_line_has_the_same_length():
    layout = make_layout()
    short = layout.format_line({**RECORD, "nombre": "A", "id": 1})
    long = layout.format_line({**RECORD, "nombre": "Muñoz Pe"})
    assert len(short) == len(long) == layout.line_length + 2


def test_accents_take_one_byte_in_single_byte_encodings():
    record = {**RECORD, "nombre": "Ñandú"}
    assert make_layout().format_line(record)[4:12] == "Ñandú   ".encode("cp1252")


def test_extra_columns_in_the_record_are_ignored():
    assert make_layout().format_line({**RECORD, "otra": "x"}) == make_layout().format_line(RECORD)


def test_missing_column_is_an_error_naming_the_field():
    record = {key: value for key, value in RECORD.items() if key != "importe"}
    with pytest.raises(InvalidValueError, match=r"'importe'.*no existe"):
        make_layout().format_line(record)


def test_character_not_representable_in_the_encoding_names_the_field_not_the_value():
    record = {**RECORD, "nombre": "日本語"}
    with pytest.raises(InvalidValueError, match=r"'nombre'.*cp1252") as error:
        make_layout().format_line(record)
    assert "日" not in str(error.value)


def test_field_errors_propagate():
    with pytest.raises(InvalidValueError, match="'id'"):
        make_layout().format_line({**RECORD, "id": -1})


@pytest.mark.parametrize("encoding", ["ascii", "latin-1", "latin1", "cp1252", "CP1252"])
def test_single_byte_encodings_are_accepted(encoding):
    assert make_layout(encoding=encoding).encoding == encoding


def test_utf8_is_rejected_because_it_would_shift_positions():
    with pytest.raises(InvalidDefinitionError, match="desplazaría"):
        make_layout(encoding="utf-8")


def test_unknown_encoding_is_rejected():
    with pytest.raises(InvalidDefinitionError, match="desconocida"):
        make_layout(encoding="no-existe")


def test_layout_needs_at_least_one_field():
    with pytest.raises(InvalidDefinitionError, match="al menos un campo"):
        make_layout(fields=())


def test_field_names_must_be_unique():
    fields = (TextField("a", 2), TextField("b", 2), TextField("a", 3))
    with pytest.raises(InvalidDefinitionError, match="repetidos: a"):
        make_layout(fields=fields)
