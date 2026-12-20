from datetime import date
from decimal import Decimal

import pytest

from db_generator.domain.errors import InvalidDefinitionError, InvalidValueError
from db_generator.domain.fields import DateField, DecimalField, IntegerField, TextField
from db_generator.domain.layout import DelimitedLayout, LineEnding

FIELDS = (
    IntegerField("id", 4),
    TextField("nombre", 8, nullable=True),
    DecimalField("importe", 10, decimals=2, show_point=True),
    DateField("fecha", 10, pattern="%Y-%m-%d"),
)
RECORD = {
    "id": 7,
    "nombre": "Muñoz",
    "importe": Decimal("12.5"),
    "fecha": date(2024, 3, 5),
}


def make_layout(
    delimiter="|", encoding="utf-8", line_ending=LineEnding.LF, fields=FIELDS
) -> DelimitedLayout:
    return DelimitedLayout(
        fields=fields, encoding=encoding, line_ending=line_ending, delimiter=delimiter
    )


def test_line_joins_the_columns_without_padding_or_trailing_delimiter():
    assert make_layout().format_line(RECORD) == "7|Muñoz|12.50|2024-03-05\n".encode()


def test_a_tab_can_be_the_delimiter():
    assert (
        make_layout(delimiter="\t").format_line(RECORD) == b"7\tMu\xc3\xb1oz\t12.50\t2024-03-05\n"
    )


def test_line_can_end_with_crlf():
    line = make_layout(line_ending=LineEnding.CRLF).format_line(RECORD)
    assert line.endswith(b"2024-03-05\r\n")


def test_a_null_is_an_empty_column():
    line = make_layout().format_line({**RECORD, "nombre": None})
    assert line == b"7||12.50|2024-03-05\n"


def test_any_known_encoding_is_accepted_including_utf8():
    assert make_layout(encoding="utf-8").encoding == "utf-8"
    assert make_layout(encoding="cp1252").format_line(RECORD).startswith(b"7|Mu\xf1oz|")


def test_a_value_containing_the_delimiter_is_an_error_and_is_not_escaped():
    with pytest.raises(InvalidValueError, match=r"'nombre'.*delimitador") as error:
        make_layout().format_line({**RECORD, "nombre": "A|B"})
    assert "A|B" not in str(error.value)


def test_missing_column_is_an_error_naming_the_field():
    record = {key: value for key, value in RECORD.items() if key != "fecha"}
    with pytest.raises(InvalidValueError, match=r"'fecha'.*no existe"):
        make_layout().format_line(record)


def test_character_not_representable_in_the_encoding_names_the_field():
    with pytest.raises(InvalidValueError, match=r"'nombre'.*ascii"):
        make_layout(encoding="ascii").format_line(RECORD)


def test_field_errors_propagate():
    with pytest.raises(InvalidValueError, match="'id'"):
        make_layout().format_line({**RECORD, "id": -1})


@pytest.mark.parametrize("delimiter", ["", "||", "a", "7", "\n", "\r"])
def test_delimiter_must_be_a_single_non_alphanumeric_character(delimiter):
    with pytest.raises(InvalidDefinitionError, match="delimitador"):
        make_layout(delimiter=delimiter)


def test_delimiter_must_be_representable_in_the_encoding():
    with pytest.raises(InvalidDefinitionError, match=r"delimitador.*ascii"):
        make_layout(delimiter="¦", encoding="ascii")


def test_unknown_encoding_is_rejected():
    with pytest.raises(InvalidDefinitionError, match="desconocida"):
        make_layout(encoding="no-existe")


def test_layout_needs_unique_fields():
    with pytest.raises(InvalidDefinitionError, match="repetidos: a"):
        make_layout(fields=(TextField("a", 2), TextField("a", 3)))
    with pytest.raises(InvalidDefinitionError, match="al menos un campo"):
        make_layout(fields=())
