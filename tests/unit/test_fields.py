from datetime import date, datetime
from decimal import Decimal

import pytest

from db_generator.domain.errors import InvalidDefinitionError, InvalidValueError
from db_generator.domain.fields import DateField, DecimalField, IntegerField, TextField

DIGITS_38 = "12345678901234567890123456789012345678"


@pytest.mark.parametrize(
    ("value", "length", "expected"),
    [
        ("Ana", 5, "Ana  "),
        ("Ana", 3, "Ana"),
        ("Ana   ", 5, "Ana  "),  # CHAR de SQL Server: el relleno no cuenta
        ("Ana   ", 3, "Ana"),
        (" Ana", 5, " Ana "),  # los espacios iniciales sí son datos
        ("Peña Ñahui", 12, "Peña Ñahui  "),
        ("", 3, "   "),
        ("    ", 3, "   "),
    ],
)
def test_text_is_left_aligned_and_padded_with_spaces(value, length, expected):
    assert TextField("campo", length).format(value) == expected


@pytest.mark.parametrize(
    ("value", "reason"),
    [
        ("abcd", "excede"),
        (42, "se esperaba texto"),
        (b"abc", "se esperaba texto"),
        ("a\nb", "caracteres de control"),
        ("a\r\nb", "caracteres de control"),
        ("a\tb", "caracteres de control"),
        ("a\x00b", "caracteres de control"),
        (None, "no admite nulos"),
    ],
)
def test_text_rejects_invalid_values(value, reason):
    with pytest.raises(InvalidValueError, match=reason) as error:
        TextField("campo", 3).format(value)
    assert "'campo'" in str(error.value)


def test_text_is_never_truncated():
    with pytest.raises(InvalidValueError, match="excede"):
        TextField("campo", 5).format("123456")


@pytest.mark.parametrize(
    ("value", "length", "expected"),
    [
        (42, 5, "00042"),
        (0, 3, "000"),
        (99999, 5, "99999"),
        (Decimal(42), 5, "00042"),
        (Decimal("42.00"), 5, "00042"),
        (Decimal("4.2E+1"), 5, "00042"),
        (Decimal(DIGITS_38), 38, DIGITS_38),
    ],
)
def test_integer_is_right_aligned_and_padded_with_zeros(value, length, expected):
    assert IntegerField("campo", length).format(value) == expected


@pytest.mark.parametrize(
    ("value", "reason"),
    [
        (100000, "excede"),
        (-1, "negativos"),
        (Decimal("-5"), "negativos"),
        (Decimal("1.5"), "decimales"),
        (Decimal("NaN"), "finito"),
        (Decimal("Infinity"), "finito"),
        (True, "se esperaba un número exacto"),
        (1.0, "Convierta la columna a DECIMAL"),
        ("12", "se esperaba un número exacto"),
        (None, "no admite nulos"),
    ],
)
def test_integer_rejects_invalid_values(value, reason):
    with pytest.raises(InvalidValueError, match=reason) as error:
        IntegerField("campo", 5).format(value)
    assert "'campo'" in str(error.value)


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (Decimal("1234.5"), "000000000123450"),  # el punto decimal es implícito
        (Decimal("1234.5000"), "000000000123450"),
        (Decimal("10.5000"), "000000000001050"),  # ceros finales no son decimales significativos
        (Decimal("0.01"), "000000000000001"),
        (Decimal("0"), "000000000000000"),
        (Decimal("1E+2"), "000000000010000"),
        (Decimal("-0.00"), "000000000000000"),
        (7, "000000000000700"),
        (Decimal("9999999999999.99"), "999999999999999"),
    ],
)
def test_decimal_has_implicit_decimal_point(value, expected):
    assert DecimalField("importe", 15, decimals=2).format(value) == expected


def test_decimal_without_decimals_is_an_integer_amount():
    assert DecimalField("importe", 5, decimals=0).format(Decimal("42")) == "00042"


def test_decimal_keeps_precision_beyond_the_default_decimal_context():
    field = DecimalField("importe", 38, decimals=10)
    value = Decimal("1234567890123456789012345678.1234567891")  # DECIMAL(38,10)
    assert field.format(value) == "12345678901234567890123456781234567891"


@pytest.mark.parametrize(
    ("value", "reason"),
    [
        (Decimal("1.005"), "decimales significativos"),  # nunca se redondea
        (Decimal("10000000000000.00"), "excede"),
        (Decimal("-1.00"), "negativos"),
        (Decimal("NaN"), "finito"),
        (Decimal("-Infinity"), "finito"),
        (1.5, "Convierta la columna a DECIMAL"),
        (True, "se esperaba un número exacto"),
        ("1.5", "se esperaba un número exacto"),
        (None, "no admite nulos"),
    ],
)
def test_decimal_rejects_invalid_values(value, reason):
    with pytest.raises(InvalidValueError, match=reason) as error:
        DecimalField("importe", 15, decimals=2).format(value)
    assert "'importe'" in str(error.value)


@pytest.mark.parametrize(
    ("value", "pattern", "length", "expected"),
    [
        (date(2024, 3, 5), "%Y%m%d", 8, "20240305"),
        (datetime(2024, 3, 5, 13, 45, 10), "%Y%m%d", 8, "20240305"),
        (datetime(2024, 3, 5, 13, 45, 10), "%H%M%S", 6, "134510"),
        (date(2024, 3, 5), "%d/%m/%Y", 10, "05/03/2024"),
    ],
)
def test_date_is_formatted_with_the_pattern(value, pattern, length, expected):
    assert DateField("fecha", length, pattern=pattern).format(value) == expected


@pytest.mark.parametrize(
    ("value", "length", "reason"),
    [
        (date(2024, 3, 5), 10, "produce 8 caracteres"),
        (date(2024, 3, 5), 6, "excede"),
        ("20240305", 8, "se esperaba una fecha"),
        (20240305, 8, "se esperaba una fecha"),
        (None, 8, "no admite nulos"),
    ],
)
def test_date_rejects_invalid_values(value, length, reason):
    with pytest.raises(InvalidValueError, match=reason) as error:
        DateField("fecha", length, pattern="%Y%m%d").format(value)
    assert "'fecha'" in str(error.value)


@pytest.mark.parametrize(
    ("field", "expected"),
    [
        (TextField("campo", 4, nullable=True), "    "),
        (IntegerField("campo", 4, nullable=True), "0000"),
        (DecimalField("campo", 4, nullable=True, decimals=2), "0000"),
        (DateField("campo", 8, nullable=True, pattern="%Y%m%d"), "        "),
    ],
)
def test_null_is_filled_when_the_field_is_nullable(field, expected):
    assert field.format(None) == expected


@pytest.mark.parametrize(
    ("field", "value"),
    [
        (TextField("campo", 12), "CLAVE-SECRETA-1"),
        (TextField("campo", 20), "CLAVE\nSECRETA"),
        (IntegerField("campo", 3), 98765),
        (IntegerField("campo", 10), -98765),
        (IntegerField("campo", 10), Decimal("98765.5")),
        (DecimalField("campo", 10, decimals=2), Decimal("98765.4321")),
        (DecimalField("campo", 10, decimals=2), 98765.4321),
        (DecimalField("campo", 10, decimals=2), Decimal("-98765.43")),
        (DateField("campo", 8, pattern="%Y"), date(2024, 3, 5)),
        (DateField("campo", 8, pattern="%Y%m%d"), "98765-secreto"),
    ],
)
def test_error_messages_never_include_the_value(field, value):
    with pytest.raises(InvalidValueError) as error:
        field.format(value)
    message = str(error.value)
    for secret in ("CLAVE", "SECRETA", "98765", "secreto"):
        assert secret not in message


@pytest.mark.parametrize("name", ["", "   "])
def test_field_name_cannot_be_blank(name):
    with pytest.raises(InvalidDefinitionError, match="nombre"):
        TextField(name, 5)


@pytest.mark.parametrize("length", [0, -3])
def test_field_length_must_be_positive(length):
    with pytest.raises(InvalidDefinitionError, match="longitud"):
        IntegerField("campo", length)


@pytest.mark.parametrize("decimals", [-1, 5, 6])
def test_decimals_must_be_between_zero_and_length_minus_one(decimals):
    with pytest.raises(InvalidDefinitionError, match="decimales"):
        DecimalField("importe", 5, decimals=decimals)
