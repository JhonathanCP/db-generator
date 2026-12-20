"""Un dato inválido lo rechazan los cinco motores y con el mismo mensaje: registro y campo."""

from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal

import pytest
from engine_support import (
    MARK,
    delimited_layout,
    fixed_layout,
    layout_of,
    render_bytes,
    single_field_frame,
)

from db_generator.domain.errors import InvalidValueError
from db_generator.domain.fields import DateField, DecimalField, Field, IntegerField, TextField
from db_generator.infrastructure.pipeline_settings import EngineName


@dataclass(frozen=True)
class Case:
    name: str
    field: Field
    spark_type: str
    values: list
    record: int = 3  # el registro inválido; los anteriores son válidos
    layouts: tuple[str, ...] = ("fixed", "delimited")
    leak: str | None = None  # el valor inválido, que el mensaje no debe contener


TEXT = TextField("value", 6)
NULLABLE_TEXT = TextField("value", 6, nullable=True)
INTEGER = IntegerField("value", 4)
NULLABLE_INTEGER = IntegerField("value", 4, nullable=True)
AMOUNT = DecimalField("value", 8, decimals=2)
NULLABLE_AMOUNT = DecimalField("value", 8, decimals=2, nullable=True)
NULLABLE_DATE = DateField("value", 8, pattern="%Y%m%d", nullable=True)
FIXED_DATE = DateField("value", 8, pattern="%Y%m%d")
THREE_DATES = [date(2024, 3, 5), date(2024, 3, 6), date(2024, 3, 7)]
CONTROL_CHARACTERS = ["\x00", "\x01", "\t", "\n", "\r", "\x1f", "\x7f", "\x80", "\x85", "\x9f"]

CASES = [
    Case("text too long", TEXT, "string", ["ab", "cd", "abcdefg"], leak="abcdefg"),
    Case("text too long after its trailing spaces", TEXT, "string", ["a", "b", "abcdefg  "]),
    Case("text of more code points than the field", TEXT, "string", ["a", "b", "😀" * 7]),
    Case("text null", TEXT, "string", ["ab", "cd", None]),
    *(
        Case(
            f"text with control character {character!r}",
            TEXT,
            "string",
            ["a", "b", f"x{character}"],
        )
        for character in CONTROL_CHARACTERS
    ),
    Case("text with the delimiter", TEXT, "string", ["a", "b", "x|y"], layouts=("delimited",)),
    Case("integer in a text field", NULLABLE_TEXT, "int", [None, None, 7]),
    Case("float in a text field", NULLABLE_TEXT, "double", [None, None, 1.5]),
    Case("boolean in a text field", NULLABLE_TEXT, "boolean", [None, None, True]),
    Case("date in a text field", NULLABLE_TEXT, "date", [None, None, date(2024, 3, 5)]),
    Case("decimal in a text field", NULLABLE_TEXT, "decimal(5,2)", [None, None, Decimal("1.50")]),
    Case("integer too long", INTEGER, "int", [1, 2, 10000]),
    Case("negative integer", INTEGER, "int", [1, 2, -1]),
    Case("integer null", INTEGER, "int", [1, 2, None]),
    Case("double in an integer field", NULLABLE_INTEGER, "double", [None, None, 1.5]),
    Case("float in an integer field", NULLABLE_INTEGER, "float", [None, None, 2.0]),
    Case("text in an integer field", NULLABLE_INTEGER, "string", [None, None, "5"]),
    Case("boolean in an integer field", NULLABLE_INTEGER, "boolean", [None, None, True]),
    Case("date in an integer field", NULLABLE_INTEGER, "date", [None, None, date(2024, 3, 5)]),
    Case(
        "integer from a decimal with significant decimals",
        INTEGER,
        "decimal(10,2)",
        [Decimal("1.00"), Decimal("2.00"), Decimal("5.10")],
    ),
    Case(
        "integer from a tiny decimal",
        INTEGER,
        "decimal(38,9)",
        [Decimal(1), Decimal(2), Decimal("0.000000005")],
    ),
    Case(
        "amount with more decimals than the field",
        AMOUNT,
        "decimal(10,3)",
        [Decimal("1.250"), Decimal("2.000"), Decimal("1.251")],
        leak="1.251",
    ),
    Case(
        "tiny amount",
        AMOUNT,
        "decimal(38,9)",
        [Decimal(1), Decimal(2), Decimal("0.000000005")],
    ),
    Case(
        "negative amount",
        AMOUNT,
        "decimal(15,2)",
        [Decimal("1.00"), Decimal("2.00"), Decimal("-5.00")],
    ),
    Case(
        "negative tiny amount",
        DecimalField("value", 12, decimals=9),
        "decimal(38,9)",
        [Decimal(1), Decimal(2), Decimal("-0.000000005")],
    ),
    Case(
        "amount too long",
        DecimalField("value", 5, decimals=2),
        "decimal(15,2)",
        [Decimal("1.00"), Decimal("2.00"), Decimal("1234.56")],
        leak="1234.56",
    ),
    Case(
        "amount too long with visible point",
        DecimalField("value", 8, decimals=2, show_point=True),
        "decimal(15,2)",
        [Decimal("1.00"), Decimal("2.00"), Decimal("123456.78")],
        leak="123456.78",
    ),
    Case(
        "amount of 38 digits in a short field",
        DecimalField("value", 10, decimals=9),
        "decimal(38,9)",
        [Decimal(1), Decimal(2), Decimal("12345678901234567890123456789.123456789")],
    ),
    Case(
        "amount null",
        AMOUNT,
        "decimal(15,2)",
        [Decimal("1.00"), Decimal("2.00"), None],
    ),
    Case("double in an amount field", NULLABLE_AMOUNT, "double", [None, None, 1.5]),
    Case("boolean in an amount field", NULLABLE_AMOUNT, "boolean", [None, None, False]),
    Case("text in an amount field", NULLABLE_AMOUNT, "string", [None, None, "1.50"]),
    Case(
        "date whose pattern is longer than the field",
        DateField("value", 8, pattern="%Y-%m-%d"),
        "date",
        THREE_DATES,
        record=1,
    ),
    Case(
        "date whose pattern is shorter than the fixed field",
        DateField("value", 8, pattern="%d"),
        "date",
        THREE_DATES,
        record=1,
        layouts=("fixed",),
    ),
    Case(
        "date that contains the delimiter",
        DateField("value", 10, pattern="%d|%m"),
        "date",
        THREE_DATES,
        record=1,
        layouts=("delimited",),
    ),
    Case("date null", FIXED_DATE, "date", [*THREE_DATES[:2], None]),
    Case("text in a date field", NULLABLE_DATE, "string", [None, None, "20240305"]),
    Case("integer in a date field", NULLABLE_DATE, "int", [None, None, 20240305]),
    Case("decimal in a date field", NULLABLE_DATE, "decimal(8,0)", [None, None, Decimal(1)]),
    Case(
        "timestamp whose pattern is longer than the field",
        DateField("value", 8, pattern="%Y%m%d %H"),
        "timestamp_ntz",
        [datetime(2024, 3, 5, 1), datetime(2024, 3, 5, 2), datetime(2024, 3, 5, 3)],
        record=1,
    ),
]
UNREPRESENTABLE = [
    pytest.param(fixed_layout, "Ā", {"encoding": "cp1252"}, id="fixed cp1252"),
    pytest.param(fixed_layout, "€", {"encoding": "latin-1"}, id="fixed latin-1"),
    pytest.param(fixed_layout, "ñ", {"encoding": "ascii"}, id="fixed ascii"),
    pytest.param(delimited_layout, "ñ", {"encoding": "ascii"}, id="delimited ascii"),
    pytest.param(delimited_layout, "€", {"encoding": "latin-1"}, id="delimited latin-1"),
    pytest.param(delimited_layout, "😀", {"encoding": "cp1252"}, id="delimited cp1252"),
]


@pytest.fixture(scope="module")
def reference_messages() -> dict:
    """Lo que dice el motor python de cada caso: se calcula una vez, no una por motor."""
    return {}


def _message(engine, layout) -> str:
    with pytest.raises(InvalidValueError) as caught:
        render_bytes(engine, layout)
    return str(caught.value)


def _reference_message(reference_messages, key, build_engine_for, frame, layout) -> str:
    if key not in reference_messages:
        reference_messages[key] = _message(build_engine_for(EngineName.PYTHON, frame), layout)
    return reference_messages[key]


@pytest.mark.parametrize(
    ("case", "kind"),
    [pytest.param(case, kind, id=f"{case.name}-{kind}") for case in CASES for kind in case.layouts],
)
def test_an_invalid_value_gives_the_same_message_in_every_engine(
    spark, build_engine_for, reference_messages, engine_name, case, kind
):
    frame = single_field_frame(spark, case.spark_type, case.values)
    layout = layout_of(kind, case.field, MARK)

    message = _message(build_engine_for(engine_name, frame), layout)

    reference = _reference_message(
        reference_messages, (case.name, kind), build_engine_for, frame, layout
    )
    assert message == reference
    assert message.startswith(f"Registro {case.record}: Campo 'value':")
    if case.leak:
        assert case.leak not in message


@pytest.mark.parametrize(("layout_of_encoding", "character", "options"), UNREPRESENTABLE)
def test_a_character_the_encoding_cannot_represent_is_rejected_by_every_engine(
    spark, build_engine_for, reference_messages, engine_name, layout_of_encoding, character, options
):
    frame = single_field_frame(spark, "string", ["ab", "cd", f"x{character}"])
    layout = layout_of_encoding(TextField("value", 6), MARK, **options)

    message = _message(build_engine_for(engine_name, frame), layout)

    reference = _reference_message(
        reference_messages, (character, repr(options)), build_engine_for, frame, layout
    )
    assert message == reference
    assert message.startswith("Registro 3: Campo 'value': contiene un carácter")
    assert character not in message
