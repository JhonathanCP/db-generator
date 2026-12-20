"""Cada tipo de campo, sus límites y los dos layouts: los cinco motores dan los mismos bytes."""

from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal

import pytest
from engine_support import (
    MARK,
    layout_of,
    render_bytes,
    single_field_frame,
)

from db_generator.domain.fields import DateField, DecimalField, Field, IntegerField, TextField


@dataclass(frozen=True)
class Case:
    name: str
    field: Field
    spark_type: str
    values: list
    # Texto esperado del campo en cada línea; None si el layout no admite el caso.
    fixed: list[str] | None
    delimited: list[str]


TEXT = TextField("value", 6, nullable=True)
INTEGER = IntegerField("value", 4, nullable=True)
AMOUNT = DecimalField("value", 8, decimals=2, nullable=True)
AMOUNT_WITH_POINT = DecimalField("value", 8, decimals=2, show_point=True, nullable=True)
FIXED_DATE = DateField("value", 8, pattern="%Y%m%d", nullable=True)
STAMP = DateField("value", 19, pattern="%Y-%m-%d %H:%M:%S", nullable=True)
BIG_DECIMAL = Decimal("12345678901234567890123456789.123456789")
STAMPS = [datetime(2024, 3, 5, 14, 30, 15), datetime(1999, 12, 31, 23, 59, 59, 999999), None]
STAMP_TEXTS = ["2024-03-05 14:30:15", "1999-12-31 23:59:59"]

CASES = [
    Case(
        "text",
        TEXT,
        "string",
        ["ab", "ab  ", "", "  x", "ñandú", "abcdef", "abcdef   ", None, "a\u00a0"],
        [
            "ab    ",
            "ab    ",
            "      ",
            "  x   ",
            "ñandú ",
            "abcdef",
            "abcdef",
            "      ",
            "a\u00a0    ",
        ],
        ["ab", "ab", "", "  x", "ñandú", "abcdef", "abcdef", "", "a\u00a0"],
    ),
    Case(
        "text counted in code points",
        TextField("value", 4),
        "string",
        ["😀😀😀", "a😀", "e\u0301e\u0301"],
        None,
        ["😀😀😀", "a😀", "e\u0301e\u0301"],
    ),
    Case(
        "integer",
        INTEGER,
        "int",
        [0, 7, 9999, None],
        ["0000", "0007", "9999", "0000"],
        ["0", "7", "9999", ""],
    ),
    Case(
        "bigint",
        IntegerField("value", 19),
        "bigint",
        [9223372036854775807, 0],
        ["9223372036854775807", "0" * 19],
        ["9223372036854775807", "0"],
    ),
    Case("tinyint", IntegerField("value", 3), "tinyint", [127, 0], ["127", "000"], ["127", "0"]),
    Case("smallint", IntegerField("value", 5), "smallint", [32767], ["32767"], ["32767"]),
    Case(
        "integer from a decimal without decimals",
        INTEGER,
        "decimal(10,2)",
        [Decimal("5.00"), Decimal("0.00"), Decimal("1234.00")],
        ["0005", "0000", "1234"],
        ["5", "0", "1234"],
    ),
    Case(
        "integer from a decimal with scale 0",
        INTEGER,
        "decimal(5,0)",
        [Decimal(12)],
        ["0012"],
        ["12"],
    ),
    Case(
        "integer from a decimal with many zero decimals",
        INTEGER,
        "decimal(38,9)",
        [Decimal("1234.000000000")],
        ["1234"],
        ["1234"],
    ),
    Case(
        "amount",
        AMOUNT,
        "decimal(15,2)",
        [Decimal("100.50"), Decimal("0.05"), Decimal("0.00"), Decimal("123456.78"), None],
        ["00010050", "00000005", "00000000", "12345678", "00000000"],
        ["10050", "5", "0", "12345678", ""],
    ),
    Case(
        "amount with more decimals than the field, all zero",
        AMOUNT,
        "decimal(12,4)",
        [Decimal("1.2500"), Decimal("0.0000")],
        ["00000125", "00000000"],
        ["125", "0"],
    ),
    Case(
        "amount from a decimal without decimals",
        AMOUNT,
        "decimal(10,0)",
        [Decimal(7)],
        ["00000700"],
        ["700"],
    ),
    Case("amount from an integer", AMOUNT, "int", [7, None], ["00000700", "00000000"], ["700", ""]),
    Case(
        "amount as small as the scale allows",
        DecimalField("value", 12, decimals=9),
        "decimal(38,9)",
        [Decimal("0.000000005")],
        ["000000000005"],
        ["5"],
    ),
    Case(
        "amount with 38 digits",
        DecimalField("value", 40, decimals=9),
        "decimal(38,9)",
        [BIG_DECIMAL],
        ["00" + "12345678901234567890123456789123456789"],
        ["12345678901234567890123456789123456789"],
    ),
    Case(
        "amount that fills the field",
        DecimalField("value", 5, decimals=2),
        "decimal(15,2)",
        [Decimal("123.45")],
        ["12345"],
        ["12345"],
    ),
    Case(
        "negative zero",
        DecimalField("value", 6, decimals=2),
        "decimal(5,2)",
        [Decimal("-0.00")],
        ["000000"],
        ["0"],
    ),
    Case(
        "amount with visible point",
        AMOUNT_WITH_POINT,
        "decimal(15,2)",
        [Decimal("100.50"), Decimal("0.05"), Decimal("0.00"), None],
        ["00100.50", "00000.05", "00000.00", "00000000"],
        ["100.50", "0.05", "0.00", ""],
    ),
    Case(
        "visible point with three decimals",
        DecimalField("value", 8, decimals=3, show_point=True),
        "decimal(10,5)",
        [Decimal("1.50000")],
        ["0001.500"],
        ["1.500"],
    ),
    Case(
        "visible point without decimals",
        DecimalField("value", 5, decimals=0, show_point=True),
        "int",
        [12],
        ["00012"],
        ["12"],
    ),
    Case(
        "visible point from an integer",
        AMOUNT_WITH_POINT,
        "int",
        [7],
        ["00007.00"],
        ["7.00"],
    ),
    Case(
        "date",
        FIXED_DATE,
        "date",
        [date(2024, 3, 5), date(2000, 1, 1), None],
        ["20240305", "20000101", "        "],
        ["20240305", "20000101", ""],
    ),
    Case(
        "timestamp without zone",
        STAMP,
        "timestamp_ntz",
        STAMPS,
        [*STAMP_TEXTS, " " * 19],
        [*STAMP_TEXTS, ""],
    ),
    Case(
        "timestamp",
        STAMP,
        "timestamp",
        STAMPS,
        [*STAMP_TEXTS, " " * 19],
        [*STAMP_TEXTS, ""],
    ),
    Case(
        "day of the year and two-digit year",
        DateField("value", 12, pattern="%d/%m/%y %j"),
        "date",
        [date(2024, 3, 5), date(2023, 12, 31)],
        ["05/03/24 065", "31/12/23 365"],
        ["05/03/24 065", "31/12/23 365"],
    ),
    Case(
        "date with literal text",
        DateField("value", 8, pattern="D%d'T%H%%"),
        "date",
        [date(2024, 3, 5)],
        ["D05'T00%"],
        ["D05'T00%"],
    ),
    Case(
        "time of the day",
        DateField("value", 8, pattern="%H:%M:%S"),
        "timestamp_ntz",
        [datetime(2024, 3, 5, 4, 5, 6)],
        ["04:05:06"],
        ["04:05:06"],
    ),
    Case(
        "date shorter than the field",
        DateField("value", 10, pattern="%d"),
        "date",
        [date(2024, 3, 5)],
        None,
        ["05"],
    ),
]
LAYOUTS = ("fixed", "delimited")


def _expected(case: Case, kind: str) -> bytes:
    if kind == "fixed":
        return "".join(f"{text}Z\r\n" for text in case.fixed).encode("cp1252")
    return "".join(f"{text}|Z\n" for text in case.delimited).encode("utf-8")


@pytest.mark.parametrize(
    ("case", "kind"),
    [
        pytest.param(case, kind, id=f"{case.name}-{kind}")
        for case in CASES
        for kind in LAYOUTS
        # El ancho fijo que rechaza un caso lo cubren las pruebas de datos inválidos.
        if kind == "delimited" or case.fixed is not None
    ],
)
def test_every_engine_gives_the_bytes_of_the_domain(
    spark, build_engine_for, engine_name, case, kind
):
    frame = single_field_frame(spark, case.spark_type, case.values)

    rendered = render_bytes(build_engine_for(engine_name, frame), layout_of(kind, case.field, MARK))

    assert rendered == _expected(case, kind)
