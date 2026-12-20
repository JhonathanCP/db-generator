"""Datos aleatorios con las dos definiciones reales: los cinco motores dan los mismos bytes."""

import random
import string
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path

import pytest
from engine_support import WINDOW

from db_generator.domain.definition import TxtDefinition
from db_generator.domain.fields import DateField, DecimalField, Field, IntegerField, TextField
from db_generator.infrastructure.toml_definitions import TomlDefinitionRepository

DEFINITIONS = Path(__file__).parents[2] / "definitions"
ROWS = 2000
SEED = 20240305
# Caracteres que cp1252 (la codificación del broad fijo) representa; el palote nunca va en un dato.
LETTERS = string.ascii_letters + string.digits + " .-_/ñÑáéíóúÁÉÍÓÚüÜ€"


def _text(rng: random.Random, field: Field) -> str:
    if rng.random() < 0.1:
        return rng.choice(["", " " * rng.randint(1, field.length)])
    length = rng.randint(1, field.length)
    text = "".join(rng.choice(LETTERS) for _ in range(length))
    # Los CHAR de SQL Server llegan con espacios al final: no son dato.
    return text.rstrip(" ") + " " * (
        field.length - len(text.rstrip(" ")) if rng.random() < 0.3 else 0
    )


def _value(rng: random.Random, field: Field):
    match field:
        case TextField():
            return _text(rng, field)
        case IntegerField():
            return rng.randint(0, 10**field.length - 1)
        case DecimalField():
            # El punto visible agrega un carácter: un dígito menos para que siempre quepa.
            return Decimal(rng.randint(0, 10 ** (field.length - 2) - 1)).scaleb(-field.decimals)
        case DateField():
            return date(1990, 1, 1) + timedelta(days=rng.randint(0, 365 * 60))


def _spark_type(field: Field) -> str:
    match field:
        case TextField():
            return "string"
        case IntegerField():
            return "int"
        case DecimalField():
            return "decimal(15,2)"
        case DateField():
            return "date"


@pytest.fixture(scope="module")
def definitions() -> list[TxtDefinition]:
    repository = TomlDefinitionRepository(DEFINITIONS)
    return [repository.get("broad_fijo"), repository.get("broad_datalake")]


@pytest.fixture
def random_rows(definitions):
    fields = definitions[0].layout.fields
    rng = random.Random(SEED)
    return [{field.name: _value(rng, field) for field in fields} for _ in range(ROWS)]


@pytest.mark.parametrize("name", ["broad_fijo", "broad_datalake"])
def test_two_thousand_random_records_give_the_same_bytes(
    spark, build_engine_for, engine_name, definitions, random_rows, name
):
    definition = next(definition for definition in definitions if definition.name == name)
    fields = definition.layout.fields
    schema = ", ".join(f"{field.name} {_spark_type(field)}" for field in fields)
    frame = spark.createDataFrame(
        [tuple(row[field.name] for field in fields) for row in random_rows], schema
    )
    expected = b"".join(definition.layout.format_line(row) for row in random_rows)

    engine = build_engine_for(engine_name, frame)

    assert b"".join(block.content for block in engine.render(definition, WINDOW)) == expected
