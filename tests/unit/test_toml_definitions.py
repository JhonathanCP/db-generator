from datetime import date
from pathlib import Path

import pytest

from db_generator.domain.errors import InvalidDefinitionError
from db_generator.domain.fields import DateField, DecimalField, IntegerField, TextField
from db_generator.domain.layout import DelimitedLayout, FixedWidthLayout, LineEnding
from db_generator.infrastructure.toml_definitions import TomlDefinitionRepository

REAL_DEFINITIONS = Path(__file__).parents[2] / "definitions"

HEADER = """
query = "SELECT 1"
path = "salida/{process_date:%Y%m%d}.txt"
encoding = "cp1252"
line_ending = "LF"
"""
FIELDS = """
[[fields]]
name = "id"
type = "integer"
length = 4

[[fields]]
name = "nombre"
type = "text"
length = 10
nullable = true

[[fields]]
name = "importe"
type = "decimal"
length = 8
decimals = 2

[[fields]]
name = "fecha"
type = "date"
length = 8
format = "%Y%m%d"
"""


def repository_with(tmp_path: Path, content: str, name: str = "demo") -> TomlDefinitionRepository:
    (tmp_path / f"{name}.toml").write_text(content, encoding="utf-8")
    return TomlDefinitionRepository(tmp_path)


def test_reads_every_field_type(tmp_path):
    definition = repository_with(tmp_path, HEADER + FIELDS).get("demo")

    assert definition.name == "demo"
    assert definition.query == "SELECT 1"
    assert definition.path_for(date(2024, 3, 5)) == "salida/20240305.txt"
    assert definition.layout.encoding == "cp1252"
    assert definition.layout.line_ending is LineEnding.LF
    assert definition.layout.fields == (
        IntegerField("id", 4),
        TextField("nombre", 10, nullable=True),
        DecimalField("importe", 8, decimals=2),
        DateField("fecha", 8, pattern="%Y%m%d"),
    )


def test_the_shipped_fixed_width_broad_is_valid():
    definition = TomlDefinitionRepository(REAL_DEFINITIONS).get("broad_fijo")

    assert isinstance(definition.layout, FixedWidthLayout)
    assert definition.layout.line_length == 408
    assert definition.layout.encoding == "cp1252"
    assert definition.layout.line_ending is LineEnding.CRLF
    assert definition.path_for(date(2024, 3, 5)) == "fijo/2024/03/05/BROAD_20240305.txt"


def test_the_shipped_data_lake_broad_is_valid_and_has_the_same_columns():
    repository = TomlDefinitionRepository(REAL_DEFINITIONS)
    fixed = repository.get("broad_fijo")
    data_lake = repository.get("broad_datalake")

    assert isinstance(data_lake.layout, DelimitedLayout)
    assert data_lake.layout.delimiter == "|"
    assert data_lake.layout.encoding == "utf-8"
    assert data_lake.layout.line_ending is LineEnding.LF
    assert [field.name for field in data_lake.layout.fields] == [
        field.name for field in fixed.layout.fields
    ]
    assert data_lake.query == fixed.query
    assert data_lake.path_for(date(2024, 3, 5)) == (
        "datalake/broad_transaction/payment_date=2024-03-05/broad_20240305.txt"
    )


def test_a_delimiter_makes_the_layout_delimited(tmp_path):
    content = (
        HEADER
        + 'delimiter = "|"\n'
        + FIELDS.replace("decimals = 2", "decimals = 2\nshow_point = true")
    )

    layout = repository_with(tmp_path, content).get("demo").layout

    assert isinstance(layout, DelimitedLayout)
    assert layout.delimiter == "|"
    assert layout.fields[2] == DecimalField("importe", 8, decimals=2, show_point=True)


def test_without_a_delimiter_the_layout_is_fixed_width(tmp_path):
    layout = repository_with(tmp_path, HEADER + FIELDS).get("demo").layout

    assert isinstance(layout, FixedWidthLayout)
    assert layout.fields[2] == DecimalField("importe", 8, decimals=2, show_point=False)


def test_an_invalid_delimiter_is_reported(tmp_path):
    with pytest.raises(InvalidDefinitionError, match="delimitador"):
        repository_with(tmp_path, HEADER + 'delimiter = "ab"\n' + FIELDS).get("demo")


@pytest.mark.parametrize("name", ["", "../demo", "sub/demo", "sub\\demo", "/demo"])
def test_names_with_path_separators_are_rejected(tmp_path, name):
    with pytest.raises(InvalidDefinitionError, match="Nombre de definición inválido"):
        TomlDefinitionRepository(tmp_path).get(name)


def test_missing_file_is_reported(tmp_path):
    with pytest.raises(InvalidDefinitionError, match="No existe la definición 'demo'"):
        TomlDefinitionRepository(tmp_path).get("demo")


def test_malformed_toml_is_reported(tmp_path):
    with pytest.raises(InvalidDefinitionError, match="TOML inválido"):
        repository_with(tmp_path, "esto no es = = toml").get("demo")


@pytest.mark.parametrize("key", ["query", "path", "encoding", "line_ending"])
def test_missing_top_level_key_is_reported(tmp_path, key):
    header = "\n".join(line for line in HEADER.splitlines() if not line.startswith(key))
    with pytest.raises(InvalidDefinitionError, match=f"falta la clave '{key}'"):
        repository_with(tmp_path, header + FIELDS).get("demo")


def test_missing_fields_is_reported(tmp_path):
    with pytest.raises(InvalidDefinitionError, match="falta la clave 'fields'"):
        repository_with(tmp_path, HEADER).get("demo")


def test_unknown_top_level_key_is_reported(tmp_path):
    with pytest.raises(InvalidDefinitionError, match="claves desconocidas: extra"):
        repository_with(tmp_path, HEADER + 'extra = "x"\n' + FIELDS).get("demo")


@pytest.mark.parametrize(
    ("old", "new", "message"),
    [
        ('query = "SELECT 1"', "query = 1", "'query' debe ser de tipo str"),
        ('encoding = "cp1252"', "encoding = true", "'encoding' debe ser de tipo str"),
        ('line_ending = "LF"', 'line_ending = "CR"', "'line_ending' debe ser uno de LF, CRLF"),
        ("length = 4", 'length = "4"', "'length' debe ser de tipo int"),
        ("length = 4", "length = true", "'length' debe ser de tipo int"),
        ("nullable = true", 'nullable = "si"', "'nullable' debe ser de tipo bool"),
        ("decimals = 2", "decimals = 2.5", "'decimals' debe ser de tipo int"),
        ("decimals = 2", "decimals = 2\nshow_point = 1", "'show_point' debe ser de tipo bool"),
        (
            'line_ending = "LF"',
            'line_ending = "LF"\ndelimiter = 1',
            "'delimiter' debe ser de tipo str",
        ),
        ('format = "%Y%m%d"', "format = 5", "'format' debe ser de tipo str"),
        ('type = "date"', 'type = "timestamp"', "'type' debe ser uno de text, integer"),
        ('name = "id"', "name = 3", "'name' debe ser de tipo str"),
    ],
)
def test_wrong_values_are_reported_with_a_clear_message(tmp_path, old, new, message):
    content = (HEADER + FIELDS).replace(old, new, 1)
    with pytest.raises(InvalidDefinitionError, match=message):
        repository_with(tmp_path, content).get("demo")


def test_fields_must_be_a_list(tmp_path):
    with pytest.raises(InvalidDefinitionError, match="'fields' debe ser de tipo list"):
        repository_with(tmp_path, HEADER.replace("\n", "\n", 1) + "fields = 3\n").get("demo")


def test_each_field_must_be_a_table(tmp_path):
    with pytest.raises(InvalidDefinitionError, match=r"fields\[0\]: cada campo debe ser una tabla"):
        repository_with(tmp_path, HEADER + "fields = [1]\n").get("demo")


@pytest.mark.parametrize(
    ("old", "new", "message"),
    [
        ('name = "id"\n', "", r"fields\[0\]: falta la clave 'name'"),
        ('type = "integer"\n', "", r"fields\[0\]: falta la clave 'type'"),
        ("length = 4\n", "", r"fields\[0\]: falta la clave 'length'"),
        ("decimals = 2\n", "", r"fields\[2\]: falta la clave 'decimals'"),
        ('format = "%Y%m%d"\n', "", r"fields\[3\]: falta la clave 'format'"),
        ('type = "integer"', 'type = "integer"\ncolor = "rojo"', "claves desconocidas: color"),
        ('type = "text"', 'type = "text"\ndecimals = 2', "claves desconocidas: decimals"),
    ],
)
def test_field_keys_are_checked(tmp_path, old, new, message):
    content = (HEADER + FIELDS).replace(old, new, 1)
    with pytest.raises(InvalidDefinitionError, match=message):
        repository_with(tmp_path, content).get("demo")


def test_domain_validation_errors_surface_as_invalid_definition(tmp_path):
    content = (HEADER + FIELDS).replace("length = 4", "length = 0", 1)
    with pytest.raises(InvalidDefinitionError, match="longitud"):
        repository_with(tmp_path, content).get("demo")
