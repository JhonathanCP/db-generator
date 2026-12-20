from datetime import date

import pytest

from db_generator.domain.definition import TxtDefinition
from db_generator.domain.errors import InvalidDefinitionError
from db_generator.domain.fields import TextField
from db_generator.domain.layout import FixedWidthLayout, LineEnding

LAYOUT = FixedWidthLayout(
    fields=(TextField("campo", 5),), encoding="cp1252", line_ending=LineEnding.LF
)


def make_definition(query="SELECT 1", path_pattern="salida/{process_date:%Y%m%d}.txt"):
    return TxtDefinition(name="demo", query=query, path_pattern=path_pattern, layout=LAYOUT)


def test_path_is_built_from_the_process_date():
    definition = make_definition(
        path_pattern="mov/{process_date:%Y/%m/%d}/MOV_{process_date:%Y%m%d}.txt"
    )
    assert definition.path_for(date(2024, 3, 5)) == "mov/2024/03/05/MOV_20240305.txt"


def test_path_without_placeholders_is_valid():
    assert make_definition(path_pattern="fijo.txt").path_for(date(2024, 3, 5)) == "fijo.txt"


@pytest.mark.parametrize("query", ["", "   ", "\n\t"])
def test_query_cannot_be_blank(query):
    with pytest.raises(InvalidDefinitionError, match="consulta"):
        make_definition(query=query)


@pytest.mark.parametrize(
    "path_pattern",
    ["", "/etc/salida.txt", "../salida.txt", "a/../../salida.txt", "a/{process_date:%Y}/../b"],
)
def test_path_must_be_relative_and_stay_inside_the_destination(path_pattern):
    with pytest.raises(InvalidDefinitionError, match="relativa"):
        make_definition(path_pattern=path_pattern)


@pytest.mark.parametrize(
    "path_pattern",
    ["{otro}.txt", "{}.txt", "{0}.txt", "{process_date.nada}.txt", "{process_date.txt"],
)
def test_path_with_an_unknown_placeholder_is_rejected(path_pattern):
    with pytest.raises(InvalidDefinitionError, match="process_date"):
        make_definition(path_pattern=path_pattern)


def test_a_numbered_path_adds_the_sequence_before_the_extension():
    definition = make_definition(
        path_pattern="mov/{process_date:%Y/%m/%d}/MOV_{process_date:%Y%m%d}.txt"
    )

    assert definition.path_for(date(2024, 3, 5), 2) == "mov/2024/03/05/MOV_20240305_002.txt"
    assert definition.path_for(date(2024, 3, 5), 0) == "mov/2024/03/05/MOV_20240305.txt"
