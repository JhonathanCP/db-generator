from collections.abc import Iterable, Iterator, Mapping
from datetime import date

import pytest

from db_generator.application.generate_txt_file import GenerateTxtFile, GenerationResult
from db_generator.domain.definition import TxtDefinition
from db_generator.domain.errors import InvalidDefinitionError, InvalidValueError
from db_generator.domain.fields import IntegerField, TextField
from db_generator.domain.layout import FixedWidthLayout, LineEnding

PROCESS_DATE = date(2024, 3, 5)
DEFINITION = TxtDefinition(
    name="demo",
    query="SELECT id, nombre FROM t WHERE f = :process_date",
    path_pattern="demo/{process_date:%Y%m%d}.txt",
    layout=FixedWidthLayout(
        fields=(IntegerField("id", 3), TextField("nombre", 6)),
        encoding="cp1252",
        line_ending=LineEnding.LF,
    ),
)


class InMemoryDefinitions:
    def get(self, name: str) -> TxtDefinition:
        if name != DEFINITION.name:
            raise InvalidDefinitionError(f"No existe la definición '{name}'.")
        return DEFINITION


class FakeSource:
    def __init__(self, records: list[Mapping[str, object]]) -> None:
        self._records = records
        self.produced = 0
        self.received: tuple[str, date] | None = None

    def read(self, query: str, process_date: date) -> Iterator[Mapping[str, object]]:
        self.received = (query, process_date)
        for record in self._records:
            self.produced += 1
            yield record


class FakeStorage:
    def __init__(self, source: FakeSource | None = None) -> None:
        self._source = source
        self.path: str | None = None
        self.content = b""
        self.produced_at_first_line: int | None = None

    def save(self, path: str, lines: Iterable[bytes]) -> str:
        self.path = path
        for line in lines:
            if self.produced_at_first_line is None and self._source:
                self.produced_at_first_line = self._source.produced
            self.content += line
        return f"memoria://{path}"


def generate(records, storage=None):
    source = FakeSource(records)
    storage = storage or FakeStorage(source)
    use_case = GenerateTxtFile(InMemoryDefinitions(), source, storage)
    return use_case, source, storage


def test_generates_the_file_and_reports_location_and_records():
    use_case, _, storage = generate(
        [{"id": 1, "nombre": "Ana"}, {"id": 22, "nombre": "Luis"}],
    )

    result = use_case.execute("demo", PROCESS_DATE)

    assert result == GenerationResult(location="memoria://demo/20240305.txt", records=2)
    assert storage.content == b"001Ana   \n022Luis  \n"


def test_queries_with_the_definition_query_and_the_process_date():
    use_case, source, _ = generate([])

    use_case.execute("demo", PROCESS_DATE)

    assert source.received == (DEFINITION.query, PROCESS_DATE)


def test_without_records_it_generates_an_empty_file():
    use_case, _, storage = generate([])

    result = use_case.execute("demo", PROCESS_DATE)

    assert result.records == 0
    assert storage.path == "demo/20240305.txt"
    assert storage.content == b""


def test_records_are_streamed_not_loaded_in_memory():
    records = [{"id": number, "nombre": "x"} for number in range(1, 6)]
    use_case, source, storage = generate(records)

    use_case.execute("demo", PROCESS_DATE)

    assert storage.produced_at_first_line == 1
    assert source.produced == 5


def test_invalid_value_reports_the_record_number_and_keeps_the_cause():
    use_case, _, _ = generate(
        [{"id": 1, "nombre": "Ana"}, {"id": 2, "nombre": "Ana"}, {"id": -3, "nombre": "Ana"}],
    )

    with pytest.raises(InvalidValueError, match=r"Registro 3: Campo 'id'") as error:
        use_case.execute("demo", PROCESS_DATE)

    assert isinstance(error.value.__cause__, InvalidValueError)
    assert "-3" not in str(error.value)


def test_unknown_definition_is_reported():
    use_case, _, _ = generate([])

    with pytest.raises(InvalidDefinitionError, match="otra"):
        use_case.execute("otra", PROCESS_DATE)
