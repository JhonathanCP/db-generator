"""Caso de uso: generar el archivo TXT de una definición para una fecha de proceso."""

from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from datetime import date

from db_generator.application.ports import DefinitionRepository, RecordSource, TxtStorage
from db_generator.domain.errors import InvalidValueError
from db_generator.domain.layout import FixedWidthLayout


@dataclass(frozen=True)
class GenerationResult:
    location: str
    records: int


class _FormattedLines:
    """Línea a línea, sin cargar los registros en memoria, y cuenta los que formateó."""

    def __init__(self, layout: FixedWidthLayout, records: Iterator[Mapping[str, object]]) -> None:
        self._layout = layout
        self._records = records
        self.count = 0

    def __iter__(self) -> Iterator[bytes]:
        for number, record in enumerate(self._records, start=1):
            try:
                line = self._layout.format_line(record)
            except InvalidValueError as error:
                raise InvalidValueError(f"Registro {number}: {error}") from error
            self.count = number
            yield line


class GenerateTxtFile:
    def __init__(
        self, definitions: DefinitionRepository, source: RecordSource, storage: TxtStorage
    ) -> None:
        self._definitions = definitions
        self._source = source
        self._storage = storage

    def execute(self, definition_name: str, process_date: date) -> GenerationResult:
        definition = self._definitions.get(definition_name)
        records = self._source.read(definition.query, process_date)
        lines = _FormattedLines(definition.layout, records)
        location = self._storage.save(definition.path_for(process_date), lines)
        return GenerationResult(location=location, records=lines.count)
