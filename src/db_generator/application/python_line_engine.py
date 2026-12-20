"""Motor de referencia: aplica las reglas del dominio registro a registro."""

from collections.abc import Iterator
from itertools import batched

from db_generator.application.ports import LineBlock, RecordSource, TransactionWindow
from db_generator.domain.definition import TxtDefinition
from db_generator.domain.errors import InvalidValueError
from db_generator.domain.layout import Layout

_LINES_PER_BLOCK = 10_000


class PythonLineEngine:
    def __init__(self, source: RecordSource) -> None:
        self._source = source

    def render(self, definition: TxtDefinition, window: TransactionWindow) -> Iterator[LineBlock]:
        records = enumerate(self._source.read(definition, window), start=1)
        for batch in batched(records, _LINES_PER_BLOCK):
            lines = [_format(definition.layout, number, record) for number, record in batch]
            yield LineBlock(b"".join(lines), len(lines))


def _format(layout: Layout, number: int, record) -> bytes:
    try:
        return layout.format_line(record)
    except InvalidValueError as error:
        raise InvalidValueError(f"Registro {number}: {error}") from error
