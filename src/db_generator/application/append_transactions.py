"""Caso de uso: agregar al archivo de un día las transacciones que le faltan."""

from collections.abc import Iterable, Iterator

from db_generator.application.ports import (
    AppendResult,
    DefinitionRepository,
    LineBlock,
    LineEngine,
    PendingAppend,
    TxtStorage,
)
from db_generator.domain.errors import FileOutOfSyncError


class _CountedContent:
    """El contenido de los bloques, sin acumularlos en memoria, y cuenta los registros."""

    def __init__(self, blocks: Iterable[LineBlock]) -> None:
        self._blocks = blocks
        self.records = 0

    def __iter__(self) -> Iterator[bytes]:
        for block in self._blocks:
            self.records += block.records
            yield block.content


class AppendTransactions:
    def __init__(
        self, definitions: DefinitionRepository, engine: LineEngine, storage: TxtStorage
    ) -> None:
        self._definitions = definitions
        self._engine = engine
        self._storage = storage

    def execute(self, definition_name: str, pending: PendingAppend) -> AppendResult:
        _require_complete_file(pending)
        definition = self._definitions.get(definition_name)
        content = _CountedContent(self._engine.render(definition, pending.window))
        path = definition.path_for(pending.window.payment_date)
        stored = self._storage.append(path, pending.confirmed_bytes, content)
        return AppendResult(stored.location, content.records, stored.size)


def _require_complete_file(pending: PendingAppend) -> None:
    """Agregar sobre un archivo al que le faltan transacciones las dejaría fuera sin aviso."""
    if pending.skipped_records:
        received = pending.confirmed_records + pending.skipped_records
        raise FileOutOfSyncError(
            f"El archivo tiene {pending.confirmed_records} transacciones y hasta ese punto se "
            f"recibieron {received}. Rehágalo con el notebook rebuild_broad."
        )
