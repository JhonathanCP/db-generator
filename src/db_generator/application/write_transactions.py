"""Caso de uso: escribir una entrega, en un archivo nuevo o al final del archivo del día."""

from collections.abc import Iterable, Iterator

from db_generator.application.ports import (
    DefinitionRepository,
    DeliveryResult,
    LineBlock,
    LineEngine,
    PendingDelivery,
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


class WriteTransactions:
    def __init__(
        self, definitions: DefinitionRepository, engine: LineEngine, storage: TxtStorage
    ) -> None:
        self._definitions = definitions
        self._engine = engine
        self._storage = storage

    def execute(self, definition_name: str, delivery: PendingDelivery) -> DeliveryResult:
        _require_nothing_skipped(delivery)
        definition = self._definitions.get(definition_name)
        content = _CountedContent(self._engine.render(definition, delivery.window))
        path = definition.path_for(delivery.window.payment_date, delivery.sequence)
        stored = self._storage.append(path, delivery.confirmed_bytes, content)
        return DeliveryResult(stored.location, content.records, stored.size)


def _require_nothing_skipped(delivery: PendingDelivery) -> None:
    """Seguir entregando después de una transacción omitida la dejaría fuera sin aviso."""
    if delivery.skipped_records:
        received = delivery.delivered_records + delivery.skipped_records
        raise FileOutOfSyncError(
            f"Se entregaron {delivery.delivered_records} transacciones y hasta ese punto se "
            f"recibieron {received}. Rehaga el día con el notebook rebuild_broad."
        )
