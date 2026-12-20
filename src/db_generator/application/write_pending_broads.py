"""Caso de uso: entregar las transacciones nuevas de cada día que las recibió.

No depende de cómo llegó cada pago (tópico o consulta) ni del modo de entrega: solo de lo que
hay aceptado y de lo que ya se entregó.
"""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date

from db_generator.application.ports import DeliveryLedger
from db_generator.application.write_transactions import WriteTransactions
from db_generator.domain.errors import DomainError


@dataclass(frozen=True)
class WrittenBroad:
    definition: str
    payment_date: date
    records: int
    file_size: int
    location: str


@dataclass(frozen=True)
class BroadFailure:
    definition: str
    payment_date: date
    reason: str


@dataclass(frozen=True)
class PendingBroadsResult:
    written: tuple[WrittenBroad, ...]
    failures: tuple[BroadFailure, ...]


class WritePendingBroads:
    def __init__(self, writer: WriteTransactions, ledger: DeliveryLedger) -> None:
        self._writer = writer
        self._ledger = ledger

    def execute(self, definitions: Sequence[str]) -> PendingBroadsResult:
        written: list[WrittenBroad] = []
        failures: list[BroadFailure] = []
        for definition in definitions:
            review = self._ledger.review(definition)
            reviewed_until = review.reviewed_until
            for delivery in review.pending:
                payment_date = delivery.window.payment_date
                try:
                    result = self._writer.execute(definition, delivery)
                except DomainError as error:
                    # El día queda pendiente y no bloquea a los demás; la próxima revisión
                    # tiene que volver a encontrarlo.
                    failures.append(BroadFailure(definition, payment_date, str(error)))
                    reviewed_until = min(reviewed_until, delivery.window.ingested_until)
                    continue
                self._ledger.record(definition, delivery, result)
                written.append(
                    WrittenBroad(
                        definition,
                        payment_date,
                        result.records,
                        result.file_size,
                        result.location,
                    )
                )
            if review.pending:
                self._ledger.close_review(definition, reviewed_until)
        return PendingBroadsResult(tuple(written), tuple(failures))
