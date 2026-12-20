"""Caso de uso: agregar a cada archivo las transacciones nuevas de los días que las recibieron.

No depende de cómo llegó cada pago (tópico o consulta): solo de lo que hay aceptado y de lo
que cada archivo ya tiene.
"""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date

from db_generator.application.append_transactions import AppendTransactions
from db_generator.application.ports import AppendLedger
from db_generator.domain.errors import DomainError


@dataclass(frozen=True)
class AppendedBroad:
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
    appended: tuple[AppendedBroad, ...]
    failures: tuple[BroadFailure, ...]


class AppendPendingBroads:
    def __init__(self, appender: AppendTransactions, ledger: AppendLedger) -> None:
        self._appender = appender
        self._ledger = ledger

    def execute(self, definitions: Sequence[str]) -> PendingBroadsResult:
        appended: list[AppendedBroad] = []
        failures: list[BroadFailure] = []
        for definition in definitions:
            for pending in self._ledger.pending(definition):
                payment_date = pending.window.payment_date
                try:
                    result = self._appender.execute(definition, pending)
                except DomainError as error:
                    # El día queda pendiente y no bloquea a los demás.
                    failures.append(BroadFailure(definition, payment_date, str(error)))
                    continue
                self._ledger.record(definition, pending, result)
                appended.append(
                    AppendedBroad(
                        definition,
                        payment_date,
                        result.records,
                        result.file_size,
                        result.location,
                    )
                )
        return PendingBroadsResult(tuple(appended), tuple(failures))
