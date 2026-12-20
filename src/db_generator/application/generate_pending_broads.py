"""Caso de uso: generar los broads de los días que recibieron transacciones nuevas.

No depende de cómo llegó cada pago (tópico o consulta): solo de lo que hay aceptado y de lo
que ya se generó.
"""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date

from db_generator.application.generate_txt_file import GenerateTxtFile
from db_generator.application.ports import GenerationLedger
from db_generator.domain.errors import DomainError


@dataclass(frozen=True)
class GeneratedBroad:
    definition: str
    payment_date: date
    records: int
    location: str


@dataclass(frozen=True)
class BroadFailure:
    definition: str
    payment_date: date
    reason: str


@dataclass(frozen=True)
class PendingBroadsResult:
    generated: tuple[GeneratedBroad, ...]
    failures: tuple[BroadFailure, ...]


class GeneratePendingBroads:
    def __init__(self, generator: GenerateTxtFile, ledger: GenerationLedger) -> None:
        self._generator = generator
        self._ledger = ledger

    def execute(self, definitions: Sequence[str]) -> PendingBroadsResult:
        generated: list[GeneratedBroad] = []
        failures: list[BroadFailure] = []
        for definition in definitions:
            for day in self._ledger.pending_days(definition):
                try:
                    result = self._generator.execute(definition, day.payment_date)
                except DomainError as error:
                    # El día queda pendiente y no bloquea a los demás.
                    failures.append(BroadFailure(definition, day.payment_date, str(error)))
                    continue
                self._ledger.record(definition, day, result)
                generated.append(
                    GeneratedBroad(definition, day.payment_date, result.records, result.location)
                )
        return PendingBroadsResult(tuple(generated), tuple(failures))
