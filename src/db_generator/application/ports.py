"""Puertos que la aplicación necesita del mundo exterior."""

from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass
from datetime import date, datetime
from typing import Protocol

from db_generator.application.generation_result import GenerationResult
from db_generator.domain.definition import TxtDefinition


class DefinitionRepository(Protocol):
    def get(self, name: str) -> TxtDefinition: ...


class RecordSource(Protocol):
    def read(self, query: str, process_date: date) -> Iterator[Mapping[str, object]]: ...


class TxtStorage(Protocol):
    def save(self, path: str, lines: Iterable[bytes]) -> str:
        """Guarda las líneas en ``path`` y devuelve la ubicación final.

        Si ``lines`` lanza una excepción no debe quedar ningún archivo en el destino
        ni alterarse el que ya existía.
        """
        ...


@dataclass(frozen=True)
class PendingDay:
    payment_date: date
    # La última transacción aceptada del día al momento de consultar, antes de generar.
    ingested_until: datetime


class GenerationLedger(Protocol):
    def pending_days(self, definition: str) -> list[PendingDay]:
        """Días con transacciones aceptadas posteriores a lo ya generado para la definición."""
        ...

    def record(self, definition: str, day: PendingDay, result: GenerationResult) -> None:
        """Anota que el día quedó generado hasta ``day.ingested_until``."""
        ...
