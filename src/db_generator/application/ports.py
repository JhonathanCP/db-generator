"""Puertos que la aplicación necesita del mundo exterior."""

from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass
from datetime import date
from typing import Protocol

from db_generator.domain.definition import TxtDefinition


@dataclass(frozen=True)
class TransactionWindow:
    """Transacciones de un día recibidas después de ``ingested_after`` y hasta ``ingested_until``.

    Los límites son valores de ``ingestion_order``: microsegundos, sin zona horaria.
    """

    payment_date: date
    ingested_after: int
    ingested_until: int


@dataclass(frozen=True)
class PendingAppend:
    """Lo que falta agregar al archivo de un día."""

    window: TransactionWindow
    # Lo que haya en el archivo después de estos bytes es de una pasada que no terminó.
    confirmed_bytes: int
    confirmed_records: int = 0
    # Transacciones anteriores a la ventana que el archivo no tiene. Pasa si dos ingestas se
    # solapan y la primera en empezar es la última en confirmar. Negativo: el archivo tiene de más.
    skipped_records: int = 0


@dataclass(frozen=True)
class LineBlock:
    """Varias líneas ya codificadas, con su fin de línea."""

    content: bytes
    records: int


@dataclass(frozen=True)
class StoredFile:
    location: str
    size: int


@dataclass(frozen=True)
class AppendResult:
    location: str
    records: int
    file_size: int


class DefinitionRepository(Protocol):
    def get(self, name: str) -> TxtDefinition: ...


class RecordSource(Protocol):
    def read(
        self, definition: TxtDefinition, window: TransactionWindow
    ) -> Iterator[Mapping[str, object]]: ...


class LineEngine(Protocol):
    """Arma las líneas del archivo. Todos los motores producen exactamente los mismos bytes."""

    def render(self, definition: TxtDefinition, window: TransactionWindow) -> Iterator[LineBlock]:
        """Las líneas de la ventana, en el orden de la consulta.

        Un dato que no cumple el formato lanza ``InvalidValueError``; nunca se trunca ni redondea.
        """
        ...


class TxtStorage(Protocol):
    def append(self, path: str, confirmed_bytes: int, content: Iterable[bytes]) -> StoredFile:
        """Agrega ``content`` después de los primeros ``confirmed_bytes`` de ``path``.

        - Esos bytes no cambian. Lo que hubiera después se descarta.
        - Con ``confirmed_bytes`` en 0 el archivo se crea, o se reemplaza si existía.
        - Si el archivo falta o tiene menos bytes, lanza ``FileOutOfSyncError``.
        - Si ``content`` lanza una excepción, el archivo queda como estaba.
        """
        ...


class AppendLedger(Protocol):
    def pending(self, definition: str) -> list[PendingAppend]:
        """Por cada día con transacciones aceptadas que el archivo aún no tiene, lo que falta.

        Incluye los días cuyo archivo no cuadra con lo recibido (``skipped_records``).
        """
        ...

    def whole_day(self, payment_date: date) -> PendingAppend:
        """Todo lo recibido del día, para rehacer el archivo desde cero."""
        ...

    def record(self, definition: str, pending: PendingAppend, result: AppendResult) -> None:
        """Confirma que el archivo ya incluye ``pending``."""
        ...
