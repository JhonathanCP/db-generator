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
class PendingDelivery:
    """Transacciones de un día que faltan entregar, y en qué archivo van."""

    window: TransactionWindow
    # Número del archivo dentro del día; 0 si el día tiene un solo archivo que va creciendo.
    sequence: int = 0
    # Lo que haya en el archivo después de estos bytes es de una pasada que no terminó.
    confirmed_bytes: int = 0
    # Transacciones del día ya entregadas, en este archivo o en los anteriores.
    delivered_records: int = 0
    # Transacciones anteriores a la ventana que no se entregaron. Pasa si dos ingestas se solapan
    # y la primera en empezar es la última en confirmar. Negativo: se entregaron de más.
    skipped_records: int = 0


@dataclass(frozen=True)
class Review:
    """Lo pendiente de una definición y hasta qué llegada (``ingestion_order``) se miró."""

    pending: tuple[PendingDelivery, ...]
    reviewed_until: int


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
class DeliveryResult:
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


class DeliveryLedger(Protocol):
    """Qué se entregó de cada día.

    Solo mira los días que recibieron transacciones desde la última revisión, para que el tiempo
    de una pasada no crezca con la historia.
    """

    def review(self, definition: str) -> Review:
        """Los días con transacciones aceptadas que todavía no se entregaron."""
        ...

    def record(self, definition: str, delivery: PendingDelivery, result: DeliveryResult) -> None:
        """Confirma que ``delivery`` ya está en su archivo."""
        ...

    def close_review(self, definition: str, reviewed_until: int) -> None:
        """La próxima revisión parte de ``reviewed_until``, con margen para lo que llega tarde."""
        ...

    def to_rebuild(self, definition: str, payment_date: date) -> list[PendingDelivery]:
        """Las entregas que rehacen los archivos de un día desde cero, en orden."""
        ...
