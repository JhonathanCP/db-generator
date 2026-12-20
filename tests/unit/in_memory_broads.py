"""Dobles en memoria de los puertos, con el comportamiento que promete cada contrato."""

from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from datetime import date

from db_generator.application.ports import (
    DeliveryResult,
    LineBlock,
    PendingDelivery,
    Review,
    StoredFile,
    TransactionWindow,
)
from db_generator.domain.definition import TxtDefinition
from db_generator.domain.errors import FileOutOfSyncError, InvalidDefinitionError
from db_generator.domain.fields import IntegerField, TextField
from db_generator.domain.layout import FixedWidthLayout, LineEnding

DAY_ONE = date(2024, 3, 5)
DAY_TWO = date(2024, 3, 6)


def definition_named(name: str) -> TxtDefinition:
    return TxtDefinition(
        name=name,
        query="SELECT id, nombre FROM t",
        path_pattern=f"{name}/{{process_date:%Y%m%d}}.txt",
        layout=FixedWidthLayout(
            fields=(IntegerField("id", 3), TextField("nombre", 6)),
            encoding="cp1252",
            line_ending=LineEnding.LF,
        ),
    )


class InMemoryDefinitions:
    def __init__(self, *names: str) -> None:
        self._definitions = {name: definition_named(name) for name in names}

    def get(self, name: str) -> TxtDefinition:
        if name not in self._definitions:
            raise InvalidDefinitionError(f"No existe la definición '{name}'.")
        return self._definitions[name]


class InMemoryArrivals:
    """Lo recibido: una línea por transacción, con su orden de llegada."""

    def __init__(self) -> None:
        self._received: list[tuple[date, int, bytes]] = []

    def receive(self, payment_date: date, arrival: int, line: bytes) -> None:
        self._received.append((payment_date, arrival, line))

    def days(self) -> list[date]:
        return sorted({payment_date for payment_date, _, _ in self._received})

    def last_arrival(self, payment_date: date) -> int:
        return max((a for d, a, _ in self._received if d == payment_date), default=0)

    def lines(self, window: TransactionWindow) -> list[bytes]:
        return [
            line
            for payment_date, arrival, line in self._received
            if payment_date == window.payment_date
            and window.ingested_after < arrival <= window.ingested_until
        ]


class InMemoryLineEngine:
    def __init__(self, arrivals: InMemoryArrivals) -> None:
        self._arrivals = arrivals
        self.windows: list[TransactionWindow] = []
        self.failure: Exception | None = None

    def render(self, definition: TxtDefinition, window: TransactionWindow) -> Iterator[LineBlock]:
        self.windows.append(window)
        for line in self._arrivals.lines(window):
            if self.failure:
                raise self.failure
            yield LineBlock(line, 1)


class InMemoryStorage:
    def __init__(self) -> None:
        self.files: dict[str, bytes] = {}

    def append(self, path: str, confirmed_bytes: int, content: Iterable[bytes]) -> StoredFile:
        current = self.files.get(path)
        found = len(current) if current is not None else 0
        if found < confirmed_bytes:
            raise FileOutOfSyncError(f"Se esperaban {confirmed_bytes} bytes y hay {found}.")
        new = b"".join(content)  # si content falla, el archivo queda como estaba
        self.files[path] = (current or b"")[:confirmed_bytes] + new
        return StoredFile(f"memoria://{path}", len(self.files[path]))


@dataclass(frozen=True)
class _Last:
    """Lo que dejó la última entrega registrada de un día."""

    until: int
    file_size: int
    day_records: int
    sequence: int


class InMemoryLedger:
    """Lo que promete ``DeliveryLedger``, con la cuenta en una lista.

    ``new_only`` elige el modo: un archivo nuevo por pasada, o uno por día que va creciendo.
    """

    def __init__(self, arrivals: InMemoryArrivals, new_only: bool = False) -> None:
        self._arrivals = arrivals
        self._new_only = new_only
        self.recorded: list[tuple[str, PendingDelivery, DeliveryResult]] = []
        self.closed: list[tuple[str, int]] = []
        self.failure: Exception | None = None

    def review(self, definition: str) -> Review:
        pending = []
        for payment_date in self._arrivals.days():
            last_arrival = self._arrivals.last_arrival(payment_date)
            last = self._last(definition, payment_date)
            delivered_until, delivered_records = last.until, last.day_records
            total = len(self._arrivals.lines(TransactionWindow(payment_date, 0, last_arrival)))
            if total == delivered_records:
                continue
            until_last_delivery = TransactionWindow(payment_date, 0, delivered_until)
            skipped = len(self._arrivals.lines(until_last_delivery)) - delivered_records
            window = TransactionWindow(payment_date, delivered_until, last_arrival)
            pending.append(
                PendingDelivery(
                    window,
                    sequence=last.sequence + 1 if self._new_only else 0,
                    confirmed_bytes=0 if self._new_only else last.file_size,
                    delivered_records=delivered_records,
                    skipped_records=skipped,
                )
            )
        reviewed_until = max(
            (self._arrivals.last_arrival(d) for d in self._arrivals.days()), default=0
        )
        return Review(tuple(pending), reviewed_until)

    def record(self, definition: str, delivery: PendingDelivery, result: DeliveryResult) -> None:
        if self.failure:
            raise self.failure
        self.recorded.append((definition, delivery, result))

    def close_review(self, definition: str, reviewed_until: int) -> None:
        self.closed.append((definition, reviewed_until))

    def to_rebuild(self, definition: str, payment_date: date) -> list[PendingDelivery]:
        if not self._new_only:
            last_arrival = self._arrivals.last_arrival(payment_date)
            return [PendingDelivery(TransactionWindow(payment_date, 0, last_arrival))]
        latest_of_each_file: dict[int, PendingDelivery] = {}
        for name, delivery, _ in self.recorded:
            if name == definition and delivery.window.payment_date == payment_date:
                latest_of_each_file[delivery.sequence] = delivery
        return [
            PendingDelivery(delivery.window, sequence=sequence)
            for sequence, delivery in sorted(latest_of_each_file.items())
        ]

    def _last(self, definition: str, payment_date: date) -> _Last:
        for name, delivery, result in reversed(self.recorded):
            if name == definition and delivery.window.payment_date == payment_date:
                return _Last(
                    until=delivery.window.ingested_until,
                    file_size=result.file_size,
                    day_records=delivery.delivered_records + result.records,
                    sequence=delivery.sequence,
                )
        return _Last(until=0, file_size=0, day_records=0, sequence=0)
