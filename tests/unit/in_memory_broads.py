"""Dobles en memoria de los puertos, con el comportamiento que promete cada contrato."""

from collections.abc import Iterable, Iterator
from datetime import date

from db_generator.application.ports import (
    AppendResult,
    LineBlock,
    PendingAppend,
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


class InMemoryLedger:
    def __init__(self, arrivals: InMemoryArrivals) -> None:
        self._arrivals = arrivals
        self.recorded: list[tuple[str, PendingAppend, AppendResult]] = []
        self.failure: Exception | None = None

    def pending(self, definition: str) -> list[PendingAppend]:
        found = []
        for payment_date in self._arrivals.days():
            until, size, records = self._state(definition, payment_date)
            last = self._arrivals.last_arrival(payment_date)
            received = len(self._arrivals.lines(TransactionWindow(payment_date, 0, until)))
            if last > until or received != records:
                window = TransactionWindow(payment_date, until, last)
                found.append(PendingAppend(window, size, records, received - records))
        return found

    def whole_day(self, payment_date: date) -> PendingAppend:
        last = self._arrivals.last_arrival(payment_date)
        return PendingAppend(TransactionWindow(payment_date, 0, last), 0)

    def record(self, definition: str, pending: PendingAppend, result: AppendResult) -> None:
        if self.failure:
            raise self.failure
        self.recorded.append((definition, pending, result))

    def _state(self, definition: str, payment_date: date) -> tuple[int, int, int]:
        for name, pending, result in reversed(self.recorded):
            if name == definition and pending.window.payment_date == payment_date:
                records = pending.confirmed_records + result.records
                return pending.window.ingested_until, result.file_size, records
        return 0, 0, 0
