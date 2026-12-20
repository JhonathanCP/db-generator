"""Motor rápido que delega en el de referencia la explicación de los errores."""

from collections.abc import Iterator

from db_generator.application.ports import LineBlock, LineEngine, TransactionWindow
from db_generator.domain.definition import TxtDefinition
from db_generator.domain.errors import InvalidValueError


class DiagnosingLineEngine:
    """Los motores por columnas saben que hay un dato inválido, pero no en qué registro está."""

    def __init__(self, fast: LineEngine, reference: LineEngine) -> None:
        self._fast = fast
        self._reference = reference

    def render(self, definition: TxtDefinition, window: TransactionWindow) -> Iterator[LineBlock]:
        try:
            yield from self._fast.render(definition, window)
        except InvalidValueError:
            for _ in self._reference.render(definition, window):
                pass  # Al llegar al registro inválido lanza el error con su número y su campo.
            raise
