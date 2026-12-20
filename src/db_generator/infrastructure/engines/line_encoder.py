"""Codificación de las líneas ya armadas, con los mismos bytes que el layout del dominio."""

import codecs
from collections.abc import Sequence

from db_generator.application.ports import LineBlock
from db_generator.domain.errors import InvalidValueError
from db_generator.domain.layout import DelimitedLayout, Layout

LINES_PER_BLOCK = 50_000

# Sin estado ni marca de orden de bytes: codificar la línea entera da lo mismo que codificar
# cada columna por separado, como hace el dominio.
_JOINABLE_CODECS = frozenset(
    codecs.lookup(name).name for name in ("ascii", "latin-1", "cp1252", "utf-8")
)


class LineEncoder:
    def __init__(self, layout: Layout) -> None:
        self._encoding = layout.encoding
        self._line_ending = layout.line_ending.value
        self._joinable = codecs.lookup(layout.encoding).name in _JOINABLE_CODECS
        # El ancho fijo solo admite codificaciones de un byte: nunca llega a usar el delimitador.
        self._delimiter = layout.delimiter if isinstance(layout, DelimitedLayout) else ""

    def block(self, lines: Sequence[str]) -> LineBlock:
        """Las líneas (sin fin de línea) como un bloque de bytes."""
        try:
            content = self._joined(lines) if self._joinable else self._by_column(lines)
        except UnicodeEncodeError:
            raise InvalidValueError(
                f"Hay un carácter que no se puede representar en {self._encoding}."
            ) from None
        return LineBlock(content, len(lines))

    def _joined(self, lines: Sequence[str]) -> bytes:
        return (self._line_ending.join(lines) + self._line_ending).encode(self._encoding)

    def _by_column(self, lines: Sequence[str]) -> bytes:
        """Una marca de orden de bytes (utf-16, utf-8-sig) o un estado se repiten en cada columna.

        El dominio codifica columna por columna, así que aquí también. Ningún campo puede
        contener el delimitador, por eso separar la línea devuelve las columnas originales.
        """

        def encode(text: str) -> bytes:
            return text.encode(self._encoding)

        delimiter = encode(self._delimiter)
        line_ending = encode(self._line_ending)
        return b"".join(
            delimiter.join(map(encode, line.split(self._delimiter))) + line_ending for line in lines
        )
