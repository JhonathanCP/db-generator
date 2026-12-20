"""Layout de un archivo de ancho fijo: campos, codificación y fin de línea."""

import codecs
from collections.abc import Mapping
from dataclasses import dataclass
from enum import Enum

from db_generator.domain.errors import InvalidDefinitionError, InvalidValueError
from db_generator.domain.fields import Field


class LineEnding(Enum):
    LF = "\n"
    CRLF = "\r\n"


# Solo codificaciones de un byte por carácter: así la posición en bytes coincide
# con la posición en caracteres que define el layout.
_SINGLE_BYTE_CODECS = frozenset(codecs.lookup(name).name for name in ("ascii", "latin-1", "cp1252"))


@dataclass(frozen=True)
class FixedWidthLayout:
    fields: tuple[Field, ...]
    encoding: str
    line_ending: LineEnding

    def __post_init__(self) -> None:
        if not self.fields:
            raise InvalidDefinitionError("El layout necesita al menos un campo.")
        names = [field.name for field in self.fields]
        duplicates = sorted({name for name in names if names.count(name) > 1})
        if duplicates:
            raise InvalidDefinitionError(f"Nombres de campo repetidos: {', '.join(duplicates)}.")
        self._validate_encoding()

    def _validate_encoding(self) -> None:
        try:
            codec_name = codecs.lookup(self.encoding).name
        except LookupError:
            raise InvalidDefinitionError(f"Codificación desconocida: '{self.encoding}'.") from None
        if codec_name not in _SINGLE_BYTE_CODECS:
            raise InvalidDefinitionError(
                f"Codificación '{self.encoding}' no permitida: solo se admiten ascii, latin-1 "
                "y cp1252, de un byte por carácter. Una codificación multibyte como utf-8 "
                "desplazaría las posiciones de las columnas."
            )

    @property
    def line_length(self) -> int:
        """Largo de una línea en caracteres, sin el fin de línea."""
        return sum(field.length for field in self.fields)

    def format_line(self, record: Mapping[str, object]) -> bytes:
        """Línea codificada, con su fin de línea, para un registro."""
        columns = (self._encode(field, self._format_column(field, record)) for field in self.fields)
        return b"".join(columns) + self.line_ending.value.encode(self.encoding)

    @staticmethod
    def _format_column(field: Field, record: Mapping[str, object]) -> str:
        if field.name not in record:
            raise InvalidValueError(f"Campo '{field.name}': la columna no existe en el registro.")
        return field.format(record[field.name])

    def _encode(self, field: Field, text: str) -> bytes:
        try:
            return text.encode(self.encoding)
        except UnicodeEncodeError:
            raise InvalidValueError(
                f"Campo '{field.name}': contiene un carácter que no se puede representar "
                f"en {self.encoding}."
            ) from None
