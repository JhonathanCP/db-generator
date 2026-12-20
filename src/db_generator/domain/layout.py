"""Layouts de archivo: ancho fijo o delimitado."""

import codecs
from abc import ABC, abstractmethod
from collections.abc import Mapping
from dataclasses import dataclass
from enum import Enum
from typing import ClassVar

from db_generator.domain.errors import InvalidDefinitionError, InvalidValueError
from db_generator.domain.fields import Field


class LineEnding(Enum):
    LF = "\n"
    CRLF = "\r\n"


# Solo codificaciones de un byte por carácter: así la posición en bytes coincide
# con la posición en caracteres que define el layout de ancho fijo.
_SINGLE_BYTE_CODECS = frozenset(codecs.lookup(name).name for name in ("ascii", "latin-1", "cp1252"))


@dataclass(frozen=True)
class Layout(ABC):
    fields: tuple[Field, ...]
    encoding: str
    line_ending: LineEnding

    # None: cualquier codificación conocida.
    _ALLOWED_CODECS: ClassVar[frozenset[str] | None] = None

    def __post_init__(self) -> None:
        if not self.fields:
            raise InvalidDefinitionError("El layout necesita al menos un campo.")
        names = [field.name for field in self.fields]
        duplicates = sorted({name for name in names if names.count(name) > 1})
        if duplicates:
            raise InvalidDefinitionError(f"Nombres de campo repetidos: {', '.join(duplicates)}.")
        try:
            codec_name = codecs.lookup(self.encoding).name
        except LookupError:
            raise InvalidDefinitionError(f"Codificación desconocida: '{self.encoding}'.") from None
        if self._ALLOWED_CODECS is not None and codec_name not in self._ALLOWED_CODECS:
            raise InvalidDefinitionError(
                f"Codificación '{self.encoding}' no permitida: solo se admiten ascii, latin-1 "
                "y cp1252, de un byte por carácter. Una codificación multibyte como utf-8 "
                "desplazaría las posiciones de las columnas."
            )

    def format_line(self, record: Mapping[str, object]) -> bytes:
        """Línea codificada, con su fin de línea, para un registro."""
        columns = [self._encode(field, self._column_text(field, record)) for field in self.fields]
        return self._join(columns) + self.line_ending.value.encode(self.encoding)

    @abstractmethod
    def _text(self, field: Field, value: object) -> str:
        """Texto de un valor según el layout."""

    @abstractmethod
    def _join(self, columns: list[bytes]) -> bytes:
        """Une las columnas ya codificadas en una línea, sin fin de línea."""

    def _column_text(self, field: Field, record: Mapping[str, object]) -> str:
        if field.name not in record:
            raise InvalidValueError(f"Campo '{field.name}': la columna no existe en el registro.")
        return self._text(field, record[field.name])

    def _encode(self, field: Field, text: str) -> bytes:
        try:
            return text.encode(self.encoding)
        except UnicodeEncodeError:
            raise InvalidValueError(
                f"Campo '{field.name}': contiene un carácter que no se puede representar "
                f"en {self.encoding}."
            ) from None


@dataclass(frozen=True)
class FixedWidthLayout(Layout):
    _ALLOWED_CODECS: ClassVar[frozenset[str] | None] = _SINGLE_BYTE_CODECS

    @property
    def line_length(self) -> int:
        """Largo de una línea en caracteres, sin el fin de línea."""
        return sum(field.length for field in self.fields)

    def _text(self, field: Field, value: object) -> str:
        return field.format(value)

    def _join(self, columns: list[bytes]) -> bytes:
        return b"".join(columns)


@dataclass(frozen=True, kw_only=True)
class DelimitedLayout(Layout):
    delimiter: str

    def __post_init__(self) -> None:
        super().__post_init__()
        if len(self.delimiter) != 1 or self.delimiter.isalnum() or self.delimiter in "\r\n":
            raise InvalidDefinitionError(
                "El delimitador debe ser un solo carácter no alfanumérico, "
                "como '|', tabulación o ';'."
            )
        try:
            self.delimiter.encode(self.encoding)
        except UnicodeEncodeError:
            raise InvalidDefinitionError(
                f"El delimitador no se puede representar en {self.encoding}."
            ) from None

    def _text(self, field: Field, value: object) -> str:
        text = field.to_text(value)
        # Nunca se escapa ni se quita: cambiaría el dato en silencio.
        if self.delimiter in text:
            raise InvalidValueError(f"Campo '{field.name}': el valor contiene el delimitador.")
        return text

    def _join(self, columns: list[bytes]) -> bytes:
        return self.delimiter.encode(self.encoding).join(columns)
