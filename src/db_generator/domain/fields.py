"""Campos de un archivo de ancho fijo.

Cada tipo de campo formatea distinto (Strategy), pero todos cumplen el mismo contrato:
``format`` devuelve siempre exactamente ``length`` caracteres o lanza ``InvalidValueError``.
Los mensajes de error nombran el campo y el motivo, nunca el valor: podría ser un dato
sensible y los mensajes terminan en los logs.
"""

import unicodedata
from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from typing import ClassVar

from db_generator.domain.errors import InvalidDefinitionError, InvalidValueError


@dataclass(frozen=True)
class Field(ABC):
    name: str
    length: int
    nullable: bool = False

    _FILL: ClassVar[str]

    def __post_init__(self) -> None:
        if not self.name.strip():
            raise InvalidDefinitionError("El nombre del campo no puede estar vacío.")
        if self.length <= 0:
            raise InvalidDefinitionError(f"Campo '{self.name}': la longitud debe ser mayor a 0.")

    def to_text(self, value: object) -> str:
        """Texto validado y sin relleno; el nulo permitido es la cadena vacía.

        La longitud del campo es el máximo del texto.
        """
        if value is None:
            if not self.nullable:
                raise self._error("el campo no admite nulos.")
            return ""
        body = self._render(value)
        if len(body) > self.length:
            raise self._error(f"el valor excede la longitud del campo ({self.length}).")
        return body

    def format(self, value: object) -> str:
        """Texto de ancho fijo: siempre exactamente ``length`` caracteres."""
        body = self.to_text(value)
        return self._pad(body) if body else self._FILL * self.length

    @abstractmethod
    def _render(self, value: object) -> str:
        """Texto del valor sin relleno; lanza error si el tipo o el valor no sirven."""

    @abstractmethod
    def _pad(self, body: str) -> str:
        """Completa ``body`` hasta ``length`` caracteres."""

    def _error(self, reason: str) -> InvalidValueError:
        return InvalidValueError(f"Campo '{self.name}': {reason}")


@dataclass(frozen=True)
class TextField(Field):
    _FILL: ClassVar[str] = " "

    def _render(self, value: object) -> str:
        if not isinstance(value, str):
            raise self._error(f"se esperaba texto y llegó {type(value).__name__}.")
        # Los CHAR de SQL Server llegan rellenos con espacios: el relleno no es dato.
        text = value.rstrip(" ")
        if any(unicodedata.category(char) == "Cc" for char in text):
            raise self._error("el texto contiene caracteres de control.")
        return text

    def _pad(self, body: str) -> str:
        return body.ljust(self.length, self._FILL)


@dataclass(frozen=True)
class _NumericField(Field, ABC):
    """Número sin signo, alineado a la derecha y relleno con ceros."""

    _FILL: ClassVar[str] = "0"

    @property
    @abstractmethod
    def _decimals(self) -> int:
        """Cantidad de decimales implícitos del campo."""

    def _render(self, value: object) -> str:
        amount = self._as_decimal(value)
        if not amount.is_finite():
            raise self._error("el valor no es un número finito.")
        if amount < 0:
            raise self._error("no se admiten valores negativos.")
        digits = _scaled_digits(amount, self._decimals)
        if digits is None:
            raise self._error(
                f"el valor tiene más de {self._decimals} decimales significativos y no se redondea."
            )
        return self._with_point(digits)

    def _with_point(self, digits: str) -> str:
        """Los dígitos con el punto implícito; ``DecimalField`` puede mostrarlo."""
        return digits

    def _as_decimal(self, value: object) -> Decimal:
        if isinstance(value, bool) or not isinstance(value, int | Decimal):
            hint = (
                " Convierta la columna a DECIMAL en la consulta."
                if isinstance(value, float)
                else ""
            )
            raise self._error(f"se esperaba un número exacto y llegó {type(value).__name__}.{hint}")
        return Decimal(value)

    def _pad(self, body: str) -> str:
        return body.rjust(self.length, self._FILL)


def _scaled_digits(amount: Decimal, decimals: int) -> str | None:
    """Dígitos de ``amount * 10**decimals``, o ``None`` si perdería decimales.

    Se calcula con enteros porque el contexto de Decimal (28 dígitos) redondearía
    en silencio valores DECIMAL(38, x).
    """
    _, digits, exponent = amount.as_tuple()
    unscaled = int("".join(map(str, digits)))
    shift = exponent + decimals
    if shift >= 0:
        return str(unscaled * 10**shift)
    quotient, remainder = divmod(unscaled, 10**-shift)
    return None if remainder else str(quotient)


@dataclass(frozen=True)
class IntegerField(_NumericField):
    @property
    def _decimals(self) -> int:
        return 0


@dataclass(frozen=True, kw_only=True)
class DecimalField(_NumericField):
    decimals: int
    show_point: bool = False

    def __post_init__(self) -> None:
        super().__post_init__()
        if not 0 <= self.decimals < self.length:
            raise InvalidDefinitionError(
                f"Campo '{self.name}': los decimales deben estar entre 0 y {self.length - 1}."
            )

    @property
    def _decimals(self) -> int:
        return self.decimals

    def _with_point(self, digits: str) -> str:
        if not self.show_point or self.decimals == 0:
            return digits
        digits = digits.rjust(self.decimals + 1, "0")
        return f"{digits[: -self.decimals]}.{digits[-self.decimals :]}"


@dataclass(frozen=True, kw_only=True)
class DateField(Field):
    pattern: str

    _FILL: ClassVar[str] = " "

    def _render(self, value: object) -> str:
        if not isinstance(value, date):
            raise self._error(f"se esperaba una fecha y llegó {type(value).__name__}.")
        return value.strftime(self.pattern)

    def _pad(self, body: str) -> str:
        if len(body) != self.length:
            raise self._error(
                f"el patrón '{self.pattern}' produce {len(body)} caracteres "
                f"y el campo mide {self.length}."
            )
        return body
