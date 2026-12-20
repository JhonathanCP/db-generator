"""Lectura validada de valores TOML: errores claros en lugar de fallos más adelante."""

from collections.abc import Mapping
from typing import Any

from db_generator.domain.errors import InvalidDefinitionError


def required[T](table: Mapping[str, Any], key: str, expected: type[T], where: str) -> T:
    if key not in table:
        raise InvalidDefinitionError(f"{where}: falta la clave '{key}'.")
    return _typed(table[key], key, expected, where)


def optional[T](table: Mapping[str, Any], key: str, expected: type[T], default: T, where: str) -> T:
    return _typed(table[key], key, expected, where) if key in table else default


def _typed[T](value: Any, key: str, expected: type[T], where: str) -> T:
    # type() y no isinstance: en TOML un booleano no es un entero.
    if type(value) is not expected:
        raise InvalidDefinitionError(
            f"{where}: '{key}' debe ser de tipo {expected.__name__}, no {type(value).__name__}."
        )
    return value


def reject_unknown_keys(table: Mapping[str, Any], allowed: set[str], where: str) -> None:
    unknown = sorted(set(table) - allowed)
    if unknown:
        raise InvalidDefinitionError(f"{where}: claves desconocidas: {', '.join(unknown)}.")
