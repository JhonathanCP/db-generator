"""Repositorio de definiciones que lee un archivo TOML por definición."""

import tomllib
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from db_generator.domain.definition import TxtDefinition
from db_generator.domain.errors import InvalidDefinitionError
from db_generator.domain.fields import DateField, DecimalField, Field, IntegerField, TextField
from db_generator.domain.layout import DelimitedLayout, FixedWidthLayout, Layout, LineEnding

_DEFINITION_KEYS = {"query", "path", "encoding", "line_ending", "fields", "delimiter"}
_COMMON_FIELD_KEYS = {"name", "type", "length", "nullable"}
# Por tipo de campo: clase, claves propias obligatorias (clave del TOML -> argumento, tipo)
# y claves propias opcionales (clave del TOML -> argumento, tipo, valor por defecto).
_FIELD_TYPES: dict[
    str,
    tuple[type[Field], dict[str, tuple[str, type]], dict[str, tuple[str, type, object]]],
] = {
    "text": (TextField, {}, {}),
    "integer": (IntegerField, {}, {}),
    "decimal": (
        DecimalField,
        {"decimals": ("decimals", int)},
        {"show_point": ("show_point", bool, False)},
    ),
    "date": (DateField, {"format": ("pattern", str)}, {}),
}


class TomlDefinitionRepository:
    def __init__(self, directory: Path) -> None:
        self._directory = directory

    def get(self, name: str) -> TxtDefinition:
        raw = self._read(name)
        where = f"Definición '{name}'"
        _reject_unknown_keys(raw, _DEFINITION_KEYS, where)
        return TxtDefinition(
            name=name,
            query=_required(raw, "query", str, where),
            path_pattern=_required(raw, "path", str, where),
            layout=_parse_layout(raw, where),
        )

    def _read(self, name: str) -> dict[str, Any]:
        if not name or name != Path(name).name or "\\" in name:
            raise InvalidDefinitionError(
                f"Nombre de definición inválido: '{name}'. No puede incluir separadores de ruta."
            )
        file = self._directory / f"{name}.toml"
        try:
            return tomllib.loads(file.read_text(encoding="utf-8"))
        except FileNotFoundError:
            raise InvalidDefinitionError(
                f"No existe la definición '{name}' (se buscó {file})."
            ) from None
        except tomllib.TOMLDecodeError as error:
            raise InvalidDefinitionError(
                f"Definición '{name}': TOML inválido ({error})."
            ) from error


def _parse_layout(raw: Mapping[str, Any], where: str) -> Layout:
    raw_fields = _required(raw, "fields", list, where)
    common = {
        "fields": tuple(
            _parse_field(item, position, where) for position, item in enumerate(raw_fields)
        ),
        "encoding": _required(raw, "encoding", str, where),
        "line_ending": _parse_line_ending(_required(raw, "line_ending", str, where), where),
    }
    if "delimiter" in raw:
        return DelimitedLayout(delimiter=_required(raw, "delimiter", str, where), **common)
    return FixedWidthLayout(**common)


def _parse_line_ending(text: str, where: str) -> LineEnding:
    try:
        return LineEnding[text]
    except KeyError:
        valid = ", ".join(ending.name for ending in LineEnding)
        raise InvalidDefinitionError(
            f"{where}: 'line_ending' debe ser uno de {valid}, no '{text}'."
        ) from None


def _parse_field(raw: object, position: int, definition_where: str) -> Field:
    where = f"{definition_where}, fields[{position}]"
    if not isinstance(raw, dict):
        raise InvalidDefinitionError(f"{where}: cada campo debe ser una tabla.")
    type_name = _required(raw, "type", str, where)
    if type_name not in _FIELD_TYPES:
        valid = ", ".join(_FIELD_TYPES)
        raise InvalidDefinitionError(f"{where}: 'type' debe ser uno de {valid}, no '{type_name}'.")
    field_class, required_keys, optional_keys = _FIELD_TYPES[type_name]
    _reject_unknown_keys(
        raw, _COMMON_FIELD_KEYS | required_keys.keys() | optional_keys.keys(), where
    )
    own_arguments = {
        argument: _required(raw, key, expected, where)
        for key, (argument, expected) in required_keys.items()
    } | {
        argument: _optional(raw, key, expected, default, where)
        for key, (argument, expected, default) in optional_keys.items()
    }
    return field_class(
        name=_required(raw, "name", str, where),
        length=_required(raw, "length", int, where),
        nullable=_optional(raw, "nullable", bool, False, where),
        **own_arguments,
    )


def _required[T](table: Mapping[str, Any], key: str, expected: type[T], where: str) -> T:
    if key not in table:
        raise InvalidDefinitionError(f"{where}: falta la clave '{key}'.")
    return _typed(table[key], key, expected, where)


def _optional[T](
    table: Mapping[str, Any], key: str, expected: type[T], default: T, where: str
) -> T:
    return _typed(table[key], key, expected, where) if key in table else default


def _typed[T](value: Any, key: str, expected: type[T], where: str) -> T:
    # type() y no isinstance: en TOML un booleano no es un entero.
    if type(value) is not expected:
        raise InvalidDefinitionError(
            f"{where}: '{key}' debe ser de tipo {expected.__name__}, no {type(value).__name__}."
        )
    return value


def _reject_unknown_keys(table: Mapping[str, Any], allowed: set[str], where: str) -> None:
    unknown = sorted(set(table) - allowed)
    if unknown:
        raise InvalidDefinitionError(f"{where}: claves desconocidas: {', '.join(unknown)}.")
