"""Repositorio de definiciones que lee un archivo TOML por definición."""

import tomllib
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from db_generator.domain.definition import TxtDefinition
from db_generator.domain.errors import InvalidDefinitionError
from db_generator.domain.fields import DateField, DecimalField, Field, IntegerField, TextField
from db_generator.domain.layout import DelimitedLayout, FixedWidthLayout, Layout, LineEnding
from db_generator.infrastructure.toml_values import optional, reject_unknown_keys, required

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
        reject_unknown_keys(raw, _DEFINITION_KEYS, where)
        return TxtDefinition(
            name=name,
            query=required(raw, "query", str, where),
            path_pattern=required(raw, "path", str, where),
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
    raw_fields = required(raw, "fields", list, where)
    common = {
        "fields": tuple(
            _parse_field(item, position, where) for position, item in enumerate(raw_fields)
        ),
        "encoding": required(raw, "encoding", str, where),
        "line_ending": _parse_line_ending(required(raw, "line_ending", str, where), where),
    }
    if "delimiter" in raw:
        return DelimitedLayout(delimiter=required(raw, "delimiter", str, where), **common)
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
    type_name = required(raw, "type", str, where)
    if type_name not in _FIELD_TYPES:
        valid = ", ".join(_FIELD_TYPES)
        raise InvalidDefinitionError(f"{where}: 'type' debe ser uno de {valid}, no '{type_name}'.")
    field_class, required_keys, optional_keys = _FIELD_TYPES[type_name]
    reject_unknown_keys(
        raw, _COMMON_FIELD_KEYS | required_keys.keys() | optional_keys.keys(), where
    )
    own_arguments = {
        argument: required(raw, key, expected, where)
        for key, (argument, expected) in required_keys.items()
    } | {
        argument: optional(raw, key, expected, default, where)
        for key, (argument, expected, default) in optional_keys.items()
    }
    return field_class(
        name=required(raw, "name", str, where),
        length=required(raw, "length", int, where),
        nullable=optional(raw, "nullable", bool, False, where),
        **own_arguments,
    )
