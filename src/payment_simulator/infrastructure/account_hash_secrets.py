"""Sal y clave del hash de cuentas, leídas de un TOML con valores en hexadecimal."""

import tomllib
from dataclasses import dataclass
from pathlib import Path

from payment_simulator.domain.errors import InvalidSecretsError


@dataclass(frozen=True)
class AccountHashSecrets:
    salt: bytes
    key: bytes


def read_account_hash_secrets(path: Path) -> AccountHashSecrets:
    with path.open("rb") as handle:
        values = tomllib.load(handle)
    return AccountHashSecrets(salt=_hex_value(values, "salt"), key=_hex_value(values, "key"))


def _hex_value(values: dict[str, object], name: str) -> bytes:
    raw = values.get(name)
    try:
        if not isinstance(raw, str):
            raise ValueError
        decoded = bytes.fromhex(raw)
    except ValueError as error:
        # El mensaje nombra el campo y nunca su valor: es un secreto.
        raise InvalidSecretsError(f"'{name}' debe ser un texto en hexadecimal.") from error
    if not decoded:
        raise InvalidSecretsError(f"'{name}' no puede estar vacío.")
    return decoded
