"""Propiedades del pipeline por entorno, leídas de ``config/<entorno>.toml``."""

import tomllib
from collections.abc import Mapping
from dataclasses import dataclass, replace
from datetime import date
from enum import StrEnum
from pathlib import Path
from typing import Any, Self

from db_generator.domain.errors import InvalidDefinitionError
from db_generator.infrastructure.toml_values import optional, reject_unknown_keys, required

_PIPELINE_KEYS = {
    "source",
    "file_mode",
    "lookback_days",
    "engine",
    "parquet_staging",
    "catalog",
    "managed_volume",
    "destination",
    "broads",
    "select",
    "kafka",
    "blob_secret",
}
_SELECT_KEYS = {"catalog", "start_date"}
_KAFKA_KEYS = {"bootstrap_servers", "topic", "checkpoint", "always_on"}
_BLOB_SECRET_KEYS = {"scope", "key"}


class PaymentSource(StrEnum):
    """Cómo llegan los pagos al pipeline."""

    SELECT = "select"
    KAFKA = "kafka"


class FileMode(StrEnum):
    """Qué se escribe en cada pasada."""

    INCREMENTAL = "incremental"
    NEW_ONLY = "new_only"


class EngineName(StrEnum):
    """Quién arma las líneas del archivo."""

    PYTHON = "python"
    PANDAS = "pandas"
    POLARS = "polars"
    POLARS_PARQUET = "polars_parquet"
    SPARK = "spark"


@dataclass(frozen=True)
class SelectSettings:
    catalog: str
    start_date: date


@dataclass(frozen=True)
class KafkaSettings:
    bootstrap_servers: str
    topic: str
    checkpoint: str
    always_on: bool


@dataclass(frozen=True)
class BlobSecret:
    scope: str
    key: str


@dataclass(frozen=True)
class PipelineSettings:
    source: PaymentSource
    file_mode: FileMode
    lookback_days: int
    engine: EngineName
    parquet_staging: str
    catalog: str
    managed_volume: str | None
    destination: str
    broads: tuple[str, ...]
    select: SelectSettings
    kafka: KafkaSettings
    blob_secret: BlobSecret | None

    def with_source(self, source: str) -> Self:
        """Las mismas propiedades con otro origen; vacío conserva el del archivo."""
        return (
            replace(self, source=_parse_choice("source", PaymentSource, source)) if source else self
        )

    def with_file_mode(self, file_mode: str) -> Self:
        """Las mismas propiedades con otro modo de entrega; vacío conserva el del archivo."""
        if not file_mode:
            return self
        return replace(self, file_mode=_parse_choice("file_mode", FileMode, file_mode))

    def with_engine(self, engine: str) -> Self:
        """Las mismas propiedades con otro motor; vacío conserva el del archivo."""
        return replace(self, engine=_parse_choice("engine", EngineName, engine)) if engine else self


def read_pipeline_settings(file: Path) -> PipelineSettings:
    where = f"Configuración '{file.name}'"
    try:
        raw = tomllib.loads(file.read_text(encoding="utf-8"))
    except FileNotFoundError:
        raise InvalidDefinitionError(f"{where}: no existe (se buscó {file}).") from None
    except tomllib.TOMLDecodeError as error:
        raise InvalidDefinitionError(f"{where}: TOML inválido ({error}).") from error
    reject_unknown_keys(raw, _PIPELINE_KEYS, where)
    return PipelineSettings(
        source=_parse_choice("source", PaymentSource, required(raw, "source", str, where)),
        file_mode=_parse_choice("file_mode", FileMode, required(raw, "file_mode", str, where)),
        lookback_days=_parse_lookback_days(raw, where),
        engine=_parse_choice("engine", EngineName, required(raw, "engine", str, where)),
        parquet_staging=required(raw, "parquet_staging", str, where),
        catalog=required(raw, "catalog", str, where),
        managed_volume=optional(raw, "managed_volume", str, None, where),
        destination=required(raw, "destination", str, where),
        broads=tuple(required(raw, "broads", list, where)),
        select=_parse_select(required(raw, "select", dict, where), f"{where}, [select]"),
        kafka=_parse_kafka(required(raw, "kafka", dict, where), f"{where}, [kafka]"),
        blob_secret=_parse_blob_secret(raw, f"{where}, [blob_secret]"),
    )


def _parse_choice[T: StrEnum](key: str, choices: type[T], text: str) -> T:
    try:
        return choices(text)
    except ValueError:
        raise InvalidDefinitionError(
            f"'{key}' debe ser uno de {', '.join(choices)}, no '{text}'."
        ) from None


def _parse_lookback_days(raw: Mapping[str, Any], where: str) -> int:
    lookback_days = required(raw, "lookback_days", int, where)
    if lookback_days < 1:
        raise InvalidDefinitionError(f"{where}: 'lookback_days' debe ser al menos 1.")
    return lookback_days


def _parse_select(raw: Mapping[str, Any], where: str) -> SelectSettings:
    reject_unknown_keys(raw, _SELECT_KEYS, where)
    return SelectSettings(
        catalog=required(raw, "catalog", str, where),
        start_date=required(raw, "start_date", date, where),
    )


def _parse_kafka(raw: Mapping[str, Any], where: str) -> KafkaSettings:
    reject_unknown_keys(raw, _KAFKA_KEYS, where)
    return KafkaSettings(
        bootstrap_servers=required(raw, "bootstrap_servers", str, where),
        topic=required(raw, "topic", str, where),
        checkpoint=required(raw, "checkpoint", str, where),
        always_on=required(raw, "always_on", bool, where),
    )


def _parse_blob_secret(raw: Mapping[str, Any], where: str) -> BlobSecret | None:
    table = optional(raw, "blob_secret", dict, None, where)
    if table is None:
        return None
    reject_unknown_keys(table, _BLOB_SECRET_KEYS, where)
    return BlobSecret(
        scope=required(table, "scope", str, where), key=required(table, "key", str, where)
    )
