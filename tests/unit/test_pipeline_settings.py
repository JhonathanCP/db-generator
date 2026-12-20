from datetime import date
from pathlib import Path

import pytest

from db_generator.domain.errors import InvalidDefinitionError
from db_generator.infrastructure.pipeline_settings import (
    BlobSecret,
    EngineName,
    FileMode,
    PaymentSource,
    read_pipeline_settings,
)

CONFIG_DIR = Path(__file__).parents[2] / "config"
VALID = """
source = "select"
file_mode = "incremental"
lookback_days = 3
engine = "python"
parquet_staging = "/Volumes/a/b/staging"
catalog = "workspace"
destination = "/Volumes/a/b/c"
broads = ["broad_fijo"]

[select]
catalog = "workspace"
start_date = 2026-01-01

[kafka]
bootstrap_servers = "kafka:9092"
topic = "pagos"
checkpoint = "/Volumes/a/b/checkpoint"
always_on = true
"""


def read(tmp_path, content):
    file = tmp_path / "entorno.toml"
    file.write_text(content, encoding="utf-8")
    return read_pipeline_settings(file)


@pytest.mark.parametrize("environment", ["free", "azure"])
def test_the_shipped_configurations_load(environment):
    settings = read_pipeline_settings(CONFIG_DIR / f"{environment}.toml")

    assert settings.source is PaymentSource.SELECT
    assert settings.engine is EngineName.PYTHON
    assert settings.broads == ("broad_fijo", "broad_datalake")
    assert settings.lookback_days >= 1
    assert settings.file_mode is FileMode.INCREMENTAL
    assert settings.kafka.always_on is False


def test_the_free_configuration_creates_its_volume_and_azure_does_not():
    free = read_pipeline_settings(CONFIG_DIR / "free.toml")
    azure = read_pipeline_settings(CONFIG_DIR / "azure.toml")

    assert free.managed_volume == "workspace.broads.files"
    assert azure.managed_volume is None
    assert azure.select.catalog == "sqlserver"
    assert azure.blob_secret is None


def test_every_value_is_read(tmp_path):
    settings = read(tmp_path, VALID)

    assert settings.file_mode is FileMode.INCREMENTAL
    assert settings.lookback_days == 3
    assert settings.engine is EngineName.PYTHON
    assert settings.parquet_staging == "/Volumes/a/b/staging"
    assert settings.catalog == "workspace"
    assert settings.managed_volume is None
    assert settings.destination == "/Volumes/a/b/c"
    assert settings.select.start_date == date(2026, 1, 1)
    assert settings.kafka.bootstrap_servers == "kafka:9092"
    assert settings.kafka.always_on is True
    assert settings.blob_secret is None


def test_the_blob_secret_is_optional(tmp_path):
    content = VALID + '\n[blob_secret]\nscope = "alcance"\nkey = "clave"\n'

    assert read(tmp_path, content).blob_secret == BlobSecret("alcance", "clave")


def test_the_switch_can_be_overridden_and_empty_keeps_the_configured_one(tmp_path):
    settings = read(tmp_path, VALID)

    assert settings.with_source("kafka").source is PaymentSource.KAFKA
    assert settings.with_source("").source is PaymentSource.SELECT


def test_the_file_mode_can_be_overridden_and_empty_keeps_the_configured_one(tmp_path):
    settings = read(tmp_path, VALID)

    assert settings.with_file_mode("new_only").file_mode is FileMode.NEW_ONLY
    assert settings.with_file_mode("").file_mode is FileMode.INCREMENTAL


@pytest.mark.parametrize("file_mode", ["Incremental", "new-only", " new_only"])
def test_an_invalid_file_mode_is_reported(tmp_path, file_mode):
    content = VALID.replace('file_mode = "incremental"', f'file_mode = "{file_mode}"')
    with pytest.raises(
        InvalidDefinitionError, match="'file_mode' debe ser uno de incremental, new_only"
    ):
        read(tmp_path, content)
    with pytest.raises(InvalidDefinitionError, match="'file_mode' debe ser uno de"):
        read(tmp_path, VALID).with_file_mode(file_mode)


def test_the_engine_can_be_overridden_and_empty_keeps_the_configured_one(tmp_path):
    settings = read(tmp_path, VALID)

    assert settings.with_engine("polars_parquet").engine is EngineName.POLARS_PARQUET
    assert settings.with_engine("").engine is EngineName.PYTHON


@pytest.mark.parametrize("engine", ["Polars", "duckdb", " spark"])
def test_an_invalid_engine_is_reported(tmp_path, engine):
    with pytest.raises(InvalidDefinitionError, match="'engine' debe ser uno de python, pandas"):
        read(tmp_path, VALID.replace('engine = "python"', f'engine = "{engine}"'))


@pytest.mark.parametrize("source", ["Kafka", "archivos", " select"])
def test_an_invalid_switch_is_reported(tmp_path, source):
    with pytest.raises(InvalidDefinitionError, match="'source' debe ser uno de select, kafka"):
        read(tmp_path, VALID.replace('source = "select"', f'source = "{source}"'))


def test_an_invalid_override_is_reported(tmp_path):
    with pytest.raises(InvalidDefinitionError, match="'source' debe ser uno de"):
        read(tmp_path, VALID).with_source("archivos")
    with pytest.raises(InvalidDefinitionError, match="'engine' debe ser uno de"):
        read(tmp_path, VALID).with_engine("duckdb")


@pytest.mark.parametrize("lookback", [0, -1])
def test_lookback_must_be_at_least_one_day(tmp_path, lookback):
    content = VALID.replace("lookback_days = 3", f"lookback_days = {lookback}")
    with pytest.raises(InvalidDefinitionError, match="'lookback_days' debe ser al menos 1"):
        read(tmp_path, content)


@pytest.mark.parametrize(
    ("old", "new", "message"),
    [
        (
            'broads = ["broad_fijo"]',
            'broads = ["broad_fijo"]\nextra = 1',
            "claves desconocidas: extra",
        ),
        (
            "start_date = 2026-01-01",
            "start_date = 2026-01-01\nlookback_days = 3",
            r"\[select\].*desconocidas: lookback_days",
        ),
        ("always_on = true", "always_on = true\nextra = 1", r"\[kafka\].*desconocidas: extra"),
        ('topic = "pagos"', "topic = 5", "'topic' debe ser de tipo str"),
        (
            "start_date = 2026-01-01",
            'start_date = "2026-01-01"',
            "'start_date' debe ser de tipo date",
        ),
        ("always_on = true", 'always_on = "si"', "'always_on' debe ser de tipo bool"),
        ('destination = "/Volumes/a/b/c"\n', "", "falta la clave 'destination'"),
    ],
)
def test_wrong_files_are_reported_with_a_clear_message(tmp_path, old, new, message):
    with pytest.raises(InvalidDefinitionError, match=message):
        read(tmp_path, VALID.replace(old, new, 1))


def test_a_missing_section_is_reported(tmp_path):
    content = VALID.split("[kafka]")[0]
    with pytest.raises(InvalidDefinitionError, match="falta la clave 'kafka'"):
        read(tmp_path, content)


def test_unknown_keys_in_the_blob_secret_are_reported(tmp_path):
    content = VALID + '\n[blob_secret]\nscope = "a"\nkey = "b"\nextra = 1\n'
    with pytest.raises(InvalidDefinitionError, match=r"\[blob_secret\].*desconocidas: extra"):
        read(tmp_path, content)


def test_a_missing_file_or_malformed_toml_is_reported(tmp_path):
    with pytest.raises(InvalidDefinitionError, match="no existe"):
        read_pipeline_settings(tmp_path / "otro.toml")
    with pytest.raises(InvalidDefinitionError, match="TOML inválido"):
        read(tmp_path, "esto = = no")
