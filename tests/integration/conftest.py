import runpy
import shutil
import sys
from datetime import date, timedelta
from pathlib import Path

import pytest
from file_event_stream import stream_ingestion
from sample_data import ROWS, SCHEMA

from fake_dbutils import FakeDbutils, SparkWithoutVolumes

REPOSITORY_ROOT = Path(__file__).parents[2]
# Copia de config/free.toml con catálogos locales y rutas temporales.
TEST_CONFIGURATION = """
source = "{source}"
file_mode = "incremental"
lookback_days = 3
engine = "python"
parquet_staging = "{parquet_staging}"
catalog = "spark_catalog"
managed_volume = "workspace.broads.files"
destination = "{destination}"
broads = ["broad_fijo", "broad_datalake"]

[select]
catalog = "spark_catalog"
start_date = {start_date}

[kafka]
bootstrap_servers = "{bootstrap_servers}"
topic = "pagos"
checkpoint = "{checkpoint}"
always_on = {always_on}
"""


@pytest.fixture
def movimientos(spark):
    """Tabla dbo.movimientos con datos ficticios en el catálogo local de Spark."""
    spark.sql("CREATE DATABASE IF NOT EXISTS dbo")
    spark.createDataFrame(ROWS, SCHEMA).write.mode("overwrite").saveAsTable("dbo.movimientos")
    yield
    spark.sql("DROP TABLE IF EXISTS dbo.movimientos")


@pytest.fixture
def events_dir(tmp_path):
    """Carpeta de eventos JSONL: en las pruebas hace de tópico."""
    directory = tmp_path / "events"
    directory.mkdir()
    return directory


@pytest.fixture
def ingest_events(spark, pipeline_tables, events_dir, tmp_path):
    """Ejecuta la ingesta en streaming sobre los archivos de ``events_dir``."""

    def run():
        return stream_ingestion(spark, "spark_catalog", events_dir, tmp_path / "checkpoints").run()

    return run


@pytest.fixture
def spark_without_volumes(spark):
    return SparkWithoutVolumes(spark)


@pytest.fixture
def run_notebook(spark_without_volumes, pipeline_tables, tmp_path, monkeypatch):
    """Ejecuta un notebook real sobre una copia de la raíz del repositorio con rutas temporales.

    Los notebooks leen ``config/`` desde su carpeta hermana, así que la prueba arma una raíz en
    ``tmp_path`` (notebooks copiados, el resto enlazado) con una configuración de pruebas.
    """
    root = tmp_path / "repository"
    output = tmp_path / "out"

    def run(notebook, parameters=None, *, source="select", always_on=False, bootstrap_servers=""):
        if not root.exists():
            root.mkdir()
            shutil.copytree(REPOSITORY_ROOT / "notebooks", root / "notebooks")
            for folder in ("src", "definitions", "sql"):
                (root / folder).symlink_to(REPOSITORY_ROOT / folder)
        (root / "config").mkdir(exist_ok=True)
        shutil.copy(REPOSITORY_ROOT / "config" / "select_new_transactions.sql", root / "config")
        (root / "config" / "free.toml").write_text(
            TEST_CONFIGURATION.format(
                source=source,
                destination=output,
                parquet_staging=tmp_path / "staging",
                checkpoint=tmp_path / "checkpoints" / "kafka",
                start_date=date.today() - timedelta(days=10),
                always_on=str(always_on).lower(),
                bootstrap_servers=bootstrap_servers,
            ),
            encoding="utf-8",
        )
        monkeypatch.chdir(root / "notebooks")
        monkeypatch.setattr(sys, "path", list(sys.path))
        dbutils = FakeDbutils(parameters or {})
        runpy.run_path(
            str(root / "notebooks" / f"{notebook}.py"),
            init_globals={"dbutils": dbutils, "spark": spark_without_volumes},
        )
        return dbutils

    run.output = output
    return run
