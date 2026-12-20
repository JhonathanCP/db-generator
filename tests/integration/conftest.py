import pytest
from sample_data import ROWS, SCHEMA

from db_generator.infrastructure.bootstrap import build_event_ingestion


@pytest.fixture
def movimientos(spark):
    """Tabla dbo.movimientos con datos ficticios en el catálogo local de Spark."""
    spark.sql("CREATE DATABASE IF NOT EXISTS dbo")
    spark.createDataFrame(ROWS, SCHEMA).write.mode("overwrite").saveAsTable("dbo.movimientos")
    yield
    spark.sql("DROP TABLE IF EXISTS dbo.movimientos")


@pytest.fixture
def events_dir(tmp_path):
    """Carpeta de eventos JSONL donde las pruebas dejan los archivos que se ingieren."""
    directory = tmp_path / "events"
    directory.mkdir()
    return directory


@pytest.fixture
def ingest(spark, scenario_tables, events_dir, tmp_path):
    """Ejecuta la ingesta desde archivos contra las tablas del escenario."""

    def run():
        ingestion = build_event_ingestion(
            spark, "spark_catalog", str(events_dir), str(tmp_path / "checkpoints"), "", "no-aplica"
        )
        return ingestion.run()

    return run
