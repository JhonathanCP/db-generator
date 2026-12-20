"""Ejecución de los scripts DDL de ``sql/``."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


def run_sql_script(spark: SparkSession, catalog: str, script: Path) -> None:
    """Ejecuta cada sentencia en ``catalog``. Los scripts no usan ';' dentro de textos."""
    spark.catalog.setCurrentCatalog(catalog)
    for statement in script.read_text(encoding="utf-8").split(";"):
        if statement.strip():
            spark.sql(statement)
