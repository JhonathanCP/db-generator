"""Ejecución de los scripts DDL de ``sql/``."""

from __future__ import annotations

import re
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

# Una sentencia llega hasta el siguiente ';' que no esté dentro de un texto ni de un comentario.
_STATEMENT = re.compile(r"(?:'(?:[^']|'')*'|--[^\n]*|[^;'])+")


def run_sql_script(spark: SparkSession, catalog: str, script: Path) -> None:
    """Ejecuta cada sentencia en ``catalog``; un ';' dentro de un texto o comentario no separa."""
    spark.catalog.setCurrentCatalog(catalog)
    for statement in _STATEMENT.findall(script.read_text(encoding="utf-8")):
        if statement.strip():
            spark.sql(statement)
