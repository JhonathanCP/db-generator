"""Motor de Polars con Parquet de paso: la memoria depende de un tramo de la consulta."""

import shutil
from collections.abc import Iterator
from pathlib import Path
from uuid import uuid4

import polars as pl

from db_generator.application.ports import LineBlock, TransactionWindow
from db_generator.domain.definition import TxtDefinition
from db_generator.infrastructure.engines.polars_lines import render_blocks
from db_generator.infrastructure.engines.spark_frames import portable_types
from db_generator.infrastructure.window_query import WindowQuery


class PolarsParquetLineEngine:
    def __init__(self, query: WindowQuery, staging: str) -> None:
        self._query = query
        self._staging = Path(staging)

    def render(self, definition: TxtDefinition, window: TransactionWindow) -> Iterator[LineBlock]:
        # Cada pasada, y cada día, usa su propia subcarpeta: nada se mezcla ni se reutiliza.
        folder = self._staging / uuid4().hex
        try:
            portable_types(self._query.frame(definition, window)).write.parquet(str(folder))
            # Cada archivo part-* es un tramo seguido del ORDER BY: en orden de nombre se
            # recupera el orden de la consulta.
            for part in sorted(folder.glob("part-*.parquet")):
                yield from render_blocks(definition.layout, pl.read_parquet(part))
        finally:
            # Si la limpieza falla no debe tapar el error que la provocó.
            shutil.rmtree(folder, ignore_errors=True)
