"""Motor de Polars: Spark entrega la ventana en memoria (Arrow) y Polars arma las líneas."""

from collections.abc import Iterator

import polars as pl

from db_generator.application.ports import LineBlock, TransactionWindow
from db_generator.domain.definition import TxtDefinition
from db_generator.infrastructure.engines.polars_lines import render_blocks
from db_generator.infrastructure.engines.spark_frames import portable_types
from db_generator.infrastructure.window_query import WindowQuery


class PolarsLineEngine:
    """Lleva a la memoria del driver toda la ventana de la pasada."""

    def __init__(self, query: WindowQuery) -> None:
        self._query = query

    def render(self, definition: TxtDefinition, window: TransactionWindow) -> Iterator[LineBlock]:
        frame = portable_types(self._query.frame(definition, window))
        yield from render_blocks(definition.layout, pl.from_arrow(frame.toArrow()))
