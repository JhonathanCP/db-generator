"""Los cinco motores que arman las líneas del archivo, y cómo elegir uno."""

from pyspark.sql import SparkSession

from db_generator.application.diagnosing_line_engine import DiagnosingLineEngine
from db_generator.application.ports import LineEngine
from db_generator.application.python_line_engine import PythonLineEngine
from db_generator.infrastructure.engines.spark_line_engine import SparkLineEngine
from db_generator.infrastructure.pipeline_settings import EngineName
from db_generator.infrastructure.window_query import SparkRecordSource, WindowQuery

__all__ = ["build_engine"]


def build_engine(
    spark: SparkSession, catalog: str, engine: EngineName, parquet_staging: str
) -> LineEngine:
    """El motor pedido. Los cuatro rápidos cuentan con el de Python para explicar los errores."""
    query = WindowQuery(spark, catalog)
    reference = PythonLineEngine(SparkRecordSource(query))
    if engine is EngineName.PYTHON:
        return reference
    return DiagnosingLineEngine(_fast_engine(query, engine, parquet_staging), reference)


def _fast_engine(query: WindowQuery, engine: EngineName, parquet_staging: str) -> LineEngine:
    # pandas y polars son opcionales: solo se importan si se eligen.
    match engine:
        case EngineName.PANDAS:
            from db_generator.infrastructure.engines.pandas_line_engine import PandasLineEngine

            return PandasLineEngine(query)
        case EngineName.POLARS:
            from db_generator.infrastructure.engines.polars_line_engine import PolarsLineEngine

            return PolarsLineEngine(query)
        case EngineName.POLARS_PARQUET:
            from db_generator.infrastructure.engines.polars_parquet_line_engine import (
                PolarsParquetLineEngine,
            )

            return PolarsParquetLineEngine(query, parquet_staging)
        case _:
            return SparkLineEngine(query)
