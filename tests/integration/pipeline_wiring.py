"""Arma el pipeline para las pruebas: el mismo cableado de producción sobre carpetas locales."""

from dataclasses import replace
from pathlib import Path

from db_generator.application.append_transactions import AppendTransactions
from db_generator.application.python_line_engine import PythonLineEngine
from db_generator.infrastructure.bootstrap import load_pipeline_settings
from db_generator.infrastructure.pipeline_settings import PipelineSettings
from db_generator.infrastructure.toml_definitions import TomlDefinitionRepository
from db_generator.infrastructure.txt_storage import VolumeTxtStorage
from db_generator.infrastructure.window_query import SparkRecordSource, WindowQuery

REPOSITORY_ROOT = Path(__file__).parents[2]


def local_settings(destination: Path) -> PipelineSettings:
    """La configuración ``free`` con el catálogo local de Spark y una carpeta de destino."""
    free = load_pipeline_settings(REPOSITORY_ROOT, "free")
    return replace(free, catalog="spark_catalog", destination=str(destination))


def local_appender(
    spark, catalog: str, destination: Path, definitions_dir: Path
) -> AppendTransactions:
    """El caso de uso de agregar con el motor de referencia, para definiciones de prueba."""
    return AppendTransactions(
        TomlDefinitionRepository(definitions_dir),
        PythonLineEngine(SparkRecordSource(WindowQuery(spark, catalog))),
        VolumeTxtStorage(destination),
    )
