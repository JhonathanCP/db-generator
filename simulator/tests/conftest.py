"""Las fixtures de Spark y de tablas viven en tests/conftest.py: aquí se reexportan."""

import importlib.util
from pathlib import Path

# Se carga por ruta: ``import conftest`` resolvería a este mismo archivo.
_spec = importlib.util.spec_from_file_location(
    "db_generator_tests_conftest", Path(__file__).parents[2] / "tests" / "conftest.py"
)
_shared = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_shared)

spark = _shared.spark
source_tables = _shared.source_tables
pipeline_tables = _shared.pipeline_tables
