"""pandas, polars y pyarrow son opcionales: solo hacen falta con el motor que los usa."""

import subprocess
import sys

IMPORT_WITHOUT_THE_LIBRARIES = """
import sys

for library in ("pandas", "polars", "pyarrow"):
    sys.modules[library] = None  # como si no estuvieran instalados

import db_generator.infrastructure.engines as engines
from db_generator.infrastructure.pipeline_settings import EngineName

for name in (EngineName.PYTHON, EngineName.SPARK):
    engines.build_engine(None, "catalog", name, "/tmp/staging")

for name in (EngineName.PANDAS, EngineName.POLARS, EngineName.POLARS_PARQUET):
    try:
        engines.build_engine(None, "catalog", name, "/tmp/staging")
    except ImportError:
        continue
    raise SystemExit(f"{name} se armó sin sus librerías")
print("sin errores")
"""

IMPORT_AND_CHOOSE_ANOTHER_ENGINE = """
import sys

import db_generator.infrastructure.engines as engines
from db_generator.infrastructure.pipeline_settings import EngineName

engines.build_engine(None, "catalog", EngineName.SPARK, "/tmp/staging")
loaded = [name for name in sys.modules if name.startswith("db_generator.infrastructure.engines.")]
print(sorted(loaded))
"""


def _run(script: str) -> str:
    result = subprocess.run(
        [sys.executable, "-c", script], capture_output=True, text=True, check=False
    )
    assert result.returncode == 0, result.stderr
    return result.stdout


def test_the_engines_load_without_pandas_polars_or_pyarrow():
    assert _run(IMPORT_WITHOUT_THE_LIBRARIES).strip() == "sin errores"


def test_choosing_another_engine_does_not_load_the_modules_of_pandas_or_polars():
    loaded = _run(IMPORT_AND_CHOOSE_ANOTHER_ENGINE)

    assert "spark_line_engine" in loaded
    assert "pandas" not in loaded
    assert "polars" not in loaded
