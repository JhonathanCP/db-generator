import sys
from pathlib import Path

import pytest
from engine_support import FrameQuery

import db_generator.infrastructure.engines as engines
from db_generator.infrastructure.pipeline_settings import EngineName

# Las pruebas de integración ya tienen eventos de ejemplo con los broads esperados.
sys.path.insert(0, str(Path(__file__).parents[1] / "integration"))


@pytest.fixture(params=list(EngineName), ids=lambda name: name.value)
def engine_name(request):
    return request.param


@pytest.fixture
def staging(tmp_path):
    folder = tmp_path / "parquet_staging"
    folder.mkdir()
    return folder


@pytest.fixture
def build_engine_for(spark, staging, monkeypatch):
    """Arma un motor con ``build_engine`` pero con el frame dado en lugar de la consulta."""

    def build(name, frame):
        monkeypatch.setattr(engines, "WindowQuery", lambda _spark, _catalog: FrameQuery(frame))
        return engines.build_engine(spark, "spark_catalog", name, str(staging))

    return build
