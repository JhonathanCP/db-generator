import hashlib
import json
import runpy
import shutil
import sys
from pathlib import Path

import pytest
from broad_data import DATALAKE_BYTES, EVENTS, FIXED_BYTES
from event_store import store_events

import db_generator.infrastructure.engines as engines
from db_generator.domain.errors import InvalidValueError
from db_generator.infrastructure.pipeline_settings import EngineName
from fake_dbutils import FakeDbutils

REPOSITORY_ROOT = Path(__file__).parents[2]
CONFIGURATION = """
source = "select"
file_mode = "incremental"
lookback_days = 3
engine = "python"
parquet_staging = "{staging}"
catalog = "spark_catalog"
destination = "{destination}"
broads = ["broad_fijo", "broad_datalake"]

[select]
catalog = "spark_catalog"
start_date = 2024-01-01

[kafka]
bootstrap_servers = ""
topic = "pagos"
checkpoint = "{checkpoint}"
always_on = false
"""


def _sha256(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


@pytest.fixture
def run_notebook(spark, pipeline_tables, tmp_path, monkeypatch):
    """Ejecuta el notebook real sobre una copia de la raíz del repositorio con rutas temporales."""
    root = tmp_path / "repository"
    root.mkdir()
    shutil.copytree(REPOSITORY_ROOT / "notebooks", root / "notebooks")
    for folder in ("src", "definitions", "sql"):
        (root / folder).symlink_to(REPOSITORY_ROOT / folder)
    (root / "config").mkdir()
    (root / "config" / "free.toml").write_text(
        CONFIGURATION.format(
            staging=tmp_path / "staging",
            destination=tmp_path / "out",
            checkpoint=tmp_path / "checkpoint",
        ),
        encoding="utf-8",
    )

    def run(parameters=None) -> FakeDbutils:
        monkeypatch.chdir(root / "notebooks")
        monkeypatch.setattr(sys, "path", list(sys.path))
        dbutils = FakeDbutils(parameters or {})
        runpy.run_path(
            str(root / "notebooks" / "compare_engines.py"),
            init_globals={"dbutils": dbutils, "spark": spark},
        )
        return dbutils

    return run


@pytest.fixture
def stored_events(spark, pipeline_tables):
    store_events(spark, EVENTS, "2024-03-05 10:00:00")


def _exit_value(dbutils) -> dict:
    return json.loads(dbutils.exit_value)


def test_the_five_engines_give_the_expected_file_of_the_last_day(
    stored_events, run_notebook, capsys
):
    result = _exit_value(run_notebook())

    assert (result["definition"], result["payment_date"]) == ("broad_fijo", "2024-03-05")
    assert [run["engine"] for run in result["engines"]] == [name.value for name in EngineName]
    assert {run["sha256"] for run in result["engines"]} == {_sha256(FIXED_BYTES)}
    assert {run["records"] for run in result["engines"]} == {3}
    assert all(run["seconds"] >= 0 for run in result["engines"])
    table = capsys.readouterr().out
    assert all(name.value in table for name in EngineName)


def test_a_definition_and_a_day_can_be_chosen(stored_events, run_notebook):
    result = _exit_value(
        run_notebook({"definition": "broad_datalake", "process_date": "2024-03-05"})
    )

    assert result["definition"] == "broad_datalake"
    assert {run["sha256"] for run in result["engines"]} == {_sha256(DATALAKE_BYTES)}


def test_a_day_without_transactions_has_no_records_in_any_engine(stored_events, run_notebook):
    result = _exit_value(run_notebook({"process_date": "2024-03-06"}))

    assert {run["records"] for run in result["engines"]} == {0}


def test_without_any_transaction_it_asks_for_a_pipeline_pass_first(run_notebook):
    with pytest.raises(RuntimeError, match="No hay transacciones"):
        run_notebook()


class _OtherContent:
    def render(self, definition, window):
        yield from ()


class _Rejecting:
    def render(self, definition, window):
        raise InvalidValueError("Registro 1: Campo 'x': el valor no cumple el formato del campo.")


@pytest.mark.parametrize(
    ("replacement", "detail"),
    [
        pytest.param(_OtherContent, "0 registros", id="other content"),
        pytest.param(_Rejecting, "Registro 1: Campo 'x'", id="rejection"),
    ],
)
def test_an_engine_that_differs_from_python_fails_the_notebook(
    stored_events, run_notebook, monkeypatch, replacement, detail
):
    real_build_engine = engines.build_engine

    def build_engine(spark, catalog, engine, parquet_staging):
        if engine is EngineName.PANDAS:
            return replacement()
        return real_build_engine(spark, catalog, engine, parquet_staging)

    monkeypatch.setattr(engines, "build_engine", build_engine)

    with pytest.raises(RuntimeError, match=rf"no coinciden con python.*pandas: {detail}"):
        run_notebook()
