"""Ejecuta el notebook real con un dbutils falso para detectar errores de composición."""

import json
import runpy
import sys
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pytest
from sample_data import EXPECTED_BYTES, RELATIVE_PATH

NOTEBOOKS_DIR = Path(__file__).parents[2] / "notebooks"


class FakeDbutils:
    """Reproduce lo que el notebook usa de dbutils: los widgets valen su valor por defecto
    salvo los que el trabajo (job) reciba como parámetro."""

    def __init__(
        self, parameters: dict[str, str], secrets: dict[tuple[str, str], str] | None = None
    ):
        self._parameters = parameters
        self._defaults: dict[str, str] = {}
        self.exit_value: str | None = None
        self.widgets = SimpleNamespace(text=self._declare, get=self._widget)
        self.secrets = SimpleNamespace(get=lambda scope, key: (secrets or {})[(scope, key)])
        self.notebook = SimpleNamespace(exit=self._exit)

    def _declare(self, name: str, default: str, label: str = "") -> None:
        self._defaults[name] = default

    def _widget(self, name: str) -> str:
        return self._parameters.get(name, self._defaults[name])

    def _exit(self, value: str) -> None:
        self.exit_value = value


@pytest.fixture
def run_notebook(spark, monkeypatch):
    # El notebook añade <raíz>/src a sys.path y se ejecuta con su carpeta como directorio actual.
    monkeypatch.chdir(NOTEBOOKS_DIR)
    monkeypatch.setattr(sys, "path", list(sys.path))

    def run(dbutils: FakeDbutils) -> None:
        runpy.run_path(
            str(NOTEBOOKS_DIR / "generate_txt.py"),
            init_globals={"dbutils": dbutils, "spark": spark},
        )

    return run


def test_notebook_generates_the_file_and_exits_with_a_json_result(
    run_notebook, movimientos, tmp_path
):
    dbutils = FakeDbutils(
        {"catalog": "spark_catalog", "destination": str(tmp_path), "process_date": "2024-03-05"}
    )

    run_notebook(dbutils)

    assert json.loads(dbutils.exit_value) == {
        "location": str(tmp_path / RELATIVE_PATH),
        "records": 3,
    }
    assert (tmp_path / RELATIVE_PATH).read_bytes() == EXPECTED_BYTES


def test_blank_process_date_means_today_in_lima(run_notebook, movimientos, tmp_path):
    dbutils = FakeDbutils({"catalog": "spark_catalog", "destination": str(tmp_path)})
    lima = ZoneInfo("America/Lima")

    before = datetime.now(lima).date()
    run_notebook(dbutils)
    after = datetime.now(lima).date()

    location = Path(json.loads(dbutils.exit_value)["location"])
    assert location.name in {f"MOV_{day:%Y%m%d}.txt" for day in (before, after)}
    assert json.loads(dbutils.exit_value)["records"] == 0
