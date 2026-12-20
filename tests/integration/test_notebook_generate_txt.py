"""Ejecuta el notebook real con un dbutils falso para detectar errores de composición."""

import json
import runpy
import sys
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest
from broad_data import EVENTS, FIXED_BYTES, FIXED_RELATIVE_PATH, as_jsonl

from fake_dbutils import FakeDbutils

NOTEBOOKS_DIR = Path(__file__).parents[2] / "notebooks"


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


def test_notebook_generates_the_default_broad_and_exits_with_a_json_result(
    run_notebook, ingest, events_dir, tmp_path
):
    (events_dir / "events.jsonl").write_text(as_jsonl(EVENTS), encoding="utf-8")
    ingest()
    dbutils = FakeDbutils(
        {
            "catalog": "spark_catalog",
            "destination": str(tmp_path / "out"),
            "process_date": "2024-03-05",
        }
    )

    run_notebook(dbutils)

    assert json.loads(dbutils.exit_value) == {
        "location": str(tmp_path / "out" / FIXED_RELATIVE_PATH),
        "records": 3,
    }
    assert (tmp_path / "out" / FIXED_RELATIVE_PATH).read_bytes() == FIXED_BYTES


def test_blank_process_date_means_today_in_lima(run_notebook, scenario_tables, tmp_path):
    dbutils = FakeDbutils({"catalog": "spark_catalog", "destination": str(tmp_path)})
    lima = ZoneInfo("America/Lima")

    before = datetime.now(lima).date()
    run_notebook(dbutils)
    after = datetime.now(lima).date()

    result = json.loads(dbutils.exit_value)
    assert Path(result["location"]).name in {f"BROAD_{day:%Y%m%d}.txt" for day in (before, after)}
    assert result["records"] == 0
