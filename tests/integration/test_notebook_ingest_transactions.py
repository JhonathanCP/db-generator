"""Ejecuta el notebook ingest_transactions con un dbutils falso."""

import json
import runpy
import sys
from pathlib import Path

import pytest
from broad_data import EVENTS, as_jsonl

from fake_dbutils import FakeDbutils

NOTEBOOKS_DIR = Path(__file__).parents[2] / "notebooks"


@pytest.fixture
def run_notebook(spark, scenario_tables, events_dir, tmp_path, monkeypatch):
    monkeypatch.chdir(NOTEBOOKS_DIR)
    monkeypatch.setattr(sys, "path", list(sys.path))
    parameters = {
        "catalog": "spark_catalog",
        "events_path": str(events_dir),
        "checkpoint_path": str(tmp_path / "checkpoints"),
    }

    def run() -> FakeDbutils:
        dbutils = FakeDbutils(parameters)
        runpy.run_path(
            str(NOTEBOOKS_DIR / "ingest_transactions.py"),
            init_globals={"dbutils": dbutils, "spark": spark},
        )
        return dbutils

    return run


def test_notebook_ingests_the_pending_events_and_exits_with_a_json_result(run_notebook, events_dir):
    (events_dir / "events.jsonl").write_text(as_jsonl(EVENTS), encoding="utf-8")

    first = run_notebook()
    second = run_notebook()

    assert json.loads(first.exit_value) == {"accepted": 3, "rejected": 0}
    assert json.loads(second.exit_value) == {"accepted": 0, "rejected": 0}


def test_notebook_fails_clearly_when_events_are_rejected_and_continues_on_rerun(
    run_notebook, events_dir
):
    (events_dir / "events.jsonl").write_text("{ilegible\n" + as_jsonl(EVENTS), encoding="utf-8")

    with pytest.raises(RuntimeError, match=r"1 eventos.*t11_transaction_event.*rejected_value"):
        run_notebook()

    assert json.loads(run_notebook().exit_value) == {"accepted": 0, "rejected": 0}
