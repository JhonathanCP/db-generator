"""Rehacer un broad con el notebook real y un dbutils falso."""

import json
from datetime import datetime
from functools import partial
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest
from broad_data import (
    EVENTS,
    FIXED_BYTES,
    FIXED_RELATIVE_PATH,
    PAYMENT_ONE_FIRST,
    PAYMENT_ONE_SECOND,
    PAYMENT_TWO,
    as_jsonl,
)

from db_generator.domain.errors import InvalidDefinitionError


@pytest.fixture
def receive(ingest_events, events_dir):
    batches = iter(range(1, 100))

    def run(events):
        (events_dir / f"events{next(batches)}.jsonl").write_text(as_jsonl(events), encoding="utf-8")
        ingest_events()

    return run


def test_notebook_rebuilds_the_default_broad_and_exits_with_a_json_result(receive, run_notebook):
    receive(EVENTS)

    dbutils = run_notebook("rebuild_broad", {"process_date": "2024-03-05"})

    assert json.loads(dbutils.exit_value) == {
        "engine": "python",
        "definition": "broad_fijo",
        "payment_date": "2024-03-05",
        "records": 3,
        "file_size": len(FIXED_BYTES),
        "location": str(run_notebook.output / FIXED_RELATIVE_PATH),
    }
    assert (run_notebook.output / FIXED_RELATIVE_PATH).read_bytes() == FIXED_BYTES


def test_notebook_can_rebuild_the_other_definition(receive, run_notebook):
    receive(EVENTS)

    dbutils = run_notebook(
        "rebuild_broad", {"process_date": "2024-03-05", "definition": "broad_datalake"}
    )

    assert Path(json.loads(dbutils.exit_value)["location"]).name == "broad_20240305.txt"


def test_notebook_replaces_a_file_that_was_modified_by_hand(receive, run_notebook):
    receive(EVENTS)
    run_notebook("rebuild_broad", {"process_date": "2024-03-05"})
    (run_notebook.output / FIXED_RELATIVE_PATH).write_bytes(b"modificado a mano\r\n")

    run_notebook("rebuild_broad", {"process_date": "2024-03-05"})

    assert (run_notebook.output / FIXED_RELATIVE_PATH).read_bytes() == FIXED_BYTES


def test_the_next_pass_continues_after_the_rebuilt_file(receive, run_notebook):
    receive([PAYMENT_ONE_FIRST, PAYMENT_ONE_SECOND])
    run_pipeline = partial(
        run_notebook, "run_pipeline", source="kafka", always_on=True, bootstrap_servers="x:9092"
    )
    run_pipeline()
    (run_notebook.output / FIXED_RELATIVE_PATH).unlink()
    run_notebook("rebuild_broad", {"process_date": "2024-03-05"})
    receive([PAYMENT_TWO])

    result = json.loads(run_pipeline().exit_value)

    assert [(b["definition"], b["records"]) for b in result["broads"]] == [
        ("broad_fijo", 1),
        ("broad_datalake", 1),
    ]
    assert (run_notebook.output / FIXED_RELATIVE_PATH).read_bytes() == FIXED_BYTES


def test_blank_process_date_means_today_in_lima(pipeline_tables, run_notebook):
    lima = ZoneInfo("America/Lima")

    before = datetime.now(lima).date()
    dbutils = run_notebook("rebuild_broad")
    after = datetime.now(lima).date()

    result = json.loads(dbutils.exit_value)
    assert Path(result["location"]).name in {f"BROAD_{day:%Y%m%d}.txt" for day in (before, after)}
    assert (result["records"], result["file_size"]) == (0, 0)


def test_the_engine_widget_is_validated(pipeline_tables, run_notebook):
    with pytest.raises(InvalidDefinitionError, match="'engine' debe ser uno de"):
        run_notebook("rebuild_broad", {"engine": "duckdb"})
