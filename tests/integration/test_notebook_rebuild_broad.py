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


def delivered(run_notebook, relative_path, mode="incremental"):
    return run_notebook.output / mode / relative_path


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
        "file_mode": "incremental",
        "definition": "broad_fijo",
        "payment_date": "2024-03-05",
        "files": [
            {
                "location": str(delivered(run_notebook, FIXED_RELATIVE_PATH)),
                "records": 3,
                "file_size": len(FIXED_BYTES),
            }
        ],
    }
    assert (delivered(run_notebook, FIXED_RELATIVE_PATH)).read_bytes() == FIXED_BYTES


def test_notebook_can_rebuild_the_other_definition(receive, run_notebook):
    receive(EVENTS)

    dbutils = run_notebook(
        "rebuild_broad", {"process_date": "2024-03-05", "definition": "broad_datalake"}
    )

    [file] = json.loads(dbutils.exit_value)["files"]
    assert Path(file["location"]).name == "broad_20240305.txt"


def test_notebook_replaces_a_file_that_was_modified_by_hand(receive, run_notebook):
    receive(EVENTS)
    run_notebook("rebuild_broad", {"process_date": "2024-03-05"})
    (delivered(run_notebook, FIXED_RELATIVE_PATH)).write_bytes(b"modificado a mano\r\n")

    run_notebook("rebuild_broad", {"process_date": "2024-03-05"})

    assert (delivered(run_notebook, FIXED_RELATIVE_PATH)).read_bytes() == FIXED_BYTES


def test_the_next_pass_continues_after_the_rebuilt_file(receive, run_notebook):
    receive([PAYMENT_ONE_FIRST, PAYMENT_ONE_SECOND])
    run_pipeline = partial(
        run_notebook, "run_pipeline", source="kafka", always_on=True, bootstrap_servers="x:9092"
    )
    run_pipeline()
    (delivered(run_notebook, FIXED_RELATIVE_PATH)).unlink()
    run_notebook("rebuild_broad", {"process_date": "2024-03-05"})
    receive([PAYMENT_TWO])

    result = json.loads(run_pipeline().exit_value)

    assert [(b["definition"], b["records"]) for b in result["broads"]] == [
        ("broad_fijo", 1),
        ("broad_datalake", 1),
    ]
    assert (delivered(run_notebook, FIXED_RELATIVE_PATH)).read_bytes() == FIXED_BYTES


def test_blank_process_date_means_today_in_lima(pipeline_tables, run_notebook):
    lima = ZoneInfo("America/Lima")

    before = datetime.now(lima).date()
    dbutils = run_notebook("rebuild_broad")
    after = datetime.now(lima).date()

    [file] = json.loads(dbutils.exit_value)["files"]
    assert Path(file["location"]).name in {f"BROAD_{day:%Y%m%d}.txt" for day in (before, after)}
    assert (file["records"], file["file_size"]) == (0, 0)


def test_the_engine_widget_is_validated(pipeline_tables, run_notebook):
    with pytest.raises(InvalidDefinitionError, match="'engine' debe ser uno de"):
        run_notebook("rebuild_broad", {"engine": "duckdb"})


def run_new_only_passes(run_notebook, receive, batches):
    """Una pasada de ``new_only`` por cada lote de eventos, con el tópico siempre encendido."""
    run_pipeline = partial(
        run_notebook,
        "run_pipeline",
        {"file_mode": "new_only"},
        source="kafka",
        always_on=True,
        bootstrap_servers="x:9092",
    )
    for events in batches:
        receive(events)
        run_pipeline()
    return run_pipeline


def test_new_only_rebuilds_every_delivered_file_of_the_day_with_its_own_transactions(
    receive, run_notebook
):
    run_new_only_passes(
        run_notebook, receive, [[PAYMENT_ONE_FIRST, PAYMENT_ONE_SECOND], [PAYMENT_TWO]]
    )
    first = delivered(run_notebook, "fijo/2024/03/05/BROAD_20240305_001.txt", "new_only")
    second = delivered(run_notebook, "fijo/2024/03/05/BROAD_20240305_002.txt", "new_only")
    original = (first.read_bytes(), second.read_bytes())
    first.unlink()
    second.write_bytes(b"modificado a mano\r\n")

    dbutils = run_notebook("rebuild_broad", {"process_date": "2024-03-05", "file_mode": "new_only"})

    result = json.loads(dbutils.exit_value)
    assert (result["file_mode"], result["definition"]) == ("new_only", "broad_fijo")
    assert [(Path(f["location"]).name, f["records"]) for f in result["files"]] == [
        ("BROAD_20240305_001.txt", 2),
        ("BROAD_20240305_002.txt", 1),
    ]
    assert [f["file_size"] for f in result["files"]] == [len(c) for c in original]
    assert (first.read_bytes(), second.read_bytes()) == original


def test_new_only_the_next_pass_continues_after_the_rebuilt_files(receive, run_notebook):
    run_pipeline = run_new_only_passes(run_notebook, receive, [[PAYMENT_ONE_FIRST]])
    run_notebook("rebuild_broad", {"process_date": "2024-03-05", "file_mode": "new_only"})
    receive([PAYMENT_ONE_SECOND])

    result = json.loads(run_pipeline().exit_value)

    assert [(Path(b["location"]).name, b["records"]) for b in result["broads"]] == [
        ("BROAD_20240305_002.txt", 1),
        ("broad_20240305_002.txt", 1),
    ]


def test_new_only_without_delivered_files_of_the_day_is_a_clear_error(receive, run_notebook):
    receive(EVENTS)

    with pytest.raises(RuntimeError, match="No hay archivos registrados de broad_fijo"):
        run_notebook("rebuild_broad", {"process_date": "2024-03-05", "file_mode": "new_only"})


def test_the_file_mode_widget_is_validated(pipeline_tables, run_notebook):
    with pytest.raises(InvalidDefinitionError, match="'file_mode' debe ser uno de"):
        run_notebook("rebuild_broad", {"file_mode": "siempre"})
