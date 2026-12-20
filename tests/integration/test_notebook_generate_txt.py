"""Regeneración manual con el notebook real y un dbutils falso."""

import json
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from broad_data import EVENTS, FIXED_BYTES, FIXED_RELATIVE_PATH, as_jsonl


def test_notebook_regenerates_the_default_broad_and_exits_with_a_json_result(
    ingest_events, events_dir, run_notebook
):
    (events_dir / "events.jsonl").write_text(as_jsonl(EVENTS), encoding="utf-8")
    ingest_events()

    dbutils = run_notebook("generate_txt", {"process_date": "2024-03-05"})

    assert json.loads(dbutils.exit_value) == {
        "location": str(run_notebook.output / FIXED_RELATIVE_PATH),
        "records": 3,
    }
    assert (run_notebook.output / FIXED_RELATIVE_PATH).read_bytes() == FIXED_BYTES


def test_notebook_can_regenerate_the_other_definition(ingest_events, events_dir, run_notebook):
    (events_dir / "events.jsonl").write_text(as_jsonl(EVENTS), encoding="utf-8")
    ingest_events()

    dbutils = run_notebook(
        "generate_txt", {"process_date": "2024-03-05", "definition": "broad_datalake"}
    )

    assert Path(json.loads(dbutils.exit_value)["location"]).name == "broad_20240305.txt"


def test_blank_process_date_means_today_in_lima(pipeline_tables, run_notebook):
    lima = ZoneInfo("America/Lima")

    before = datetime.now(lima).date()
    dbutils = run_notebook("generate_txt")
    after = datetime.now(lima).date()

    result = json.loads(dbutils.exit_value)
    assert Path(result["location"]).name in {f"BROAD_{day:%Y%m%d}.txt" for day in (before, after)}
    assert result["records"] == 0
