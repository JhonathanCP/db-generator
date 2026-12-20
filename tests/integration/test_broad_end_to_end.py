"""Eventos (JSONL, en lugar del tópico) -> t11 -> los dos broads, con los bytes escritos a mano."""

from datetime import date
from pathlib import Path

import pytest
from broad_data import (
    DATALAKE_BYTES,
    DATALAKE_RELATIVE_PATH,
    EVENTS,
    FIXED_BYTES,
    FIXED_RELATIVE_PATH,
    as_jsonl,
)

from db_generator.infrastructure.bootstrap import build_generate_txt_file

DEFINITIONS_DIR = Path(__file__).parents[2] / "definitions"
PROCESS_DATE = date(2024, 3, 5)


@pytest.fixture
def generate(spark, ingest_events, events_dir, tmp_path):
    (events_dir / "events.jsonl").write_text(as_jsonl(EVENTS), encoding="utf-8")
    ingest_events()
    output = tmp_path / "out"
    use_case = build_generate_txt_file(spark, "spark_catalog", str(output), DEFINITIONS_DIR)
    return use_case.execute, output


def test_fixed_width_broad_has_the_exact_bytes(generate):
    execute, output = generate

    result = execute("broad_fijo", PROCESS_DATE)

    assert result.records == 3
    assert (output / FIXED_RELATIVE_PATH).read_bytes() == FIXED_BYTES


def test_data_lake_broad_has_the_exact_bytes(generate):
    execute, output = generate

    result = execute("broad_datalake", PROCESS_DATE)

    assert result.records == 3
    assert (output / DATALAKE_RELATIVE_PATH).read_bytes() == DATALAKE_BYTES
