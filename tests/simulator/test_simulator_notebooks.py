"""Ejecuta los notebooks reales con un dbutils falso para detectar errores de composición."""

import json
import runpy
import sys
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest
from simulator_samples import PROCESS_DATE

from fake_dbutils import FakeDbutils, SparkWithoutVolumes

NOTEBOOKS_DIR = Path(__file__).parents[2] / "notebooks"
CATALOG = "spark_catalog"


@pytest.fixture
def run_notebook(spark, monkeypatch):
    # El notebook añade <raíz>/src a sys.path y se ejecuta con su carpeta como directorio actual.
    monkeypatch.chdir(NOTEBOOKS_DIR)
    monkeypatch.setattr(sys, "path", list(sys.path))
    wrapped = SparkWithoutVolumes(spark)

    def run(name: str, dbutils: FakeDbutils) -> SparkWithoutVolumes:
        runpy.run_path(
            str(NOTEBOOKS_DIR / f"{name}.py"), init_globals={"dbutils": dbutils, "spark": wrapped}
        )
        return wrapped

    yield run
    for schema in ("cash_collection", "service_catalog"):
        spark.sql(f"DROP SCHEMA IF EXISTS {schema} CASCADE")


def test_setup_creates_the_tables_the_volume_and_the_catalog(run_notebook, spark):
    dbutils = FakeDbutils({"catalog": CATALOG, "companies": "12"})

    wrapped = run_notebook("setup_scenario", dbutils)

    assert json.loads(dbutils.exit_value) == {"created": True, "companies": 12}
    assert wrapped.volume_statements == [
        f"CREATE VOLUME IF NOT EXISTS {CATALOG}.cash_collection.files"
    ]
    assert spark.table("service_catalog.t01_company").count() == 12
    assert spark.table("cash_collection.t11_transaction_event").count() == 0


def test_running_setup_again_keeps_the_existing_catalog(run_notebook, spark):
    run_notebook("setup_scenario", FakeDbutils({"catalog": CATALOG, "companies": "12"}))
    dbutils = FakeDbutils({"catalog": CATALOG, "companies": "30"})

    run_notebook("setup_scenario", dbutils)

    assert json.loads(dbutils.exit_value) == {"created": False, "companies": 12}
    assert spark.table("service_catalog.t01_company").count() == 12


def test_simulate_payments_stores_them_and_publishes_files(run_notebook, spark, tmp_path):
    run_notebook("setup_scenario", FakeDbutils({"catalog": CATALOG, "companies": "20"}))
    events_path = tmp_path / "events"
    dbutils = FakeDbutils(
        {
            "catalog": CATALOG,
            "process_date": PROCESS_DATE.isoformat(),
            "payments": "80",
            "events_path": str(events_path),
        }
    )

    run_notebook("simulate_payments", dbutils)

    result = json.loads(dbutils.exit_value)
    assert result["process_date"] == PROCESS_DATE.isoformat()
    assert result["payments"] == 80
    assert set(result["total_amount"]) <= {"PEN", "USD"}
    assert all(total.count(".") == 1 for total in result["total_amount"].values())
    (file,) = events_path.iterdir()
    lines = file.read_text(encoding="utf-8").splitlines()
    assert len(lines) == result["transactions"]
    assert spark.table("cash_collection.t08_payment").count() == 80
    assert spark.table("cash_collection.t09_payment_transaction").count() == len(lines)


def test_blank_process_date_means_today_in_lima(run_notebook, tmp_path):
    run_notebook("setup_scenario", FakeDbutils({"catalog": CATALOG, "companies": "10"}))
    dbutils = FakeDbutils({"catalog": CATALOG, "payments": "5", "events_path": str(tmp_path)})
    lima = ZoneInfo("America/Lima")

    before = datetime.now(lima).date()
    run_notebook("simulate_payments", dbutils)
    after = datetime.now(lima).date()

    assert json.loads(dbutils.exit_value)["process_date"] in {before.isoformat(), after.isoformat()}
