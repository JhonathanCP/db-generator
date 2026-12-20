"""Ejecuta el notebook real con un dbutils falso para detectar errores de composición."""

import json
import runpy
import sys
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

from fake_dbutils import FakeDbutils
from payment_simulator.domain.errors import ForeignCatalogError
from simulator_samples import PROCESS_DATE

NOTEBOOKS_DIR = Path(__file__).parents[1] / "notebooks"
REPOSITORY_ROOT = Path(__file__).parents[2]


# Se pasa como entorno: el notebook lee config/<entorno>.toml y este archivo usa spark_catalog.
LOCAL_ENVIRONMENT = "../simulator/tests/spark_local"


@pytest.fixture
def run_notebook(spark, monkeypatch):
    # El notebook parte de simulator/notebooks y toma la raíz dos niveles arriba.
    monkeypatch.chdir(NOTEBOOKS_DIR)
    monkeypatch.setattr(sys, "path", list(sys.path))

    def run(**parameters: str) -> FakeDbutils:
        dbutils = FakeDbutils({"environment": LOCAL_ENVIRONMENT} | parameters)
        runpy.run_path(
            str(NOTEBOOKS_DIR / "simulate_payments.py"),
            init_globals={"dbutils": dbutils, "spark": spark},
        )
        return dbutils

    yield run
    for schema in ("cash_collection", "service_catalog"):
        spark.sql(f"DROP SCHEMA IF EXISTS {schema} CASCADE")


def test_it_creates_the_tables_the_companies_and_the_payments(run_notebook, spark):
    dbutils = run_notebook(process_date=PROCESS_DATE.isoformat(), companies="12", payments="80")

    result = json.loads(dbutils.exit_value)
    assert result["process_date"] == PROCESS_DATE.isoformat()
    assert result["source"] == "select"
    assert (result["companies_created"], result["companies"]) == (True, 12)
    assert result["payments"] == 80
    assert set(result["total_amount"]) <= {"PEN", "USD"}
    assert spark.table("service_catalog.t01_company").count() == 12
    assert spark.table("cash_collection.t08_payment").count() == 80
    assert spark.table("cash_collection.t09_payment_transaction").count() == result["transactions"]


def test_running_it_again_keeps_the_companies_and_adds_payments(run_notebook, spark):
    run_notebook(companies="12", payments="20")

    dbutils = run_notebook(companies="30", payments="20")

    result = json.loads(dbutils.exit_value)
    assert (result["companies_created"], result["companies"]) == (False, 12)
    assert spark.table("service_catalog.t01_company").count() == 12
    assert spark.table("cash_collection.t08_payment").count() == 40


def test_it_stops_before_writing_when_the_source_has_real_companies(run_notebook, spark):
    run_notebook(companies="5", payments="5")
    real = spark.table("service_catalog.t01_company").collect()[0].asDict()
    real.update(company_id=999, ruc="20100000001")
    row = tuple(real[field.name] for field in spark.table("service_catalog.t01_company").schema)
    spark.createDataFrame(
        [row], spark.table("service_catalog.t01_company").schema
    ).write.insertInto("service_catalog.t01_company")

    with pytest.raises(ForeignCatalogError, match="origen real"):
        run_notebook(payments="5")

    assert spark.table("cash_collection.t08_payment").count() == 5


def test_a_kafka_source_without_servers_in_the_configuration_fails_clearly(run_notebook):
    with pytest.raises(ValueError, match="bootstrap_servers"):
        run_notebook(source="kafka", companies="5", payments="5")


def test_blank_process_date_means_today_in_lima(run_notebook):
    lima = ZoneInfo("America/Lima")

    before = datetime.now(lima).date()
    dbutils = run_notebook(companies="5", payments="5")
    after = datetime.now(lima).date()

    assert json.loads(dbutils.exit_value)["process_date"] in {
        before.isoformat(),
        after.isoformat(),
    }
