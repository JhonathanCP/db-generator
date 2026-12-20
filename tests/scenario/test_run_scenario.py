"""Escenario completo con los notebooks reales: de las empresas a los dos broads."""

import json
import runpy
import sys
from decimal import Decimal
from pathlib import Path

import pytest

from fake_dbutils import FakeDbutils, SparkWithoutVolumes

NOTEBOOKS_DIR = Path(__file__).parents[2] / "notebooks"
CATALOG = "spark_catalog"
VOLUME = f"/Volumes/{CATALOG}/cash_collection/files"
PROCESS_DATE = "2026-12-20"
FIXED_BROAD = "broads/fijo/2026/12/20/BROAD_20261220.txt"
DATALAKE_BROAD = "broads/datalake/broad_transaction/payment_date=2026-12-20/broad_20261220.txt"


@pytest.fixture
def run_scenario(spark, monkeypatch, tmp_path):
    monkeypatch.chdir(NOTEBOOKS_DIR)
    monkeypatch.setattr(sys, "path", list(sys.path))
    wrapped = SparkWithoutVolumes(spark)

    def run_notebook(name: str, timeout_seconds: int, parameters: dict[str, str]) -> str:
        # El volumen de Databricks es aquí una carpeta temporal.
        local = {key: value.replace(VOLUME, str(tmp_path)) for key, value in parameters.items()}
        dbutils = FakeDbutils(local)
        dbutils.notebook.run = run_notebook
        runpy.run_path(
            str(NOTEBOOKS_DIR / f"{name}.py"), init_globals={"dbutils": dbutils, "spark": wrapped}
        )
        return dbutils.exit_value

    def run(**parameters: str) -> dict:
        defaults = {"catalog": CATALOG, "process_date": PROCESS_DATE, "companies": "30"}
        return json.loads(run_notebook("run_scenario", 0, defaults | parameters))

    yield run
    for schema in ("cash_collection", "service_catalog"):
        spark.sql(f"DROP SCHEMA IF EXISTS {schema} CASCADE")


def fixed_rows(folder: Path) -> list[dict[str, object]]:
    lines = (folder / FIXED_BROAD).read_bytes().decode("cp1252").split("\r\n")[:-1]
    assert {len(line) for line in lines} == {408}
    # Posiciones tomadas de definitions/broad_fijo.toml.
    return [
        {
            "transaction_id": line[30:48],
            "channel": line[259:275].rstrip(),
            "currency": line[321:324],
            "amount": Decimal(line[324:339]).scaleb(-2),
        }
        for line in lines
    ]


def datalake_rows(folder: Path) -> list[dict[str, object]]:
    lines = (folder / DATALAKE_BROAD).read_text(encoding="utf-8").splitlines()
    rows = [line.split("|") for line in lines]
    assert {len(row) for row in rows} == {26}
    return [
        {
            "transaction_id": row[3],
            "channel": row[13],
            "currency": row[18],
            "amount": Decimal(row[19]),
        }
        for row in rows
    ]


def stored_transactions(spark) -> list[dict[str, object]]:
    rows = spark.sql(
        """
        SELECT t.transaction_id, c.channel_code AS channel, p.currency, t.amount
        FROM cash_collection.t09_payment_transaction t
        JOIN cash_collection.t08_payment p ON p.payment_id = t.payment_id
        JOIN service_catalog.t04_channel c ON c.channel_id = p.channel_id
        ORDER BY t.transaction_id
        """
    ).collect()
    return [row.asDict() for row in rows]


def test_both_broads_match_every_stored_transaction(run_scenario, spark, tmp_path):
    result = run_scenario(payments="120")

    stored = stored_transactions(spark)
    assert len(stored) == result["simulation"]["transactions"] > 120
    assert result["ingestion"] == {"accepted": len(stored), "rejected": 0}
    assert fixed_rows(tmp_path) == stored
    assert datalake_rows(tmp_path) == stored


def test_a_second_run_adds_payments_and_rebuilds_complete_broads(run_scenario, spark, tmp_path):
    first = run_scenario(payments="40")
    second = run_scenario(payments="40")

    stored = stored_transactions(spark)
    added = first["simulation"]["transactions"] + second["simulation"]["transactions"]
    assert second["setup"]["created"] is False
    assert len(stored) == added
    assert fixed_rows(tmp_path) == stored
    assert datalake_rows(tmp_path) == stored


def test_a_channel_switched_off_receives_no_more_payments(run_scenario, spark, tmp_path):
    run_scenario(payments="60")
    yape_before = [row for row in datalake_rows(tmp_path) if row["channel"] == "YAPE"]
    assert yape_before

    # Spark local no admite UPDATE: se reescribe la tabla con Yape apagado.
    links = spark.sql(
        """
        SELECT service_id, channel_id, enabled AND channel_id <> 1 AS enabled, updated_at
        FROM service_catalog.t05_service_channel
        """
    ).collect()
    table = spark.table("service_catalog.t05_service_channel")
    spark.createDataFrame(links, table.schema).write.insertInto(
        "service_catalog.t05_service_channel", overwrite=True
    )
    run_scenario(payments="60")

    assert [row for row in datalake_rows(tmp_path) if row["channel"] == "YAPE"] == yape_before
