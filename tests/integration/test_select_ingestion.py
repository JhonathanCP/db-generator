"""Ingesta por consulta cíclica contra tablas de origen locales.

El catálogo de t11 distinto del de la consulta (como en Azure, con SQL Server por Lakehouse
Federation) no se puede probar en Spark local: aquí ambos son spark_catalog. El código usa
nombres de tres niveles para t11 y fija el catálogo de la consulta antes de ejecutarla.
"""

import json
import shutil
from datetime import date, timedelta
from pathlib import Path
from urllib.parse import urlparse

import pytest
from broad_data import PAYMENT_ONE_FIRST, as_jsonl
from file_event_stream import stream_ingestion
from source_payments import add_catalog, add_credit, add_payment

from db_generator.domain.errors import InvalidDefinitionError
from db_generator.infrastructure.pipeline_settings import SelectSettings
from db_generator.infrastructure.select_ingestion import SelectIngestion
from db_generator.infrastructure.transaction_event_table import (
    IngestionResult,
    TransactionEventTable,
)

QUERY = (Path(__file__).parents[2] / "config" / "select_new_transactions.sql").read_text(
    encoding="utf-8"
)
TODAY = date.today()
SETTINGS = SelectSettings(
    catalog="spark_catalog", start_date=TODAY - timedelta(days=10), lookback_days=3
)


@pytest.fixture
def tables(spark, source_tables, pipeline_tables):
    add_catalog(spark)


@pytest.fixture
def select_ingestion(spark, tables):
    def build(query=QUERY):
        return SelectIngestion(
            spark, TransactionEventTable(spark, "spark_catalog"), SETTINGS, query
        )

    return build


def pay(spark, payment_id, payment_date, amounts, credited=True):
    add_payment(spark, payment_id, payment_date, amounts)
    if credited:
        add_credit(spark, payment_id, payment_date)


def stored_ids(spark):
    rows = spark.table("broads.t11_transaction_event").collect()
    return sorted((row.transaction_id, row.rejected_value is None) for row in rows)


def test_first_run_brings_everything_since_the_start_date_and_the_second_brings_nothing(
    spark, select_ingestion
):
    pay(spark, "P1", TODAY - timedelta(days=2), ["100.50", "200.00"])
    pay(spark, "P2", TODAY, ["50.00"])
    pay(spark, "OLD", SETTINGS.start_date - timedelta(days=1), ["10.00"])
    ingestion = select_ingestion()

    first = ingestion.run()
    second = ingestion.run()

    assert first == IngestionResult(accepted=3, rejected=0)
    assert second == IngestionResult(accepted=0, rejected=0)
    assert stored_ids(spark) == [("T-P1-1", True), ("T-P1-2", True), ("T-P2-1", True)]


def test_values_follow_the_contract_types(spark, select_ingestion):
    pay(spark, "P1", TODAY, ["100.50"])

    select_ingestion().run()

    row = spark.table("broads.t11_transaction_event").first()
    assert (row.company_ruc, row.company_name) == ("20123456789", "Distribuidora Ñandú Perú S.A.C.")
    assert str(row.transaction_amount) == "100.50"
    assert str(row.net_amount) == "99.50"
    assert row.payment_amount == row.transaction_amount
    assert (row.channel_code, row.credit_mode, row.credit_time) == (
        "BANCA_MOVIL",
        "BACKGROUND",
        "150000",
    )


def test_a_new_payment_enters_in_the_next_run(spark, select_ingestion):
    pay(spark, "P1", TODAY, ["10.00"])
    ingestion = select_ingestion()
    ingestion.run()
    pay(spark, "P2", TODAY, ["20.00", "30.00"])

    assert ingestion.run() == IngestionResult(accepted=2, rejected=0)


def test_a_late_payment_inside_the_window_enters(spark, select_ingestion):
    pay(spark, "P1", TODAY, ["10.00"])
    ingestion = select_ingestion()
    ingestion.run()
    pay(spark, "LATE", TODAY - timedelta(days=2), ["20.00"])

    assert ingestion.run() == IngestionResult(accepted=1, rejected=0)


def test_a_payment_older_than_the_window_is_not_brought(spark, select_ingestion):
    pay(spark, "P1", TODAY, ["10.00"])
    ingestion = select_ingestion()
    ingestion.run()
    pay(spark, "TOO_LATE", TODAY - timedelta(days=5), ["20.00"])

    assert ingestion.run() == IngestionResult(accepted=0, rejected=0)


def test_a_transaction_without_credit_is_rejected_once_and_enters_when_the_credit_appears(
    spark, select_ingestion
):
    pay(spark, "P1", TODAY, ["10.00"], credited=False)
    ingestion = select_ingestion()
    table = TransactionEventTable(spark, "spark_catalog")

    first = ingestion.run()
    second = ingestion.run()

    assert first == IngestionResult(accepted=0, rejected=1)
    assert second == IngestionResult(accepted=0, rejected=0)
    assert table.unresolved_rejections() == 1
    rejected = json.loads(spark.table(table.name).first().rejected_value)
    assert rejected["transaction_id"] == "T-P1-1"
    assert rejected["credit_mode"] is None

    add_credit(spark, "P1", TODAY)
    third = ingestion.run()

    assert third == IngestionResult(accepted=1, rejected=0)
    assert stored_ids(spark) == [("T-P1-1", False), ("T-P1-1", True)]
    assert table.unresolved_rejections() == 0


def test_a_payment_with_a_wrong_future_date_does_not_hide_the_next_ones(spark, select_ingestion):
    pay(spark, "FUTURE", TODAY + timedelta(days=30), ["10.00"])
    ingestion = select_ingestion()
    ingestion.run()
    pay(spark, "P2", TODAY, ["20.00"])

    assert ingestion.run() == IngestionResult(accepted=1, rejected=0)


def test_a_query_missing_a_contract_column_names_it(select_ingestion):
    query = QUERY.replace("t.commission_amount,", "", 1)

    with pytest.raises(InvalidDefinitionError, match="faltan commission_amount"):
        select_ingestion(query).run()


def test_a_query_with_extra_columns_names_them(select_ingestion):
    query = QUERY.replace("SELECT\n", "SELECT\n  t.debt_id,\n", 1)

    with pytest.raises(InvalidDefinitionError, match="sobran o se repiten debt_id"):
        select_ingestion(query).run()


def _drop_streaming_metadata(spark, table):
    """El sink de streaming en parquet deja ``_spark_metadata``: desde entonces Spark solo lee
    los archivos que ese registro lista y los insert posteriores quedarían ocultos. En Delta
    no pasa; aquí se borra el registro para poder mezclar ambas ingestas en una misma tabla."""
    rows = spark.sql(f"DESCRIBE TABLE EXTENDED {table}").collect()
    location = next(row.data_type for row in rows if row.col_name == "Location")
    shutil.rmtree(Path(urlparse(location).path) / "_spark_metadata")
    spark.catalog.refreshTable(table)


def test_what_the_topic_ingested_is_not_brought_again_by_the_select(
    spark, select_ingestion, events_dir, tmp_path
):
    # La transacción T-P1-1 ya llegó por el tópico (aquí, archivos que hacen de tópico).
    event = {**PAYMENT_ONE_FIRST, "transaction_id": "T-P1-1"}
    (events_dir / "a.jsonl").write_text(as_jsonl([event]), encoding="utf-8")
    streaming = stream_ingestion(spark, "spark_catalog", events_dir, tmp_path / "checkpoints")
    assert streaming.run() == IngestionResult(accepted=1, rejected=0)
    _drop_streaming_metadata(spark, "broads.t11_transaction_event")
    pay(spark, "P1", TODAY, ["10.00"])
    pay(spark, "P2", TODAY, ["20.00"])

    result = select_ingestion().run()

    assert result == IngestionResult(accepted=1, rejected=0)
    assert stored_ids(spark) == [("T-P1-1", True), ("T-P2-1", True)]
