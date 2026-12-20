"""Repositorios y simulación completa sobre Spark local con las tablas reales de sql/source."""

from dataclasses import fields
from datetime import UTC, datetime
from pathlib import Path

import pytest

from payment_simulator.application.create_service_catalog import CreateServiceCatalog
from payment_simulator.application.service_catalog_generator import ServiceCatalogGenerator
from payment_simulator.application.simulate_payments import SimulatePayments
from payment_simulator.domain.transaction_event import TransactionEvent
from payment_simulator.infrastructure.spark_repositories import (
    SparkCollectionRepository,
    SparkServiceCatalogRepository,
)
from simulator_samples import KEY, PROCESS_DATE, SALT, generated_catalog

CATALOG = "spark_catalog"
SELECT_NEW_TRANSACTIONS = Path(__file__).parents[2] / "config" / "select_new_transactions.sql"


class RecordingPublisher:
    def __init__(self):
        self.events = []

    def publish(self, events):
        self.events += events


@pytest.fixture
def repositories(spark, source_tables):
    return SparkServiceCatalogRepository(spark, CATALOG), SparkCollectionRepository(spark, CATALOG)


def scalar(spark, query):
    return spark.sql(query).first()[0]


def switch_off(spark, table, column):
    """Pone ``column`` en false en todas las filas, como haría un UPDATE del usuario."""
    frame = spark.table(table)
    rows = [
        tuple(False if field.name == column else row[field.name] for field in frame.schema.fields)
        for row in frame.collect()
    ]
    spark.createDataFrame(rows, frame.schema).write.mode("overwrite").insertInto(table)


def test_saving_and_loading_the_catalog_returns_the_same_catalog(repositories):
    catalogs, _ = repositories
    catalog = generated_catalog(25)

    assert catalogs.is_empty()
    catalogs.save(catalog)

    assert not catalogs.is_empty()
    assert catalogs.load() == catalog


def test_a_switch_changed_with_sql_is_respected_after_loading(spark, repositories):
    catalogs, _ = repositories
    catalogs.save(generated_catalog(10))
    switch_off(spark, "service_catalog.t05_service_channel", "enabled")

    assert catalogs.load().payable_services() == ()


def test_the_first_customer_number_is_one_and_then_follows_the_highest_used(repositories):
    catalogs, collections = repositories
    catalogs.save(generated_catalog(10))
    assert collections.next_customer_number() == 1

    SimulatePayments(catalogs, collections, RecordingPublisher()).execute(PROCESS_DATE, 20, 1)

    assert collections.next_customer_number() == 20 + 3 + 1


def test_a_full_simulation_balances_payments_transactions_and_credits(spark, repositories):
    catalogs, collections = repositories
    catalogs.save(generated_catalog(30))
    publisher = RecordingPublisher()

    result = SimulatePayments(catalogs, collections, publisher).execute(PROCESS_DATE, 300, 2026)

    assert (
        scalar(spark, "SELECT count(*) FROM cash_collection.t08_payment") == result.payments == 300
    )
    assert scalar(spark, "SELECT count(*) FROM cash_collection.t09_payment_transaction") == len(
        publisher.events
    )
    assert result.transactions == len(publisher.events)
    # t08 contra t09: el total de cada pago es la suma de sus transacciones.
    assert (
        scalar(
            spark,
            """SELECT count(*) FROM cash_collection.t08_payment p JOIN (
                 SELECT payment_id, sum(amount) AS total, count(*) AS n
                 FROM cash_collection.t09_payment_transaction GROUP BY payment_id) t
               ON p.payment_id = t.payment_id
               WHERE p.total_amount <> t.total OR p.transaction_count <> t.n""",
        )
        == 0
    )
    # t09: neto más comisión es el monto, y todo lo cobrado está en un abono que existe.
    assert (
        scalar(
            spark,
            "SELECT count(*) FROM cash_collection.t09_payment_transaction "
            "WHERE net_amount + commission_amount <> amount",
        )
        == 0
    )
    assert (
        scalar(
            spark,
            """SELECT count(*) FROM cash_collection.t09_payment_transaction t
               LEFT JOIN cash_collection.t10_company_credit c ON t.credit_id = c.credit_id
               WHERE c.credit_id IS NULL""",
        )
        == 0
    )
    # t10 contra t09: cada abono suma lo que liquida.
    assert (
        scalar(
            spark,
            """SELECT count(*) FROM cash_collection.t10_company_credit c JOIN (
                 SELECT credit_id, sum(amount) AS gross, sum(commission_amount) AS commission,
                        sum(net_amount) AS net, count(*) AS n
                 FROM cash_collection.t09_payment_transaction GROUP BY credit_id) t
               ON c.credit_id = t.credit_id
               WHERE c.gross_amount <> t.gross OR c.commission_amount <> t.commission
                  OR c.net_amount <> t.net OR c.transaction_count <> t.n""",
        )
        == 0
    )
    assert scalar(
        spark, "SELECT count(*) FROM cash_collection.t10_company_credit WHERE status = 'CREDITED'"
    ) == scalar(
        spark,
        "SELECT count(*) FROM cash_collection.t10_company_credit WHERE credit_mode = 'ONLINE'",
    )
    # t07: las deudas pagadas apuntan a un pago y las pendientes no.
    assert (
        scalar(
            spark,
            "SELECT count(*) FROM cash_collection.t07_debt "
            "WHERE status = 'PAID' AND payment_id IS NULL",
        )
        == 0
    )
    assert (
        scalar(
            spark,
            "SELECT count(*) FROM cash_collection.t07_debt "
            "WHERE status = 'PENDING' AND payment_id IS NOT NULL",
        )
        == 0
    )
    assert (
        scalar(spark, "SELECT count(*) FROM cash_collection.t07_debt WHERE status = 'PAID'")
        == result.transactions
    )


def test_the_stored_amounts_match_the_result_per_currency(spark, repositories):
    catalogs, collections = repositories
    catalogs.save(generated_catalog(30))

    result = SimulatePayments(catalogs, collections, RecordingPublisher()).execute(
        PROCESS_DATE, 200, 2026
    )

    rows = spark.sql(
        "SELECT currency, sum(total_amount) AS total "
        "FROM cash_collection.t08_payment GROUP BY currency"
    ).collect()
    assert {row.currency: row.total for row in rows} == result.total_amount


def test_two_runs_on_the_same_day_do_not_repeat_identifiers(spark, repositories):
    catalogs, collections = repositories
    catalogs.save(generated_catalog(30))
    simulate = SimulatePayments(catalogs, collections, RecordingPublisher())

    simulate.execute(PROCESS_DATE, 100, 2026)
    simulate.execute(PROCESS_DATE, 100, 2026)

    for table, column in (
        ("t07_debt", "debt_id"),
        ("t08_payment", "payment_id"),
        ("t09_payment_transaction", "transaction_id"),
        ("t10_company_credit", "credit_id"),
    ):
        total = scalar(spark, f"SELECT count({column}) FROM cash_collection.{table}")
        distinct = scalar(spark, f"SELECT count(DISTINCT {column}) FROM cash_collection.{table}")
        assert total == distinct > 0, table
    assert scalar(spark, "SELECT count(*) FROM cash_collection.t08_payment") == 200


def test_payments_are_stored_with_lima_date_and_time(spark, repositories):
    catalogs, collections = repositories
    catalogs.save(generated_catalog(10))
    SimulatePayments(catalogs, collections, RecordingPublisher()).execute(PROCESS_DATE, 50, 2026)

    rows = spark.sql("SELECT payment_date, payment_time FROM cash_collection.t08_payment").collect()

    assert {row.payment_date for row in rows} == {PROCESS_DATE}
    assert all("060000" <= row.payment_time <= "235959" for row in rows)


def test_the_event_fields_match_the_columns_of_the_event_table_in_name_and_order(
    spark, pipeline_tables
):
    columns = spark.table("broads.t11_transaction_event").columns

    assert [field.name for field in fields(TransactionEvent)] == columns[:-2]
    assert columns[-2:] == ["rejected_value", "ingested_at"]


def test_create_service_catalog_does_not_touch_an_existing_catalog(spark, repositories):
    catalogs, _ = repositories
    use_case = CreateServiceCatalog(catalogs, ServiceCatalogGenerator(SALT, KEY))

    first = use_case.execute(companies=8, seed=1)
    switch_off(spark, "service_catalog.t01_company", "active")
    second = use_case.execute(companies=20, seed=1)

    assert (first.created, first.companies) == (True, 8)
    assert (second.created, second.companies) == (False, 8)
    assert scalar(spark, "SELECT count(*) FROM service_catalog.t01_company WHERE active") == 0


def test_the_select_query_returns_exactly_the_events_that_kafka_would_carry(spark, repositories):
    catalogs, collections = repositories
    catalogs.save(generated_catalog(30))
    publisher = RecordingPublisher()
    SimulatePayments(catalogs, collections, publisher).execute(PROCESS_DATE, 200, 2026)

    rows = spark.sql(
        SELECT_NEW_TRANSACTIONS.read_text(encoding="utf-8"), args={"since_date": PROCESS_DATE}
    ).collect()

    selected = {row["transaction_id"]: row.asDict() for row in rows}
    published = {event.transaction_id: event for event in publisher.events}
    assert len(rows) == len(selected) == len(published) > 0
    assert selected.keys() == published.keys()
    assert list(rows[0].asDict()) == [field.name for field in fields(TransactionEvent)]
    for transaction_id, event in published.items():
        for field in fields(TransactionEvent):
            assert_same_value(
                field.name, selected[transaction_id][field.name], getattr(event, field.name)
            )


def assert_same_value(name, from_select, from_event):
    if isinstance(from_event, datetime):
        # Spark devuelve el instante sin zona, en la hora local de la sesión.
        from_select = from_select.astimezone(UTC)
        from_event = from_event.astimezone(UTC)
    assert from_select == from_event, name
    assert type(from_select) is type(from_event), name
