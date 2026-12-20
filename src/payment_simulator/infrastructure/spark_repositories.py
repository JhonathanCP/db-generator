"""Repositorios sobre las tablas ``service_catalog.*`` y ``cash_collection.*``.

Usan Spark Connect (serverless): sin sparkContext, RDD ni _jvm. El esquema de cada escritura
se toma de la tabla destino, así que las columnas se definen solo en los scripts SQL.
"""

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from enum import Enum
from typing import Any

from pyspark.sql import SparkSession

from payment_simulator.domain.company_credit import CompanyCredit
from payment_simulator.domain.payment import Debt, Payment
from payment_simulator.domain.service_catalog import (
    Account,
    Channel,
    Company,
    Service,
    ServiceCatalog,
    ServiceChannel,
    ServiceConfig,
)

_CATALOG_SCHEMA = "service_catalog"
_COLLECTION_SCHEMA = "cash_collection"
_CUSTOMER_NUMBER_DIGITS = 7


@dataclass(frozen=True)
class _Table:
    name: str
    order_by: tuple[str, ...]


_COMPANY = _Table(f"{_CATALOG_SCHEMA}.t01_company", ("company_id",))
_ACCOUNT = _Table(f"{_CATALOG_SCHEMA}.t02_account", ("account_id",))
_SERVICE = _Table(f"{_CATALOG_SCHEMA}.t03_service", ("service_id",))
_CHANNEL = _Table(f"{_CATALOG_SCHEMA}.t04_channel", ("channel_id",))
_SERVICE_CHANNEL = _Table(f"{_CATALOG_SCHEMA}.t05_service_channel", ("service_id", "channel_id"))
_SERVICE_CONFIG = _Table(f"{_CATALOG_SCHEMA}.t06_service_config", ("service_id",))
_DEBT = f"{_COLLECTION_SCHEMA}.t07_debt"
_PAYMENT = f"{_COLLECTION_SCHEMA}.t08_payment"
_TRANSACTION = f"{_COLLECTION_SCHEMA}.t09_payment_transaction"
_CREDIT = f"{_COLLECTION_SCHEMA}.t10_company_credit"


class SparkServiceCatalogRepository:
    def __init__(self, spark: SparkSession, catalog: str) -> None:
        self._spark = spark
        self._catalog = catalog

    def is_empty(self) -> bool:
        self._spark.catalog.setCurrentCatalog(self._catalog)
        return self._spark.table(_COMPANY.name).isEmpty()

    def save(self, catalog: ServiceCatalog) -> None:
        self._spark.catalog.setCurrentCatalog(self._catalog)
        # Las empresas van al final porque is_empty() las consulta, y se sobrescribe: si el
        # guardado se corta a mitad, al reintentar se rehace completo y sin duplicados.
        for table, rows in (
            (_ACCOUNT, catalog.accounts),
            (_SERVICE, catalog.services),
            (_CHANNEL, catalog.channels),
            (_SERVICE_CHANNEL, catalog.service_channels),
            (_SERVICE_CONFIG, catalog.service_configs),
            (_COMPANY, catalog.companies),
        ):
            _insert(self._spark, table.name, _dicts(rows), overwrite=True)

    def load(self) -> ServiceCatalog:
        self._spark.catalog.setCurrentCatalog(self._catalog)
        return ServiceCatalog(
            companies=self._read(_COMPANY, Company),
            accounts=self._read(_ACCOUNT, Account),
            services=self._read(_SERVICE, Service),
            channels=self._read(_CHANNEL, Channel),
            service_channels=self._read(_SERVICE_CHANNEL, ServiceChannel),
            service_configs=self._read(_SERVICE_CONFIG, ServiceConfig),
        )

    def _read[Record](self, table: _Table, record_type: type[Record]) -> tuple[Record, ...]:
        frame = self._spark.table(table.name).drop("updated_at").orderBy(*table.order_by)
        return tuple(record_type(**row.asDict()) for row in frame.collect())


class SparkCollectionRepository:
    def __init__(self, spark: SparkSession, catalog: str) -> None:
        self._spark = spark
        self._catalog = catalog

    def next_customer_number(self) -> int:
        self._spark.catalog.setCurrentCatalog(self._catalog)
        highest = self._spark.sql(
            f"SELECT MAX(CAST(RIGHT(customer_code, {_CUSTOMER_NUMBER_DIGITS}) AS INT)) FROM {_DEBT}"
        ).first()[0]
        return 1 if highest is None else highest + 1

    def save(
        self, debts: Sequence[Debt], payments: Sequence[Payment], credits: Sequence[CompanyCredit]
    ) -> None:
        self._spark.catalog.setCurrentCatalog(self._catalog)
        _insert(self._spark, _DEBT, _dicts(debts))
        _insert(self._spark, _PAYMENT, [_payment_row(payment) for payment in payments])
        _insert(
            self._spark,
            _TRANSACTION,
            _dicts(t for payment in payments for t in payment.transactions),
        )
        _insert(self._spark, _CREDIT, _dicts(credits))


def _payment_row(payment: Payment) -> dict[str, Any]:
    return {
        "payment_id": payment.payment_id,
        "service_id": payment.service_id,
        "channel_id": payment.channel_id,
        "customer_code": payment.customer_code,
        "payment_date": payment.payment_date,
        "payment_time": payment.payment_time,
        "paid_at": payment.paid_at,
        "currency": payment.currency,
        "total_amount": payment.total_amount,
        "transaction_count": payment.transaction_count,
    }


def _insert(
    spark: SparkSession, table: str, rows: Iterable[Mapping[str, Any]], *, overwrite: bool = False
) -> None:
    """Inserta ``rows`` con el esquema de ``table``, que ``insertInto`` exige en el mismo orden."""
    schema = spark.table(table).schema
    updated_at = datetime.now(UTC)
    values = []
    for row in rows:
        by_column = {name: _plain(value) for name, value in row.items()}
        # Solo las tablas del catálogo tienen updated_at; en las demás se ignora.
        by_column["updated_at"] = updated_at
        values.append(tuple(by_column[field.name] for field in schema.fields))
    spark.createDataFrame(values, schema).write.insertInto(table, overwrite=overwrite)


def _dicts(records: Iterable[Any]) -> list[dict[str, Any]]:
    return [asdict(record) for record in records]


def _plain(value: object) -> object:
    return value.value if isinstance(value, Enum) else value
