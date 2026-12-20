"""Registro de lo que cada archivo ya tiene, sobre t11 (lo recibido) y t13 (lo agregado)."""

from datetime import date

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as sf

from db_generator.application.ports import AppendResult, PendingAppend, TransactionWindow
from db_generator.infrastructure import pipeline_tables


def _arrival() -> sf.Column:
    """La llegada en microsegundos, igual que ``ingestion_order`` de la vista."""
    return sf.unix_micros("ingested_at")


class SparkAppendLedger:
    """Todo en enteros: sin textos de marcas de tiempo ni zonas horarias de por medio."""

    def __init__(self, spark: SparkSession, catalog: str) -> None:
        self._spark = spark
        self._events = pipeline_tables.table_name(catalog, pipeline_tables.EVENTS)
        self._appends = pipeline_tables.table_name(catalog, pipeline_tables.APPENDS)

    def pending(self, definition: str) -> list[PendingAppend]:
        appended_until = sf.col("appended_until")
        days = (
            self._accepted_events()
            .join(self._last_append_by_day(definition), "payment_date", "left")
            .groupBy("payment_date", "appended_until", "file_size", "file_records")
            .agg(
                sf.max(_arrival()).alias("received_until"),
                sf.count_distinct(
                    sf.when(_arrival() <= appended_until, sf.col("transaction_id"))
                ).alias("received_records"),
            )
            .select(
                "payment_date",
                "received_until",
                sf.coalesce(appended_until, sf.lit(0)).alias("ingested_after"),
                sf.coalesce("file_size", sf.lit(0)).alias("confirmed_bytes"),
                sf.coalesce("file_records", sf.lit(0)).alias("confirmed_records"),
                (sf.col("received_records") - sf.coalesce("file_records", sf.lit(0))).alias(
                    "skipped_records"
                ),
            )
            .where("received_until > ingested_after OR skipped_records <> 0")
            .orderBy("payment_date")
        )
        return [
            PendingAppend(
                TransactionWindow(row.payment_date, row.ingested_after, row.received_until),
                row.confirmed_bytes,
                row.confirmed_records,
                row.skipped_records,
            )
            for row in days.collect()
        ]

    def whole_day(self, payment_date: date) -> PendingAppend:
        received_until = (
            self._accepted_events()
            .where(sf.col("payment_date") == payment_date)
            .agg(sf.max(_arrival()).alias("received_until"))
            .first()
            .received_until
        )
        return PendingAppend(TransactionWindow(payment_date, 0, received_until or 0), 0)

    def record(self, definition: str, pending: PendingAppend, result: AppendResult) -> None:
        self._spark.sql(
            f"""
            INSERT INTO {self._appends}
            SELECT :definition, :payment_date, :ingested_until, :location, :records,
                   :file_size, :file_records, current_timestamp()
            """,
            args={
                "definition": definition,
                "payment_date": pending.window.payment_date,
                "ingested_until": pending.window.ingested_until,
                "location": result.location,
                "records": result.records,
                "file_size": result.file_size,
                "file_records": pending.confirmed_records + result.records,
            },
        )

    def _accepted_events(self) -> DataFrame:
        return self._spark.table(self._events).where(
            sf.col("rejected_value").isNull() & sf.col("payment_date").isNotNull()
        )

    def _last_append_by_day(self, definition: str) -> DataFrame:
        """El estado de cada día es su última fila: la ventana y el tamaño que dejó esa pasada."""
        return (
            self._spark.table(self._appends)
            .where(sf.col("definition") == definition)
            .groupBy("payment_date")
            .agg(
                sf.max_by("ingested_until", "appended_at").alias("appended_until"),
                sf.max_by("file_size", "appended_at").alias("file_size"),
                sf.max_by("file_records", "appended_at").alias("file_records"),
            )
        )
