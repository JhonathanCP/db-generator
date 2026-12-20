"""Libro de generaciones sobre ``t12_broad_generation``."""

from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql import functions as sf

from db_generator.application.generation_result import GenerationResult
from db_generator.application.ports import PendingDay
from db_generator.infrastructure import pipeline_tables

# El instante viaja como texto y se convierte en Spark, con la zona horaria de la sesión en
# ambos sentidos: así no pasa por la conversión de zona del cliente y no pierde microsegundos.
_TIMESTAMP_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSSSSS"


class SparkGenerationLedger:
    def __init__(self, spark: SparkSession, catalog: str) -> None:
        self._spark = spark
        self._events = pipeline_tables.table_name(catalog, pipeline_tables.EVENTS)
        self._generations = pipeline_tables.table_name(catalog, pipeline_tables.GENERATIONS)

    def pending_days(self, definition: str) -> list[PendingDay]:
        received = (
            self._spark.table(self._events)
            .where(sf.col("rejected_value").isNull() & sf.col("payment_date").isNotNull())
            .groupBy("payment_date")
            .agg(sf.max("ingested_at").alias("ingested_until"))
        )
        generated = (
            self._spark.table(self._generations)
            .where(sf.col("definition") == definition)
            .groupBy("payment_date")
            .agg(sf.max("ingested_until").alias("generated_until"))
        )
        pending = (
            received.join(generated, "payment_date", "left")
            .where(
                sf.col("generated_until").isNull()
                | (sf.col("ingested_until") > sf.col("generated_until"))
            )
            .select(
                "payment_date",
                sf.date_format("ingested_until", _TIMESTAMP_FORMAT).alias("ingested_until"),
            )
            .orderBy("payment_date")
        )
        return [
            PendingDay(row.payment_date, datetime.fromisoformat(row.ingested_until))
            for row in pending.collect()
        ]

    def record(self, definition: str, day: PendingDay, result: GenerationResult) -> None:
        self._spark.sql(
            f"""
            INSERT INTO {self._generations}
            SELECT :definition, :payment_date,
                   to_timestamp(:ingested_until, "{_TIMESTAMP_FORMAT}"),
                   :location, :records, current_timestamp()
            """,
            args={
                "definition": definition,
                "payment_date": day.payment_date,
                "ingested_until": day.ingested_until.isoformat(timespec="microseconds"),
                "location": result.location,
                "records": result.records,
            },
        )
