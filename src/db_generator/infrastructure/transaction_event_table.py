"""Contrato de ``t11_transaction_event``, común a todas las formas de ingesta.

El esquema del contrato sale de la tabla (una sola fuente de verdad), una transacción con
algún campo nulo se guarda como rechazada con su registro original, y cada ingesta cuenta
lo suyo con el mismo criterio.
"""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from functools import reduce

from pyspark.sql import Column, SparkSession
from pyspark.sql import functions as sf
from pyspark.sql.types import StructType

from db_generator.infrastructure import pipeline_tables

# Columnas que pone la ingesta; el resto de la tabla es el contrato del evento.
_INGESTION_COLUMNS = ("rejected_value", "ingested_at")


@dataclass(frozen=True)
class IngestionResult:
    accepted: int
    rejected: int


class TransactionEventTable:
    def __init__(self, spark: SparkSession, catalog: str) -> None:
        self._spark = spark
        self.name = pipeline_tables.table_name(catalog, pipeline_tables.EVENTS)

    @property
    def contract_schema(self) -> StructType:
        table_schema = self._spark.table(self.name).schema
        return StructType([field for field in table_schema if field.name not in _INGESTION_COLUMNS])

    @staticmethod
    def rows_to_store(contract_columns: Sequence[Column], original: Column) -> list[Column]:
        """Columnas a insertar: el contrato, y ``original`` como rechazo si falta algún campo."""
        has_missing = reduce(Column.__or__, (column.isNull() for column in contract_columns))
        return [
            *contract_columns,
            sf.when(has_missing, original).alias("rejected_value"),
            sf.current_timestamp().alias("ingested_at"),
        ]

    def clock(self) -> datetime:
        """La hora de Spark, la misma con la que se llena ``ingested_at``."""
        return self._spark.sql("SELECT current_timestamp()").first()[0]

    def count_since(self, started_at: datetime) -> IngestionResult:
        counts = (
            self._spark.table(self.name)
            .where(sf.col("ingested_at") >= sf.lit(started_at))
            .agg(
                sf.count_if(sf.col("rejected_value").isNull()).alias("accepted"),
                sf.count_if(sf.col("rejected_value").isNotNull()).alias("rejected"),
            )
            .first()
        )
        return IngestionResult(accepted=counts["accepted"], rejected=counts["rejected"])

    def last_ingested_at(self) -> datetime | None:
        return self._spark.table(self.name).agg(sf.max("ingested_at")).first()[0]

    def unresolved_rejections(self) -> int:
        """Rechazadas cuya transacción no tiene una fila aceptada (o no tiene identificador)."""
        events = self._spark.table(self.name)
        accepted = events.where(sf.col("rejected_value").isNull()).select("transaction_id")
        rejected = events.where(sf.col("rejected_value").isNotNull())
        return rejected.join(accepted, "transaction_id", "left_anti").count()
