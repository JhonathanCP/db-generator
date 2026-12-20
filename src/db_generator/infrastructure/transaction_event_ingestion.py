"""Ingesta de eventos de transacción (JSON, uno por mensaje) a ``t11_transaction_event``.

Es un adaptador de entrada hecho solo con Spark Structured Streaming: sin foreachBatch ni
UDF (en serverless las funciones serializadas no encuentran los módulos del repositorio),
ni sparkContext, RDD o _jvm.
"""

from dataclasses import dataclass
from functools import reduce

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as sf
from pyspark.sql.types import StructType

EVENT_TABLE = "cash_collection.t11_transaction_event"
# Columnas que pone la ingesta; el resto de la tabla es el contrato del evento.
_INGESTION_COLUMNS = ("rejected_value", "ingested_at")
_EMPTY_MESSAGE = "(mensaje sin valor)"


@dataclass(frozen=True)
class IngestionResult:
    accepted: int
    rejected: int


class FileEventStream:
    """Archivos JSONL en una carpeta: una línea, un evento."""

    def __init__(self, spark: SparkSession, directory: str) -> None:
        self._spark = spark
        self._directory = directory

    def read(self) -> DataFrame:
        return self._spark.readStream.text(self._directory)


class KafkaEventStream:
    """Tópico de Kafka: el valor del mensaje es el evento."""

    def __init__(self, spark: SparkSession, bootstrap_servers: str, topic: str) -> None:
        self._spark = spark
        self._bootstrap_servers = bootstrap_servers
        self._topic = topic

    def read(self) -> DataFrame:
        return (
            self._spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", self._bootstrap_servers)
            .option("subscribe", self._topic)
            .option("startingOffsets", "earliest")
            .load()
            .selectExpr("cast(value AS STRING) AS value")
        )


class TransactionEventIngestion:
    def __init__(
        self,
        spark: SparkSession,
        catalog: str,
        stream: FileEventStream | KafkaEventStream,
        checkpoint_location: str,
    ) -> None:
        self._spark = spark
        self._table = f"`{catalog}`.{EVENT_TABLE}"
        self._stream = stream
        self._checkpoint_location = checkpoint_location

    def run(self, processing_interval: str | None = None) -> IngestionResult:
        """Sin intervalo procesa lo pendiente y termina; con intervalo queda en ejecución."""
        started_at = self._spark.sql("SELECT current_timestamp()").first()[0]
        query = (
            self._parsed_events()
            .writeStream.outputMode("append")
            .option("checkpointLocation", self._checkpoint_location)
            .trigger(**self._trigger(processing_interval))
            .toTable(self._table)
        )
        query.awaitTermination()
        return self._count_ingested_since(started_at)

    @staticmethod
    def _trigger(processing_interval: str | None) -> dict[str, object]:
        if processing_interval:
            return {"processingTime": processing_interval}
        return {"availableNow": True}

    def _parsed_events(self) -> DataFrame:
        table_schema = self._spark.table(self._table).schema
        # El esquema del JSON sale de la tabla: una sola fuente de verdad del contrato.
        event_schema = StructType(
            [field for field in table_schema if field.name not in _INGESTION_COLUMNS]
        )
        raw = self._stream.read()
        event = sf.from_json("value", event_schema)
        # Un JSON ilegible da un evento nulo, y un campo ausente o ilegible da una columna nula.
        has_missing = reduce(
            Column.__or__, (event[field.name].isNull() for field in event_schema.fields)
        )
        columns = [event[field.name].alias(field.name) for field in event_schema.fields]
        return raw.select(
            *columns,
            # Kafka admite mensajes sin valor: sin este texto pasarían por aceptados.
            sf.when(has_missing, sf.coalesce("value", sf.lit(_EMPTY_MESSAGE))).alias(
                "rejected_value"
            ),
            sf.current_timestamp().alias("ingested_at"),
        )

    def _count_ingested_since(self, started_at: object) -> IngestionResult:
        counts = (
            self._spark.table(self._table)
            .where(sf.col("ingested_at") >= sf.lit(started_at))
            .agg(
                sf.count_if(sf.col("rejected_value").isNull()).alias("accepted"),
                sf.count_if(sf.col("rejected_value").isNotNull()).alias("rejected"),
            )
            .first()
        )
        return IngestionResult(accepted=counts["accepted"], rejected=counts["rejected"])
