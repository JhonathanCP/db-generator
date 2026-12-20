"""Ingesta de eventos de transacción desde un tópico de Kafka (JSON, uno por mensaje).

Es un adaptador de entrada hecho solo con Spark Structured Streaming: sin foreachBatch ni
UDF (en serverless las funciones serializadas no encuentran los módulos del repositorio),
ni sparkContext, RDD o _jvm. Cada ejecución procesa lo pendiente y termina; un job continuo
la relanza.
"""

from typing import Protocol

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as sf

from db_generator.infrastructure.transaction_event_table import (
    IngestionResult,
    TransactionEventTable,
)

_EMPTY_MESSAGE = "(mensaje sin valor)"


class EventStream(Protocol):
    def read(self) -> DataFrame:
        """Streaming con una columna ``value``: el evento como texto JSON."""
        ...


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


class StreamIngestion:
    def __init__(
        self, table: TransactionEventTable, stream: EventStream, checkpoint_location: str
    ) -> None:
        self._table = table
        self._stream = stream
        self._checkpoint_location = checkpoint_location

    def run(self) -> IngestionResult:
        started_at = self._table.clock()
        query = (
            self._parsed_events()
            .writeStream.outputMode("append")
            .option("checkpointLocation", self._checkpoint_location)
            .trigger(availableNow=True)
            .toTable(self._table.name)
        )
        query.awaitTermination()
        return self._table.count_since(started_at)

    def _parsed_events(self) -> DataFrame:
        schema = self._table.contract_schema
        event = sf.from_json("value", schema)
        # Un JSON ilegible da un evento nulo, y un campo ausente o ilegible da una columna nula.
        contract_columns = [event[field.name].alias(field.name) for field in schema.fields]
        # Kafka admite mensajes sin valor: sin este texto pasarían por aceptados.
        original = sf.coalesce(sf.col("value"), sf.lit(_EMPTY_MESSAGE))
        return self._stream.read().select(*self._table.rows_to_store(contract_columns, original))
