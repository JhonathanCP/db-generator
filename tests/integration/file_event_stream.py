"""Doble de prueba del tópico: lee los eventos de archivos JSONL con la misma ingesta en streaming.

Los archivos JSONL ya no son un modo de producción; en las pruebas reemplazan a Kafka.
"""

from pyspark.sql import DataFrame, SparkSession

from db_generator.infrastructure.transaction_event_ingestion import StreamIngestion
from db_generator.infrastructure.transaction_event_table import TransactionEventTable


class FileEventStream:
    def __init__(self, spark: SparkSession, directory: str) -> None:
        self._spark = spark
        self._directory = directory

    def read(self) -> DataFrame:
        return self._spark.readStream.text(self._directory)


def stream_ingestion(spark, catalog, events_dir, checkpoint_dir) -> StreamIngestion:
    return StreamIngestion(
        TransactionEventTable(spark, catalog),
        FileEventStream(spark, str(events_dir)),
        str(checkpoint_dir),
    )
