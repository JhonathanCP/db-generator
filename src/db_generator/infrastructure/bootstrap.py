"""Raíz de composición: único lugar que conoce las implementaciones concretas."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

from db_generator.application.generate_txt_file import GenerateTxtFile
from db_generator.application.ports import TxtStorage
from db_generator.infrastructure.spark_record_source import SparkRecordSource
from db_generator.infrastructure.toml_definitions import TomlDefinitionRepository
from db_generator.infrastructure.transaction_event_ingestion import (
    FileEventStream,
    KafkaEventStream,
    TransactionEventIngestion,
)
from db_generator.infrastructure.txt_storage import BlobTxtStorage, VolumeTxtStorage

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

_BLOB_URL_SCHEME = "https://"


def build_generate_txt_file(
    spark: SparkSession,
    catalog: str,
    destination: str,
    definitions_dir: Path,
    blob_credential: str | None = None,
) -> GenerateTxtFile:
    return GenerateTxtFile(
        definitions=TomlDefinitionRepository(definitions_dir),
        source=SparkRecordSource(spark, catalog),
        storage=_build_storage(destination, blob_credential),
    )


def _build_storage(destination: str, blob_credential: str | None) -> TxtStorage:
    if not destination.startswith(_BLOB_URL_SCHEME):
        return VolumeTxtStorage(Path(destination))
    if blob_credential is None:
        raise ValueError("El destino es un contenedor de blob y falta la credencial.")
    # Import perezoso: azure-storage-blob solo se necesita con destino blob.
    from azure.storage.blob import ContainerClient

    container = ContainerClient.from_container_url(destination, credential=blob_credential)
    return BlobTxtStorage(container)


def build_event_ingestion(
    spark: SparkSession,
    catalog: str,
    events_path: str,
    checkpoint_path: str,
    kafka_bootstrap_servers: str,
    topic: str,
) -> TransactionEventIngestion:
    """Con servidores de Kafka lee del tópico; si no, de archivos JSONL en ``events_path``."""
    if kafka_bootstrap_servers:
        stream = KafkaEventStream(spark, kafka_bootstrap_servers, topic)
        origin = "kafka"
    else:
        stream = FileEventStream(spark, events_path)
        origin = "files"
    # Cada origen lleva su propio checkpoint: no se pueden mezclar los offsets.
    checkpoint_location = f"{checkpoint_path.rstrip('/')}/{origin}"
    return TransactionEventIngestion(spark, catalog, stream, checkpoint_location)
