"""Raíz de composición: único lugar que conoce las implementaciones concretas."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

from db_generator.application.ports import TxtStorage
from db_generator.application.rebuild_broad import RebuildBroad
from db_generator.application.write_pending_broads import WritePendingBroads
from db_generator.application.write_transactions import WriteTransactions
from db_generator.domain.errors import InvalidDefinitionError
from db_generator.infrastructure.engines import build_engine
from db_generator.infrastructure.pipeline_settings import (
    PaymentSource,
    PipelineSettings,
    read_pipeline_settings,
)
from db_generator.infrastructure.rejection_review import RejectionReview
from db_generator.infrastructure.review_marks import ReviewMarks
from db_generator.infrastructure.select_ingestion import SelectIngestion
from db_generator.infrastructure.spark_delivery_ledger import SparkDeliveryLedger
from db_generator.infrastructure.sql_script import run_sql_script
from db_generator.infrastructure.toml_definitions import TomlDefinitionRepository
from db_generator.infrastructure.transaction_event_ingestion import (
    KafkaEventStream,
    StreamIngestion,
)
from db_generator.infrastructure.transaction_event_table import TransactionEventTable
from db_generator.infrastructure.txt_storage import (
    BlobTxtStorage,
    FolderTxtStorage,
    VolumeTxtStorage,
)

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

_BLOB_URL_SCHEME = "https://"
_SELECT_QUERY_FILE = Path("config") / "select_new_transactions.sql"


def load_pipeline_settings(
    repository_root: Path,
    environment: str,
    source: str = "",
    engine: str = "",
    file_mode: str = "",
) -> PipelineSettings:
    """Propiedades de ``config/<environment>.toml``.

    ``source``, ``engine`` y ``file_mode`` vacíos conservan los del archivo.
    """
    file = repository_root / "config" / f"{environment}.toml"
    settings = read_pipeline_settings(file)
    return settings.with_source(source).with_engine(engine).with_file_mode(file_mode)


def prepare_pipeline(
    spark: SparkSession, settings: PipelineSettings, repository_root: Path
) -> None:
    """Crea las tablas propias del pipeline y, si se pidió, el volumen. Se puede repetir."""
    for script in sorted((repository_root / "sql" / "pipeline").glob("*.sql")):
        run_sql_script(spark, settings.catalog, script)
    if settings.managed_volume:
        spark.sql(f"CREATE VOLUME IF NOT EXISTS {settings.managed_volume}")


def build_event_table(spark: SparkSession, settings: PipelineSettings) -> TransactionEventTable:
    return TransactionEventTable(spark, settings.catalog)


def build_rejection_review(spark: SparkSession, settings: PipelineSettings) -> RejectionReview:
    return RejectionReview(spark, settings.catalog, settings.lookback_days)


def build_ingestion(
    spark: SparkSession, settings: PipelineSettings, repository_root: Path
) -> SelectIngestion | StreamIngestion:
    """La ingesta que corresponde al interruptor ``source``; ambas tienen ``run()``."""
    table = build_event_table(spark, settings)
    if settings.source is PaymentSource.SELECT:
        query = (repository_root / _SELECT_QUERY_FILE).read_text(encoding="utf-8")
        marks = ReviewMarks(spark, settings.catalog)
        return SelectIngestion(spark, table, marks, settings.select, query, settings.lookback_days)
    kafka = settings.kafka
    if not kafka.bootstrap_servers:
        raise InvalidDefinitionError(
            "El origen es kafka y falta [kafka] bootstrap_servers en la configuración."
        )
    stream = KafkaEventStream(spark, kafka.bootstrap_servers, kafka.topic)
    return StreamIngestion(table, stream, kafka.checkpoint)


def build_pending_broads(
    spark: SparkSession,
    settings: PipelineSettings,
    repository_root: Path,
    blob_credential: str | None = None,
) -> WritePendingBroads:
    writer = _build_writer(spark, settings, repository_root, blob_credential)
    return WritePendingBroads(writer, _build_ledger(spark, settings))


def build_rebuild_broad(
    spark: SparkSession,
    settings: PipelineSettings,
    repository_root: Path,
    blob_credential: str | None = None,
) -> RebuildBroad:
    writer = _build_writer(spark, settings, repository_root, blob_credential)
    return RebuildBroad(writer, _build_ledger(spark, settings))


def _build_ledger(spark: SparkSession, settings: PipelineSettings) -> SparkDeliveryLedger:
    return SparkDeliveryLedger(spark, settings.catalog, settings.file_mode, settings.lookback_days)


def _build_writer(
    spark: SparkSession,
    settings: PipelineSettings,
    repository_root: Path,
    blob_credential: str | None,
) -> WriteTransactions:
    return WriteTransactions(
        definitions=TomlDefinitionRepository(repository_root / "definitions"),
        engine=build_engine(spark, settings.catalog, settings.engine, settings.parquet_staging),
        storage=FolderTxtStorage(
            _build_storage(settings.destination, blob_credential), settings.file_mode.value
        ),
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
