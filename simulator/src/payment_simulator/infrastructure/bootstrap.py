"""Raíz de composición de los notebooks del simulador."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

from payment_simulator.application.create_service_catalog import CreateServiceCatalog
from payment_simulator.application.ports import EventPublisher
from payment_simulator.application.service_catalog_generator import ServiceCatalogGenerator
from payment_simulator.application.simulate_payments import SimulatePayments
from payment_simulator.infrastructure.account_hash_secrets import read_account_hash_secrets
from payment_simulator.infrastructure.event_publishers import KafkaEventPublisher
from payment_simulator.infrastructure.spark_repositories import (
    SparkCollectionRepository,
    SparkServiceCatalogRepository,
)

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


def build_create_service_catalog(
    spark: SparkSession, catalog: str, secrets_file: Path
) -> CreateServiceCatalog:
    secrets = read_account_hash_secrets(secrets_file)
    return CreateServiceCatalog(
        repository=SparkServiceCatalogRepository(spark, catalog),
        generator=ServiceCatalogGenerator(secrets.salt, secrets.key),
    )


def build_simulate_payments(
    spark: SparkSession,
    catalog: str,
    kafka_bootstrap_servers: str | None = None,
    topic: str | None = None,
) -> SimulatePayments:
    """Sin ``kafka_bootstrap_servers`` solo escribe en las tablas, que el pipeline consulta."""
    return SimulatePayments(
        catalogs=SparkServiceCatalogRepository(spark, catalog),
        collections=SparkCollectionRepository(spark, catalog),
        publisher=_build_kafka_publisher(kafka_bootstrap_servers, topic),
    )


def _build_kafka_publisher(
    kafka_bootstrap_servers: str | None, topic: str | None
) -> EventPublisher | None:
    if not kafka_bootstrap_servers:
        return None
    if not topic:
        raise ValueError("Con Kafka hace falta el nombre del tópico.")
    # Import perezoso: confluent-kafka solo se necesita con Kafka.
    from confluent_kafka import Producer

    producer = Producer(
        {
            "bootstrap.servers": kafka_bootstrap_servers,
            "acks": "all",
            "enable.idempotence": True,
        }
    )
    return KafkaEventPublisher(producer, topic)
