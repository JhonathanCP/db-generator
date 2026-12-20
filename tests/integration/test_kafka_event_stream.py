"""Ingesta desde un tópico de Kafka real (variable KAFKA_BOOTSTRAP_SERVERS)."""

import os
import uuid
from dataclasses import replace
from pathlib import Path

import pytest
from broad_data import EVENTS, as_jsonl
from confluent_kafka import Producer

from db_generator.infrastructure.bootstrap import build_ingestion
from db_generator.infrastructure.pipeline_settings import (
    KafkaSettings,
    PaymentSource,
    read_pipeline_settings,
)
from db_generator.infrastructure.transaction_event_table import IngestionResult

REPOSITORY_ROOT = Path(__file__).parents[2]

pytestmark = [
    pytest.mark.kafka,
    pytest.mark.skipif(
        not os.environ.get("KAFKA_BOOTSTRAP_SERVERS"),
        reason="requiere Kafka (KAFKA_BOOTSTRAP_SERVERS)",
    ),
]


def test_events_published_to_a_topic_are_ingested(spark, pipeline_tables, tmp_path):
    servers = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    topic = f"test-{uuid.uuid4().hex[:12]}"
    producer = Producer({"bootstrap.servers": servers})
    for line in as_jsonl(EVENTS).splitlines():
        producer.produce(topic, value=line.encode("utf-8"))
    producer.flush(30)
    settings = replace(
        read_pipeline_settings(REPOSITORY_ROOT / "config" / "free.toml"),
        source=PaymentSource.KAFKA,
        catalog="spark_catalog",
        kafka=KafkaSettings(servers, topic, str(tmp_path / "checkpoints"), always_on=True),
    )
    ingestion = build_ingestion(spark, settings, REPOSITORY_ROOT)

    result = ingestion.run()

    assert result == IngestionResult(accepted=3, rejected=0)
