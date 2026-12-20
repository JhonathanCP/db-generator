"""Ingesta desde un tópico de Kafka real (variable KAFKA_BOOTSTRAP_SERVERS)."""

import os
import uuid

import pytest
from broad_data import EVENTS, as_jsonl
from confluent_kafka import Producer

from db_generator.infrastructure.bootstrap import build_event_ingestion
from db_generator.infrastructure.transaction_event_ingestion import IngestionResult

pytestmark = [
    pytest.mark.kafka,
    pytest.mark.skipif(
        not os.environ.get("KAFKA_BOOTSTRAP_SERVERS"),
        reason="requiere Kafka (KAFKA_BOOTSTRAP_SERVERS)",
    ),
]


def test_events_published_to_a_topic_are_ingested(spark, scenario_tables, tmp_path):
    servers = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    topic = f"test-{uuid.uuid4().hex[:12]}"
    producer = Producer({"bootstrap.servers": servers})
    for line in as_jsonl(EVENTS).splitlines():
        producer.produce(topic, value=line.encode("utf-8"))
    producer.flush(30)
    ingestion = build_event_ingestion(
        spark, "spark_catalog", "no-aplica", str(tmp_path / "checkpoints"), servers, topic
    )

    result = ingestion.run()

    assert result == IngestionResult(accepted=3, rejected=0)
