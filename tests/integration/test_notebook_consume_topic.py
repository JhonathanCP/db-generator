"""consume_topic con el notebook real. Kafka se reemplaza por archivos JSONL; la prueba con un
Kafka real está en test_kafka_event_stream.py."""

import json

import pytest
from broad_data import EVENTS, as_jsonl
from file_event_stream import FileEventStream

from db_generator.infrastructure import bootstrap

KAFKA = {"source": "kafka", "always_on": True, "bootstrap_servers": "k:9092"}


@pytest.fixture
def files_as_topic(monkeypatch, events_dir):
    def stream(spark, servers, topic):
        return FileEventStream(spark, str(events_dir))

    monkeypatch.setattr(bootstrap, "KafkaEventStream", stream)


@pytest.mark.parametrize(
    ("source", "always_on"), [("select", False), ("select", True), ("kafka", False)]
)
def test_it_refuses_to_run_unless_the_topic_is_always_on(run_notebook, source, always_on):
    with pytest.raises(RuntimeError, match="solo corre con source = kafka"):
        run_notebook(
            "consume_topic", source=source, always_on=always_on, bootstrap_servers="k:9092"
        )


def test_a_pass_consumes_what_is_pending_and_the_next_finds_nothing(
    files_as_topic, events_dir, run_notebook
):
    (events_dir / "events.jsonl").write_text(as_jsonl(EVENTS), encoding="utf-8")

    first = run_notebook("consume_topic", **KAFKA)
    second = run_notebook("consume_topic", **KAFKA)

    assert json.loads(first.exit_value) == {"accepted": 3, "rejected": 0}
    assert json.loads(second.exit_value) == {"accepted": 0, "rejected": 0}


def test_the_pipeline_pass_generates_what_the_topic_job_consumed(
    files_as_topic, events_dir, run_notebook
):
    (events_dir / "events.jsonl").write_text(as_jsonl(EVENTS), encoding="utf-8")
    run_notebook("consume_topic", **KAFKA)

    result = json.loads(run_notebook("run_pipeline", **KAFKA).exit_value)

    assert [b["records"] for b in result["broads"]] == [3, 3]
