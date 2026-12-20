import json
import time
from dataclasses import replace

import pytest
from confluent_kafka import Consumer, Producer
from simulator_samples import two_debt_events

from payment_simulator.domain.errors import EventDeliveryError
from payment_simulator.infrastructure.event_publishers import (
    FileEventPublisher,
    KafkaEventPublisher,
)

TOPIC = "cash-collection.payment-transactions.v1"


def read_lines(path):
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


def test_file_publisher_writes_a_new_jsonl_file_per_publication(tmp_path):
    publisher = FileEventPublisher(tmp_path / "events")
    events = two_debt_events()

    publisher.publish(events)
    publisher.publish(events)

    files = sorted((tmp_path / "events").iterdir())
    assert len(files) == 2
    assert all(file.suffix == ".jsonl" for file in files)
    assert read_lines(files[0]) == [event.to_dict() for event in events]
    assert read_lines(files[1]) == read_lines(files[0])


def test_file_publisher_keeps_accents_as_utf8_and_leaves_no_temporary_files(tmp_path):
    event = replace(two_debt_events()[0], company_name="Ñaña Demo S.A.C.")

    FileEventPublisher(tmp_path).publish([event])

    (file,) = tmp_path.iterdir()
    assert "Ñaña Demo S.A.C.".encode() in file.read_bytes()
    assert file.read_bytes().endswith(b"\n")


def test_file_publisher_with_a_failing_event_leaves_no_file(tmp_path):
    class Broken:
        def to_dict(self):
            raise ValueError("evento roto")

    with pytest.raises(ValueError, match="evento roto"):
        FileEventPublisher(tmp_path).publish([Broken()])

    assert list(tmp_path.iterdir()) == []


def consume(bootstrap, expected, timeout=30.0):
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": "simulator-tests",
            "auto.offset.reset": "earliest",
        }
    )
    consumer.subscribe([TOPIC])
    messages = []
    deadline = time.monotonic() + timeout
    try:
        while len(messages) < expected and time.monotonic() < deadline:
            message = consumer.poll(1.0)
            if message is not None and message.error() is None:
                messages.append(message)
    finally:
        consumer.close()
    return messages


def test_kafka_publisher_delivers_every_event_with_the_payment_id_as_key():
    producer = Producer({"test.mock.num.brokers": 1})
    broker = next(iter(producer.list_topics(timeout=10).brokers.values()))
    events = two_debt_events()

    KafkaEventPublisher(producer, TOPIC).publish(events)

    messages = consume(f"{broker.host}:{broker.port}", expected=len(events))
    assert len(messages) == 2
    assert {message.key() for message in messages} == {b"P202612190000001"}
    assert [json.loads(message.value()) for message in messages] == [
        event.to_dict() for event in events
    ]


class FakeProducer:
    """Productor falso: entrega al hacer flush, con los fallos que se le indiquen."""

    def __init__(self, delivery_errors=0, pending=0, buffer_errors=0):
        self.delivery_errors = delivery_errors
        self.pending = pending
        self.buffer_errors = buffer_errors
        self.sent = []
        self.polls = []

    def produce(self, topic, key, value, on_delivery):
        if self.buffer_errors:
            self.buffer_errors -= 1
            raise BufferError("cola llena")
        self.sent.append((topic, key, value, on_delivery))

    def poll(self, timeout):
        self.polls.append(timeout)
        return 0

    def flush(self):
        for index, (_, _, _, on_delivery) in enumerate(self.sent):
            on_delivery("error de entrega" if index < self.delivery_errors else None, object())
        return self.pending


def test_kafka_publisher_with_a_clean_flush_raises_nothing():
    producer = FakeProducer()

    KafkaEventPublisher(producer, TOPIC).publish(two_debt_events())

    assert [sent[0] for sent in producer.sent] == [TOPIC, TOPIC]


def test_kafka_publisher_reports_how_many_events_failed_delivery():
    producer = FakeProducer(delivery_errors=2)

    with pytest.raises(EventDeliveryError, match="2 con error de entrega y 0 pendientes"):
        KafkaEventPublisher(producer, TOPIC).publish(two_debt_events())


def test_kafka_publisher_reports_how_many_events_were_left_pending():
    producer = FakeProducer(pending=3)

    with pytest.raises(EventDeliveryError, match="0 con error de entrega y 3 pendientes"):
        KafkaEventPublisher(producer, TOPIC).publish(two_debt_events())


def test_kafka_publisher_polls_and_retries_when_the_local_queue_is_full():
    producer = FakeProducer(buffer_errors=2)
    events = two_debt_events()

    KafkaEventPublisher(producer, TOPIC).publish(events)

    assert len(producer.sent) == len(events)
    assert len([timeout for timeout in producer.polls if timeout > 0]) == 2
