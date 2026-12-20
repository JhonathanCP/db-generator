"""Publicador de eventos en un tópico de Kafka."""

from __future__ import annotations

import json
from collections.abc import Callable, Sequence
from typing import TYPE_CHECKING, Any

from payment_simulator.domain.errors import EventDeliveryError
from payment_simulator.domain.transaction_event import TransactionEvent

if TYPE_CHECKING:
    from confluent_kafka import Producer

_POLL_SECONDS = 1.0


def _json_line(event: TransactionEvent) -> str:
    return json.dumps(event.to_dict(), ensure_ascii=False)


class KafkaEventPublisher:
    """Publica con el ``payment_id`` como clave: las transacciones de un pago comparten
    partición y quedan en orden."""

    def __init__(self, producer: Producer, topic: str) -> None:
        self._producer = producer
        self._topic = topic

    def publish(self, events: Sequence[TransactionEvent]) -> None:
        failures: list[object] = []

        def on_delivery(error: object, message: object) -> None:
            if error is not None:
                failures.append(error)

        for event in events:
            self._produce(event, on_delivery)
            self._producer.poll(0)  # Atiende los avisos de entrega para no acumularlos.
        pending = self._producer.flush()
        if failures or pending:
            raise EventDeliveryError(
                f"No se entregaron todos los eventos al tópico {self._topic}: "
                f"{len(failures)} con error de entrega y {pending} pendientes."
            )

    def _produce(self, event: TransactionEvent, on_delivery: Callable[[Any, Any], None]) -> None:
        while True:
            try:
                self._producer.produce(
                    self._topic,
                    key=event.payment_id.encode("utf-8"),
                    value=_json_line(event).encode("utf-8"),
                    on_delivery=on_delivery,
                )
                return
            except BufferError:
                # La cola local está llena: se espera a que el broker libere espacio.
                self._producer.poll(_POLL_SECONDS)
