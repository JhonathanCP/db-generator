"""Puertos que la aplicación necesita del mundo exterior."""

from collections.abc import Sequence
from typing import Protocol

from payment_simulator.domain.company_credit import CompanyCredit
from payment_simulator.domain.payment import Debt, Payment
from payment_simulator.domain.service_catalog import ServiceCatalog
from payment_simulator.domain.transaction_event import TransactionEvent


class ServiceCatalogRepository(Protocol):
    def is_empty(self) -> bool: ...

    def save(self, catalog: ServiceCatalog) -> None: ...

    def load(self) -> ServiceCatalog: ...


class CollectionRepository(Protocol):
    def next_customer_number(self) -> int:
        """Número de cliente que sigue al más alto ya usado, o 1 si no hay ninguno."""
        ...

    def save(
        self, debts: Sequence[Debt], payments: Sequence[Payment], credits: Sequence[CompanyCredit]
    ) -> None:
        """Guarda deudas, pagos, las transacciones de cada pago y abonos."""
        ...


class EventPublisher(Protocol):
    def publish(self, events: Sequence[TransactionEvent]) -> None:
        """Publica los eventos; lanza ``EventDeliveryError`` si alguno no se entregó."""
        ...
