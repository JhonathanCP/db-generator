"""Caso de uso: simular los pagos de un día; si hay publicador, un evento por transacción."""

from dataclasses import dataclass
from datetime import date
from decimal import Decimal

from payment_simulator.application.payment_generator import PaymentGenerator
from payment_simulator.application.ports import (
    CollectionRepository,
    EventPublisher,
    ServiceCatalogRepository,
)
from payment_simulator.domain.company_credit import settle
from payment_simulator.domain.errors import NoPayableServicesError
from payment_simulator.domain.payment import Payment
from payment_simulator.domain.transaction_event import build_events


@dataclass(frozen=True)
class SimulationResult:
    payments: int
    transactions: int
    total_amount: dict[str, Decimal]  # Por moneda: no se suman soles con dólares.


class SimulatePayments:
    def __init__(
        self,
        catalogs: ServiceCatalogRepository,
        collections: CollectionRepository,
        publisher: EventPublisher | None,
    ) -> None:
        self._catalogs = catalogs
        self._collections = collections
        self._publisher = publisher

    def execute(self, process_date: date, payments: int, seed: int) -> SimulationResult:
        catalog = self._catalogs.load()
        catalog.require_only_fictitious_companies()
        if not catalog.payable_services():
            raise NoPayableServicesError(
                "El catálogo no tiene servicios que se puedan pagar: "
                "revise los interruptores active y enabled."
            )
        first_customer_number = self._collections.next_customer_number()
        # La semilla incluye el primer cliente para que reejecutar el día genere pagos nuevos.
        effective_seed = f"{seed}:{process_date:%Y%m%d}:{first_customer_number}"
        generated = PaymentGenerator(catalog).generate(
            process_date, payments, first_customer_number, effective_seed
        )
        settlement = settle(generated.payments, catalog)
        self._collections.save(generated.debts, settlement.payments, settlement.credits)
        # Sin publicador (el entorno consulta las tablas) las tablas son el único destino.
        if self._publisher is not None:
            self._publisher.publish(
                build_events(settlement.payments, generated.debts, settlement.credits, catalog)
            )
        return _result_of(settlement.payments)


def _result_of(payments: tuple[Payment, ...]) -> SimulationResult:
    totals: dict[str, Decimal] = {}
    for payment in payments:
        totals[payment.currency] = totals.get(payment.currency, Decimal(0)) + payment.total_amount
    return SimulationResult(
        payments=len(payments),
        transactions=sum(payment.transaction_count for payment in payments),
        total_amount=dict(sorted(totals.items())),
    )
