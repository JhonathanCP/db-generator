"""Genera las deudas de un día y los pagos que las cancelan, reproducibles con una semilla."""

import random
from dataclasses import dataclass
from datetime import date, datetime, time
from decimal import Decimal

from payment_simulator.domain import identifiers
from payment_simulator.domain.lima_time import LIMA
from payment_simulator.domain.money import from_cents
from payment_simulator.domain.payment import Debt, DebtStatus, Payment
from payment_simulator.domain.service_catalog import Service, ServiceCatalog

_DEBTS_PER_CUSTOMER = (1, 2, 3, 4)
_DEBTS_PER_CUSTOMER_WEIGHTS = (60, 20, 12, 8)
_NON_PAYING_PERCENT = 15
_DUE_DAY = 15  # Cada recibo vence el día 15 del mes siguiente a su período.
_FIRST_PAYMENT_SECOND = 6 * 3600
_LAST_PAYMENT_SECOND = 24 * 3600 - 1
_DEBT_CENTS = (1500, 90000)


@dataclass(frozen=True)
class GeneratedCollection:
    debts: tuple[Debt, ...]
    payments: tuple[Payment, ...]


class PaymentGenerator:
    def __init__(self, catalog: ServiceCatalog) -> None:
        self._catalog = catalog
        self._payable_services = catalog.payable_services()

    def generate(
        self, process_date: date, payments: int, first_customer_number: int, seed: str
    ) -> GeneratedCollection:
        """``payments`` clientes pagan todo lo que deben de una vez; otro 15 % no paga nada."""
        rng = random.Random(seed)
        non_paying = payments * _NON_PAYING_PERCENT // 100
        debts: list[Debt] = []
        paid: list[Payment] = []
        for offset in range(payments + non_paying):
            customer_number = first_customer_number + offset
            service = rng.choice(self._payable_services)
            customer_debts = self._customer_debts(service, customer_number, process_date, rng)
            if offset >= payments:
                debts.extend(customer_debts)
                continue
            payment = self._payment(service, customer_number, customer_debts, process_date, rng)
            debts.extend(debt.paid_by(payment.payment_id) for debt in customer_debts)
            paid.append(payment)
        return GeneratedCollection(debts=tuple(debts), payments=tuple(paid))

    def _customer_debts(
        self, service: Service, customer_number: int, process_date: date, rng: random.Random
    ) -> tuple[Debt, ...]:
        count = rng.choices(_DEBTS_PER_CUSTOMER, weights=_DEBTS_PER_CUSTOMER_WEIGHTS)[0]
        customer_code = identifiers.customer_code(service.service_id, customer_number)
        periods = [_first_of_month(process_date, -back) for back in reversed(range(count))]
        return tuple(
            self._debt(service, customer_code, customer_number, position, period, process_date, rng)
            for position, period in enumerate(periods, start=1)
        )

    def _debt(
        self,
        service: Service,
        customer_code: str,
        customer_number: int,
        position: int,
        period: date,
        process_date: date,
        rng: random.Random,
    ) -> Debt:
        period_text = f"{period:%Y%m}"
        return Debt(
            debt_id=identifiers.debt_id(process_date, customer_number, position),
            service_id=service.service_id,
            customer_code=customer_code,
            document_number=identifiers.document_number(customer_code, period_text),
            period=period_text,
            due_date=_due_date(period),
            currency=service.currency,
            amount=_debt_amount(rng),
            status=DebtStatus.PENDING,
            payment_id=None,
            issued_date=process_date,
        )

    def _payment(
        self,
        service: Service,
        customer_number: int,
        debts: tuple[Debt, ...],
        process_date: date,
        rng: random.Random,
    ) -> Payment:
        channel = rng.choice(self._catalog.enabled_channels(service.service_id))
        return Payment.create(
            payment_id=identifiers.payment_id(process_date, customer_number),
            debts=debts,
            channel_id=channel.channel_id,
            paid_at=_random_paid_at(process_date, rng),
            catalog=self._catalog,
        )


def _first_of_month(day: date, months_later: int) -> date:
    """Primer día del mes que está ``months_later`` meses después (o antes, si es negativo)."""
    year, month_index = divmod(day.year * 12 + day.month - 1 + months_later, 12)
    return date(year, month_index + 1, 1)


def _due_date(period: date) -> date:
    return _first_of_month(period, 1).replace(day=_DUE_DAY)


def _debt_amount(rng: random.Random) -> Decimal:
    return from_cents(rng.randint(*_DEBT_CENTS))


def _random_paid_at(process_date: date, rng: random.Random) -> datetime:
    second_of_day = rng.randint(_FIRST_PAYMENT_SECOND, _LAST_PAYMENT_SECOND)
    hours, remainder = divmod(second_of_day, 3600)
    minutes, seconds = divmod(remainder, 60)
    return datetime.combine(process_date, time(hours, minutes, seconds), tzinfo=LIMA)
