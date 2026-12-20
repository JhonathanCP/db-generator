"""Abonos a las empresas: agrupan las transacciones que se liquidan juntas."""

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from enum import StrEnum

from payment_simulator.domain.credit_schedule import CreditMode
from payment_simulator.domain.payment import Payment
from payment_simulator.domain.service_catalog import ServiceCatalog


class CreditStatus(StrEnum):
    CREDITED = "CREDITED"
    SCHEDULED = "SCHEDULED"


@dataclass(frozen=True)
class CompanyCredit:
    credit_id: str
    service_id: int
    account_id: int
    credit_mode: str
    credit_date: date
    credit_time: str
    currency: str
    gross_amount: Decimal
    commission_amount: Decimal
    net_amount: Decimal
    transaction_count: int
    status: CreditStatus


@dataclass(frozen=True)
class Settlement:
    """Pagos con el abono de cada transacción asignado, y los abonos resultantes."""

    payments: tuple[Payment, ...]
    credits: tuple[CompanyCredit, ...]


def settle(payments: Iterable[Payment], catalog: ServiceCatalog) -> Settlement:
    """ONLINE abona cada pago por separado; BACKGROUND y BATCH, un abono por servicio y hora."""
    groups: dict[tuple[object, ...], list[Payment]] = {}
    for payment in sorted(payments, key=lambda p: (p.paid_at, p.payment_id)):
        groups.setdefault(_group_key(payment, catalog), []).append(payment)

    credits = []
    settled = []
    for group in groups.values():
        credit = _credit_of(group, catalog)
        credits.append(credit)
        settled.extend(payment.credited_in(credit.credit_id) for payment in group)
    return Settlement(payments=tuple(settled), credits=tuple(credits))


def _group_key(payment: Payment, catalog: ServiceCatalog) -> tuple[object, ...]:
    config = catalog.config(payment.service_id)
    if config.mode is CreditMode.ONLINE:
        return (payment.payment_id,)
    return (payment.service_id, config.credit_rule().credit_moment(payment.paid_at))


def _credit_of(group: list[Payment], catalog: ServiceCatalog) -> CompanyCredit:
    first = group[0]
    config = catalog.config(first.service_id)
    moment = config.credit_rule().credit_moment(first.paid_at)
    transactions = [t for payment in group for t in payment.transactions]
    gross = sum((t.amount for t in transactions), Decimal(0))
    commission = sum((t.commission_amount for t in transactions), Decimal(0))
    online = config.mode is CreditMode.ONLINE
    return CompanyCredit(
        credit_id=f"C{first.payment_id}",
        service_id=first.service_id,
        account_id=config.account_id,
        credit_mode=config.credit_mode,
        credit_date=moment.date(),
        credit_time=f"{moment:%H%M%S}",
        currency=first.currency,
        gross_amount=gross,
        commission_amount=commission,
        net_amount=gross - commission,
        transaction_count=len(transactions),
        status=CreditStatus.CREDITED if online else CreditStatus.SCHEDULED,
    )
