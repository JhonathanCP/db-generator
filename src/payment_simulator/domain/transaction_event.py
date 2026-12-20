"""Evento que se publica por cada transacción, ya enriquecido con todo lo que se sabe de ella.

Es plano y sus campos coinciden, en nombre y orden, con las columnas de
``cash_collection.t11_transaction_event`` (menos ``rejected_value`` e ``ingested_at``,
que pone quien lo recibe).
"""

from collections.abc import Iterable, Mapping
from dataclasses import dataclass, fields
from datetime import date, datetime
from decimal import Decimal

from payment_simulator.domain.company_credit import CompanyCredit
from payment_simulator.domain.lima_time import LIMA
from payment_simulator.domain.payment import Debt, Payment, PaymentTransaction
from payment_simulator.domain.service_catalog import ServiceCatalog


@dataclass(frozen=True)
class TransactionEvent:
    transaction_id: str
    payment_id: str
    transaction_number: int
    transaction_count: int
    payment_date: date
    payment_time: str
    paid_at: datetime
    company_ruc: str
    company_name: str
    account_number_hash: str
    account_last4: str
    service_code: str
    service_name: str
    service_category: str
    channel_code: str
    channel_name: str
    customer_code: str
    document_number: str
    debt_period: str
    due_date: date
    currency: str
    transaction_amount: Decimal
    commission_amount: Decimal
    net_amount: Decimal
    payment_amount: Decimal
    credit_mode: str
    credit_date: date
    credit_time: str

    def to_dict(self) -> dict[str, str | int]:
        """Valores listos para JSON: importes con 2 decimales y fechas en ISO."""
        return {field.name: _serializable(getattr(self, field.name)) for field in fields(self)}


def _serializable(value: str | int | Decimal | date | datetime) -> str | int:
    # datetime es subclase de date: se pregunta primero.
    if isinstance(value, datetime):
        return value.astimezone(LIMA).isoformat(timespec="seconds")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Decimal):
        return f"{value:.2f}"
    return value


def build_events(
    payments: Iterable[Payment],
    debts: Iterable[Debt],
    credits: Iterable[CompanyCredit],
    catalog: ServiceCatalog,
) -> list[TransactionEvent]:
    """Un evento por transacción. ``payments`` debe traer el abono de cada transacción."""
    debt_by_id = {debt.debt_id: debt for debt in debts}
    credit_by_id = {credit.credit_id: credit for credit in credits}
    return [
        _event_of(payment, transaction, debt_by_id, credit_by_id, catalog)
        for payment in payments
        for transaction in payment.transactions
    ]


def _event_of(
    payment: Payment,
    transaction: PaymentTransaction,
    debt_by_id: Mapping[str, Debt],
    credit_by_id: Mapping[str, CompanyCredit],
    catalog: ServiceCatalog,
) -> TransactionEvent:
    debt = debt_by_id[transaction.debt_id]
    credit = credit_by_id[transaction.credit_id]
    service = catalog.service(payment.service_id)
    company = catalog.company(service.company_id)
    account = catalog.account(credit.account_id)
    channel = catalog.channel(payment.channel_id)
    return TransactionEvent(
        transaction_id=transaction.transaction_id,
        payment_id=payment.payment_id,
        transaction_number=transaction.transaction_number,
        transaction_count=payment.transaction_count,
        payment_date=payment.payment_date,
        payment_time=payment.payment_time,
        paid_at=payment.paid_at,
        company_ruc=company.ruc,
        company_name=company.legal_name,
        account_number_hash=account.account_number_hash,
        account_last4=account.account_last4,
        service_code=service.service_code,
        service_name=service.service_name,
        service_category=service.category,
        channel_code=channel.channel_code,
        channel_name=channel.channel_name,
        customer_code=payment.customer_code,
        document_number=debt.document_number,
        debt_period=debt.period,
        due_date=debt.due_date,
        currency=payment.currency,
        transaction_amount=transaction.amount,
        commission_amount=transaction.commission_amount,
        net_amount=transaction.net_amount,
        payment_amount=payment.total_amount,
        credit_mode=credit.credit_mode,
        credit_date=credit.credit_date,
        credit_time=credit.credit_time,
    )
