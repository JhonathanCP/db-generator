"""Deudas, pagos y transacciones.

Un pago es lo que el cliente hace una sola vez y puede cancelar varias deudas; cada deuda
cancelada deja una transacción. Quien debe octubre, noviembre y diciembre y paga todo junto
genera 1 pago y 3 transacciones.
"""

from dataclasses import dataclass, replace
from datetime import date, datetime
from decimal import Decimal
from enum import StrEnum
from typing import Self

from payment_simulator.domain import identifiers
from payment_simulator.domain.errors import InvalidPaymentError
from payment_simulator.domain.lima_time import LIMA
from payment_simulator.domain.service_catalog import ServiceCatalog

MAX_DEBTS_PER_PAYMENT = 99  # El número de transacción ocupa 2 dígitos en su identificador.


class DebtStatus(StrEnum):
    PENDING = "PENDING"
    PAID = "PAID"


@dataclass(frozen=True)
class Debt:
    debt_id: str
    service_id: int
    customer_code: str
    document_number: str
    period: str
    due_date: date
    currency: str
    amount: Decimal
    status: DebtStatus
    payment_id: str | None
    issued_date: date

    def paid_by(self, payment_id: str) -> Self:
        return replace(self, status=DebtStatus.PAID, payment_id=payment_id)


@dataclass(frozen=True)
class PaymentTransaction:
    transaction_id: str
    payment_id: str
    transaction_number: int
    debt_id: str
    payment_date: date
    amount: Decimal
    commission_amount: Decimal
    net_amount: Decimal
    credit_id: str | None


@dataclass(frozen=True)
class Payment:
    payment_id: str
    service_id: int
    channel_id: int
    customer_code: str
    paid_at: datetime
    currency: str
    transactions: tuple[PaymentTransaction, ...]

    @classmethod
    def create(
        cls,
        payment_id: str,
        debts: tuple[Debt, ...],
        channel_id: int,
        paid_at: datetime,
        catalog: ServiceCatalog,
    ) -> Self:
        """Paga ``debts`` de una vez por un canal habilitado, con una transacción por deuda."""
        _require_payable_together(debts)
        first = debts[0]
        enabled = {channel.channel_id for channel in catalog.enabled_channels(first.service_id)}
        if channel_id not in enabled:
            raise InvalidPaymentError(
                f"El servicio {first.service_id} no está habilitado en el canal {channel_id}."
            )
        local_paid_at = paid_at.astimezone(LIMA)
        config = catalog.config(first.service_id)
        transactions = []
        for number, debt in enumerate(debts, start=1):
            commission = config.commission_for(debt.amount)
            transactions.append(
                PaymentTransaction(
                    transaction_id=identifiers.transaction_id(payment_id, number),
                    payment_id=payment_id,
                    transaction_number=number,
                    debt_id=debt.debt_id,
                    payment_date=local_paid_at.date(),
                    amount=debt.amount,
                    commission_amount=commission,
                    net_amount=debt.amount - commission,
                    credit_id=None,
                )
            )
        return cls(
            payment_id=payment_id,
            service_id=first.service_id,
            channel_id=channel_id,
            customer_code=first.customer_code,
            paid_at=local_paid_at,
            currency=first.currency,
            transactions=tuple(transactions),
        )

    @property
    def payment_date(self) -> date:
        return self.paid_at.date()

    @property
    def payment_time(self) -> str:
        return f"{self.paid_at:%H%M%S}"

    @property
    def total_amount(self) -> Decimal:
        return sum((t.amount for t in self.transactions), Decimal(0))

    @property
    def transaction_count(self) -> int:
        return len(self.transactions)

    def credited_in(self, credit_id: str) -> Self:
        return replace(
            self,
            transactions=tuple(replace(t, credit_id=credit_id) for t in self.transactions),
        )


def _require_payable_together(debts: tuple[Debt, ...]) -> None:
    if not 1 <= len(debts) <= MAX_DEBTS_PER_PAYMENT:
        raise InvalidPaymentError(
            f"Un pago cancela entre 1 y {MAX_DEBTS_PER_PAYMENT} deudas y llegaron {len(debts)}."
        )
    if any(debt.status is not DebtStatus.PENDING for debt in debts):
        raise InvalidPaymentError("Solo se pueden pagar deudas pendientes.")
    first = debts[0]
    if any(
        (debt.customer_code, debt.service_id, debt.currency)
        != (first.customer_code, first.service_id, first.currency)
        for debt in debts
    ):
        raise InvalidPaymentError(
            "Las deudas de un pago deben ser del mismo cliente, servicio y moneda."
        )
