"""Comisión que se le cobra a la empresa por cada transacción."""

from decimal import Decimal
from enum import StrEnum

from payment_simulator.domain.errors import InvalidCommissionError
from payment_simulator.domain.money import round_money

_HUNDRED = Decimal(100)


class CommissionType(StrEnum):
    FIXED = "FIXED"
    PERCENT = "PERCENT"


def commission_for(amount: Decimal, commission_type: CommissionType, value: Decimal) -> Decimal:
    """Comisión de una transacción: a 2 decimales y nunca mayor al monto."""
    if value < 0:
        raise InvalidCommissionError("El valor de la comisión no puede ser negativo.")
    raw = value if commission_type is CommissionType.FIXED else amount * value / _HUNDRED
    return min(round_money(raw), amount)
