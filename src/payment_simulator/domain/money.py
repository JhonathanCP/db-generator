"""Redondeo y conversión de importes."""

from decimal import ROUND_HALF_UP, Decimal

_CENT = Decimal("0.01")


def round_money(amount: Decimal) -> Decimal:
    """Redondea a 2 decimales, con la mitad hacia arriba."""
    return amount.quantize(_CENT, rounding=ROUND_HALF_UP)


def from_cents(cents: int) -> Decimal:
    """Importe con exactamente 2 decimales a partir de centavos."""
    return Decimal(cents).scaleb(-2)
