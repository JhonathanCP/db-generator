from decimal import Decimal

import pytest

from payment_simulator.domain.commission import CommissionType, commission_for
from payment_simulator.domain.errors import InvalidCommissionError


@pytest.mark.parametrize(
    ("amount", "commission_type", "value", "expected"),
    [
        ("100.00", CommissionType.FIXED, "1.50", "1.50"),
        ("100.00", CommissionType.PERCENT, "1.5", "1.50"),
        ("10.00", CommissionType.PERCENT, "0.5", "0.05"),
        # La mitad sube: 0.005 -> 0.01 y 0.0325 -> 0.03 (el redondeo bancario daría 0.00).
        ("1.00", CommissionType.PERCENT, "0.5", "0.01"),
        ("1.30", CommissionType.PERCENT, "2.5", "0.03"),
        ("1.15", CommissionType.PERCENT, "1.0", "0.01"),
        ("0.50", CommissionType.FIXED, "0.50", "0.50"),
    ],
)
def test_commission_is_rounded_half_up_to_two_decimals(amount, commission_type, value, expected):
    result = commission_for(Decimal(amount), commission_type, Decimal(value))

    assert result == Decimal(expected)
    assert result.as_tuple().exponent == -2


def test_a_fixed_commission_never_exceeds_the_amount():
    assert commission_for(Decimal("0.80"), CommissionType.FIXED, Decimal("2.00")) == Decimal("0.80")


def test_a_percent_commission_above_one_hundred_never_exceeds_the_amount():
    assert commission_for(Decimal("20.00"), CommissionType.PERCENT, Decimal("150")) == Decimal(
        "20.00"
    )


def test_a_negative_commission_value_is_rejected():
    with pytest.raises(InvalidCommissionError):
        commission_for(Decimal("10.00"), CommissionType.FIXED, Decimal("-1"))
