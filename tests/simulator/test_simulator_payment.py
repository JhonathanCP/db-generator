from dataclasses import replace
from datetime import date
from decimal import Decimal

import pytest
from simulator_samples import (
    pending_debt,
    small_catalog,
    switch_off_service_channels,
    utc,
)

from payment_simulator.domain.errors import InvalidPaymentError
from payment_simulator.domain.payment import MAX_DEBTS_PER_PAYMENT, DebtStatus, Payment

PAYMENT_ID = "P202612190000001"


def pay(debts, channel_id=1, paid_at=None, catalog=None):
    return Payment.create(
        PAYMENT_ID,
        tuple(debts),
        channel_id,
        paid_at or utc(2026, 12, 19, 15, 30),
        catalog or small_catalog(),
    )


def test_one_payment_of_three_months_leaves_three_transactions():
    debts = [
        pending_debt(period=period, amount=amount)
        for period, amount in (("202610", "100.00"), ("202611", "80.50"), ("202612", "120.25"))
    ]

    payment = pay(debts)

    assert payment.transaction_count == 3
    assert [t.transaction_id for t in payment.transactions] == [
        f"{PAYMENT_ID}01",
        f"{PAYMENT_ID}02",
        f"{PAYMENT_ID}03",
    ]
    assert [t.transaction_number for t in payment.transactions] == [1, 2, 3]
    assert [t.debt_id for t in payment.transactions] == [d.debt_id for d in debts]
    assert payment.total_amount == Decimal("300.75")
    assert payment.total_amount == sum(t.amount for t in payment.transactions)


def test_each_transaction_has_its_commission_and_net_amount():
    payment = pay([pending_debt(amount="100.00"), pending_debt(2, "202611", amount="0.80")])

    first, second = payment.transactions
    assert (first.commission_amount, first.net_amount) == (Decimal("1.00"), Decimal("99.00"))
    # La comisión fija de 1.00 se limita al monto.
    assert (second.commission_amount, second.net_amount) == (Decimal("0.80"), Decimal("0.00"))
    assert all(t.net_amount + t.commission_amount == t.amount for t in payment.transactions)
    assert all(t.credit_id is None for t in payment.transactions)


def test_date_and_time_are_those_of_lima():
    # 03:30 UTC del 20 es 22:30 del 19 en Lima.
    payment = pay([pending_debt()], paid_at=utc(2026, 12, 20, 3, 30))

    assert payment.payment_date == date(2026, 12, 19)
    assert payment.payment_time == "223000"
    assert payment.paid_at.utcoffset().total_seconds() == -5 * 3600
    assert payment.transactions[0].payment_date == date(2026, 12, 19)


def test_the_payment_takes_customer_service_and_currency_from_its_debts():
    payment = pay([pending_debt()])

    assert (payment.service_id, payment.customer_code, payment.currency) == (
        1,
        "000010000001",
        "PEN",
    )


def test_a_paid_debt_keeps_its_data_and_points_to_the_payment():
    debt = pending_debt()

    paid = debt.paid_by(PAYMENT_ID)

    assert (paid.status, paid.payment_id) == (DebtStatus.PAID, PAYMENT_ID)
    assert paid.amount == debt.amount
    assert debt.status is DebtStatus.PENDING


def test_credited_in_sets_the_credit_on_every_transaction():
    payment = pay([pending_debt(), pending_debt(2, "202611")]).credited_in("CP1")

    assert {t.credit_id for t in payment.transactions} == {"CP1"}


@pytest.mark.parametrize("count", [0, MAX_DEBTS_PER_PAYMENT + 1])
def test_a_payment_needs_between_one_and_ninety_nine_debts(count):
    debts = [pending_debt(period=f"{200000 + n}") for n in range(count)]

    with pytest.raises(InvalidPaymentError, match="entre 1 y 99"):
        pay(debts)


def test_ninety_nine_debts_are_accepted():
    debts = [pending_debt(period=f"{200000 + n}") for n in range(MAX_DEBTS_PER_PAYMENT)]

    assert pay(debts).transaction_count == 99


@pytest.mark.parametrize(
    "different",
    [
        {"customer_code": "000010000002"},
        {"service_id": 2},
        {"currency": "USD"},
    ],
)
def test_debts_must_share_customer_service_and_currency(different):
    with pytest.raises(InvalidPaymentError, match="mismo cliente, servicio y moneda"):
        pay([pending_debt(), pending_debt(2, "202611", **different)])


def test_only_pending_debts_can_be_paid():
    with pytest.raises(InvalidPaymentError, match="pendientes"):
        pay([pending_debt().paid_by("P0")])


def test_the_channel_must_be_enabled_for_the_service():
    catalog = small_catalog()
    catalog = replace(
        catalog,
        service_channels=tuple(
            replace(link, enabled=link.channel_id == 1) for link in catalog.service_channels
        ),
    )

    with pytest.raises(InvalidPaymentError, match="canal 2"):
        pay([pending_debt()], channel_id=2, catalog=catalog)


def test_a_service_with_every_channel_off_cannot_be_paid():
    catalog = switch_off_service_channels(small_catalog(), 1)

    with pytest.raises(InvalidPaymentError, match="no está habilitado"):
        pay([pending_debt()], catalog=catalog)
