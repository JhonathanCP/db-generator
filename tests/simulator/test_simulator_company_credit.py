from datetime import date
from decimal import Decimal

from simulator_samples import pending_debt, small_catalog, utc

from payment_simulator.domain.company_credit import CreditStatus, settle
from payment_simulator.domain.payment import Payment

CATALOG = small_catalog(("ONLINE", "BACKGROUND", "BATCH"))


def pay(number: int, service_id: int, paid_at, periods=("202612",), amount="100.00") -> Payment:
    customer_code = f"{service_id:05d}{number:07d}"
    debts = tuple(
        pending_debt(
            number,
            period,
            amount,
            service_id=service_id,
            customer_code=customer_code,
            debt_id=f"D{number:07d}{position:02d}",
        )
        for position, period in enumerate(periods, start=1)
    )
    return Payment.create(f"P20261219{number:07d}", debts, 1, paid_at, CATALOG)


def test_online_gives_each_payment_its_own_credited_credit_at_the_same_instant():
    first = pay(1, 1, utc(2026, 12, 19, 15, 0), periods=("202611", "202612"))
    second = pay(2, 1, utc(2026, 12, 19, 15, 0))

    settlement = settle([first, second], CATALOG)

    assert [credit.credit_id for credit in settlement.credits] == [
        "CP202612190000001",
        "CP202612190000002",
    ]
    online = settlement.credits[0]
    assert online.status is CreditStatus.CREDITED
    assert (online.credit_date, online.credit_time) == (date(2026, 12, 19), "100000")
    assert online.transaction_count == 2


def test_background_groups_by_service_and_credit_hour():
    # 10:10 y 10:50 de Lima cierran a las 11:00; 11:00 exacto cierra a las 12:00.
    payments = [
        pay(1, 2, utc(2026, 12, 19, 15, 10)),
        pay(2, 2, utc(2026, 12, 19, 15, 50)),
        pay(3, 2, utc(2026, 12, 19, 16, 0)),
    ]

    credits = settle(payments, CATALOG).credits

    assert [(c.credit_time, c.transaction_count) for c in credits] == [("110000", 2), ("120000", 1)]
    assert {c.status for c in credits} == {CreditStatus.SCHEDULED}
    assert {c.credit_mode for c in credits} == {"BACKGROUND"}


def test_batch_groups_by_service_and_cutoff_day():
    payments = [
        pay(1, 3, utc(2026, 12, 19, 11, 0)),  # 06:00, antes del corte
        pay(2, 3, utc(2026, 12, 19, 20, 0)),  # 15:00, antes del corte
        pay(3, 3, utc(2026, 12, 20, 3, 30)),  # 22:30 del 19, después del corte
    ]

    credits = settle(payments, CATALOG).credits

    assert [(c.credit_date, c.credit_time, c.transaction_count) for c in credits] == [
        (date(2026, 12, 19), "220000", 2),
        (date(2026, 12, 20), "220000", 1),
    ]
    assert {c.status for c in credits} == {CreditStatus.SCHEDULED}


def test_different_services_never_share_a_credit():
    payments = [pay(1, 2, utc(2026, 12, 19, 15, 10)), pay(2, 3, utc(2026, 12, 19, 15, 10))]

    credits = settle(payments, CATALOG).credits

    assert sorted(c.service_id for c in credits) == [2, 3]


def test_credit_id_is_c_plus_the_first_payment_of_the_group_by_time():
    later = pay(1, 2, utc(2026, 12, 19, 15, 40))
    earlier = pay(2, 2, utc(2026, 12, 19, 15, 5))

    credit = settle([later, earlier], CATALOG).credits[0]

    assert credit.credit_id == f"C{earlier.payment_id}"


def test_credits_add_up_to_their_transactions_and_transactions_point_to_them():
    payments = [
        pay(
            n,
            service,
            utc(2026, 12, 19, 14 + n % 8, n),
            periods=("202611", "202612"),
            amount="33.33",
        )
        for n, service in enumerate([1, 2, 3] * 7, start=1)
    ]

    settlement = settle(payments, CATALOG)

    credit_by_id = {credit.credit_id: credit for credit in settlement.credits}
    transactions = [t for payment in settlement.payments for t in payment.transactions]
    assert len(settlement.payments) == len(payments)
    assert all(t.credit_id in credit_by_id for t in transactions)
    for credit_id, credit in credit_by_id.items():
        own = [t for t in transactions if t.credit_id == credit_id]
        assert credit.transaction_count == len(own)
        assert credit.gross_amount == sum(t.amount for t in own)
        assert credit.commission_amount == sum(t.commission_amount for t in own)
        assert credit.net_amount == credit.gross_amount - credit.commission_amount
        assert credit.account_id == 1
        assert credit.currency == "PEN"
    assert sum(c.gross_amount for c in settlement.credits) == Decimal("33.33") * len(transactions)
    assert len(credit_by_id) == len(settlement.credits)
