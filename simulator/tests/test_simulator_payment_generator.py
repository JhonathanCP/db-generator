from collections import Counter
from dataclasses import replace
from datetime import date, time
from itertools import pairwise

import pytest

from payment_simulator.application.payment_generator import PaymentGenerator
from payment_simulator.domain.payment import DebtStatus
from simulator_samples import PROCESS_DATE, generated_catalog, switch_off_service_channels


def generate(catalog, payments=400, first_customer=1, seed="semilla"):
    return PaymentGenerator(catalog).generate(PROCESS_DATE, payments, first_customer, seed)


@pytest.fixture(scope="module")
def catalog():
    return generated_catalog(60)


def test_same_seed_gives_the_same_collection_and_another_seed_a_different_one(catalog):
    assert generate(catalog) == generate(catalog)
    assert generate(catalog) != generate(catalog, seed="otra")


def test_there_is_one_payment_per_paying_customer_and_fifteen_percent_extra_do_not_pay(catalog):
    result = generate(catalog, payments=400)

    assert len(result.payments) == 400
    customers = {d.customer_code for d in result.debts}
    paying = {p.customer_code for p in result.payments}
    assert len(customers) == 460
    assert len(customers - paying) == 60
    assert {d.status for d in result.debts if d.customer_code in paying} == {DebtStatus.PAID}
    assert {d.status for d in result.debts if d.customer_code not in paying} == {DebtStatus.PENDING}


def test_only_paid_debts_point_to_their_payment(catalog):
    result = generate(catalog)

    payment_by_id = {p.payment_id: p for p in result.payments}
    for debt in result.debts:
        if debt.status is DebtStatus.PAID:
            payment = payment_by_id[debt.payment_id]
            assert debt.customer_code == payment.customer_code
            assert debt.debt_id in {t.debt_id for t in payment.transactions}
        else:
            assert debt.payment_id is None


def test_debts_are_consecutive_months_ending_in_the_month_of_the_date(catalog):
    result = generate(catalog)

    debts_by_customer: dict[str, list] = {}
    for debt in result.debts:
        debts_by_customer.setdefault(debt.customer_code, []).append(debt)
    sizes = Counter(len(debts) for debts in debts_by_customer.values())
    assert set(sizes) == {1, 2, 3, 4}
    assert sizes[1] > sizes[2] > sizes[4]
    for debts in debts_by_customer.values():
        assert debts[-1].period == "202612"
        periods = [int(d.period) for d in debts]
        assert periods == sorted(periods)
        assert all(
            later - earlier in (1, 89)  # de diciembre a enero cambia el año
            for earlier, later in pairwise(periods)
        )
        assert all(d.issued_date == PROCESS_DATE for d in debts)
        assert all(d.due_date.day == 15 for d in debts)


def test_periods_cross_the_year_boundary_in_january(catalog):
    result = PaymentGenerator(catalog).generate(date(2027, 1, 10), 300, 1, "x")

    assert {"202701", "202612"} <= {d.period for d in result.debts}


def test_amounts_are_between_fifteen_and_nine_hundred_with_two_decimals(catalog):
    result = generate(catalog)

    assert all(15 <= d.amount <= 900 for d in result.debts)
    assert all(d.amount.as_tuple().exponent == -2 for d in result.debts)


def test_every_payment_uses_a_channel_enabled_for_its_service(catalog):
    result = generate(catalog)

    for payment in result.payments:
        enabled = {c.channel_id for c in catalog.enabled_channels(payment.service_id)}
        assert payment.channel_id in enabled


def test_payments_happen_between_six_and_midnight_in_lima(catalog):
    result = generate(catalog)

    assert all(p.payment_date == PROCESS_DATE for p in result.payments)
    assert all(time(6, 0, 0) <= p.paid_at.time() <= time(23, 59, 59) for p in result.payments)


def test_totals_and_net_amounts_add_up(catalog):
    for payment in generate(catalog).payments:
        assert payment.total_amount == sum(t.amount for t in payment.transactions)
        assert payment.transaction_count == len(payment.transactions)
        assert all(t.net_amount + t.commission_amount == t.amount for t in payment.transactions)
        assert all(0 <= t.commission_amount <= t.amount for t in payment.transactions)


def test_customer_numbers_are_global_and_start_where_asked(catalog):
    result = generate(catalog, payments=100, first_customer=501)

    numbers = {int(d.customer_code[-7:]) for d in result.debts}
    assert numbers == set(range(501, 501 + 115))
    assert all(p.payment_id == f"P20261219{int(p.customer_code[-7:]):07d}" for p in result.payments)


def test_a_switched_off_service_channel_company_or_service_receives_no_payments(catalog):
    busiest = Counter(p.service_id for p in generate(catalog).payments).most_common(1)[0][0]
    service = catalog.service(busiest)

    without_service = replace(
        catalog,
        services=tuple(
            replace(s, active=False) if s.service_id == busiest else s for s in catalog.services
        ),
    )
    without_company = replace(
        catalog,
        companies=tuple(
            replace(c, active=False) if c.company_id == service.company_id else c
            for c in catalog.companies
        ),
    )
    without_channel = switch_off_service_channels(catalog, busiest)

    assert busiest not in {p.service_id for p in generate(without_service).payments}
    assert busiest not in {p.service_id for p in generate(without_channel).payments}
    company_services = {
        s.service_id for s in catalog.services if s.company_id == service.company_id
    }
    assert not company_services & {p.service_id for p in generate(without_company).payments}


def test_a_switched_off_channel_of_a_service_is_never_used_for_it(catalog):
    victim = catalog.enabled_channels(1)[0]
    links = tuple(
        replace(link, enabled=False)
        if (link.service_id, link.channel_id) == (1, victim.channel_id)
        else link
        for link in catalog.service_channels
    )
    switched = replace(catalog, service_channels=links)

    used = {(p.service_id, p.channel_id) for p in generate(switched, payments=2000).payments}

    assert (1, victim.channel_id) not in used
    assert any(service_id == 1 for service_id, _ in used)
