from datetime import datetime, time

import pytest

from payment_simulator.domain.credit_schedule import (
    BackgroundCredit,
    BatchCredit,
    CreditMode,
    OnlineCredit,
    credit_rule_for,
)
from payment_simulator.domain.errors import InvalidCreditConfigError
from payment_simulator.domain.lima_time import LIMA
from simulator_samples import config


def lima(hour: int, minute: int = 0, second: int = 0, day: int = 19) -> datetime:
    return datetime(2026, 12, day, hour, minute, second, tzinfo=LIMA)


def test_online_credits_at_the_same_instant():
    assert OnlineCredit().credit_moment(lima(10, 30, 15)) == lima(10, 30, 15)


@pytest.mark.parametrize(
    ("paid_at", "expected"),
    [
        (lima(10, 30), lima(11)),
        (lima(10, 59, 59), lima(11)),
        (lima(0, 0, 0), lima(1)),
        (lima(23, 59, 59), lima(0, day=20)),
    ],
)
def test_background_credits_at_the_close_of_the_cycle(paid_at, expected):
    assert BackgroundCredit(60).credit_moment(paid_at) == expected


def test_background_payment_exactly_on_the_limit_goes_to_the_next_cycle():
    assert BackgroundCredit(60).credit_moment(lima(11)) == lima(12)


def test_background_cycles_of_fifteen_minutes_are_counted_from_midnight():
    assert BackgroundCredit(15).credit_moment(lima(10, 14, 59)) == lima(10, 15)
    assert BackgroundCredit(15).credit_moment(lima(10, 15)) == lima(10, 30)


def test_background_last_cycle_of_the_day_is_cut_at_midnight():
    # 1440 no es múltiplo de 7: el último ciclo del día queda incompleto.
    assert BackgroundCredit(7).credit_moment(lima(23, 58)) == lima(0, day=20)


@pytest.mark.parametrize(
    ("paid_at", "expected"),
    [
        (lima(6), lima(22)),
        (lima(21, 59, 59), lima(22)),
        (lima(22), lima(22, day=20)),
        (lima(23, 59, 59), lima(22, day=20)),
    ],
)
def test_batch_credits_at_todays_cutoff_if_paid_before_it_else_tomorrows(paid_at, expected):
    assert BatchCredit(time(22, 0)).credit_moment(paid_at) == expected


def test_rule_is_chosen_by_mode():
    assert credit_rule_for(CreditMode.ONLINE, None, None) == OnlineCredit()
    assert credit_rule_for(CreditMode.BACKGROUND, 60, None) == BackgroundCredit(60)
    assert credit_rule_for(CreditMode.BATCH, None, "22:00") == BatchCredit(time(22, 0))


@pytest.mark.parametrize("interval", [None, 0, -5, 1441])
def test_background_requires_a_valid_interval(interval):
    with pytest.raises(InvalidCreditConfigError, match="BACKGROUND"):
        credit_rule_for(CreditMode.BACKGROUND, interval, None)


@pytest.mark.parametrize("cutoff", [None, "", "25:00", "22", "las diez"])
def test_batch_requires_a_valid_cutoff(cutoff):
    with pytest.raises(InvalidCreditConfigError, match="BATCH"):
        credit_rule_for(CreditMode.BATCH, None, cutoff)


def test_service_config_rejects_an_unknown_mode():
    with pytest.raises(InvalidCreditConfigError, match="MENSUAL"):
        config(1, "MENSUAL").credit_rule()
