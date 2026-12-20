from datetime import date, datetime

import pytest

from db_generator.application.generate_pending_broads import (
    BroadFailure,
    GeneratedBroad,
    GeneratePendingBroads,
)
from db_generator.application.generation_result import GenerationResult
from db_generator.application.ports import PendingDay
from db_generator.domain.errors import InvalidValueError

DAY_ONE = PendingDay(date(2024, 3, 5), datetime(2024, 3, 5, 10, 0, 0, 123456))
DAY_TWO = PendingDay(date(2024, 3, 6), datetime(2024, 3, 6, 9, 0, 0))


class FakeLedger:
    def __init__(self, pending: dict[str, list[PendingDay]]) -> None:
        self._pending = pending
        self.recorded: list[tuple[str, PendingDay, GenerationResult]] = []

    def pending_days(self, definition: str) -> list[PendingDay]:
        return self._pending.get(definition, [])

    def record(self, definition: str, day: PendingDay, result: GenerationResult) -> None:
        self.recorded.append((definition, day, result))


class FakeGenerator:
    def __init__(self, failures: dict[tuple[str, date], Exception] | None = None) -> None:
        self._failures = failures or {}
        self.calls: list[tuple[str, date]] = []

    def execute(self, definition_name: str, process_date: date) -> GenerationResult:
        self.calls.append((definition_name, process_date))
        if error := self._failures.get((definition_name, process_date)):
            raise error
        return GenerationResult(f"/salida/{definition_name}/{process_date}.txt", 3)


def make(pending, failures=None):
    ledger = FakeLedger(pending)
    generator = FakeGenerator(failures)
    return GeneratePendingBroads(generator, ledger), generator, ledger


def test_generates_and_records_every_pending_day_of_every_definition():
    use_case, generator, ledger = make({"fijo": [DAY_ONE, DAY_TWO], "lake": [DAY_ONE]})

    result = use_case.execute(["fijo", "lake"])

    assert generator.calls == [
        ("fijo", DAY_ONE.payment_date),
        ("fijo", DAY_TWO.payment_date),
        ("lake", DAY_ONE.payment_date),
    ]
    assert result.failures == ()
    assert result.generated == (
        GeneratedBroad("fijo", DAY_ONE.payment_date, 3, "/salida/fijo/2024-03-05.txt"),
        GeneratedBroad("fijo", DAY_TWO.payment_date, 3, "/salida/fijo/2024-03-06.txt"),
        GeneratedBroad("lake", DAY_ONE.payment_date, 3, "/salida/lake/2024-03-05.txt"),
    )
    assert [(name, day) for name, day, _ in ledger.recorded] == [
        ("fijo", DAY_ONE),
        ("fijo", DAY_TWO),
        ("lake", DAY_ONE),
    ]


def test_without_pending_days_nothing_is_generated():
    use_case, generator, ledger = make({})

    result = use_case.execute(["fijo", "lake"])

    assert result.generated == ()
    assert result.failures == ()
    assert generator.calls == []
    assert ledger.recorded == []


def test_a_day_that_fails_does_not_block_the_others_and_stays_pending():
    error = InvalidValueError("Campo 'service_name': el valor excede la longitud del campo (40).")
    use_case, generator, ledger = make(
        {"fijo": [DAY_ONE, DAY_TWO], "lake": [DAY_ONE]},
        failures={("fijo", DAY_ONE.payment_date): error},
    )

    result = use_case.execute(["fijo", "lake"])

    assert result.failures == (BroadFailure("fijo", DAY_ONE.payment_date, str(error)),)
    assert [(item.definition, item.payment_date) for item in result.generated] == [
        ("fijo", DAY_TWO.payment_date),
        ("lake", DAY_ONE.payment_date),
    ]
    assert [(name, day) for name, day, _ in ledger.recorded] == [
        ("fijo", DAY_TWO),
        ("lake", DAY_ONE),
    ]
    assert len(generator.calls) == 3


def test_infrastructure_errors_propagate_and_nothing_is_recorded_for_that_day():
    use_case, _, ledger = make(
        {"fijo": [DAY_ONE, DAY_TWO]},
        failures={("fijo", DAY_ONE.payment_date): RuntimeError("sin acceso al volumen")},
    )

    with pytest.raises(RuntimeError, match="sin acceso"):
        use_case.execute(["fijo"])

    assert ledger.recorded == []
