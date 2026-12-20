import pytest
from in_memory_broads import (
    DAY_ONE,
    DAY_TWO,
    InMemoryArrivals,
    InMemoryDefinitions,
    InMemoryLedger,
    InMemoryLineEngine,
    InMemoryStorage,
)

from db_generator.application.append_pending_broads import (
    AppendedBroad,
    AppendPendingBroads,
    BroadFailure,
)
from db_generator.application.append_transactions import AppendTransactions
from db_generator.domain.errors import InvalidValueError

LINE_ONE = b"001Ana   \n"
LINE_TWO = b"002Luis  \n"
LINE_THREE = b"003Rosa  \n"


class World:
    """Lo recibido, los archivos y el registro, con los casos de uso reales encima."""

    def __init__(self) -> None:
        self.arrivals = InMemoryArrivals()
        self.engine = InMemoryLineEngine(self.arrivals)
        self.storage = InMemoryStorage()
        self.ledger = InMemoryLedger(self.arrivals)
        appender = AppendTransactions(
            InMemoryDefinitions("fijo", "lake"), self.engine, self.storage
        )
        self.use_case = AppendPendingBroads(appender, self.ledger)


@pytest.fixture
def world():
    return World()


def test_appends_and_records_every_pending_day_of_every_definition(world):
    world.arrivals.receive(DAY_ONE, 10, LINE_ONE)
    world.arrivals.receive(DAY_TWO, 20, LINE_TWO)

    result = world.use_case.execute(["fijo", "lake"])

    assert result.failures == ()
    assert result.appended == (
        AppendedBroad("fijo", DAY_ONE, 1, 10, "memoria://fijo/20240305.txt"),
        AppendedBroad("fijo", DAY_TWO, 1, 10, "memoria://fijo/20240306.txt"),
        AppendedBroad("lake", DAY_ONE, 1, 10, "memoria://lake/20240305.txt"),
        AppendedBroad("lake", DAY_TWO, 1, 10, "memoria://lake/20240306.txt"),
    )
    assert [(name, p.window.payment_date) for name, p, _ in world.ledger.recorded] == [
        ("fijo", DAY_ONE),
        ("fijo", DAY_TWO),
        ("lake", DAY_ONE),
        ("lake", DAY_TWO),
    ]


def test_without_pending_days_nothing_is_written(world):
    result = world.use_case.execute(["fijo", "lake"])

    assert (result.appended, result.failures) == ((), ())
    assert world.storage.files == {}
    assert world.ledger.recorded == []


def test_a_second_pass_without_news_does_nothing(world):
    world.arrivals.receive(DAY_ONE, 10, LINE_ONE)
    world.use_case.execute(["fijo"])
    recorded = len(world.ledger.recorded)

    result = world.use_case.execute(["fijo"])

    assert result.appended == ()
    assert len(world.ledger.recorded) == recorded


def test_a_new_transaction_is_added_after_what_the_file_already_had(world):
    world.arrivals.receive(DAY_ONE, 10, LINE_ONE)
    world.use_case.execute(["fijo"])
    world.arrivals.receive(DAY_ONE, 20, LINE_TWO)

    result = world.use_case.execute(["fijo"])

    assert [(b.records, b.file_size) for b in result.appended] == [(1, 20)]
    assert world.storage.files["fijo/20240305.txt"] == LINE_ONE + LINE_TWO


def test_a_transaction_that_arrives_while_appending_waits_for_the_next_pass(world):
    world.arrivals.receive(DAY_ONE, 10, LINE_ONE)
    render = world.engine.render

    def receiving_meanwhile(definition, window):
        world.arrivals.receive(DAY_ONE, 11, LINE_TWO)
        return render(definition, window)

    world.engine.render = receiving_meanwhile
    world.use_case.execute(["fijo"])
    assert world.storage.files["fijo/20240305.txt"] == LINE_ONE

    world.engine.render = render
    world.use_case.execute(["fijo"])

    # La segunda ventana empieza donde terminó la primera: sin huecos ni solapes.
    assert [(w.ingested_after, w.ingested_until) for w in world.engine.windows] == [
        (0, 10),
        (10, 11),
    ]
    assert world.storage.files["fijo/20240305.txt"] == LINE_ONE + LINE_TWO


def test_a_day_that_fails_does_not_block_the_others_and_stays_pending(world):
    world.arrivals.receive(DAY_ONE, 10, LINE_ONE)
    world.arrivals.receive(DAY_TWO, 20, LINE_TWO)
    error = InvalidValueError("Campo 'nombre': el valor excede la longitud (6).")
    render = world.engine.render

    def failing_on_day_one(definition, window):
        if window.payment_date == DAY_ONE:
            raise error
        return render(definition, window)

    world.engine.render = failing_on_day_one

    result = world.use_case.execute(["fijo"])

    assert result.failures == (BroadFailure("fijo", DAY_ONE, str(error)),)
    assert [b.payment_date for b in result.appended] == [DAY_TWO]
    assert [p.window.payment_date for p in world.ledger.pending("fijo")] == [DAY_ONE]


def test_infrastructure_errors_propagate_and_nothing_is_recorded_for_that_day(world):
    world.arrivals.receive(DAY_ONE, 10, LINE_ONE)
    world.engine.failure = RuntimeError("sin acceso al volumen")

    with pytest.raises(RuntimeError, match="sin acceso"):
        world.use_case.execute(["fijo"])

    assert world.ledger.recorded == []


def test_a_cut_between_writing_and_recording_does_not_duplicate_lines(world):
    world.arrivals.receive(DAY_ONE, 10, LINE_ONE)
    world.use_case.execute(["fijo"])
    world.arrivals.receive(DAY_ONE, 20, LINE_TWO)
    world.ledger.failure = RuntimeError("se cayó antes de registrar")

    with pytest.raises(RuntimeError, match="antes de registrar"):
        world.use_case.execute(["fijo"])

    assert world.storage.files["fijo/20240305.txt"] == LINE_ONE + LINE_TWO  # ya escrito
    world.ledger.failure = None
    world.arrivals.receive(DAY_ONE, 30, LINE_THREE)

    result = world.use_case.execute(["fijo"])

    assert world.storage.files["fijo/20240305.txt"] == LINE_ONE + LINE_TWO + LINE_THREE
    assert [(b.records, b.file_size) for b in result.appended] == [(2, 30)]
