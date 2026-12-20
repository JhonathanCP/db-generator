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

from db_generator.application.write_pending_broads import (
    BroadFailure,
    WritePendingBroads,
    WrittenBroad,
)
from db_generator.application.write_transactions import WriteTransactions
from db_generator.domain.errors import InvalidValueError

LINE_ONE = b"001Ana   \n"
LINE_TWO = b"002Luis  \n"
LINE_THREE = b"003Rosa  \n"


class World:
    """Lo recibido, los archivos y el registro, con los casos de uso reales encima."""

    def __init__(self, new_only: bool = False) -> None:
        self.arrivals = InMemoryArrivals()
        self.engine = InMemoryLineEngine(self.arrivals)
        self.storage = InMemoryStorage()
        self.ledger = InMemoryLedger(self.arrivals, new_only)
        writer = WriteTransactions(InMemoryDefinitions("fijo", "lake"), self.engine, self.storage)
        self.use_case = WritePendingBroads(writer, self.ledger)


@pytest.fixture
def world():
    return World()


@pytest.fixture
def new_only_world():
    return World(new_only=True)


def test_appends_and_records_every_pending_day_of_every_definition(world):
    world.arrivals.receive(DAY_ONE, 10, LINE_ONE)
    world.arrivals.receive(DAY_TWO, 20, LINE_TWO)

    result = world.use_case.execute(["fijo", "lake"])

    assert result.failures == ()
    assert result.written == (
        WrittenBroad("fijo", DAY_ONE, 1, 10, "memoria://fijo/20240305.txt"),
        WrittenBroad("fijo", DAY_TWO, 1, 10, "memoria://fijo/20240306.txt"),
        WrittenBroad("lake", DAY_ONE, 1, 10, "memoria://lake/20240305.txt"),
        WrittenBroad("lake", DAY_TWO, 1, 10, "memoria://lake/20240306.txt"),
    )
    assert [(name, p.window.payment_date) for name, p, _ in world.ledger.recorded] == [
        ("fijo", DAY_ONE),
        ("fijo", DAY_TWO),
        ("lake", DAY_ONE),
        ("lake", DAY_TWO),
    ]


def test_without_pending_days_nothing_is_written(world):
    result = world.use_case.execute(["fijo", "lake"])

    assert (result.written, result.failures) == ((), ())
    assert world.storage.files == {}
    assert world.ledger.recorded == []


def test_a_second_pass_without_news_does_nothing(world):
    world.arrivals.receive(DAY_ONE, 10, LINE_ONE)
    world.use_case.execute(["fijo"])
    recorded = len(world.ledger.recorded)

    result = world.use_case.execute(["fijo"])

    assert result.written == ()
    assert len(world.ledger.recorded) == recorded


def test_a_new_transaction_is_added_after_what_the_file_already_had(world):
    world.arrivals.receive(DAY_ONE, 10, LINE_ONE)
    world.use_case.execute(["fijo"])
    world.arrivals.receive(DAY_ONE, 20, LINE_TWO)

    result = world.use_case.execute(["fijo"])

    assert [(b.records, b.file_size) for b in result.written] == [(1, 20)]
    assert world.storage.files["fijo/20240305.txt"] == LINE_ONE + LINE_TWO


def test_a_transaction_that_arrives_while_writing_waits_for_the_next_pass(world):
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
    assert [b.payment_date for b in result.written] == [DAY_TWO]
    assert [p.window.payment_date for p in world.ledger.review("fijo").pending] == [DAY_ONE]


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
    assert [(b.records, b.file_size) for b in result.written] == [(2, 30)]


def test_the_review_is_closed_with_the_last_arrival_seen(world):
    world.arrivals.receive(DAY_ONE, 10, LINE_ONE)
    world.arrivals.receive(DAY_TWO, 25, LINE_TWO)

    world.use_case.execute(["fijo", "lake"])

    assert world.ledger.closed == [("fijo", 25), ("lake", 25)]


def test_a_pass_without_pending_days_does_not_move_the_review(world):
    world.arrivals.receive(DAY_ONE, 10, LINE_ONE)
    world.use_case.execute(["fijo"])
    world.ledger.closed.clear()

    world.use_case.execute(["fijo"])

    assert world.ledger.closed == []


def test_a_day_that_fails_holds_the_review_back_so_it_is_found_again(world):
    world.arrivals.receive(DAY_ONE, 10, LINE_ONE)
    world.arrivals.receive(DAY_TWO, 20, LINE_TWO)
    render = world.engine.render

    def failing_on_day_one(definition, window):
        if window.payment_date == DAY_ONE:
            raise InvalidValueError("Campo 'nombre': el valor excede la longitud (6).")
        return render(definition, window)

    world.engine.render = failing_on_day_one

    world.use_case.execute(["fijo"])

    assert world.ledger.closed == [("fijo", 10)]


def test_new_only_creates_a_numbered_file_per_pass_and_never_touches_the_previous(new_only_world):
    world = new_only_world
    world.arrivals.receive(DAY_ONE, 10, LINE_ONE)
    first = world.use_case.execute(["fijo"])
    first_file = world.storage.files["fijo/20240305_001.txt"]
    world.arrivals.receive(DAY_ONE, 20, LINE_TWO)
    world.arrivals.receive(DAY_ONE, 30, LINE_THREE)

    second = world.use_case.execute(["fijo"])

    assert [(b.location, b.records) for b in first.written] == [
        ("memoria://fijo/20240305_001.txt", 1)
    ]
    assert [(b.location, b.records, b.file_size) for b in second.written] == [
        ("memoria://fijo/20240305_002.txt", 2, 20)
    ]
    assert world.storage.files == {
        "fijo/20240305_001.txt": first_file,
        "fijo/20240305_002.txt": LINE_TWO + LINE_THREE,
    }


def test_new_only_files_of_a_day_together_have_the_same_lines_as_the_incremental_file(world):
    new_only = World(new_only=True)
    for arrival, line in [(10, LINE_ONE), (20, LINE_TWO), (30, LINE_THREE)]:
        for each in (world, new_only):
            each.arrivals.receive(DAY_ONE, arrival, line)
            each.use_case.execute(["fijo"])

    together = b"".join(
        content for path, content in sorted(new_only.storage.files.items()) if "fijo/" in path
    )
    assert sorted(together.splitlines()) == sorted(
        world.storage.files["fijo/20240305.txt"].splitlines()
    )
    assert len(new_only.storage.files) == 3


def test_new_only_pass_without_news_creates_no_file(new_only_world):
    world = new_only_world
    world.arrivals.receive(DAY_ONE, 10, LINE_ONE)
    world.use_case.execute(["fijo"])
    files = dict(world.storage.files)

    result = world.use_case.execute(["fijo"])

    assert result.written == ()
    assert world.storage.files == files


def test_new_only_cut_between_writing_and_recording_does_not_duplicate_lines(new_only_world):
    world = new_only_world
    world.arrivals.receive(DAY_ONE, 10, LINE_ONE)
    world.use_case.execute(["fijo"])
    world.arrivals.receive(DAY_ONE, 20, LINE_TWO)
    world.ledger.failure = RuntimeError("se cayó antes de registrar")

    with pytest.raises(RuntimeError, match="antes de registrar"):
        world.use_case.execute(["fijo"])

    assert world.storage.files["fijo/20240305_002.txt"] == LINE_TWO  # ya escrito
    world.ledger.failure = None
    world.arrivals.receive(DAY_ONE, 30, LINE_THREE)

    result = world.use_case.execute(["fijo"])

    # El número 2 no se registró: se reutiliza y el archivo se reemplaza con todo lo pendiente.
    assert [(b.location, b.records) for b in result.written] == [
        ("memoria://fijo/20240305_002.txt", 2)
    ]
    assert world.storage.files == {
        "fijo/20240305_001.txt": LINE_ONE,
        "fijo/20240305_002.txt": LINE_TWO + LINE_THREE,
    }
    assert world.use_case.execute(["fijo"]).written == ()


def test_new_only_a_day_that_fails_does_not_block_the_others_and_stays_pending(new_only_world):
    world = new_only_world
    world.arrivals.receive(DAY_ONE, 10, LINE_ONE)
    world.arrivals.receive(DAY_TWO, 20, LINE_TWO)
    render = world.engine.render

    def failing_on_day_one(definition, window):
        if window.payment_date == DAY_ONE:
            raise InvalidValueError("Campo 'nombre': el valor excede la longitud (6).")
        return render(definition, window)

    world.engine.render = failing_on_day_one

    result = world.use_case.execute(["fijo"])

    assert [b.payment_date for b in result.written] == [DAY_TWO]
    assert [(p.window.payment_date, p.sequence) for p in world.ledger.review("fijo").pending] == [
        (DAY_ONE, 1)
    ]
