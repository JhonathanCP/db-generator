from in_memory_broads import (
    DAY_ONE,
    InMemoryArrivals,
    InMemoryDefinitions,
    InMemoryLedger,
    InMemoryLineEngine,
    InMemoryStorage,
)

from db_generator.application.ports import DeliveryResult
from db_generator.application.rebuild_broad import RebuildBroad
from db_generator.application.write_pending_broads import WritePendingBroads
from db_generator.application.write_transactions import WriteTransactions

LINE_ONE = b"001Ana   \n"
LINE_TWO = b"002Luis  \n"
LINE_THREE = b"003Rosa  \n"
PATH = "fijo/20240305.txt"


class World:
    """Lo recibido, los archivos y el registro de un modo, con los casos de uso reales encima."""

    def __init__(self, new_only: bool = False) -> None:
        self.arrivals = InMemoryArrivals()
        self.storage = InMemoryStorage()
        self.ledger = InMemoryLedger(self.arrivals, new_only)
        writer = WriteTransactions(
            InMemoryDefinitions("fijo"), InMemoryLineEngine(self.arrivals), self.storage
        )
        self.rebuild = RebuildBroad(writer, self.ledger)
        self.pass_ = WritePendingBroads(writer, self.ledger)


def test_rebuilds_from_scratch_a_file_that_was_lost_or_modified():
    world = World()
    world.arrivals.receive(DAY_ONE, 10, LINE_ONE)
    world.arrivals.receive(DAY_ONE, 20, LINE_TWO)
    world.storage.files[PATH] = b"modificado a mano, largo y sin sentido\n"

    result = world.rebuild.execute("fijo", DAY_ONE)

    assert result == [DeliveryResult("memoria://fijo/20240305.txt", records=2, file_size=20)]
    assert world.storage.files[PATH] == LINE_ONE + LINE_TWO


def test_rebuilds_a_day_without_transactions_as_an_empty_file():
    world = World()

    [result] = world.rebuild.execute("fijo", DAY_ONE)

    assert (result.records, result.file_size) == (0, 0)
    assert world.storage.files[PATH] == b""


def test_the_rebuild_is_recorded_with_everything_received_so_far():
    world = World()
    world.arrivals.receive(DAY_ONE, 10, LINE_ONE)
    world.arrivals.receive(DAY_ONE, 20, LINE_TWO)

    result = world.rebuild.execute("fijo", DAY_ONE)

    [(definition, whole_day, recorded)] = world.ledger.recorded
    assert (definition, whole_day.window.ingested_after, whole_day.window.ingested_until) == (
        "fijo",
        0,
        20,
    )
    assert (whole_day.confirmed_bytes, [recorded]) == (0, result)


def test_the_next_pass_continues_after_the_rebuilt_file():
    world = World()
    world.arrivals.receive(DAY_ONE, 10, LINE_ONE)
    world.pass_.execute(["fijo"])
    world.storage.files.clear()  # se perdió el archivo
    world.rebuild.execute("fijo", DAY_ONE)
    world.arrivals.receive(DAY_ONE, 30, LINE_THREE)

    result = world.pass_.execute(["fijo"])

    assert [(b.records, b.file_size) for b in result.written] == [(1, 20)]
    assert world.storage.files[PATH] == LINE_ONE + LINE_THREE
    assert world.ledger.review("fijo").pending == ()


def test_new_only_rebuilds_every_registered_file_with_the_window_it_had():
    world = World(new_only=True)
    world.arrivals.receive(DAY_ONE, 10, LINE_ONE)
    world.pass_.execute(["fijo"])
    world.arrivals.receive(DAY_ONE, 20, LINE_TWO)
    world.arrivals.receive(DAY_ONE, 30, LINE_THREE)
    world.pass_.execute(["fijo"])
    world.storage.files.clear()  # se perdieron los dos archivos

    result = world.rebuild.execute("fijo", DAY_ONE)

    assert [(r.location, r.records) for r in result] == [
        ("memoria://fijo/20240305_001.txt", 1),
        ("memoria://fijo/20240305_002.txt", 2),
    ]
    assert world.storage.files == {
        "fijo/20240305_001.txt": LINE_ONE,
        "fijo/20240305_002.txt": LINE_TWO + LINE_THREE,
    }


def test_new_only_rebuild_keeps_the_count_so_the_next_pass_only_brings_the_new():
    world = World(new_only=True)
    world.arrivals.receive(DAY_ONE, 10, LINE_ONE)
    world.arrivals.receive(DAY_ONE, 20, LINE_TWO)
    world.pass_.execute(["fijo"])
    world.rebuild.execute("fijo", DAY_ONE)
    world.arrivals.receive(DAY_ONE, 30, LINE_THREE)

    result = world.pass_.execute(["fijo"])

    assert [(b.location, b.records) for b in result.written] == [
        ("memoria://fijo/20240305_002.txt", 1)
    ]
    assert world.storage.files["fijo/20240305_002.txt"] == LINE_THREE


def test_new_only_rebuild_without_registered_files_has_nothing_to_do():
    world = World(new_only=True)
    world.arrivals.receive(DAY_ONE, 10, LINE_ONE)

    assert world.rebuild.execute("fijo", DAY_ONE) == []
    assert world.storage.files == {}
