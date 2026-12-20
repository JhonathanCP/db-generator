from in_memory_broads import (
    DAY_ONE,
    InMemoryArrivals,
    InMemoryDefinitions,
    InMemoryLedger,
    InMemoryLineEngine,
    InMemoryStorage,
)

from db_generator.application.append_pending_broads import AppendPendingBroads
from db_generator.application.append_transactions import AppendTransactions
from db_generator.application.ports import AppendResult
from db_generator.application.rebuild_broad import RebuildBroad

LINE_ONE = b"001Ana   \n"
LINE_TWO = b"002Luis  \n"
LINE_THREE = b"003Rosa  \n"
PATH = "fijo/20240305.txt"


def make():
    arrivals = InMemoryArrivals()
    storage = InMemoryStorage()
    ledger = InMemoryLedger(arrivals)
    appender = AppendTransactions(
        InMemoryDefinitions("fijo"), InMemoryLineEngine(arrivals), storage
    )
    return (
        arrivals,
        storage,
        ledger,
        RebuildBroad(appender, ledger),
        AppendPendingBroads(appender, ledger),
    )


def test_rebuilds_from_scratch_a_file_that_was_lost_or_modified():
    arrivals, storage, _, rebuild, _ = make()
    arrivals.receive(DAY_ONE, 10, LINE_ONE)
    arrivals.receive(DAY_ONE, 20, LINE_TWO)
    storage.files[PATH] = b"modificado a mano, largo y sin sentido\n"

    result = rebuild.execute("fijo", DAY_ONE)

    assert result == AppendResult("memoria://fijo/20240305.txt", records=2, file_size=20)
    assert storage.files[PATH] == LINE_ONE + LINE_TWO


def test_rebuilds_a_day_without_transactions_as_an_empty_file():
    _, storage, _, rebuild, _ = make()

    result = rebuild.execute("fijo", DAY_ONE)

    assert (result.records, result.file_size) == (0, 0)
    assert storage.files[PATH] == b""


def test_the_rebuild_is_recorded_with_everything_received_so_far():
    arrivals, _, ledger, rebuild, _ = make()
    arrivals.receive(DAY_ONE, 10, LINE_ONE)
    arrivals.receive(DAY_ONE, 20, LINE_TWO)

    result = rebuild.execute("fijo", DAY_ONE)

    [(definition, whole_day, recorded)] = ledger.recorded
    assert (definition, whole_day.window.ingested_after, whole_day.window.ingested_until) == (
        "fijo",
        0,
        20,
    )
    assert (whole_day.confirmed_bytes, recorded) == (0, result)


def test_the_next_pass_continues_after_the_rebuilt_file():
    arrivals, storage, ledger, rebuild, pass_ = make()
    arrivals.receive(DAY_ONE, 10, LINE_ONE)
    pass_.execute(["fijo"])
    storage.files.clear()  # se perdió el archivo
    rebuild.execute("fijo", DAY_ONE)
    arrivals.receive(DAY_ONE, 30, LINE_THREE)

    result = pass_.execute(["fijo"])

    assert [(b.records, b.file_size) for b in result.appended] == [(1, 20)]
    assert storage.files[PATH] == LINE_ONE + LINE_THREE
    assert ledger.pending("fijo") == []
