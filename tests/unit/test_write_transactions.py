import pytest
from in_memory_broads import (
    DAY_ONE,
    InMemoryArrivals,
    InMemoryDefinitions,
    InMemoryLineEngine,
    InMemoryStorage,
)

from db_generator.application.ports import (
    DeliveryResult,
    LineBlock,
    PendingDelivery,
    TransactionWindow,
)
from db_generator.application.write_transactions import WriteTransactions
from db_generator.domain.errors import (
    FileOutOfSyncError,
    InvalidDefinitionError,
    InvalidValueError,
)

PATH = "demo/20240305.txt"


def pending(after: int, until: int, confirmed_bytes: int = 0, sequence: int = 0) -> PendingDelivery:
    window = TransactionWindow(DAY_ONE, after, until)
    return PendingDelivery(window, sequence=sequence, confirmed_bytes=confirmed_bytes)


@pytest.fixture
def arrivals():
    arrivals = InMemoryArrivals()
    arrivals.receive(DAY_ONE, 10, b"001Ana   \n")
    arrivals.receive(DAY_ONE, 20, b"002Luis  \n")
    arrivals.receive(DAY_ONE, 30, b"003Rosa  \n")
    return arrivals


@pytest.fixture
def engine(arrivals):
    return InMemoryLineEngine(arrivals)


@pytest.fixture
def storage():
    return InMemoryStorage()


@pytest.fixture
def appender(engine, storage):
    return WriteTransactions(InMemoryDefinitions("demo"), engine, storage)


def test_the_first_pass_creates_the_file_and_reports_what_it_stored(appender, storage):
    result = appender.execute("demo", pending(0, 30))

    assert result == DeliveryResult(f"memoria://{PATH}", records=3, file_size=30)
    assert storage.files[PATH] == b"001Ana   \n002Luis  \n003Rosa  \n"


def test_a_later_pass_adds_only_the_new_transactions_after_the_confirmed_bytes(appender, storage):
    appender.execute("demo", pending(0, 20))

    result = appender.execute("demo", pending(20, 30, confirmed_bytes=20))

    assert (result.records, result.file_size) == (1, 30)
    assert storage.files[PATH] == b"001Ana   \n002Luis  \n003Rosa  \n"


def test_the_engine_gets_the_window_and_the_storage_the_path_of_the_day(appender, engine):
    window = pending(10, 30)

    appender.execute("demo", window)

    assert engine.windows == [window.window]


def test_records_are_counted_from_the_blocks_not_from_their_number(storage):
    class TwoLinesPerBlock:
        def render(self, definition, window):
            yield LineBlock(b"001Ana   \n002Luis  \n", 2)
            yield LineBlock(b"003Rosa  \n", 1)

    appender = WriteTransactions(InMemoryDefinitions("demo"), TwoLinesPerBlock(), storage)

    assert appender.execute("demo", pending(0, 30)).records == 3


def test_a_window_without_news_keeps_the_file_as_it_was(appender, storage):
    appender.execute("demo", pending(0, 30))

    result = appender.execute("demo", pending(30, 30, confirmed_bytes=30))

    assert (result.records, result.file_size) == (0, 30)
    assert len(storage.files[PATH]) == 30


def test_what_the_file_had_after_the_confirmed_bytes_is_replaced(appender, storage):
    appender.execute("demo", pending(0, 30))  # una pasada que no llegó a registrarse

    result = appender.execute("demo", pending(0, 30, confirmed_bytes=0))

    assert result.file_size == 30
    assert storage.files[PATH] == b"001Ana   \n002Luis  \n003Rosa  \n"


def test_an_invalid_value_reports_the_cause_and_leaves_the_file_as_it_was(
    appender, engine, storage
):
    appender.execute("demo", pending(0, 20))
    engine.failure = InvalidValueError("Registro 1: Campo 'id': el valor no es válido.")

    with pytest.raises(InvalidValueError, match=r"Registro 1: Campo 'id'"):
        appender.execute("demo", pending(20, 30, confirmed_bytes=20))

    assert storage.files[PATH] == b"001Ana   \n002Luis  \n"


def test_a_file_that_is_not_what_the_last_pass_left_is_reported(appender):
    with pytest.raises(FileOutOfSyncError, match="Se esperaban 20 bytes y hay 0"):
        appender.execute("demo", pending(20, 30, confirmed_bytes=20))


def test_unknown_definition_is_reported(appender):
    with pytest.raises(InvalidDefinitionError, match="otra"):
        appender.execute("otra", pending(0, 30))


def test_a_file_with_fewer_transactions_than_received_is_not_extended(appender, storage):
    appender.execute("demo", pending(0, 20))
    before = dict(storage.files)
    incomplete = PendingDelivery(
        TransactionWindow(DAY_ONE, 20, 30),
        confirmed_bytes=20,
        delivered_records=2,
        skipped_records=1,
    )

    with pytest.raises(FileOutOfSyncError, match=r"Se entregaron 2 transacciones.*recibieron 3"):
        appender.execute("demo", incomplete)

    assert storage.files == before


def test_a_numbered_delivery_goes_to_its_own_file_and_leaves_the_others_alone(appender, storage):
    appender.execute("demo", pending(0, 10, sequence=1))

    result = appender.execute("demo", pending(10, 30, sequence=2))

    assert result == DeliveryResult("memoria://demo/20240305_002.txt", records=2, file_size=20)
    assert storage.files == {
        "demo/20240305_001.txt": b"001Ana   \n",
        "demo/20240305_002.txt": b"002Luis  \n003Rosa  \n",
    }


def test_a_numbered_delivery_that_was_cut_before_recording_is_replaced(appender, storage):
    appender.execute("demo", pending(0, 20, sequence=1))  # no llegó a registrarse

    result = appender.execute("demo", pending(0, 30, sequence=1))

    assert (result.records, result.file_size) == (3, 30)
    assert storage.files["demo/20240305_001.txt"] == b"001Ana   \n002Luis  \n003Rosa  \n"
