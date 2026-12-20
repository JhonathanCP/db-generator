"""Eventos (JSONL, en lugar del tópico) -> t11 -> los dos broads, agregados en dos pasadas."""

import pytest
from broad_data import (
    DATALAKE_BYTES,
    DATALAKE_RELATIVE_PATH,
    FIXED_BYTES,
    FIXED_RELATIVE_PATH,
    PAYMENT_ONE_FIRST,
    PAYMENT_ONE_SECOND,
    PAYMENT_TWO,
    as_jsonl,
)
from pipeline_wiring import REPOSITORY_ROOT, local_appender, local_settings

from db_generator.application.append_pending_broads import AppendPendingBroads
from db_generator.infrastructure.bootstrap import build_pending_broads
from db_generator.infrastructure.spark_append_ledger import SparkAppendLedger

DEFINITIONS = ["broad_fijo", "broad_datalake"]
FIXED_LINE = len(FIXED_BYTES) // 3
FIRST_PASS_EVENTS = [PAYMENT_ONE_FIRST, PAYMENT_ONE_SECOND]
SECOND_PASS_EVENTS = [PAYMENT_TWO]


@pytest.fixture
def output(tmp_path):
    return tmp_path / "out"


@pytest.fixture
def receive(ingest_events, events_dir):
    """Deja eventos en el tópico de prueba y los ingiere: llegan juntos, en una misma ingesta."""
    batches = iter(range(1, 100))

    def run(events):
        (events_dir / f"events{next(batches)}.jsonl").write_text(as_jsonl(events), encoding="utf-8")
        ingest_events()

    return run


@pytest.fixture
def pass_(spark, output):
    settings = local_settings(output)
    return lambda: build_pending_broads(spark, settings, REPOSITORY_ROOT).execute(DEFINITIONS)


def test_the_first_pass_creates_both_broads_with_the_exact_bytes(receive, pass_, output):
    receive([*FIRST_PASS_EVENTS, *SECOND_PASS_EVENTS])

    result = pass_()

    assert [(b.definition, b.records) for b in result.appended] == [
        ("broad_fijo", 3),
        ("broad_datalake", 3),
    ]
    assert (output / FIXED_RELATIVE_PATH).read_bytes() == FIXED_BYTES
    assert (output / DATALAKE_RELATIVE_PATH).read_bytes() == DATALAKE_BYTES


def test_a_second_pass_keeps_the_first_bytes_and_has_every_transaction_once(receive, pass_, output):
    receive(FIRST_PASS_EVENTS)
    pass_()
    first_fixed = (output / FIXED_RELATIVE_PATH).read_bytes()
    first_datalake = (output / DATALAKE_RELATIVE_PATH).read_bytes()
    receive(SECOND_PASS_EVENTS)

    result = pass_()

    fixed = (output / FIXED_RELATIVE_PATH).read_bytes()
    datalake = (output / DATALAKE_RELATIVE_PATH).read_bytes()
    assert [b.records for b in result.appended] == [1, 1]
    assert [b.file_size for b in result.appended] == [len(FIXED_BYTES), len(DATALAKE_BYTES)]
    assert len(first_fixed) == 2 * FIXED_LINE
    assert fixed.startswith(first_fixed)
    assert datalake.startswith(first_datalake)
    assert (fixed, datalake) == (FIXED_BYTES, DATALAKE_BYTES)


def test_a_repeated_transaction_that_arrives_later_is_not_added_again(receive, pass_, output):
    receive(FIRST_PASS_EVENTS)
    pass_()
    receive([*SECOND_PASS_EVENTS, PAYMENT_ONE_FIRST])

    result = pass_()

    assert [b.records for b in result.appended] == [1, 1]
    assert (output / FIXED_RELATIVE_PATH).read_bytes() == FIXED_BYTES


def test_a_repeated_transaction_alone_adds_nothing_and_leaves_the_files_untouched(
    receive, pass_, output
):
    receive([*FIRST_PASS_EVENTS, *SECOND_PASS_EVENTS])
    pass_()
    before = (output / FIXED_RELATIVE_PATH).stat().st_mtime_ns
    receive([PAYMENT_ONE_FIRST])

    result = pass_()

    assert [(b.records, b.file_size) for b in result.appended] == [
        (0, len(FIXED_BYTES)),
        (0, len(DATALAKE_BYTES)),
    ]
    assert (output / FIXED_RELATIVE_PATH).stat().st_mtime_ns == before
    assert pass_().appended == ()


def test_a_pass_without_news_does_nothing(receive, pass_):
    receive(FIRST_PASS_EVENTS)
    pass_()

    assert pass_().appended == ()


class LedgerThatFailsToRecordOnce:
    """Simula el corte entre escribir el archivo y registrar la pasada."""

    def __init__(self, ledger):
        self._ledger = ledger
        self.fail_next_record = False

    def pending(self, definition):
        return self._ledger.pending(definition)

    def record(self, definition, pending, result):
        if self.fail_next_record:
            self.fail_next_record = False
            raise RuntimeError("se cayó antes de registrar")
        self._ledger.record(definition, pending, result)


def test_a_cut_between_writing_and_recording_does_not_duplicate_payments(spark, receive, output):
    ledger = LedgerThatFailsToRecordOnce(SparkAppendLedger(spark, "spark_catalog"))
    appender = local_appender(spark, "spark_catalog", output, REPOSITORY_ROOT / "definitions")
    use_case = AppendPendingBroads(appender, ledger)
    receive(FIRST_PASS_EVENTS)
    use_case.execute(["broad_fijo"])
    receive(SECOND_PASS_EVENTS)
    ledger.fail_next_record = True

    with pytest.raises(RuntimeError, match="antes de registrar"):
        use_case.execute(["broad_fijo"])

    assert (output / FIXED_RELATIVE_PATH).read_bytes() == FIXED_BYTES  # ya estaba escrito
    result = use_case.execute(["broad_fijo"])

    assert [b.records for b in result.appended] == [1]
    assert (output / FIXED_RELATIVE_PATH).read_bytes() == FIXED_BYTES
    assert use_case.execute(["broad_fijo"]).appended == ()
