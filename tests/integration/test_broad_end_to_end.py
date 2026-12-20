"""Eventos (JSONL, en lugar del tópico) -> t11 -> los dos broads, en cada modo de entrega."""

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
from pipeline_wiring import REPOSITORY_ROOT, local_settings

from db_generator.infrastructure.bootstrap import build_pending_broads
from db_generator.infrastructure.spark_delivery_ledger import SparkDeliveryLedger

DEFINITIONS = ["broad_fijo", "broad_datalake"]
FIXED_LINE = len(FIXED_BYTES) // 3
FIRST_PASS_EVENTS = [PAYMENT_ONE_FIRST, PAYMENT_ONE_SECOND]
SECOND_PASS_EVENTS = [PAYMENT_TWO]
YESTERDAYS_PAYMENT = {
    **PAYMENT_TWO,
    "transaction_id": "TRX000000000000004",
    "payment_date": "2024-03-04",
}


def in_mode(mode, relative_path):
    return f"{mode}/{relative_path}"


def numbered(relative_path, number):
    """La ruta de un archivo de ``new_only``: el número antes de la extensión."""
    stem, extension = relative_path.rsplit(".", 1)
    return f"{stem}_{number:03d}.{extension}"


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
def pass_for(spark, output):
    """Una pasada de los dos broads en el modo pedido."""

    def build(file_mode):
        settings = local_settings(output, file_mode)
        return lambda: build_pending_broads(spark, settings, REPOSITORY_ROOT).execute(DEFINITIONS)

    return build


@pytest.fixture
def pass_(pass_for):
    return pass_for("incremental")


@pytest.fixture
def new_only_pass(pass_for):
    return pass_for("new_only")


@pytest.fixture
def fail_recording_once(monkeypatch):
    """Simula el corte entre escribir el archivo y registrar la pasada."""
    state = {"fail_next": False}
    record = SparkDeliveryLedger.record

    def flaky(self, definition, delivery, result):
        if state["fail_next"]:
            state["fail_next"] = False
            raise RuntimeError("se cayó antes de registrar")
        record(self, definition, delivery, result)

    monkeypatch.setattr(SparkDeliveryLedger, "record", flaky)
    return state


def test_the_first_pass_creates_both_broads_with_the_exact_bytes(receive, pass_, output):
    receive([*FIRST_PASS_EVENTS, *SECOND_PASS_EVENTS])

    result = pass_()

    assert [(b.definition, b.records) for b in result.written] == [
        ("broad_fijo", 3),
        ("broad_datalake", 3),
    ]
    assert (output / in_mode("incremental", FIXED_RELATIVE_PATH)).read_bytes() == FIXED_BYTES
    assert (output / in_mode("incremental", DATALAKE_RELATIVE_PATH)).read_bytes() == DATALAKE_BYTES


def test_a_second_pass_keeps_the_first_bytes_and_has_every_transaction_once(receive, pass_, output):
    receive(FIRST_PASS_EVENTS)
    pass_()
    first_fixed = (output / in_mode("incremental", FIXED_RELATIVE_PATH)).read_bytes()
    first_datalake = (output / in_mode("incremental", DATALAKE_RELATIVE_PATH)).read_bytes()
    receive(SECOND_PASS_EVENTS)

    result = pass_()

    fixed = (output / in_mode("incremental", FIXED_RELATIVE_PATH)).read_bytes()
    datalake = (output / in_mode("incremental", DATALAKE_RELATIVE_PATH)).read_bytes()
    assert [b.records for b in result.written] == [1, 1]
    assert [b.file_size for b in result.written] == [len(FIXED_BYTES), len(DATALAKE_BYTES)]
    assert len(first_fixed) == 2 * FIXED_LINE
    assert fixed.startswith(first_fixed)
    assert datalake.startswith(first_datalake)
    assert (fixed, datalake) == (FIXED_BYTES, DATALAKE_BYTES)


def test_a_repeated_transaction_that_arrives_later_is_not_added_again(receive, pass_, output):
    receive(FIRST_PASS_EVENTS)
    pass_()
    receive([*SECOND_PASS_EVENTS, PAYMENT_ONE_FIRST])

    result = pass_()

    assert [b.records for b in result.written] == [1, 1]
    assert (output / in_mode("incremental", FIXED_RELATIVE_PATH)).read_bytes() == FIXED_BYTES


def test_a_repeated_transaction_alone_adds_nothing_and_leaves_the_files_untouched(
    receive, pass_, output
):
    receive([*FIRST_PASS_EVENTS, *SECOND_PASS_EVENTS])
    pass_()
    before = (output / in_mode("incremental", FIXED_RELATIVE_PATH)).stat().st_mtime_ns
    receive([PAYMENT_ONE_FIRST])

    result = pass_()

    assert result.written == ()
    assert (output / in_mode("incremental", FIXED_RELATIVE_PATH)).stat().st_mtime_ns == before
    assert pass_().written == ()


def test_a_pass_without_news_does_nothing(receive, pass_):
    receive(FIRST_PASS_EVENTS)
    pass_()

    assert pass_().written == ()


def test_a_cut_between_writing_and_recording_does_not_duplicate_payments(
    receive, pass_, output, fail_recording_once
):
    receive(FIRST_PASS_EVENTS)
    pass_()
    receive(SECOND_PASS_EVENTS)
    fail_recording_once["fail_next"] = True

    with pytest.raises(RuntimeError, match="antes de registrar"):
        pass_()

    fixed = output / in_mode("incremental", FIXED_RELATIVE_PATH)
    assert fixed.read_bytes() == FIXED_BYTES  # ya estaba escrito
    result = pass_()

    assert [b.records for b in result.written] == [1, 1]
    assert fixed.read_bytes() == FIXED_BYTES
    assert pass_().written == ()


def test_new_only_the_first_pass_creates_the_first_numbered_file_of_each_broad(
    receive, new_only_pass, output
):
    receive([*FIRST_PASS_EVENTS, *SECOND_PASS_EVENTS])

    result = new_only_pass()

    assert [(b.definition, b.records) for b in result.written] == [
        ("broad_fijo", 3),
        ("broad_datalake", 3),
    ]
    fixed = output / in_mode("new_only", numbered(FIXED_RELATIVE_PATH, 1))
    datalake = output / in_mode("new_only", numbered(DATALAKE_RELATIVE_PATH, 1))
    assert fixed.read_bytes() == FIXED_BYTES
    assert datalake.read_bytes() == DATALAKE_BYTES
    assert not (output / in_mode("new_only", FIXED_RELATIVE_PATH)).exists()


def test_new_only_each_pass_creates_a_file_with_only_the_new_and_never_touches_the_previous(
    receive, new_only_pass, output
):
    receive(FIRST_PASS_EVENTS)
    new_only_pass()
    first = output / in_mode("new_only", numbered(FIXED_RELATIVE_PATH, 1))
    before = (first.read_bytes(), first.stat().st_mtime_ns)
    receive(SECOND_PASS_EVENTS)

    result = new_only_pass()

    assert [b.records for b in result.written] == [1, 1]
    second = output / in_mode("new_only", numbered(FIXED_RELATIVE_PATH, 2))
    datalake_second = output / in_mode("new_only", numbered(DATALAKE_RELATIVE_PATH, 2))
    assert datalake_second.read_bytes() == DATALAKE_BYTES.splitlines(keepends=True)[-1]
    assert second.read_bytes() == FIXED_BYTES[2 * FIXED_LINE :]
    assert (first.read_bytes(), first.stat().st_mtime_ns) == before
    new_only_pass()
    assert (first.read_bytes(), first.stat().st_mtime_ns) == before


def test_new_only_files_of_a_day_together_are_the_incremental_file_without_repeats(
    receive, pass_, new_only_pass, output
):
    for events in (FIRST_PASS_EVENTS, [PAYMENT_ONE_FIRST], SECOND_PASS_EVENTS):
        receive(events)
        pass_()
        new_only_pass()

    incremental = (output / in_mode("incremental", FIXED_RELATIVE_PATH)).read_bytes()
    pieces = [
        (output / in_mode("new_only", numbered(FIXED_RELATIVE_PATH, number))).read_bytes()
        for number in (1, 2)
    ]
    assert not (output / in_mode("new_only", numbered(FIXED_RELATIVE_PATH, 3))).exists()
    assert sorted((pieces[0] + pieces[1]).splitlines()) == sorted(incremental.splitlines())
    assert len((pieces[0] + pieces[1]).splitlines()) == 3
    assert incremental == FIXED_BYTES


def test_new_only_a_pass_without_news_or_with_only_repeated_creates_no_file(
    receive, new_only_pass, output
):
    receive([*FIRST_PASS_EVENTS, *SECOND_PASS_EVENTS])
    new_only_pass()
    files = sorted(output.rglob("*.txt"))

    assert new_only_pass().written == ()
    receive([PAYMENT_ONE_FIRST])
    assert new_only_pass().written == ()

    assert sorted(output.rglob("*.txt")) == files


def test_new_only_a_cut_between_writing_and_recording_does_not_duplicate_payments(
    receive, new_only_pass, output, fail_recording_once
):
    receive(FIRST_PASS_EVENTS)
    new_only_pass()
    receive(SECOND_PASS_EVENTS)
    fail_recording_once["fail_next"] = True

    with pytest.raises(RuntimeError, match="antes de registrar"):
        new_only_pass()

    second = output / in_mode("new_only", numbered(FIXED_RELATIVE_PATH, 2))
    assert second.read_bytes() == FIXED_BYTES[2 * FIXED_LINE :]  # ya estaba escrito
    result = new_only_pass()

    assert [(b.records, b.location) for b in result.written[:1]] == [(1, str(second))]
    assert second.read_bytes() == FIXED_BYTES[2 * FIXED_LINE :]
    assert not (output / in_mode("new_only", numbered(FIXED_RELATIVE_PATH, 3))).exists()
    assert new_only_pass().written == ()


def test_each_mode_keeps_its_own_count_and_its_own_folder(receive, pass_, new_only_pass, output):
    receive(FIRST_PASS_EVENTS)
    pass_()
    receive(SECOND_PASS_EVENTS)

    assert [b.records for b in new_only_pass().written] == [3, 3]  # lleva su propia cuenta
    assert [b.records for b in pass_().written] == [1, 1]
    assert sorted(path.relative_to(output).parts[0] for path in output.rglob("*.txt")) == [
        "incremental",
        "incremental",
        "new_only",
        "new_only",
    ]


def test_a_late_payment_of_yesterday_goes_to_a_file_of_yesterday(
    receive, pass_, new_only_pass, output
):
    receive([YESTERDAYS_PAYMENT, *FIRST_PASS_EVENTS])
    pass_()
    new_only_pass()
    receive([{**YESTERDAYS_PAYMENT, "transaction_id": "TRX000000000000005"}])

    late = new_only_pass()
    pass_()

    yesterday = "fijo/2024/03/04/BROAD_20240304.txt"
    assert [(b.definition, b.payment_date.isoformat(), b.records) for b in late.written] == [
        ("broad_fijo", "2024-03-04", 1),
        ("broad_datalake", "2024-03-04", 1),
    ]
    assert late.written[0].location == str(output / in_mode("new_only", numbered(yesterday, 2)))
    assert not list(output.rglob("*20240305_00[2-9].txt"))
    assert len((output / in_mode("incremental", yesterday)).read_bytes().splitlines()) == 2
