import json
from datetime import date, timedelta
from pathlib import Path

import pytest
from broad_data import EVENTS
from event_store import store_events
from source_payments import add_catalog, add_credit, add_payment

TODAY = date.today()


@pytest.fixture
def source_data(spark, source_tables):
    add_catalog(spark)


def pay(spark, payment_id, amounts, credited=True):
    add_payment(spark, payment_id, TODAY, amounts)
    if credited:
        add_credit(spark, payment_id, TODAY)


def output_files(run_notebook):
    return sorted(path for path in run_notebook.output.rglob("*.txt"))


def test_a_pass_ingests_delivers_to_both_broads_and_reports_them(
    spark, source_data, run_notebook, spark_without_volumes
):
    pay(spark, "P1", ["100.50", "200.00"])
    pay(spark, "P2", ["50.00"])

    result = json.loads(run_notebook("run_pipeline").exit_value)

    assert (result["source"], result["engine"], result["file_mode"]) == (
        "select",
        "python",
        "incremental",
    )
    assert (result["accepted"], result["rejected"]) == (3, 0)
    assert [(b["definition"], b["payment_date"], b["records"]) for b in result["broads"]] == [
        ("broad_fijo", TODAY.isoformat(), 3),
        ("broad_datalake", TODAY.isoformat(), 3),
    ]
    assert sorted(b["location"] for b in result["broads"]) == [
        str(f) for f in output_files(run_notebook)
    ]
    assert [b["file_size"] for b in result["broads"]] == [
        Path(b["location"]).stat().st_size for b in result["broads"]
    ]
    assert len(spark_without_volumes.volume_statements) == 1
    assert "workspace.broads.files" in spark_without_volumes.volume_statements[0]


def test_a_pass_without_news_succeeds_and_writes_nothing(spark, source_data, run_notebook):
    pay(spark, "P1", ["100.50"])
    run_notebook("run_pipeline")
    files = {path: path.stat().st_mtime_ns for path in output_files(run_notebook)}

    result = json.loads(run_notebook("run_pipeline").exit_value)

    assert (result["accepted"], result["rejected"], result["broads"]) == (0, 0, [])
    assert {path: path.stat().st_mtime_ns for path in output_files(run_notebook)} == files


def test_a_new_payment_is_added_to_the_day_it_belongs_to(spark, source_data, run_notebook):
    pay(spark, "P1", ["100.50"])
    run_notebook("run_pipeline")
    first = {path: path.read_bytes() for path in output_files(run_notebook)}
    pay(spark, "P2", ["20.00"])

    result = json.loads(run_notebook("run_pipeline").exit_value)

    assert (result["accepted"], [b["records"] for b in result["broads"]]) == (1, [1, 1])
    for path, previous in first.items():
        content = path.read_bytes()
        assert content.startswith(previous)
        assert len(content.splitlines()) == 2


def test_the_engine_widget_is_validated_and_reported(spark, source_data, run_notebook):
    with pytest.raises(Exception, match="'engine' debe ser uno de"):
        run_notebook("run_pipeline", {"engine": "duckdb"})

    result = json.loads(run_notebook("run_pipeline", {"engine": "python"}).exit_value)

    assert result["engine"] == "python"


def test_with_kafka_always_on_the_pass_only_generates(spark, pipeline_tables, run_notebook, capsys):
    # Con el tópico siempre encendido, otro job ya dejó los eventos en t11.
    store_events(spark, EVENTS, "2024-03-05 10:00:00")

    dbutils = run_notebook(
        "run_pipeline", source="kafka", always_on=True, bootstrap_servers="no-se-contacta:9092"
    )

    result = json.loads(dbutils.exit_value)
    assert (result["source"], result["accepted"], result["rejected"]) == ("kafka", None, None)
    assert [b["records"] for b in result["broads"]] == [3, 3]
    assert "consume_topic" in capsys.readouterr().out


def test_the_source_widget_overrides_the_configured_switch(spark, pipeline_tables, run_notebook):
    with pytest.raises(Exception, match="bootstrap_servers"):
        run_notebook("run_pipeline", {"source": "kafka"})


def test_an_unresolved_rejection_fails_after_generating_the_valid_files(
    spark, source_data, run_notebook
):
    pay(spark, "P1", ["100.50"])
    pay(spark, "P2", ["20.00"], credited=False)

    with pytest.raises(RuntimeError, match=r"1 transacciones rechazadas.*t11_transaction_event"):
        run_notebook("run_pipeline")

    fixed = run_notebook.output / f"incremental/fijo/{TODAY:%Y/%m/%d}/BROAD_{TODAY:%Y%m%d}.txt"
    assert len(fixed.read_bytes().splitlines()) == 1


def test_a_pass_after_the_credit_arrives_succeeds(spark, source_data, run_notebook):
    pay(spark, "P2", ["20.00"], credited=False)
    with pytest.raises(RuntimeError, match="rechazadas"):
        run_notebook("run_pipeline")
    add_credit(spark, "P2", TODAY)

    result = json.loads(run_notebook("run_pipeline").exit_value)

    assert (result["accepted"], [b["records"] for b in result["broads"]]) == (1, [1, 1])


def test_a_day_that_cannot_be_delivered_fails_clearly_and_stays_pending(
    spark, pipeline_tables, source_tables, run_notebook
):
    add_catalog(spark, service_name="Nombre de servicio demasiado largo para su campo de 40")
    pay(spark, "P1", ["100.50"])

    with pytest.raises(RuntimeError, match=r"2 broads no se pudieron entregar.*service_name"):
        run_notebook("run_pipeline")

    assert output_files(run_notebook) == []
    with pytest.raises(RuntimeError, match="2 broads no se pudieron entregar"):
        run_notebook("run_pipeline")  # sigue pendiente


def test_each_day_with_news_gets_its_own_file_per_definition(spark, source_data, run_notebook):
    yesterday = TODAY - timedelta(days=1)
    add_payment(spark, "P1", yesterday, ["10.00"])
    add_credit(spark, "P1", yesterday)
    pay(spark, "P2", ["20.00"])

    result = json.loads(run_notebook("run_pipeline").exit_value)

    assert [(b["definition"], b["payment_date"]) for b in result["broads"]] == [
        ("broad_fijo", yesterday.isoformat()),
        ("broad_fijo", TODAY.isoformat()),
        ("broad_datalake", yesterday.isoformat()),
        ("broad_datalake", TODAY.isoformat()),
    ]


def new_only_files(run_notebook, definition="fijo"):
    folder = run_notebook.output / "new_only" / definition
    return sorted(path for path in folder.rglob("*.txt"))


def test_the_file_mode_widget_is_validated_and_reported(spark, source_data, run_notebook):
    with pytest.raises(Exception, match="'file_mode' debe ser uno de incremental, new_only"):
        run_notebook("run_pipeline", {"file_mode": "siempre"})
    pay(spark, "P1", ["100.50"])

    result = json.loads(run_notebook("run_pipeline", {"file_mode": "new_only"}).exit_value)

    assert result["file_mode"] == "new_only"


def test_new_only_each_pass_creates_a_numbered_file_with_only_the_new_payments(
    spark, source_data, run_notebook
):
    new_only = {"file_mode": "new_only"}
    pay(spark, "P1", ["100.50", "200.00"])
    first = json.loads(run_notebook("run_pipeline", new_only).exit_value)
    [first_file] = new_only_files(run_notebook)
    before = (first_file.read_bytes(), first_file.stat().st_mtime_ns)
    pay(spark, "P2", ["50.00"])

    second = json.loads(run_notebook("run_pipeline", new_only).exit_value)

    assert [b["records"] for b in first["broads"]] == [2, 2]
    assert [b["records"] for b in second["broads"]] == [1, 1]
    assert [path.name for path in new_only_files(run_notebook)] == [
        f"BROAD_{TODAY:%Y%m%d}_001.txt",
        f"BROAD_{TODAY:%Y%m%d}_002.txt",
    ]
    assert (first_file.read_bytes(), first_file.stat().st_mtime_ns) == before
    assert len(new_only_files(run_notebook)[1].read_bytes().splitlines()) == 1
    assert not (run_notebook.output / "incremental").exists()


def test_new_only_a_pass_without_news_creates_no_file(spark, source_data, run_notebook):
    new_only = {"file_mode": "new_only"}
    pay(spark, "P1", ["100.50"])
    run_notebook("run_pipeline", new_only)
    files = {path: path.stat().st_mtime_ns for path in output_files(run_notebook)}

    result = json.loads(run_notebook("run_pipeline", new_only).exit_value)

    assert result["broads"] == []
    assert {path: path.stat().st_mtime_ns for path in output_files(run_notebook)} == files


def test_each_mode_has_its_own_folder_and_its_own_count(spark, source_data, run_notebook):
    pay(spark, "P1", ["100.50"])
    run_notebook("run_pipeline")

    result = json.loads(run_notebook("run_pipeline", {"file_mode": "new_only"}).exit_value)

    assert [b["records"] for b in result["broads"]] == [1, 1]
    assert sorted(
        {path.relative_to(run_notebook.output).parts[0] for path in output_files(run_notebook)}
    ) == [
        "incremental",
        "new_only",
    ]


@pytest.mark.parametrize("file_mode", ["incremental", "new_only"])
def test_a_late_payment_of_yesterday_goes_to_a_file_of_yesterday(
    spark, source_data, run_notebook, file_mode
):
    yesterday = TODAY - timedelta(days=1)
    mode = {"file_mode": file_mode}
    pay(spark, "P1", ["10.00"])
    run_notebook("run_pipeline", mode)
    add_payment(spark, "LATE", yesterday, ["20.00"])
    add_credit(spark, "LATE", yesterday)

    result = json.loads(run_notebook("run_pipeline", mode).exit_value)

    assert [(b["definition"], b["payment_date"], b["records"]) for b in result["broads"]] == [
        ("broad_fijo", yesterday.isoformat(), 1),
        ("broad_datalake", yesterday.isoformat(), 1),
    ]
    suffix = "_001" if file_mode == "new_only" else ""
    assert result["broads"][0]["location"].endswith(f"BROAD_{yesterday:%Y%m%d}{suffix}.txt")
