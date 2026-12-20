"""El simulador como origen y el pipeline real: de los pagos a los dos broads, en ambos modos."""

import json
import runpy
import shutil
import sys
from decimal import Decimal
from pathlib import Path

import confluent_kafka
import pytest

from db_generator.infrastructure import bootstrap
from db_generator.infrastructure.pipeline_settings import EngineName
from fake_dbutils import FakeDbutils, SparkWithoutVolumes

REPOSITORY_ROOT = Path(__file__).parents[2]
PROCESS_DATE = "2026-12-20"
FIXED_BROAD = "fijo/2026/12/20/BROAD_20261220.txt"
DATALAKE_BROAD = "datalake/broad_transaction/payment_date=2026-12-20/broad_20261220.txt"


class TopicFolder:
    """Hace de tópico: el productor falso deja un mensaje por línea y la ingesta los lee."""

    def __init__(self, folder: Path) -> None:
        self.folder = folder
        folder.mkdir()

    def producer(self, _configuration: dict) -> "TopicFolder":
        return self

    def produce(self, _topic, key, value, on_delivery) -> None:
        with (self.folder / "messages.jsonl").open("ab") as file:
            file.write(value + b"\n")

    def poll(self, _timeout) -> int:
        return 0

    def flush(self) -> int:
        return 0

    def stream(self, spark, _bootstrap_servers, _topic) -> "TopicFolder":
        self._spark = spark
        return self

    def read(self):
        return self._spark.readStream.text(str(self.folder))


@pytest.fixture
def deliveries_folder(tmp_path):
    return tmp_path / "entregas"


@pytest.fixture
def broads_folder(deliveries_folder):
    """Los archivos del modo por defecto."""
    return deliveries_folder / "incremental"


@pytest.fixture
def run_notebook(spark, source_tables, pipeline_tables, monkeypatch, tmp_path):
    """Ejecuta los notebooks reales sobre una copia de la raíz con catálogo y rutas locales."""
    root = tmp_path / "repository"
    for folder in ("notebooks", "simulator/notebooks", "config"):
        shutil.copytree(REPOSITORY_ROOT / folder, root / folder)
    for folder in ("src", "definitions", "sql", "simulator/src", "simulator/config"):
        (root / folder).symlink_to(REPOSITORY_ROOT / folder)
    settings = (root / "config" / "free.toml").read_text(encoding="utf-8")
    local = (
        settings.replace('catalog = "workspace"', 'catalog = "spark_catalog"')
        .replace("/Volumes/workspace/broads/files", str(tmp_path))
        .replace('bootstrap_servers = ""', 'bootstrap_servers = "local"')
    )
    (root / "config" / "free.toml").write_text(local, encoding="utf-8")

    topic = TopicFolder(tmp_path / "topic")
    monkeypatch.setattr(confluent_kafka, "Producer", topic.producer)
    monkeypatch.setattr(bootstrap, "KafkaEventStream", topic.stream)
    monkeypatch.setattr(sys, "path", list(sys.path))

    def run(notebook: str, **parameters: str) -> dict:
        path = root / f"{notebook}.py"
        monkeypatch.chdir(path.parent)
        dbutils = FakeDbutils(parameters)
        runpy.run_path(
            str(path), init_globals={"dbutils": dbutils, "spark": SparkWithoutVolumes(spark)}
        )
        return json.loads(dbutils.exit_value)

    return run


@pytest.fixture
def simulate(run_notebook):
    def run(payments: int, source: str = "") -> dict:
        return run_notebook(
            "simulator/notebooks/simulate_payments",
            process_date=PROCESS_DATE,
            companies="30",
            payments=str(payments),
            source=source,
        )

    return run


@pytest.fixture
def run_pipeline(run_notebook):
    def run(source: str = "", engine: str = "", file_mode: str = "") -> dict:
        return run_notebook(
            "notebooks/run_pipeline", source=source, engine=engine, file_mode=file_mode
        )

    return run


def fixed_rows(folder: Path, name: str = FIXED_BROAD) -> list[dict[str, object]]:
    lines = (folder / name).read_bytes().decode("cp1252").split("\r\n")[:-1]
    assert {len(line) for line in lines} == {408}
    # Posiciones tomadas de definitions/broad_fijo.toml.
    return [
        {
            "transaction_id": line[30:48],
            "channel": line[259:275].rstrip(),
            "currency": line[321:324],
            "amount": Decimal(line[324:339]).scaleb(-2),
        }
        for line in lines
    ]


def datalake_rows(folder: Path, name: str = DATALAKE_BROAD) -> list[dict[str, object]]:
    lines = (folder / name).read_text(encoding="utf-8").splitlines()
    rows = [line.split("|") for line in lines]
    assert {len(row) for row in rows} == {26}
    return [
        {
            "transaction_id": row[3],
            "channel": row[13],
            "currency": row[18],
            "amount": Decimal(row[19]),
        }
        for row in rows
    ]


def stored_transactions(spark) -> list[dict[str, object]]:
    rows = spark.sql(
        """
        SELECT t.transaction_id, c.channel_code AS channel, p.currency, t.amount
        FROM cash_collection.t09_payment_transaction t
        JOIN cash_collection.t08_payment p ON p.payment_id = t.payment_id
        JOIN service_catalog.t04_channel c ON c.channel_id = p.channel_id
        ORDER BY t.transaction_id
        """
    ).collect()
    return [row.asDict() for row in rows]


def test_both_broads_match_every_transaction_of_the_source(
    simulate, run_pipeline, spark, broads_folder
):
    simulation = simulate(payments=120)

    result = run_pipeline()

    stored = stored_transactions(spark)
    assert len(stored) == simulation["transactions"] > 120
    assert (result["source"], result["accepted"], result["rejected"]) == ("select", len(stored), 0)
    assert [broad["records"] for broad in result["broads"]] == [len(stored), len(stored)]
    assert fixed_rows(broads_folder) == stored
    assert datalake_rows(broads_folder) == stored


def test_each_pass_appends_only_the_new_payments(simulate, run_pipeline, spark, broads_folder):
    first = simulate(payments=40)
    assert run_pipeline()["accepted"] == first["transactions"]
    written = {name: (broads_folder / name).read_bytes() for name in (FIXED_BROAD, DATALAKE_BROAD)}

    without_news = run_pipeline()
    second = simulate(payments=40)
    with_news = run_pipeline()

    assert (without_news["accepted"], without_news["broads"]) == (0, [])
    assert [broad["records"] for broad in with_news["broads"]] == [second["transactions"]] * 2
    for name, content in written.items():
        assert (broads_folder / name).read_bytes().startswith(content)
    stored = stored_transactions(spark)
    assert len(stored) == first["transactions"] + second["transactions"]
    assert fixed_rows(broads_folder) == stored
    assert datalake_rows(broads_folder) == stored


def test_new_only_delivers_each_transaction_in_exactly_one_file(
    simulate, run_pipeline, spark, deliveries_folder
):
    expected_records = []
    for _ in range(3):
        expected_records.append(simulate(payments=30)["transactions"])
        run_pipeline(file_mode="new_only")
    without_news = run_pipeline(file_mode="new_only")

    folder = deliveries_folder / "new_only"
    stored = stored_transactions(spark)
    assert without_news["broads"] == []
    for name, read_rows in ((FIXED_BROAD, fixed_rows), (DATALAKE_BROAD, datalake_rows)):
        names = [name.replace(".txt", f"_{sequence:03d}.txt") for sequence in (1, 2, 3)]
        files = [read_rows(folder, name) for name in names]
        assert sorted(path.name for path in (folder / name).parent.iterdir()) == [
            Path(name).name for name in names
        ]
        assert [len(rows) for rows in files] == expected_records
        assert [row for rows in files for row in rows] == stored


def test_the_engine_can_change_at_every_pass_of_the_day(
    simulate, run_pipeline, spark, broads_folder
):
    used = []
    for engine in EngineName:
        simulate(payments=15)
        used.append(run_pipeline(engine=engine.value)["engine"])

    stored = stored_transactions(spark)
    assert used == ["python", "pandas", "polars", "polars_parquet", "spark"]
    assert fixed_rows(broads_folder) == stored
    assert datalake_rows(broads_folder) == stored


def test_the_topic_and_the_query_produce_identical_broads(
    simulate, run_pipeline, spark, broads_folder
):
    simulation = simulate(payments=80, source="kafka")
    from_topic = run_pipeline(source="kafka")
    topic_broads = [(broads_folder / name).read_bytes() for name in (FIXED_BROAD, DATALAKE_BROAD)]

    spark.sql("DROP SCHEMA broads CASCADE")
    shutil.rmtree(broads_folder)
    from_query = run_pipeline(source="select")
    query_broads = [(broads_folder / name).read_bytes() for name in (FIXED_BROAD, DATALAKE_BROAD)]

    assert from_topic["source"] == "kafka"
    assert from_topic["accepted"] == from_query["accepted"] == simulation["transactions"]
    assert topic_broads == query_broads


def test_a_channel_switched_off_receives_no_more_payments(
    simulate, run_pipeline, spark, broads_folder
):
    simulate(payments=60)
    run_pipeline()
    yape_before = [row for row in datalake_rows(broads_folder) if row["channel"] == "YAPE"]
    assert yape_before

    # Spark local no admite UPDATE: se reescribe la tabla con Yape apagado.
    links = spark.sql(
        """
        SELECT service_id, channel_id, enabled AND channel_id <> 1 AS enabled, updated_at
        FROM service_catalog.t05_service_channel
        """
    ).collect()
    table = spark.table("service_catalog.t05_service_channel")
    spark.createDataFrame(links, table.schema).write.insertInto(
        "service_catalog.t05_service_channel", overwrite=True
    )
    simulate(payments=60)
    run_pipeline()

    assert [row for row in datalake_rows(broads_folder) if row["channel"] == "YAPE"] == yape_before
