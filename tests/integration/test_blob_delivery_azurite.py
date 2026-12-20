"""Las entregas de cada modo en un contenedor de blob, contra Azurite (variable AZURITE=1)."""

import os
import uuid
from dataclasses import replace
from datetime import date

import pytest
from azure.storage.blob import BlobServiceClient, ContainerClient
from broad_data import (
    FIXED_BYTES,
    FIXED_RELATIVE_PATH,
    PAYMENT_ONE_FIRST,
    PAYMENT_ONE_SECOND,
    PAYMENT_TWO,
    as_jsonl,
)
from pipeline_wiring import REPOSITORY_ROOT, local_settings

from db_generator.infrastructure.bootstrap import build_pending_broads, build_rebuild_broad
from db_generator.infrastructure.txt_storage import BlobTxtStorage, FolderTxtStorage

pytestmark = [
    pytest.mark.azurite,
    pytest.mark.skipif(os.environ.get("AZURITE") != "1", reason="requiere Azurite (AZURITE=1)"),
]

BLOB_URL = "https://cuenta.blob.core.windows.net/contenedor"
MARCH_5 = date(2024, 3, 5)
FIXED_LINE = len(FIXED_BYTES) // 3
NEW_ONLY_FILE = "new_only/fijo/2024/03/05/BROAD_20240305_{number:03d}.txt"
INCREMENTAL_FILE = f"incremental/{FIXED_RELATIVE_PATH}"


@pytest.fixture
def container():
    service = BlobServiceClient.from_connection_string("UseDevelopmentStorage=true")
    client = service.create_container(f"test-{uuid.uuid4().hex[:12]}")
    yield client
    client.delete_container()


@pytest.fixture
def blob_settings(container, monkeypatch, tmp_path):
    """El destino es la URL de un contenedor; el cliente de Azure apunta al emulador."""
    monkeypatch.setattr(ContainerClient, "from_container_url", lambda url, credential: container)

    def build(file_mode):
        return replace(local_settings(tmp_path, file_mode), destination=BLOB_URL)

    return build


@pytest.fixture
def receive(ingest_events, events_dir):
    batches = iter(range(1, 100))

    def run(events):
        (events_dir / f"events{next(batches)}.jsonl").write_text(as_jsonl(events), encoding="utf-8")
        ingest_events()

    return run


def content_of(container, path):
    return container.download_blob(path).readall()


def blob_names(container):
    return sorted(blob.name for blob in container.list_blobs())


def test_a_folder_storage_keeps_the_blobs_of_each_mode_under_its_own_prefix(container):
    incremental = FolderTxtStorage(BlobTxtStorage(container), "incremental")
    new_only = FolderTxtStorage(BlobTxtStorage(container), "new_only")

    stored = incremental.append("fijo/dia.txt", 0, [b"uno\n"])
    new_only.append("fijo/dia.txt", 0, [b"otro\n"])

    assert stored.location == f"{container.container_name}/incremental/fijo/dia.txt"
    assert blob_names(container) == ["incremental/fijo/dia.txt", "new_only/fijo/dia.txt"]


def test_both_modes_deliver_to_the_blob_in_their_own_subfolder(
    spark, receive, container, blob_settings
):
    receive([PAYMENT_ONE_FIRST, PAYMENT_ONE_SECOND])
    for mode in ("incremental", "new_only"):
        build_pending_broads(spark, blob_settings(mode), REPOSITORY_ROOT, "clave").execute(
            ["broad_fijo"]
        )
    receive([PAYMENT_TWO])

    for mode in ("incremental", "new_only"):
        build_pending_broads(spark, blob_settings(mode), REPOSITORY_ROOT, "clave").execute(
            ["broad_fijo"]
        )

    assert blob_names(container) == [
        INCREMENTAL_FILE,
        NEW_ONLY_FILE.format(number=1),
        NEW_ONLY_FILE.format(number=2),
    ]
    assert content_of(container, INCREMENTAL_FILE) == FIXED_BYTES
    assert content_of(container, NEW_ONLY_FILE.format(number=1)) == FIXED_BYTES[: 2 * FIXED_LINE]
    assert content_of(container, NEW_ONLY_FILE.format(number=2)) == FIXED_BYTES[2 * FIXED_LINE :]


def test_a_new_only_rebuild_recreates_the_blobs_of_its_own_folder(
    spark, receive, container, blob_settings
):
    receive([PAYMENT_ONE_FIRST])
    settings = blob_settings("new_only")
    build_pending_broads(spark, settings, REPOSITORY_ROOT, "clave").execute(["broad_fijo"])
    container.delete_blob(NEW_ONLY_FILE.format(number=1))

    rebuilt = build_rebuild_broad(spark, settings, REPOSITORY_ROOT, "clave").execute(
        "broad_fijo", MARCH_5
    )

    assert [(file.location, file.records) for file in rebuilt] == [
        (f"{container.container_name}/{NEW_ONLY_FILE.format(number=1)}", 1)
    ]
    assert content_of(container, NEW_ONLY_FILE.format(number=1)) == FIXED_BYTES[:FIXED_LINE]
