"""BlobTxtStorage contra el emulador Azurite (variable de entorno AZURITE=1)."""

import os
import uuid

import pytest
from azure.core.exceptions import ResourceNotFoundError
from azure.storage.blob import BlobServiceClient

from db_generator.application.ports import StoredFile
from db_generator.domain.errors import FileOutOfSyncError
from db_generator.infrastructure.txt_storage import BlobTxtStorage

pytestmark = [
    pytest.mark.azurite,
    pytest.mark.skipif(os.environ.get("AZURITE") != "1", reason="requiere Azurite (AZURITE=1)"),
]

AZURITE_CONNECTION_STRING = "UseDevelopmentStorage=true"
FOUR_MIB = 4 * 1024 * 1024
PREVIOUS = "Muñoz Peña\r\nNúñez\r\n".encode("cp1252")


@pytest.fixture
def container():
    service = BlobServiceClient.from_connection_string(AZURITE_CONNECTION_STRING)
    client = service.create_container(f"test-{uuid.uuid4().hex[:12]}")
    yield client
    client.delete_container()


@pytest.fixture
def storage(container):
    return BlobTxtStorage(container)


def failing_lines():
    yield b"linea 1\r\n"
    raise RuntimeError("falla a mitad")


def content_of(container, path):
    return container.download_blob(path).readall()


def blocks_of(container, path):
    return container.get_blob_client(path).get_blob_properties().append_blob_committed_block_count


def test_the_first_pass_creates_an_append_blob_and_returns_container_and_path(container, storage):
    stored = storage.append("a/b/c.txt", 0, [b"uno\r\n", b"dos\r\n"])

    assert stored == StoredFile(f"{container.container_name}/a/b/c.txt", 10)
    assert content_of(container, "a/b/c.txt") == b"uno\r\ndos\r\n"
    assert container.get_blob_client("a/b/c.txt").get_blob_properties().blob_type == "AppendBlob"


def test_appending_keeps_the_previous_bytes_exactly(container, storage):
    storage.append("x.txt", 0, [PREVIOUS])

    stored = storage.append("x.txt", len(PREVIOUS), ["Peña\r\n".encode("cp1252")])

    assert stored.size == len(PREVIOUS) + 6
    assert content_of(container, "x.txt") == PREVIOUS + "Peña\r\n".encode("cp1252")


def test_only_what_is_new_is_sent_as_a_new_block(container, storage):
    storage.append("x.txt", 0, [b"anterior\n"])

    storage.append("x.txt", 9, [b"nuevo\n"])

    assert blocks_of(container, "x.txt") == 2


def test_many_small_blocks_travel_in_one_call(container, storage):
    storage.append("x.txt", 0, (b"linea corta\n" for _ in range(5_000)))

    assert blocks_of(container, "x.txt") == 1


def test_content_larger_than_four_mib_is_split_in_blocks_and_kept_whole(container, storage):
    first = b"a" * (FOUR_MIB + 10)
    second = b"b" * (2 * FOUR_MIB + 3)
    storage.append("x.txt", 0, [first])

    stored = storage.append("x.txt", len(first), [second[:100], second[100:]])

    assert stored.size == len(first) + len(second)
    assert content_of(container, "x.txt") == first + second
    assert blocks_of(container, "x.txt") == 2 + 3


def test_what_follows_the_confirmed_bytes_is_discarded_by_recreating_the_blob(container, storage):
    storage.append("x.txt", 0, [b"confirmado\n"])
    storage.append("x.txt", 11, [b"sobrante de una pasada cortada\n"])

    stored = storage.append("x.txt", 11, [b"nuevo\n"])

    assert stored.size == 17
    assert content_of(container, "x.txt") == b"confirmado\nnuevo\n"


def test_confirmed_bytes_in_zero_replace_an_existing_blob(container, storage):
    storage.append("x.txt", 0, [b"anterior largo\n"])

    storage.append("x.txt", 0, [b"nuevo\n"])

    assert content_of(container, "x.txt") == b"nuevo\n"


def test_a_missing_blob_with_confirmed_bytes_is_out_of_sync(storage):
    with pytest.raises(FileOutOfSyncError, match=r"se esperaban 10 bytes y hay 0.*rebuild_broad"):
        storage.append("x.txt", 10, [b"nuevo\n"])


def test_a_blob_shorter_than_the_confirmed_bytes_is_out_of_sync(container, storage):
    storage.append("x.txt", 0, [b"corto\n"])

    with pytest.raises(FileOutOfSyncError, match=r"se esperaban 10 bytes y hay 6.*rebuild_broad"):
        storage.append("x.txt", 10, [b"nuevo\n"])

    assert content_of(container, "x.txt") == b"corto\n"


def test_a_block_blob_is_reported_clearly_and_left_alone(container, storage):
    container.upload_blob("x.txt", b"subido como block blob\n")

    with pytest.raises(FileOutOfSyncError, match=r"BlockBlob.*append blobs"):
        storage.append("x.txt", 0, [b"nuevo\n"])

    assert content_of(container, "x.txt") == b"subido como block blob\n"


def test_a_failure_halfway_leaves_no_blob(container, storage):
    with pytest.raises(RuntimeError, match="falla a mitad"):
        storage.append("x.txt", 0, failing_lines())

    with pytest.raises(ResourceNotFoundError):
        container.download_blob("x.txt")


def test_a_failure_halfway_keeps_the_blob_as_it_was_even_with_a_leftover(container, storage):
    storage.append("x.txt", 0, [b"anterior\n"])
    storage.append("x.txt", 9, [b"sobrante\n"])

    with pytest.raises(RuntimeError, match="falla a mitad"):
        storage.append("x.txt", 9, failing_lines())

    assert content_of(container, "x.txt") == b"anterior\nsobrante\n"


def test_without_new_content_nothing_is_written(container, storage):
    storage.append("x.txt", 0, [b"anterior\n"])
    before = container.get_blob_client("x.txt").get_blob_properties()

    stored = storage.append("x.txt", 9, [])

    after = container.get_blob_client("x.txt").get_blob_properties()
    assert stored == StoredFile(f"{container.container_name}/x.txt", 9)
    assert (after.etag, after.last_modified) == (before.etag, before.last_modified)


def test_without_new_content_a_leftover_is_still_discarded(container, storage):
    storage.append("x.txt", 0, [b"anterior\n"])
    storage.append("x.txt", 9, [b"sobrante\n"])

    stored = storage.append("x.txt", 9, [])

    assert stored.size == 9
    assert content_of(container, "x.txt") == b"anterior\n"


def test_the_first_pass_without_content_creates_an_empty_blob(container, storage):
    stored = storage.append("vacio.txt", 0, [])

    assert stored == StoredFile(f"{container.container_name}/vacio.txt", 0)
    assert content_of(container, "vacio.txt") == b""


def test_a_concurrent_write_is_detected_and_not_mixed_in(container, storage):
    storage.append("x.txt", 0, [b"anterior\n"])
    other = container.get_blob_client("x.txt")

    def content_while_another_process_writes():
        other.append_block(b"de otro proceso\n", appendpos_condition=9)
        yield b"nuevo\n"

    with pytest.raises(FileOutOfSyncError, match="Otro proceso escribió"):
        storage.append("x.txt", 9, content_while_another_process_writes())

    assert content_of(container, "x.txt") == b"anterior\nde otro proceso\n"
