"""BlobTxtStorage contra el emulador Azurite (variable de entorno AZURITE=1)."""

import os
import uuid

import pytest
from azure.core.exceptions import ResourceNotFoundError
from azure.storage.blob import BlobServiceClient

from db_generator.infrastructure.txt_storage import BlobTxtStorage

pytestmark = [
    pytest.mark.azurite,
    pytest.mark.skipif(os.environ.get("AZURITE") != "1", reason="requiere Azurite (AZURITE=1)"),
]

AZURITE_CONNECTION_STRING = "UseDevelopmentStorage=true"


@pytest.fixture
def container():
    service = BlobServiceClient.from_connection_string(AZURITE_CONNECTION_STRING)
    client = service.create_container(f"test-{uuid.uuid4().hex[:12]}")
    yield client
    client.delete_container()


def failing_lines():
    yield b"linea 1\r\n"
    raise RuntimeError("falla a mitad")


def test_uploaded_blob_has_the_exact_bytes(container):
    lines = ["Muñoz Peña\r\n".encode("cp1252"), "Núñez\r\n".encode("cp1252")]

    location = BlobTxtStorage(container).save("a/b/c.txt", lines)

    assert location == f"{container.container_name}/a/b/c.txt"
    assert container.download_blob("a/b/c.txt").readall() == b"".join(lines)


def test_upload_replaces_an_existing_blob(container):
    storage = BlobTxtStorage(container)
    storage.save("x.txt", [b"anterior largo\n"])

    storage.save("x.txt", [b"nuevo\n"])

    assert container.download_blob("x.txt").readall() == b"nuevo\n"


def test_a_failure_halfway_leaves_no_blob(container):
    with pytest.raises(RuntimeError, match="falla a mitad"):
        BlobTxtStorage(container).save("x.txt", failing_lines())

    with pytest.raises(ResourceNotFoundError):
        container.download_blob("x.txt")


def test_a_failure_halfway_keeps_the_previous_blob_intact(container):
    storage = BlobTxtStorage(container)
    storage.save("x.txt", [b"anterior\n"])

    with pytest.raises(RuntimeError, match="falla a mitad"):
        storage.save("x.txt", failing_lines())

    assert container.download_blob("x.txt").readall() == b"anterior\n"
