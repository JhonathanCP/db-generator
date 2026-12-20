"""Almacenamiento de los TXT: volumen de Databricks o blob storage."""

from __future__ import annotations

import shutil
import tempfile
from collections.abc import Iterable
from pathlib import Path
from typing import TYPE_CHECKING, BinaryIO

from db_generator.application.ports import StoredFile, TxtStorage
from db_generator.domain.errors import FileOutOfSyncError

if TYPE_CHECKING:
    from azure.storage.blob import BlobClient, ContainerClient

_COPY_BLOCK_SIZE = 1024 * 1024
# Máximo que Azure admite por bloque de un append blob.
_APPEND_BLOCK_SIZE = 4 * 1024 * 1024


def _out_of_sync(path: str, expected: int, found: int) -> FileOutOfSyncError:
    return FileOutOfSyncError(
        f"El archivo '{path}' no coincide con lo registrado: se esperaban {expected} bytes y hay "
        f"{found}. Rehágalo con el notebook rebuild_broad."
    )


def _require_confirmed_bytes(path: str, confirmed_bytes: int, size: int | None) -> None:
    found = size or 0
    if found < confirmed_bytes:
        raise _out_of_sync(path, confirmed_bytes, found)


def _stage_new_content(directory: Path, content: Iterable[bytes]) -> Path:
    """Escribe todo lo nuevo en disco local: si ``content`` falla, aún no se tocó el destino."""
    file = directory / "new_content.txt"
    with file.open("wb") as handle:
        handle.writelines(content)
    return file


def _copy_first_bytes(source: BinaryIO, destination: BinaryIO, count: int) -> int:
    """Copia por bloques los primeros ``count`` bytes; devuelve cuántos pudo copiar."""
    copied = 0
    while copied < count and (block := source.read(min(_COPY_BLOCK_SIZE, count - copied))):
        destination.write(block)
        copied += len(block)
    return copied


class FolderTxtStorage:
    """Deja todo bajo una subcarpeta: cada modo de entrega escribe en la suya y no se mezclan."""

    def __init__(self, storage: TxtStorage, folder: str) -> None:
        self._storage = storage
        self._folder = folder

    def append(self, path: str, confirmed_bytes: int, content: Iterable[bytes]) -> StoredFile:
        return self._storage.append(f"{self._folder}/{path}", confirmed_bytes, content)


class VolumeTxtStorage:
    """Guarda en un volumen (o cualquier carpeta) bajo ``root``.

    Los volúmenes de Databricks no admiten agregar ni escribir en posiciones arbitrarias, solo
    escritura secuencial desde el principio. Por eso agregar es: copiar a disco local los
    primeros ``confirmed_bytes``, sumarles lo nuevo y copiar el archivo completo de vuelta.
    """

    def __init__(self, root: Path) -> None:
        self._root = root

    def append(self, path: str, confirmed_bytes: int, content: Iterable[bytes]) -> StoredFile:
        target = self._root / path
        size = target.stat().st_size if target.is_file() else None
        _require_confirmed_bytes(path, confirmed_bytes, size)
        with tempfile.TemporaryDirectory() as directory:
            new_content = _stage_new_content(Path(directory), content)
            if size == confirmed_bytes and new_content.stat().st_size == 0:
                return StoredFile(str(target), size)
            complete = self._join(path, target, confirmed_bytes, new_content, Path(directory))
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(complete, target)
            return StoredFile(str(target), complete.stat().st_size)

    @staticmethod
    def _join(
        path: str, target: Path, confirmed_bytes: int, new_content: Path, directory: Path
    ) -> Path:
        complete = directory / "complete.txt"
        with complete.open("wb") as output:
            if confirmed_bytes:
                with target.open("rb") as previous:
                    copied = _copy_first_bytes(previous, output, confirmed_bytes)
                if copied != confirmed_bytes:
                    raise _out_of_sync(path, confirmed_bytes, copied)
            with new_content.open("rb") as new:
                shutil.copyfileobj(new, output, _COPY_BLOCK_SIZE)
        return complete


class BlobTxtStorage:
    """Agrega a un append blob de un contenedor de Azure Blob Storage: solo viaja lo nuevo.

    Un append blob admite hasta 50 000 bloques; lo nuevo se agrupa en bloques de hasta 4 MiB
    para no gastarlos en pasadas pequeñas.
    """

    def __init__(self, container: ContainerClient) -> None:
        self._container = container

    def append(self, path: str, confirmed_bytes: int, content: Iterable[bytes]) -> StoredFile:
        blob = self._container.get_blob_client(path)
        size = _append_blob_size(blob, path)
        _require_confirmed_bytes(path, confirmed_bytes, size)
        # No se usa blob.url: puede incluir un token SAS y acabaría en los logs.
        location = f"{self._container.container_name}/{path}"
        with tempfile.TemporaryDirectory() as directory:
            new_content = _stage_new_content(Path(directory), content)
            if size == confirmed_bytes and new_content.stat().st_size == 0:
                return StoredFile(location, size)
            position = confirmed_bytes
            if size != confirmed_bytes:
                # Un append blob no se puede recortar: lo que sobra de una pasada que no terminó
                # se descarta recreando el blob con los bytes confirmados.
                confirmed = _download_first_bytes(blob, path, confirmed_bytes, Path(directory))
                blob.create_append_blob()
                position = _append_file(blob, confirmed, 0)
            position = _append_file(blob, new_content, position)
        return StoredFile(location, position)


def _append_blob_size(blob: BlobClient, path: str) -> int | None:
    from azure.storage.blob import BlobType

    if not blob.exists():
        return None
    properties = blob.get_blob_properties()
    if properties.blob_type != BlobType.APPENDBLOB:
        raise FileOutOfSyncError(
            f"El blob '{path}' es de tipo {properties.blob_type.value} y el pipeline solo agrega "
            "a append blobs. Elimínelo para que el pipeline lo cree de nuevo."
        )
    return properties.size


def _download_first_bytes(
    blob: BlobClient, path: str, confirmed_bytes: int, directory: Path
) -> Path:
    file = directory / "confirmed.txt"
    with file.open("wb") as handle:
        if confirmed_bytes:
            copied = blob.download_blob(offset=0, length=confirmed_bytes).readinto(handle)
            if copied != confirmed_bytes:
                raise _out_of_sync(path, confirmed_bytes, copied)
    return file


def _append_file(blob: BlobClient, file: Path, position: int) -> int:
    """Agrega el archivo en bloques de hasta 4 MiB; devuelve el tamaño del blob al terminar."""
    with file.open("rb") as handle:
        while block := handle.read(_APPEND_BLOCK_SIZE):
            _append_block(blob, block, position)
            position += len(block)
    return position


def _append_block(blob: BlobClient, block: bytes, position: int) -> None:
    from azure.core.exceptions import HttpResponseError
    from azure.storage.blob import StorageErrorCode

    try:
        # Con la posición esperada, dos escrituras a la vez no se mezclan: la segunda falla.
        blob.append_block(block, length=len(block), appendpos_condition=position)
    except HttpResponseError as error:
        if error.error_code != StorageErrorCode.APPEND_POSITION_CONDITION_NOT_MET:
            raise
        raise FileOutOfSyncError(
            f"Otro proceso escribió en el blob '{blob.blob_name}' mientras se le agregaba. "
            "Queda pendiente para la siguiente pasada."
        ) from None
