"""Almacenamiento del TXT generado: volumen de Databricks o blob storage."""

from __future__ import annotations

import shutil
import tempfile
from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from azure.storage.blob import ContainerClient


@contextmanager
def _complete_local_file(lines: Iterable[bytes]) -> Iterator[Path]:
    """Escribe las líneas en un archivo temporal y lo entrega solo si quedó completo.

    Si ``lines`` falla a mitad, la excepción sale antes de entregar el archivo y el
    temporal se borra: el destino nunca ve un archivo parcial.
    """
    with tempfile.TemporaryDirectory() as directory:
        file = Path(directory) / "output.txt"
        with file.open("wb") as handle:
            handle.writelines(lines)
        yield file


class VolumeTxtStorage:
    """Guarda en un volumen (o cualquier carpeta) bajo ``root``."""

    def __init__(self, root: Path) -> None:
        self._root = root

    def save(self, path: str, lines: Iterable[bytes]) -> str:
        target = self._root / path
        with _complete_local_file(lines) as complete:
            target.parent.mkdir(parents=True, exist_ok=True)
            # Los volúmenes de Databricks (FUSE) solo admiten escritura secuencial: por eso
            # se escribe antes en disco local y se copia de una vez, sin abrir el destino
            # para escribir línea a línea.
            shutil.copyfile(complete, target)
        return str(target)


class BlobTxtStorage:
    """Sube a un contenedor de Azure Blob Storage."""

    def __init__(self, container: ContainerClient) -> None:
        self._container = container

    def save(self, path: str, lines: Iterable[bytes]) -> str:
        with _complete_local_file(lines) as complete, complete.open("rb") as data:
            self._container.upload_blob(name=path, data=data, overwrite=True)
        # No se usa blob.url: puede incluir un token SAS y acabaría en los logs.
        return f"{self._container.container_name}/{path}"
