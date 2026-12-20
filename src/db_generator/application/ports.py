"""Puertos que la aplicación necesita del mundo exterior."""

from collections.abc import Iterable, Iterator, Mapping
from datetime import date
from typing import Protocol

from db_generator.domain.definition import TxtDefinition


class DefinitionRepository(Protocol):
    def get(self, name: str) -> TxtDefinition: ...


class RecordSource(Protocol):
    def read(self, query: str, process_date: date) -> Iterator[Mapping[str, object]]: ...


class TxtStorage(Protocol):
    def save(self, path: str, lines: Iterable[bytes]) -> str:
        """Guarda las líneas en ``path`` y devuelve la ubicación final.

        Si ``lines`` lanza una excepción no debe quedar ningún archivo en el destino
        ni alterarse el que ya existía.
        """
        ...
