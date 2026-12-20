"""Definición completa de un archivo TXT: qué consultar, dónde dejarlo y cómo formatearlo."""

from dataclasses import dataclass
from datetime import date
from pathlib import PurePosixPath

from db_generator.domain.errors import InvalidDefinitionError
from db_generator.domain.layout import Layout


@dataclass(frozen=True)
class TxtDefinition:
    name: str
    query: str
    path_pattern: str
    layout: Layout

    def __post_init__(self) -> None:
        if not self.query.strip():
            raise InvalidDefinitionError(f"Definición '{self.name}': la consulta está vacía.")
        self._validate_path_pattern()

    def path_for(self, process_date: date, sequence: int = 0) -> str:
        """Ruta del archivo de una fecha; con ``sequence``, la de uno de los varios de ese día."""
        path = PurePosixPath(self.path_pattern.format(process_date=process_date))
        if sequence:
            path = path.with_name(f"{path.stem}_{sequence:03d}{path.suffix}")
        return str(path)

    def _validate_path_pattern(self) -> None:
        path = PurePosixPath(self.path_pattern)
        if not self.path_pattern or path.is_absolute() or ".." in path.parts:
            raise InvalidDefinitionError(
                f"Definición '{self.name}': la ruta debe ser relativa y sin '..'."
            )
        try:
            self.path_for(date(2000, 1, 1))
        except (KeyError, IndexError, AttributeError, ValueError):
            raise InvalidDefinitionError(
                f"Definición '{self.name}': el patrón de ruta solo admite el marcador "
                "{process_date}, por ejemplo {process_date:%Y%m%d}."
            ) from None
