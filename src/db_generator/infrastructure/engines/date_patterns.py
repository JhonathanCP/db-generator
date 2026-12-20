"""Patrones de fecha de strftime traducidos al lenguaje de cada motor."""

import re
from collections.abc import Callable, Mapping

from db_generator.domain.errors import InvalidDefinitionError

# Marcador de strftime, texto literal o un % suelto al final del patrón.
_PART = re.compile(r"%(.)|([^%]+)|(%)", re.DOTALL)


def translate_date_pattern(
    pattern: str, markers: Mapping[str, str], quote: Callable[[str], str]
) -> str:
    """Cambia cada marcador por su equivalente (``markers``) y protege el texto literal.

    Un marcador que el motor no puede reproducir con exactitud es un error de la definición:
    mejor rechazarlo que dar una fecha distinta a la del motor de referencia.
    """
    parts = []
    for marker, literal, dangling in _PART.findall(pattern):
        if literal:
            parts.append(quote(literal))
        elif marker == "%":
            parts.append(quote("%"))
        elif marker in markers:
            parts.append(markers[marker])
        else:
            shown = marker or dangling
            raise InvalidDefinitionError(
                f"El patrón de fecha '{pattern}' usa el marcador '%{shown}', que este motor no "
                "admite. Use el motor python o pandas."
            )
    return "".join(parts)
