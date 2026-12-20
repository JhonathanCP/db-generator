"""Lo que los motores necesitan de cada campo y el dominio no expone."""

from db_generator.domain.fields import DecimalField, Field, IntegerField


def decimals_of(field: Field) -> int:
    """Decimales implícitos de un campo numérico."""
    return field.decimals if isinstance(field, DecimalField) else 0


def shows_point(field: Field) -> bool:
    return isinstance(field, DecimalField) and field.show_point and field.decimals > 0


def fill_of(field: Field) -> str:
    """Carácter con el que el layout de ancho fijo completa el campo."""
    return "0" if isinstance(field, IntegerField | DecimalField) else " "


def kept_digits(field: Field) -> int:
    """Dígitos que el número conserva aunque sean ceros: con punto visible, uno antes del punto."""
    return decimals_of(field) + 1 if shows_point(field) else 1
