"""RUC ficticio con dígito verificador de la SUNAT."""

from payment_simulator.domain.errors import InvalidCatalogRequestError

# El prefijo 20999 es un rango que la SUNAT no asigna: ningún RUC generado es de una empresa real.
_UNASSIGNED_PREFIX = "20999"
_WEIGHTS = (5, 4, 3, 2, 7, 6, 5, 4, 3, 2)
_MODULUS = 11
_COMPANY_ID_DIGITS = 5
MAX_COMPANY_ID = 10**_COMPANY_ID_DIGITS - 1


def is_fictitious_ruc(ruc: str) -> bool:
    return ruc.startswith(_UNASSIGNED_PREFIX)


def check_digit(first_ten_digits: str) -> int:
    total = sum(
        int(digit) * weight for digit, weight in zip(first_ten_digits, _WEIGHTS, strict=True)
    )
    return (_MODULUS - total % _MODULUS) % 10


def fictitious_ruc(company_id: int) -> str:
    if not 1 <= company_id <= MAX_COMPANY_ID:
        raise InvalidCatalogRequestError(
            f"El identificador de empresa debe estar entre 1 y {MAX_COMPANY_ID}."
        )
    body = f"{_UNASSIGNED_PREFIX}{company_id:0{_COMPANY_ID_DIGITS}d}"
    return f"{body}{check_digit(body)}"
