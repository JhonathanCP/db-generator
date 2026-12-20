"""Hash de números de cuenta: el catálogo nunca guarda el número en claro."""

import hashlib
import hmac


def hash_account_number(number: str, salt: bytes, key: bytes) -> str:
    """HMAC-SHA256 con ``key`` sobre ``salt + number``, en hexadecimal."""
    return hmac.new(key, salt + number.encode("ascii"), hashlib.sha256).hexdigest()
