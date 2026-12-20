import hashlib
import hmac

from payment_simulator.domain.account_hash import hash_account_number

SALT = b"sal-de-prueba"
KEY = b"clave-de-prueba"


def test_hash_is_hmac_sha256_of_salt_plus_number_in_hexadecimal():
    expected = hmac.new(KEY, SALT + b"12345678901234", hashlib.sha256).hexdigest()

    assert hash_account_number("12345678901234", SALT, KEY) == expected
    assert len(expected) == 64


def test_hash_is_deterministic():
    assert hash_account_number("12345678901234", SALT, KEY) == hash_account_number(
        "12345678901234", SALT, KEY
    )


def test_hash_changes_with_the_number_the_salt_or_the_key():
    base = hash_account_number("12345678901234", SALT, KEY)

    assert hash_account_number("12345678901235", SALT, KEY) != base
    assert hash_account_number("12345678901234", b"otra-sal", KEY) != base
    assert hash_account_number("12345678901234", SALT, b"otra-clave") != base
