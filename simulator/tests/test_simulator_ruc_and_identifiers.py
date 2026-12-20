from datetime import date

import pytest

from payment_simulator.domain import identifiers
from payment_simulator.domain.errors import InvalidCatalogRequestError
from payment_simulator.domain.ruc import MAX_COMPANY_ID, fictitious_ruc


def test_ruc_has_the_unassigned_prefix_the_company_id_and_a_check_digit():
    # Pesos 5,4,3,2,7,6,5,4,3,2 sobre 2099900001: 120; 11 - 120 % 11 = 1.
    assert fictitious_ruc(1) == "20999000011"


@pytest.mark.parametrize("company_id", [1, 2, 37, 1234, 54321, MAX_COMPANY_ID])
def test_ruc_has_eleven_digits_and_a_valid_check_digit(company_id):
    ruc = fictitious_ruc(company_id)

    total = sum(int(d) * w for d, w in zip(ruc[:10], (5, 4, 3, 2, 7, 6, 5, 4, 3, 2), strict=True))
    remainder = 11 - total % 11
    assert len(ruc) == 11
    assert ruc.isdigit()
    assert ruc.startswith("20999")
    assert int(ruc[10]) == {10: 0, 11: 1}.get(remainder, remainder)


@pytest.mark.parametrize("company_id", [0, -1, MAX_COMPANY_ID + 1])
def test_ruc_rejects_ids_that_do_not_fit(company_id):
    with pytest.raises(InvalidCatalogRequestError):
        fictitious_ruc(company_id)


def test_identifiers_follow_the_documented_formats():
    code = identifiers.customer_code(12, 345)
    payment = identifiers.payment_id(date(2026, 12, 19), 345)

    assert code == "000120000345"
    assert payment == "P202612190000345"
    assert identifiers.transaction_id(payment, 3) == "P20261219000034503"
    assert identifiers.debt_id(date(2026, 12, 19), 345, 2) == "D20261219000034502"
    assert identifiers.document_number(code, "202610") == "R000120000345202610"
