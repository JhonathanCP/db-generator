from collections import Counter

import pytest
from simulator_samples import KEY, generated_catalog

from payment_simulator.application.service_catalog_generator import ServiceCatalogGenerator
from payment_simulator.domain.errors import InvalidCatalogRequestError

INDUSTRIES = {
    "LUZ",
    "AGUA",
    "GAS",
    "TELEFONIA",
    "INTERNET",
    "EDUCACION",
    "SEGUROS",
    "MUNICIPALIDAD",
}
SUNAT_WEIGHTS = (5, 4, 3, 2, 7, 6, 5, 4, 3, 2)


def has_valid_check_digit(ruc: str) -> bool:
    total = sum(int(digit) * weight for digit, weight in zip(ruc[:10], SUNAT_WEIGHTS, strict=True))
    remainder = 11 - total % 11
    return int(ruc[10]) == {10: 0, 11: 1}.get(remainder, remainder)


def test_same_seed_gives_the_same_catalog_and_another_seed_a_different_one():
    assert generated_catalog(30, seed=7) == generated_catalog(30, seed=7)
    assert generated_catalog(30, seed=7) != generated_catalog(30, seed=8)


def test_the_requested_number_of_companies_is_created_with_sequential_ids():
    catalog = generated_catalog(40)

    assert [c.company_id for c in catalog.companies] == list(range(1, 41))
    assert [a.account_id for a in catalog.accounts] == list(range(1, len(catalog.accounts) + 1))
    assert [s.service_id for s in catalog.services] == list(range(1, len(catalog.services) + 1))


def test_every_ruc_has_eleven_digits_the_unassigned_prefix_and_a_valid_check_digit():
    rucs = [company.ruc for company in generated_catalog(200).companies]

    assert all(len(ruc) == 11 and ruc.isdigit() and ruc.startswith("20999") for ruc in rucs)
    assert all(has_valid_check_digit(ruc) for ruc in rucs)
    assert len(set(rucs)) == len(rucs)


def test_companies_are_obviously_fictitious_and_cover_the_industries_with_eñes_and_tildes():
    companies = generated_catalog(100).companies

    assert all("Demo" in c.legal_name and "Demo" in c.trade_name for c in companies)
    assert all(len(c.legal_name) <= 60 for c in companies)
    assert {c.industry for c in companies} == INDUSTRIES
    names = "".join(c.legal_name for c in companies)
    assert "ñ" in names.lower()
    assert any(letter in names for letter in "áéíóúÁÉÍÓÚ")


def test_every_company_has_a_pen_account_and_some_also_a_usd_account():
    catalog = generated_catalog(200)

    currencies = Counter(a.currency for a in catalog.accounts)
    assert currencies["PEN"] == 200
    assert 0 < currencies["USD"] < 200
    per_company = Counter((a.company_id, a.currency) for a in catalog.accounts)
    assert set(per_company.values()) == {1}


def test_accounts_keep_only_the_hash_and_the_last_four_digits():
    catalog = generated_catalog(50)

    for account in catalog.accounts:
        assert len(account.account_number_hash) == 64
        int(account.account_number_hash, 16)
        assert len(account.account_last4) == 4 and account.account_last4.isdigit()
        assert account.account_type in {"CORRIENTE", "AHORROS"}
    assert len({a.account_number_hash for a in catalog.accounts}) == len(catalog.accounts)


def test_the_hash_depends_on_the_salt_and_the_key_it_was_given():
    other = ServiceCatalogGenerator(b"otra-sal", KEY).generate(5, 2026)

    assert (
        other.accounts[0].account_number_hash
        != generated_catalog(5).accounts[0].account_number_hash
    )


def test_each_company_has_one_to_three_services_with_short_unique_codes():
    catalog = generated_catalog(200)

    per_company = Counter(s.company_id for s in catalog.services)
    assert set(per_company) == {c.company_id for c in catalog.companies}
    assert set(per_company.values()) == {1, 2, 3}
    codes = [s.service_code for s in catalog.services]
    assert len(set(codes)) == len(codes)
    assert all(len(code) <= 8 for code in codes)
    assert all(len(s.service_name) <= 40 for s in catalog.services)
    company_industry = {c.company_id: c.industry for c in catalog.companies}
    assert all(s.category == company_industry[s.company_id] for s in catalog.services)


def test_usd_services_exist_only_where_the_company_has_a_usd_account():
    catalog = generated_catalog(200)

    usd_companies = {a.company_id for a in catalog.accounts if a.currency == "USD"}
    usd_services = [s for s in catalog.services if s.currency == "USD"]
    assert usd_services
    assert all(s.company_id in usd_companies for s in usd_services)


def test_the_six_channels_exist_with_their_type():
    channels = generated_catalog(1).channels

    assert [(c.channel_code, c.channel_name, c.channel_type) for c in channels] == [
        ("YAPE", "Yape", "DIGITAL"),
        ("BANCA_MOVIL", "Banca Móvil", "DIGITAL"),
        ("BANCA_INTERNET", "Banca por Internet", "DIGITAL"),
        ("VENTANILLA", "Ventanilla", "PRESENCIAL"),
        ("AGENTE", "Agente", "PRESENCIAL"),
        ("CAJERO", "Cajero", "PRESENCIAL"),
    ]
    assert all(c.active for c in channels)


def test_every_service_has_a_row_for_each_channel_with_about_three_quarters_enabled():
    catalog = generated_catalog(300)

    links = Counter(link.service_id for link in catalog.service_channels)
    assert set(links.values()) == {6}
    assert len(links) == len(catalog.services)
    for service in catalog.services:
        assert catalog.enabled_channels(service.service_id)
    enabled = sum(link.enabled for link in catalog.service_channels)
    assert 0.70 < enabled / len(catalog.service_channels) < 0.82


@pytest.mark.parametrize("seed", range(10))
def test_the_three_credit_modes_appear_whenever_there_are_three_or_more_services(seed):
    catalog = generated_catalog(3, seed)

    assert len(catalog.services) >= 3
    assert {c.credit_mode for c in catalog.service_configs} == {"ONLINE", "BACKGROUND", "BATCH"}


def test_each_service_is_configured_consistently_with_its_credit_mode_and_commission():
    catalog = generated_catalog(200)

    assert len(catalog.service_configs) == len(catalog.services)
    for config in catalog.service_configs:
        service = catalog.service(config.service_id)
        account = catalog.account(config.account_id)
        assert (account.company_id, account.currency) == (service.company_id, service.currency)
        assert config.credit_interval_minutes == (
            60 if config.credit_mode == "BACKGROUND" else None
        )
        assert config.credit_cutoff_time == ("22:00" if config.credit_mode == "BATCH" else None)
        if config.commission_type == "FIXED":
            assert 0.50 <= config.commission_value <= 2.00
        else:
            assert 0.5 <= config.commission_value <= 2.0
        assert config.credit_rule() is not None


def test_everything_in_a_new_catalog_is_active():
    catalog = generated_catalog(30)

    assert all(c.active for c in catalog.companies)
    assert all(a.active for a in catalog.accounts)
    assert all(s.active for s in catalog.services)
    assert len(catalog.payable_services()) == len(catalog.services)


@pytest.mark.parametrize("companies", [0, -1, 100_000])
def test_the_number_of_companies_must_fit_in_five_digits(companies):
    with pytest.raises(InvalidCatalogRequestError):
        generated_catalog(companies)
