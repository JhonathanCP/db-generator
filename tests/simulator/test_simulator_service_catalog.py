from dataclasses import replace

from simulator_samples import VENTANILLA, YAPE, small_catalog, switch_off_service_channels

from payment_simulator.domain.service_catalog import ServiceChannel


def test_an_active_service_with_an_enabled_channel_is_payable():
    catalog = small_catalog()

    assert catalog.payable_services() == catalog.services
    assert catalog.enabled_channels(1) == (YAPE, VENTANILLA)


def test_a_disabled_service_channel_is_not_enabled():
    catalog = small_catalog()
    catalog = replace(
        catalog,
        service_channels=(ServiceChannel(1, 1, False), ServiceChannel(1, 2, True)),
    )

    assert catalog.enabled_channels(1) == (VENTANILLA,)


def test_an_inactive_channel_is_not_enabled_even_if_the_service_enabled_it():
    catalog = small_catalog()
    catalog = replace(catalog, channels=(replace(YAPE, active=False), VENTANILLA))

    assert catalog.enabled_channels(1) == (VENTANILLA,)


def test_a_service_without_usable_channels_is_not_payable():
    catalog = switch_off_service_channels(small_catalog(), 1)

    assert catalog.enabled_channels(1) == ()
    assert catalog.payable_services() == ()


def test_an_inactive_service_is_not_payable():
    catalog = small_catalog()
    catalog = replace(catalog, services=(replace(catalog.services[0], active=False),))

    assert catalog.payable_services() == ()


def test_an_inactive_company_makes_its_services_not_payable():
    catalog = small_catalog()
    catalog = replace(catalog, companies=(replace(catalog.companies[0], active=False),))

    assert catalog.payable_services() == ()


def test_an_inactive_credit_account_makes_the_service_not_payable():
    catalog = small_catalog()
    catalog = replace(catalog, accounts=(replace(catalog.accounts[0], active=False),))

    assert catalog.payable_services() == ()


def test_a_service_without_configuration_is_not_payable():
    catalog = replace(small_catalog(), service_configs=())

    assert catalog.payable_services() == ()


def test_lookups_find_each_entity_by_id():
    catalog = small_catalog(("ONLINE", "BATCH"))

    assert catalog.company(1) is catalog.companies[0]
    assert catalog.account(1) is catalog.accounts[0]
    assert catalog.service(2) is catalog.services[1]
    assert catalog.channel(2) is VENTANILLA
    assert catalog.config(2).credit_mode == "BATCH"
