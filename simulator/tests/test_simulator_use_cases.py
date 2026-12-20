from dataclasses import replace
from datetime import date
from decimal import Decimal

import pytest

from payment_simulator.application.create_service_catalog import CreateServiceCatalog
from payment_simulator.application.service_catalog_generator import ServiceCatalogGenerator
from payment_simulator.application.simulate_payments import SimulatePayments
from payment_simulator.domain.errors import ForeignCatalogError, NoPayableServicesError
from simulator_samples import KEY, PROCESS_DATE, SALT, generated_catalog


class InMemoryCatalogs:
    def __init__(self, catalog=None):
        self.catalog = catalog
        self.saves = 0

    def is_empty(self):
        return self.catalog is None

    def save(self, catalog):
        self.catalog = catalog
        self.saves += 1

    def load(self):
        return self.catalog


class InMemoryCollections:
    def __init__(self, journal):
        self.debts, self.payments, self.credits = [], [], []
        self._journal = journal

    def next_customer_number(self):
        numbers = [int(debt.customer_code[-7:]) for debt in self.debts]
        return max(numbers, default=0) + 1

    def save(self, debts, payments, credits):
        self._journal.append("save")
        self.debts += debts
        self.payments += payments
        self.credits += credits


class RecordingPublisher:
    def __init__(self, journal):
        self.events = []
        self._journal = journal

    def publish(self, events):
        self._journal.append("publish")
        self.events += events


@pytest.fixture
def world():
    journal = []
    catalogs = InMemoryCatalogs(generated_catalog(40))
    collections = InMemoryCollections(journal)
    publisher = RecordingPublisher(journal)
    return (
        catalogs,
        collections,
        publisher,
        journal,
        SimulatePayments(catalogs, collections, publisher),
    )


def test_it_saves_everything_and_publishes_one_event_per_transaction_after_saving(world):
    _, collections, publisher, journal, simulate = world

    result = simulate.execute(PROCESS_DATE, payments=200, seed=1)

    assert journal == ["save", "publish"]
    assert result.payments == len(collections.payments) == 200
    assert result.transactions == len(publisher.events)
    assert result.transactions == sum(p.transaction_count for p in collections.payments)
    assert {e.transaction_id for e in publisher.events} == {
        t.transaction_id for p in collections.payments for t in p.transactions
    }


def test_the_result_totals_each_currency_separately(world):
    _, collections, _, _, simulate = world

    result = simulate.execute(PROCESS_DATE, payments=400, seed=1)

    assert set(result.total_amount) == {"PEN", "USD"}
    for currency, total in result.total_amount.items():
        assert total == sum(p.total_amount for p in collections.payments if p.currency == currency)
    assert isinstance(result.total_amount["PEN"], Decimal)


def test_credits_add_up_to_the_transactions_of_the_day(world):
    _, collections, _, _, simulate = world

    simulate.execute(PROCESS_DATE, payments=300, seed=1)

    transactions = [t for p in collections.payments for t in p.transactions]
    assert sum(c.gross_amount for c in collections.credits) == sum(t.amount for t in transactions)
    assert sum(c.commission_amount for c in collections.credits) == sum(
        t.commission_amount for t in transactions
    )
    assert sum(c.transaction_count for c in collections.credits) == len(transactions)
    assert {t.credit_id for t in transactions} == {c.credit_id for c in collections.credits}
    assert {c.credit_mode for c in collections.credits} == {"ONLINE", "BACKGROUND", "BATCH"}


def test_the_same_seed_on_the_same_day_gives_the_same_collection_in_a_fresh_environment():
    outcomes = []
    for _ in range(2):
        journal = []
        collections = InMemoryCollections(journal)
        SimulatePayments(
            InMemoryCatalogs(generated_catalog(40)), collections, RecordingPublisher(journal)
        ).execute(PROCESS_DATE, payments=100, seed=5)
        outcomes.append(collections.payments)

    assert outcomes[0] == outcomes[1]


def test_running_the_same_day_again_adds_new_and_different_payments(world):
    _, collections, publisher, _, simulate = world

    simulate.execute(PROCESS_DATE, payments=150, seed=1)
    first_ids = {p.payment_id for p in collections.payments}
    first_debts = len(collections.debts)
    first_customers = {d.customer_code for d in collections.debts}
    simulate.execute(PROCESS_DATE, payments=150, seed=1)

    second = collections.payments[150:]
    assert not first_ids & {p.payment_id for p in second}
    assert not first_customers & {d.customer_code for d in collections.debts[first_debts:]}
    event_ids = [e.transaction_id for e in publisher.events]
    assert len(set(event_ids)) == len(event_ids)
    debt_ids = [d.debt_id for d in collections.debts]
    assert len(set(debt_ids)) == len(debt_ids)
    assert collections.payments[0].transactions != second[0].transactions


def test_without_payable_services_it_fails_before_saving_or_publishing(world):
    catalogs, collections, publisher, journal, simulate = world
    catalogs.catalog = replace(
        catalogs.catalog,
        services=tuple(replace(s, active=False) for s in catalogs.catalog.services),
    )

    with pytest.raises(NoPayableServicesError, match="active y enabled"):
        simulate.execute(PROCESS_DATE, payments=10, seed=1)

    assert journal == []
    assert collections.payments == [] and publisher.events == []


def test_a_zero_payment_simulation_publishes_nothing_and_totals_nothing(world):
    _, _, publisher, _, simulate = world

    result = simulate.execute(date(2026, 12, 19), payments=0, seed=1)

    assert (result.payments, result.transactions, result.total_amount) == (0, 0, {})
    assert publisher.events == []


def test_create_catalog_generates_and_saves_when_there_is_none():
    catalogs = InMemoryCatalogs()
    use_case = CreateServiceCatalog(catalogs, ServiceCatalogGenerator(SALT, KEY))

    result = use_case.execute(companies=12, seed=3)

    assert (result.created, result.companies) == (True, 12)
    assert catalogs.saves == 1
    assert len(catalogs.catalog.companies) == 12


def test_create_catalog_leaves_an_existing_one_untouched_and_says_so():
    existing = generated_catalog(5)
    switched = replace(
        existing, companies=(replace(existing.companies[0], active=False), *existing.companies[1:])
    )
    catalogs = InMemoryCatalogs(switched)
    use_case = CreateServiceCatalog(catalogs, ServiceCatalogGenerator(SALT, KEY))

    result = use_case.execute(companies=99, seed=3)

    assert (result.created, result.companies) == (False, 5)
    assert catalogs.saves == 0
    assert catalogs.catalog is switched


def with_a_real_company(catalog):
    real = replace(catalog.companies[0], ruc="20100000001")
    return replace(catalog, companies=(real, *catalog.companies[1:]))


def test_without_a_publisher_it_only_saves_in_the_tables():
    journal = []
    collections = InMemoryCollections(journal)
    simulate = SimulatePayments(InMemoryCatalogs(generated_catalog(20)), collections, None)

    result = simulate.execute(PROCESS_DATE, payments=30, seed=1)

    assert journal == ["save"]
    assert result.payments == len(collections.payments) == 30


def test_it_refuses_to_simulate_over_companies_it_did_not_create(world):
    catalogs, collections, publisher, journal, simulate = world
    catalogs.catalog = with_a_real_company(catalogs.catalog)

    with pytest.raises(ForeignCatalogError, match="origen real"):
        simulate.execute(PROCESS_DATE, payments=10, seed=1)

    assert journal == []
    assert collections.payments == [] and publisher.events == []


def test_create_catalog_stops_when_the_existing_one_has_real_companies():
    catalogs = InMemoryCatalogs(with_a_real_company(generated_catalog(5)))
    use_case = CreateServiceCatalog(catalogs, ServiceCatalogGenerator(SALT, KEY))

    with pytest.raises(ForeignCatalogError, match="1 empresas"):
        use_case.execute(companies=10, seed=1)

    assert catalogs.saves == 0
