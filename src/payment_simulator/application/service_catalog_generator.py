"""Genera un catálogo de empresas claramente ficticias, reproducible con una semilla."""

import random
from dataclasses import dataclass
from decimal import Decimal

from payment_simulator.domain.account_hash import hash_account_number
from payment_simulator.domain.commission import CommissionType
from payment_simulator.domain.credit_schedule import CreditMode
from payment_simulator.domain.errors import InvalidCatalogRequestError
from payment_simulator.domain.money import from_cents
from payment_simulator.domain.ruc import MAX_COMPANY_ID, fictitious_ruc
from payment_simulator.domain.service_catalog import (
    Account,
    Channel,
    Company,
    Service,
    ServiceCatalog,
    ServiceChannel,
    ServiceConfig,
)

_ACCOUNT_NUMBER_DIGITS = 14
_ACCOUNT_TYPES = ("CORRIENTE", "AHORROS")
_USD_ACCOUNT_PERCENT = 25
_USD_SERVICE_PERCENT = 30
_MAX_SERVICES_PER_COMPANY = 3
_SERVICE_CODE_PREFIX_LENGTH = 2
_SERVICE_CODE_NUMBER_DIGITS = 6
_ENABLED_CHANNEL_PERCENT = 75
_BACKGROUND_INTERVAL_MINUTES = 60
_BATCH_CUTOFF_TIME = "22:00"
_FIXED_COMMISSION_CENTS = (50, 200)
_PERCENT_COMMISSION_TENTHS = (5, 20)

_PLACES = (
    "Cañete",
    "Ñaña",
    "Junín",
    "Ancón",
    "Pachacámac",
    "Huánuco",
    "Chiclayo",
    "Piura",
    "Cajamarca",
    "Tacna",
    "Puno",
    "Huancayo",
    "Ayacucho",
    "Iquitos",
    "Tarapoto",
    "Cusco",
)
_CHANNELS = (
    Channel(1, "YAPE", "Yape", "DIGITAL", True),
    Channel(2, "BANCA_MOVIL", "Banca Móvil", "DIGITAL", True),
    Channel(3, "BANCA_INTERNET", "Banca por Internet", "DIGITAL", True),
    Channel(4, "VENTANILLA", "Ventanilla", "PRESENCIAL", True),
    Channel(5, "AGENTE", "Agente", "PRESENCIAL", True),
    Channel(6, "CAJERO", "Cajero", "PRESENCIAL", True),
)


@dataclass(frozen=True)
class _Industry:
    name: str
    legal_name_templates: tuple[str, ...]
    service_names: tuple[str, ...]


_INDUSTRIES = (
    _Industry(
        "LUZ",
        ("Distribuidora Eléctrica {place} Demo S.A.", "Energía {place} Demo S.A.C."),
        ("Recibo de luz residencial", "Recibo de luz comercial", "Alumbrado público"),
    ),
    _Industry(
        "AGUA",
        ("Agua Potable {place} Demo S.A.", "Servicio de Agua {place} Demo E.P.S."),
        ("Recibo de agua y desagüe", "Conexión de agua nueva", "Reposición de medidor"),
    ),
    _Industry(
        "GAS",
        ("Gas Natural {place} Demo S.A.", "Gas Doméstico {place} Demo S.A.C."),
        ("Recibo de gas natural", "Recarga de balón de gas", "Instalación de gas"),
    ),
    _Industry(
        "TELEFONIA",
        ("Telefonía {place} Demo S.A.", "Móvil {place} Demo S.A.C."),
        ("Recibo de telefonía móvil", "Recarga de línea prepago", "Plan postpago"),
    ),
    _Industry(
        "INTERNET",
        ("Fibra {place} Demo S.A.C.", "Internet {place} Demo S.A."),
        ("Internet hogar", "Internet empresarial", "Cable e internet"),
    ),
    _Industry(
        "EDUCACION",
        ("Colegio {place} Demo S.A.C.", "Instituto Demo de {place} S.A.C."),
        ("Pensión mensual", "Matrícula anual", "Derecho de examen"),
    ),
    _Industry(
        "SEGUROS",
        ("Seguros {place} Demo S.A.", "Previsión {place} Demo S.A."),
        ("Prima de seguro de vida", "Prima de seguro vehicular", "Seguro de salud familiar"),
    ),
    _Industry(
        "MUNICIPALIDAD",
        (
            "Municipalidad Distrital de {place} Demo",
            "Municipalidad Provincial de {place} Demo",
        ),
        ("Arbitrios municipales", "Impuesto predial", "Impuesto vehicular"),
    ),
)


_INDUSTRY_BY_NAME = {industry.name: industry for industry in _INDUSTRIES}


class ServiceCatalogGenerator:
    def __init__(self, salt: bytes, key: bytes) -> None:
        self._salt = salt
        self._key = key

    def generate(self, companies: int, seed: int) -> ServiceCatalog:
        if not 1 <= companies <= MAX_COMPANY_ID:
            raise InvalidCatalogRequestError(
                f"La cantidad de empresas debe estar entre 1 y {MAX_COMPANY_ID}."
            )
        rng = random.Random(seed)
        company_rows: list[Company] = []
        accounts: list[Account] = []
        services: list[Service] = []
        for company_id in range(1, companies + 1):
            company = self._company(company_id, rng)
            company_accounts = self._accounts(company, len(accounts) + 1, rng)
            company_rows.append(company)
            accounts.extend(company_accounts)
            services.extend(self._services(company, company_accounts, len(services) + 1, rng))
        return ServiceCatalog(
            companies=tuple(company_rows),
            accounts=tuple(accounts),
            services=tuple(services),
            channels=_CHANNELS,
            service_channels=tuple(self._service_channels(services, rng)),
            service_configs=tuple(self._service_configs(services, accounts, rng)),
        )

    def _company(self, company_id: int, rng: random.Random) -> Company:
        industry = rng.choice(_INDUSTRIES)
        place = rng.choice(_PLACES)
        return Company(
            company_id=company_id,
            ruc=fictitious_ruc(company_id),
            legal_name=rng.choice(industry.legal_name_templates).format(place=place),
            trade_name=f"{industry.name.capitalize()} {place} Demo",
            industry=industry.name,
            active=True,
        )

    def _accounts(
        self, company: Company, first_account_id: int, rng: random.Random
    ) -> list[Account]:
        currencies = ["PEN"]
        if _happens(_USD_ACCOUNT_PERCENT, rng):
            currencies.append("USD")
        return [
            self._account(first_account_id + offset, company, currency, rng)
            for offset, currency in enumerate(currencies)
        ]

    def _account(
        self, account_id: int, company: Company, currency: str, rng: random.Random
    ) -> Account:
        # El número solo existe aquí: del catálogo salen su hash y sus últimos 4 dígitos.
        number = f"{rng.randrange(10**_ACCOUNT_NUMBER_DIGITS):0{_ACCOUNT_NUMBER_DIGITS}d}"
        return Account(
            account_id=account_id,
            company_id=company.company_id,
            account_number_hash=hash_account_number(number, self._salt, self._key),
            account_last4=number[-4:],
            account_type=rng.choice(_ACCOUNT_TYPES),
            currency=currency,
            holder_name=company.legal_name,
            active=True,
        )

    def _services(
        self,
        company: Company,
        accounts: list[Account],
        first_service_id: int,
        rng: random.Random,
    ) -> list[Service]:
        industry = _INDUSTRY_BY_NAME[company.industry]
        names = rng.sample(industry.service_names, rng.randint(1, _MAX_SERVICES_PER_COMPANY))
        has_usd = any(account.currency == "USD" for account in accounts)
        services = []
        for service_id, name in enumerate(names, start=first_service_id):
            in_usd = has_usd and _happens(_USD_SERVICE_PERCENT, rng)
            services.append(
                Service(
                    service_id=service_id,
                    company_id=company.company_id,
                    service_code=_service_code(industry.name, service_id),
                    service_name=name,
                    category=industry.name,
                    currency="USD" if in_usd else "PEN",
                    active=True,
                )
            )
        return services

    def _service_channels(
        self, services: list[Service], rng: random.Random
    ) -> list[ServiceChannel]:
        links = []
        for service in services:
            enabled = [_happens(_ENABLED_CHANNEL_PERCENT, rng) for _ in _CHANNELS]
            if not any(enabled):
                enabled[rng.randrange(len(_CHANNELS))] = True
            links.extend(
                ServiceChannel(service.service_id, channel.channel_id, is_enabled)
                for channel, is_enabled in zip(_CHANNELS, enabled, strict=True)
            )
        return links

    def _service_configs(
        self, services: list[Service], accounts: list[Account], rng: random.Random
    ) -> list[ServiceConfig]:
        account_by_company_and_currency = {
            (account.company_id, account.currency): account.account_id for account in accounts
        }
        modes = _credit_modes(len(services), rng)
        return [
            self._service_config(
                service,
                account_by_company_and_currency[(service.company_id, service.currency)],
                mode,
                rng,
            )
            for service, mode in zip(services, modes, strict=True)
        ]

    def _service_config(
        self, service: Service, account_id: int, mode: CreditMode, rng: random.Random
    ) -> ServiceConfig:
        commission_type = rng.choice(list(CommissionType))
        return ServiceConfig(
            service_id=service.service_id,
            account_id=account_id,
            credit_mode=mode.value,
            credit_interval_minutes=(
                _BACKGROUND_INTERVAL_MINUTES if mode is CreditMode.BACKGROUND else None
            ),
            credit_cutoff_time=_BATCH_CUTOFF_TIME if mode is CreditMode.BATCH else None,
            commission_type=commission_type.value,
            commission_value=_commission_value(commission_type, rng),
        )


def _happens(percent: int, rng: random.Random) -> bool:
    return rng.randrange(100) < percent


def _service_code(category: str, service_id: int) -> str:
    prefix = category[:_SERVICE_CODE_PREFIX_LENGTH]
    return f"{prefix}{service_id:0{_SERVICE_CODE_NUMBER_DIGITS}d}"


def _credit_modes(count: int, rng: random.Random) -> list[CreditMode]:
    """Un modo por servicio; con 3 o más servicios aparecen los tres."""
    modes = list(CreditMode)
    if count < len(modes):
        return [rng.choice(modes) for _ in range(count)]
    chosen = modes + [rng.choice(modes) for _ in range(count - len(modes))]
    rng.shuffle(chosen)
    return chosen


def _commission_value(commission_type: CommissionType, rng: random.Random) -> Decimal:
    if commission_type is CommissionType.FIXED:
        return from_cents(rng.randint(*_FIXED_COMMISSION_CENTS))
    return Decimal(rng.randint(*_PERCENT_COMMISSION_TENTHS)).scaleb(-1)
