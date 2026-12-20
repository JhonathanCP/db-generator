"""Piezas de prueba del simulador: un catálogo mínimo hecho a mano y atajos para alterarlo."""

from dataclasses import replace
from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any

from payment_simulator.application.service_catalog_generator import ServiceCatalogGenerator
from payment_simulator.domain.company_credit import settle
from payment_simulator.domain.payment import Debt, DebtStatus, Payment
from payment_simulator.domain.service_catalog import (
    Account,
    Channel,
    Company,
    Service,
    ServiceCatalog,
    ServiceChannel,
    ServiceConfig,
)
from payment_simulator.domain.transaction_event import TransactionEvent, build_events

SALT = bytes.fromhex("00112233445566778899aabbccddeeff")
KEY = bytes.fromhex("ffeeddccbbaa99887766554433221100")
PROCESS_DATE = date(2026, 12, 19)
YAPE = Channel(1, "YAPE", "Yape", "DIGITAL", True)
VENTANILLA = Channel(2, "VENTANILLA", "Ventanilla", "PRESENCIAL", True)


def generated_catalog(companies: int = 50, seed: int = 2026) -> ServiceCatalog:
    return ServiceCatalogGenerator(SALT, KEY).generate(companies, seed)


def config(service_id: int, mode: str = "ONLINE", **overrides: Any) -> ServiceConfig:
    base = ServiceConfig(
        service_id=service_id,
        account_id=1,
        credit_mode=mode,
        credit_interval_minutes=60 if mode == "BACKGROUND" else None,
        credit_cutoff_time="22:00" if mode == "BATCH" else None,
        commission_type="FIXED",
        commission_value=Decimal("1.00"),
    )
    return replace(base, **overrides)


def small_catalog(modes: tuple[str, ...] = ("ONLINE",)) -> ServiceCatalog:
    """Una empresa con una cuenta PEN, un servicio por modo y dos canales habilitados."""
    services = tuple(
        Service(index, 1, f"SV{index:06d}", f"Servicio {index}", "LUZ", "PEN", True)
        for index in range(1, len(modes) + 1)
    )
    return ServiceCatalog(
        companies=(Company(1, "20999000011", "Luz Demo S.A.", "Luz Demo", "LUZ", True),),
        accounts=(Account(1, 1, "a" * 64, "1234", "CORRIENTE", "PEN", "Luz Demo S.A.", True),),
        services=services,
        channels=(YAPE, VENTANILLA),
        service_channels=tuple(
            ServiceChannel(service.service_id, channel.channel_id, True)
            for service in services
            for channel in (YAPE, VENTANILLA)
        ),
        service_configs=tuple(
            config(service.service_id, mode) for service, mode in zip(services, modes, strict=True)
        ),
    )


def pending_debt(
    number: int = 1, period: str = "202612", amount: str = "100.00", **overrides: Any
) -> Debt:
    base = Debt(
        debt_id=f"D20261219{number:07d}01",
        service_id=1,
        customer_code="000010000001",
        document_number=f"R000010000001{period}",
        period=period,
        due_date=date(2027, 1, 15),
        currency="PEN",
        amount=Decimal(amount),
        status=DebtStatus.PENDING,
        payment_id=None,
        issued_date=PROCESS_DATE,
    )
    return replace(base, **overrides)


def utc(year: int, month: int, day: int, hour: int = 0, minute: int = 0) -> datetime:
    return datetime(year, month, day, hour, minute, tzinfo=UTC)


def switch_off_service_channels(catalog: ServiceCatalog, service_id: int) -> ServiceCatalog:
    return replace(
        catalog,
        service_channels=tuple(
            replace(link, enabled=False) if link.service_id == service_id else link
            for link in catalog.service_channels
        ),
    )


def two_debt_events() -> list[TransactionEvent]:
    """Eventos de un pago BATCH de dos deudas (octubre y noviembre) por Yape."""
    catalog = small_catalog(("BATCH",))
    debts = [pending_debt(1, "202611", "100.50"), pending_debt(1, "202612", "50.00", debt_id="D2")]
    payment = Payment.create(
        "P202612190000001", tuple(debts), 1, utc(2026, 12, 19, 15, 30), catalog
    )
    settlement = settle([payment], catalog)
    return build_events(settlement.payments, debts, settlement.credits, catalog)
