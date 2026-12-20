"""Catálogo maestro: empresas, cuentas, servicios, canales y su configuración.

Los interruptores ``active`` y ``enabled`` se respetan al decidir qué se puede pagar.
"""

from dataclasses import dataclass
from decimal import Decimal
from functools import cached_property

from payment_simulator.domain.commission import CommissionType, commission_for
from payment_simulator.domain.credit_schedule import CreditMode, CreditRule, credit_rule_for
from payment_simulator.domain.errors import ForeignCatalogError, InvalidCreditConfigError
from payment_simulator.domain.ruc import is_fictitious_ruc


@dataclass(frozen=True)
class Company:
    company_id: int
    ruc: str
    legal_name: str
    trade_name: str
    industry: str
    active: bool


@dataclass(frozen=True)
class Account:
    account_id: int
    company_id: int
    account_number_hash: str
    account_last4: str
    account_type: str
    currency: str
    holder_name: str
    active: bool


@dataclass(frozen=True)
class Service:
    service_id: int
    company_id: int
    service_code: str
    service_name: str
    category: str
    currency: str
    active: bool


@dataclass(frozen=True)
class Channel:
    channel_id: int
    channel_code: str
    channel_name: str
    channel_type: str
    active: bool


@dataclass(frozen=True)
class ServiceChannel:
    service_id: int
    channel_id: int
    enabled: bool


@dataclass(frozen=True)
class ServiceConfig:
    service_id: int
    account_id: int
    credit_mode: str
    credit_interval_minutes: int | None
    credit_cutoff_time: str | None
    commission_type: str
    commission_value: Decimal

    @property
    def mode(self) -> CreditMode:
        try:
            return CreditMode(self.credit_mode)
        except ValueError as error:
            raise InvalidCreditConfigError(
                f"Servicio {self.service_id}: modo de abono desconocido '{self.credit_mode}'."
            ) from error

    def credit_rule(self) -> CreditRule:
        return credit_rule_for(self.mode, self.credit_interval_minutes, self.credit_cutoff_time)

    def commission_for(self, amount: Decimal) -> Decimal:
        return commission_for(amount, CommissionType(self.commission_type), self.commission_value)


@dataclass(frozen=True)
class ServiceCatalog:
    companies: tuple[Company, ...]
    accounts: tuple[Account, ...]
    services: tuple[Service, ...]
    channels: tuple[Channel, ...]
    service_channels: tuple[ServiceChannel, ...]
    service_configs: tuple[ServiceConfig, ...]

    def require_only_fictitious_companies(self) -> None:
        """El simulador solo escribe donde todas las empresas son suyas (RUC ficticio)."""
        foreign = sum(not is_fictitious_ruc(company.ruc) for company in self.companies)
        if foreign:
            raise ForeignCatalogError(
                f"El catálogo tiene {foreign} empresas con RUC real o ajeno al simulador: "
                "no se escribe nada. El simulador no debe ejecutarse contra un origen real."
            )

    def payable_services(self) -> tuple[Service, ...]:
        """Servicios con empresa, servicio y cuenta de abono activos y algún canal utilizable."""
        return tuple(
            service
            for service in self.services
            if service.active
            and self._company_by_id[service.company_id].active
            and self._credit_account_is_active(service.service_id)
            and self._enabled_channels_by_service.get(service.service_id)
        )

    def enabled_channels(self, service_id: int) -> tuple[Channel, ...]:
        """Canales activos en los que el servicio está habilitado."""
        return self._enabled_channels_by_service.get(service_id, ())

    def company(self, company_id: int) -> Company:
        return self._company_by_id[company_id]

    def account(self, account_id: int) -> Account:
        return self._account_by_id[account_id]

    def service(self, service_id: int) -> Service:
        return self._service_by_id[service_id]

    def channel(self, channel_id: int) -> Channel:
        return self._channel_by_id[channel_id]

    def config(self, service_id: int) -> ServiceConfig:
        return self._config_by_service[service_id]

    def _credit_account_is_active(self, service_id: int) -> bool:
        config = self._config_by_service.get(service_id)
        return config is not None and self._account_by_id[config.account_id].active

    @cached_property
    def _company_by_id(self) -> dict[int, Company]:
        return {company.company_id: company for company in self.companies}

    @cached_property
    def _account_by_id(self) -> dict[int, Account]:
        return {account.account_id: account for account in self.accounts}

    @cached_property
    def _service_by_id(self) -> dict[int, Service]:
        return {service.service_id: service for service in self.services}

    @cached_property
    def _channel_by_id(self) -> dict[int, Channel]:
        return {channel.channel_id: channel for channel in self.channels}

    @cached_property
    def _config_by_service(self) -> dict[int, ServiceConfig]:
        return {config.service_id: config for config in self.service_configs}

    @cached_property
    def _enabled_channels_by_service(self) -> dict[int, tuple[Channel, ...]]:
        enabled: dict[int, list[Channel]] = {}
        for link in self.service_channels:
            channel = self._channel_by_id[link.channel_id]
            if link.enabled and channel.active:
                enabled.setdefault(link.service_id, []).append(channel)
        return {service_id: tuple(channels) for service_id, channels in enabled.items()}
