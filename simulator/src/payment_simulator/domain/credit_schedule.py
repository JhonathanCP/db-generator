"""Cuándo se le abona a la empresa lo que cobró.

Cada modo tiene su regla (Strategy): todas reciben el instante del pago, en hora de Lima,
y devuelven el instante del abono.
"""

from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import datetime, time, timedelta
from enum import StrEnum

from payment_simulator.domain.errors import InvalidCreditConfigError

_MINUTES_PER_DAY = 24 * 60
_CUTOFF_FORMAT = "%H:%M"


class CreditMode(StrEnum):
    ONLINE = "ONLINE"
    BACKGROUND = "BACKGROUND"
    BATCH = "BATCH"


class CreditRule(ABC):
    @abstractmethod
    def credit_moment(self, paid_at: datetime) -> datetime:
        """Instante en que se abona un pago hecho en ``paid_at``."""


@dataclass(frozen=True)
class OnlineCredit(CreditRule):
    def credit_moment(self, paid_at: datetime) -> datetime:
        return paid_at


@dataclass(frozen=True)
class BackgroundCredit(CreditRule):
    """Ciclos de ``interval_minutes`` contados desde la medianoche; se abona al cierre del ciclo.

    Un pago exacto en el límite pertenece al ciclo que empieza, no al que termina.
    """

    interval_minutes: int

    def credit_moment(self, paid_at: datetime) -> datetime:
        midnight = paid_at.replace(hour=0, minute=0, second=0, microsecond=0)
        interval = timedelta(minutes=self.interval_minutes)
        closed_cycles = (paid_at - midnight) // interval
        cycle_end = midnight + interval * (closed_cycles + 1)
        # El último ciclo del día se corta a medianoche: los ciclos se cuentan por día.
        return min(cycle_end, midnight + timedelta(days=1))


@dataclass(frozen=True)
class BatchCredit(CreditRule):
    """Un corte diario: lo pagado antes se abona hoy a esa hora; lo demás, mañana."""

    cutoff: time

    def credit_moment(self, paid_at: datetime) -> datetime:
        today_cutoff = datetime.combine(paid_at.date(), self.cutoff, tzinfo=paid_at.tzinfo)
        if paid_at < today_cutoff:
            return today_cutoff
        return today_cutoff + timedelta(days=1)


def credit_rule_for(
    mode: CreditMode, interval_minutes: int | None, cutoff_time: str | None
) -> CreditRule:
    match mode:
        case CreditMode.ONLINE:
            return OnlineCredit()
        case CreditMode.BACKGROUND:
            return BackgroundCredit(_valid_interval(interval_minutes))
        case CreditMode.BATCH:
            return BatchCredit(_valid_cutoff(cutoff_time))


def _valid_interval(interval_minutes: int | None) -> int:
    if interval_minutes is None or not 1 <= interval_minutes <= _MINUTES_PER_DAY:
        raise InvalidCreditConfigError(
            f"El modo BACKGROUND requiere un intervalo entre 1 y {_MINUTES_PER_DAY} minutos."
        )
    return interval_minutes


def _valid_cutoff(cutoff_time: str | None) -> time:
    if cutoff_time is None:
        raise InvalidCreditConfigError("El modo BATCH requiere una hora de corte HH:mm.")
    try:
        return datetime.strptime(cutoff_time, _CUTOFF_FORMAT).time()
    except ValueError as error:
        raise InvalidCreditConfigError("El modo BATCH requiere una hora de corte HH:mm.") from error
