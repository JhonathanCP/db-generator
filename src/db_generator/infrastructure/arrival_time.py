"""Instantes de llegada en microsegundos desde 1970, los mismos de ``ingestion_order``."""

from datetime import UTC, date, datetime, timedelta
from zoneinfo import ZoneInfo

from pyspark.sql import Column, SparkSession
from pyspark.sql import functions as sf

LIMA = ZoneInfo("America/Lima")
_MICROSECONDS_PER_DAY = 86_400_000_000


def now_micros(spark: SparkSession) -> int:
    """La hora de Spark: la misma con la que se llena ``ingested_at``."""
    return spark.sql("SELECT unix_micros(current_timestamp())").first()[0]


def lookback_start(micros: int, lookback_days: int) -> Column:
    """El instante ``lookback_days`` antes de ``micros``, como timestamp de Spark.

    Es un literal: se compara directo con ``ingested_at`` para que Spark pueda saltar archivos, en
    lugar de convertir cada fila a microsegundos.
    """
    return sf.timestamp_micros(sf.lit(micros - lookback_days * _MICROSECONDS_PER_DAY))


def lima_date(micros: int) -> date:
    """La fecha en Lima de un instante: el día en que se hizo el pago, no el del reloj de UTC."""
    instant = datetime(1970, 1, 1, tzinfo=UTC) + timedelta(microseconds=micros)
    return instant.astimezone(LIMA).date()
