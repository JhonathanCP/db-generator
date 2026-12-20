"""Hora local de los pagos."""

from zoneinfo import ZoneInfo

# El reloj de Databricks está en UTC; las fechas del negocio son de Lima.
LIMA = ZoneInfo("America/Lima")
