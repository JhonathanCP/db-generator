"""Nombres de las tablas propias del pipeline (sql/pipeline/)."""

PIPELINE_SCHEMA = "broads"
EVENTS = "t11_transaction_event"
APPENDS = "t13_broad_append"


def table_name(catalog: str, table: str) -> str:
    """Nombre de tres niveles: la tabla puede estar en otro catálogo que el actual."""
    return f"`{catalog}`.{PIPELINE_SCHEMA}.{table}"
