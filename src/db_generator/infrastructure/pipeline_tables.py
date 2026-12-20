"""Nombres de las tablas propias del pipeline (sql/pipeline/)."""

PIPELINE_SCHEMA = "broads"
EVENTS = "t11_transaction_event"
GENERATIONS = "t12_broad_generation"


def table_name(catalog: str, table: str) -> str:
    """Nombre de tres niveles: la tabla puede estar en otro catálogo que el actual."""
    return f"`{catalog}`.{PIPELINE_SCHEMA}.{table}"
