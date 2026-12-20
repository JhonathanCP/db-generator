# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC # Escenario completo de recaudación
# MAGIC Crea las empresas, simula los pagos del día, ingiere los eventos y genera los dos broads.
# MAGIC Cada ejecución agrega pagos nuevos. Solo usa datos ficticios.

# COMMAND ----------

import json
from datetime import datetime
from zoneinfo import ZoneInfo

dbutils.widgets.text("catalog", "workspace", "Catálogo")
dbutils.widgets.text("process_date", "", "Fecha de proceso (AAAA-MM-DD; vacío = hoy en Lima)")
dbutils.widgets.text("companies", "50", "Empresas (solo la primera vez)")
dbutils.widgets.text("payments", "500", "Pagos por simular")

LIMA = ZoneInfo("America/Lima")  # El reloj de Databricks está en UTC.
NO_TIMEOUT = 0

catalog = dbutils.widgets.get("catalog")
# La fecha se fija una sola vez: si la ejecución cruza la medianoche, todos los pasos usan la misma.
process_date = dbutils.widgets.get("process_date") or datetime.now(LIMA).date().isoformat()
files = f"/Volumes/{catalog}/cash_collection/files"


def run(notebook: str, **parameters: str) -> dict[str, object]:
    result = json.loads(dbutils.notebook.run(notebook, NO_TIMEOUT, parameters))
    print(notebook, result)
    return result


# COMMAND ----------

results = {
    "setup": run("setup_scenario", catalog=catalog, companies=dbutils.widgets.get("companies")),
    "simulation": run(
        "simulate_payments",
        catalog=catalog,
        process_date=process_date,
        payments=dbutils.widgets.get("payments"),
        events_path=f"{files}/events",
    ),
    "ingestion": run(
        "ingest_transactions",
        catalog=catalog,
        events_path=f"{files}/events",
        checkpoint_path=f"{files}/checkpoints",
    ),
}
for definition in ("broad_fijo", "broad_datalake"):
    results[definition] = run(
        "generate_txt",
        catalog=catalog,
        process_date=process_date,
        definition=definition,
        destination=f"{files}/broads",
    )

# COMMAND ----------

dbutils.notebook.exit(json.dumps(results))
