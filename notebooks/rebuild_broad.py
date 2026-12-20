# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# dependencies = [
#   "polars",
# ]
# ///
# MAGIC %md
# MAGIC # Rehacer un broad
# MAGIC Rehace desde cero el archivo de una definición y una fecha de pago, con el destino de la
# MAGIC configuración, y lo registra: la siguiente pasada de `run_pipeline` sigue desde ahí.
# MAGIC Úsalo cuando el archivo se perdió, se modificó a mano o ya no coincide con lo registrado.

# COMMAND ----------

import json
import sys
from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

# El directorio de trabajo de un notebook es su propia carpeta; el código vive en <raíz>/src.
repository_root = Path.cwd().parent
sys.path.insert(0, str(repository_root / "src"))

from db_generator.infrastructure.bootstrap import build_rebuild_broad, load_pipeline_settings

# COMMAND ----------

dbutils.widgets.text("environment", "free", "Entorno (config/<entorno>.toml)")
dbutils.widgets.text(
    "engine",
    "",
    "Motor: python, pandas, polars, polars_parquet o spark (vacío = el de la config)",
)
dbutils.widgets.text("definition", "broad_fijo", "Definición")
dbutils.widgets.text("process_date", "", "Fecha de proceso (AAAA-MM-DD; vacío = hoy en Lima)")

LIMA = ZoneInfo("America/Lima")  # El reloj de Databricks está en UTC.

settings = load_pipeline_settings(
    repository_root, dbutils.widgets.get("environment"), engine=dbutils.widgets.get("engine")
)
raw_process_date = dbutils.widgets.get("process_date")
process_date = (
    date.fromisoformat(raw_process_date) if raw_process_date else datetime.now(LIMA).date()
)
blob_credential = (
    dbutils.secrets.get(settings.blob_secret.scope, settings.blob_secret.key)
    if settings.blob_secret
    else None
)

# COMMAND ----------

definition = dbutils.widgets.get("definition")
result = build_rebuild_broad(spark, settings, repository_root, blob_credential).execute(
    definition, process_date
)
print(result)

# COMMAND ----------

dbutils.notebook.exit(
    json.dumps(
        {
            "engine": settings.engine.value,
            "definition": definition,
            "payment_date": process_date.isoformat(),
            "records": result.records,
            "file_size": result.file_size,
            "location": result.location,
        }
    )
)
