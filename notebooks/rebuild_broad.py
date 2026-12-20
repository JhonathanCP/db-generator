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
# MAGIC Rehace desde cero los archivos de una definición y una fecha de pago, con el destino de la
# MAGIC configuración, y los registra: la siguiente pasada de `run_pipeline` sigue desde ahí.
# MAGIC Con `file_mode = incremental` es el archivo del día; con `new_only`, cada archivo ya
# MAGIC entregado de ese día, con las mismas transacciones que tenía.
# MAGIC Úsalo cuando un archivo se perdió, se modificó a mano o ya no coincide con lo registrado.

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
dbutils.widgets.text("file_mode", "", "Entrega: incremental o new_only (vacío = la de la config)")
dbutils.widgets.text("definition", "broad_fijo", "Definición")
dbutils.widgets.text("process_date", "", "Fecha de proceso (AAAA-MM-DD; vacío = hoy en Lima)")

LIMA = ZoneInfo("America/Lima")  # El reloj de Databricks está en UTC.

settings = load_pipeline_settings(
    repository_root,
    dbutils.widgets.get("environment"),
    engine=dbutils.widgets.get("engine"),
    file_mode=dbutils.widgets.get("file_mode"),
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
files = build_rebuild_broad(spark, settings, repository_root, blob_credential).execute(
    definition, process_date
)
if not files:
    raise RuntimeError(
        f"No hay archivos registrados de {definition} para el {process_date} en el modo "
        f"{settings.file_mode.value}: no hay nada que rehacer."
    )
for rebuilt in files:
    print(rebuilt)

# COMMAND ----------

dbutils.notebook.exit(
    json.dumps(
        {
            "engine": settings.engine.value,
            "file_mode": settings.file_mode.value,
            "definition": definition,
            "payment_date": process_date.isoformat(),
            "files": [
                {
                    "location": rebuilt.location,
                    "records": rebuilt.records,
                    "file_size": rebuilt.file_size,
                }
                for rebuilt in files
            ],
        }
    )
)
