# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC # Regenerar un TXT
# MAGIC Regeneración manual de una definición para una fecha de pago, con el destino de la
# MAGIC configuración. Lo normal es que `run_pipeline` genere los archivos pendientes.

# COMMAND ----------

import json
import sys
from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

# El directorio de trabajo de un notebook es su propia carpeta; el código vive en <raíz>/src.
repository_root = Path.cwd().parent
sys.path.insert(0, str(repository_root / "src"))

from db_generator.infrastructure.bootstrap import build_generate_txt_file, load_pipeline_settings

# COMMAND ----------

dbutils.widgets.text("environment", "free", "Entorno (config/<entorno>.toml)")
dbutils.widgets.text("definition", "broad_fijo", "Definición")
dbutils.widgets.text("process_date", "", "Fecha de proceso (AAAA-MM-DD; vacío = hoy en Lima)")

LIMA = ZoneInfo("America/Lima")  # El reloj de Databricks está en UTC.

settings = load_pipeline_settings(repository_root, dbutils.widgets.get("environment"))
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

generate_txt_file = build_generate_txt_file(
    spark=spark,
    catalog=settings.catalog,
    destination=settings.destination,
    definitions_dir=repository_root / "definitions",
    blob_credential=blob_credential,
)
result = generate_txt_file.execute(dbutils.widgets.get("definition"), process_date)
print(result)

# COMMAND ----------

dbutils.notebook.exit(json.dumps({"location": result.location, "records": result.records}))
