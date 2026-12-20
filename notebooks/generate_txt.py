# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC # Generar TXT
# MAGIC Ejecuta una definición de `definitions/` contra el catálogo indicado
# MAGIC y deja el archivo en el destino.

# COMMAND ----------

import json
import sys
from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

# El directorio de trabajo de un notebook es su propia carpeta; el código vive en <raíz>/src.
repository_root = Path.cwd().parent
sys.path.insert(0, str(repository_root / "src"))

from db_generator.infrastructure.bootstrap import build_generate_txt_file

# COMMAND ----------

dbutils.widgets.text("definition", "broad_fijo", "Definición")
dbutils.widgets.text("process_date", "", "Fecha de proceso (AAAA-MM-DD; vacío = hoy en Lima)")
dbutils.widgets.text("catalog", "workspace", "Catálogo")
dbutils.widgets.text(
    "destination",
    "/Volumes/workspace/cash_collection/files/broads",
    "Destino (volumen o URL https)",
)
dbutils.widgets.text("blob_secret_scope", "", "Scope del secreto del blob (solo destino https)")
dbutils.widgets.text("blob_secret_key", "", "Clave del secreto del blob (solo destino https)")

# COMMAND ----------

LIMA = ZoneInfo("America/Lima")  # El reloj de Databricks está en UTC.

raw_process_date = dbutils.widgets.get("process_date")
process_date = (
    date.fromisoformat(raw_process_date) if raw_process_date else datetime.now(LIMA).date()
)

secret_scope = dbutils.widgets.get("blob_secret_scope")
secret_key = dbutils.widgets.get("blob_secret_key")
blob_credential = (
    dbutils.secrets.get(secret_scope, secret_key) if secret_scope and secret_key else None
)

# COMMAND ----------

generate_txt_file = build_generate_txt_file(
    spark=spark,
    catalog=dbutils.widgets.get("catalog"),
    destination=dbutils.widgets.get("destination"),
    definitions_dir=repository_root / "definitions",
    blob_credential=blob_credential,
)
result = generate_txt_file.execute(dbutils.widgets.get("definition"), process_date)
print(result)

# COMMAND ----------

dbutils.notebook.exit(json.dumps({"location": result.location, "records": result.records}))
