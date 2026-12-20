# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC # Ingerir transacciones
# MAGIC Lee los eventos de transacción (del tópico de Kafka o de archivos JSONL) y los guarda en
# MAGIC `cash_collection.t11_transaction_event`. Los eventos que no cumplen el contrato quedan en
# MAGIC la columna `rejected_value`.

# COMMAND ----------

import json
import sys
from pathlib import Path

# El directorio de trabajo de un notebook es su propia carpeta; el código vive en <raíz>/src.
repository_root = Path.cwd().parent
sys.path.insert(0, str(repository_root / "src"))

from db_generator.infrastructure.bootstrap import build_event_ingestion
from db_generator.infrastructure.transaction_event_ingestion import EVENT_TABLE

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace", "Catálogo")
dbutils.widgets.text("kafka_bootstrap_servers", "", "Servidores de Kafka (vacío = archivos)")
dbutils.widgets.text("topic", "cash-collection.payment-transactions.v1", "Tópico de Kafka")
dbutils.widgets.text(
    "events_path", "/Volumes/workspace/cash_collection/files/events", "Carpeta de eventos JSONL"
)
dbutils.widgets.text(
    "checkpoint_path", "/Volumes/workspace/cash_collection/files/checkpoints", "Checkpoints"
)
dbutils.widgets.text(
    "processing_interval", "", "Intervalo (ej. 1 minute; vacío = procesa lo pendiente y termina)"
)

# COMMAND ----------

catalog = dbutils.widgets.get("catalog")
ingestion = build_event_ingestion(
    spark=spark,
    catalog=catalog,
    events_path=dbutils.widgets.get("events_path"),
    checkpoint_path=dbutils.widgets.get("checkpoint_path"),
    kafka_bootstrap_servers=dbutils.widgets.get("kafka_bootstrap_servers"),
    topic=dbutils.widgets.get("topic"),
)
result = ingestion.run(dbutils.widgets.get("processing_interval") or None)
print(result)

# COMMAND ----------

if result.rejected:
    raise RuntimeError(
        f"{result.rejected} eventos no cumplen el contrato. Véalos en {catalog}.{EVENT_TABLE}, "
        "columna rejected_value (WHERE rejected_value IS NOT NULL). Un broad generado ahora "
        "quedaría incompleto sin esas transacciones. Al corregir el origen y volver a "
        "ejecutar, la ingesta continúa donde quedó."
    )

# COMMAND ----------

dbutils.notebook.exit(json.dumps({"accepted": result.accepted, "rejected": result.rejected}))
