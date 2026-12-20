# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC # Consumir el tópico
# MAGIC Una pasada del tópico de Kafka hacia `broads.t11_transaction_event`: procesa lo pendiente y
# MAGIC termina. Pensado para un job continuo que la relanza. Solo con `source = "kafka"` y
# MAGIC `always_on = true`: dos ingestas no pueden compartir el checkpoint.

# COMMAND ----------

import json
import sys
from pathlib import Path

# El directorio de trabajo de un notebook es su propia carpeta; el código vive en <raíz>/src.
repository_root = Path.cwd().parent
sys.path.insert(0, str(repository_root / "src"))

from db_generator.infrastructure.bootstrap import (
    build_ingestion,
    load_pipeline_settings,
    prepare_pipeline,
)
from db_generator.infrastructure.pipeline_settings import PaymentSource

# COMMAND ----------

dbutils.widgets.text("environment", "free", "Entorno (config/<entorno>.toml)")
dbutils.widgets.text("source", "", "Origen de los pagos: select o kafka (vacío = el de la config)")

settings = load_pipeline_settings(
    repository_root, dbutils.widgets.get("environment"), dbutils.widgets.get("source")
)
if settings.source is not PaymentSource.KAFKA or not settings.kafka.always_on:
    raise RuntimeError(
        "consume_topic solo corre con source = kafka y [kafka] always_on = true. Con otra "
        "configuración la ingesta la hace run_pipeline, y dos ingestas no pueden compartir "
        "el checkpoint."
    )

# COMMAND ----------

prepare_pipeline(spark, settings, repository_root)
result = build_ingestion(spark, settings, repository_root).run()
print(result)

# COMMAND ----------

dbutils.notebook.exit(json.dumps({"accepted": result.accepted, "rejected": result.rejected}))
