# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC # Pasada del pipeline
# MAGIC Trae los pagos nuevos, por consulta o del tópico según `source`, y genera los broads de los
# MAGIC días que recibieron transacciones. Sin novedades no reescribe nada.
# MAGIC Pensado para un job programado cada hora.

# COMMAND ----------

import json
import sys
from pathlib import Path

# El directorio de trabajo de un notebook es su propia carpeta; el código vive en <raíz>/src.
repository_root = Path.cwd().parent
sys.path.insert(0, str(repository_root / "src"))

from db_generator.infrastructure.bootstrap import (
    build_event_table,
    build_ingestion,
    build_pending_broads,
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

# COMMAND ----------

prepare_pipeline(spark, settings, repository_root)

# COMMAND ----------

consumed_by_topic_job = settings.source is PaymentSource.KAFKA and settings.kafka.always_on
if consumed_by_topic_job:
    print("La ingesta la hace el job consume_topic; esta pasada solo genera los archivos.")
    ingestion = None
else:
    ingestion = build_ingestion(spark, settings, repository_root).run()
    print(ingestion)

# COMMAND ----------

blob_credential = (
    dbutils.secrets.get(settings.blob_secret.scope, settings.blob_secret.key)
    if settings.blob_secret
    else None
)
broads = build_pending_broads(spark, settings, repository_root, blob_credential).execute(
    settings.broads
)
for broad in broads.generated:
    print(broad)

# COMMAND ----------

event_table = build_event_table(spark, settings)
unresolved = event_table.unresolved_rejections()
problems = []
if broads.failures:
    details = "; ".join(
        f"{failure.definition} {failure.payment_date}: {failure.reason}"
        for failure in broads.failures
    )
    problems.append(
        f"{len(broads.failures)} broads no se pudieron generar y siguen pendientes ({details})"
    )
if unresolved:
    problems.append(
        f"{unresolved} transacciones rechazadas sin resolver: véanlas en {event_table.name}, "
        "columna rejected_value (WHERE rejected_value IS NOT NULL)"
    )
if problems:
    raise RuntimeError(
        ". ".join(problems) + ". Los broads válidos ya quedaron generados; al corregir el "
        "origen, la siguiente pasada completa lo pendiente."
    )

# COMMAND ----------

dbutils.notebook.exit(
    json.dumps(
        {
            "source": settings.source.value,
            "accepted": ingestion.accepted if ingestion else None,
            "rejected": ingestion.rejected if ingestion else None,
            "broads": [
                {
                    "definition": broad.definition,
                    "payment_date": broad.payment_date.isoformat(),
                    "records": broad.records,
                    "location": broad.location,
                }
                for broad in broads.generated
            ],
        }
    )
)
