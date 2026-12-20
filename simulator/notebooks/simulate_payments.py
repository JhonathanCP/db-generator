# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC # Simulador del sistema de origen (opcional)
# MAGIC El pipeline no necesita este notebook: en un entorno real los pagos llegan solos.
# MAGIC Sirve para probar en un entorno sin origen: crea las tablas de `sql/source`, las
# MAGIC empresas ficticias si no existen y simula los pagos del día. Cada ejecución agrega pagos
# MAGIC nuevos. Si el origen usa Kafka, además publica cada transacción en el tópico.
# MAGIC
# MAGIC **No lo ejecutes contra un origen real**: se detiene si el catálogo tiene empresas que
# MAGIC él no creó.

# COMMAND ----------

import json
import sys
from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

# El directorio de trabajo es simulator/notebooks; el código vive en <raíz>/src y simulator/src.
repository_root = Path.cwd().parents[1]
sys.path.insert(0, str(repository_root / "src"))
sys.path.insert(0, str(repository_root / "simulator" / "src"))

from db_generator.infrastructure.pipeline_settings import PaymentSource, read_pipeline_settings
from db_generator.infrastructure.sql_script import run_sql_script
from payment_simulator.infrastructure.bootstrap import (
    build_create_service_catalog,
    build_simulate_payments,
)

# COMMAND ----------

dbutils.widgets.text("environment", "free", "Entorno (config/<entorno>.toml)")
dbutils.widgets.text("source", "", "Origen de los pagos: select o kafka (vacío = el de la config)")
dbutils.widgets.text("process_date", "", "Fecha de proceso (AAAA-MM-DD; vacío = hoy en Lima)")
dbutils.widgets.text("companies", "50", "Empresas (solo si el catálogo está vacío)")
dbutils.widgets.text("payments", "500", "Pagos por simular")
dbutils.widgets.text("seed", "2026", "Semilla")

# COMMAND ----------

LIMA = ZoneInfo("America/Lima")  # El reloj de Databricks está en UTC.

settings = read_pipeline_settings(
    repository_root / "config" / f"{dbutils.widgets.get('environment')}.toml"
).with_source(dbutils.widgets.get("source"))
source_catalog = settings.select.catalog

raw_process_date = dbutils.widgets.get("process_date")
process_date = (
    date.fromisoformat(raw_process_date) if raw_process_date else datetime.now(LIMA).date()
)

# COMMAND ----------

for script in sorted((repository_root / "sql" / "source").glob("*.sql")):
    run_sql_script(spark, source_catalog, script)

create_service_catalog = build_create_service_catalog(
    spark=spark,
    catalog=source_catalog,
    secrets_file=repository_root / "simulator" / "config" / "account_hash.toml",
)
seed = int(dbutils.widgets.get("seed"))
catalog_result = create_service_catalog.execute(
    companies=int(dbutils.widgets.get("companies")), seed=seed
)
print(catalog_result)

# COMMAND ----------

uses_kafka = settings.source is PaymentSource.KAFKA
if uses_kafka and not settings.kafka.bootstrap_servers:
    raise ValueError("El origen es kafka y la configuración no tiene kafka.bootstrap_servers.")
simulate_payments = build_simulate_payments(
    spark=spark,
    catalog=source_catalog,
    kafka_bootstrap_servers=settings.kafka.bootstrap_servers if uses_kafka else None,
    topic=settings.kafka.topic,
)
result = simulate_payments.execute(
    process_date=process_date, payments=int(dbutils.widgets.get("payments")), seed=seed
)
print(result)

# COMMAND ----------

dbutils.notebook.exit(
    json.dumps(
        {
            "process_date": process_date.isoformat(),
            "source": settings.source.value,
            "companies_created": catalog_result.created,
            "companies": catalog_result.companies,
            "payments": result.payments,
            "transactions": result.transactions,
            "total_amount": {
                currency: str(total) for currency, total in result.total_amount.items()
            },
        }
    )
)
