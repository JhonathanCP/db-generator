# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC # Simular los pagos de un día
# MAGIC Genera pagos de las empresas del catálogo, los guarda en las tablas de recaudación y
# MAGIC publica cada transacción, ya enriquecida, en un tópico de Kafka o en archivos JSONL.
# MAGIC Cada ejecución agrega pagos nuevos.

# COMMAND ----------

import json
import sys
from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

# El directorio de trabajo de un notebook es su propia carpeta; el código vive en <raíz>/src.
repository_root = Path.cwd().parent
sys.path.insert(0, str(repository_root / "src"))

from payment_simulator.infrastructure.bootstrap import build_simulate_payments

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace", "Catálogo")
dbutils.widgets.text("process_date", "", "Fecha de proceso (AAAA-MM-DD; vacío = hoy en Lima)")
dbutils.widgets.text("payments", "500", "Pagos por simular")
dbutils.widgets.text("seed", "2026", "Semilla")
dbutils.widgets.text("kafka_bootstrap_servers", "", "Servidores de Kafka (vacío = archivos)")
dbutils.widgets.text("topic", "cash-collection.payment-transactions.v1", "Tópico de Kafka")
dbutils.widgets.text(
    "events_path", "/Volumes/workspace/cash_collection/files/events", "Carpeta de eventos (JSONL)"
)

# COMMAND ----------

LIMA = ZoneInfo("America/Lima")  # El reloj de Databricks está en UTC.

raw_process_date = dbutils.widgets.get("process_date")
process_date = (
    date.fromisoformat(raw_process_date) if raw_process_date else datetime.now(LIMA).date()
)

# COMMAND ----------

simulate_payments = build_simulate_payments(
    spark=spark,
    catalog=dbutils.widgets.get("catalog"),
    topic=dbutils.widgets.get("topic"),
    events_path=Path(dbutils.widgets.get("events_path")),
    kafka_bootstrap_servers=dbutils.widgets.get("kafka_bootstrap_servers") or None,
)
result = simulate_payments.execute(
    process_date=process_date,
    payments=int(dbutils.widgets.get("payments")),
    seed=int(dbutils.widgets.get("seed")),
)
print(result)

# COMMAND ----------

dbutils.notebook.exit(
    json.dumps(
        {
            "process_date": process_date.isoformat(),
            "payments": result.payments,
            "transactions": result.transactions,
            "total_amount": {
                currency: str(total) for currency, total in result.total_amount.items()
            },
        }
    )
)
