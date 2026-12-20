# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC # Preparar el escenario de recaudación
# MAGIC Crea las tablas de `sql/scenario`, el volumen de archivos y las empresas ficticias.
# MAGIC Si el catálogo ya existe no lo toca: conserva los interruptores que hayas cambiado.

# COMMAND ----------

import json
import sys
from pathlib import Path

# El directorio de trabajo de un notebook es su propia carpeta; el código vive en <raíz>/src.
repository_root = Path.cwd().parent
sys.path.insert(0, str(repository_root / "src"))

from db_generator.infrastructure.sql_script import run_sql_script
from payment_simulator.infrastructure.bootstrap import build_create_service_catalog

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace", "Catálogo")
dbutils.widgets.text("companies", "50", "Empresas (solo si el catálogo está vacío)")
dbutils.widgets.text("seed", "2026", "Semilla")

# COMMAND ----------

catalog = dbutils.widgets.get("catalog")

for script in sorted((repository_root / "sql" / "scenario").glob("*.sql")):
    run_sql_script(spark, catalog, script)
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.cash_collection.files")

# COMMAND ----------

create_service_catalog = build_create_service_catalog(
    spark=spark,
    catalog=catalog,
    secrets_file=repository_root / "config" / "account_hash.toml",
)
result = create_service_catalog.execute(
    companies=int(dbutils.widgets.get("companies")), seed=int(dbutils.widgets.get("seed"))
)
print(result)

# COMMAND ----------

dbutils.notebook.exit(json.dumps({"created": result.created, "companies": result.companies}))
