# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC # Datos ficticios para la edición gratuita
# MAGIC Crea `workspace.dbo.movimientos` y el volumen `workspace.dbo.salida` con datos inventados.
# MAGIC **No ejecutar en Azure Databricks.**

# COMMAND ----------

from datetime import date, datetime
from zoneinfo import ZoneInfo

# Catálogo FIJO y no un widget: este notebook borra e inserta filas, y así no se puede
# apuntar por error a un catálogo con datos reales (por ejemplo, el de SQL Server).
CATALOG = "workspace"
SCHEMA = f"{CATALOG}.dbo"
TABLE = f"{SCHEMA}.movimientos"
VOLUME = f"{SCHEMA}.salida"

# COMMAND ----------

dbutils.widgets.text("process_date", "", "Fecha de proceso (AAAA-MM-DD; vacío = hoy en Lima)")
dbutils.widgets.text("rows", "1000", "Cantidad de filas")

LIMA = ZoneInfo("America/Lima")  # El reloj de Databricks está en UTC.

raw_process_date = dbutils.widgets.get("process_date")
process_date = (
    date.fromisoformat(raw_process_date) if raw_process_date else datetime.now(LIMA).date()
)
rows = int(dbutils.widgets.get("rows"))

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {VOLUME}")
spark.sql(
    f"""
    CREATE TABLE IF NOT EXISTS {TABLE} (
        id_movimiento BIGINT,
        numero_documento STRING,
        nombre_cliente STRING,
        moneda STRING,
        importe DECIMAL(19,4),
        fecha_proceso DATE
    ) USING DELTA
    """
)

# COMMAND ----------

spark.sql(
    f"DELETE FROM {TABLE} WHERE fecha_proceso = :process_date", args={"process_date": process_date}
)

sample_rows = spark.range(rows).selectExpr(
    "id + 1 AS id_movimiento",
    "concat('DOC', lpad(cast(id + 1 AS STRING), 9, '0')) AS numero_documento",
    """element_at(
        array('Muñoz Peña José', 'Núñez Ñahui Ana', 'Quispe Huamán Luis',
              'García Ángeles Rosa', 'Cañari Pérez Juan', 'Ramírez Zúñiga Pedro'),
        cast(id % 6 AS INT) + 1) AS nombre_cliente""",
    "CASE WHEN id % 3 = 0 THEN 'USD' ELSE 'PEN' END AS moneda",
    "cast(((id * 7919) % 1000000 + 1) / 100 AS DECIMAL(19,4)) AS importe",
    f"DATE'{process_date.isoformat()}' AS fecha_proceso",
)
sample_rows.write.mode("append").insertInto(TABLE)

# COMMAND ----------

spark.sql(
    f"SELECT count(*) AS filas FROM {TABLE} WHERE fecha_proceso = :process_date",
    args={"process_date": process_date},
).show()
