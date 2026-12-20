# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# dependencies = [
#   "polars",
# ]
# ///
# MAGIC %md
# MAGIC # Comparar los motores
# MAGIC Arma el día completo de una definición con cada motor, sin escribir en el destino, y compara
# MAGIC tiempo y contenido. Los cinco deben producir exactamente los mismos bytes que `python`;
# MAGIC si alguno no, el notebook falla. Sirve para elegir el motor con datos propios.

# COMMAND ----------

import hashlib
import json
import sys
import time
from dataclasses import dataclass
from datetime import date
from pathlib import Path

# El directorio de trabajo de un notebook es su propia carpeta; el código vive en <raíz>/src.
repository_root = Path.cwd().parent
sys.path.insert(0, str(repository_root / "src"))

from db_generator.application.ports import TransactionWindow
from db_generator.domain.errors import InvalidValueError
from db_generator.infrastructure.bootstrap import load_pipeline_settings
from db_generator.infrastructure.engines import build_engine
from db_generator.infrastructure.pipeline_settings import EngineName
from db_generator.infrastructure.toml_definitions import TomlDefinitionRepository

# COMMAND ----------

dbutils.widgets.text("environment", "free", "Entorno (config/<entorno>.toml)")
dbutils.widgets.text("definition", "broad_fijo", "Definición (definitions/<nombre>.toml)")
dbutils.widgets.text(
    "process_date", "", "Fecha de pago AAAA-MM-DD (vacío = último día con transacciones)"
)

settings = load_pipeline_settings(repository_root, dbutils.widgets.get("environment"))
definition = TomlDefinitionRepository(repository_root / "definitions").get(
    dbutils.widgets.get("definition")
)

# COMMAND ----------

if dbutils.widgets.get("process_date"):
    process_date = date.fromisoformat(dbutils.widgets.get("process_date"))
else:
    process_date = spark.sql(
        f"SELECT max(payment_date) FROM {settings.catalog}.broads.broad_transaction"
    ).first()[0]
    if process_date is None:
        raise RuntimeError(
            f"No hay transacciones en {settings.catalog}.broads.broad_transaction: "
            "corre antes una pasada del pipeline."
        )
# Toda la historia del día: desde antes de la primera llegada hasta después de la última.
window = TransactionWindow(process_date, ingested_after=0, ingested_until=sys.maxsize)
print(f"{definition.name}, pagos del {process_date}")

# COMMAND ----------


@dataclass(frozen=True)
class EngineRun:
    engine: str
    seconds: float
    records: int
    sha256: str
    rejection: str | None = None


def run_engine(engine: EngineName) -> EngineRun:
    """Arma el día completo y descarta los bytes: solo importan su hash y su cantidad."""
    content_hash = hashlib.sha256()
    records = 0
    started = time.perf_counter()
    for block in build_engine(spark, settings.catalog, engine, settings.parquet_staging).render(
        definition, window
    ):
        content_hash.update(block.content)
        records += block.records
    return EngineRun(engine.value, time.perf_counter() - started, records, content_hash.hexdigest())


def run_engine_against_reference(engine: EngineName) -> EngineRun:
    try:
        return run_engine(engine)
    except InvalidValueError as error:
        # python (que corrió antes) aceptó todos los datos: un rechazo es una diferencia.
        return EngineRun(engine.value, 0.0, 0, "-", rejection=str(error))


reference_run = run_engine(EngineName.PYTHON)
runs = [reference_run] + [
    run_engine_against_reference(engine) for engine in EngineName if engine is not EngineName.PYTHON
]

# COMMAND ----------

print(f"{'motor':<16}{'segundos':>10}{'registros':>12}  {'sha256':<16}")
for run in runs:
    print(f"{run.engine:<16}{run.seconds:>10.2f}{run.records:>12}  {run.sha256[:16]:<16}")

different = [
    run
    for run in runs
    if run.rejection or (run.sha256, run.records) != (reference_run.sha256, reference_run.records)
]
if different:
    details = "; ".join(
        f"{run.engine}: {run.rejection or f'{run.records} registros, sha256 {run.sha256[:16]}'}"
        for run in different
    )
    raise RuntimeError(
        f"Estos motores no coinciden con python ({reference_run.records} registros, sha256 "
        f"{reference_run.sha256[:16]}): {details}."
    )

# COMMAND ----------

dbutils.notebook.exit(
    json.dumps(
        {
            "definition": definition.name,
            "payment_date": process_date.isoformat(),
            "engines": [
                {
                    "engine": run.engine,
                    "seconds": round(run.seconds, 3),
                    "records": run.records,
                    "sha256": run.sha256,
                }
                for run in runs
            ],
        }
    )
)
