"""Guarda eventos en t11 directamente, con la hora de ingesta que la prueba necesite."""

import json

from pyspark.sql import functions as sf

from db_generator.infrastructure.transaction_event_table import TransactionEventTable


def store_events(spark, events, ingested_at, catalog="spark_catalog"):
    """Inserta ``events`` (dicts del contrato) como aceptados, ingeridos en ``ingested_at``."""
    table = TransactionEventTable(spark, catalog)
    schema = table.contract_schema
    lines = [(json.dumps(event, ensure_ascii=False),) for event in events]
    parsed = spark.createDataFrame(lines, "value string").select(
        sf.from_json("value", schema).alias("event")
    )
    rows = parsed.select(
        "event.*",
        sf.lit(None).cast("string").alias("rejected_value"),
        sf.to_timestamp(sf.lit(ingested_at)).alias("ingested_at"),
    )
    rows.write.mode("append").insertInto(table.name)
