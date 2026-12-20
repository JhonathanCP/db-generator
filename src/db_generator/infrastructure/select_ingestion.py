"""Ingesta por consulta cíclica: trae del origen las transacciones que todavía no están."""

from datetime import date, timedelta

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as sf

from db_generator.domain.errors import InvalidDefinitionError
from db_generator.infrastructure.pipeline_settings import SelectSettings
from db_generator.infrastructure.transaction_event_table import (
    IngestionResult,
    TransactionEventTable,
)


class SelectIngestion:
    """Compatible con Spark Connect: sin foreachBatch, UDF, RDD ni cache."""

    def __init__(
        self,
        spark: SparkSession,
        table: TransactionEventTable,
        settings: SelectSettings,
        query: str,
    ) -> None:
        self._spark = spark
        self._table = table
        self._settings = settings
        self._query = query

    def run(self) -> IngestionResult:
        started_at = self._table.clock()
        source = self._read_source(self._since_date())
        new_rows = self._not_stored_yet(self._rows_to_store(source))
        new_rows.write.mode("append").insertInto(self._table.name)
        return self._table.count_since(started_at)

    def _since_date(self) -> date:
        """Desde qué fecha de pago consultar.

        Se parte de la fecha de la última ingesta (nuestro reloj) y no de la mayor payment_date
        guardada: un pago con fecha futura errónea haría que la consulta saltara los siguientes.
        """
        last_ingested_at = self._table.last_ingested_at()
        if last_ingested_at is None:
            return self._settings.start_date
        lookback = timedelta(days=self._settings.lookback_days)
        return max(self._settings.start_date, last_ingested_at.date() - lookback)

    def _read_source(self, since_date: date) -> DataFrame:
        self._spark.catalog.setCurrentCatalog(self._settings.catalog)
        source = self._spark.sql(self._query, args={"since_date": since_date})
        self._check_columns(source.columns)
        return source

    def _check_columns(self, columns: list[str]) -> None:
        expected = self._table.contract_schema.fieldNames()
        missing = [name for name in expected if name not in columns]
        unexpected = sorted(
            {name for name in columns if name not in expected or columns.count(name) > 1}
        )
        if missing or unexpected:
            details = []
            if missing:
                details.append(f"faltan {', '.join(missing)}")
            if unexpected:
                details.append(f"sobran o se repiten {', '.join(unexpected)}")
            raise InvalidDefinitionError(
                "La consulta de nuevas transacciones no devuelve las columnas del contrato: "
                f"{'; '.join(details)}."
            )

    def _rows_to_store(self, source: DataFrame) -> DataFrame:
        schema = self._table.contract_schema
        # try_cast: un valor que no se puede convertir se rechaza en lugar de detener la pasada.
        contract_columns = [
            sf.col(field.name).try_cast(field.dataType).alias(field.name) for field in schema.fields
        ]
        original = sf.to_json(
            sf.struct(*[sf.col(field.name) for field in schema.fields]),
            {"ignoreNullFields": "false"},
        )
        return source.select(*self._table.rows_to_store(contract_columns, original))

    def _not_stored_yet(self, rows: DataFrame) -> DataFrame:
        """Descarta lo que ya está: un id aceptado, o el mismo registro rechazado.

        Así una rechazada no se repite en cada pasada y, cuando el origen se corrige, entra como
        aceptada: su id aún no tiene una fila aceptada.
        """
        stored = self._spark.table(self._table.name)
        accepted_ids = stored.where(sf.col("rejected_value").isNull()).select("transaction_id")
        rejected_rows = stored.where(sf.col("rejected_value").isNotNull()).select("rejected_value")
        new_rows = rows.join(accepted_ids, "transaction_id", "left_anti").join(
            rejected_rows, "rejected_value", "left_anti"
        )
        # Los joins por columna mueven las claves al principio; insertInto va por posición.
        return new_rows.select(*stored.columns)
