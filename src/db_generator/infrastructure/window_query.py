"""Consulta de una definición limitada a una ventana de transacciones."""

from collections import Counter
from collections.abc import Iterator, Mapping

from pyspark.sql import DataFrame, SparkSession

from db_generator.application.ports import TransactionWindow
from db_generator.domain.definition import TxtDefinition
from db_generator.domain.errors import InvalidDefinitionError


class WindowQuery:
    """Compatible con Spark Connect (serverless): sin sparkContext, RDD ni _jvm."""

    def __init__(self, spark: SparkSession, catalog: str) -> None:
        self._spark = spark
        self._catalog = catalog

    def frame(self, definition: TxtDefinition, window: TransactionWindow) -> DataFrame:
        """Las columnas del layout, en su orden, con las filas en el orden de la consulta."""
        self._spark.catalog.setCurrentCatalog(self._catalog)
        frame = self._spark.sql(
            definition.query,
            args={
                "process_date": window.payment_date,
                "ingested_after": window.ingested_after,
                "ingested_until": window.ingested_until,
            },
        )
        names = [field.name for field in definition.layout.fields]
        _require_columns(definition.name, names, frame.columns)
        return frame.select(*names)


class SparkRecordSource:
    """Los registros de la ventana, uno a uno."""

    def __init__(self, query: WindowQuery) -> None:
        self._query = query

    def read(
        self, definition: TxtDefinition, window: TransactionWindow
    ) -> Iterator[Mapping[str, object]]:
        return (row.asDict() for row in self._query.frame(definition, window).toLocalIterator())


def _require_columns(definition: str, expected: list[str], returned: list[str]) -> None:
    times = Counter(returned)
    missing = [name for name in expected if times[name] == 0]
    if missing:
        raise InvalidDefinitionError(
            f"Definición '{definition}': la consulta no devuelve {', '.join(missing)}."
        )
    duplicated = [name for name in expected if times[name] > 1]
    if duplicated:
        raise InvalidDefinitionError(
            f"Definición '{definition}': la consulta devuelve columnas duplicadas: "
            f"{', '.join(duplicated)}. Asígneles un alias distinto."
        )
