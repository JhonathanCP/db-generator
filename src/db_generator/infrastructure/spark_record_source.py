"""Origen de registros: una consulta SQL ejecutada con Spark."""

from collections import Counter
from collections.abc import Iterator, Mapping
from datetime import date

from pyspark.sql import DataFrame, SparkSession

from db_generator.domain.errors import InvalidDefinitionError


class SparkRecordSource:
    """Lee con Spark Connect (serverless): sin sparkContext, RDD ni _jvm."""

    def __init__(self, spark: SparkSession, catalog: str) -> None:
        self._spark = spark
        self._catalog = catalog

    def read(self, query: str, process_date: date) -> Iterator[Mapping[str, object]]:
        self._spark.catalog.setCurrentCatalog(self._catalog)
        frame = self._spark.sql(query, args={"process_date": process_date})
        _reject_duplicate_columns(frame)
        return (row.asDict() for row in frame.toLocalIterator())


def _reject_duplicate_columns(frame: DataFrame) -> None:
    # Row.asDict() pisaría en silencio una columna con otra del mismo nombre.
    duplicated = sorted(name for name, times in Counter(frame.columns).items() if times > 1)
    if duplicated:
        raise InvalidDefinitionError(
            f"La consulta devuelve columnas duplicadas: {', '.join(duplicated)}. "
            "Asígneles un alias distinto."
        )
