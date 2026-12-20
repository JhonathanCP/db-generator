"""Marcas de revisión: hasta dónde llegó cada proceso, para no recorrer toda t11 en cada pasada."""

from pyspark.sql import SparkSession
from pyspark.sql import functions as sf

from db_generator.infrastructure import pipeline_tables


class ReviewMarks:
    """Sobre t14. Cada guardado agrega una fila; la más reciente de cada proceso es la que vale."""

    def __init__(self, spark: SparkSession, catalog: str) -> None:
        self._spark = spark
        self._marks = pipeline_tables.table_name(catalog, pipeline_tables.REVIEW_MARKS)

    def last(self, process: str) -> int | None:
        """Hasta qué llegada (microsegundos) revisó ``process``; ``None`` si nunca guardó una."""
        row = (
            self._spark.table(self._marks)
            .where(sf.col("process") == process)
            .orderBy(sf.col("marked_at").desc())
            .first()
        )
        return None if row is None else row.reviewed_until

    def save(self, process: str, reviewed_until: int) -> None:
        self._spark.sql(
            f"INSERT INTO {self._marks} SELECT :process, :reviewed_until, current_timestamp()",
            args={"process": process, "reviewed_until": reviewed_until},
        )
