"""Revisión de las transacciones rechazadas que siguen sin resolverse."""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as sf

from db_generator.infrastructure import pipeline_tables
from db_generator.infrastructure.arrival_time import lookback_start, now_micros
from db_generator.infrastructure.review_marks import ReviewMarks

_PROCESS = "rejection_review"


class RejectionReview:
    """Mira solo lo rechazado desde su marca: lo que ya se resolvió no se vuelve a revisar."""

    def __init__(self, spark: SparkSession, catalog: str, lookback_days: int) -> None:
        self._spark = spark
        self._events = pipeline_tables.table_name(catalog, pipeline_tables.EVENTS)
        self._marks = ReviewMarks(spark, catalog)
        self._lookback_days = lookback_days

    def unresolved(self) -> int:
        """Rechazadas cuya transacción no tiene una fila aceptada (o no tiene identificador).

        La marca solo avanza cuando todas están resueltas: mientras quede una, sigue contando
        aunque pasen meses.
        """
        started_at = now_micros(self._spark)
        rejected = self._rejected_since_mark()
        oldest = rejected.agg(sf.min(sf.unix_micros("ingested_at"))).first()[0]
        if oldest is None:
            return 0
        # La aceptada llega después de la rechazada que corrige, con margen para lo que llega tarde.
        accepted = (
            self._spark.table(self._events)
            .where(
                sf.col("rejected_value").isNull()
                & (sf.col("ingested_at") >= lookback_start(oldest, self._lookback_days))
            )
            .select("transaction_id")
        )
        unresolved = rejected.join(accepted, "transaction_id", "left_anti").count()
        if unresolved == 0:
            self._marks.save(_PROCESS, started_at)
        return unresolved

    def _rejected_since_mark(self) -> DataFrame:
        rejected = self._spark.table(self._events).where(sf.col("rejected_value").isNotNull())
        mark = self._marks.last(_PROCESS)
        if mark is None:
            return rejected
        return rejected.where(sf.col("ingested_at") >= lookback_start(mark, self._lookback_days))
