"""Registro de lo entregado de cada día, sobre t11 (lo recibido) y t13 (lo entregado)."""

from datetime import date

from pyspark.sql import Column, DataFrame, Row, SparkSession
from pyspark.sql import functions as sf

from db_generator.application.ports import (
    DeliveryResult,
    PendingDelivery,
    Review,
    TransactionWindow,
)
from db_generator.infrastructure import pipeline_tables
from db_generator.infrastructure.arrival_time import lookback_start
from db_generator.infrastructure.pipeline_settings import FileMode
from db_generator.infrastructure.review_marks import ReviewMarks


def _arrival() -> Column:
    """La llegada en microsegundos, igual que ``ingestion_order`` de la vista."""
    return sf.unix_micros("ingested_at")


def _latest() -> Column:
    """El orden de las entregas de un día: la última es la que vale."""
    return sf.struct("delivered_at", "file_sequence")


class SparkDeliveryLedger:
    """Todo en enteros: sin textos de marcas de tiempo ni zonas horarias de por medio.

    Cada modo de entrega lleva su propia cuenta en t13 y su propia marca de revisión.
    """

    def __init__(
        self, spark: SparkSession, catalog: str, file_mode: FileMode, lookback_days: int
    ) -> None:
        self._spark = spark
        self._events = pipeline_tables.table_name(catalog, pipeline_tables.EVENTS)
        self._deliveries = pipeline_tables.table_name(catalog, pipeline_tables.DELIVERIES)
        self._marks = ReviewMarks(spark, catalog)
        self._file_mode = file_mode
        self._lookback_days = lookback_days

    def review(self, definition: str) -> Review:
        days = self.days_touched(definition)
        if not days:
            return Review((), self._marks.last(self._process(definition)) or 0)
        states = self._day_states(definition, days)
        pending = tuple(
            self._pending_delivery(state)
            for state in states
            if state.total_records != (state.day_records or 0)
        )
        return Review(pending, max(state.received_until for state in states))

    def record(self, definition: str, delivery: PendingDelivery, result: DeliveryResult) -> None:
        self._spark.sql(
            f"""
            INSERT INTO {self._deliveries}
            SELECT :definition, :file_mode, :payment_date, :file_sequence, :ingested_after,
                   :ingested_until, :location, :records, :day_records, :file_size,
                   current_timestamp()
            """,
            args={
                "definition": definition,
                "file_mode": self._file_mode.value,
                "payment_date": delivery.window.payment_date,
                "file_sequence": delivery.sequence,
                "ingested_after": delivery.window.ingested_after,
                "ingested_until": delivery.window.ingested_until,
                "location": result.location,
                "records": result.records,
                "day_records": delivery.delivered_records + result.records,
                "file_size": result.file_size,
            },
        )

    def close_review(self, definition: str, reviewed_until: int) -> None:
        self._marks.save(self._process(definition), reviewed_until)

    def to_rebuild(self, definition: str, payment_date: date) -> list[PendingDelivery]:
        if self._file_mode is FileMode.INCREMENTAL:
            return [
                PendingDelivery(
                    TransactionWindow(payment_date, 0, self._last_arrival(payment_date))
                )
            ]
        return self._registered_files(definition, payment_date)

    def _process(self, definition: str) -> str:
        return f"delivery/{self._file_mode.value}/{definition}"

    def _accepted_events(self) -> DataFrame:
        return self._spark.table(self._events).where(
            sf.col("rejected_value").isNull() & sf.col("payment_date").isNotNull()
        )

    def days_touched(self, definition: str) -> list[date]:
        """Los días que la próxima revisión examina: los que recibieron algo desde la marca.

        Es de cualquier fecha de pago, para que nada de lo que llega quede sin entregar. Sin marca
        son todos.
        """
        mark = self._marks.last(self._process(definition))
        events = self._accepted_events()
        if mark is not None:
            started = lookback_start(mark, self._lookback_days)
            events = events.where(sf.col("ingested_at") >= started)
        rows = events.select("payment_date").distinct().collect()
        return sorted(row.payment_date for row in rows)

    def _day_states(self, definition: str, days: list[date]) -> list[Row]:
        """Por día: lo recibido, y lo que dejó la última entrega (nulo si no hay ninguna)."""
        delivered = self._last_delivery_of_each_day(definition, days)
        return (
            self._accepted_events()
            .where(sf.col("payment_date").isin(days))
            .join(delivered, "payment_date", "left")
            .groupBy("payment_date", "delivered_until", "file_size", "day_records", "file_sequence")
            .agg(
                sf.count_distinct("transaction_id").alias("total_records"),
                sf.count_distinct(
                    sf.when(_arrival() <= sf.col("delivered_until"), sf.col("transaction_id"))
                ).alias("records_until_delivered"),
                sf.max(_arrival()).alias("received_until"),
            )
            .orderBy("payment_date")
            .collect()
        )

    def _last_delivery_of_each_day(self, definition: str, days: list[date]) -> DataFrame:
        return (
            self._spark.table(self._deliveries)
            .where(
                (sf.col("definition") == definition)
                & (sf.col("file_mode") == self._file_mode.value)
                & sf.col("payment_date").isin(days)
            )
            .groupBy("payment_date")
            .agg(
                sf.max_by("ingested_until", _latest()).alias("delivered_until"),
                sf.max_by("file_size", _latest()).alias("file_size"),
                sf.max_by("day_records", _latest()).alias("day_records"),
                sf.max_by("file_sequence", _latest()).alias("file_sequence"),
            )
        )

    def _pending_delivery(self, state: Row) -> PendingDelivery:
        delivered_records = state.day_records or 0
        window = TransactionWindow(
            state.payment_date, state.delivered_until or 0, state.received_until
        )
        skipped_records = state.records_until_delivered - delivered_records
        if self._file_mode is FileMode.INCREMENTAL:
            return PendingDelivery(
                window,
                sequence=0,
                confirmed_bytes=state.file_size or 0,
                delivered_records=delivered_records,
                skipped_records=skipped_records,
            )
        # Un archivo nuevo por pasada. Si la anterior se cortó antes de registrarse, su número
        # no está en t13 y se reutiliza: ese archivo se reemplaza.
        return PendingDelivery(
            window,
            sequence=(state.file_sequence or 0) + 1,
            delivered_records=delivered_records,
            skipped_records=skipped_records,
        )

    def _last_arrival(self, payment_date: date) -> int:
        last = (
            self._accepted_events()
            .where(sf.col("payment_date") == payment_date)
            .agg(sf.max(_arrival()).alias("last_arrival"))
            .first()
            .last_arrival
        )
        return last or 0

    def _registered_files(self, definition: str, payment_date: date) -> list[PendingDelivery]:
        """Los archivos del día con la ventana de su fila más reciente, en orden."""
        files = (
            self._spark.table(self._deliveries)
            .where(
                (sf.col("definition") == definition)
                & (sf.col("file_mode") == self._file_mode.value)
                & (sf.col("payment_date") == payment_date)
            )
            .groupBy("file_sequence")
            .agg(
                sf.max_by("ingested_after", "delivered_at").alias("ingested_after"),
                sf.max_by("ingested_until", "delivered_at").alias("ingested_until"),
            )
            .orderBy("file_sequence")
        )
        return [
            PendingDelivery(
                TransactionWindow(payment_date, file.ingested_after, file.ingested_until),
                sequence=file.file_sequence,
            )
            for file in files.collect()
        ]
