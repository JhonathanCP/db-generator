"""Ajustes a la consulta antes de llevarla fuera de Spark."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as sf
from pyspark.sql.types import NullType, StringType, TimestampNTZType, TimestampType


def portable_types(frame: DataFrame) -> DataFrame:
    """Las mismas columnas con tipos que Arrow, Parquet, pandas y Polars entienden igual.

    - Un TIMESTAMP pasa a la hora local de la sesión, que es la que ve el motor de referencia;
      Parquet lo guardaría como INT96 sin zona horaria.
    - Una columna nula pasa a texto: Parquet no guarda el tipo void. Todos sus valores son
      nulos, así que el resultado es el mismo.
    """
    return frame.select(*(_portable(field.name, field.dataType) for field in frame.schema.fields))


def _portable(name: str, data_type):
    column = sf.col(name)
    if isinstance(data_type, TimestampType):
        return column.cast(TimestampNTZType())
    if isinstance(data_type, NullType):
        return column.cast(StringType())
    return column
