"""Datos ficticios y el archivo que deben producir, escrito a mano columna a columna."""

from datetime import date
from decimal import Decimal

from pyspark.sql.types import DateType, DecimalType, LongType, StringType, StructField, StructType

PROCESS_DATE = date(2024, 3, 5)
OTHER_DATE = date(2024, 3, 6)

# (id_movimiento, numero_documento, nombre_cliente, moneda, importe, fecha_proceso), sin ordenar
# y con una fila de otra fecha.
ROWS = [
    (3, "DOC000000003", "Núñez Ñahui Ana", "USD", Decimal("10.5000"), PROCESS_DATE),
    (1, "DOC000000001", "Muñoz Peña José", "PEN", Decimal("1234.5000"), PROCESS_DATE),
    (9, "DOC000000009", "Fuera de fecha", "PEN", Decimal("1.0000"), OTHER_DATE),
    (2, "DOC000000002", "Quispe Huamán Luis", "PEN", Decimal("0.0100"), PROCESS_DATE),
]

# id(10) documento(12) nombre(40) moneda(3) importe(15, 2 decimales) fecha(8) + CRLF
EXPECTED_TEXT = (
    "0000000001DOC000000001Muñoz Peña José                         PEN00000000012345020240305\r\n"
    "0000000002DOC000000002Quispe Huamán Luis                      PEN00000000000000120240305\r\n"
    "0000000003DOC000000003Núñez Ñahui Ana                         USD00000000000105020240305\r\n"
)
EXPECTED_BYTES = EXPECTED_TEXT.encode("cp1252")
RELATIVE_PATH = "movimientos/2024/03/05/MOV_20240305.txt"

SCHEMA = StructType(
    [
        StructField("id_movimiento", LongType()),
        StructField("numero_documento", StringType()),
        StructField("nombre_cliente", StringType()),
        StructField("moneda", StringType()),
        StructField("importe", DecimalType(19, 4)),
        StructField("fecha_proceso", DateType()),
    ]
)
