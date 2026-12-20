"""Pagos ficticios en las tablas de origen, escritos a mano (sin usar el simulador)."""

from datetime import date
from decimal import Decimal

COMPANY_NAME = "Distribuidora Ñandú Perú S.A.C."


def add_catalog(spark, service_name="Suministro eléctrico residencial"):
    """Una empresa con su cuenta, un servicio y un canal."""
    statements = [
        "INSERT INTO service_catalog.t01_company VALUES "
        f"(1, '20123456789', '{COMPANY_NAME}', 'Ñandú', 'ENERGIA', true, current_timestamp())",
        "INSERT INTO service_catalog.t02_account VALUES (1, 1, "
        "'9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08', '4321', "
        "'CORRIENTE', 'PEN', 'Distribuidora', true, current_timestamp())",
        "INSERT INTO service_catalog.t03_service VALUES "
        f"(1, 1, 'LUZ00001', '{service_name}', 'LUZ', 'PEN', true, current_timestamp())",
        "INSERT INTO service_catalog.t04_channel VALUES "
        "(1, 'BANCA_MOVIL', 'Banca Móvil', 'DIGITAL', true, current_timestamp())",
    ]
    for statement in statements:
        spark.sql(statement)


def add_payment(spark, payment_id: str, payment_date: date, amounts: list[str]):
    """Un pago con una transacción por monto. Su abono se agrega aparte con ``add_credit``."""
    total = sum(Decimal(amount) for amount in amounts)
    spark.sql(
        f"INSERT INTO cash_collection.t08_payment VALUES ('{payment_id}', 1, 1, 'SUM000123456', "
        f"DATE'{payment_date}', '143015', TIMESTAMP'{payment_date} 14:30:15', 'PEN', "
        f"{total}, {len(amounts)})"
    )
    for number, amount in enumerate(amounts, start=1):
        debt_id = f"D-{payment_id}-{number}"
        spark.sql(
            f"INSERT INTO cash_collection.t07_debt VALUES ('{debt_id}', 1, 'SUM000123456', "
            f"'R-{payment_id}-{number}', '202401', DATE'{payment_date}', 'PEN', {amount}, "
            f"'PAID', '{payment_id}', DATE'{payment_date}')"
        )
        spark.sql(
            f"INSERT INTO cash_collection.t09_payment_transaction VALUES "
            f"('T-{payment_id}-{number}', '{payment_id}', {number}, '{debt_id}', "
            f"DATE'{payment_date}', {amount}, 1.00, {Decimal(amount) - 1}, 'C-{payment_id}')"
        )


def add_credit(spark, payment_id: str, credit_date: date):
    spark.sql(
        f"INSERT INTO cash_collection.t10_company_credit VALUES ('C-{payment_id}', 1, 1, "
        f"'BACKGROUND', DATE'{credit_date}', '150000', 'PEN', 0, 0, 0, 0, 'SCHEDULED')"
    )
