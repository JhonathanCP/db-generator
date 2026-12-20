"""Identificadores de clientes, deudas, pagos y transacciones.

``customer_number`` es el número de cliente: global y correlativo entre servicios.
"""

from datetime import date


def customer_code(service_id: int, customer_number: int) -> str:
    return f"{service_id:05d}{customer_number:07d}"


def payment_id(payment_date: date, customer_number: int) -> str:
    return f"P{payment_date:%Y%m%d}{customer_number:07d}"


def transaction_id(payment_id: str, transaction_number: int) -> str:
    return f"{payment_id}{transaction_number:02d}"


def debt_id(issued_date: date, customer_number: int, position: int) -> str:
    return f"D{issued_date:%Y%m%d}{customer_number:07d}{position:02d}"


def document_number(customer_code: str, period: str) -> str:
    return f"R{customer_code}{period}"
