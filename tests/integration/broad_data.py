"""Eventos de transacción ficticios y los broads que deben producir, escritos a mano.

Un pago con dos transacciones (PAY...01) y otro con una (PAY...02), con ñ y tildes.
"""

import json

PROCESS_DATE_TEXT = "2024-03-05"

PAYMENT_ONE_FIRST = {
    "payment_date": "2024-03-05",
    "payment_time": "143015",
    "payment_id": "PAY0000000000001",
    "transaction_count": 2,
    "paid_at": "2024-03-05T14:30:15-05:00",
    "company_ruc": "20123456789",
    "company_name": "Distribuidora Ñandú Perú S.A.C.",
    "account_number_hash": "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08",
    "account_last4": "4321",
    "service_code": "LUZ00001",
    "service_name": "Suministro eléctrico residencial",
    "service_category": "LUZ",
    "channel_code": "BANCA_MOVIL",
    "channel_name": "Banca Móvil",
    "customer_code": "SUM000123456",
    "currency": "PEN",
    "payment_amount": "300.50",
    "credit_mode": "BACKGROUND",
    "credit_date": "2024-03-05",
    "credit_time": "150000",
    "transaction_id": "TRX000000000000001",
    "transaction_number": 1,
    "document_number": "R-2024-0001",
    "debt_period": "202401",
    "due_date": "2024-02-15",
    "transaction_amount": "100.50",
    "commission_amount": "1.50",
    "net_amount": "99.00",
}
PAYMENT_ONE_SECOND = {
    "payment_date": "2024-03-05",
    "payment_time": "143015",
    "payment_id": "PAY0000000000001",
    "transaction_count": 2,
    "paid_at": "2024-03-05T14:30:15-05:00",
    "company_ruc": "20123456789",
    "company_name": "Distribuidora Ñandú Perú S.A.C.",
    "account_number_hash": "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08",
    "account_last4": "4321",
    "service_code": "LUZ00001",
    "service_name": "Suministro eléctrico residencial",
    "service_category": "LUZ",
    "channel_code": "BANCA_MOVIL",
    "channel_name": "Banca Móvil",
    "customer_code": "SUM000123456",
    "currency": "PEN",
    "payment_amount": "300.50",
    "credit_mode": "BACKGROUND",
    "credit_date": "2024-03-05",
    "credit_time": "150000",
    "transaction_id": "TRX000000000000002",
    "transaction_number": 2,
    "document_number": "R-2024-0002",
    "debt_period": "202402",
    "due_date": "2024-03-15",
    "transaction_amount": "200.00",
    "commission_amount": "3.00",
    "net_amount": "197.00",
}
PAYMENT_TWO = {
    "payment_date": "2024-03-05",
    "payment_time": "090001",
    "payment_id": "PAY0000000000002",
    "transaction_id": "TRX000000000000003",
    "transaction_number": 1,
    "transaction_count": 1,
    "paid_at": "2024-03-05T09:00:01-05:00",
    "company_ruc": "20987654321",
    "company_name": "Aguas del Sur Peña S.A.",
    "account_number_hash": "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
    "account_last4": "8765",
    "service_code": "AGUA0001",
    "service_name": "Agua potable y alcantarillado",
    "service_category": "AGUA",
    "channel_code": "YAPE",
    "channel_name": "Yape",
    "customer_code": "CLI000987654",
    "document_number": "F-2024-9999",
    "debt_period": "202402",
    "due_date": "2024-03-20",
    "currency": "PEN",
    "transaction_amount": "0.05",
    "commission_amount": "0.00",
    "net_amount": "0.05",
    "payment_amount": "0.05",
    "credit_mode": "ONLINE",
    "credit_date": "2024-03-05",
    "credit_time": "090001",
}
EVENTS = [PAYMENT_ONE_SECOND, PAYMENT_TWO, PAYMENT_ONE_FIRST]  # sin ordenar a propósito


def as_jsonl(events: list[dict]) -> str:
    return "".join(json.dumps(event, ensure_ascii=False) + "\n" for event in events)


# Ancho fijo (408 caracteres + CRLF por línea): cada columna ocupa exactamente su longitud.
FIXED_TEXT = (
    "20240305"  # payment_date
    "143015"  # payment_time
    "PAY0000000000001"  # payment_id
    "TRX000000000000001"  # transaction_id
    "01"  # transaction_number
    "02"  # transaction_count
    "20123456789"  # company_ruc
    "Distribuidora Ñandú Perú S.A.C.                             "  # company_name
    "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08"  # account_number_hash
    "4321"  # account_last4
    "LUZ00001"  # service_code
    "Suministro eléctrico residencial        "  # service_name
    "LUZ                 "  # service_category
    "BANCA_MOVIL     "  # channel_code
    "SUM000123456"  # customer_code
    "R-2024-0001         "  # document_number
    "202401"  # debt_period
    "20240215"  # due_date
    "PEN"  # currency
    "000000000010050"  # transaction_amount
    "000000000000150"  # commission_amount
    "000000000009900"  # net_amount
    "000000000030050"  # payment_amount
    "BACKGROUND"  # credit_mode
    "20240305"  # credit_date
    "150000"  # credit_time
    "\r\n"
    "20240305"  # payment_date
    "143015"  # payment_time
    "PAY0000000000001"  # payment_id
    "TRX000000000000002"  # transaction_id
    "02"  # transaction_number
    "02"  # transaction_count
    "20123456789"  # company_ruc
    "Distribuidora Ñandú Perú S.A.C.                             "  # company_name
    "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08"  # account_number_hash
    "4321"  # account_last4
    "LUZ00001"  # service_code
    "Suministro eléctrico residencial        "  # service_name
    "LUZ                 "  # service_category
    "BANCA_MOVIL     "  # channel_code
    "SUM000123456"  # customer_code
    "R-2024-0002         "  # document_number
    "202402"  # debt_period
    "20240315"  # due_date
    "PEN"  # currency
    "000000000020000"  # transaction_amount
    "000000000000300"  # commission_amount
    "000000000019700"  # net_amount
    "000000000030050"  # payment_amount
    "BACKGROUND"  # credit_mode
    "20240305"  # credit_date
    "150000"  # credit_time
    "\r\n"
    "20240305"  # payment_date
    "090001"  # payment_time
    "PAY0000000000002"  # payment_id
    "TRX000000000000003"  # transaction_id
    "01"  # transaction_number
    "01"  # transaction_count
    "20987654321"  # company_ruc
    "Aguas del Sur Peña S.A.                                     "  # company_name
    "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"  # account_number_hash
    "8765"  # account_last4
    "AGUA0001"  # service_code
    "Agua potable y alcantarillado           "  # service_name
    "AGUA                "  # service_category
    "YAPE            "  # channel_code
    "CLI000987654"  # customer_code
    "F-2024-9999         "  # document_number
    "202402"  # debt_period
    "20240320"  # due_date
    "PEN"  # currency
    "000000000000005"  # transaction_amount
    "000000000000000"  # commission_amount
    "000000000000005"  # net_amount
    "000000000000005"  # payment_amount
    "ONLINE    "  # credit_mode
    "20240305"  # credit_date
    "090001"  # credit_time
    "\r\n"
)
FIXED_BYTES = FIXED_TEXT.encode("cp1252")
FIXED_RELATIVE_PATH = "fijo/2024/03/05/BROAD_20240305.txt"

# Data Lake: palote entre columnas, sin relleno, punto decimal visible, UTF-8 y LF.
DATALAKE_TEXT = (
    "2024-03-05|"  # payment_date
    "143015|"  # payment_time
    "PAY0000000000001|"  # payment_id
    "TRX000000000000001|"  # transaction_id
    "1|"  # transaction_number
    "2|"  # transaction_count
    "20123456789|"  # company_ruc
    "Distribuidora Ñandú Perú S.A.C.|"  # company_name
    "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08|"  # account_number_hash
    "4321|"  # account_last4
    "LUZ00001|"  # service_code
    "Suministro eléctrico residencial|"  # service_name
    "LUZ|"  # service_category
    "BANCA_MOVIL|"  # channel_code
    "SUM000123456|"  # customer_code
    "R-2024-0001|"  # document_number
    "202401|"  # debt_period
    "2024-02-15|"  # due_date
    "PEN|"  # currency
    "100.50|"  # transaction_amount
    "1.50|"  # commission_amount
    "99.00|"  # net_amount
    "300.50|"  # payment_amount
    "BACKGROUND|"  # credit_mode
    "2024-03-05|"  # credit_date
    "150000"  # credit_time
    "\n"
    "2024-03-05|"  # payment_date
    "143015|"  # payment_time
    "PAY0000000000001|"  # payment_id
    "TRX000000000000002|"  # transaction_id
    "2|"  # transaction_number
    "2|"  # transaction_count
    "20123456789|"  # company_ruc
    "Distribuidora Ñandú Perú S.A.C.|"  # company_name
    "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08|"  # account_number_hash
    "4321|"  # account_last4
    "LUZ00001|"  # service_code
    "Suministro eléctrico residencial|"  # service_name
    "LUZ|"  # service_category
    "BANCA_MOVIL|"  # channel_code
    "SUM000123456|"  # customer_code
    "R-2024-0002|"  # document_number
    "202402|"  # debt_period
    "2024-03-15|"  # due_date
    "PEN|"  # currency
    "200.00|"  # transaction_amount
    "3.00|"  # commission_amount
    "197.00|"  # net_amount
    "300.50|"  # payment_amount
    "BACKGROUND|"  # credit_mode
    "2024-03-05|"  # credit_date
    "150000"  # credit_time
    "\n"
    "2024-03-05|"  # payment_date
    "090001|"  # payment_time
    "PAY0000000000002|"  # payment_id
    "TRX000000000000003|"  # transaction_id
    "1|"  # transaction_number
    "1|"  # transaction_count
    "20987654321|"  # company_ruc
    "Aguas del Sur Peña S.A.|"  # company_name
    "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad|"  # account_number_hash
    "8765|"  # account_last4
    "AGUA0001|"  # service_code
    "Agua potable y alcantarillado|"  # service_name
    "AGUA|"  # service_category
    "YAPE|"  # channel_code
    "CLI000987654|"  # customer_code
    "F-2024-9999|"  # document_number
    "202402|"  # debt_period
    "2024-03-20|"  # due_date
    "PEN|"  # currency
    "0.05|"  # transaction_amount
    "0.00|"  # commission_amount
    "0.05|"  # net_amount
    "0.05|"  # payment_amount
    "ONLINE|"  # credit_mode
    "2024-03-05|"  # credit_date
    "090001"  # credit_time
    "\n"
)
DATALAKE_BYTES = DATALAKE_TEXT.encode("utf-8")
DATALAKE_RELATIVE_PATH = "datalake/broad_transaction/payment_date=2024-03-05/broad_20240305.txt"
