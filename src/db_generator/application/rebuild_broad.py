"""Caso de uso: rehacer desde cero los archivos de un día."""

from dataclasses import replace
from datetime import date

from db_generator.application.ports import DeliveryLedger, DeliveryResult
from db_generator.application.write_transactions import WriteTransactions


class RebuildBroad:
    """Para cuando un archivo se perdió o se modificó; las pasadas siguientes siguen desde ahí."""

    def __init__(self, writer: WriteTransactions, ledger: DeliveryLedger) -> None:
        self._writer = writer
        self._ledger = ledger

    def execute(self, definition: str, payment_date: date) -> list[DeliveryResult]:
        results = []
        delivered_records = 0
        for delivery in self._ledger.to_rebuild(definition, payment_date):
            result = self._writer.execute(definition, delivery)
            self._ledger.record(
                definition, replace(delivery, delivered_records=delivered_records), result
            )
            delivered_records += result.records
            results.append(result)
        return results
