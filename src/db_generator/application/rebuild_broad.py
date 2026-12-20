"""Caso de uso: rehacer desde cero el archivo de un día."""

from datetime import date

from db_generator.application.append_transactions import AppendTransactions
from db_generator.application.ports import AppendLedger, AppendResult


class RebuildBroad:
    """Para cuando el archivo se perdió o se modificó; las siguientes pasadas siguen desde ahí."""

    def __init__(self, appender: AppendTransactions, ledger: AppendLedger) -> None:
        self._appender = appender
        self._ledger = ledger

    def execute(self, definition: str, payment_date: date) -> AppendResult:
        whole_day = self._ledger.whole_day(payment_date)
        result = self._appender.execute(definition, whole_day)
        self._ledger.record(definition, whole_day, result)
        return result
