"""Conexión a SQL Server para la prueba opcional con un servidor real."""

import os

DATABASE = "db_generator_test"


def host() -> str:
    return os.environ.get("MSSQL_HOST", "localhost")


def password() -> str | None:
    return os.environ.get("MSSQL_PASSWORD")
