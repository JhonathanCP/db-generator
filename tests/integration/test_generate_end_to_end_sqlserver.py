"""Extremo a extremo contra un SQL Server real, vía un catálogo JDBC `sqlserver`.

El catálogo JDBC de Spark imita el catálogo externo de Lakehouse Federation de Azure
Databricks. Se omite si no está MSSQL_PASSWORD (el host se toma de MSSQL_HOST).
"""

from pathlib import Path

import mssql_settings
import pymssql
import pytest
from sample_data import EXPECTED_BYTES, PROCESS_DATE, RELATIVE_PATH, ROWS

from db_generator.infrastructure.bootstrap import build_generate_txt_file

pytestmark = [
    pytest.mark.sqlserver,
    pytest.mark.skipif(
        mssql_settings.password() is None, reason="requiere SQL Server (MSSQL_PASSWORD)"
    ),
]

DEFINITIONS_DIR = Path(__file__).parents[2] / "definitions"


@pytest.fixture
def movimientos_in_sqlserver():
    def connect(database: str):
        return pymssql.connect(
            server=mssql_settings.host(),
            user="sa",
            password=mssql_settings.password(),
            database=database,
            autocommit=True,
        )

    with connect("master") as connection:
        database = mssql_settings.DATABASE
        connection.cursor().execute(f"IF DB_ID('{database}') IS NULL CREATE DATABASE {database}")
    with connect(mssql_settings.DATABASE) as connection:
        cursor = connection.cursor()
        cursor.execute("DROP TABLE IF EXISTS dbo.movimientos")
        cursor.execute(
            """
            CREATE TABLE dbo.movimientos (
                id_movimiento BIGINT NOT NULL,
                numero_documento CHAR(12) NOT NULL,
                nombre_cliente NVARCHAR(60) NOT NULL,
                moneda CHAR(3) NOT NULL,
                importe MONEY NOT NULL,
                fecha_proceso DATE NOT NULL
            )
            """
        )
        cursor.executemany("INSERT INTO dbo.movimientos VALUES (%s, %s, %s, %s, %s, %s)", ROWS)
    yield
    with connect(mssql_settings.DATABASE) as connection:
        connection.cursor().execute("DROP TABLE IF EXISTS dbo.movimientos")


def test_same_definition_runs_against_the_sqlserver_catalog(
    spark, tmp_path, movimientos_in_sqlserver
):
    use_case = build_generate_txt_file(spark, "sqlserver", str(tmp_path), DEFINITIONS_DIR)

    result = use_case.execute("movimientos", PROCESS_DATE)

    assert (tmp_path / RELATIVE_PATH).read_bytes() == EXPECTED_BYTES
    assert result.records == 3
