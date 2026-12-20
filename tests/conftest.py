import os
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

import mssql_settings
from db_generator.infrastructure.sql_script import run_sql_script

MSSQL_JDBC_PACKAGE = "com.microsoft.sqlserver:mssql-jdbc:12.10.1.jre11"
SQL_SCRIPTS = Path(__file__).parents[1] / "sql"
KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.4"


def _add_sqlserver_catalog(builder: SparkSession.Builder, password: str) -> SparkSession.Builder:
    """Catálogo JDBC `sqlserver`: imita el catálogo externo de Lakehouse Federation."""
    url = (
        f"jdbc:sqlserver://{mssql_settings.host()}:1433;databaseName={mssql_settings.DATABASE};"
        "encrypt=true;trustServerCertificate=true"
    )
    catalog = "spark.sql.catalog.sqlserver"
    return (
        builder.config(
            catalog, "org.apache.spark.sql.execution.datasources.v2.jdbc.JDBCTableCatalog"
        )
        .config(f"{catalog}.url", url)
        .config(f"{catalog}.driver", "com.microsoft.sqlserver.jdbc.SQLServerDriver")
        .config(f"{catalog}.user", "sa")
        .config(f"{catalog}.password", password)
    )


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    builder = (
        SparkSession.builder.master("local[2]")
        .appName("db-generator-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse")))
    )
    # Estos paquetes se descargan de Maven: solo se piden si la prueba que los usa está activa.
    packages = []
    if password := mssql_settings.password():
        packages.append(MSSQL_JDBC_PACKAGE)
        builder = _add_sqlserver_catalog(builder, password)
    if os.environ.get("KAFKA_BOOTSTRAP_SERVERS"):
        packages.append(KAFKA_PACKAGE)
    if packages:
        builder = builder.config("spark.jars.packages", ",".join(packages))
    session = builder.getOrCreate()
    yield session
    session.stop()


@pytest.fixture
def source_tables(spark):
    """Tablas del sistema de origen (service_catalog y cash_collection), vacías."""
    _run_scripts(spark, "source")
    yield
    _drop_schemas(spark, "cash_collection", "service_catalog")


@pytest.fixture
def pipeline_tables(spark):
    """Tablas propias del pipeline (broads), vacías."""
    _run_scripts(spark, "pipeline")
    yield
    _drop_schemas(spark, "broads")


def _run_scripts(spark, folder):
    for script in sorted((SQL_SCRIPTS / folder).glob("*.sql")):
        run_sql_script(spark, "spark_catalog", script)


def _drop_schemas(spark, *schemas):
    for schema in schemas:
        spark.sql(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
