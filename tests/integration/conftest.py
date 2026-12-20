import mssql_settings
import pytest
from pyspark.sql import SparkSession
from sample_data import ROWS, SCHEMA

MSSQL_JDBC_PACKAGE = "com.microsoft.sqlserver:mssql-jdbc:12.10.1.jre11"


def _add_sqlserver_catalog(builder: SparkSession.Builder, password: str) -> SparkSession.Builder:
    """Catálogo JDBC `sqlserver`: imita el catálogo externo de Lakehouse Federation."""
    url = (
        f"jdbc:sqlserver://{mssql_settings.host()}:1433;databaseName={mssql_settings.DATABASE};"
        "encrypt=true;trustServerCertificate=true"
    )
    catalog = "spark.sql.catalog.sqlserver"
    return (
        builder.config("spark.jars.packages", MSSQL_JDBC_PACKAGE)
        .config(catalog, "org.apache.spark.sql.execution.datasources.v2.jdbc.JDBCTableCatalog")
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
    # El driver JDBC se descarga de Maven: solo se pide cuando la prueba con SQL Server está activa.
    if password := mssql_settings.password():
        builder = _add_sqlserver_catalog(builder, password)
    session = builder.getOrCreate()
    yield session
    session.stop()


@pytest.fixture
def movimientos(spark):
    """Tabla dbo.movimientos con datos ficticios en el catálogo local de Spark."""
    spark.sql("CREATE DATABASE IF NOT EXISTS dbo")
    spark.createDataFrame(ROWS, SCHEMA).write.mode("overwrite").saveAsTable("dbo.movimientos")
    yield
    spark.sql("DROP TABLE IF EXISTS dbo.movimientos")
