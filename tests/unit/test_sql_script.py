from types import SimpleNamespace

from db_generator.infrastructure.sql_script import run_sql_script


def test_a_semicolon_inside_a_comment_or_a_text_does_not_split_a_statement(tmp_path):
    script = tmp_path / "01_tablas.sql"
    script.write_text(
        "-- Tablas; una por tipo\n"
        "CREATE SCHEMA IF NOT EXISTS broads;\n"
        "\n"
        "CREATE TABLE broads.t (a INT) COMMENT 'Una fila; la última manda';\n"
        "\n",
        encoding="utf-8",
    )
    catalogs, statements = [], []
    spark = SimpleNamespace(
        catalog=SimpleNamespace(setCurrentCatalog=catalogs.append), sql=statements.append
    )

    run_sql_script(spark, "recaudacion", script)

    assert catalogs == ["recaudacion"]
    assert [statement.strip().splitlines()[-1] for statement in statements] == [
        "CREATE SCHEMA IF NOT EXISTS broads",
        "CREATE TABLE broads.t (a INT) COMMENT 'Una fila; la última manda'",
    ]
