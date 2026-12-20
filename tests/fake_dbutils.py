"""dbutils y spark falsos para ejecutar los notebooks reales en las pruebas."""

from types import SimpleNamespace


class FakeDbutils:
    """Reproduce lo que el notebook usa de dbutils: los widgets valen su valor por defecto
    salvo los que el trabajo (job) reciba como parámetro."""

    def __init__(
        self, parameters: dict[str, str], secrets: dict[tuple[str, str], str] | None = None
    ):
        self._parameters = parameters
        self._defaults: dict[str, str] = {}
        self.exit_value: str | None = None
        self.widgets = SimpleNamespace(text=self._declare, get=self._widget)
        self.secrets = SimpleNamespace(get=lambda scope, key: (secrets or {})[(scope, key)])
        self.notebook = SimpleNamespace(exit=self._exit)

    def _declare(self, name: str, default: str, label: str = "") -> None:
        self._defaults[name] = default

    def _widget(self, name: str) -> str:
        return self._parameters.get(name, self._defaults[name])

    def _exit(self, value: str) -> None:
        self.exit_value = value


class SparkWithoutVolumes:
    """CREATE VOLUME no existe en Spark local: se anota y todo lo demás pasa al Spark real."""

    def __init__(self, spark):
        self._spark = spark
        self.volume_statements = []

    def sql(self, statement, *args, **kwargs):
        if statement.lstrip().upper().startswith("CREATE VOLUME"):
            self.volume_statements.append(statement)
            return None
        return self._spark.sql(statement, *args, **kwargs)

    def __getattr__(self, name):
        return getattr(self._spark, name)
