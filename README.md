# db-generator

Genera los archivos TXT de recaudación (broads) y los deja en un blob storage. Se ejecuta en Databricks.

> Este repositorio es público. No subas datos reales, credenciales ni estructuras internas de una empresa. Todo lo que hay aquí es ficticio.

## Cómo funciona

```
pago de servicio ──> tópico de Kafka ──> tabla de eventos ──> broad_transaction ─┬─> broad fijo (sin palotes)
                     (evento completo)    (streaming)          (tabla ancha)     └─> broad Data Lake (con palotes)
```

Un simulador crea empresas, servicios, canales y pagos ficticios, y publica cada transacción con toda su información. El modelo completo está en [docs/modelo-datos.md](docs/modelo-datos.md).

| Broad | Definición | Formato |
|---|---|---|
| Fijo | `definitions/broad_fijo.toml` | Ancho fijo de 408 caracteres, sin separadores, importes sin punto, cp1252 |
| Data Lake | `definitions/broad_datalake.toml` | Separado por palotes, sin relleno, importes con punto, UTF-8 |

Los dos salen de los mismos datos y llevan las mismas columnas en el mismo orden. Para usar tabulaciones en lugar de palotes, cambia `delimiter = "|"` por `delimiter = "\t"`.

## Probar en Databricks Free Edition

1. Crea una cuenta en <https://www.databricks.com/learn/free-edition>.
2. En **Workspace**, crea una **Git folder** con la URL de este repositorio.
3. Abre `notebooks/run_scenario.py` y pulsa **Run all**.
4. Descarga los broads desde **Catalog > workspace > cash_collection > files > broads**.

Cada ejecución agrega pagos nuevos al día y vuelve a generar los archivos con el total. Los interruptores de canales y servicios que cambies en las tablas se respetan.

La edición gratuita no es para uso comercial y restringe las conexiones salientes. Por eso ahí los eventos pasan por archivos en un volumen en lugar de Kafka: el contenido del mensaje y el resto del proceso son los mismos.

Los notebooks piden el entorno serverless 5 (Python 3.12). Si ves un error al importar `tomllib`, elígelo en el panel **Environment**.

| Notebook | Qué hace |
|---|---|
| `run_scenario` | Ejecuta todos los pasos en orden |
| `setup_scenario` | Crea las tablas y las empresas |
| `simulate_payments` | Genera pagos y publica los eventos |
| `ingest_transactions` | Lleva los eventos a la tabla |
| `generate_txt` | Genera un archivo a partir de una definición |

## Usar Kafka

Indica `kafka_bootstrap_servers` en `simulate_payments` e `ingest_transactions`. El primero necesita además `confluent-kafka` instalado en el entorno. Para un Kafka local:

```bash
docker compose up -d
KAFKA_BOOTSTRAP_SERVERS=localhost:9092 pytest -m kafka
```

`ingest_transactions` procesa lo pendiente y termina. Para que quede escuchando en tiempo real, indica `processing_interval`, por ejemplo `10 seconds`. Eso requiere un cluster clásico, porque serverless solo admite el primer modo.

Por ahora la conexión es sin autenticación.

## Estructura

```
config/                 sal y clave de prueba para el hash de las cuentas
definitions/            un TOML por cada archivo que se genera
docs/modelo-datos.md    tablas, reglas y contrato del evento
notebooks/              puntos de entrada en Databricks
sql/scenario/           tablas del escenario
sql/azure_setup.sql     preparación única en Azure Databricks
src/db_generator/       ingesta de eventos y generación de archivos
src/payment_simulator/  simulador; no se despliega en producción
tests/                  unitarias, Spark local, Azurite, Kafka y SQL Server
```

Los dos paquetes son hexagonales: `domain`, `application` e `infrastructure`. `lint-imports` falla si el dominio o la aplicación dependen de Spark, Azure o Kafka, o si un paquete importa al otro.

## Reglas de formato

Ante un dato que no cabe, el proceso se detiene y no deja ningún archivo. Nunca trunca ni redondea.

| Tipo | En ancho fijo | Nulo, si `nullable = true` |
|---|---|---|
| `text` | Izquierda, relleno con espacios | Espacios |
| `integer` | Derecha, relleno con ceros | Ceros |
| `decimal` | Derecha, ceros y punto implícito (`1234.50` → `…123450`), o visible con `show_point = true` | Ceros |
| `date` | Según `format` | Espacios |

Con separador no hay relleno y el nulo queda vacío. `length` es entonces el máximo permitido.

También detienen el proceso los negativos, los saltos de línea dentro de un texto, los caracteres que no existen en la codificación y los textos que contienen el separador. El error indica el registro y el campo, pero no el valor, para no dejar datos sensibles en los logs.

## Agregar un archivo

Copia una definición, cambia la consulta, la ruta y los campos, y ejecuta `generate_txt` con `definition` igual al nombre del archivo sin extensión. La consulta usa `esquema.tabla`, sin catálogo, y recibe la fecha de proceso como `:process_date`.

El origen puede ser cualquier tabla visible desde Databricks, incluido SQL Server como catálogo externo.

## Probar en local

Requiere Python 3.12 y Java 17 o 21. En Windows, usa WSL: Spark no escribe archivos en Windows sin configuración adicional.

```bash
python3.12 -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
pytest
```

Para incluir las pruebas de blob, levanta el emulador de Azure Storage:

```bash
npx azurite-blob --location /tmp/azurite --silent --skipApiVersionCheck &
AZURITE=1 pytest
```

Las pruebas con Kafka y SQL Server reales se ejecutan en GitHub Actions con cada push.

## Pasar a Azure Databricks

1. Usa una cuenta de almacenamiento con espacio de nombres jerárquico (ADLS Gen2). Unity Catalog no admite Blob Storage sin esa opción.
2. Completa y ejecuta una vez `sql/azure_setup.sql`.
3. Crea las tablas de `sql/scenario/` en el catálogo `recaudacion`, o cambia ese nombre en `databricks.yml`.
4. Despliega el job con el CLI de Databricks:

```bash
databricks auth login --host https://<tu-workspace>.azuredatabricks.net --profile azure
databricks bundle deploy -t azure -p azure --var kafka_bootstrap_servers=<host:puerto>
databricks bundle run generate_broads -t azure -p azure
```

El job `generate_broads` ingiere los eventos y después genera los dos broads. El simulador solo se despliega en el destino `free`.

Si la cuenta es Blob Storage sin espacio jerárquico, pasa como `destination` la URL `https://<cuenta>.blob.core.windows.net/<contenedor>` e indica en `blob_secret_scope` y `blob_secret_key` el secreto con la clave o el token SAS. En ese caso hay que instalar `azure-storage-blob` en el entorno del job.
