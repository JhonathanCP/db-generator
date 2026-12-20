# db-generator

Genera los archivos TXT de recaudación (broads) y los deja en un blob storage. Se ejecuta en Databricks.

> Este repositorio es público. No subas datos reales, credenciales ni estructuras internas de una empresa. Todo lo que hay aquí es ficticio.

## Cómo funciona

```
 consulta cíclica ─┐
                   ├─> transacciones ──> broad_transaction ─┬─> broad fijo (sin palotes)
 tópico de Kafka ──┘   (tabla t11)        (tabla ancha)     └─> broad Data Lake (con palotes)
```

Cada pasada del pipeline trae los pagos nuevos y vuelve a generar los archivos de los días que recibieron pagos. Si no hay novedades, no reescribe nada. El modelo está en [docs/modelo-datos.md](docs/modelo-datos.md).

| Broad | Definición | Formato |
|---|---|---|
| Fijo | `definitions/broad_fijo.toml` | Ancho fijo de 408 caracteres, sin separadores, importes sin punto, cp1252 |
| Data Lake | `definitions/broad_datalake.toml` | Separado por palotes, sin relleno, importes con punto, UTF-8 |

Los dos llevan las mismas columnas en el mismo orden. Para usar tabulaciones en lugar de palotes, cambia `delimiter = "|"` por `delimiter = "\t"`.

## El interruptor: consulta o Kafka

Las propiedades de cada entorno están en `config/free.toml` y `config/azure.toml`. La primera decide cómo llegan los pagos:

```toml
source = "select"   # o "kafka"
```

| | `select` | `kafka` |
|---|---|---|
| Qué hace | Consulta las tablas de origen y trae las transacciones que todavía no están | Consume los mensajes pendientes del tópico |
| Se configura en | `[select]` y `config/select_new_transactions.sql` | `[kafka]` |
| Funciona en Free Edition | Sí | No: restringe las conexiones salientes |

Para probar el otro modo una sola vez, sin tocar el archivo, usa el parámetro `source` del notebook o del job. Al cambiar de modo no se duplica nada.

## Cada cuánto corre

El job `run_pipeline` corre cada hora en los dos modos. La frecuencia es la variable `frequency` de `databricks.yml`.

Con Kafka tampoco hace falta un proceso encendido todo el día. El tópico guarda los mensajes y cada pasada continúa donde quedó la anterior, siempre que la retención del tópico sea mayor que la frecuencia.

Si necesitas consumir sin pausa, pon `source = "kafka"` y `always_on = true`, y activa el job `consume_topic` cambiando su `pause_status` a `UNPAUSED` en `databricks.yml`. Ese job solo trae los pagos; `run_pipeline` sigue generando los archivos.

## Probar en Databricks Free Edition

1. Crea una cuenta en <https://www.databricks.com/learn/free-edition>.
2. En **Workspace**, crea una **Git folder** con la URL de este repositorio.
3. Si no tienes pagos, ejecuta `simulator/notebooks/simulate_payments.py`.
4. Ejecuta `notebooks/run_pipeline.py`.
5. Descarga los archivos desde **Catalog > workspace > broads > files > broads**.

Para que corra solo, crea un job en **Jobs & Pipelines** con el notebook `run_pipeline` y un horario.

La edición gratuita no es para uso comercial. Los notebooks piden el entorno serverless 5 (Python 3.12). Si ves un error al importar `tomllib`, elígelo en el panel **Environment**.

| Notebook | Qué hace |
|---|---|
| `notebooks/run_pipeline` | Una pasada completa: trae pagos y genera los archivos pendientes |
| `notebooks/consume_topic` | Solo consume el tópico, para el job continuo |
| `notebooks/generate_txt` | Regenera a mano un archivo de una fecha |

## Simulador (opcional)

`simulator/` hace de sistema de origen cuando no hay uno real: crea empresas ficticias y pagos en las tablas de origen y, con `source = "kafka"`, también los publica en el tópico. El pipeline no lo conoce. Puedes borrar la carpeta y todo lo demás sigue funcionando.

Nunca lo ejecutes contra un origen con datos reales. Si encuentra empresas que no creó, se detiene.

Para apagar un canal en un servicio, y que el simulador deje de usarlo:

```sql
UPDATE service_catalog.t05_service_channel
SET enabled = false, updated_at = current_timestamp()
WHERE service_id = 1
  AND channel_id = (SELECT channel_id FROM service_catalog.t04_channel WHERE channel_code = 'YAPE');
```

Funciona igual con `active` en empresas, cuentas, servicios y canales.

## Estructura

```
config/               propiedades por entorno y la consulta de pagos nuevos
definitions/          un TOML por cada archivo que se genera
docs/                 tablas, reglas y contrato de una transacción
notebooks/            puntos de entrada en Databricks
simulator/            sistema de origen ficticio, opcional
sql/pipeline/         tablas propias del pipeline; se crean solas
sql/source/           tablas de origen de ejemplo
sql/azure_setup.sql   preparación única en Azure Databricks
src/db_generator/     ingesta de pagos y generación de archivos
tests/                unitarias, Spark local, Azurite, Kafka y SQL Server
```

El código es hexagonal: `domain`, `application` e `infrastructure`. `lint-imports` falla si el dominio o la aplicación dependen de Spark, Azure o Kafka, o si el pipeline importa el simulador.

## Cuando algo falla

El pipeline genera todo lo que puede y termina con error, para que el job avise, en dos casos:

- **Una transacción llegó incompleta.** Queda en `broads.t11_transaction_event`, columna `rejected_value`. Al llegar corregida se incluye sola. Si el mensaje no tiene arreglo, borra esa fila.
- **Un dato no cabe en el formato.** El archivo de ese día no se genera y los demás días sí. El error indica el registro y el campo, pero no el valor, para no dejar datos sensibles en los logs.

## Reglas de formato

Un dato que no cabe nunca se trunca ni se redondea.

| Tipo | En ancho fijo | Nulo, si `nullable = true` |
|---|---|---|
| `text` | Izquierda, relleno con espacios | Espacios |
| `integer` | Derecha, relleno con ceros | Ceros |
| `decimal` | Derecha, ceros y punto implícito (`1234.50` → `…123450`), o visible con `show_point = true` | Ceros |
| `date` | Según `format` | Espacios |

Con separador no hay relleno y el nulo queda vacío. `length` es entonces el máximo permitido.

Tampoco se aceptan negativos, saltos de línea dentro de un texto, caracteres que no existen en la codificación ni textos que contienen el separador.

## Agregar un archivo

Copia una definición, cambia la consulta, la ruta y los campos, y agrega su nombre a `broads` en la configuración. La consulta usa `esquema.tabla`, sin catálogo, y recibe la fecha de pago como `:process_date`.

## Probar en local

Requiere Python 3.12 y Java 17 o 21. En Windows, usa WSL: Spark no escribe archivos en Windows sin configuración adicional.

```bash
python3.12 -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
pytest
```

Para incluir Blob Storage y Kafka:

```bash
npx azurite-blob --location /tmp/azurite --silent --skipApiVersionCheck &
docker compose up -d
AZURITE=1 KAFKA_BOOTSTRAP_SERVERS=localhost:9092 pytest
```

Las pruebas con Kafka y SQL Server reales se ejecutan en GitHub Actions con cada push.

## Pasar a Azure Databricks

1. Usa una cuenta de almacenamiento con espacio de nombres jerárquico (ADLS Gen2). Unity Catalog no admite Blob Storage sin esa opción.
2. Completa y ejecuta una vez `sql/azure_setup.sql`.
3. Completa `config/azure.toml` y adapta `config/select_new_transactions.sql` a tus tablas.
4. Despliega con el CLI de Databricks:

```bash
databricks auth login --host https://<tu-workspace>.azuredatabricks.net --profile azure
databricks bundle deploy -t azure -p azure
```

El job queda programado cada hora. El simulador no se despliega en este entorno.

Si la cuenta es Blob Storage sin espacio jerárquico, usa como `destination` la URL `https://<cuenta>.blob.core.windows.net/<contenedor>` y completa `[blob_secret]`. En ese caso hay que instalar `azure-storage-blob` en el entorno del job.

Por ahora la conexión a Kafka es sin autenticación.
