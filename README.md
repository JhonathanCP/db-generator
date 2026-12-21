# db-generator

> Rama `feature/incremental-cinco-motores`: cada pasada entrega solo lo nuevo, en un archivo que crece o en archivos nuevos, y hay cinco motores para armar las líneas. En `master`, cada pasada regenera el archivo completo con un solo motor.

Genera los archivos TXT de recaudación (broads) y los deja en un blob storage. Se ejecuta en Databricks.

> Este repositorio es público. No subas datos reales, credenciales ni estructuras internas de una empresa. Todo lo que hay aquí es ficticio.

## Cómo funciona

```
 consulta cíclica ─┐
                   ├─> transacciones ──> broad_transaction ─┬─> broad fijo (sin palotes)
 tópico de Kafka ──┘   (tabla t11)        (tabla ancha)     └─> broad Data Lake (con palotes)
```

Cada pasada del pipeline trae los pagos nuevos y entrega solo esos. Si no hay novedades, no escribe nada. El modelo está en [docs/modelo-datos.md](docs/modelo-datos.md).

| Broad | Definición | Formato |
|---|---|---|
| Fijo | `definitions/broad_fijo.toml` | Ancho fijo de 408 caracteres, sin separadores, importes sin punto, cp1252 |
| Data Lake | `definitions/broad_datalake.toml` | Separado por palotes, sin relleno, importes con punto, UTF-8 |

Los dos llevan las mismas columnas en el mismo orden. Para usar tabulaciones en lugar de palotes, cambia `delimiter = "|"` por `delimiter = "\t"`.

## Los interruptores

Las propiedades de cada entorno están en `config/free.toml` y `config/azure.toml`. Tres deciden cómo trabaja el pipeline:

| Propiedad | Valores | Qué decide |
|---|---|---|
| `source` | `select`, `kafka` | Cómo llegan los pagos |
| `file_mode` | `incremental`, `new_only` | Qué se escribe en cada pasada |
| `engine` | `python`, `pandas`, `polars`, `polars_parquet`, `spark` | Quién arma las líneas |

Las tres existen también como parámetros de los notebooks y del job, para probar otro valor una sola vez sin tocar el archivo.

## Origen: consulta o Kafka

| | `select` | `kafka` |
|---|---|---|
| Qué hace | Consulta las tablas de origen y trae las transacciones que todavía no están | Consume los mensajes pendientes del tópico |
| Se configura en | `[select]` y `config/select_new_transactions.sql` | `[kafka]` |
| Funciona en Free Edition | Sí | No: restringe las conexiones salientes |

Al cambiar de origen no se duplica nada.

## Entrega: archivo incremental o solo lo nuevo

| | `incremental` | `new_only` |
|---|---|---|
| Archivos | Uno por día, que va creciendo: `BROAD_20261220.txt` | Uno por pasada: `BROAD_20261220_001.txt`, `_002`, … |
| Contenido | Todo el día hasta ese momento | Solo las transacciones nuevas de esa pasada |
| Lo ya entregado | Las líneas anteriores no cambian | Los archivos anteriores no se tocan |
| Pago de ayer que llega hoy | Se agrega al archivo de ayer | Sale en un archivo nuevo con la fecha de ayer |
| Dónde quedan | `<destination>/incremental/` | `<destination>/new_only/` |

En los dos modos se generan los dos broads, cada uno con su formato. Cada modo lleva su propia cuenta: la primera vez que se usa uno, entrega todo lo que hay en `t11`.

**Garantías en ambos modos:**

- **Corte a mitad de camino:** `broads.t13_file_delivery` registra cada entrega. Si una pasada se corta antes de registrarla, la siguiente la rehace y no duplica transacciones.
- **Ingestas solapadas:** se compara cuántas transacciones se entregaron con cuántas se recibieron. Si falta alguna, la pasada termina con error en lugar de omitirla.
- **Archivo perdido o dañado:** `notebooks/rebuild_broad` rehace los de un día.

**Solo en `incremental`:** dentro de cada pasada las líneas van ordenadas por pago, pero el archivo completo queda en orden de llegada. Si alguien borra o recorta el archivo, la pasada siguiente lo detecta. No lo edites a mano: un cambio que conserve el tamaño no se detecta. Cómo se agrega depende del destino:

| `destination` | Qué viaja en cada pasada |
|---|---|
| URL `https` de un contenedor de blob | Solo lo nuevo, con un append blob |
| Volumen `/Volumes/...` | El archivo completo. Databricks no permite agregar sobre un volumen, así que se copia a disco local, se agrega ahí y se vuelve a copiar |

En `new_only` eso no pasa: siempre viaja solo lo nuevo.

## Rendimiento con mucha historia

Una pasada no recorre toda la historia, solo lo que pudo haber cambiado desde la anterior:

- **En el origen** solo se consultan los pagos desde la última pasada menos `lookback_days` días. Con 1 entra un pago registrado con horas de atraso, aunque haya cambiado el día. Si el pipeline estuvo detenido, la siguiente pasada parte de donde quedó.
- **En `t11`** solo se miran los días que recibieron transacciones desde la última revisión, y de ellos se leen completas nada más las filas nuevas. Un pago con fecha antigua que llega por el tópico también se entrega.
- **Para saber si una transacción es nueva** la fecha acota la búsqueda y el identificador decide.

`t11` se crea ordenada por `payment_date` con *liquid clustering*. Si ya existía, aplícalo una vez:

```sql
ALTER TABLE broads.t11_transaction_event CLUSTER BY (payment_date);
OPTIMIZE broads.t11_transaction_event FULL;
```

Databricks mantiene ese orden solo si la tabla tiene *predictive optimization*. Si no, programa `OPTIMIZE broads.t11_transaction_event` una vez al día.

En el origen, conviene que las tablas estén particionadas o indexadas por fecha de pago. Cuando haya una tabla por día, lo único que cambia es `config/select_new_transactions.sql`.

Una pasada completa (ingesta, los dos broads y revisión de rechazos) con 1 000 transacciones nuevas, con Spark local de 2 núcleos y el motor `polars`:

| Historia en `t11` | Recorriendo toda la historia (versión anterior) | `incremental` | `new_only` |
|---|---|---|---|
| 1 día, 0,2 millones | 6 s | 6 s | 6 s |
| 90 días, 15,2 millones | 52 s | 9 s | 9 s |

## Los cinco motores

La propiedad `engine` decide quién arma las líneas. Los cinco generan exactamente los mismos bytes y rechazan los mismos datos, así que se puede cambiar de motor en cualquier momento, incluso a mitad del día.

| `engine` | Cómo trabaja | Memoria de Python |
|---|---|---|
| `python` | Registro a registro, con las reglas del dominio. Es la referencia | Constante |
| `pandas` | Por columnas | Crece con lo nuevo de la pasada |
| `polars` | Por columnas; Spark le pasa los datos en memoria | Crece con lo nuevo de la pasada |
| `polars_parquet` | Por columnas; Spark deja los datos en Parquet y Polars los lee por partes | Crece con cada parte |
| `spark` | Spark arma la línea y Python la escribe | Constante |

Medido con Spark local de 2 núcleos, para el broad fijo. En Databricks los tiempos serán otros:

| `engine` | Día completo, 1 011 252 transacciones | Pasada con 1 000 nuevas sobre ese día |
|---|---|---|
| `python` | 96 s | 6,1 s |
| `pandas` | 24 s | 5,1 s |
| `polars` | 14 s | 4,6 s |
| `polars_parquet` | 14 s | 5,8 s |
| `spark` | 44 s | 5,0 s |

En las pasadas normales el motor casi no cambia el tiempo. Se nota en la primera carga, al rehacer un día completo o si llegan muchas transacciones de golpe.

`notebooks/compare_engines` mide los cinco con tus datos, sin escribir en el destino, y comprueba que coincidan.

Si un motor rápido encuentra un dato inválido, el de referencia vuelve a recorrer la ventana para decir en qué registro y campo está.

## Cada cuánto corre

El job `run_pipeline` corre cada hora, con cualquiera de los dos orígenes. La frecuencia es la variable `frequency` de `databricks.yml`.

Con Kafka tampoco hace falta un proceso encendido todo el día. El tópico guarda los mensajes y cada pasada continúa donde quedó la anterior, siempre que la retención del tópico sea mayor que la frecuencia.

Si necesitas consumir sin pausa, pon `source = "kafka"` y `always_on = true`, y activa el job `consume_topic` cambiando su `pause_status` a `UNPAUSED` en `databricks.yml`. Ese job solo trae los pagos; `run_pipeline` sigue escribiendo los archivos.

## Probar en Databricks Free Edition

1. Crea una cuenta en <https://www.databricks.com/learn/free-edition>.
2. En **Workspace**, crea una **Git folder** con la URL de este repositorio.
3. Si no tienes pagos, ejecuta `simulator/notebooks/simulate_payments.py`.
4. Ejecuta `notebooks/run_pipeline.py`.
5. Descarga los archivos desde **Catalog > workspace > broads > files > entregas**.

Para que corra solo, crea un job en **Jobs & Pipelines** con el notebook `run_pipeline` y un horario.

La edición gratuita no es para uso comercial. Los notebooks piden el entorno serverless 5 (Python 3.12). Si ves un error al importar `tomllib`, elígelo en el panel **Environment**.

| Notebook | Qué hace |
|---|---|
| `notebooks/run_pipeline` | Una pasada completa: trae los pagos nuevos y los entrega |
| `notebooks/consume_topic` | Solo consume el tópico, para el job continuo |
| `notebooks/rebuild_broad` | Rehace desde cero los archivos de una fecha |
| `notebooks/compare_engines` | Compara los cinco motores con los datos de un día |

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

El pipeline escribe todo lo que puede y termina con error, para que el job avise, en tres casos:

- **Una transacción llegó incompleta.** Se avisa en cada pasada hasta que se resuelva. Queda en `broads.t11_transaction_event`, columna `rejected_value`. Al llegar corregida se incluye sola; con `source = "select"`, si se corrige dentro de `lookback_days`. Si el mensaje no tiene arreglo, borra esa fila.
- **Un archivo no está como lo dejó la última pasada, o le falta una transacción.** Se rehace con `notebooks/rebuild_broad`.
- **Un dato no cabe en el formato.** Lo nuevo de ese día queda pendiente y los demás días se entregan. El error indica el registro y el campo, pero no el valor, para no dejar datos sensibles en los logs.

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

Copia una definición, cambia la consulta, la ruta y los campos, y agrega su nombre a `broads` en la configuración. La consulta usa `esquema.tabla`, sin catálogo. Recibe la fecha de pago como `:process_date` y debe conservar el filtro de `ingestion_order`, que es lo que limita cada pasada a lo nuevo.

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

Si la cuenta es Blob Storage sin espacio jerárquico, usa como `destination` la URL `https://<cuenta>.blob.core.windows.net/<contenedor>` y completa `[blob_secret]`. El runtime del clúster ya trae `azure-storage-blob`.

Por ahora la conexión a Kafka es sin autenticación.

### Red y recursos

En Azure los jobs corren en un clúster creado para cada ejecución, que se apaga al terminar. Para llegar a un SQL Server o a un Kafka en una red privada, el workspace debe estar desplegado en esa red (VNet injection) o conectado a ella por *peering*. Eso lo configura infraestructura una sola vez.

Los recursos están en la variable `job_cluster` de `databricks.yml`:

| Propiedad | Valor inicial | Qué decide |
|---|---|---|
| `node_type_id` | `Standard_D4ds_v5` | Cores y memoria de la máquina: 4 cores y 16 GB |
| `is_single_node` | `true` | Una sola máquina hace de driver y de worker |
| `spark_version` | `17.3.x-scala2.13` | Databricks Runtime 17.3 LTS, con Python 3.12 |

- **Si falta memoria:** cambia `node_type_id` por una máquina con más RAM, como `Standard_E4ds_v5` (32 GB).
- **Si tarda por volumen:** quita `is_single_node` y agrega `autoscale` con `min_workers` y `max_workers`.
- **Si tu empresa usa políticas de clúster:** agrega su `policy_id` a la variable.

El job `consume_topic`, si lo activas para consumir Kafka sin pausa, mantiene su clúster encendido todo el tiempo.
