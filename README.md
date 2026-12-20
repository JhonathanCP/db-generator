# db-generator

Genera archivos TXT de ancho fijo a partir de SQL Server y los deja en un blob storage. Se ejecuta en Databricks.

> Este repositorio es público. No subas datos reales, credenciales ni estructuras internas de una empresa. Los ejemplos usan datos ficticios.

## Cómo funciona

```
SQL Server ──> consulta (Spark) ──> formato de ancho fijo ──> TXT en blob storage
```

Cada TXT se describe en un archivo de `definitions/`: la consulta, la ruta de salida y los campos con su posición. Agregar un TXT nuevo es agregar un archivo ahí, sin tocar código.

El mismo código corre en tres entornos. Solo cambian dos parámetros:

| Entorno | `catalog` | `destination` | Costo |
|---|---|---|---|
| Local y GitHub Actions | `spark_catalog` | carpeta temporal o Azurite | Gratis |
| Databricks Free Edition | `workspace` (datos ficticios) | `/Volumes/workspace/dbo/salida` | Gratis |
| Azure Databricks | `sqlserver` (catálogo externo) | `/Volumes/archivos/txt/salida` | De pago |

## Estructura

```
definitions/            un TOML por cada TXT
notebooks/              punto de entrada en Databricks y datos de ejemplo
sql/azure_setup.sql     preparación única en Azure Databricks
src/db_generator/
  domain/               campos, layout y reglas de formato; sin Spark ni Azure
  application/          caso de uso y puertos
  infrastructure/       Spark, volúmenes, Blob Storage, lectura de TOML
tests/unit/             reglas de negocio, sin Spark
tests/integration/      Spark local, Azurite y SQL Server
```

`lint-imports` falla si el dominio o la aplicación dependen de Spark o de Azure.

## Reglas de formato

Ante un dato que no cabe, el proceso se detiene y no deja ningún archivo. Nunca trunca ni redondea.

| Tipo | Formato | Nulo, si `nullable = true` |
|---|---|---|
| `text` | Izquierda, relleno con espacios | Espacios |
| `integer` | Derecha, relleno con ceros | Ceros |
| `decimal` | Derecha, ceros y punto decimal implícito (`1234.50` → `…123450`) | Ceros |
| `date` | Según `format` | Espacios |

Los negativos, los saltos de línea dentro de un texto y los caracteres que no existen en la codificación también detienen el proceso. El error indica el registro y el campo, pero no el valor, para no dejar datos sensibles en los logs.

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

La prueba contra SQL Server real se ejecuta en GitHub Actions con cada push.

## Probar en Databricks Free Edition

1. Crea una cuenta en <https://www.databricks.com/learn/free-edition>.
2. En **Workspace**, crea una **Git folder** con la URL de este repositorio.
3. Ejecuta `notebooks/seed_sample_data.py` para crear la tabla ficticia y el volumen.
4. Ejecuta `notebooks/generate_txt.py`.
5. Descarga el TXT desde **Catalog > workspace > dbo > salida**.

Los notebooks piden el entorno serverless 5 (Python 3.12). Si ves un error al importar `tomllib`, elígelo en el panel **Environment**.

La edición gratuita no es para uso comercial y restringe las conexiones salientes, así que ahí no se conecta a tu SQL Server: usa los datos ficticios.

## Pasar a Azure Databricks

1. Usa una cuenta de almacenamiento con espacio de nombres jerárquico (ADLS Gen2). Unity Catalog no admite Blob Storage sin esa opción.
2. Completa y ejecuta una vez `sql/azure_setup.sql`.
3. Despliega el job con el CLI de Databricks:

```bash
databricks auth login --host https://<tu-workspace>.azuredatabricks.net --profile azure
databricks bundle deploy -t azure -p azure
databricks bundle run generate_txt -t azure -p azure
```

Si la cuenta es Blob Storage sin espacio jerárquico, pasa como `destination` la URL `https://<cuenta>.blob.core.windows.net/<contenedor>` e indica en `blob_secret_scope` y `blob_secret_key` el secreto con la clave o el token SAS. En ese caso hay que instalar `azure-storage-blob` en el entorno del job.

## Agregar un TXT

Copia `definitions/movimientos.toml`, cambia la consulta, la ruta y los campos, y ejecuta el job con `definition` igual al nombre del archivo sin extensión. La consulta usa `esquema.tabla`, sin catálogo, y recibe la fecha de proceso como `:process_date`.
