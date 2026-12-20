-- Preparación única en Azure Databricks. Reemplaza los valores entre < > antes de ejecutar.
-- Requiere un workspace con Unity Catalog y red desde Databricks hasta SQL Server.

-- 1. Origen: SQL Server como catálogo externo (Lakehouse Federation).
--    Usuario y contraseña se leen de un secret scope; nunca los escribas aquí.
CREATE CONNECTION IF NOT EXISTS sqlserver_connection TYPE sqlserver
OPTIONS (
  host '<servidor>',
  port '1433',
  user secret ('<secret-scope>', '<clave-usuario>'),
  password secret ('<secret-scope>', '<clave-password>')
);

CREATE FOREIGN CATALOG IF NOT EXISTS sqlserver
USING CONNECTION sqlserver_connection
OPTIONS (database '<base-de-datos>');

-- 2. Destino: contenedor de ADLS Gen2 como volumen externo.
--    La storage credential se crea antes en Catalog Explorer con un Access Connector for Azure Databricks.
CREATE EXTERNAL LOCATION IF NOT EXISTS archivos_txt
URL 'abfss://<contenedor>@<cuenta>.dfs.core.windows.net/'
WITH (STORAGE CREDENTIAL `<storage-credential>`);

-- Si el metastore no tiene almacenamiento por defecto, agrega MANAGED LOCATION al catálogo.
CREATE CATALOG IF NOT EXISTS archivos;
CREATE SCHEMA IF NOT EXISTS archivos.txt;
CREATE EXTERNAL VOLUME IF NOT EXISTS archivos.txt.salida
LOCATION 'abfss://<contenedor>@<cuenta>.dfs.core.windows.net/txt';

-- 3. Catálogo donde el pipeline crea sus propias tablas (esquema broads).
CREATE CATALOG IF NOT EXISTS recaudacion;

-- 4. Permisos mínimos para la identidad que ejecuta el job.
GRANT USE CATALOG, USE SCHEMA, SELECT ON CATALOG sqlserver TO `<identidad-del-job>`;
GRANT USE CATALOG, CREATE SCHEMA ON CATALOG recaudacion TO `<identidad-del-job>`;
GRANT USE CATALOG ON CATALOG archivos TO `<identidad-del-job>`;
GRANT USE SCHEMA ON SCHEMA archivos.txt TO `<identidad-del-job>`;
GRANT READ VOLUME, WRITE VOLUME ON VOLUME archivos.txt.salida TO `<identidad-del-job>`;
